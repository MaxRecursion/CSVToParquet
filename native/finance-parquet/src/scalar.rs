//! Lossless type inference and exact scalar parsing, shared by the CSV and JSON readers.
//!
//! The rule is simple: a column gets a typed Parquet representation only when **every** value in the
//! whole file converts to that type and back without losing information. Anything else stays text.
//!
//! * Integers with leading zeros (`007`, ZIP codes, account numbers) or a leading `+` (phone
//!   numbers) are not numbers. Values with surrounding spaces, hex (`0x1F`), `NaN` or `Infinity`
//!   are not numbers either.
//! * Plain decimals (`1200.05`) become `DECIMAL(18, s)` or `DECIMAL(38, s)`, where `s` is the largest
//!   number of decimal places seen, so money keeps its exact value. Only scientific notation
//!   (`1e5`) produces `DOUBLE`, and only when every value in the column survives the trip.
//! * Integers beyond 64 bits become `DECIMAL(38, 0)`, or text above 38 digits.
//! * Dates must be ISO `YYYY-MM-DD` and real calendar dates: `2025-02-30` keeps the column as text.
//!   Ambiguous forms such as `01/02/2025` are never guessed.
//! * Timestamps keep nanoseconds when any value has them; offsets and `Z` produce a UTC-normalised
//!   `TIMESTAMPTZ`. A column mixing values with and without an offset stays text.

use arrow_schema::{DataType, TimeUnit};

pub(crate) const BOOL: u16 = 1 << 0;
pub(crate) const INT: u16 = 1 << 1;
pub(crate) const DEC: u16 = 1 << 2;
pub(crate) const F64: u16 = 1 << 3;
pub(crate) const DATE: u16 = 1 << 4;
pub(crate) const TS: u16 = 1 << 5;
pub(crate) const TSTZ: u16 = 1 << 6;
pub(crate) const TIME: u16 = 1 << 7;
const NUMERIC: u16 = INT | DEC | F64;
const TEMPORAL: u16 = DATE | TS | TSTZ | TIME;
const ALL: u16 = BOOL | NUMERIC | TEMPORAL;

/// Time zone written for offset-carrying timestamps. Parquet stores them as UTC instants.
pub(crate) const UTC: &str = "UTC";

/// Precision used for decimals up to 18 digits: stored as INT64 in Parquet and in DuckDB.
const SMALL_DECIMAL: u8 = 18;
const MAX_DECIMAL: u8 = 38;

/// Per-column inference state. Starts with every type possible and narrows with each value.
#[derive(Clone, Debug)]
pub(crate) struct Infer {
    bits: u16,
    seen: bool,
    int_digits: u8,
    scale: u8,
    frac: u8,
    ns_overflow: bool,
}

impl Default for Infer {
    fn default() -> Self {
        Self {
            bits: ALL,
            seen: false,
            int_digits: 0,
            scale: 0,
            frac: 0,
            ns_overflow: false,
        }
    }
}

impl Infer {
    /// A CSV field: any type is possible.
    #[inline]
    pub(crate) fn observe_text(&mut self, s: &[u8]) {
        self.seen = true;
        if self.bits == 0 {
            return;
        }
        let mut bits = 0;
        if self.bits & BOOL != 0 && is_bool(s) {
            bits |= BOOL;
        }
        if self.bits & NUMERIC != 0 {
            if let Some(n) = NumberShape::parse(s) {
                bits |= self.number_bits(&n, s);
            }
        }
        if self.bits & TEMPORAL != 0 && bits == 0 {
            bits |= self.temporal_bits(s);
        }
        self.bits &= bits;
    }

    /// A JSON number token (already valid JSON). Never a boolean or temporal value.
    pub(crate) fn observe_json_number(&mut self, s: &[u8], shape: &NumberShape<'_>) {
        self.seen = true;
        if self.bits & NUMERIC == 0 {
            self.bits = 0;
            return;
        }
        let bits = self.number_bits(shape, s);
        self.bits &= bits;
    }

    /// A JSON string. The producer typed it as text, so only ISO dates and times are recognised.
    pub(crate) fn observe_json_string(&mut self, s: &[u8]) {
        self.seen = true;
        if self.bits & TEMPORAL == 0 {
            self.bits = 0;
            return;
        }
        let bits = self.temporal_bits(s);
        self.bits &= bits;
    }

    pub(crate) fn observe_json_bool(&mut self) {
        self.seen = true;
        self.bits &= BOOL;
    }

    pub(crate) fn merge(&mut self, other: &Infer) {
        self.bits &= other.bits;
        self.seen |= other.seen;
        self.int_digits = self.int_digits.max(other.int_digits);
        self.scale = self.scale.max(other.scale);
        self.frac = self.frac.max(other.frac);
        self.ns_overflow |= other.ns_overflow;
    }

    fn number_bits(&mut self, n: &NumberShape<'_>, s: &[u8]) -> u16 {
        let int_digits = if n.int == b"0" { 0 } else { n.int.len() };
        let frac = n.frac.len();
        if n.exp {
            // Scientific notation is float notation: DOUBLE, when the double shows exactly the digits sent. That holds
            // for up to 15 significant digits in the normal range; zero, subnormal or overflowing results do not.
            let digits = n.stripped_digits();
            return if digits <= 15 && (digits == 0 || normal_double(s)) { F64 } else { 0 };
        }
        let mut bits = 0;
        if frac == 0 && fits_i64(n) {
            bits |= INT;
        }
        if int_digits + frac <= MAX_DECIMAL as usize {
            bits |= DEC;
            self.int_digits = self.int_digits.max(int_digits as u8);
            self.scale = self.scale.max(frac as u8);
        }
        // The 15-digit round-trip guarantee applies in the normal range. A nonzero plain
        // literal with at most 307 fractional digits and <= 15 significant digits is in range.
        let digits = n.significant_digits();
        if digits <= 15 && (digits == 0 || frac <= 307 || normal_double(s)) {
            bits |= F64;
        }
        bits
    }

    fn temporal_bits(&mut self, s: &[u8]) -> u16 {
        let wanted = self.bits & TEMPORAL;
        if s.len() == 10 && wanted & (DATE | TS) != 0 && parse_date(s).is_some() {
            return DATE | TS;
        }
        if s.len() >= 16 && wanted & (TS | TSTZ) != 0 {
            if let Some(t) = parse_timestamp(s) {
                self.frac = self.frac.max(t.frac_digits);
                if t.to_nanos().is_none() {
                    self.ns_overflow = true;
                }
                return if t.offset_seconds.is_some() { TSTZ } else { TS };
            }
        }
        if wanted & TIME != 0 && (8..=18).contains(&s.len()) {
            if let Some((_, frac)) = parse_time(s) {
                self.frac = self.frac.max(frac);
                return TIME;
            }
        }
        0
    }

    /// The narrowest type every observed value converts to without loss.
    pub(crate) fn finish(&self) -> DataType {
        if !self.seen {
            return DataType::Utf8;
        }
        let b = self.bits;
        let decimal = {
            let precision = self.int_digits as u16 + self.scale as u16;
            if precision <= SMALL_DECIMAL as u16 {
                Some(DataType::Decimal128(SMALL_DECIMAL, self.scale as i8))
            } else if precision <= MAX_DECIMAL as u16 {
                Some(DataType::Decimal128(MAX_DECIMAL, self.scale as i8))
            } else {
                None
            }
        };
        let nanos = self.frac > 6;
        if b & BOOL != 0 {
            DataType::Boolean
        } else if b & INT != 0 {
            DataType::Int64
        } else if b & DEC != 0 && decimal.is_some() {
            decimal.unwrap()
        } else if b & F64 != 0 {
            DataType::Float64
        } else if b & DATE != 0 {
            DataType::Date32
        } else if b & TS != 0 && !(nanos && self.ns_overflow) {
            DataType::Timestamp(if nanos { TimeUnit::Nanosecond } else { TimeUnit::Microsecond }, None)
        } else if b & TSTZ != 0 && !nanos {
            // DuckDB has no nanosecond TIMESTAMPTZ and would truncate on read; such columns stay text.
            DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into()))
        } else if b & TIME != 0 && !nanos {
            // Likewise DuckDB reads Parquet TIME as microseconds.
            DataType::Time64(TimeUnit::Microsecond)
        } else {
            DataType::Utf8
        }
    }
}

#[inline]
fn is_bool(s: &[u8]) -> bool {
    s.eq_ignore_ascii_case(b"true") || s.eq_ignore_ascii_case(b"false")
}

/// The JSON number grammar: `-? (0 | [1-9][0-9]*) (. [0-9]+)? ([eE] [+-]? [0-9]+)?`.
/// CSV uses the same grammar, which is what keeps `007`, `+44`, `.5` and ` 42` as text.
pub(crate) struct NumberShape<'a> {
    int: &'a [u8],
    frac: &'a [u8],
    exp: bool,
    negative: bool,
}

impl<'a> NumberShape<'a> {
    #[inline]
    pub(crate) fn parse(s: &'a [u8]) -> Option<Self> {
        let mut i = 0;
        let negative = s.first() == Some(&b'-');
        if negative {
            i = 1;
        }
        let int_start = i;
        match s.get(i) {
            Some(b'0') => i += 1,
            Some(b'1'..=b'9') => {
                while i < s.len() && s[i].is_ascii_digit() {
                    i += 1;
                }
            }
            _ => return None,
        }
        let int = &s[int_start..i];
        let mut frac: &[u8] = &[];
        if s.get(i) == Some(&b'.') {
            let start = i + 1;
            i = start;
            while i < s.len() && s[i].is_ascii_digit() {
                i += 1;
            }
            if i == start {
                return None;
            }
            frac = &s[start..i];
        }
        let mut exp = false;
        if matches!(s.get(i), Some(b'e' | b'E')) {
            i += 1;
            if matches!(s.get(i), Some(b'+' | b'-')) {
                i += 1;
            }
            let start = i;
            while i < s.len() && s[i].is_ascii_digit() {
                i += 1;
            }
            if i == start {
                return None;
            }
            exp = true;
        }
        (i == s.len()).then_some(Self { int, frac, exp, negative })
    }

    /// Significant digits without leading or trailing zeros: what a shortest representation shows.
    fn stripped_digits(&self) -> usize {
        let digit = |k: usize| if k < self.int.len() { self.int[k] } else { self.frac[k - self.int.len()] };
        let total = self.int.len() + self.frac.len();
        match (0..total).find(|&k| digit(k) != b'0') {
            Some(first) => (0..total).rev().find(|&k| digit(k) != b'0').map_or(0, |last| last - first + 1),
            None => 0,
        }
    }

    fn significant_digits(&self) -> usize {
        if self.int == b"0" {
            self.frac.len() - self.frac.iter().take_while(|&&d| d == b'0').count()
        } else {
            self.int.len() + self.frac.len()
        }
    }
}

fn fits_i64(n: &NumberShape<'_>) -> bool {
    match n.int.len() {
        0..=18 => true,
        19 => {
            let limit: &[u8] = if n.negative { b"9223372036854775808" } else { b"9223372036854775807" };
            n.int <= limit
        }
        _ => false,
    }
}

// ---------------------------------------------------------------------------------------------
// Exact parsing used while building columns.
// ---------------------------------------------------------------------------------------------

pub(crate) fn trim(s: &[u8]) -> &[u8] {
    s.trim_ascii()
}

/// Booleans: inferred columns only ever contain true/false; declared columns also accept
/// t/f, 1/0, yes/no and y/n, all case-insensitively.
pub(crate) fn parse_bool(s: &[u8]) -> Option<bool> {
    let s = trim(s);
    const TRUE: [&[u8]; 5] = [b"true", b"t", b"1", b"yes", b"y"];
    const FALSE: [&[u8]; 5] = [b"false", b"f", b"0", b"no", b"n"];
    if TRUE.iter().any(|t| s.eq_ignore_ascii_case(t)) {
        Some(true)
    } else if FALSE.iter().any(|f| s.eq_ignore_ascii_case(f)) {
        Some(false)
    } else {
        None
    }
}

/// Parses a decimal, integer or scientific literal into an unscaled i128 with exactly `scale`
/// decimal places. Never rounds: a value with more significant decimal places than `scale`, or more
/// digits than `precision`, is an error.
pub(crate) fn parse_decimal(s: &[u8], precision: u8, scale: i8) -> Result<i128, &'static str> {
    let s = trim(s);
    let mut i = 0;
    let negative = match s.first() {
        Some(b'-') => {
            i = 1;
            true
        }
        Some(b'+') => {
            i = 1;
            false
        }
        _ => false,
    };
    let mut digits = [0u8; 80];
    let mut len = 0usize;
    let mut any_digit = false;
    let mut frac_len: i64 = 0;
    let push = |d: u8, digits: &mut [u8; 80], len: &mut usize| -> Result<(), &'static str> {
        if *len == 0 && d == 0 {
            return Ok(()); // leading zero
        }
        if *len == digits.len() {
            return Err("has too many digits");
        }
        digits[*len] = d;
        *len += 1;
        Ok(())
    };
    while i < s.len() && s[i].is_ascii_digit() {
        push(s[i] - b'0', &mut digits, &mut len)?;
        any_digit = true;
        i += 1;
    }
    if i < s.len() && s[i] == b'.' {
        i += 1;
        while i < s.len() && s[i].is_ascii_digit() {
            push(s[i] - b'0', &mut digits, &mut len)?;
            any_digit = true;
            frac_len += 1;
            i += 1;
        }
    }
    if !any_digit {
        return Err("is not a number");
    }
    let mut exponent: i64 = 0;
    if i < s.len() && matches!(s[i], b'e' | b'E') {
        i += 1;
        let exp_negative = match s.get(i) {
            Some(b'-') => {
                i += 1;
                true
            }
            Some(b'+') => {
                i += 1;
                false
            }
            _ => false,
        };
        let start = i;
        while i < s.len() && s[i].is_ascii_digit() {
            exponent = (exponent * 10 + (s[i] - b'0') as i64).min(10_000);
            i += 1;
        }
        if i == start {
            return Err("is not a number");
        }
        if exp_negative {
            exponent = -exponent;
        }
    }
    if i != s.len() {
        return Err("is not a number");
    }
    if len == 0 {
        return Ok(0);
    }
    // value = digits * 10^(exponent - frac_len); scaled = value * 10^scale
    let mut power = exponent - frac_len + scale as i64;
    while power < 0 && len > 0 && digits[len - 1] == 0 {
        len -= 1;
        power += 1;
    }
    if power < 0 {
        return Err("has more decimal places than the column's scale allows; rounding would change it");
    }
    if len as i64 + power > precision as i64 {
        return Err("does not fit the column's precision");
    }
    let mut value: i128 = 0;
    for &d in &digits[..len] {
        value = value * 10 + d as i128;
    }
    for _ in 0..power {
        value *= 10;
    }
    Ok(if negative { -value } else { value })
}

fn is_infinity_literal(t: &str) -> bool {
    let t = t.strip_prefix(['+', '-']).unwrap_or(t);
    t.eq_ignore_ascii_case("inf") || t.eq_ignore_ascii_case("infinity")
}

fn normal_double(s: &[u8]) -> bool {
    std::str::from_utf8(s).ok().and_then(|t| t.parse::<f64>().ok()).is_some_and(f64::is_normal)
}

/// A valid finite decimal literal normalized for exact comparison: ignore the sign (the parsed
/// float already has it), insignificant zeros and spelling differences such as 1.00e2 vs 100.
struct DecimalMagnitude<'a> {
    mantissa: &'a [u8],
    digits: usize,
    order: i64, // power of ten of the first nonzero digit
}

impl<'a> DecimalMagnitude<'a> {
    fn new(literal: &'a str) -> Self {
        let unsigned = literal.trim_start_matches(['-', '+']);
        let (mantissa, exponent) = unsigned.split_once(['e', 'E']).unwrap_or((unsigned, "0"));
        let bytes = mantissa.as_bytes();
        let nonzero = |&c: &u8| matches!(c, b'1'..=b'9');
        let Some(first) = bytes.iter().position(nonzero) else {
            return Self { mantissa: &[], digits: 0, order: 0 };
        };
        let last = bytes.iter().rposition(nonzero).unwrap();
        let point = bytes.iter().position(|&c| c == b'.').unwrap_or(bytes.len());
        let significant = &bytes[first..=last];
        let exponent = exponent.parse::<i64>().unwrap_or_else(|_| if exponent.starts_with('-') { i64::MIN } else { i64::MAX });
        Self {
            mantissa: significant,
            digits: significant.len() - usize::from(first < point && point < last),
            order: exponent.saturating_add(point as i64 - first as i64 - i64::from(first < point)),
        }
    }

    fn matches(&self, spelling: &str) -> bool {
        let other = DecimalMagnitude::new(spelling);
        self.order == other.order && self.digits == other.digits
            && self.mantissa.iter().filter(|&&d| d != b'.').eq(other.mantissa.iter().filter(|&&d| d != b'.'))
    }
}

/// Keep familiar decimal input such as 0.1 when the float prints back to that decimal.
/// An exact expansion of the binary value is also valid, even when it has a shorter spelling.
fn float_preserves<F: zmij::Float + std::fmt::Display + Copy>(s: &str, v: F, normal: bool, safe_digits: usize, places: usize) -> bool {
    let input = DecimalMagnitude::new(s);
    if normal && input.digits <= safe_digits {
        return true;
    }
    if input.matches(zmij::Buffer::new().format_finite(v)) {
        return true;
    }
    // The smallest FLOAT is 2^-149, the smallest DOUBLE 2^-1074. Fixed-point formatting
    // with this many decimal places is the exact binary value, even at the subnormal boundary.
    input.matches(&format!("{v:.places$}"))
}

pub(crate) fn parse_f64(s: &[u8]) -> Result<f64, &'static str> {
    let t = std::str::from_utf8(trim(s)).map_err(|_| "is not a number")?;
    let v = t.parse::<f64>().map_err(|_| "is not a number")?;
    if v.is_infinite() && !is_infinity_literal(t) {
        return Err("is out of range for DOUBLE");
    }
    if v.is_finite() && !float_preserves(t, v, v.is_normal(), 15, 1074) {
        return Err("cannot be represented without loss as DOUBLE");
    }
    Ok(v)
}

pub(crate) fn parse_f32(s: &[u8]) -> Result<f32, &'static str> {
    let t = std::str::from_utf8(trim(s)).map_err(|_| "is not a number")?;
    let v = t.parse::<f32>().map_err(|_| "is not a number")?;
    if v.is_infinite() && !is_infinity_literal(t) {
        return Err("is out of range for FLOAT");
    }
    if v.is_finite() && !float_preserves(t, v, v.is_normal(), 6, 149) {
        return Err("cannot be represented without loss as FLOAT");
    }
    Ok(v)
}

#[inline]
fn digits2(s: &[u8], at: usize) -> Option<u32> {
    let a = s.get(at)?.wrapping_sub(b'0');
    let b = s.get(at + 1)?.wrapping_sub(b'0');
    (a < 10 && b < 10).then_some(a as u32 * 10 + b as u32)
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 => 29,
        2 => 28,
        _ => 0,
    }
}

/// Days since 1970-01-01 for a proleptic Gregorian date (Howard Hinnant's algorithm).
fn days_from_civil(year: i32, month: u32, day: u32) -> i32 {
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u32;
    let mp = if month > 2 { month - 3 } else { month + 9 };
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i32 - 719_468
}

/// Strict ISO `YYYY-MM-DD`, years 0001-9999, real calendar dates only.
pub(crate) fn parse_date(s: &[u8]) -> Option<i32> {
    if s.len() < 10 || s[4] != b'-' || s[7] != b'-' {
        return None;
    }
    let year = digits2(s, 0)? * 100 + digits2(s, 2)?;
    let month = digits2(s, 5)?;
    let day = digits2(s, 8)?;
    if year == 0 || !(1..=12).contains(&month) || day == 0 || day > days_in_month(year as i32, month) {
        return None;
    }
    if s.len() != 10 {
        return None;
    }
    Some(days_from_civil(year as i32, month, day))
}

/// `HH:MM:SS` with an optional 1-9 digit fraction. Returns nanoseconds of the day and the
/// number of fraction digits.
pub(crate) fn parse_time(s: &[u8]) -> Option<(i64, u8)> {
    let (nanos, frac, rest) = parse_clock(s, true)?;
    rest.is_empty().then_some((nanos, frac))
}

/// `HH:MM[:SS[.fffffffff]]`, returning nanoseconds of the day, the fraction digits and the rest.
fn parse_clock(s: &[u8], require_seconds: bool) -> Option<(i64, u8, &[u8])> {
    let hour = digits2(s, 0)?;
    if s.get(2) != Some(&b':') {
        return None;
    }
    let minute = digits2(s, 3)?;
    let mut i = 5;
    let mut second = 0;
    if s.get(i) == Some(&b':') {
        second = digits2(s, i + 1)?;
        i += 3;
    } else if require_seconds {
        return None;
    }
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let mut frac_digits = 0u8;
    let mut frac_nanos: i64 = 0;
    if s.get(i) == Some(&b'.') {
        i += 1;
        let start = i;
        while i < s.len() && s[i].is_ascii_digit() {
            if i - start == 9 {
                return None; // finer than nanoseconds
            }
            frac_nanos = frac_nanos * 10 + (s[i] - b'0') as i64;
            i += 1;
        }
        frac_digits = (i - start) as u8;
        if frac_digits == 0 {
            return None;
        }
        for _ in frac_digits..9 {
            frac_nanos *= 10;
        }
    }
    let nanos = ((hour as i64 * 60 + minute as i64) * 60 + second as i64) * 1_000_000_000 + frac_nanos;
    Some((nanos, frac_digits, &s[i..]))
}

pub(crate) struct Timestamp {
    pub(crate) seconds: i64,
    pub(crate) nanos: u32,
    pub(crate) frac_digits: u8,
    pub(crate) offset_seconds: Option<i32>,
}

impl Timestamp {
    pub(crate) fn to_micros(&self) -> Option<i64> {
        if self.nanos % 1000 != 0 {
            return None;
        }
        self.seconds.checked_mul(1_000_000)?.checked_add((self.nanos / 1000) as i64)
    }

    /// Nanoseconds since the epoch. DuckDB reads `i64::MAX` and `-i64::MAX` as +/-infinity and `i64::MIN` is no
    /// instant, so those three are out of range rather than read back as something else.
    pub(crate) fn to_nanos(&self) -> Option<i64> {
        let v = self.seconds.checked_mul(1_000_000_000)?.checked_add(self.nanos as i64)?;
        (v > -i64::MAX && v < i64::MAX).then_some(v)
    }
}

/// `YYYY-MM-DD[T ]HH:MM[:SS[.f]][Z|±HH[:MM]]`. Offsets are applied, so `seconds` is UTC when an
/// offset is present and wall-clock otherwise.
pub(crate) fn parse_timestamp(s: &[u8]) -> Option<Timestamp> {
    if s.len() < 16 || !matches!(s[10], b'T' | b't' | b' ') {
        return None;
    }
    let days = parse_date(&s[..10])?;
    let (clock, frac_digits, rest) = parse_clock(&s[11..], false)?;
    let offset_seconds = match rest {
        [] => None,
        [b'Z' | b'z'] => Some(0),
        [sign @ (b'+' | b'-'), tz @ ..] => {
            let hours = digits2(tz, 0)?;
            let minutes = match tz.len() {
                2 => 0,
                4 => digits2(tz, 2)?,
                5 if tz[2] == b':' => digits2(tz, 3)?,
                _ => return None,
            };
            if hours > 23 || minutes > 59 {
                return None;
            }
            let offset = (hours * 3600 + minutes * 60) as i32;
            Some(if *sign == b'-' { -offset } else { offset })
        }
        _ => return None,
    };
    let seconds = days as i64 * 86_400 + clock / 1_000_000_000 - offset_seconds.unwrap_or(0) as i64;
    Some(Timestamp { seconds, nanos: (clock % 1_000_000_000) as u32, frac_digits, offset_seconds })
}

/// A timestamp column value; a date alone means midnight.
pub(crate) fn parse_timestamp_or_date(s: &[u8]) -> Option<Timestamp> {
    if s.len() == 10 {
        let days = parse_date(s)?;
        return Some(Timestamp { seconds: days as i64 * 86_400, nanos: 0, frac_digits: 0, offset_seconds: None });
    }
    parse_timestamp(s)
}

/// The DuckDB name of a type this crate writes, for summaries and error messages.
pub(crate) fn duckdb_name(data_type: &DataType) -> String {
    match data_type {
        DataType::Boolean => "BOOLEAN".into(),
        DataType::Int8 => "TINYINT".into(),
        DataType::Int16 => "SMALLINT".into(),
        DataType::Int32 => "INTEGER".into(),
        DataType::Int64 => "BIGINT".into(),
        DataType::Float32 => "FLOAT".into(),
        DataType::Float64 => "DOUBLE".into(),
        DataType::Decimal128(p, s) => format!("DECIMAL({p},{s})"),
        DataType::Date32 => "DATE".into(),
        DataType::Timestamp(TimeUnit::Nanosecond, None) => "TIMESTAMP_NS".into(),
        DataType::Timestamp(_, None) => "TIMESTAMP".into(),
        DataType::Timestamp(_, Some(_)) => "TIMESTAMPTZ".into(),
        DataType::Time64(_) => "TIME".into(),
        DataType::Utf8 => "VARCHAR".into(),
        DataType::List(item) => format!("{}[]", duckdb_name(item.data_type())),
        DataType::Struct(fields) => format!(
            "STRUCT({})",
            fields
                .iter()
                .map(|f| format!("\"{}\" {}", f.name().replace('"', "\"\""), duckdb_name(f.data_type())))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        other => format!("{other}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn infer(values: &[&str]) -> DataType {
        let mut i = Infer::default();
        for v in values {
            i.observe_text(v.as_bytes());
        }
        i.finish()
    }

    #[test]
    fn keeps_identifiers_as_text() {
        assert_eq!(infer(&["00501", "02134"]), DataType::Utf8);
        assert_eq!(infer(&["1", "007"]), DataType::Utf8);
        assert_eq!(infer(&["+14155551234"]), DataType::Utf8);
        assert_eq!(infer(&[" 42", "7"]), DataType::Utf8);
        assert_eq!(infer(&["0x1F"]), DataType::Utf8);
        assert_eq!(infer(&["NaN", "1.5"]), DataType::Utf8);
        assert_eq!(infer(&[".5"]), DataType::Utf8);
        assert_eq!(infer(&["5."]), DataType::Utf8);
    }

    #[test]
    fn exact_numbers() {
        assert_eq!(infer(&["1", "-2", "0", "-0"]), DataType::Int64);
        assert_eq!(infer(&["9223372036854775807", "-9223372036854775808"]), DataType::Int64);
        assert_eq!(infer(&["9223372036854775808"]), DataType::Decimal128(38, 0));
        assert_eq!(infer(&["12345678901234567890123456789012345678"]), DataType::Decimal128(38, 0));
        assert_eq!(infer(&["123456789012345678901234567890123456789"]), DataType::Utf8);
        assert_eq!(infer(&["1200.05", "0.10", "-0.30", "19"]), DataType::Decimal128(18, 2));
        assert_eq!(infer(&["123456789.123456789"]), DataType::Decimal128(18, 9));
        assert_eq!(infer(&["1234567890123.123456"]), DataType::Decimal128(38, 6));
        assert_eq!(infer(&["1e5", "2.5E-3", "7"]), DataType::Float64);
        // Scientific notation cannot hold a value that would need more than 15 significant digits.
        assert_eq!(infer(&["1e5", "1.23456789012345678"]), DataType::Utf8);
        // ... and an exponent value only when a double shows exactly its digits.
        assert_eq!(infer(&["1.5e300", "1.50000000000000000e3"]), DataType::Float64);
        assert_eq!(infer(&["1.23456789012345678901e5"]), DataType::Utf8);
        assert_eq!(infer(&["1e-400"]), DataType::Utf8);
        assert_eq!(infer(&[&format!("0.{}1", "0".repeat(330))]), DataType::Utf8);
        assert_eq!(infer(&[&format!("0.{}1", "0".repeat(309))]), DataType::Utf8);
        assert_eq!(infer(&["1e-310"]), DataType::Utf8);
        assert_eq!(infer(&["1e309"]), DataType::Utf8);
        assert_eq!(infer(&["0e0", "1e5"]), DataType::Float64);
        // Decimal stats from different rows can overflow 38 digits together.
        assert_eq!(infer(&["123456789012345678901234567890", "0.123456789"]), DataType::Utf8);
    }

    #[test]
    fn declared_floats_preserve_the_decimal_or_its_exact_binary_value() {
        for s in ["0", "-0.00E+12", "0.1", ".125", "16777216", "3.4028235e38", "1e-45", "0.100000001490116119384765625"] {
            assert!(parse_f32(s.as_bytes()).is_ok(), "{s}");
        }
        for s in ["16777217", "1e-50", "0.100000001", "-16777217", "999999999999999999999999999999999999999.0"] {
            assert!(parse_f32(s.as_bytes()).is_err(), "{s}");
        }
        for s in ["+0.000", "9007199254740992", "0.1", "3.141592653589793", "5e-324", "0.1000000000000000055511151231257827021181583404541015625"] {
            assert!(parse_f64(s.as_bytes()).is_ok(), "{s}");
        }
        for s in ["9007199254740993", "1e-400", "0.10000000000000001", "0.000000000000000010000000000000001"] {
            assert!(parse_f64(s.as_bytes()).is_err(), "{s}");
        }
    }

    #[test]
    fn late_values_decide() {
        let mut values: Vec<String> = (0..50_000).map(|i| i.to_string()).collect();
        values.push("12.5".into());
        let refs: Vec<&str> = values.iter().map(String::as_str).collect();
        assert_eq!(infer(&refs), DataType::Decimal128(18, 1));
    }

    #[test]
    fn temporal() {
        assert_eq!(infer(&["2025-01-31", "2024-02-29"]), DataType::Date32);
        assert_eq!(infer(&["2025-01-31", "2025-02-30"]), DataType::Utf8);
        assert_eq!(infer(&["2023-02-29"]), DataType::Utf8);
        assert_eq!(infer(&["01/31/2025"]), DataType::Utf8);
        assert_eq!(
            infer(&["2025-01-31 10:00:00", "2025-01-31T23:59:59.5", "2025-02-01"]),
            DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        assert_eq!(
            infer(&["2025-01-31 10:00:00.123456789"]),
            DataType::Timestamp(TimeUnit::Nanosecond, None)
        );
        assert_eq!(
            infer(&["2025-01-31T10:00:00Z", "2025-01-31T10:00:00+05:30", "2025-01-31T10:00:00-0800"]),
            DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into()))
        );
        assert_eq!(infer(&["2025-01-31T10:00:00Z", "2025-01-31T10:00:00"]), DataType::Utf8);
        assert_eq!(infer(&["10:30:00", "23:59:59.25", "23:59:59.5"]), DataType::Time64(TimeUnit::Microsecond));
        assert_eq!(infer(&["24:00:00"]), DataType::Utf8);
        assert_eq!(infer(&["true", "FALSE"]), DataType::Boolean);
        assert_eq!(infer(&[]), DataType::Utf8);
    }

    #[test]
    fn timestamp_values() {
        let t = parse_timestamp(b"2025-01-31T10:00:00+05:30").unwrap();
        assert_eq!(t.seconds, 1_738_297_800);
        let t = parse_timestamp(b"1970-01-01 00:00:00.000000001").unwrap();
        assert_eq!(t.to_nanos(), Some(1));
        // DuckDB's infinity sentinels are not instants.
        assert_eq!(parse_timestamp(b"2262-04-11 23:47:16.854775807").unwrap().to_nanos(), None);
        assert_eq!(parse_timestamp(b"2262-04-11 23:47:16.854775806").unwrap().to_nanos(), Some(i64::MAX - 1));
        assert_eq!(parse_timestamp(b"1677-09-21 00:12:43.145224193").unwrap().to_nanos(), None);
        assert_eq!(parse_timestamp(b"1677-09-21 00:12:44").unwrap().to_nanos(), Some(-9_223_372_036_000_000_000));
        assert_eq!(t.to_micros(), None);
        assert_eq!(parse_date(b"1970-01-01"), Some(0));
        assert_eq!(parse_date(b"0001-01-01"), Some(-719_162));
        assert_eq!(parse_date(b"9999-12-31"), Some(2_932_896));
        assert_eq!(parse_date(b"2000-02-29"), Some(11_016));
        assert_eq!(parse_date(b"1900-02-29"), None);
    }

    #[test]
    fn decimals_never_round() {
        assert_eq!(parse_decimal(b"1200.05", 18, 2), Ok(120_005));
        assert_eq!(parse_decimal(b"1200.5", 18, 2), Ok(120_050));
        assert_eq!(parse_decimal(b"-0.30", 18, 2), Ok(-30));
        assert_eq!(parse_decimal(b"1.2500", 18, 2), Ok(125));
        assert!(parse_decimal(b"1.235", 18, 2).is_err());
        assert_eq!(parse_decimal(b"1.5e3", 18, 0), Ok(1500));
        assert!(parse_decimal(b"1.5e-3", 18, 2).is_err());
        assert_eq!(parse_decimal(b"99999999999999999999999999999999999999", 38, 0).unwrap(), 10i128.pow(38) - 1);
        assert!(parse_decimal(b"100000000000000000000000000000000000000", 38, 0).is_err());
        assert!(parse_decimal(b"12.5", 3, 2).is_err());
        assert!(parse_decimal(b"abc", 18, 2).is_err());
        assert!(parse_decimal(b"", 18, 2).is_err());
    }
}
