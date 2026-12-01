//! Strict RFC 4180 CSV parsing. Conversions run as sessions (see [`crate::session`]).
//!
//! Unquoted empty fields are NULL. A quoted empty field (`""`) is an empty string in a VARCHAR column
//! and NULL in a typed one. Blank lines are skipped.
//!
//! Chunks are parsed with a structural index: 64 bytes at a time, bit masks of the quote characters and of the
//! separators (delimiters and line feeds) outside quotes. In strict CSV every quote opens, closes or escapes, so the
//! prefix XOR of the quote mask marks the bytes inside quotes, and fields end at the separators, found by counting
//! trailing zeros instead of scanning each field. A record whose quoting is anything but regular is parsed again by
//! the scalar parser, which reports exactly the same errors, and the index restarts after it. The masks are built with
//! AVX2 when the CPU has it, else SSE2; other architectures use the scalar parser alone.

use memchr::{memchr, memchr3};

#[derive(Clone, Copy)]
pub(crate) struct RawField<'a> {
    pub(crate) raw: &'a [u8],
    pub(crate) quoted: bool,
    pub(crate) escaped: bool,
}

impl<'a> RawField<'a> {
    pub(crate) fn is_null(&self) -> bool {
        self.raw.is_empty() && !self.quoted
    }

    /// The field's value: borrowed, or unescaped into `scratch` when it contains `""`.
    pub(crate) fn value<'s>(&self, scratch: &'s mut Vec<u8>) -> &'s [u8]
    where
        'a: 's,
    {
        if !self.escaped {
            return self.raw;
        }
        scratch.clear();
        let mut rest = self.raw;
        while let Some(q) = memchr(b'"', rest) {
            scratch.extend_from_slice(&rest[..=q]);
            rest = &rest[q + 2..];
        }
        scratch.extend_from_slice(rest);
        scratch
    }
}

pub(crate) struct Syntax {
    pub(crate) offset: usize,
    pub(crate) message: String,
}

/// Parses records from `data[pos..]`. `pos` must be a record start.
pub(crate) struct Parser<'a> {
    data: &'a [u8],
    pub(crate) pos: usize,
    delimiter: u8,
    /// The structural index, when set: the 64-byte block at `base`, its quotes, its separators outside quotes not
    /// consumed yet, and whether the next block starts inside quotes (all ones) or not.
    masks: Option<MasksFn>,
    base: usize,
    quotes: u64,
    seps: u64,
    carry: u64,
}

type MasksFn = unsafe fn(&[u8; 64], u8) -> (u64, u64);

/// Bit i set when an odd number of bits at or below i are set.
fn prefix_xor(mut x: u64) -> u64 {
    x ^= x << 1;
    x ^= x << 2;
    x ^= x << 4;
    x ^= x << 8;
    x ^= x << 16;
    x ^= x << 32;
    x
}

/// The reference the vector versions are tested against.
fn masks_scalar(p: &[u8; 64], delimiter: u8) -> (u64, u64) {
    let (mut q, mut s) = (0u64, 0u64);
    for (i, &b) in p.iter().enumerate() {
        q |= ((b == b'"') as u64) << i;
        s |= ((b == delimiter || b == b'\n') as u64) << i;
    }
    (q, s)
}

/// # Safety
/// Always callable: it only reads its arguments (it is `unsafe` to share the mask builders' pointer type).
unsafe fn masks_scalar_unsafe(p: &[u8; 64], delimiter: u8) -> (u64, u64) {
    masks_scalar(p, delimiter)
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use std::arch::x86_64::*;

    /// # Safety
    /// SSE2 is part of x86-64.
    #[target_feature(enable = "sse2")]
    pub(super) unsafe fn masks_sse2(p: &[u8; 64], delimiter: u8) -> (u64, u64) {
        unsafe {
            let quote = _mm_set1_epi8(b'"' as i8);
            let sep = _mm_set1_epi8(delimiter as i8);
            let lf = _mm_set1_epi8(b'\n' as i8);
            let (mut q, mut s) = (0u64, 0u64);
            for k in 0..4 {
                let v = _mm_loadu_si128(p.as_ptr().add(16 * k) as *const __m128i);
                q |= (_mm_movemask_epi8(_mm_cmpeq_epi8(v, quote)) as u32 as u64) << (16 * k);
                s |= (_mm_movemask_epi8(_mm_or_si128(_mm_cmpeq_epi8(v, sep), _mm_cmpeq_epi8(v, lf))) as u32 as u64)
                    << (16 * k);
            }
            (q, s)
        }
    }

    /// # Safety
    /// Only on CPUs with AVX2 (checked when the parser is made).
    #[target_feature(enable = "avx2")]
    pub(super) unsafe fn masks_avx2(p: &[u8; 64], delimiter: u8) -> (u64, u64) {
        unsafe {
            let quote = _mm256_set1_epi8(b'"' as i8);
            let sep = _mm256_set1_epi8(delimiter as i8);
            let lf = _mm256_set1_epi8(b'\n' as i8);
            let a = _mm256_loadu_si256(p.as_ptr() as *const __m256i);
            let b = _mm256_loadu_si256(p.as_ptr().add(32) as *const __m256i);
            let q = (_mm256_movemask_epi8(_mm256_cmpeq_epi8(a, quote)) as u32 as u64)
                | ((_mm256_movemask_epi8(_mm256_cmpeq_epi8(b, quote)) as u32 as u64) << 32);
            let s = (_mm256_movemask_epi8(_mm256_or_si256(_mm256_cmpeq_epi8(a, sep), _mm256_cmpeq_epi8(a, lf))) as u32
                as u64)
                | ((_mm256_movemask_epi8(_mm256_or_si256(_mm256_cmpeq_epi8(b, sep), _mm256_cmpeq_epi8(b, lf))) as u32
                    as u64)
                    << 32);
            (q, s)
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Tests choose the mask builder: 0 the best available, -1 none (the scalar parser), 1 scalar, 2 SSE2, 3 AVX2.
    pub(crate) static TEST_MASKS: std::cell::Cell<i32> = const { std::cell::Cell::new(0) };
}

/// The mask builder for this CPU, or `None` to parse without the index.
fn choose_masks() -> Option<MasksFn> {
    #[cfg(test)]
    match TEST_MASKS.with(|m| m.get()) {
        -1 => return None,
        1 => return Some(masks_scalar_unsafe),
        #[cfg(target_arch = "x86_64")]
        2 => return Some(x86::masks_sse2),
        #[cfg(target_arch = "x86_64")]
        3 => return std::is_x86_feature_detected!("avx2").then_some(x86::masks_avx2 as MasksFn),
        _ => {}
    }
    #[cfg(target_arch = "x86_64")]
    {
        if std::is_x86_feature_detected!("avx2") {
            return Some(x86::masks_avx2);
        }
        return Some(x86::masks_sse2);
    }
    #[allow(unreachable_code)]
    {
        let _ = masks_scalar_unsafe;
        None
    }
}

impl<'a> Parser<'a> {
    /// The scalar parser alone (the header).
    pub(crate) fn new(data: &'a [u8], delimiter: u8) -> Self {
        Self { data, pos: 0, delimiter, masks: None, base: 0, quotes: 0, seps: 0, carry: 0 }
    }

    /// A parser with the structural index where the CPU allows it (chunks).
    pub(crate) fn indexed(data: &'a [u8], delimiter: u8) -> Self {
        let mut parser = Self::new(data, delimiter);
        parser.masks = choose_masks();
        if parser.masks.is_some() {
            parser.index_from();
        }
        parser
    }

    /// Indexes the block at `base`, which lies inside the data.
    fn index_block(&mut self) {
        let rest = &self.data[self.base..];
        let masks = self.masks.expect("an index");
        // SAFETY: the builder was chosen for this CPU; it reads exactly the 64 bytes it is given.
        let (quotes, seps) = if rest.len() >= 64 {
            unsafe { masks(rest[..64].try_into().expect("64 bytes"), self.delimiter) }
        } else {
            // never read past the data: the zeros are neither quotes nor separators
            let mut tail = [0u8; 64];
            tail[..rest.len()].copy_from_slice(rest);
            unsafe { masks(&tail, self.delimiter) }
        };
        let inside = prefix_xor(quotes) ^ self.carry;
        self.carry = 0u64.wrapping_sub(inside >> 63);
        self.quotes = quotes;
        self.seps = seps & !inside;
    }

    /// Starts the index at `pos`, which must be a record start (outside quotes).
    fn index_from(&mut self) {
        self.base = self.pos;
        self.carry = 0;
        if self.base < self.data.len() {
            self.index_block();
        } else {
            self.quotes = 0;
            self.seps = 0;
        }
    }

    /// The first separator at or after `start` (separators are consumed in order), or the end of the data, and the
    /// number of quotes between them. Blocks without quotes, almost all of them in most files, skip that count.
    fn next_sep(&mut self, start: usize) -> (usize, u32) {
        let mut q = 0u32;
        loop {
            while self.seps != 0 {
                let i = self.seps.trailing_zeros() as usize;
                self.seps &= self.seps - 1;
                let end = self.base + i;
                if end < start {
                    continue; // the line feed of a blank line, skipped already
                }
                if self.quotes != 0 {
                    let from = if start <= self.base { !0u64 } else { !0u64 << (start - self.base) };
                    q += (self.quotes & from & ((1u64 << i) - 1)).count_ones();
                }
                return (end, q);
            }
            if self.quotes != 0 && start < self.base + 64 {
                let from = if start <= self.base { !0u64 } else { !0u64 << (start - self.base) };
                q += (self.quotes & from).count_ones();
            }
            if self.data.len() - self.base <= 64 {
                return (self.data.len(), q);
            }
            self.base += 64;
            self.index_block();
        }
    }

    /// Reads the next record into `fields`. Returns false at the end of the data. The same results as
    /// `next_record_scalar`, from the index when there is one.
    pub(crate) fn next_record(&mut self, fields: &mut Vec<RawField<'a>>) -> Result<bool, Syntax> {
        if self.masks.is_none() {
            return self.next_record_scalar(fields);
        }
        let data = self.data;
        let len = data.len();
        loop {
            if self.pos >= len {
                return Ok(false);
            }
            match data[self.pos] {
                b'\n' => self.pos += 1,
                b'\r' if data.get(self.pos + 1) == Some(&b'\n') => self.pos += 2,
                _ => break,
            }
        }
        let record = self.pos;
        let mut start = record;
        fields.clear();
        loop {
            let (end, quotes) = self.next_sep(start);
            if start < end && data[start] == b'"' {
                // a quoted field: its closing quote, the first not doubled, must be followed by the separator (or CR LF)
                let crlf = end < len && data[end] == b'\n' && end - start >= 3 && data[end - 1] == b'\r';
                let last = if crlf { end - 2 } else { end - 1 };
                if quotes == 2 && last > start && data[last] == b'"' {
                    // the usual case: no quote inside
                    fields.push(RawField { raw: &data[start + 1..last], quoted: true, escaped: false });
                } else {
                    let mut search = start + 1;
                    let mut close = None;
                    let mut escaped = false;
                    while search < end {
                        let Some(q) = memchr(b'"', &data[search..end]) else { break };
                        let q = search + q;
                        if q + 1 < end && data[q + 1] == b'"' {
                            escaped = true;
                            search = q + 2;
                        } else {
                            close = Some(q);
                            break;
                        }
                    }
                    match close {
                        Some(c) if c + 1 == end || (c + 2 == end && end < len && data[c + 1] == b'\r' && data[end] == b'\n') => {
                            fields.push(RawField { raw: &data[start + 1..c], quoted: true, escaped });
                        }
                        _ => return self.irregular(record, fields),
                    }
                }
            } else {
                if quotes != 0 {
                    return self.irregular(record, fields);
                }
                let mut value_end = end;
                if end < len && data[end] == b'\n' && end > start && data[end - 1] == b'\r' {
                    value_end -= 1;
                }
                fields.push(RawField { raw: &data[start..value_end], quoted: false, escaped: false });
            }
            if end >= len {
                self.pos = len;
                return Ok(true);
            }
            if data[end] == b'\n' {
                self.pos = end + 1;
                return Ok(true);
            }
            start = end + 1;
        }
    }

    /// A record the index does not take: the scalar parser decides, and the index restarts after it.
    fn irregular(&mut self, record: usize, fields: &mut Vec<RawField<'a>>) -> Result<bool, Syntax> {
        self.pos = record;
        let got = self.next_record_scalar(fields)?;
        if got {
            self.index_from();
        }
        Ok(got)
    }

    pub(crate) fn offset_of(&self, field: &RawField<'_>) -> usize {
        field.raw.as_ptr() as usize - self.data.as_ptr() as usize
    }

    /// Reads the next record into `fields` byte by byte. Returns false at the end of the data.
    fn next_record_scalar(&mut self, fields: &mut Vec<RawField<'a>>) -> Result<bool, Syntax> {
        let data = self.data;
        let len = data.len();
        // Skip blank lines.
        loop {
            if self.pos >= len {
                return Ok(false);
            }
            match data[self.pos] {
                b'\n' => self.pos += 1,
                b'\r' if data.get(self.pos + 1) == Some(&b'\n') => self.pos += 2,
                _ => break,
            }
        }
        fields.clear();
        loop {
            let start = self.pos;
            if start < len && data[start] == b'"' {
                let content = start + 1;
                let mut search = content;
                let mut escaped = false;
                let close = loop {
                    let Some(q) = memchr(b'"', &data[search..]) else {
                        return Err(Syntax { offset: start, message: "a quoted field is never closed".into() });
                    };
                    let q = search + q;
                    if data.get(q + 1) == Some(&b'"') {
                        escaped = true;
                        search = q + 2;
                    } else {
                        break q;
                    }
                };
                fields.push(RawField { raw: &data[content..close], quoted: true, escaped });
                let after = close + 1;
                match data.get(after) {
                    None => {
                        self.pos = len;
                        return Ok(true);
                    }
                    Some(&c) if c == self.delimiter => self.pos = after + 1,
                    Some(b'\n') => {
                        self.pos = after + 1;
                        return Ok(true);
                    }
                    Some(b'\r') if data.get(after + 1) == Some(&b'\n') => {
                        self.pos = after + 2;
                        return Ok(true);
                    }
                    Some(_) => {
                        return Err(Syntax {
                            offset: after,
                            message: "unexpected character after a closing quote (quotes inside a quoted field must be doubled)"
                                .into(),
                        });
                    }
                }
            } else {
                let end = memchr3(self.delimiter, b'\n', b'"', &data[start..]).map_or(len, |i| start + i);
                if end < len && data[end] == b'"' {
                    return Err(Syntax {
                        offset: end,
                        message: "a quote inside an unquoted field (quote the whole field and double inner quotes)".into(),
                    });
                }
                let mut value_end = end;
                if end < len && data[end] == b'\n' && end > start && data[end - 1] == b'\r' {
                    value_end -= 1;
                }
                fields.push(RawField { raw: &data[start..value_end], quoted: false, escaped: false });
                if end >= len {
                    self.pos = len;
                    return Ok(true);
                }
                self.pos = end + 1;
                if data[end] == b'\n' {
                    return Ok(true);
                }
            }
        }
    }
}

pub(crate) fn line_of(bytes: &[u8], offset: usize) -> usize {
    1 + bytes[..offset.min(bytes.len())].iter().filter(|&&b| b == b'\n').count()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Format, test_support::Scratch};
    use arrow_array::{Array, Decimal128Array, Int64Array, StringArray, cast::AsArray, types::*};

    fn records(data: &[u8]) -> Result<Vec<Vec<(String, bool)>>, String> {
        let mut p = Parser::new(data, b',');
        let mut out = Vec::new();
        let mut fields = Vec::new();
        let mut scratch = Vec::new();
        while p.next_record(&mut fields).map_err(|e| e.message)? {
            out.push(
                fields
                    .iter()
                    .map(|f| (String::from_utf8(f.value(&mut scratch).to_vec()).unwrap(), f.quoted))
                    .collect(),
            );
        }
        Ok(out)
    }

    /// Every record, field and the final status, so parsers can be compared exactly.
    fn describe(data: &[u8], delimiter: u8, masks: i32) -> String {
        TEST_MASKS.with(|m| m.set(masks));
        let mut p = Parser::indexed(data, delimiter);
        TEST_MASKS.with(|m| m.set(0));
        let mut out = String::new();
        let mut fields = Vec::new();
        loop {
            match p.next_record(&mut fields) {
                Ok(true) => {
                    out += &format!("record pos {}:", p.pos);
                    for f in &fields {
                        out += &format!(
                            " [{}+{} q{} e{}]",
                            f.raw.as_ptr() as usize - data.as_ptr() as usize,
                            f.raw.len(),
                            f.quoted as u8,
                            f.escaped as u8
                        );
                    }
                    out.push('\n');
                }
                Ok(false) => {
                    out += &format!("end pos {}\n", p.pos);
                    break;
                }
                Err(e) => {
                    out += &format!("error at {} pos {}: {}\n", e.offset, p.pos, e.message);
                    break;
                }
            }
        }
        out
    }

    #[test]
    fn structural_index_parses_like_the_scalar_parser() {
        let alphabet = b"ab,,;\t\"\"\"\n\n\r 1";
        let delimiters = [b',', b';', b'\t'];
        let mut x = 0x2545_F491_4F6C_DD1Du64;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for round in 0..60_000 {
            let len = (next() % 700) as usize;
            // runs of plain bytes now and then, so fields and quoted runs cross 64-byte blocks
            let mut buf: Vec<u8> = (0..len)
                .map(|_| {
                    let r = next();
                    if r & 0xF000 == 0 { b'x' } else { alphabet[(r % alphabet.len() as u64) as usize] }
                })
                .collect();
            if round % 7 == 0 {
                // well-formed quoting is the common case worth most
                for i in 0..len {
                    if buf[i] == b'"' && i + 1 < len && buf[i + 1] != b'"' && buf[i + 1] != b',' {
                        buf[i] = b'q';
                    }
                }
            }
            let delimiter = delimiters[round % 3];
            let want = describe(&buf, delimiter, -1);
            for masks in 1..=3 {
                assert_eq!(describe(&buf, delimiter, masks), want, "masks {masks} on {:?}", String::from_utf8_lossy(&buf));
            }
        }
    }

    #[test]
    fn parses_rfc4180() {
        let r = records(b"a,\"b,c\",\"d\"\"e\"\r\n\n1,,\"\"\n\"x\ny\",2,3").unwrap();
        assert_eq!(r.len(), 3);
        assert_eq!(r[0][1].0, "b,c");
        assert_eq!(r[0][2].0, "d\"e");
        assert_eq!(r[1], vec![("1".into(), false), ("".into(), false), ("".into(), true)]);
        assert_eq!(r[2][0].0, "x\ny");
        assert_eq!(records(b"a,b,\n").unwrap()[0].len(), 3);
        assert_eq!(records(b"a\rb\n").unwrap()[0][0].0, "a\rb");
    }

    #[test]
    fn rejects_bad_quotes() {
        for bad in [&b"a,\"unterminated"[..], b"a,b\"c\n", b"\"closed\"trailing\n", b"\"esc\"\"\n"] {
            assert!(records(bad).is_err(), "{:?}", String::from_utf8_lossy(bad));
        }
    }

    #[test]
    fn chunking_matches_serial_parsing() {
        let mut csv = String::new();
        for i in 0..20_000 {
            csv.push_str(&format!("{i},\"multi\nline \"\"{i}\"\"\",plain{i}\n"));
        }
        let body = csv.as_bytes();
        let serial = records(body).unwrap();
        for target in [7usize, 64, 1000, 65_536] {
            let bounds = crate::session::chunk_bounds(body, target);
            let mut chunked = Vec::new();
            for w in bounds.windows(2) {
                chunked.extend(records(&body[w[0]..w[1]]).unwrap());
            }
            assert_eq!(chunked, serial, "target {target}");
        }
    }

    #[test]
    fn converts_exact_values_across_many_row_groups() {
        let mut csv = String::from("id,amount,zip,code,note\n");
        for i in 0..300_000u32 {
            csv.push_str(&format!("{i},{}.{:02},{:05},{},\"n, {i}\"\n", i / 7, i % 100, i % 99_999, i % 3));
        }
        csv.push_str("300000,12.5,00001,007,\"late\"\n");
        let s = Scratch::new();
        let summary = s.convert(csv.as_bytes(), Format::Csv, r#"{"maxRowGroupRows":50000}"#).unwrap();
        assert_eq!(summary.rows, 300_001);
        assert!(summary.row_groups >= 7);
        let types: Vec<_> = summary.columns.iter().map(|(_, t)| t.as_str()).collect();
        assert_eq!(types, ["BIGINT", "DECIMAL(18,2)", "VARCHAR", "VARCHAR", "VARCHAR"]);
        let t = s.table();
        let amount = t.column(1).as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!(amount.value(300_000), 1250);
        assert_eq!(amount.value(12_345), (12_345 / 7) as i128 * 100 + 45);
        let zip = t.column(2).as_string::<i32>();
        assert_eq!(zip.value(300_000), "00001");
        assert_eq!(zip.value(42), "00042");
        let id = t.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert!((0..300_001).all(|i| id.value(i) == i as i64), "row order preserved");
        assert_eq!(t.column(4).as_string::<i32>().value(299_999), "n, 299999");
    }

    #[test]
    fn nulls_and_empty_strings() {
        let s = Scratch::new();
        s.convert(b"a,b\n1,\"\"\n,x\n\"\",y\n", Format::Csv, "{}").unwrap();
        let t = s.table();
        let a = t.column(0).as_primitive::<Int64Type>();
        assert!(a.is_null(1) && a.is_null(2) && a.value(0) == 1);
        let b = t.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!((b.is_null(0), b.value(0)), (false, ""));
    }

    #[test]
    fn explicit_schema_projects_and_never_rounds() {
        let s = Scratch::new();
        s.convert(b"id,amount,extra\n1,1.20,x\n", Format::Csv, r#"{"schema":{"amount":"DECIMAL(10,2)","id":"INTEGER"}}"#)
            .unwrap();
        let t = s.table();
        assert_eq!(t.schema().field(0).name(), "amount");
        assert_eq!(t.num_columns(), 2);
        let e = s
            .convert(b"id,amount\n1,1.234\n", Format::Csv, r#"{"schema":{"amount":"DECIMAL(10,2)"}}"#)
            .unwrap_err();
        assert!(e.message.contains("line 2") && e.message.contains("1.234"), "{}", e.message);
        let e = s.convert(b"id\n1\n", Format::Csv, r#"{"schema":{"missing":"INTEGER"}}"#).unwrap_err();
        assert!(e.message.contains("missing"));
    }

    #[test]
    fn reports_errors_with_lines() {
        let s = Scratch::new();
        let e = s.convert(b"a,b\n1,2\n3\n", Format::Csv, "{}").unwrap_err();
        assert!(e.message.contains("line 3"), "{}", e.message);
        let e = s.convert(b"a,b\n1,\"x\n", Format::Csv, "{}").unwrap_err();
        assert!(e.message.contains("never closed"), "{}", e.message);
        let e = s.convert(b"a,b\n1,\xff\n", Format::Csv, "{}").unwrap_err();
        assert!(e.message.contains("UTF-8") && e.message.contains("line 2"), "{}", e.message);
        let e = s.convert(b"a,A\n1,2\n", Format::Csv, "{}").unwrap_err();
        assert!(e.message.contains("repeats"), "{}", e.message);
        s.convert("\u{c4},\u{e4}\n1,2\n".as_bytes(), Format::Csv, "{}").unwrap();
        let e = s.convert(b"a,b\0c\n1,2\n", Format::Csv, "{}").unwrap_err();
        assert!(e.message.contains("NUL"), "{}", e.message);
        assert!(s.convert(b"\n \n", Format::Csv, "{}").is_err());
        let e = s.convert(b"id,name\r1,a\r2,b\r", Format::Csv, "{}").unwrap_err();
        assert!(e.message.contains("CR alone"), "{}", e.message);
        let e = s.convert(b"\xff\xfei\x00d\x00", Format::Csv, "{}").unwrap_err();
        assert!(e.message.contains("UTF-16"), "{}", e.message);
    }

    #[test]
    fn invalid_utf8_outranks_earlier_errors_however_the_file_is_chunked() {
        // About 50 chunks of 64 KiB: the earlier error and the invalid byte land in different chunks.
        let s = Scratch::new();
        let mut csv = b"a,b\n1,\"x\"y\n".to_vec();
        for i in 0..300_000 {
            csv.extend_from_slice(format!("{i},{i}\n").as_bytes());
        }
        csv.extend_from_slice(b"9,\xff\n");
        let e = s.convert(&csv, Format::Csv, r#"{"maxRowGroupRows":1000}"#).unwrap_err();
        assert!(e.message.contains("UTF-8") && e.message.contains("line 300003"), "{}", e.message);
        csv[6..9].copy_from_slice(b"1,x");
        let e = s
            .convert(&csv, Format::Csv, r#"{"maxRowGroupRows":1000,"schema":{"b":"INTEGER"}}"#)
            .unwrap_err();
        assert!(e.message.contains("UTF-8") && e.message.contains("line 300003"), "{}", e.message);
    }

    #[test]
    fn header_only_and_bom_and_delimiter() {
        let s = Scratch::new();
        let summary = s.convert(b"\xef\xbb\xbfid;name\n", Format::Csv, r#"{"delimiter":";"}"#).unwrap();
        assert_eq!(summary.rows, 0);
        assert_eq!(summary.columns[0].0, "id");
        let summary = s.convert(b"id;name\r\n1;\"a;b\"\r\n", Format::Csv, r#"{"delimiter":";"}"#).unwrap();
        assert_eq!(summary.rows, 1);
        assert_eq!(s.table().column(1).as_string::<i32>().value(0), "a;b");
    }
}
