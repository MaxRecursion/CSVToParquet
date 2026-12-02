/*
 * Lossless type inference and exact scalar parsing. The rules match native/finance-parquet/src/scalar.rs exactly:
 * a column is only typed when every value in the whole file converts and reads back without loss.
 */
#include <math.h>

#include "cp.h"

#define B_BOOL 0x01
#define B_INT 0x02
#define B_DEC 0x04
#define B_F64 0x08
#define B_DATE 0x10
#define B_TS 0x20
#define B_TSTZ 0x40
#define B_TIME 0x80
#define B_NUMERIC (B_INT | B_DEC | B_F64)
#define B_TEMPORAL (B_DATE | B_TS | B_TSTZ | B_TIME)
#define B_ALL (B_BOOL | B_NUMERIC | B_TEMPORAL)

static int is_digit(uint8_t c) { return c >= '0' && c <= '9'; }
static int is_ascii_space(uint8_t c) { return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == 0x0C; }

static void trim(const uint8_t **s, size_t *n) {
    while (*n && is_ascii_space((*s)[0])) {
        (*s)++;
        (*n)--;
    }
    while (*n && is_ascii_space((*s)[*n - 1])) (*n)--;
}

static int equals_ci(const uint8_t *s, size_t n, const char *word) {
    size_t i = 0;
    for (; i < n && word[i]; i++) {
        uint8_t c = s[i];
        if (c >= 'A' && c <= 'Z') c = (uint8_t)(c + 32);
        if (c != (uint8_t)word[i]) return 0;
    }
    return i == n && word[i] == 0;
}

static int mul_i64(int64_t a, int64_t b, int64_t *out) {
#if defined(__GNUC__) || defined(__clang__)
    return !__builtin_mul_overflow(a, b, out);
#else
    if (a != 0 && (b > INT64_MAX / (a < 0 ? -a : a) || b < -(INT64_MAX / (a < 0 ? -a : a)))) return 0;
    *out = a * b;
    return 1;
#endif
}

static int add_i64(int64_t a, int64_t b, int64_t *out) {
#if defined(__GNUC__) || defined(__clang__)
    return !__builtin_add_overflow(a, b, out);
#else
    if ((b > 0 && a > INT64_MAX - b) || (b < 0 && a < INT64_MIN - b)) return 0;
    *out = a + b;
    return 1;
#endif
}

/* ---------------------------------------------------------------------------------------------------------------
 * Number shape: the JSON number grammar  -? (0 | [1-9][0-9]*) (. [0-9]+)? ([eE] [+-]? [0-9]+)?
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct shape {
    const uint8_t *ip; /* integer digits */
    size_t in;
    const uint8_t *fp; /* fraction digits */
    size_t fn;
    int exp;
    int negative;
} shape;

static int number_shape(const uint8_t *s, size_t n, shape *out) {
    size_t i = 0;
    if (n == 0) return 0;
    out->negative = s[0] == '-';
    if (out->negative) i = 1;
    size_t start = i;
    if (i < n && s[i] == '0') {
        i++;
    } else if (i < n && s[i] >= '1' && s[i] <= '9') {
        while (i < n && is_digit(s[i])) i++;
    } else {
        return 0;
    }
    out->ip = s + start;
    out->in = i - start;
    out->fp = s + i;
    out->fn = 0;
    if (i < n && s[i] == '.') {
        size_t f = ++i;
        while (i < n && is_digit(s[i])) i++;
        if (i == f) return 0;
        out->fp = s + f;
        out->fn = i - f;
    }
    out->exp = 0;
    if (i < n && (s[i] == 'e' || s[i] == 'E')) {
        i++;
        if (i < n && (s[i] == '+' || s[i] == '-')) i++;
        size_t e = i;
        while (i < n && is_digit(s[i])) i++;
        if (i == e) return 0;
        out->exp = 1;
    }
    return i == n;
}

static size_t significant_digits(const shape *sh) {
    if (sh->in == 1 && sh->ip[0] == '0') {
        size_t lead = 0;
        while (lead < sh->fn && sh->fp[lead] == '0') lead++;
        return sh->fn - lead;
    }
    return sh->in + sh->fn;
}

/* Significant digits with leading and trailing zeros removed (the digits a shortest representation shows). */
static size_t stripped_digits(const shape *sh) {
    size_t total = sh->in + sh->fn, first = total, last = 0;
    for (size_t k = 0; k < total; k++) {
        uint8_t c = k < sh->in ? sh->ip[k] : sh->fp[k - sh->in];
        if (c != '0') {
            if (first == total) first = k;
            last = k;
        }
    }
    return first == total ? 0 : last - first + 1;
}

static int fits_i64(const shape *sh) {
    if (sh->in <= 18) return 1;
    if (sh->in > 19) return 0;
    const char *limit = sh->negative ? "9223372036854775808" : "9223372036854775807";
    return memcmp(sh->ip, limit, 19) <= 0;
}

/* ---------------------------------------------------------------------------------------------------------------
 * Inference
 * ------------------------------------------------------------------------------------------------------------- */
void cp_infer_init(cp_infer *s) {
    memset(s, 0, sizeof *s);
    s->bits = B_ALL;
}

static unsigned number_bits(cp_infer *st, const shape *sh, const uint8_t *s, size_t n) {
    size_t int_digits = (sh->in == 1 && sh->ip[0] == '0') ? 0 : sh->in;
    size_t frac = sh->fn;
    if (sh->exp) {
        /* Scientific notation is float notation: DOUBLE when the double shows exactly the digits sent. */
        double d;
        return stripped_digits(sh) <= 15 && cp_shape_double(s, n, &d) == 0 ? B_F64 : 0;
    }
    unsigned bits = 0;
    if (frac == 0 && fits_i64(sh)) bits |= B_INT;
    if (int_digits + frac <= 38) {
        bits |= B_DEC;
        if (int_digits > st->int_digits) st->int_digits = (uint8_t)int_digits;
        if (frac > st->scale) st->scale = (uint8_t)frac;
    }
    /* Up to 15 significant digits survive text -> double -> shortest text unchanged. */
    if (significant_digits(sh) <= 15) bits |= B_F64;
    return bits;
}

static unsigned temporal_bits(cp_infer *st, const uint8_t *s, size_t n) {
    unsigned wanted = st->bits & B_TEMPORAL;
    int32_t days;
    if (n == 10 && (wanted & (B_DATE | B_TS)) && cp_parse_date(s, n, &days) == 0) return B_DATE | B_TS;
    if (n >= 16 && (wanted & (B_TS | B_TSTZ))) {
        cp_timestamp t;
        if (cp_parse_timestamp(s, n, &t) == 0) {
            int64_t ns;
            if (t.frac_digits > st->frac) st->frac = (uint8_t)t.frac_digits;
            if (cp_timestamp_nanos(&t, &ns) != 0) st->ns_overflow = 1;
            return t.has_offset ? B_TSTZ : B_TS;
        }
    }
    if ((wanted & B_TIME) && n >= 8 && n <= 18) {
        int64_t nanos;
        int frac;
        if (cp_parse_time(s, n, &nanos, &frac) == 0) {
            if (frac > st->frac) st->frac = (uint8_t)frac;
            return B_TIME;
        }
    }
    return 0;
}

void cp_infer_text(cp_infer *st, const uint8_t *s, size_t n) {
    st->seen = 1;
    if (st->bits == 0) return;
    unsigned bits = 0;
    if ((st->bits & B_BOOL) && (equals_ci(s, n, "true") || equals_ci(s, n, "false"))) bits |= B_BOOL;
    if (st->bits & B_NUMERIC) {
        shape sh;
        if (number_shape(s, n, &sh)) bits |= number_bits(st, &sh, s, n);
    }
    if ((st->bits & B_TEMPORAL) && bits == 0) bits |= temporal_bits(st, s, n);
    st->bits = (uint16_t)(st->bits & bits);
}

/* A JSON number token (already valid JSON): never a boolean or temporal value. */
void cp_infer_json_number(cp_infer *st, const uint8_t *s, size_t n) {
    st->seen = 1;
    if (!(st->bits & B_NUMERIC)) {
        st->bits = 0;
        return;
    }
    shape sh;
    unsigned bits = number_shape(s, n, &sh) ? number_bits(st, &sh, s, n) : 0;
    st->bits = (uint16_t)(st->bits & bits);
}

/* A JSON string: the producer typed it as text, so only ISO dates and times are recognised. */
void cp_infer_json_string(cp_infer *st, const uint8_t *s, size_t n) {
    st->seen = 1;
    if (!(st->bits & B_TEMPORAL)) {
        st->bits = 0;
        return;
    }
    unsigned bits = temporal_bits(st, s, n);
    st->bits = (uint16_t)(st->bits & bits);
}

void cp_infer_json_bool(cp_infer *st) {
    st->seen = 1;
    st->bits &= B_BOOL;
}

void cp_infer_merge(cp_infer *into, const cp_infer *from) {
    into->bits &= from->bits;
    into->seen |= from->seen;
    if (from->int_digits > into->int_digits) into->int_digits = from->int_digits;
    if (from->scale > into->scale) into->scale = from->scale;
    if (from->frac > into->frac) into->frac = from->frac;
    into->ns_overflow |= from->ns_overflow;
}

cp_type cp_infer_finish(const cp_infer *st) {
    cp_type t = {CP_VARCHAR, 0, 0};
    if (!st->seen) return t;
    unsigned b = st->bits;
    int precision = st->int_digits + st->scale;
    int decimal = precision <= 38;
    int nanos = st->frac > 6;
    if (b & B_BOOL) {
        t.kind = CP_BOOLEAN;
    } else if (b & B_INT) {
        t.kind = CP_BIGINT;
    } else if ((b & B_DEC) && decimal) {
        t.kind = CP_DECIMAL;
        t.precision = precision <= 18 ? 18 : 38;
        t.scale = st->scale;
    } else if (b & B_F64) {
        t.kind = CP_DOUBLE;
    } else if (b & B_DATE) {
        t.kind = CP_DATE;
    } else if ((b & B_TS) && !(nanos && st->ns_overflow)) {
        t.kind = nanos ? CP_TIMESTAMP_NS : CP_TIMESTAMP;
    } else if ((b & B_TSTZ) && !nanos) {
        /* DuckDB builds without nanosecond TIMESTAMPTZ would truncate on read; such columns stay text. */
        t.kind = CP_TIMESTAMPTZ;
    } else if ((b & B_TIME) && !nanos) {
        t.kind = CP_TIME;
    }
    return t;
}

/* ---------------------------------------------------------------------------------------------------------------
 * Exact parsers
 * ------------------------------------------------------------------------------------------------------------- */
int cp_parse_bool(const uint8_t *s, size_t n, uint8_t *out) {
    static const char *const yes[] = {"true", "t", "1", "yes", "y"};
    static const char *const no[] = {"false", "f", "0", "no", "n"};
    trim(&s, &n);
    for (int i = 0; i < 5; i++) {
        if (equals_ci(s, n, yes[i])) {
            *out = 1;
            return 0;
        }
        if (equals_ci(s, n, no[i])) {
            *out = 0;
            return 0;
        }
    }
    return -1;
}

/* u128 helpers on (lo, hi) magnitudes */
static int u128_mul10_add(uint64_t *lo, uint64_t *hi, unsigned digit) {
    /* (hi:lo) * 10 + digit, failing on overflow past 2^128 */
    uint64_t l = *lo, h = *hi;
    uint64_t lo_hi32 = l >> 32, lo_lo32 = l & 0xffffffffu;
    uint64_t p0 = lo_lo32 * 10 + digit;
    uint64_t p1 = lo_hi32 * 10 + (p0 >> 32);
    uint64_t new_lo = (p1 << 32) | (p0 & 0xffffffffu);
    uint64_t carry = p1 >> 32;
    if (h > (UINT64_MAX - carry) / 10) return 0;
    *hi = h * 10 + carry;
    *lo = new_lo;
    return 1;
}

int cp_parse_decimal(const uint8_t *s, size_t n, int precision, int scale, cp_i128 *out, const char **why) {
    trim(&s, &n);
    size_t i = 0;
    int negative = 0;
    if (i < n && (s[i] == '-' || s[i] == '+')) {
        negative = s[i] == '-';
        i++;
    }
    uint8_t digits[80];
    size_t len = 0;
    int any = 0;
    int64_t frac_len = 0;
    while (i < n && is_digit(s[i])) {
        unsigned d = (unsigned)(s[i] - '0');
        if (!(len == 0 && d == 0)) {
            if (len == sizeof digits) {
                *why = "has too many digits";
                return -1;
            }
            digits[len++] = (uint8_t)d;
        }
        any = 1;
        i++;
    }
    if (i < n && s[i] == '.') {
        i++;
        while (i < n && is_digit(s[i])) {
            unsigned d = (unsigned)(s[i] - '0');
            if (!(len == 0 && d == 0)) {
                if (len == sizeof digits) {
                    *why = "has too many digits";
                    return -1;
                }
                digits[len++] = (uint8_t)d;
            }
            any = 1;
            frac_len++;
            i++;
        }
    }
    if (!any) {
        *why = "is not a number";
        return -1;
    }
    int64_t exponent = 0;
    if (i < n && (s[i] == 'e' || s[i] == 'E')) {
        i++;
        int exp_negative = 0;
        if (i < n && (s[i] == '-' || s[i] == '+')) {
            exp_negative = s[i] == '-';
            i++;
        }
        size_t start = i;
        while (i < n && is_digit(s[i])) {
            exponent = exponent * 10 + (s[i] - '0');
            if (exponent > 10000) exponent = 10000;
            i++;
        }
        if (i == start) {
            *why = "is not a number";
            return -1;
        }
        if (exp_negative) exponent = -exponent;
    }
    if (i != n) {
        *why = "is not a number";
        return -1;
    }
    if (len == 0) {
        out->lo = out->hi = 0;
        return 0;
    }
    int64_t power = exponent - frac_len + scale;
    while (power < 0 && len > 0 && digits[len - 1] == 0) {
        len--;
        power++;
    }
    if (power < 0) {
        *why = "has more decimal places than the column's scale allows; rounding would change it";
        return -1;
    }
    if ((int64_t)len + power > precision) {
        *why = "does not fit the column's precision";
        return -1;
    }
    uint64_t lo = 0, hi = 0;
    if ((int64_t)len + power <= 19) { /* fits in 64 bits, the usual case */
        for (size_t k = 0; k < len; k++) lo = lo * 10 + digits[k];
        for (int64_t k = 0; k < power; k++) lo *= 10;
    } else {
        for (size_t k = 0; k < len; k++) u128_mul10_add(&lo, &hi, digits[k]);
        for (int64_t k = 0; k < power; k++) u128_mul10_add(&lo, &hi, 0);
    }
    if (negative) {
        /* two's complement negation */
        lo = ~lo;
        hi = ~hi;
        if (++lo == 0) hi++;
    }
    out->lo = lo;
    out->hi = hi;
    return 0;
}

int cp_parse_integer(const uint8_t *s, size_t n, int64_t min, int64_t max, int64_t *out, const char **why) {
    /* Fast path for the plain form inferred columns always have. */
    if (n > 0 && n <= 19) {
        size_t i = s[0] == '-' ? 1 : 0;
        if (n - i >= 1 && n - i <= 18) {
            int64_t v = 0;
            size_t k = i;
            for (; k < n; k++) {
                unsigned d = (unsigned)(s[k] - '0');
                if (d > 9) break;
                v = v * 10 + d;
            }
            if (k == n) {
                v = i ? -v : v;
                if (v < min || v > max) {
                    *why = "is out of range";
                    return -1;
                }
                *out = v;
                return 0;
            }
        }
    }
    cp_i128 d;
    if (cp_parse_decimal(s, n, 38, 0, &d, why) != 0) return -1;
    /* the value fits int64 when the high word is the sign extension of the low word */
    int64_t lo = (int64_t)d.lo;
    if (d.hi != (lo < 0 ? UINT64_MAX : 0) || lo < min || lo > max) {
        *why = "is out of range";
        return -1;
    }
    *out = lo;
    return 0;
}

static int digits2(const uint8_t *s, size_t n, size_t at, unsigned *out) {
    if (at + 2 > n) return -1;
    if (!is_digit(s[at]) || !is_digit(s[at + 1])) return -1;
    *out = (unsigned)(s[at] - '0') * 10 + (unsigned)(s[at + 1] - '0');
    return 0;
}

static unsigned days_in_month(int year, unsigned month) {
    switch (month) {
    case 1: case 3: case 5: case 7: case 8: case 10: case 12: return 31;
    case 4: case 6: case 9: case 11: return 30;
    case 2: return ((year % 4 == 0 && year % 100 != 0) || year % 400 == 0) ? 29 : 28;
    default: return 0;
    }
}

/* Days since 1970-01-01 for a proleptic Gregorian date (Howard Hinnant's algorithm). */
static int32_t days_from_civil(int year, unsigned month, unsigned day) {
    int y = month <= 2 ? year - 1 : year;
    int era = (y >= 0 ? y : y - 399) / 400;
    unsigned yoe = (unsigned)(y - era * 400);
    unsigned mp = month > 2 ? month - 3 : month + 9;
    unsigned doy = (153 * mp + 2) / 5 + day - 1;
    unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + (int32_t)doe - 719468;
}

int cp_parse_date(const uint8_t *s, size_t n, int32_t *days) {
    unsigned y1, y2, month, day;
    if (n != 10 || s[4] != '-' || s[7] != '-') return -1;
    if (digits2(s, n, 0, &y1) || digits2(s, n, 2, &y2) || digits2(s, n, 5, &month) || digits2(s, n, 8, &day)) return -1;
    int year = (int)(y1 * 100 + y2);
    if (year == 0 || month < 1 || month > 12 || day == 0 || day > days_in_month(year, month)) return -1;
    *days = days_from_civil(year, month, day);
    return 0;
}

/* HH:MM[:SS[.fffffffff]]: nanoseconds of the day, fraction digits, and where the rest starts. */
static int parse_clock(const uint8_t *s, size_t n, int require_seconds, int64_t *nanos, int *frac_digits, size_t *rest) {
    unsigned hour, minute, second = 0;
    if (digits2(s, n, 0, &hour) || n < 3 || s[2] != ':' || digits2(s, n, 3, &minute)) return -1;
    size_t i = 5;
    if (i < n && s[i] == ':') {
        if (digits2(s, n, i + 1, &second)) return -1;
        i += 3;
    } else if (require_seconds) {
        return -1;
    }
    if (hour > 23 || minute > 59 || second > 59) return -1;
    int64_t frac = 0;
    int fd = 0;
    if (i < n && s[i] == '.') {
        i++;
        size_t start = i;
        while (i < n && is_digit(s[i])) {
            if (i - start == 9) return -1; /* finer than nanoseconds */
            frac = frac * 10 + (s[i] - '0');
            i++;
        }
        fd = (int)(i - start);
        if (fd == 0) return -1;
        for (int k = fd; k < 9; k++) frac *= 10;
    }
    *nanos = (((int64_t)hour * 60 + minute) * 60 + second) * 1000000000LL + frac;
    *frac_digits = fd;
    *rest = i;
    return 0;
}

int cp_parse_time(const uint8_t *s, size_t n, int64_t *nanos, int *frac_digits) {
    size_t rest;
    if (parse_clock(s, n, 1, nanos, frac_digits, &rest)) return -1;
    return rest == n ? 0 : -1;
}

int cp_parse_timestamp(const uint8_t *s, size_t n, cp_timestamp *t) {
    if (n < 16 || !(s[10] == 'T' || s[10] == 't' || s[10] == ' ')) return -1;
    int32_t days;
    if (cp_parse_date(s, 10, &days)) return -1;
    int64_t clock;
    int fd;
    size_t rest;
    if (parse_clock(s + 11, n - 11, 0, &clock, &fd, &rest)) return -1;
    const uint8_t *tz = s + 11 + rest;
    size_t tn = n - 11 - rest;
    int64_t offset = 0;
    int has_offset = 0;
    if (tn == 0) {
        has_offset = 0;
    } else if (tn == 1 && (tz[0] == 'Z' || tz[0] == 'z')) {
        has_offset = 1;
    } else if (tz[0] == '+' || tz[0] == '-') {
        unsigned hours, minutes = 0;
        const uint8_t *z = tz + 1;
        size_t zn = tn - 1;
        if (digits2(z, zn, 0, &hours)) return -1;
        if (zn == 2) {
            minutes = 0;
        } else if (zn == 4) {
            if (digits2(z, zn, 2, &minutes)) return -1;
        } else if (zn == 5 && z[2] == ':') {
            if (digits2(z, zn, 3, &minutes)) return -1;
        } else {
            return -1;
        }
        if (hours > 23 || minutes > 59) return -1;
        offset = (int64_t)hours * 3600 + minutes * 60;
        if (tz[0] == '-') offset = -offset;
        has_offset = 1;
    } else {
        return -1;
    }
    t->seconds = (int64_t)days * 86400 + clock / 1000000000LL - offset;
    t->nanos = (uint32_t)(clock % 1000000000LL);
    t->frac_digits = fd;
    t->has_offset = has_offset;
    return 0;
}

int cp_parse_timestamp_or_date(const uint8_t *s, size_t n, cp_timestamp *t) {
    if (n == 10) {
        int32_t days;
        if (cp_parse_date(s, n, &days)) return -1;
        t->seconds = (int64_t)days * 86400;
        t->nanos = 0;
        t->frac_digits = 0;
        t->has_offset = 0;
        return 0;
    }
    return cp_parse_timestamp(s, n, t);
}

int cp_timestamp_micros(const cp_timestamp *t, int64_t *out) {
    int64_t v;
    if (t->nanos % 1000 != 0) return -1;
    if (!mul_i64(t->seconds, 1000000, &v) || !add_i64(v, t->nanos / 1000, &v)) return -1;
    *out = v;
    return 0;
}

int cp_timestamp_nanos(const cp_timestamp *t, int64_t *out) {
    int64_t v;
    if (!mul_i64(t->seconds, 1000000000LL, &v) || !add_i64(v, t->nanos, &v)) return -1;
    /* DuckDB reads INT64_MAX and -INT64_MAX as +/-infinity and INT64_MIN is no instant: out of range. */
    if (v >= INT64_MAX || v <= -INT64_MAX) return -1;
    *out = v;
    return 0;
}

/* ---------------------------------------------------------------------------------------------------------------
 * Floating point: Rust's f64::from_str grammar, converted exactly (floatparse.c does the rounding).
 * ------------------------------------------------------------------------------------------------------------- */
#define MAX_DIGITS 768

/* Splits a decimal literal into significant digits and a power of ten. Returns 0, or -1 when not a number. */
static int decimal_parts(const uint8_t *s, size_t n, int allow_lax, char *digits, int *ndigits, int64_t *exp10,
                         int *truncated, int *negative) {
    size_t i = 0;
    *negative = 0;
    if (i < n && (s[i] == '+' || s[i] == '-')) {
        if (!allow_lax && s[i] == '+') return -1;
        *negative = s[i] == '-';
        i++;
    }
    int count = 0, any = 0, trunc = 0;
    int64_t dropped = 0, frac_len = 0;
    int seen_nonzero = 0;
    while (i < n && is_digit(s[i])) {
        any = 1;
        if (s[i] != '0' || seen_nonzero) {
            seen_nonzero = 1;
            if (count < MAX_DIGITS) {
                digits[count++] = (char)s[i];
            } else {
                dropped++;
                if (s[i] != '0') trunc = 1;
            }
        }
        i++;
    }
    if (i < n && s[i] == '.') {
        i++;
        while (i < n && is_digit(s[i])) {
            any = 1;
            frac_len++;
            if (s[i] != '0' || seen_nonzero) {
                seen_nonzero = 1;
                if (count < MAX_DIGITS) {
                    digits[count++] = (char)s[i];
                } else {
                    dropped++;
                    if (s[i] != '0') trunc = 1;
                }
            }
            i++;
        }
    }
    if (!any) return -1;
    int64_t e = 0;
    if (i < n && (s[i] == 'e' || s[i] == 'E')) {
        i++;
        int en = 0;
        if (i < n && (s[i] == '+' || s[i] == '-')) {
            en = s[i] == '-';
            i++;
        }
        size_t start = i;
        while (i < n && is_digit(s[i])) {
            if (e < 100000000) e = e * 10 + (s[i] - '0');
            i++;
        }
        if (i == start) return -1;
        if (en) e = -e;
    }
    if (i != n) return -1;
    /* drop trailing zeros of the kept digits */
    while (count > 0 && digits[count - 1] == '0') {
        count--;
        dropped++;
    }
    *ndigits = count;
    *exp10 = e - frac_len + dropped;
    *truncated = trunc;
    return 0;
}

int cp_shape_double(const uint8_t *s, size_t n, double *out) {
    char digits[MAX_DIGITS];
    int nd, trunc, negative;
    int64_t e10;
    if (decimal_parts(s, n, 0, digits, &nd, &e10, &trunc, &negative) != 0) return -1;
    double d;
    if (cp_decimal_to_binary(digits, nd, e10, trunc, 53, &d) != 0) return -1; /* overflow */
    if (nd == 0) {
        *out = negative ? -0.0 : 0.0;
        return 0;
    }
    /* normal doubles only: zero or a subnormal from nonzero digits would not read back as sent */
    if (!(d >= 2.2250738585072014e-308)) return -1;
    *out = negative ? -d : d;
    return 0;
}

static int special_float(const uint8_t *s, size_t n, double *out) {
    int negative = 0;
    if (n && (s[0] == '+' || s[0] == '-')) {
        negative = s[0] == '-';
        s++;
        n--;
    }
    if (equals_ci(s, n, "inf") || equals_ci(s, n, "infinity")) {
        *out = negative ? -(double)INFINITY : (double)INFINITY;
        return 1;
    }
    if (equals_ci(s, n, "nan")) {
        *out = (double)NAN;
        return 1;
    }
    return 0;
}

static int parse_binary(const uint8_t *s, size_t n, int bits, double *out, const char **why) {
    trim(&s, &n);
    if (special_float(s, n, out)) return 0;
    char digits[MAX_DIGITS];
    int nd, trunc, negative;
    int64_t e10;
    if (decimal_parts(s, n, 1, digits, &nd, &e10, &trunc, &negative) != 0) {
        *why = "is not a number";
        return -1;
    }
    double d;
    if (cp_decimal_to_binary(digits, nd, e10, trunc, bits, &d) != 0) {
        *why = bits == 53 ? "is out of range for DOUBLE" : "is out of range for FLOAT";
        return -1;
    }
    *out = negative ? -d : d;
    return 0;
}

int cp_parse_double(const uint8_t *s, size_t n, double *out, const char **why) {
    return parse_binary(s, n, 53, out, why);
}

int cp_parse_float(const uint8_t *s, size_t n, float *out, const char **why) {
    double d;
    if (parse_binary(s, n, 24, &d, why) != 0) return -1;
    *out = (float)d; /* exact: d already holds the correctly rounded float value */
    return 0;
}
