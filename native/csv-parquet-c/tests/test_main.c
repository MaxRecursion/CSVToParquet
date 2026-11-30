/*
 * Unit tests for csvparquet, built with AddressSanitizer and UndefinedBehaviorSanitizer (./build.sh test).
 *
 * `test_csvparquet --double` and `--float` read one literal per line on stdin and print the parsed bits in hex, so a
 * script can compare the exact conversion with an independent reference.
 */
#include <inttypes.h>
#include <math.h>
#include <stdio.h>

#include "cp.h"

static int failures = 0, checks = 0;
#define CHECK(cond)                                                                                                    \
    do {                                                                                                               \
        checks++;                                                                                                      \
        if (!(cond)) {                                                                                                 \
            failures++;                                                                                                \
            fprintf(stderr, "%s:%d: CHECK failed: %s\n", __FILE__, __LINE__, #cond);                                  \
        }                                                                                                              \
    } while (0)

static cp_type infer(const char *const *values, size_t n) {
    cp_infer s;
    cp_infer_init(&s);
    for (size_t i = 0; i < n; i++) cp_infer_text(&s, (const uint8_t *)values[i], strlen(values[i]));
    return cp_infer_finish(&s);
}
#define INFER(...) infer((const char *const[]){__VA_ARGS__}, sizeof((const char *const[]){__VA_ARGS__}) / sizeof(char *))
#define IS(t, k, p, s) ((t).kind == (k) && (t).precision == (p) && (t).scale == (s))

static void test_inference(void) {
    CHECK(IS(INFER("00501", "02134"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("1", "007"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("+14155551234"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER(" 42", "7"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("0x1F"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("NaN", "1.5"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER(".5"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("5."), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("1", "-2", "0", "-0"), CP_BIGINT, 0, 0));
    CHECK(IS(INFER("9223372036854775807", "-9223372036854775808"), CP_BIGINT, 0, 0));
    CHECK(IS(INFER("9223372036854775808"), CP_DECIMAL, 38, 0));
    CHECK(IS(INFER("12345678901234567890123456789012345678"), CP_DECIMAL, 38, 0));
    CHECK(IS(INFER("123456789012345678901234567890123456789"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("1200.05", "0.10", "-0.30", "19"), CP_DECIMAL, 18, 2));
    CHECK(IS(INFER("123456789.123456789"), CP_DECIMAL, 18, 9));
    CHECK(IS(INFER("1234567890123.123456"), CP_DECIMAL, 38, 6));
    CHECK(IS(INFER("1e5", "2.5E-3", "7"), CP_DOUBLE, 0, 0));
    CHECK(IS(INFER("1e5", "1.23456789012345678"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("123456789012345678901234567890", "0.123456789"), CP_VARCHAR, 0, 0));
    /* scientific notation: at most 15 significant digits, normal range */
    CHECK(IS(INFER("1.5e300", "1.50000000000000000e3"), CP_DOUBLE, 0, 0));
    CHECK(IS(INFER("1.23456789012345678901e5"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("1e-400"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("1e-310"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("1e309"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("0e0", "1e5"), CP_DOUBLE, 0, 0));
    CHECK(IS(INFER("2025-01-31", "2024-02-29"), CP_DATE, 0, 0));
    CHECK(IS(INFER("2025-01-31", "2025-02-30"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("2023-02-29"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("01/31/2025"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("2025-01-31 10:00:00", "2025-01-31T23:59:59.5", "2025-02-01"), CP_TIMESTAMP, 0, 0));
    CHECK(IS(INFER("2025-01-31 10:00:00.123456789"), CP_TIMESTAMP_NS, 0, 0));
    /* DuckDB reads INT64_MAX and -INT64_MAX nanoseconds as +/-infinity, so those instants are out of range */
    CHECK(IS(INFER("2262-04-11 23:47:16.854775806", "1677-09-21 00:12:44.000000001"), CP_TIMESTAMP_NS, 0, 0));
    CHECK(IS(INFER("2262-04-11 23:47:16.854775807"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("1677-09-21 00:12:43.145224193"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("1677-09-21 00:12:43.145224192"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("2025-01-31T10:00:00Z", "2025-01-31T10:00:00+05:30", "2025-01-31T10:00:00-0800"), CP_TIMESTAMPTZ, 0, 0));
    CHECK(IS(INFER("2025-01-31T10:00:00Z", "2025-01-31T10:00:00"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("2025-01-31T10:00:00.123456789Z"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("10:30:00", "23:59:59.25", "23:59:59.5"), CP_TIME, 0, 0));
    CHECK(IS(INFER("24:00:00"), CP_VARCHAR, 0, 0));
    CHECK(IS(INFER("true", "FALSE"), CP_BOOLEAN, 0, 0));
    CHECK(IS(infer(NULL, 0), CP_VARCHAR, 0, 0));
    /* a late decimal decides, not a sample */
    cp_infer s;
    cp_infer_init(&s);
    char buf[32];
    for (int i = 0; i < 50000; i++) {
        snprintf(buf, sizeof buf, "%d", i);
        cp_infer_text(&s, (const uint8_t *)buf, strlen(buf));
    }
    cp_infer_text(&s, (const uint8_t *)"12.5", 4);
    cp_type t = cp_infer_finish(&s);
    CHECK(IS(t, CP_DECIMAL, 18, 1));
}

static int dec(const char *s, int p, int sc, cp_i128 *out) {
    const char *why;
    return cp_parse_decimal((const uint8_t *)s, strlen(s), p, sc, out, &why);
}

static void test_decimals(void) {
    cp_i128 v;
    CHECK(dec("1200.05", 18, 2, &v) == 0 && v.lo == 120005 && v.hi == 0);
    CHECK(dec("1200.5", 18, 2, &v) == 0 && v.lo == 120050);
    CHECK(dec("-0.30", 18, 2, &v) == 0 && (int64_t)v.lo == -30 && v.hi == UINT64_MAX);
    CHECK(dec("1.2500", 18, 2, &v) == 0 && v.lo == 125);
    CHECK(dec("1.235", 18, 2, &v) != 0);
    CHECK(dec("1.5e3", 18, 0, &v) == 0 && v.lo == 1500);
    CHECK(dec("1.5e-3", 18, 2, &v) != 0);
    CHECK(dec("99999999999999999999999999999999999999", 38, 0, &v) == 0 && v.hi == 0x4b3b4ca85a86c47aull &&
          v.lo == 0x098a223fffffffffull);
    CHECK(dec("100000000000000000000000000000000000000", 38, 0, &v) != 0);
    CHECK(dec("-99999999999999999999999999999999999999", 38, 0, &v) == 0 && v.hi == ~0x4b3b4ca85a86c47aull);
    CHECK(dec("12.5", 3, 2, &v) != 0);
    CHECK(dec("abc", 18, 2, &v) != 0);
    CHECK(dec("", 18, 2, &v) != 0);
    CHECK(dec(" +7 ", 18, 0, &v) == 0 && v.lo == 7);
    CHECK(dec(".5", 18, 1, &v) == 0 && v.lo == 5);
    int64_t x;
    const char *why;
    CHECK(cp_parse_integer((const uint8_t *)"-9223372036854775808", 20, INT64_MIN, INT64_MAX, &x, &why) == 0 &&
          x == INT64_MIN);
    CHECK(cp_parse_integer((const uint8_t *)"9223372036854775808", 19, INT64_MIN, INT64_MAX, &x, &why) != 0);
    CHECK(cp_parse_integer((const uint8_t *)"128", 3, INT8_MIN, INT8_MAX, &x, &why) != 0);
    CHECK(cp_parse_integer((const uint8_t *)"5.0", 3, INT32_MIN, INT32_MAX, &x, &why) == 0 && x == 5);
    CHECK(cp_parse_integer((const uint8_t *)"5.5", 3, INT32_MIN, INT32_MAX, &x, &why) != 0);
}

static uint64_t bits_of(double d) {
    uint64_t b;
    memcpy(&b, &d, 8);
    return b;
}

static int dbl(const char *s, uint64_t expected_bits) {
    double d;
    const char *why;
    if (cp_parse_double((const uint8_t *)s, strlen(s), &d, &why) != 0) return 0;
    if (bits_of(d) != expected_bits) {
        fprintf(stderr, "  %s -> %016" PRIx64 ", expected %016" PRIx64 "\n", s, bits_of(d), expected_bits);
        return 0;
    }
    return 1;
}

static void test_doubles(void) {
    CHECK(dbl("0.1", 0x3fb999999999999aull));
    CHECK(dbl("1e23", 0x44b52d02c7e14af6ull)); /* 9.999999999999999e22 */
    CHECK(dbl("2.2250738585072011e-308", 0x000fffffffffffffull));
    CHECK(dbl("2.2250738585072014e-308", 0x0010000000000000ull));
    CHECK(dbl("4.9e-324", 0x0000000000000001ull));
    CHECK(dbl("2.4703282292062327e-324", 0x0000000000000000ull));
    CHECK(dbl("2.4703282292062328e-324", 0x0000000000000001ull));
    CHECK(dbl("1.7976931348623157e308", 0x7fefffffffffffffull));
    CHECK(dbl("9007199254740993", 0x4340000000000000ull)); /* 2^53 + 1 rounds to even */
    CHECK(dbl("9007199254740995", 0x4340000000000002ull));
    CHECK(dbl("123456789012345678901234567890e-10", 0x43e56a95319d63e1ull));
    CHECK(dbl("-0", 0x8000000000000000ull));
    CHECK(dbl("  1.5  ", 0x3ff8000000000000ull));
    CHECK(dbl("+.5", 0x3fe0000000000000ull));
    CHECK(dbl("5.", 0x4014000000000000ull));
    CHECK(dbl("1e-400", 0));
    double d;
    const char *why;
    CHECK(cp_parse_double((const uint8_t *)"1.7976931348623159e308", 22, &d, &why) != 0);
    CHECK(cp_parse_double((const uint8_t *)"1e400", 5, &d, &why) != 0);
    CHECK(cp_parse_double((const uint8_t *)"inf", 3, &d, &why) == 0 && isinf(d) && d > 0);
    CHECK(cp_parse_double((const uint8_t *)"-Infinity", 9, &d, &why) == 0 && isinf(d) && d < 0);
    CHECK(cp_parse_double((const uint8_t *)"NaN", 3, &d, &why) == 0 && isnan(d));
    CHECK(cp_parse_double((const uint8_t *)".", 1, &d, &why) != 0);
    CHECK(cp_parse_double((const uint8_t *)"1e", 2, &d, &why) != 0);
    CHECK(cp_parse_double((const uint8_t *)"0x10", 4, &d, &why) != 0);
    float f;
    CHECK(cp_parse_float((const uint8_t *)"0.1", 3, &f, &why) == 0 && f == 0.1f);
    CHECK(cp_parse_float((const uint8_t *)"3.4028235e38", 12, &f, &why) == 0 && f == 3.4028235e38f);
    CHECK(cp_parse_float((const uint8_t *)"3.5e38", 6, &f, &why) != 0);
    /* 1 + 2^-24 = 1.000000059604644775390625 is the midpoint between 1 and the next float */
    CHECK(cp_parse_float((const uint8_t *)"1.00000005960464477539062499", 28, &f, &why) == 0 && f == 1.0f);
    CHECK(cp_parse_float((const uint8_t *)"1.00000005960464477539062501", 28, &f, &why) == 0 && f == 1.00000011920928955078125f);
}

static void test_temporal(void) {
    int32_t days;
    CHECK(cp_parse_date((const uint8_t *)"1970-01-01", 10, &days) == 0 && days == 0);
    CHECK(cp_parse_date((const uint8_t *)"0001-01-01", 10, &days) == 0 && days == -719162);
    CHECK(cp_parse_date((const uint8_t *)"9999-12-31", 10, &days) == 0 && days == 2932896);
    CHECK(cp_parse_date((const uint8_t *)"2000-02-29", 10, &days) == 0 && days == 11016);
    CHECK(cp_parse_date((const uint8_t *)"1900-02-29", 10, &days) != 0);
    cp_timestamp t;
    int64_t v;
    CHECK(cp_parse_timestamp((const uint8_t *)"2025-01-31T10:00:00+05:30", 25, &t) == 0 && t.seconds == 1738297800);
    CHECK(cp_parse_timestamp((const uint8_t *)"1970-01-01 00:00:00.000000001", 29, &t) == 0);
    CHECK(cp_timestamp_nanos(&t, &v) == 0 && v == 1);
    CHECK(cp_timestamp_micros(&t, &v) != 0);
    CHECK(cp_parse_timestamp((const uint8_t *)"9999-12-31 23:59:59", 19, &t) == 0 && cp_timestamp_nanos(&t, &v) != 0);
    int64_t nanos;
    int frac;
    CHECK(cp_parse_time((const uint8_t *)"23:59:59.123456789", 18, &nanos, &frac) == 0 && frac == 9);
    CHECK(cp_parse_time((const uint8_t *)"23:59:59.1234567890", 19, &nanos, &frac) != 0);
}

static void test_utf8(void) {
    CHECK(cp_utf8_valid_prefix((const uint8_t *)"caf\xc3\xa9 \xf0\x9f\x98\x80", 10) == 10);
    CHECK(cp_utf8_valid_prefix((const uint8_t *)"ab\xff", 3) == 2);
    CHECK(cp_utf8_valid_prefix((const uint8_t *)"\xed\xa0\x80", 3) == 0); /* surrogate */
    CHECK(cp_utf8_valid_prefix((const uint8_t *)"\xc0\xaf", 2) == 0);     /* overlong */
    CHECK(cp_utf8_valid_prefix((const uint8_t *)"\xf4\x90\x80\x80", 4) == 0);
    CHECK(cp_utf8_valid_prefix((const uint8_t *)"abcdefghijklmnop\xe2\x82", 18) == 16);
}

/* ---- whole conversions ---- */
typedef struct sink {
    cp_buf out;
    int fail_after;
} sink;

static int32_t CP_CALL write_sink(void *ctx, const uint8_t *data, size_t n) {
    sink *s = (sink *)ctx;
    if (s->fail_after == 0) return -1;
    if (s->fail_after > 0) s->fail_after--;
    cp_buf_put(&s->out, data, n);
    return s->out.failed ? -1 : 0;
}

static int cancel_after;
static int32_t CP_CALL cancel_fn(void *ctx) {
    (void)ctx;
    return cancel_after-- <= 0;
}

static int convert(const char *csv, size_t n, int threads, int64_t max_rows, const cp_column_spec *schema,
                   int schema_count, char *msg, size_t cap, sink *s) {
    cp_options o;
    memset(&o, 0, sizeof o);
    o.struct_size = (int32_t)sizeof o;
    o.zstd_level = 3;
    o.delimiter = ',';
    o.threads = threads;
    o.max_row_group_rows = max_rows;
    o.schema_count = schema_count;
    o.schema = schema;
    memset(&s->out, 0, sizeof s->out);
    return cp_convert_csv((const uint8_t *)csv, n, &o, write_sink, s, NULL, NULL, msg, cap);
}

static int valid_parquet(const cp_buf *b) {
    if (b->len < 12 || memcmp(b->data, "PAR1", 4) || memcmp(b->data + b->len - 4, "PAR1", 4)) return 0;
    uint32_t footer = (uint32_t)b->data[b->len - 8] | ((uint32_t)b->data[b->len - 7] << 8) |
                      ((uint32_t)b->data[b->len - 6] << 16) | ((uint32_t)b->data[b->len - 5] << 24);
    return footer > 0 && footer < b->len - 8;
}

static void expect_error(const char *csv, const char *needle) {
    char msg[CP_MSG];
    sink s = {{0}, -1};
    int rc = convert(csv, strlen(csv), 2, 0, NULL, 0, msg, sizeof msg, &s);
    cp_buf_free(&s.out);
    if (rc == CP_OK || !strstr(msg, needle)) {
        failures++;
        fprintf(stderr, "expected an error containing \"%s\", got %d: %s\n", needle, rc, msg);
    }
    checks++;
}

static void test_conversions(void) {
    char msg[4096];
    sink s = {{0}, -1};
    const char *csv = "id,amount,zip,note\n1,1.50,00501,\"a, \"\"b\"\"\"\n2,,02134,\n3,-2.25,,\"\"\n";
    for (int threads = 1; threads <= 4; threads++) {
        int rc = convert(csv, strlen(csv), threads, 0, NULL, 0, msg, sizeof msg, &s);
        CHECK(rc == CP_OK);
        CHECK(valid_parquet(&s.out));
        CHECK(strstr(msg, "\"rows\":3") && strstr(msg, "DECIMAL(18,2)") && strstr(msg, "\"zip\",\"type\":\"VARCHAR\""));
        cp_buf_free(&s.out);
    }

    /* many chunks and row groups with quoted newlines and a late decimal */
    size_t cap = 0, len = 0;
    char *big = NULL;
    for (int i = 0; i < 300000; i++) {
        char line[128];
        int k = snprintf(line, sizeof line, "%d,%d.%02d,\"multi\nline \"\"%d\"\"\",%05d\n", i, i / 7, i % 100, i, i % 99999);
        big = (char *)cp_grow_array(big, &cap, len + (size_t)k + 64, 1);
        if (len == 0) {
            memcpy(big, "id,amount,text,zip\n", 19);
            len = 19;
        }
        memcpy(big + len, line, (size_t)k);
        len += (size_t)k;
    }
    memcpy(big + len, "300000,12.5,late,007\n", 21);
    len += 21;
    for (int threads = 1; threads <= 8; threads *= 2) {
        int rc = convert(big, len, threads, 50000, NULL, 0, msg, sizeof msg, &s);
        CHECK(rc == CP_OK);
        CHECK(valid_parquet(&s.out));
        CHECK(strstr(msg, "\"rows\":300001") && strstr(msg, "\"amount\",\"type\":\"DECIMAL(18,2)\"") &&
              strstr(msg, "\"zip\",\"type\":\"VARCHAR\""));
        cp_buf_free(&s.out);
    }

    /* cancellation at many points, and failing writes, leave nothing behind (checked by ASan) */
    for (int when = 0; when < 6; when++) {
        cp_options o;
        memset(&o, 0, sizeof o);
        o.struct_size = (int32_t)sizeof o;
        o.zstd_level = 3;
        o.delimiter = ',';
        o.threads = 4;
        o.max_row_group_rows = 1000;
        sink c = {{0}, -1};
        cancel_after = when;
        int rc = cp_convert_csv((const uint8_t *)big, len, &o, write_sink, &c, cancel_fn, NULL, msg, sizeof msg);
        CHECK(rc == CP_CANCELLED || rc == CP_OK);
        cp_buf_free(&c.out);
        sink w = {{0}, when};
        rc = convert(big, len, 4, 1000, NULL, 0, msg, sizeof msg, &w);
        CHECK(rc == CP_INTERNAL);
        cp_buf_free(&w.out);
    }
    /* an error late in the file is reported with its line, whatever the thread count */
    memcpy(big + len, "x,y\n", 4);
    for (int threads = 1; threads <= 8; threads *= 2) {
        int rc = convert(big, len + 4, threads, 0, NULL, 0, msg, sizeof msg, &s);
        CHECK(rc == CP_INVALID_INPUT && strstr(msg, "has 2 fields but the header has 4"));
        cp_buf_free(&s.out);
    }
    free(big);

    /* explicit schema: projection, order and no rounding */
    cp_column_spec schema[2] = {{"amount", CP_DECIMAL, 10, 2, 0}, {"id", CP_INTEGER, 0, 0, 0}};
    const char *with_extra = "id,amount,extra\n1,1.20,x\n";
    CHECK(convert(with_extra, strlen(with_extra), 2, 0, schema, 2, msg, sizeof msg, &s) == CP_OK);
    CHECK(strstr(msg, "[{\"name\":\"amount\",\"type\":\"DECIMAL(10,2)\"},{\"name\":\"id\",\"type\":\"INTEGER\"}]"));
    cp_buf_free(&s.out);
    const char *rounding = "id,amount\n1,1.20\n2,1.235\n";
    CHECK(convert(rounding, strlen(rounding), 2, 0, schema, 2, msg, sizeof msg, &s) == CP_INVALID_INPUT);
    CHECK(strstr(msg, "line 3") && strstr(msg, "1.235") && strstr(msg, "amount"));
    cp_buf_free(&s.out);
    cp_column_spec missing[1] = {{"nope", CP_BIGINT, 0, 0, 0}};
    CHECK(convert(with_extra, strlen(with_extra), 2, 0, missing, 1, msg, sizeof msg, &s) == CP_INVALID_INPUT);
    CHECK(strstr(msg, "nope"));
    cp_buf_free(&s.out);
    cp_column_spec bad[1] = {{"id", CP_DECIMAL, 40, 2, 0}};
    CHECK(convert(with_extra, strlen(with_extra), 2, 0, bad, 1, msg, sizeof msg, &s) == CP_BAD_OPTIONS);
    cp_buf_free(&s.out);

    /* header only, BOM, delimiter */
    CHECK(convert("\xef\xbb\xbfid,name\n", 11, 2, 0, NULL, 0, msg, sizeof msg, &s) == CP_OK && strstr(msg, "\"rows\":0"));
    CHECK(valid_parquet(&s.out));
    cp_buf_free(&s.out);

    expect_error("a,b\n1,2\n3\n", "line 3");
    expect_error("a,b\n1,\"x\n", "never closed");
    expect_error("a,b\n1,b\"c\n", "quote inside an unquoted field");
    expect_error("a,b\n\"x\"y,1\n", "after a closing quote");
    expect_error("a,b\n1,\xff\n", "UTF-8");
    expect_error("a,A\n1,2\n", "repeats");
    expect_error("id,name\r1,a\r2,b\r", "CR alone");
    expect_error("\xff\xfei\x00", "UTF-16");
    expect_error("\n \n", "empty");
    expect_error("a, \n1,2\n", "has no name");
    {
        char nul[] = "a,b\0c\n1,2\n";
        sink t = {{0}, -1};
        int rc = convert(nul, sizeof nul - 1, 2, 0, NULL, 0, msg, sizeof msg, &t);
        CHECK(rc == CP_INVALID_INPUT && strstr(msg, "NUL"));
        cp_buf_free(&t.out);
    }
    /* option validation */
    cp_options o;
    memset(&o, 0, sizeof o);
    o.struct_size = (int32_t)sizeof o;
    o.zstd_level = 23;
    o.delimiter = ',';
    sink t = {{0}, -1};
    CHECK(cp_convert_csv((const uint8_t *)"a\n1\n", 4, &o, write_sink, &t, NULL, NULL, msg, sizeof msg) == CP_BAD_OPTIONS);
    o.zstd_level = 3;
    o.delimiter = '"';
    CHECK(cp_convert_csv((const uint8_t *)"a\n1\n", 4, &o, write_sink, &t, NULL, NULL, msg, sizeof msg) == CP_BAD_OPTIONS);
    CHECK(cp_convert_csv((const uint8_t *)"a\n1\n", 4, NULL, write_sink, &t, NULL, NULL, msg, sizeof msg) == CP_BAD_OPTIONS);
    cp_buf_free(&t.out);
    /* a tiny message buffer is still terminated */
    char tiny[4];
    convert("a,A\n", 4, 1, 0, NULL, 0, tiny, sizeof tiny, &s);
    CHECK(tiny[3] == 0);
    cp_buf_free(&s.out);
}

/* A summary too long for the caller's buffer leaves "columns" out instead of returning truncated JSON. */
static void test_wide_summary(void) {
    cp_buf csv = {0};
    char name[64];
    for (int k = 0; k < 3000; k++) {
        int n = snprintf(name, sizeof name, "%sa_rather_long_column_name_%04d", k ? "," : "", k);
        cp_buf_put(&csv, name, (size_t)n);
    }
    cp_buf_byte(&csv, '\n');
    for (int k = 0; k < 3000; k++) cp_buf_put(&csv, k ? ",1" : "1", k ? 2 : 1);
    cp_buf_byte(&csv, '\n');
    CHECK(!csv.failed);
    static char small[64 * 1024], large[1024 * 1024];
    sink s = {{0}, -1};
    CHECK(convert((const char *)csv.data, csv.len, 2, 0, NULL, 0, small, sizeof small, &s) == CP_OK);
    CHECK(strcmp(small, "{\"rows\":1,\"rowGroups\":1}") == 0);
    CHECK(valid_parquet(&s.out));
    cp_buf_free(&s.out);
    CHECK(convert((const char *)csv.data, csv.len, 2, 0, NULL, 0, large, sizeof large, &s) == CP_OK);
    CHECK(strstr(large, "\"a_rather_long_column_name_2999\",\"type\":\"BIGINT\"}]}") != NULL);
    cp_buf_free(&s.out);
    cp_buf_free(&csv);
}

/* Chunked parsing gives exactly the result of a serial parse: same status, same message, same rows and types. */
static void strip_row_groups(char *m) {
    char *k = strstr(m, ",\"rowGroups\":");
    if (!k) return;
    char *e = k + 13;
    while (*e >= '0' && *e <= '9') e++;
    memmove(k, e, strlen(e) + 1);
}

static void test_chunk_boundaries(void) {
    static const char *const inputs[] = {
        "id,text\n1,\"a\nb\"\n2,\"\"\"\"\n\n3,\"x,\ny\"\n4,plain\n",
        "a,b\r\n1,2\r\n\r\n3,4\r\n5,6",
        "a,b\n1,2\n3,\"never closed\n4,5\n",
        "a,b\n1,2\n3,4\n5\n6,7\n8\n",
        "a,b\n1,2\n3,x\"y\n5,6\n",
        "a,b\n1,\"x\"y\n3,4\n",
        "v\n1\n2\n3\n4\n5\n6\n7\n8\n12.5\n007\n",
        "v\n1\n2\n3\n\xff\n5\n",
        "a\n1\r2\n3\n",
        "t,u\n2025-01-31,1e5\n2025-02-29,2\n2024-02-29,3\n",
        "q\n\"\"\n\"a\"\"\"\n\"\"\"\"\n\n\n\"\n\"\n",
        /* invalid UTF-8 late in the file outranks an earlier syntax or conversion error, however it is chunked */
        "a,b\n1,\"x\"y\n3,4\n5,\xff\n",
        "a,b\n1,2\n3\n5,6\n7,\xc3\n",
        "a,b\n1,2\n3,x\n5,6\n7,8\xe2\x82\n",
    };
    static const cp_column_spec schema[1] = {{"b", CP_INTEGER, 0, 0, 0}};
    char serial[4096], chunked[4096];
    for (size_t i = 0; i < sizeof inputs / sizeof inputs[0]; i++) {
        size_t n = strlen(inputs[i]);
        for (int with_schema = 0; with_schema < 2; with_schema++) {
            sink s = {{0}, -1};
            int expected = convert(inputs[i], n, 1, 0, with_schema ? schema : NULL, with_schema, serial, sizeof serial, &s);
            cp_buf_free(&s.out);
            strip_row_groups(serial);
            for (size_t target = 1; target <= n + 1; target++) {
                for (int threads = 1; threads <= 3; threads += 2) {
                    cp_testing_chunk_target = target;
                    int rc = convert(inputs[i], n, threads, 2, with_schema ? schema : NULL, with_schema, chunked,
                                     sizeof chunked, &s);
                    cp_testing_chunk_target = 0;
                    if (rc == CP_OK) CHECK(valid_parquet(&s.out));
                    cp_buf_free(&s.out);
                    strip_row_groups(chunked);
                    checks++;
                    if (rc != expected || strcmp(serial, chunked)) {
                        failures++;
                        fprintf(stderr, "input %zu, chunks of %zu, %d threads: %d %s\n  serial: %d %s\n", i, target,
                                threads, rc, chunked, expected, serial);
                    }
                }
            }
        }
    }
}

/* Conversions running at the same time share the pool and keep their data apart. */
#include <pthread.h>
typedef struct concurrent_case {
    char *csv;
    size_t len;
    int index;
    int rc;
    char msg[512];
    size_t out_len;
} concurrent_case;

static void *convert_concurrently(void *arg) {
    concurrent_case *k = (concurrent_case *)arg;
    sink s = {{0}, -1};
    k->rc = convert(k->csv, k->len, k->index % 3, 7000, NULL, 0, k->msg, sizeof k->msg, &s);
    k->out_len = valid_parquet(&s.out) ? s.out.len : 0;
    cp_buf_free(&s.out);
    return NULL;
}

static void test_concurrent_conversions(void) {
    CHECK(cp_configure(0) >= 1);
    enum { N = 6 };
    concurrent_case cases[N];
    pthread_t threads[N];
    for (int i = 0; i < N; i++) {
        cp_buf b = {0};
        cp_buf_put(&b, "tag,amount\n", 11);
        for (int r = 0; r < 40000 + 5000 * i; r++) {
            char line[64];
            int n = snprintf(line, sizeof line, "t%d,%d.%02d\n", i, r, r % 100);
            cp_buf_put(&b, line, (size_t)n);
        }
        if (i == N - 1) cp_buf_put(&b, "late\n", 5); /* this one fails on its last line */
        cases[i].csv = (char *)b.data;
        cases[i].len = b.len;
        cases[i].index = i;
    }
    for (int i = 0; i < N; i++) pthread_create(&threads[i], NULL, convert_concurrently, &cases[i]);
    for (int i = 0; i < N; i++) pthread_join(threads[i], NULL);
    for (int i = 0; i < N; i++) {
        char rows[64];
        snprintf(rows, sizeof rows, "\"rows\":%d", 40000 + 5000 * i);
        if (i < N - 1) {
            CHECK(cases[i].rc == CP_OK && cases[i].out_len > 0 && strstr(cases[i].msg, rows) &&
                  strstr(cases[i].msg, "\"amount\",\"type\":\"DECIMAL(18,2)\""));
        } else {
            CHECK(cases[i].rc == CP_INVALID_INPUT && strstr(cases[i].msg, "has 1 fields but the header has 2"));
        }
        free(cases[i].csv);
    }
}

static int parse_lines(int as_float) {
    char line[4096];
    while (fgets(line, sizeof line, stdin)) {
        size_t n = strcspn(line, "\r\n");
        const char *why;
        if (as_float) {
            float f;
            if (cp_parse_float((const uint8_t *)line, n, &f, &why) != 0) {
                puts("error");
            } else {
                uint32_t b;
                memcpy(&b, &f, 4);
                printf("%08" PRIx32 "\n", b);
            }
        } else {
            double d;
            if (cp_parse_double((const uint8_t *)line, n, &d, &why) != 0) {
                puts("error");
            } else {
                printf("%016" PRIx64 "\n", bits_of(d));
            }
        }
    }
    return 0;
}

int main(int argc, char **argv) {
    if (argc > 1 && strcmp(argv[1], "--double") == 0) return parse_lines(0);
    if (argc > 1 && strcmp(argv[1], "--float") == 0) return parse_lines(1);
    test_inference();
    test_decimals();
    test_doubles();
    test_temporal();
    test_utf8();
    test_conversions();
    test_wide_summary();
    test_chunk_boundaries();
    test_concurrent_conversions();
    printf("%d checks, %d failures\n", checks, failures);
    return failures ? 1 : 0;
}
