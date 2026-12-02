/* JSON tests, included by test_main.c (they use its CHECK, sink and host helpers). */

static void expect_debug(const char *text, size_t n, const char *want) {
    cp_buf b = {0};
    cp_debug_str(&b, (const uint8_t *)text, n);
    cp_buf_byte(&b, 0);
    CHECK(strcmp((const char *)b.data, want) == 0);
    if (strcmp((const char *)b.data, want) != 0) fprintf(stderr, "  got %s, want %s\n", b.data, want);
    cp_buf_free(&b);
}

/* Rust's {:?} of strings, as printed by rustc 1.97 */
static void test_debug_format(void) {
    expect_debug("a\xcc\x81" "b", 4, "\"a\\u{301}b\"");
    expect_debug("\xcc\x81" "ab", 4, "\"\\u{301}ab\"");
    expect_debug("x\0y\x01z\x7f", 6, "\"x\\0y\\u{1}z\\u{7f}\"");
    expect_debug("soft\xc2\xad" "hyphen", 12, "\"soft\\u{ad}hyphen\"");
    expect_debug("zw\xe2\x80\x8bsp", 7, "\"zw\\u{200b}sp\"");
    expect_debug("tab\tq\"b\\", 8, "\"tab\\tq\\\"b\\\\\"");
    expect_debug("\xf0\x9f\x98\x80\xef\xb8\x8f", 7, "\"\xf0\x9f\x98\x80\\u{fe0f}\"");
    expect_debug("\xc2\xa0nb\r\n", 6, "\"\\u{a0}nb\\r\\n\"");
    expect_debug("caf\xc3\xa9 \xe2\x82\xac", 9, "\"caf\xc3\xa9 \xe2\x82\xac\"");
    expect_debug("bad\xff!", 5, "\"bad\xef\xbf\xbd!\""); /* invalid UTF-8 as U+FFFD, like from_utf8_lossy */
    expect_debug("", 0, "\"\"");
    cp_buf b = {0};
    char sixty[61], more[62];
    memset(sixty, 'x', 60);
    sixty[60] = 0;
    memset(more, 'x', 61);
    more[61] = 0;
    cp_preview(&b, (const uint8_t *)sixty, 60);
    cp_buf_byte(&b, 0);
    CHECK(b.len == 63 && b.data[0] == '"' && b.data[61] == '"');
    b.len = 0;
    cp_preview(&b, (const uint8_t *)more, 61);
    cp_buf_byte(&b, 0);
    CHECK(b.len == 66 && memcmp(b.data + 61, "\"\xe2\x80\xa6", 4) == 0);
    b.len = 0;
    cp_json_str(&b, (const uint8_t *)"a\"\\\n\r\t\b\f\x01\x7f", 10);
    cp_buf_byte(&b, 0);
    CHECK(strcmp((const char *)b.data, "\"a\\\"\\\\\\n\\r\\t\\b\\f\\u0001\x7f\"") == 0);
    cp_buf_free(&b);
}

static cp_options json_options(int64_t max_rows, const cp_column_spec *schema, int schema_count) {
    cp_options o = options_of(0, max_rows, schema, schema_count);
    o.delimiter = 0;
    return o;
}

static int convert_json_with(const char *json, size_t n, const cp_options *o, char *msg, size_t cap, sink *s) {
    sink_reset(s);
    cp_host h = host_of(s, 0);
    int rc = cp_convert_json((const uint8_t *)json, n, o, &h, msg, cap);
    check_begin(s, rc, msg);
    return rc;
}

/* Converts and checks the outcome: `want` is the message (errors) or a part of the summary (success). */
static void expect_json(const char *json, const cp_column_spec *schema, int nschema, int want_rc, const char *want) {
    char msg[8192];
    sink s = {{0}, -1};
    cp_options o = json_options(0, schema, nschema);
    int rc = convert_json_with(json, strlen(json), &o, msg, sizeof msg, &s);
    int ok = rc == want_rc && (rc == CP_OK ? strstr(msg, want) != NULL : strcmp(msg, want) == 0);
    CHECK(ok);
    if (!ok) fprintf(stderr, "  %s\n  got %d: %s\n  want %d: %s\n", json, rc, msg, want_rc, want);
    if (rc == CP_OK) CHECK(valid_parquet(&s.out));
    cp_buf_free(&s.out);
}

#define JSON_ERROR(json, msg) expect_json(json, NULL, 0, CP_INVALID_INPUT, msg)
#define JSON_OK(json, part) expect_json(json, NULL, 0, CP_OK, part)

/* The Rust engine's messages, word for word (each checked against it with native/csv-parquet-c's differential tests). */
static void test_json_messages(void) {
    JSON_OK("[{\"v\":123456789123456789.123456,\"zip\":\"00501\",\"n\":1,\"when\":\"2025-01-31T10:00:00Z\",\"flag\":true},"
            "{\"v\":null,\"zip\":\"02134\",\"n\":2.5,\"when\":\"2025-01-31T11:00:00+01:00\",\"flag\":false}]",
            "{\"rows\":2,\"rowGroups\":1,\"columns\":[{\"name\":\"v\",\"type\":\"DECIMAL(38,6)\"},{\"name\":\"zip\",\"type\":"
            "\"VARCHAR\"},{\"name\":\"n\",\"type\":\"DECIMAL(18,1)\"},{\"name\":\"when\",\"type\":\"TIMESTAMPTZ\"},{\"name\":"
            "\"flag\",\"type\":\"BOOLEAN\"}]}");
    JSON_OK("{\"id\":1,\"m\":5,\"o\":{\"a\":1.50,\"tags\":[\"x\"]},\"x\":{\"k\":1}}\n{\"id\":2,\"m\":\"five\",\"o\":null,\"x\":7}"
            "\n\n{\"id\":3}",
            "\"columns\":[{\"name\":\"id\",\"type\":\"BIGINT\"},{\"name\":\"m\",\"type\":\"VARCHAR\"},{\"name\":\"o\",\"type\":"
            "\"STRUCT(\\\"a\\\" DECIMAL(18,2), \\\"tags\\\" VARCHAR[])\"},{\"name\":\"x\",\"type\":\"VARCHAR\"}]");
    JSON_OK("{\"e\":[],\"o\":{},\"n\":null,\"l\":[[1],[]]}", "{\"name\":\"e\",\"type\":\"VARCHAR[]\"},{\"name\":\"o\",\"type\":"
            "\"VARCHAR\"},{\"name\":\"n\",\"type\":\"VARCHAR\"},{\"name\":\"l\",\"type\":\"BIGINT[][]\"}");
    JSON_OK("{\"q\\\"k\":1}", "{\"name\":\"q\\\"k\",\"type\":\"BIGINT\"}");
    JSON_OK("{\"s\":{\"a\\\"b\":1}}", "\"type\":\"STRUCT(\\\"a\\\"\\\"b\\\" BIGINT)\"");
    JSON_ERROR("\xef\xbb\xbf[ ]", "the JSON has no fields to infer columns from (an empty array or only empty objects); "
                                 "send X-Parquet-Schema");
    JSON_ERROR("[{\"a\":1},]", "JSON error on line 1 (byte 9): each array element must be an object");
    JSON_ERROR("[{\"a\":1}", "a JSON array upload must end with ']'");
    JSON_ERROR("[1]", "JSON error on line 1 (byte 1): each array element must be an object");
    JSON_ERROR("{\"a\":1,}", "JSON error on line 1 (byte 7): expected a property name");
    JSON_ERROR("{\"a\":NaN}", "JSON error on line 1 (byte 5): invalid JSON number \"\"");
    JSON_ERROR("{\"a\":01}", "JSON error on line 1 (byte 5): invalid JSON number \"01\"");
    JSON_ERROR("{\"a\":-}", "JSON error on line 1 (byte 5): invalid JSON number \"-\"");
    JSON_ERROR("{\"a\":1.5.5}", "JSON error on line 1 (byte 5): invalid JSON number \"1.5.5\"");
    JSON_ERROR("{\"a\":+1}", "JSON error on line 1 (byte 5): invalid JSON number \"+1\"");
    JSON_ERROR("{\"a\":1,\"a\":2}", "JSON error on line 1 (byte 7): duplicate key \"a\" in one object");
    JSON_ERROR("{\"a\\u0001\":1,\"a\\u0001\":2}", "JSON error on line 1 (byte 13): duplicate key \"a\\u{1}\" in one object");
    JSON_ERROR("{\"a\":1}\n{\"A\":2}", "JSON keys \"A\" and another differ only in case; DuckDB column names are "
                                      "case-insensitive");
    JSON_ERROR("{\"o\":{\"x\":1,\"X\":2}}", "JSON keys \"o.X\" and another differ only in case; DuckDB column names are "
                                           "case-insensitive");
    JSON_ERROR("{\"o\":[{\"\":1}]}", "a JSON key under \"o[]\" is empty");
    JSON_ERROR("{\"\":1}", "a JSON key under \"\" is empty");
    JSON_ERROR("{\"a\":\"x\ny\"}", "JSON error on line 1 (byte 6): a control character inside a string must be escaped");
    JSON_ERROR("{\"a\":\"x\\n\ty\"}", "JSON error on line 1 (byte 9): a control character inside a string must be escaped");
    JSON_ERROR("{\"a\":\"x\n", "JSON error on line 1 (byte 5): a string is never closed");
    JSON_ERROR("{\"a\":\"\\ud800\"}", "JSON error on line 1 (byte 12): an unpaired UTF-16 surrogate escape");
    JSON_ERROR("{\"a\":\"\\udc00\"}", "JSON error on line 1 (byte 6): an unpaired UTF-16 surrogate escape");
    JSON_ERROR("{\"a\":\"\\ud800\\u0041\"}", "JSON error on line 1 (byte 12): an unpaired UTF-16 surrogate escape");
    JSON_ERROR("{\"a\":\"\\ud800\\uzz\"}", "JSON error on line 1 (byte 14): bad \\u escape");
    JSON_ERROR("{\"a\":\"\\u12g4\"}", "JSON error on line 1 (byte 8): bad \\u escape");
    JSON_ERROR("{\"a\":\"\\x\"}", "JSON error on line 1 (byte 6): an invalid escape sequence");
    JSON_ERROR("{\"a\":tru}", "JSON error on line 1 (byte 5): invalid literal (expected true, false or null)");
    JSON_ERROR("{\"a\" 1}", "JSON error on line 1 (byte 5): expected ':'");
    JSON_ERROR("{\"a\":1 \"b\":2}", "JSON error on line 1 (byte 7): expected ',' or '}'");
    JSON_ERROR("{\"a\":[1 2]}", "JSON error on line 1 (byte 8): expected ',' or ']'");
    JSON_ERROR("{\"a\":[1,]}", "JSON error on line 1 (byte 8): invalid JSON number \"\"");
    JSON_ERROR("{\"a\":", "JSON error on line 1 (byte 5): expected a value");
    JSON_ERROR("{\"a\":1}\n{\"a\":2,}", "JSON error on line 2 (byte 15): expected a property name");
    JSON_ERROR("{\"a\":1},{\"a\":2}", "JSON error on line 1 (byte 7): expected an object");
    JSON_ERROR("[{\"a\":1} {\"a\":2}]", "JSON error on line 1 (byte 9): expected ',' between records");
    JSON_ERROR("[]", "the JSON has no fields to infer columns from (an empty array or only empty objects); send "
                     "X-Parquet-Schema");
    JSON_ERROR("{}\n{}", "the JSON has no fields to infer columns from (an empty array or only empty objects); send "
                         "X-Parquet-Schema");
    JSON_ERROR("  \n", "the upload is empty");
    JSON_ERROR("\xef\xbb\xbf", "the upload is empty");
    JSON_ERROR("\"x\"", "expected a JSON array of objects or one object per line");
    JSON_ERROR("{\"a\":\"\xff\"}\n[", "the JSON is not valid UTF-8 at line 1 (byte 6)");
    JSON_ERROR("\xef\xbb\xbf{\"a\":1}\n{\"b\":\"\xc3\x28\"}", "the JSON is not valid UTF-8 at line 2 (byte 14)");

    /* nesting: 512 parser levels; 255 Parquet definition levels, the most DuckDB reads */
    char deep[2600];
    size_t n = 0;
    n += (size_t)snprintf(deep, sizeof deep, "{\"a\":");
    for (int i = 0; i < 512; i++) deep[n++] = '[';
    for (int i = 0; i < 512; i++) deep[n++] = ']';
    deep[n++] = '}';
    deep[n] = 0;
    JSON_ERROR(deep, "the JSON nests lists and objects too deeply for Parquet readers (more than 255 levels)");
    n = (size_t)snprintf(deep, sizeof deep, "{\"a\":");
    for (int i = 0; i < 513; i++) deep[n++] = '[';
    for (int i = 0; i < 513; i++) deep[n++] = ']';
    deep[n++] = '}';
    deep[n] = 0;
    JSON_ERROR(deep, "JSON error on line 1 (byte 517): JSON nesting is deeper than 512 levels");
    n = (size_t)snprintf(deep, sizeof deep, "{\"a\":");
    for (int i = 0; i < 127; i++) deep[n++] = '[';
    deep[n++] = '1';
    for (int i = 0; i < 127; i++) deep[n++] = ']';
    deep[n++] = '}';
    deep[n] = 0;
    JSON_OK(deep, "\"rows\":1");

    /* declared schemas */
    cp_column_spec amount[] = {{"id", CP_BIGINT, 0, 0, 0}, {"amount", CP_DECIMAL, 10, 2, 0}};
    expect_json("[{\"amount\":\"12.50\",\"id\":1,\"skip\":{\"x\":[1,{}]}},{\"id\":\"7\"}]", amount, 2, CP_OK,
                "{\"rows\":2,\"rowGroups\":1,\"columns\":[{\"name\":\"id\",\"type\":\"BIGINT\"},{\"name\":\"amount\",\"type\":"
                "\"DECIMAL(10,2)\"}]}");
    expect_json("[{\"amount\":1.234}]", amount, 2, CP_INVALID_INPUT,
                "JSON error on line 1 (byte 11): field \"amount\": value \"1.234\" has more decimal places than the "
                "column's scale allows; rounding would change it (DECIMAL(10,2))");
    expect_json("[{\"amount\":\"1.234\"}]", amount, 2, CP_INVALID_INPUT,
                "JSON error on line 1 (byte 11): field \"amount\": value \"\\\"1.234\\\"\" has more decimal places than "
                "the column's scale allows; rounding would change it (DECIMAL(10,2))");
    expect_json("{\"id\":true}", amount, 2, CP_INVALID_INPUT,
                "JSON error on line 1 (byte 6): field \"id\": value \"true\" is a boolean");
    expect_json("{\"id\":[1]}", amount, 2, CP_INVALID_INPUT,
                "JSON error on line 1 (byte 6): field \"id\": value \"[1]\" is an object or array");
    expect_json("{\"id\":\"x\"}", amount, 2, CP_INVALID_INPUT,
                "JSON error on line 1 (byte 6): field \"id\": value \"\\\"x\\\"\" is not a number for BIGINT");
    expect_json("{\"id\":1,\"id\":2}", amount, 2, CP_INVALID_INPUT,
                "JSON error on line 1 (byte 8): duplicate key in one object");
    expect_json("{\"x\":1,\"x\":2,\"id\":3}", amount, 2, CP_OK, "\"rows\":1");
    expect_json("{\"id\":{\"a\":1,}}", amount, 2, CP_INVALID_INPUT,
                "JSON error on line 1 (byte 13): field \"id\": expected a property name");
    expect_json("[]", amount, 2, CP_OK, "{\"rows\":0,\"rowGroups\":0,");
    cp_column_spec flags[] = {{"b", CP_BOOLEAN, 0, 0, 0}, {"d", CP_DATE, 0, 0, 0}, {"t", CP_VARCHAR, 0, 0, 0}};
    expect_json("{\"b\":\"yes\",\"d\":\" 2025-01-31 \",\"t\":{\"k\": [1, 2]}}\n{\"b\":1}", flags, 3, CP_INVALID_INPUT,
                "JSON error on line 2 (byte 54): field \"b\": value \"1\" is a number");
    expect_json("{\"d\":\"2025-02-30\"}", flags, 3, CP_INVALID_INPUT,
                "JSON error on line 1 (byte 5): field \"d\": value \"\\\"2025-02-30\\\"\" is not an ISO date (YYYY-MM-DD)");

    /* options */
    char msg[256];
    sink s = {{0}, -1};
    cp_options o = json_options(0, NULL, 0);
    o.delimiter = ';';
    CHECK(convert_json_with("{\"a\":1}", 7, &o, msg, sizeof msg, &s) == CP_BAD_OPTIONS &&
          strcmp(msg, "a delimiter only applies to CSV") == 0);
    o = json_options(0, amount, 2);
    o.schema_mode = CP_SCHEMA_EXPECTED;
    CHECK(convert_json_with("{\"a\":1}", 7, &o, msg, sizeof msg, &s) == CP_BAD_OPTIONS &&
          strcmp(msg, "an expected schema only applies to CSV") == 0);
    cp_buf_free(&s.out);
}

/* ---- the block scan against a byte-at-a-time reference of the same rule ---- */
static size_t reference_bounds(const uint8_t *d, size_t start, size_t end, size_t target, size_t *out, size_t cap) {
    size_t nb = 0;
    out[nb++] = start;
    if (end - start > target) {
        int in = 0, escaped = 0;
        long depth = 0;
        size_t next = start + target;
        for (size_t i = start; i < end; i++) {
            uint8_t b = d[i];
            int was = escaped;
            escaped = b == '\\' && !was; /* runs of backslashes escape in pairs; an escaped quote is not one */
            if (b == '"' && !was) {
                in = !in;
                continue;
            }
            if (in) continue;
            if (b == '{' || b == '[') depth++;
            if (b == '}' || b == ']') {
                depth--;
                if (depth == 0 && i + 1 >= next && i + 1 < end && nb + 1 < cap) {
                    out[nb++] = i + 1;
                    next = i + 1 + target;
                }
            }
        }
    }
    out[nb++] = end;
    return nb;
}

static uint64_t json_rng = 0x9E3779B97F4A7C15ull;
static uint64_t json_random(void) {
    json_rng ^= json_rng << 13;
    json_rng ^= json_rng >> 7;
    json_rng ^= json_rng << 17;
    return json_rng;
}

static void test_json_scan(void) {
    static const char alphabet[] = "{}[]\"\\\\\\,: ax1";
    enum { CAP = 4096 };
    size_t *want = (size_t *)malloc(CAP * sizeof(size_t)), *got = (size_t *)malloc(CAP * sizeof(size_t));
    uint8_t *d = (uint8_t *)malloc(4000);
    for (int round = 0; round < 3000; round++) {
        size_t len = 1 + (size_t)(json_random() % 3999);
        for (size_t i = 0; i < len; i++) d[i] = (uint8_t)alphabet[json_random() % (sizeof alphabet - 1)];
        /* mostly balanced records, so that boundaries exist */
        if (round % 2) {
            for (size_t i = 0; i + 8 < len; i += 8 + json_random() % 40) memcpy(d + i, "{\"k\":[]}", 8);
        }
        size_t start = json_random() % 3, target = 1 + json_random() % 200;
        if (start >= len) start = 0;
        size_t block = 64 * (1 + json_random() % 4);
        size_t nw = reference_bounds(d, start, len, target, want, CAP);
        size_t ng = cp_testing_json_bounds(d, start, len, target, block, got, CAP);
        int same = nw == ng && memcmp(want, got, nw * sizeof(size_t)) == 0;
        CHECK(same);
        if (!same) {
            fprintf(stderr, "  scan differs: len %zu start %zu target %zu block %zu: %zu vs %zu bounds\n", len, start,
                    target, block, nw, ng);
            for (size_t i = 0; i < nw || i < ng; i++)
                fprintf(stderr, "    %zu: %zu %zu\n", i, i < nw ? want[i] : 0, i < ng ? got[i] : 0);
            break;
        }
    }
    free(want);
    free(got);
    free(d);
}

/* ---- chunking never changes the outcome: tiny chunks and blocks give the same message and rows ---- */
static void random_json(cp_buf *b) {
    static const char *values[] = {"1", "-2.50", "1e5", "\"x\"", "\"2025-01-31\"", "true", "null", "[]", "[1,2]",
                                   "{\"k\":1}", "{\"k\":[{\"z\":null}]}", "\"a\\\"b\\\\c\"", "\"\\u00e9\"", "{}",
                                   "12345678901234567890", "\"12:30:00\"", "[[\"q\"],[]]"};
    static const char *keys[] = {"a", "b", "c", "A", "k"};
    int array = json_random() % 2;
    int records = (int)(json_random() % 30);
    b->len = 0;
    if (array) cp_buf_byte(b, '[');
    for (int r = 0; r < records; r++) {
        if (r) cp_buf_put(b, array ? ",\n" : "\n", array ? 2 : 1);
        cp_buf_byte(b, '{');
        int fields = (int)(json_random() % 4), used = 0;
        for (int f = 0; f < fields; f++) {
            int k = (int)(json_random() % 3);
            if (used & (1 << k)) continue;
            used |= 1 << k;
            if (f) cp_buf_byte(b, ',');
            cp_buf_byte(b, '"');
            cp_buf_put(b, keys[k], 1);
            cp_buf_put(b, "\": ", 3);
            const char *v = values[json_random() % (sizeof values / sizeof values[0])];
            cp_buf_put(b, v, strlen(v));
        }
        cp_buf_byte(b, '}');
    }
    if (array) cp_buf_byte(b, ']');
    /* sometimes break it */
    if (b->len && json_random() % 3 == 0) {
        size_t at = json_random() % b->len;
        b->data[at] = (uint8_t)"{}[]\",:\\x \x01"[json_random() % 12];
    }
}

static void test_json_chunking(void) {
    cp_buf doc = {0};
    char whole[8192], chunked[8192];
    sink s = {{0}, -1};
    for (int round = 0; round < 1500; round++) {
        random_json(&doc);
        cp_options o = json_options(1 + (int64_t)(json_random() % 4), NULL, 0);
        cp_testing_json_target = 0;
        cp_testing_json_block = 0;
        int rw = convert_json_with((const char *)doc.data, doc.len, &o, whole, sizeof whole, &s);
        cp_buf_free(&s.out);
        cp_testing_json_target = 1 + (size_t)(json_random() % 64);
        cp_testing_json_block = 64 * (1 + (size_t)(json_random() % 3));
        int rc = convert_json_with((const char *)doc.data, doc.len, &o, chunked, sizeof chunked, &s);
        if (rc == CP_OK) CHECK(valid_parquet(&s.out));
        cp_buf_free(&s.out);
        strip_row_groups(whole);
        strip_row_groups(chunked);
        int same = rw == rc && strcmp(whole, chunked) == 0;
        CHECK(same);
        if (!same) {
            fprintf(stderr, "  chunking changed the outcome of %.*s\n  whole %d %s\n  chunked %d %s\n", (int)doc.len,
                    (const char *)doc.data, rw, whole, rc, chunked);
            break;
        }
    }
    cp_testing_json_target = 0;
    cp_testing_json_block = 0;
    cp_buf_free(&doc);
}

/* ---- the host: write failures, cancellation, and conversions on several threads at once ---- */
static void test_json_host(void) {
    cp_buf doc = {0};
    cp_buf_byte(&doc, '[');
    for (int r = 0; r < 30000; r++) {
        char line[96];
        int n = snprintf(line, sizeof line, "%s{\"id\":%d,\"tags\":[\"t%d\"],\"o\":{\"v\":%d.%02d}}", r ? "," : "", r,
                         r % 7, r, r % 100);
        cp_buf_put(&doc, line, (size_t)n);
    }
    cp_buf_byte(&doc, ']');
    char msg[512];
    cp_options o = json_options(1000, NULL, 0);
    cp_testing_json_target = 20000; /* many chunks */
    sink s = {{0}, 3};              /* the fourth write fails */
    sink_reset(&s);
    s.fail_after = 3;
    cp_host h = host_of(&s, 0);
    CHECK(cp_convert_json(doc.data, doc.len, &o, &h, msg, sizeof msg) == CP_INTERNAL &&
          strstr(msg, "could not write"));
    cp_buf_free(&s.out);
    s.fail_after = -1;
    for (int after = 0; after < 4; after++) {
        sink_reset(&s);
        h = host_of(&s, 1);
        cancel_after = after;
        int rc = cp_convert_json(doc.data, doc.len, &o, &h, msg, sizeof msg);
        CHECK(rc == CP_CANCELLED || rc == CP_OK);
        cp_buf_free(&s.out);
        cp_buf_free(&s.columns);
    }
    sink_reset(&s);
    int rc = convert_json_with((const char *)doc.data, doc.len, &o, msg, sizeof msg, &s);
    CHECK(rc == CP_OK && strstr(msg, "{\"rows\":30000,\"rowGroups\":") && valid_parquet(&s.out));
    CHECK(strstr(msg, "{\"name\":\"o\",\"type\":\"STRUCT(\\\"v\\\" DECIMAL(18,2))\"}") != NULL);
    cp_buf_free(&s.out);
    cp_testing_json_target = 0;
    cp_buf_free(&doc);
}

typedef struct json_case {
    cp_buf doc;
    int index, rc;
    char msg[512];
    size_t out_len;
} json_case;

static void *convert_json_concurrently(void *arg) {
    json_case *k = (json_case *)arg;
    sink s = {{0}, -1};
    cp_options o = json_options(5000, NULL, 0);
    k->rc = convert_json_with((const char *)k->doc.data, k->doc.len, &o, k->msg, sizeof k->msg, &s);
    k->out_len = valid_parquet(&s.out) ? s.out.len : 0;
    cp_buf_free(&s.out);
    return NULL;
}

static void test_json_concurrent(void) {
    enum { N = 5 };
    json_case cases[N];
    pthread_t threads[N];
    for (int i = 0; i < N; i++) {
        memset(&cases[i], 0, sizeof cases[i]);
        cases[i].index = i;
        for (int r = 0; r < 20000 + 3000 * i; r++) {
            char line[96];
            int n = snprintf(line, sizeof line, "{\"t\":\"t%d\",\"v\":%d.%02d,\"l\":[%d,null]}\n", i, r, r % 100, r);
            cp_buf_put(&cases[i].doc, line, (size_t)n);
        }
        if (i == N - 1) cp_buf_put(&cases[i].doc, "{\"t\":1,}\n", 9);
    }
    for (int i = 0; i < N; i++) pthread_create(&threads[i], NULL, convert_json_concurrently, &cases[i]);
    for (int i = 0; i < N; i++) pthread_join(threads[i], NULL);
    for (int i = 0; i < N; i++) {
        char rows[64];
        snprintf(rows, sizeof rows, "\"rows\":%d", 20000 + 3000 * i);
        if (i < N - 1) {
            CHECK(cases[i].rc == CP_OK && cases[i].out_len > 0 && strstr(cases[i].msg, rows) &&
                  strstr(cases[i].msg, "{\"name\":\"l\",\"type\":\"BIGINT[]\"}"));
        } else {
            CHECK(cases[i].rc == CP_INVALID_INPUT && strstr(cases[i].msg, "expected a property name"));
        }
        cp_buf_free(&cases[i].doc);
    }
}

static void test_json(void) {
    test_debug_format();
    test_json_messages();
    test_json_scan();
    test_json_chunking();
    test_json_host();
    test_json_concurrent();
}
