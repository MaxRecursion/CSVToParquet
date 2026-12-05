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
    cp_column_spec amount[] = {{"id", CP_BIGINT, 0, 0, 0, NULL}, {"amount", CP_DECIMAL, 10, 2, 0, NULL}};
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
    cp_column_spec flags[] = {{"b", CP_BOOLEAN, 0, 0, 0, NULL}, {"d", CP_DATE, 0, 0, 0, NULL}, {"t", CP_VARCHAR, 0, 0, 0, NULL}};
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
    o = json_options(0, amount, 2); /* expected types that do not fit: the result is inference's */
    o.schema_mode = CP_SCHEMA_EXPECTED;
    CHECK(convert_json_with("{\"a\":1}", 7, &o, msg, sizeof msg, &s) == CP_OK &&
          strstr(msg, "\"columns\":[{\"name\":\"a\",\"type\":\"BIGINT\"}]") && s.drops == 0);
    cp_buf_free(&s.out);
    cp_column_spec named[] = {{"amount", 0, 0, 0, 0, "DECIMAL(10,2)"}};
    o = json_options(0, named, 1); /* a type name in an exact schema: scalar types only */
    CHECK(convert_json_with("{\"amount\":1.5}", 14, &o, msg, sizeof msg, &s) == CP_OK &&
          strstr(msg, "\"amount\",\"type\":\"DECIMAL(10,2)\""));
    cp_buf_free(&s.out);
    named[0].type = "STRUCT(\"a\" BIGINT)";
    CHECK(convert_json_with("{\"amount\":1.5}", 14, &o, msg, sizeof msg, &s) == CP_BAD_OPTIONS &&
          strcmp(msg, "schema column \"amount\": unsupported type") == 0);
    named[0].type = "DECIMAL(10, 2)";
    CHECK(convert_json_with("{\"amount\":1.5}", 14, &o, msg, sizeof msg, &s) == CP_BAD_OPTIONS);
    o.schema_mode = CP_SCHEMA_EXPECTED; /* an expected schema naming no type inference gives is ignored */
    CHECK(convert_json_with("{\"amount\":1.5}", 14, &o, msg, sizeof msg, &s) == CP_OK &&
          strstr(msg, "\"amount\",\"type\":\"DECIMAL(18,1)\""));
    cp_buf_free(&s.out);
    o = options_of(0, 0, named, 1); /* type names are for JSON */
    named[0].type = "BIGINT";
    CHECK(convert_with("amount\n1\n", 9, &o, msg, sizeof msg, &s) == CP_BAD_OPTIONS &&
          strcmp(msg, "schema column \"amount\": a type name only applies to JSON") == 0);
    cp_buf_free(&s.out);
    o = json_options(0, NULL, 0);
    o.format = 7;
    cp_session *session = NULL;
    CHECK(cp_session_open(&o, &session, msg, sizeof msg) == CP_BAD_OPTIONS && session == NULL &&
          strcmp(msg, "unknown input format") == 0);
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

/* ---- sessions: fed in pieces, a JSON conversion gives exactly the whole input's status, message and bytes ---- */
static const char *json_unquote(const char *p, char *out, size_t cap) {
    size_t k = 0;
    for (p++; *p != '"'; p++) { /* only the escapes cp_json_str writes */
        char ch = *p;
        if (ch == '\\') {
            switch (*++p) {
            case 'n': ch = '\n'; break;
            case 'r': ch = '\r'; break;
            case 't': ch = '\t'; break;
            case 'b': ch = '\b'; break;
            case 'f': ch = '\f'; break;
            case 'u': {
                unsigned v = 0;
                sscanf(p + 1, "%4x", &v);
                p += 4;
                ch = (char)v;
                break;
            }
            default: ch = *p;
            }
        }
        if (k + 1 < cap) out[k++] = ch;
    }
    out[k] = 0;
    return p + 1;
}

/* A summary's columns as an expected schema, by type name. */
static int json_specs(const char *summary, cp_column_spec *specs, char (*names)[256], char (*types)[1024], int max) {
    const char *p = strstr(summary, "\"columns\":[");
    int n = 0;
    if (!p) return 0;
    for (p += 11; n < max && *p == '{'; n++) {
        p = json_unquote(p + 8, names[n], 256);  /* {"name": */
        p = json_unquote(p + 8, types[n], 1024); /* ,"type": */
        memset(&specs[n], 0, sizeof specs[n]);
        specs[n].name = names[n];
        specs[n].type = types[n];
        if (*++p == ',') p++;
    }
    return n;
}

static void json_whole(const char *json, size_t n, const cp_options *o, outcome *r) {
    sink s = {{0}, -1};
    r->rc = convert_json_with(json, n, o, r->msg, sizeof r->msg, &s);
    r->out = s.out;
}

static int json_fed(const char *json, size_t n, cp_options o, const size_t *cuts, size_t ncuts, char *msg, size_t cap,
                    sink *s) {
    o.format = CP_FORMAT_JSON;
    return convert_fed(json, n, &o, cuts, ncuts, msg, cap, s);
}

/* Both inputs describe exactly the same VARCHAR payloads. Only the mixed input needs raw JSON tokens.
   A VARCHAR-only schema guess must be discarded even if every physical Parquet type matches. */
static void test_mixed_json_tokens(void) {
    const char *mixed = "{\"v\":\"1\",\"nested\":{\"list\":[true,\"true\",null]}}\n{\"v\":1,\"nested\":{\"list\":[{\"x\": 1},\"\\u0031\"]}}";
    const char *expected_strings = "{\"v\":\"\\\"1\\\"\",\"nested\":{\"list\":[\"true\",\"\\\"true\\\"\",null]}}\n{\"v\":\"1\",\"nested\":{\"list\":[\"{\\\"x\\\": 1}\",\"\\\"\\\\u0031\\\"\"]}}";
    cp_options opts = json_options(1, NULL, 0);
    outcome expected;
    json_whole(expected_strings, strlen(expected_strings), &opts, &expected);
    CHECK(expected.rc == CP_OK);
    cp_column_spec guess[] = {{"v", CP_VARCHAR, 0, 0, 0, NULL}, {"nested", 0, 0, 0, 0, "STRUCT(\"list\" VARCHAR[])"}};
    for (int cached = 0; cached < 2; cached++) {
        if (cached) {
            opts.schema = guess;
            opts.schema_count = 2;
            opts.schema_mode = CP_SCHEMA_EXPECTED;
        }
        char msg[4096];
        sink s = {{0}, -1};
        int rc = convert_json_with(mixed, strlen(mixed), &opts, msg, sizeof msg, &s);
        expect_same("mixed JSON lexemes", (size_t)cached, &expected, rc, msg, &s);
        cp_buf_free(&s.out);
        cp_buf_free(&s.columns);
    }
    cp_buf_free(&expected.out);
}

static int json_drops; /* expected types dropped after something was written */

/* Every schema mode against the whole input: inference; an exact schema; the inferred types expected (kept); and
   expected types that are wrong, discovered at once or only at the end (inference's result either way). */
static void json_session_case(const char *json, size_t n, size_t label, int every_cut) {
    static const cp_column_spec exact[2] = {{"a", CP_VARCHAR, 0, 0, 0, NULL}, {"b", CP_BIGINT, 0, 0, 0, NULL}};
    char msg[4096];
    cp_options infer = json_options(1 + (int64_t)(json_random() % 3), NULL, 0);
    outcome base;
    json_whole(json, n, &infer, &base);
    cp_column_spec specs[8];
    char names[8][256], types[8][1024];
    int nspecs = base.rc == CP_OK ? json_specs(base.msg, specs, names, types, 8) : 0;
    for (int mode = 0; mode < 5; mode++) {
        cp_options o = infer;
        outcome own, *w = &base;
        if (mode == 1) {
            o.schema = exact;
            o.schema_count = 2;
            json_whole(json, n, &o, &own);
            w = &own;
        } else if (mode >= 2) {
            if (!nspecs) continue;
            if (mode == 3) specs[0].type = strcmp(types[0], "VARCHAR") ? "VARCHAR" : "BOOLEAN";
            if (mode == 4) specs[0].type = strstr(types[0], "BIGINT") ? "DOUBLE" : "VARCHAR";
            o.schema = specs;
            o.schema_count = nspecs;
            o.schema_mode = CP_SCHEMA_EXPECTED;
        }
        sink s = {{0}, -1};
        size_t cuts[64];
        if (every_cut) {
            for (size_t cut = 0; cut <= n; cut++) {
                cuts[0] = cut;
                int rc = json_fed(json, n, o, cuts, 1, msg, sizeof msg, &s);
                expect_same("JSON, one feed", label, w, rc, msg, &s);
                if (mode == 0 && rc == CP_OK) CHECK(s.before_begin == 0);
                if (mode == 2 && rc == CP_OK) CHECK(s.drops <= 1);
                json_drops += s.drops;
                cp_buf_free(&s.out);
            }
        }
        size_t step = 1 + n / 300, ncuts = 0, *each = (size_t *)malloc((n / step + 1) * sizeof(size_t));
        for (size_t k = 0; k < n; k += step) each[ncuts++] = k; /* byte by byte, for small inputs */
        int rc = json_fed(json, n, o, each, ncuts, msg, sizeof msg, &s);
        free(each);
        expect_same("JSON, byte by byte", label, w, rc, msg, &s);
        if (mode == 2 && rc == CP_OK) CHECK(s.drops <= 1);
        cp_buf_free(&s.out);
        for (int round = 0; round < 3; round++) {
            size_t ncut = 1 + json_random() % 20;
            for (size_t k = 0; k < ncut; k++) cuts[k] = json_random() % (n + 1);
            qsort(cuts, ncut, sizeof cuts[0], compare_size);
            rc = json_fed(json, n, o, cuts, ncut, msg, sizeof msg, &s);
            expect_same("JSON, random pieces", label, w, rc, msg, &s);
            if (mode == 2 && rc == CP_OK) CHECK(s.drops <= 1);
            if (mode >= 3) CHECK(s.drops <= 1);
            json_drops += s.drops;
            cp_buf_free(&s.out);
        }
        if (mode == 1) cp_buf_free(&own.out);
    }
    cp_buf_free(&base.out);
}

static void test_json_sessions(void) {
    static const char *const inputs[] = {
        "[{\"v\":123456789123456789.123456,\"zip\":\"00501\",\"n\":1},{\"v\":null,\"zip\":\"02134\",\"n\":2.5}]",
        "{\"id\":1,\"m\":5,\"o\":{\"a\":1.50,\"tags\":[\"x\"]},\"x\":{\"k\":1}}\n{\"id\":2,\"m\":\"five\",\"o\":null,\"x\":7}"
        "\n\n{\"id\":3}\n",
        "{\"e\":[],\"o\":{},\"n\":null,\"l\":[[1],[]]}",
        "{\"s\":{\"a\\\"b\":1,\"c\":[{\"d\":true}]}}\n{\"s\":{\"c\":[]}}",
        "\xef\xbb\xbf[{\"a\":1} , {\"a\":2}\n,{\"a\":3}]  \n",
        "[{\"a\":1},]",
        "[{\"a\":1}",
        "[{\"a\":1}] {}",
        "[{\"a\":1}] ]",
        "{\"a\":1}\n{\"a\":2,}",
        "{\"a\":1},{\"a\":2}",
        "[{\"a\":1} {\"a\":2}]",
        "{\"a\":\"\\\\\\\\\\\"}\"}\n{\"a\":\"\\\\\"}\n{\"a\":\"]}\"}",
        "{\"a\":\"\xff\"}\n[",
        "\xef\xbb\xbf{\"a\":1}\n{\"b\":\"\xc3\x28\"}",
        "{\"a\":1}\n{\"A\":2}",
        "  \n",
        "\xef\xbb\xbf",
        "\xef\xbb",
        "",
        "\"x\"",
        "[]",
        "[ ]",
        "{}\n{}",
        "{\"a\":1}{\"a\":2}{\"a\":3}",
    };
    for (size_t i = 0; i < sizeof inputs / sizeof inputs[0]; i++) {
        for (int t = 0; t < 3; t++) {
            cp_testing_json_target = t == 2 ? 0 : 1 + (size_t)t * 7;
            cp_testing_json_block = 64;
            json_session_case(inputs[i], strlen(inputs[i]), i, 1);
        }
    }
    cp_buf doc = {0};
    for (int round = 0; round < 300; round++) {
        random_json(&doc);
        cp_testing_json_target = 1 + (size_t)(json_random() % 64);
        cp_testing_json_block = 64 * (1 + (size_t)(json_random() % 3));
        json_session_case((const char *)doc.data, doc.len, 100 + (size_t)round, doc.len < 400);
    }
    cp_testing_json_target = 0;
    cp_testing_json_block = 0;

    /* megabytes in random pieces with real blocks: written while arriving with exact or right expected types, dropped
       once when expected types turn out wrong */
    cp_buf_free(&doc);
    cp_buf_byte(&doc, '[');
    for (int r = 0; r < 40000; r++) {
        char line[192];
        int k = snprintf(line, sizeof line,
                         "%s\n {\"id\":%d,\"tags\":[\"t%d\",\"\\\"q\\\\\"],\"o\":{\"v\":%d.%02d,\"w\":[{\"z\":\"%s\"}]},"
                         "\"when\":\"2025-01-%02d\"}",
                         r ? "," : "", r, r % 7, r, r % 100, r % 3 ? "a]}" : "b\\\\", r % 28 + 1);
        cp_buf_put(&doc, line, (size_t)k);
    }
    cp_buf_put(&doc, ",{\"id\":40000,\"o\":{\"v\":0.125}}]\n", 31);
    char msg[4096];
    cp_testing_json_target = 150000;
    cp_options infer = json_options(4000, NULL, 0);
    outcome base;
    json_whole((const char *)doc.data, doc.len, &infer, &base);
    CHECK(base.rc == CP_OK && strstr(base.msg, "\"rows\":40001") &&
          strstr(base.msg, "\"type\":\"STRUCT(\\\"v\\\" DECIMAL(18,3), \\\"w\\\" STRUCT(\\\"z\\\" VARCHAR)[])\""));
    cp_column_spec specs[8];
    char names[8][256], types[8][1024];
    int nspecs = json_specs(base.msg, specs, names, types, 8);
    CHECK(nspecs == 4);
    static const cp_column_spec exact[2] = {{"id", CP_BIGINT, 0, 0, 0, NULL}, {"when", CP_DATE, 0, 0, 0, NULL}};
    /* one walk over each chunk with exact types, and with right expected types too (a fused task infers each chunk as
       it builds it); two with inference alone (the shape, then the build) */
    size_t walks[3];
    for (int m = 0; m < 3; m++) {
        cp_options o = infer;
        if (m == 1) {
            o.schema = exact;
            o.schema_count = 2;
        } else if (m == 2) {
            o.schema = specs;
            o.schema_count = nspecs;
            o.schema_mode = CP_SCHEMA_EXPECTED;
        }
        outcome x;
        size_t before = cp_testing_json_walks;
        json_whole((const char *)doc.data, doc.len, &o, &x);
        walks[m] = cp_testing_json_walks - before;
        CHECK(x.rc == CP_OK && (m == 1 || (x.out.len == base.out.len && memcmp(x.out.data, base.out.data, x.out.len) == 0)));
        cp_buf_free(&x.out);
    }
    CHECK(walks[1] > 4 && walks[2] == walks[1] && walks[0] == 2 * walks[1]);
    for (int mode = 0; mode < 5; mode++) {
        cp_options o = infer;
        outcome own, *w = &base;
        cp_column_spec guess[8];
        memcpy(guess, specs, sizeof guess);
        if (mode == 1) {
            o.schema = exact;
            o.schema_count = 2;
            json_whole((const char *)doc.data, doc.len, &o, &own);
            w = &own;
            CHECK(own.rc == CP_OK);
        } else if (mode >= 2) {
            if (mode == 3) guess[1].type = "BIGINT[]"; /* the first value misfits */
            if (mode == 4) guess[2].type = "STRUCT(\"v\" DECIMAL(18,2), \"w\" STRUCT(\"z\" VARCHAR)[])"; /* the last */
            o.schema = guess;
            o.schema_count = nspecs;
            o.schema_mode = CP_SCHEMA_EXPECTED;
        }
        for (int round = 0; round < 3; round++) {
            size_t cuts[16];
            size_t ncuts = 2 + json_random() % 14;
            for (size_t k = 0; k < ncuts; k++) cuts[k] = json_random() % (doc.len + 1);
            qsort(cuts, ncuts, sizeof cuts[0], compare_size);
            sink s = {{0}, -1};
            int rc = json_fed((const char *)doc.data, doc.len, o, cuts, ncuts, msg, sizeof msg, &s);
            expect_same("JSON, random pieces of megabytes", 1000 + (size_t)mode, w, rc, msg, &s);
            if (mode == 0) CHECK(s.before_begin == 0 && s.drops == 0);
            if (mode == 2) CHECK(s.drops == 0);
            if (mode == 3 || mode == 4) CHECK(s.drops <= 1);
            cp_buf_free(&s.out);
        }
        /* fed in ten even pieces, the builds start long before the end */
        size_t cuts[10];
        for (size_t k = 0; k < 10; k++) cuts[k] = doc.len * k / 10;
        sink s = {{0}, -1};
        int rc = json_fed((const char *)doc.data, doc.len, o, cuts, 10, msg, sizeof msg, &s);
        expect_same("JSON, ten pieces", 1100 + (size_t)mode, w, rc, msg, &s);
        if (mode == 1) CHECK(s.before_begin > s.out.len / 2); /* begins once every value is known to fit */
        if (mode == 1 || mode == 2) CHECK(s.drops == 0);
        if (mode >= 3) CHECK(s.drops <= 1);
        /* the last chunk is built only once the window has moved past the first ones: they were written */
        if (mode == 4 && doc.len / 150000 > (size_t)cp_configure(0) + 3) CHECK(s.drops == 1);
        json_drops += s.drops;
        cp_buf_free(&s.out);
        if (mode == 1) cp_buf_free(&own.out);
    }
    cp_buf_free(&base.out);

    /* invalid UTF-8 fails the feed that makes it certain; any other error waits for the end */
    sink s = {{0}, -1};
    cp_host h = host_of(&s, 0);
    cp_options o = json_options(0, NULL, 0);
    o.format = CP_FORMAT_JSON;
    cp_session *session = NULL;
    size_t bad = (size_t)3 << 19, checked = ((size_t)2 << 20) + 3; /* UTF-8 is checked in spans of 1 MiB */
    CHECK(doc.len > checked);
    uint8_t kept = doc.data[bad];
    doc.data[bad] = 0xC3;
    CHECK(cp_session_open(&o, &session, msg, sizeof msg) == CP_OK);
    CHECK(cp_session_feed(session, doc.data, doc.len / 8, &h, msg, sizeof msg) == CP_OK);
    CHECK(cp_session_feed(session, doc.data, checked - 1, &h, msg, sizeof msg) == CP_OK);
    CHECK(cp_session_feed(session, doc.data, checked, &h, msg, sizeof msg) == CP_INVALID_INPUT &&
          strstr(msg, "the JSON is not valid UTF-8 at line") && strstr(msg, "(byte 1572864)"));
    CHECK(cp_session_finish(session, doc.data, doc.len, &h, msg, sizeof msg) == CP_INVALID_INPUT);
    cp_session_close(session);
    doc.data[bad] = kept;
    doc.data[1] = 'x'; /* a syntax error at the start: reported only by finish */
    CHECK(cp_session_open(&o, &session, msg, sizeof msg) == CP_OK);
    CHECK(cp_session_feed(session, doc.data, doc.len / 2, &h, msg, sizeof msg) == CP_OK);
    CHECK(cp_session_finish(session, doc.data, doc.len, &h, msg, sizeof msg) == CP_INVALID_INPUT &&
          strstr(msg, "JSON error on line 1 (byte 1)"));
    cp_session_close(session);
    CHECK(cp_session_open(&o, &session, msg, sizeof msg) == CP_OK); /* closed unfinished, with work queued */
    CHECK(cp_session_feed(session, doc.data + 2, doc.len - 2, &h, msg, sizeof msg) == CP_OK);
    cp_session_close(session);
    CHECK(cp_session_open(&o, &session, msg, sizeof msg) == CP_OK);
    CHECK(cp_session_feed(session, doc.data, 10, &h, msg, sizeof msg) == CP_OK);
    CHECK(cp_session_feed(session, doc.data, 9, &h, msg, sizeof msg) == CP_BAD_OPTIONS); /* shrank */
    cp_session_close(session);
    cp_buf_free(&s.out);
    cp_buf_free(&s.columns);
    cp_testing_json_target = 0;
    cp_buf_free(&doc);
    CHECK(json_drops > 0); /* some expected types were dropped after writing */
}

static void test_json(void) {
    test_debug_format();
    test_json_messages();
    test_mixed_json_tokens();
    test_json_scan();
    test_json_chunking();
    test_json_host();
    test_json_concurrent();
    test_json_sessions();
}
