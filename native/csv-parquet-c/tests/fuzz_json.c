/*
 * libFuzzer harness for JSON conversions (./build.sh fuzz; run build/fuzz_json corpus/).
 *
 * Input layout: four option bytes, then the JSON.
 *   byte 0  bits 0-1 rows per row group (0 = default); bit 2 a declared schema; bit 3 failing writer; bit 4 cancel;
 *           bits 5-7 the scan block (64 bytes times 1-8) for the chunked run
 *   byte 1  chunk size - 1 for the chunked run
 *   byte 2  the declared type of key "a" (key "b" is always BIGINT)
 *   byte 3  how a session is fed: the seed of its pieces
 *
 * Every input is converted whole and again in tiny chunks and scan blocks: the status and the message must agree
 * (the row-group count aside), which checks that the parallel structural scan and the chunked parse behave exactly
 * like a serial parse. The scan's boundaries must match a byte-at-a-time scan of the same rule. A session fed the
 * input in random pieces, with the same chunk size, must give the chunked run's status, message and bytes; so must
 * one expecting the inferred types (kept), and one expecting wrong types (dropped). A successful output must be framed
 * by PAR1 and hold a well-formed Thrift footer. Optional runs check that a failing writer and cancellation report the
 * right status and release everything (LeakSanitizer).
 */
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "cp.h"

typedef struct sink {
    uint8_t *data;
    size_t len, cap;
    int fail_at; /* -1: never */
    int writes;
    int begins;
    int may_drop; /* only expected types are ever dropped, and only before begin */
} sink;

static int32_t CP_CALL sink_write(void *ctx, const uint8_t *p, size_t n) {
    sink *s = (sink *)ctx;
    if (p == NULL && n == 0) {
        if (!s->may_drop || s->begins) abort();
        s->len = 0;
        return 0;
    }
    if (s->fail_at >= 0 && s->writes >= s->fail_at) return 1;
    s->writes++;
    if (s->len + n > s->cap) {
        size_t cap = s->cap ? s->cap : 4096;
        while (cap < s->len + n) cap *= 2;
        uint8_t *d = (uint8_t *)realloc(s->data, cap);
        if (!d) abort();
        s->data = d;
        s->cap = cap;
    }
    if (n) memcpy(s->data + s->len, p, n);
    s->len += n;
    return 0;
}

static int32_t CP_CALL sink_begin(void *ctx, const char *columns, int64_t rows) {
    sink *s = (sink *)ctx;
    (void)columns;
    (void)rows;
    s->begins++;
    return 0;
}

static int32_t CP_CALL always_cancel(void *ctx) {
    (void)ctx;
    return 1;
}

#define FAIL(...)                                                                                                      \
    do {                                                                                                               \
        fprintf(stderr, __VA_ARGS__);                                                                                  \
        fputc('\n', stderr);                                                                                           \
        abort();                                                                                                       \
    } while (0)

/* Thrift compact protocol: skips one value of `type`; returns 0 when well formed. */
static int skip_value(const uint8_t **p, const uint8_t *end, int type, int depth);

static int read_varint(const uint8_t **p, const uint8_t *end, uint64_t *v) {
    uint64_t r = 0;
    for (int shift = 0; shift < 70; shift += 7) {
        if (*p >= end) return -1;
        uint8_t b = *(*p)++;
        r |= (uint64_t)(b & 0x7F) << shift;
        if (!(b & 0x80)) {
            *v = r;
            return 0;
        }
    }
    return -1;
}

static int skip_struct(const uint8_t **p, const uint8_t *end, int depth) {
    if (depth > 16) return -1;
    for (;;) {
        if (*p >= end) return -1;
        uint8_t h = *(*p)++;
        if (h == 0) return 0;
        int type = h & 0x0F;
        if ((h >> 4) == 0) {
            uint64_t id;
            if (read_varint(p, end, &id)) return -1;
        }
        if (skip_value(p, end, type, depth + 1)) return -1;
    }
}

static int skip_value(const uint8_t **p, const uint8_t *end, int type, int depth) {
    uint64_t v;
    switch (type) {
    case 1: case 2: return 0;
    case 3: if (*p >= end) return -1; (*p)++; return 0;
    case 4: case 5: case 6: return read_varint(p, end, &v);
    case 7: if (end - *p < 8) return -1; *p += 8; return 0;
    case 8:
        if (read_varint(p, end, &v) || v > (uint64_t)(end - *p)) return -1;
        *p += v;
        return 0;
    case 9: case 10: {
        if (*p >= end) return -1;
        uint8_t h = *(*p)++;
        uint64_t n = h >> 4;
        int et = h & 0x0F;
        if (n == 15 && read_varint(p, end, &n)) return -1;
        if (n > (uint64_t)(end - *p) + 1) return -1;
        for (uint64_t i = 0; i < n; i++) {
            if (et == 1 || et == 2) {
                if (*p >= end) return -1;
                (*p)++;
            } else if (skip_value(p, end, et, depth + 1)) {
                return -1;
            }
        }
        return 0;
    }
    case 12: return skip_struct(p, end, depth);
    default: return -1;
    }
}

static void check_parquet(const sink *s) {
    if (s->len < 12 || memcmp(s->data, "PAR1", 4) || memcmp(s->data + s->len - 4, "PAR1", 4))
        FAIL("output is not framed by PAR1 (%zu bytes)", s->len);
    const uint8_t *t = s->data + s->len - 8;
    uint32_t footer = (uint32_t)t[0] | (uint32_t)t[1] << 8 | (uint32_t)t[2] << 16 | (uint32_t)t[3] << 24;
    if ((uint64_t)footer + 12 > s->len) FAIL("footer length %u does not fit in %zu bytes", footer, s->len);
    const uint8_t *p = s->data + s->len - 8 - footer, *end = s->data + s->len - 8;
    if (skip_struct(&p, end, 0) || p != end) FAIL("malformed Thrift footer");
}

typedef struct result {
    int32_t status;
    char message[8192];
    uint8_t *out; /* kept when asked for */
    size_t out_len;
} result;

static void check_outcome(const sink *s, const result *r) {
    if (r->status < CP_OK || r->status > CP_BAD_OPTIONS) FAIL("unknown status %d", r->status);
    if (strlen(r->message) >= sizeof r->message) FAIL("message not terminated");
    if (r->status == CP_OK && s->begins != 1) FAIL("begin called %d times", s->begins);
    if ((r->status == CP_INVALID_INPUT || r->status == CP_BAD_OPTIONS) && s->begins) FAIL("begin before a data error");
    if (r->status == CP_OK) check_parquet(s);
}

static void keep_output(sink *s, result *r) {
    free(r->out);
    r->out = s->data;
    r->out_len = s->len;
    s->data = NULL;
}

static void convert(const uint8_t *json, size_t n, const cp_options *o, size_t target, size_t block, int fail_at,
                    int cancel, result *r) {
    sink s = {NULL, 0, 0, fail_at, 0, 0, 0};
    cp_host h;
    memset(&h, 0, sizeof h);
    h.struct_size = (int32_t)sizeof h;
    h.context = &s;
    h.write = sink_write;
    h.begin = sink_begin;
    h.is_cancelled = cancel ? always_cancel : NULL;
    cp_testing_json_target = target;
    cp_testing_json_block = block;
    r->status = cp_convert_json(json, n, o, &h, r->message, sizeof r->message);
    cp_testing_json_target = 0;
    cp_testing_json_block = 0;
    check_outcome(&s, r);
    keep_output(&s, r);
}

/* A session fed growing prefixes of the input, each from its own copy (kept until the session closes, so the address
   changes as with a growing mapping), then finished. */
static void convert_fed(const uint8_t *json, size_t n, const cp_options *o, size_t target, size_t block, uint8_t seed,
                        result *r) {
    sink s = {NULL, 0, 0, -1, 0, 0, o->schema_mode == CP_SCHEMA_EXPECTED};
    cp_host h;
    memset(&h, 0, sizeof h);
    h.struct_size = (int32_t)sizeof h;
    h.context = &s;
    h.write = sink_write;
    h.begin = sink_begin;
    cp_options fed = *o;
    fed.format = CP_FORMAT_JSON;
    cp_testing_json_target = target;
    cp_testing_json_block = block;
    cp_session *session = NULL;
    uint8_t *copies[64];
    int ncopies = 0;
    r->status = cp_session_open(&fed, &session, r->message, sizeof r->message);
    uint32_t x = 2654435761u * (uint32_t)(seed + 1);
    size_t at = 0;
    while (r->status == CP_OK && ncopies < 64 && seed & 1) {
        x = x * 1103515245u + 12345u;
        at += (x >> 16) % (n / 3 + 2);
        if (at >= n) break;
        uint8_t *copy = (uint8_t *)malloc(at ? at : 1);
        if (!copy) abort();
        memcpy(copy, json, at);
        copies[ncopies++] = copy;
        r->status = cp_session_feed(session, copy, at, &h, r->message, sizeof r->message);
    }
    if (r->status == CP_OK) r->status = cp_session_finish(session, json, n, &h, r->message, sizeof r->message);
    cp_session_close(session);
    while (ncopies > 0) free(copies[--ncopies]);
    cp_testing_json_target = 0;
    cp_testing_json_block = 0;
    check_outcome(&s, r);
    keep_output(&s, r);
}

static void same_outcome(const char *what, const result *want, const result *got) {
    if (want->status != got->status || strcmp(want->message, got->message) ||
        (got->status == CP_OK && (want->out_len != got->out_len || memcmp(want->out, got->out, got->out_len))))
        FAIL("%s: %d %s (%zu bytes)\nchunked: %d %s (%zu bytes)", what, got->status, got->message, got->out_len,
             want->status, want->message, want->out_len);
}

/* A summary's columns as an expected schema, by type name (the escapes cp_json_str writes). */
static const char *unquote(const char *p, char *out, size_t cap) {
    size_t k = 0;
    for (p++; *p != '"'; p++) {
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

static int expected_schema(const char *summary, cp_column_spec *specs, char (*names)[256], char (*types)[2048], int max) {
    const char *p = strstr(summary, "\"columns\":[");
    int n = 0;
    if (!p) return 0;
    for (p += 11; n < max && *p == '{'; n++) {
        p = unquote(p + 8, names[n], 256);
        p = unquote(p + 8, types[n], 2048);
        memset(&specs[n], 0, sizeof specs[n]);
        specs[n].name = names[n];
        specs[n].type = types[n];
        if (*++p == ',') p++;
    }
    return n;
}

/* The summary without its "rowGroups" member, which depends on chunking. */
static void strip_row_groups(char *m) {
    char *k = strstr(m, ",\"rowGroups\":");
    if (!k) return;
    char *e = k + 13;
    while (*e >= '0' && *e <= '9') e++;
    memmove(k, e, strlen(e) + 1);
}

/* The chunking rule, one byte at a time: backslash runs escape in pairs, an escaped quote opens or closes nothing,
   brackets count outside strings, and a boundary follows the first top-level close at least `target` bytes on. */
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
            escaped = b == '\\' && !was;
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

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    if (size < 4) return 0;
    const uint8_t b0 = data[0], b1 = data[1], b2 = data[2], b3 = data[3];
    const uint8_t *json = data + 4;
    size_t n = size - 4;

    cp_options o;
    memset(&o, 0, sizeof o);
    o.struct_size = (int32_t)sizeof o;
    o.zstd_level = 1;
    o.max_row_group_rows = b0 & 3;
    cp_column_spec specs[2];
    memset(specs, 0, sizeof specs);
    static result whole, chunked, fed;
    if (b0 & 4) {
        static const int kinds[] = {CP_VARCHAR, CP_BOOLEAN, CP_TINYINT, CP_SMALLINT, CP_INTEGER, CP_BIGINT, CP_FLOAT,
                                    CP_DOUBLE, CP_DECIMAL, CP_DATE, CP_TIMESTAMP, CP_TIMESTAMP_NS, CP_TIMESTAMPTZ,
                                    CP_TIME};
        specs[0].name = "a";
        specs[0].kind = kinds[b2 % 14];
        specs[0].precision = 1 + (b2 >> 4) % 38;
        specs[0].scale = (b2 >> 4) % 3 < specs[0].precision ? (b2 >> 4) % 3 : 0;
        specs[1].name = "b";
        specs[1].kind = CP_BIGINT;
        o.schema = specs;
        o.schema_count = 2;
    }

    size_t target = (size_t)b1 + 1, block = 64 * (size_t)(1 + (b0 >> 5));
    convert(json, n, &o, 0, 0, -1, 0, &whole);
    convert(json, n, &o, target, block, -1, 0, &chunked);

    /* sessions with the chunked run's chunk size: the same status, message and bytes */
    convert_fed(json, n, &o, target, block, b3, &fed);
    same_outcome("fed in pieces", &chunked, &fed);
    if (chunked.status == CP_OK && o.schema_count == 0) {
        static cp_column_spec guess[8];
        static char names[8][256], types[8][2048];
        int nguess = expected_schema(chunked.message, guess, names, types, 8);
        if (nguess > 0 && nguess < 8 && !strstr(chunked.message, "\\u0000")) {
            cp_options e = o;
            e.schema = guess;
            e.schema_count = nguess;
            e.schema_mode = CP_SCHEMA_EXPECTED;
            convert_fed(json, n, &e, target, block, b3, &fed);
            same_outcome("expecting the inferred types", &chunked, &fed);
            guess[b3 % nguess].type = strcmp(types[b3 % nguess], "VARCHAR") ? "VARCHAR" : "BIGINT";
            convert_fed(json, n, &e, target, block, (uint8_t)(b3 ^ 1), &fed);
            same_outcome("expecting wrong types", &chunked, &fed);
        }
    }

    strip_row_groups(whole.message);
    strip_row_groups(chunked.message);
    if (whole.status != chunked.status || strcmp(whole.message, chunked.message))
        FAIL("chunked (target %zu, block %zu): %d %s\nwhole: %d %s", target, block, chunked.status, chunked.message,
             whole.status, whole.message);

    /* the block scan against the byte-at-a-time rule */
    enum { CAP = 1 << 14 };
    static size_t want[CAP], got[CAP];
    size_t nw = reference_bounds(json, 0, n, target, want, CAP);
    size_t ng = cp_testing_json_bounds(json, 0, n, target, block, got, CAP);
    if (nw < CAP && (nw != ng || memcmp(want, got, nw * sizeof(size_t))))
        FAIL("block scan (target %zu, block %zu) found %zu boundaries, the reference %zu", target, block, ng, nw);

    if (b0 & 8) { /* a writer that fails: an internal error, never a crash or a leak */
        static result failed;
        convert(json, n, &o, target, block, (int)(b1 % 4), 0, &failed);
        if (whole.status == CP_OK && failed.status != CP_INTERNAL && failed.status != CP_OK)
            FAIL("failing writer gave %d %s", failed.status, failed.message);
        if (whole.status != CP_OK && failed.status != whole.status && failed.status != CP_INTERNAL)
            FAIL("failing writer changed %d into %d", whole.status, failed.status);
    }
    if (b0 & 16) {
        static result cancelled;
        convert(json, n, &o, target, block, -1, 1, &cancelled);
        if (cancelled.status != CP_CANCELLED && cancelled.status != CP_BAD_OPTIONS)
            FAIL("cancel gave %d %s", cancelled.status, cancelled.message);
    }
    return 0;
}
