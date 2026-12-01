/*
 * libFuzzer harness for cp_convert_csv and sessions (./build.sh fuzz; run build/fuzz_csv corpus/).
 *
 * Input layout: five option bytes, then the CSV.
 *   byte 0  delimiter: ',' ';' TAB '|' ' ' or the raw byte (which may be invalid)
 *   byte 1  bits 0-1 threads - 1; bits 2-4 rows per row group (0 = default); bit 5 failing writer; bit 6 cancel;
 *           bit 7 schema names a column the header lacks
 *   byte 2  bits 0-5 chunk size - 1 for the chunked runs; bits 6-7 the write that fails
 *   byte 3  explicit schema kind for the first header column (0 = infer every column)
 *   byte 4  DECIMAL precision and scale, deliberately including invalid ones; also seeds the feed cut points
 *
 * The structural index must parse every input exactly like the scalar parser, with every mask builder.
 *
 * Every input is converted unchunked and again in tiny chunks: the status, the message and (row-group counts
 * aside) the summary must agree, which checks that chunked parsing behaves exactly like a serial parse. With the same
 * tiny chunks, a session fed at pseudo-random cut points must give exactly the whole-input result, Parquet bytes
 * included; and when types are inferred, so must sessions given the inferred types as an expected schema, and a wrong
 * one. A successful output must be framed by PAR1 and hold a well-formed Thrift footer. Optional runs check that a
 * failing writer and cancellation report the right status and release everything (LeakSanitizer).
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
    int begins, dropped_after_begin;
} sink;

static int32_t CP_CALL sink_write(void *ctx, const uint8_t *p, size_t n) {
    sink *s = (sink *)ctx;
    if (p == NULL && n == 0) { /* start again */
        if (s->begins) s->dropped_after_begin = 1;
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
        if (h == 0) return 0; /* stop */
        int type = h & 0x0F;
        if ((h >> 4) == 0) { /* long form field id */
            uint64_t id;
            if (read_varint(p, end, &id)) return -1;
        }
        if (skip_value(p, end, type, depth + 1)) return -1;
    }
}

static int skip_value(const uint8_t **p, const uint8_t *end, int type, int depth) {
    uint64_t v;
    switch (type) {
    case 1: case 2: return 0;                         /* bool in the field header */
    case 3: if (*p >= end) return -1; (*p)++; return 0; /* i8 */
    case 4: case 5: case 6: return read_varint(p, end, &v);
    case 7: if (end - *p < 8) return -1; *p += 8; return 0; /* double */
    case 8:                                           /* binary */
        if (read_varint(p, end, &v) || v > (uint64_t)(end - *p)) return -1;
        *p += v;
        return 0;
    case 9: case 10: {                                /* list, set */
        if (*p >= end) return -1;
        uint8_t h = *(*p)++;
        uint64_t n = h >> 4;
        int et = h & 0x0F;
        if (n == 15 && read_varint(p, end, &n)) return -1;
        if (n > (uint64_t)(end - *p) + 1) return -1;
        for (uint64_t i = 0; i < n; i++) {
            if (et == 1 || et == 2) { /* bools in lists take a byte each */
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
    char message[4096];
    uint8_t *out;
    size_t len;
} result;

/* Converts whole (ncuts == 0) or through a session fed the prefixes ending at cuts[], each from its own copy. */
static void convert(const uint8_t *csv, size_t n, const cp_options *o, size_t chunk, int fail_at, int cancel,
                    const size_t *cuts, size_t ncuts, result *r) {
    sink s = {NULL, 0, 0, fail_at, 0, 0, 0};
    cp_host h;
    memset(&h, 0, sizeof h);
    h.struct_size = (int32_t)sizeof h;
    h.context = &s;
    h.write = sink_write;
    h.begin = sink_begin;
    h.is_cancelled = cancel ? always_cancel : NULL;
    cp_testing_chunk_target = chunk;
    if (ncuts == 0) {
        r->status = cp_convert_csv(csv, n, o, &h, r->message, sizeof r->message);
    } else {
        cp_session *session = NULL;
        uint8_t *copies[4] = {NULL, NULL, NULL, NULL};
        r->status = cp_session_open(o, &session, r->message, sizeof r->message);
        for (size_t k = 0; k < ncuts && r->status == CP_OK; k++) {
            copies[k] = (uint8_t *)malloc(cuts[k] ? cuts[k] : 1);
            if (!copies[k]) abort();
            if (cuts[k]) memcpy(copies[k], csv, cuts[k]);
            r->status = cp_session_feed(session, copies[k], cuts[k], &h, r->message, sizeof r->message);
        }
        if (r->status == CP_OK) {
            r->status = cp_session_finish(session, csv, n, &h, r->message, sizeof r->message);
        } else if (session) {
            static char again[4096];
            int32_t rc = cp_session_finish(session, csv, n, &h, again, sizeof again);
            if (rc != r->status || strcmp(again, r->message)) FAIL("a feed failed with %s, finish with %s", r->message, again);
        }
        cp_session_close(session);
        for (size_t k = 0; k < ncuts; k++) free(copies[k]);
    }
    cp_testing_chunk_target = 0;
    if (r->status < CP_OK || r->status > CP_BAD_OPTIONS) FAIL("unknown status %d", r->status);
    if (strlen(r->message) >= sizeof r->message) FAIL("message not terminated");
    if (s.dropped_after_begin) FAIL("output dropped after begin");
    if (r->status == CP_OK && s.begins != 1) FAIL("begin called %d times", s.begins);
    if ((r->status == CP_INVALID_INPUT || r->status == CP_BAD_OPTIONS) && s.begins) FAIL("begin before a data error");
    if (r->status == CP_OK) check_parquet(&s);
    r->out = s.data;
    r->len = s.len;
}

static void release(result *r) {
    free(r->out);
    r->out = NULL;
    r->len = 0;
}

/* The summary without its "rowGroups" member, which depends on chunking. */
static void strip_row_groups(char *m) {
    char *k = strstr(m, ",\"rowGroups\":");
    if (!k) return;
    char *e = k + 13;
    while (*e >= '0' && *e <= '9') e++;
    memmove(k, e, strlen(e) + 1);
}

static void expect_identical(const char *what, const result *a, const result *b) {
    if (a->status != b->status || strcmp(a->message, b->message))
        FAIL("%s: %d %s\nwhole: %d %s", what, a->status, a->message, b->status, b->message);
    if (a->status == CP_OK && (a->len != b->len || memcmp(a->out, b->out, a->len)))
        FAIL("%s: %zu Parquet bytes differ from the whole conversion's %zu", what, a->len, b->len);
}

/* JSON string at p (after its opening quote) into out; returns the byte after the closing quote, NULL if malformed. */
static const char *json_text(const char *p, char *out, size_t cap) {
    size_t n = 0;
    while (*p && *p != '"') {
        unsigned c = (unsigned char)*p++;
        if (c == '\\') {
            if (*p == 'u') {
                unsigned v = 0;
                for (int k = 1; k <= 4; k++) {
                    char h = p[k];
                    v = v * 16 + (unsigned)(h >= 'a' ? h - 'a' + 10 : h - '0');
                }
                c = v;
                p += 5;
            } else {
                c = (unsigned char)*p++;
            }
        }
        if (n + 1 >= cap) return NULL;
        out[n++] = (char)c;
    }
    out[n] = 0;
    return *p == '"' ? p + 1 : NULL;
}

/* The columns of a summary as a schema (at most 16; NULL names mean the summary was not parsed). */
static int schema_of(const char *summary, cp_column_spec *specs, char (*names)[256], int max) {
    static const char *const kinds[] = {"",       "VARCHAR",   "BOOLEAN",      "TINYINT",     "SMALLINT",
                                        "INTEGER", "BIGINT",    "FLOAT",        "DOUBLE",      "",
                                        "DATE",    "TIMESTAMP", "TIMESTAMP_NS", "TIMESTAMPTZ", "TIME"};
    const char *p = strstr(summary, "\"columns\":[");
    int n = 0;
    if (!p) return -1;
    p += 11;
    while (*p == '{') {
        if (n == max || strncmp(p, "{\"name\":\"", 9)) return -1;
        p = json_text(p + 9, names[n], sizeof names[n]);
        if (!p || strncmp(p, ",\"type\":\"", 9)) return -1;
        char type[64];
        p = json_text(p + 9, type, sizeof type);
        if (!p || *p != '}') return -1;
        p++;
        cp_column_spec *c = &specs[n];
        memset(c, 0, sizeof *c);
        c->name = names[n];
        for (int k = 1; k <= CP_TIME; k++) {
            if (strcmp(kinds[k], type) == 0 && kinds[k][0]) c->kind = k;
        }
        if (strncmp(type, "DECIMAL(", 8) == 0) {
            c->kind = CP_DECIMAL;
            if (sscanf(type + 8, "%d,%d", &c->precision, &c->scale) != 2) return -1;
        }
        if (!c->kind) return -1;
        n++;
        if (*p == ',') p++;
    }
    return n;
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    if (size < 5) return 0;
    const uint8_t b0 = data[0], b1 = data[1], b2 = data[2], b3 = data[3], b4 = data[4];
    const uint8_t *csv = data + 5;
    size_t n = size - 5;

    static const char delims[] = {',', ';', '\t', '|', ' '};
    cp_options o;
    memset(&o, 0, sizeof o);
    o.struct_size = (int32_t)sizeof o;
    o.zstd_level = 1;
    o.delimiter = (b0 % 6) < 5 ? delims[b0 % 6] : b0;
    o.threads = (b1 & 3) + 1;
    o.max_row_group_rows = (b1 >> 2) & 7;

    char name[65] = "zz_missing";
    cp_column_spec spec;
    memset(&spec, 0, sizeof spec);
    if (b3 % 15) {
        if (!(b1 & 0x80)) { /* the first header field, unquoted, as written */
            size_t k = 0;
            while (k < n && k < 64 && csv[k] != (uint8_t)o.delimiter && csv[k] != '\n' && csv[k] != '\r' &&
                   csv[k] != '"' && csv[k] != 0)
                k++;
            if (k > 3 && csv[0] == 0xEF && csv[1] == 0xBB && csv[2] == 0xBF) { /* the header skips a BOM */
                memmove(name, csv + 3, k - 3);
                name[k - 3] = 0;
            } else {
                memcpy(name, csv, k);
                name[k] = 0;
            }
        }
        spec.name = name;
        spec.kind = b3 % 15;
        spec.precision = b4 % 40;
        spec.scale = b4 / 40;
        o.schema = &spec;
        o.schema_count = 1;
    }

    /* up to three cut points, from the input itself */
    size_t cuts[3], ncuts = 1 + (size_t)(b4 % 3);
    uint64_t x = 0x9E3779B97F4A7C15ull ^ ((uint64_t)size << 17) ^ ((uint64_t)b2 << 8) ^ b4;
    for (size_t k = 0; k < ncuts; k++) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        cuts[k] = n ? (size_t)(x % (n + 1)) : 0;
    }
    for (size_t k = 1; k < ncuts; k++) { /* sorted */
        for (size_t j = k; j > 0 && cuts[j - 1] > cuts[j]; j--) {
            size_t t = cuts[j];
            cuts[j] = cuts[j - 1];
            cuts[j - 1] = t;
        }
    }
    size_t chunk = (size_t)(b2 & 63) + 1;

    if (o.delimiter > 0 && o.delimiter < 128 && o.delimiter != '"' && o.delimiter != '\r' && o.delimiter != '\n') {
        cp_buf want = {0};
        cp_testing_parse(csv, n, (uint8_t)o.delimiter, -1, &want);
        for (int masks = 1; masks <= 3; masks++) {
            cp_buf got = {0};
            cp_testing_parse(csv, n, (uint8_t)o.delimiter, masks, &got);
            if (got.len != want.len || memcmp(got.data, want.data, got.len))
                FAIL("structural index (masks %d) parsed differently:\n%.*s\n--- scalar:\n%.*s", masks, (int)got.len,
                     (const char *)got.data, (int)want.len, (const char *)want.data);
            cp_buf_free(&got);
        }
        cp_buf_free(&want);
    }

    static result plain, chunked, other;
    convert(csv, n, &o, 0, -1, 0, NULL, 0, &plain);
    convert(csv, n, &o, chunk, -1, 0, NULL, 0, &chunked);
    if (plain.status != chunked.status) FAIL("chunked status %d, serial %d: %s | %s", chunked.status, plain.status,
                                             chunked.message, plain.message);
    static char plain_summary[4096], chunked_summary[4096];
    strcpy(plain_summary, plain.message);
    strcpy(chunked_summary, chunked.message);
    if (plain.status == CP_OK) {
        strip_row_groups(plain_summary);
        strip_row_groups(chunked_summary);
    }
    if (strcmp(plain_summary, chunked_summary)) FAIL("chunked: %s\nserial:  %s", chunked.message, plain.message);

    /* sessions give the whole-input result exactly */
    convert(csv, n, &o, chunk, -1, 0, cuts, ncuts, &other);
    expect_identical("fed in pieces", &other, &chunked);
    release(&other);
    if (o.schema_count == 0 && chunked.status == CP_OK) {
        static cp_column_spec specs[16];
        static char names[16][256];
        int count = schema_of(chunked.message, specs, names, 16);
        if (count > 0) {
            cp_options e = o;
            e.schema = specs;
            e.schema_count = count;
            e.schema_mode = CP_SCHEMA_EXPECTED;
            convert(csv, n, &e, chunk, -1, 0, cuts, ncuts, &other);
            expect_identical("expected schema, right", &other, &chunked);
            release(&other);
            int k = (int)(b4 % (unsigned)count); /* now wrong in one column */
            specs[k].kind = specs[k].kind == CP_VARCHAR ? 1 + b3 % 14 : CP_VARCHAR;
            if (specs[k].kind == CP_DECIMAL) {
                specs[k].precision = 1 + b4 % 38;
                specs[k].scale = 0;
            }
            if (specs[k].kind == CP_VARCHAR) specs[k].precision = specs[k].scale = 0;
            convert(csv, n, &e, chunk, -1, 0, cuts, ncuts, &other);
            expect_identical("expected schema, wrong", &other, &chunked);
            release(&other);
        }
    }

    if (b1 & 0x20) {
        convert(csv, n, &o, chunk, b2 >> 6, 0, (b4 & 8) ? cuts : NULL, (b4 & 8) ? ncuts : 0, &other);
        if (other.status == CP_INTERNAL) {
            if (plain.status != CP_INTERNAL && strcmp(other.message, "the host could not write the Parquet output"))
                FAIL("failing writer: %s", other.message);
        } else if (other.status != plain.status || (plain.status != CP_OK && strcmp(other.message, plain.message))) {
            FAIL("failing writer gave %d (%s), expected %d (%s)", other.status, other.message, plain.status,
                 plain.message);
        }
        release(&other);
    }
    if (b1 & 0x40) {
        convert(csv, n, &o, chunk, -1, 1, (b4 & 16) ? cuts : NULL, (b4 & 16) ? ncuts : 0, &other);
        if (other.status == CP_OK) FAIL("cancelled conversion succeeded");
        if (other.status != CP_CANCELLED && (other.status != plain.status || strcmp(other.message, plain.message)))
            FAIL("cancelled conversion gave %d (%s), expected %d (%s)", other.status, other.message, plain.status,
                 plain.message);
        release(&other);
    }
    release(&plain);
    release(&chunked);
    return 0;
}
