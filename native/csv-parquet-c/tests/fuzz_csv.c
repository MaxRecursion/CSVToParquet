/*
 * libFuzzer harness for cp_convert_csv (./build.sh fuzz; run build/fuzz_csv corpus/).
 *
 * Input layout: five option bytes, then the CSV.
 *   byte 0  delimiter: ',' ';' TAB '|' ' ' or the raw byte (which may be invalid)
 *   byte 1  bits 0-1 threads - 1; bits 2-4 rows per row group (0 = default); bit 5 failing writer; bit 6 cancel;
 *           bit 7 schema names a column the header lacks
 *   byte 2  bits 0-5 chunk size - 1 for the chunked run; bits 6-7 the write that fails
 *   byte 3  explicit schema kind for the first header column (0 = infer every column)
 *   byte 4  DECIMAL precision and scale, deliberately including invalid ones
 *
 * Every input is converted unchunked and again in tiny chunks: the status, the message and (row-group counts
 * aside) the summary must agree, which checks that chunked parsing behaves exactly like a serial parse. A successful
 * output must be framed by PAR1 and hold a well-formed Thrift footer. Optional runs check that a failing writer and
 * cancellation report the right status and release everything (LeakSanitizer).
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
} sink;

static int32_t CP_CALL sink_write(void *ctx, const uint8_t *p, size_t n) {
    sink *s = (sink *)ctx;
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
} result;

static void convert(const uint8_t *csv, size_t n, const cp_options *o, size_t chunk, int fail_at, int cancel,
                    result *r) {
    sink s = {NULL, 0, 0, fail_at, 0};
    cp_testing_chunk_target = chunk;
    r->status = cp_convert_csv(csv, n, o, sink_write, &s, cancel ? always_cancel : NULL, NULL, r->message,
                               sizeof r->message);
    cp_testing_chunk_target = 0;
    if (r->status < CP_OK || r->status > CP_BAD_OPTIONS) FAIL("unknown status %d", r->status);
    if (strlen(r->message) >= sizeof r->message) FAIL("message not terminated");
    if (r->status == CP_OK) check_parquet(&s);
    free(s.data);
}

/* The summary without its "rowGroups" member, which depends on chunking. */
static void strip_row_groups(char *m) {
    char *k = strstr(m, ",\"rowGroups\":");
    if (!k) return;
    char *e = k + 13;
    while (*e >= '0' && *e <= '9') e++;
    memmove(k, e, strlen(e) + 1);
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

    static result plain, chunked, other;
    convert(csv, n, &o, 0, -1, 0, &plain);
    convert(csv, n, &o, (size_t)(b2 & 63) + 1, -1, 0, &chunked);
    if (plain.status != chunked.status) FAIL("chunked status %d, serial %d: %s | %s", chunked.status, plain.status,
                                             chunked.message, plain.message);
    if (plain.status == CP_OK) {
        strip_row_groups(plain.message);
        strip_row_groups(chunked.message);
    }
    if (strcmp(plain.message, chunked.message)) FAIL("chunked: %s\nserial:  %s", chunked.message, plain.message);

    if (b1 & 0x20) {
        convert(csv, n, &o, (size_t)(b2 & 63) + 1, b2 >> 6, 0, &other);
        if (other.status == CP_INTERNAL) {
            if (plain.status != CP_INTERNAL && strcmp(other.message, "the host could not write the Parquet output"))
                FAIL("failing writer: %s", other.message);
        } else if (other.status != plain.status || (plain.status != CP_OK && strcmp(other.message, plain.message))) {
            FAIL("failing writer gave %d (%s), expected %d (%s)", other.status, other.message, plain.status,
                 plain.message);
        }
    }
    if (b1 & 0x40) {
        convert(csv, n, &o, (size_t)(b2 & 63) + 1, -1, 1, &other);
        if (other.status == CP_OK) FAIL("cancelled conversion succeeded");
        if (other.status != CP_CANCELLED && (other.status != plain.status || strcmp(other.message, plain.message)))
            FAIL("cancelled conversion gave %d (%s), expected %d (%s)", other.status, other.message, plain.status,
                 plain.message);
    }
    return 0;
}
