/*
 * Parquet encoding: version 1 data pages (repetition and definition levels + PLAIN or RLE_DICTIONARY values),
 * ZSTD-compressed, one dictionary per column chunk for strings when it pays off, column-chunk statistics, and the
 * Thrift footer with a flat or nested (STRUCT and LIST) schema. Version 1 pages and these encodings are read by every
 * Parquet reader, including all DuckDB and DuckDB-WASM builds.
 */
#include <math.h>
#include <stdio.h>

#include "zstd.h"
#include "cp.h"

#define PAGE_MAX_ROWS 20000
#define PAGE_MAX_BYTES (1u << 20)
#define DICT_MAX_ENTRIES 65535u
#define DICT_MAX_BYTES (1u << 20)

enum { ENC_PLAIN = 0, ENC_RLE = 3, ENC_RLE_DICTIONARY = 8 };
enum { PAGE_DATA = 0, PAGE_DICTIONARY = 2 };
enum { CODEC_ZSTD = 6 };

int cp_physical_of(cp_type t, int *flba_length) {
    *flba_length = 0;
    switch (t.kind) {
    case CP_BOOLEAN: return PQ_BOOLEAN;
    case CP_TINYINT:
    case CP_SMALLINT:
    case CP_INTEGER:
    case CP_DATE: return PQ_INT32;
    case CP_BIGINT:
    case CP_TIMESTAMP:
    case CP_TIMESTAMP_NS:
    case CP_TIMESTAMPTZ:
    case CP_TIME: return PQ_INT64;
    case CP_FLOAT: return PQ_FLOAT;
    case CP_DOUBLE: return PQ_DOUBLE;
    case CP_DECIMAL:
        if (t.precision <= 9) return PQ_INT32;
        if (t.precision <= 18) return PQ_INT64;
        {
            /* smallest byte count whose signed range holds 10^precision - 1 */
            static const unsigned char len[39] = {0,  1,  1,  2,  2,  3,  3,  4,  4,  4,  5,  5,  6,
                                                  6,  6,  7,  7,  8,  8,  9,  9,  9,  10, 10, 11, 11,
                                                  11, 12, 12, 13, 13, 13, 14, 14, 15, 15, 16, 16, 16};
            *flba_length = len[t.precision];
        }
        return PQ_FLBA;
    default: return PQ_BYTE_ARRAY;
    }
}

static size_t value_size_of(int physical) {
    switch (physical) {
    case PQ_BOOLEAN: return 1;
    case PQ_INT32:
    case PQ_FLOAT: return 4;
    case PQ_INT64:
    case PQ_DOUBLE: return 8;
    case PQ_FLBA: return sizeof(cp_i128);
    default: return sizeof(cp_str);
    }
}

int cp_column_init(cp_column *c, cp_type t, size_t expected_rows) {
    memset(c, 0, sizeof *c);
    c->type = t;
    c->physical = cp_physical_of(t, &c->flba_length);
    c->value_size = value_size_of(c->physical);
    c->max_def = 1;
    size_t rows = expected_rows ? expected_rows : 1024;
    c->def = (uint8_t *)cp_grow_array(NULL, &c->def_cap, rows, 1);
    c->values = cp_grow_array(NULL, &c->cap, rows, c->value_size);
    return c->def && c->values ? 0 : -1;
}

void cp_column_free(cp_column *c) {
    free(c->def);
    free(c->rep);
    free(c->values);
    memset(c, 0, sizeof *c);
}

int cp_encoder_init(cp_encoder *enc, int level) {
    memset(enc, 0, sizeof *enc);
    enc->level = level;
    enc->zstd = ZSTD_createCCtx();
    return enc->zstd ? 0 : -1;
}

void cp_encoder_free(cp_encoder *enc) {
    if (enc->zstd) ZSTD_freeCCtx((ZSTD_CCtx *)enc->zstd);
    cp_buf_free(&enc->body);
    cp_buf_free(&enc->packed);
    cp_buf_free(&enc->scratch);
    free(enc->indices);
    free(enc->table);
    free(enc->hashes);
    free(enc->uniques);
    memset(enc, 0, sizeof *enc);
}

/* ---------------------------------------------------------------------------------------------------------------
 * RLE / bit-packing hybrid. Values are taken eight at a time: a constant group extends or starts an RLE run, any
 * other group joins a bit-packed run (at most 63 groups per run header). A final partial group either extends the
 * current RLE run, starts one, or is bit-packed with zero padding, which readers ignore past the value count.
 * ------------------------------------------------------------------------------------------------------------- */
static void put_varint(cp_buf *b, uint64_t v) {
    while (v >= 0x80) {
        cp_buf_byte(b, (uint8_t)(v | 0x80));
        v >>= 7;
    }
    cp_buf_byte(b, (uint8_t)v);
}

typedef struct rle {
    cp_buf *out;
    int width;
    uint32_t pending[504];
    size_t npending;
    uint32_t run_value;
    uint64_t run_count;
} rle;

static void rle_flush_run(rle *r) {
    if (r->run_count == 0) return;
    put_varint(r->out, r->run_count << 1);
    int bytes = (r->width + 7) / 8;
    for (int i = 0; i < bytes; i++) cp_buf_byte(r->out, (uint8_t)(r->run_value >> (8 * i)));
    r->run_count = 0;
}

static void rle_flush_packed(rle *r) {
    if (r->npending == 0) return;
    size_t groups = (r->npending + 7) / 8;
    put_varint(r->out, (groups << 1) | 1);
    if (cp_buf_reserve(r->out, groups * (size_t)r->width) != 0) return;
    uint8_t *o = r->out->data + r->out->len;
    uint64_t acc = 0;
    int bits = 0;
    size_t written = 0;
    for (size_t i = 0; i < groups * 8; i++) {
        uint64_t v = i < r->npending ? r->pending[i] : 0;
        acc |= v << bits;
        bits += r->width;
        while (bits >= 8) {
            o[written++] = (uint8_t)acc;
            acc >>= 8;
            bits -= 8;
        }
    }
    r->out->len += written;
    r->npending = 0;
}

static void rle_group(rle *r, const uint32_t *v, size_t take) {
    int constant = 1;
    for (size_t i = 1; i < take; i++) {
        if (v[i] != v[0]) {
            constant = 0;
            break;
        }
    }
    if (constant && (take == 8 || r->run_count > 0 || r->npending == 0)) {
        if (r->run_count > 0 && r->run_value == v[0]) {
            r->run_count += take;
            return;
        }
        rle_flush_packed(r);
        rle_flush_run(r);
        r->run_value = v[0];
        r->run_count = take;
        return;
    }
    rle_flush_run(r);
    memcpy(r->pending + r->npending, v, take * sizeof(uint32_t));
    r->npending += take;
    if (take < 8 || r->npending == 504) rle_flush_packed(r);
}

static void rle_encode_u32(cp_buf *out, const uint32_t *values, size_t n, int width) {
    rle r;
    r.out = out;
    r.width = width;
    r.npending = 0;
    r.run_count = 0;
    r.run_value = 0;
    for (size_t i = 0; i < n; i += 8) rle_group(&r, values + i, n - i < 8 ? n - i : 8);
    rle_flush_run(&r);
    rle_flush_packed(&r);
}

static void rle_encode_levels(cp_buf *out, const uint8_t *levels, size_t n, int width) {
    rle r;
    r.out = out;
    r.width = width;
    r.npending = 0;
    r.run_count = 0;
    r.run_value = 0;
    uint32_t group[8];
    for (size_t i = 0; i < n; i += 8) {
        size_t take = n - i < 8 ? n - i : 8;
        for (size_t k = 0; k < take; k++) group[k] = levels[i + k];
        rle_group(&r, group, take);
    }
    rle_flush_run(&r);
    rle_flush_packed(&r);
}

/* ---------------------------------------------------------------------------------------------------------------
 * Pages
 * ------------------------------------------------------------------------------------------------------------- */
static int write_page(cp_encoder *enc, cp_buf *out, int page_type, int32_t num_values, int encoding,
                      int64_t *compressed_total, int64_t *uncompressed_total, cp_error *err) {
    if (enc->body.failed) {
        CP_OOM(err);
        return -1;
    }
    size_t raw = enc->body.len;
    size_t bound = ZSTD_compressBound(raw);
    enc->packed.len = 0;
    if (cp_buf_reserve(&enc->packed, bound) != 0) {
        CP_OOM(err);
        return -1;
    }
    size_t packed = ZSTD_compressCCtx((ZSTD_CCtx *)enc->zstd, enc->packed.data, bound, enc->body.data, raw, enc->level);
    if (ZSTD_isError(packed)) {
        cp_fail(err, CP_INTERNAL, "ZSTD compression failed: %s", ZSTD_getErrorName(packed));
        return -1;
    }
    if (raw > INT32_MAX || packed > INT32_MAX) {
        cp_fail(err, CP_INVALID_INPUT, "a Parquet page would exceed 2 GiB; a single value is too large");
        return -1;
    }
    size_t start = out->len;
    cp_thrift t;
    th_init(&t, out);
    th_field_i32(&t, 1, page_type);
    th_field_i32(&t, 2, (int32_t)raw);
    th_field_i32(&t, 3, (int32_t)packed);
    if (page_type == PAGE_DICTIONARY) {
        th_field_struct(&t, 7);
        th_field_i32(&t, 1, num_values);
        th_field_i32(&t, 2, ENC_PLAIN);
        th_end(&t);
    } else {
        th_field_struct(&t, 5);
        th_field_i32(&t, 1, num_values);
        th_field_i32(&t, 2, encoding);
        th_field_i32(&t, 3, ENC_RLE);
        th_field_i32(&t, 4, ENC_RLE);
        th_end(&t);
    }
    cp_buf_byte(out, 0); /* end of PageHeader */
    size_t header = out->len - start;
    cp_buf_put(out, enc->packed.data, packed);
    if (out->failed) {
        CP_OOM(err);
        return -1;
    }
    *compressed_total += (int64_t)(header + packed);
    *uncompressed_total += (int64_t)(header + raw);
    return 0;
}

static uint64_t hash_bytes(const uint8_t *p, size_t n) {
    uint64_t h = 0x9E3779B97F4A7C15ull ^ (uint64_t)n;
    while (n >= 8) {
        uint64_t w;
        memcpy(&w, p, 8);
        h ^= w;
        h *= 0xff51afd7ed558ccdull;
        h ^= h >> 32;
        p += 8;
        n -= 8;
    }
    uint64_t w = 0;
    if (n) memcpy(&w, p, n);
    h ^= w;
    h *= 0xc4ceb9fe1a85ec53ull;
    h ^= h >> 29;
    return h;
}

/* Builds a dictionary for strings, or returns 0 when plain encoding is the better choice. -1 on out of memory. */
static int build_dictionary(cp_encoder *enc, const cp_str *values, size_t count, size_t *unique_count) {
    if (count < 2) return 0;
    size_t limit = count / 2 < DICT_MAX_ENTRIES ? count / 2 : DICT_MAX_ENTRIES;
    if (limit == 0) return 0;
    size_t table = 16;
    while (table < limit * 2) table <<= 1;
    size_t cap = enc->table_cap;
    uint32_t *t = (uint32_t *)cp_grow_array(enc->table, &cap, table, sizeof(uint32_t));
    if (!t) return -1;
    enc->table = t;
    enc->table_cap = cap;
    memset(enc->table, 0, table * sizeof(uint32_t));
    size_t ucap = enc->uniques_cap, hcap = enc->uniques_cap;
    cp_str *u = (cp_str *)cp_grow_array(enc->uniques, &ucap, limit + 1, sizeof(cp_str));
    if (!u) return -1;
    enc->uniques = u;
    uint64_t *hs = (uint64_t *)cp_grow_array(enc->hashes, &hcap, ucap, sizeof(uint64_t));
    if (!hs) return -1;
    enc->hashes = hs;
    enc->uniques_cap = ucap < hcap ? ucap : hcap;
    size_t icap = enc->indices_cap;
    uint32_t *idx = (uint32_t *)cp_grow_array(enc->indices, &icap, count, sizeof(uint32_t));
    if (!idx) return -1;
    enc->indices = idx;
    enc->indices_cap = icap;

    size_t mask = table - 1, uniques = 0, bytes = 0;
    for (size_t i = 0; i < count; i++) {
        const cp_str *v = &values[i];
        uint64_t h = hash_bytes(v->p, v->n);
        size_t slot = (size_t)h & mask;
        uint32_t found = UINT32_MAX;
        while (enc->table[slot]) {
            uint32_t k = enc->table[slot] - 1;
            if (enc->hashes[k] == h && enc->uniques[k].n == v->n && memcmp(enc->uniques[k].p, v->p, v->n) == 0) {
                found = k;
                break;
            }
            slot = (slot + 1) & mask;
        }
        if (found == UINT32_MAX) {
            bytes += 4 + (size_t)v->n;
            if (uniques == limit || bytes > DICT_MAX_BYTES) return 0;
            enc->uniques[uniques] = *v;
            enc->hashes[uniques] = h;
            found = (uint32_t)uniques++;
            enc->table[slot] = found + 1;
        }
        enc->indices[i] = found;
        /* stop early when the column is clearly mostly unique */
        if (i == 4095 && uniques > 3072) return 0;
    }
    *unique_count = uniques;
    return 1;
}

static void plain_values(cp_buf *b, const cp_column *col, size_t first, size_t count) {
    switch (col->physical) {
    case PQ_BOOLEAN: {
        const uint8_t *v = (const uint8_t *)col->values + first;
        uint8_t acc = 0;
        int bits = 0;
        for (size_t i = 0; i < count; i++) {
            acc |= (uint8_t)((v[i] & 1) << bits);
            if (++bits == 8) {
                cp_buf_byte(b, acc);
                acc = 0;
                bits = 0;
            }
        }
        if (bits) cp_buf_byte(b, acc);
        break;
    }
    case PQ_BYTE_ARRAY: {
        const cp_str *v = (const cp_str *)col->values + first;
        for (size_t i = 0; i < count; i++) {
            cp_buf_u32le(b, v[i].n);
            cp_buf_put(b, v[i].p, v[i].n);
        }
        break;
    }
    case PQ_FLBA: {
        const cp_i128 *v = (const cp_i128 *)col->values + first;
        int len = col->flba_length;
        for (size_t i = 0; i < count; i++) {
            uint8_t be[16];
            for (int k = 0; k < 8; k++) {
                be[k] = (uint8_t)(v[i].hi >> (56 - 8 * k));
                be[8 + k] = (uint8_t)(v[i].lo >> (56 - 8 * k));
            }
            cp_buf_put(b, be + 16 - len, (size_t)len);
        }
        break;
    }
    default:
        cp_buf_put(b, (const uint8_t *)col->values + first * col->value_size, count * col->value_size);
        break;
    }
}

/* ---------------------------------------------------------------------------------------------------------------
 * Statistics: min and max of the non-null values, written only when they are exact.
 * ------------------------------------------------------------------------------------------------------------- */
static void set_stat(cp_chunk_meta *m, const void *min, const void *max, uint32_t n) {
    memcpy(m->min, min, n);
    memcpy(m->max, max, n);
    m->min_len = m->max_len = n;
    m->has_minmax = 1;
}

static int str_less(const cp_str *a, const cp_str *b) {
    size_t n = a->n < b->n ? a->n : b->n;
    int c = n ? memcmp(a->p, b->p, n) : 0;
    return c < 0 || (c == 0 && a->n < b->n);
}

static void statistics(const cp_column *col, size_t first, size_t count, cp_chunk_meta *m) {
    m->has_minmax = 0;
    if (count == 0) return;
    switch (col->physical) {
    case PQ_INT32: {
        const int32_t *v = (const int32_t *)col->values + first;
        int32_t lo = v[0], hi = v[0];
        for (size_t i = 1; i < count; i++) {
            if (v[i] < lo) lo = v[i];
            if (v[i] > hi) hi = v[i];
        }
        set_stat(m, &lo, &hi, 4);
        break;
    }
    case PQ_INT64: {
        const int64_t *v = (const int64_t *)col->values + first;
        int64_t lo = v[0], hi = v[0];
        for (size_t i = 1; i < count; i++) {
            if (v[i] < lo) lo = v[i];
            if (v[i] > hi) hi = v[i];
        }
        set_stat(m, &lo, &hi, 8);
        break;
    }
    case PQ_DOUBLE: {
        const double *v = (const double *)col->values + first;
        int any = 0;
        double lo = 0, hi = 0;
        for (size_t i = 0; i < count; i++) {
            if (isnan(v[i])) continue;
            if (!any || v[i] < lo) lo = v[i];
            if (!any || v[i] > hi) hi = v[i];
            any = 1;
        }
        if (!any) break;
        if (lo == 0) lo = -0.0; /* the format asks writers to widen zero bounds */
        if (hi == 0) hi = 0.0;
        set_stat(m, &lo, &hi, 8);
        break;
    }
    case PQ_FLOAT: {
        const float *v = (const float *)col->values + first;
        int any = 0;
        float lo = 0, hi = 0;
        for (size_t i = 0; i < count; i++) {
            if (isnan(v[i])) continue;
            if (!any || v[i] < lo) lo = v[i];
            if (!any || v[i] > hi) hi = v[i];
            any = 1;
        }
        if (!any) break;
        if (lo == 0) lo = -0.0f;
        if (hi == 0) hi = 0.0f;
        set_stat(m, &lo, &hi, 4);
        break;
    }
    case PQ_BOOLEAN: {
        const uint8_t *v = (const uint8_t *)col->values + first;
        uint8_t lo = 1, hi = 0;
        for (size_t i = 0; i < count; i++) {
            if (v[i]) hi = 1;
            else lo = 0;
        }
        set_stat(m, &lo, &hi, 1);
        break;
    }
    case PQ_BYTE_ARRAY: {
        const cp_str *v = (const cp_str *)col->values + first;
        const cp_str *lo = &v[0], *hi = &v[0];
        for (size_t i = 1; i < count; i++) {
            if (str_less(&v[i], lo)) lo = &v[i];
            if (str_less(hi, &v[i])) hi = &v[i];
        }
        if (lo->n > CP_STAT_BYTES || hi->n > CP_STAT_BYTES) break; /* never write truncated bounds */
        if (lo->n) memcpy(m->min, lo->p, lo->n);
        if (hi->n) memcpy(m->max, hi->p, hi->n);
        m->min_len = lo->n;
        m->max_len = hi->n;
        m->has_minmax = 1;
        break;
    }
    default: break; /* FIXED_LEN_BYTE_ARRAY decimals: null count only */
    }
}

/* Bits per level for levels up to `max`. */
static int level_width(int max) {
    int width = 0;
    while ((1 << width) <= max) width++;
    return width;
}

/* Appends one level block of a version 1 page: its byte length, then the RLE/bit-packed levels. */
static void put_levels(cp_buf *body, const uint8_t *levels, size_t n, int max) {
    size_t at = body->len;
    cp_buf_u32le(body, 0); /* patched below */
    rle_encode_levels(body, levels, n, level_width(max));
    if (body->failed) return;
    uint32_t length = (uint32_t)(body->len - at - 4);
    body->data[at] = (uint8_t)length;
    body->data[at + 1] = (uint8_t)(length >> 8);
    body->data[at + 2] = (uint8_t)(length >> 16);
    body->data[at + 3] = (uint8_t)(length >> 24);
}

int cp_encode_column(cp_encoder *enc, const cp_column *col, size_t row0, size_t rows, size_t value0, cp_buf *out,
                     cp_chunk_meta *meta, cp_error *err) {
    memset(meta, 0, sizeof *meta);
    meta->dictionary_offset = -1;
    if (col->max_def < 1 || col->max_def > 255 || col->max_rep < 0 || col->max_rep > col->max_def) {
        cp_fail(err, CP_INTERNAL, "internal error: a column has impossible levels");
        return -1;
    }
    size_t count = 0;
    const uint8_t *def = col->def + row0, *rep = col->max_rep ? col->rep + row0 : NULL;
    const uint8_t present = (uint8_t)col->max_def;
    if (present == 1) {
        for (size_t r = 0; r < rows; r++) count += def[r];
    } else {
        for (size_t r = 0; r < rows; r++) count += def[r] == present;
    }
    meta->values = (int64_t)rows;
    meta->nulls = (int64_t)(rows - count);
    statistics(col, value0, count, meta);

    size_t uniques = 0;
    int dict = 0;
    if (col->physical == PQ_BYTE_ARRAY) {
        dict = build_dictionary(enc, (const cp_str *)col->values + value0, count, &uniques);
        if (dict < 0) {
            CP_OOM(err);
            return -1;
        }
    }
    int width = 1;
    if (dict) {
        while (width < 32 && ((uint64_t)1 << width) < uniques) width++;
        meta->dictionary = 1;
        meta->dictionary_offset = (int64_t)out->len;
        enc->body.len = 0;
        const cp_str *u = enc->uniques;
        for (size_t i = 0; i < uniques; i++) {
            cp_buf_u32le(&enc->body, u[i].n);
            cp_buf_put(&enc->body, u[i].p, u[i].n);
        }
        if (write_page(enc, out, PAGE_DICTIONARY, (int32_t)uniques, ENC_PLAIN, &meta->compressed, &meta->uncompressed,
                       err))
            return -1;
    }

    meta->data_offset = (int64_t)out->len;
    size_t r = 0, v = 0;
    const cp_str *strs = col->physical == PQ_BYTE_ARRAY ? (const cp_str *)col->values + value0 : NULL;
    do {
        /* one page: up to PAGE_MAX_ROWS entries and about PAGE_MAX_BYTES of values, ending before a record starts */
        size_t page_rows = 0, page_values = 0, bytes = 0;
        while (r + page_rows < rows &&
               ((page_rows < PAGE_MAX_ROWS && bytes < PAGE_MAX_BYTES) || (rep && rep[r + page_rows] != 0))) {
            if (def[r + page_rows] == present) {
                bytes += strs && !dict ? 4 + (size_t)strs[v + page_values].n : col->value_size;
                page_values++;
            }
            page_rows++;
        }
        enc->body.len = 0;
        if (rep) put_levels(&enc->body, rep + r, page_rows, col->max_rep);
        put_levels(&enc->body, def + r, page_rows, col->max_def);
        if (dict) {
            cp_buf_byte(&enc->body, (uint8_t)width);
            rle_encode_u32(&enc->body, enc->indices + v, page_values, width);
        } else {
            plain_values(&enc->body, col, value0 + v, page_values);
        }
        if (page_rows > INT32_MAX ||
            write_page(enc, out, PAGE_DATA, (int32_t)page_rows, dict ? ENC_RLE_DICTIONARY : ENC_PLAIN,
                       &meta->compressed, &meta->uncompressed, err))
            return -1;
        r += page_rows;
        v += page_values;
    } while (r < rows);
    return 0;
}

/* ---------------------------------------------------------------------------------------------------------------
 * Footer
 * ------------------------------------------------------------------------------------------------------------- */
static void leaf_element(cp_thrift *t, const uint8_t *name, size_t name_len, const cp_column *col) {
    th_list_struct(t);
    th_field_i32(t, 1, col->physical);
    if (col->physical == PQ_FLBA) th_field_i32(t, 2, col->flba_length);
    th_field_i32(t, 3, 1); /* OPTIONAL */
    th_field_binary(t, 4, name, name_len);
    cp_type ty = col->type;
    int converted = -1;
    switch (ty.kind) {
    case CP_VARCHAR: converted = 0; break;      /* UTF8 */
    case CP_TINYINT: converted = 15; break;     /* INT_8 */
    case CP_SMALLINT: converted = 16; break;    /* INT_16 */
    case CP_INTEGER: converted = 17; break;     /* INT_32 */
    case CP_DECIMAL: converted = 5; break;      /* DECIMAL */
    case CP_DATE: converted = 6; break;         /* DATE */
    case CP_TIMESTAMPTZ: converted = 10; break; /* TIMESTAMP_MICROS */
    default: break;
    }
    if (converted >= 0) th_field_i32(t, 6, converted);
    if (ty.kind == CP_DECIMAL) {
        th_field_i32(t, 7, ty.scale);
        th_field_i32(t, 8, ty.precision);
    }
    switch (ty.kind) {
    case CP_VARCHAR:
        th_field_struct(t, 10);
        th_field_struct(t, 1); /* STRING */
        th_end(t);
        th_end(t);
        break;
    case CP_TINYINT:
    case CP_SMALLINT:
    case CP_INTEGER:
        th_field_struct(t, 10);
        th_field_struct(t, 10); /* INTEGER */
        th_field_byte(t, 1, (int8_t)(ty.kind == CP_TINYINT ? 8 : ty.kind == CP_SMALLINT ? 16 : 32));
        th_field_bool(t, 2, 1);
        th_end(t);
        th_end(t);
        break;
    case CP_DECIMAL:
        th_field_struct(t, 10);
        th_field_struct(t, 5); /* DECIMAL */
        th_field_i32(t, 1, ty.scale);
        th_field_i32(t, 2, ty.precision);
        th_end(t);
        th_end(t);
        break;
    case CP_DATE:
        th_field_struct(t, 10);
        th_field_struct(t, 6); /* DATE */
        th_end(t);
        th_end(t);
        break;
    case CP_TIMESTAMP:
    case CP_TIMESTAMP_NS:
    case CP_TIMESTAMPTZ:
    case CP_TIME:
        th_field_struct(t, 10);
        th_field_struct(t, ty.kind == CP_TIME ? 7 : 8); /* TIME or TIMESTAMP */
        th_field_bool(t, 1, ty.kind == CP_TIMESTAMPTZ);   /* isAdjustedToUTC */
        th_field_struct(t, 2);                            /* unit */
        th_field_struct(t, ty.kind == CP_TIMESTAMP_NS ? 3 : 2); /* NANOS or MICROS */
        th_end(t);
        th_end(t);
        th_end(t);
        th_end(t);
        break;
    default: break;
    }
    th_end(t);
}


static void group_element(cp_thrift *t, const cp_schema_elem *e) {
    th_list_struct(t);
    th_field_i32(t, 3, e->repetition);
    th_field_binary(t, 4, e->name, e->name_len);
    th_field_i32(t, 5, e->children);
    if (e->list) {
        th_field_i32(t, 6, 3); /* LIST */
        th_field_struct(t, 10);
        th_field_struct(t, 3); /* LIST */
        th_end(t);
        th_end(t);
    }
    th_end(t);
}

int cp_write_footer_tree(cp_buf *out, const cp_schema_elem *elems, size_t nelems, size_t top, const cp_column *leaves,
                         size_t nleaves, const cp_rowgroup_meta *groups, size_t ngroups, int64_t rows) {
    /* path_in_schema of every leaf: the names from its top-level column down to it, found with a stack of the groups
       being walked and how many of their children are left */
    size_t *path_len = (size_t *)cp_alloc_array(nleaves ? nleaves : 1, sizeof(size_t));
    size_t *path_at = (size_t *)cp_alloc_array(nleaves ? nleaves : 1, sizeof(size_t));
    size_t *stack = (size_t *)cp_alloc_array(nelems ? nelems : 1, sizeof(size_t));
    size_t *left = (size_t *)cp_alloc_array(nelems ? nelems : 1, sizeof(size_t));
    size_t *names = NULL, nnames = 0, names_cap = 0;
    int rc = -1;
    if (!path_len || !path_at || !stack || !left) goto done;
    size_t depth = 0, leaf = 0;
    for (size_t i = 0; i < nelems; i++) {
        if (elems[i].children < 0) {
            if (leaf == nleaves) goto done;
            size_t need = nnames + depth + 1;
            size_t *grown = (size_t *)cp_grow_array(names, &names_cap, need, sizeof(size_t));
            if (!grown) goto done;
            names = grown;
            path_at[leaf] = nnames;
            path_len[leaf] = depth + 1;
            for (size_t d = 0; d < depth; d++) names[nnames++] = stack[d];
            names[nnames++] = i;
            leaf++;
            while (depth > 0 && --left[depth - 1] == 0) depth--; /* groups whose last child this was */
        } else {
            if (elems[i].children == 0) goto done;
            stack[depth] = i;
            left[depth] = (size_t)elems[i].children;
            depth++;
        }
    }
    if (leaf != nleaves || depth != 0) goto done;

    size_t start = out->len;
    cp_thrift t;
    th_init(&t, out);
    th_field_i32(&t, 1, 1); /* version */
    th_field_list(&t, 2, TH_STRUCT, nelems + 1);
    th_list_struct(&t);
    th_field_binary(&t, 4, "schema", 6);
    th_field_i32(&t, 5, (int32_t)top);
    th_end(&t);
    for (size_t i = 0, l = 0; i < nelems; i++) {
        if (elems[i].children < 0) leaf_element(&t, elems[i].name, elems[i].name_len, &leaves[l++]);
        else group_element(&t, &elems[i]);
    }
    th_field_i64(&t, 3, rows);
    th_field_list(&t, 4, TH_STRUCT, ngroups);
    for (size_t g = 0; g < ngroups; g++) {
        const cp_rowgroup_meta *rg = &groups[g];
        th_list_struct(&t);
        th_field_list(&t, 1, TH_STRUCT, nleaves);
        for (size_t c = 0; c < nleaves; c++) {
            const cp_chunk_meta *m = &rg->columns[c];
            int64_t chunk_start = m->dictionary_offset >= 0 ? m->dictionary_offset : m->data_offset;
            th_list_struct(&t);
            th_field_i64(&t, 2, chunk_start); /* file_offset */
            th_field_struct(&t, 3);           /* ColumnMetaData */
            th_field_i32(&t, 1, leaves[c].physical);
            if (m->dictionary) {
                th_field_list(&t, 2, TH_I32, 3);
                th_list_i32(&t, ENC_RLE_DICTIONARY);
                th_list_i32(&t, ENC_PLAIN);
                th_list_i32(&t, ENC_RLE);
            } else {
                th_field_list(&t, 2, TH_I32, 2);
                th_list_i32(&t, ENC_PLAIN);
                th_list_i32(&t, ENC_RLE);
            }
            th_field_list(&t, 3, TH_BINARY, path_len[c]);
            for (size_t k = 0; k < path_len[c]; k++) {
                const cp_schema_elem *e = &elems[names[path_at[c] + k]];
                th_list_binary(&t, e->name, e->name_len);
            }
            th_field_i32(&t, 4, CODEC_ZSTD);
            th_field_i64(&t, 5, m->values);
            th_field_i64(&t, 6, m->uncompressed);
            th_field_i64(&t, 7, m->compressed);
            th_field_i64(&t, 9, m->data_offset);
            if (m->dictionary_offset >= 0) th_field_i64(&t, 11, m->dictionary_offset);
            th_field_struct(&t, 12); /* Statistics */
            th_field_i64(&t, 3, m->nulls);
            if (m->has_minmax) {
                th_field_binary(&t, 5, m->max, m->max_len);
                th_field_binary(&t, 6, m->min, m->min_len);
            }
            th_end(&t);
            th_end(&t); /* ColumnMetaData */
            th_end(&t); /* ColumnChunk */
        }
        th_field_i64(&t, 2, rg->uncompressed);
        th_field_i64(&t, 3, rg->rows);
        th_field_i64(&t, 5, rg->offset);
        th_field_i64(&t, 6, rg->compressed);
        if (g < 32768) th_field_i16(&t, 7, (int16_t)g);
        th_end(&t);
    }
    static const char created_by[] = "csvparquet 1.1.0 (C)";
    th_field_binary(&t, 6, created_by, sizeof created_by - 1);
    th_field_list(&t, 7, TH_STRUCT, nleaves);
    for (size_t c = 0; c < nleaves; c++) {
        th_list_struct(&t);
        th_field_struct(&t, 1); /* TYPE_ORDER */
        th_end(&t);
        th_end(&t);
    }
    cp_buf_byte(out, 0); /* end of FileMetaData */
    size_t length = out->len - start;
    if (length > UINT32_MAX) goto done;
    cp_buf_u32le(out, (uint32_t)length);
    cp_buf_put(out, "PAR1", 4);
    rc = out->failed ? -1 : 0;
done:
    free(path_len);
    free(path_at);
    free(stack);
    free(left);
    free(names);
    return rc;
}

int cp_write_footer(cp_buf *out, const char *const *names, const cp_column *columns, size_t ncols,
                    const cp_rowgroup_meta *groups, size_t ngroups, int64_t rows) {
    cp_schema_elem *elems = (cp_schema_elem *)cp_alloc_array(ncols ? ncols : 1, sizeof(cp_schema_elem));
    if (!elems) return -1;
    for (size_t c = 0; c < ncols; c++) {
        elems[c].name = (const uint8_t *)names[c];
        elems[c].name_len = strlen(names[c]);
        elems[c].repetition = 1;
        elems[c].children = -1;
        elems[c].list = 0;
    }
    int rc = cp_write_footer_tree(out, elems, ncols, ncols, columns, ncols, groups, ngroups, rows);
    free(elems);
    return rc;
}
