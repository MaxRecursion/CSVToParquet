/*
 * CSV to Parquet: strict RFC 4180 parsing, chunked so that chunks parse, convert and encode in parallel.
 *
 * Chunk boundaries are line feeds preceded by an even number of quote characters. In strict CSV every quote opens,
 * closes or escapes ("") a quoted field, so the parity tells whether a position is inside quotes; a stray quote is a
 * syntax error in the chunk containing it, and errors are reported from the earliest failing chunk, so a chunked
 * parse gives exactly the result of a serial one.
 *
 * Pass 0 counts quotes per megabyte block (parallel). A UTF-8 pass then validates every chunk, so invalid UTF-8 is
 * reported wherever it is, before any record is parsed. Pass 1 infers every column's type from every value. Pass 2
 * builds typed columns and encodes row groups. Unquoted empty fields are NULL; a quoted empty field is an empty
 * string in a VARCHAR column and NULL in a typed one. Blank lines are skipped.
 */
#include <stdio.h>

#include "cp.h"

#if defined(__SSE2__) || defined(_M_X64) || defined(_M_AMD64)
#include <emmintrin.h>
#define CP_SSE2 1
#endif

#define BLOCK (1u << 20)

typedef struct field {
    const uint8_t *p;
    size_t n;
    uint8_t quoted;
    uint8_t escaped;
} field;

typedef struct fields {
    field *v;
    size_t n, cap;
} fields;

typedef struct parser {
    const uint8_t *data;
    size_t len;
    size_t pos;
    uint8_t delim;
    const uint8_t *cls; /* 1 for the delimiter, '\n' and '"' */
} parser;

static int grow_fields(fields *f) {
    field *v = (field *)cp_grow_array(f->v, &f->cap, f->n + 1, sizeof(field));
    if (!v) return -1;
    f->v = v;
    return 0;
}

static inline int push_field(fields *f, const uint8_t *p, size_t n, int quoted, int escaped) {
    if (f->n == f->cap && grow_fields(f)) return -1;
    field *x = &f->v[f->n++];
    x->p = p;
    x->n = n;
    x->quoted = (uint8_t)quoted;
    x->escaped = (uint8_t)escaped;
    return 0;
}

#if defined(CP_SSE2)
static inline unsigned ctz32(unsigned x) {
#if defined(__GNUC__) || defined(__clang__)
    return (unsigned)__builtin_ctz(x);
#elif defined(_MSC_VER)
    unsigned long i;
    _BitScanForward(&i, x);
    return (unsigned)i;
#else
    unsigned n = 0;
    while (!(x & 1u)) {
        x >>= 1;
        n++;
    }
    return n;
#endif
}
#endif

/* The index of the first delimiter, line feed or quote at or after `i`, or the end of the data. */
static inline size_t scan_field(const parser *ps, size_t i) {
    const uint8_t *d = ps->data;
    size_t len = ps->len;
#if defined(CP_SSE2)
    const __m128i delim = _mm_set1_epi8((char)ps->delim), lf = _mm_set1_epi8('\n'), quote = _mm_set1_epi8('"');
    while (len - i >= 16) {
        __m128i v = _mm_loadu_si128((const __m128i *)(const void *)(d + i));
        __m128i hit = _mm_or_si128(_mm_or_si128(_mm_cmpeq_epi8(v, delim), _mm_cmpeq_epi8(v, lf)), _mm_cmpeq_epi8(v, quote));
        unsigned mask = (unsigned)_mm_movemask_epi8(hit);
        if (mask) return i + ctz32(mask);
        i += 16;
    }
#endif
    const uint8_t *cls = ps->cls;
    while (i < len && !cls[d[i]]) i++;
    return i;
}

/* 1: a record; 0: end of data; -1: syntax error (*at, *why); -2: out of memory */
static int next_record(parser *ps, fields *f, size_t *at, const char **why) {
    const uint8_t *d = ps->data;
    size_t len = ps->len;
    for (;;) {
        if (ps->pos >= len) return 0;
        if (d[ps->pos] == '\n') {
            ps->pos++;
        } else if (d[ps->pos] == '\r' && ps->pos + 1 < len && d[ps->pos + 1] == '\n') {
            ps->pos += 2;
        } else {
            break;
        }
    }
    f->n = 0;
    for (;;) {
        size_t start = ps->pos;
        if (start < len && d[start] == '"') {
            size_t content = start + 1, search = content, close;
            int escaped = 0;
            for (;;) {
                const uint8_t *q = search < len ? (const uint8_t *)memchr(d + search, '"', len - search) : NULL;
                if (!q) {
                    *at = start;
                    *why = "a quoted field is never closed";
                    return -1;
                }
                size_t qi = (size_t)(q - d);
                if (qi + 1 < len && d[qi + 1] == '"') {
                    escaped = 1;
                    search = qi + 2;
                } else {
                    close = qi;
                    break;
                }
            }
            if (push_field(f, d + content, close - content, 1, escaped)) return -2;
            size_t after = close + 1;
            if (after >= len) {
                ps->pos = len;
                return 1;
            }
            uint8_t c = d[after];
            if (c == ps->delim) {
                ps->pos = after + 1;
            } else if (c == '\n') {
                ps->pos = after + 1;
                return 1;
            } else if (c == '\r' && after + 1 < len && d[after + 1] == '\n') {
                ps->pos = after + 2;
                return 1;
            } else {
                *at = after;
                *why = "unexpected character after a closing quote (quotes inside a quoted field must be doubled)";
                return -1;
            }
        } else {
            size_t i = scan_field(ps, start);
            if (i < len && d[i] == '"') {
                *at = i;
                *why = "a quote inside an unquoted field (quote the whole field and double inner quotes)";
                return -1;
            }
            size_t value_end = i;
            if (i < len && d[i] == '\n' && i > start && d[i - 1] == '\r') value_end--;
            if (push_field(f, d + start, value_end - start, 0, 0)) return -2;
            if (i >= len) {
                ps->pos = len;
                return 1;
            }
            ps->pos = i + 1;
            if (d[i] == '\n') return 1;
        }
    }
}

/* The field's value, unescaping "" into `scratch` when needed. NULL on out of memory. */
static const uint8_t *unescape(const field *x, cp_buf *scratch, size_t *n);

static inline const uint8_t *field_value(const field *x, cp_buf *scratch, size_t *n) {
    if (!x->escaped) {
        *n = x->n;
        return x->p;
    }
    return unescape(x, scratch, n);
}

/* The value of a quoted field with doubled quotes, in `scratch`. */
static const uint8_t *unescape(const field *x, cp_buf *scratch, size_t *n) {
    scratch->len = 0;
    if (cp_buf_reserve(scratch, x->n) != 0) return NULL;
    const uint8_t *p = x->p, *end = x->p + x->n;
    while (p < end) {
        const uint8_t *q = (const uint8_t *)memchr(p, '"', (size_t)(end - p));
        if (!q) {
            cp_buf_put(scratch, p, (size_t)(end - p));
            break;
        }
        cp_buf_put(scratch, p, (size_t)(q - p) + 1);
        p = q + 2;
    }
    *n = scratch->len;
    return scratch->data;
}

static size_t line_of(const uint8_t *bytes, size_t len, size_t offset) {
    size_t line = 1;
    if (offset > len) offset = len;
    for (size_t i = 0; i < offset; i++) line += bytes[i] == '\n';
    return line;
}

/* Quote characters in p[0, n), eight bytes at a time. */
static size_t count_quotes(const uint8_t *p, size_t n) {
    const uint64_t ones = 0x0101010101010101ull, low7 = 0x7F7F7F7F7F7F7F7Full, quotes = ones * '"';
    size_t c = 0, i = 0;
    while (i + 8 <= n) {
        /* each byte lane counts up to 255 matches before the lanes are summed */
        uint64_t lanes = 0;
        for (int k = 0; k < 255 && i + 8 <= n; k++, i += 8) {
            uint64_t w;
            memcpy(&w, p + i, 8);
            uint64_t x = w ^ quotes;                       /* zero bytes where there is a quote */
            lanes += (~(((x & low7) + low7) | x | low7)) >> 7; /* 1 in each such byte, no carries */
        }
        lanes = (lanes & 0x00FF00FF00FF00FFull) + ((lanes >> 8) & 0x00FF00FF00FF00FFull);
        lanes = (lanes & 0x0000FFFF0000FFFFull) + ((lanes >> 16) & 0x0000FFFF0000FFFFull);
        c += (size_t)((lanes & 0xFFFFFFFFull) + (lanes >> 32));
    }
    for (; i < n; i++) c += p[i] == '"';
    return c;
}

/* ---------------------------------------------------------------------------------------------------------------
 * Conversion state
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct conv {
    const uint8_t *bytes; /* the input after any byte-order mark */
    size_t len;
    const uint8_t *body;  /* records after the header */
    size_t body_start;
    size_t body_len;
    uint8_t delim;
    uint8_t cls[256];
    size_t width;     /* header columns */
    char **header;    /* header names */
    size_t ncols;     /* output columns */
    size_t *input_of; /* output column -> header column */
    int *output_of;   /* header column -> output column or -1 */
    cp_type *types;
    char **names; /* output names (point into header or schema) */
    size_t *bounds;
    size_t nchunks;
    size_t *quote_counts;
    size_t *row_counts; /* per chunk, from inference */
    cp_infer *merged;
    int64_t max_rows;
    int threads;
    int level;
    cp_encoder *encoders;
    cp_write_fn write;
    void *write_ctx;
    uint64_t written;
    cp_rowgroup_meta *groups;
    size_t ngroups, groups_cap;
    int64_t total_rows;
} conv;

static void syntax_error(const conv *c, size_t absolute, const char *why, cp_error *err) {
    cp_fail(err, CP_INVALID_INPUT, "CSV syntax error on line %zu (byte %zu): %s", line_of(c->bytes, c->len, absolute),
            absolute, why);
}

static int check_utf8(const conv *c, size_t absolute, const uint8_t *p, size_t n, cp_error *err) {
    size_t valid = cp_utf8_valid_prefix(p, n);
    if (valid == n) return 0;
    size_t at = absolute + valid;
    cp_fail(err, CP_INVALID_INPUT, "the CSV is not valid UTF-8 at line %zu (byte %zu); re-save it as UTF-8",
            line_of(c->bytes, c->len, at), at);
    return -1;
}

static void field_count_error(const conv *c, size_t absolute, size_t found, cp_error *err) {
    cp_fail(err, CP_INVALID_INPUT, "CSV line %zu has %zu fields but the header has %zu",
            line_of(c->bytes, c->len, absolute), found, c->width);
}

/* Pass 0: quotes per block */
static int count_task(void *ctx, size_t i, int worker, const cp_stop *stop, void **result, cp_error *err) {
    (void)worker;
    (void)stop;
    (void)err;
    conv *c = (conv *)ctx;
    size_t start = i * (size_t)BLOCK;
    size_t n = c->body_len - start < BLOCK ? c->body_len - start : BLOCK;
    c->quote_counts[i] = count_quotes(c->body + start, n);
    *result = NULL;
    return CP_OK;
}

/* UTF-8 pass: every chunk is validated before any record is parsed, so invalid UTF-8 anywhere in the file is the
   reported error however the file is chunked. Chunks end at line feeds, so no sequence spans two chunks. */
static int utf8_task(void *ctx, size_t i, int worker, const cp_stop *stop, void **result, cp_error *err) {
    (void)worker;
    (void)stop;
    const conv *c = (const conv *)ctx;
    size_t start = c->bounds[i];
    *result = NULL;
    return check_utf8(c, c->body_start + start, c->body + start, c->bounds[i + 1] - start, err) ? CP_INVALID_INPUT
                                                                                                : CP_OK;
}

static int ignore_consume(void *ctx, size_t i, void *result, cp_error *err) {
    (void)ctx;
    (void)i;
    (void)result;
    (void)err;
    return CP_OK;
}

static int chunk_bounds(conv *c, size_t target, cp_cancel *cancel, cp_error *err) {
    size_t len = c->body_len;
    if (len <= target) {
        c->bounds = (size_t *)cp_alloc_array(2, sizeof(size_t));
        if (!c->bounds) {
            CP_OOM(err);
            return CP_INTERNAL;
        }
        c->bounds[0] = 0;
        c->bounds[1] = len;
        c->nchunks = 1;
        return CP_OK;
    }
    size_t blocks = (len + BLOCK - 1) / BLOCK;
    c->quote_counts = (size_t *)cp_alloc_array(blocks, sizeof(size_t));
    if (!c->quote_counts) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    int rc = cp_run_ordered(blocks, c->threads, blocks, count_task, ignore_consume, NULL, c, cancel, err);
    if (rc != CP_OK) return rc;
    unsigned char *parity = (unsigned char *)malloc(blocks);
    size_t cap = 0, n = 0;
    size_t *bounds = (size_t *)cp_grow_array(NULL, &cap, len / target + 3, sizeof(size_t));
    if (!parity || !bounds) {
        free(parity);
        free(bounds);
        CP_OOM(err);
        return CP_INTERNAL;
    }
    size_t total = 0;
    for (size_t b = 0; b < blocks; b++) {
        parity[b] = (unsigned char)(total & 1);
        total += c->quote_counts[b];
    }
    bounds[n++] = 0;
    size_t at = target;
    while (at < len) {
        size_t b = at / BLOCK;
        int odd = (int)((parity[b] + count_quotes(c->body + b * BLOCK, at - b * BLOCK)) & 1);
        size_t i = at, boundary = len;
        while (i < len) {
            uint8_t ch = c->body[i];
            if (ch == '"') {
                odd = !odd;
            } else if (ch == '\n' && !odd) {
                boundary = i + 1;
                break;
            }
            i++;
        }
        if (boundary >= len) break;
        if (n + 2 > cap) {
            size_t *nb = (size_t *)cp_grow_array(bounds, &cap, n + 2, sizeof(size_t));
            if (!nb) {
                free(parity);
                free(bounds);
                CP_OOM(err);
                return CP_INTERNAL;
            }
            bounds = nb;
        }
        bounds[n++] = boundary;
        at = boundary + target;
    }
    bounds[n++] = len;
    free(parity);
    c->bounds = bounds;
    c->nchunks = n - 1;
    return CP_OK;
}

#ifdef CP_TESTING
size_t cp_testing_chunk_target; /* tests force tiny chunks to exercise chunk boundaries */
#endif

static size_t chunk_target(const conv *c) {
#ifdef CP_TESTING
    if (cp_testing_chunk_target) return cp_testing_chunk_target;
#endif
    size_t sample = c->body_len < (4u << 20) ? c->body_len : (4u << 20);
    size_t lines = 0;
    for (size_t i = 0; i < sample; i++) lines += c->body[i] == '\n';
    if (lines == 0) lines = 1;
    size_t row_bytes = (sample + lines - 1) / lines;
    if (row_bytes == 0) row_bytes = 1;
    size_t by_rows;
    if (!cp_mul_size(row_bytes, (size_t)c->max_rows, &by_rows)) by_rows = SIZE_MAX;
    size_t by_threads = c->body_len / ((size_t)c->threads * 2);
    size_t floor_threads = by_threads > (1u << 20) ? by_threads : (1u << 20);
    size_t target = by_rows;
    if (target > (16u << 20)) target = 16u << 20;
    if (target > floor_threads) target = floor_threads;
    if (target < (64u << 10)) target = 64u << 10;
    return target;
}

/* ---------------------------------------------------------------------------------------------------------------
 * Pass 1: inference
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct infer_result {
    size_t rows;
    cp_infer state[1]; /* width entries */
} infer_result;

static int infer_task(void *ctx, size_t i, int worker, const cp_stop *stop, void **result, cp_error *err) {
    (void)worker;
    conv *c = (conv *)ctx;
    size_t start = c->bounds[i], end = c->bounds[i + 1];
    const uint8_t *data = c->body + start;
    size_t n = end - start;
    size_t bytes;
    if (!cp_mul_size(c->width, sizeof(cp_infer), &bytes) || bytes > SIZE_MAX - sizeof(infer_result)) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    infer_result *r = (infer_result *)malloc(sizeof(infer_result) + bytes);
    fields f = {0};
    cp_buf scratch = {0};
    if (!r) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    for (size_t k = 0; k < c->width; k++) cp_infer_init(&r->state[k]);
    r->rows = 0;
    parser ps = {data, n, 0, c->delim, c->cls};
    int status = CP_OK;
    for (;;) {
        size_t at = 0;
        const char *why = NULL;
        int got = next_record(&ps, &f, &at, &why);
        if (got == 0) break;
        if (got == -2) {
            CP_OOM(err);
            status = CP_INTERNAL;
            break;
        }
        if (got < 0) {
            syntax_error(c, c->body_start + start + at, why, err);
            status = CP_INVALID_INPUT;
            break;
        }
        if (f.n != c->width) {
            field_count_error(c, c->body_start + start + (size_t)(f.v[0].p - data), f.n, err);
            status = CP_INVALID_INPUT;
            break;
        }
        for (size_t k = 0; k < f.n; k++) {
            if (f.v[k].n == 0) continue;
            size_t vn;
            const uint8_t *v = field_value(&f.v[k], &scratch, &vn);
            if (!v) {
                CP_OOM(err);
                status = CP_INTERNAL;
                break;
            }
            cp_infer_text(&r->state[k], v, vn);
        }
        if (status != CP_OK) break;
        r->rows++;
        if ((r->rows & 16383) == 0 && cp_stop_requested(stop, i)) {
            status = CP_CANCELLED;
            break;
        }
    }
    free(f.v);
    cp_buf_free(&scratch);
    if (status != CP_OK) {
        free(r);
        return status;
    }
    *result = r;
    return CP_OK;
}

static int infer_consume(void *ctx, size_t i, void *result, cp_error *err) {
    (void)err;
    conv *c = (conv *)ctx;
    infer_result *r = (infer_result *)result;
    for (size_t k = 0; k < c->width; k++) cp_infer_merge(&c->merged[k], &r->state[k]);
    c->row_counts[i] = r->rows;
    free(r);
    return CP_OK;
}

static void free_result(void *ctx, void *result) {
    (void)ctx;
    free(result);
}

/* ---------------------------------------------------------------------------------------------------------------
 * Pass 2: build and encode
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct chunk_result {
    cp_buf out;
    cp_rowgroup_meta *groups;
    size_t ngroups;
} chunk_result;

static void free_chunk_result(void *ctx, void *result) {
    (void)ctx;
    chunk_result *r = (chunk_result *)result;
    if (!r) return;
    cp_buf_free(&r->out);
    for (size_t g = 0; g < r->ngroups; g++) free(r->groups[g].columns);
    free(r->groups);
    free(r);
}

static int append_def(cp_column *col, uint8_t present) {
    if (col->rows == col->def_cap) {
        uint8_t *d = (uint8_t *)cp_grow_array(col->def, &col->def_cap, col->rows + 1, 1);
        if (!d) return -1;
        col->def = d;
    }
    col->def[col->rows++] = present;
    return 0;
}

static void *append_slot(cp_column *col) {
    if (col->count == col->cap) {
        void *v = cp_grow_array(col->values, &col->cap, col->count + 1, col->value_size);
        if (!v) return NULL;
        col->values = v;
    }
    return (uint8_t *)col->values + col->count++ * col->value_size;
}

static void value_error(const conv *c, size_t absolute, size_t out_col, const uint8_t *v, size_t n, const char *why,
                        const char *suffix, cp_error *err) {
    char name[160], value[160], type[48];
    const char *nm = c->names[out_col];
    cp_preview(name, sizeof name, (const uint8_t *)nm, strlen(nm));
    cp_preview(value, sizeof value, v, n);
    cp_type_name(c->types[out_col], type, sizeof type);
    cp_fail(err, CP_INVALID_INPUT, "CSV line %zu, column %s (%s): value %s %s%s", line_of(c->bytes, c->len, absolute),
            name, type, value, why, suffix ? suffix : "");
}

/* Appends one non-empty typed value. Returns 0, or -1 with the reason in *why / *suffix. */
static int append_typed(cp_column *col, const uint8_t *v, size_t n, const char **why, const char **suffix) {
    *suffix = NULL;
    switch (col->type.kind) {
    case CP_BOOLEAN: {
        uint8_t b;
        if (cp_parse_bool(v, n, &b)) {
            *why = "is not a boolean";
            return -1;
        }
        uint8_t *slot = (uint8_t *)append_slot(col);
        if (!slot) goto oom;
        *slot = b;
        return 0;
    }
    case CP_TINYINT:
    case CP_SMALLINT:
    case CP_INTEGER:
    case CP_BIGINT: {
        int64_t lo = INT64_MIN, hi = INT64_MAX;
        const char *name = "BIGINT";
        if (col->type.kind == CP_TINYINT) {
            lo = INT8_MIN;
            hi = INT8_MAX;
            name = "TINYINT";
        } else if (col->type.kind == CP_SMALLINT) {
            lo = INT16_MIN;
            hi = INT16_MAX;
            name = "SMALLINT";
        } else if (col->type.kind == CP_INTEGER) {
            lo = INT32_MIN;
            hi = INT32_MAX;
            name = "INTEGER";
        }
        int64_t x;
        if (cp_parse_integer(v, n, lo, hi, &x, why)) {
            *suffix = col->type.kind == CP_BIGINT ? " for BIGINT"
                      : col->type.kind == CP_INTEGER ? " for INTEGER"
                      : col->type.kind == CP_SMALLINT ? " for SMALLINT"
                                                      : " for TINYINT";
            (void)name;
            return -1;
        }
        void *slot = append_slot(col);
        if (!slot) goto oom;
        if (col->physical == PQ_INT32) {
            int32_t y = (int32_t)x;
            memcpy(slot, &y, 4);
        } else {
            memcpy(slot, &x, 8);
        }
        return 0;
    }
    case CP_DOUBLE: {
        double d;
        if (cp_parse_double(v, n, &d, why)) return -1;
        void *slot = append_slot(col);
        if (!slot) goto oom;
        memcpy(slot, &d, 8);
        return 0;
    }
    case CP_FLOAT: {
        float f;
        if (cp_parse_float(v, n, &f, why)) return -1;
        void *slot = append_slot(col);
        if (!slot) goto oom;
        memcpy(slot, &f, 4);
        return 0;
    }
    case CP_DECIMAL: {
        cp_i128 d;
        if (cp_parse_decimal(v, n, col->type.precision, col->type.scale, &d, why)) {
            *suffix = "";
            return -1;
        }
        void *slot = append_slot(col);
        if (!slot) goto oom;
        if (col->physical == PQ_INT32) {
            int32_t y = (int32_t)(int64_t)d.lo;
            memcpy(slot, &y, 4);
        } else if (col->physical == PQ_INT64) {
            int64_t y = (int64_t)d.lo;
            memcpy(slot, &y, 8);
        } else {
            memcpy(slot, &d, sizeof d);
        }
        return 0;
    }
    case CP_DATE: {
        const uint8_t *t = v;
        size_t tn = n;
        while (tn && (t[0] == ' ' || t[0] == '\t' || t[0] == '\n' || t[0] == '\r' || t[0] == 0x0C)) {
            t++;
            tn--;
        }
        while (tn && (t[tn - 1] == ' ' || t[tn - 1] == '\t' || t[tn - 1] == '\n' || t[tn - 1] == '\r' || t[tn - 1] == 0x0C)) tn--;
        int32_t days;
        if (cp_parse_date(t, tn, &days)) {
            *why = "is not an ISO date (YYYY-MM-DD)";
            return -1;
        }
        void *slot = append_slot(col);
        if (!slot) goto oom;
        memcpy(slot, &days, 4);
        return 0;
    }
    case CP_TIMESTAMP:
    case CP_TIMESTAMPTZ:
    case CP_TIMESTAMP_NS: {
        const uint8_t *t = v;
        size_t tn = n;
        while (tn && (t[0] == ' ' || t[0] == '\t' || t[0] == '\n' || t[0] == '\r' || t[0] == 0x0C)) {
            t++;
            tn--;
        }
        while (tn && (t[tn - 1] == ' ' || t[tn - 1] == '\t' || t[tn - 1] == '\n' || t[tn - 1] == '\r' || t[tn - 1] == 0x0C)) tn--;
        cp_timestamp ts;
        if (cp_parse_timestamp_or_date(t, tn, &ts)) {
            *why = "is not an ISO timestamp";
            return -1;
        }
        int64_t x;
        if (col->type.kind == CP_TIMESTAMP_NS) {
            if (cp_timestamp_nanos(&ts, &x)) {
                *why = "is outside the TIMESTAMP_NS range (1677-2262)";
                return -1;
            }
        } else if (cp_timestamp_micros(&ts, &x)) {
            *why = "has sub-microsecond precision; declare TIMESTAMP_NS";
            return -1;
        }
        void *slot = append_slot(col);
        if (!slot) goto oom;
        memcpy(slot, &x, 8);
        return 0;
    }
    case CP_TIME: {
        const uint8_t *t = v;
        size_t tn = n;
        while (tn && (t[0] == ' ' || t[0] == '\t' || t[0] == '\n' || t[0] == '\r' || t[0] == 0x0C)) {
            t++;
            tn--;
        }
        while (tn && (t[tn - 1] == ' ' || t[tn - 1] == '\t' || t[tn - 1] == '\n' || t[tn - 1] == '\r' || t[tn - 1] == 0x0C)) tn--;
        int64_t nanos;
        int frac;
        if (cp_parse_time(t, tn, &nanos, &frac)) {
            *why = "is not a time (HH:MM:SS)";
            return -1;
        }
        if (nanos % 1000 != 0) {
            *why = "has sub-microsecond precision";
            return -1;
        }
        int64_t micros = nanos / 1000;
        void *slot = append_slot(col);
        if (!slot) goto oom;
        memcpy(slot, &micros, 8);
        return 0;
    }
    default: break;
    }
    *why = "has an unsupported type";
    return -1;
oom:
    *why = NULL;
    return -2;
}

static int build_task(void *ctx, size_t i, int worker, const cp_stop *stop, void **result, cp_error *err) {
    conv *c = (conv *)ctx;
    size_t start = c->bounds[i], end = c->bounds[i + 1];
    const uint8_t *data = c->body + start;
    size_t n = end - start;
    size_t expected = c->row_counts ? c->row_counts[i] : 1024;

    cp_encoder *enc = &c->encoders[worker];
    if (!enc->zstd && cp_encoder_init(enc, c->level) != 0) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    cp_column *cols = (cp_column *)calloc(c->ncols ? c->ncols : 1, sizeof(cp_column));
    chunk_result *r = (chunk_result *)calloc(1, sizeof(chunk_result));
    fields f = {0};
    cp_buf scratch = {0};
    cp_arena arena = {0};
    int status = CP_OK;
    if (!cols || !r) {
        free(cols);
        free(r);
        CP_OOM(err);
        return CP_INTERNAL;
    }
    for (size_t k = 0; k < c->ncols; k++) {
        if (cp_column_init(&cols[k], c->types[k], expected) != 0) status = CP_INTERNAL;
    }
    if (status != CP_OK) CP_OOM(err);

    parser ps = {data, n, 0, c->delim, c->cls};
    size_t rows = 0;
    while (status == CP_OK) {
        size_t at = 0;
        const char *why = NULL;
        int got = next_record(&ps, &f, &at, &why);
        if (got == 0) break;
        if (got == -2) {
            CP_OOM(err);
            status = CP_INTERNAL;
            break;
        }
        if (got < 0) {
            syntax_error(c, c->body_start + start + at, why, err);
            status = CP_INVALID_INPUT;
            break;
        }
        if (f.n != c->width) {
            field_count_error(c, c->body_start + start + (size_t)(f.v[0].p - data), f.n, err);
            status = CP_INVALID_INPUT;
            break;
        }
        for (size_t k = 0; k < f.n && status == CP_OK; k++) {
            int out = c->output_of[k];
            if (out < 0) continue;
            cp_column *col = &cols[out];
            const field *x = &f.v[k];
            if (x->n == 0 && !x->quoted) {
                if (append_def(col, 0)) status = CP_INTERNAL;
                continue;
            }
            if (col->type.kind == CP_VARCHAR) {
                size_t vn;
                const uint8_t *v = x->p;
                vn = x->n;
                if (x->escaped) {
                    const uint8_t *u = field_value(x, &scratch, &vn);
                    uint8_t *copy = u ? cp_arena_alloc(&arena, vn) : NULL;
                    if (!copy) {
                        status = CP_INTERNAL;
                        break;
                    }
                    memcpy(copy, u, vn);
                    v = copy;
                }
                if (vn > INT32_MAX) {
                    cp_fail(err, CP_INVALID_INPUT, "CSV line %zu: a field is longer than 2 GiB",
                            line_of(c->bytes, c->len, c->body_start + start + (size_t)(x->p - data)));
                    status = CP_INVALID_INPUT;
                    break;
                }
                cp_str *slot = (cp_str *)append_slot(col);
                if (!slot || append_def(col, 1)) {
                    status = CP_INTERNAL;
                    break;
                }
                slot->p = v;
                slot->n = (uint32_t)vn;
                continue;
            }
            if (x->n == 0) {
                if (append_def(col, 0)) status = CP_INTERNAL;
                continue;
            }
            size_t vn;
            const uint8_t *v = field_value(x, &scratch, &vn);
            if (!v) {
                status = CP_INTERNAL;
                break;
            }
            const char *why2 = NULL, *suffix = NULL;
            int rc = append_typed(col, v, vn, &why2, &suffix);
            if (rc == -2) {
                status = CP_INTERNAL;
                break;
            }
            if (rc != 0) {
                value_error(c, c->body_start + start + (size_t)(x->p - data), (size_t)out, v, vn, why2, suffix, err);
                status = CP_INVALID_INPUT;
                break;
            }
            if (append_def(col, 1)) status = CP_INTERNAL;
        }
        if (status == CP_INTERNAL) CP_OOM(err);
        if (status != CP_OK) break;
        rows++;
        if ((rows & 16383) == 0 && cp_stop_requested(stop, i)) {
            status = CP_CANCELLED;
            break;
        }
    }
    free(f.v);
    cp_buf_free(&scratch);

    /* Encode row groups of at most max_rows rows. */
    if (status == CP_OK && rows > 0) {
        size_t per = (size_t)c->max_rows;
        size_t ngroups = (rows + per - 1) / per;
        r->groups = (cp_rowgroup_meta *)calloc(ngroups, sizeof(cp_rowgroup_meta));
        size_t *offsets = (size_t *)calloc(c->ncols ? c->ncols : 1, sizeof(size_t));
        if (!r->groups || !offsets) {
            CP_OOM(err);
            status = CP_INTERNAL;
        }
        for (size_t g = 0; g < ngroups && status == CP_OK; g++) {
            size_t row0 = g * per, nrows = rows - row0 < per ? rows - row0 : per;
            cp_rowgroup_meta *rg = &r->groups[g];
            rg->columns = (cp_chunk_meta *)calloc(c->ncols ? c->ncols : 1, sizeof(cp_chunk_meta));
            if (!rg->columns) {
                CP_OOM(err);
                status = CP_INTERNAL;
                break;
            }
            r->ngroups = g + 1;
            rg->rows = (int64_t)nrows;
            rg->offset = (int64_t)r->out.len;
            for (size_t k = 0; k < c->ncols; k++) {
                if (cp_stop_requested(stop, i)) {
                    status = CP_CANCELLED;
                    break;
                }
                if (cp_encode_column(enc, &cols[k], row0, nrows, offsets[k], &r->out, &rg->columns[k], err) != 0) {
                    status = err->code ? err->code : CP_INTERNAL;
                    break;
                }
                offsets[k] += (size_t)(rg->columns[k].values - rg->columns[k].nulls);
                rg->compressed += rg->columns[k].compressed;
                rg->uncompressed += rg->columns[k].uncompressed;
            }
        }
        free(offsets);
    }
    for (size_t k = 0; k < c->ncols; k++) cp_column_free(&cols[k]);
    free(cols);
    cp_arena_free(&arena);
    if (status == CP_OK && r->out.failed) {
        CP_OOM(err);
        status = CP_INTERNAL;
    }
    if (status != CP_OK) {
        free_chunk_result(NULL, r);
        return status;
    }
    *result = r;
    return CP_OK;
}

static int build_consume(void *ctx, size_t i, void *result, cp_error *err) {
    (void)i;
    conv *c = (conv *)ctx;
    chunk_result *r = (chunk_result *)result;
    int64_t base = (int64_t)c->written;
    if (r->ngroups) {
        cp_rowgroup_meta *g = (cp_rowgroup_meta *)cp_grow_array(c->groups, &c->groups_cap, c->ngroups + r->ngroups,
                                                                sizeof(cp_rowgroup_meta));
        if (!g) {
            free_chunk_result(NULL, r);
            CP_OOM(err);
            return CP_INTERNAL;
        }
        c->groups = g;
    }
    for (size_t k = 0; k < r->ngroups; k++) {
        cp_rowgroup_meta rg = r->groups[k];
        rg.offset += base;
        for (size_t col = 0; col < c->ncols; col++) {
            if (rg.columns[col].dictionary_offset >= 0) rg.columns[col].dictionary_offset += base;
            rg.columns[col].data_offset += base;
        }
        c->groups[c->ngroups++] = rg;
        c->total_rows += rg.rows;
        r->groups[k].columns = NULL; /* now owned by c->groups */
    }
    int rc = CP_OK;
    if (r->out.len && c->write(c->write_ctx, r->out.data, r->out.len) != 0) {
        cp_fail(err, CP_INTERNAL, "the host could not write the Parquet output");
        rc = CP_INTERNAL;
    }
    c->written += r->out.len;
    r->ngroups = 0;
    free_chunk_result(NULL, r);
    return rc;
}

/* ---------------------------------------------------------------------------------------------------------------
 * Entry point
 * ------------------------------------------------------------------------------------------------------------- */
static int ascii_ieq(const char *a, const char *b) {
    for (;; a++, b++) {
        unsigned char x = (unsigned char)*a, y = (unsigned char)*b;
        if (x >= 'A' && x <= 'Z') x = (unsigned char)(x + 32);
        if (y >= 'A' && y <= 'Z') y = (unsigned char)(y + 32);
        if (x != y) return 0;
        if (x == 0) return 1;
    }
}

static void json_string(cp_buf *b, const char *s) {
    static const char hex[] = "0123456789abcdef";
    cp_buf_byte(b, '"');
    for (const unsigned char *p = (const unsigned char *)s; *p; p++) {
        if (*p == '"' || *p == '\\') {
            cp_buf_byte(b, '\\');
            cp_buf_byte(b, *p);
        } else if (*p < 0x20) {
            char u[6] = {'\\', 'u', '0', '0', hex[*p >> 4], hex[*p & 15]};
            cp_buf_put(b, u, 6);
        } else {
            cp_buf_byte(b, *p);
        }
    }
    cp_buf_byte(b, '"');
}

static void set_message(char *message, size_t cap, const char *text, size_t n) {
    if (!message || cap == 0) return;
    size_t k = n < cap - 1 ? n : cap - 1;
    /* do not split a UTF-8 sequence */
    while (k > 0 && k < n && ((unsigned char)text[k] & 0xC0) == 0x80) k--;
    memcpy(message, text, k);
    message[k] = 0;
}

static int validate_options(const cp_options *o, cp_error *err) {
    if (o == NULL || o->struct_size < (int32_t)sizeof(cp_options)) {
        cp_fail(err, CP_BAD_OPTIONS, "missing or incompatible options");
        return -1;
    }
    if (o->zstd_level < 1 || o->zstd_level > 22) {
        cp_fail(err, CP_BAD_OPTIONS, "ZSTD level must be between 1 and 22");
        return -1;
    }
    if (o->delimiter <= 0 || o->delimiter > 127 || o->delimiter == '"' || o->delimiter == '\r' || o->delimiter == '\n') {
        cp_fail(err, CP_BAD_OPTIONS, "the delimiter must be one ASCII character other than a quote or line break");
        return -1;
    }
    if (o->threads < 0 || o->max_row_group_rows < 0 || o->schema_count < 0 || (o->schema_count > 0 && !o->schema)) {
        cp_fail(err, CP_BAD_OPTIONS, "invalid options");
        return -1;
    }
    for (int32_t k = 0; k < o->schema_count; k++) {
        const cp_column_spec *s = &o->schema[k];
        if (!s->name || !s->name[0]) {
            cp_fail(err, CP_BAD_OPTIONS, "schema column names cannot be empty");
            return -1;
        }
        if (s->kind < CP_VARCHAR || s->kind > CP_TIME) {
            cp_fail(err, CP_BAD_OPTIONS, "schema column \"%s\": unsupported type", s->name);
            return -1;
        }
        if (s->kind == CP_DECIMAL && (s->precision < 1 || s->precision > 38 || s->scale < 0 || s->scale > s->precision)) {
            cp_fail(err, CP_BAD_OPTIONS, "DECIMAL needs precision 1-38 and scale 0-precision");
            return -1;
        }
        for (int32_t j = 0; j < k; j++) {
            if (ascii_ieq(o->schema[j].name, s->name)) {
                cp_fail(err, CP_BAD_OPTIONS,
                        "schema column \"%s\" is repeated (DuckDB column names are case-insensitive)", s->name);
                return -1;
            }
        }
    }
    return 0;
}

CP_EXPORT int32_t CP_CALL cp_abi_version(void) { return CP_ABI_VERSION; }

static int run(conv *c, const uint8_t *data, uint64_t length, const cp_options *o, cp_cancel *cancel, cp_error *err,
               cp_buf *summary) {
    if (validate_options(o, err)) return CP_BAD_OPTIONS;
    if (length == 0 || data == NULL) {
        cp_fail(err, CP_INVALID_INPUT, "the upload is empty");
        return CP_INVALID_INPUT;
    }
    if (length > (uint64_t)SIZE_MAX) {
        cp_fail(err, CP_INVALID_INPUT, "the upload is too large for this process");
        return CP_INVALID_INPUT;
    }
    size_t len = (size_t)length;
    if (len >= 2 && ((data[0] == 0xFF && data[1] == 0xFE) || (data[0] == 0xFE && data[1] == 0xFF))) {
        cp_fail(err, CP_INVALID_INPUT, "the CSV is UTF-16 (\"Unicode Text\"); save it as CSV UTF-8");
        return CP_INVALID_INPUT;
    }
    if (len >= 3 && data[0] == 0xEF && data[1] == 0xBB && data[2] == 0xBF) {
        data += 3;
        len -= 3;
    }
    int blank = 1;
    for (size_t k = 0; k < len && blank; k++) {
        uint8_t ch = data[k];
        blank = ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' || ch == 0x0C;
    }
    if (blank) {
        cp_fail(err, CP_INVALID_INPUT, "the upload is empty");
        return CP_INVALID_INPUT;
    }

    c->bytes = data;
    c->len = len;
    c->delim = (uint8_t)o->delimiter;
    c->cls[c->delim] = 1;
    c->cls['\n'] = 1;
    c->cls['"'] = 1;
    c->level = o->zstd_level;
    c->max_rows = o->max_row_group_rows > 0 ? o->max_row_group_rows : CP_DEFAULT_ROW_GROUP_ROWS;
    c->threads = o->threads > 0 ? o->threads : cp_cpu_count();
    if (c->threads > 256) c->threads = 256;

    /* Header */
    parser ps = {data, len, 0, c->delim, c->cls};
    fields f = {0};
    cp_buf scratch = {0};
    size_t at = 0;
    const char *why = NULL;
    int got = next_record(&ps, &f, &at, &why);
    if (got == -2) {
        free(f.v);
        CP_OOM(err);
        return CP_INTERNAL;
    }
    if (got < 0) {
        free(f.v);
        syntax_error(c, at, why, err);
        return CP_INVALID_INPUT;
    }
    c->width = f.n;
    c->header = (char **)calloc(f.n ? f.n : 1, sizeof(char *));
    if (!c->header) {
        free(f.v);
        CP_OOM(err);
        return CP_INTERNAL;
    }
    int status = CP_OK;
    for (size_t k = 0; k < f.n && status == CP_OK; k++) {
        size_t vn;
        const uint8_t *v = field_value(&f.v[k], &scratch, &vn);
        if (!v) {
            CP_OOM(err);
            status = CP_INTERNAL;
            break;
        }
        if (cp_utf8_valid_prefix(v, vn) != vn) {
            cp_fail(err, CP_INVALID_INPUT, "the CSV header is not valid UTF-8");
            status = CP_INVALID_INPUT;
            break;
        }
        if (memchr(v, '\r', vn)) {
            cp_fail(err, CP_INVALID_INPUT,
                    "the CSV header contains a carriage return: lines must end with LF or CRLF, not CR alone; save the file as CSV UTF-8");
            status = CP_INVALID_INPUT;
            break;
        }
        if (memchr(v, 0, vn)) {
            cp_fail(err, CP_INVALID_INPUT, "CSV header column %zu contains a NUL character", k + 1);
            status = CP_INVALID_INPUT;
            break;
        }
        int empty = 1;
        for (size_t j = 0; j < vn && empty; j++) {
            uint8_t ch = v[j];
            empty = ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' || ch == 0x0C;
        }
        if (empty) {
            cp_fail(err, CP_INVALID_INPUT, "CSV header column %zu has no name", k + 1);
            status = CP_INVALID_INPUT;
            break;
        }
        c->header[k] = (char *)malloc(vn + 1);
        if (!c->header[k]) {
            CP_OOM(err);
            status = CP_INTERNAL;
            break;
        }
        memcpy(c->header[k], v, vn);
        c->header[k][vn] = 0;
        for (size_t j = 0; j < k; j++) {
            if (ascii_ieq(c->header[j], c->header[k])) {
                char name[160];
                cp_preview(name, sizeof name, v, vn);
                cp_fail(err, CP_INVALID_INPUT, "CSV header repeats column %s (DuckDB column names are case-insensitive)",
                        name);
                status = CP_INVALID_INPUT;
                break;
            }
        }
    }
    free(f.v);
    cp_buf_free(&scratch);
    if (status != CP_OK) return status;

    c->body_start = ps.pos;
    c->body = data + ps.pos;
    c->body_len = len - ps.pos;
    c->output_of = (int *)cp_alloc_array(c->width ? c->width : 1, sizeof(int));
    if (!c->output_of) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    for (size_t k = 0; k < c->width; k++) c->output_of[k] = -1;

    status = chunk_bounds(c, chunk_target(c), cancel, err);
    if (status != CP_OK) return status;

    if (o->schema_count > 0) {
        c->ncols = (size_t)o->schema_count;
        c->types = (cp_type *)cp_alloc_array(c->ncols, sizeof(cp_type));
        c->names = (char **)cp_alloc_array(c->ncols, sizeof(char *));
        c->input_of = (size_t *)cp_alloc_array(c->ncols, sizeof(size_t));
        if (!c->types || !c->names || !c->input_of) {
            CP_OOM(err);
            return CP_INTERNAL;
        }
        for (size_t k = 0; k < c->ncols; k++) {
            const cp_column_spec *s = &o->schema[k];
            size_t found = SIZE_MAX;
            for (size_t j = 0; j < c->width; j++) {
                if (strcmp(c->header[j], s->name) == 0) {
                    found = j;
                    break;
                }
            }
            if (found == SIZE_MAX) {
                cp_buf list = {0};
                for (size_t j = 0; j < c->width; j++) {
                    if (j) cp_buf_put(&list, ", ", 2);
                    json_string(&list, c->header[j]);
                }
                cp_buf_byte(&list, 0);
                cp_fail(err, CP_INVALID_INPUT, "the schema names column \"%s\" but the CSV header has: %s", s->name,
                        list.failed ? "" : (const char *)list.data);
                cp_buf_free(&list);
                return CP_INVALID_INPUT;
            }
            c->types[k].kind = s->kind;
            c->types[k].precision = s->kind == CP_DECIMAL ? s->precision : 0;
            c->types[k].scale = s->kind == CP_DECIMAL ? s->scale : 0;
            c->names[k] = (char *)s->name;
            c->input_of[k] = found;
            c->output_of[found] = (int)k;
        }
        status = cp_run_ordered(c->nchunks, c->threads, c->nchunks, utf8_task, ignore_consume, NULL, c, cancel, err);
        if (status != CP_OK) return status;
    } else {
        c->ncols = c->width;
        c->merged = (cp_infer *)cp_alloc_array(c->width ? c->width : 1, sizeof(cp_infer));
        c->row_counts = (size_t *)calloc(c->nchunks, sizeof(size_t));
        c->types = (cp_type *)cp_alloc_array(c->ncols ? c->ncols : 1, sizeof(cp_type));
        c->names = (char **)cp_alloc_array(c->ncols ? c->ncols : 1, sizeof(char *));
        c->input_of = (size_t *)cp_alloc_array(c->ncols ? c->ncols : 1, sizeof(size_t));
        if (!c->merged || !c->row_counts || !c->types || !c->names || !c->input_of) {
            CP_OOM(err);
            return CP_INTERNAL;
        }
        for (size_t k = 0; k < c->width; k++) cp_infer_init(&c->merged[k]);
        status = cp_run_ordered(c->nchunks, c->threads, c->nchunks, utf8_task, ignore_consume, NULL, c, cancel, err);
        if (status != CP_OK) return status;
        status = cp_run_ordered(c->nchunks, c->threads, c->nchunks, infer_task, infer_consume, free_result, c, cancel,
                                err);
        if (status != CP_OK) return status;
        for (size_t k = 0; k < c->width; k++) {
            c->types[k] = cp_infer_finish(&c->merged[k]);
            c->names[k] = c->header[k];
            c->input_of[k] = k;
            c->output_of[k] = (int)k;
        }
    }

    c->encoders = (cp_encoder *)calloc((size_t)c->threads, sizeof(cp_encoder));
    if (!c->encoders) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    if (c->write(c->write_ctx, (const uint8_t *)"PAR1", 4) != 0) {
        cp_fail(err, CP_INTERNAL, "the host could not write the Parquet output");
        return CP_INTERNAL;
    }
    c->written = 4;
    status = cp_run_ordered(c->nchunks, c->threads, (size_t)c->threads + 2, build_task, build_consume,
                            free_chunk_result, c, cancel, err);
    if (status != CP_OK) return status;
    if (cp_poll_cancel(cancel)) {
        cp_fail(err, CP_CANCELLED, "conversion cancelled");
        return CP_CANCELLED;
    }

    /* Footer */
    cp_column *schema_cols = (cp_column *)calloc(c->ncols ? c->ncols : 1, sizeof(cp_column));
    cp_buf footer = {0};
    if (!schema_cols) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    for (size_t k = 0; k < c->ncols; k++) {
        schema_cols[k].type = c->types[k];
        schema_cols[k].physical = cp_physical_of(c->types[k], &schema_cols[k].flba_length);
    }
    int frc = cp_write_footer(&footer, (const char *const *)c->names, schema_cols, c->ncols, c->groups, c->ngroups,
                              c->total_rows);
    free(schema_cols);
    if (frc != 0) {
        cp_buf_free(&footer);
        CP_OOM(err);
        return CP_INTERNAL;
    }
    if (c->write(c->write_ctx, footer.data, footer.len) != 0) {
        cp_buf_free(&footer);
        cp_fail(err, CP_INTERNAL, "the host could not write the Parquet output");
        return CP_INTERNAL;
    }
    cp_buf_free(&footer);

    /* Summary */
    char number[64];
    snprintf(number, sizeof number, "{\"rows\":%lld,\"rowGroups\":%zu,\"columns\":[", (long long)c->total_rows,
             c->ngroups);
    cp_buf_put(summary, number, strlen(number));
    for (size_t k = 0; k < c->ncols; k++) {
        char type[48];
        cp_type_name(c->types[k], type, sizeof type);
        if (k) cp_buf_byte(summary, ',');
        cp_buf_put(summary, "{\"name\":", 8);
        json_string(summary, c->names[k]);
        cp_buf_put(summary, ",\"type\":\"", 9);
        cp_buf_put(summary, type, strlen(type));
        cp_buf_put(summary, "\"}", 2);
    }
    cp_buf_put(summary, "]}", 2);
    if (summary->failed) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    return CP_OK;
}

CP_EXPORT int32_t CP_CALL cp_convert_csv(const uint8_t *data, uint64_t length, const cp_options *options,
                                         cp_write_fn write, void *write_context, cp_cancel_fn is_cancelled,
                                         void *cancel_context, char *message, size_t message_capacity) {
    cp_error err;
    err.code = CP_OK;
    err.msg[0] = 0;
    cp_cancel cancel = {is_cancelled, cancel_context, 0};
    conv *c = (conv *)calloc(1, sizeof(conv));
    cp_buf summary = {0};
    int status;
    if (!c) {
        set_message(message, message_capacity, "out of memory", 13);
        return CP_INTERNAL;
    }
    if (write == NULL) {
        cp_fail(&err, CP_BAD_OPTIONS, "missing write callback");
        status = CP_BAD_OPTIONS;
    } else {
        c->write = write;
        c->write_ctx = write_context;
        status = run(c, data, length, options, &cancel, &err, &summary);
    }
    if (status == CP_OK && summary.len < message_capacity) {
        set_message(message, message_capacity, (const char *)summary.data, summary.len);
    } else if (status == CP_OK) { /* thousands of columns: leave "columns" out rather than truncate the JSON */
        char compact[96];
        int n = snprintf(compact, sizeof compact, "{\"rows\":%lld,\"rowGroups\":%zu}", (long long)c->total_rows,
                         c->ngroups);
        set_message(message, message_capacity, compact, n > 0 ? (size_t)n : 0);
    } else {
        if (err.code == CP_OK) cp_fail(&err, status, "conversion failed");
        set_message(message, message_capacity, err.msg, strlen(err.msg));
    }
    cp_buf_free(&summary);
    /* release everything */
    if (c->header) {
        for (size_t k = 0; k < c->width; k++) free(c->header[k]);
    }
    free(c->header);
    free(c->output_of);
    free(c->input_of);
    free(c->types);
    free(c->names);
    free(c->bounds);
    free(c->quote_counts);
    free(c->row_counts);
    free(c->merged);
    if (c->encoders) {
        for (int k = 0; k < c->threads; k++) cp_encoder_free(&c->encoders[k]);
    }
    free(c->encoders);
    for (size_t g = 0; g < c->ngroups; g++) free(c->groups[g].columns);
    free(c->groups);
    free(c);
    return status;
}
