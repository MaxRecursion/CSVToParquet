/*
 * CSV to Parquet: strict RFC 4180 parsing, split into small tasks that run on the shared worker pool (threads.c).
 *
 * The body is cut into fine chunks of about a megabyte at line feeds preceded by an even number of quote characters.
 * In strict CSV every quote opens, closes or escapes ("") a quoted field, so the parity tells whether a position is
 * inside quotes; a stray quote is a syntax error in the chunk containing it, and the error reported is always the one
 * from the earliest failing chunk, so the result is exactly that of a serial parse.
 *
 * Pass 0 counts quotes per block (parallel) to place the chunk boundaries. A UTF-8 pass validates every chunk, so
 * invalid UTF-8 anywhere is the reported error. The inference pass observes every value of every chunk into one state
 * per worker (merging is AND/OR/MAX, so order does not matter). The build pass then works per row group of up to
 * max_rows rows: one task parses each of its chunks into typed column segments, then one task per column joins the
 * segments and encodes the column chunk; the calling thread writes finished row groups in order. Row groups therefore
 * keep their full size whatever the core count, and every core has work until the last column is encoded.
 *
 * Unquoted empty fields are NULL; a quoted empty field is an empty string in a VARCHAR column and NULL in a typed one.
 * Blank lines are skipped.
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

/* Quote characters in p[0, n): sixteen bytes at a time with SSE2, else eight at a time. */
static size_t count_quotes(const uint8_t *p, size_t n) {
    size_t c = 0, i = 0;
#if defined(CP_SSE2)
    const __m128i quote = _mm_set1_epi8('"'), zero = _mm_setzero_si128();
    while (n - i >= 16) {
        __m128i lanes = _mm_setzero_si128(); /* each byte lane counts up to 255 matches before the sum */
        for (int k = 0; k < 255 && n - i >= 16; k++, i += 16)
            lanes = _mm_sub_epi8(lanes, _mm_cmpeq_epi8(_mm_loadu_si128((const __m128i *)(const void *)(p + i)), quote));
        __m128i sums = _mm_sad_epu8(lanes, zero);
        c += (size_t)_mm_cvtsi128_si32(sums) + (size_t)_mm_cvtsi128_si32(_mm_srli_si128(sums, 8));
    }
#else
    const uint64_t ones = 0x0101010101010101ull, low7 = 0x7F7F7F7F7F7F7F7Full, quotes = ones * '"';
    while (i + 8 <= n) {
        uint64_t lanes = 0;
        for (int k = 0; k < 255 && i + 8 <= n; k++, i += 8) {
            uint64_t w;
            memcpy(&w, p + i, 8);
            uint64_t x = w ^ quotes;                           /* zero bytes where there is a quote */
            lanes += (~(((x & low7) + low7) | x | low7)) >> 7; /* 1 in each such byte, no carries */
        }
        lanes = (lanes & 0x00FF00FF00FF00FFull) + ((lanes >> 8) & 0x00FF00FF00FF00FFull);
        lanes = (lanes & 0x0000FFFF0000FFFFull) + ((lanes >> 16) & 0x0000FFFF0000FFFFull);
        c += (size_t)((lanes & 0xFFFFFFFFull) + (lanes >> 32));
    }
#endif
    for (; i < n; i++) c += p[i] == '"';
    return c;
}

/* ---------------------------------------------------------------------------------------------------------------
 * Conversion state
 * ------------------------------------------------------------------------------------------------------------- */
struct rgroup;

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
    int64_t max_rows;
    int level;
    cp_write_fn write;
    void *write_ctx;
    cp_cancel *cancel;
    uint64_t written;
    cp_rowgroup_meta *groups;
    size_t ngroups, groups_cap;
    int64_t total_rows;

    /* parallel work */
    cp_job *job;
    int workers;          /* pool workers: encoder slots and inference states */
    cp_encoder *encoders; /* one per worker, created on first use */
    int abort;            /* atomic: cancelled, or the output could not be written */
    size_t err_index;     /* atomic: lowest failing task of the current pass, SIZE_MAX if none */
    cp_error pass_err;    /* its error (guarded by the pool lock) */
    int (*pass)(struct conv *c, size_t i, int worker, cp_error *err);

    /* fine chunks */
    size_t block;           /* bytes per quote-count block, about one chunk */
    size_t nblocks;
    size_t *quote_counts;   /* per block */
    size_t *bounds;         /* chunk boundaries, nchunks + 1 */
    size_t nchunks;
    size_t *chunk_rows;     /* per chunk, from inference */
    cp_infer *worker_infer; /* workers x infer_stride */
    size_t infer_stride;    /* width rounded up to whole cache lines, so workers never share one */

    /* row groups */
    struct rgroup *rgs;
    size_t nrgs;
    size_t *rg_of_chunk;
} conv;

#if defined(__GNUC__) || defined(__clang__)
#define LOAD_SIZE(p) __atomic_load_n((p), __ATOMIC_ACQUIRE)
#define STORE_SIZE(p, v) __atomic_store_n((p), (v), __ATOMIC_RELEASE)
#define LOAD_INT(p) __atomic_load_n((p), __ATOMIC_ACQUIRE)
#define STORE_INT(p, v) __atomic_store_n((p), (v), __ATOMIC_RELEASE)
#else
#define LOAD_SIZE(p) (*(volatile size_t *)(p))
#define STORE_SIZE(p, v) (*(volatile size_t *)(p) = (v))
#define LOAD_INT(p) (*(volatile int *)(p))
#define STORE_INT(p, v) (*(volatile int *)(p) = (v))
#endif

/* True once task `index` of the current pass can no longer matter. */
static int stopping(conv *c, size_t index) { return LOAD_INT(&c->abort) || LOAD_SIZE(&c->err_index) < index; }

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

/* ---------------------------------------------------------------------------------------------------------------
 * Running a pass on the pool
 * ------------------------------------------------------------------------------------------------------------- */
/* Keeps the error of the lowest failing index, which is the one a serial loop would have hit first. */
static void record_error(conv *c, size_t index, int code, const cp_error *e) {
    cp_pool_lock();
    if (index < c->err_index) {
        c->pass_err = *e;
        if (c->pass_err.code == CP_OK) c->pass_err.code = code;
        STORE_SIZE(&c->err_index, index);
    }
    cp_pool_unlock();
}

static void record_oom(conv *c, size_t index) {
    cp_error e;
    e.code = CP_OK;
    e.msg[0] = 0;
    CP_OOM(&e);
    record_error(c, index, CP_INTERNAL, &e);
}

static void pass_task(cp_job *job, void *ctx, uint64_t arg, int worker) {
    (void)job;
    conv *c = (conv *)ctx;
    size_t i = (size_t)arg;
    if (stopping(c, i)) return;
    cp_error e;
    e.code = CP_OK;
    e.msg[0] = 0;
    int rc = c->pass(c, i, worker, &e);
    if (rc != CP_OK && rc != CP_CANCELLED) record_error(c, i, rc, &e);
}

/* Waits until no task of this conversion is queued or running, polling the host for cancellation meanwhile. */
static void wait_idle(conv *c) {
    uint64_t last = cp_now_ms();
    cp_pool_lock();
    while (cp_job_outstanding_locked(c->job) > 0) {
        cp_job_wait_locked(c->job, 50);
        if (cp_now_ms() - last >= 50) {
            last = cp_now_ms();
            cp_pool_unlock();
            if (cp_poll_cancel(c->cancel)) STORE_INT(&c->abort, 1);
            cp_pool_lock();
        }
    }
    cp_pool_unlock();
}

/* The status of a finished pass: the earliest error, else cancellation, else CP_OK. */
static int pass_status(conv *c, cp_error *err) {
    if (c->err_index != SIZE_MAX) {
        *err = c->pass_err;
        return err->code;
    }
    if (c->abort) {
        cp_fail(err, CP_CANCELLED, "conversion cancelled");
        return CP_CANCELLED;
    }
    return CP_OK;
}

/* Runs fn(i) for every i in [0, n) on the pool and waits for all of them. */
static int run_pass(conv *c, size_t n, int (*fn)(conv *, size_t, int, cp_error *), cp_error *err) {
    c->pass = fn;
    STORE_SIZE(&c->err_index, (size_t)SIZE_MAX);
    for (size_t i = 0; i < n && !stopping(c, i); i++) {
        if (cp_job_submit(c->job, i, pass_task, i) != 0) {
            record_oom(c, i);
            break;
        }
    }
    wait_idle(c);
    return pass_status(c, err);
}

/* ---------------------------------------------------------------------------------------------------------------
 * Pass 0: fine chunks
 * ------------------------------------------------------------------------------------------------------------- */
static int count_pass(conv *c, size_t b, int worker, cp_error *err) {
    (void)worker;
    (void)err;
    size_t start = b * c->block;
    size_t n = c->body_len - start < c->block ? c->body_len - start : c->block;
    c->quote_counts[b] = count_quotes(c->body + start, n);
    return CP_OK;
}

#ifdef CP_TESTING
size_t cp_testing_chunk_target; /* tests force tiny chunks to exercise chunk boundaries */
#endif

/* A power of two from 64 KiB to 1 MiB: at least eight chunks per worker when the body is small. */
static size_t block_size(const conv *c) {
#ifdef CP_TESTING
    if (cp_testing_chunk_target) return cp_testing_chunk_target;
#endif
    size_t per = c->body_len / ((size_t)cp_job_workers(c->job) * 8 + 1);
    size_t b = 64u << 10;
    while (b < per && b < BLOCK) b <<= 1;
    return b;
}

static int fine_chunks(conv *c, cp_error *err) {
    size_t len = c->body_len;
    c->block = block_size(c);
    if (len <= c->block) {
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
    c->nblocks = (len + c->block - 1) / c->block;
    c->quote_counts = (size_t *)cp_alloc_array(c->nblocks, sizeof(size_t));
    c->bounds = (size_t *)cp_alloc_array(c->nblocks + 1, sizeof(size_t));
    if (!c->quote_counts || !c->bounds) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    int status = run_pass(c, c->nblocks, count_pass, err);
    if (status != CP_OK) return status;
    /* Each block contributes the first record start at or after it; the scans never overlap, so this is O(len). */
    size_t n = 0, quotes = 0, last = 0;
    c->bounds[n++] = 0;
    for (size_t b = 1; b < c->nblocks; b++) {
        quotes += c->quote_counts[b - 1];
        size_t pos = b * c->block;
        if (pos < last) continue;
        int odd = (int)(quotes & 1);
        size_t i = pos, boundary = len;
        for (; i < len; i++) {
            uint8_t ch = c->body[i];
            if (ch == '"') {
                odd = !odd;
            } else if (ch == '\n' && !odd) {
                boundary = i + 1;
                break;
            }
        }
        if (boundary >= len) break;
        if (boundary > c->bounds[n - 1]) c->bounds[n++] = boundary;
        last = boundary;
    }
    c->bounds[n++] = len;
    c->nchunks = n - 1;
    return CP_OK;
}

/* ---------------------------------------------------------------------------------------------------------------
 * UTF-8 pass: every chunk is validated before any record is parsed, so invalid UTF-8 anywhere in the file is the
 * reported error however the file is chunked. Chunks end at line feeds, so no sequence spans two chunks.
 * ------------------------------------------------------------------------------------------------------------- */
static int utf8_pass(conv *c, size_t i, int worker, cp_error *err) {
    (void)worker;
    size_t start = c->bounds[i];
    return check_utf8(c, c->body_start + start, c->body + start, c->bounds[i + 1] - start, err) ? CP_INVALID_INPUT
                                                                                                : CP_OK;
}

/* ---------------------------------------------------------------------------------------------------------------
 * Inference pass: every value of every chunk, observed into the state of the worker that parses it
 * ------------------------------------------------------------------------------------------------------------- */
static int infer_pass(conv *c, size_t i, int worker, cp_error *err) {
    size_t start = c->bounds[i], end = c->bounds[i + 1];
    const uint8_t *data = c->body + start;
    size_t n = end - start;
    /* Observe into a private copy of the worker's state (written on every value, so it must not share cache lines with
       another worker's), carrying over what earlier chunks settled, then store it back. */
    cp_infer *shared = c->worker_infer + (size_t)worker * c->infer_stride;
    cp_infer *state = (cp_infer *)cp_alloc_array(c->width ? c->width : 1, sizeof(cp_infer));
    if (!state) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    memcpy(state, shared, c->width * sizeof(cp_infer));
    fields f = {0};
    cp_buf scratch = {0};
    parser ps = {data, n, 0, c->delim, c->cls};
    size_t rows = 0;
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
            cp_infer_text(&state[k], v, vn);
        }
        if (status != CP_OK) break;
        rows++;
        if ((rows & 16383) == 0 && stopping(c, i)) {
            status = CP_CANCELLED;
            break;
        }
    }
    free(f.v);
    cp_buf_free(&scratch);
    memcpy(shared, state, c->width * sizeof(cp_infer));
    free(state);
    c->chunk_rows[i] = rows;
    return status;
}

/* ---------------------------------------------------------------------------------------------------------------
 * Pass 2: build and encode
 * ------------------------------------------------------------------------------------------------------------- */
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

/* Typed column segments of one chunk. */
typedef struct segment {
    cp_column *cols; /* ncols */
    cp_arena arena;  /* unescaped VARCHAR values; the rest point into the input */
    size_t rows;
} segment;

enum { RG_IDLE = 0, RG_PARSING, RG_ENCODING, RG_DONE };

typedef struct rgroup {
    size_t first, last; /* chunks [first, last) */
    segment *segs;
    size_t parse_left, encode_left; /* guarded by the pool lock */
    int state;                      /* guarded by the pool lock */
    size_t rows;
    size_t nsub;          /* written row groups: rows split by max_rows */
    cp_buf *out;          /* per column: the encoded column chunks of every sub-group, in order */
    size_t *sub_start;    /* per column, nsub + 1 byte offsets into out */
    cp_chunk_meta *meta;  /* per column, nsub entries */
} rgroup;

#define KEY(group, kind, sub) (((uint64_t)(group) << 33) | ((uint64_t)(kind) << 32) | (uint64_t)(sub))
enum { KIND_ENCODE = 0, KIND_PARSE = 1 }; /* a row group's encoding before the next one's parsing */

static void free_segment(segment *s, size_t ncols) {
    if (s->cols) {
        for (size_t k = 0; k < ncols; k++) cp_column_free(&s->cols[k]);
        free(s->cols);
    }
    cp_arena_free(&s->arena);
    memset(s, 0, sizeof *s);
}

static void free_row_group(conv *c, rgroup *g) {
    if (g->segs) {
        for (size_t k = 0; k < g->last - g->first; k++) free_segment(&g->segs[k], c->ncols);
        free(g->segs);
        g->segs = NULL;
    }
    if (g->out) {
        for (size_t k = 0; k < c->ncols; k++) cp_buf_free(&g->out[k]);
        free(g->out);
        g->out = NULL;
    }
    free(g->sub_start);
    free(g->meta);
    g->sub_start = NULL;
    g->meta = NULL;
}

/* Parses chunk k into typed columns. */
static int parse_chunk(conv *c, size_t k, segment *s, cp_error *err) {
    size_t start = c->bounds[k], end = c->bounds[k + 1];
    const uint8_t *data = c->body + start;
    size_t n = end - start;
    size_t expected = c->chunk_rows ? c->chunk_rows[k] : 1024;
    s->cols = (cp_column *)calloc(c->ncols ? c->ncols : 1, sizeof(cp_column));
    if (!s->cols) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    for (size_t j = 0; j < c->ncols; j++) {
        if (cp_column_init(&s->cols[j], c->types[j], expected) != 0) {
            CP_OOM(err);
            return CP_INTERNAL;
        }
    }
    fields f = {0};
    cp_buf scratch = {0};
    parser ps = {data, n, 0, c->delim, c->cls};
    int status = CP_OK;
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
        for (size_t q = 0; q < f.n && status == CP_OK; q++) {
            int out = c->output_of[q];
            if (out < 0) continue;
            cp_column *col = &s->cols[out];
            const field *x = &f.v[q];
            if (x->n == 0 && !x->quoted) {
                if (append_def(col, 0)) status = CP_INTERNAL;
                continue;
            }
            if (col->type.kind == CP_VARCHAR) {
                size_t vn = x->n;
                const uint8_t *v = x->p;
                if (x->escaped) {
                    const uint8_t *u = field_value(x, &scratch, &vn);
                    uint8_t *copy = u ? cp_arena_alloc(&s->arena, vn) : NULL;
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
        if ((rows & 16383) == 0 && stopping(c, k)) status = CP_CANCELLED;
    }
    free(f.v);
    cp_buf_free(&scratch);
    s->rows = rows;
    return status;
}

/* Allocates what the encode tasks of a parsed row group write into. */
static int prepare_encoding(conv *c, rgroup *g) {
    g->rows = 0;
    for (size_t k = 0; k < g->last - g->first; k++) g->rows += g->segs[k].rows;
    size_t per = (size_t)c->max_rows;
    g->nsub = (g->rows + per - 1) / per;
    size_t ncols = c->ncols ? c->ncols : 1, slots, metas;
    if (!cp_mul_size(ncols, g->nsub + 1, &slots) || !cp_mul_size(ncols, g->nsub ? g->nsub : 1, &metas)) return -1;
    g->out = (cp_buf *)calloc(ncols, sizeof(cp_buf));
    g->sub_start = (size_t *)cp_alloc_array(slots, sizeof(size_t));
    g->meta = (cp_chunk_meta *)calloc(metas, sizeof(cp_chunk_meta));
    return g->out && g->sub_start && g->meta ? 0 : -1;
}

/* Column j of every segment of g, joined; the segments' own copies are released. */
static int join_column(conv *c, rgroup *g, size_t j, cp_column *dst) {
    size_t nseg = g->last - g->first, rows = 0, count = 0;
    for (size_t k = 0; k < nseg; k++) {
        rows += g->segs[k].cols[j].rows;
        count += g->segs[k].cols[j].count;
    }
    const cp_column *first = &g->segs[0].cols[j];
    memset(dst, 0, sizeof *dst);
    dst->type = first->type;
    dst->physical = first->physical;
    dst->flba_length = first->flba_length;
    dst->value_size = first->value_size;
    dst->def = (uint8_t *)cp_alloc_array(rows ? rows : 1, 1);
    dst->values = cp_alloc_array(count ? count : 1, dst->value_size);
    if (!dst->def || !dst->values) {
        cp_column_free(dst);
        return -1;
    }
    for (size_t k = 0; k < nseg; k++) {
        cp_column *s = &g->segs[k].cols[j];
        if (s->rows) memcpy(dst->def + dst->rows, s->def, s->rows);
        if (s->count) memcpy((uint8_t *)dst->values + dst->count * dst->value_size, s->values, s->count * s->value_size);
        dst->rows += s->rows;
        dst->count += s->count;
        cp_column_free(s);
    }
    dst->def_cap = dst->rows ? dst->rows : 1;
    dst->cap = dst->count ? dst->count : 1;
    return 0;
}

/* Encodes column j of g into g->out[j]: one column chunk per sub-group. */
static int encode_column(conv *c, rgroup *g, size_t j, int worker, cp_error *err) {
    cp_encoder *enc = &c->encoders[worker];
    if (!enc->zstd && cp_encoder_init(enc, c->level) != 0) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    size_t nseg = g->last - g->first;
    cp_column joined;
    cp_column *col = &g->segs[0].cols[j];
    if (nseg > 1) {
        if (join_column(c, g, j, &joined) != 0) {
            CP_OOM(err);
            return CP_INTERNAL;
        }
        col = &joined;
    }
    size_t per = (size_t)c->max_rows, value0 = 0;
    size_t *starts = g->sub_start + j * (g->nsub + 1);
    int status = CP_OK;
    for (size_t s = 0; s < g->nsub && status == CP_OK; s++) {
        size_t row0 = s * per, nrows = g->rows - row0 < per ? g->rows - row0 : per;
        cp_chunk_meta *m = &g->meta[j * g->nsub + s];
        starts[s] = g->out[j].len;
        if (stopping(c, g->last)) {
            status = CP_CANCELLED;
            break;
        }
        if (cp_encode_column(enc, col, row0, nrows, value0, &g->out[j], m, err) != 0) {
            status = err->code ? err->code : CP_INTERNAL;
            break;
        }
        value0 += (size_t)(m->values - m->nulls);
    }
    starts[g->nsub] = g->out[j].len;
    if (status == CP_OK && g->out[j].failed) {
        CP_OOM(err);
        status = CP_INTERNAL;
    }
    cp_column_free(col);
    return status;
}

static void encode_task(cp_job *job, void *ctx, uint64_t arg, int worker) {
    (void)job;
    conv *c = (conv *)ctx;
    rgroup *g = &c->rgs[arg >> 32];
    size_t j = (size_t)(arg & 0xFFFFFFFFu);
    if (!stopping(c, g->last)) {
        cp_error e;
        e.code = CP_OK;
        e.msg[0] = 0;
        int rc = encode_column(c, g, j, worker, &e);
        if (rc != CP_OK && rc != CP_CANCELLED) record_error(c, g->first, rc, &e);
    }
    cp_pool_lock();
    if (--g->encode_left == 0) g->state = RG_DONE;
    cp_pool_unlock();
}

static void parse_task(cp_job *job, void *ctx, uint64_t arg, int worker) {
    (void)worker;
    conv *c = (conv *)ctx;
    size_t k = (size_t)arg, gi = c->rg_of_chunk[k];
    rgroup *g = &c->rgs[gi];
    if (!stopping(c, k)) {
        cp_error e;
        e.code = CP_OK;
        e.msg[0] = 0;
        int rc = parse_chunk(c, k, &g->segs[k - g->first], &e);
        if (rc != CP_OK && rc != CP_CANCELLED) record_error(c, k, rc, &e);
    }
    cp_pool_lock();
    int last = --g->parse_left == 0;
    cp_pool_unlock();
    if (!last) return;
    /* The last parse task of the row group starts its column encodings, unless any chunk up to the end of the row
       group failed (a skipped chunk has no columns) or the conversion stopped. */
    int empty = 0;
    if (!stopping(c, g->last)) {
        if (prepare_encoding(c, g) != 0) {
            record_oom(c, g->first);
        } else {
            empty = g->rows == 0;
        }
    }
    cp_pool_lock();
    if (stopping(c, g->last) || empty) {
        g->state = RG_DONE;
        cp_pool_unlock();
        return;
    }
    g->state = RG_ENCODING;
    g->encode_left = c->ncols;
    cp_pool_unlock();
    for (size_t j = 0; j < c->ncols; j++) {
        if (cp_job_submit(job, KEY(gi, KIND_ENCODE, j), encode_task, ((uint64_t)gi << 32) | j) != 0) {
            record_oom(c, g->first);
            cp_pool_lock();
            g->encode_left -= c->ncols - j; /* the ones never submitted */
            if (g->encode_left == 0) g->state = RG_DONE;
            cp_pool_unlock();
            break;
        }
    }
}

/* Row groups of whole chunks: up to max_rows rows when inference counted them, else about max_rows rows' worth of
   bytes (a group with more rows is split when it is encoded). */
static int plan_row_groups(conv *c, cp_error *err) {
    c->rgs = (rgroup *)calloc(c->nchunks, sizeof(rgroup));
    c->rg_of_chunk = (size_t *)cp_alloc_array(c->nchunks, sizeof(size_t));
    if (!c->rgs || !c->rg_of_chunk) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    size_t per = (size_t)c->max_rows, target_bytes = 0;
    if (!c->chunk_rows) {
        size_t sample = c->body_len < (4u << 20) ? c->body_len : (4u << 20), lines = 0;
        for (size_t i = 0; i < sample; i++) lines += c->body[i] == '\n';
        size_t row_bytes = lines ? (sample + lines - 1) / lines : (sample ? sample : 1);
        if (!cp_mul_size(row_bytes, per, &target_bytes)) target_bytes = SIZE_MAX;
    }
    size_t k = 0;
    while (k < c->nchunks) {
        rgroup *g = &c->rgs[c->nrgs];
        g->first = k;
        size_t rows = 0, bytes = 0;
        do {
            size_t r = c->chunk_rows ? c->chunk_rows[k] : 0, b = c->bounds[k + 1] - c->bounds[k];
            if (k > g->first && (c->chunk_rows ? rows + r > per : bytes + b > target_bytes)) break;
            rows += r;
            bytes += b;
            c->rg_of_chunk[k] = c->nrgs;
            k++;
        } while (k < c->nchunks);
        g->last = k;
        c->nrgs++;
    }
    return CP_OK;
}

static int start_row_group(conv *c, size_t gi) {
    rgroup *g = &c->rgs[gi];
    size_t n = g->last - g->first;
    g->segs = (segment *)calloc(n, sizeof(segment));
    if (!g->segs) return -1;
    cp_pool_lock();
    g->parse_left = n;
    g->state = RG_PARSING;
    cp_pool_unlock();
    for (size_t k = 0; k < n; k++) {
        if (cp_job_submit(c->job, KEY(gi, KIND_PARSE, k), parse_task, g->first + k) != 0) {
            record_oom(c, g->first + k);
            cp_pool_lock();
            g->parse_left -= n - k;
            cp_pool_unlock();
            return -1;
        }
    }
    return 0;
}

/* Writes the sub-groups of g in order, column chunk by column chunk, and records their metadata. */
static int write_row_group(conv *c, rgroup *g, cp_error *err) {
    if (g->nsub == 0) return CP_OK;
    cp_rowgroup_meta *grown = (cp_rowgroup_meta *)cp_grow_array(c->groups, &c->groups_cap, c->ngroups + g->nsub,
                                                                sizeof(cp_rowgroup_meta));
    if (!grown) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    c->groups = grown;
    size_t per = (size_t)c->max_rows;
    for (size_t s = 0; s < g->nsub; s++) {
        cp_rowgroup_meta rg;
        memset(&rg, 0, sizeof rg);
        rg.rows = (int64_t)(g->rows - s * per < per ? g->rows - s * per : per);
        rg.offset = (int64_t)c->written;
        rg.columns = (cp_chunk_meta *)calloc(c->ncols ? c->ncols : 1, sizeof(cp_chunk_meta));
        if (!rg.columns) {
            CP_OOM(err);
            return CP_INTERNAL;
        }
        for (size_t j = 0; j < c->ncols; j++) {
            size_t a = g->sub_start[j * (g->nsub + 1) + s], b = g->sub_start[j * (g->nsub + 1) + s + 1];
            cp_chunk_meta m = g->meta[j * g->nsub + s];
            int64_t shift = (int64_t)c->written - (int64_t)a;
            if (m.dictionary_offset >= 0) m.dictionary_offset += shift;
            m.data_offset += shift;
            rg.columns[j] = m;
            rg.compressed += m.compressed;
            rg.uncompressed += m.uncompressed;
            if (b > a && c->write(c->write_ctx, g->out[j].data + a, b - a) != 0) {
                free(rg.columns);
                cp_fail(err, CP_INTERNAL, "the host could not write the Parquet output");
                return CP_INTERNAL;
            }
            c->written += b - a;
        }
        c->groups[c->ngroups++] = rg;
        c->total_rows += rg.rows;
    }
    return CP_OK;
}

/* The build pass: row groups are parsed and encoded on the pool, at most `window` at a time, and written in order by
   the calling thread, which also polls for cancellation. */
static int build_pass(conv *c, cp_error *err) {
    /* Enough row groups in flight that a slow column encode never idles the other workers, few enough to bound
       memory: each holds its parsed columns and encoded output (tens of MB). */
    size_t window = 4 + (size_t)cp_job_workers(c->job) / 4;
    if (window > 16) window = 16;
    size_t next_start = 0, next_write = 0;
    int status = CP_OK;
    uint64_t last_poll = cp_now_ms();
    STORE_SIZE(&c->err_index, (size_t)SIZE_MAX);
    while (next_write < c->nrgs) {
        while (next_start < c->nrgs && next_start < next_write + window && !stopping(c, 0)) {
            if (start_row_group(c, next_start) != 0) {
                if (c->err_index == SIZE_MAX) record_oom(c, c->rgs[next_start].first);
                break;
            }
            next_start++;
        }
        cp_pool_lock();
        while (!LOAD_INT(&c->abort) && c->err_index == SIZE_MAX && c->rgs[next_write].state != RG_DONE) {
            cp_job_wait_locked(c->job, 50);
            if (cp_now_ms() - last_poll >= 50) {
                last_poll = cp_now_ms();
                cp_pool_unlock();
                if (cp_poll_cancel(c->cancel)) STORE_INT(&c->abort, 1);
                cp_pool_lock();
            }
        }
        int ready = !LOAD_INT(&c->abort) && c->err_index == SIZE_MAX;
        cp_pool_unlock();
        if (!ready) break;
        status = write_row_group(c, &c->rgs[next_write], err);
        free_row_group(c, &c->rgs[next_write]);
        if (status != CP_OK) {
            STORE_INT(&c->abort, 1);
            break;
        }
        next_write++;
    }
    wait_idle(c);
    for (size_t g = next_write; g < c->nrgs; g++) free_row_group(c, &c->rgs[g]);
    if (status != CP_OK) return status;
    return pass_status(c, err);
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

CP_EXPORT int32_t CP_CALL cp_configure(int32_t threads) { return cp_pool_configure(threads > 0 ? threads : 0); }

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
    c->cancel = cancel;
    STORE_SIZE(&c->err_index, (size_t)SIZE_MAX);
    c->job = cp_job_create(c, o->threads);
    if (!c->job) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    c->workers = cp_pool_workers() > 0 ? cp_pool_workers() : 1;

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

    status = fine_chunks(c, err);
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
        status = run_pass(c, c->nchunks, utf8_pass, err);
        if (status != CP_OK) return status;
    } else {
        c->ncols = c->width;
        size_t states, line = 64 / sizeof(cp_infer);
        c->infer_stride = (c->width + line - 1) / line * line;
        if (!c->infer_stride || !cp_mul_size((size_t)c->workers, c->infer_stride, &states)) {
            CP_OOM(err);
            return CP_INTERNAL;
        }
        c->worker_infer = (cp_infer *)cp_alloc_array(states, sizeof(cp_infer));
        c->chunk_rows = (size_t *)calloc(c->nchunks, sizeof(size_t));
        c->types = (cp_type *)cp_alloc_array(c->ncols ? c->ncols : 1, sizeof(cp_type));
        c->names = (char **)cp_alloc_array(c->ncols ? c->ncols : 1, sizeof(char *));
        c->input_of = (size_t *)cp_alloc_array(c->ncols ? c->ncols : 1, sizeof(size_t));
        if (!c->worker_infer || !c->chunk_rows || !c->types || !c->names || !c->input_of) {
            CP_OOM(err);
            return CP_INTERNAL;
        }
        for (size_t k = 0; k < states; k++) cp_infer_init(&c->worker_infer[k]);
        status = run_pass(c, c->nchunks, utf8_pass, err);
        if (status != CP_OK) return status;
        status = run_pass(c, c->nchunks, infer_pass, err);
        if (status != CP_OK) return status;
        for (size_t k = 0; k < c->width; k++) {
            cp_infer merged = c->worker_infer[k];
            for (int w = 1; w < c->workers; w++) cp_infer_merge(&merged, &c->worker_infer[(size_t)w * c->infer_stride + k]);
            c->types[k] = cp_infer_finish(&merged);
            c->names[k] = c->header[k];
            c->input_of[k] = k;
            c->output_of[k] = (int)k;
        }
    }

    c->encoders = (cp_encoder *)calloc((size_t)c->workers, sizeof(cp_encoder));
    if (!c->encoders) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    status = plan_row_groups(c, err);
    if (status != CP_OK) return status;
    if (c->write(c->write_ctx, (const uint8_t *)"PAR1", 4) != 0) {
        cp_fail(err, CP_INTERNAL, "the host could not write the Parquet output");
        return CP_INTERNAL;
    }
    c->written = 4;
    status = build_pass(c, err);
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
    /* release everything, once no task can still be using it */
    cp_job_destroy(c->job);
    if (c->header) {
        for (size_t k = 0; k < c->width; k++) free(c->header[k]);
    }
    free(c->header);
    free(c->output_of);
    free(c->input_of);
    free(c->types);
    free(c->names);
    if (c->rgs) {
        for (size_t g = 0; g < c->nrgs; g++) free_row_group(c, &c->rgs[g]);
    }
    free(c->rgs);
    free(c->rg_of_chunk);
    free(c->bounds);
    free(c->quote_counts);
    free(c->chunk_rows);
    free(c->worker_infer);
    if (c->encoders) {
        for (int k = 0; k < c->workers; k++) cp_encoder_free(&c->encoders[k]);
    }
    free(c->encoders);
    for (size_t g = 0; g < c->ngroups; g++) free(c->groups[g].columns);
    free(c->groups);
    free(c);
    return status;
}
