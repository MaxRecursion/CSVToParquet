/* Internal declarations shared by the csvparquet sources. */
#ifndef CP_INTERNAL_H
#define CP_INTERNAL_H

#include <limits.h>
#include <stdarg.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "csvparquet.h"

#if defined(__FLT_EVAL_METHOD__) && __FLT_EVAL_METHOD__ != 0
#error "csvparquet needs IEEE double arithmetic without excess precision (x64 or ARM64)"
#endif

#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ != __ORDER_LITTLE_ENDIAN__
#error "csvparquet writes little-endian Parquet values directly and needs a little-endian target"
#endif

#define CP_DEFAULT_ROW_GROUP_ROWS 122880

/* ---------------------------------------------------------------------------------------------------------------
 * Errors. A message has no length limit (names in it are quoted whole, as the Rust engine does); out of memory uses a
 * static text, so reporting it never allocates.
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct cp_error {
    int code;
    char *msg; /* NUL-terminated while code != CP_OK */
} cp_error;
#define CP_ERROR_INIT {CP_OK, NULL}

/* MinGW GCC builds use MinGW's own C99 printf (__USE_MINGW_ANSI_STDIO=1, see build.sh), checked as gnu_printf. */
#if defined(__MINGW32__) && !defined(__clang__)
#define CP_PRINTF(f, a) __attribute__((format(gnu_printf, f, a)))
#elif defined(__GNUC__)
#define CP_PRINTF(f, a) __attribute__((format(printf, f, a)))
#else
#define CP_PRINTF(f, a)
#endif

/* A small helper on a hot path that has several callers, where a compiler's own heuristics would stop inlining it. */
#if defined(__GNUC__) || defined(__clang__)
#define CP_ALWAYS_INLINE static inline __attribute__((always_inline))
#elif defined(_MSC_VER)
#define CP_ALWAYS_INLINE static __forceinline
#else
#define CP_ALWAYS_INLINE static inline
#endif

/* Each keeps the first error: they do nothing once e->code != CP_OK. */
void cp_fail(cp_error *e, int code, const char *fmt, ...) CP_PRINTF(3, 4);
void cp_fail_text(cp_error *e, int code, const char *text, size_t n);
void cp_fail_oom(cp_error *e);
#define CP_OOM(e) cp_fail_oom(e)
void cp_error_free(cp_error *e);                        /* back to CP_ERROR_INIT */
void cp_error_move(cp_error *dst, cp_error *src);       /* dst (freed first) takes src, which is cleared */
void cp_error_copy(cp_error *dst, const cp_error *src); /* dst is freed first */
static inline const char *cp_error_text(const cp_error *e) { return e->msg ? e->msg : ""; }

/* ---------------------------------------------------------------------------------------------------------------
 * Growable byte buffer with a sticky failure flag: callers write freely and check `failed` once.
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct cp_buf {
    uint8_t *data;
    size_t len;
    size_t cap;
    int failed;
} cp_buf;

int cp_buf_reserve(cp_buf *b, size_t extra); /* 0 on success; -1 sets failed */
void cp_buf_free(cp_buf *b);
static inline void cp_buf_put(cp_buf *b, const void *p, size_t n) {
    if (n == 0 || cp_buf_reserve(b, n) != 0) return;
    memcpy(b->data + b->len, p, n);
    b->len += n;
}
static inline void cp_buf_byte(cp_buf *b, uint8_t v) {
    if (cp_buf_reserve(b, 1) != 0) return;
    b->data[b->len++] = v;
}
static inline void cp_buf_u32le(cp_buf *b, uint32_t v) {
    uint8_t t[4] = {(uint8_t)v, (uint8_t)(v >> 8), (uint8_t)(v >> 16), (uint8_t)(v >> 24)};
    cp_buf_put(b, t, 4);
}

/* Rust's {:?} of a string: quoted, with \" \\ \n \r \t \0 and \u{..} for control characters, other characters
   that are not printable, and grapheme extenders (Rust 1.97 tables). Invalid UTF-8 shows as U+FFFD. */
void cp_debug_str(cp_buf *out, const uint8_t *s, size_t n);
/* The engines' preview of a value in an error message: the Debug form of its first 60 characters, then U+2026 after
   the closing quote if there are more. */
void cp_preview(cp_buf *out, const uint8_t *s, size_t n);
/* A JSON string literal. */
void cp_json_str(cp_buf *out, const uint8_t *s, size_t n);

/* Multiplication and addition of sizes with overflow detection (return 0 on overflow). */
static inline int cp_mul_size(size_t a, size_t b, size_t *out) {
    if (a != 0 && b > SIZE_MAX / a) return 0;
    *out = a * b;
    return 1;
}
void *cp_alloc_array(size_t count, size_t size);                     /* malloc with overflow check */
void *cp_grow_array(void *p, size_t *cap, size_t need, size_t size); /* realloc to >= need; NULL on failure */

/* ---------------------------------------------------------------------------------------------------------------
 * Arena of fixed blocks: pointers stay valid until cp_arena_free.
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct cp_arena_block cp_arena_block;
typedef struct cp_arena {
    cp_arena_block *head;
    size_t used;
    size_t size;
} cp_arena;
uint8_t *cp_arena_alloc(cp_arena *a, size_t n);
void cp_arena_free(cp_arena *a);

/* ---------------------------------------------------------------------------------------------------------------
 * 128-bit two's-complement integers for DECIMAL(19..38).
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct cp_i128 {
    uint64_t lo;
    uint64_t hi; /* two's complement high word */
} cp_i128;

/* ---------------------------------------------------------------------------------------------------------------
 * Types
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct cp_type {
    int kind; /* enum cp_kind */
    int precision;
    int scale;
} cp_type;

/* Writes the DuckDB name of a type, such as DECIMAL(18,2). */
void cp_type_name(cp_type t, char *out, size_t cap);

/* ---------------------------------------------------------------------------------------------------------------
 * Lossless type inference (identical rules to the Rust converter).
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct cp_infer {
    uint16_t bits;
    uint8_t seen;
    uint8_t int_digits;
    uint8_t scale;
    uint8_t frac;
    uint8_t ns_overflow;
    uint8_t reserved;
} cp_infer;

void cp_infer_init(cp_infer *s);
void cp_infer_text(cp_infer *s, const uint8_t *v, size_t n);
void cp_infer_json_number(cp_infer *s, const uint8_t *v, size_t n);
void cp_infer_json_string(cp_infer *s, const uint8_t *v, size_t n);
void cp_infer_json_bool(cp_infer *s);
void cp_infer_merge(cp_infer *into, const cp_infer *from);
cp_type cp_infer_finish(const cp_infer *s);

/* ---------------------------------------------------------------------------------------------------------------
 * Exact scalar parsers. Each returns 0 on success, or writes the end of an error sentence to `why`.
 * ------------------------------------------------------------------------------------------------------------- */
int cp_parse_bool(const uint8_t *s, size_t n, uint8_t *out);
int cp_parse_decimal(const uint8_t *s, size_t n, int precision, int scale, cp_i128 *out, const char **why);
int cp_parse_integer(const uint8_t *s, size_t n, int64_t min, int64_t max, int64_t *out, const char **why);
int cp_parse_double(const uint8_t *s, size_t n, double *out, const char **why);
int cp_parse_float(const uint8_t *s, size_t n, float *out, const char **why);
int cp_parse_date(const uint8_t *s, size_t n, int32_t *days);
int cp_parse_time(const uint8_t *s, size_t n, int64_t *nanos, int *frac_digits);

typedef struct cp_timestamp {
    int64_t seconds;
    uint32_t nanos;
    int frac_digits;
    int has_offset;
} cp_timestamp;
int cp_parse_timestamp(const uint8_t *s, size_t n, cp_timestamp *t);
int cp_parse_timestamp_or_date(const uint8_t *s, size_t n, cp_timestamp *t);
int cp_timestamp_micros(const cp_timestamp *t, int64_t *out);
int cp_timestamp_nanos(const cp_timestamp *t, int64_t *out);

/* Exact decimal-to-binary conversion (floatparse.c). `digits` holds `ndigits` ASCII digits with no leading zeros
   (ndigits == 0 means zero), the value is digits x 10^exp10. `truncated` means nonzero digits were dropped after
   `ndigits`. Returns 0 on success, -1 if the result overflows. mantissa_bits is 53 (double) or 24 (float). */
int cp_decimal_to_binary(const char *digits, int ndigits, int64_t exp10, int truncated, int mantissa_bits,
                         double *out);

/* Whether the input decimal equals the finite binary result or its shortest round-trip decimal. */
int cp_binary_preserves_decimal(const char *digits, int n, int64_t exp, int truncated, int bits, double d);

/* UTF-8: the length of the longest valid prefix (n when the whole input is valid). */
size_t cp_utf8_valid_prefix(const uint8_t *s, size_t n);

/* ---------------------------------------------------------------------------------------------------------------
 * Thrift compact protocol writer (enough for Parquet metadata).
 * ------------------------------------------------------------------------------------------------------------- */
#define TH_BOOL_TRUE 1
#define TH_BOOL_FALSE 2
#define TH_BYTE 3
#define TH_I16 4
#define TH_I32 5
#define TH_I64 6
#define TH_BINARY 8
#define TH_LIST 9
#define TH_STRUCT 12

typedef struct cp_thrift {
    cp_buf *out;
    int16_t last[32];
    int depth;
} cp_thrift;

void th_init(cp_thrift *t, cp_buf *out);
void th_field_i32(cp_thrift *t, int16_t id, int32_t v);
void th_field_i64(cp_thrift *t, int16_t id, int64_t v);
void th_field_i16(cp_thrift *t, int16_t id, int16_t v);
void th_field_byte(cp_thrift *t, int16_t id, int8_t v);
void th_field_bool(cp_thrift *t, int16_t id, int v);
void th_field_binary(cp_thrift *t, int16_t id, const void *p, size_t n);
void th_field_struct(cp_thrift *t, int16_t id); /* begins a nested struct; close with th_end */
void th_field_list(cp_thrift *t, int16_t id, int elem_type, size_t count);
void th_list_i32(cp_thrift *t, int32_t v);
void th_list_binary(cp_thrift *t, const void *p, size_t n);
void th_list_struct(cp_thrift *t); /* begins a struct element; close with th_end */
void th_end(cp_thrift *t);         /* writes STOP and pops one struct level */

/* ---------------------------------------------------------------------------------------------------------------
 * Columns and Parquet encoding (parquet.c).
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct cp_str {
    const uint8_t *p;
    uint32_t n;
} cp_str;

enum cp_physical { PQ_BOOLEAN = 0, PQ_INT32 = 1, PQ_INT64 = 2, PQ_FLOAT = 4, PQ_DOUBLE = 5, PQ_BYTE_ARRAY = 6, PQ_FLBA = 7 };

/* A leaf column: one definition level (and, inside a LIST, one repetition level) per entry, and the values of the
   entries whose definition level is max_def, in order. A flat column has max_def 1 and max_rep 0: one entry per row,
   1 for a value and 0 for NULL. */
typedef struct cp_column {
    cp_type type;
    int physical;
    int flba_length;
    uint8_t *def;
    uint8_t *rep; /* only when max_rep > 0 */
    size_t rows;  /* entries */
    size_t def_cap, rep_cap;
    int max_def, max_rep;
    void *values;
    size_t count;
    size_t cap;
    size_t value_size;
} cp_column;

int cp_physical_of(cp_type t, int *flba_length);
int cp_column_init(cp_column *c, cp_type t, size_t expected_rows);
void cp_column_free(cp_column *c);

#define CP_STAT_BYTES 64
typedef struct cp_chunk_meta {
    int64_t dictionary_offset; /* relative to the start of the encoded chunk; -1 when there is none */
    int64_t data_offset;
    int64_t compressed;
    int64_t uncompressed;
    int64_t values;
    int64_t nulls;
    int dictionary;
    int has_minmax;
    uint32_t min_len;
    uint32_t max_len;
    uint8_t min[CP_STAT_BYTES];
    uint8_t max[CP_STAT_BYTES];
} cp_chunk_meta;

typedef struct cp_rowgroup_meta {
    int64_t rows;
    int64_t offset; /* relative while encoding, absolute once written */
    int64_t uncompressed;
    int64_t compressed;
    cp_chunk_meta *columns;
} cp_rowgroup_meta;

typedef struct cp_encoder {
    void *zstd; /* ZSTD_CCtx */
    int level;
    cp_buf body;    /* uncompressed page body */
    cp_buf packed;  /* compressed page body */
    cp_buf scratch; /* dictionary page values */
    uint32_t *indices;
    size_t indices_cap;
    uint32_t *table; /* dictionary hash table */
    uint64_t *hashes;
    size_t table_cap;
    cp_str *uniques;
    size_t uniques_cap;
} cp_encoder;

int cp_encoder_init(cp_encoder *enc, int level);
void cp_encoder_free(cp_encoder *enc);

/* Appends the pages of entries [row0,row0+rows) of `col`, whose values start at index `value0`, to `out`. A nested
   column's range starts and ends at record boundaries (repetition level 0), and so does each page. */
int cp_encode_column(cp_encoder *enc, const cp_column *col, size_t row0, size_t rows, size_t value0, cp_buf *out,
                     cp_chunk_meta *meta, cp_error *err);

/* Serialises the footer (FileMetaData) and the trailing length and magic for flat columns. */
int cp_write_footer(cp_buf *out, const char *const *names, const cp_column *columns, size_t ncols,
                    const cp_rowgroup_meta *groups, size_t ngroups, int64_t rows);

/* A schema element below the root, in depth-first order: a group (children >= 1) or a leaf (children < 0). */
typedef struct cp_schema_elem {
    const uint8_t *name;
    size_t name_len;
    int repetition; /* groups: 1 optional, 2 repeated; leaves are optional */
    int children;
    int list; /* a group annotated as LIST */
} cp_schema_elem;

/* The footer for a schema tree with `top` top-level elements; leaves[i] is the i-th leaf in depth-first order, and
   each row group's column metadata follows that order. */
int cp_write_footer_tree(cp_buf *out, const cp_schema_elem *elems, size_t nelems, size_t top, const cp_column *leaves,
                         size_t nleaves, const cp_rowgroup_meta *groups, size_t ngroups, int64_t rows);

/* ---------------------------------------------------------------------------------------------------------------
 * Atomics for state a driver shares with its tasks, and bit tricks for the structural scans.
 * ------------------------------------------------------------------------------------------------------------- */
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

#if defined(_MSC_VER) && !defined(__clang__)
#include <intrin.h>
#endif

static inline unsigned ctz64(uint64_t x) {
#if defined(__GNUC__) || defined(__clang__)
    return (unsigned)__builtin_ctzll(x);
#elif defined(_MSC_VER) && defined(_M_X64)
    unsigned long i;
    _BitScanForward64(&i, x);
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

static inline unsigned popcount64(uint64_t x) {
#if defined(__GNUC__) || defined(__clang__)
    return (unsigned)__builtin_popcountll(x);
#else
    x = x - ((x >> 1) & 0x5555555555555555ull);
    x = (x & 0x3333333333333333ull) + ((x >> 2) & 0x3333333333333333ull);
    return (unsigned)((((x + (x >> 4)) & 0x0F0F0F0F0F0F0F0Full) * 0x0101010101010101ull) >> 56);
#endif
}

/* Bit i set when an odd number of bits at or below i are set. */
static inline uint64_t prefix_xor(uint64_t x) {
    x ^= x << 1;
    x ^= x << 2;
    x ^= x << 4;
    x ^= x << 8;
    x ^= x << 16;
    x ^= x << 32;
    return x;
}

/* ---------------------------------------------------------------------------------------------------------------
 * The shared worker pool (threads.c).
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct cp_cancel {
    cp_cancel_fn fn;
    void *context;
    volatile int cancelled;
} cp_cancel;

uint64_t cp_now_ms(void);
/* Calls the host's cancellation callback; only the calling thread of a conversion may. */
int cp_poll_cancel(cp_cancel *c);

/* Sizes the process-wide pool before it starts (0 = one worker per logical processor) and starts it. Returns the
   number of workers, which never changes afterwards; 0 means tasks run inline on the thread that submits them. */
int cp_pool_configure(int threads);
int cp_pool_workers(void);

/* A conversion's queue of tasks on the pool. Tasks with lower keys run first; tasks of older jobs run before those of
   newer ones; at most `limit` tasks of a job run at once (0 or more than the pool = every worker). */
typedef struct cp_job cp_job;
typedef void (*cp_task_fn)(cp_job *job, void *ctx, uint64_t arg, int worker);
cp_job *cp_job_create(void *ctx, int limit);
void cp_job_destroy(cp_job *job); /* waits for the job's queued and running tasks first */
int cp_job_workers(const cp_job *job);
/* 0, or -1 when out of memory. A task may submit further tasks. */
int cp_job_submit(cp_job *job, uint64_t key, cp_task_fn fn, uint64_t arg);

/* The pool lock guards the job counters and whatever state tasks share with their driver. */
void cp_pool_lock(void);
void cp_pool_unlock(void);
size_t cp_job_outstanding_locked(const cp_job *job);
/* With the pool lock held: sleeps until one of the job's tasks finishes, or `ms` pass. */
void cp_job_wait_locked(cp_job *job, unsigned ms);

/* ---------------------------------------------------------------------------------------------------------------
 * Sessions (session.c). Every format's session starts with this head, so that the cp_session_* entry points can tell
 * the formats apart, and shares this plumbing. The driver is the thread calling cp_session_*; tasks run on the pool.
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct cp_session_head {
    int32_t format; /* CP_FORMAT_* */
    /* the input as of the latest call (driver only) */
    const uint8_t *data;
    size_t avail;
    int final; /* the latest call is cp_session_finish: the input is complete */
    /* the host of the current call (driver only) */
    const cp_host *host;
    cp_cancel cancel;
    uint64_t last_poll;
    /* the pool */
    cp_job *job;
    int abort;             /* atomic: cancelled, or failed for an internal reason */
    int internal;          /* pool lock */
    cp_error internal_err; /* pool lock */
    /* output (driver only) */
    uint64_t written;
    int magic; /* "PAR1" is written */
    cp_rowgroup_meta *meta_groups;
    size_t nmeta, meta_cap;
    int64_t total_rows;
    int status;   /* CP_OK until the session fails; a failed session stays failed */
    int finished; /* cp_session_finish returned */
    cp_error failure;
} cp_session_head;

/* Each format's session (csv.c, json.c). `hint` is the expected input length when the options give none (0: unknown).
   feed and finish run once the call's input and host are current in the head; finish fills `summary`. */
int cp_csv_open(const cp_options *o, uint64_t hint, cp_session **out, cp_error *err);
int cp_csv_feed(cp_session *s, cp_error *err);
int cp_csv_finish(cp_session *s, cp_error *err, cp_buf *summary);
void cp_csv_close(cp_session *s);
int cp_json_open(const cp_options *o, uint64_t hint, cp_session **out, cp_error *err);
int cp_json_feed(cp_session *s, cp_error *err);
int cp_json_finish(cp_session *s, cp_error *err, cp_buf *summary);
void cp_json_close(cp_session *s);

int cp_validate_options(const cp_options *o, int json, cp_error *err);     /* csv.c: 0, or -1 with err set */
void cp_set_message(char *message, size_t cap, const char *text, size_t n); /* NUL-terminated, cut at a character */
size_t cp_line_of(const uint8_t *bytes, size_t len, size_t offset);         /* 1 + the line feeds before offset */

void cp_session_poll(cp_session_head *h); /* polls the host for cancellation, at most every 50 ms */
void cp_session_wait(cp_session_head *h); /* pool lock held: sleeps until a task finishes or 50 ms pass, polling */
void cp_session_internal(cp_session_head *h, cp_error *e); /* keeps the first internal failure, stops the tasks; takes e */
void cp_session_oom(cp_session_head *h);
int cp_session_cancelled(cp_error *err); /* fails with "conversion cancelled" */
int cp_session_write(cp_session_head *h, const uint8_t *data, size_t n, cp_error *err);
int cp_session_magic(cp_session_head *h, cp_error *err);   /* "PAR1", once */
int cp_session_discard(cp_session_head *h, cp_error *err); /* the host drops what was written; so do the counts */
int cp_session_begin(cp_session_head *h, const char *columns, int64_t rows, cp_error *err); /* the host's begin, if any */
/* {"rows":R,"rowGroups":G,"columns":C} from the head's counts and `columns` (NUL-terminated) */
int cp_session_summary(const cp_session_head *h, const cp_buf *columns, cp_buf *summary, cp_error *err);
void cp_session_free_head(cp_session_head *h);

#ifdef CP_TESTING
extern size_t cp_testing_chunk_target; /* non-zero: chunk size in bytes, for tests only */
extern size_t cp_testing_window_bytes; /* non-zero: bytes in flight while building, for tests only */
extern int cp_testing_masks; /* the structural index's mask builder, for tests only (see csv.c) */
void cp_testing_parse(const uint8_t *data, size_t len, uint8_t delim, int masks, cp_buf *out);
extern size_t cp_testing_json_target; /* non-zero: JSON chunk size in bytes */
extern size_t cp_testing_json_block;  /* non-zero: JSON structural scan block in bytes, a multiple of 64 */
extern size_t cp_testing_json_walks;  /* JSON chunk walks so far (each one parse of a chunk's records) */
size_t cp_testing_json_bounds(const uint8_t *data, size_t start, size_t end, size_t target, size_t block, size_t *out,
                              size_t cap);
#endif

#endif
