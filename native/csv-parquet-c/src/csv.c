/*
 * CSV to Parquet: strict RFC 4180 parsing, split into small tasks that run on the shared worker pool (threads.c). The
 * input comes whole, or piece by piece while it is still arriving (a session); both take the same path.
 *
 * The body is cut into chunks on a fixed grid: for every multiple of the block size, the first line feed at or after it
 * that is preceded by an even number of quote characters ends a chunk. In strict CSV every quote opens, closes or
 * escapes ("") a quoted field, so the parity tells whether a position is inside quotes; a stray quote is a syntax error
 * in the chunk containing it. The cuts depend only on the bytes, so a session cuts exactly where a whole-input
 * conversion does, however its input arrived. Quotes and line feeds are counted per block, in parallel.
 *
 * One task per chunk validates its UTF-8 and then, depending on what is known:
 *  - observes every value into its worker's type state (inference: merging is AND/OR/MAX, so order does not matter);
 *  - parses it into typed column segments with an exact schema;
 *  - does both with an expected schema, a guess such as the types of an earlier upload with the same header: a value
 *    that does not fit ends the guess, and the chunk is only observed;
 *  - after inference, parses it with the inferred types.
 * Errors are those of the earliest failing chunk, with invalid UTF-8 anywhere first, so the result is exactly that of a
 * serial parse. Built chunks are grouped greedily into row groups of up to max_rows rows; one task per column encodes
 * a closed group, and the calling thread writes encoded groups in order, with a bounded window of input in flight.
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

typedef void (*masks_fn)(const uint8_t *p, uint8_t delim, uint64_t *quotes, uint64_t *seps);

typedef struct parser {
    const uint8_t *data;
    size_t len;
    size_t pos;
    uint8_t delim;
    const uint8_t *cls; /* 1 for the delimiter, '\n' and '"' */
    /* The structural index (see next_record), when masks is set: the 64-byte block at `base`, with its quote
       characters and its separators (delimiters and line feeds) outside quotes, and whether the next block starts
       inside quotes (all ones) or not. */
    masks_fn masks;
    size_t base;
    uint64_t quotes, seps, carry;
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
static int next_record_scalar(parser *ps, fields *f, size_t *at, const char **why) {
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

/* ---------------------------------------------------------------------------------------------------------------
 * The structural index: 64 bytes at a time, bit masks of the quote characters and of the separators (delimiters and
 * line feeds) outside quotes. In strict CSV every quote opens, closes or escapes, so the prefix XOR of the quote mask
 * marks the bytes inside quotes, and a record's fields end at its separators: each is found by counting trailing zeros
 * instead of scanning the field. A record whose quoting is anything but regular (a quote in an unquoted field, a closing
 * quote not followed by a separator) is parsed again by next_record_scalar, which reports exactly the same errors, and
 * the index restarts after it. The masks are built with AVX2 when the CPU has it, else SSE2; other architectures parse
 * with next_record_scalar alone.
 * ------------------------------------------------------------------------------------------------------------- */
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

#ifdef CP_TESTING
/* The reference the tests compare the vector versions with. */
static void masks_scalar(const uint8_t *p, uint8_t delim, uint64_t *quotes, uint64_t *seps) {
    uint64_t q = 0, s = 0;
    for (unsigned i = 0; i < 64; i++) {
        q |= (uint64_t)(p[i] == '"') << i;
        s |= (uint64_t)(p[i] == delim || p[i] == '\n') << i;
    }
    *quotes = q;
    *seps = s;
}
#endif

#if defined(CP_SSE2)
static void masks_sse2(const uint8_t *p, uint8_t delim, uint64_t *quotes, uint64_t *seps) {
    const __m128i quote = _mm_set1_epi8('"'), sep = _mm_set1_epi8((char)delim), lf = _mm_set1_epi8('\n');
    uint64_t q = 0, s = 0;
    for (unsigned k = 0; k < 4; k++) {
        __m128i v = _mm_loadu_si128((const __m128i *)(const void *)(p + 16 * k));
        q |= (uint64_t)(unsigned)_mm_movemask_epi8(_mm_cmpeq_epi8(v, quote)) << (16 * k);
        s |= (uint64_t)(unsigned)_mm_movemask_epi8(_mm_or_si128(_mm_cmpeq_epi8(v, sep), _mm_cmpeq_epi8(v, lf))) << (16 * k);
    }
    *quotes = q;
    *seps = s;
}

#if (defined(__GNUC__) || defined(__clang__)) && (defined(__x86_64__) || defined(__i386__))
#include <immintrin.h>
#define CP_AVX2 1
__attribute__((target("avx2"))) static void masks_avx2(const uint8_t *p, uint8_t delim, uint64_t *quotes,
                                                         uint64_t *seps) {
    const __m256i quote = _mm256_set1_epi8('"'), sep = _mm256_set1_epi8((char)delim), lf = _mm256_set1_epi8('\n');
    __m256i a = _mm256_loadu_si256((const __m256i *)(const void *)p);
    __m256i b = _mm256_loadu_si256((const __m256i *)(const void *)(p + 32));
    *quotes = (uint64_t)(uint32_t)_mm256_movemask_epi8(_mm256_cmpeq_epi8(a, quote)) |
              (uint64_t)(uint32_t)_mm256_movemask_epi8(_mm256_cmpeq_epi8(b, quote)) << 32;
    *seps = (uint64_t)(uint32_t)_mm256_movemask_epi8(_mm256_or_si256(_mm256_cmpeq_epi8(a, sep), _mm256_cmpeq_epi8(a, lf))) |
            (uint64_t)(uint32_t)_mm256_movemask_epi8(_mm256_or_si256(_mm256_cmpeq_epi8(b, sep), _mm256_cmpeq_epi8(b, lf)))
                << 32;
}
#endif
#endif

#ifdef CP_TESTING
int cp_testing_masks; /* 0: the best available; 1: scalar masks; 2: SSE2; 3: AVX2; -1: no index at all */
#endif

/* The mask builder for this CPU, or NULL to parse without the index. */
static masks_fn choose_masks(void) {
#ifdef CP_TESTING
    switch (cp_testing_masks) {
    case -1: return NULL;
    case 1: return masks_scalar;
#if defined(CP_SSE2)
    case 2: return masks_sse2;
#endif
#if defined(CP_AVX2)
    case 3: return __builtin_cpu_supports("avx2") ? masks_avx2 : NULL;
#endif
    default: break;
    }
#endif
#if defined(CP_AVX2)
    if (__builtin_cpu_supports("avx2")) return masks_avx2;
#endif
#if defined(CP_SSE2)
    return masks_sse2;
#else
    return NULL;
#endif
}

/* Indexes the block at ps->base, which lies inside the data. */
static void index_block(parser *ps) {
    const uint8_t *p = ps->data + ps->base;
    size_t n = ps->len - ps->base;
    uint8_t tail[64];
    if (n < 64) { /* never read past the data: the zeros are neither quotes nor separators */
        memset(tail, 0, sizeof tail);
        memcpy(tail, p, n);
        p = tail;
    }
    uint64_t quotes, seps;
    ps->masks(p, ps->delim, &quotes, &seps);
    uint64_t inside = prefix_xor(quotes) ^ ps->carry;
    ps->carry = (uint64_t)0 - (inside >> 63);
    ps->quotes = quotes;
    ps->seps = seps & ~inside;
}

/* Starts the index at ps->pos, which must be a record start (outside quotes). */
static void index_from(parser *ps) {
    ps->base = ps->pos;
    ps->carry = 0;
    if (ps->base < ps->len) index_block(ps);
    else ps->quotes = ps->seps = 0;
}

static void parser_start(parser *ps) {
    ps->masks = choose_masks();
    if (ps->masks) index_from(ps);
}

/* The first separator at or after `start` (separators are consumed in order), or the end of the data; *quotes counts
   the quote characters between them. Blocks without quotes, almost all of them in most files, skip that count. */
static inline size_t next_sep(parser *ps, size_t start, unsigned *quotes) {
    unsigned q = 0;
    for (;;) {
        while (ps->seps) {
            unsigned i = ctz64(ps->seps);
            ps->seps &= ps->seps - 1;
            size_t end = ps->base + i;
            if (end < start) continue; /* the line feed of a blank line, skipped already */
            if (ps->quotes) {
                uint64_t from = start <= ps->base ? ~(uint64_t)0 : ~(uint64_t)0 << (start - ps->base);
                q += popcount64(ps->quotes & from & (((uint64_t)1 << i) - 1));
            }
            *quotes = q;
            return end;
        }
        if (ps->quotes && start < ps->base + 64)
            q += popcount64(ps->quotes & (start <= ps->base ? ~(uint64_t)0 : ~(uint64_t)0 << (start - ps->base)));
        if (ps->len - ps->base <= 64) {
            *quotes = q;
            return ps->len;
        }
        ps->base += 64;
        index_block(ps);
    }
}

/* next_record_scalar's results, from the index. */
static int next_record(parser *ps, fields *f, size_t *at, const char **why) {
    if (!ps->masks) return next_record_scalar(ps, f, at, why);
    const uint8_t *d = ps->data;
    size_t len = ps->len;
    for (;;) { /* blank lines */
        if (ps->pos >= len) return 0;
        if (d[ps->pos] == '\n') {
            ps->pos++;
        } else if (d[ps->pos] == '\r' && ps->pos + 1 < len && d[ps->pos + 1] == '\n') {
            ps->pos += 2;
        } else {
            break;
        }
    }
    size_t record = ps->pos, start = record;
    f->n = 0;
    for (;;) {
        unsigned quotes;
        size_t end = next_sep(ps, start, &quotes);
        if (start < end && d[start] == '"') {
            /* a quoted field: its closing quote, the first not doubled, must be followed by the separator (or CR LF) */
            size_t search = start + 1, close = SIZE_MAX;
            int escaped = 0;
            size_t last = end < len && d[end] == '\n' && end - start >= 3 && d[end - 1] == '\r' ? end - 2 : end - 1;
            if (quotes == 2 && last > start && d[last] == '"') { /* the usual case: no quote inside */
                if (push_field(f, d + start + 1, last - start - 1, 1, 0)) return -2;
                goto next;
            }
            while (search < end) {
                const uint8_t *q = (const uint8_t *)memchr(d + search, '"', end - search);
                if (!q) break;
                size_t qi = (size_t)(q - d);
                if (qi + 1 < end && d[qi + 1] == '"') {
                    escaped = 1;
                    search = qi + 2;
                } else {
                    close = qi;
                    break;
                }
            }
            if (close == SIZE_MAX ||
                !(close + 1 == end || (close + 2 == end && end < len && d[close + 1] == '\r' && d[end] == '\n')))
                goto irregular;
            if (push_field(f, d + start + 1, close - start - 1, 1, escaped)) return -2;
        } else {
            if (quotes) goto irregular;
            size_t value_end = end;
            if (end < len && d[end] == '\n' && end > start && d[end - 1] == '\r') value_end--;
            if (push_field(f, d + start, value_end - start, 0, 0)) return -2;
        }
    next:
        if (end >= len) {
            ps->pos = len;
            return 1;
        }
        if (d[end] == '\n') {
            ps->pos = end + 1;
            return 1;
        }
        start = end + 1;
    }
irregular:
    ps->pos = record;
    {
        int got = next_record_scalar(ps, f, at, why);
        if (got == 1) index_from(ps);
        return got;
    }
}

#ifdef CP_TESTING
/* Parses all of data with the mask builder `masks` (see cp_testing_masks) and describes every record, field and the
   final status in `out`, so tests can require the same description from every parser. */
void cp_testing_parse(const uint8_t *data, size_t len, uint8_t delim, int masks, cp_buf *out) {
    uint8_t cls[256] = {0};
    cls[delim] = cls['\n'] = cls['"'] = 1;
    parser ps = {data, len, 0, delim, cls, NULL, 0, 0, 0, 0};
    int saved = cp_testing_masks;
    cp_testing_masks = masks;
    parser_start(&ps);
    cp_testing_masks = saved;
    fields f = {0};
    char line[256];
#define PUT(n) cp_buf_put(out, line, (n) < 0 ? 0 : (size_t)(n) < sizeof line ? (size_t)(n) : sizeof line - 1)
    for (;;) {
        size_t at = 0;
        const char *why = NULL;
        int got = next_record(&ps, &f, &at, &why);
        if (got != 1) {
            PUT(snprintf(line, sizeof line, "end %d at %zu pos %zu: %s\n", got, got == -1 ? at : 0, ps.pos, why ? why : ""));
            break;
        }
        PUT(snprintf(line, sizeof line, "record pos %zu:", ps.pos));
        for (size_t k = 0; k < f.n; k++) {
            PUT(snprintf(line, sizeof line, " [%zu+%zu q%d e%d]", (size_t)(f.v[k].p - data), f.v[k].n, f.v[k].quoted,
                         f.v[k].escaped));
        }
        cp_buf_byte(out, '\n');
    }
#undef PUT
    free(f.v);
}
#endif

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

/* Quote characters and line feeds in p[0, n): sixteen bytes at a time with SSE2, else eight at a time. */
static void count_marks(const uint8_t *p, size_t n, size_t *quotes, size_t *lines) {
    size_t q = 0, l = 0, i = 0;
#if defined(CP_SSE2)
    const __m128i quote = _mm_set1_epi8('"'), lf = _mm_set1_epi8('\n'), zero = _mm_setzero_si128();
    while (n - i >= 16) {
        __m128i qs = _mm_setzero_si128(), ls = _mm_setzero_si128(); /* byte lanes count up to 255 before the sum */
        for (int k = 0; k < 255 && n - i >= 16; k++, i += 16) {
            __m128i v = _mm_loadu_si128((const __m128i *)(const void *)(p + i));
            qs = _mm_sub_epi8(qs, _mm_cmpeq_epi8(v, quote));
            ls = _mm_sub_epi8(ls, _mm_cmpeq_epi8(v, lf));
        }
        __m128i a = _mm_sad_epu8(qs, zero), b = _mm_sad_epu8(ls, zero);
        q += (size_t)_mm_cvtsi128_si32(a) + (size_t)_mm_cvtsi128_si32(_mm_srli_si128(a, 8));
        l += (size_t)_mm_cvtsi128_si32(b) + (size_t)_mm_cvtsi128_si32(_mm_srli_si128(b, 8));
    }
#else
    const uint64_t ones = 0x0101010101010101ull, low7 = 0x7F7F7F7F7F7F7F7Full;
    const uint64_t quotes8 = ones * '"', lines8 = ones * '\n';
    while (i + 8 <= n) {
        uint64_t qs = 0, ls = 0; /* byte lanes count up to 255 before the sum */
        for (int k = 0; k < 255 && i + 8 <= n; k++, i += 8) {
            uint64_t w, x, y;
            memcpy(&w, p + i, 8);
            x = w ^ quotes8; /* zero bytes where there is a quote */
            y = w ^ lines8;
            qs += (~(((x & low7) + low7) | x | low7)) >> 7; /* 1 in each such byte, no carries */
            ls += (~(((y & low7) + low7) | y | low7)) >> 7;
        }
        qs = (qs & 0x00FF00FF00FF00FFull) + ((qs >> 8) & 0x00FF00FF00FF00FFull);
        qs = (qs & 0x0000FFFF0000FFFFull) + ((qs >> 16) & 0x0000FFFF0000FFFFull);
        ls = (ls & 0x00FF00FF00FF00FFull) + ((ls >> 8) & 0x00FF00FF00FF00FFull);
        ls = (ls & 0x0000FFFF0000FFFFull) + ((ls >> 16) & 0x0000FFFF0000FFFFull);
        q += (size_t)((qs & 0xFFFFFFFFull) + (qs >> 32));
        l += (size_t)((ls & 0xFFFFFFFFull) + (ls >> 32));
    }
#endif
    for (; i < n; i++) {
        q += p[i] == '"';
        l += p[i] == '\n';
    }
    *quotes = q;
    *lines = l;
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


/* ---------------------------------------------------------------------------------------------------------------
 * Conversion state
 * ------------------------------------------------------------------------------------------------------------- */
/* Typed column segments of one chunk. */
typedef struct segment {
    cp_column *cols; /* ncols */
    cp_arena arena;  /* unescaped VARCHAR values; the rest point into the input */
} segment;

enum { TASK_INFER = 0, TASK_EXACT, TASK_GUESS, TASK_BUILD }; /* what a chunk's task does */

/* A record-aligned piece of the body, about one block long. */
typedef struct chunk {
    size_t index;
    size_t start, end;  /* body offsets */
    const uint8_t *ptr; /* its bytes, readable until the session closes */
    size_t line;        /* line number of its first byte */
    size_t rows;        /* written by its task before it finishes */
    int kind;           /* TASK_*, set before its task is queued */
    int done;           /* its task finished (pool lock) */
    int built;          /* the task left a typed segment (pool lock) */
    segment seg;
} chunk;

/* Consecutive chunks written as one or more row groups. */
typedef struct rgroup {
    size_t first, last;  /* chunks [first, last) */
    size_t rows, nsub;   /* nsub: row groups written, rows split by max_rows */
    size_t bytes;        /* input bytes of its chunks */
    chunk **parts;       /* its chunks, so tasks never read the growing chunk array */
    size_t next_column;  /* pool lock: encode tasks claim columns in turn */
    size_t encode_left;  /* pool lock */
    int done;            /* pool lock: every column is encoded */
    cp_buf *out;         /* per column: the encoded column chunks of every sub-group, in order */
    size_t *sub_start;   /* per column, nsub + 1 byte offsets into out */
    cp_chunk_meta *meta; /* per column, nsub entries */
} rgroup;

enum { MODE_INFER = 0, MODE_EXACT, MODE_EXPECTED };
enum { BUILD_NONE = 0, BUILD_FEED, BUILD_AFTER }; /* inference only; building while the input arrives; after inference */

struct cp_session {
    /* options */
    uint8_t delim;
    uint8_t cls[256];
    int level, mode;
    int64_t max_rows;
    size_t block;           /* chunking grid: chunks end at the first record end at or after each multiple */
    size_t window_bytes;    /* input bytes of chunks being built or waiting to be written, beyond the open group */
    cp_column_spec *specs;  /* copied; names point into spec_text */
    size_t nspecs;
    char *spec_text;

    /* the input as of the latest call (driver only) */
    const uint8_t *data;
    size_t avail;
    int final;

    /* the header (driver only) */
    int header_done;
    size_t skip;                /* byte-order mark */
    size_t blank_scan;          /* bytes after the mark known to be whitespace */
    int nonblank;               /* something other than whitespace was found */
    size_t head_scan;           /* bytes after the mark scanned for the end of the header record */
    int head_started, head_odd; /* past the blank lines before it; quote parity so far */
    size_t head_end;            /* SIZE_MAX until found */
    size_t body_start;          /* offset of the body in the input */
    size_t body_line;           /* line number of its first byte */

    /* columns */
    size_t width;
    char **header;
    size_t ncols;
    size_t *input_of;  /* output column -> header column */
    int *output_of;    /* header column -> output column or -1 */
    cp_type *types;    /* the types segments are built with */
    char **names;      /* output names (point into header or specs) */

    /* chunking (driver only, except where noted) */
    size_t *cum_quotes, *cum_lines; /* quotes and line feeds in body[0, b * block), for b <= counted */
    size_t counted, blocks_cap;
    size_t count_left;              /* pool lock: counting tasks not finished */
    size_t next_block;              /* the block whose boundary is sought next */
    int seeking, seek_odd;          /* that search, resumed where the bytes ran out */
    size_t seek_at, seek_lines;
    size_t cut, cut_line;           /* where the next chunk starts, and its line */
    int cut_done;
    chunk **chunks;
    size_t nchunks, chunks_cap;
    size_t next_queue;              /* chunks whose tasks were queued */
    size_t chunks_done;             /* pool lock: chunk tasks finished */
    size_t done_prefix;             /* leading chunks known to be done */

    /* building (driver only, except where noted) */
    int building;          /* BUILD_* */
    int guess_dead;        /* atomic: a value does not fit the expected schema */
    int drop_build;        /* atomic: the build is being dropped, so its encode tasks stop early */
    int buried;            /* pool lock: guess and exact tasks drop what they build */
    size_t next_assign;    /* next chunk to place in a row group */
    rgroup *open;          /* the group taking chunks */
    rgroup **groups;       /* closed groups in order; [group_head, ngroups) are not written yet */
    size_t ngroups, groups_cap, group_head;
    size_t pending_bytes;  /* queued chunks not placed yet */
    size_t closed_bytes;   /* chunks of closed groups not written yet */
    int magic_written;

    /* the pool */
    cp_job *job;
    int workers;            /* pool workers: encoder slots and inference states */
    cp_encoder *encoders;   /* one per worker, created on first use */
    cp_infer *worker_infer; /* workers x infer_stride */
    size_t infer_stride;    /* width rounded up to whole cache lines, so workers never share one */
    int abort;              /* atomic: cancelled, or failed for an internal reason */
    size_t utf8_index;      /* atomic: earliest chunk with invalid UTF-8, SIZE_MAX if none */
    size_t data_index;      /* atomic: earliest chunk with a data error, SIZE_MAX if none */
    cp_error utf8_err, data_err, internal_err; /* pool lock */
    int internal;                              /* pool lock */

    /* the host of the current call (driver only) */
    const cp_host *host;
    cp_cancel cancel;
    uint64_t last_poll;

    /* output (driver only) */
    uint64_t written;
    cp_rowgroup_meta *meta_groups;
    size_t nmeta, meta_cap;
    int64_t total_rows;

    int status;   /* CP_OK until the session fails; a failed session stays failed */
    int finished; /* cp_session_finish returned */
    cp_error failure;
};
typedef struct cp_session conv;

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

static size_t chunk_len(const chunk *k) { return k->end - k->start; }

/* Line number of byte `local` of a chunk. */
static size_t line_in(const chunk *k, size_t local) {
    size_t line = k->line;
    for (size_t i = 0; i < local; i++) line += k->ptr[i] == '\n';
    return line;
}

/* Byte offset reported in messages: from the start of the input after any byte-order mark. */
static size_t absolute_of(const conv *c, const chunk *k, size_t local) {
    return c->body_start - c->skip + k->start + local;
}

static void syntax_error(const conv *c, const chunk *k, size_t local, const char *why, cp_error *err) {
    cp_fail(err, CP_INVALID_INPUT, "CSV syntax error on line %zu (byte %zu): %s", line_in(k, local),
            absolute_of(c, k, local), why);
}

static void field_count_error(const conv *c, const chunk *k, size_t local, size_t found, cp_error *err) {
    cp_fail(err, CP_INVALID_INPUT, "CSV line %zu has %zu fields but the header has %zu", line_in(k, local), found,
            c->width);
}

static void long_field_error(const conv *c, const chunk *k, size_t local, cp_error *err) {
    (void)c;
    cp_fail(err, CP_INVALID_INPUT, "CSV line %zu: a field is longer than 2 GiB", line_in(k, local));
}

static void record_error(size_t *index, cp_error *slot, size_t k, const cp_error *e) {
    cp_pool_lock();
    if (k < *index) {
        *slot = *e;
        STORE_SIZE(index, k);
    }
    cp_pool_unlock();
}

static void record_internal(conv *c, const cp_error *e) {
    cp_pool_lock();
    if (!c->internal) {
        c->internal = 1;
        c->internal_err = *e;
        if (c->internal_err.code == CP_OK) c->internal_err.code = CP_INTERNAL;
    }
    STORE_INT(&c->abort, 1);
    cp_pool_unlock();
}

static void record_oom(conv *c) {
    cp_error e;
    e.code = CP_OK;
    e.msg[0] = 0;
    CP_OOM(&e);
    record_internal(c, &e);
}

/* ---------------------------------------------------------------------------------------------------------------
 * Chunk tasks
 * ------------------------------------------------------------------------------------------------------------- */
static void free_segment(segment *s, size_t ncols) {
    if (s->cols) {
        for (size_t j = 0; j < ncols; j++) cp_column_free(&s->cols[j]);
        free(s->cols);
    }
    cp_arena_free(&s->arena);
    memset(s, 0, sizeof *s);
}

/* Observes every value of chunk k into this worker's type state and counts its rows. The worker's state is copied
   into a private array while the chunk is parsed (it is written on every value, so it must not share cache lines with
   another worker's) and stored back at the end; what earlier chunks settled carries over. */
static int infer_chunk(conv *c, chunk *k, int worker, cp_error *err) {
    cp_infer *shared = c->worker_infer + (size_t)worker * c->infer_stride;
    cp_infer *state = (cp_infer *)cp_alloc_array(c->width ? c->width : 1, sizeof(cp_infer));
    if (!state) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    memcpy(state, shared, c->width * sizeof(cp_infer));
    fields f = {0};
    cp_buf scratch = {0};
    parser ps = {k->ptr, chunk_len(k), 0, c->delim, c->cls, NULL, 0, 0, 0, 0};
    parser_start(&ps);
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
            syntax_error(c, k, at, why, err);
            status = CP_INVALID_INPUT;
            break;
        }
        if (f.n != c->width) {
            field_count_error(c, k, (size_t)(f.v[0].p - k->ptr), f.n, err);
            status = CP_INVALID_INPUT;
            break;
        }
        for (size_t q = 0; q < f.n; q++) {
            if (f.v[q].n == 0) continue;
            size_t vn;
            const uint8_t *v = field_value(&f.v[q], &scratch, &vn);
            if (!v) {
                CP_OOM(err);
                status = CP_INTERNAL;
                break;
            }
            if (vn > INT32_MAX) { /* only VARCHAR could hold it, and Parquet cannot */
                long_field_error(c, k, (size_t)(f.v[q].p - k->ptr), err);
                status = CP_INVALID_INPUT;
                break;
            }
            cp_infer_text(&state[q], v, vn);
        }
        if (status != CP_OK) break;
        rows++;
        if ((rows & 16383) == 0 && LOAD_INT(&c->abort)) {
            status = CP_CANCELLED;
            break;
        }
    }
    free(f.v);
    cp_buf_free(&scratch);
    memcpy(shared, state, c->width * sizeof(cp_infer));
    free(state);
    k->rows = rows;
    return status;
}

static void value_error(const conv *c, const chunk *k, size_t local, size_t out_col, const uint8_t *v, size_t n,
                        const char *why, const char *suffix, cp_error *err) {
    char name[160], value[160], type[48];
    const char *nm = c->names[out_col];
    cp_preview(name, sizeof name, (const uint8_t *)nm, strlen(nm));
    cp_preview(value, sizeof value, v, n);
    cp_type_name(c->types[out_col], type, sizeof type);
    cp_fail(err, CP_INVALID_INPUT, "CSV line %zu, column %s (%s): value %s %s%s", line_in(k, local), name, type, value,
            why, suffix ? suffix : "");
}

/* Parses chunk k into typed columns. With `observe` (a guessed schema), every value also goes to this worker's type
   state, and a value that does not fit its column is a misfit: parsing stops with *misfit set, which is no error. */
static int parse_chunk(conv *c, chunk *k, int worker, int observe, int *misfit, cp_error *err) {
    segment *s = &k->seg;
    size_t expected = k->rows ? k->rows : chunk_len(k) / 32 + 64;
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
    cp_infer *shared = NULL, *state = NULL;
    if (observe) {
        shared = c->worker_infer + (size_t)worker * c->infer_stride;
        state = (cp_infer *)cp_alloc_array(c->width ? c->width : 1, sizeof(cp_infer));
        if (!state) {
            CP_OOM(err);
            return CP_INTERNAL;
        }
        memcpy(state, shared, c->width * sizeof(cp_infer));
    }
    const uint8_t *data = k->ptr;
    fields f = {0};
    cp_buf scratch = {0};
    parser ps = {data, chunk_len(k), 0, c->delim, c->cls, NULL, 0, 0, 0, 0};
    parser_start(&ps);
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
            syntax_error(c, k, at, why, err);
            status = CP_INVALID_INPUT;
            break;
        }
        if (f.n != c->width) {
            field_count_error(c, k, (size_t)(f.v[0].p - data), f.n, err);
            status = CP_INVALID_INPUT;
            break;
        }
        for (size_t q = 0; q < f.n && status == CP_OK; q++) {
            const field *x = &f.v[q];
            int out = c->output_of[q];
            if (observe && x->n > 0) {
                size_t vn;
                const uint8_t *v = field_value(x, &scratch, &vn);
                if (!v) {
                    status = CP_INTERNAL;
                    break;
                }
                cp_infer_text(&state[q], v, vn);
            }
            if (out < 0) continue;
            cp_column *col = &s->cols[out];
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
                    long_field_error(c, k, (size_t)(x->p - data), err);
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
                if (observe) {
                    *misfit = 1;
                    status = CP_CANCELLED; /* stops the loop; reported as a misfit below */
                    break;
                }
                value_error(c, k, (size_t)(x->p - data), (size_t)out, v, vn, why2, suffix, err);
                status = CP_INVALID_INPUT;
                break;
            }
            if (append_def(col, 1)) status = CP_INTERNAL;
        }
        if (status == CP_INTERNAL) CP_OOM(err);
        if (status != CP_OK) break;
        rows++;
        /* a guess that died elsewhere does not stop the chunk: its values must all be observed */
        if ((rows & 16383) == 0 && (LOAD_INT(&c->abort) || LOAD_SIZE(&c->data_index) < k->index))
            status = CP_CANCELLED;
    }
    free(f.v);
    cp_buf_free(&scratch);
    if (observe) {
        if (status == CP_OK) memcpy(shared, state, c->width * sizeof(cp_infer));
        free(state);
    }
    if (observe && *misfit) return CP_OK;
    k->rows = rows;
    return status;
}

/* One task per chunk: UTF-8 first (invalid UTF-8 anywhere outranks every other error), then, depending on the chunk's
   kind, inference, building with an exact or a guessed schema, or building after inference. */
static void chunk_task(cp_job *job, void *ctx, uint64_t arg, int worker) {
    (void)job;
    conv *c = (conv *)ctx;
    chunk *k = (chunk *)(uintptr_t)arg;
    int built = 0, kind = k->kind;
    cp_error e;
    e.code = CP_OK;
    e.msg[0] = 0;
    if (!LOAD_INT(&c->abort) && LOAD_SIZE(&c->utf8_index) > k->index) {
        int rc = CP_OK, checked = 1;
        if (kind != TASK_BUILD) { /* a build after inference runs on chunks already checked */
            size_t n = chunk_len(k), valid = cp_utf8_valid_prefix(k->ptr, n);
            if (valid != n) {
                cp_fail(&e, CP_INVALID_INPUT, "the CSV is not valid UTF-8 at line %zu (byte %zu); re-save it as UTF-8",
                        line_in(k, valid), absolute_of(c, k, valid));
                record_error(&c->utf8_index, &c->utf8_err, k->index, &e);
                checked = 0;
            }
        }
        if (checked && LOAD_SIZE(&c->data_index) > k->index) {
            if (kind == TASK_GUESS && LOAD_INT(&c->guess_dead)) kind = TASK_INFER;
            if (kind == TASK_INFER) {
                rc = infer_chunk(c, k, worker, &e);
            } else {
                int misfit = 0;
                rc = parse_chunk(c, k, worker, kind == TASK_GUESS, &misfit, &e);
                if (rc == CP_OK && misfit) {
                    STORE_INT(&c->guess_dead, 1);
                    free_segment(&k->seg, c->ncols);
                    rc = infer_chunk(c, k, worker, &e);
                } else if (rc == CP_OK) {
                    built = 1;
                } else {
                    free_segment(&k->seg, c->ncols);
                }
            }
            if (rc == CP_INVALID_INPUT) record_error(&c->data_index, &c->data_err, k->index, &e);
            else if (rc == CP_INTERNAL) record_internal(c, &e);
        }
    }
    /* Once done is published the chunk may be queued again (a rebuild), so nothing of it is touched afterwards: a
       segment whose build was dropped meanwhile is freed first. buried never goes back to 0, so this ends. */
    for (;;) {
        cp_pool_lock();
        if (built && kind != TASK_BUILD && c->buried) {
            cp_pool_unlock();
            free_segment(&k->seg, c->ncols);
            built = 0;
            continue;
        }
        k->built = built;
        k->done = 1;
        c->chunks_done++;
        cp_pool_unlock();
        break;
    }
}

/* ---------------------------------------------------------------------------------------------------------------
 * Row groups
 * ------------------------------------------------------------------------------------------------------------- */
static void free_group(conv *c, rgroup *g) {
    if (!g) return;
    for (size_t i = g->first; i < g->last; i++) free_segment(&c->chunks[i]->seg, c->ncols);
    free(g->parts);
    if (g->out) {
        for (size_t j = 0; j < c->ncols; j++) cp_buf_free(&g->out[j]);
        free(g->out);
    }
    free(g->sub_start);
    free(g->meta);
    free(g);
}

/* Column j of every chunk of g, joined; the chunks' own copies are released. */
static int join_column(conv *c, rgroup *g, size_t j, cp_column *dst) {
    chunk **parts = g->parts;
    size_t nseg = g->last - g->first, rows = 0, count = 0;
    for (size_t i = 0; i < nseg; i++) {
        rows += parts[i]->seg.cols[j].rows;
        count += parts[i]->seg.cols[j].count;
    }
    const cp_column *first = &parts[0]->seg.cols[j];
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
    (void)c;
    for (size_t i = 0; i < nseg; i++) {
        cp_column *s = &parts[i]->seg.cols[j];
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
    cp_column *col = &g->parts[0]->seg.cols[j];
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
        if (LOAD_INT(&c->abort) || LOAD_INT(&c->drop_build)) {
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
    rgroup *g = (rgroup *)(uintptr_t)arg;
    cp_pool_lock();
    size_t j = g->next_column++;
    cp_pool_unlock();
    if (!LOAD_INT(&c->abort) && !LOAD_INT(&c->drop_build)) {
        cp_error e;
        e.code = CP_OK;
        e.msg[0] = 0;
        int rc = encode_column(c, g, j, worker, &e);
        if (rc != CP_OK && rc != CP_CANCELLED) record_internal(c, &e);
    }
    cp_pool_lock();
    if (--g->encode_left == 0) g->done = 1;
    cp_pool_unlock();
}

/* ---------------------------------------------------------------------------------------------------------------
 * The driver: everything below runs on the thread that called the library
 * ------------------------------------------------------------------------------------------------------------- */
#define KEY_COUNT 0u
#define KEY_CHUNK(index) (((uint64_t)(index) << 1) | 1u) /* a row group's encoding before later chunks' parsing */
#define KEY_ENCODE(first) ((uint64_t)(first) << 1)

static void poll_cancel(conv *c) {
    uint64_t now = cp_now_ms();
    if (now - c->last_poll >= 50) {
        c->last_poll = now;
        if (cp_poll_cancel(&c->cancel)) STORE_INT(&c->abort, 1);
    }
}

/* Sleeps until a task of this conversion finishes or 50 ms pass, polling the host for cancellation. Pool lock held. */
static void wait_some(conv *c) {
    cp_job_wait_locked(c->job, 50);
    cp_pool_unlock();
    poll_cancel(c);
    cp_pool_lock();
}

static int chunk_done(const chunk *k, int *built) {
    cp_pool_lock();
    int done = k->done;
    if (built) *built = k->built;
    cp_pool_unlock();
    return done;
}

static int host_write(conv *c, const uint8_t *data, size_t n, cp_error *err) {
    if (c->host->write(c->host->context, data, n) != 0) {
        cp_fail(err, CP_INTERNAL, "the host could not write the Parquet output");
        return CP_INTERNAL;
    }
    c->written += n;
    return CP_OK;
}

static int write_magic(conv *c, cp_error *err) {
    if (c->magic_written) return CP_OK;
    int rc = host_write(c, (const uint8_t *)"PAR1", 4, err);
    if (rc == CP_OK) c->magic_written = 1;
    return rc;
}

/* The outcome once the tasks have settled: an internal failure, cancellation, invalid UTF-8, then data errors. */
static int task_failure(conv *c, cp_error *err) {
    cp_pool_lock();
    int internal = c->internal;
    cp_error ie = c->internal_err, ue = c->utf8_err, de = c->data_err;
    cp_pool_unlock();
    if (internal) {
        *err = ie;
        return ie.code != CP_OK ? ie.code : CP_INTERNAL;
    }
    if (LOAD_INT(&c->abort)) {
        cp_fail(err, CP_CANCELLED, "conversion cancelled");
        return CP_CANCELLED;
    }
    if (LOAD_SIZE(&c->utf8_index) != SIZE_MAX) {
        *err = ue;
        return CP_INVALID_INPUT;
    }
    if (LOAD_SIZE(&c->data_index) != SIZE_MAX) {
        *err = de;
        return CP_INVALID_INPUT;
    }
    return CP_OK;
}

/* ---- row groups ---- */
static rgroup *new_group(size_t first) {
    rgroup *g = (rgroup *)calloc(1, sizeof(rgroup));
    if (g) g->first = g->last = first;
    return g;
}

/* Closes the open group and queues one encode task per column. */
static int close_group(conv *c) {
    rgroup *g = c->open;
    if (c->ngroups == c->groups_cap) {
        rgroup **grown = (rgroup **)cp_grow_array(c->groups, &c->groups_cap, c->ngroups + 1, sizeof(rgroup *));
        if (!grown) return -1;
        c->groups = grown;
    }
    c->groups[c->ngroups++] = g;
    c->open = NULL;
    c->closed_bytes += g->bytes;
    size_t n = g->last - g->first;
    g->parts = (chunk **)cp_alloc_array(n ? n : 1, sizeof(chunk *));
    if (!g->parts) return -1;
    for (size_t i = 0; i < n; i++) g->parts[i] = c->chunks[g->first + i];
    size_t per = (size_t)c->max_rows;
    g->nsub = (g->rows + per - 1) / per;
    size_t ncols = c->ncols ? c->ncols : 1, slots, metas;
    if (!cp_mul_size(ncols, g->nsub + 1, &slots) || !cp_mul_size(ncols, g->nsub ? g->nsub : 1, &metas)) return -1;
    g->out = (cp_buf *)calloc(ncols, sizeof(cp_buf));
    g->sub_start = (size_t *)cp_alloc_array(slots, sizeof(size_t));
    g->meta = (cp_chunk_meta *)calloc(metas, sizeof(cp_chunk_meta));
    if (!g->out || !g->sub_start || !g->meta) return -1;
    if (g->rows == 0 || c->ncols == 0) {
        cp_pool_lock();
        g->done = 1;
        cp_pool_unlock();
        return 0;
    }
    cp_pool_lock();
    g->encode_left = c->ncols;
    cp_pool_unlock();
    for (size_t j = 0; j < c->ncols; j++) {
        if (cp_job_submit(c->job, KEY_ENCODE(g->first), encode_task, (uint64_t)(uintptr_t)g) != 0) {
            cp_pool_lock();
            g->encode_left -= c->ncols - j; /* the ones never queued */
            if (g->encode_left == 0) g->done = 1;
            cp_pool_unlock();
            return -1;
        }
    }
    return 0;
}

/* Places finished chunks in row groups, in order: a group takes chunks while it stays within max_rows rows. */
static int assign_chunks(conv *c, int *progress) {
    while (c->next_assign < c->next_queue) {
        chunk *k = c->chunks[c->next_assign];
        int built;
        if (!chunk_done(k, &built) || !built) break;
        rgroup *g = c->open;
        if (g && g->last > g->first && g->rows + k->rows > (size_t)c->max_rows) {
            if (close_group(c) != 0) return -1;
            g = NULL;
        }
        if (!g && !(g = c->open = new_group(k->index))) return -1;
        g->last = k->index + 1;
        g->rows += k->rows;
        g->bytes += chunk_len(k);
        c->pending_bytes -= chunk_len(k);
        c->next_assign++;
        *progress = 1;
    }
    if (c->cut_done && c->next_assign == c->nchunks && c->open) { /* the input is complete: so is the last group */
        if (close_group(c) != 0) return -1;
        *progress = 1;
    }
    return 0;
}

/* Writes the sub-groups of g in order, column chunk by column chunk, and records their metadata. */
static int write_row_group(conv *c, rgroup *g, cp_error *err) {
    if (g->nsub == 0) return CP_OK;
    int rc = write_magic(c, err);
    if (rc != CP_OK) return rc;
    cp_rowgroup_meta *grown = (cp_rowgroup_meta *)cp_grow_array(c->meta_groups, &c->meta_cap, c->nmeta + g->nsub,
                                                                sizeof(cp_rowgroup_meta));
    if (!grown) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    c->meta_groups = grown;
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
            if (b > a && host_write(c, g->out[j].data + a, b - a, err) != CP_OK) {
                free(rg.columns);
                return CP_INTERNAL;
            }
        }
        c->meta_groups[c->nmeta++] = rg;
        c->total_rows += rg.rows;
    }
    return CP_OK;
}

/* Writes the closed groups whose columns are all encoded, in order. */
static int write_groups(conv *c, int *progress, cp_error *err) {
    while (c->group_head < c->ngroups) {
        rgroup *g = c->groups[c->group_head];
        cp_pool_lock();
        int done = g->done;
        cp_pool_unlock();
        if (!done || LOAD_INT(&c->abort)) break; /* after a failed encode, the group is incomplete */
        int rc = write_row_group(c, g, err);
        c->closed_bytes -= g->bytes;
        free_group(c, g);
        c->groups[c->group_head++] = NULL;
        *progress = 1;
        if (rc != CP_OK) return rc;
    }
    return CP_OK;
}

/* Queues the tasks of the chunks found so far; while building, as many as the window allows. The open group is not
   counted, so a group of wide rows can always be completed. */
static int queue_chunks(conv *c, int *progress) {
    while (c->next_queue < c->nchunks) {
        chunk *k = c->chunks[c->next_queue];
        size_t len = chunk_len(k);
        if (c->building != BUILD_NONE) {
            size_t inflight = c->pending_bytes + c->closed_bytes;
            if (inflight > 0 && inflight + len > c->window_bytes) break;
            c->pending_bytes += len;
        }
        k->kind = c->building == BUILD_AFTER  ? TASK_BUILD
                  : c->building == BUILD_FEED ? (c->mode == MODE_EXACT ? TASK_EXACT : TASK_GUESS)
                                              : TASK_INFER;
        c->next_queue++;
        *progress = 1;
        if (cp_job_submit(c->job, KEY_CHUNK(k->index), chunk_task, (uint64_t)(uintptr_t)k) != 0) {
            cp_pool_lock();
            k->done = 1;
            c->chunks_done++;
            cp_pool_unlock();
            record_oom(c);
            return CP_INTERNAL;
        }
    }
    return CP_OK;
}

/* Drops what was built while the input arrived: the expected schema turned out wrong, or the conversion fails anyway.
   With `discard`, the host is told to drop what was written. */
static int stop_building(conv *c, int discard, cp_error *err) {
    STORE_INT(&c->drop_build, 1);
    cp_pool_lock();
    c->buried = 1;
    for (size_t i = c->group_head; i < c->ngroups; i++) {
        while (c->groups[i]->encode_left > 0) wait_some(c);
    }
    cp_pool_unlock();
    STORE_INT(&c->drop_build, 0);
    for (size_t i = c->group_head; i < c->ngroups; i++) {
        free_group(c, c->groups[i]);
        c->groups[i] = NULL;
    }
    c->group_head = c->ngroups;
    free_group(c, c->open);
    c->open = NULL;
    for (size_t i = 0; i < c->next_queue; i++) { /* tasks still running drop their own segments */
        chunk *k = c->chunks[i];
        cp_pool_lock();
        int own = k->done && k->built;
        k->built = 0;
        cp_pool_unlock();
        if (own) free_segment(&k->seg, c->ncols);
    }
    c->building = BUILD_NONE;
    c->pending_bytes = c->closed_bytes = 0;
    if (!discard) return CP_OK;
    if (c->written > 0 && c->host->write(c->host->context, NULL, 0) != 0) {
        cp_fail(err, CP_INTERNAL, "the host could not write the Parquet output");
        return CP_INTERNAL;
    }
    c->written = 0;
    c->magic_written = 0;
    for (size_t g = 0; g < c->nmeta; g++) free(c->meta_groups[g].columns);
    c->nmeta = 0;
    c->total_rows = 0;
    return CP_OK;
}

/* Invalid UTF-8 is the final error once every chunk before it is done: nothing can outrank it any more. */
static int utf8_certain(conv *c) {
    size_t u = LOAD_SIZE(&c->utf8_index);
    if (u == SIZE_MAX) return 0;
    while (c->done_prefix < c->next_queue && chunk_done(c->chunks[c->done_prefix], NULL)) c->done_prefix++;
    return c->done_prefix >= u;
}

enum { UNTIL_QUEUED = 0, UNTIL_DONE, UNTIL_WRITTEN };

/* Queues chunk tasks, places built chunks in row groups and writes them, until every chunk found so far is queued,
   every chunk is done, or (with the input complete) every row group is written. */
static int drive(conv *c, int until, cp_error *err) {
    for (;;) {
        int progress = 0, rc = CP_OK;
        cp_pool_lock();
        size_t outstanding = cp_job_outstanding_locked(c->job);
        cp_pool_unlock();
        poll_cancel(c);
        if (LOAD_INT(&c->abort)) return task_failure(c, err);
        if (c->building == BUILD_FEED) {
            if (LOAD_INT(&c->guess_dead)) rc = stop_building(c, 1, err);
            else if (LOAD_SIZE(&c->utf8_index) != SIZE_MAX || LOAD_SIZE(&c->data_index) != SIZE_MAX)
                rc = stop_building(c, 0, err); /* the conversion fails: only the earliest error matters now */
            if (rc != CP_OK) {
                STORE_INT(&c->abort, 1);
                return rc;
            }
        }
        if (queue_chunks(c, &progress) != CP_OK) return task_failure(c, err);
        if (c->building != BUILD_NONE) {
            if (assign_chunks(c, &progress) != 0) {
                record_oom(c);
                return task_failure(c, err);
            }
            rc = write_groups(c, &progress, err);
            if (rc != CP_OK) {
                STORE_INT(&c->abort, 1);
                return rc;
            }
        }
        if (utf8_certain(c)) return task_failure(c, err);
        if (c->next_queue == c->nchunks) {
            if (until == UNTIL_QUEUED) return CP_OK;
            if (until == UNTIL_DONE) {
                cp_pool_lock();
                int all = c->chunks_done == c->nchunks;
                cp_pool_unlock();
                if (all) return CP_OK;
            }
            if (until == UNTIL_WRITTEN && c->next_assign == c->nchunks && !c->open && c->group_head == c->ngroups)
                return CP_OK;
        }
        if (!progress) {
            cp_pool_lock();
            size_t now = cp_job_outstanding_locked(c->job);
            if (now == outstanding && now > 0) wait_some(c); /* no task finished since the checks above */
            cp_pool_unlock();
            if (now == 0 && outstanding == 0) { /* nothing running and nothing to do: never expected */
                cp_error e;
                cp_fail(&e, CP_INTERNAL, "internal error: the conversion stalled");
                record_internal(c, &e);
                return task_failure(c, err);
            }
        }
    }
}

/* ---- header ---- */
static int setup_columns(conv *c, cp_error *err) {
    c->output_of = (int *)cp_alloc_array(c->width ? c->width : 1, sizeof(int));
    if (!c->output_of) goto oom;
    for (size_t k = 0; k < c->width; k++) c->output_of[k] = -1;
    if (c->mode == MODE_EXPECTED) { /* a guess is usable only if it names the whole header, in order */
        int fits = c->nspecs == c->width;
        for (size_t k = 0; fits && k < c->width; k++) fits = strcmp(c->specs[k].name, c->header[k]) == 0;
        if (!fits) c->mode = MODE_INFER;
    }
    c->ncols = c->mode == MODE_EXACT ? c->nspecs : c->width;
    c->types = (cp_type *)cp_alloc_array(c->ncols ? c->ncols : 1, sizeof(cp_type));
    c->names = (char **)cp_alloc_array(c->ncols ? c->ncols : 1, sizeof(char *));
    c->input_of = (size_t *)cp_alloc_array(c->ncols ? c->ncols : 1, sizeof(size_t));
    if (!c->types || !c->names || !c->input_of) goto oom;
    if (c->mode == MODE_EXACT) {
        for (size_t k = 0; k < c->ncols; k++) {
            const cp_column_spec *s = &c->specs[k];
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
    } else {
        for (size_t k = 0; k < c->width; k++) {
            int expected = c->mode == MODE_EXPECTED;
            c->names[k] = c->header[k];
            c->input_of[k] = k;
            c->output_of[k] = (int)k;
            c->types[k].kind = expected ? c->specs[k].kind : CP_VARCHAR;
            c->types[k].precision = expected && c->specs[k].kind == CP_DECIMAL ? c->specs[k].precision : 0;
            c->types[k].scale = expected && c->specs[k].kind == CP_DECIMAL ? c->specs[k].scale : 0;
        }
    }
    size_t states, line = 64 / sizeof(cp_infer);
    c->infer_stride = (c->width + line - 1) / line * line;
    if (!c->infer_stride || !cp_mul_size((size_t)c->workers, c->infer_stride, &states)) goto oom;
    c->worker_infer = (cp_infer *)cp_alloc_array(states, sizeof(cp_infer));
    c->encoders = (cp_encoder *)calloc((size_t)c->workers, sizeof(cp_encoder));
    if (!c->worker_infer || !c->encoders) goto oom;
    for (size_t k = 0; k < states; k++) cp_infer_init(&c->worker_infer[k]);
    c->building = c->mode == MODE_INFER ? BUILD_NONE : BUILD_FEED;
    return CP_OK;
oom:
    CP_OOM(err);
    return CP_INTERNAL;
}

static int is_space(uint8_t ch) { return ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' || ch == 0x0C; }

/* Reads the header once its record is complete; until then returns CP_OK with header_done unset. The scans resume
   where the previous call stopped. */
static int read_header(conv *c, cp_error *err) {
    const uint8_t *d = c->data;
    size_t len = c->avail;
    if (!c->final && len < 3) return CP_OK;
    if (len >= 2 && ((d[0] == 0xFF && d[1] == 0xFE) || (d[0] == 0xFE && d[1] == 0xFF))) {
        cp_fail(err, CP_INVALID_INPUT, "the CSV is UTF-16 (\"Unicode Text\"); save it as CSV UTF-8");
        return CP_INVALID_INPUT;
    }
    c->skip = len >= 3 && d[0] == 0xEF && d[1] == 0xBB && d[2] == 0xBF ? 3 : 0;
    const uint8_t *t = d + c->skip;
    size_t n = len - c->skip;
    while (!c->nonblank && c->blank_scan < n) {
        if (is_space(t[c->blank_scan])) c->blank_scan++;
        else c->nonblank = 1;
    }
    if (!c->nonblank) {
        if (!c->final) return CP_OK;
        cp_fail(err, CP_INVALID_INPUT, "the upload is empty");
        return CP_INVALID_INPUT;
    }
    /* The record starts after any blank lines (next_record skips them) and ends at the first line feed outside quotes:
       every quote of a well-formed record opens, closes or escapes, so parity tells. A malformed record fails within
       those bytes, exactly as it would in the whole input. */
    size_t i = c->head_scan;
    while (!c->head_started && i < n) {
        if (t[i] == '\n') i++;
        else if (t[i] == '\r' && i + 1 < n && t[i + 1] == '\n') i += 2;
        else if (t[i] == '\r' && i + 1 == n && !c->final) break; /* a CR LF may be arriving */
        else c->head_started = 1;
    }
    if (c->head_started) {
        int odd = c->head_odd;
        for (; i < n; i++) {
            if (t[i] == '"') {
                odd = !odd;
            } else if (t[i] == '\n' && !odd) {
                c->head_end = i + 1;
                break;
            }
        }
        c->head_odd = odd;
    }
    c->head_scan = i;
    if (c->head_end == SIZE_MAX && !c->final) return CP_OK;
    size_t end = c->head_end == SIZE_MAX ? n : c->head_end;

    parser ps = {t, end, 0, c->delim, c->cls, NULL, 0, 0, 0, 0};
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
        cp_fail(err, CP_INVALID_INPUT, "CSV syntax error on line %zu (byte %zu): %s", line_of(t, n, at), at, why);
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
        for (size_t j = 0; j < vn && empty; j++) empty = is_space(v[j]);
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
    c->body_start = c->skip + ps.pos;
    c->body_line = line_of(t, n, ps.pos);
    c->cut_line = c->body_line;
    status = setup_columns(c, err);
    if (status != CP_OK) return status;
    c->header_done = 1;
    return CP_OK;
}

/* ---- chunking ---- */
static void count_task(cp_job *job, void *ctx, uint64_t arg, int worker) {
    (void)job;
    (void)worker;
    conv *c = (conv *)ctx;
    size_t b = (size_t)arg, start = b * c->block, body_len = c->avail - c->body_start;
    size_t n = body_len - start < c->block ? body_len - start : c->block, q, l;
    count_marks(c->data + c->body_start + start, n, &q, &l);
    cp_pool_lock();
    c->cum_quotes[b + 1] = q; /* this block's counts; the driver sums them once all are in */
    c->cum_lines[b + 1] = l;
    c->count_left--;
    cp_pool_unlock();
}

/* Counts the quotes and line feeds of the blocks whose bytes have all arrived (every block once the input is
   complete), in parallel when there are many. */
static int count_blocks(conv *c) {
    size_t body_len = c->avail - c->body_start, B = c->block;
    size_t ready = c->final ? (body_len + B - 1) / B : body_len / B, first = c->counted;
    if (ready <= first) return CP_OK;
    if (ready + 1 > c->blocks_cap) {
        size_t cap = c->blocks_cap;
        size_t *q = (size_t *)cp_grow_array(c->cum_quotes, &cap, ready + 1, sizeof(size_t));
        if (!q) return CP_INTERNAL;
        c->cum_quotes = q;
        cap = c->blocks_cap;
        size_t *l = (size_t *)cp_grow_array(c->cum_lines, &cap, ready + 1, sizeof(size_t));
        if (!l) return CP_INTERNAL;
        c->cum_lines = l;
        c->blocks_cap = cap;
    }
    if (ready - first >= 16 && cp_job_workers(c->job) > 1) {
        cp_pool_lock();
        c->count_left = ready - first;
        cp_pool_unlock();
        for (size_t b = first; b < ready; b++) {
            if (cp_job_submit(c->job, KEY_COUNT, count_task, b) != 0) {
                for (size_t r = b; r < ready; r++) count_task(c->job, c, r, 0); /* the rest, here */
                break;
            }
        }
        cp_pool_lock();
        while (c->count_left > 0) wait_some(c);
        cp_pool_unlock();
    } else {
        for (size_t b = first; b < ready; b++) {
            size_t start = b * B, n = body_len - start < B ? body_len - start : B;
            count_marks(c->data + c->body_start + start, n, &c->cum_quotes[b + 1], &c->cum_lines[b + 1]);
        }
    }
    if (first == 0) c->cum_quotes[0] = c->cum_lines[0] = 0;
    for (size_t b = first; b < ready; b++) {
        c->cum_quotes[b + 1] += c->cum_quotes[b];
        c->cum_lines[b + 1] += c->cum_lines[b];
    }
    c->counted = ready;
    return CP_OK;
}

static int add_chunk(conv *c, size_t start, size_t end, size_t line) {
    if (c->nchunks == c->chunks_cap) {
        chunk **grown = (chunk **)cp_grow_array(c->chunks, &c->chunks_cap, c->nchunks + 1, sizeof(chunk *));
        if (!grown) return -1;
        c->chunks = grown;
    }
    chunk *k = (chunk *)calloc(1, sizeof(chunk));
    if (!k) return -1;
    k->index = c->nchunks;
    k->start = start;
    k->end = end;
    k->ptr = c->data + c->body_start + start;
    k->line = line;
    c->chunks[c->nchunks++] = k;
    return 0;
}

/* Cuts chunks as far as the bytes so far allow. Block b > 0 contributes the first line feed at or after b * block
   preceded by an even number of quotes, unless an earlier chunk already reaches past b * block. The cuts depend only
   on the bytes, never on how they arrived. */
static int cut_chunks(conv *c) {
    size_t body_len = c->avail - c->body_start, B = c->block;
    const uint8_t *body = c->data + c->body_start;
    while (!c->cut_done) {
        size_t b = c->next_block, pos = b * B;
        if (b > c->counted || pos >= body_len) break; /* the counts before b are needed; or there is no such block */
        if (pos < c->cut) {
            c->next_block++;
            continue;
        }
        if (!c->seeking) {
            c->seeking = 1;
            c->seek_at = pos;
            c->seek_odd = (int)(c->cum_quotes[b] & 1);
            c->seek_lines = c->cum_lines[b];
        }
        size_t i = c->seek_at, lines = c->seek_lines, boundary = SIZE_MAX;
        int odd = c->seek_odd;
        for (; i < body_len; i++) {
            uint8_t ch = body[i];
            if (ch == '"') {
                odd = !odd;
            } else if (ch == '\n') {
                lines++;
                if (!odd) {
                    boundary = i + 1;
                    break;
                }
            }
        }
        if (boundary == SIZE_MAX) { /* the record goes on past the bytes so far */
            c->seek_at = body_len;
            c->seek_odd = odd;
            c->seek_lines = lines;
            break;
        }
        if (add_chunk(c, c->cut, boundary, c->cut_line) != 0) return CP_INTERNAL;
        c->cut = boundary;
        c->cut_line = c->body_line + lines;
        c->next_block = b + 1;
        c->seeking = 0;
    }
    if (c->final && !c->cut_done) {
        if (c->cut < body_len || c->nchunks == 0) { /* the rest; a body without records gets one empty chunk */
            if (add_chunk(c, c->cut, body_len, c->cut_line) != 0) return CP_INTERNAL;
            c->cut = body_len;
        }
        c->cut_done = 1;
    }
    return CP_OK;
}

/* ---- sessions ---- */
#ifdef CP_TESTING
size_t cp_testing_chunk_target;  /* tests force tiny chunks to exercise chunk boundaries */
size_t cp_testing_window_bytes;  /* and tiny windows to exercise back-pressure */
#endif

/* A power of two from 64 KiB to 1 MiB: at least eight chunks per worker when the input is small. */
static size_t block_size(int workers, uint64_t hint) {
#ifdef CP_TESTING
    if (cp_testing_chunk_target) return cp_testing_chunk_target;
#endif
    if (hint == 0) return BLOCK;
    uint64_t per = hint / ((uint64_t)workers * 8 + 1);
    size_t b = 64u << 10;
    while (b < per && b < BLOCK) b <<= 1;
    return b;
}

static void columns_json(const conv *c, cp_buf *b) {
    cp_buf_byte(b, '[');
    for (size_t k = 0; k < c->ncols; k++) {
        char type[48];
        cp_type_name(c->types[k], type, sizeof type);
        if (k) cp_buf_byte(b, ',');
        cp_buf_put(b, "{\"name\":", 8);
        json_string(b, c->names[k]);
        cp_buf_put(b, ",\"type\":\"", 9);
        cp_buf_put(b, type, strlen(type));
        cp_buf_put(b, "\"}", 2);
    }
    cp_buf_byte(b, ']');
}

static int write_footer(conv *c, cp_error *err) {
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
    int frc = cp_write_footer(&footer, (const char *const *)c->names, schema_cols, c->ncols, c->meta_groups, c->nmeta,
                              c->total_rows);
    free(schema_cols);
    int rc = frc != 0 ? CP_INTERNAL : host_write(c, footer.data, footer.len, err);
    if (frc != 0) CP_OOM(err);
    cp_buf_free(&footer);
    return rc;
}

/* Everything after the last byte arrived: waits for every chunk, settles the types, writes the rest. */
static int complete(conv *c, cp_error *err, cp_buf *summary) {
    int rc = drive(c, UNTIL_DONE, err);
    if (rc == CP_OK) rc = task_failure(c, err);
    if (rc != CP_OK) return rc;

    /* What was built while the input arrived is kept with an exact schema, or with an expected one that inference
       over every value confirms; otherwise the chunks are parsed again with the inferred types. */
    int keep = c->building == BUILD_FEED;
    if (c->mode != MODE_EXACT) {
        cp_type *inferred = (cp_type *)cp_alloc_array(c->width ? c->width : 1, sizeof(cp_type));
        if (!inferred) {
            CP_OOM(err);
            return CP_INTERNAL;
        }
        for (size_t k = 0; k < c->width; k++) {
            cp_infer merged = c->worker_infer[k];
            for (int w = 1; w < c->workers; w++)
                cp_infer_merge(&merged, &c->worker_infer[(size_t)w * c->infer_stride + k]);
            inferred[k] = cp_infer_finish(&merged);
            if (inferred[k].kind != c->types[k].kind || inferred[k].precision != c->types[k].precision ||
                inferred[k].scale != c->types[k].scale)
                keep = 0;
        }
        if (!keep && c->building == BUILD_FEED) rc = stop_building(c, 1, err);
        if (!keep) memcpy(c->types, inferred, c->width * sizeof(cp_type));
        free(inferred);
        if (rc != CP_OK) return rc;
    }
    int64_t rows = 0;
    for (size_t i = 0; i < c->nchunks; i++) rows += (int64_t)c->chunks[i]->rows;
    cp_buf columns = {0};
    columns_json(c, &columns);
    cp_buf_byte(&columns, 0);
    if (columns.failed) {
        cp_buf_free(&columns);
        CP_OOM(err);
        return CP_INTERNAL;
    }
    if (c->host->begin && c->host->begin(c->host->context, (const char *)columns.data, rows) != 0) {
        cp_buf_free(&columns);
        cp_fail(err, CP_INTERNAL, "the host stopped the conversion");
        return CP_INTERNAL;
    }
    if (!keep) {
        c->building = BUILD_AFTER;
        c->next_queue = c->next_assign = c->done_prefix = 0;
        c->pending_bytes = c->closed_bytes = 0;
        cp_pool_lock();
        c->chunks_done = 0;
        for (size_t i = 0; i < c->nchunks; i++) c->chunks[i]->done = c->chunks[i]->built = 0;
        cp_pool_unlock();
    }
    rc = drive(c, UNTIL_WRITTEN, err);
    if (rc == CP_OK) rc = task_failure(c, err);
    if (rc == CP_OK) {
        if (cp_poll_cancel(&c->cancel)) {
            cp_fail(err, CP_CANCELLED, "conversion cancelled");
            rc = CP_CANCELLED;
        }
    }
    if (rc == CP_OK) rc = write_magic(c, err);
    if (rc == CP_OK) rc = write_footer(c, err);
    if (rc == CP_OK) {
        char number[96];
        snprintf(number, sizeof number, "{\"rows\":%lld,\"rowGroups\":%zu,\"columns\":", (long long)c->total_rows,
                 c->nmeta);
        cp_buf_put(summary, number, strlen(number));
        cp_buf_put(summary, columns.data, columns.len - 1);
        cp_buf_byte(summary, '}');
        if (summary->failed) {
            CP_OOM(err);
            rc = CP_INTERNAL;
        }
    }
    cp_buf_free(&columns);
    return rc;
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
    if (o->threads < 0 || o->max_row_group_rows < 0 || o->schema_count < 0 || (o->schema_count > 0 && !o->schema) ||
        (o->schema_mode != CP_SCHEMA_EXACT && o->schema_mode != CP_SCHEMA_EXPECTED) || o->expected_length < 0) {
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

static int open_session(const cp_options *o, uint64_t hint, conv **out, cp_error *err) {
    *out = NULL;
    if (validate_options(o, err)) return CP_BAD_OPTIONS;
    conv *c = (conv *)calloc(1, sizeof(conv));
    if (!c) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    c->delim = (uint8_t)o->delimiter;
    c->cls[c->delim] = 1;
    c->cls['\n'] = 1;
    c->cls['"'] = 1;
    c->level = o->zstd_level;
    c->max_rows = o->max_row_group_rows > 0 ? o->max_row_group_rows : CP_DEFAULT_ROW_GROUP_ROWS;
    c->mode = o->schema_count == 0 ? MODE_INFER : o->schema_mode == CP_SCHEMA_EXPECTED ? MODE_EXPECTED : MODE_EXACT;
    c->head_end = SIZE_MAX;
    c->next_block = 1;
    STORE_SIZE(&c->utf8_index, (size_t)SIZE_MAX);
    STORE_SIZE(&c->data_index, (size_t)SIZE_MAX);
    c->last_poll = cp_now_ms();
    if (o->schema_count > 0) { /* the caller's schema need not outlive this call */
        size_t n = (size_t)o->schema_count, text = 0;
        for (size_t k = 0; k < n; k++) text += strlen(o->schema[k].name) + 1;
        c->specs = (cp_column_spec *)cp_alloc_array(n, sizeof(cp_column_spec));
        c->spec_text = (char *)malloc(text);
        if (!c->specs || !c->spec_text) {
            free(c->specs);
            free(c->spec_text);
            free(c);
            CP_OOM(err);
            return CP_INTERNAL;
        }
        char *p = c->spec_text;
        for (size_t k = 0; k < n; k++) {
            size_t len = strlen(o->schema[k].name) + 1;
            memcpy(p, o->schema[k].name, len);
            c->specs[k] = o->schema[k];
            c->specs[k].name = p;
            p += len;
        }
        c->nspecs = n;
    }
    c->job = cp_job_create(c, o->threads);
    if (!c->job) {
        free(c->specs);
        free(c->spec_text);
        free(c);
        CP_OOM(err);
        return CP_INTERNAL;
    }
    c->workers = cp_pool_workers() > 0 ? cp_pool_workers() : 1;
    int workers = cp_job_workers(c->job);
    c->block = block_size(workers, o->expected_length > 0 ? (uint64_t)o->expected_length : hint);
    /* enough input in flight that a slow column encode never idles the other workers, little enough to bound memory */
    size_t groups = 4 + (size_t)workers / 4;
    c->window_bytes = (groups < 16 ? groups : 16) * ((size_t)16 << 20);
#ifdef CP_TESTING
    if (cp_testing_window_bytes) c->window_bytes = cp_testing_window_bytes;
#endif
    *out = c;
    return CP_OK;
}

static void free_session(conv *c) {
    STORE_INT(&c->abort, 1);
    cp_job_destroy(c->job); /* first: no task may still be using anything */
    if (c->groups) {
        for (size_t g = c->group_head; g < c->ngroups; g++) free_group(c, c->groups[g]);
    }
    free(c->groups);
    free_group(c, c->open);
    for (size_t i = 0; i < c->nchunks; i++) {
        free_segment(&c->chunks[i]->seg, c->ncols);
        free(c->chunks[i]);
    }
    free(c->chunks);
    if (c->header) {
        for (size_t k = 0; k < c->width; k++) free(c->header[k]);
    }
    free(c->header);
    free(c->output_of);
    free(c->input_of);
    free(c->types);
    free(c->names);
    free(c->specs);
    free(c->spec_text);
    free(c->cum_quotes);
    free(c->cum_lines);
    free(c->worker_infer);
    if (c->encoders) {
        for (int k = 0; k < c->workers; k++) cp_encoder_free(&c->encoders[k]);
    }
    free(c->encoders);
    for (size_t g = 0; g < c->nmeta; g++) free(c->meta_groups[g].columns);
    free(c->meta_groups);
    free(c);
}

/* Checks a call's input and host, and makes them current. */
static int take_input(conv *c, const uint8_t *data, uint64_t length, const cp_host *host, cp_error *err) {
    if (host == NULL || host->struct_size < (int32_t)sizeof(cp_host) || host->write == NULL) {
        cp_fail(err, CP_BAD_OPTIONS, "missing or incompatible host callbacks");
        return CP_BAD_OPTIONS;
    }
    if (length > (uint64_t)SIZE_MAX) {
        cp_fail(err, CP_INVALID_INPUT, "the upload is too large for this process");
        return CP_INVALID_INPUT;
    }
    if ((length > 0 && data == NULL) || (size_t)length < c->avail) {
        cp_fail(err, CP_BAD_OPTIONS, "the input must keep every byte passed before");
        return CP_BAD_OPTIONS;
    }
    c->data = data;
    c->avail = (size_t)length;
    c->host = host;
    c->cancel.fn = host->is_cancelled;
    c->cancel.context = host->context;
    return CP_OK;
}

/* Does what the bytes so far allow: the header, then counting and cutting chunks. */
static int take_bytes(conv *c, cp_error *err) {
    if (!c->header_done) {
        int rc = read_header(c, err);
        if (rc != CP_OK || !c->header_done) return rc;
    }
    if (count_blocks(c) != CP_OK || cut_chunks(c) != CP_OK) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    return CP_OK;
}

/* Records a failure: the session stays failed, and its tasks stop. */
static int fail_session(conv *c, int status, cp_error *err, char *message, size_t cap) {
    if (err->code == CP_OK) cp_fail(err, status, "conversion failed");
    c->status = status;
    c->failure = *err;
    STORE_INT(&c->abort, 1);
    set_message(message, cap, err->msg, strlen(err->msg));
    return status;
}

/* A call on a session that cannot take it: NULL, failed, or finished. */
static int unusable(conv *c, char *message, size_t cap) {
    const char *text = c == NULL     ? "missing session"
                       : c->status   ? c->failure.msg
                                     : "the session is finished";
    set_message(message, cap, text, strlen(text));
    return c == NULL ? CP_BAD_OPTIONS : c->status ? c->status : CP_BAD_OPTIONS;
}

CP_EXPORT int32_t CP_CALL cp_abi_version(void) { return CP_ABI_VERSION; }

CP_EXPORT int32_t CP_CALL cp_configure(int32_t threads) { return cp_pool_configure(threads > 0 ? threads : 0); }

CP_EXPORT int32_t CP_CALL cp_session_open(const cp_options *options, cp_session **session, char *message,
                                          size_t message_capacity) {
    cp_error err;
    err.code = CP_OK;
    err.msg[0] = 0;
    if (session == NULL) {
        set_message(message, message_capacity, "missing session", 15);
        return CP_BAD_OPTIONS;
    }
    int rc = open_session(options, 0, session, &err);
    if (rc != CP_OK) set_message(message, message_capacity, err.msg, strlen(err.msg));
    else set_message(message, message_capacity, "", 0);
    return rc;
}

CP_EXPORT int32_t CP_CALL cp_session_feed(cp_session *c, const uint8_t *data, uint64_t length, const cp_host *host,
                                          char *message, size_t message_capacity) {
    if (c == NULL || c->status != CP_OK || c->finished) return unusable(c, message, message_capacity);
    cp_error err;
    err.code = CP_OK;
    err.msg[0] = 0;
    int rc = take_input(c, data, length, host, &err);
    if (rc == CP_OK) rc = take_bytes(c, &err);
    if (rc == CP_OK && c->header_done) rc = drive(c, UNTIL_QUEUED, &err);
    if (rc != CP_OK) return fail_session(c, rc, &err, message, message_capacity);
    set_message(message, message_capacity, "", 0);
    return CP_OK;
}

CP_EXPORT int32_t CP_CALL cp_session_finish(cp_session *c, const uint8_t *data, uint64_t length, const cp_host *host,
                                            char *message, size_t message_capacity) {
    if (c == NULL || c->status != CP_OK || c->finished) return unusable(c, message, message_capacity);
    cp_error err;
    err.code = CP_OK;
    err.msg[0] = 0;
    cp_buf summary = {0};
    c->final = 1;
    int rc = take_input(c, data, length, host, &err);
    if (rc == CP_OK) rc = take_bytes(c, &err);
    if (rc == CP_OK) rc = complete(c, &err, &summary);
    c->finished = 1;
    if (rc != CP_OK) {
        cp_buf_free(&summary);
        return fail_session(c, rc, &err, message, message_capacity);
    }
    if (summary.len < message_capacity) {
        set_message(message, message_capacity, (const char *)summary.data, summary.len);
    } else { /* thousands of columns: leave "columns" out rather than truncate the JSON */
        char compact[96];
        int n = snprintf(compact, sizeof compact, "{\"rows\":%lld,\"rowGroups\":%zu}", (long long)c->total_rows,
                         c->nmeta);
        set_message(message, message_capacity, compact, n > 0 ? (size_t)n : 0);
    }
    cp_buf_free(&summary);
    return CP_OK;
}

CP_EXPORT void CP_CALL cp_session_close(cp_session *c) {
    if (c) free_session(c);
}

CP_EXPORT int32_t CP_CALL cp_convert_csv(const uint8_t *data, uint64_t length, const cp_options *options,
                                         const cp_host *host, char *message, size_t message_capacity) {
    cp_error err;
    err.code = CP_OK;
    err.msg[0] = 0;
    conv *c = NULL;
    int rc = open_session(options, length, &c, &err);
    if (rc != CP_OK) {
        set_message(message, message_capacity, err.msg, strlen(err.msg));
        return rc;
    }
    rc = cp_session_finish(c, data, length, host, message, message_capacity);
    free_session(c);
    return rc;
}
