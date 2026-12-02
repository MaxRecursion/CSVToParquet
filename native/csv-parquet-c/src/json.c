/*
 * JSON records (a top-level array of objects, or objects separated by whitespace such as NDJSON) to Parquet: the C port
 * of the Rust engine's json.rs (native/finance-parquet), with the same types, values and error messages.
 *
 * A strict parser (RFC 8259: no trailing commas, comments, NaN or unescaped control characters) reads values without
 * building a document tree and keeps every number's original text, so decimals convert exactly. Types follow the
 * shared inference rules (scalar.c), and:
 *
 *  - JSON strings never become numbers or booleans, only ISO dates and timestamps.
 *  - A key holding different kinds of values (a number in one record, a string in another) becomes VARCHAR with every
 *    value's JSON text (strings decoded).
 *  - Objects become STRUCTs and arrays LISTs: Parquet groups whose leaf columns carry repetition and definition levels.
 *  - Duplicate keys in one object, and keys that differ only in case, are errors rather than a silently dropped value.
 *
 * The input is cut into chunks at top-level record ends with the Rust engine's rule, found by a parallel structural
 * scan; inference parses every chunk on the pool and merges the shapes in order; the build parses every chunk again and
 * shreds it into leaf columns, which are encoded column by column and written in order. A chunk's records make its row
 * groups. The error reported is always the one a serial parse meets first, whatever the chunking.
 */
#include "typed.h"

#if defined(__SSE2__) || defined(_M_X64)
#include <emmintrin.h>
#define JS_SSE2 1
#endif

#if defined(__GNUC__) || defined(__clang__)
#define LOAD_SIZE(p) __atomic_load_n((p), __ATOMIC_ACQUIRE)
#define LOAD_INT(p) __atomic_load_n((p), __ATOMIC_ACQUIRE)
#define STORE_INT(p, v) __atomic_store_n((p), (v), __ATOMIC_RELEASE)
static inline unsigned ctz64(uint64_t x) { return (unsigned)__builtin_ctzll(x); }
static inline unsigned popcount64(uint64_t x) { return (unsigned)__builtin_popcountll(x); }
#else
#define LOAD_SIZE(p) (*(volatile size_t *)(p))
#define LOAD_INT(p) (*(volatile int *)(p))
#define STORE_INT(p, v) (*(volatile int *)(p) = (v))
static inline unsigned ctz64(uint64_t x) {
    unsigned n = 0;
    while (!(x & 1)) {
        x >>= 1;
        n++;
    }
    return n;
}
static inline unsigned popcount64(uint64_t x) {
    unsigned n = 0;
    for (; x; x &= x - 1) n++;
    return n;
}
#endif

#define MAX_DEPTH 512
#define MAX_LEVEL 255 /* levels are bytes; DuckDB reads them as bytes too */
enum { K_OBJECT = 1, K_ARRAY = 2, K_SCALAR = 4 };

#ifdef CP_TESTING
size_t cp_testing_json_target; /* non-zero: chunk size in bytes, for tests only */
size_t cp_testing_json_block;  /* non-zero: structural scan block in bytes (a multiple of 64), for tests only */
#endif

/* ---------------------------------------------------------------------------------------------------------------
 * Errors: a JSON error has an offset (reported as a line and byte) and a message of any length.
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct jerr {
    int code; /* CP_OK; CP_INVALID_INPUT: a JSON error at `offset`; CP_INTERNAL: out of memory */
    size_t offset;
    cp_buf msg;
} jerr;

static int jerr_text(jerr *e, size_t offset, const char *text) {
    e->code = CP_INVALID_INPUT;
    e->offset = offset;
    e->msg.len = 0;
    cp_buf_put(&e->msg, text, strlen(text));
    return -1;
}

static int jerr_oom(jerr *e) {
    e->code = CP_INTERNAL;
    e->msg.len = 0;
    return -1;
}

/* The Rust engine's "field {name:?}: " before an error inside a known key's value. */
static void jerr_field(jerr *e, const uint8_t *name, size_t len) {
    if (e->code != CP_INVALID_INPUT) return;
    cp_buf m = {0};
    cp_buf_put(&m, "field ", 6);
    cp_debug_str(&m, name, len);
    cp_buf_put(&m, ": ", 2);
    cp_buf_put(&m, e->msg.data, e->msg.len);
    if (m.failed) {
        cp_buf_free(&m);
        jerr_oom(e);
        return;
    }
    cp_buf_free(&e->msg);
    e->msg = m;
}

/* ---------------------------------------------------------------------------------------------------------------
 * The reader: the Rust engine's Reader, byte for byte in what it accepts and where it reports errors. It never looks
 * at or past `end`, the end of its chunk.
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct reader {
    const uint8_t *data;
    size_t pos, end;
    cp_buf scratch; /* strings with escapes, decoded */
    jerr *err;
} reader;

static int fail(reader *r, size_t at, const char *text) { return jerr_text(r->err, at, text); }

static inline int is_ws(uint8_t b) { return b == ' ' || b == '\n' || b == '\r' || b == '\t'; }

static inline void skip_ws(reader *r) {
    const uint8_t *d = r->data;
    size_t i = r->pos, end = r->end;
    while (i < end && is_ws(d[i])) i++;
    r->pos = i;
}

/* The next byte after whitespace, or -1 at the end. */
static inline int peek(reader *r) {
    skip_ws(r);
    return r->pos < r->end ? r->data[r->pos] : -1;
}

static int literal(reader *r, const char *word, size_t n) {
    if (r->end - r->pos >= n && memcmp(r->data + r->pos, word, n) == 0) {
        r->pos += n;
        return 0;
    }
    return fail(r, r->pos, "invalid literal (expected true, false or null)");
}

static inline int number_char(uint8_t b) {
    return (b >= '0' && b <= '9') || b == '-' || b == '+' || b == '.' || b == 'e' || b == 'E';
}

static inline int is_digit(uint8_t b) { return b >= '0' && b <= '9'; }

/* A number token: every byte that can be part of one, and whether they match the JSON grammar
   -? (0 | [1-9][0-9]*) (. [0-9]+)? ([eE] [+-]? [0-9]+)? as a whole. The grammar never backtracks, so a token is
   valid exactly when the greedy match ends where the token does. */
static int number(reader *r) {
    const uint8_t *d = r->data;
    size_t start = r->pos, i = start, end = r->end;
    int good = 1;
    if (i < end && d[i] == '-') i++;
    if (i < end && d[i] == '0') {
        i++;
    } else if (i < end && d[i] >= '1' && d[i] <= '9') {
        while (i < end && is_digit(d[i])) i++;
    } else {
        good = 0;
    }
    if (good && i < end && d[i] == '.') {
        size_t f = ++i;
        while (i < end && is_digit(d[i])) i++;
        good = i > f;
    }
    if (good && i < end && (d[i] == 'e' || d[i] == 'E')) {
        i++;
        if (i < end && (d[i] == '+' || d[i] == '-')) i++;
        size_t e = i;
        while (i < end && is_digit(d[i])) i++;
        good = i > e;
    }
    if (good && (i == end || !number_char(d[i]))) {
        r->pos = i;
        return 0;
    }
    i = start;
    while (i < end && number_char(d[i])) i++;
    r->pos = i;
    jerr *e = r->err;
    e->code = CP_INVALID_INPUT;
    e->offset = start;
    e->msg.len = 0;
    cp_buf_put(&e->msg, "invalid JSON number ", 20);
    cp_preview(&e->msg, d + start, i - start);
    return -1;
}

/* The first byte in d[i, end) that ends a plain run of string text: a quote, a backslash or a control character. */
static size_t scan_string(const uint8_t *d, size_t i, size_t end) {
#if defined(JS_SSE2)
    const __m128i quote = _mm_set1_epi8('"'), backslash = _mm_set1_epi8('\\'), control = _mm_set1_epi8(0x1F);
    while (end - i >= 16) {
        __m128i v = _mm_loadu_si128((const __m128i *)(const void *)(d + i));
        __m128i m = _mm_or_si128(_mm_or_si128(_mm_cmpeq_epi8(v, quote), _mm_cmpeq_epi8(v, backslash)),
                                 _mm_cmpeq_epi8(_mm_min_epu8(v, control), v));
        unsigned bits = (unsigned)_mm_movemask_epi8(m);
        if (bits) return i + ctz64(bits);
        i += 16;
    }
#else
    const uint64_t ones = 0x0101010101010101ull, high = 0x8080808080808080ull;
    while (end - i >= 8) {
        uint64_t w, q, b;
        memcpy(&w, d + i, 8);
        q = w ^ (ones * '"');
        b = w ^ (ones * '\\');
        /* the lowest flagged byte is always a real match */
        uint64_t t = (((q - ones) & ~q) | ((b - ones) & ~b) | ((w - ones * 0x20) & ~w)) & high;
        if (t) return i + (ctz64(t) >> 3);
        i += 8;
    }
#endif
    while (i < end && d[i] >= 0x20 && d[i] != '"' && d[i] != '\\') i++;
    return i;
}

static size_t find_quote_or_backslash(const uint8_t *d, size_t i, size_t end) {
    while (i < end && d[i] != '"' && d[i] != '\\') i++;
    return i;
}

static int has_control(const uint8_t *p, size_t n) {
    for (size_t k = 0; k < n; k++)
        if (p[k] < 0x20) return 1;
    return 0;
}

static int hex4(reader *r, size_t at, uint32_t *out) {
    if (at > r->end || r->end - at < 4) return fail(r, at, "bad \\u escape");
    uint32_t v = 0;
    for (int k = 0; k < 4; k++) {
        uint8_t c = r->data[at + (size_t)k];
        unsigned digit;
        if (c >= '0' && c <= '9') digit = (unsigned)(c - '0');
        else if (c >= 'a' && c <= 'f') digit = (unsigned)(c - 'a' + 10);
        else if (c >= 'A' && c <= 'F') digit = (unsigned)(c - 'A' + 10);
        else return fail(r, at, "bad \\u escape");
        v = v << 4 | digit;
    }
    *out = v;
    return 0;
}

static void put_utf8(cp_buf *b, uint32_t c) {
    uint8_t t[4];
    size_t n;
    if (c < 0x80) {
        t[0] = (uint8_t)c;
        n = 1;
    } else if (c < 0x800) {
        t[0] = (uint8_t)(0xC0 | (c >> 6));
        t[1] = (uint8_t)(0x80 | (c & 0x3F));
        n = 2;
    } else if (c < 0x10000) {
        t[0] = (uint8_t)(0xE0 | (c >> 12));
        t[1] = (uint8_t)(0x80 | ((c >> 6) & 0x3F));
        t[2] = (uint8_t)(0x80 | (c & 0x3F));
        n = 3;
    } else {
        t[0] = (uint8_t)(0xF0 | (c >> 18));
        t[1] = (uint8_t)(0x80 | ((c >> 12) & 0x3F));
        t[2] = (uint8_t)(0x80 | ((c >> 6) & 0x3F));
        t[3] = (uint8_t)(0x80 | (c & 0x3F));
        n = 4;
    }
    cp_buf_put(b, t, n);
}

/* Reads the string whose opening quote is at pos (the input is valid UTF-8). Its text is *out[0, *len): in the input,
   or in the scratch buffer when it has escapes (*decoded). */
static int read_string(reader *r, const uint8_t **out, size_t *len, int *decoded) {
    const uint8_t *d = r->data;
    size_t end = r->end, open = r->pos, start = open + 1;
    size_t i = scan_string(d, start, end);
    if (i < end && d[i] == '"') {
        r->pos = i + 1;
        *out = d + start;
        *len = i - start;
        *decoded = 0;
        return 0;
    }
    /* the first quote or backslash ends the run checked for control characters; without one the string never ends */
    size_t at = i < end && d[i] < 0x20 ? find_quote_or_backslash(d, i, end) : i;
    if (at >= end) return fail(r, open, "a string is never closed");
    if (at != i) return fail(r, start, "a control character inside a string must be escaped");
    cp_buf *s = &r->scratch;
    s->len = 0;
    cp_buf_put(s, d + start, at - start);
    i = at;
    for (;;) {
        if (i >= end) return fail(r, open, "a string is never closed");
        uint8_t c = d[i];
        if (c == '"') {
            r->pos = i + 1;
            break;
        }
        if (c == '\\') {
            if (i + 1 >= end) return fail(r, i, "bad escape");
            uint8_t e = d[i + 1];
            uint32_t ch;
            i += 2;
            switch (e) {
            case '"': ch = '"'; break;
            case '\\': ch = '\\'; break;
            case '/': ch = '/'; break;
            case 'b': ch = 0x08; break;
            case 'f': ch = 0x0C; break;
            case 'n': ch = '\n'; break;
            case 'r': ch = '\r'; break;
            case 't': ch = '\t'; break;
            case 'u': {
                uint32_t hi, lo;
                if (hex4(r, i, &hi)) return -1;
                i += 4;
                if (hi >= 0xD800 && hi < 0xDC00) {
                    if (!(i + 1 < end && d[i] == '\\' && d[i + 1] == 'u'))
                        return fail(r, i, "an unpaired UTF-16 surrogate escape");
                    if (hex4(r, i + 2, &lo)) return -1;
                    if (lo < 0xDC00 || lo >= 0xE000) return fail(r, i, "an unpaired UTF-16 surrogate escape");
                    i += 6;
                    ch = 0x10000 + ((hi - 0xD800) << 10) + (lo - 0xDC00);
                } else if (hi >= 0xDC00 && hi < 0xE000) {
                    return fail(r, i - 6, "an unpaired UTF-16 surrogate escape");
                } else {
                    ch = hi;
                }
                break;
            }
            default: return fail(r, i - 2, "an invalid escape sequence");
            }
            put_utf8(s, ch);
        } else {
            size_t stop = find_quote_or_backslash(d, i, end);
            if (has_control(d + i, stop - i)) return fail(r, i, "a control character inside a string must be escaped");
            cp_buf_put(s, d + i, stop - i);
            i = stop;
        }
    }
    if (s->failed) return jerr_oom(r->err);
    *out = s->data ? s->data : d + start;
    *len = s->len;
    *decoded = 1;
    return 0;
}

/* Validates and skips one value; it is d[*start, pos). */
static int skip_value(reader *r, int depth, size_t *start) {
    if (depth > MAX_DEPTH) return fail(r, r->pos, "JSON nesting is deeper than 512 levels");
    int c = peek(r);
    if (c < 0) return fail(r, r->pos, "expected a value");
    *start = r->pos;
    const uint8_t *s;
    size_t n, ignored;
    int decoded;
    switch (c) {
    case '{':
        r->pos++;
        if (peek(r) == '}') {
            r->pos++;
            return 0;
        }
        for (;;) {
            if (peek(r) != '"') return fail(r, r->pos, "expected a property name");
            if (read_string(r, &s, &n, &decoded)) return -1;
            if (peek(r) != ':') return fail(r, r->pos, "expected ':'");
            r->pos++;
            if (skip_value(r, depth + 1, &ignored)) return -1;
            c = peek(r);
            if (c == ',') {
                r->pos++;
            } else if (c == '}') {
                r->pos++;
                return 0;
            } else {
                return fail(r, r->pos, "expected ',' or '}'");
            }
        }
    case '[':
        r->pos++;
        if (peek(r) == ']') {
            r->pos++;
            return 0;
        }
        for (;;) {
            if (skip_value(r, depth + 1, &ignored)) return -1;
            c = peek(r);
            if (c == ',') {
                r->pos++;
            } else if (c == ']') {
                r->pos++;
                return 0;
            } else {
                return fail(r, r->pos, "expected ',' or ']'");
            }
        }
    case '"': return read_string(r, &s, &n, &decoded);
    case 't': return literal(r, "true", 4);
    case 'f': return literal(r, "false", 5);
    case 'n': return literal(r, "null", 4);
    default: return number(r);
    }
}

/* ---------------------------------------------------------------------------------------------------------------
 * Inference: the shape of every value seen at one position (a column, a struct field or list items).
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct jnode jnode;

typedef struct jfield {
    uint8_t *name;
    size_t len;
    uint64_t hash;
    jnode *node;
    int plain; /* no quote, backslash or control character: the key is written as the name itself */
} jfield;

struct jnode {
    uint8_t kinds;
    cp_infer scalar;
    uint64_t stamp; /* the object that set this field last: a second key in the same object is a duplicate */
    jfield *fields; /* in order of first appearance */
    size_t nfields, cap;
    uint32_t *table; /* 1 + field index by hash, once there are more than a few fields */
    size_t table_cap;
    size_t hint; /* the field after the one found last: records usually repeat their key order */
    jnode *item;
};

static int is_plain(const uint8_t *p, size_t n) {
    for (size_t i = 0; i < n; i++)
        if (p[i] < 0x20 || p[i] == '"' || p[i] == '\\') return 0;
    return 1;
}

static inline int same_bytes(const uint8_t *a, const uint8_t *b, size_t n) {
    if (n > 16) return memcmp(a, b, n) == 0;
    for (size_t i = 0; i < n; i++)
        if (a[i] != b[i]) return 0;
    return 1;
}

/* The key at r->pos (its opening quote) is `name` written plainly: then it is read. Equivalent to read_string and a
   comparison, which give the same text without error whenever the input holds the name and a closing quote. */
static inline int key_is(reader *r, const uint8_t *name, size_t len) {
    size_t at = r->pos + 1;
    if (r->end - at <= len || r->data[at + len] != '"' || !same_bytes(r->data + at, name, len)) return 0;
    r->pos = at + len + 1;
    return 1;
}

static uint64_t hash_key(const uint8_t *p, size_t n) {
    uint64_t h = 0xcbf29ce484222325ull;
    for (size_t i = 0; i < n; i++) {
        h ^= p[i];
        h *= 0x100000001b3ull;
    }
    return h;
}

static jnode *node_new(void) {
    jnode *n = (jnode *)calloc(1, sizeof(jnode));
    if (n) cp_infer_init(&n->scalar);
    return n;
}

static void node_free(jnode *n) {
    if (!n) return;
    for (size_t i = 0; i < n->nfields; i++) {
        free(n->fields[i].name);
        node_free(n->fields[i].node);
    }
    free(n->fields);
    free(n->table);
    node_free(n->item);
    free(n);
}

#define SMALL_FIELDS 8

static int table_insert(uint32_t **table, size_t *cap, const jfield *fields, size_t index, size_t count) {
    if (*cap < count * 2) { /* rebuild at twice the load factor's limit */
        size_t want = 16;
        while (want < count * 4) want <<= 1;
        uint32_t *t = (uint32_t *)calloc(want, sizeof(uint32_t));
        if (!t) return -1;
        free(*table);
        *table = t;
        *cap = want;
        for (size_t i = 0; i < count; i++) {
            size_t slot = (size_t)fields[i].hash & (want - 1);
            while (t[slot]) slot = (slot + 1) & (want - 1);
            t[slot] = (uint32_t)(i + 1);
        }
        return 0;
    }
    size_t mask = *cap - 1, slot = (size_t)fields[index].hash & mask;
    while ((*table)[slot]) slot = (slot + 1) & mask;
    (*table)[slot] = (uint32_t)(index + 1);
    return 0;
}

static jfield *node_find(jnode *n, const uint8_t *key, size_t len) {
    size_t h = n->hint;
    if (h < n->nfields && n->fields[h].len == len && memcmp(n->fields[h].name, key, len) == 0) {
        n->hint = h + 1;
        return &n->fields[h];
    }
    if (!n->table) {
        for (size_t i = 0; i < n->nfields; i++) {
            if (n->fields[i].len == len && memcmp(n->fields[i].name, key, len) == 0) {
                n->hint = i + 1;
                return &n->fields[i];
            }
        }
        return NULL;
    }
    uint64_t hash = hash_key(key, len);
    size_t mask = n->table_cap - 1;
    for (size_t slot = (size_t)hash & mask;; slot = (slot + 1) & mask) {
        uint32_t k = n->table[slot];
        if (!k) return NULL;
        jfield *f = &n->fields[k - 1];
        if (f->hash == hash && f->len == len && memcmp(f->name, key, len) == 0) {
            n->hint = k;
            return f;
        }
    }
}

/* Appends a field with a new, empty shape. NULL when out of memory. */
static jfield *node_add(jnode *n, const uint8_t *key, size_t len) {
    if (n->nfields >= UINT32_MAX - 1) return NULL;
    jfield *grown = (jfield *)cp_grow_array(n->fields, &n->cap, n->nfields + 1, sizeof(jfield));
    if (!grown) return NULL;
    n->fields = grown;
    uint8_t *name = (uint8_t *)malloc(len + 1);
    jnode *child = node_new();
    if (!name || !child) {
        free(name);
        free(child);
        return NULL;
    }
    if (len) memcpy(name, key, len);
    name[len] = 0;
    jfield *f = &n->fields[n->nfields];
    f->name = name;
    f->len = len;
    f->hash = hash_key(key, len);
    f->node = child;
    f->plain = is_plain(key, len);
    n->nfields++;
    if (n->nfields > SMALL_FIELDS && table_insert(&n->table, &n->table_cap, n->fields, n->nfields - 1, n->nfields)) {
        n->nfields--;
        free(name);
        free(child);
        return NULL;
    }
    n->hint = n->nfields;
    return f;
}

typedef struct ictx {
    uint64_t stamp;
} ictx;

/* Node::observe: one value into the shape. */
static int observe(jnode *node, reader *r, ictx *x, int depth) {
    if (depth > MAX_DEPTH) return fail(r, r->pos, "JSON nesting is deeper than 512 levels");
    int c = peek(r);
    const uint8_t *s;
    size_t n;
    int decoded;
    switch (c) {
    case '{': {
        node->kinds |= K_OBJECT;
        r->pos++;
        uint64_t stamp = ++x->stamp;
        if (peek(r) == '}') {
            r->pos++;
            return 0;
        }
        for (;;) {
            if (peek(r) != '"') return fail(r, r->pos, "expected a property name");
            size_t key_at = r->pos;
            jfield *f = NULL;
            if (node->hint < node->nfields) {
                jfield *h = &node->fields[node->hint];
                if (h->plain && key_is(r, h->name, h->len)) {
                    f = h;
                    node->hint++;
                }
            }
            if (!f) {
                if (read_string(r, &s, &n, &decoded)) return -1;
                f = node_find(node, s, n);
                if (!f && !(f = node_add(node, s, n))) return jerr_oom(r->err);
            }
            jnode *child = f->node;
            if (child->stamp == stamp) {
                jerr *e = r->err;
                e->code = CP_INVALID_INPUT;
                e->offset = key_at;
                e->msg.len = 0;
                cp_buf_put(&e->msg, "duplicate key ", 14);
                cp_debug_str(&e->msg, f->name, f->len);
                cp_buf_put(&e->msg, " in one object", 14);
                return -1;
            }
            child->stamp = stamp;
            if (peek(r) != ':') return fail(r, r->pos, "expected ':'");
            r->pos++;
            if (observe(child, r, x, depth + 1)) return -1;
            c = peek(r);
            if (c == ',') {
                r->pos++;
            } else if (c == '}') {
                r->pos++;
                return 0;
            } else {
                return fail(r, r->pos, "expected ',' or '}'");
            }
        }
    }
    case '[': {
        node->kinds |= K_ARRAY;
        r->pos++;
        if (!node->item && !(node->item = node_new())) return jerr_oom(r->err);
        if (peek(r) == ']') {
            r->pos++;
            return 0;
        }
        for (;;) {
            if (observe(node->item, r, x, depth + 1)) return -1;
            c = peek(r);
            if (c == ',') {
                r->pos++;
            } else if (c == ']') {
                r->pos++;
                return 0;
            } else {
                return fail(r, r->pos, "expected ',' or ']'");
            }
        }
    }
    case '"':
        node->kinds |= K_SCALAR;
        if (read_string(r, &s, &n, &decoded)) return -1;
        cp_infer_json_string(&node->scalar, s, n);
        return 0;
    case 't':
        if (literal(r, "true", 4)) return -1;
        node->kinds |= K_SCALAR;
        cp_infer_json_bool(&node->scalar);
        return 0;
    case 'f':
        if (literal(r, "false", 5)) return -1;
        node->kinds |= K_SCALAR;
        cp_infer_json_bool(&node->scalar);
        return 0;
    case 'n': return literal(r, "null", 4);
    case -1: return fail(r, r->pos, "expected a value");
    default: {
        size_t start = r->pos;
        if (number(r)) return -1;
        node->kinds |= K_SCALAR;
        cp_infer_json_number(&node->scalar, r->data + start, r->pos - start);
        return 0;
    }
    }
}

/* Node::merge: `from` (a later chunk's shape) into `into`; fields new to `into` keep their order. */
static int node_merge(jnode *into, const jnode *from) {
    into->kinds |= from->kinds;
    cp_infer_merge(&into->scalar, &from->scalar);
    for (size_t i = 0; i < from->nfields; i++) {
        const jfield *f = &from->fields[i];
        jfield *g = node_find(into, f->name, f->len);
        if (!g && !(g = node_add(into, f->name, f->len))) return -1;
        if (node_merge(g->node, f->node)) return -1;
    }
    if (from->item) {
        if (!into->item && !(into->item = node_new())) return -1;
        if (node_merge(into->item, from->item)) return -1;
    }
    return 0;
}

/* ---------------------------------------------------------------------------------------------------------------
 * Types: the columns' tree, inferred or declared, with each node's levels and leaf columns.
 * ------------------------------------------------------------------------------------------------------------- */
enum { JT_SCALAR = 0, JT_STRUCT, JT_LIST };
enum { SK_TEXT = 0, SK_BOOL, SK_NUMBER, SK_TEMPORAL }; /* what a scalar column accepts besides null */

typedef struct jtype jtype;

typedef struct jtfield {
    const uint8_t *name;
    size_t len;
    uint64_t hash;
    jtype *type;
    int plain;
} jtfield;

struct jtype {
    int kind;
    cp_type scalar; /* JT_SCALAR */
    int skind;
    jtfield *fields; /* JT_STRUCT */
    size_t nfields;
    uint32_t *table;
    size_t table_cap;
    size_t sid, fid; /* JT_STRUCT: its index among structs, and of its first field among all struct fields */
    jtype *item;     /* JT_LIST */
    int def;         /* definition level when the value is present */
    int rep;         /* repetition level of entries that repeat this node: the number of LISTs above it */
    size_t leaf, nleaves; /* the leaf columns below (a scalar is its own leaf) */
};

static void type_free(jtype *t) {
    if (!t) return;
    for (size_t i = 0; i < t->nfields; i++) type_free(t->fields[i].type);
    free(t->fields);
    free(t->table);
    type_free(t->item);
    free(t);
}

static jtype *type_scalar(cp_type ty) {
    jtype *t = (jtype *)calloc(1, sizeof(jtype));
    if (!t) return NULL;
    t->kind = JT_SCALAR;
    t->scalar = ty;
    switch (ty.kind) {
    case CP_VARCHAR: t->skind = SK_TEXT; break;
    case CP_BOOLEAN: t->skind = SK_BOOL; break;
    case CP_DATE:
    case CP_TIMESTAMP:
    case CP_TIMESTAMP_NS:
    case CP_TIMESTAMPTZ:
    case CP_TIME: t->skind = SK_TEMPORAL; break;
    default: t->skind = SK_NUMBER; break;
    }
    return t;
}

static int type_index(jtype *t) {
    for (size_t i = 0; i < t->nfields; i++) {
        t->fields[i].hash = hash_key(t->fields[i].name, t->fields[i].len);
        t->fields[i].plain = is_plain(t->fields[i].name, t->fields[i].len);
    }
    if (t->nfields <= SMALL_FIELDS) return 0;
    size_t want = 16;
    while (want < t->nfields * 4) want <<= 1;
    t->table = (uint32_t *)calloc(want, sizeof(uint32_t));
    if (!t->table) return -1;
    t->table_cap = want;
    for (size_t i = 0; i < t->nfields; i++) {
        size_t slot = (size_t)t->fields[i].hash & (want - 1);
        while (t->table[slot]) slot = (slot + 1) & (want - 1);
        t->table[slot] = (uint32_t)(i + 1);
    }
    return 0;
}

/* The field of struct t named key, or SIZE_MAX; *hint is the caller's guess at it. */
static size_t type_find(const jtype *t, const uint8_t *key, size_t len, size_t *hint) {
    size_t h = *hint;
    if (h < t->nfields && t->fields[h].len == len && memcmp(t->fields[h].name, key, len) == 0) {
        *hint = h + 1;
        return h;
    }
    if (!t->table) {
        for (size_t i = 0; i < t->nfields; i++) {
            if (t->fields[i].len == len && memcmp(t->fields[i].name, key, len) == 0) {
                *hint = i + 1;
                return i;
            }
        }
        return SIZE_MAX;
    }
    uint64_t hash = hash_key(key, len);
    size_t mask = t->table_cap - 1;
    for (size_t slot = (size_t)hash & mask;; slot = (slot + 1) & mask) {
        uint32_t k = t->table[slot];
        if (!k) return SIZE_MAX;
        const jtfield *f = &t->fields[k - 1];
        if (f->hash == hash && f->len == len && memcmp(f->name, key, len) == 0) {
            *hint = k;
            return k - 1;
        }
    }
}

/* Building the inferred types: the path of the current node for messages ("o.items[]"), and the first error. */
typedef struct tctx {
    cp_buf path;
    cp_error *err;
} tctx;

static jtype *type_of(tctx *x, const jnode *n);

static uint8_t ascii_lower(uint8_t b) { return b >= 'A' && b <= 'Z' ? (uint8_t)(b + 32) : b; }

static uint64_t hash_lower(const uint8_t *p, size_t n) {
    uint64_t h = 0xcbf29ce484222325ull;
    for (size_t i = 0; i < n; i++) {
        h ^= ascii_lower(p[i]);
        h *= 0x100000001b3ull;
    }
    return h;
}

static int same_lower(const uint8_t *a, size_t an, const uint8_t *b, size_t bn) {
    if (an != bn) return 0;
    for (size_t i = 0; i < an; i++)
        if (ascii_lower(a[i]) != ascii_lower(b[i])) return 0;
    return 1;
}

static void type_fail(tctx *x, const char *head, const uint8_t *quoted, size_t n, const char *tail) {
    cp_buf m = {0};
    cp_buf_put(&m, head, strlen(head));
    cp_debug_str(&m, quoted, n);
    cp_buf_put(&m, tail, strlen(tail));
    if (m.failed) CP_OOM(x->err);
    else cp_fail_text(x->err, CP_INVALID_INPUT, (const char *)m.data, m.len);
    cp_buf_free(&m);
}

/* struct_fields: the fields of an object shape, checked like the Rust engine does, in order. */
static jtype *struct_of(tctx *x, const jnode *n) {
    jtype *t = (jtype *)calloc(1, sizeof(jtype));
    size_t want = 16;
    while (want < n->nfields * 2) want <<= 1;
    uint32_t *seen = (uint32_t *)calloc(want, sizeof(uint32_t)); /* 1 + field index, by lower-cased name */
    if (!t || !seen || !(t->fields = (jtfield *)calloc(n->nfields, sizeof(jtfield)))) {
        free(seen);
        type_free(t);
        CP_OOM(x->err);
        return NULL;
    }
    t->kind = JT_STRUCT;
    size_t base = x->path.len;
    for (size_t i = 0; i < n->nfields; i++) {
        const jfield *f = &n->fields[i];
        if (f->len == 0) {
            type_fail(x, "a JSON key under ", x->path.data ? x->path.data : (const uint8_t *)"", base, " is empty");
            goto failed;
        }
        if (base) cp_buf_byte(&x->path, '.');
        cp_buf_put(&x->path, f->name, f->len);
        if (x->path.failed) {
            CP_OOM(x->err);
            goto failed;
        }
        size_t slot = (size_t)hash_lower(f->name, f->len) & (want - 1);
        for (; seen[slot]; slot = (slot + 1) & (want - 1)) {
            const jfield *g = &n->fields[seen[slot] - 1];
            if (same_lower(g->name, g->len, f->name, f->len)) {
                type_fail(x, "JSON keys ", x->path.data, x->path.len,
                          " and another differ only in case; DuckDB column names are case-insensitive");
                goto failed;
            }
        }
        seen[slot] = (uint32_t)(i + 1);
        jtype *child = type_of(x, f->node);
        if (!child) goto failed;
        t->fields[i].name = f->name;
        t->fields[i].len = f->len;
        t->fields[i].type = child;
        t->nfields = i + 1;
        x->path.len = base;
    }
    free(seen);
    if (type_index(t)) {
        type_free(t);
        CP_OOM(x->err);
        return NULL;
    }
    return t;
failed:
    free(seen);
    type_free(t);
    return NULL;
}

/* Node::data_type */
static jtype *type_of(tctx *x, const jnode *n) {
    cp_type varchar = {CP_VARCHAR, 0, 0};
    jtype *t;
    if (n->kinds == K_OBJECT && n->nfields > 0) return struct_of(x, n);
    if (n->kinds == K_ARRAY) {
        size_t base = x->path.len;
        cp_buf_put(&x->path, "[]", 2);
        if (x->path.failed) {
            CP_OOM(x->err);
            return NULL;
        }
        jtype *item = n->item ? type_of(x, n->item) : type_scalar(varchar);
        x->path.len = base;
        if (!item) {
            if (x->err->code == CP_OK) CP_OOM(x->err);
            return NULL;
        }
        t = (jtype *)calloc(1, sizeof(jtype));
        if (!t) {
            type_free(item);
            CP_OOM(x->err);
            return NULL;
        }
        t->kind = JT_LIST;
        t->item = item;
        return t;
    }
    t = type_scalar(n->kinds == K_SCALAR ? cp_infer_finish(&n->scalar) : varchar);
    if (!t) CP_OOM(x->err);
    return t;
}

/* The DuckDB name of a type: VARCHAR, DECIMAL(18,2), BIGINT[], STRUCT("a" BIGINT, "b" VARCHAR[]). */
static void type_name(cp_buf *b, const jtype *t) {
    if (t->kind == JT_SCALAR) {
        char text[48];
        cp_type_name(t->scalar, text, sizeof text);
        cp_buf_put(b, text, strlen(text));
    } else if (t->kind == JT_LIST) {
        type_name(b, t->item);
        cp_buf_put(b, "[]", 2);
    } else {
        cp_buf_put(b, "STRUCT(", 7);
        for (size_t i = 0; i < t->nfields; i++) {
            const jtfield *f = &t->fields[i];
            if (i) cp_buf_put(b, ", ", 2);
            cp_buf_byte(b, '"');
            for (size_t k = 0; k < f->len; k++) {
                if (f->name[k] == '"') cp_buf_byte(b, '"');
                cp_buf_byte(b, f->name[k]);
            }
            cp_buf_put(b, "\" ", 2);
            type_name(b, f->type);
        }
        cp_buf_byte(b, ')');
    }
}

/* ---------------------------------------------------------------------------------------------------------------
 * The conversion
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct jchunk {
    size_t index, start, end;
    int done; /* pool lock: its task finished */
    jerr err;
    size_t records;
    jnode *node; /* inference */
    /* build */
    cp_column *cols; /* one per leaf */
    cp_arena arena;  /* decoded VARCHAR values */
    size_t *bounds;  /* row group g of the chunk is entries [bounds[g][l], bounds[g+1][l]) of leaf l: entries, then values */
    size_t nbounds, bounds_cap;
    /* encoding */
    size_t ngroups;
    cp_buf *out;          /* per leaf */
    size_t *starts;       /* per leaf, ngroups + 1 offsets into out */
    cp_chunk_meta *meta;  /* per leaf, ngroups */
    size_t next_leaf;     /* pool lock */
    size_t encode_left;   /* pool lock */
    int encoding, encoded;
} jchunk;

typedef struct jconv {
    const uint8_t *bytes; /* the input after any byte-order mark */
    size_t len;
    size_t start, end; /* the records: inside the brackets of an array */
    int array;
    int level;
    size_t max_rows;
    const cp_options *options;

    jchunk *chunks;
    size_t nchunks;

    jnode *root;      /* merged shapes */
    jtype *record;    /* the record's fields */
    jtype **leaves;   /* in depth-first order */
    size_t nleaves, nstructs, nfields;
    cp_column *leaf_cols; /* type, physical type and levels of each leaf (no values) */

    cp_job *job;
    int workers;
    cp_encoder *encoders;
    int abort;          /* atomic: cancelled, or an internal failure */
    size_t fail_index;  /* pool lock: the earliest chunk whose task failed, SIZE_MAX if none */
    int internal;       /* pool lock: an encoding task failed with internal_err */
    cp_error internal_err;

    /* the structural scan, by block */
    size_t block, nblocks;
    uint8_t *odd;            /* unescaped quotes in the block are odd */
    int64_t *delta_out, *delta_in; /* depth change starting outside, or inside, a string */
    uint8_t *in_at;          /* inside a string at the block's start */
    int64_t *depth_at;       /* depth at the block's start */
    size_t scan_tasks, scan_left; /* pool lock */
    size_t *utf8_bad;        /* per scan task: first invalid byte, SIZE_MAX if none */

    const cp_host *host;
    cp_cancel cancel;
    uint64_t last_poll;
    uint64_t written;
    int magic;
    cp_rowgroup_meta *meta_groups;
    size_t nmeta, meta_cap;
    int64_t total_rows;
} jconv;

static void poll_cancel(jconv *c) {
    uint64_t now = cp_now_ms();
    if (now - c->last_poll >= 50) {
        c->last_poll = now;
        if (cp_poll_cancel(&c->cancel)) STORE_INT(&c->abort, 1);
    }
}

/* Sleeps until a task finishes or 50 ms pass, polling the host for cancellation. Pool lock held. */
static void wait_some(jconv *c) {
    cp_job_wait_locked(c->job, 50);
    cp_pool_unlock();
    poll_cancel(c);
    cp_pool_lock();
}

/* True once chunk k's work cannot matter: cancelled, failed, or an earlier chunk failed. */
static int stopped(jconv *c, const jchunk *k) {
    if (LOAD_INT(&c->abort)) return 1;
    cp_pool_lock();
    int earlier = c->fail_index < k->index;
    cp_pool_unlock();
    return earlier;
}

/* Publishes a chunk task's end. A failure stops only later chunks: the earliest chunk's error is the one reported,
   as a serial parse would meet it first (Rust's run_ordered). */
static void chunk_finished(jconv *c, jchunk *k) {
    cp_pool_lock();
    if (k->err.code != CP_OK && k->index < c->fail_index) c->fail_index = k->index;
    k->done = 1;
    cp_pool_unlock();
}

/* Visits every record of chunk k (Rust's for_each_record). Returns 0, -1 for an error in k->err, or 1 when stopped. */
typedef int (*record_fn)(void *state, reader *r);

static int each_record(jconv *c, jchunk *k, reader *r, record_fn visit, void *state) {
    int first = k->index == 0;
    size_t count = 0;
    for (;;) {
        skip_ws(r);
        if (r->pos >= r->end) {
            k->records = count;
            return 0;
        }
        if (c->array && !first) {
            if (r->data[r->pos] != ',') return fail(r, r->pos, "expected ',' between records");
            r->pos++;
            skip_ws(r);
        }
        first = 0;
        if (r->pos >= r->end || r->data[r->pos] != '{')
            return fail(r, r->pos, c->array ? "each array element must be an object" : "expected an object");
        if (visit(state, r)) return -1;
        count++;
        if ((count & 8191) == 0 && stopped(c, k)) return 1;
    }
}

/* ---- inference tasks ---- */
typedef struct infer_state {
    jnode *root;
    ictx x;
} infer_state;

static int infer_record(void *state, reader *r) {
    infer_state *s = (infer_state *)state;
    return observe(s->root, r, &s->x, 0);
}

static void infer_task(cp_job *job, void *ctx, uint64_t arg, int worker) {
    (void)job;
    (void)worker;
    jconv *c = (jconv *)ctx;
    jchunk *k = &c->chunks[arg];
    if (!stopped(c, k)) {
        reader r = {c->bytes, k->start, k->end, {0}, &k->err};
        infer_state s = {node_new(), {0}};
        if (!s.root) jerr_oom(&k->err);
        else if (each_record(c, k, &r, infer_record, &s) == 0) k->node = s.root, s.root = NULL;
        node_free(s.root);
        cp_buf_free(&r.scratch);
    }
    chunk_finished(c, k);
}

/* ---- build tasks: records shredded into leaf columns ---- */
typedef struct bctx {
    jconv *c;
    jchunk *k;
    cp_column *cols;
    uint64_t stamp;
    uint64_t *stamps; /* per struct field: the object that set it last */
    size_t *hints;    /* per struct: the field expected next */
} bctx;

static int push_level(cp_column *col, int rep, int def) {
    if (col->rows == col->def_cap) {
        uint8_t *d = (uint8_t *)cp_grow_array(col->def, &col->def_cap, col->rows + 1, 1);
        if (!d) return -1;
        col->def = d;
    }
    col->def[col->rows] = (uint8_t)def;
    if (col->max_rep) {
        if (col->rows >= col->rep_cap) {
            uint8_t *p = (uint8_t *)cp_grow_array(col->rep, &col->rep_cap, col->rows + 1, 1);
            if (!p) return -1;
            col->rep = p;
        }
        col->rep[col->rows] = (uint8_t)rep;
    }
    col->rows++;
    return 0;
}

/* One entry (rep, def) in every leaf below t: t, or an ancestor, is null or missing, or a list is empty. */
static int append_null(bctx *b, const jtype *t, int rep, int def) {
    for (size_t l = t->leaf; l < t->leaf + t->nleaves; l++)
        if (push_level(&b->cols[l], rep, def)) return -1;
    return 0;
}

static int text_value(bctx *b, cp_column *col, const uint8_t *s, size_t n, int copy) {
    if (n > UINT32_MAX) return -1;
    if (copy) {
        uint8_t *p = cp_arena_alloc(&b->k->arena, n);
        if (!p) return -1;
        memcpy(p, s, n);
        s = p;
    }
    cp_str *slot = (cp_str *)append_slot(col);
    if (!slot) return -1;
    slot->p = s;
    slot->n = (uint32_t)n;
    return 0;
}

/* "value X <why>": X is the value's JSON text, d[at, pos). With a type, why is append_typed's reason. */
static int value_error(reader *r, size_t at, const char *why, const char *suffix, const cp_type *typed) {
    jerr *e = r->err;
    e->code = CP_INVALID_INPUT;
    e->offset = at;
    e->msg.len = 0;
    cp_buf_put(&e->msg, "value ", 6);
    cp_preview(&e->msg, r->data + at, r->pos - at);
    cp_buf_byte(&e->msg, ' ');
    if (typed) put_reason(&e->msg, *typed, why, suffix);
    else cp_buf_put(&e->msg, why, strlen(why));
    return -1;
}

static int append_value(bctx *b, const jtype *t, reader *r, int rep, int depth);

static int append_scalar(bctx *b, const jtype *t, reader *r, int rep, int depth, int next, size_t at) {
    cp_column *col = &b->cols[t->leaf];
    const char *why = NULL, *suffix = NULL;
    int rc;
    switch (next) {
    case '"': {
        const uint8_t *s;
        size_t n;
        int decoded;
        if (read_string(r, &s, &n, &decoded)) return -1;
        if (t->skind == SK_TEXT) {
            if (text_value(b, col, s, n, decoded)) return jerr_oom(r->err);
        } else {
            rc = append_typed(col, s, n, &why, &suffix);
            if (rc == -2) return jerr_oom(r->err);
            if (rc) return value_error(r, at, why, suffix, &t->scalar);
        }
        break;
    }
    case 't':
    case 'f': {
        int v = next == 't';
        if (literal(r, v ? "true" : "false", v ? 4 : 5)) return -1;
        if (t->skind == SK_TEXT) {
            if (text_value(b, col, (const uint8_t *)(v ? "true" : "false"), v ? 4 : 5, 0)) return jerr_oom(r->err);
        } else if (t->skind == SK_BOOL) {
            uint8_t *slot = (uint8_t *)append_slot(col);
            if (!slot) return jerr_oom(r->err);
            *slot = (uint8_t)v;
        } else {
            return value_error(r, at, "is a boolean", NULL, NULL);
        }
        break;
    }
    case '{':
    case '[': {
        size_t start;
        if (skip_value(r, depth, &start)) return -1;
        if (t->skind != SK_TEXT) return value_error(r, at, "is an object or array", NULL, NULL);
        if (text_value(b, col, r->data + start, r->pos - start, 0)) return jerr_oom(r->err);
        break;
    }
    case -1: return fail(r, at, "expected a value");
    default: {
        size_t start = r->pos;
        if (number(r)) return -1;
        if (t->skind == SK_TEXT) {
            if (text_value(b, col, r->data + start, r->pos - start, 0)) return jerr_oom(r->err);
        } else if (t->skind == SK_NUMBER) {
            rc = append_typed(col, r->data + start, r->pos - start, &why, &suffix);
            if (rc == -2) return jerr_oom(r->err);
            if (rc) return value_error(r, at, why, suffix, &t->scalar);
        } else {
            return value_error(r, at, "is a number", NULL, NULL);
        }
        break;
    }
    }
    return push_level(col, rep, t->def) ? jerr_oom(r->err) : 0;
}

/* The object at pos into struct t (its opening brace is next). */
static int append_struct(bctx *b, const jtype *t, reader *r, int rep, int depth) {
    r->pos++;
    uint64_t stamp = ++b->stamp;
    uint64_t *stamps = b->stamps + t->fid;
    if (peek(r) == '}') {
        r->pos++;
    } else {
        for (;;) {
            if (peek(r) != '"') return fail(r, r->pos, "expected a property name");
            size_t key_at = r->pos, start, *hint = &b->hints[t->sid], f = SIZE_MAX;
            if (*hint < t->nfields && t->fields[*hint].plain && key_is(r, t->fields[*hint].name, t->fields[*hint].len)) {
                f = (*hint)++;
            } else {
                const uint8_t *key;
                size_t n;
                int decoded;
                if (read_string(r, &key, &n, &decoded)) return -1;
                f = type_find(t, key, n, hint);
            }
            if (peek(r) != ':') return fail(r, r->pos, "expected ':'");
            r->pos++;
            if (f != SIZE_MAX) {
                if (stamps[f] == stamp) return fail(r, key_at, "duplicate key in one object");
                stamps[f] = stamp;
                const jtfield *fd = &t->fields[f];
                if (append_value(b, fd->type, r, rep, depth + 1)) {
                    jerr_field(r->err, fd->name, fd->len);
                    return -1;
                }
            } else if (skip_value(r, depth + 1, &start)) {
                return -1;
            }
            int c = peek(r);
            if (c == ',') {
                r->pos++;
            } else if (c == '}') {
                r->pos++;
                break;
            } else {
                return fail(r, r->pos, "expected ',' or '}'");
            }
        }
    }
    for (size_t f = 0; f < t->nfields; f++)
        if (stamps[f] != stamp && append_null(b, t->fields[f].type, rep, t->def)) return jerr_oom(r->err);
    return 0;
}

static int append_list(bctx *b, const jtype *t, reader *r, int rep, int depth) {
    r->pos++;
    size_t count = 0;
    if (peek(r) == ']') {
        r->pos++;
    } else {
        for (;;) {
            if (append_value(b, t->item, r, count ? t->item->rep : rep, depth + 1)) return -1;
            count++;
            int c = peek(r);
            if (c == ',') {
                r->pos++;
            } else if (c == ']') {
                r->pos++;
                break;
            } else {
                return fail(r, r->pos, "expected ',' or ']'");
            }
        }
    }
    if (count == 0 && append_null(b, t->item, rep, t->def)) return jerr_oom(r->err);
    return 0;
}

/* JBuilder::append */
static int append_value(bctx *b, const jtype *t, reader *r, int rep, int depth) {
    int next = peek(r);
    size_t at = r->pos;
    if (next == 'n') {
        if (literal(r, "null", 4)) return -1;
        return append_null(b, t, rep, t->def - 1) ? jerr_oom(r->err) : 0;
    }
    switch (t->kind) {
    case JT_STRUCT:
        if (next != '{') return fail(r, at, "expected an object");
        return append_struct(b, t, r, rep, depth);
    case JT_LIST:
        if (next != '[') return fail(r, at, "expected an array");
        return append_list(b, t, r, rep, depth);
    default: return append_scalar(b, t, r, rep, depth, next, at);
    }
}

/* Notes where row group g + 1 starts: every leaf's entry and value count so far. */
static int mark_bound(bctx *b) {
    jchunk *k = b->k;
    size_t n = b->c->nleaves;
    size_t *grown = (size_t *)cp_grow_array(k->bounds, &k->bounds_cap, (k->nbounds + 1) * 2 * n, sizeof(size_t));
    if (!grown) return -1;
    k->bounds = grown;
    size_t *row = k->bounds + k->nbounds * 2 * n;
    for (size_t l = 0; l < n; l++) {
        row[l] = b->cols[l].rows;
        row[n + l] = b->cols[l].count;
    }
    k->nbounds++;
    return 0;
}

static int build_record(void *state, reader *r) {
    bctx *b = (bctx *)state;
    if (append_struct(b, b->c->record, r, 0, 0)) return -1;
    size_t records = ++b->k->records;
    if (records % b->c->max_rows == 0 && mark_bound(b)) return jerr_oom(r->err);
    return 0;
}

static void build_task(cp_job *job, void *ctx, uint64_t arg, int worker) {
    (void)job;
    (void)worker;
    jconv *c = (jconv *)ctx;
    jchunk *k = &c->chunks[arg];
    if (!stopped(c, k)) {
        reader r = {c->bytes, k->start, k->end, {0}, &k->err};
        bctx b = {c, k, NULL, 0, NULL, NULL};
        size_t expected = k->records ? k->records : (k->end - k->start) / 64 + 16;
        int ok = 1;
        k->records = 0;
        k->cols = (cp_column *)calloc(c->nleaves, sizeof(cp_column));
        b.stamps = (uint64_t *)calloc(c->nfields ? c->nfields : 1, sizeof(uint64_t));
        b.hints = (size_t *)calloc(c->nstructs ? c->nstructs : 1, sizeof(size_t));
        if (!k->cols || !b.stamps || !b.hints) ok = 0;
        for (size_t l = 0; ok && l < c->nleaves; l++) {
            const cp_column *tpl = &c->leaf_cols[l];
            if (cp_column_init(&k->cols[l], tpl->type, tpl->max_rep ? expected * 2 : expected) != 0) ok = 0;
            k->cols[l].max_def = tpl->max_def;
            k->cols[l].max_rep = tpl->max_rep;
        }
        b.cols = k->cols;
        if (!ok || mark_bound(&b)) {
            jerr_oom(&k->err);
        } else if (each_record(c, k, &r, build_record, &b) == 0 && k->records % c->max_rows != 0) {
            if (mark_bound(&b)) jerr_oom(&k->err);
        }
        k->ngroups = k->nbounds ? k->nbounds - 1 : 0;
        free(b.stamps);
        free(b.hints);
        cp_buf_free(&r.scratch);
    }
    chunk_finished(c, k);
}

/* ---- encoding: one task per leaf column of a chunk, all its row groups ---- */
static void encode_task(cp_job *job, void *ctx, uint64_t arg, int worker) {
    (void)job;
    jconv *c = (jconv *)ctx;
    jchunk *k = &c->chunks[arg];
    cp_pool_lock();
    size_t l = k->next_leaf++;
    cp_pool_unlock();
    cp_error err = CP_ERROR_INIT;
    size_t n = c->nleaves, groups = k->ngroups;
    cp_encoder *enc = &c->encoders[worker];
    if (!LOAD_INT(&c->abort)) {
        if (!enc->zstd && cp_encoder_init(enc, c->level) != 0) {
            CP_OOM(&err);
        } else {
            cp_buf *out = &k->out[l];
            size_t *starts = k->starts + l * (groups + 1);
            for (size_t g = 0; g < groups && err.code == CP_OK && !LOAD_INT(&c->abort); g++) {
                const size_t *lo = k->bounds + g * 2 * n, *hi = k->bounds + (g + 1) * 2 * n;
                starts[g] = out->len;
                cp_encode_column(enc, &k->cols[l], lo[l], hi[l] - lo[l], lo[n + l], out, &k->meta[l * groups + g], &err);
            }
            starts[groups] = out->len;
            if (err.code == CP_OK && out->failed) CP_OOM(&err);
        }
    }
    cp_column_free(&k->cols[l]);
    cp_pool_lock();
    if (err.code != CP_OK) {
        if (!c->internal) {
            c->internal = 1;
            cp_error_move(&c->internal_err, &err);
        }
        STORE_INT(&c->abort, 1);
    }
    if (--k->encode_left == 0) k->encoded = 1;
    cp_pool_unlock();
    cp_error_free(&err);
}

/* ---------------------------------------------------------------------------------------------------------------
 * The structural scan: quote parity and bracket depth of every block, in parallel, so that chunk boundaries (the
 * Rust engine's: after a top-level record's closing brace, at least `target` bytes apart) are found without a serial
 * pass over the input. Escapes follow runs of backslashes, as in simdjson; on valid JSON this is exactly the Rust
 * engine's scan, and on invalid JSON the chunking cannot change the error the parser reports.
 * ------------------------------------------------------------------------------------------------------------- */
typedef struct marks {
    uint64_t quote, backslash, open, close;
} marks;

static void classify(const uint8_t *p, marks *m) {
#if defined(JS_SSE2)
    const __m128i quote = _mm_set1_epi8('"'), backslash = _mm_set1_epi8('\\'), lower = _mm_set1_epi8(0x20);
    const __m128i open = _mm_set1_epi8('{'), close = _mm_set1_epi8('}'); /* '[' | 0x20 == '{', ']' | 0x20 == '}' */
    uint64_t q = 0, b = 0, o = 0, c = 0;
    for (int k = 0; k < 4; k++) {
        __m128i v = _mm_loadu_si128((const __m128i *)(const void *)(p + 16 * k));
        __m128i folded = _mm_or_si128(v, lower);
        q |= (uint64_t)(uint32_t)_mm_movemask_epi8(_mm_cmpeq_epi8(v, quote)) << (16 * k);
        b |= (uint64_t)(uint32_t)_mm_movemask_epi8(_mm_cmpeq_epi8(v, backslash)) << (16 * k);
        o |= (uint64_t)(uint32_t)_mm_movemask_epi8(_mm_cmpeq_epi8(folded, open)) << (16 * k);
        c |= (uint64_t)(uint32_t)_mm_movemask_epi8(_mm_cmpeq_epi8(folded, close)) << (16 * k);
    }
    m->quote = q;
    m->backslash = b;
    m->open = o;
    m->close = c;
#else
    uint64_t q = 0, b = 0, o = 0, c = 0;
    for (int k = 0; k < 64; k++) {
        uint8_t v = p[k], folded = (uint8_t)(v | 0x20);
        q |= (uint64_t)(v == '"') << k;
        b |= (uint64_t)(v == '\\') << k;
        o |= (uint64_t)(folded == '{') << k;
        c |= (uint64_t)(folded == '}') << k;
    }
    m->quote = q;
    m->backslash = b;
    m->open = o;
    m->close = c;
#endif
}

/* The bytes escaped by a backslash; *carry: the first byte of the next word is escaped. */
static uint64_t escaped_of(uint64_t backslash, uint64_t *carry) {
    const uint64_t even = 0x5555555555555555ull;
    backslash &= ~*carry;
    uint64_t follows = (backslash << 1) | *carry;
    uint64_t odd_starts = backslash & ~even & ~follows;
    uint64_t sum = odd_starts + backslash;
    *carry = sum < odd_starts;
    return (even ^ (sum << 1)) & follows;
}

static uint64_t prefix_xor(uint64_t x) {
    x ^= x << 1;
    x ^= x << 2;
    x ^= x << 4;
    x ^= x << 8;
    x ^= x << 16;
    x ^= x << 32;
    return x;
}

/* The 64 bytes at d[at] (spaces past end) */
static void load_word(const uint8_t *d, size_t at, size_t end, marks *m) {
    if (end - at >= 64) {
        classify(d + at, m);
    } else {
        uint8_t word[64];
        memset(word, ' ', sizeof word);
        memcpy(word, d + at, end - at);
        classify(word, m);
    }
}

/* Whether the byte at `at` is escaped: an odd run of backslashes ends just before it (not before `from`). */
static uint64_t escaped_at(const uint8_t *d, size_t from, size_t at) {
    size_t run = 0;
    while (at > from && d[at - 1] == '\\') {
        at--;
        run++;
    }
    return run & 1;
}

static size_t block_of(const jconv *c, size_t pos) { return (pos - c->start) / c->block; }

static void scan_block(jconv *c, size_t j) {
    size_t a = c->start + j * c->block, b = a + c->block < c->end ? a + c->block : c->end;
    uint64_t carry = escaped_at(c->bytes, c->start, a), in = 0;
    unsigned odd = 0;
    int64_t out_delta = 0, in_delta = 0;
    for (size_t w = a; w < b; w += 64) {
        marks m;
        load_word(c->bytes, w, b, &m);
        uint64_t quotes = m.quote & ~escaped_of(m.backslash, &carry);
        uint64_t inside = prefix_xor(quotes) ^ in;
        in = (uint64_t)((int64_t)inside >> 63);
        odd ^= popcount64(quotes) & 1;
        out_delta += (int64_t)popcount64(m.open & ~inside) - (int64_t)popcount64(m.close & ~inside);
        in_delta += (int64_t)popcount64(m.open & inside) - (int64_t)popcount64(m.close & inside);
    }
    c->odd[j] = (uint8_t)odd;
    c->delta_out[j] = out_delta;
    c->delta_in[j] = in_delta;
}

/* The first closing bracket at or after p that ends a top-level record (depth 0 after it) and is not the last byte of
   the records, as a boundary (one past it); SIZE_MAX if there is none. */
static size_t record_end(const jconv *c, size_t p) {
    size_t j = block_of(c, p), a = c->start + j * c->block;
    uint64_t carry = escaped_at(c->bytes, c->start, a), in = c->in_at[j] ? ~(uint64_t)0 : 0;
    int64_t depth = c->depth_at[j];
    for (size_t w = a; w < c->end; w += 64) {
        marks m;
        load_word(c->bytes, w, c->end, &m);
        uint64_t quotes = m.quote & ~escaped_of(m.backslash, &carry);
        uint64_t inside = prefix_xor(quotes) ^ in;
        in = (uint64_t)((int64_t)inside >> 63);
        uint64_t open = m.open & ~inside, close = m.close & ~inside, brackets = open | close;
        if (w + 64 <= p) { /* nothing to find here yet */
            depth += (int64_t)popcount64(open) - (int64_t)popcount64(close);
            continue;
        }
        while (brackets) {
            unsigned k = ctz64(brackets);
            brackets &= brackets - 1;
            if (open >> k & 1) {
                depth++;
                continue;
            }
            depth--;
            size_t i = w + k;
            if (depth == 0 && i >= p && i + 1 < c->end) return i + 1;
        }
    }
    return SIZE_MAX;
}

/* UTF-8 of the whole input and the blocks' structure, per task of 16 blocks. */
static void scan_task(cp_job *job, void *ctx, uint64_t arg, int worker) {
    (void)job;
    (void)worker;
    jconv *c = (jconv *)ctx;
    size_t t = (size_t)arg, span = c->block * 16;
    if (!LOAD_INT(&c->abort)) {
        /* UTF-8 over [t * span, (t + 1) * span), each end moved past at most three continuation bytes, so that the
           tasks' ranges meet at character boundaries whenever the input before them is valid */
        size_t a = t * span, b = (t + 1) * span;
        if (b > c->len) b = c->len;
        for (int k = 0; k < 3 && a > 0 && a < c->len && (c->bytes[a] & 0xC0) == 0x80; k++) a++;
        for (int k = 0; k < 3 && b < c->len && (c->bytes[b] & 0xC0) == 0x80; k++) b++;
        size_t valid = a < b ? cp_utf8_valid_prefix(c->bytes + a, b - a) : 0;
        c->utf8_bad[t] = a + valid < b ? a + valid : SIZE_MAX;
        /* structure of the blocks that start in this task's span */
        if (c->nblocks) {
            for (size_t j = 0; j < 16; j++) {
                size_t block = t * 16 + j;
                if (block >= c->nblocks) break;
                scan_block(c, block);
            }
        }
    }
    cp_pool_lock();
    c->scan_left--;
    cp_pool_unlock();
}

/* ---------------------------------------------------------------------------------------------------------------
 * The driver: everything below runs on the calling thread.
 * ------------------------------------------------------------------------------------------------------------- */
static size_t line_of(const jconv *c, size_t offset) {
    size_t line = 1;
    if (offset > c->len) offset = c->len;
    const uint8_t *p = c->bytes, *end = c->bytes + offset;
    while ((p = (const uint8_t *)memchr(p, '\n', (size_t)(end - p))) != NULL) {
        line++;
        p++;
    }
    return line;
}

/* The chunk's error as the conversion's: "JSON error on line L (byte B): message". */
static int report(jconv *c, jchunk *k, cp_error *err) {
    if (k->err.code == CP_INTERNAL) {
        if (k->err.msg.len) cp_fail_text(err, CP_INTERNAL, (const char *)k->err.msg.data, k->err.msg.len);
        else CP_OOM(err);
        return CP_INTERNAL;
    }
    char head[96];
    int n = snprintf(head, sizeof head, "JSON error on line %zu (byte %zu): ", line_of(c, k->err.offset), k->err.offset);
    cp_buf m = {0};
    cp_buf_put(&m, head, (size_t)n);
    cp_buf_put(&m, k->err.msg.data, k->err.msg.len);
    if (m.failed || k->err.msg.failed) {
        cp_buf_free(&m);
        CP_OOM(err);
        return CP_INTERNAL;
    }
    cp_fail_text(err, CP_INVALID_INPUT, (const char *)m.data, m.len);
    cp_buf_free(&m);
    return CP_INVALID_INPUT;
}

static int cancelled(jconv *c, cp_error *err) {
    (void)c;
    cp_fail(err, CP_CANCELLED, "conversion cancelled");
    return CP_CANCELLED;
}

/* Why the conversion was aborted: an internal failure of a task, or cancellation. */
static int aborted(jconv *c, cp_error *err) {
    cp_pool_lock();
    int internal = c->internal;
    if (internal) cp_error_copy(err, &c->internal_err);
    cp_pool_unlock();
    return internal ? (err->code != CP_OK ? err->code : CP_INTERNAL) : cancelled(c, err);
}

/* Waits for chunk k's current task. Returns CP_OK, or the conversion's failure: k's own error comes first, since
   every earlier chunk succeeded. */
static int wait_chunk(jconv *c, jchunk *k, cp_error *err) {
    cp_pool_lock();
    while (!k->done && !LOAD_INT(&c->abort)) wait_some(c);
    int done = k->done;
    cp_pool_unlock();
    if (done && k->err.code != CP_OK) return report(c, k, err);
    if (LOAD_INT(&c->abort)) return aborted(c, err);
    return CP_OK;
}

static int host_write(jconv *c, const uint8_t *data, size_t n, cp_error *err) {
    if (n && c->host->write(c->host->context, data, n) != 0) {
        cp_fail(err, CP_INTERNAL, "the host could not write the Parquet output");
        return CP_INTERNAL;
    }
    c->written += n;
    return CP_OK;
}

static int write_magic(jconv *c, cp_error *err) {
    if (c->magic) return CP_OK;
    int rc = host_write(c, (const uint8_t *)"PAR1", 4, err);
    if (rc == CP_OK) c->magic = 1;
    return rc;
}

static void free_chunk_build(jconv *c, jchunk *k) {
    if (k->cols) {
        for (size_t l = 0; l < c->nleaves; l++) cp_column_free(&k->cols[l]);
        free(k->cols);
        k->cols = NULL;
    }
    cp_arena_free(&k->arena);
    if (k->out) {
        for (size_t l = 0; l < c->nleaves; l++) cp_buf_free(&k->out[l]);
        free(k->out);
        k->out = NULL;
    }
    free(k->bounds);
    free(k->starts);
    free(k->meta);
    k->bounds = NULL;
    k->starts = NULL;
    k->meta = NULL;
    k->nbounds = k->bounds_cap = 0;
}

/* Queues the encoding of a built chunk: one task per leaf. */
static int queue_encoding(jconv *c, jchunk *k, cp_error *err) {
    size_t n = c->nleaves, groups = k->ngroups;
    k->encoding = 1;
    if (groups == 0) {
        for (size_t l = 0; l < n; l++) cp_column_free(&k->cols[l]);
        k->encoded = 1;
        return CP_OK;
    }
    k->out = (cp_buf *)calloc(n, sizeof(cp_buf));
    k->starts = (size_t *)cp_alloc_array(n * (groups + 1), sizeof(size_t));
    k->meta = (cp_chunk_meta *)cp_alloc_array(n * groups, sizeof(cp_chunk_meta));
    if (!k->out || !k->starts || !k->meta) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    k->next_leaf = 0;
    k->encode_left = n;
    for (size_t l = 0; l < n; l++) {
        if (cp_job_submit(c->job, (uint64_t)k->index << 1, encode_task, (uint64_t)k->index) != 0) {
            /* the tasks queued so far run; the rest never will */
            cp_pool_lock();
            k->encode_left -= n - l;
            cp_pool_unlock();
            STORE_INT(&c->abort, 1);
            CP_OOM(err);
            return CP_INTERNAL;
        }
    }
    return CP_OK;
}

/* Writes an encoded chunk's row groups. */
static int write_chunk(jconv *c, jchunk *k, cp_error *err) {
    size_t n = c->nleaves, groups = k->ngroups;
    if (groups == 0) return CP_OK;
    int rc = write_magic(c, err);
    if (rc != CP_OK) return rc;
    cp_rowgroup_meta *grown =
        (cp_rowgroup_meta *)cp_grow_array(c->meta_groups, &c->meta_cap, c->nmeta + groups, sizeof(cp_rowgroup_meta));
    if (!grown) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    c->meta_groups = grown;
    for (size_t g = 0; g < groups; g++) {
        cp_rowgroup_meta rg;
        memset(&rg, 0, sizeof rg);
        size_t first = g * c->max_rows;
        rg.rows = (int64_t)(k->records - first < c->max_rows ? k->records - first : c->max_rows);
        rg.offset = (int64_t)c->written;
        rg.columns = (cp_chunk_meta *)calloc(n, sizeof(cp_chunk_meta));
        if (!rg.columns) {
            CP_OOM(err);
            return CP_INTERNAL;
        }
        for (size_t l = 0; l < n; l++) {
            size_t a = k->starts[l * (groups + 1) + g], b = k->starts[l * (groups + 1) + g + 1];
            cp_chunk_meta m = k->meta[l * groups + g];
            int64_t shift = (int64_t)c->written - (int64_t)a;
            if (m.dictionary_offset >= 0) m.dictionary_offset += shift;
            m.data_offset += shift;
            rg.columns[l] = m;
            rg.compressed += m.compressed;
            rg.uncompressed += m.uncompressed;
            if (host_write(c, k->out[l].data + a, b - a, err) != CP_OK) {
                free(rg.columns);
                return CP_INTERNAL;
            }
        }
        c->meta_groups[c->nmeta++] = rg;
        c->total_rows += rg.rows;
    }
    return CP_OK;
}

/* The build: chunks parsed into columns on the pool, at most `window` at a time, encoded and written in order. */
static int build_all(jconv *c, cp_error *err) {
    size_t window = (size_t)(c->workers > 0 ? c->workers : 1) + 2, queued = 0;
    for (size_t w = 0; w < c->nchunks; w++) {
        jchunk *k = &c->chunks[w];
        for (;;) {
            while (queued < c->nchunks && queued < w + window) {
                jchunk *q = &c->chunks[queued];
                cp_pool_lock();
                q->done = 0;
                cp_pool_unlock();
                if (cp_job_submit(c->job, ((uint64_t)q->index << 1) | 1u, build_task, (uint64_t)q->index) != 0) {
                    STORE_INT(&c->abort, 1);
                    CP_OOM(err);
                    return CP_INTERNAL;
                }
                queued++;
            }
            /* encode every chunk built so far that can still matter */
            for (size_t i = w; i < queued; i++) {
                jchunk *x = &c->chunks[i];
                cp_pool_lock();
                int ready = x->done && x->err.code == CP_OK && !x->encoding && c->fail_index > i;
                cp_pool_unlock();
                if (ready) {
                    int rc = queue_encoding(c, x, err);
                    if (rc != CP_OK) return rc;
                }
            }
            cp_pool_lock();
            int done = k->done, failed = k->done && k->err.code != CP_OK, encoded = k->encoded;
            if (!failed && !(done && encoded) && !LOAD_INT(&c->abort)) wait_some(c);
            cp_pool_unlock();
            if (failed) return report(c, k, err);
            if (LOAD_INT(&c->abort)) return aborted(c, err);
            if (done && encoded) break;
        }
        int rc = write_chunk(c, k, err);
        free_chunk_build(c, k);
        if (rc != CP_OK) return rc;
    }
    return CP_OK;
}

/* Inference: every chunk on the pool, the shapes merged in order. */
static int infer_all(jconv *c, cp_error *err) {
    for (size_t i = 0; i < c->nchunks; i++) {
        if (cp_job_submit(c->job, (uint64_t)i << 1, infer_task, (uint64_t)i) != 0) {
            STORE_INT(&c->abort, 1);
            CP_OOM(err);
            return CP_INTERNAL;
        }
    }
    c->root = node_new();
    if (!c->root) {
        STORE_INT(&c->abort, 1);
        CP_OOM(err);
        return CP_INTERNAL;
    }
    for (size_t i = 0; i < c->nchunks; i++) {
        jchunk *k = &c->chunks[i];
        int rc = wait_chunk(c, k, err);
        if (rc == CP_OK && !k->node) rc = aborted(c, err); /* stopped early: never expected */
        if (rc != CP_OK) {
            STORE_INT(&c->abort, 1);
            return rc;
        }
        if (node_merge(c->root, k->node)) {
            STORE_INT(&c->abort, 1);
            CP_OOM(err);
            return CP_INTERNAL;
        }
        node_free(k->node);
        k->node = NULL;
    }
    return CP_OK;
}

/* Leaves, levels and struct numbering, depth first. */
static void assign(jconv *c, jtype *t, int def, int rep) {
    t->def = def;
    t->rep = rep;
    t->leaf = c->nleaves;
    if (t->kind == JT_SCALAR) {
        if (c->leaves) c->leaves[c->nleaves] = t;
        c->nleaves++;
    } else if (t->kind == JT_STRUCT) {
        t->sid = c->nstructs++;
        t->fid = c->nfields;
        c->nfields += t->nfields;
        for (size_t i = 0; i < t->nfields; i++) assign(c, t->fields[i].type, def + 1, rep);
    } else {
        assign(c, t->item, def + 2, rep + 1);
    }
    t->nleaves = c->nleaves - t->leaf;
}

static size_t count_elems(const jtype *t) {
    if (t->kind == JT_SCALAR) return 1;
    if (t->kind == JT_LIST) return 2 + count_elems(t->item);
    size_t n = 1;
    for (size_t i = 0; i < t->nfields; i++) n += count_elems(t->fields[i].type);
    return n;
}

static void put_elems(const jtype *t, const uint8_t *name, size_t len, cp_schema_elem *e, size_t *n) {
    cp_schema_elem *x = &e[(*n)++];
    x->name = name;
    x->name_len = len;
    x->repetition = 1;
    x->list = 0;
    if (t->kind == JT_SCALAR) {
        x->children = -1;
    } else if (t->kind == JT_LIST) {
        x->children = 1;
        x->list = 1;
        cp_schema_elem *rep = &e[(*n)++];
        rep->name = (const uint8_t *)"list";
        rep->name_len = 4;
        rep->repetition = 2;
        rep->children = 1;
        rep->list = 0;
        put_elems(t->item, (const uint8_t *)"element", 7, e, n);
    } else {
        x->children = (int)t->nfields;
        for (size_t i = 0; i < t->nfields; i++) put_elems(t->fields[i].type, t->fields[i].name, t->fields[i].len, e, n);
    }
}

static int write_footer(jconv *c, cp_error *err) {
    const jtype *r = c->record;
    size_t nelems = 0;
    for (size_t i = 0; i < r->nfields; i++) nelems += count_elems(r->fields[i].type);
    cp_schema_elem *elems = (cp_schema_elem *)cp_alloc_array(nelems ? nelems : 1, sizeof(cp_schema_elem));
    if (!elems) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    size_t n = 0;
    for (size_t i = 0; i < r->nfields; i++) put_elems(r->fields[i].type, r->fields[i].name, r->fields[i].len, elems, &n);
    cp_buf footer = {0};
    int frc = cp_write_footer_tree(&footer, elems, n, r->nfields, c->leaf_cols, c->nleaves, c->meta_groups, c->nmeta,
                                   c->total_rows);
    free(elems);
    int rc = frc != 0 ? CP_INTERNAL : host_write(c, footer.data, footer.len, err);
    if (frc != 0) CP_OOM(err);
    cp_buf_free(&footer);
    return rc;
}

static void columns_json(const jconv *c, cp_buf *b) {
    cp_buf type = {0};
    cp_buf_byte(b, '[');
    for (size_t i = 0; i < c->record->nfields; i++) {
        const jtfield *f = &c->record->fields[i];
        if (i) cp_buf_byte(b, ',');
        cp_buf_put(b, "{\"name\":", 8);
        cp_json_str(b, f->name, f->len);
        cp_buf_put(b, ",\"type\":", 8);
        type.len = 0;
        type_name(&type, f->type);
        if (type.failed) b->failed = 1;
        cp_json_str(b, type.data ? type.data : (const uint8_t *)"", type.len);
        cp_buf_byte(b, '}');
    }
    cp_buf_byte(b, ']');
    cp_buf_free(&type);
}

/* The schema: inferred from every record, or declared. */
static int settle_types(jconv *c, cp_error *err) {
    const cp_options *o = c->options;
    if (o->schema_count > 0) {
        jtype *t = (jtype *)calloc(1, sizeof(jtype));
        if (!t || !(t->fields = (jtfield *)calloc((size_t)o->schema_count, sizeof(jtfield)))) {
            free(t);
            CP_OOM(err);
            return CP_INTERNAL;
        }
        t->kind = JT_STRUCT;
        c->record = t;
        for (int32_t i = 0; i < o->schema_count; i++) {
            const cp_column_spec *s = &o->schema[i];
            cp_type ty = {s->kind, s->kind == CP_DECIMAL ? s->precision : 0, s->kind == CP_DECIMAL ? s->scale : 0};
            jtype *f = type_scalar(ty);
            if (!f) {
                CP_OOM(err);
                return CP_INTERNAL;
            }
            t->fields[i].name = (const uint8_t *)s->name;
            t->fields[i].len = strlen(s->name);
            t->fields[i].type = f;
            t->nfields = (size_t)i + 1;
        }
        if (type_index(t)) {
            CP_OOM(err);
            return CP_INTERNAL;
        }
    } else {
        int rc = infer_all(c, err);
        if (rc != CP_OK) return rc;
        if (c->root->nfields == 0) {
            cp_fail(err, CP_INVALID_INPUT,
                    "the JSON has no fields to infer columns from (an empty array or only empty objects); send "
                    "X-Parquet-Schema");
            return CP_INVALID_INPUT;
        }
        tctx x = {{0}, err};
        c->record = struct_of(&x, c->root);
        cp_buf_free(&x.path);
        if (!c->record) return err->code != CP_OK ? err->code : CP_INTERNAL;
    }
    assign(c, c->record, 0, 0); /* counts */
    c->leaves = (jtype **)cp_alloc_array(c->nleaves ? c->nleaves : 1, sizeof(jtype *));
    c->leaf_cols = (cp_column *)calloc(c->nleaves ? c->nleaves : 1, sizeof(cp_column));
    if (!c->leaves || !c->leaf_cols) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    c->nleaves = c->nstructs = c->nfields = 0;
    assign(c, c->record, 0, 0);
    for (size_t l = 0; l < c->nleaves; l++) {
        const jtype *t = c->leaves[l];
        if (t->def > MAX_LEVEL) {
            cp_fail(err, CP_INVALID_INPUT,
                    "the JSON nests lists and objects too deeply for Parquet readers (more than %d levels)", MAX_LEVEL);
            return CP_INVALID_INPUT;
        }
        cp_column *col = &c->leaf_cols[l];
        col->type = t->scalar;
        col->physical = cp_physical_of(t->scalar, &col->flba_length);
        col->max_def = t->def;
        col->max_rep = t->rep;
    }
    return CP_OK;
}

/* Where the records are: inside a top-level array, or the whole input. */
static int layout(jconv *c, cp_error *err) {
    size_t s = 0, e = c->len;
    while (s < c->len && is_ws(c->bytes[s])) s++;
    if (s == c->len) {
        cp_fail(err, CP_INVALID_INPUT, "the upload is empty");
        return CP_INVALID_INPUT;
    }
    if (c->bytes[s] == '[') {
        while (e > 0 && is_ws(c->bytes[e - 1])) e--;
        if (c->bytes[e - 1] != ']' || e - 1 == s) {
            cp_fail(err, CP_INVALID_INPUT, "a JSON array upload must end with ']'");
            return CP_INVALID_INPUT;
        }
        c->start = s + 1;
        c->end = e - 1;
        c->array = 1;
        return CP_OK;
    }
    if (c->bytes[s] == '{') {
        c->start = s;
        c->end = c->len;
        c->array = 0;
        return CP_OK;
    }
    cp_fail(err, CP_INVALID_INPUT, "expected a JSON array of objects or one object per line");
    return CP_INVALID_INPUT;
}

/* The chunk boundaries (the first is the records' start, the last their end), from the blocks' summaries when
   `target` is non-zero: the Rust engine's rule, a top-level record's end at least `target` bytes after the previous
   boundary. */
static int find_bounds(jconv *c, size_t target, size_t **out, size_t *count) {
    size_t cap = 2, nb = 0;
    size_t *bounds = (size_t *)cp_alloc_array(cap, sizeof(size_t));
    if (!bounds) return -1;
    bounds[nb++] = c->start;
    if (target) {
        int in = 0;
        int64_t depth = 0;
        for (size_t j = 0; j < c->nblocks; j++) {
            c->in_at[j] = (uint8_t)in;
            c->depth_at[j] = depth;
            depth += in ? c->delta_in[j] : c->delta_out[j];
            in ^= c->odd[j];
        }
        size_t next = c->start + target;
        while (next - 1 < c->end) {
            size_t b = record_end(c, next - 1);
            if (b == SIZE_MAX) break;
            size_t *grown = (size_t *)cp_grow_array(bounds, &cap, nb + 2, sizeof(size_t));
            if (!grown) {
                free(bounds);
                return -1;
            }
            bounds = grown;
            bounds[nb++] = b;
            if (c->end - b <= target) break;
            next = b + target;
        }
    }
    bounds[nb++] = c->end;
    *out = bounds;
    *count = nb;
    return 0;
}

#ifdef CP_TESTING
/* The boundaries the block scan finds in data[start, end), serially, for tests. Returns their count (at most cap). */
size_t cp_testing_json_bounds(const uint8_t *data, size_t start, size_t end, size_t target, size_t block, size_t *out,
                              size_t cap) {
    jconv c;
    memset(&c, 0, sizeof c);
    c.bytes = data;
    c.len = end;
    c.start = start;
    c.end = end;
    c.block = block;
    c.nblocks = (end - start + block - 1) / block;
    size_t n = c.nblocks ? c.nblocks : 1, *bounds = NULL, nb = 0;
    c.odd = (uint8_t *)malloc(n);
    c.in_at = (uint8_t *)malloc(n);
    c.delta_out = (int64_t *)cp_alloc_array(n, sizeof(int64_t));
    c.delta_in = (int64_t *)cp_alloc_array(n, sizeof(int64_t));
    c.depth_at = (int64_t *)cp_alloc_array(n, sizeof(int64_t));
    if (c.odd && c.in_at && c.delta_out && c.delta_in && c.depth_at) {
        for (size_t j = 0; j < c.nblocks; j++) scan_block(&c, j);
        if (find_bounds(&c, end - start > target ? target : 0, &bounds, &nb) == 0) {
            for (size_t i = 0; i < nb && i < cap; i++) out[i] = bounds[i];
        }
    }
    free(bounds);
    free(c.odd);
    free(c.in_at);
    free(c.delta_out);
    free(c.delta_in);
    free(c.depth_at);
    return nb < cap ? nb : cap;
}
#endif

/* UTF-8, then the layout, then the chunks. */
static int cut(jconv *c, cp_error *err) {
    size_t threads = c->workers > 0 ? (size_t)c->workers : 1, target = c->len / (threads * 2);
    if (target < ((size_t)1 << 20)) target = (size_t)1 << 20;
    if (target > ((size_t)16 << 20)) target = (size_t)16 << 20;
#ifdef CP_TESTING
    if (cp_testing_json_target) target = cp_testing_json_target;
#endif
    cp_error lay = CP_ERROR_INIT;
    int lrc = layout(c, &lay);
    int split = lrc == CP_OK && c->end - c->start > target;
    c->block = (size_t)64 << 10;
#ifdef CP_TESTING
    if (cp_testing_json_block) c->block = cp_testing_json_block;
#endif
    c->nblocks = split ? (c->end - c->start + c->block - 1) / c->block : 0;
    size_t span = c->block * 16;
    c->scan_tasks = (c->len + span - 1) / span;
    c->utf8_bad = (size_t *)cp_alloc_array(c->scan_tasks ? c->scan_tasks : 1, sizeof(size_t));
    if (c->nblocks) {
        c->odd = (uint8_t *)malloc(c->nblocks);
        c->in_at = (uint8_t *)malloc(c->nblocks);
        c->delta_out = (int64_t *)cp_alloc_array(c->nblocks, sizeof(int64_t));
        c->delta_in = (int64_t *)cp_alloc_array(c->nblocks, sizeof(int64_t));
        c->depth_at = (int64_t *)cp_alloc_array(c->nblocks, sizeof(int64_t));
    }
    if (!c->utf8_bad || (c->nblocks && (!c->odd || !c->in_at || !c->delta_out || !c->delta_in || !c->depth_at))) {
        cp_error_free(&lay);
        CP_OOM(err);
        return CP_INTERNAL;
    }
    /* blocks are numbered from the records' start, tasks from the input's: task t scans blocks [16t, 16t + 16) */
    c->scan_left = c->scan_tasks;
    for (size_t t = 0; t < c->scan_tasks; t++) {
        if (cp_job_submit(c->job, 0, scan_task, (uint64_t)t) != 0) {
            cp_pool_lock();
            c->scan_left -= c->scan_tasks - t;
            cp_pool_unlock();
            STORE_INT(&c->abort, 1);
            break;
        }
    }
    cp_pool_lock();
    while (c->scan_left > 0) wait_some(c);
    cp_pool_unlock();
    if (LOAD_INT(&c->abort)) {
        cp_error_free(&lay);
        if (cp_poll_cancel(&c->cancel)) return cancelled(c, err);
        CP_OOM(err);
        return CP_INTERNAL;
    }
    for (size_t t = 0; t < c->scan_tasks; t++) {
        if (c->utf8_bad[t] != SIZE_MAX) {
            size_t valid = c->utf8_bad[t];
            cp_error_free(&lay);
            cp_fail(err, CP_INVALID_INPUT, "the JSON is not valid UTF-8 at line %zu (byte %zu)", line_of(c, valid), valid);
            return CP_INVALID_INPUT;
        }
    }
    if (lrc != CP_OK) {
        cp_error_move(err, &lay);
        return lrc;
    }
    size_t *bounds, nb;
    if (find_bounds(c, split ? target : 0, &bounds, &nb)) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    c->nchunks = nb - 1;
    c->chunks = (jchunk *)calloc(c->nchunks, sizeof(jchunk));
    if (!c->chunks) {
        free(bounds);
        CP_OOM(err);
        return CP_INTERNAL;
    }
    for (size_t i = 0; i < c->nchunks; i++) {
        c->chunks[i].index = i;
        c->chunks[i].start = bounds[i];
        c->chunks[i].end = bounds[i + 1];
    }
    free(bounds);
    return CP_OK;
}

static int run(jconv *c, cp_error *err, cp_buf *summary) {
    int rc = cut(c, err);
    if (rc == CP_OK) rc = settle_types(c, err);
    if (rc != CP_OK) return rc;
    int64_t rows = 0;
    int inferred = c->options->schema_count == 0;
    for (size_t i = 0; i < c->nchunks; i++) rows += (int64_t)c->chunks[i].records;
    cp_buf columns = {0};
    columns_json(c, &columns);
    cp_buf_byte(&columns, 0);
    if (columns.failed) {
        cp_buf_free(&columns);
        CP_OOM(err);
        return CP_INTERNAL;
    }
    /* with inferred types every record parsed and every value fits, so the output streams from the start */
    if (inferred && c->host->begin && c->host->begin(c->host->context, (const char *)columns.data, rows) != 0) {
        cp_buf_free(&columns);
        cp_fail(err, CP_INTERNAL, "the host stopped the conversion");
        return CP_INTERNAL;
    }
    rc = build_all(c, err);
    if (rc == CP_OK && cp_poll_cancel(&c->cancel)) rc = cancelled(c, err);
    if (rc == CP_OK) rc = write_magic(c, err);
    if (rc == CP_OK && !inferred && c->host->begin &&
        c->host->begin(c->host->context, (const char *)columns.data, c->total_rows) != 0) {
        cp_fail(err, CP_INTERNAL, "the host stopped the conversion");
        rc = CP_INTERNAL;
    }
    if (rc == CP_OK) rc = write_footer(c, err);
    if (rc == CP_OK) {
        char number[96];
        int n = snprintf(number, sizeof number, "{\"rows\":%lld,\"rowGroups\":%zu,\"columns\":",
                         (long long)c->total_rows, c->nmeta);
        cp_buf_put(summary, number, (size_t)n);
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

static void free_conv(jconv *c) {
    if (!c) return;
    STORE_INT(&c->abort, 1);
    cp_job_destroy(c->job); /* first: no task may still be using anything */
    if (c->chunks) {
        for (size_t i = 0; i < c->nchunks; i++) {
            free_chunk_build(c, &c->chunks[i]);
            node_free(c->chunks[i].node);
            cp_buf_free(&c->chunks[i].err.msg);
        }
        free(c->chunks);
    }
    node_free(c->root);
    type_free(c->record);
    free(c->leaves);
    free(c->leaf_cols);
    if (c->encoders) {
        for (int k = 0; k < (c->workers > 0 ? c->workers : 1); k++) cp_encoder_free(&c->encoders[k]);
        free(c->encoders);
    }
    free(c->odd);
    free(c->in_at);
    free(c->delta_out);
    free(c->delta_in);
    free(c->depth_at);
    free(c->utf8_bad);
    for (size_t g = 0; g < c->nmeta; g++) free(c->meta_groups[g].columns);
    free(c->meta_groups);
    cp_error_free(&c->internal_err);
    free(c);
}

CP_EXPORT int32_t CP_CALL cp_convert_json(const uint8_t *data, uint64_t length, const cp_options *options,
                                          const cp_host *host, char *message, size_t message_capacity) {
    cp_error err = CP_ERROR_INIT;
    cp_buf summary = {0};
    jconv *c = NULL;
    int rc = CP_OK;
    if (cp_validate_options(options, 1, &err)) {
        rc = CP_BAD_OPTIONS;
    } else if (host == NULL || host->struct_size < (int32_t)sizeof(cp_host) || host->write == NULL) {
        cp_fail(&err, CP_BAD_OPTIONS, "missing or incompatible host callbacks");
        rc = CP_BAD_OPTIONS;
    } else if (length > (uint64_t)SIZE_MAX) {
        cp_fail(&err, CP_INVALID_INPUT, "the upload is too large for this process");
        rc = CP_INVALID_INPUT;
    } else if (length > 0 && data == NULL) {
        cp_fail(&err, CP_BAD_OPTIONS, "missing input");
        rc = CP_BAD_OPTIONS;
    } else if (!(c = (jconv *)calloc(1, sizeof(jconv)))) {
        CP_OOM(&err);
        rc = CP_INTERNAL;
    } else {
        c->bytes = data;
        c->len = (size_t)length;
        if (c->len >= 3 && data[0] == 0xEF && data[1] == 0xBB && data[2] == 0xBF) {
            c->bytes += 3;
            c->len -= 3;
        }
        c->level = options->zstd_level;
        c->max_rows = options->max_row_group_rows > 0 ? (size_t)options->max_row_group_rows : CP_DEFAULT_ROW_GROUP_ROWS;
        c->options = options;
        c->host = host;
        c->cancel.fn = host->is_cancelled;
        c->cancel.context = host->context;
        c->last_poll = cp_now_ms();
        c->fail_index = SIZE_MAX;
        c->job = cp_job_create(c, options->threads);
        c->workers = cp_pool_workers();
        c->encoders = (cp_encoder *)calloc((size_t)(c->workers > 0 ? c->workers : 1), sizeof(cp_encoder));
        if (!c->job || !c->encoders) {
            CP_OOM(&err);
            rc = CP_INTERNAL;
        } else if (cp_poll_cancel(&c->cancel)) {
            rc = cancelled(c, &err);
        } else {
            rc = run(c, &err, &summary);
        }
    }
    if (rc == CP_OK) {
        if (summary.len < message_capacity) {
            cp_set_message(message, message_capacity, (const char *)summary.data, summary.len);
        } else { /* thousands of columns: leave "columns" out rather than truncate the JSON */
            char compact[96];
            int n = snprintf(compact, sizeof compact, "{\"rows\":%lld,\"rowGroups\":%zu}", (long long)c->total_rows,
                             c->nmeta);
            cp_set_message(message, message_capacity, compact, n > 0 ? (size_t)n : 0);
        }
    } else {
        if (err.code == CP_OK) cp_fail(&err, rc, "conversion failed");
        const char *text = cp_error_text(&err);
        cp_set_message(message, message_capacity, text, strlen(text));
    }
    free_conv(c);
    cp_buf_free(&summary);
    cp_error_free(&err);
    return rc;
}
