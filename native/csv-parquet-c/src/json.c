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
 * A conversion is a session fed while the input arrives (cp_convert_json feeds it once). The input is cut into chunks
 * at top-level record ends with the Rust engine's rule, found by a structural scan whose blocks are summarised in
 * parallel; the cuts depend only on the bytes, never on how they arrived. Inference parses every chunk on the pool and
 * merges the shapes in order; the build parses every chunk again and shreds it into leaf columns, which are encoded
 * column by column and written in order. A chunk's records make its row groups. With an exact schema, or an expected
 * one (types remembered from an earlier upload), chunks are built and written while the input arrives; expected types
 * are kept only if inference over every record gives the same ones. The error reported is always the one a serial
 * parse of the whole input meets first, whatever the chunking: invalid UTF-8 anywhere, then the layout, then the
 * earliest chunk's error.
 */
#include "typed.h"

#if defined(__SSE2__) || defined(_M_X64)
#include <emmintrin.h>
#define JS_SSE2 1
#endif

#define MAX_DEPTH 512
#define MAX_LEVEL 255 /* levels are bytes; DuckDB reads them as bytes too */
enum { K_OBJECT = 1, K_ARRAY = 2, K_STRING = 4, K_BOOL = 8, K_NUMBER = 16 };

#ifdef CP_TESTING
size_t cp_testing_json_target; /* non-zero: chunk size in bytes, for tests only */
size_t cp_testing_json_block;  /* non-zero: structural scan block in bytes (a multiple of 64), for tests only */
size_t cp_testing_json_walks;  /* chunk walks so far, for tests only */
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
        node->kinds |= K_STRING;
        if (read_string(r, &s, &n, &decoded)) return -1;
        cp_infer_json_string(&node->scalar, s, n);
        return 0;
    case 't':
        if (literal(r, "true", 4)) return -1;
        node->kinds |= K_BOOL;
        cp_infer_json_bool(&node->scalar);
        return 0;
    case 'f':
        if (literal(r, "false", 5)) return -1;
        node->kinds |= K_BOOL;
        cp_infer_json_bool(&node->scalar);
        return 0;
    case 'n': return literal(r, "null", 4);
    case -1: return fail(r, r->pos, "expected a value");
    default: {
        size_t start = r->pos;
        if (number(r)) return -1;
        node->kinds |= K_NUMBER;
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
enum { SK_TEXT = 0, SK_BOOL, SK_NUMBER, SK_TEMPORAL, SK_RAW_JSON };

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
CP_ALWAYS_INLINE size_t type_find(const jtype *t, const uint8_t *key, size_t len, size_t *hint) {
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
    int mixed = (n->kinds & (n->kinds - 1)) != 0;
    t = type_scalar(mixed ? varchar : cp_infer_finish(&n->scalar));
    if (!t) CP_OOM(x->err);
    else if (mixed && (n->kinds & K_STRING)) t->skind = SK_RAW_JSON;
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
 * Declared types: an exact schema's scalar columns, or an expected schema's types named as the summaries name them.
 * ------------------------------------------------------------------------------------------------------------- */
#define TYPE_NESTING 300 /* STRUCT and list levels a declared type may have: more never passes the level check */

static const struct {
    const char *name;
    int kind;
} scalar_names[] = {{"VARCHAR", CP_VARCHAR},         {"BOOLEAN", CP_BOOLEAN},     {"TINYINT", CP_TINYINT},
                    {"SMALLINT", CP_SMALLINT},       {"INTEGER", CP_INTEGER},     {"BIGINT", CP_BIGINT},
                    {"FLOAT", CP_FLOAT},             {"DOUBLE", CP_DOUBLE},       {"DATE", CP_DATE},
                    {"TIMESTAMP", CP_TIMESTAMP},     {"TIMESTAMP_NS", CP_TIMESTAMP_NS},
                    {"TIMESTAMPTZ", CP_TIMESTAMPTZ}, {"TIME", CP_TIME}};

typedef struct tparse {
    const char *p, *end;
    cp_arena *names; /* the struct field names, unquoted */
    int nesting;
    int oom;
} tparse;

static int tp_take(tparse *s, const char *text, size_t n) {
    if ((size_t)(s->end - s->p) < n || memcmp(s->p, text, n) != 0) return 0;
    s->p += n;
    return 1;
}
#define TP_TAKE(s, literal) tp_take((s), (literal), sizeof(literal) - 1)

/* A number from 0 to 99 as %d writes it. */
static int tp_int(tparse *s, int *out) {
    int v = 0, n = 0;
    while (s->p < s->end && *s->p >= '0' && *s->p <= '9') {
        if (++n > 2 || (n == 2 && v == 0)) return 0;
        v = v * 10 + (*s->p++ - '0');
    }
    *out = v;
    return n > 0;
}

/* Whether two fields of struct t differ only in case (inference never gives such a struct). -1: out of memory. */
static int name_clash(const jtype *t) {
    size_t want = 16;
    while (want < t->nfields * 2) want <<= 1;
    uint32_t *seen = (uint32_t *)calloc(want, sizeof(uint32_t));
    if (!seen) return -1;
    int clash = 0;
    for (size_t i = 0; i < t->nfields && !clash; i++) {
        const jtfield *f = &t->fields[i];
        size_t slot = (size_t)hash_lower(f->name, f->len) & (want - 1);
        for (; seen[slot]; slot = (slot + 1) & (want - 1)) {
            const jtfield *g = &t->fields[seen[slot] - 1];
            if (same_lower(g->name, g->len, f->name, f->len)) {
                clash = 1;
                break;
            }
        }
        seen[slot] = (uint32_t)(i + 1);
    }
    free(seen);
    return clash;
}

static jtype *tp_type(tparse *s);

/* STRUCT("name" TYPE, ...) after its opening parenthesis; a quote in a name is doubled. */
static jtype *tp_struct(tparse *s) {
    jtype *t = (jtype *)calloc(1, sizeof(jtype));
    size_t cap = 0;
    if (!t) {
        s->oom = 1;
        return NULL;
    }
    t->kind = JT_STRUCT;
    do {
        if (!TP_TAKE(s, "\"")) goto bad;
        const char *q = s->p;
        size_t n = 0;
        for (;; q++, n++) {
            if (q >= s->end) goto bad;
            if (*q == '"') {
                if (q + 1 < s->end && q[1] == '"') q++;
                else break;
            }
        }
        if (n == 0) goto bad;
        uint8_t *name = cp_arena_alloc(s->names, n);
        if (!name) {
            s->oom = 1;
            goto bad;
        }
        for (size_t k = 0; s->p < q; s->p++) {
            name[k++] = (uint8_t)*s->p;
            if (*s->p == '"') s->p++;
        }
        s->p = q + 1;
        if (!TP_TAKE(s, " ")) goto bad;
        jtype *ft = tp_type(s);
        if (!ft) goto bad;
        jtfield *grown = (jtfield *)cp_grow_array(t->fields, &cap, t->nfields + 1, sizeof(jtfield));
        if (!grown) {
            type_free(ft);
            s->oom = 1;
            goto bad;
        }
        t->fields = grown;
        memset(&t->fields[t->nfields], 0, sizeof(jtfield));
        t->fields[t->nfields].name = name;
        t->fields[t->nfields].len = n;
        t->fields[t->nfields].type = ft;
        t->nfields++;
    } while (TP_TAKE(s, ", "));
    if (!TP_TAKE(s, ")")) goto bad;
    int clash = name_clash(t);
    if (clash < 0 || (clash == 0 && type_index(t))) {
        s->oom = 1;
        goto bad;
    }
    if (clash) goto bad;
    return t;
bad:
    type_free(t);
    return NULL;
}

static jtype *tp_type(tparse *s) {
    int levels = 1;
    jtype *t = NULL;
    if (++s->nesting > TYPE_NESTING) goto done;
    if (TP_TAKE(s, "STRUCT(")) {
        t = tp_struct(s);
    } else if (TP_TAKE(s, "DECIMAL(")) {
        int p, sc;
        if (tp_int(s, &p) && TP_TAKE(s, ",") && tp_int(s, &sc) && TP_TAKE(s, ")") && p >= 1 && p <= 38 && sc <= p) {
            cp_type ty = {CP_DECIMAL, p, sc};
            if (!(t = type_scalar(ty))) s->oom = 1;
        }
    } else {
        const char *word = s->p;
        while (s->p < s->end && ((*s->p >= 'A' && *s->p <= 'Z') || *s->p == '_')) s->p++;
        size_t n = (size_t)(s->p - word);
        for (size_t i = 0; i < sizeof scalar_names / sizeof scalar_names[0]; i++) {
            if (strlen(scalar_names[i].name) == n && memcmp(scalar_names[i].name, word, n) == 0) {
                cp_type ty = {scalar_names[i].kind, 0, 0};
                if (!(t = type_scalar(ty))) s->oom = 1;
                break;
            }
        }
    }
    while (t && TP_TAKE(s, "[]")) {
        levels++;
        jtype *list = ++s->nesting > TYPE_NESTING ? NULL : (jtype *)calloc(1, sizeof(jtype));
        if (!list) {
            if (s->nesting <= TYPE_NESTING) s->oom = 1;
            type_free(t);
            t = NULL;
            break;
        }
        list->kind = JT_LIST;
        list->item = t;
        t = list;
    }
done:
    s->nesting -= levels;
    return t;
}

/* The type a summary names, or NULL when the text names none or memory ran out (*oom). */
static jtype *parse_type(const char *text, cp_arena *names, int *oom) {
    tparse s = {text, text + strlen(text), names, 0, 0};
    jtype *t = tp_type(&s);
    if (t && s.p != s.end) {
        type_free(t);
        t = NULL;
    }
    *oom = s.oom;
    return t;
}

static int type_equal(const jtype *a, const jtype *b) {
    if (a->kind != b->kind) return 0;
    if (a->kind == JT_SCALAR)
        return a->skind == b->skind && a->scalar.kind == b->scalar.kind && a->scalar.precision == b->scalar.precision &&
               a->scalar.scale == b->scalar.scale;
    if (a->kind == JT_LIST) return type_equal(a->item, b->item);
    if (a->nfields != b->nfields) return 0;
    for (size_t i = 0; i < a->nfields; i++) {
        const jtfield *f = &a->fields[i], *g = &b->fields[i];
        if (f->len != g->len || memcmp(f->name, g->name, f->len) != 0 || !type_equal(f->type, g->type)) return 0;
    }
    return 1;
}

/* ---------------------------------------------------------------------------------------------------------------
 * The session: the input arrives in pieces (or at once, for cp_convert_json). While it does, the bytes are checked as
 * UTF-8 and their structure summarised; record-aligned chunks are cut exactly where the whole input would cut them;
 * each chunk's shape is inferred, and with a schema (exact, or an expected one) the chunk is converted and written
 * too. The last bytes settle the types, and what remains is converted.
 * ------------------------------------------------------------------------------------------------------------- */
enum { JM_INFER = 0, JM_EXACT, JM_EXPECTED };
enum { LAYOUT_UNKNOWN = 0, LAYOUT_ARRAY, LAYOUT_LINES, LAYOUT_BAD };
enum { BUILD_NONE = 0, BUILD_FEED, BUILD_AFTER }; /* none yet; while the input arrives; after inference */

/* The structure of one scan block for one escape state at its start: whether its unescaped quotes are odd, the
   depth change outside strings when it starts outside (out) or inside (in) one, and whether the next byte is
   escaped. */
typedef struct jsum {
    int64_t out, in;
    uint8_t odd, carry;
} jsum;

typedef struct jchunk {
    size_t index, start, end;
    const uint8_t *bytes; /* the input after any byte-order mark, as passed in the call that found the chunk */
    /* inference */
    int infer_done; /* pool lock */
    jerr ierr;      /* CP_CANCELLED: stopped early */
    size_t infer_records;
    jnode *node;
    /* build */
    int speculative; /* a fused task: built with expected types, which a value that does not fit only disproves */
    size_t expect_rows;
    int build_done; /* pool lock */
    jerr berr;      /* CP_CANCELLED: stopped early */
    size_t records;
    cp_column *cols; /* one per leaf */
    cp_arena arena;  /* decoded VARCHAR values */
    size_t *bounds;  /* row group g of the chunk is entries [bounds[g][l], bounds[g+1][l]) of leaf l: entries, then values */
    size_t nbounds, bounds_cap;
    /* encoding */
    size_t ngroups;
    cp_buf *out;         /* per leaf */
    size_t *starts;      /* per leaf, ngroups + 1 offsets into out */
    cp_chunk_meta *meta; /* per leaf, ngroups */
    size_t next_leaf;    /* pool lock */
    size_t encode_left;  /* pool lock */
    int encoding;
    int encoded; /* pool lock */
} jchunk;

typedef struct jsession {
    cp_session_head head; /* first: CP_FORMAT_JSON, the input, the host, output and failure */
    /* options */
    int level, mode;
    size_t max_rows;
    uint64_t hint;      /* the input's expected length, 0 if unknown: it only sizes the chunks */
    size_t test_target; /* tests: the chunk size */
    size_t target;      /* chunks end at the first record end at least this many bytes after they start */
    size_t block, span; /* structure summaries, and UTF-8 checks (16 blocks) */
    cp_arena names;     /* names of the declared types */

    /* the input (driver only) */
    int bom_known;
    size_t skip;
    const uint8_t *bytes; /* the input after any byte-order mark: every offset below is into it */
    size_t len;

    /* UTF-8 */
    size_t spans_checked;
    size_t utf8_valid; /* bytes [0, utf8_valid) are valid UTF-8 */
    size_t utf8_bad;   /* the first invalid byte, SIZE_MAX if none */

    /* layout */
    int layout;
    size_t lead;       /* leading bytes known to be whitespace */
    size_t start, end; /* the records; end once the input is complete */
    int end_known;
    cp_error layout_err;

    /* structure summaries: block j covers [start + j * block, + block) */
    jsum *sums; /* two per block: for an unescaped and an escaped first byte */
    uint8_t *in_at, *carry_at;
    int64_t *depth_at; /* the state at the start of block j, for j <= nsum */
    size_t nsum, sum_cap;

    /* chunk boundaries */
    size_t *bounds; /* the records' start, then each boundary found */
    size_t nbounds, bounds_cap;
    int bounds_done;
    size_t next;    /* the next boundary follows the first top-level record end at or after next - 1 */
    int seeking;    /* a search stopped where the bytes ran out: */
    size_t seek_w;  /* the word it resumes at, and its state there */
    int64_t seek_depth;
    uint64_t seek_in, seek_carry;
    size_t pending;      /* a record end (one past it) not yet known to lie before the records' end; SIZE_MAX if none */
    size_t confirm_scan; /* arrays: bytes after pending + 1 known to be whitespace */

    /* a batch of scan tasks (the driver waits for all of them) */
    size_t scan_span0, scan_spans, scan_block0, scan_block_end;
    size_t *scan_bad;
    size_t scan_left; /* pool lock */

    /* chunks (driver only, except where noted) */
    jchunk **chunks;
    size_t nchunks, chunks_cap;
    int chunks_done; /* the last chunk exists */
    size_t next_infer, next_merge;
    size_t next_build, next_write;
    int building;     /* BUILD_* */
    int guessing;     /* EXPECTED: the expected types are neither confirmed nor disproved yet */
    size_t failed_chunk; /* the first chunk, in order, whose conversion failed; SIZE_MAX if none */
    int failed_build;    /* ...in its build, not its inference */

    /* types */
    jnode *root;      /* merged shapes */
    jtype *record;    /* the record's fields: declared, or inferred (whose names point into root) */
    jtype **leaves;   /* in depth-first order */
    size_t nleaves, nstructs, nfields;
    cp_column *leaf_cols; /* type, physical type and levels of each leaf (no values) */

    /* the pool */
    int workers;
    cp_encoder *encoders;
    int misfit;         /* atomic: a value does not fit the expected types */
    int drop_build;     /* atomic: builds and encodings stop early, their work is dropped */
    size_t fail_index;  /* pool lock: the earliest chunk whose conversion failed, SIZE_MAX if none */
    size_t build_tasks; /* pool lock: build and encode tasks queued or running */
} jsession;

#define KEY_SCAN 0u
#define KEY_ENCODE(i) ((uint64_t)(i) << 2) /* a chunk's encoding, then its inference, then its build */
#define KEY_INFER(i) (((uint64_t)(i) << 2) | 1u)
#define KEY_BUILD(i) (((uint64_t)(i) << 2) | 2u)

/* True once chunk k's task cannot matter: cancelled, or an earlier chunk failed. */
static int stopped(jsession *c, const jchunk *k) {
    if (LOAD_INT(&c->head.abort)) return 1;
    cp_pool_lock();
    int earlier = c->fail_index < k->index;
    cp_pool_unlock();
    return earlier;
}

/* A finished task's error. Pool lock held. Running out of memory ends the conversion; a JSON error stops only later
   chunks, as the earliest chunk's error is the one reported (a serial parse meets it first). */
static void task_error_locked(jsession *c, const jchunk *k, const jerr *e) {
    if (e->code == CP_INTERNAL) {
        if (!c->head.internal) {
            c->head.internal = 1;
            CP_OOM(&c->head.internal_err);
        }
        STORE_INT(&c->head.abort, 1);
    } else if (e->code == CP_INVALID_INPUT && k->index < c->fail_index) {
        c->fail_index = k->index;
    }
}

/* Visits every record of chunk k (Rust's for_each_record). Returns 0, -1 for an error in r->err, or 1 when stopped. */
typedef int (*record_fn)(void *state, reader *r);

static int each_record(jsession *c, jchunk *k, reader *r, record_fn visit, void *state, size_t *records) {
#ifdef CP_TESTING
    cp_pool_lock();
    cp_testing_json_walks++;
    cp_pool_unlock();
#endif
    int first = k->index == 0, array = c->layout == LAYOUT_ARRAY;
    size_t count = 0;
    for (;;) {
        skip_ws(r);
        if (r->pos >= r->end) {
            if (records) *records = count;
            return 0;
        }
        if (array && !first) {
            if (r->data[r->pos] != ',') return fail(r, r->pos, "expected ',' between records");
            r->pos++;
            skip_ws(r);
        }
        first = 0;
        if (r->pos >= r->end || r->data[r->pos] != '{')
            return fail(r, r->pos, array ? "each array element must be an object" : "expected an object");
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
    jsession *c = (jsession *)ctx;
    jchunk *k = (jchunk *)(uintptr_t)arg;
    if (stopped(c, k)) {
        k->ierr.code = CP_CANCELLED;
    } else {
        reader r = {k->bytes, k->start, k->end, {0}, &k->ierr};
        infer_state s = {node_new(), {0}};
        if (!s.root) {
            jerr_oom(&k->ierr);
        } else {
            int rc = each_record(c, k, &r, infer_record, &s, &k->infer_records);
            if (rc == 0) {
                k->node = s.root;
                s.root = NULL;
            } else if (rc == 1) {
                k->ierr.code = CP_CANCELLED;
            }
        }
        node_free(s.root);
        cp_buf_free(&r.scratch);
    }
    cp_pool_lock();
    task_error_locked(c, k, &k->ierr);
    k->infer_done = 1;
    cp_pool_unlock();
}

/* ---- build tasks: records shredded into leaf columns ---- */
typedef struct bctx {
    jsession *c;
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

CP_ALWAYS_INLINE int text_value(bctx *b, cp_column *col, const uint8_t *s, size_t n, int copy) {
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
    if (t->skind == SK_RAW_JSON) {
        size_t start;
        if (skip_value(r, depth, &start)) return -1;
        if (text_value(b, col, r->data + start, r->pos - start, 0)) return jerr_oom(r->err);
        return push_level(col, rep, t->def) ? jerr_oom(r->err) : 0;
    }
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

static void free_chunk_build(jsession *c, jchunk *k) {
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
    k->ngroups = 0;
}

/* Chunk k's empty columns and the walk's scratch, with the first row group's start noted: false when out of memory. */
static int start_build(bctx *b) {
    jsession *c = b->c;
    jchunk *k = b->k;
    size_t expected = k->expect_rows ? k->expect_rows : (k->end - k->start) / 64 + 16;
    k->records = 0;
    k->cols = (cp_column *)calloc(c->nleaves, sizeof(cp_column));
    b->cols = k->cols;
    b->stamps = (uint64_t *)calloc(c->nfields ? c->nfields : 1, sizeof(uint64_t));
    b->hints = (size_t *)calloc(c->nstructs ? c->nstructs : 1, sizeof(size_t));
    if (!k->cols || !b->stamps || !b->hints) return 0;
    for (size_t l = 0; l < c->nleaves; l++) {
        const cp_column *tpl = &c->leaf_cols[l];
        if (cp_column_init(&k->cols[l], tpl->type, tpl->max_rep ? expected * 2 : expected) != 0) return 0;
        k->cols[l].max_def = tpl->max_def;
        k->cols[l].max_rep = tpl->max_rep;
    }
    return mark_bound(b) == 0;
}

static void build_task(cp_job *job, void *ctx, uint64_t arg, int worker) {
    (void)job;
    (void)worker;
    jsession *c = (jsession *)ctx;
    jchunk *k = (jchunk *)(uintptr_t)arg;
    if (stopped(c, k)) {
        k->berr.code = CP_CANCELLED;
    } else {
        reader r = {k->bytes, k->start, k->end, {0}, &k->berr};
        bctx b = {c, k, NULL, 0, NULL, NULL};
        if (!start_build(&b)) {
            jerr_oom(&k->berr);
        } else {
            int rc = each_record(c, k, &r, build_record, &b, NULL);
            if (rc == 0 && k->records % c->max_rows != 0 && mark_bound(&b)) jerr_oom(&k->berr);
            if (rc == 1) k->berr.code = CP_CANCELLED;
        }
        k->ngroups = k->nbounds ? k->nbounds - 1 : 0;
        free(b.stamps);
        free(b.hints);
        cp_buf_free(&r.scratch);
    }
    cp_pool_lock();
    task_error_locked(c, k, &k->berr);
    k->build_done = 1;
    c->build_tasks--;
    cp_pool_unlock();
}

/* ---- fused tasks: while expected types are unconfirmed, a chunk's shape and its build in one parse ----
   The walk does what observe and append_value do, in one pass over each value: for every record that fits the
   expected types, the shape and the columns are exactly theirs. A record that does not fit, or is not valid JSON, ends
   the build; the chunk is then inferred again on its own, so that its shape and any error are inference's. */
typedef struct fctx {
    bctx b;
    ictx x;
    jnode *root;
    jnode **kids; /* per struct field of the types: the shape of its values, once seen (shapes nest as types do) */
    int building; /* 0 once the expected types are disproved or dropped: only the shape goes on */
    int misfit;   /* the walk failed on a value the expected types do not fit, or on invalid JSON */
} fctx;

static int fuse_value(fctx *f, jnode *node, const jtype *t, reader *r, int rep, int depth);

static int misfit_at(reader *r, size_t at) { return fail(r, at, "a value the expected types do not fit"); }

static int fuse_scalar(fctx *f, jnode *node, const jtype *t, reader *r, int rep, int depth, int next, size_t at) {
    bctx *b = &f->b;
    cp_column *col = &b->cols[t->leaf];
    const char *why, *suffix;
    int rc;
    if (t->skind == SK_RAW_JSON) { /* parsed types have none, but it would be each value's JSON text, observed */
        if (observe(node, r, &f->x, depth)) return -1;
        if (text_value(b, col, r->data + at, r->pos - at, 0)) return jerr_oom(r->err);
        return push_level(col, rep, t->def) ? jerr_oom(r->err) : 0;
    }
    switch (next) {
    case '"': {
        const uint8_t *s;
        size_t n;
        int decoded;
        if (read_string(r, &s, &n, &decoded)) return -1;
        node->kinds |= K_STRING;
        cp_infer_json_string(&node->scalar, s, n);
        if (t->skind == SK_TEXT) {
            if (text_value(b, col, s, n, decoded)) return jerr_oom(r->err);
        } else if ((rc = append_typed(col, s, n, &why, &suffix)) != 0) {
            return rc == -2 ? jerr_oom(r->err) : misfit_at(r, at);
        }
        break;
    }
    case 't':
    case 'f': {
        int v = next == 't';
        if (literal(r, v ? "true" : "false", v ? 4 : 5)) return -1;
        node->kinds |= K_BOOL;
        cp_infer_json_bool(&node->scalar);
        if (t->skind == SK_TEXT) {
            if (text_value(b, col, (const uint8_t *)(v ? "true" : "false"), v ? 4 : 5, 0)) return jerr_oom(r->err);
        } else if (t->skind == SK_BOOL) {
            uint8_t *slot = (uint8_t *)append_slot(col);
            if (!slot) return jerr_oom(r->err);
            *slot = (uint8_t)v;
        } else {
            return misfit_at(r, at);
        }
        break;
    }
    case '{':
    case '[': /* the value's JSON text: its shape is observed as inference would */
        if (t->skind != SK_TEXT) return misfit_at(r, at);
        if (observe(node, r, &f->x, depth)) return -1;
        if (text_value(b, col, r->data + at, r->pos - at, 0)) return jerr_oom(r->err);
        break;
    case -1: return fail(r, at, "expected a value");
    default:
        if (number(r)) return -1;
        node->kinds |= K_NUMBER;
        cp_infer_json_number(&node->scalar, r->data + at, r->pos - at);
        if (t->skind == SK_TEXT) {
            if (text_value(b, col, r->data + at, r->pos - at, 0)) return jerr_oom(r->err);
        } else if (t->skind != SK_NUMBER) {
            return misfit_at(r, at);
        } else if ((rc = append_typed(col, r->data + at, r->pos - at, &why, &suffix)) != 0) {
            return rc == -2 ? jerr_oom(r->err) : misfit_at(r, at);
        }
        break;
    }
    return push_level(col, rep, t->def) ? jerr_oom(r->err) : 0;
}

/* The object at pos into struct t and its shape, node. */
static int fuse_struct(fctx *f, jnode *node, const jtype *t, reader *r, int rep, int depth) {
    bctx *b = &f->b;
    node->kinds |= K_OBJECT;
    r->pos++;
    uint64_t stamp = ++b->stamp;
    uint64_t *stamps = b->stamps + t->fid;
    jnode **kids = f->kids + t->fid;
    if (peek(r) == '}') {
        r->pos++;
    } else {
        for (;;) {
            if (peek(r) != '"') return fail(r, r->pos, "expected a property name");
            size_t *hint = &b->hints[t->sid], i, n;
            const uint8_t *key;
            int decoded;
            if (*hint < t->nfields && t->fields[*hint].plain && key_is(r, t->fields[*hint].name, t->fields[*hint].len)) {
                i = (*hint)++;
                key = t->fields[i].name;
                n = t->fields[i].len;
            } else {
                if (read_string(r, &key, &n, &decoded)) return -1;
                if ((i = type_find(t, key, n, hint)) == SIZE_MAX) return misfit_at(r, r->pos);
            }
            if (stamps[i] == stamp) return fail(r, r->pos, "duplicate key in one object");
            stamps[i] = stamp;
            if (!kids[i]) { /* the field's first value in this chunk */
                jfield *g = node_find(node, key, n);
                if (!g && !(g = node_add(node, key, n))) return jerr_oom(r->err);
                kids[i] = g->node;
            }
            if (peek(r) != ':') return fail(r, r->pos, "expected ':'");
            r->pos++;
            if (fuse_value(f, kids[i], t->fields[i].type, r, rep, depth + 1)) return -1;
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
    for (size_t i = 0; i < t->nfields; i++)
        if (stamps[i] != stamp && append_null(b, t->fields[i].type, rep, t->def)) return jerr_oom(r->err);
    return 0;
}

static int fuse_list(fctx *f, jnode *node, const jtype *t, reader *r, int rep, int depth) {
    node->kinds |= K_ARRAY;
    r->pos++;
    if (!node->item && !(node->item = node_new())) return jerr_oom(r->err);
    size_t count = 0;
    if (peek(r) == ']') {
        r->pos++;
    } else {
        for (;;) {
            if (fuse_value(f, node->item, t->item, r, count ? t->item->rep : rep, depth + 1)) return -1;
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
    if (count == 0 && append_null(&f->b, t->item, rep, t->def)) return jerr_oom(r->err);
    return 0;
}

/* observe and append_value in one: the value at pos into the shape node and the columns of t. */
static int fuse_value(fctx *f, jnode *node, const jtype *t, reader *r, int rep, int depth) {
    if (depth > MAX_DEPTH) return fail(r, r->pos, "JSON nesting is deeper than 512 levels");
    int next = peek(r);
    size_t at = r->pos;
    if (next == 'n') {
        if (literal(r, "null", 4)) return -1;
        return append_null(&f->b, t, rep, t->def - 1) ? jerr_oom(r->err) : 0;
    }
    switch (t->kind) {
    case JT_STRUCT: return next == '{' ? fuse_struct(f, node, t, r, rep, depth) : misfit_at(r, at);
    case JT_LIST: return next == '[' ? fuse_list(f, node, t, r, rep, depth) : misfit_at(r, at);
    default: return fuse_scalar(f, node, t, r, rep, depth, next, at);
    }
}

static int fuse_record(void *state, reader *r) {
    fctx *f = (fctx *)state;
    jsession *c = f->b.c;
    if (f->building && (LOAD_INT(&c->misfit) || LOAD_INT(&c->drop_build))) f->building = 0; /* to be dropped */
    if (!f->building) return observe(f->root, r, &f->x, 0);
    if (fuse_struct(f, f->root, c->record, r, 0, 0)) {
        f->misfit = r->err->code == CP_INVALID_INPUT;
        return -1;
    }
    size_t records = ++f->b.k->records;
    if (records % c->max_rows == 0 && mark_bound(&f->b)) return jerr_oom(r->err);
    return 0;
}

static void fuse_task(cp_job *job, void *ctx, uint64_t arg, int worker) {
    (void)job;
    (void)worker;
    jsession *c = (jsession *)ctx;
    jchunk *k = (jchunk *)(uintptr_t)arg;
    int built = 0;
    if (stopped(c, k)) {
        k->ierr.code = CP_CANCELLED;
    } else {
        reader r = {k->bytes, k->start, k->end, {0}, &k->ierr};
        fctx f = {{c, k, NULL, 0, NULL, NULL}, {0}, node_new(), NULL, 1, 0};
        f.kids = (jnode **)calloc(c->nfields ? c->nfields : 1, sizeof(jnode *));
        int rc = f.root && f.kids && start_build(&f.b) ? each_record(c, k, &r, fuse_record, &f, &k->infer_records)
                                                       : jerr_oom(&k->ierr);
        if (rc < 0 && f.misfit) {
            /* the expected types are disproved (or the chunk is invalid): inferred again from the start, as the shape
               holds part of the record that failed (and kids point into it) */
            STORE_INT(&c->misfit, 1);
            f.building = 0;
            node_free(f.root);
            k->ierr.code = CP_OK;
            r.pos = k->start;
            f.root = node_new();
            rc = f.root ? each_record(c, k, &r, fuse_record, &f, &k->infer_records) : jerr_oom(&k->ierr);
        }
        if (rc == 0 && f.building && k->records % c->max_rows != 0 && mark_bound(&f.b)) rc = jerr_oom(&k->ierr);
        if (rc == 0) {
            k->node = f.root;
            f.root = NULL;
            built = f.building;
        } else if (rc == 1) {
            k->ierr.code = CP_CANCELLED;
        }
        k->ngroups = k->nbounds ? k->nbounds - 1 : 0;
        node_free(f.root);
        free(f.kids);
        free(f.b.stamps);
        free(f.b.hints);
        cp_buf_free(&r.scratch);
    }
    k->berr.code = built ? CP_OK : CP_CANCELLED;
    if (!built) free_chunk_build(c, k);
    cp_pool_lock();
    task_error_locked(c, k, &k->ierr);
    k->infer_done = 1;
    k->build_done = 1;
    c->build_tasks--;
    cp_pool_unlock();
}

/* ---- encoding: one task per leaf column of a chunk, all its row groups ---- */
static void encode_task(cp_job *job, void *ctx, uint64_t arg, int worker) {
    (void)job;
    jsession *c = (jsession *)ctx;
    jchunk *k = (jchunk *)(uintptr_t)arg;
    cp_pool_lock();
    size_t l = k->next_leaf++;
    cp_pool_unlock();
    cp_error err = CP_ERROR_INIT;
    size_t n = c->nleaves, groups = k->ngroups;
    cp_encoder *enc = &c->encoders[worker];
    if (!LOAD_INT(&c->head.abort) && !LOAD_INT(&c->drop_build)) {
        if (!enc->zstd && cp_encoder_init(enc, c->level) != 0) {
            CP_OOM(&err);
        } else {
            cp_buf *out = &k->out[l];
            size_t *starts = k->starts + l * (groups + 1);
            for (size_t g = 0; g < groups && err.code == CP_OK && !LOAD_INT(&c->head.abort); g++) {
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
        if (!c->head.internal) {
            c->head.internal = 1;
            cp_error_move(&c->head.internal_err, &err);
        }
        STORE_INT(&c->head.abort, 1);
    }
    if (--k->encode_left == 0) k->encoded = 1;
    c->build_tasks--;
    cp_pool_unlock();
    cp_error_free(&err);
}

/* ---------------------------------------------------------------------------------------------------------------
 * The structural scan: quote parity and bracket depth of every block, in parallel when there are many, so that chunk
 * boundaries (the Rust engine's: after a top-level record's closing brace, at least `target` bytes apart) are found
 * without a serial pass over the input. Escapes follow runs of backslashes, as in simdjson; on valid JSON this is
 * exactly the Rust engine's scan, and on invalid JSON the chunking cannot change the error the parser reports.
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

static void block_sum(const jsession *c, size_t a, uint64_t carry, jsum *s) {
    uint64_t in = 0;
    unsigned odd = 0;
    int64_t out_delta = 0, in_delta = 0;
    for (size_t w = a; w < a + c->block; w += 64) {
        marks m;
        classify(c->bytes + w, &m);
        uint64_t quotes = m.quote & ~escaped_of(m.backslash, &carry);
        uint64_t inside = prefix_xor(quotes) ^ in;
        in = (uint64_t)((int64_t)inside >> 63);
        odd ^= popcount64(quotes) & 1;
        out_delta += (int64_t)popcount64(m.open & ~inside) - (int64_t)popcount64(m.close & ~inside);
        in_delta += (int64_t)popcount64(m.open & inside) - (int64_t)popcount64(m.close & inside);
    }
    s->odd = (uint8_t)odd;
    s->out = out_delta;
    s->in = in_delta;
    s->carry = (uint8_t)carry;
}

/* Block j, whole: an escape state at its start changes something only when it starts with a quote or backslash. */
static void scan_block(jsession *c, size_t j) {
    size_t a = c->start + j * c->block;
    jsum *s = &c->sums[2 * j];
    block_sum(c, a, 0, &s[0]);
    if (c->bytes[a] == '"' || c->bytes[a] == '\\') block_sum(c, a, 1, &s[1]);
    else s[1] = s[0];
}

/* UTF-8 span s: [s * span, (s + 1) * span), each end moved past at most three continuation bytes (not at the
   input's ends), so that spans meet at character boundaries whenever the input before them is valid. Only called
   when the bytes it may look at have arrived. */
static void span_range(const jsession *c, size_t s, size_t *from, size_t *to) {
    size_t a = s * c->span, e = c->len - a > c->span ? a + c->span : c->len;
    for (int k = 0; k < 3 && a > 0 && a < c->len && (c->bytes[a] & 0xC0) == 0x80; k++) a++;
    for (int k = 0; k < 3 && e < c->len && (c->bytes[e] & 0xC0) == 0x80; k++) e++;
    *from = a;
    *to = e;
}

static size_t span_bad(const jsession *c, size_t s) {
    size_t a, e;
    span_range(c, s, &a, &e);
    size_t valid = a < e ? cp_utf8_valid_prefix(c->bytes + a, e - a) : 0;
    return a + valid < e ? a + valid : SIZE_MAX;
}

/* Task t of a scan batch: a UTF-8 span, or 16 structure blocks. */
static void scan_task(cp_job *job, void *ctx, uint64_t arg, int worker) {
    (void)job;
    (void)worker;
    jsession *c = (jsession *)ctx;
    size_t t = (size_t)arg;
    if (!LOAD_INT(&c->head.abort)) {
        if (t < c->scan_spans) {
            c->scan_bad[t] = span_bad(c, c->scan_span0 + t);
        } else {
            size_t j = c->scan_block0 + (t - c->scan_spans) * 16;
            size_t last = c->scan_block_end - j > 16 ? j + 16 : c->scan_block_end;
            for (; j < last; j++) scan_block(c, j);
        }
    }
    cp_pool_lock();
    c->scan_left--;
    cp_pool_unlock();
}

/* Room for the summaries of `blocks` blocks and the states at their starts. */
static int grow_sums(jsession *c, size_t blocks) {
    if (blocks + 1 <= c->sum_cap) return 0;
    size_t cap = c->sum_cap ? c->sum_cap : 64, bytes;
    while (cap < blocks + 1) cap *= 2;
    if (!cp_mul_size(cap, 2 * sizeof(jsum), &bytes)) return -1;
    jsum *s = (jsum *)realloc(c->sums, bytes);
    if (!s) return -1;
    c->sums = s;
    uint8_t *in = (uint8_t *)realloc(c->in_at, cap);
    if (!in) return -1;
    c->in_at = in;
    uint8_t *carry = (uint8_t *)realloc(c->carry_at, cap);
    if (!carry) return -1;
    c->carry_at = carry;
    int64_t *depth = (int64_t *)realloc(c->depth_at, cap * sizeof(int64_t));
    if (!depth) return -1;
    c->depth_at = depth;
    if (c->sum_cap == 0) { /* block 0 starts outside any string, at depth 0 */
        c->in_at[0] = 0;
        c->carry_at[0] = 0;
        c->depth_at[0] = 0;
    }
    c->sum_cap = cap;
    return 0;
}

/* The states at the starts of blocks nsum + 1 .. blocks, from their predecessors' summaries. */
static void extend_states(jsession *c, size_t blocks) {
    for (size_t j = c->nsum; j < blocks; j++) {
        const jsum *s = &c->sums[2 * j + c->carry_at[j]];
        c->in_at[j + 1] = (uint8_t)(c->in_at[j] ^ s->odd);
        c->depth_at[j + 1] = c->depth_at[j] + (c->in_at[j] ? s->in : s->out);
        c->carry_at[j + 1] = s->carry;
    }
    c->nsum = blocks;
}

/* Summarises blocks [nsum, blocks) here. */
static int summarise(jsession *c, size_t blocks) {
    if (blocks <= c->nsum) return 0;
    if (grow_sums(c, blocks)) return -1;
    for (size_t j = c->nsum; j < blocks; j++) scan_block(c, j);
    extend_states(c, blocks);
    return 0;
}

static int add_bound(jsession *c, size_t b) {
    size_t *grown = (size_t *)cp_grow_array(c->bounds, &c->bounds_cap, c->nbounds + 1, sizeof(size_t));
    if (!grown) return -1;
    c->bounds = grown;
    c->bounds[c->nbounds++] = b;
    return 0;
}

/* The chunk boundaries the bytes so far settle; with the input complete, all of them. A boundary follows the first
   closing bracket at or after next - 1 that ends a top-level record (depth 0 after it), provided it lies before the
   records' end: known once a byte follows it (lines), or something other than whitespace does (an array, whose end
   is its closing bracket). The search resumes where the bytes ran out, word by word, so the boundaries never depend
   on how the input arrived. */
static int find_bounds(jsession *c) {
    while (!c->bounds_done) {
        if (c->pending == SIZE_MAX) {
            size_t limit = c->head.final ? c->end : c->len, p = c->next - 1;
            if (!c->seeking) {
                if (p >= limit) {
                    if (c->head.final) c->bounds_done = 1;
                    return 0;
                }
                size_t j = (p - c->start) / c->block;
                if (j > c->nsum && summarise(c, j)) return -1; /* never expected: the scan covers these blocks */
                c->seek_w = c->start + j * c->block;
                c->seek_depth = j ? c->depth_at[j] : 0;
                c->seek_in = j && c->in_at[j] ? ~(uint64_t)0 : 0;
                c->seek_carry = j ? c->carry_at[j] : 0;
                c->seeking = 1;
            }
            size_t w = c->seek_w, found = SIZE_MAX;
            int64_t depth = c->seek_depth;
            uint64_t in = c->seek_in, carry = c->seek_carry;
            for (; w < limit; w += 64) {
                if (!c->head.final && limit - w < 64) break; /* a word is read whole: its last bytes may change its first */
                marks m;
                load_word(c->bytes, w, limit, &m);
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
                    if (depth == 0 && w + k >= p) {
                        found = w + k;
                        break;
                    }
                }
                if (found != SIZE_MAX) break;
            }
            if (found == SIZE_MAX) {
                if (c->head.final) {
                    c->bounds_done = 1;
                } else {
                    c->seek_w = w;
                    c->seek_depth = depth;
                    c->seek_in = in;
                    c->seek_carry = carry;
                }
                return 0;
            }
            c->seeking = 0;
            c->pending = found + 1;
            c->confirm_scan = found + 2;
        }
        size_t b = c->pending;
        if (c->head.final) {
            if (b >= c->end) {
                c->bounds_done = 1;
                return 0;
            }
        } else if (c->layout == LAYOUT_LINES) {
            if (b >= c->len) return 0;
        } else {
            while (c->confirm_scan < c->len && is_ws(c->bytes[c->confirm_scan])) c->confirm_scan++;
            if (c->confirm_scan >= c->len) return 0;
        }
        if (add_bound(c, b)) return -1;
        c->pending = SIZE_MAX;
        c->next = b + c->target;
    }
    return 0;
}

#ifdef CP_TESTING
/* The boundaries the block scan finds in data[start, end), serially, for tests. Returns their count (at most cap). */
size_t cp_testing_json_bounds(const uint8_t *data, size_t start, size_t end, size_t target, size_t block, size_t *out,
                              size_t cap) {
    jsession c;
    memset(&c, 0, sizeof c);
    c.bytes = data;
    c.len = end;
    c.head.final = 1;
    c.layout = LAYOUT_LINES;
    c.start = start;
    c.end = end;
    c.end_known = 1;
    c.block = block;
    c.target = target;
    c.next = start + target;
    c.pending = SIZE_MAX;
    size_t nb = 0;
    if (add_bound(&c, start) == 0 && summarise(&c, end - start >= target ? (end - start) / block : 0) == 0 &&
        find_bounds(&c) == 0 && add_bound(&c, end) == 0) {
        nb = c.nbounds;
        for (size_t i = 0; i < nb && i < cap; i++) out[i] = c.bounds[i];
    }
    free(c.bounds);
    free(c.sums);
    free(c.in_at);
    free(c.carry_at);
    free(c.depth_at);
    return nb < cap ? nb : cap;
}
#endif

/* ---------------------------------------------------------------------------------------------------------------
 * The driver: everything below runs on the calling thread.
 * ------------------------------------------------------------------------------------------------------------- */
/* A chunk's JSON error as the conversion's: "JSON error on line L (byte B): message". */
static int report(const jsession *c, const jerr *e, cp_error *err) {
    if (e->code == CP_INTERNAL) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    char head[96];
    int n = snprintf(head, sizeof head, "JSON error on line %zu (byte %zu): ", cp_line_of(c->bytes, c->len, e->offset), e->offset);
    cp_buf m = {0};
    cp_buf_put(&m, head, (size_t)n);
    cp_buf_put(&m, e->msg.data, e->msg.len);
    if (m.failed || e->msg.failed) {
        cp_buf_free(&m);
        CP_OOM(err);
        return CP_INTERNAL;
    }
    cp_fail_text(err, CP_INVALID_INPUT, (const char *)m.data, m.len);
    cp_buf_free(&m);
    return CP_INVALID_INPUT;
}

/* Why the conversion was aborted: an internal failure, or cancellation. */
static int aborted(jsession *c, cp_error *err) {
    cp_pool_lock();
    int internal = c->head.internal;
    if (internal) cp_error_copy(err, &c->head.internal_err);
    cp_pool_unlock();
    return internal ? (err->code != CP_OK ? err->code : CP_INTERNAL) : cp_session_cancelled(err);
}

/* Queues the encoding of a built chunk: one task per leaf. */
static int queue_encoding(jsession *c, jchunk *k, cp_error *err) {
    size_t n = c->nleaves, groups = k->ngroups;
    k->encoding = 1;
    if (groups == 0) {
        for (size_t l = 0; l < n; l++) cp_column_free(&k->cols[l]);
        cp_pool_lock();
        k->encoded = 1;
        cp_pool_unlock();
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
    cp_pool_lock();
    k->encode_left = n;
    c->build_tasks += n;
    cp_pool_unlock();
    for (size_t l = 0; l < n; l++) {
        if (cp_job_submit(c->head.job, KEY_ENCODE(k->index), encode_task, (uint64_t)(uintptr_t)k) != 0) {
            cp_pool_lock(); /* the tasks queued so far run; the rest never will */
            k->encode_left -= n - l;
            c->build_tasks -= n - l;
            if (k->encode_left == 0) k->encoded = 1;
            cp_pool_unlock();
            CP_OOM(err);
            return CP_INTERNAL;
        }
    }
    return CP_OK;
}

/* Writes an encoded chunk's row groups. */
static int write_chunk(jsession *c, jchunk *k, cp_error *err) {
    size_t n = c->nleaves, groups = k->ngroups;
    if (groups == 0) return CP_OK;
    int rc = cp_session_magic(&c->head, err);
    if (rc != CP_OK) return rc;
    cp_rowgroup_meta *grown =
        (cp_rowgroup_meta *)cp_grow_array(c->head.meta_groups, &c->head.meta_cap, c->head.nmeta + groups, sizeof(cp_rowgroup_meta));
    if (!grown) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    c->head.meta_groups = grown;
    for (size_t g = 0; g < groups; g++) {
        cp_rowgroup_meta rg;
        memset(&rg, 0, sizeof rg);
        size_t first = g * c->max_rows;
        rg.rows = (int64_t)(k->records - first < c->max_rows ? k->records - first : c->max_rows);
        rg.offset = (int64_t)c->head.written;
        rg.columns = (cp_chunk_meta *)calloc(n, sizeof(cp_chunk_meta));
        if (!rg.columns) {
            CP_OOM(err);
            return CP_INTERNAL;
        }
        for (size_t l = 0; l < n; l++) {
            size_t a = k->starts[l * (groups + 1) + g], b = k->starts[l * (groups + 1) + g + 1];
            cp_chunk_meta m = k->meta[l * groups + g];
            int64_t shift = (int64_t)c->head.written - (int64_t)a;
            if (m.dictionary_offset >= 0) m.dictionary_offset += shift;
            m.data_offset += shift;
            rg.columns[l] = m;
            rg.compressed += m.compressed;
            rg.uncompressed += m.uncompressed;
            if (cp_session_write(&c->head, k->out[l].data + a, b - a, err) != CP_OK) {
                free(rg.columns);
                return CP_INTERNAL;
            }
        }
        c->head.meta_groups[c->head.nmeta++] = rg;
        c->head.total_rows += rg.rows;
    }
    return CP_OK;
}

/* Leaves, levels and struct numbering, depth first. */
static void assign(jsession *c, jtype *t, int def, int rep) {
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

/* Converts with the record type t from now on (the session owns it): its leaves, levels and struct numbering.
   CP_INVALID_INPUT when it nests too deeply for Parquet readers. */
static int use_record(jsession *c, jtype *t, cp_error *err) {
    free(c->leaves);
    free(c->leaf_cols);
    c->leaves = NULL;
    c->leaf_cols = NULL;
    c->record = t;
    c->nleaves = c->nstructs = c->nfields = 0;
    assign(c, t, 0, 0); /* counts */
    c->leaves = (jtype **)cp_alloc_array(c->nleaves ? c->nleaves : 1, sizeof(jtype *));
    c->leaf_cols = (cp_column *)calloc(c->nleaves ? c->nleaves : 1, sizeof(cp_column));
    if (!c->leaves || !c->leaf_cols) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    c->nleaves = c->nstructs = c->nfields = 0;
    assign(c, t, 0, 0);
    for (size_t l = 0; l < c->nleaves; l++) {
        const jtype *leaf = c->leaves[l];
        if (leaf->def > MAX_LEVEL) {
            cp_fail(err, CP_INVALID_INPUT,
                    "the JSON nests lists and objects too deeply for Parquet readers (more than %d levels)", MAX_LEVEL);
            return CP_INVALID_INPUT;
        }
        cp_column *col = &c->leaf_cols[l];
        col->type = leaf->scalar;
        col->physical = cp_physical_of(leaf->scalar, &col->flba_length);
        col->max_def = leaf->def;
        col->max_rep = leaf->rep;
    }
    return CP_OK;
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

static int write_footer(jsession *c, cp_error *err) {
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
    int frc = cp_write_footer_tree(&footer, elems, n, r->nfields, c->leaf_cols, c->nleaves, c->head.meta_groups, c->head.nmeta,
                                   c->head.total_rows);
    free(elems);
    int rc = frc != 0 ? CP_INTERNAL : cp_session_write(&c->head, footer.data, footer.len, err);
    if (frc != 0) CP_OOM(err);
    cp_buf_free(&footer);
    return rc;
}

static void columns_json(const jsession *c, cp_buf *b) {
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

/* ---- the input: byte-order mark, layout, UTF-8 and structure, boundaries and chunks ---- */
static size_t json_target(const jsession *c) {
    if (c->test_target) return c->test_target;
    if (c->hint == 0) return (size_t)4 << 20;
    uint64_t len = c->hint > c->skip ? c->hint - c->skip : 0;
    uint64_t threads = c->workers > 0 ? (uint64_t)c->workers : 1, t = len / (threads * 2);
    if (t < ((uint64_t)1 << 20)) t = (uint64_t)1 << 20;
    if (t > ((uint64_t)16 << 20)) t = (uint64_t)16 << 20;
    return (size_t)t;
}

/* Where the records start: inside a top-level array, or at the first object. 0, or -1 when out of memory. */
static int find_layout(jsession *c) {
    while (c->lead < c->len && is_ws(c->bytes[c->lead])) c->lead++;
    if (c->lead == c->len) return 0;
    uint8_t b = c->bytes[c->lead];
    if (b == '[') {
        c->layout = LAYOUT_ARRAY;
        c->start = c->lead + 1;
    } else if (b == '{') {
        c->layout = LAYOUT_LINES;
        c->start = c->lead;
    } else {
        c->layout = LAYOUT_BAD;
        cp_fail(&c->layout_err, CP_INVALID_INPUT, "expected a JSON array of objects or one object per line");
        return 0;
    }
    c->next = c->start + c->target;
    return add_bound(c, c->start);
}

/* Where the records end, once the input is complete: before an array's closing bracket, or at the end. */
static void finish_layout(jsession *c) {
    if (c->layout == LAYOUT_UNKNOWN) {
        c->layout = LAYOUT_BAD;
        cp_fail(&c->layout_err, CP_INVALID_INPUT, "the upload is empty");
    } else if (c->layout == LAYOUT_ARRAY) {
        size_t e = c->len;
        while (e > 0 && is_ws(c->bytes[e - 1])) e--;
        if (c->bytes[e - 1] != ']' || e - 1 == c->lead) {
            c->layout = LAYOUT_BAD;
            cp_fail(&c->layout_err, CP_INVALID_INPUT, "a JSON array upload must end with ']'");
        } else {
            c->end = e - 1;
            c->end_known = 1;
        }
    } else if (c->layout == LAYOUT_LINES) {
        c->end = c->len;
        c->end_known = 1;
    }
}

/* Checks the UTF-8 spans and summarises the structure blocks whose bytes have all arrived: in parallel when there
   are several tasks' worth, here otherwise. */
static int scan(jsession *c, cp_error *err) {
    size_t spans = c->head.final ? (c->len + c->span - 1) / c->span : c->len >= 3 ? (c->len - 3) / c->span : 0;
    if (spans < c->spans_checked) spans = c->spans_checked;
    size_t blocks = c->nsum;
    if ((c->layout == LAYOUT_ARRAY || c->layout == LAYOUT_LINES) && !c->bounds_done && c->failed_chunk == SIZE_MAX) {
        /* only when a boundary can be sought, at start + target - 1 or later */
        size_t limit = c->head.final ? c->end : c->len;
        if (limit >= c->start && limit - c->start >= c->target && (limit - c->start) / c->block > blocks)
            blocks = (limit - c->start) / c->block;
    }
    size_t nspans = spans - c->spans_checked, nblocks = blocks - c->nsum;
    if (nspans == 0 && nblocks == 0) return CP_OK;
    if (nblocks && grow_sums(c, blocks)) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    c->scan_bad = (size_t *)cp_alloc_array(nspans ? nspans : 1, sizeof(size_t));
    if (!c->scan_bad) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    c->scan_span0 = c->spans_checked;
    c->scan_spans = nspans;
    c->scan_block0 = c->nsum;
    c->scan_block_end = blocks;
    size_t tasks = nspans + (nblocks + 15) / 16;
    cp_pool_lock();
    c->scan_left = tasks;
    cp_pool_unlock();
    size_t t = 0;
    if (tasks >= 4 && cp_job_workers(c->head.job) > 1) {
        for (; t < tasks; t++)
            if (cp_job_submit(c->head.job, KEY_SCAN, scan_task, (uint64_t)t) != 0) break;
    }
    for (; t < tasks; t++) scan_task(c->head.job, c, (uint64_t)t, 0); /* the rest, here */
    cp_pool_lock();
    while (c->scan_left > 0) cp_session_wait(&c->head);
    cp_pool_unlock();
    if (LOAD_INT(&c->head.abort)) {
        free(c->scan_bad);
        c->scan_bad = NULL;
        return aborted(c, err);
    }
    for (size_t s = 0; s < nspans; s++) { /* the first invalid byte after valid spans is the input's first */
        if (c->scan_bad[s] != SIZE_MAX) {
            c->utf8_bad = c->scan_bad[s];
            break;
        }
        size_t a;
        span_range(c, c->spans_checked + s, &a, &c->utf8_valid);
    }
    free(c->scan_bad);
    c->scan_bad = NULL;
    c->spans_checked = spans;
    extend_states(c, blocks);
    return CP_OK;
}

static int add_chunk(jsession *c, size_t start, size_t end) {
    jchunk **grown = (jchunk **)cp_grow_array(c->chunks, &c->chunks_cap, c->nchunks + 1, sizeof(jchunk *));
    if (!grown) return -1;
    c->chunks = grown;
    jchunk *k = (jchunk *)calloc(1, sizeof(jchunk));
    if (!k) return -1;
    k->index = c->nchunks;
    k->start = start;
    k->end = end;
    k->bytes = c->bytes;
    c->chunks[c->nchunks++] = k;
    return 0;
}

/* A chunk for every pair of boundaries whose bytes are known to be valid UTF-8, and the last one at the end. */
static int make_chunks(jsession *c) {
    while (c->nchunks + 1 < c->nbounds && c->bounds[c->nchunks + 1] <= c->utf8_valid)
        if (add_chunk(c, c->bounds[c->nchunks], c->bounds[c->nchunks + 1])) return -1;
    if (c->head.final && c->bounds_done && !c->chunks_done && c->nchunks + 1 == c->nbounds) {
        if (add_chunk(c, c->bounds[c->nchunks], c->end)) return -1;
        c->chunks_done = 1;
    }
    return 0;
}

/* Does what the bytes so far allow. Invalid UTF-8 is returned as soon as it is certain; every other error waits for
   the complete input, since invalid UTF-8 later on would outrank it. */
static int advance(jsession *c, cp_error *err) {
    if (!c->bom_known) {
        if (!c->head.final && c->head.avail < 3) return CP_OK;
        c->skip = c->head.avail >= 3 && c->head.data[0] == 0xEF && c->head.data[1] == 0xBB && c->head.data[2] == 0xBF ? 3 : 0;
        c->bom_known = 1;
        c->target = json_target(c);
    }
    c->bytes = c->skip ? c->head.data + c->skip : c->head.data;
    c->len = c->head.avail - c->skip;
    if (c->layout == LAYOUT_UNKNOWN && find_layout(c)) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    if (c->head.final && !c->end_known && c->layout != LAYOUT_BAD) finish_layout(c);
    int rc = scan(c, err);
    if (rc != CP_OK) return rc;
    if (c->utf8_bad != SIZE_MAX) {
        cp_fail(err, CP_INVALID_INPUT, "the JSON is not valid UTF-8 at line %zu (byte %zu)", cp_line_of(c->bytes, c->len, c->utf8_bad),
                c->utf8_bad);
        return CP_INVALID_INPUT;
    }
    if ((c->layout == LAYOUT_ARRAY || c->layout == LAYOUT_LINES) && c->failed_chunk == SIZE_MAX &&
        (find_bounds(c) || make_chunks(c))) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    return CP_OK;
}

/* ---- the work on chunks ---- */

/* Queues the inference of every chunk found so far, and merges the shapes in order. While expected types are guessed,
   the chunks are inferred by the fused tasks that build them (pump_build). */
static int pump_infer(jsession *c, int *progress, cp_error *err) {
    if (c->mode == JM_EXACT) return CP_OK;
    int fused = c->guessing && c->building == BUILD_FEED;
    while (!fused && c->next_infer < c->nchunks && c->failed_chunk == SIZE_MAX) {
        jchunk *k = c->chunks[c->next_infer];
        if (cp_job_submit(c->head.job, KEY_INFER(k->index), infer_task, (uint64_t)(uintptr_t)k) != 0) {
            CP_OOM(err);
            return CP_INTERNAL;
        }
        c->next_infer++;
        *progress = 1;
    }
    while (c->next_merge < c->next_infer && c->failed_chunk == SIZE_MAX) {
        jchunk *k = c->chunks[c->next_merge];
        cp_pool_lock();
        int done = k->infer_done;
        cp_pool_unlock();
        if (!done || k->ierr.code == CP_INTERNAL || k->ierr.code == CP_CANCELLED) break; /* the abort says why */
        if (k->ierr.code != CP_OK) {
            c->failed_chunk = k->index;
            c->failed_build = 0;
            *progress = 1;
            break;
        }
        if (node_merge(c->root, k->node)) {
            CP_OOM(err);
            return CP_INTERNAL;
        }
        node_free(k->node);
        k->node = NULL;
        c->next_merge++;
        *progress = 1;
    }
    return CP_OK;
}

/* Builds chunks with the record's types, at most `window` past the next one to write (with expected types, a fused
   task infers each chunk too); encodes what is built; writes what is encoded, in order. */
static int pump_build(jsession *c, int *progress, cp_error *err) {
    size_t window = (size_t)(c->workers > 0 ? c->workers : 1) + 2;
    while (c->failed_chunk == SIZE_MAX && c->next_build < c->nchunks && c->next_build < c->next_write + window) {
        jchunk *k = c->chunks[c->next_build];
        k->speculative = c->guessing;
        k->expect_rows = k->index < c->next_merge ? k->infer_records : 0;
        cp_pool_lock();
        k->build_done = 0;
        c->build_tasks++;
        cp_pool_unlock();
        if (cp_job_submit(c->head.job, KEY_BUILD(k->index), k->speculative ? fuse_task : build_task,
                          (uint64_t)(uintptr_t)k) != 0) {
            cp_pool_lock();
            c->build_tasks--;
            cp_pool_unlock();
            CP_OOM(err);
            return CP_INTERNAL;
        }
        c->next_build++;
        if (k->speculative) c->next_infer = c->next_build;
        *progress = 1;
    }
    for (size_t i = c->next_write; i < c->next_build; i++) {
        jchunk *x = c->chunks[i];
        if (x->encoding) continue;
        cp_pool_lock();
        int ready = x->build_done && x->berr.code == CP_OK;
        cp_pool_unlock();
        if (ready) {
            int rc = queue_encoding(c, x, err);
            if (rc != CP_OK) return rc;
            *progress = 1;
        }
    }
    while (c->next_write < c->next_build) {
        jchunk *k = c->chunks[c->next_write];
        cp_pool_lock();
        int done = k->build_done, encoded = k->encoded;
        cp_pool_unlock();
        if (!done) break;
        if (k->berr.code != CP_OK) {
            /* a fused task's build is dropped on a misfit (stop_building follows) or for an inference error (reported
               in order); a real build error is reported once the input is complete; running out of memory or being
               stopped comes with the abort */
            if (!k->speculative && k->berr.code == CP_INVALID_INPUT && c->failed_chunk == SIZE_MAX) {
                c->failed_chunk = k->index;
                c->failed_build = 1;
                *progress = 1;
            } else if (!k->speculative && k->berr.code == CP_CANCELLED && !LOAD_INT(&c->head.abort)) {
                cp_error e = CP_ERROR_INIT;
                cp_fail(&e, CP_INTERNAL, "internal error: a chunk's conversion stopped early");
                cp_session_internal(&c->head, &e);
            }
            break;
        }
        if (!encoded) break;
        int rc = write_chunk(c, k, err);
        free_chunk_build(c, k);
        c->next_write++;
        *progress = 1;
        if (rc != CP_OK) return rc;
    }
    return CP_OK;
}

/* Drops what was built with expected types that turned out wrong; the host drops what was written. */
static int stop_building(jsession *c, cp_error *err) {
    STORE_INT(&c->drop_build, 1);
    cp_pool_lock();
    while (c->build_tasks > 0) cp_session_wait(&c->head);
    cp_pool_unlock();
    STORE_INT(&c->drop_build, 0);
    for (size_t i = 0; i < c->next_build; i++) {
        jchunk *k = c->chunks[i];
        free_chunk_build(c, k);
        k->build_done = k->encoding = k->encoded = 0;
        k->berr.code = CP_OK;
        k->berr.msg.len = 0;
        k->records = 0;
    }
    c->next_build = c->next_write = 0;
    c->building = BUILD_NONE;
    c->guessing = 0;
    return cp_session_discard(&c->head, err);
}

enum { RUN_IDLE = 0, RUN_INFERRED, RUN_WRITTEN };

/* Queues, merges, builds and writes until nothing more can happen without waiting (RUN_IDLE), until every chunk's
   shape is merged (RUN_INFERRED), or until every chunk is written (RUN_WRITTEN); or until a chunk fails. */
static int drive(jsession *c, int until, cp_error *err) {
    for (;;) {
        int progress = 0, rc;
        cp_pool_lock();
        size_t outstanding = cp_job_outstanding_locked(c->head.job);
        cp_pool_unlock();
        cp_session_poll(&c->head);
        if (LOAD_INT(&c->head.abort)) return aborted(c, err);
        rc = pump_infer(c, &progress, err);
        if (rc == CP_OK && c->building != BUILD_NONE && c->failed_chunk == SIZE_MAX) rc = pump_build(c, &progress, err);
        if (rc == CP_OK && c->guessing && c->building == BUILD_FEED && LOAD_INT(&c->misfit)) {
            rc = stop_building(c, err);
            progress = 1;
        }
        if (rc != CP_OK) {
            STORE_INT(&c->head.abort, 1);
            return rc;
        }
        if (LOAD_INT(&c->head.abort)) return aborted(c, err);
        int finished;
        if (until == RUN_IDLE) finished = !progress;
        else if (c->failed_chunk != SIZE_MAX) finished = 1;
        else if (until == RUN_INFERRED) finished = c->mode == JM_EXACT || c->next_merge == c->nchunks;
        else finished = c->next_write == c->nchunks;
        if (finished) return CP_OK;
        if (!progress) {
            cp_pool_lock();
            size_t now = cp_job_outstanding_locked(c->head.job);
            if (now == outstanding && now > 0) cp_session_wait(&c->head); /* no task finished since the checks above */
            cp_pool_unlock();
            if (now == 0 && outstanding == 0) { /* nothing running and nothing to do: never expected */
                cp_error e = CP_ERROR_INIT;
                cp_fail(&e, CP_INTERNAL, "internal error: the conversion stalled");
                cp_session_internal(&c->head, &e);
                return aborted(c, err);
            }
        }
    }
}

/* Everything after the last byte arrived: the remaining chunks' shapes, the types, the rest of the output. */
static int complete(jsession *c, cp_error *err, cp_buf *summary) {
    if (c->layout == LAYOUT_BAD) {
        cp_error_copy(err, &c->layout_err);
        return err->code != CP_OK ? err->code : CP_INVALID_INPUT;
    }
    int rc = drive(c, RUN_INFERRED, err);
    if (rc != CP_OK) return rc;
    if (c->failed_chunk != SIZE_MAX) {
        jchunk *k = c->chunks[c->failed_chunk];
        return report(c, c->failed_build ? &k->berr : &k->ierr, err);
    }
    int keep = c->mode == JM_EXACT;
    int64_t rows = 0;
    if (c->mode != JM_EXACT) {
        if (c->root->nfields == 0) {
            cp_fail(err, CP_INVALID_INPUT,
                    "the JSON has no fields to infer columns from (an empty array or only empty objects); send "
                    "X-Parquet-Schema");
            return CP_INVALID_INPUT;
        }
        tctx x = {{0}, err};
        jtype *inferred = struct_of(&x, c->root);
        cp_buf_free(&x.path);
        if (!inferred) return err->code != CP_OK ? err->code : CP_INTERNAL;
        /* what was built with expected types is kept only if inference over every record gives the same types */
        keep = c->guessing && c->building == BUILD_FEED && !LOAD_INT(&c->misfit) && type_equal(inferred, c->record);
        if (keep) {
            type_free(inferred);
            c->guessing = 0; /* builds from now on are no longer speculative */
        } else {
            if (c->building == BUILD_FEED) rc = stop_building(c, err);
            type_free(c->record);
            c->record = NULL;
            if (rc != CP_OK) {
                type_free(inferred);
                return rc;
            }
            rc = use_record(c, inferred, err);
            if (rc != CP_OK) return rc;
        }
        for (size_t i = 0; i < c->nchunks; i++) rows += (int64_t)c->chunks[i]->infer_records;
    }
    cp_buf columns = {0};
    columns_json(c, &columns);
    cp_buf_byte(&columns, 0);
    if (columns.failed) {
        cp_buf_free(&columns);
        CP_OOM(err);
        return CP_INTERNAL;
    }
    /* with inferred types every record parsed and every value fits, so the output streams from here on */
    if (c->mode != JM_EXACT && cp_session_begin(&c->head, (const char *)columns.data, rows, err) != CP_OK) {
        cp_buf_free(&columns);
        return CP_INTERNAL;
    }
    if (!keep) {
        c->building = BUILD_AFTER;
        c->next_build = c->next_write = 0;
    }
    rc = drive(c, RUN_WRITTEN, err);
    if (rc == CP_OK && c->failed_chunk != SIZE_MAX) {
        jchunk *k = c->chunks[c->failed_chunk];
        rc = report(c, c->failed_build ? &k->berr : &k->ierr, err);
    }
    if (rc == CP_OK && cp_poll_cancel(&c->head.cancel)) rc = cp_session_cancelled(err);
    if (rc == CP_OK) rc = cp_session_magic(&c->head, err);
    if (rc == CP_OK && c->mode == JM_EXACT)
        rc = cp_session_begin(&c->head, (const char *)columns.data, c->head.total_rows, err);
    if (rc == CP_OK) rc = write_footer(c, err);
    if (rc == CP_OK) rc = cp_session_summary(&c->head, &columns, summary, err);
    cp_buf_free(&columns);
    return rc;
}

/* ---- sessions ---- */
static void fail_spec(cp_error *err, const char *name) {
    cp_buf m = {0};
    cp_buf_put(&m, "schema column ", 14);
    cp_debug_str(&m, (const uint8_t *)name, strlen(name));
    cp_buf_put(&m, ": unsupported type", 18);
    if (m.failed) CP_OOM(err);
    else cp_fail_text(err, CP_BAD_OPTIONS, (const char *)m.data, m.len);
    cp_buf_free(&m);
}

/* The schema's record type. An expected schema that names no type this converter could infer is ignored. */
static int declare(jsession *c, const cp_options *o, cp_error *err) {
    size_t n = (size_t)o->schema_count;
    int oom = 0, usable = 1, rc = CP_OK;
    jtype *t = (jtype *)calloc(1, sizeof(jtype));
    if (!t || !(t->fields = (jtfield *)calloc(n, sizeof(jtfield)))) {
        free(t);
        CP_OOM(err);
        return CP_INTERNAL;
    }
    t->kind = JT_STRUCT;
    for (size_t i = 0; i < n && usable && !oom; i++) {
        const cp_column_spec *s = &o->schema[i];
        size_t len = strlen(s->name);
        uint8_t *name = cp_arena_alloc(&c->names, len);
        jtype *f = NULL;
        if (!name) {
            oom = 1;
            break;
        }
        memcpy(name, s->name, len);
        if (s->type) {
            f = parse_type(s->type, &c->names, &oom);
            if (!f || (c->mode == JM_EXACT && f->kind != JT_SCALAR)) {
                type_free(f);
                f = NULL;
                if (oom) break;
                if (c->mode == JM_EXACT) {
                    type_free(t);
                    fail_spec(err, s->name);
                    return CP_BAD_OPTIONS;
                }
                usable = 0;
                break;
            }
        } else {
            cp_type ty = {s->kind, s->kind == CP_DECIMAL ? s->precision : 0, s->kind == CP_DECIMAL ? s->scale : 0};
            if (!(f = type_scalar(ty))) {
                oom = 1;
                break;
            }
        }
        t->fields[i].name = name;
        t->fields[i].len = len;
        t->fields[i].type = f;
        t->nfields = i + 1;
    }
    if (!oom && usable && type_index(t)) oom = 1;
    if (oom) {
        type_free(t);
        CP_OOM(err);
        return CP_INTERNAL;
    }
    if (usable) {
        cp_error deep = CP_ERROR_INIT;
        rc = use_record(c, t, &deep);
        if (rc == CP_INTERNAL) cp_error_move(err, &deep);
        cp_error_free(&deep);
        if (rc == CP_INTERNAL) return rc;
        usable = rc == CP_OK; /* only a guess can nest too deeply */
    } else {
        type_free(t);
    }
    if (!usable) { /* converts as if no schema were given */
        type_free(c->record);
        c->record = NULL;
        c->mode = JM_INFER;
    }
    return CP_OK;
}

static void free_session(jsession *c) {
    if (!c) return;
    STORE_INT(&c->head.abort, 1);
    cp_job_destroy(c->head.job); /* first: no task may still be using anything */
    for (size_t i = 0; i < c->nchunks; i++) {
        jchunk *k = c->chunks[i];
        free_chunk_build(c, k);
        node_free(k->node);
        cp_buf_free(&k->ierr.msg);
        cp_buf_free(&k->berr.msg);
        free(k);
    }
    free(c->chunks);
    type_free(c->record); /* before root: inferred names point into it */
    node_free(c->root);
    free(c->leaves);
    free(c->leaf_cols);
    cp_arena_free(&c->names);
    if (c->encoders) {
        for (int k = 0; k < (c->workers > 0 ? c->workers : 1); k++) cp_encoder_free(&c->encoders[k]);
        free(c->encoders);
    }
    free(c->sums);
    free(c->in_at);
    free(c->carry_at);
    free(c->depth_at);
    free(c->bounds);
    free(c->scan_bad);
    cp_error_free(&c->layout_err);
    cp_session_free_head(&c->head);
    free(c);
}

int cp_json_open(const cp_options *o, uint64_t hint, cp_session **out, cp_error *err) {
    *out = NULL;
    if (cp_validate_options(o, 1, err)) return CP_BAD_OPTIONS;
    jsession *c = (jsession *)calloc(1, sizeof(jsession));
    if (!c) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    c->head.format = CP_FORMAT_JSON;
    c->level = o->zstd_level;
    c->max_rows = o->max_row_group_rows > 0 ? (size_t)o->max_row_group_rows : CP_DEFAULT_ROW_GROUP_ROWS;
    c->mode = o->schema_count == 0 ? JM_INFER : o->schema_mode == CP_SCHEMA_EXPECTED ? JM_EXPECTED : JM_EXACT;
    c->hint = o->expected_length > 0 ? (uint64_t)o->expected_length : hint;
    c->block = (size_t)64 << 10;
#ifdef CP_TESTING
    if (cp_testing_json_block) c->block = cp_testing_json_block;
    c->test_target = cp_testing_json_target;
#endif
    c->span = c->block * 16;
    c->utf8_bad = c->pending = c->failed_chunk = SIZE_MAX;
    c->fail_index = SIZE_MAX;
    c->head.last_poll = cp_now_ms();
    c->head.job = cp_job_create(c, o->threads);
    c->workers = cp_pool_workers();
    c->encoders = (cp_encoder *)calloc((size_t)(c->workers > 0 ? c->workers : 1), sizeof(cp_encoder));
    int rc = !c->head.job || !c->encoders ? CP_INTERNAL : CP_OK;
    if (rc != CP_OK) CP_OOM(err);
    if (rc == CP_OK && c->mode != JM_INFER) rc = declare(c, o, err);
    if (rc == CP_OK && c->mode != JM_EXACT && !(c->root = node_new())) {
        CP_OOM(err);
        rc = CP_INTERNAL;
    }
    if (rc != CP_OK) {
        free_session(c);
        return rc;
    }
    c->building = c->mode == JM_INFER ? BUILD_NONE : BUILD_FEED;
    c->guessing = c->mode == JM_EXPECTED;
    *out = (cp_session *)(void *)c;
    return CP_OK;
}

int cp_json_feed(cp_session *s, cp_error *err) {
    jsession *c = (jsession *)(void *)s;
    int rc = cp_poll_cancel(&c->head.cancel) ? cp_session_cancelled(err) : CP_OK;
    if (rc == CP_OK) rc = advance(c, err);
    if (rc == CP_OK) rc = drive(c, RUN_IDLE, err);
    return rc;
}

int cp_json_finish(cp_session *s, cp_error *err, cp_buf *summary) {
    jsession *c = (jsession *)(void *)s;
    int rc = cp_poll_cancel(&c->head.cancel) ? cp_session_cancelled(err) : CP_OK;
    if (rc == CP_OK) rc = advance(c, err);
    if (rc == CP_OK) rc = complete(c, err, summary);
    return rc;
}

void cp_json_close(cp_session *s) { free_session((jsession *)(void *)s); }
