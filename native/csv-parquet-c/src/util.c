/* Errors, buffers, arenas, UTF-8 validation and type names. */
#include <stdio.h>

#include "cp.h"

const char cp_oom_text[] = "out of memory";

static void set_text(cp_error *e, int code, char *text) {
    e->code = code;
    e->msg = text;
}

void cp_fail(cp_error *e, int code, const char *fmt, ...) {
    if (e == NULL || e->code != CP_OK) return; /* keep the first error */
    va_list args, again;
    va_start(args, fmt);
    va_copy(again, args);
    int n = vsnprintf(NULL, 0, fmt, args);
    va_end(args);
    char *text = n >= 0 ? (char *)malloc((size_t)n + 1) : NULL;
    if (text) vsnprintf(text, (size_t)n + 1, fmt, again);
    va_end(again);
    if (text) set_text(e, code, text);
    else cp_fail_oom(e);
}

void cp_fail_text(cp_error *e, int code, const char *text, size_t n) {
    if (e == NULL || e->code != CP_OK) return;
    char *copy = (char *)malloc(n + 1);
    if (!copy) {
        cp_fail_oom(e);
        return;
    }
    if (n) memcpy(copy, text, n);
    copy[n] = 0;
    set_text(e, code, copy);
}

void cp_fail_oom(cp_error *e) {
    if (e == NULL || e->code != CP_OK) return;
    set_text(e, CP_INTERNAL, (char *)cp_oom_text);
}

void cp_error_free(cp_error *e) {
    if (e->msg && e->msg != cp_oom_text) free(e->msg);
    e->code = CP_OK;
    e->msg = NULL;
}

void cp_error_move(cp_error *dst, cp_error *src) {
    cp_error_free(dst);
    *dst = *src;
    src->code = CP_OK;
    src->msg = NULL;
}

void cp_error_copy(cp_error *dst, const cp_error *src) {
    cp_error_free(dst);
    if (src->code == CP_OK) return;
    if (src->msg == NULL || src->msg == cp_oom_text) {
        *dst = *src;
        return;
    }
    cp_fail_text(dst, src->code, src->msg, strlen(src->msg));
}

/* ---------------------------------------------------------------------------------------------------------------
 * Rust's Debug formatting of strings ({:?}), which the Rust engine's messages use for names and values.
 * ------------------------------------------------------------------------------------------------------------- */
#include "debugtab.h"

static int debug_escaped(uint32_t c) {
    size_t lo = 0, hi = sizeof cp_debug_escaped / sizeof cp_debug_escaped[0];
    while (lo < hi) {
        size_t mid = (lo + hi) / 2;
        if (c < cp_debug_escaped[mid][0]) hi = mid;
        else if (c > cp_debug_escaped[mid][1]) lo = mid + 1;
        else return 1;
    }
    return 0;
}

/* Decodes the character at s[0, n) like String::from_utf8_lossy: a valid sequence gives its code point, an invalid
   one U+FFFD for its maximal subpart. Returns the bytes consumed (n > 0). */
static size_t decode_lossy(const uint8_t *s, size_t n, uint32_t *out) {
    uint8_t c = s[0];
    if (c < 0x80) {
        *out = c;
        return 1;
    }
    size_t need;
    uint8_t lo = 0x80, hi = 0xBF;
    uint32_t cp;
    if (c >= 0xC2 && c <= 0xDF) {
        need = 1;
        cp = c & 0x1F;
    } else if (c >= 0xE0 && c <= 0xEF) {
        need = 2;
        cp = c & 0x0F;
        if (c == 0xE0) lo = 0xA0;
        if (c == 0xED) hi = 0x9F;
    } else if (c >= 0xF0 && c <= 0xF4) {
        need = 3;
        cp = c & 0x07;
        if (c == 0xF0) lo = 0x90;
        if (c == 0xF4) hi = 0x8F;
    } else {
        *out = 0xFFFD;
        return 1;
    }
    size_t i = 1;
    for (; i <= need; i++) {
        if (i >= n) break;
        uint8_t b = s[i];
        if (i == 1 ? (b < lo || b > hi) : (b & 0xC0) != 0x80) break;
        cp = (cp << 6) | (b & 0x3F);
    }
    if (i <= need) {
        *out = 0xFFFD;
        return i;
    }
    *out = cp;
    return need + 1;
}

static void put_escape(cp_buf *out, uint32_t c) {
    char text[16];
    int k = snprintf(text, sizeof text, "\\u{%x}", (unsigned)c);
    cp_buf_put(out, text, (size_t)k);
}

/* Appends at most `limit` characters of s (all of them when limit is SIZE_MAX) in Debug form, without the quotes.
   Returns the number of characters there were beyond the limit: 0 or 1. */
static int debug_chars(cp_buf *out, const uint8_t *s, size_t n, size_t limit) {
    size_t i = 0, shown = 0;
    while (i < n) {
        if (shown == limit) return 1;
        uint8_t c = s[i];
        if (c >= 0x20 && c < 0x7F && c != '"' && c != '\\') {
            size_t j = i + 1;
            while (j < n && j - i < limit - shown && s[j] >= 0x20 && s[j] < 0x7F && s[j] != '"' && s[j] != '\\') j++;
            cp_buf_put(out, s + i, j - i);
            shown += j - i;
            i = j;
            continue;
        }
        uint32_t cp;
        size_t used = decode_lossy(s + i, n - i, &cp);
        switch (cp) {
        case 0: cp_buf_put(out, "\\0", 2); break;
        case '\t': cp_buf_put(out, "\\t", 2); break;
        case '\r': cp_buf_put(out, "\\r", 2); break;
        case '\n': cp_buf_put(out, "\\n", 2); break;
        case '"': cp_buf_put(out, "\\\"", 2); break;
        case '\\': cp_buf_put(out, "\\\\", 2); break;
        default:
            if (cp < 0x20 || cp == 0x7F || (cp >= 0x80 && debug_escaped(cp))) put_escape(out, cp);
            else if (cp == 0xFFFD) cp_buf_put(out, "\xEF\xBF\xBD", 3); /* also for an invalid sequence */
            else cp_buf_put(out, s + i, used);
        }
        i += used;
        shown++;
    }
    return 0;
}

void cp_debug_str(cp_buf *out, const uint8_t *s, size_t n) {
    cp_buf_byte(out, '"');
    debug_chars(out, s, n, SIZE_MAX);
    cp_buf_byte(out, '"');
}

void cp_preview(cp_buf *out, const uint8_t *s, size_t n) {
    cp_buf_byte(out, '"');
    int more = debug_chars(out, s, n, 60);
    cp_buf_byte(out, '"');
    if (more) cp_buf_put(out, "\xE2\x80\xA6", 3); /* U+2026 HORIZONTAL ELLIPSIS */
}

void cp_json_str(cp_buf *b, const uint8_t *s, size_t n) {
    /* serde_json's escapes, so the summaries match the Rust engine's byte for byte */
    static const char hex[] = "0123456789abcdef";
    cp_buf_byte(b, '"');
    size_t i = 0;
    while (i < n) {
        size_t j = i;
        while (j < n && s[j] >= 0x20 && s[j] != '"' && s[j] != '\\') j++;
        cp_buf_put(b, s + i, j - i);
        if (j == n) break;
        uint8_t c = s[j];
        char e[6] = {'\\', 0, 0, 0, 0, 0};
        size_t len = 2;
        switch (c) {
        case '"': e[1] = '"'; break;
        case '\\': e[1] = '\\'; break;
        case '\n': e[1] = 'n'; break;
        case '\r': e[1] = 'r'; break;
        case '\t': e[1] = 't'; break;
        case 0x08: e[1] = 'b'; break;
        case 0x0C: e[1] = 'f'; break;
        default:
            e[1] = 'u';
            e[2] = '0';
            e[3] = '0';
            e[4] = hex[c >> 4];
            e[5] = hex[c & 15];
            len = 6;
        }
        cp_buf_put(b, e, len);
        i = j + 1;
    }
    cp_buf_byte(b, '"');
}

int cp_buf_reserve(cp_buf *b, size_t extra) {
    if (b->failed) return -1;
    if (extra > SIZE_MAX - b->len) {
        b->failed = 1;
        return -1;
    }
    size_t need = b->len + extra;
    if (need <= b->cap) return 0;
    size_t cap = b->cap ? b->cap : 4096;
    while (cap < need) {
        if (cap > SIZE_MAX / 2) {
            cap = need;
            break;
        }
        cap *= 2;
    }
    uint8_t *p = (uint8_t *)realloc(b->data, cap);
    if (p == NULL) {
        b->failed = 1;
        return -1;
    }
    b->data = p;
    b->cap = cap;
    return 0;
}

void cp_buf_free(cp_buf *b) {
    free(b->data);
    b->data = NULL;
    b->len = b->cap = 0;
    b->failed = 0;
}

void *cp_alloc_array(size_t count, size_t size) {
    size_t total;
    if (!cp_mul_size(count ? count : 1, size, &total)) return NULL;
    return malloc(total);
}

void *cp_grow_array(void *p, size_t *cap, size_t need, size_t size) {
    if (need <= *cap && p != NULL) return p;
    size_t n = *cap ? *cap : 64;
    while (n < need) {
        if (n > SIZE_MAX / 2) {
            n = need;
            break;
        }
        n *= 2;
    }
    size_t total;
    if (!cp_mul_size(n, size, &total)) return NULL;
    void *q = realloc(p, total);
    if (q == NULL) return NULL;
    *cap = n;
    return q;
}

struct cp_arena_block {
    cp_arena_block *next;
    size_t size;
    /* data follows */
};

uint8_t *cp_arena_alloc(cp_arena *a, size_t n) {
    if (n == 0) n = 1;
    if (a->head == NULL || a->size - a->used < n) {
        size_t size = n > (1u << 20) ? n : (1u << 20);
        if (size > SIZE_MAX - sizeof(cp_arena_block)) return NULL;
        cp_arena_block *b = (cp_arena_block *)malloc(sizeof(cp_arena_block) + size);
        if (b == NULL) return NULL;
        b->next = a->head;
        b->size = size;
        a->head = b;
        a->used = 0;
        a->size = size;
    }
    uint8_t *p = (uint8_t *)(a->head + 1) + a->used;
    a->used += n;
    return p;
}

void cp_arena_free(cp_arena *a) {
    cp_arena_block *b = a->head;
    while (b) {
        cp_arena_block *next = b->next;
        free(b);
        b = next;
    }
    a->head = NULL;
    a->used = a->size = 0;
}

size_t cp_utf8_valid_prefix(const uint8_t *s, size_t n) {
    size_t i = 0;
    while (i < n) {
        /* ASCII fast path, eight bytes at a time */
        while (i + 8 <= n) {
            uint64_t w;
            memcpy(&w, s + i, 8);
            if (w & 0x8080808080808080ull) break;
            i += 8;
        }
        if (i >= n) break;
        uint8_t c = s[i];
        if (c < 0x80) {
            i++;
            continue;
        }
        size_t need;
        uint8_t lo = 0x80, hi = 0xBF;
        if (c >= 0xC2 && c <= 0xDF) {
            need = 1;
        } else if (c == 0xE0) {
            need = 2;
            lo = 0xA0;
        } else if ((c >= 0xE1 && c <= 0xEC) || c == 0xEE || c == 0xEF) {
            need = 2;
        } else if (c == 0xED) {
            need = 2;
            hi = 0x9F; /* no UTF-16 surrogates */
        } else if (c == 0xF0) {
            need = 3;
            lo = 0x90;
        } else if (c >= 0xF1 && c <= 0xF3) {
            need = 3;
        } else if (c == 0xF4) {
            need = 3;
            hi = 0x8F; /* nothing above U+10FFFF */
        } else {
            return i;
        }
        if (n - i <= need) return i;
        if (s[i + 1] < lo || s[i + 1] > hi) return i;
        for (size_t k = 2; k <= need; k++) {
            if ((s[i + k] & 0xC0) != 0x80) return i;
        }
        i += need + 1;
    }
    return n;
}

void cp_type_name(cp_type t, char *out, size_t cap) {
    const char *name = "VARCHAR";
    switch (t.kind) {
    case CP_BOOLEAN: name = "BOOLEAN"; break;
    case CP_TINYINT: name = "TINYINT"; break;
    case CP_SMALLINT: name = "SMALLINT"; break;
    case CP_INTEGER: name = "INTEGER"; break;
    case CP_BIGINT: name = "BIGINT"; break;
    case CP_FLOAT: name = "FLOAT"; break;
    case CP_DOUBLE: name = "DOUBLE"; break;
    case CP_DECIMAL: snprintf(out, cap, "DECIMAL(%d,%d)", t.precision, t.scale); return;
    case CP_DATE: name = "DATE"; break;
    case CP_TIMESTAMP: name = "TIMESTAMP"; break;
    case CP_TIMESTAMP_NS: name = "TIMESTAMP_NS"; break;
    case CP_TIMESTAMPTZ: name = "TIMESTAMPTZ"; break;
    case CP_TIME: name = "TIME"; break;
    default: break;
    }
    snprintf(out, cap, "%s", name);
}
