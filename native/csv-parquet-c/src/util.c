/* Errors, buffers, arenas, UTF-8 validation and type names. */
#include <stdio.h>

#include "cp.h"

void cp_fail(cp_error *e, int code, const char *fmt, ...) {
    if (e == NULL || e->code != CP_OK) return; /* keep the first error */
    e->code = code;
    va_list args;
    va_start(args, fmt);
    vsnprintf(e->msg, sizeof e->msg, fmt, args);
    va_end(args);
}

void cp_preview(char *out, size_t cap, const uint8_t *value, size_t n) {
    static const char hex[] = "0123456789abcdef";
    size_t o = 0;
    if (cap < 8) {
        if (cap) out[0] = 0;
        return;
    }
    out[o++] = '"';
    size_t shown = 0;
    for (size_t i = 0; i < n; i++) {
        if (shown == 60 || o + 8 >= cap) {
            out[o++] = '"';
            /* U+2026 HORIZONTAL ELLIPSIS */
            out[o++] = (char)0xE2;
            out[o++] = (char)0x80;
            out[o++] = (char)0xA6;
            out[o] = 0;
            return;
        }
        uint8_t c = value[i];
        if (c == '"' || c == '\\') {
            out[o++] = '\\';
            out[o++] = (char)c;
        } else if (c == '\n') {
            out[o++] = '\\';
            out[o++] = 'n';
        } else if (c == '\r') {
            out[o++] = '\\';
            out[o++] = 'r';
        } else if (c == '\t') {
            out[o++] = '\\';
            out[o++] = 't';
        } else if (c < 0x20 || c == 0x7f) {
            out[o++] = '\\';
            out[o++] = 'x';
            out[o++] = hex[c >> 4];
            out[o++] = hex[c & 15];
        } else {
            out[o++] = (char)c;
        }
        /* count characters, not bytes: UTF-8 continuation bytes do not start a character */
        if ((c & 0xC0) != 0x80) shown++;
    }
    out[o++] = '"';
    out[o] = 0;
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
