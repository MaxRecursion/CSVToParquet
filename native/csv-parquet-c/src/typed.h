/* Typed column values shared by the CSV and JSON converters: included by csv.c and json.c, so the per-value calls
   inline. Every parse is exact and fails rather than round, truncate or guess. */
#ifndef CP_TYPED_H
#define CP_TYPED_H

#include <stdio.h>

#include "cp.h"

static inline int append_def(cp_column *col, uint8_t present) {
    if (col->rows == col->def_cap) {
        uint8_t *d = (uint8_t *)cp_grow_array(col->def, &col->def_cap, col->rows + 1, 1);
        if (!d) return -1;
        col->def = d;
    }
    col->def[col->rows++] = present;
    return 0;
}

static inline void *append_slot(cp_column *col) {
    if (col->count == col->cap) {
        void *v = cp_grow_array(col->values, &col->cap, col->count + 1, col->value_size);
        if (!v) return NULL;
        col->values = v;
    }
    return (uint8_t *)col->values + col->count++ * col->value_size;
}


/* Appends one non-empty typed value. Returns 0, or -1 with the reason in *why / *suffix. */
static inline int append_typed(cp_column *col, const uint8_t *v, size_t n, const char **why, const char **suffix) {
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
            return -1; /* the message adds " (DECIMAL(p,s))", see cp_put_reason */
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

/* Completes "value X " after a failed append_typed, like the Rust engine's Builder::append_parsed: the reason, the
   integer suffix (" for BIGINT"), or " (DECIMAL(p,s))" for decimals. */
static inline void put_reason(cp_buf *m, cp_type t, const char *why, const char *suffix) {
    cp_buf_put(m, why, strlen(why));
    if (suffix) cp_buf_put(m, suffix, strlen(suffix));
    if (t.kind == CP_DECIMAL) {
        char text[32];
        int n = snprintf(text, sizeof text, " (DECIMAL(%d,%d))", t.precision, t.scale);
        cp_buf_put(m, text, (size_t)n);
    }
}

#endif
