/* Thrift compact protocol writer: the subset Parquet metadata needs. */
#include "cp.h"

static void varint(cp_buf *b, uint64_t v) {
    uint8_t tmp[10];
    int n = 0;
    while (v >= 0x80) {
        tmp[n++] = (uint8_t)(v | 0x80);
        v >>= 7;
    }
    tmp[n++] = (uint8_t)v;
    cp_buf_put(b, tmp, (size_t)n);
}

static uint64_t zigzag(int64_t v) { return ((uint64_t)v << 1) ^ (uint64_t)(v >> 63); }

void th_init(cp_thrift *t, cp_buf *out) {
    t->out = out;
    t->depth = 0;
    t->last[0] = 0;
}

static void field_header(cp_thrift *t, int16_t id, int type) {
    int16_t delta = (int16_t)(id - t->last[t->depth]);
    if (delta > 0 && delta <= 15) {
        cp_buf_byte(t->out, (uint8_t)((delta << 4) | type));
    } else {
        cp_buf_byte(t->out, (uint8_t)type);
        varint(t->out, zigzag(id));
    }
    t->last[t->depth] = id;
}

static void push(cp_thrift *t) {
    if (t->depth + 1 < (int)(sizeof t->last / sizeof t->last[0])) {
        t->depth++;
        t->last[t->depth] = 0;
    } else {
        t->out->failed = 1; /* deeper than Parquet metadata ever nests */
    }
}

void th_field_i32(cp_thrift *t, int16_t id, int32_t v) {
    field_header(t, id, TH_I32);
    varint(t->out, zigzag(v));
}

void th_field_i64(cp_thrift *t, int16_t id, int64_t v) {
    field_header(t, id, TH_I64);
    varint(t->out, zigzag(v));
}

void th_field_i16(cp_thrift *t, int16_t id, int16_t v) {
    field_header(t, id, TH_I16);
    varint(t->out, zigzag(v));
}

void th_field_byte(cp_thrift *t, int16_t id, int8_t v) {
    field_header(t, id, TH_BYTE);
    cp_buf_byte(t->out, (uint8_t)v);
}

void th_field_bool(cp_thrift *t, int16_t id, int v) { field_header(t, id, v ? TH_BOOL_TRUE : TH_BOOL_FALSE); }

void th_field_binary(cp_thrift *t, int16_t id, const void *p, size_t n) {
    field_header(t, id, TH_BINARY);
    varint(t->out, n);
    cp_buf_put(t->out, p, n);
}

void th_field_struct(cp_thrift *t, int16_t id) {
    field_header(t, id, TH_STRUCT);
    push(t);
}

void th_field_list(cp_thrift *t, int16_t id, int elem_type, size_t count) {
    field_header(t, id, TH_LIST);
    if (count < 15) {
        cp_buf_byte(t->out, (uint8_t)((count << 4) | (size_t)elem_type));
    } else {
        cp_buf_byte(t->out, (uint8_t)(0xF0 | elem_type));
        varint(t->out, count);
    }
}

void th_list_i32(cp_thrift *t, int32_t v) { varint(t->out, zigzag(v)); }

void th_list_binary(cp_thrift *t, const void *p, size_t n) {
    varint(t->out, n);
    cp_buf_put(t->out, p, n);
}

void th_list_struct(cp_thrift *t) { push(t); }

void th_end(cp_thrift *t) {
    cp_buf_byte(t->out, 0); /* STOP */
    if (t->depth > 0) t->depth--;
}
