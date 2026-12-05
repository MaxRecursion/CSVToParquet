/*
 * Sessions: the exported entry points, which dispatch on the input format (csv.c, json.c), and the plumbing every
 * format shares. A session takes the input piece by piece while it arrives; every call passes the whole input so far,
 * and cp_session_finish the complete input. A whole-input conversion is a session finished in one call.
 */
#include <stdio.h>

#include "cp.h"

static cp_session_head *head_of(cp_session *s) { return (cp_session_head *)(void *)s; }

void cp_set_message(char *message, size_t cap, const char *text, size_t n) {
    if (!message || cap == 0) return;
    size_t k = n < cap - 1 ? n : cap - 1;
    /* do not split a UTF-8 sequence */
    while (k > 0 && k < n && ((unsigned char)text[k] & 0xC0) == 0x80) k--;
    memcpy(message, text, k);
    message[k] = 0;
}

size_t cp_line_of(const uint8_t *bytes, size_t len, size_t offset) {
    size_t line = 1;
    if (offset > len) offset = len;
    const uint8_t *p = bytes, *end = bytes + offset;
    while (p < end && (p = (const uint8_t *)memchr(p, '\n', (size_t)(end - p))) != NULL) {
        line++;
        p++;
    }
    return line;
}

/* ---- the plumbing (the driver: the thread calling cp_session_*) ---- */
void cp_session_poll(cp_session_head *h) {
    uint64_t now = cp_now_ms();
    if (now - h->last_poll >= 50) {
        h->last_poll = now;
        if (cp_poll_cancel(&h->cancel)) STORE_INT(&h->abort, 1);
    }
}

void cp_session_wait(cp_session_head *h) {
    cp_job_wait_locked(h->job, 50);
    cp_pool_unlock();
    cp_session_poll(h);
    cp_pool_lock();
}

void cp_session_internal(cp_session_head *h, cp_error *e) {
    if (e->code == CP_OK) cp_fail(e, CP_INTERNAL, "internal error");
    cp_pool_lock();
    if (!h->internal) {
        h->internal = 1;
        cp_error_move(&h->internal_err, e);
    }
    STORE_INT(&h->abort, 1);
    cp_pool_unlock();
    cp_error_free(e);
}

void cp_session_oom(cp_session_head *h) {
    cp_error e = CP_ERROR_INIT;
    CP_OOM(&e);
    cp_session_internal(h, &e);
}

int cp_session_cancelled(cp_error *err) {
    cp_fail(err, CP_CANCELLED, "conversion cancelled");
    return CP_CANCELLED;
}

int cp_session_write(cp_session_head *h, const uint8_t *data, size_t n, cp_error *err) {
    if (n && h->host->write(h->host->context, data, n) != 0) {
        cp_fail(err, CP_INTERNAL, "the host could not write the Parquet output");
        return CP_INTERNAL;
    }
    h->written += n;
    return CP_OK;
}

int cp_session_magic(cp_session_head *h, cp_error *err) {
    if (h->magic) return CP_OK;
    int rc = cp_session_write(h, (const uint8_t *)"PAR1", 4, err);
    if (rc == CP_OK) h->magic = 1;
    return rc;
}

int cp_session_discard(cp_session_head *h, cp_error *err) {
    if (h->written > 0 && h->host->write(h->host->context, NULL, 0) != 0) {
        cp_fail(err, CP_INTERNAL, "the host could not write the Parquet output");
        return CP_INTERNAL;
    }
    h->written = 0;
    h->magic = 0;
    for (size_t g = 0; g < h->nmeta; g++) free(h->meta_groups[g].columns);
    h->nmeta = 0;
    h->total_rows = 0;
    return CP_OK;
}

int cp_session_begin(cp_session_head *h, const char *columns, int64_t rows, cp_error *err) {
    if (h->host->begin && h->host->begin(h->host->context, columns, rows) != 0) {
        cp_fail(err, CP_INTERNAL, "the host stopped the conversion");
        return CP_INTERNAL;
    }
    return CP_OK;
}

int cp_session_summary(const cp_session_head *h, const cp_buf *columns, cp_buf *summary, cp_error *err) {
    char number[96];
    int n = snprintf(number, sizeof number, "{\"rows\":%lld,\"rowGroups\":%zu,\"columns\":", (long long)h->total_rows,
                     h->nmeta);
    cp_buf_put(summary, number, (size_t)n);
    cp_buf_put(summary, columns->data, columns->len - 1);
    cp_buf_byte(summary, '}');
    if (summary->failed) {
        CP_OOM(err);
        return CP_INTERNAL;
    }
    return CP_OK;
}

void cp_session_free_head(cp_session_head *h) {
    for (size_t g = 0; g < h->nmeta; g++) free(h->meta_groups[g].columns);
    free(h->meta_groups);
    cp_error_free(&h->internal_err);
    cp_error_free(&h->failure);
}

/* ---- the entry points ---- */
/* Checks a call's input and host, and makes them current. */
static int take_input(cp_session_head *h, const uint8_t *data, uint64_t length, const cp_host *host, cp_error *err) {
    if (host == NULL || host->struct_size < (int32_t)sizeof(cp_host) || host->write == NULL) {
        cp_fail(err, CP_BAD_OPTIONS, "missing or incompatible host callbacks");
        return CP_BAD_OPTIONS;
    }
    if (length > (uint64_t)SIZE_MAX) {
        cp_fail(err, CP_INVALID_INPUT, "the upload is too large for this process");
        return CP_INVALID_INPUT;
    }
    if (length > 0 && data == NULL) {
        cp_fail(err, CP_BAD_OPTIONS, "missing input");
        return CP_BAD_OPTIONS;
    }
    if ((size_t)length < h->avail) {
        cp_fail(err, CP_BAD_OPTIONS, "the input must keep every byte passed before");
        return CP_BAD_OPTIONS;
    }
    h->data = data;
    h->avail = (size_t)length;
    h->host = host;
    h->cancel.fn = host->is_cancelled;
    h->cancel.context = host->context;
    return CP_OK;
}

/* Records a failure: the session stays failed, and its tasks stop. */
static int fail_session(cp_session_head *h, int status, cp_error *err, char *message, size_t cap) {
    if (err->code == CP_OK) cp_fail(err, status, "conversion failed");
    h->status = status;
    cp_error_move(&h->failure, err);
    STORE_INT(&h->abort, 1);
    const char *text = cp_error_text(&h->failure);
    cp_set_message(message, cap, text, strlen(text));
    return status;
}

/* A call on a session that cannot take it: NULL, failed, or finished. */
static int unusable(const cp_session_head *h, char *message, size_t cap) {
    const char *text = h == NULL     ? "missing session"
                       : h->status   ? cp_error_text(&h->failure)
                                     : "the session is finished";
    cp_set_message(message, cap, text, strlen(text));
    return h == NULL ? CP_BAD_OPTIONS : h->status ? h->status : CP_BAD_OPTIONS;
}

CP_EXPORT int32_t CP_CALL cp_abi_version(void) { return CP_ABI_VERSION; }

CP_EXPORT int32_t CP_CALL cp_configure(int32_t threads) { return cp_pool_configure(threads > 0 ? threads : 0); }

CP_EXPORT int32_t CP_CALL cp_session_open(const cp_options *options, cp_session **session, char *message,
                                          size_t message_capacity) {
    cp_error err = CP_ERROR_INIT;
    if (session == NULL) {
        cp_set_message(message, message_capacity, "missing session", 15);
        return CP_BAD_OPTIONS;
    }
    int rc;
    if (options != NULL && options->struct_size >= (int32_t)sizeof(cp_options) && options->format != CP_FORMAT_CSV) {
        *session = NULL;
        if (options->format == CP_FORMAT_JSON) rc = cp_json_open(options, 0, session, &err);
        else cp_fail(&err, rc = CP_BAD_OPTIONS, "unknown input format");
    } else {
        rc = cp_csv_open(options, 0, session, &err);
    }
    if (rc != CP_OK) cp_set_message(message, message_capacity, cp_error_text(&err), strlen(cp_error_text(&err)));
    else cp_set_message(message, message_capacity, "", 0);
    cp_error_free(&err);
    return rc;
}

CP_EXPORT int32_t CP_CALL cp_session_feed(cp_session *s, const uint8_t *data, uint64_t length, const cp_host *host,
                                          char *message, size_t message_capacity) {
    cp_session_head *h = head_of(s);
    if (h == NULL || h->status != CP_OK || h->finished) return unusable(h, message, message_capacity);
    cp_error err = CP_ERROR_INIT;
    int rc = take_input(h, data, length, host, &err);
    if (rc == CP_OK) rc = h->format == CP_FORMAT_JSON ? cp_json_feed(s, &err) : cp_csv_feed(s, &err);
    if (rc != CP_OK) return fail_session(h, rc, &err, message, message_capacity);
    cp_error_free(&err);
    cp_set_message(message, message_capacity, "", 0);
    return CP_OK;
}

CP_EXPORT int32_t CP_CALL cp_session_finish(cp_session *s, const uint8_t *data, uint64_t length, const cp_host *host,
                                            char *message, size_t message_capacity) {
    cp_session_head *h = head_of(s);
    if (h == NULL || h->status != CP_OK || h->finished) return unusable(h, message, message_capacity);
    cp_error err = CP_ERROR_INIT;
    cp_buf summary = {0};
    h->final = 1;
    int rc = take_input(h, data, length, host, &err);
    if (rc == CP_OK) rc = h->format == CP_FORMAT_JSON ? cp_json_finish(s, &err, &summary) : cp_csv_finish(s, &err, &summary);
    h->finished = 1;
    if (rc != CP_OK) {
        cp_buf_free(&summary);
        return fail_session(h, rc, &err, message, message_capacity);
    }
    if (summary.len < message_capacity) {
        cp_set_message(message, message_capacity, (const char *)summary.data, summary.len);
    } else { /* thousands of columns: leave "columns" out rather than truncate the JSON */
        char compact[96];
        int n = snprintf(compact, sizeof compact, "{\"rows\":%lld,\"rowGroups\":%zu}", (long long)h->total_rows,
                         h->nmeta);
        cp_set_message(message, message_capacity, compact, n > 0 ? (size_t)n : 0);
    }
    cp_buf_free(&summary);
    cp_error_free(&err);
    return CP_OK;
}

CP_EXPORT void CP_CALL cp_session_close(cp_session *s) {
    cp_session_head *h = head_of(s);
    if (h && h->format == CP_FORMAT_JSON) cp_json_close(s);
    else if (h) cp_csv_close(s);
}

/* A whole input: a session of the given format, sized for its length and finished in one call. */
static int32_t convert(int format, const uint8_t *data, uint64_t length, const cp_options *options,
                       const cp_host *host, char *message, size_t message_capacity) {
    cp_error err = CP_ERROR_INIT;
    cp_session *s = NULL;
    int rc = format == CP_FORMAT_JSON ? cp_json_open(options, length, &s, &err) : cp_csv_open(options, length, &s, &err);
    if (rc != CP_OK) {
        cp_set_message(message, message_capacity, cp_error_text(&err), strlen(cp_error_text(&err)));
        cp_error_free(&err);
        return rc;
    }
    rc = cp_session_finish(s, data, length, host, message, message_capacity);
    cp_session_close(s);
    return rc;
}

CP_EXPORT int32_t CP_CALL cp_convert_csv(const uint8_t *data, uint64_t length, const cp_options *options,
                                         const cp_host *host, char *message, size_t message_capacity) {
    return convert(CP_FORMAT_CSV, data, length, options, host, message, message_capacity);
}

CP_EXPORT int32_t CP_CALL cp_convert_json(const uint8_t *data, uint64_t length, const cp_options *options,
                                          const cp_host *host, char *message, size_t message_capacity) {
    return convert(CP_FORMAT_JSON, data, length, options, host, message, message_capacity);
}
