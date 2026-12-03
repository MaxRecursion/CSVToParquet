/*
 * csvparquet: converts UTF-8 CSV and JSON records to ZSTD-compressed Parquet with lossless whole-file type inference.
 *
 * The host (the ASP.NET Core service) hands the upload over as memory it keeps readable, either whole or piece by piece
 * while it is still arriving, and receives the Parquet file through a write callback, so this library does no file
 * I/O and needs nothing from the OS beyond threads.
 *
 * Every entry point is safe to call concurrently. A conversion never aborts the process: every failure, including
 * running out of memory, is returned as a status code with a message.
 */
#ifndef CSVPARQUET_H
#define CSVPARQUET_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#if defined(_WIN32)
#  if defined(CSVPARQUET_BUILD)
#    define CP_EXPORT __declspec(dllexport)
#  else
#    define CP_EXPORT
#  endif
#  define CP_CALL __cdecl
#else
#  define CP_EXPORT __attribute__((visibility("default")))
#  define CP_CALL
#endif

/* Bumped whenever an exported signature, a struct layout or a code below changes. */
#define CP_ABI_VERSION 5

/* Status codes. */
#define CP_OK 0
#define CP_INVALID_INPUT 1 /* the data cannot be converted (HTTP 422) */
#define CP_INTERNAL 2      /* server-side failure, such as out of memory or a failed write (HTTP 500) */
#define CP_CANCELLED 3
#define CP_BAD_OPTIONS 4   /* unusable options (HTTP 400) */

/* Column kinds for an explicit schema; the values are part of the ABI. */
enum cp_kind {
    CP_VARCHAR = 1,
    CP_BOOLEAN = 2,
    CP_TINYINT = 3,
    CP_SMALLINT = 4,
    CP_INTEGER = 5,
    CP_BIGINT = 6,
    CP_FLOAT = 7,
    CP_DOUBLE = 8,
    CP_DECIMAL = 9,       /* precision 1-38, scale 0-precision */
    CP_DATE = 10,
    CP_TIMESTAMP = 11,    /* microseconds, no time zone */
    CP_TIMESTAMP_NS = 12, /* nanoseconds, no time zone */
    CP_TIMESTAMPTZ = 13,  /* microseconds, UTC instant */
    CP_TIME = 14          /* microseconds */
};

/* What a session converts (cp_options.format). */
#define CP_FORMAT_CSV 0
#define CP_FORMAT_JSON 1 /* records: a JSON array of objects, or objects separated by whitespace (NDJSON) */

/* How cp_options.schema is used. */
#define CP_SCHEMA_EXACT 0    /* the output holds exactly these columns and types; a value that does not fit is an error */
#define CP_SCHEMA_EXPECTED 1 /* a guess at every column's inferred type (for example from an earlier upload): the
                                conversion starts building with them at once and keeps the result only if inference over
                                every value gives the same columns and types; otherwise it converts with the inferred
                                ones. The output is always what inference alone would give. For CSV the guess names the
                                whole header in order; for JSON every top-level key in order of first appearance, and a
                                JSON guess naming a type inference never gives is ignored. */

typedef struct cp_column_spec {
    const char *name; /* NUL-terminated UTF-8; must match a CSV header name, or a JSON key, exactly */
    int32_t kind;
    int32_t precision;
    int32_t scale;
    int32_t reserved;
    const char *type; /* JSON only, or NULL: the type exactly as the summaries name it, such as DECIMAL(18,2) or, in
                         an expected schema, a nested type like BIGINT[] or STRUCT("a" BIGINT, "tags" VARCHAR[]);
                         kind, precision and scale are then ignored. An exact schema takes scalar types only. */
} cp_column_spec;

typedef struct cp_options {
    int32_t struct_size;        /* sizeof(cp_options) */
    int32_t zstd_level;         /* 1-22 */
    int32_t delimiter;          /* CSV: one ASCII byte other than '"', '\r' or '\n'; JSON: 0 */
    int32_t threads;            /* most of this conversion's tasks running at once; 0 = the whole shared pool */
    int64_t max_row_group_rows; /* 0 = 122880 */
    int32_t schema_count;       /* 0 = infer every column from the data */
    int32_t schema_mode;        /* CP_SCHEMA_EXACT or CP_SCHEMA_EXPECTED */
    const cp_column_spec *schema;
    int64_t expected_length;    /* bytes the input will have, if known (0 = unknown); only sizes the work units */
    int32_t format;             /* cp_session_open: CP_FORMAT_CSV or CP_FORMAT_JSON */
    int32_t reserved;
} cp_options;

/* Receives the Parquet file in order. Return 0 to continue; anything else stops the conversion with CP_INTERNAL.
   A call with data == NULL and length == 0 means: drop everything written so far, the file starts again (it happens
   only before `begin`, when a CP_SCHEMA_EXPECTED guess turned out wrong). */
typedef int32_t (CP_CALL *cp_write_fn)(void *context, const uint8_t *data, size_t length);

/* Called once, before the first byte that can no longer be dropped: from here on the conversion fails only for
   internal reasons (memory, the host, cancellation), never because of the data, so the host may start sending the file.
   `columns_json` is [{"name":"..","type":".."}, ...] and `rows` the row count. Return 0 to continue. */
typedef int32_t (CP_CALL *cp_begin_fn)(void *context, const char *columns_json, int64_t rows);

/* Returns non-zero once the request is cancelled. Polled about every 50 ms. */
typedef int32_t (CP_CALL *cp_cancel_fn)(void *context);

/* The host's callbacks. All of them are called only on the thread that made the current library call. */
typedef struct cp_host {
    int32_t struct_size; /* sizeof(cp_host) */
    int32_t reserved;
    void *context;
    cp_write_fn write;
    cp_begin_fn begin;          /* may be NULL */
    cp_cancel_fn is_cancelled;  /* may be NULL */
} cp_host;

CP_EXPORT int32_t CP_CALL cp_abi_version(void);

/*
 * Starts the process-wide worker pool that every conversion shares, with `threads` workers (0 = one per logical
 * processor, across every processor group on Windows), and returns its size. Call it once before the first conversion
 * to choose the size; later calls, and conversions, keep the existing pool. The pool lives as long as the process, so
 * never unload the library.
 */
CP_EXPORT int32_t CP_CALL cp_configure(int32_t threads);

/*
 * Converts `length` bytes of UTF-8 CSV (with a header row) to ZSTD Parquet, written through `host->write`.
 * On CP_OK, `message` receives a JSON summary: {"rows":N,"rowGroups":N,"columns":[{"name":"..","type":".."}]}, without
 * "columns" when the summary would not fit in `message_capacity`. Otherwise it receives the error text, truncated to
 * fit. `message` is always NUL-terminated when capacity > 0.
 */
CP_EXPORT int32_t CP_CALL cp_convert_csv(const uint8_t *data, uint64_t length, const cp_options *options,
                                         const cp_host *host, char *message, size_t message_capacity);

/*
 * Converts `length` bytes of UTF-8 JSON records to ZSTD Parquet, written through `host->write`, and returns like
 * cp_convert_csv: a JSON session fed once. The input is a JSON array of objects, or objects separated by whitespace
 * (such as newline-delimited JSON). Nested objects become STRUCT and arrays LIST columns; a key whose values have
 * different kinds becomes VARCHAR holding each value's JSON text; JSON strings only ever become dates and timestamps.
 * With an exact schema the output holds exactly those keys, matched exactly; other keys are checked but skipped.
 * Types, values and messages are the Rust engine's (native/finance-parquet).
 */
CP_EXPORT int32_t CP_CALL cp_convert_json(const uint8_t *data, uint64_t length, const cp_options *options,
                                          const cp_host *host, char *message, size_t message_capacity);

/*
 * A conversion fed while the input arrives: CSV, or JSON with cp_options.format = CP_FORMAT_JSON. Each call passes the
 * input received so far: `data` points at its
 * first byte and `length` bytes are readable. The address may change between calls (a host that grows a mapping), but
 * every byte passed must stay readable at every address it was passed at, and unchanged, until cp_session_close.
 *
 * cp_session_feed does what it can with the bytes so far (chunking, UTF-8 checks, type inference, and with a schema
 * the conversion itself, writing finished row groups) and returns; it may wait for workers to bound memory. A failure
 * is returned as soon as it is certain: for CSV a bad header, or invalid UTF-8 with everything before it checked; for
 * JSON invalid UTF-8 with everything before it checked (any other JSON error could still be outranked by invalid UTF-8
 * later on, and is reported by cp_session_finish).
 * cp_session_finish takes the complete input and returns like cp_convert_csv. A session is used by one thread at a
 * time and must be closed whatever happened.
 */
typedef struct cp_session cp_session;
CP_EXPORT int32_t CP_CALL cp_session_open(const cp_options *options, cp_session **session, char *message,
                                          size_t message_capacity);
CP_EXPORT int32_t CP_CALL cp_session_feed(cp_session *session, const uint8_t *data, uint64_t length,
                                          const cp_host *host, char *message, size_t message_capacity);
CP_EXPORT int32_t CP_CALL cp_session_finish(cp_session *session, const uint8_t *data, uint64_t length,
                                            const cp_host *host, char *message, size_t message_capacity);
CP_EXPORT void CP_CALL cp_session_close(cp_session *session);

#ifdef __cplusplus
}
#endif

#endif
