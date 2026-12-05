# csvparquet: the C conversion library

`csvparquet` converts UTF-8 CSV and JSON records to ZSTD Parquet. It backs the `/api/convert/c/...` routes and is a port of the Rust library (`../finance-parquet`) to portable C11. Its only dependency is zstd 1.6.0, compiled in from `third_party/zstd`. Both engines follow the same rules:

- **Types are inferred from every value**, and a column only gets a type every one of its values converts to without loss. Integers with leading zeros or `+` stay text; plain decimals become `DECIMAL(18|38, s)`; integers beyond 64 bits become `DECIMAL(38,0)`; scientific notation becomes `DOUBLE` only when a double holds every value exactly. ISO dates and timestamps become `DATE`, `TIMESTAMP`, `TIMESTAMP_NS` or `TIMESTAMPTZ`.
- **The conversions are exact.** Decimal text becomes a scaled 128-bit integer without rounding. A declared FLOAT or DOUBLE accepts its exact binary value and its shortest round-trip decimal spelling, including equivalent exponents and trailing zeros. For example, FLOAT accepts `0.1` and `16777216`. Sending `16777217` as FLOAT or `1.235` as DECIMAL(10,2) returns an error naming the value.
- **The CSV dialect is strict RFC 4180.** An unquoted empty field is NULL; a quoted empty field is `""` in a VARCHAR column.
- **JSON is strict RFC 8259** (no trailing commas, comments, `NaN` or unescaped control characters): a top-level array of objects, or objects separated by whitespace such as NDJSON. Objects become `STRUCT` and arrays `LIST` columns; JSON strings only ever become dates and timestamps; a key with values of different kinds becomes `VARCHAR` holding each value's JSON text, including quotes and escapes on strings. This rule applies recursively to struct fields and list items. Duplicate keys in one object and keys that differ only in case are errors.
- **The error messages are the Rust library's, word for word**, including the line, byte, column and value, and names quoted the way Rust's `{:?}` quotes them (`\u{a0}`, `\u{301}`, from Rust 1.97's Unicode 17 tables in `src/debugtab.h`).

The ASP.NET host (`src/CsvToParquet.Api/CParquetConverter.cs`) feeds every upload, CSV or JSON, to a **session** while it arrives: the spooled body is memory-mapped, and every megabyte or so the session is handed the bytes received so far. The Parquet bytes come back through a write callback, so the library does no file I/O.

## ABI (version 5)

```c
int32_t cp_abi_version(void);           /* 5 */
int32_t cp_configure(int32_t threads);  /* starts the shared pool (0 = one worker per logical processor); returns its size */

/* a conversion fed while the input arrives: CSV, or JSON with options->format = CP_FORMAT_JSON */
int32_t cp_session_open(const cp_options *options, cp_session **session, char *message, size_t capacity);
int32_t cp_session_feed(cp_session *session, const uint8_t *data, uint64_t length, const cp_host *host,
                        char *message, size_t capacity);
int32_t cp_session_finish(cp_session *session, const uint8_t *data, uint64_t length, const cp_host *host,
                          char *message, size_t capacity);
void cp_session_close(cp_session *session);

/* the same for an input that is all there: open, finish, close */
int32_t cp_convert_csv(const uint8_t *data, uint64_t length, const cp_options *options, const cp_host *host,
                       char *message, size_t capacity);

/* JSON records held in memory: a JSON session fed once (delimiter 0) */
int32_t cp_convert_json(const uint8_t *data, uint64_t length, const cp_options *options, const cp_host *host,
                        char *message, size_t capacity);
```

Version 5 added JSON sessions: `cp_options.format` chooses CSV or JSON for `cp_session_open`, and `cp_column_spec.type` gives a JSON column's type by the name the summaries use, nested types included, such as `STRUCT("a" BIGINT, "tags" VARCHAR[])`. Version 4 added `cp_convert_json`.

`include/csvparquet.h` documents the structs, column kinds and status codes:

| Status | Meaning | HTTP status |
|---|---|---|
| 0 | OK | 200 |
| 1 | invalid input | 422 |
| 2 | internal failure: out of memory, or a host callback failed | 500 |
| 3 | cancelled | — |
| 4 | bad options | 400 |

On success, `message` holds `{"rows":N,"rowGroups":N,"columns":[{"name":..,"type":..}]}`. The `"columns"` member is left out when the summary would not fit in the buffer. Otherwise `message` holds the error text.

- **Feeding.** Each `cp_session_feed` passes everything received so far, at an address that may change between calls (a host that grows a mapping); every byte once passed must stay readable at that address until `cp_session_close`. A feed returns once the new bytes are chunked and their tasks queued. A failure is returned as soon as it is certain: for CSV a bad header at once, and invalid UTF-8 once every chunk before it is checked; for JSON invalid UTF-8 once every byte before it is checked. Any other JSON error waits for `cp_session_finish`, because invalid UTF-8 later on would outrank it. The session then stays failed.
- **The host's callbacks.** `write` receives the file in order; `write(NULL, 0)` means *drop everything written so far*. `begin(columns, rows)` comes once, before the first byte that can no longer be dropped: from then on only internal failures (memory, the host, cancellation) can stop the conversion, so a host may start sending the file. `is_cancelled` is polled about every 50 ms. Every callback runs on the thread that made the current call.
- **Schemas.** With `CP_SCHEMA_EXACT` the output holds exactly the given columns and types, and row groups are built and written while the input arrives; a JSON exact schema takes scalar types only. With `CP_SCHEMA_EXPECTED` the schema is a guess at every column's inferred type: for CSV the whole header in order, for JSON every top-level key in order of first appearance, with its type by name. The host remembers the types of earlier uploads with the same CSV header or the same first JSON record's keys. Row groups are built with the guess while the input arrives, and every value is still observed for inference. If inference over the whole file agrees, the result is kept and `begin` follows the last byte almost at once. If not, the host is told to drop what it received and the file is converted again with the inferred types. A JSON guess naming a type inference never gives (or nesting too deeply) is ignored. **The output is always what inference alone would give.** Without a schema, inference runs while the input arrives, and the rows are built and streamed after the last byte.
- **Concurrency.** Sessions are independent and every call is thread-safe; a session is used by one thread at a time. All conversions share the one pool, and `cp_options.threads` caps how many of a conversion's tasks run at once (0 = no cap). The pool lives as long as the process, so the library must never be unloaded.
- **Failure handling.** The library never aborts the process. Every allocation is checked, and running out of memory returns status 2. Internal sizes are checked for overflow, and the parser never reads outside the input.
- **Exports.** The binaries export exactly these eight functions; `build.sh` fails if they export anything else.

## How it works

Every conversion runs on one **process-wide worker pool**, started by `cp_configure` (or the first conversion) with one worker per logical processor. On Windows the workers are placed in every processor group, so servers with more than 64 logical processors use all of them.

A conversion queues **small tasks** with priorities. A free worker serves the oldest conversion with work waiting and takes its most urgent task. One upload therefore keeps every core busy, and concurrent uploads fill each other's gaps instead of each starting threads of its own. The calling thread only orders the work: it writes finished row groups through the callback and polls for cancellation.

The CSV (`src/csv.c`) and JSON (`src/json.c`) sessions share their plumbing in `src/session.c`: the input and host checks, the failure bookkeeping, cancellation polling and waiting, host writes, the restart after a dropped guess, the summary and the exported entry points.

1. **Header.** As soon as the header record has arrived: detects a UTF-8 BOM, rejects UTF-16, CR-only line endings, NUL characters, empty or duplicate names (ASCII case-insensitive, as DuckDB binds them) and invalid UTF-8.
2. **Chunks on a fixed grid.** Quotes and line feeds are counted per block (64 KiB to 1 MiB, from the expected length: at least eight blocks per worker), sixteen bytes at a time with SSE2, in parallel when many blocks are waiting. For every multiple of the block size, the first line feed at or after it with an even number of quotes before it ends a chunk. The cuts depend only on the bytes, so a session fed in any pieces cuts exactly where a whole-input conversion does, and produces the same file byte for byte.
3. **One task per chunk.** It validates the chunk's UTF-8 (invalid UTF-8 anywhere is then the reported error, whatever the chunking). Then, depending on what is known, it does one of these:
   - observes every value into its worker's type state; merging states is AND, OR and MAX, so order does not matter, and each worker writes a private copy padded to whole cache lines;
   - parses the chunk into typed column segments with an exact schema;
   - does both with an expected schema, where a value that does not fit ends the guess;
   - after inference, parses it with the inferred types.
4. **Row groups.** Parsed chunks are grouped greedily into row groups of up to 122,880 rows, the same size whatever the core count. One task per column of a closed group encodes its column chunk, ahead of any later parsing. The input in flight is bounded by a window of `4 + workers / 4` row groups' worth (at most 256 MB), not counting the group being filled. Each column chunk holds:
   - V1 data pages with RLE definition levels, PLAIN values, and dictionary encoding for repetitive strings;
   - ZSTD-compressed pages;
   - min/max statistics for filter push-down.

   The Thrift footer carries the logical types DuckDB expects.

Errors come from the earliest failing chunk, so a parallel parse reports exactly what a serial parse would; the unit tests and the fuzzer check this with chunks as small as one byte, fed in pieces as small as one byte. A cancelled or failed conversion lets its queued tasks drain without doing work and releases everything only once none is running.

### JSON

A JSON session (`src/json.c`) follows the Rust engine's `json.rs` step for step, so that types, values and messages agree, and works on the bytes as they arrive:

1. **UTF-8 and structure.** Each 1 MiB span is checked as UTF-8 once its bytes (and the three after it) have arrived, and each 64 KiB block of the records is summarised: its parity of unescaped quotes, and its change in bracket depth whether it starts inside or outside a string. Quotes count as escaped after an odd run of backslashes, as in simdjson, and the masks are built 64 bytes at a time with SSE2. A block is summarised for an escaped and an unescaped first byte (they differ only when it starts with a quote or backslash), so no block looks back at the bytes before it. Several tasks' worth of new bytes, such as a whole input, are scanned in parallel; a feed's megabyte is scanned on the calling thread.
2. **Chunks where Rust cuts them, once certain.** The block summaries give every block's starting state, and a search resumed where the bytes ran out finds the boundaries by the Rust rule: the first top-level record end at least `target` bytes after the previous boundary, where `target` is `length / (2 x workers)` (1-16 MiB) for a known length and 4 MiB otherwise. A record end becomes a boundary only once it is certain to lie before the records' end: once a byte follows it (NDJSON), or something other than whitespace does (an array, whose end is its closing bracket). The boundaries therefore depend only on the bytes and the target, never on how the input arrived; on valid JSON they, and so the row groups, are the Rust engine's.
3. **Inference.** As soon as a chunk's bytes are known to be valid UTF-8, one task parses every record with a strict reader that reports Rust's errors at Rust's offsets. The task records each position's shape: the kinds seen, a scalar type state, and fields in order of first appearance. The shapes merge in chunk order into one tree, which becomes the column types, with Rust's checks for empty keys and keys that differ only in case.
4. **Build.** One task per chunk shreds its records into leaf columns. Each value carries a Dremel repetition and definition level. A missing key, a null and an empty list each record the level at which the value stops. Values point into the input, except strings that had escapes. Every 122,880 records the task notes where each leaf's next row group starts. With an exact schema the chunks are built while the input arrives; without a schema they are built after inference, which parses each chunk a second time.
5. **Expected types: one parse.** With expected types, inference and the build are one task per chunk, run while the input arrives, and each record is parsed once: every value is observed for inference, then appended to its column. The shapes come out exactly as inference alone records them. The first key the types lack, or value they do not fit, is a misfit. That chunk is then parsed again for inference alone, so its shape or error is exactly inference's. What was built is dropped (`write(NULL, 0)`), the shapes already observed are kept, and the conversion goes on as if it had no schema.
6. **Encode and write.** One task per leaf column encodes all of a chunk's row groups. The calling thread writes them in order. The footer describes the schema tree: optional groups for structs, 3-level `LIST` groups (`<name> (LIST)` / `repeated group list` / `element`), and `path_in_schema` for each leaf.

At most `workers + 2` chunks are built or waiting to be written at once. Every error is the one a serial parse of the whole input would meet first, whatever the chunking: invalid UTF-8 anywhere, then the layout (an array without its closing bracket, say), then the earliest chunk's error. A chunk's error is reported only once every earlier chunk has parsed cleanly, which also means that chunk starts at a true record boundary. Definition levels are bytes. A schema nesting deeper than 255 levels (127 lists, or 255 objects) is rejected: DuckDB cannot read deeper levels, and fails in a way that invalidates the whole database. Expected types are kept only when they equal the inferred tree, field names and order included.

### The CSV structural index

Records are parsed 64 bytes at a time: AVX2 (or SSE2 on older x64 CPUs) builds bit masks of the quote characters and of the separators (delimiters and line feeds), the prefix XOR of the quote mask marks the bytes inside quotes, and each field ends at the next separator outside quotes, found by counting trailing zeros. A record whose quoting is anything but regular (a quote inside an unquoted field, a closing quote followed by something other than a separator) is parsed again by the byte-by-byte parser, which reports exactly the same error. On the 500 MB benchmark file the record loop runs 12-15% faster than the SSE2 field scanner it replaces; files of long text fields parse at the same speed, and other targets keep the scalar parser.

## Speed

On the 4-core build container, a 196 MB NDJSON file (1 million records with ten fields: integers, decimals, dates, timestamps, strings, booleans) held in memory converts in 0.27-0.28 s (700+ MB/s), against 0.49 s for the Rust library, and 0.83 s on one worker. It uses 63 MB of memory beyond the input (Rust 90 MB). Fed while it arrives over a 1 Gbit/s link, a 210 MB JSON upload is converted by the time its last byte arrives when its first record's keys were seen before, and about 0.2 s after it with inferred types ([README](../../README.md#performance)).

The 500 MB benchmark CSV (3.9 million rows, 12 columns) held in memory converts in 1.06-1.10 s, 0.92 s with a correct expected schema (inference and building share one parse) and 0.79 s with an exact one. Fed while it arrives over a 1 Gbit/s link, the file is complete 0.95 s after the last byte with inferred types and about 0.02 s with a known schema. Peak memory is bounded by the window of row groups in flight, about 130 MB for this file. See the [README](../../README.md#performance) for the end-to-end numbers.

## Build

```sh
./build.sh test        # 1,149,000+ unit checks under AddressSanitizer + UndefinedBehaviorSanitizer (clang)
./build.sh native      # build/libcsvparquet.so for this machine
./build.sh fuzz        # libFuzzer harnesses: build/fuzz_csv and build/fuzz_json corpus/
./build.sh prebuilt    # win-x64, win-arm64 and linux-x64 into ../prebuilt/<rid>/
```

- **The bundled DLLs** are built with LLVM-MinGW 20261117 (UCRT), chosen through `CC_WIN_X64` and `CC_WIN_ARM64` as in [native/README.md](../README.md#how-the-c-binaries-were-built). They import only `kernel32` and the Universal CRT.
- **Without those variables**, win-x64 is built with MinGW-w64 GCC and win-arm64 with Zig. win-x64 always uses MinGW's own C99 `printf` (`__USE_MINGW_ANSI_STDIO=1`), because the `msvcrt.dll` that GCC links against does not support `%zu`.
- **linux-x64** is built with Zig 0.17.1 and targets glibc 2.28.

## Testing

- **Unit tests.** `tests/test_main.c` and `tests/test_json.c` make 1,149,000+ checks under ASan and UBSan, and pass under ThreadSanitizer too. They cover:
  - inference, decimals and known hard double and float inputs;
  - temporal parsing and UTF-8;
  - whole conversions with 1 to 8 threads, including 300,000-row multi-chunk files;
  - cancellation at many points and failing writes;
  - late errors, explicit schemas, option validation, and summaries too long for the buffer;
  - chunked parses compared with serial ones, for every chunk size from 1 byte up to the file size;
  - **sessions**: 22 inputs fed at every cut point and byte by byte, with every schema mode, and a 4 MB file in random pieces with a small window, must give the whole-input conversion's status, message and Parquet bytes; a right expected schema keeps what was built during the feed, a wrong one (a misfit, or a wider type) is dropped and gives inference's file; failures certain before the end are reported by a feed;
  - **the structural index** against the scalar parser on 60,000 random inputs with every mask builder: the same records, fields, flags, errors and positions;
  - six conversions running at once on the shared pool;
  - **JSON**:
    - every error message, word for word as the Rust engine writes it, offsets included;
    - Rust's `{:?}` formatting of names and previews;
    - the parallel block scan against a byte-at-a-time scan on 3,000 random inputs with 64-256-byte blocks;
    - 1,500 random documents, valid and broken, converted whole and in chunks of 1-64 bytes, which must agree;
    - nesting at the 255- and 512-level limits;
    - a failing writer, cancellation, and five JSON conversions at once;
    - **JSON sessions**: 25 inputs fed at every cut point and byte by byte, with chunks of 1, 8 and the default size, and 300 random documents fed in random pieces with random chunk sizes, in every schema mode (inference, an exact schema, the inferred types expected, and two kinds of wrong expected types), must give the whole-input conversion's status, message and Parquet bytes; a 3.7 MB document in random pieces with real block sizes too, where right expected types are never dropped and types disproved by the last record are dropped exactly once; invalid UTF-8 fails the very feed that completes its 1 MiB span, any other error only the finish; the type-name rules for expected and exact schemas; and a count of chunk parses, where right expected types parse each chunk once, as an exact schema does, and half as often as inference followed by a build.
- **Float parsing.** The rounding implementation was checked against Python on about 1.27 million generated literals. `test_csvparquet --double` and `--float` print IEEE bits for accepted input and `error` for inputs that lose precision. The unit tests cover both exact and shortest round-trip spellings and values at the representability boundaries.
- **Fuzzing.** `tests/fuzz_csv.c` converts each input unchunked and in tiny chunks, and requires the same status, message, rows and types. With the same chunks, a session fed at pseudo-random cut points must give exactly the whole-input result, Parquet bytes included, as must sessions given the inferred types as an expected schema, and a wrong one. It also checks that the structural index parses every input like the scalar parser, and that a successful output is framed by `PAR1` with a well-formed Thrift footer. Optional runs inject a failing writer and cancellation. Fuzzing the session code found one race: a task of a dropped guess could free its segment after a rebuild had queued its chunk again; the task now lets go of everything before it reports itself done. After that fix: 1.2 million inputs in 40 minutes on two workers, then the run recorded below with the structural index.
- **JSON fuzzing.** `tests/fuzz_json.c` converts each input whole and in tiny chunks and scan blocks (status and message must agree), checks the block scan against the byte-at-a-time rule, and checks a declared schema, a failing writer and cancellation. It also feeds each input to a session in pseudo-random pieces, with the chunked run's chunk size, and requires its status, message and Parquet bytes; then twice more with the inferred types expected, right and wrong. 14 minutes on three workers ran 5.1 million inputs without a failure before sessions; 20 minutes ran 1.6 million more with them, and 10 minutes ran 1.9 million more with the single parse for expected types.
- **JSON against Rust.** Each test checked status, message, column types, and every value read back by DuckDB and by PyArrow (`native/csv-parquet-c` has no test dependency on Python; these ran in the build container):
  - 3,000 random documents: nested objects and lists, every scalar form, escapes, non-ASCII keys, mutations into invalid JSON, declared schemas and small row groups;
  - 1,500 more with the C engine forced into chunks of 1-333 bytes and scan blocks of 64 bytes and up;
  - multi-megabyte valid and broken inputs, split into chunks by both engines;
  - a 196 MB NDJSON file, value for value;
  - sessions of both libraries, fed through their C ABIs in random pieces: 1,350 random documents and six multi-megabyte ones, each with no schema, the inferred types expected and wrong expected types, against the C library's whole conversion.
- **Differential tests (CSV).** Randomized CSVs were converted by both libraries, mixing every type with dirty values, quoting, CRLF, empty fields and explicit schemas. Statuses, messages, schemas and every value agreed on 3,200 files. Both libraries also produce byte-identical Parquet to their previous versions on the 500 MB benchmark file.
- **Statistics and DuckDB-WASM.** The min/max and null-count statistics of every column chunk were checked against the data of their row groups. DuckDB-WASM 1.4.3, the version the benchmark client bundles, read every type with exact values in headless Chromium. For JSON it read nested lists, structs, lists of structs, empty and null lists, and the 210 MB financial file exactly as it reads the Rust engine's files; that comparison included a checksum over every field.
- **.NET tests.** The API tests run the accuracy suite against both engines. `CEngineTests` checks value-for-value equality with the Rust output, wide files, concurrent requests and identical error messages; `StreamingTests` covers compressed uploads, kept results with range requests, the schema cache (CSV headers and first JSON records) and early failures on both engines, for CSV and JSON.
