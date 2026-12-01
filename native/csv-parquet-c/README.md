# csvparquet: the C conversion library

`csvparquet` converts UTF-8 CSV to ZSTD Parquet. It backs the `/api/convert/c/...` routes and is a port of the CSV path of the Rust library (`../finance-parquet`) to portable C11. Its only dependency is zstd 1.6.0, compiled in from `third_party/zstd`. Both engines follow the same rules:

- **Types are inferred from every value**, and a column only gets a type every one of its values converts to without loss. Integers with leading zeros or `+` stay text; plain decimals become `DECIMAL(18|38, s)`; integers beyond 64 bits become `DECIMAL(38,0)`; scientific notation becomes `DOUBLE` only when a double holds every value exactly. ISO dates and timestamps become `DATE`, `TIMESTAMP`, `TIMESTAMP_NS` or `TIMESTAMPTZ`.
- **The conversions are exact.** Decimal text becomes a scaled 128-bit integer without rounding. Scientific notation is converted to the correctly rounded double or float, with ties to even: the Clinger fast path where it is exact, otherwise big-integer refinement. Explicit schemas never round: `1.235` for `DECIMAL(10,2)` is an error naming the value.
- **The CSV dialect is strict RFC 4180.** An unquoted empty field is NULL; a quoted empty field is `""` in a VARCHAR column. The error messages are those of the Rust library, word for word, including the line, column and value.

The ASP.NET host (`src/CsvToParquet.Api/CParquetConverter.cs`) feeds the upload to a **session** while it arrives: the spooled body is memory-mapped, and every megabyte or so the session is handed the bytes received so far. The Parquet bytes come back through a write callback, so the library does no file I/O.

## ABI (version 3)

```c
int32_t cp_abi_version(void);           /* 3 */
int32_t cp_configure(int32_t threads);  /* starts the shared pool (0 = one worker per logical processor); returns its size */

/* a conversion fed while the input arrives */
int32_t cp_session_open(const cp_options *options, cp_session **session, char *message, size_t capacity);
int32_t cp_session_feed(cp_session *session, const uint8_t *data, uint64_t length, const cp_host *host,
                        char *message, size_t capacity);
int32_t cp_session_finish(cp_session *session, const uint8_t *data, uint64_t length, const cp_host *host,
                          char *message, size_t capacity);
void cp_session_close(cp_session *session);

/* the same for an input that is all there: open, finish, close */
int32_t cp_convert_csv(const uint8_t *data, uint64_t length, const cp_options *options, const cp_host *host,
                       char *message, size_t capacity);
```

`include/csvparquet.h` documents the structs, column kinds and status codes:

| Status | Meaning | HTTP status |
|---|---|---|
| 0 | OK | 200 |
| 1 | invalid input | 422 |
| 2 | internal failure: out of memory, or a host callback failed | 500 |
| 3 | cancelled | — |
| 4 | bad options | 400 |

On success, `message` holds `{"rows":N,"rowGroups":N,"columns":[{"name":..,"type":..}]}`. The `"columns"` member is left out when the summary would not fit in the buffer. Otherwise `message` holds the error text.

- **Feeding.** Each `cp_session_feed` passes everything received so far, at an address that may change between calls (a host that grows a mapping); every byte once passed must stay readable at that address until `cp_session_close`. A feed returns once the new bytes are chunked and their tasks queued. A failure is returned as soon as it is certain: a bad header at once, invalid UTF-8 once every chunk before it is checked. The session then stays failed.
- **The host's callbacks.** `write` receives the file in order; `write(NULL, 0)` means *drop everything written so far*. `begin(columns, rows)` comes once, before the first byte that can no longer be dropped: from then on only internal failures (memory, the host, cancellation) can stop the conversion, so a host may start sending the file. `is_cancelled` is polled about every 50 ms. Every callback runs on the thread that made the current call.
- **Schemas.** With `CP_SCHEMA_EXACT` the output holds exactly the given columns and types, and row groups are built and written while the input arrives. With `CP_SCHEMA_EXPECTED` the schema is a guess at every header column's inferred type (the host remembers the types of earlier uploads with the same header). Row groups are built with it while the input arrives, and every value is still observed for inference. If inference over the whole file agrees, the result is kept and `begin` follows the last byte almost at once. If not, the host is told to drop what it received and the file is converted again with the inferred types. **The output is always what inference alone would give.** Without a schema, inference runs while the input arrives, and the rows are built and streamed after the last byte.
- **Concurrency.** Sessions are independent and every call is thread-safe; a session is used by one thread at a time. All conversions share the one pool, and `cp_options.threads` caps how many of a conversion's tasks run at once (0 = no cap). The pool lives as long as the process, so the library must never be unloaded.
- **Failure handling.** The library never aborts the process. Every allocation is checked, and running out of memory returns status 2. Internal sizes are checked for overflow, and the parser never reads outside the input.
- **Exports.** The binaries export exactly these seven functions; `build.sh` fails if they export anything else.

## How it works

Every conversion runs on one **process-wide worker pool**, started by `cp_configure` (or the first conversion) with one worker per logical processor. On Windows the workers are placed in every processor group, so servers with more than 64 logical processors use all of them.

A conversion queues **small tasks** with priorities. A free worker serves the oldest conversion with work waiting and takes its most urgent task. One upload therefore keeps every core busy, and concurrent uploads fill each other's gaps instead of each starting threads of its own. The calling thread only orders the work: it writes finished row groups through the callback and polls for cancellation.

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

**The structural index.** Records are parsed 64 bytes at a time: AVX2 (or SSE2 on older x64 CPUs) builds bit masks of the quote characters and of the separators (delimiters and line feeds), the prefix XOR of the quote mask marks the bytes inside quotes, and each field ends at the next separator outside quotes, found by counting trailing zeros. A record whose quoting is anything but regular (a quote inside an unquoted field, a closing quote followed by something other than a separator) is parsed again by the byte-by-byte parser, which reports exactly the same error. On the 500 MB benchmark file the record loop runs 12-15% faster than the SSE2 field scanner it replaces; files of long text fields parse at the same speed, and other targets keep the scalar parser.

## Speed

On the 4-core build container, the 500 MB benchmark CSV (3.9 million rows, 12 columns) held in memory converts in 1.06-1.10 s, 0.92 s with a correct expected schema (inference and building share one parse) and 0.79 s with an exact one. Fed while it arrives over a 1 Gbit/s link, the file is complete 0.95 s after the last byte with inferred types and about 0.02 s with a known schema. Peak memory is bounded by the window of row groups in flight, about 130 MB for this file. See the [README](../../README.md#performance) for the end-to-end numbers.

## Build

```sh
./build.sh test        # 223,035 unit checks under AddressSanitizer + UndefinedBehaviorSanitizer (clang)
./build.sh native      # build/libcsvparquet.so for this machine
./build.sh fuzz        # libFuzzer harness: build/fuzz_csv corpus/
./build.sh prebuilt    # win-x64 (MinGW-w64 GCC), win-arm64 and linux-x64 (Zig) into ../prebuilt/<rid>/
```

- **win-x64** is built with MinGW's own C99 `printf` (`__USE_MINGW_ANSI_STDIO=1`), because the system `msvcrt.dll` does not support `%zu`. It imports only `kernel32` and `msvcrt`.
- **win-arm64** is linked by Zig against the Universal CRT.
- **linux-x64** targets glibc 2.28.

## Testing

- **Unit tests.** `tests/test_main.c` makes 223,035 checks under ASan and UBSan, and passes under ThreadSanitizer too. They cover:
  - inference, decimals and known hard double and float inputs;
  - temporal parsing and UTF-8;
  - whole conversions with 1 to 8 threads, including 300,000-row multi-chunk files;
  - cancellation at many points and failing writes;
  - late errors, explicit schemas, option validation, and summaries too long for the buffer;
  - chunked parses compared with serial ones, for every chunk size from 1 byte up to the file size;
  - **sessions**: 22 inputs fed at every cut point and byte by byte, with every schema mode, and a 4 MB file in random pieces with a small window, must give the whole-input conversion's status, message and Parquet bytes; a right expected schema keeps what was built during the feed, a wrong one (a misfit, or a wider type) is dropped and gives inference's file; failures certain before the end are reported by a feed;
  - **the structural index** against the scalar parser on 60,000 random inputs with every mask builder: the same records, fields, flags, errors and positions;
  - six conversions running at once on the shared pool.
- **Float parsing.** Checked bit for bit against Python's correctly rounded conversions on about 1.27 million generated literals. `test_csvparquet --double` and `--float` print the parsed bits of stdin lines for such comparisons.
- **Fuzzing.** `tests/fuzz_csv.c` converts each input unchunked and in tiny chunks, and requires the same status, message, rows and types. With the same chunks, a session fed at pseudo-random cut points must give exactly the whole-input result, Parquet bytes included, as must sessions given the inferred types as an expected schema, and a wrong one. It also checks that the structural index parses every input like the scalar parser, and that a successful output is framed by `PAR1` with a well-formed Thrift footer. Optional runs inject a failing writer and cancellation. Fuzzing the session code found one race: a task of a dropped guess could free its segment after a rebuild had queued its chunk again; the task now lets go of everything before it reports itself done. After that fix: 1.2 million inputs in 40 minutes on two workers, then the run recorded below with the structural index.
- **Differential tests.** Randomized CSVs were converted by both libraries, mixing every type with dirty values, quoting, CRLF, empty fields and explicit schemas. Statuses, messages, schemas and every value agreed on 3,200 files. Both libraries also produce byte-identical Parquet to their previous versions on the 500 MB benchmark file.
- **Statistics and DuckDB-WASM.** The min/max and null-count statistics of every column chunk were checked against the data of their row groups. DuckDB-WASM 1.4.3, the version the benchmark client bundles, read every type with exact values in headless Chromium.
- **.NET tests.** The API tests run the accuracy suite against both engines. `CEngineTests` checks value-for-value equality with the Rust output, wide files, concurrent requests and identical error messages; `StreamingTests` covers compressed uploads, kept results with range requests, the schema cache and early failures on both engines.
