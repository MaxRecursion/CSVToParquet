# Review of the Rust converter and multi-input routes

This reviews the work on branch `codex/rust-zstd-parquet-benchmark` (the bundled Rust library and the CSV, Base64 CSV and JSON ZSTD routes) against the goal: a high-performance ASP.NET Core minimal API on IIS that converts 100-500 MB payloads to ZSTD Parquet for DuckDB-WASM in a Blazor app, where **accuracy matters most**. Each finding was reproduced against the running service before it was fixed, and each fix is covered by a test.

## Findings

### Accuracy: silent data changes

Probed by posting adversarial columns to every route and reading the Parquet back (`AccuracyTests` now covers each case).

| Input | Previous Rust routes | DuckDB `/api/convert` | Now (ZSTD routes) |
|---|---|---|---|
| `00501`, `02134` (ZIP codes) | `501`, `2134` (BIGINT) | kept | kept, VARCHAR |
| `+14155551234` | `14155551234` (BIGINT) | kept | kept, VARCHAR |
| 30,000 integers, then `12.5` | DOUBLE | **`13`**: typed BIGINT from a 20,480-row sample and silently rounded | DECIMAL(18,1), exact |
| 30,000 integers, then `007` | `7` | `7` | VARCHAR, exact |
| `1200.05`, `-0.30` | DOUBLE | DOUBLE | DECIMAL(18,2), exact |
| `123456789.123456789` | `123456789.12345679` | `123456789.12345679` | DECIMAL(18,9), exact |
| `12345678901234567890` | VARCHAR | **`1.2345678901234567e+19`** (DOUBLE) | DECIMAL(38,0), exact |
| `2025-01-31T10:00:00Z`, `...+05:30` | **raw int64 epoch seconds** | TIMESTAMPTZ | TIMESTAMPTZ |
| `...10:00:00.123456789` | TIMESTAMP_NS | **truncated to microseconds** | TIMESTAMP_NS, exact |
| `2025-01-31`, `2025-02-30` | **whole file rejected** (422, no detail) | VARCHAR | VARCHAR |
| `01/31/2025` | VARCHAR | **guessed month-first** (DATE) | VARCHAR |
| ` 42`, `0x1F` | VARCHAR | `42`, `31` (BIGINT) | VARCHAR |
| `1.235` declared `DECIMAL(10,2)` | **truncated to 1.23** | rounded | 422 naming line, column and value |

Root causes: the Rust library used arrow-csv's regex-based inference (no leading-zero or calendar checks; offset timestamps written as `Timestamp(Second, tz)`) and arrow's decimal parser (truncates extra digits). DuckDB sniffs types from a 20,480-row sample and its VARCHAR→BIGINT cast rounds.

### Performance at 100-500 MB

- The Rust converter parsed and encoded **single-threaded** in each request. Its own scaling table showed DuckDB 2x faster from about 250k rows (~28 MB), so at the target sizes it was the slower engine: 12.0 s against DuckDB's 3.1 s for a 500 MB CSV here.
- JSON schema inference built a `serde_json::Value` tree per record, and explicit schemas validated every record in an extra pass.
- The ZSTD routes capped uploads at **256 MiB** by default (`MaxJsonUploadBytes`), so a 500 MB CSV, or the 667 MB Base64 of one, got 413.

### Robustness and API

- **The native library was not found on Linux distribution builds of .NET**: the loader built its path from `RuntimeInformation.RuntimeIdentifier`, which is `ubuntu.24.04-x64` there, so 17 of the 84 tests failed out of the box. A stale library would only fail on the first request, with no version check.
- Errors on the ZSTD routes had no detail (`"Invalid records or schema"`), and 400/415 returned bare status codes or JSON strings instead of ProblemDetails. Users of a 500 MB file need the line and column.
- No free-disk check (507) on the ZSTD routes, unlike `/api/convert`.
- Base64 was decoded inside the native call from the memory map rather than while the body arrived.
- No CORS support, although a Blazor WebAssembly client on another origin is the intended consumer.

### Deployment and repository

- The Blazor benchmark client (with a 34 MB DuckDB WASM file) was published into the API output by default; IIS deployments had to remember `-p:IncludeBenchmarkClient=false`.
- `artifacts/*.zip` (35 MB) committed release bundles that now contain an incompatible library.
- `global.json` pinned SDK 10.0.302 with `latestFeature`, which refuses every older 10.0 feature band.

## Changes

**Native library (`native/finance-parquet`, version 0.2.0, C ABI version 2).** Rewritten around two passes over the memory-mapped upload:

1. The input is split into row-group-sized chunks at record boundaries (CSV: a line feed after an even number of quotes, which is exact for strict RFC 4180 because any stray quote is an error in its own chunk; JSON: a structural scan). Errors are reported from the earliest failing chunk, so the result is exactly what a serial parse would give.
2. Pass one infers each column's type from every value (`scalar.rs`): the narrowest type every value converts to without loss. Pass two parses, converts and ZSTD-encodes chunks in parallel on one process-wide rayon pool and writes row groups in input order, with a bounded window of chunks in flight.

A strict CSV parser and a zero-copy strict JSON parser replace arrow-csv and arrow-json, so number text reaches the decimal parser unchanged; declared types never round. Parquet 2 pages, ZSTD level 1-22, 256 KiB dictionary pages, page statistics. 22 unit tests. Cross-compiled for win-x64 (MinGW-w64 GCC; exports exactly the three functions, imports only Windows system DLLs), win-arm64 and linux-x64 (glibc 2.28) with digests and build commands in `native/README.md`. The macOS binary was removed because it cannot be linked without Apple's SDK; the README explains building it on a Mac.

**API.**

- The loader derives the portable RID from the OS and architecture, checks `fp_abi_version` at start-up and fails naming the file.
- Problem details carry the converter's message (line, column, value) for 400/413/415/422/500/507.
- `MaxNativeUploadBytes` (2 GiB) replaces the 256 MiB cap on the ZSTD routes, plus the 507 disk check.
- Base64 is decoded while it is spooled, by the BCL decoder, which skips line breaks itself at about 2.2 GB/s; the byte-by-byte line-break stripping it replaces ran at 0.7 GB/s.
- New options: `delimiter` and `level`.
- `X-Parquet-Rows` and `X-Parquet-Schema` (the written schema, in the request header's format) response headers, and optional CORS (`Cors:AllowedOrigins`) exposing them.
- `NativeThreads` sizes the shared pool.

**DuckDB route.** `/api/convert` now detects types from every row (`DuckDbCsvSampleRows`, default -1), which removes the silent rounding at the cost of 2-3x conversion time. DuckDB 1.5 rejects HUGEINT and per-column DECIMAL type candidates, so it still types big integers and decimals as DOUBLE; the README steers exact workloads to the ZSTD routes.

**Deployment.** The benchmark client is opt-in (`-p:IncludeBenchmarkClient=true`), stale artifacts are removed, `global.json` accepts any .NET 10 SDK, and the README covers the IIS app-pool settings (AlwaysRunning, preload, one worker process).

## Results

On a 4-core, 16 GB Linux container, end to end over HTTP:

| | Before | After (Rust route) | After (C route) |
|---|---:|---:|---:|
| 500 MB CSV, ZSTD route | 12.02 s | **1.66 s** | **1.60 s** |
| 500 MB CSV as Base64 | 13.47 s | **1.69 s** | **1.66 s** |
| 210 MB JSON | 3.87 s | **0.81 s** | — |
| 500 MB CSV, DuckDB `/api/convert` | 2.46 s (sampled types) | 7.64 s (every row) | |

("Before" was measured in an earlier session; the rest were re-measured together after the C engine was added.) Every value of the 3.9M-row, 500 MB conversion matched the source; CSV, JSON and NDJSON of the same data produced identical Parquet. DuckDB-WASM 1.32.0 in headless Chromium read every inferred type, nested columns and a 100 MB file with exact values. Heap use stays flat as payloads grow.

Tests: 147 .NET tests (including real-Kestrel 100 MB uploads to the CSV and Base64 routes with an exact-sum check, CORS, and a property test of the Base64 decoder against `Convert.FromBase64String` over every buffer and read size), 22 Rust tests, and Codex's 7 Python HTTP tests against the comparison routes, all passing.

## Follow-up: the C engine

A second native engine, `csvparquet` (`native/csv-parquet-c`, portable C11 with zstd as its only dependency), now serves `/api/convert/c/csv-to-zstd-parquet` and `/api/convert/c/base64-csv-to-zstd-parquet`. It ports the Rust library's CSV path with the same type rules, exact conversions and error messages, and writes the Parquet file itself (Thrift footer, RLE/bit-packed definition levels, dictionary pages, ZSTD pages, statistics). The host memory-maps the upload, passes it in as one span and receives the file through a write callback, so the library does no I/O. `CParquetConverter` loads it at start-up with an ABI check, like the Rust library.

Building it surfaced four defects, three of which the Rust library shared:

- **Which error was reported depended on chunking.** Each chunk validated its UTF-8 before parsing, so a file with invalid UTF-8 late and a syntax or conversion error earlier reported one or the other depending on chunk size, and so on file size and core count. Both engines now validate every chunk's UTF-8 in a pass before any record is parsed. The fuzzer found this in its first minute by comparing chunked parses with serial ones.
- **A wide CSV's success was reported as a 422.** The JSON summary passed back in a 64 KiB buffer was truncated for files with roughly 1,500 or more columns, the API failed to parse it and answered 422. Both engines now leave out the column list when it would not fit, and the API omits `X-Parquet-Schema`, which could not have held it anyway.
- **One nanosecond timestamp read back as `infinity`.** DuckDB reserves the largest and smallest 64-bit values for +/-infinity, so `2262-04-11 23:47:16.854775807`, the last `TIMESTAMP_NS` instant, came back from DuckDB-WASM as `infinity`. Both engines now treat those instants as outside the range, so such a column stays text.
- **The C build script could ship a broken Windows DLL.** A compile error (MinGW checks `%zu` against `msvcrt`'s printf) went unnoticed inside a command substitution and the DLL linked without its exports. The script now stops on any error, checks each binary's exports, and the MinGW build uses MinGW's C99 printf so `%zu` formats correctly at run time.

Verification of the C engine:

- 1,876 unit checks under ASan and UBSan, including chunked-versus-serial parses at every chunk size from one byte.
- About 45 minutes of libFuzzer on 3 workers after the fix (2.7 million inputs), with the same chunked-versus-serial property plus Parquet framing, failing-writer and cancellation checks.
- Correctly rounded float parsing against Python on about 1.27 million literals.
- Statistics checked against the data of every row group.
- 3,200 randomized files converted by both engines with identical statuses, messages, schemas and values.
- DuckDB-WASM 1.4.3 in headless Chromium read every type from the C output with exact values.
- .NET tests running the accuracy suite and a 100 MB Kestrel upload against both engines.

Speed: profiling showed 128-bit arithmetic in decimal parsing, byte-at-a-time quote counting and field scanning as the gaps to Rust. With a 64-bit decimal fast path, eight-byte quote counting and SSE2 field scanning, the C library converts the 500 MB CSV in 0.99-1.07 s against Rust's 1.03 s. End to end over HTTP the two routes are within a few percent of each other, and the C route peaked at 131 MB of anonymous memory against Rust's 194 MB (262 MB after the multicore changes below). Both are 4-5x faster than DuckDB reading every row. The README lists what else makes the service faster without giving up accuracy.

## Follow-up: using every core

Both engines already ran on worker pools, but each task was a whole row group. On 4 cores, a 100 MB conversion kept the cores only 74-81% busy in its inference and build passes: each pass ended with workers waiting on the last large chunks. More cores made it worse, and the libraries compensated by cutting smaller row groups, so the file layout depended on the server.

**Changes**

- **Small tasks.** Both engines now split the work:
  - quote counting, UTF-8 validation and inference over chunks of 64 KiB to 1 MiB, at least eight per worker;
  - per row group of up to 122,880 rows, parsing by chunk, then encoding and compressing by column.

  Row groups keep the same size on any core count.
- **C: one shared pool.** The library has one process-wide pool (`cp_configure`, ABI 2), and each conversion queues prioritised tasks on it. Concurrent conversions fill each other's gaps instead of each starting threads that the API then had to ration between them.
- **Windows processor groups.** Both pools spread their workers over every processor group, for servers with more than 64 logical processors.

Two measurement-driven fixes along the way:
- **False sharing in C inference.** Workers' 96-byte inference states shared cache lines, which cost 70% more CPU. They are now private copies padded to whole cache lines.
- **Rust nested parallelism.** Parsing every row group's chunks in parallel made waiting tasks steal whole row groups and run 35% slower. Chunks are now parsed in parallel only when there are fewer row groups than workers.

**Results (4 cores)**

- **Utilisation:** 94-99% in the C engine's inference and build passes.
- **Library alone:** 2-9% faster across 100-500 MB for both engines.
- **End to end:** four concurrent 100 MB uploads on the C route take 19% less time.
- **Small files:** a 10 MB file is a few milliseconds slower, because it is now one well-sized row group.

**Verification**

- ThreadSanitizer is clean on the C unit tests, which now include six concurrent conversions.
- ASan/UBSan, the fuzzer, and the C-against-Rust comparison on single and multi-row-group files all pass.

## Follow-up: converting while the upload arrives

Ideas 1 and 3-7 from the list of further improvements: compressed uploads, remembered schemas, kept results with range requests, streamed responses, conversion during the upload, and SIMD parsing.

**Changes**

- **Sessions in both libraries (ABI 3).** A conversion is fed the bytes received so far, every megabyte or so. Chunks are cut on a fixed grid (the first record boundary after each multiple of the block size), so the file is the same however the bytes arrive. UTF-8 checks and inference run as chunks arrive; with an exact schema, or an expected one, row groups are built and encoded too. The host's `begin` callback marks the point after which the output can no longer fail because of the data, and `write(NULL, 0)` drops output built on a guess that turned out wrong. `cp_convert_csv` and `fp_convert_v3` are sessions fed once, so whole-input and streamed conversions share one code path.
- **API.** The upload is spooled into a file that grows by larger memory mappings (older ones stay valid, as the libraries require), and a session on its own thread reads it. A conversion slot is taken only after the last byte, for what is left. The response streams from `begin`. Bodies may be gzip, deflate or Brotli. `keep=true` stores the result for range requests under `/api/results/`. A schema cache passes the types last written for a header as an expected schema.
- **SIMD parsing.** A structural index (AVX2 or SSE2 bit masks of quotes and separators, prefix XOR for quoted regions) replaces per-field scanning; irregular records fall back to the scalar parser, so errors are unchanged.

**Results (4 cores)**

- **On a 1 Gbit/s link**, a 500 MB CSV took 5.25 s end to end before. It now takes 4.8-4.95 s with inferred types, 4.0 s with a remembered schema, and 2.65 s gzipped with a remembered schema. With the schema known, the file is ready 0.02-0.2 s after the last byte.
- **On loopback**, 500 MB takes 1.40 s (Rust, was 1.64) and 1.58 s (C, was 1.64). Four concurrent 100 MB uploads take 0.91 s and 0.99 s (were 1.08 and 1.09).
- **Memory:** the Rust route now peaks at 121 MB for 500 MB (was 262 MB).
- **SIMD parsing** gives 12-15% on the C record loop and 4-10% on whole Rust conversions; parsing is only about 15% of the work.
- Inferred types gain less than known ones, because the rows can only be built once inference has seen every value. Building speculatively with the types inferred from the first part of the upload would close most of that gap, at the cost of work thrown away when a late value changes a type; it is not done.

**Verification**

- C: 223,035 checks under ASan/UBSan, clean under TSan: sessions fed at every cut point and byte by byte with every schema mode, a 4 MB file in random pieces with a small window, and the structural index against the scalar parser on 60,000 random inputs.
- The fuzzer feeds every input to sessions in pieces, with right and wrong expected schemas, and compares the structural index with the scalar parser. It found one race: a task could free its segment after a rebuild had queued its chunk again. Widening the window with a sleep reproduced it in the old code; the fix (let go before reporting done) passed the same stress test under ASan and TSan and 1.2 million further fuzzed inputs.
- Rust: 28 tests, including the same feeding, guessing and parsing comparisons.
- .NET: 195 tests; `StreamingTests` covers compressed uploads (including a spool that grows), corrupt and oversized compressed bodies, kept results with range requests, remembered schemas (hit, stale and identical output) and early failures on both engines.

## Follow-up: JSON in the C engine

The C library (`csvparquet`, ABI 4) now converts JSON as well, behind `POST /api/convert/c/json-to-zstd-parquet` and the opt-in comparison route `/api/convert/c/json-to-parquet`, with the same requests, options and headers as the Rust JSON route.

**Changes**

- **`cp_convert_json`** (`src/json.c`) ports the Rust engine's `json.rs` step for step. It uses the same strict parser (with Rust's errors at Rust's byte offsets), the same shape inference merged in record order, the same type rules and the same chunk boundaries, so row groups match too.
- **Parallel structural scan.** One task per MiB checks UTF-8 and summarises each 64 KiB block: quote parity, and the change in bracket depth whether the block starts inside or outside a string. Escapes follow backslash runs, as in simdjson. A serial pass over the summaries places chunk boundaries with the Rust rule, so no serial pass over the input remains.
- **Nested Parquet.** Records are shredded into leaf columns with Dremel repetition and definition levels. The writer now encodes levels of any width, ends pages only at record boundaries, and writes a schema tree: optional groups for `STRUCT`, 3-level `LIST` groups, and a `path_in_schema` for each leaf. CSV output is unchanged apart from the version string.
- **Rust-compatible messages.** A formatter reproduces Rust's `{:?}` for strings, from Rust 1.97's Unicode 17 tables, so names and values in messages are escaped identically. Error messages no longer have a length limit, as in Rust.
- **.NET.** `INativeEngine` covers both CSV sessions and whole-JSON conversion, so the JSON route runs on either library.

**Defects found and fixed while porting**

- **Rust: the error depended on the input size.** For inputs larger than one chunk (over 1 MiB), Rust's chunk scan raised `unbalanced brackets`, or an unclosed string, at a later position than the parser's first error. The scan now only looks for record ends and stops splitting at an anomaly, so the reported error is the first one, as for small inputs. A regression test covers it.
- **Rust: deep nesting crashed the process.** JSON nested about 250 levels deep overflowed a worker's 2 MiB stack in parquet-rs's column-writer setup, killing the host, and so the IIS worker, on a 1 KB request.
  - DuckDB 1.4 cannot read such files anyway: definition levels above 255 raise an internal error that invalidates the database.
  - Both engines now reject schemas with more than 255 definition levels (127 nested lists, or 255 nested objects) with a 422.
  - Rust workers get 8 MiB stacks, and so do the C library's.
- **C: CSV messages differed from Rust's.** Previews showed control and non-printable characters differently (`\x01` and a raw U+00A0, where Rust writes `\u{1}` and `\u{a0}`). Column names were cut at 60 characters where Rust quotes them whole. Decimal errors lacked the ` (DECIMAL(p,s))` suffix. Summaries escaped control characters as `\u000a`, where serde_json writes `\n`.

**Results (4 cores, loopback, end to end over HTTP, best of three)**

| | Rust route | C route |
|---|---:|---:|
| 210 MB JSON array (785k records) | 0.84 s | **0.52 s** |
| 208 MB NDJSON (the same records) | 0.80 s | **0.56 s** |
| 500 MB CSV (no change expected) | 1.27 s | 1.28 s |

- **Library alone:** a 196 MB NDJSON file of 1 million records converts in 0.27 s in C and 0.58 s in Rust; C takes 0.83 s on one worker.
- **Memory:** C needs 63 MB beyond the input for that file, Rust 90 MB.
- **Output:** both engines write the same values and types in the same row groups, and C's file is about 12% smaller.

**Verification**

- **C unit tests:** 236,000+ checks under ASan and UBSan, also clean under TSan. They cover:
  - every JSON error message as Rust writes it, and Rust's string formatting;
  - the block scan against a byte-at-a-time scan on 3,000 random inputs;
  - 1,500 random documents converted whole and in chunks of 1-64 bytes;
  - the nesting limits, a failing writer, cancellation, and five conversions at once.
- **JSON fuzzer** (`tests/fuzz_json.c`): each input converted whole and in tiny chunks and scan blocks, plus the scan against the reference, a declared schema, failing writes and cancellation. 5.1 million inputs in 14 minutes on three workers, without a failure.
- **Against Rust**, comparing status, message, types and every value read back by DuckDB and PyArrow:
  - 3,000 random documents, valid and broken, with nested objects and lists, mixed kinds, escapes, non-ASCII keys, declared schemas and row groups of 1-4 rows;
  - 1,500 more with the C engine forced into chunks of 1-333 bytes and blocks of 64 bytes;
  - multi-megabyte inputs with a defect at 120 random places;
  - every nesting depth around the limits;
  - the 210 MB financial JSON and a 196 MB NDJSON file, value for value.
- **DuckDB-WASM 1.4.3** in headless Chromium reads the C files exactly as it reads the Rust ones: nested lists and structs, and the 210 MB financial file, checksummed over every field. It slows down steeply with list depth for either engine's files (16 nested lists: 44 ms; 24: 8.5 s), so the README advises shallow lists for the browser.
- **The writer change, on CSV:** the .NET tests caught a regression before release: CSV row groups joined from several chunks lost their level width. Fixed; the encoder now refuses impossible levels instead of writing them. A 17 MB CSV with several chunks per row group now matches the Rust output value for value, and smaller files match the previous C library byte for byte apart from the version string.
- **Rust:** 30 tests.
- **.NET:** 203 tests. `CEngineTests` now converts mixed and nested JSON through both routes, compares every row with DuckDB, and checks a declared schema and six error messages against the Rust route.

## Follow-up: JSON while it uploads

JSON uploads are now converted while they arrive, like CSV, on both engines: C ABI 5, Rust ABI 4 (crate 0.4.0). A JSON record shape seen before brings back its types, so a repeated upload is converted by the time its last byte arrives.

**Changes**

- **JSON sessions in both libraries.** `cp_session_open` takes `cp_options.format`, and `fp_session_open` a `"format":"json"` option; `cp_convert_json` and `fp_convert_v3` are now sessions fed once, so whole-input and streamed JSON share one code path. While the bytes arrive, a session:
  - checks UTF-8 (C in 1 MiB spans, Rust incrementally with `simdutf8`);
  - scans the structure;
  - cuts chunks where the whole input would be cut;
  - infers each chunk's shape on the pool;
  - with an exact schema or expected types, also builds, encodes and writes the chunks.
- **Cuts only once certain.** A boundary follows the first top-level record end at least `target` bytes after the previous one, as before. It is made only once it is certain to lie before the records' end: once any byte follows it (NDJSON), or anything but whitespace does (an array, whose end is its closing bracket). The cuts therefore depend on the bytes and the target alone. `target` comes from the expected length (`Content-Length` or `X-Uncompressed-Length`) exactly as for a whole input, so the file is the same byte for byte; with no length it is 4 MiB.
- **Error order kept.** Invalid UTF-8 anywhere outranks the layout, which outranks the earliest chunk's error. Invalid UTF-8 is therefore answered as soon as everything before it is checked, and every other JSON error at the end.
- **Expected JSON types.** The schema's types are passed by name as the summaries write them, nested ones included (`STRUCT("a" BIGINT, "tags" VARCHAR[])`, a new `cp_column_spec.type` in C), and parsed strictly. A name the parser does not know makes the guess unusable, and the conversion infers as if none were given. A build with expected types treats a key the types lack, or a value that does not fit, as a misfit. A misfit drops what was written (`write(NULL, 0)`) and leaves inference to finish alone. At the end the guess is kept only if it equals the inferred tree, field order included.
- **Host.** Every ZSTD route now runs one session loop, fed every MiB. JSON types are remembered under the top-level keys of the first record, read with `Utf8JsonReader` from the spool's first bytes, so a JSON array and NDJSON with the same first record share an entry. `X-Parquet-Schema-Cache` now applies to JSON too.

**Defects found and fixed**

- **C: quadratic structural scan on long runs of backslashes.** Each 64 KiB block looked back over the run of backslashes before it to learn whether its first byte was escaped. A JSON string of escaped backslashes therefore cost time quadratic in its length: 0.09, 0.23 and 0.75 s for 8, 16 and 32 MB, which projects to minutes of CPU for a 500 MB upload. Blocks are now summarised for both escape states (only those starting with a quote or backslash need the second pass), and the states are chained in order: 0.03, 0.07 and 0.14 s.
- **Host: the byte-order mark was never stripped from schema-cache keys.** In C#, `"\xEF\xBB\xBF"u8` is six bytes (each `\xNN` is a UTF-16 character), not the three of the mark. CSV keys therefore included the mark, which was harmless. JSON keys would have failed to parse, so a JSON upload with a mark would never have been cached. It is now `"\uFEFF"u8`, with a test.
- **Rust: a rare false "conversion stalled".** A task stopped counting as outstanding before it bumped the event counter. A driver that looked in between saw no outstanding task and no new event, and failed the conversion with an internal error. It surfaced in an early run of the new session tests, and 40 runs passed after the fix. The CSV session had the same window. Both drivers now note the outstanding count before looking at results, as the C driver already did.

**Results (4 cores, end to end over HTTP)**

| 210 MB JSON array | Rust route | C route |
|---|---:|---:|
| Loopback, previous release (best of seven) | 0.82 s | 0.50 s |
| Loopback, types inferred | 0.56 s | 0.43 s |
| Loopback, first record seen before | 0.54 s | **0.36 s** |
| 1 Gbit/s, previous release | 2.23 s | 1.94 s |
| 1 Gbit/s, types inferred | 1.99 s | 1.85 s |
| 1 Gbit/s, first record seen before (the upload alone takes about 1.65 s) | **1.66 s** | **1.65 s** |

- **Same output.** The C library writes the same bytes as before for whole inputs, CSV and JSON. So does the C route, fed while the body arrives, with inferred or remembered types. The Rust route's bytes equal the Rust library's whole-input output.
- **Library alone.** C is unchanged at 0.28 s for the 196 MB NDJSON file. Rust takes 0.49 s, down from 0.58 s.

**Verification**

- **C unit tests:** 1,149,901 checks under ASan and UBSan, and clean under TSan. JSON sessions are fed at every cut point and byte by byte: 25 inputs with three chunk sizes, then 300 random documents in random pieces. Each runs in five schema modes: inference, exact, the inferred types expected, and two wrong guesses. Each must match the whole-input conversion's status, message and Parquet bytes, as must a 3.7 MB document in random pieces with real block sizes. Further checks:
  - a guess disproved by the last record is dropped exactly once;
  - invalid UTF-8 fails exactly the feed that completes its span.
- **JSON fuzzer:** it now also feeds each input to a session in pseudo-random pieces, and again with right and wrong expected types, requiring the same status, message and bytes as the chunked conversion. 1.62 million inputs in 20 minutes, without a failure.
- **Against each other:** both libraries' sessions were fed through their C ABIs in random pieces. The corpus was 1,350 random documents (valid and broken, nested, escaped, declared schemas) and six multi-megabyte ones, with no schema, right and wrong expected types. Status, message, types and every value agreed, with each other and with C's whole conversion.
- **Rust:** 35 tests, including the boundary scan against a byte-at-a-time rule on 4,000 random inputs, JSON sessions fed at every cut point and byte by byte in every schema mode, megabytes in random pieces, certain errors, and the type-name parser.
- **.NET:** 210 tests. New `StreamingTests` cover remembered JSON schemas on both routes: miss, hit with identical bytes, NDJSON sharing the entry, and stale with inference's output. They also cover early invalid UTF-8, late errors winning, and the JSON cache key.

## Follow-up: less duplicated code, one parse for remembered JSON types

The goals were to delete dead and redundant code, and to combine pipeline stages where that makes conversions faster. Every output stays byte-identical.

**Dead and duplicated code removed**

- **C: one copy of the session plumbing.** The CSV and JSON sessions each had their own copy of:
  - the input and host checks, and the failure bookkeeping;
  - cancellation polling, waiting and host writes;
  - the restart after a dropped guess;
  - the summary and the exported entry points.

  These now live once in `src/session.c`, on a session head that both session types start with. The atomics and bit helpers are defined once in `cp.h`. `cp_cpu_count` was used only in its own file and is now static.
- **Rust: one copy too.** These are now shared through a `Driver` trait over the CSV and JSON sessions:
  - the panic guard and `line_of`;
  - the session call, failure, cancellation, wait and drop logic.

  The unused `memmap2` dependency and its license notices are gone. `cargo clippy` is now clean; it had flagged a loop that never looped.
- **Strict speculative builds.** A build with expected types needed a strict mode, to treat an unknown key as a misfit. It also needed a speculative flag on chunks, walks and errors. The fused pass below handles misfits itself, so the build walkers, their contexts and the write loops no longer carry either.
- **Size.** The deduplication removed 1,076 lines of engine source and added 913, including the 271 of `session.c`. The fused walkers then add about 260 lines to each engine.
- **One message change.** A C CSV session given a NULL input pointer with a non-zero length now says "missing input". C JSON sessions and the Rust engine already did.

**Inference and build in one parse**

With remembered (expected) JSON types, each chunk used to be parsed twice while the upload arrived: once by an inference task and once by a build task. Now one task per chunk does both, in both engines:

- **One walk per record.** The task walks each record once, holding the expected types and the inference shape side by side. Every value is observed for inference, then appended to its typed column. Types and shapes nest the same way, so one key lookup finds a field's type and its shape.
- **Same shapes.** A walk that succeeds records exactly the shape that inference alone records, including the duplicate-key and nesting-depth checks.
- **A misfit stops the walk.** A misfit is the first key the types lack, a value they do not fit, or invalid JSON. That chunk is then parsed again by inference alone, so the shape or error it reports is inference's own. What was built is dropped (`write(NULL, 0)`). The other chunks' tasks switch to inference alone at their next record, and the conversion continues as if it had no schema. The shapes already recorded are kept.
- **Same window.** The tasks are queued within the build window, at most `workers + 2` chunks ahead of the writer. While the types are unconfirmed, inference therefore no longer runs ahead of the build.
- **Mixed fields as on `main`.** The walk records strings, booleans and numbers as separate kinds, as inference does. A field that mixes kinds still becomes `VARCHAR`, with each value's raw JSON token when strings are among them. A remembered `VARCHAR` guess for such a field is therefore still dropped once the types are known.
- **Inlining.** The fused walk also calls `text_value` and `type_find`, so GCC stopped inlining them into the build. Both are now always inlined (`CP_ALWAYS_INLINE` in `cp.h`).

CSV already inferred and built in one pass with expected types; JSON now does too.

**Results**

Instructions executed for a whole conversion of a 19 MB JSON array of financial records, on one thread, against `main` at ebd2967. Callgrind counts them deterministically, unlike wall time on this 4-core VM. The C library was built with GCC 13 by `./build.sh native`.

| Mode | C before | C after | Rust before | Rust after |
|---|---:|---:|---:|---:|
| Types inferred | 1,136 M | 1,142 M | 1,911 M | 1,908 M |
| Exact schema | 832 M | 831 M | 1,251 M | 1,247 M |
| Types expected (right) | 1,136 M | **933 M (-18%)** | 1,921 M | **1,333 M (-31%)** |

Remembered types now cost 12% (C) and 7% (Rust) more instructions than an exact schema. That difference is inference itself, which still observes every value.

The bundled binaries are built with clang (LLVM-MinGW and Zig). The rebuilt bundled Linux libraries execute fewer instructions than `main`'s in every mode, on the same 19 MB array:

| Mode | C `main` | C now | Rust `main` | Rust now |
|---|---:|---:|---:|---:|
| Types inferred | 1,196 M | 1,183 M (-1.1%) | 1,846 M | 1,842 M (-0.2%) |
| Exact schema | 851 M | 839 M (-1.5%) | 1,223 M | 1,220 M (-0.2%) |
| Types expected (right) | 1,196 M | **956 M (-20%)** | 1,855 M | **1,305 M (-30%)** |

With GCC, C inference costs 0.6% more: GCC no longer inlines `observe` into the inference loop, now that the fused walk calls it too.

Wall and CPU time for a whole conversion of the 210 MB array with right expected types (best of seven runs, in three rounds alternating with `main`):

- **C:** 0.272 s to 0.248 s wall, and 1.05 s to 0.96 s of CPU.
- **Rust:** 0.574 s to 0.493 s wall, and 1.51 s to 1.23 s of CPU.

The other modes are unchanged within this VM's noise. Eight alternating pairs on the 19 MB array gave Rust inference the same median before and after: 54 ms.

**Verification**

- **Same bytes as `main`.** 140 conversions were compared:
  - seven inputs: CSVs of 100 and 10 MB, the 210 MB financial JSON array, multi-megabyte nested NDJSON and a nested JSON array, and two 29 MB NDJSON files whose fields mix kinds, in every record or only in the last 1%;
  - five modes: inferred, exact, right and wrong expected types, and small row groups;
  - both engines, whole and fed in ten pieces.

  Every status, message and SHA-256 matched, for each of the two commits.
- **C unit tests:** 1,149,958 checks under ASan and UBSan, clean under TSan. A new test counts chunk parses. With expected types, a conversion parses each chunk exactly as often as with an exact schema, and half as often as without a schema.
- **Rust:** 38 tests, including the same parse count. Clippy is clean.
- **Against each other:** both libraries' sessions were fed in random pieces with no schema, and with right and wrong expected types. The inputs were 1,800 random documents and two multi-megabyte ones. Another 800 random documents were converted whole by both. Status, message, types and values agreed.
- **JSON fuzzer:** 1.9 million inputs in 10 minutes on three workers, without a failure. The corpus was seeded with documents whose fields mix kinds.
- **CSV fuzzer:** 219,000 inputs in 5 minutes on three workers, without a failure, for the shared session plumbing.
- **.NET:** 248 tests pass with these libraries, set through `Conversion__NativeLibraryPath` and `Conversion__CLibraryPath`, and with the bundled binaries.

**Bundled binaries.** All six binaries in `native/prebuilt/` were rebuilt from this code with the commands in `native/README.md`: Rust 1.100.0, LLVM-MinGW 20261117 (UCRT) for Windows, and Zig 0.17.1 targeting glibc 2.28 for Linux.

- **Same toolchains as before.** Rebuilt from `main` here, the C libraries match `main`'s bundled ones byte for byte, apart from the link time stamp in each DLL's header. `main`'s Rust binaries were built on another machine, so they cannot be matched byte for byte. They name the same compiler commit as the new ones (rustc 1.100.0, 0ef1bc386) and import the same Windows functions.
- **Same bytes.** With the rebuilt Linux libraries, the 140 conversions above again match `main`, and the .NET tests pass.
- **Windows DLLs.** The machine types are x64 and ARM64. The Rust DLLs export the seven Rust ABI functions, and the C DLLs exactly the eight C ones. Each DLL imports the same Windows functions as `main`'s: only system libraries and the Universal CRT.

## Not verified here, and follow-ups

- The Windows DLLs, Rust and C, could not be executed in the build container (Wine does not run there). CI now runs the .NET tests with them on Windows x64 and Windows ARM64, which runs the C library's Win32 threading code. The runners have a single processor group, so spreading workers over several groups (machines with more than 64 logical processors) has still only been compiled.
- IIS itself was not exercised; the publish output (`web.config` in-process, 4 GB request limit, `runtimes\win-x64\native\finance_parquet.dll`) was checked.
- `PERFORMANCE_REPORT.md` and `benchmarks/rust-comparison/` describe the previous converter and the browser benchmark; they were not re-run.
- Open from the original plan: the 507 check is per request, so simultaneous uploads all pass it against the same free space (plan task 10.10).
