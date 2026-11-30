# csvparquet: the C conversion library

`csvparquet` converts UTF-8 CSV to ZSTD Parquet. It backs the `/api/convert/c/...` routes and is a port of the CSV path of the Rust library (`../finance-parquet`) to portable C11. Its only dependency is zstd 1.6.0, compiled in from `third_party/zstd`. Both engines follow the same rules:

- **Types are inferred from every value**, and a column only gets a type every one of its values converts to without loss. Integers with leading zeros or `+` stay text; plain decimals become `DECIMAL(18|38, s)`; integers beyond 64 bits become `DECIMAL(38,0)`; scientific notation becomes `DOUBLE` only when a double holds every value exactly. ISO dates and timestamps become `DATE`, `TIMESTAMP`, `TIMESTAMP_NS` or `TIMESTAMPTZ`.
- **The conversions are exact.** Decimal text becomes a scaled 128-bit integer without rounding. Scientific notation is converted to the correctly rounded double or float, with ties to even: the Clinger fast path where it is exact, otherwise big-integer refinement. Explicit schemas never round: `1.235` for `DECIMAL(10,2)` is an error naming the value.
- **The CSV dialect is strict RFC 4180.** An unquoted empty field is NULL; a quoted empty field is `""` in a VARCHAR column. The error messages are those of the Rust library, word for word, including the line, column and value.

The ASP.NET host (`src/CsvToParquet.Api/CParquetConverter.cs`) memory-maps the spooled upload and passes it in as one span. It receives the Parquet bytes through a write callback, so the library does no file I/O.

## ABI (version 1)

```c
int32_t cp_abi_version(void);  /* 1 */
int32_t cp_convert_csv(const uint8_t *data, uint64_t length, const cp_options *options,
                       cp_write_fn write, void *write_context,
                       cp_cancel_fn is_cancelled, void *cancel_context,
                       char *message, size_t message_capacity);
```

`include/csvparquet.h` documents the structs, column kinds and status codes:

| Status | Meaning | HTTP status |
|---|---|---|
| 0 | OK | 200 |
| 1 | invalid input | 422 |
| 2 | internal failure: out of memory, or the write callback failed | 500 |
| 3 | cancelled | — |
| 4 | bad options | 400 |

On success, `message` holds `{"rows":N,"rowGroups":N,"columns":[{"name":..,"type":..}]}`. The `"columns"` member is left out when the summary would not fit in the buffer. Otherwise `message` holds the error text.

- **Concurrency.** Every call is independent and thread-safe. Callbacks run only on the calling thread, and cancellation is polled about every 50 ms.
- **Failure handling.** The library never aborts the process. Every allocation is checked, and running out of memory returns status 2. Internal sizes are checked for overflow, and the parser never reads outside the input span.
- **Exports.** The binaries export exactly these two functions; `build.sh` fails if they export anything else.

## How it works

Unquoted fields are scanned 16 bytes at a time with SSE2 on x64 (any x64 CPU has it); other targets use a byte loop.

1. **Header.** Detects a UTF-8 BOM, rejects UTF-16, CR-only line endings, NUL characters, empty or duplicate names (ASCII case-insensitive, as DuckDB binds them) and invalid UTF-8.
2. **Chunking.** Counts quotes per 1 MiB block in parallel. Chunk boundaries are line feeds preceded by an even number of quotes, sized to about one row group.
3. **UTF-8 pass.** Validates every chunk in parallel before any record is parsed. Invalid UTF-8 anywhere in the file is then the reported error, whatever the chunking or thread count.
4. **Inference pass.** Parses every chunk in parallel and merges the per-column type states in order.
5. **Build pass.** Parses again, converts the values, and encodes row groups of at most 122,880 rows. Each chunk is converted and encoded in parallel, and the row groups are written in order through the callback. Each column chunk holds:
   - V1 data pages with RLE definition levels, PLAIN values, and dictionary encoding for repetitive strings;
   - ZSTD-compressed pages;
   - min/max statistics for filter push-down.

   The Thrift footer carries the logical types DuckDB expects.

An ordered scheduler bounds how many chunks are in flight, so memory use follows the thread count, not the upload size. Errors come from the earliest failing chunk, so a chunked parse reports exactly what a serial parse would; the unit tests and the fuzzer check this with chunks as small as one byte. A cancelled or failed conversion stops its workers and releases everything.

## Speed

On the 4-core build container, the 500 MB benchmark CSV (3.9 million rows, 12 columns) converts in 0.99-1.02 s with the GCC build (how the Windows x64 DLL is built), 1.03-1.07 s with the clang build (Linux), against 1.03-1.04 s for the Rust library. Peak memory is about a third lower than Rust's: the in-flight window holds a few row-group-sized chunks. See the [README](../../README.md#c-engine) for the end-to-end numbers.

## Build

```sh
./build.sh test        # 1,876 unit checks under AddressSanitizer + UndefinedBehaviorSanitizer (clang)
./build.sh native      # build/libcsvparquet.so for this machine
./build.sh fuzz        # libFuzzer harness: build/fuzz_csv corpus/
./build.sh prebuilt    # win-x64 (MinGW-w64 GCC), win-arm64 and linux-x64 (Zig) into ../prebuilt/<rid>/
```

- **win-x64** is built with MinGW's own C99 `printf` (`__USE_MINGW_ANSI_STDIO=1`), because the system `msvcrt.dll` does not support `%zu`. It imports only `kernel32` and `msvcrt`.
- **win-arm64** is linked by Zig against the Universal CRT.
- **linux-x64** targets glibc 2.28.

## Testing

- **Unit tests.** `tests/test_main.c` makes 1,876 checks under ASan and UBSan. They cover:
  - inference, decimals and known hard double and float inputs;
  - temporal parsing and UTF-8;
  - whole conversions with 1 to 8 threads, including 300,000-row multi-chunk files;
  - cancellation at many points and failing writes;
  - late errors, explicit schemas, option validation, and summaries too long for the buffer;
  - chunked parses compared with serial ones, for every chunk size from 1 byte up to the file size.
- **Float parsing.** Checked bit for bit against Python's correctly rounded conversions on about 1.27 million generated literals. `test_csvparquet --double` and `--float` print the parsed bits of stdin lines for such comparisons.
- **Fuzzing.** `tests/fuzz_csv.c` converts each input unchunked and again in tiny chunks, and requires the same status, message, rows and types. It also checks that a successful output is framed by `PAR1` with a well-formed Thrift footer. Optional runs inject a failing writer and cancellation. The first run found the UTF-8 precedence issue fixed by step 3, which the Rust library shared. After the fix, two runs on 3 workers found nothing more: 30 minutes, then 15 minutes on the SSE2 field scanner, about 2.7 million inputs in all.
- **Differential tests.** Randomized CSVs were converted by both libraries, mixing every type with dirty values, quoting, CRLF, empty fields and explicit schemas. Statuses, messages, schemas and every value agreed on 3,200 files.
- **Statistics and DuckDB-WASM.** The min/max and null-count statistics of every column chunk were checked against the data of their row groups. DuckDB-WASM 1.4.3, the version the benchmark client bundles, read every type with exact values in headless Chromium.
- **.NET tests.** The API tests run the accuracy suite against both engines. `CEngineTests` checks value-for-value equality with the Rust output, wide files, concurrent requests and identical error messages.
