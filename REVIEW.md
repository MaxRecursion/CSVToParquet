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

| | Before | After |
|---|---:|---:|
| 500 MB CSV, ZSTD route | 12.02 s | **1.91 s** |
| 500 MB CSV as Base64 | 13.47 s | **1.74 s** |
| 210 MB JSON | 3.87 s | **0.95 s** |
| 500 MB CSV, DuckDB `/api/convert` | 3.06 s (sampled types) | 9.17 s (every row) |

Every value of the 3.9M-row, 500 MB conversion matched the source; CSV, JSON and NDJSON of the same data produced identical Parquet. DuckDB-WASM 1.32.0 in headless Chromium read every inferred type, nested columns and a 100 MB file with exact values. Heap use stays flat as payloads grow.

Tests: 147 .NET tests (including real-Kestrel 100 MB uploads to the CSV and Base64 routes with an exact-sum check, CORS, and a property test of the Base64 decoder against `Convert.FromBase64String` over every buffer and read size), 22 Rust tests, and Codex's 7 Python HTTP tests against the comparison routes, all passing.

## Not verified here, and follow-ups

- The Windows DLLs were cross-compiled and inspected but not executed (Wine does not run in the build container). Run `dotnet test -c Release` on the Windows/IIS host once.
- IIS itself was not exercised; the publish output (`web.config` in-process, 4 GB request limit, `runtimes\win-x64\native\finance_parquet.dll`) was checked.
- `PERFORMANCE_REPORT.md` and `benchmarks/rust-comparison/` describe the previous converter and the browser benchmark; they were not re-run.
- Open from the original plan: the 507 check is per request, so simultaneous uploads all pass it against the same free space (plan task 10.10).
