# CSV to Parquet

An internal ASP.NET Core 10 minimal API that converts CSV, Base64 CSV and JSON uploads to ZSTD Parquet, built for 100-500 MB payloads and hosted on IIS. The Parquet files are meant to be mounted in DuckDB-WASM inside a Blazor WebAssembly app and queried with SQL, so **values must come back exactly as they were sent**.

**Use the ZSTD routes** (`/api/convert/csv-to-zstd-parquet`, `/api/convert/base64-csv-to-zstd-parquet`, `/api/convert/json-to-zstd-parquet`). They are served by a bundled Rust library that:

- **infers every column's type from the whole file and only types a column when every value converts without loss**: money stays exact as `DECIMAL`, `00501` and `+14155551234` stay text, a `12.5` in row 30,001 is not rounded, invalid or ambiguous dates are never guessed ([rules](#exact-types));
- **parses, converts and ZSTD-encodes row groups in parallel** on one process-wide thread pool: a 500 MB CSV converts in about 1.6 s end to end on 4 cores. That is 7x faster than the previous Rust converter and 4.6x faster than DuckDB reading every row ([measurements](#performance));
- keeps memory flat as payloads grow (the spooled upload is memory-mapped and processed in row-group-sized chunks) and reports bad input as a 422 naming the line, column and value.

The same CSV routes also run on a **C engine**: `/api/convert/c/csv-to-zstd-parquet` and `/api/convert/c/base64-csv-to-zstd-parquet`. They are served by `csvparquet.dll`, a dependency-free C11 port of the Rust library's CSV path, and produce the same types, values and error messages ([details](#c-engine)).

The original routes `POST /api/convert` (CSV) and `POST /api/convert/json-to-parquet` remain and use [DuckDB](https://duckdb.org): one `COPY` per request on a shared warm DuckDB instance, with a configurable codec. DuckDB types decimals and integers beyond 64 bits as `DOUBLE`, so prefer the ZSTD routes when exact numbers matter.

Every route streams the upload to a temp file, converts it synchronously on a dedicated thread (never a thread-pool thread), and streams the Parquet back from disk with `Content-Length`, deleting both files when the response ends. Requests are served in parallel: `MaxConcurrentRequests` caps how many are admitted and `MaxConcurrentConversions` caps how many convert at once; the rest queue. A client that disconnects has its conversion cancelled.

## Run locally

Requires the .NET 10 SDK (`global.json` pins 10.0.302 and rolls forward within 10.0).

```bash
dotnet run --project src/CsvToParquet.Api
```

This serves `http://localhost:5100` (from `Properties/launchSettings.json`):

- Swagger UI: `http://localhost:5100/swagger` (`/` redirects there)
- OpenAPI document: `http://localhost:5100/openapi/v1.json`

Run the tests. The `LargeFile` category pushes a ~100 MB CSV through real Kestrel.

```bash
dotnet test
```

```bash
dotnet test --filter Category=LargeFile
```

## Configuration

Settings live in the `Conversion` section of `appsettings.json`. Override them as usual, for example with the environment variable `Conversion__WorkDirectory=D:\csv2parquet` or the command-line argument `--Conversion:MaxConcurrentConversions=4`.

| Setting | Default | Meaning |
|---|---|---|
| WorkDirectory | `Path.Combine(Path.GetTempPath(), "csv2parquet")` | Local disk for temp CSV, Parquet and spill files |
| MaxConcurrentRequests | 0 | Requests admitted at once; 0 = no limit |
| MaxQueuedRequests | null | Requests queued once the limit is reached, then 503; null = as many as are admitted |
| MaxConcurrentConversions | 0 | DuckDB conversions at once; 0 = one per CPU core, at least 2 and at most 8 |
| ConversionQueueTimeoutSeconds | 0 | Seconds a request waits for a conversion slot before 503; 0 = as long as the client waits; at most 2147483 (about 24 days) |
| DuckDbThreads | 0 | Worker threads **shared by every conversion**; 0 = one per CPU core |
| DuckDbMemoryLimit | "" | Memory **shared by every conversion**, in any form DuckDB accepts (`4GB`, `8G`, `512MiB`, `none`); empty = DuckDB's own default, about 80% of RAM |
| PreserveRowOrder | true | false reorders rows and is the single biggest speed-up |
| ParquetCompression | "zstd" | `uncompressed`, `snappy`, `gzip`, `zstd`, `brotli`, `lz4` or `lz4_raw` |
| ParquetCompressionLevel | null | zstd only, 1 (fastest) to 22; null = DuckDB's default of 3 |
| ParquetRowGroupSize | null | Rows per row group; null = DuckDB's default of 122880 |
| DuckDbCsvSampleRows | -1 | Rows DuckDB reads to detect types on `/api/convert`; -1 = every row. DuckDB's own default (20480) lets a late `12.5` be silently rounded in a column typed BIGINT from the sample; every row costs 2-3x the conversion time |
| MaxUploadBytes | null | Upload cap for every route; null = no limit |
| MaxNativeUploadBytes | 2147483648 (2 GiB) | Body cap for the ZSTD routes, including Base64 expansion and multipart framing; a smaller `MaxUploadBytes` wins |
| MaxJsonUploadBytes | 268435456 (256 MiB) | Body cap for the DuckDB JSON route; a smaller `MaxUploadBytes` wins |
| NativeThreads | 0 | Workers in each native converter's process-wide pool (Rust and C), **shared by every conversion**; 0 = one per logical processor, in every processor group on Windows |
| NativeLibraryPath | null | A custom Rust converter build; null = the one bundled for this OS and architecture |
| CLibraryPath | null | A custom C converter build (`csvparquet`); null = the one bundled for this OS and architecture |

`Cors:AllowedOrigins` (an array, empty by default) lets a browser app on another origin, such as the Blazor client, call the conversion routes and read the `X-Parquet-Schema`, `X-Parquet-Rows` and `Server-Timing` headers.

An empty `WorkDirectory` means the default temp folder. At startup the service creates the folder, fails fast if it isn't on a local drive or isn't writable, and deletes leftovers older than 24 hours. A setting the service cannot use — an unknown codec, a memory limit DuckDB rejects, a negative limit, a missing or stale native library — fails at startup with a message naming it, not on the first request.

`MaxConcurrentRequests`, `MaxQueuedRequests`, `DuckDbThreads`, `DuckDbMemoryLimit`, `PreserveRowOrder` and the Parquet settings are read once at startup, so changing them needs a restart.

## Parallelism and speed

Three separate limits, from the outside in:

1. **`MaxConcurrentRequests`** admits requests. Beyond it, `MaxQueuedRequests` wait and the rest get 503 with `Retry-After` — before their upload touches the disk. Leave it at 0 unless you need to protect the WorkDirectory drive or the network from bursts.
2. **`MaxConcurrentConversions`** caps how many DuckDB `COPY` statements run at once. Uploads and downloads are never capped, so a queued request keeps streaming its body while the ones ahead of it convert.
3. **`DuckDbThreads`** and **`DuckDbMemoryLimit`** are totals for the whole service, because all conversions share one DuckDB instance. Leave `DuckDbThreads` at one per core: DuckDB's scheduler already gives a lone conversion every thread and shares them out when several run. More threads than cores measurably slowed conversions down.

Tuning, in the order worth trying:

- **`PreserveRowOrder: false`** — the biggest single win, about 20% off one conversion and 10% off a batch, because DuckDB no longer buffers to keep input order. Only safe if row order in the Parquet doesn't matter to whoever reads it.
- **`ParquetCompression: "snappy"`** — about as much again, at the cost of a noticeably larger file. `zstd` with `ParquetCompressionLevel: 1` is a middle ground.
- **`MaxConcurrentConversions`** — raise it only if conversions are waiting on disk rather than CPU. Above one per core it stops helping.
- **`DuckDbMemoryLimit`** — set an explicit total when the service shares a machine. Below what a conversion needs, DuckDB spills to the WorkDirectory drive instead of failing, so a low limit costs disk I/O rather than errors.

Measured on a 4-core, 16 GB Linux container with a 50 MB CSV, comparing against the previous behaviour (a fresh DuckDB instance per request, `COPY` on a thread-pool thread, 2 conversions at once):

| | Before | After |
|---|---|---|
| First conversion after startup | 618 ms | 530 ms |
| One conversion, server idle | 441 ms | 372 ms |
| 8 conversions in parallel, default settings | 2676 ms | 2409 ms |
| `GET /openapi/v1.json` during 8 conversions | 940 ms | 43 ms |
| 50-row conversion during 8 conversions | 487 ms | 42 ms |

The last two rows are the point: converting no longer holds thread-pool threads, so the rest of the service stays responsive while the CPU is busy. Raw throughput of 8 simultaneous conversions on 4 cores is unchanged (2511 ms vs 2589 ms, within run-to-run noise) — at that point the CPU is the limit, not the scheduling.

## Responses

| Status | When |
|---|---|
| 200 | The Parquet file (`application/vnd.apache.parquet`, with `Content-Length`) |
| 400 | Empty body, a malformed or truncated request, or unusable options (`level`, `delimiter`, `X-Parquet-Schema`) |
| 413 | Upload larger than `MaxUploadBytes` (under IIS, uploads over ~4 GB are rejected by IIS itself with 404.13) |
| 415 | A `Content-Type` the route does not accept, a compressed body or a charset other than UTF-8 |
| 422 | The upload cannot be converted: malformed CSV or JSON, invalid UTF-8, a row with the wrong number of fields, or a value that does not fit a declared type. `detail` names the line, column and value |
| 500 | Server-side DuckDB failure (out of memory, I/O error) |
| 503 | Over `MaxConcurrentRequests` + `MaxQueuedRequests`, or no conversion slot came free within `ConversionQueueTimeoutSeconds`. Carries `Retry-After` |
| 507 | Free space on the WorkDirectory drive is less than 2 × `Content-Length` |

Errors are returned as `application/problem+json`.

## Clients

A multi-GB conversion can take minutes, and no bytes flow while DuckDB converts. Clients must stream in both directions and must not time out early.

### curl

```bash
curl -T data.csv -X POST -H "Content-Type: text/csv" http://localhost:<port>/api/convert -o data.parquet
```

`-T` streams the file from disk. `--data-binary @file` loads the whole file into memory before sending. `-X POST` is needed because `-T` sends PUT otherwise. curl has no overall timeout by default, so don't add a short `--max-time`.

### C# HttpClient

```csharp
using System.Net.Http.Headers;

using var http = new HttpClient { Timeout = Timeout.InfiniteTimeSpan }; // the default 100 s is far too short

await using var csv = File.OpenRead("data.csv");
using var request = new HttpRequestMessage(HttpMethod.Post, "http://localhost:5100/api/convert")
{
    Content = new StreamContent(csv) // streams from disk and sends Content-Length
};
request.Content.Headers.ContentType = new MediaTypeHeaderValue("text/csv");

using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead);
response.EnsureSuccessStatusCode();

await using var parquet = new FileStream("data.parquet", FileMode.Create, FileAccess.Write, FileShare.None, 1024 * 1024, useAsync: true);
await response.Content.CopyToAsync(parquet);
```

> Without `HttpCompletionOption.ResponseHeadersRead`, `HttpClient` buffers the whole Parquet in memory before `SendAsync` returns, and fails for responses above 2 GB.

Send requests in parallel to convert several files at once; the service handles the queueing. If you set `MaxConcurrentRequests`, retry a 503 after the `Retry-After` delay rather than treating it as a failure. Cancelling a request stops its conversion on the server once the row group being written is done, so abandoning work costs at most a fraction of a second of it.

## Deployment

The same build runs under IIS (in-process) or as a Windows Service running Kestrel. Publish it with:

```bash
dotnet publish src/CsvToParquet.Api -c Release -r win-x64 --self-contained false -o publish
```

### WorkDirectory

- Put it on a **local data drive** with free space of about **2 × the largest CSV × `MaxConcurrentConversions`**, not a small C: drive. The disk holds the uploaded CSV, the Parquet and DuckDB's spill files at the same time, for every conversion in flight. Set an absolute path, for example `"WorkDirectory": "D:\\csv2parquet"`.
- The **app-pool or service account** needs write access to it (for example `IIS AppPool\CsvToParquet` for IIS).
- Ideally exclude the folder from **real-time antivirus scanning**. Scanning multi-GB temp files slows every conversion and can lock files.
- Each process gets its own `spill-<pid>` folder inside it, so an overlapped app-pool recycle cannot disturb the draining process's conversions. The folder is removed on a clean shutdown; one left behind by a crash is removed by the startup clean-up once it is a day old, or straight away if a new process happens to get the same id.

### IIS: uploads up to ~4 GB

- Install the ASP.NET Core 10 Hosting Bundle. Use an app pool with *No Managed Code* and 64-bit, because DuckDB ships no 32-bit Windows binary.
- The included `web.config` uses in-process hosting (out-of-process adds a 2-minute request timeout) and sets `maxAllowedContentLength="4294967295"`. Compression is off because Parquet is already compressed.
- **IIS caps uploads at ~4 GB** (`maxAllowedContentLength` is a 32-bit value); request filtering rejects larger uploads with 404.13 before the app sees them. For larger files use Windows Service mode.
- IIS may run **several worker processes** for one app pool (web gardens, overlapped recycles). Each has its own DuckDB instance and native thread pools, so `DuckDbThreads`, `DuckDbMemoryLimit` and `NativeThreads` apply per process, not per app pool. Keep one worker process per app pool.
- Set the app pool's **Start Mode to AlwaysRunning** and enable **Preload** on the site (Application Initialization), and raise or disable the **Idle Time-out**, so the first conversion after a quiet period does not pay for process start, DuckDB start-up and loading the native library.
- The publish folder's `runtimes\win-x64\native\finance_parquet.dll` and `csvparquet.dll` must be deployed with the app. At start-up the service checks each library's ABI version and refuses to start against a missing or stale copy, naming the file.
- Uploads of 100-500 MB are well inside the limits: `maxAllowedContentLength` is ~4 GB and `MaxNativeUploadBytes` 2 GiB. Errors are returned as `application/problem+json`; the ASP.NET Core Module passes them through IIS custom error pages.

### Windows Service: no size cap

Kestrel runs directly with no upload cap, unless you set `MaxUploadBytes`. The content root is pinned to the app folder, so `appsettings.json` is found even though services start in System32.

```bat
sc.exe create CsvToParquet binPath= "C:\Services\CsvToParquet\CsvToParquet.Api.exe --urls http://0.0.0.0:5080" start= auto obj= "NT AUTHORITY\NetworkService"
sc.exe description CsvToParquet "Converts CSV files to Parquet"
sc.exe start CsvToParquet
```

Give the service account (here `NetworkService`) write access to the WorkDirectory, and open the port in the firewall.

### Reverse proxies and load balancers

Anything in front of the service needs:

- a **request body size limit** at least as large as the largest CSV, with request and response buffering off where possible;
- an **idle/read timeout longer than the slowest conversion**, because no bytes flow while DuckDB converts. A 60-second default drops large conversions;
- a **concurrency limit no lower than the service's own**, or it will queue requests where the service cannot see them. Prefer letting the service shed load with 503, so clients get `Retry-After` instead of a timeout.

### Swagger UI

Swagger UI is for **small test files** only: the browser holds the whole response in memory. Use curl or `HttpClient` for real files.


## JSON to Parquet

Send a UTF-8 JSON array or newline-delimited JSON as the raw request body. DuckDB infers columns and types unless you send a JSON object mapping column names to DuckDB types in `X-Parquet-Schema`. Use explicit `DECIMAL(p,s)` for financial values and `TIMESTAMPTZ` for timestamps carrying offsets. Explicit decimal fields, including nested ones, preserve the original numeric token before DuckDB parses it. Inferred fractional numbers can become `DOUBLE`. Use a schema for a zero-row array.

```bash
curl --fail-with-body 'http://localhost:5100/api/convert/json-to-parquet?compression=zstd'   -H 'Content-Type: application/json'   -H 'X-Parquet-Schema: {"account":"VARCHAR","amount":"DECIMAL(18,2)","date":"DATE","extra":"STRUCT(source VARCHAR)"}'   --data-binary '[{"account":"AR","amount":1200.05,"date":"2025-01-31","extra":{"source":"ledger"}}]'   -o ledger.parquet
```

Use `application/x-ndjson` for line-delimited records. Query parameters include `format=auto|array|ndjson`, `compression` (including `snappy` and `zstd`), and DuckDB `dateFormat` and `timestampFormat` patterns. The response media type is `application/vnd.apache.parquet`. `Conversion:MaxJsonUploadBytes` defaults to 268,435,456 bytes. A smaller `Conversion:MaxUploadBytes` takes precedence. The JSON route uses the existing admission, conversion and cancellation settings.

## Financial analytics benchmark

The opt-in Blazor dashboard compares identity JSON, gzip or Brotli JSON, DuckDB WASM over Parquet, and a server-side aggregation that returns the same small dashboard snapshot. Financial values are in USD reporting amounts. The source currency is available as a filter. All records are synthetic and generated deterministically for 10k through 1M rows.

Requires Node.js 20+ for the local worker and WASM assets, in addition to the .NET 10 SDK.

```bash
npm ci --prefix benchmarks
npm run assets --prefix benchmarks
dotnet run --project src/CsvToParquet.Api -c Release --no-launch-profile -p:IncludeBenchmarkClient=true -- --urls http://127.0.0.1:5100 --Benchmark:Enabled=true
```

Open `http://127.0.0.1:5100/benchmark/`. Pick an engine, filter or group transactions, or open side-by-side mode. **Run benchmark** measures fresh dataset loads and a follow-up filter action. Export the samples as JSON or CSV. The in-dashboard cold run resets DuckDB and dataset state. Use Playwright for a fresh browser context with an empty asset cache and full Blazor startup.

```text
Synthetic source → JSON (identity, gzip or Brotli) → Blazor entities → LINQ ┐
Synthetic source → DuckDB COPY → Parquet → DuckDB WASM worker → SQL      ├→ Dashboard snapshot
Synthetic source → Server LINQ → aggregate and page JSON                 ┘
```

The browser registers a binary Parquet file with a dedicated Web Worker and queries it directly. One worker and connection are reused during warm runs. Only summary and page rows cross into .NET. The .NET path streams HTTP JSON through source-generated System.Text.Json. The server's direct Parquet path scans typed .NET records into DuckDB vectors through a table function. Use `source=json` to measure the alternative that serializes and parses JSON before encoding Parquet.

| Route | Options |
|---|---|
| `GET /api/benchmark/data/json` | `size`, `encoding=identity\|gzip\|br` |
| `GET /api/benchmark/data/parquet` | `size`, `compression=zstd\|snappy\|uncompressed`, `source=direct\|json` |
| `GET /api/benchmark/data/aggregate` | `size`, `region`, `division`, `period`, `currency`, `sort`, `descending`, `page`, `pageSize`, `group`, `thenGroup` |
| `GET /api/benchmark/diagnostics` | Process CPU and RSS, managed heap and allocation counters, currently tracked DuckDB bytes |

The benchmark is off by default. The server checks the immediate peer or an authenticated `benchmark:read=true` claim before generating a dataset. Keep it bound to loopback for local use. A reverse proxy sharing the API host can appear as a loopback peer, so keep the demo disabled on public/IIS deployments. A production data endpoint must apply trusted identity, tenant, row and column authorization on the server before serializing any file. The existing IIS settings continue to apply. The browser assets are only built and published with `-p:IncludeBenchmarkClient=true`.

### Reproduce the measurements

Publish in Release to benchmark production-style asset compression. From the repository root, run the published app on an otherwise idle host.

```bash
dotnet publish src/CsvToParquet.Api -c Release -p:IncludeBenchmarkClient=true -o publish
dotnet publish/CsvToParquet.Api.dll --contentRoot "$PWD/publish" \
  --urls http://127.0.0.1:5100 --Benchmark:Enabled=true
```

Run these commands against the active app.

```bash
dotnet test -c Release
npm exec --prefix benchmarks -- playwright install chromium
npm test --prefix benchmarks
npm run browser --prefix benchmarks
node benchmarks/run-server.mjs
python -m pip install pyarrow
python benchmarks/verify-parquet.py
```

The Playwright runner supports fresh browser contexts and CDP network throttling. See the [performance report](PERFORMANCE_REPORT.md) for the exact settings, raw files, timing boundaries and conclusions.

## ZSTD routes (native converters)

| POST route | Request body | Content-Type |
|---|---|---|
| `/api/convert/csv-to-zstd-parquet` | UTF-8 CSV with a header row, raw or as one `.csv` file | `text/csv`, `application/octet-stream`, or `multipart/form-data` with field `file` |
| `/api/convert/base64-csv-to-zstd-parquet` | Standard Base64 of a UTF-8 CSV, whitespace and line breaks allowed; decoded while it is received | `text/plain` or `application/octet-stream` |
| `/api/convert/json-to-zstd-parquet` | UTF-8 JSON array of objects, or objects separated by whitespace (NDJSON) | `application/json`, `application/x-ndjson` or `application/ndjson` |
| `/api/convert/c/csv-to-zstd-parquet` | As `csv-to-zstd-parquet`, converted by the C engine | As `csv-to-zstd-parquet` |
| `/api/convert/c/base64-csv-to-zstd-parquet` | As `base64-csv-to-zstd-parquet`, converted by the C engine | As `base64-csv-to-zstd-parquet` |

Query options: `level` (ZSTD 1-22, default 3) and, for CSV, `delimiter` (one character such as `;` or `|`, or `tab`; default `,`). The response is `converted.parquet` (`application/vnd.apache.parquet`) with these headers:

- `X-Parquet-Rows`: the row count;
- `X-Parquet-Schema`: the written columns and DuckDB types as JSON, for example `{"id":"BIGINT","amount":"DECIMAL(18,2)"}`. Send the same value back as the request's `X-Parquet-Schema` to pin the types of later conversions;
- `Server-Timing`: upload, queue and conversion time.

```powershell
$api = 'http://127.0.0.1:5100/api/convert'
curl.exe --fail-with-body -T ledger.csv -X POST -H "Content-Type: text/csv" "$api/csv-to-zstd-parquet" -o ledger.parquet
curl.exe --fail-with-body -F "file=@ledger.csv;type=text/csv" "$api/csv-to-zstd-parquet" -o ledger.parquet
curl.exe --fail-with-body -T ledger.json -X POST -H "Content-Type: application/json" "$api/json-to-zstd-parquet" -o ledger.parquet
curl.exe --fail-with-body -T ledger.b64 -X POST -H "Content-Type: text/plain" "$api/base64-csv-to-zstd-parquet" -o ledger.parquet
```

`-T` streams the file; `--data-binary @file` would load it into memory first. Use the C# `HttpClient` pattern under [Clients](#clients) for large files.

### Exact types

Every column's type is decided from **every value in the file**, not a sample, and a column only gets a typed representation when every one of its values converts and reads back without loss. Otherwise it stays `VARCHAR` with the exact text.

| Values | Parquet / DuckDB type |
|---|---|
| `true` / `false` (any case) | BOOLEAN |
| Integers without leading zeros or `+`, within 64 bits | BIGINT |
| Plain decimals such as `1200.05`, or integers beyond 64 bits | DECIMAL(18,s) when 18 digits suffice, else DECIMAL(38,s); `s` is the most decimal places seen, so every value is exact |
| Scientific notation (`1e5`) mixed only with values a double holds exactly | DOUBLE |
| ISO dates `YYYY-MM-DD` that exist on the calendar | DATE |
| ISO timestamps `YYYY-MM-DD[T ]HH:MM[:SS[.f]]` (and dates mixed in) | TIMESTAMP, or TIMESTAMP_NS when any value has more than 6 fractional digits |
| ISO timestamps with `Z` or an offset | TIMESTAMPTZ, stored as the UTC instant |
| `HH:MM:SS[.ffffff]` | TIME |
| Anything else, including `00501`, `+44 20`, ` 42`, `0x1F`, `NaN`, `01/02/2025`, `2025-02-30`, numbers with more than 38 digits, and columns mixing kinds | VARCHAR |

- **JSON**: numbers follow the same rules (their original text is kept, so `123456789123456789.123456` is exact); JSON strings are never turned into numbers or booleans, only into dates and timestamps; objects become `STRUCT` and arrays `LIST` columns; a field that mixes kinds (a number here, a string or object there) becomes `VARCHAR` holding each value's exact JSON text. CSV, JSON and NDJSON carrying the same data produce identical Parquet types and values.
- **NULLs**: an unquoted empty CSV field is NULL; a quoted empty field (`""`) is an empty string in a VARCHAR column. JSON `null` and missing keys are NULL.
- **Rejected rather than guessed** (422 with line, column and value): malformed quoting, a row with the wrong number of fields, invalid UTF-8, duplicate keys in one JSON object, and column names that differ only in case (DuckDB treats column names case-insensitively).
- **Row order** is preserved. Row groups hold at most 122,880 rows, like DuckDB's.

Send `X-Parquet-Schema` to choose the columns, their order and their types instead, using DuckDB names (`VARCHAR`, `BOOLEAN`, `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL(p,s)`, `DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMP_NS`, `TIMESTAMPTZ`). The output then holds exactly those columns, which must exist in the CSV header or JSON objects. **Values are never rounded or truncated**: `1.235` for `DECIMAL(10,2)`, or nanoseconds for `TIMESTAMP`, is a 422 naming the value; widen the type instead. An empty JSON array needs a schema.

### Using the Parquet in Blazor WebAssembly with DuckDB-WASM

Register the downloaded bytes with DuckDB-WASM (`db.registerFileBuffer('data.parquet', bytes)`) and query `read_parquet('data.parquet')`. The files use Parquet 2 data pages and encodings, with column statistics for filter push-down. Checked with DuckDB-WASM 1.32.0 (DuckDB 1.4.3, the version the benchmark client bundles) in headless Chromium: every type in the table above, nested STRUCT/LIST columns and a 100 MB conversion read back with exact values.

- `DECIMAL` columns arrive in JavaScript as Arrow decimals. Aggregate them in SQL (`sum(amount)` stays exact) and convert for display in the query: `amount::VARCHAR` for exact text, or `amount::DOUBLE` for charting.
- `TIMESTAMPTZ` values are UTC instants. DuckDB-WASM without the ICU extension renders them in UTC (`2025-01-31 04:30:00+00`); with ICU loaded it uses the session `TimeZone`.
- `X-Parquet-Schema` tells the client the column types before it opens the file. Calling the service from the browser on another origin needs `Cors:AllowedOrigins`.
- Nanosecond `TIMESTAMPTZ` and `TIME` values are kept as text, because older DuckDB builds read those Parquet types with only microsecond precision.

### Performance

Measured on the 4-core, 16 GB Linux container used for this work, with synthetic financial CSVs of 12 columns (ids, dates, microsecond timestamps, accounts, regions, currencies, 2- and 6-place amounts, free text with quoted commas, ZIP codes with leading zeros, booleans). Times are end to end over HTTP on loopback (upload, conversion, download), best of three, at ZSTD level 3.

| Upload | Rust route | C route | DuckDB `/api/convert` (every row, the default) | DuckDB with a 20,480-row sample (can round, see [Exact types](#exact-types)) |
|---|---:|---:|---:|---:|
| 100 MB CSV (785k rows) | 0.40 s | **0.38 s** | 1.53 s | 0.77 s |
| 250 MB CSV (1.95M rows) | 0.87 s | **0.79 s** | 3.66 s | 1.25 s |
| 500 MB CSV (3.9M rows) | **1.64 s** | **1.64 s** | 6.66 s | 2.46 s |
| 500 MB CSV as Base64 (675 MB, 76-character lines) | **1.64 s** | 1.70 s | — | — |
| 210 MB JSON array of the 100 MB data | **0.81 s** | — | — | — |

- **Before this work** (measured the same way in an earlier session), the Rust converter took 2.52, 6.08 and 12.02 s for the three CSVs and 13.47 s for the Base64 one.
- **Output and accuracy.** The native output is the smallest: 124.7 MB (C) or 126.3 MB (Rust) for the 500 MB CSV, against 133 MB from DuckDB. It is the only one where every amount is an exact `DECIMAL`. All 3,899,745 rows of the 500 MB conversion were compared against the source CSV with DuckDB: every value, the row order and the amount total (to the cent) matched.
- **Concurrency.** Four 100 MB conversions sent at once finished in 1.08 s (Rust) and 1.09 s (C), about the throughput of one large file: both engines share one worker pool between conversions ([details](#how-the-native-converters-use-every-core)).
- **Memory.** One 500 MB conversion in a fresh process peaked at 262 MB (Rust) and 131 MB (C) of anonymous memory, against 18 MB idle. The memory-mapped upload shows up as reclaimable file cache, not heap.
- **Base64** costs no more than raw CSV on a fast link: the body is decoded while it is received, at about 2.2 GB/s with line breaks (the BCL decoder skips whitespace itself). On a real network, send raw CSV when you can, because Base64 is a third larger.
- **Library alone.** The 500 MB CSV converts in about 1.0 s with either engine; the previous library took 8.9 s.
- The DuckDB columns with a 20,480-row sample, and the JSON row, were measured in the previous session; the rest after the multicore changes.

### C engine

`/api/convert/c/csv-to-zstd-parquet` and `/api/convert/c/base64-csv-to-zstd-parquet` take the same requests, options and headers as the Rust CSV routes. They are served by `csvparquet` ([native/csv-parquet-c](native/csv-parquet-c/README.md)), a C11 library whose only dependency is zstd. It writes the Parquet file itself; .NET memory-maps the upload, hands it over and receives the bytes through a callback.

**Same output as Rust.** Both engines produce the same types and values, and report the same errors in the same words.

- **Checked against Rust:** 3,200 randomized files mixing every type with dirty values, quoting and explicit schemas, plus the .NET accuracy suite run against both routes.
- **Checked by fuzzing:** about 45 minutes of libFuzzer under AddressSanitizer and UndefinedBehaviorSanitizer.
- **Exact float parsing:** checked bit for bit against Python on about 1.27 million literals.
- **Readable in the browser:** DuckDB-WASM 1.4.3 reads the output.

It converts CSV only; JSON stays on the Rust route.

**Speed and memory.** End to end, the C and Rust routes are within a few percent of each other ([Performance](#performance)).

- **Library alone:** 500 MB takes 0.99-1.02 s with the GCC build of the C library (how the Windows x64 DLL is built), 1.03-1.07 s with the clang build (Linux), and 1.03-1.04 s for Rust.
- **Where the time goes:** both engines spend it the same way, parsing and ZSTD compression. Expect the same speed from either.
- **Memory:** the C route peaks at about half, 131 MB against 262 MB for a 500 MB conversion.

### How the native converters use every core

Both libraries run every conversion on one **process-wide worker pool** each. The pool has one worker per logical processor, or `NativeThreads`, and on Windows its workers are spread over every processor group, so servers with more than 64 logical processors use all of them. A conversion is split into small tasks:

1. **Quote counting.** One task per block of 64 KiB to 1 MiB, at least eight blocks per worker, places record-aligned chunk boundaries.
2. **UTF-8 validation and type inference.** One task per chunk, so each pass ends within about a millisecond of its last task instead of waiting on one large chunk.
3. **Build, per row group of up to 122,880 rows.** One task per chunk parses and converts it; then one task per column encodes and compresses that column chunk. Several row groups are in flight, and the calling thread writes them in order.

This has three effects:
- **The cores stay busier.** Measured per pass of the C library on 4 cores, the inference and build passes went from 74-95% to 94-99% busy.
- **Row groups keep DuckDB's size on any server.** Before, the libraries cut a 100 MB file into more, smaller row groups the more cores there were. Now the layout is the same on 4 cores or 64, which also keeps the file efficient to query in DuckDB-WASM.
- **Concurrent uploads share the pool.** Before, the C library started its own threads per conversion. Now concurrent uploads fill each other's idle moments.

Measured on the 4-core container, old build against new, median of several best-of-three runs:

| | Rust route | C route |
|---|---:|---:|
| 100 MB CSV, end to end | 0.374 → 0.342 s (-9%) | 0.355 → 0.353 s |
| 250 MB CSV, end to end | 0.896 → 0.829 s (-7%) | 0.865 → 0.818 s (-5%) |
| 500 MB CSV, end to end | 1.630 → 1.640 s | 1.660 → 1.609 s (-3%) |
| Four 100 MB uploads at once | 1.114 → 1.101 s | **1.338 → 1.085 s (-19%)** |
| Library alone, 100 / 250 / 500 MB | -9% / -7% / -2% | -8% / -9% / -5% |

- **Uploads are unchanged.** Receiving the body is a fifth to a quarter of the end-to-end time, and this change does not touch it.
- **Small files are a few milliseconds slower.** A 10 MB file is now one well-sized row group rather than eight small ones, so its encoding has less to spread: 0.043 → 0.052 s on the C route and 0.056 → 0.062 s on Rust.
- **Bigger servers gain the most.** On 4 cores the old scheduler already kept a 500 MB conversion about 94% busy, so most of the headroom shows up with more cores and concurrent requests, which this container cannot show.
- **Rust memory rose.** Rust now encodes all of a row group's columns at once, so a 500 MB conversion peaks at 262 MB of anonymous memory instead of 194 MB. The C route stays at 131 MB.

### Faster still, without giving up accuracy

Measured with the C library on the 500 MB CSV (1.11 s at the defaults):

| Option | Time | Output | How |
|---|---:|---:|---|
| Explicit schema | 0.97 s (-13%) | same | Send `X-Parquet-Schema`; the inference pass is skipped. Values are still never rounded. |
| ZSTD level 1 | 1.00 s (-10%) | 121.8 MB (smaller here) | `?level=1` |
| Both | 0.81 s (-27%) | 121.8 MB | |
| 1 / 2 / 4 threads | 4.04 / 2.16 / 1.11 s | same | The engines scale with cores (3.6x from one to four here), so a server with more cores converts faster. |

Beyond the converter:

- **Send raw CSV, not Base64, and compress it in transit.** The upload is a fifth to a quarter of the end-to-end time on loopback, and far more on a real network: 500 MB takes 4 s at 1 Gbit/s. Base64 adds a third. Accepting `Content-Encoding: gzip` or `zstd` uploads, which the service does not do yet, would cut that time the most. The synthetic benchmark CSV compresses about 3x with gzip; real exports with repetitive values usually compress more.
- **Pin the types once.** Every response carries `X-Parquet-Schema`. Store it per data source and send it back on later uploads to get the explicit-schema speed.
- **DuckDB is not the shortcut.** Even with an explicit schema it silently rounds a declared `DECIMAL(10,2)` value of `1.235` to `1.24`, and it types big integers and long decimals as `DOUBLE`.
- **A pure C# converter** would deploy without native DLLs. It would still need a ZSTD encoder and SIMD parsing to compete, so expect it to be slower than either native engine.

### Build and deploy on Windows

From the repository root, publish the API. The .NET 10 SDK restores the NuGet packages and copies the matching prebuilt native library; Rust is only needed to change the native code.

```powershell
dotnet publish src/CsvToParquet.Api -c Release -r win-x64 --self-contained false -o publish
```

Deploy the **entire publish folder** to the IIS site, including `runtimes\win-x64\native\finance_parquet.dll`, `runtimes\win-x64\native\csvparquet.dll` and `duckdb.dll`; IIS needs the ASP.NET Core 10 Hosting Bundle (see [Deployment](#deployment)). For a Windows ARM64 server use `-r win-arm64`. To check the deployed libraries, compare `Get-FileHash .\runtimes\win-x64\native\*.dll` with the table in [native/README.md](native/README.md), which also explains how the binaries are built. The Windows binaries were cross-compiled and inspected but not run in the build container, so run `dotnet test -c Release` once on a Windows machine.

The opt-in Blazor benchmark client is no longer part of the default build or publish; add `-p:IncludeBenchmarkClient=true` to include it (see [Financial analytics benchmark](#financial-analytics-benchmark)). The opt-in comparison routes (`--NativeComparison:Enabled=true`) and their [report](benchmarks/rust-comparison/README.md) describe the previous Rust converter; the measurements above supersede them.
