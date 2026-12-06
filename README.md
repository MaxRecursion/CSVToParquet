# CSV to Parquet

[![CI](https://github.com/MaxRecursion/CSVToParquet/actions/workflows/ci.yml/badge.svg)](https://github.com/MaxRecursion/CSVToParquet/actions/workflows/ci.yml)

An internal ASP.NET Core 10 minimal API that converts CSV, Base64 CSV and JSON uploads to ZSTD Parquet, built for 100-500 MB payloads and hosted on IIS. The Parquet files are meant to be mounted in DuckDB-WASM inside a Blazor WebAssembly app and queried with SQL, so **values must come back exactly as they were sent**.

**Use the ZSTD routes** (`/api/convert/csv-to-zstd-parquet`, `/api/convert/base64-csv-to-zstd-parquet`, `/api/convert/json-to-zstd-parquet`). They are served by a bundled Rust library that:

- **infers every column's type from the whole file and only types a column when every value converts without loss**: money stays exact as `DECIMAL`, `00501` and `+14155551234` stay text, a `12.5` in row 30,001 is not rounded, invalid or ambiguous dates are never guessed ([rules](#exact-types));
- **converts while the upload arrives**: chunking, UTF-8 checks and type inference keep pace with the body, and when the service has seen the CSV's header before (or the client sends the schema) whole row groups are encoded as well. On a 1 Gbit/s link a 500 MB CSV is converted about 0.2 s after its last byte arrives;
- **parses, converts and ZSTD-encodes row groups in parallel** on one process-wide thread pool: a 500 MB CSV converts in about 1.4 s end to end on 4 cores over loopback, 8.6x faster than the original Rust converter and 4.8x faster than DuckDB reading every row ([measurements](#performance));
- **accepts compressed uploads** (`Content-Encoding: gzip`, `deflate` or `br`, as a browser's `CompressionStream` produces), **streams the Parquet back while it is written**, and with `keep=true` **keeps the result for HTTP range requests**, so DuckDB-WASM can query it without downloading it whole ([details](#zstd-routes-native-converters));
- keeps memory flat as payloads grow (the upload is memory-mapped as it is spooled and processed in row-group-sized chunks) and reports bad input as a 422 naming the line, column and value.

The same routes also run on a **C engine**: `/api/convert/c/csv-to-zstd-parquet`, `/api/convert/c/base64-csv-to-zstd-parquet` and `/api/convert/c/json-to-zstd-parquet`. They are served by `csvparquet.dll`, a dependency-free C11 port of the Rust library, and produce the same types, values and error messages ([details](#c-engine)).

Both engines are also published as the **[CsvToParquet](https://www.nuget.org/packages/CsvToParquet) NuGet package** for any .NET 8+ app on Windows, Linux and macOS:

```csharp
// dotnet add package CsvToParquet
CsvToParquetConverter.ConvertCsv("transactions.csv", "transactions.parquet");
await CsvToParquetConverter.ConvertJsonAsync(request.Body, outputStream);
```

See [src/CsvToParquet/README.md](src/CsvToParquet/README.md) for the API. CI publishes a bumped `<Version>` to nuget.org when it reaches `main`, with nuget.org Trusted Publishing and no stored API key (the `publish` job in [.github/workflows/ci.yml](.github/workflows/ci.yml)).

New to the project? [Architecture](#architecture) explains how the pieces fit together.

The original routes `POST /api/convert` (CSV) and `POST /api/convert/json-to-parquet` remain and use [DuckDB](https://duckdb.org): one `COPY` per request on a shared warm DuckDB instance, with a configurable codec. Both accept `X-Parquet-Schema` for explicit types such as `DECIMAL(28,6)`. DuckDB inference can choose `DOUBLE` for financial values. Use a declared schema to align supported types across engines, or use the native ZSTD routes for lossless inference.

The DuckDB routes spool the upload to a temp file, convert it on a dedicated thread (never a thread-pool thread), and stream the Parquet back from disk with `Content-Length`. The ZSTD routes convert on a dedicated thread while the upload is spooled, and stream the Parquet from the moment it can no longer fail because of the data, while later row groups are still being written. Both delete their files when the response ends. Requests are served in parallel: `MaxConcurrentRequests` caps how many are admitted and `MaxConcurrentConversions` caps how many convert at once; the rest queue. A client that disconnects has its conversion cancelled.

## Architecture

This section explains how the pieces fit together, in plain terms; the rest of this README has the details.

### The big picture

A browser app (Blazor WebAssembly) needs to query large tables of financial data. Sending that data as CSV or JSON is slow, and it loses the types: is `00501` a number? Is `12.50` exactly twelve and a half? **Parquet** is a compact, column-by-column file format that stores exact types, and **DuckDB-WASM** runs SQL on a Parquet file right inside the browser.

This project is the converter in the middle: a web service that receives CSV or JSON and sends back a Parquet file.

```mermaid
flowchart LR
    client["Browser app (Blazor WebAssembly)<br/>or any HTTP client"]
    subgraph server["CsvToParquet.Api on IIS"]
        routes["Routes and checks<br/>size, type, disk, queue"]
        spool["Upload spool<br/>memory-mapped temp file"]
        rust["Rust engine<br/>finance_parquet"]
        c["C engine<br/>csvparquet"]
        duck["DuckDB<br/>original routes"]
        out["Parquet file"]
        keep["Kept results<br/>/api/results"]
    end
    wasm["DuckDB-WASM<br/>SQL in the browser"]
    client -->|"CSV, JSON or Base64, optionally gzip"| routes
    routes --> spool
    spool --> rust
    spool --> c
    routes --> duck
    rust --> out
    c --> out
    duck --> out
    out -->|"streamed back"| client
    out -->|"keep=true"| keep
    keep -->|"HTTP range reads"| wasm
    client -->|"loads the Parquet"| wasm
```

### The pieces

| Piece | Where | What it does |
|---|---|---|
| Web API | `src/CsvToParquet.Api` | The ASP.NET Core 10 minimal API that IIS hosts. It receives uploads, checks them, runs a converter and returns the Parquet file. |
| Rust engine | `native/finance-parquet` | The default converter, behind the `*-to-zstd-parquet` routes. A Rust library, loaded as `finance_parquet.dll`. |
| C engine | `native/csv-parquet-c` | A second converter with the same output, behind the `/api/convert/c/...` routes. A C11 library (`csvparquet.dll`) whose only dependency is zstd. |
| Prebuilt binaries | `native/prebuilt/<platform>` | Both engines compiled for Windows x64 and ARM64 and for Linux x64, and copied into the publish folder, so building and deploying need only the .NET SDK. |
| DuckDB | NuGet `DuckDB.NET.Data.Full` | An embedded SQL database. It serves the original routes (`/api/convert`, `/api/convert/json-to-parquet`), and the tests use it to read the results back. |
| Benchmark dashboard (opt-in) | `src/CsvToParquet.Bench.Client`, `src/CsvToParquet.Bench.Shared` | A Blazor WebAssembly app that queries Parquet with DuckDB-WASM and compares it with JSON: a working example of the browser side. |
| Tests | `tests/CsvToParquet.Api.Tests` | xUnit tests of the API, of value accuracy and of both engines. Each engine also has its own tests (`cargo test`, `./build.sh test`). |
| Browser benchmarks | `benchmarks/` | Playwright scripts that drive the dashboard in Chromium, and HTTP comparison scripts. |

### What happens to one upload

Taking `POST /api/convert/csv-to-zstd-parquet` as the example:

1. **Admission.** A limiter caps how many requests run at once (`MaxConcurrentRequests`) and queues the rest; past the queue, a request gets 503. Before reading the body, the route rejects a wrong content type (415), an upload over the size limit (413), too little free disk space (507) or an invalid `X-Parquet-Schema` header (400).
2. **Spooling.** The body is written to a temp file in `WorkDirectory`, and decompressed (gzip, deflate, Brotli) or Base64-decoded on the way. The file is memory-mapped, so the engine reads it directly instead of copying it into .NET memory.
3. **Converting while it arrives.** For CSV and JSON alike, an engine *session* reads the file as it grows:
   - it cuts the data into chunks at record boundaries;
   - it checks that the text is valid UTF-8;
   - it works out each column's type;
   - when the types are already known, it also builds the Parquet row groups. Types are known when the client sends them in `X-Parquet-Schema`, or when an earlier upload had the same CSV header, or a first JSON record with the same keys.
4. **Finishing.** After the last byte, the request takes a conversion slot (`MaxConcurrentConversions`), so many uploads can arrive at once without overloading the CPU. The engine finishes the rest on its pool of worker threads.
5. **Sending the result.** The engine hands the Parquet bytes to the API through a callback. Once nothing in the data can make the conversion fail, the API starts streaming the file to the client while later parts are still being written. With `keep=true` the file is kept under `/api/results/{id}` instead, and DuckDB-WASM reads only the parts it needs, with HTTP range requests.
6. **Cleaning up.** Temp files are deleted when the response ends, and a client that disconnects cancels its conversion.

Data that cannot be converted comes back as a 422 whose message names the line, column and value.

### Inside a converter engine

Both engines work the same way:

```text
upload ─► chunks at record boundaries ─► check UTF-8, work out the types ─► parse into typed columns
       ─► compress each column with ZSTD ─► write row groups in order ─► Parquet footer
```

- **Every value decides the type.** A column becomes a number, date or timestamp only if every value in the whole file converts to that type without loss; otherwise it stays text. Money becomes an exact `DECIMAL`, and `00501` stays text. See [Exact types](#exact-types).
- **Small tasks, shared threads.** The work is split into small tasks on one pool of worker threads per engine, one thread per CPU core. All uploads share the pool, and a single large upload uses every core.
- **One pass with remembered types.** When the types are remembered from an earlier upload, each chunk is parsed once: every value is checked by inference and written to its typed column in the same pass. If a value does not fit the remembered types, that work is dropped and the conversion carries on with inference alone.
- **The same result however the work is split.** Rows keep their order, and the error reported is the first one in the file, as if the file were read from start to finish.
- **Bounded memory.** Only a window of chunks is in memory at once: a 500 MB file needs about 130 MB.
- **It never crashes the server.** Every failure, even running out of memory, comes back as an error code and a message.
- **Nested JSON.** Objects become `STRUCT` columns and arrays `LIST` columns, which DuckDB queries directly (for example `o.items[1].price`).

### Why two engines?

The Rust engine is the default. The C engine produces the same output without a Rust toolchain, and it is faster on JSON and uses less memory. Keeping both lets the tests compare their output value for value, which has found bugs in each. A client chooses one by URL: `/api/convert/...` for Rust, `/api/convert/c/...` for C.

**Further reading:**
- [native/README.md](native/README.md): the two libraries, their interfaces and how the binaries are built.
- [native/csv-parquet-c/README.md](native/csv-parquet-c/README.md): the C engine's internals.
- [REVIEW.md](REVIEW.md): review findings and measurements.
- [plan.md](plan.md): the work plan.

## Run locally

Requires the .NET 10 SDK (see `global.json` for SDK selection).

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

GitHub Actions runs the tests on every push to `main` and on every pull request ([workflow](.github/workflows/ci.yml)):

- the .NET tests on Linux x64, Windows x64 and Windows ARM64, each against that platform's bundled native libraries;
- the Rust tests and clippy with Rust 1.100.0, and the C unit tests under ASan and UBSan;
- a check that the bundled binaries match the digests in [native/README.md](native/README.md).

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
| SchemaCacheEntries | 1000 | CSV headers whose last written column types are remembered, so the next upload with the same header is converted while it arrives; 0 = off. It never changes the output ([details](#remembered-schemas)) |
| ResultRetentionMinutes | 60 | Minutes a result kept with `keep=true` stays available under `/api/results/` |

`Cors:AllowedOrigins` (an array, empty by default) lets a browser app on another origin, such as the Blazor client, call the conversion routes and read the `X-Parquet-Schema`, `X-Parquet-Rows`, `X-Parquet-Schema-Cache`, `Server-Timing` and `Location` headers, and read kept results under `/api/results/` with range requests (`GET`, `HEAD` and `DELETE`, exposing `Content-Range`, `Accept-Ranges`, `Content-Length` and `ETag`).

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
| 200 | The Parquet file (`application/vnd.apache.parquet`). The DuckDB routes send `Content-Length`. The ZSTD routes send the file while it is written, without one, and only once it can no longer fail because of the data; an internal failure after that (out of memory, disk) breaks the connection rather than ending a truncated file |
| 201 | `keep=true` on a ZSTD route: JSON with the kept file's `url`, `rows`, `rowGroups`, `bytes`, `columns` and `expiresAt`, and the URL in `Location` |
| 400 | Empty body, a malformed or truncated request, a body that is not valid gzip, deflate or Brotli data, or unusable options (`level`, `delimiter`, `X-Parquet-Schema`, `X-Uncompressed-Length`) |
| 413 | Upload larger than `MaxUploadBytes` (under IIS, uploads over ~4 GB are rejected by IIS itself with 404.13) |
| 415 | A `Content-Type` the route does not accept, a charset other than UTF-8, or a `Content-Encoding` other than `gzip`, `deflate` or `br` (the DuckDB routes take uncompressed bodies only) |
| 422 | The upload cannot be converted: malformed CSV or JSON, invalid UTF-8, a row with the wrong number of fields, or a value that does not fit a declared type. `detail` names the line, column and value. On the ZSTD routes, invalid UTF-8 with everything before it checked, or a bad CSV header, is answered before the upload ends |
| 500 | Server-side DuckDB failure (out of memory, I/O error) |
| 503 | Over `MaxConcurrentRequests` + `MaxQueuedRequests`, or no conversion slot came free within `ConversionQueueTimeoutSeconds`. Carries `Retry-After` |
| 507 | Free space on the WorkDirectory drive is less than 2 × the upload: `Content-Length`, or `X-Uncompressed-Length` for a compressed body |

Errors are returned as `application/problem+json`.

## Clients

A multi-GB conversion can take minutes, and no bytes flow while DuckDB converts. Clients must stream in both directions and must not time out early. On the ZSTD routes most of the conversion happens while the body is received, and the response starts as soon as the file can no longer fail because of the data.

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
| `/api/convert/c/json-to-zstd-parquet` | As `json-to-zstd-parquet`, converted by the C engine | As `json-to-zstd-parquet` |

Query options: `level` (ZSTD 1-22, default 3); for CSV, `delimiter` (one character such as `;` or `|`, or `tab`; default `,`); and `keep=true` to keep the file under `/api/results/` instead of sending it (below).

Request headers:

- `Content-Encoding: gzip`, `deflate` or `br`: the body is decompressed while it is received. In a browser, `file.stream().pipeThrough(new CompressionStream('gzip'))` produces it. The upload limit applies to the decompressed size as well, so a decompression bomb gets a 413. Compression pays off on links slower than about 1.5 Gbit/s: beyond that, decompressing (about 200 MB/s for gzip) takes longer than the bytes it saves;
- `X-Uncompressed-Length`: the size of the complete HTTP body before compression, including Base64 text or multipart framing when used. It sizes work units and the disk-space check. An incorrect length or incomplete compressed stream returns HTTP 400 before the response is sent or stored;
- `X-Parquet-Schema`: see [Exact types](#exact-types).

The response is `converted.parquet` (`application/vnd.apache.parquet`) with these headers:

- `X-Parquet-Rows`: the row count;
- `X-Parquet-Schema`: the written columns and DuckDB types as JSON, for example `{"id":"BIGINT","amount":"DECIMAL(18,2)"}`. Send the same value back as the request's `X-Parquet-Schema` to pin the types of later conversions;
- `X-Parquet-Schema-Cache`: `hit` when the types remembered for the CSV header, or for the first JSON record's keys, were right, `stale` when they were not, `miss` when there were none ([details](#remembered-schemas));
- `Server-Timing`: `upload` (receiving the body, while the conversion keeps pace), `queue` (from the last byte until a conversion slot) and `convert` (from the slot until the first Parquet byte).

```powershell
$api = 'http://127.0.0.1:5100/api/convert'
curl.exe --fail-with-body -T ledger.csv -X POST -H "Content-Type: text/csv" "$api/csv-to-zstd-parquet" -o ledger.parquet
curl.exe --fail-with-body -F "file=@ledger.csv;type=text/csv" "$api/csv-to-zstd-parquet" -o ledger.parquet
curl.exe --fail-with-body -T ledger.json -X POST -H "Content-Type: application/json" "$api/json-to-zstd-parquet" -o ledger.parquet
curl.exe --fail-with-body -T ledger.b64 -X POST -H "Content-Type: text/plain" "$api/base64-csv-to-zstd-parquet" -o ledger.parquet
curl.exe --fail-with-body -T ledger.csv.gz -X POST -H "Content-Type: text/csv" -H "Content-Encoding: gzip" "$api/csv-to-zstd-parquet" -o ledger.parquet
curl.exe --fail-with-body -T ledger.csv -X POST -H "Content-Type: text/csv" "$api/csv-to-zstd-parquet?keep=true"
```

`-T` streams the file; `--data-binary @file` would load it into memory first. Use the C# `HttpClient` pattern under [Clients](#clients) for large files.

### Kept results and range requests

With `keep=true` the response is `201 Created` with JSON of the form `{"id":"…","url":"/api/results/…","rows":…,"rowGroups":…,"bytes":…,"columns":[{"name":…,"type":…}],"expiresAt":"…"}`. The file is then served at that URL for `Conversion:ResultRetentionMinutes` (60 by default):

| Route | |
|---|---|
| `GET /api/results/{id}`, `HEAD /api/results/{id}` | The file, with `Range` requests (`206 Partial Content`), `ETag` and `Last-Modified` |
| `DELETE /api/results/{id}` | Deletes it before it expires (`204`) |

The id is 128 random bits, so the URL itself is the permission to read the file. DuckDB-WASM reads such a file remotely, fetching only the footer and the column chunks a query needs:

```js
await db.registerFileURL('ledger.parquet', resultUrl, duckdb.DuckDBDataProtocol.HTTP, false);
const result = await conn.query("SELECT region, sum(amount) FROM 'ledger.parquet' GROUP BY region");
```

For a 500 MB CSV the `201` arrives 1.3 s after the upload starts (on loopback), and reading the footer's last 64 KiB takes 16 ms.

### Remembered schemas

The service remembers the column types it last wrote for each CSV header and each JSON record shape (`Conversion:SchemaCacheEntries`, in memory). A CSV is keyed by its header's exact bytes and the delimiter; JSON by the top-level keys of its first record, in order, so an array and NDJSON of the same records share an entry. When a later upload starts the same way and has no `X-Parquet-Schema`, the native library is given those types, nested ones included, as an *expected* schema. It encodes row groups with them while the upload arrives, and still observes every value for type inference. At the end there are two outcomes:

- If inference over the whole file gives the same types, the work done during the upload is kept, and the response follows the last byte almost at once (`X-Parquet-Schema-Cache: hit`).
- If not (say a late `12.5` in a column that was all integers before, or a JSON key the first records did not have), what was built is dropped and the file is converted again with the inferred types (`stale`).

**The output is always exactly what inference alone would produce**, byte for byte, and the tests check this on both engines. A wrong guess only costs the CPU time spent during the upload.

### Exact types

Every column's type is decided from **every value in the file**, not a sample, and a column only gets a typed representation when every one of its values converts and reads back without loss. Otherwise it stays `VARCHAR` with the exact text.

| Values | Parquet / DuckDB type |
|---|---|
| `true` / `false` (any case) | BOOLEAN |
| Integers without leading zeros or `+`, within 64 bits | BIGINT |
| Plain decimals such as `1200.05`, or integers beyond 64 bits | DECIMAL(18,s) when 18 digits suffice, else DECIMAL(38,s); `s` is the most decimal places seen, so every value is exact |
| Scientific notation (`1e5`) mixed only with values that round trip through a normal double or zero | DOUBLE |
| ISO dates `YYYY-MM-DD` that exist on the calendar | DATE |
| ISO timestamps `YYYY-MM-DD[T ]HH:MM[:SS[.f]]` (and dates mixed in) | TIMESTAMP, or TIMESTAMP_NS when any value has more than 6 fractional digits |
| ISO timestamps with `Z` or an offset | TIMESTAMPTZ, stored as the UTC instant |
| `HH:MM:SS[.ffffff]` | TIME |
| Anything else, including `00501`, `+44 20`, ` 42`, `0x1F`, `NaN`, `01/02/2025`, `2025-02-30`, numbers with more than 38 digits, and columns mixing kinds | VARCHAR |

- **JSON**: numbers follow the same rules (their original text is kept, so `123456789123456789.123456` is exact); JSON strings are never turned into numbers or booleans, only into dates and timestamps; objects become `STRUCT` and arrays `LIST` columns; a field that mixes kinds becomes `VARCHAR` with each value's original JSON token, such as `1` and `"1"`. Query it with `json_type(column)` in DuckDB when the source token type matters. A column containing only ordinary JSON strings still yields decoded string values.
- **NULLs**: an unquoted empty CSV field is NULL; a quoted empty field (`""`) is an empty string in a VARCHAR column. JSON `null` and missing keys are NULL.
- **Rejected rather than guessed** (422 with line, column and value): malformed quoting, a row with the wrong number of fields, invalid UTF-8, duplicate keys in one JSON object, and column names that differ only in case (DuckDB treats column names case-insensitively).
- **JSON nesting** is limited to what DuckDB reads: a schema more than 255 Parquet definition levels deep (127 nested lists, or 255 nested objects) is a 422. DuckDB cannot read deeper files and invalidates the whole database when it tries, and the Rust engine used to crash the process on them. The parser itself stops at 512 levels.
- **Row order** is preserved. Row groups hold at most 122,880 rows, like DuckDB's.

Send `X-Parquet-Schema` to choose the columns, their order and their types instead, using DuckDB names (`VARCHAR`, `BOOLEAN`, `TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL(p,s)`, `DATE`, `TIME`, `TIMESTAMP`, `TIMESTAMP_NS`, `TIMESTAMPTZ`). The output then holds exactly those columns, which must exist in the CSV header or JSON objects. A native route returns 422 when the declared type would lose precision. Examples include `1.235` for `DECIMAL(10,2)`, `16777217` for `FLOAT`, and a nanosecond value for microsecond `TIMESTAMP`. A declared `FLOAT` or `DOUBLE` accepts an exact binary value or its shortest round-trip decimal spelling, such as `0.1`. Use `DECIMAL` for financial values that must support exact arithmetic. An empty JSON array needs a schema.

### Verify conversions against your source

Send the same ordered `X-Parquet-Schema` with each representation of a typed dataset. Encode text account IDs as JSON strings, preserve decimal tokens in JSON, and quote empty strings in CSV. The DuckDB CSV paths distinguish quoted empty text from unquoted nulls. The legacy DuckDB endpoints retain DuckDB's inference and casting rules.

Use the .NET 10 SDK to compare output files with a trusted DuckDB table or reference Parquet. The verifier checks column names, order and logical types before comparing counts and running `EXCEPT ALL` in both directions. Duplicate rows count. Exit codes are 0 for equality, 1 for a mismatch and 2 for an input or execution error.

```sh
dotnet run --file tools/VerifyParquet.cs -- books.duckdb main.ledger from-json.parquet from-csv.parquet
dotnet run --file tools/VerifyParquet.cs -- --reference-parquet trusted.parquet from-base64.parquet
```

The Release integration suite includes the same checks against a 40,000-row typed DuckDB reference with exact decimals, large integers, dates, timestamp offsets, Unicode, duplicates, empty strings and nulls.

### Using the Parquet in Blazor WebAssembly with DuckDB-WASM

Register the downloaded bytes with DuckDB-WASM (`db.registerFileBuffer('data.parquet', bytes)`) and query `read_parquet('data.parquet')`, or convert with `keep=true` and register the result URL with `registerFileURL` to read only what each query needs ([kept results](#kept-results-and-range-requests)). The files use Parquet 2 data pages and encodings, with column statistics for filter push-down. Checked with DuckDB-WASM 1.32.0 (DuckDB 1.4.3, the version the benchmark client bundles) in headless Chromium: every type in the table above, nested STRUCT/LIST columns and a 100 MB conversion read back with exact values.

- `DECIMAL` columns arrive in JavaScript as Arrow decimals. Aggregate them in SQL (`sum(amount)` stays exact) and convert for display in the query: `amount::VARCHAR` for exact text, or `amount::DOUBLE` for charting.
- `TIMESTAMPTZ` values are UTC instants. DuckDB-WASM without the ICU extension renders them in UTC (`2025-01-31 04:30:00+00`); with ICU loaded it uses the session `TimeZone`.
- `X-Parquet-Schema` tells the client the column types before it opens the file. Calling the service from the browser on another origin needs `Cors:AllowedOrigins`.
- Nanosecond `TIMESTAMPTZ` and `TIME` values are kept as text, because older DuckDB builds read those Parquet types with only microsecond precision.
- Keep JSON lists shallow for the browser. DuckDB-WASM 1.4.3 reads 16 nested lists in 44 ms but 24 in 8.5 s, and the time keeps doubling with each level; native DuckDB reads 127 at once. Structs and the usual one or two levels of lists cost nothing extra.

### Performance

The latest 10k, 40k and 100k warm HTTP runs compare all three engines with a declared schema. [Results, chart and raw samples](benchmarks/rust-comparison/README.md#current-rust-c-and-duckdb-comparison)

Measured on the 4-core, 16 GB Linux container used for this work, with synthetic financial CSVs of 12 columns (ids, dates, microsecond timestamps, accounts, regions, currencies, 2- and 6-place amounts, free text with quoted commas, ZIP codes with leading zeros, booleans). Times are end to end over HTTP (upload, conversion, download), best of two or three, at ZSTD level 3.

**On loopback**, where the upload is nearly free:

| Upload | Rust route | C route | DuckDB `/api/convert` (every row, the default) |
|---|---:|---:|---:|
| 100 MB CSV (785k rows) | **0.33 s** (was 0.40) | 0.36 s (was 0.38) | 1.53 s |
| 250 MB CSV (1.95M rows) | **0.74 s** (was 0.87) | 0.80 s (was 0.79) | 3.66 s |
| 500 MB CSV (3.9M rows) | **1.40 s** (was 1.64) | 1.58 s (was 1.64) | 6.66 s |
| 500 MB CSV, header seen before | **1.24 s** | 1.41 s | — |
| 500 MB CSV as Base64 (675 MB, 76-character lines) | **1.51 s** (was 1.64) | 1.71 s (was 1.70) | — |
| Four 100 MB uploads at once | **0.91 s** (was 1.08) | 0.99 s (was 1.09) | — |
| 210 MB JSON array (785k records, the 100 MB CSV's data) | 0.56 s (was 0.82) | **0.43 s** (was 0.50) | — |
| 208 MB NDJSON (the same records) | 0.53 s (was 0.72) | **0.40 s** (was 0.43) | — |
| 210 MB JSON array, first record's keys seen before | 0.54 s | **0.36 s** | — |

**On a 1 Gbit/s link** (curl limited to 125 MB/s, so the upload alone takes 4.0 s for 500 MB, or 1.6 s gzipped):

| 500 MB CSV | Rust route | C route |
|---|---:|---:|
| Before this change | 5.25 s | 5.25 s |
| Types inferred | 4.80 s | 4.95 s |
| Header seen before | **4.02 s** | **4.01 s** |
| Gzipped (202 MB), types inferred | 3.29 s | 3.42 s |
| Gzipped, header seen before | **2.64 s** | **2.67 s** |

| 210 MB JSON array (the upload alone takes about 1.65 s) | Rust route | C route |
|---|---:|---:|
| Converted after the upload (the previous release) | 2.23 s | 1.94 s |
| Converted while it arrives, types inferred | 1.99 s | 1.85 s |
| First record's keys seen before | **1.66 s** | **1.65 s** |

- **What streaming buys.** With the types known in advance (remembered or sent), the Parquet is complete 0.02-0.2 s after the last byte of a CSV arrives, against 1.25 s before, and JSON is converted by the time its last byte arrives. With inferred types, the inference pass overlaps the upload and the rows are built afterwards, which saves 0.3-0.45 s for the 500 MB CSV and 0.1-0.25 s for the 210 MB JSON. At 50 MB/s, 500 MB of CSV takes 11.2 s with inferred types against 11.3-11.4 s before, against 10.0 s for the upload alone. The JSON rows on loopback are the best of seven runs, against the previous release measured the same way just before; their medians are 0.03-0.07 s higher.
- **Compression** halves the end-to-end time on a 1 Gbit/s link together with a remembered schema. On loopback the gzipped upload is slower (3.0-3.6 s), because decompressing at about 200 MB/s on one core then dominates.
- **Output and accuracy.** The data written is the same as before this change: 124.7 MB from C, byte for byte, and 125.9 MB from Rust, whose footer only names the new library version. Its values are the same however the body arrives: whole, in pieces, compressed, or with a remembered schema; so are its bytes when the length is known in advance (`Content-Length` or `X-Uncompressed-Length`), because the work units are sized from it. It is the only output where every amount is an exact `DECIMAL`. All 3,899,745 rows of the 500 MB conversion were compared against the source CSV with DuckDB: every value, the row order and the amount total (to the cent) matched.
- **Memory.** One 500 MB conversion in a fresh process peaked at 121 MB (Rust, was 262 MB) and 127 MB (C) of anonymous memory, against 18 MB idle. The memory-mapped upload shows up as reclaimable file cache, not heap.
- **Base64** costs no more than raw CSV on a fast link: the body is decoded while it is received, at about 2.2 GB/s with line breaks (the BCL decoder skips whitespace itself). On a real network, send raw CSV when you can, because Base64 is a third larger.
- **Library alone.** With all of the 500 MB CSV in memory, Rust converts it in 0.89-0.96 s (1.18-1.22 s before this change) and C in 1.06-1.10 s. The original library took 8.9 s. For JSON the C library is the faster one: a 196 MB NDJSON file of 1 million records converts in 0.28 s in C and 0.49 s in Rust (0.58 s before this change). Both write the same values in the same row groups, and the C file is about 12% smaller. The C library writes the same bytes as its previous release, for CSV and JSON alike, fed whole or in pieces.
- The DuckDB column was measured in the previous session.

### C engine

`/api/convert/c/csv-to-zstd-parquet`, `/api/convert/c/base64-csv-to-zstd-parquet` and `/api/convert/c/json-to-zstd-parquet` take the same requests, options and headers as the Rust routes, including compressed bodies, `keep=true`, declared schemas and remembered schemas. They are served by `csvparquet` ([native/csv-parquet-c](native/csv-parquet-c/README.md)), a C11 library whose only dependency is zstd. It writes the Parquet file itself, nested `STRUCT` and `LIST` columns included; .NET feeds it the memory-mapped upload as it arrives and receives the bytes through a callback.

**Same output as Rust.** Both engines produce the same types and values, and report the same errors in the same words.

- **Checked against Rust, CSV:** 3,200 randomized files mixing every type with dirty values, quoting and explicit schemas, plus the .NET accuracy suite run against both routes.
- **Checked against Rust, JSON:** every value was read back by DuckDB and PyArrow and compared, along with status, message and types:
  - 3,000 randomized documents, valid and broken: nested objects and lists, mixed kinds, escapes, non-ASCII keys, declared schemas;
  - 1,500 more with the C engine forced into chunks of 1-333 bytes;
  - multi-megabyte inputs with defects at random places;
  - the 210 MB financial JSON;
  - both libraries' sessions fed in random pieces: 1,350 random documents and six multi-megabyte ones, each with no schema, the inferred types expected and wrong expected types.
- **Checked by fuzzing:** libFuzzer under AddressSanitizer and UndefinedBehaviorSanitizer, which also feeds every input, CSV or JSON, to a session in pieces and with right and wrong expected schemas and requires byte-identical output, and converts every JSON input in tiny chunks too (6.7 million JSON inputs without a failure).
- **Exact float parsing:** checked bit for bit against Python on about 1.27 million literals.
- **Readable in the browser:** DuckDB-WASM 1.4.3 in headless Chromium reads the output, nested JSON columns included. It reads the C and Rust files identically, down to a checksum over every field of the 210 MB financial JSON.

Porting the JSON converter surfaced four defects, now fixed:
- **Rust: a different error on large inputs.** On uploads over 1 MiB the Rust engine's chunk scan reported `unbalanced brackets` or an unclosed string at a later position, instead of the parser's first error. Both engines now report the first error whatever the size.
- **Rust: a crash on deep nesting.** JSON nested about 250 levels deep overflowed a worker thread's stack in the Parquet writer and took down the process. The 255-level limit above prevents it, and both libraries' workers now get 8 MiB stacks.
- **C, CSV messages: non-printable characters and long names.** Messages showed non-printable characters raw where Rust escapes them (`\u{a0}`), and cut long column names at 60 characters where Rust quotes them whole.
- **C, CSV messages: decimals.** Decimal errors left out Rust's ` (DECIMAL(p,s))` suffix.

**Speed and memory.** End to end, the C and Rust CSV routes are within about 10% of each other ([Performance](#performance)); both spend their time the same way, on ZSTD compression, converting values and parsing. For JSON the C route is about a quarter faster on a fast link (0.43 s against 0.56 s for 210 MB on loopback), and its conversion uses less memory: 63 MB beyond the input for a 196 MB file, against 90 MB. On a 1 Gbit/s link both finish with the upload.

### How the native converters use every core

Both libraries run every conversion on one **process-wide worker pool** each. The pool has one worker per logical processor, or `NativeThreads`, and on Windows its workers are spread over every processor group, so servers with more than 64 logical processors use all of them. A conversion is a **session** fed the upload as it arrives, split into small tasks:

1. **Counting and cutting.** For CSV, quotes and line feeds are counted per block of 64 KiB to 1 MiB (sized from the expected length: at least eight blocks per worker), and chunks are cut at the first record boundary after each block. For JSON, a structural scan finds top-level record ends 1-16 MiB apart, and a cut is made once it is certain to lie before the last record. The cuts depend only on the bytes, so the file is the same however the upload arrives.
2. **UTF-8 validation and type inference.** One task per chunk, as soon as the chunk has arrived.
3. **Build, per row group of up to 122,880 rows.** One task per chunk parses and converts it; then one task per column encodes and compresses that column chunk, ahead of any later parsing. With the types known in advance this happens while the upload arrives (the response is held back until the last value has been checked); otherwise right after it. The calling thread writes finished row groups in order.

This has three effects:
- **The cores stay busy, and busy early.** Per pass, the C library's tasks keep 4 cores 94-99% busy, and the inference pass now runs while the client is still sending.
- **Row groups keep DuckDB's size on any server.** The layout is the same on 4 cores or 64, which also keeps the file efficient to query in DuckDB-WASM.
- **Concurrent uploads share the pool.** Concurrent uploads fill each other's idle moments: four 100 MB uploads at once finish in 0.91 s (Rust) and 0.99 s (C).

**Records are parsed with a structural index** in both libraries: 64 bytes at a time, AVX2 (or SSE2) builds bit masks of the quotes and of the separators outside quotes, and each field ends at the next set bit. A record with irregular quoting is handed to the byte-by-byte parser, so errors are reported exactly as before; 60,000 random inputs per library, and the fuzzer, check that both parsers agree. In the C library the record loop is 12-15% faster on the benchmark file (and no faster on files of long text fields); parsing is about 15% of its work, behind ZSTD compression (about 25%) and converting values (about 22%), so a conversion gains a few percent. The Rust library, whose field scanner cost more, converts the 500 MB file 4-10% faster with it.

### Faster still, without giving up accuracy

Measured with the C library on the 500 MB CSV in memory (1.10 s at the defaults):

| Option | Time | Output | How |
|---|---:|---:|---|
| Explicit schema | 0.79 s (-28%) | same | Send `X-Parquet-Schema`: the inference pass is skipped, and rows are built while the upload arrives. Values are still never rounded. |
| Remembered schema | 0.92 s (-16%) | same | Upload a second file with the same header (`SchemaCacheEntries`). Every value is still checked by inference, in the same pass that builds the rows, so the output cannot differ; on a real link the conversion finishes with the upload. |
| ZSTD level 1 | 1.00 s (-10%) | 121.8 MB (smaller here) | `?level=1` (measured before this change; the encoder is unchanged) |
| 1 / 2 / 4 threads | 4.04 / 2.16 / 1.11 s | same | The engines scale with cores (3.6x from one to four here), so a server with more cores converts faster. |

Beyond the converter:

- **Compress the upload and keep the result.** Send `Content-Encoding: gzip` from the browser (`CompressionStream`), and convert with `keep=true` so DuckDB-WASM reads the file with range requests instead of downloading it. The synthetic CSV compresses 2.5x with `gzip -1`; real exports with repetitive values usually compress more.
- **Let the types settle early.** The schema cache helps from the second upload of a layout. For a first upload, sending `X-Parquet-Schema` gives the same effect.
- **DuckDB is not the shortcut.** Even with an explicit schema it silently rounds a declared `DECIMAL(10,2)` value of `1.235` to `1.24`, and it types big integers and long decimals as `DOUBLE`.
- **A pure C# converter** would deploy without native DLLs. It would still need a ZSTD encoder and SIMD parsing to compete, so expect it to be slower than either native engine.

### Build and deploy on Windows

From the repository root, publish the API. The .NET 10 SDK restores the NuGet packages and copies the matching prebuilt native library; Rust is only needed to change the native code.

```powershell
dotnet publish src/CsvToParquet.Api -c Release -r win-x64 --self-contained false -o publish
```

Deploy the **entire publish folder** to the IIS site, including `runtimes\win-x64\native\finance_parquet.dll`, `runtimes\win-x64\native\csvparquet.dll` and `duckdb.dll`; IIS needs the ASP.NET Core 10 Hosting Bundle (see [Deployment](#deployment)). For a Windows ARM64 server use `-r win-arm64`. To check the deployed libraries, compare `Get-FileHash .\runtimes\win-x64\native\*.dll` with the table in [native/README.md](native/README.md), which also explains how the binaries are built. CI runs the .NET tests with these DLLs on Windows x64 and Windows ARM64; IIS itself is not part of CI.

The opt-in Blazor benchmark client is no longer part of the default build or publish; add `-p:IncludeBenchmarkClient=true` to include it (see [Financial analytics benchmark](#financial-analytics-benchmark)). The opt-in comparison routes (`--NativeComparison:Enabled=true`) and their [report](benchmarks/rust-comparison/README.md) describe the previous Rust converter; the measurements above supersede them.
