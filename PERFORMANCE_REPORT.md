# Financial analytics performance report

> The Blazor timings describe the published dashboard benchmark. A later experiment measures the Rust, C and DuckDB upload routes separately. [Current upload comparison and raw samples](benchmarks/rust-comparison/README.md#current-rust-c-and-duckdb-comparison)

The benchmark compares four ways to render the same financial dashboard. The representative dataset is **40,000 rows and 7,977,181 decoded JSON bytes** (7.98 MB or 7.61 MiB). All 40,000 rows matched across identity JSON, compressed JSON, and both direct and JSON-derived Parquet encodings.

## Architectures

```mermaid
flowchart LR
    S["Deterministic source records"]
    S --> J["System.Text.Json and optional HTTP compression"]
    J --> HJ["HTTP JSON"] --> N["Blazor WASM entities"] --> L["LINQ and aggregate pass"]
    S --> P["DuckDB typed scan and COPY"]
    S -. "Comparison only" .-> PJ["Serialize JSON then read_json and COPY"]
    PJ --> HP["HTTP binary Parquet"]
    P --> HP --> D["DuckDB WASM worker and SQL"]
    S --> A["Server aggregation and paginated rows"] --> HA["HTTP small JSON"]
    L --> O["Same dashboard snapshot"]
    D --> O
    HA --> O
```

The direct Parquet route feeds typed records to a DuckDB.NET table function, writing Parquet with one `COPY`. Both Parquet encoders stream the output from a disposable local file. The JSON-derived route also spools its JSON source because the native DuckDB reader consumes a file. Its benchmark uses trusted cent values and a known schema. The public JSON endpoint additionally validates records and preserves explicit high-precision decimal tokens.

The browser downloads one Parquet file and transfers its buffer to a dedicated worker. A persistent connection scans the registered file and returns chart aggregates and a page of rows. The JSON client uses streaming, source-generated System.Text.Json followed by a single-pass set of totals and an ordered page. The two analytical paths apply identical filters, decimal amounts, group keys, ordering and page boundaries. Each request regenerates the synthetic rows on the server, including the small-response reference.

## Method

- **Host** Apple M4 arm64, 10 cores, 16 GiB RAM, macOS 27.2.1. .NET SDK 10.0.404, ASP.NET Core runtime 10.0.15, DuckDB.NET 1.5.5 and Node 22.22.2. Browser runs used headless Chrome 158.0.8127.37 at 1440 × 1000. The client uses standard Release Blazor WASM without ahead-of-time compilation.
- **Workload** One dashboard load with totals, region, month, cost center, two grouping dimensions and a page of 25 transactions. Each browser sample follows the load with a Europe filter on the same dashboard.
- **Transport** Kestrel HTTP over loopback and a Chromium CDP profile of 45 ms added latency, 20 Mbit/s downstream and 5 Mbit/s upstream. The dataset is fetched in every timed load. Cold samples use fresh browser contexts. Warm browser repetitions reuse the initialized worker and HTTP asset cache.
- **Statistics** The browser and server runners retain individual measurements and report nearest-rank P50 and P95. A seven-sample P95 is the slowest observed sample. Small sample counts show the direction and magnitude on this host.
- **Server** A Node HTTP client drains raw compressed bytes, reuses connections, warms each route, and times seven requests at concurrency one and two. The rate is completed responses per wall second for that burst. Server-Timing reports generation, JSON write, HTTP compression, queue, Parquet COPY and server aggregation as applicable. Serialization in the `source=json` route includes spool writes. DuckDB's COPY measurement includes input scan, encoding, codec and output writes. It provides no isolated codec or parse timer.
- **Browser** Resource Timing supplies bytes, TTFB and download duration. TTFB spans request start to response start and includes server work. Streaming JSON parsing overlaps transfer. Its active deserialization includes creating records and strings. Blazor exposes no independent entity materialization timer. DuckDB initialization includes its script, worker, WASM and Parquet extension. SQL, registration and result mapping have separate clocks. Paint uses animation-frame boundaries and includes the UI update. A follow-up filter includes re-rendering.
- **Memory** `GC.GetTotalMemory` estimates the managed heap and includes garbage pending collection. Browser WASM capacity is an allocation boundary. Server process RSS is total resident memory with managed and native components. DuckDB server counters reflect currently tracked buffers. Browser-wide memory is measured only when Chromium supplies it. Scope-specific counters must never be summed into a total.

## Server results at 40,000 rows

Measured before browser work. Payload bytes are HTTP response bodies without headers. Rates and percentiles come from the [raw server run](benchmarks/results/server-40k.json).

| Path | Body bytes | P50/P95, ms | TTFB P50, ms | Main server stages, P50 ms | CPU ms/request, one at a time | Requests/s at 1 / 2 |
|---|---:|---:|---:|---|---:|---:|
| Identity JSON | 7,977,181 | 19.3 / 26.0 | 17.1 | Generate 5.2, serialize 11.5 | 36.1 | 48.8 / 79.1 |
| Gzip JSON | 2,814,625 | 33.0 / 34.4 | 32.4 | Generate 4.9, serialize 10.0, compress 17.3 | 47.9 | 30.1 / 48.6 |
| Brotli JSON | 2,411,902 | 37.6 / 41.2 | 37.1 | Generate 4.8, serialize 9.8, compress 22.1 | 54.0 | 26.2 / 43.4 |
| Direct ZSTD Parquet | 1,129,808 | 41.5 / 43.3 | 41.1 | Generate 5.3, COPY 35 | 56.3 | 24.1 / 34.5 |
| Direct Snappy Parquet | 1,536,373 | 37.1 / 38.4 | 36.6 | Generate 5.4, COPY 31 | 55.2 | 27.0 / 45.3 |
| JSON to ZSTD Parquet | 1,129,808 | 52.5 / 52.6 | 52.1 | Generate 4.6, serialize 18.3, COPY 27 | 85.7 | 19.2 / 30.3 |
| JSON to Snappy Parquet | 1,536,373 | 49.9 / 52.2 | 49.4 | Generate 4.9, serialize 19.2, COPY 23 | 79.4 | 20.0 / 30.1 |
| Server-side aggregate | 14,705 | 13.5 / 29.5 | 13.5 | Generate 4.9, query 8.0, serialize 0.05 | 51.7 | 62.6 / 119.7 |

ZSTD uses **53.2% fewer bytes than Brotli**, 59.9% fewer than gzip and 85.8% fewer than identity JSON. Snappy uses 36.3% fewer than Brotli. ZSTD's direct path saves **11.0 ms (21%)** against the JSON-derived path and uses about 29.4 fewer process CPU ms per request. The JSON-derived COPY stage alone is faster than the typed scan's COPY because the native parser avoids managed vector-writer callbacks. The typed scan wins on total response latency.

`GC.GetTotalAllocatedBytes` measured approximately **60.2 MB/request** for the direct path, **22.1 MB** for Brotli JSON and **12.9 MB** for the JSON-derived path. The direct table function still incurs allocations crossing the provider's row-to-vector writer. Allocation traffic is cumulative and can greatly exceed live data. Idle DuckDB tracked buffer snapshots were zero, and process RSS continued to change across the shared-server run. A separate in-flight diagnostic pass sampled counters approximately every 5 ms while one request loaded. ZSTD direct reached **21.2 MB** tracked by DuckDB and JSON-to-ZSTD reached **41.8 MB**. Whole-process RSS state carried over between routes. The observed direct-ZSTD RSS peak was 364 MB after starting that route at 286 MB. The observed JSON-to-ZSTD peak was 486 MB after starting at 471 MB. These are sampled process counters. They capture neither all native allocations nor an isolated per-request high-water mark. [In-flight server memory samples](benchmarks/results/server-memory-40k.json)

## Browser results

### Published Release, loopback, 40,000 rows

Three repetitions per engine and mode. This is the primary comparison. The published client has trimmed .NET assets and a compressed static bundle. The 2.40 MB common Blazor startup applies to all three paths. DuckDB transferred another 5.89 MB on a fresh visit. [Published loopback samples](benchmarks/results/browser-published-40k.json)

| Path | Warm first dashboard P50 / P95, ms | Cold navigation-to-interactive P50 / P95, ms | Warm rendered filter P50 / P95, ms | Warm local query P50, ms |
|---|---:|---:|---:|---:|
| Brotli JSON and LINQ | 2,575.5 / 2,596.7 | 2,865.6 / 2,876.9 | 49.74 / 49.84 | 85.56 |
| ZSTD Parquet and DuckDB | 100.0 / 111.4 | 787.5 / 787.7 | 49.83 / 51.07 | 10.13 |
| Server aggregation | 43.4 / 53.6 | 303.5 / 309.9 | 49.67 / 49.84 | — |

Parquet improved the published warm P50 by **96.1% (25.8×)** and the cold navigation P50 by **72.5% (3.64×)** over Brotli JSON. The warm SQL round trip was 8.4× faster than the first LINQ calculation. The Europe filter's local query fell from 25.54 to 10.83 ms, while the rendered filter stayed near 50 ms for both. The render cadence and interop consumed the remaining gain.

Warm ZSTD measured 42.83 ms TTFB, 0.69 ms Resource Timing download, 0.16 ms registration, 10.13 ms SQL and 4.36 ms interop. Brotli measured 37.56 ms TTFB, 1,273.75 ms Resource Timing download and 1,048.39 ms active deserialization. JSON stream delivery and parsing can overlap and stall each other. The reported download throughput is end-to-end browser goodput, which measured 15.15 Mbit/s for Brotli and 13.10 Gbit/s for ZSTD on loopback, with a very short interval for the latter. The raw HTTP harness measures transfer without the browser parser.

### Warm loopback, development-style Release build, 40,000 rows

Seven repetitions per mode and codec. This interval includes a fresh dataset request, analysis and a paint opportunity. The warm worker and the browser's Blazor runtime are already loaded. [Raw browser samples](benchmarks/results/browser-40k.json)

| Path | First dashboard P50 / P95, ms | Filter P50 / P95, ms | First local query P50, ms | HTTP body bytes |
|---|---:|---:|---:|---:|
| Identity JSON and LINQ | 4,937.6 / 4,964.4 | 132.9 / 148.3 | 330.5 | 7,977,181 |
| Gzip JSON and LINQ | 5,053.6 / 5,054.3 | 149.6 / 149.7 | 332.5 | 2,814,625 |
| Brotli JSON and LINQ | 5,087.7 / 5,178.5 | 133.0 / 148.8 | 333.5 | 2,411,902 |
| ZSTD Parquet and DuckDB | 104.8 / 121.4 | 66.4 / 66.5 | 9.4 | 1,129,808 |
| Snappy Parquet and DuckDB | 104.3 / 106.6 | 49.7 / 66.8 | 7.6 | 1,536,373 |
| Server aggregation | 55.6 / 64.8 | 49.7 / 50.8 | — | 14,705¹ |

¹ From raw HTTP, since the browser Resource Timing entry was unavailable in the initial server-reference run.

ZSTD improved the warm dashboard P50 **97.9% (48.2×)** against the faster compressed JSON variant on loopback, Gzip. Against Brotli it improved **97.9% (48.5×)**. The extra WASM deployment cost is amortized in this interval. Brotli JSON spent about 4,626 ms actively parsing and materializing entities and 334 ms in the first query. The Parquet path spent about 0.2 ms on registration, 9.4 ms in SQL and 16.9 ms in interop and mapping. Brotli's median Resource Timing download interval was 2,461 ms while streaming parsing created backpressure. The intervals overlap. The raw HTTP server test completed the same transfer in under a millisecond once headers arrived. It is the cleaner loopback transfer baseline.

ZSTD improved the rendered filter P50 by **50.1%** against Brotli, while local query latency fell from 119.3 to 10.5 ms. Rendering and interop account for a large share of the remaining interaction. Payload deltas above use encoded bodies. Resource Timing records about 300 additional bytes per response to account for headers.

### Cold loopback, development-style Release build

The browser opened a fresh context for each of seven samples, with the server already warm. Navigation-to-interactive includes the common Blazor startup and the extra DuckDB runtime when selected. This build's static gzip responses were effectively uncompressed. Chrome transferred 23.91 MB of common boot assets and 38.30 MB of additional DuckDB assets in fresh contexts. Browser cache state and optimization of the published static assets are important to this comparison. [Raw cold browser samples](benchmarks/results/browser-40k.json)

| Path | Navigation-to-interactive P50 / P95, ms | Post-boot dashboard P50 / P95, ms | DuckDB setup P50, ms |
|---|---:|---:|---:|
| Identity JSON | 5,381.6 / 5,416.6 | 5,090.1 / 5,126.2 | — |
| Gzip JSON | 5,418.7 / 5,501.2 | 5,133.7 / 5,204.3 | — |
| Brotli JSON | 5,382.3 / 5,519.2 | 5,097.2 / 5,233.6 | — |
| ZSTD Parquet | 885.6 / 888.3 | 600.5 / 602.5 | 383.3 |
| Snappy Parquet | 875.4 / 887.0 | 587.3 / 592.1 | 383.7 |
| Server aggregation | 384.2 / 391.9 | 95.7 / 100.9 | — |

### Browser memory

Dedicated warm 40k captures used three repetitions per engine and Chrome's eager memory probe. The estimates are P50 after loading and filtering. The page probe returned less than the separately measured .NET managed heap for JSON, so it cannot establish total browser memory on this configuration. [Memory samples](benchmarks/results/browser-memory.json), [browser memory API scope](https://developer.mozilla.org/en-US/docs/Web/API/Performance/measureUserAgentSpecificMemory)

| Scope | Brotli JSON | ZSTD Parquet | Server aggregation |
|---|---:|---:|---:|
| .NET managed heap estimate | 21.07 MB | 5.28 MB | 4.77 MB |
| DuckDB WASM linear capacity | — | 34.93 MB | — |
| Chromium page attribution estimate | 4.42 MB | 47.94 MB | 4.26 MB |

### Published Release over throttled networks

Chrome's 20 Mbit/s profile used 45 ms configured latency and 5 Mbit/s upstream. Three repetitions per engine and mode used fresh contexts for the cold runs. The additional 5.89 MB DuckDB download dominated the cold startup. [20 Mbit/s raw samples](benchmarks/results/browser-fast4g.json)

| Path | Warm first dashboard P50 / P95, ms | Cold navigation-to-interactive P50 / P95, ms | Warm rendered filter P50 / P95, ms |
|---|---:|---:|---:|
| Brotli JSON | 1,132.0 / 1,133.8 | 3,950.1 / 3,978.5 | 49.7 / 50.0 |
| ZSTD Parquet | 587.9 / 599.6 | 5,149.0 / 5,170.1 | 49.7 / 50.1 |
| Server aggregation | 101.1 / 106.0 | 1,542.7 / 1,552.0 | 99.1 / 99.7 |

The warm Parquet dashboard was **48.1% faster (1.93×)** than Brotli JSON. TTFB was about 45 ms for both. Dashboard data downloads took 455 ms for Parquet and 967 ms for Brotli, about 20 Mbit/s effective goodput for both. A cold navigation with Parquet was **30.4% slower**. DuckDB setup took about 3.05 seconds. The server reference rendered first and paid another network trip per filter. At the measured warm medians, it takes about ten filters for Parquet's per-filter savings over server aggregation to offset the difference in initial dashboard time.

At **5 Mbit/s down**, 1.5 Mbit/s up and 100 ms configured latency, cold navigation took **8.76 s for Brotli JSON and 17.18 s for ZSTD Parquet** at P50, a **96.1% regression**. Each path ran three times. [5 Mbit/s samples](benchmarks/results/browser-slow4g.json)

### Scaling on published Release

Warm time to dashboard, milliseconds. Each cell shows P50 / P95 unless labeled as a single sample.

| Records | Brotli JSON + LINQ | ZSTD Parquet + DuckDB | Server aggregation |
|---:|---:|---:|---:|
| 10,000 | 675.4 / 683.1 | 56.8 / 61.8 | 42.8 / 53.2 |
| 40,000 | 2,575.5 / 2,596.7 | 100.0 / 111.4 | 43.4 / 53.6 |
| 100,000 | 6,415.4 / 6,440.1 | 151.4 / 179.9 | 59.5 / 69.6 |
| 250,000 | 16,040.5 / 16,051.1 | 307.2 / 367.7 | 94.9 / 102.1 |
| 500,000 | 32,100.5 (one sample) | 642.3 / 673.0 | 166.9 / 168.4 |
| 1,000,000 | 64,250.6 (one sample) | 1,167.0 / 1,194.2 | 284.8 / 315.3 |

[10k](benchmarks/results/browser-10k.json) · [100k and 250k](benchmarks/results/browser-scaling.json) · [500k and 1M JSON](benchmarks/results/browser-large-json.json) · [500k and 1M Parquet and server](benchmarks/results/browser-large-parquet-server.json)

On loopback the warm crossover lies at or below the smallest tested size, 10,000 rows. At 10,000 rows cold navigation improved from 970.2 to 754.1 ms, or 22.3%, below the initial adoption threshold. At 40,000 rows it cleared the threshold on loopback. The cold network crossover remains unmeasured above 40,000 rows.

On the published build, the separate memory pass reported **32.90 MB of .NET managed heap for Brotli JSON versus 5.28 MB for ZSTD Parquet**, with **34.93 MB of DuckDB linear capacity**. Chromium attributed 5.21 and 48.44 MB to the two pages respectively. The estimator again fell below the .NET heap estimate on JSON, so overall browser memory savings remain unverified. [Published memory samples](benchmarks/results/browser-memory-published.json)

## Deployment and reproducibility

The original CSV route and IIS configuration remain. The financial benchmark is opt-in and listens on loopback during measurement. Build-time Node prepares DuckDB WASM 1.32.0 (DuckDB 1.4.3) and its matching signed Parquet extension. The host serves those dependencies from the same origin. A fresh browser downloads and initializes DuckDB in addition to the Blazor runtime. The four generated DuckDB dependency files occupy 38.29 MB before compression. The published WASM core serves 5.19 MB over HTTP with Brotli. Use the published output for cold tests since build output on this SDK used gzip framing with nearly the full input size. The single-threaded DuckDB build runs off the UI thread without deploying pthread support.

```bash
npm ci --prefix benchmarks
npm run assets --prefix benchmarks
dotnet publish src/CsvToParquet.Api -c Release -p:IncludeBenchmarkClient=true -o publish
dotnet publish/CsvToParquet.Api.dll --contentRoot "$PWD/publish" \
  --urls http://127.0.0.1:5100 --Benchmark:Enabled=true
```

```bash
node benchmarks/run-server.mjs
MEMORY_ONLY=1 OUTPUT=benchmarks/results/server-memory-40k.json node benchmarks/run-server.mjs
npm exec --prefix benchmarks -- playwright install chromium
npm test --prefix benchmarks
python -m pip install pyarrow
python benchmarks/verify-parquet.py
```

For production, determine record scope on the server before returning a snapshot or file. The benchmark uses fixed synthetic data. Browser filters are for analysis only. Different data distributions, active request concurrency, hardware, package delivery and server caching can change the crossover. Test in IIS and on representative managed desktops or mobile devices before rollout.

## Correctness

The existing Release test baseline passed 40 of 41 tests. The pre-existing queue-timeout assertion depended on compression duration and missed the configured timeout on this machine. The regression test now occupies the same conversion slot with a controlled barrier and checks the CSV endpoint's actual 503 and Retry-After. The final Release build completed with zero warnings and all 66 .NET tests passed. All three Playwright tests passed against the published app. A Windows x64 API-only publish succeeded; the IIS runtime was not exercised on macOS. New tests cover generator parity, sorting and grouping, decimals, timestamps, JSON input, independent requests, cancellation, cleanup and server dataset access. Apache PyArrow independently read both benchmark streams with both codecs and compared all 40,000 records, then read an uploaded NDJSON file containing a nested struct, null and 38-digit-decimal schema.

## Adoption decision

1. **Is it faster?** Yes for warm dashboard loads, including at 20 Mbit/s. Cold Parquet navigation slowed by 30.4% at 20 Mbit/s and 96.1% at 5 Mbit/s because first-time users had to download and initialize DuckDB.
2. **How much at 40k?** On published Release, warm loopback P50 fell from 2.58 s to 100 ms and encoded data shrank from 2.41 MB to 1.13 MB. The 20 Mbit/s warm improvement was 48.1%. Both exceed the 25–30% threshold.
3. **Where is the crossover?** Warm loopback gains were already present at 10k, the smallest size tested. Cold loopback reached the adoption threshold somewhere between 10k and 40k. Cold throttled crossover needs larger-size testing.
4. **Does browser memory decrease?** The managed heap estimate decreased materially. DuckDB added WASM capacity, and the independent page estimate did not consistently cover both engines. Total browser memory savings are unverified.
5. **Do filters get faster?** The warm 40k local filter query was 2.36× faster on loopback. Both paths rendered that interaction in about 50 ms. The measured gain was in compute headroom. The server reference paid a network trip per filter.
6. **Is the added complexity justified?** Use server-side aggregation and a paginated response as the default for this dashboard. It had the fastest first render in every primary profile where it was measured. Offer Parquet for workflows with sustained local exploration or offline use, and load it after the first dashboard where appropriate. Keep source-generated compressed JSON for conventional endpoints. Validate the decision with target desktops and an AOT JSON baseline before broad adoption.
7. **What about Arrow IPC?** Server aggregation was the best measured first-view option. Arrow IPC is a candidate when the source already produces Arrow batches and the client can consume them directly. Encoding and transfer sizes, startup and query integration need their own benchmark. [Apache Arrow columnar format](https://arrow.apache.org/docs/format/Columnar.html)
8. **Does Rust make sense now?** Yes for the representative file-upload workload. In a follow-up on the same 40k records, the tuned Rust writer reduced HTTP upload-through-download P50 by 53.9% for JSON, 36.5% for CSV and 25.2% for Base64 CSV against the corresponding DuckDB.NET endpoints. Its ZSTD file was 22.0% smaller. DuckDB had lower CSV and Base64 CSV medians from 250k rows onward in the measured sweep. For the dashboard's direct typed source, the measured DuckDB COPY was 35 ms. That path, browser startup and rendering were outside the Rust upload comparison. [Rust comparison chart and samples](benchmarks/rust-comparison/README.md)

The HTTP workload used a dedicated runner so response transfer, client consumption and process counters could be observed together. IIS hosting, AOT Blazor and Arrow IPC were outside the measured browser matrix. To reproduce the published 40k profiles against the server above, run:

```bash
BENCH_SIZES=40000 BENCH_SCENARIOS=br,zstd,server BENCH_NETWORKS=loopback,fast4g \
  BENCH_MODES=warm,cold BENCH_REPETITIONS=3 npm run browser --prefix benchmarks
BENCH_SIZES=40000 BENCH_SCENARIOS=br,zstd BENCH_NETWORKS=slow4g \
  BENCH_MODES=cold BENCH_REPETITIONS=3 npm run browser --prefix benchmarks
```
