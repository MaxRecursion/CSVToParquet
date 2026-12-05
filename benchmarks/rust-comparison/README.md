# ZSTD Parquet upload conversion benchmarks

## Current Rust, C and DuckDB comparison

The fidelity revision was measured over loopback HTTP on an Apple M4 with 10 logical cores, 16 GiB RAM, macOS 27.2.1 and .NET SDK 10.0.404. Each engine and format ran 24 warm requests at each size, one at a time, at ZSTD level 3 with the same declared schema. Timing covers upload through the last response byte. PyArrow 21.0.0 independently verified the first output of all 27 cases for values, row count, logical types and codec before timing.

![Warm upload conversion latency for Rust, C and DuckDB at 10,000, 40,000 and 100,000 rows](fidelity-response-time.png)

| Input at 40,000 rows | Rust P50 / P95 | C P50 / P95 | DuckDB P50 / P95 |
|---|---:|---:|---:|
| Raw JSON | 13.1 / 14.5 ms | 10.9 / 29.2 ms | 106.7 / 123.7 ms |
| Raw CSV | 7.1 / 14.3 ms | 6.7 / 14.1 ms | 29.3 / 34.3 ms |
| Base64 CSV | 8.3 / 14.6 ms | 7.8 / 22.7 ms | 30.6 / 36.0 ms |

C had the lowest median for all three inputs at 40,000 rows. Rust had lower P95 for JSON and Base64 CSV and nearly matched C for raw CSV. At 100,000 rows Rust led the CSV medians and C led the JSON median. This run used the warm host and a known schema. It did not measure IIS, parallel request throughput, cold browser startup, or the cost of schema-free inference. The earlier comparison below uses a different revision.

[Raw samples](fidelity-results.json)

To reproduce after starting the opt-in host described below, run from the repository root with PyArrow and Matplotlib installed.

```sh
python benchmarks/rust-comparison/compare.py --engines rust c duckdb --sizes 10000 40000 100000 --repetitions 24 --output /tmp/conversion-samples.json
python benchmarks/rust-comparison/plot.py /tmp/conversion-samples.json --output /tmp/conversion-response-time.png
```

## Earlier Rust and DuckDB.NET comparison

> These measurements used the earlier single-threaded Rust converter (library 0.1). The [repository README](../../README.md#performance) describes the subsequent streaming implementation.

For the 40,000-row financial workload, the Rust endpoint returned ZSTD Parquet in **50.2 ms from JSON**, **18.9 ms from CSV**, and **23.7 ms from Base64 CSV** at P50. DuckDB.NET took 108.9, 29.9 and 31.7 ms respectively. Rust also produced a **22.0% smaller file**. These measurements cover the HTTP upload, conversion and complete download on loopback.

![Warm median and 95th-percentile upload-to-download latency for Rust and DuckDB.NET](response-time.png)

## Representative workload

Each request carries the same 14-column financial dataset and an explicit schema. Decimal MB below uses one million bytes. Speedup is the DuckDB median divided by the Rust median.

| Input | Upload bytes | Rust P50 / P95 (ms) | DuckDB P50 / P95 (ms) | Median reduction | Speedup |
|---|---:|---:|---:|---:|---:|
| JSON array | 7,977,181 | 50.2 / 53.2 | 108.9 / 114.4 | 53.9% | 2.17× |
| CSV | 4,531,601 | 18.9 / 22.0 | 29.9 / 34.2 | 36.5% | 1.58× |
| Base64 CSV | 6,042,136 | 23.7 / 27.5 | 31.7 / 34.7 | 25.2% | 1.34× |

With ZSTD level 3, all three Rust inputs produced 881,312 bytes and all three DuckDB inputs produced 1,129,808 bytes. Rust reduced the JSON download size by 89.0% relative to returning the input as uncompressed JSON. Raw CSV was the fastest input for both engines. Base64 added 1,510,535 upload bytes and 4.8 ms to the Rust median over raw CSV.

### Where the time went

| Engine and input | Receive and prepare input P50 (ms) | In-slot conversion P50 (ms) |
|---|---:|---:|
| Rust, JSON | 3.5 | 45 |
| DuckDB, JSON | 77.7 | 30 |
| Rust, CSV | 1.9 | 16 |
| DuckDB, CSV | 1.8 | 27 |
| Rust, Base64 CSV | 2.6 | 20 |
| DuckDB, Base64 CSV | 3.5 | 27 |

Both engines spool the input and write the completed output to local disk. They share the same ASP.NET Core process, queue and file-response code. Rust memory-maps the closed input, validates JSON or CSV, optionally decodes Base64, parses 8,192-row Arrow batches and writes ZSTD Parquet. DuckDB parses and writes through one `COPY` over a file reader. With a full matching CSV header the DuckDB endpoint supplies the column layout directly and skips type sniffing. Both preserve row order here.

The DuckDB upload stage for explicit JSON decimals includes .NET validation and exact decimal-token preparation. Rust performs validation and decimal parsing in its measured native stage. DuckDB decodes Base64 during upload. Rust decodes it during the native call. The full HTTP times answer the engine comparison. Isolating either server stage changes the scope. Median queue wait was zero for all six cases. The integer-millisecond conversion timers include output writes and the native worker handoff. The external stopwatch also includes the file download. Individual stage medians need not sum to the HTTP median.

### Writer selection

An exploratory native benchmark timed one conversion from a 40,000-row input file to a closed Parquet file, with warm local storage and ZSTD level 3. The default 1 MiB dictionary budget made high-cardinality columns expensive. A 16 KiB dictionary budget makes the writer fall back sooner on those columns while retaining dictionary compression on the repeating financial dimensions.

| Apache Parquet Rust writer configuration | JSON P50 (ms) | CSV P50 (ms) | Base64 CSV P50 (ms) | File bytes |
|---|---:|---:|---:|---:|
| Default V1, default dictionary limit | 51.5 | 22.2 | 25.8 | 1,575,001 |
| V1, 16 KiB dictionary limit | 47.9 | 18.9 | 22.9 | 1,137,477 |
| V2, 16 KiB dictionary limit | 44.2 | 15.6 | 19.4 | 881,312 |

The shipped writer uses V2 pages, the 16 KiB dictionary limit, and a 122,880-row group target. It uses the Apache Arrow and Parquet Rust crates with their ZSTD support. The Apache writer met the latency target on the representative input without a bespoke Parquet encoder. The tuning trial preceded the final input-validation changes. The chart uses the final HTTP implementation. [Native tuning samples](writer-tuning.json)

A separate 24-repetition run at ZSTD level 1 produced Rust medians of **50.9, 18.1 and 23.3 ms** for JSON, CSV and Base64 respectively. Its output was 882,000 bytes. DuckDB measured **106.6, 26.6 and 28.2 ms** and produced 1,124,411 bytes. Level 1 had the fastest observed CSV medians. The small differences between levels came from separate runs. Level 3 remains the default. [Level 1 samples](level-1-40k.json)

## Crossover and adoption

Rust crossed the 25% median improvement threshold on all three representative uploads. JSON and raw CSV also crossed 30%. Base64 CSV was just above 25% at level 3 and below it at level 1.

| Rows | JSON P50, Rust / DuckDB (ms) | CSV P50, Rust / DuckDB (ms) | Base64 CSV P50, Rust / DuckDB (ms) |
|---:|---:|---:|---:|
| 10,000 | 13.6 / 54.0 | 5.6 / 8.3 | 6.9 / 8.7 |
| 40,000 | 50.2 / 108.9 | 18.9 / 29.9 | 23.7 / 31.7 |
| 100,000 | 126.5 / 270.9 | 45.5 / 62.6 | 58.4 / 65.0 |
| 250,000 | 313.5 / 662.5 | 114.0 / 88.5 | 146.6 / 95.8 |
| 500,000 | 666.9 / 1,281.0 | 234.7 / 134.7 | 294.1 / 150.8 |
| 1,000,000 | 1,295.5 / 2,524.0 | 463.6 / 227.7 | 600.6 / 246.4 |

Use the Rust endpoint for this 30k–40k upload workload when conversion response time matters. Prefer raw CSV when the upstream producer already has CSV. For JSON, Rust had the lower median at every tested size. For CSV and Base64 CSV, the observed crossover lies between 100,000 and 250,000 rows. At one million rows, DuckDB returned raw CSV conversions 2.04× faster and Base64 CSV conversions 2.44× faster. DuckDB can use multiple threads for a single scan and write. The Rust implementation processes batches sequentially within a single request. Concurrency and the production disk should be tested before selecting a routing cutoff.

The dashboard can already generate Parquet directly from structured data. Routing that workload through a serialized upload would introduce a different conversion cost. Keep this native route for workloads that actually receive JSON, CSV, or Base64 CSV.

## Measurements and scope

- Apple M4 arm64, 10 logical cores, 16 GiB RAM, macOS 27.2.1. .NET SDK 10.0.404, ASP.NET Core 10.0.15, DuckDB.NET.Data.Full 1.5.5, rustc 1.100.0, Apache Arrow/Parquet Rust 60.2.0, PyArrow 21.0.0. Both engines used Release builds. The macOS native library is approximately 10 MB. Deployment requires a binary matching the host OS and process architecture.
- The client fetched the deterministic finance dataset from the existing synthetic endpoint, then prepared CSV and standard Base64 CSV before timing. The schema includes three exact decimal columns, a date, a microsecond timestamp, repeated and high-cardinality strings, and nulls. The input SHA-256 digests are in the raw samples.
- One persistent HTTP/1.1 connection, one request at a time. The client clock starts before sending request headers and the body and stops after reading the last Parquet byte. All cases at a given size have the same schema, codec level and input values. Nearest-rank P50/P95 use 24 warm requests per case at 10k, 40k and 100k. The larger-size sweep uses six, so its P95 is the largest observation. Each round rotates the case order. The 24-round runs also reverse direction periodically.
- Before the timed rounds at each size, PyArrow independently opened one file from each engine and input, checked every column chunk's codec, checked logical types, and compared every row in order against the source. The samples retain the separate first observation. The host had already started, so those observations do not measure process startup.
- The results characterize conversion of uploaded files with known schemas. Schema inference requires additional work. Disk, CPU architecture, server concurrency, network conditions and data cardinality can change the winner. These measurements do not establish Windows/IIS native performance, browser memory, or Blazor chart-render latency. The browser comparison covers the separate dashboard workload. [Dashboard performance report](../../PERFORMANCE_REPORT.md)

## Reproduce

Start the Release host with the [repository setup commands](../../README.md#rust-upload-converter) and pass both `--NativeComparison:Enabled=true` and `--Benchmark:Enabled=true` to the app for this comparison. The production upload endpoints need only the .NET application and its bundled native library. The following developer tools reproduce the benchmark and its chart. Run the commands below from the repository root.

```sh
cargo test --locked --release --manifest-path native/finance-parquet/Cargo.toml
dotnet test -c Release
python3 -m venv .venv
. .venv/bin/activate
python -m pip install pyarrow==21.0.0 matplotlib==3.9.4
python benchmarks/rust-comparison/test_http.py
python benchmarks/rust-comparison/compare.py --level 3
python benchmarks/rust-comparison/compare.py --level 1 --sizes 40000 \
  --output benchmarks/rust-comparison/level-1-40k.json
python benchmarks/rust-comparison/compare.py --level 3 --sizes 250000 500000 1000000 \
  --repetitions 6 --output benchmarks/rust-comparison/scale.json
python benchmarks/rust-comparison/plot.py
```

The Release solution built with zero warnings and all 66 .NET tests passed. All nine Rust unit tests and seven HTTP integration tests passed. The four Chromium tests also passed, including a round trip from a real Rust upload response through the dashboard's DuckDB WASM worker. Its full snapshot and filtered Europe snapshot matched the JSON/LINQ result on 40,000 rows.

For the browser suite, install the local browser assets, run the host with the benchmark client included (pass `-p:IncludeBenchmarkClient=true`), and keep both opt-in settings enabled.

```sh
npm ci --prefix benchmarks
npm run assets --prefix benchmarks
npm exec --prefix benchmarks -- playwright install chromium
NATIVE_UPLOAD_TESTS=1 npm test --prefix benchmarks
```

Use `--url` for another origin and `CONVERSION_URL` for the HTTP tests. Use `--output` to retain a new run separately. The chart reads `results.json` and, when present, `scale.json`. Each file holds the individual latency, TTFB, server timing and returned byte count. [Primary samples](results.json) · [Scaling samples](scale.json)

For the optional native-only tuning trial, use `--sizes 40000 --save-fixtures /tmp/finance-fixtures` with the HTTP runner. Build copies of the crate with each pair of writer settings in the table. For V1, remove the `set_writer_version` call. For the default dictionary limit, also remove `set_dictionary_page_size_limit`. Give the libraries distinct filenames. Run `python benchmarks/rust-comparison/tune.py /tmp/finance-fixtures variant1.dylib variant2.dylib variant3.dylib --output tuning.json` with their paths. The runner randomizes the trial order with a fixed seed and times 24 calls per case after one warm-up.
