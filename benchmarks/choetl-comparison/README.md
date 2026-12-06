# ChoETL.Parquet compared with our converters

Which is faster at turning a 100–500 MB CSV or JSON upload into a ZSTD Parquet file: [ChoETL.Parquet](https://www.nuget.org/packages/ChoETL.Parquet) or this repository's converters? By how much? And do the files hold the same values?

## Answer

**Our converters are about 200 times faster than ChoETL on CSV, and 100–160 times faster on JSON.** That compares our engines on all four cores with ChoETL's fastest configuration that keeps every value, a hand-written class:

| Input | Ours, Rust engine | Ours, C engine | ChoETL, typed class | Ours is faster by |
|---|---:|---:|---:|---:|
| 100 MB CSV | 0.29 s | 0.26 s | 56.0 s | **196–219×** |
| 250 MB CSV | 0.56 s | 0.67 s | 127.1 s | **191–227×** |
| 500 MB CSV | 1.25 s | 1.26 s | 242.8 s | **193–195×** |
| 210 MB JSON | 0.56 s | 0.37 s | 60.0 s (defaults) | **107–160×** |

- **On one thread** our engines are still **49–65× faster** on CSV and **34–48×** on JSON. ChoETL used about 1.6 cores.
- **ChoETL's defaults are slower still.** Without a class, ChoETL took 64 s, 163 s and 310 s for the three CSV sizes, so ours is 245–290× faster.
- **End to end through our API** is faster than ChoETL's conversion step alone. Upload, conversion and download of the 500 MB CSV over loopback take 1.5 s, against 243 s for ChoETL to convert a file already on disk.
- **Accuracy.** Our Rust and C engines write every value exactly, in the narrowest exact type: `DATE`, microsecond `TIMESTAMP`, `DECIMAL(18,2)` and `DECIMAL(18,6)`. ChoETL keeps every value only with the typed class. Even then its `DECIMAL(38,18)` amounts make DuckDB overflow on `amount * fx_rate`. Its type detection drops the leading zero from 10% of ZIP codes.
- **Output size.** ChoETL's typed output is 27–29% larger.
- **Memory.** ChoETL without a row group size keeps the whole file in memory: 11.4 GB at 500 MB.

## What was compared

| Converter | How it is called | Types in the Parquet |
|---|---|---|
| **Ours: Rust engine** (`/api/convert/csv-to-zstd-parquet`) | `fp_convert_v3` from the bundled `csv_to_parquet_native`, the C ABI the API uses, on the memory-mapped file | inferred from the whole file |
| **Ours: C engine** (`/api/convert/c/...`) | `cp_convert_csv` and `cp_convert_json` from the bundled `csv_to_parquet_c` | the same as the Rust engine |
| **Ours: DuckDB route** (`/api/convert/duckdb/...`) | the API's `ParquetConverter`, unchanged | DuckDB's `read_csv` sniffing |
| **ChoETL, defaults** | `ChoCSVReader` → `ChoParquetWriter`, ZSTD | every column `VARCHAR` |
| **ChoETL, type detection** | the same, with `WithMaxScanRows(10000)` | guessed from the first 10,000 rows |
| **ChoETL, typed class** | `ChoCSVReader<Transaction>` → `ChoParquetWriter<Transaction>`, ZSTD, 122,880-row row groups, `decimal` mapped to `ChoCurrency` | from a hand-written class with one property per column |
| **ChoETL, JSON** | `ChoJSONReader` → `ChoParquetWriter`, ZSTD | as Newtonsoft.Json reads the values |

ChoETL.Parquet 1.0.1.36 is the current release. It writes through Parquet.Net 4.16.4 and compresses ZSTD through IronCompress at its default level. Our engines use ZSTD level 3.

The typed class is the configuration to compare against: it is ChoETL's fastest setup that keeps every value. It needs a C# class written for the file's columns ahead of time, which an endpoint that accepts arbitrary uploads can't have. Two of its settings aren't defaults, and both were needed for a usable file:

- Without the `decimal` → `ChoCurrency` mapping, ChoETL writes `decimal` properties as strings.
- Without a row group size, ChoETL keeps every row in memory and writes one row group at the end.

## How it was measured

- **Data:** `generate.py` writes the seeded financial CSV the repository's other benchmarks use.
  - 12 columns: an id, dates, microsecond timestamps, accounts, regions, currencies, 2- and 6-place amounts, free text with a quoted comma and quotes in 5% of rows, ZIP codes with leading zeros, and booleans.
  - Inputs: 100, 250 and 500 MB of CSV (785,241, 1,954,170 and 3,899,745 rows), and the 100 MB file's rows as a 210 MB JSON array.
- **Runs:**
  - Each converter and input ran in a fresh process. A 1 MB warm-up came first, then 5 timed runs for our engines and 1–2 for ChoETL, whose runs take minutes.
  - The tables give the best and median wall time, the CPU time, the peak resident memory and the output size.
  - A run whose managed heap passes 12 GiB fails with `OutOfMemoryException` (`DOTNET_GCHeapHardLimit`) rather than exhausting the machine. No run reached it.
- **Threads:** our engines default to one worker per core. The "1" rows pin them to one thread. ChoETL has no thread setting.
- **Accuracy:** `verify.py` joins each Parquet file to its source CSV in DuckDB, row by row. It compares every value in a canonical text form, with decimals and doubles compared at 10 places, and reports each column's type and any value that differs.
- **Machine:**
  - 4 vCPU Intel Xeon at 2.1 GHz, 15 GB RAM
  - Linux 6.18, .NET 10.0.15
  - inputs in the page cache

## Results

`Faster than ChoETL` divides ChoETL's typed-class time (defaults for JSON) by each row's best time. `results.jsonl` holds every sample.

### 100 MB CSV (785,241 rows)

| Converter | Threads | Best | Median | CPU time | Peak memory | Output | Faster than ChoETL |
|---|---:|---:|---:|---:|---:|---:|---:|
| Ours: Rust engine | all | 0.29 s | 0.30 s | 1.07 s | 217 MB | 25.1 MB | 196x |
| Ours: C engine | all | 0.26 s | 0.33 s | 0.97 s | 251 MB | 25.1 MB | 219x |
| Ours: DuckDB route | all | 1.86 s | 2.01 s | 2.95 s | 585 MB | 26.9 MB | 30x |
| Ours: Rust engine | 1 | 0.87 s | 0.92 s | 0.88 s | 168 MB | 25.1 MB | 65x |
| Ours: C engine | 1 | 0.95 s | 1.17 s | 0.97 s | 188 MB | 25.1 MB | 59x |
| ChoETL, typed class | - | 55.96 s | 56.27 s | 91.38 s | 838 MB | 32.3 MB | baseline |
| ChoETL, defaults | - | 63.98 s | 74.01 s | 126.73 s | 2,734 MB | 26.9 MB | 0.9x |
| ChoETL, type detection | - | 68.03 s | 68.03 s | 133.22 s | 2,355 MB | 24.3 MB | 0.8x |

### 250 MB CSV (1,954,170 rows)

| Converter | Threads | Best | Median | CPU time | Peak memory | Output | Faster than ChoETL |
|---|---:|---:|---:|---:|---:|---:|---:|
| Ours: Rust engine | all | 0.56 s | 0.62 s | 2.16 s | 374 MB | 62.9 MB | 227x |
| Ours: C engine | all | 0.67 s | 0.72 s | 2.59 s | 396 MB | 62.5 MB | 191x |
| Ours: DuckDB route | all | 3.87 s | 3.96 s | 6.35 s | 924 MB | 66.8 MB | 33x |
| Ours: Rust engine | 1 | 2.07 s | 2.25 s | 2.11 s | 316 MB | 62.9 MB | 61x |
| Ours: C engine | 1 | 2.59 s | 2.60 s | 2.65 s | 333 MB | 62.5 MB | 49x |
| ChoETL, typed class | - | 127.08 s | 132.15 s | 209.02 s | 840 MB | 80.4 MB | baseline |
| ChoETL, defaults | - | 162.64 s | 162.64 s | 323.07 s | 5,904 MB | 66.7 MB | 0.8x |

### 500 MB CSV (3,899,745 rows)

| Converter | Threads | Best | Median | CPU time | Peak memory | Output | Faster than ChoETL |
|---|---:|---:|---:|---:|---:|---:|---:|
| Ours: Rust engine | all | 1.25 s | 1.46 s | 4.66 s | 634 MB | 125.9 MB | 195x |
| Ours: C engine | all | 1.26 s | 1.45 s | 4.84 s | 709 MB | 124.7 MB | 193x |
| Ours: DuckDB route | all | 7.50 s | 7.55 s | 11.90 s | 1,453 MB | 133.3 MB | 32x |
| Ours: Rust engine | 1 | 4.26 s | 4.26 s | 4.31 s | 557 MB | 125.9 MB | 57x |
| Ours: C engine | 1 | 4.64 s | 5.13 s | 4.72 s | 571 MB | 124.7 MB | 52x |
| ChoETL, typed class | - | 242.82 s | 247.81 s | 394.17 s | 886 MB | 160.4 MB | baseline |
| ChoETL, defaults | - | 309.72 s | 309.72 s | 615.38 s | 11,423 MB | 139.5 MB | 0.8x |

### 210 MB JSON (the 100 MB CSV's 785,241 rows)

| Converter | Threads | Best | Median | CPU time | Peak memory | Output | Faster than ChoETL |
|---|---:|---:|---:|---:|---:|---:|---:|
| Ours: Rust engine | all | 0.56 s | 0.67 s | 1.68 s | 354 MB | 28.7 MB | 107x |
| Ours: Rust engine | 1 | 1.75 s | 1.77 s | 1.78 s | 265 MB | 28.7 MB | 34x |
| Ours: C engine | all | 0.37 s | 0.39 s | 1.41 s | 312 MB | 25.2 MB | 160x |
| Ours: C engine | 1 | 1.26 s | 1.41 s | 1.27 s | 258 MB | 25.2 MB | 48x |
| ChoETL, defaults | - | 60.03 s | 60.23 s | 121.45 s | 2,498 MB | 25.8 MB | baseline |

ChoETL's JSON run has no typed-class variant. Its defaults already keep every value to 10 places, with dates as text and amounts as doubles; see the accuracy section.

### End to end through the API

`http.sh` starts the API in Release on loopback, with the schema cache off, so every upload has its types inferred from scratch. It times `curl` uploading the file and downloading the Parquet, best of three.

| Input | Rust route | C route | ChoETL, typed class, conversion alone |
|---|---:|---:|---:|
| 100 MB CSV | 0.42 s | 0.43 s | 56.0 s |
| 250 MB CSV | 0.80 s | 0.93 s | 127.1 s |
| 500 MB CSV | 1.52 s | 1.80 s | 242.8 s |
| 210 MB JSON | 0.68 s | 0.58 s | 60.0 s (defaults) |

## Accuracy

Every output has the source's row count. `verify.py` compared every value. The results are the same at every size and thread count.

| Converter | Values | Column types | Row groups (500 MB) |
|---|---|---|---:|
| Ours: Rust and C engines, CSV and JSON | all exact | `BIGINT`, `DATE`, `TIMESTAMP` (µs), `DECIMAL(18,2)`, `DECIMAL(18,6)`, `BOOLEAN`, ZIP codes as text | 33 |
| Ours: DuckDB route | match to 10 places | amounts `DOUBLE` | 32 |
| ChoETL, typed class | all exact | `txn_date` a midnight `TIMESTAMP` (`INT96`), amounts `DECIMAL(38,18)`, `quantity` `INT32` | 32 |
| ChoETL, defaults | all exact, as text | every column `VARCHAR` | 1 |
| ChoETL, type detection | **78,886 ZIP codes wrong** (`01504` → `1504`) | ZIP codes `BIGINT`, amounts `DOUBLE` | 1 |
| ChoETL, JSON | match to 10 places | dates and timestamps `VARCHAR`, amounts `DOUBLE` | 1 |

What the types do to queries in DuckDB-WASM, on the 500 MB file:

| Output | `SUM(amount)` | `SUM(amount * fx_rate)` |
|---|---:|---:|
| Ours: Rust and C engines | 87760945128.65 | 6601692916432.88534012 |
| ChoETL, typed class | 87760945128.650000000000000000 | **fails: `Overflow in multiplication of DECIMAL(38)`** |
| Ours: DuckDB route (`DOUBLE`) | 87760945128.64719 | 6601692916432.867 |

- **The `DOUBLE` amounts** hold each value closely enough to round back, but totals drift. Here the total is 0.28 cents off and the converted total 1.8 cents off.
- **ChoETL's `DECIMAL(38,18)`** has no room left for a product. DuckDB rejects `amount * fx_rate` until the query casts each column to a smaller decimal.
- **Row groups:** our engines write 122,880-row row groups. A single row group, as in ChoETL's untyped outputs, stops DuckDB from skipping row groups by their statistics or reading them in parallel.

## Caveats

- **Measured on Linux, where ChoETL's compression is native.** IronCompress calls native zstd only on Linux x64 and arm64. On Windows, and so under IIS, it falls back to the managed ZstdSharp port, which is slower. These numbers flatter ChoETL for the production host.
- **Peak memory for our engines includes the mapped input file.** The engines read a memory-mapped copy of the upload, and those pages count toward resident memory. The API maps its spooled upload the same way (`UploadSpool`).
- **ChoETL pulls in vulnerable packages.** ChoETL.Parquet depends on Snappier 1.1.1 and System.Security.Cryptography.Pkcs 9.0.11, which have published advisories. The harness pins Snappier 1.3.3 and Pkcs 10.0.15 so it restores cleanly.
- **ChoETL writes timestamps as `INT96`,** a deprecated Parquet type, and has no `DATE` type. DuckDB reads both, but other readers may warn or need a flag.

## Reproduce

From this folder, on Linux with the .NET 10 SDK and Python 3 with `duckdb`:

```bash
python3 generate.py 1 data/fin-1.csv data/fin-1.json
```

```bash
python3 generate.py 100 data/fin-100.csv data/fin-100.json
```

```bash
python3 generate.py 250 data/fin-250.csv
```

```bash
python3 generate.py 500 data/fin-500.csv
```

```bash
./run.sh data out results.jsonl
```

```bash
python3 summarize.py results.jsonl
```

```bash
python3 verify.py data/fin-500.csv out/*fin-500.parquet
```

```bash
python3 verify.py data/fin-100.csv out/*fin-100.parquet
```

```bash
./http.sh data
```

The full run takes about 35 minutes, almost all of it in ChoETL.
