# CsvToParquet

Converts CSV and JSON to ZSTD-compressed Parquet with native C and Rust engines, about **200 times faster than
ChoETL.Parquet**, without rounding a single value. The files are ready for DuckDB, including DuckDB-WASM in the browser.

```bash
dotnet add package CsvToParquet
```

## Usage

```csharp
using CsvToParquet;

// file to file
var result = CsvToParquetConverter.ConvertCsv("transactions.csv", "transactions.parquet");
Console.WriteLine($"{result.Rows} rows in {result.RowGroups} row groups");
foreach (var column in result.Columns!)
    Console.WriteLine($"{column.Name}: {column.Type}"); // amount: DECIMAL(18,2), posted_at: TIMESTAMP, zip: VARCHAR ...

// JSON, on a thread-pool thread
await CsvToParquetConverter.ConvertJsonAsync("orders.json", "orders.parquet");

// stream to stream: converts while the input is still arriving, and writes the output asynchronously
await CsvToParquetConverter.ConvertCsvAsync(request.Body, response.Body, cancellationToken: ct);
```

Options:

```csharp
var options = new ParquetConversionOptions
{
    Engine = ParquetEngine.Rust,   // or ParquetEngine.C (the default); both write the same types and values
    CompressionLevel = 9,          // ZSTD 1-22, default 3
    Delimiter = ';',               // CSV only, default ','
    Schema =                       // optional: exact column types instead of inference
    [
        new("id", "BIGINT"),
        new("amount", "DECIMAL(18,2)"),
    ],
};
CsvToParquetConverter.ConvertCsv("in.csv", "out.parquet", options);
```

A file that cannot be converted throws `NativeConversionException` with a message naming the line or record and
the column, and `StatusCode` 422 (`InvalidInput`), or 400 (`InvalidOptions`) for unusable options. Cancellation
throws `OperationCanceledException`.

## What it writes

Every column's type is inferred from all of its values, not a sample:

| Values | Parquet column (DuckDB type) |
|---|---|
| Integers within 64 bits, such as `12` or `-7` | `BIGINT` |
| Plain decimals such as `40713.00`, or integers beyond 64 bits | `DECIMAL(18,s)`, or `DECIMAL(38,s)` past 18 digits; `s` is the most decimal places seen, so every value is exact |
| Scientific notation such as `1.5e-3` | `DOUBLE` |
| `2025-01-31` | `DATE` |
| `2025-01-31 10:00:00.123456` | `TIMESTAMP` (microseconds), or `TIMESTAMP_NS` for nanoseconds |
| `2025-01-31T10:00:00+05:30` | `TIMESTAMPTZ`, stored as the UTC instant |
| `true`, `false` | `BOOLEAN` |
| `01504`, and anything else | `VARCHAR`; leading zeros are kept |
| JSON objects and arrays | `STRUCT(...)` and lists, nested to any depth |

- CSV is UTF-8 with a header row, with RFC 4180 quoting.
- JSON is an array of objects, or one object per line.
- An unquoted empty CSV field is null; a quoted empty field (`""`) is an empty string. JSON `null` and missing keys are null.
- Row groups hold 122,880 rows, DuckDB's own size, so DuckDB can skip row groups and read them in parallel.

## Speed

Measured against [ChoETL.Parquet](https://www.nuget.org/packages/ChoETL.Parquet) 1.0.1.36, using ChoETL's fastest
setup that keeps every value: a hand-written class. Both run on 4 cores on Linux.

| Input | CsvToParquet | ChoETL.Parquet | Faster by |
|---|---:|---:|---:|
| 100 MB CSV | 0.26 s | 56 s | 219× |
| 500 MB CSV | 1.25 s | 243 s | 195× |
| 210 MB JSON | 0.37 s | 60 s | 160× |

The libraries parse, encode and compress on one process-wide pool of worker threads, one per logical processor by
default (set `CsvToParquetConverter.WorkerThreads` before the first conversion to change it). See the
[full benchmark](https://github.com/MaxRecursion/CSVToParquet/tree/main/benchmarks/choetl-comparison) for the method
and the accuracy checks.

## Platforms

.NET 8 or later, on:

| OS | Architectures |
|---|---|
| Windows | x64, ARM64 |
| Linux (glibc 2.28 or later) | x64, ARM64 |
| macOS 12 or later | ARM64 |

The native libraries come in the package under `runtimes/<rid>/native` and are copied into your app automatically.
Alpine (musl) and Intel Macs aren't included yet.

## License

MIT. The native libraries include zstd, Apache Arrow and other third-party code under permissive licenses. Their
notices are in `THIRD-PARTY-NOTICES.zip` in the package.

Source, issues and the ASP.NET Core API this package was taken from:
[github.com/MaxRecursion/CSVToParquet](https://github.com/MaxRecursion/CSVToParquet).
