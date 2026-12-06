using System.Globalization;
using ChoETL;
using CsvToParquet.Api;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Parquet;

namespace ChoEtlComparison;

/// <summary>Converts one input file to one ZSTD Parquet file.</summary>
internal interface IEngine
{
    /// <returns>Whatever the engine reports about the conversion, such as its row count.</returns>
    string Convert(string input, string output);
}

internal static class Engines
{
    /// <summary>Rows per row group of the native engines, used for the tuned ChoETL run too.</summary>
    public const int RowGroupRows = 122_880;

    public static readonly string[] Names =
    [
        "choetl-csv", "choetl-csv-scan", "choetl-csv-typed", "choetl-json",
        "rust-csv", "c-csv", "duckdb-csv", "rust-json", "c-json",
    ];

    public static IEngine Create(string name, int threads) => name switch
    {
        // What ChoETL's documentation shows for CSV to Parquet, plus ZSTD (ChoETL writes uncompressed by default).
        // Every column stays a string, and the whole file becomes one row group held in memory until the end.
        "choetl-csv" => new ChoCsvDynamic(maxScanRows: 0),
        // The same, with ChoETL's type detection over the first 10,000 rows.
        "choetl-csv-scan" => new ChoCsvDynamic(maxScanRows: 10_000),
        // ChoETL's fastest set-up: a hand-written typed class instead of dynamic records, and bounded row groups.
        "choetl-csv-typed" => new ChoCsvTyped(),
        "choetl-json" => new ChoJson(),
        "rust-csv" => new NativeEngine(NativeEngine.Library.Rust, json: false, threads),
        "c-csv" => new NativeEngine(NativeEngine.Library.C, json: false, threads),
        "rust-json" => new NativeEngine(NativeEngine.Library.Rust, json: true, threads),
        "c-json" => new NativeEngine(NativeEngine.Library.C, json: true, threads),
        // The API's DuckDB route (/api/convert), with its shipped defaults.
        "duckdb-csv" => new DuckDbCsv(threads),
        _ => throw new ArgumentException($"unknown engine {name}; expected one of {string.Join(", ", Names)}"),
    };

    private sealed class ChoCsvDynamic(int maxScanRows) : IEngine
    {
        public string Convert(string input, string output)
        {
            using var reader = new ChoCSVReader(input).WithFirstLineHeader();
            reader.Configuration.Culture = CultureInfo.InvariantCulture;
            if (maxScanRows > 0)
            {
                reader.WithMaxScanRows(maxScanRows);
            }

            using var writer = new ChoParquetWriter(output)
                .Configure(c => c.CompressionMethod = CompressionMethod.Zstd);
            writer.Write(reader);
            return "";
        }
    }

    private sealed class ChoCsvTyped : IEngine
    {
        public string Convert(string input, string output)
        {
            using var reader = new ChoCSVReader<Transaction>(input).WithFirstLineHeader();
            reader.Configuration.Culture = CultureInfo.InvariantCulture;
            using var writer = new ChoParquetWriter<Transaction>(output).Configure(c =>
            {
                c.CompressionMethod = CompressionMethod.Zstd;
                c.RowGroupSize = RowGroupRows;
                // ChoETL writes any non-primitive type as text, decimal included, unless it is mapped to its own
                // ChoCurrency type, which it writes as a Parquet DECIMAL.
                c.MapParquetType = t => t == typeof(decimal) ? typeof(ChoCurrency) : t;
            });
            writer.Write(reader);
            return "";
        }
    }

    private sealed class ChoJson : IEngine
    {
        public string Convert(string input, string output)
        {
            using var reader = new ChoJSONReader(input);
            reader.Configuration.Culture = CultureInfo.InvariantCulture;
            using var writer = new ChoParquetWriter(output)
                .Configure(c => c.CompressionMethod = CompressionMethod.Zstd);
            writer.Write(reader);
            return "";
        }
    }

    private sealed class DuckDbCsv : IEngine
    {
        private readonly ParquetConverter _converter;

        public DuckDbCsv(int threads)
        {
            var options = new ConversionOptions
            {
                WorkDirectory = Path.Combine(Path.GetTempPath(), $"choetl-comparison-{Environment.ProcessId}"),
            };
            if (threads > 0)
            {
                options.DuckDbThreads = threads;
            }

            _converter = new ParquetConverter(Options.Create(options), NullLogger<ParquetConverter>.Instance);
        }

        public string Convert(string input, string output)
        {
            var timings = _converter.ConvertAsync(input, output, CancellationToken.None).GetAwaiter().GetResult()
                ?? throw new InvalidOperationException("DuckDB conversion did not run");
            return $"{{\"conversionMs\":{timings.ConversionMs}}}";
        }
    }
}

/// <summary>One row of the benchmark CSV, typed the way the native engines infer it.</summary>
/// <remarks>Property names match the CSV header, so they are also the Parquet column names.</remarks>
public sealed class Transaction
{
    public long id { get; set; }
    public DateTime txn_date { get; set; }
    public DateTime posted_at { get; set; }
    public string account { get; set; } = "";
    public string region { get; set; } = "";
    public string currency { get; set; } = "";
    public decimal amount { get; set; }
    public decimal fx_rate { get; set; }
    public int quantity { get; set; }
    public string description { get; set; } = "";
    public string zip { get; set; } = "";
    public bool is_reversal { get; set; }
}
