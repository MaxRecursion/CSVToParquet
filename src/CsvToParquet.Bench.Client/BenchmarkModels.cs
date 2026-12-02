using System.Text.Json.Serialization;
using CsvToParquet.Bench.Shared;

namespace CsvToParquet.Bench.Client;

public sealed record BenchmarkConfig(
    string Engine = "compressed-json",
    int Size = 40_000,
    string JsonCodec = "br",
    string ParquetCodec = "zstd",
    string Mode = "warm",
    int Repetitions = 3,
    bool MeasureMemory = false);

public sealed record ResourceMeasurement(
    long TransferBytes,
    long EncodedBytes,
    long DecodedBytes,
    double TimeToFirstByteMs,
    double DownloadMs,
    double TotalMs,
    double ResponseEndAt,
    double? ThroughputMbps,
    Dictionary<string, double> ServerTiming);

public sealed record DependencyMeasurement(string Name, long? TransferBytes, long? EncodedBytes, double? DurationMs);

public sealed record MemoryMeasurement(
    long ManagedBeforeBytes,
    long ManagedAfterBytes,
    long? BrowserBytes,
    long? DuckDbWasmBytes);

public sealed record BenchmarkSample(
    string Engine,
    int Size,
    string Mode,
    string JsonCodec,
    string ParquetCodec,
    int Repetition,
    double EndToEndMs,
    double? FirstChartMs,
    double InteractiveMs,
    double FilterMs,
    double? FilterQueryMs,
    double? FilterInteropMs,
    double? InitializeMs,
    double? RegistrationMs,
    double? DeserializationMs,
    double? DeserializationWallMs,
    double? DeserializationTailMs,
    double? QueryMs,
    double? InteropMs,
    double RenderMs,
    ResourceMeasurement? Network,
    ResourceMeasurement? FilterNetwork,
    DependencyMeasurement[] Dependencies,
    MemoryMeasurement Memory);

internal sealed record LoadedDataset(
    BenchmarkConfig Config,
    FinanceSnapshot Initial,
    FinancialRow[]? Rows,
    ResourceMeasurement? Network,
    double? InitializeMs,
    double? RegistrationMs,
    double? DeserializationMs,
    double? DeserializationWallMs,
    double? DeserializationTailMs,
    double? QueryMs,
    double? InteropMs,
    DependencyMeasurement[] Dependencies);

internal sealed record QueryMeasurement(
    FinanceSnapshot Snapshot,
    double? QueryMs,
    double? InteropMs,
    ResourceMeasurement? Network = null);

internal sealed record PaintMeasurement(double? FirstChartAt, double? InteractiveAt);

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(BenchmarkConfig))]
[JsonSerializable(typeof(BenchmarkSample[]))]
[JsonSerializable(typeof(ResourceMeasurement))]
[JsonSerializable(typeof(DependencyMeasurement[]))]
[JsonSerializable(typeof(PaintMeasurement))]
internal partial class BenchmarkJsonContext : JsonSerializerContext;
