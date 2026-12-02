using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using CsvToParquet.Bench.Shared;
using Microsoft.AspNetCore.Components.WebAssembly.Http;
using Microsoft.JSInterop;

namespace CsvToParquet.Bench.Client;

public sealed class BrowserBenchmark(HttpClient http, IJSRuntime js) : IAsyncDisposable
{
    public static readonly int[] Sizes = [10_000, 40_000, 100_000, 250_000, 500_000, 1_000_000];
    public static readonly string[] Engines = ["json", "compressed-json", "parquet", "server"];
    public static readonly string[] JsonCodecs = ["br", "gzip"];
    public static readonly string[] ParquetCodecs = ["zstd", "snappy", "uncompressed"];

    private IJSObjectReference? _performance;
    private IJSObjectReference? _duckDb;
    private bool _duckDbInitialized;

    public static string EngineLabel(string key) => key switch
    {
        "json" => "JSON + LINQ",
        "compressed-json" => "Compressed JSON + LINQ",
        "parquet" => "Parquet + DuckDB",
        "server" => "Server aggregation",
        _ => key
    };

    public static string CodecLabel(string key) => key switch
    {
        "br" => "Brotli",
        "gzip" => "Gzip",
        "zstd" => "ZSTD",
        "snappy" => "Snappy",
        "uncompressed" => "Uncompressed",
        _ => key
    };

    public static void Validate(BenchmarkConfig config)
    {
        if (!Engines.Contains(config.Engine) || !Sizes.Contains(config.Size) ||
            !JsonCodecs.Contains(config.JsonCodec) || !ParquetCodecs.Contains(config.ParquetCodec) ||
            config.Mode is not ("cold" or "warm") || config.Repetitions is < 1 or > 20)
        {
            throw new ArgumentException("Choose a supported engine, dataset size, codec and 1–20 repetitions.");
        }
    }

    internal async Task InitializeBridgeAsync<T>(DotNetObjectReference<T> reference) where T : class =>
        await (await PerformanceAsync()).InvokeVoidAsync("setBridge", reference);

    internal async ValueTask<double> TimestampAsync() =>
        await (await PerformanceAsync()).InvokeAsync<double>("timestamp");

    internal async ValueTask<PaintMeasurement> PaintAsync()
    {
        var value = await (await PerformanceAsync()).InvokeAsync<JsonElement>("paint");
        return value.Deserialize(BenchmarkJsonContext.Default.PaintMeasurement)!;
    }

    internal async Task ExportAsync(BenchmarkSample[] samples, string format)
    {
        var json = JsonSerializer.Serialize(samples, BenchmarkJsonContext.Default.BenchmarkSampleArray);
        await (await PerformanceAsync()).InvokeVoidAsync("exportSamples", json, format);
    }

    internal async Task ResetAsync()
    {
        if (_duckDb is not null)
        {
            await _duckDb.InvokeVoidAsync("reset");
            _duckDbInitialized = false;
        }
    }

    internal async Task ReleaseDataAsync()
    {
        if (_duckDbInitialized)
        {
            await _duckDb!.InvokeVoidAsync("release");
        }
    }

    internal async Task<LoadedDataset> LoadAsync(BenchmarkConfig config, FinanceQuery filter, CancellationToken cancellationToken)
    {
        Validate(config);
        if (config.Engine == "server")
        {
            var result = await QueryServerAsync(config, filter, cancellationToken);
            return new(config, result.Snapshot, null, result.Network, null, null, null, null, null, result.QueryMs, result.InteropMs, []);
        }

        if (config.Engine == "parquet")
        {
            return await LoadParquetAsync(config, filter, cancellationToken);
        }

        var encoding = config.Engine == "json" ? "identity" : config.JsonCodec;
        var url = DatasetUrl("json", config.Size, $"encoding={encoding}");
        var (rows, parseActive, parseWall) = await ReadJsonAsync(url, FinanceJsonContext.Default.FinancialRowArray, cancellationToken);
        var parseFinishedAt = await TimestampAsync();
        var network = await ResourceAsync(url);
        double? parseTail = network is null ? null : Math.Clamp(parseFinishedAt - network.ResponseEndAt, 0, parseActive);
        var start = Stopwatch.GetTimestamp();
        var snapshot = FinanceAnalytics.Run(rows, filter, cancellationToken);
        return new(config, snapshot, rows, network, null, null, parseActive, parseWall, parseTail,
            Stopwatch.GetElapsedTime(start).TotalMilliseconds, null, []);
    }

    internal async Task<QueryMeasurement> QueryAsync(LoadedDataset dataset, FinanceQuery filter, CancellationToken cancellationToken)
    {
        if (dataset.Config.Engine == "parquet")
        {
            return await QueryDuckDbAsync(filter, cancellationToken);
        }

        if (dataset.Config.Engine == "server")
        {
            return await QueryServerAsync(dataset.Config, filter, cancellationToken);
        }

        var start = Stopwatch.GetTimestamp();
        var result = FinanceAnalytics.Run(dataset.Rows!, filter, cancellationToken);
        return new(result, Stopwatch.GetElapsedTime(start).TotalMilliseconds, null);
    }

    internal async ValueTask<long?> BrowserMemoryAsync() =>
        await (await PerformanceAsync()).InvokeAsync<long?>("browserMemory");

    internal async ValueTask<long?> DuckDbMemoryAsync() =>
        _duckDbInitialized ? await _duckDb!.InvokeAsync<long?>("wasmMemory") : null;

    private async Task<LoadedDataset> LoadParquetAsync(BenchmarkConfig config, FinanceQuery filter, CancellationToken cancellationToken)
    {
        var startTime = await TimestampAsync();
        double? initialization = null;
        if (!_duckDbInitialized)
        {
            var initialize = Stopwatch.GetTimestamp();
            try
            {
                _duckDb ??= await js.InvokeAsync<IJSObjectReference>("import", "./bench-duckdb.js");
                await _duckDb.InvokeAsync<double>("init", cancellationToken);
                _duckDbInitialized = true;
                initialization = Stopwatch.GetElapsedTime(initialize).TotalMilliseconds;
            }
            catch
            {
                await ResetAsync();
                throw;
            }
        }

        var url = DatasetUrl("parquet", config.Size, $"compression={config.ParquetCodec}");
        var registered = await _duckDb!.InvokeAsync<JsonElement>("register", cancellationToken, url);
        var network = await ResourceAsync(url);
        var result = await QueryDuckDbAsync(filter, cancellationToken);
        DependencyMeasurement[] dependencies = [];
        if (initialization.HasValue)
        {
            var outer = await (await PerformanceAsync()).InvokeAsync<JsonElement>("dependencyResources", startTime);
            var worker = await _duckDb!.InvokeAsync<JsonElement>("dependencyResources", cancellationToken);
            dependencies = [.. outer.Deserialize(BenchmarkJsonContext.Default.DependencyMeasurementArray)!,
                .. worker.Deserialize(BenchmarkJsonContext.Default.DependencyMeasurementArray)!];
        }
        return new(config, result.Snapshot, null, network, initialization, registered.GetProperty("registrationMs").GetDouble(),
            null, null, null, result.QueryMs, result.InteropMs, dependencies);
    }

    private async Task<QueryMeasurement> QueryDuckDbAsync(FinanceQuery filter, CancellationToken cancellationToken)
    {
        var filterJson = JsonSerializer.SerializeToElement(filter, FinanceJsonContext.Default.FinanceQuery);
        var start = Stopwatch.GetTimestamp();
        var result = await _duckDb!.InvokeAsync<JsonElement>("query", cancellationToken, filterJson);
        var snapshot = result.GetProperty("snapshot").Deserialize(FinanceJsonContext.Default.FinanceSnapshot)!;
        var sql = result.GetProperty("sqlMs").GetDouble();
        var mapping = result.GetProperty("mappingMs").GetDouble();
        var wall = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
        return new(snapshot, sql, Math.Max(mapping, wall - sql));
    }

    private async Task<QueryMeasurement> QueryServerAsync(BenchmarkConfig config, FinanceQuery query, CancellationToken cancellationToken)
    {
        var parameters = new Dictionary<string, string?>
        {
            ["region"] = query.Region,
            ["division"] = query.Division,
            ["period"] = query.Period,
            ["currency"] = query.Currency,
            ["sort"] = query.Sort,
            ["descending"] = query.Descending.ToString(CultureInfo.InvariantCulture),
            ["page"] = query.Page.ToString(CultureInfo.InvariantCulture),
            ["pageSize"] = query.PageSize.ToString(CultureInfo.InvariantCulture),
            ["group"] = query.Group,
            ["thenGroup"] = query.ThenGroup ?? ""
        };
        var queryString = string.Join("&", parameters.Where(pair => pair.Value is not null)
            .Select(pair => $"{pair.Key}={Uri.EscapeDataString(pair.Value!)}"));
        var url = DatasetUrl("aggregate", config.Size, queryString);
        var (snapshot, parse, _) = await ReadJsonAsync(url, FinanceJsonContext.Default.FinanceSnapshot, cancellationToken);
        return new(snapshot, null, parse, await ResourceAsync(url));
    }

    private async Task<(T Result, double Active, double Wall)> ReadJsonAsync<T>(
        string url, JsonTypeInfo<T> type, CancellationToken cancellationToken)
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, url);
        request.SetBrowserResponseStreamingEnabled(true);
        using var response = await http.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, cancellationToken);
        response.EnsureSuccessStatusCode();
        await using var stream = await response.Content.ReadAsStreamAsync(cancellationToken);
        var measured = new TimedReadStream(stream);
        var start = Stopwatch.GetTimestamp();
        var result = await JsonSerializer.DeserializeAsync(measured, type, cancellationToken);
        var wall = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
        return (result ?? throw new InvalidDataException("The benchmark endpoint returned no dataset."),
            Math.Max(0, wall - measured.ReadTimeMs), wall);
    }

    private string DatasetUrl(string route, int size, string query) =>
        new Uri(http.BaseAddress!, $"../api/benchmark/data/{route}?size={size}&{query}&sample={Guid.NewGuid():N}").AbsoluteUri;

    private async ValueTask<ResourceMeasurement?> ResourceAsync(string url)
    {
        var result = await (await PerformanceAsync()).InvokeAsync<JsonElement>("resources", url);
        return result.ValueKind is JsonValueKind.Null or JsonValueKind.Undefined
            ? null
            : result.Deserialize(BenchmarkJsonContext.Default.ResourceMeasurement);
    }

    private async ValueTask<IJSObjectReference> PerformanceAsync() =>
        _performance ??= await js.InvokeAsync<IJSObjectReference>("import", "./benchmark-perf.js");

    public async ValueTask DisposeAsync()
    {
        if (_duckDb is not null)
        {
            await ResetAsync();
            await _duckDb.DisposeAsync();
        }

        if (_performance is not null)
        {
            await _performance.DisposeAsync();
        }
    }

    // System.Text.Json parses the streamed body and constructs entities in one operation. Subtract the
    // time spent awaiting ReadAsync to estimate active deserialization and entity materialization.
    private sealed class TimedReadStream(Stream stream) : Stream
    {
        private long _readTicks;

        public double ReadTimeMs => Stopwatch.GetElapsedTime(0, _readTicks).TotalMilliseconds;
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }

        public override int Read(byte[] buffer, int offset, int count)
        {
            var start = Stopwatch.GetTimestamp();
            try { return stream.Read(buffer, offset, count); }
            finally { _readTicks += Stopwatch.GetTimestamp() - start; }
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            var start = Stopwatch.GetTimestamp();
            try { return await stream.ReadAsync(buffer, cancellationToken); }
            finally { _readTicks += Stopwatch.GetTimestamp() - start; }
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override void Flush() => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
