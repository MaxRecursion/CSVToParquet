using System.Diagnostics;
using System.Globalization;
using System.IO.Compression;
using System.Net;
using System.Text.Json;
using CsvToParquet.Bench.Shared;
using Microsoft.Extensions.Options;

namespace CsvToParquet.Api;

internal static class BenchmarkEndpoints
{
    private const string JsonType = "application/json";
    private const string ParquetType = "application/vnd.apache.parquet";
    private const string ReadClaim = "benchmark:read";

    private static readonly JsonReadOptions FinancialSchema = new(JsonInputFormat.Array, new Dictionary<string, string>
    {
        ["id"] = "INTEGER", ["r"] = "VARCHAR", ["c"] = "VARCHAR", ["d"] = "VARCHAR", ["cc"] = "VARCHAR",
        ["p"] = "VARCHAR", ["fx"] = "VARCHAR", ["a"] = "DECIMAL(18,2)", ["b"] = "DECIMAL(18,2)",
        ["f"] = "DECIMAL(18,2)", ["dt"] = "DATE", ["ts"] = "TIMESTAMP", ["ref"] = "VARCHAR", ["n"] = "VARCHAR"
    });

    public static void MapBenchmarkEndpoints(this WebApplication app)
    {
        // The proof of concept only serves synthetic records. Check the direct peer or a trusted
        // authenticated principal before allocating any dataset. Forwarded headers are not trusted here.
        var slots = new SemaphoreSlim(2);
        var routes = app.MapGroup("/api/benchmark").WithTags("Financial benchmark")
            .AddEndpointFilter(async (context, next) =>
            {
                var http = context.HttpContext;
                var peer = http.Connection.RemoteIpAddress;
                if (peer?.IsIPv4MappedToIPv6 == true)
                {
                    peer = peer.MapToIPv4();
                }

                if ((peer is null || !IPAddress.IsLoopback(peer)) &&
                    !(http.User.Identity?.IsAuthenticated == true && http.User.HasClaim(ReadClaim, "true")))
                {
                    return Results.StatusCode(StatusCodes.Status403Forbidden);
                }

                http.Response.Headers.CacheControl = "no-store";
                if (!await slots.WaitAsync(0, http.RequestAborted))
                {
                    return ConvertEndpoint.ServerBusy(http, "The synthetic benchmark allows two active dataset computations.");
                }

                try
                {
                    return await next(context);
                }
                finally
                {
                    slots.Release();
                }
            });

        routes.MapGet("/data/json", JsonData).Produces(StatusCodes.Status200OK, contentType: JsonType);
        routes.MapGet("/data/parquet", ParquetData).Produces<Stream>(StatusCodes.Status200OK, ParquetType);
        routes.MapGet("/data/aggregate", Aggregate).Produces<FinanceSnapshot>();
        routes.MapGet("/diagnostics", Diagnostics);
    }

    private static async Task<IResult> JsonData(
        HttpContext http, IOptions<ConversionOptions> options, CancellationToken ct, int size = 40_000,
        string encoding = "identity")
    {
        if (!FinancialDataset.IsSupportedSize(size) || encoding is not ("identity" or "gzip" or "br"))
        {
            return Invalid("Use a supported dataset size and an encoding of identity, gzip or br.");
        }

        var start = Stopwatch.GetTimestamp();
        var rows = FinancialDataset.Generate(size, ct);
        var datasetMs = Elapsed(start);
        // Keep the representative 8 MB workload on the heap. Serve larger results from a delete-on-close
        // file to avoid the amplification of a growing MemoryStream, especially for identity JSON.
        Stream payload = size <= 100_000 || (encoding != "identity" && size <= 250_000)
            ? new MemoryStream()
            : NewScratch(options.Value.WorkDirectory);

        try
        {
            long decodedBytes;
            var compressMs = 0d;
            start = Stopwatch.GetTimestamp();
            if (encoding == "identity")
            {
                await JsonSerializer.SerializeAsync(payload, rows, FinanceJsonContext.Default.FinancialRowArray, ct);
                decodedBytes = payload.Length;
            }
            else
            {
                var compressor = encoding == "gzip"
                    ? (Stream)new GZipStream(payload, CompressionLevel.Fastest, leaveOpen: true)
                    : new BrotliStream(payload, CompressionLevel.Fastest, leaveOpen: true);
                var measured = new CompressionMeasurementStream(compressor, start);
                await using (measured)
                {
                    await JsonSerializer.SerializeAsync(measured, rows, FinanceJsonContext.Default.FinancialRowArray, ct);
                }
                compressMs = measured.Milliseconds;
                decodedBytes = measured.BytesWritten;
                http.Response.Headers.ContentEncoding = encoding;
            }

            AddTiming(http, "dataset", datasetMs);
            AddTiming(http, "serialize", Math.Max(0, Elapsed(start) - compressMs));
            if (encoding != "identity")
            {
                AddTiming(http, "compress", compressMs);
            }
            SetDecodedBytes(http, decodedBytes);
            payload.Position = 0;
            return Results.File(payload, JsonType);
        }
        catch
        {
            await payload.DisposeAsync();
            throw;
        }
    }

    private static async Task<IResult> ParquetData(
        HttpContext http, IOptions<ConversionOptions> options, FinancialParquetSource direct, ParquetConverter converter,
        ILogger<FinancialParquetSource> logger, CancellationToken ct, int size = 40_000, string compression = "zstd", string source = "direct")
    {
        if (!FinancialDataset.IsSupportedSize(size) || compression is not ("zstd" or "snappy" or "uncompressed") ||
            source is not ("direct" or "json"))
        {
            return Invalid("Use a supported dataset size, compression of zstd, snappy or uncompressed, and source of direct or json.");
        }

        var start = Stopwatch.GetTimestamp();
        var rows = FinancialDataset.Generate(size, ct);
        AddTiming(http, "dataset", Elapsed(start));
        var root = Path.Combine(options.Value.WorkDirectory, $"benchmark-{Guid.NewGuid():N}");
        var outputPath = root + ".parquet";
        var inputPath = root + ".json";
        var handedOff = false;
        try
        {
            ConversionTimings? timings;
            if (source == "direct")
            {
                timings = await direct.ExportAsync(rows, outputPath, compression, ct);
            }
            else
            {
                start = Stopwatch.GetTimestamp();
                await using (var json = new FileStream(inputPath, FileMode.CreateNew, FileAccess.Write, FileShare.None,
                                 bufferSize: 0, useAsync: true))
                {
                    await JsonSerializer.SerializeAsync(json, rows, FinanceJsonContext.Default.FinancialRowArray, ct);
                }
                AddTiming(http, "serialize", Elapsed(start));
                timings = await converter.ConvertJsonAsync(inputPath, outputPath, compression, FinancialSchema, ct);
            }

            if (timings is not ConversionTimings elapsed)
            {
                return ConvertEndpoint.ServerBusy(http, "The Parquet conversion queue timed out.");
            }

            AddTiming(http, "queue", elapsed.QueueWaitMs);
            AddTiming(http, "parquet", elapsed.ConversionMs);
            var file = new FileStream(outputPath, FileMode.Open, FileAccess.Read, FileShare.Read, 64 * 1024,
                FileOptions.Asynchronous | FileOptions.SequentialScan | FileOptions.DeleteOnClose);
            http.Response.RegisterForDispose(file);
            SetDecodedBytes(http, file.Length);
            handedOff = true;
            return Results.File(file, ParquetType);
        }
        finally
        {
            if (source == "json")
            {
                TryDelete(inputPath, logger);
            }
            if (!handedOff)
            {
                TryDelete(outputPath, logger);
            }
        }
    }

    private static IResult Aggregate(
        HttpContext http, CancellationToken ct, int size = 40_000, string? region = null, string? division = null,
        string? period = null, string? currency = null, string sort = "id", bool descending = false, int page = 0,
        int pageSize = 25, string group = "region", string? thenGroup = "division")
    {
        var query = new FinanceQuery(region, division, period, currency, sort, descending, page, pageSize, group,
            thenGroup is { Length: 0 } ? null : thenGroup);
        if (!FinancialDataset.IsSupportedSize(size) || !query.IsValid)
        {
            return Invalid("Use a supported dataset size, filter, sort, grouping and page.");
        }

        var start = Stopwatch.GetTimestamp();
        var rows = FinancialDataset.Generate(size, ct);
        AddTiming(http, "dataset", Elapsed(start));
        start = Stopwatch.GetTimestamp();
        var snapshot = FinanceAnalytics.Run(rows, query, ct);
        AddTiming(http, "query", Elapsed(start));
        start = Stopwatch.GetTimestamp();
        var payload = JsonSerializer.SerializeToUtf8Bytes(snapshot, FinanceJsonContext.Default.FinanceSnapshot);
        AddTiming(http, "serialize", Elapsed(start));
        SetDecodedBytes(http, payload.Length);
        return Results.Bytes(payload, JsonType);
    }

    private static IResult Diagnostics(ParquetConverter converter)
    {
        using var process = Process.GetCurrentProcess();
        return Results.Ok(new
        {
            processId = process.Id,
            cpuMs = process.TotalProcessorTime.TotalMilliseconds,
            rssBytes = process.WorkingSet64,
            managedHeapBytes = GC.GetTotalMemory(forceFullCollection: false),
            managedAllocatedBytes = GC.GetTotalAllocatedBytes(precise: false),
            duckDbTrackedBytes = converter.GetTrackedMemoryBytes()
        });
    }

    private static FileStream NewScratch(string directory) =>
        new(Path.Combine(directory, $"benchmark-{Guid.NewGuid():N}.json"), FileMode.CreateNew, FileAccess.ReadWrite,
            FileShare.Read, 64 * 1024, FileOptions.Asynchronous | FileOptions.SequentialScan | FileOptions.DeleteOnClose);

    private static void TryDelete(string path, ILogger logger)
    {
        try
        {
            File.Delete(path);
        }
        catch (Exception error) when (error is IOException or UnauthorizedAccessException)
        {
            logger.LogWarning(error, "Could not remove benchmark work file {Path}", path);
        }
    }

    private static IResult Invalid(string detail) =>
        Results.Problem(statusCode: StatusCodes.Status400BadRequest, title: "Invalid benchmark parameters", detail: detail);

    private static void AddTiming(HttpContext http, string stage, double ms) =>
        http.Response.Headers.Append("Server-Timing", FormattableString.Invariant($"{stage};dur={ms:F2}"));

    private static void SetDecodedBytes(HttpContext http, long bytes) =>
        http.Response.Headers["X-Decoded-Bytes"] = bytes.ToString(CultureInfo.InvariantCulture);

    private static double Elapsed(long start) => Stopwatch.GetElapsedTime(start).TotalMilliseconds;
}
