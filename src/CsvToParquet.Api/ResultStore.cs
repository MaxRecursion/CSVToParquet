using System.Security.Cryptography;
using Microsoft.Extensions.Options;
using Microsoft.Net.Http.Headers;

namespace CsvToParquet.Api;

/// <summary>
/// Converted files kept for a while (<c>?keep=true</c>), so a client such as DuckDB-WASM can read just the parts a query
/// needs with HTTP range requests instead of downloading the whole file first.
/// </summary>
/// <remarks>
/// Each file gets a random 128-bit id: its URL is the capability to read or delete it. Files are deleted
/// <see cref="ConversionOptions.ResultRetentionMinutes"/> after they were written.
/// </remarks>
internal sealed class ResultStore(IOptions<ConversionOptions> options, ILogger<ResultStore> logger)
{
    public const string Route = "/api/results";
    private const string ParquetMediaType = "application/vnd.apache.parquet";

    /// <summary>Response headers a browser client may read on result downloads.</summary>
    public static readonly string[] ExposedHeaders =
        [HeaderNames.ContentRange, HeaderNames.AcceptRanges, HeaderNames.ContentLength, HeaderNames.ETag, HeaderNames.LastModified];

    public string Directory { get; } = Path.Combine(options.Value.WorkDirectory, "results");

    public TimeSpan Retention { get; } = TimeSpan.FromMinutes(options.Value.ResultRetentionMinutes);

    /// <summary>Moves a finished output into the store; returns its id.</summary>
    public string Keep(ParquetOutputFile output)
    {
        System.IO.Directory.CreateDirectory(Directory);
        var id = Convert.ToHexStringLower(RandomNumberGenerator.GetBytes(16));
        output.MoveTo(PathOf(id)!);
        return id;
    }

    /// <summary>The file of <paramref name="id"/>, or null when the id is not one this store issues.</summary>
    public string? PathOf(string id) =>
        id.Length == 32 && id.All(char.IsAsciiHexDigitLower) ? Path.Combine(Directory, id + ".parquet") : null;

    public DateTimeOffset ExpiresAt(string path) => new DateTimeOffset(File.GetLastWriteTimeUtc(path), TimeSpan.Zero) + Retention;

    /// <summary>Deletes files older than the retention time.</summary>
    public void Clean()
    {
        if (!System.IO.Directory.Exists(Directory)) return;
        var cutoff = DateTime.UtcNow - Retention;
        foreach (var file in new DirectoryInfo(Directory).EnumerateFiles("*.parquet"))
        {
            if (file.LastWriteTimeUtc >= cutoff) continue;
            try
            {
                file.Delete();
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                logger.LogWarning(ex, "Could not delete expired result {Path}", file.FullName);
            }
        }
    }

    public void MapEndpoints(WebApplication app)
    {
        app.MapMethods(Route + "/{id}", [HttpMethods.Get, HttpMethods.Head], (string id) =>
            {
                var path = PathOf(id);
                if (path is null || !File.Exists(path)) return Results.Problem(statusCode: 404, title: "No such result",
                    detail: "The result does not exist or has expired.");
                var info = new FileInfo(path);
                return Results.File(path, ParquetMediaType, lastModified: info.LastWriteTimeUtc,
                    entityTag: new EntityTagHeaderValue($"\"{id}-{info.Length}\""), enableRangeProcessing: true);
            })
            .WithName("GetResult").WithTags("ZSTD conversion")
            .WithSummary("Read a kept conversion result")
            .WithDescription("Serves a file converted with `keep=true`, with HTTP range requests (`Range: bytes=...`), so DuckDB-WASM can query it remotely and read only the row groups and columns a query needs. Results expire after `Conversion:ResultRetentionMinutes`.")
            .RequireCors(CorsPolicy)
            .Produces<Stream>(StatusCodes.Status200OK, ParquetMediaType)
            .Produces<Stream>(StatusCodes.Status206PartialContent, ParquetMediaType)
            .ProducesProblem(StatusCodes.Status404NotFound);

        app.MapDelete(Route + "/{id}", (string id) =>
            {
                var path = PathOf(id);
                if (path is null || !File.Exists(path)) return Results.NotFound();
                File.Delete(path);
                return Results.NoContent();
            })
            .WithName("DeleteResult").WithTags("ZSTD conversion")
            .WithSummary("Delete a kept conversion result before it expires")
            .RequireCors(CorsPolicy);
    }

    /// <summary>The CORS policy of the result routes: GET, HEAD and DELETE with range headers.</summary>
    public const string CorsPolicy = "parquet-results";
}

/// <summary>Deletes expired results every minute.</summary>
internal sealed class ResultCleanup(ResultStore store, ILogger<ResultCleanup> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromMinutes(1));
        do
        {
            try
            {
                store.Clean();
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                logger.LogWarning(ex, "Cleaning up expired results failed");
            }
        }
        while (await timer.WaitForNextTickAsync(stoppingToken));
    }
}
