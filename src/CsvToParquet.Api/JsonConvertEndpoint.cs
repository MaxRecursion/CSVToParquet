using System.Buffers;
using System.Diagnostics;
using System.Globalization;
using System.IO.Pipelines;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using DuckDB.NET.Data;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;

namespace CsvToParquet.Api;

public static class JsonConvertEndpoint
{
    private const string ParquetContentType = "application/vnd.apache.parquet";
    private const string SchemaHeader = "X-Parquet-Schema";

    public static IEndpointRouteBuilder MapJsonConvertEndpoint(this IEndpointRouteBuilder app)
    {
        app.MapPost("/api/convert/json-to-parquet", ConvertAsync)
            .WithName("ConvertJsonToParquet")
            .WithSummary("Convert JSON records to Parquet")
            .WithDescription("""
                Send a JSON array or one JSON object per line as UTF-8. The default format is detected from the
                first token. Use X-Parquet-Schema for a JSON object mapping column names to DuckDB type names,
                such as {"amount":"DECIMAL(18,2)","posted":"DATE"}. Use a schema to convert an empty array.
                """)
            .Accepts<Stream>("application/json", "application/x-ndjson", "application/ndjson")
            .Produces<Stream>(StatusCodes.Status200OK, ParquetContentType)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status413PayloadTooLarge)
            .ProducesProblem(StatusCodes.Status415UnsupportedMediaType)
            .ProducesProblem(StatusCodes.Status422UnprocessableEntity)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable)
            .RequireRateLimiting(ConvertEndpoint.RateLimiterPolicy)
            .RequireCors(NativeConversionEndpoints.CorsPolicy);
        return app;
    }

    private static async Task<IResult> ConvertAsync(
        HttpContext http,
        [FromServices] ParquetConverter converter,
        [FromServices] IOptions<ConversionOptions> configuration,
        [FromServices] ILoggerFactory loggerFactory,
        [FromQuery] string? compression,
        [FromQuery] string? format,
        [FromQuery] string? dateFormat,
        [FromQuery] string? timestampFormat)
    {
        var options = configuration.Value;
        var maxBytes = options.EffectiveMaxJsonUploadBytes;
        var ct = http.RequestAborted;
        if (http.Request.ContentLength > maxBytes)
        {
            return Problem(413, "JSON upload too large", $"The maximum raw upload is {maxBytes} bytes.");
        }

        if (http.Features.Get<IHttpMaxRequestBodySizeFeature>() is { IsReadOnly: false } limit)
        {
            limit.MaxRequestBodySize = maxBytes;
        }

        if (!MediaTypeHeaderValue.TryParse(http.Request.ContentType, out var contentType) ||
            contentType.MediaType?.ToLowerInvariant() is not ("application/json" or "application/x-ndjson" or "application/ndjson") ||
            (contentType.CharSet is { } charset && !charset.Trim('"').Equals("utf-8", StringComparison.OrdinalIgnoreCase)) ||
            (http.Request.Headers.ContentEncoding.Count > 0 &&
                !http.Request.Headers.ContentEncoding.ToString().Equals("identity", StringComparison.OrdinalIgnoreCase)))
        {
            return Problem(415, "Unsupported JSON content type", "Use an uncompressed UTF-8 JSON or NDJSON body.");
        }

        compression ??= options.ParquetCompression;
        if (!ConversionOptions.IsSupportedParquetCompression(compression))
        {
            return Problem(400, "Invalid compression", "Choose uncompressed, snappy, gzip, zstd, brotli, lz4 or lz4_raw.");
        }

        var requestedFormat = (format ?? ("application/json".Equals(contentType.MediaType, StringComparison.OrdinalIgnoreCase)
            ? "auto" : "ndjson")).ToLowerInvariant() switch
        {
            "auto" => JsonInputFormat.Auto,
            "array" => JsonInputFormat.Array,
            "ndjson" or "newline_delimited" => JsonInputFormat.Ndjson,
            _ => (JsonInputFormat?)null
        };
        if (requestedFormat is null || !ValidPattern(dateFormat) || !ValidPattern(timestampFormat))
        {
            return Problem(400, "Invalid JSON options", "Choose auto, array or ndjson and use valid date and timestamp patterns.");
        }

        IReadOnlyDictionary<string, string>? schema = null;
        if (http.Request.Headers.TryGetValue(SchemaHeader, out var schemaHeader))
        {
            try
            {
                schema = ParseSchema(schemaHeader.ToString());
            }
            catch (JsonException)
            {
                return Problem(400, "Invalid Parquet schema", $"{SchemaHeader} must map column names to DuckDB type strings.");
            }
        }

        var logger = loggerFactory.CreateLogger(typeof(JsonConvertEndpoint).FullName!);
        var id = Guid.NewGuid().ToString("N");
        var jsonPath = Path.Combine(options.WorkDirectory, $"json-{id}.json");
        var parquetPath = Path.Combine(options.WorkDirectory, $"json-{id}.parquet");
        var responseOwnsFile = false;
        try
        {
            var uploadStart = Stopwatch.GetTimestamp();
            var (detected, whitespace) = await DetectFormatAsync(http.Request.BodyReader, maxBytes, ct);
            if (detected is null)
            {
                return Problem(400, "Empty request body", "Send a JSON array or newline-delimited JSON.");
            }

            if (requestedFormat != JsonInputFormat.Auto && requestedFormat != detected)
            {
                return Problem(422, "JSON shape does not match format", "Send a JSON array or individual objects separated by newlines.");
            }

            var readOptions = new JsonReadOptions(detected.Value, schema, dateFormat, timestampFormat);
            await using (var file = new FileStream(jsonPath, FileMode.CreateNew, FileAccess.Write, FileShare.None, 0, true))
            using (var input = new SizeLimitedInput(http.Request.BodyReader.AsStream(leaveOpen: true), maxBytes - whitespace))
            {
                readOptions = await WriteUploadAsync(input, file, readOptions, ct);
            }

            var uploadMs = Stopwatch.GetElapsedTime(uploadStart).TotalMilliseconds;
            var timings = await converter.ConvertJsonAsync(jsonPath, parquetPath, compression, readOptions, ct);
            if (timings is not { } duration)
            {
                return ConvertEndpoint.ServerBusy(http, "No JSON conversion slot was available before the queue timeout.");
            }

            var parquet = new FileStream(parquetPath, FileMode.Open, FileAccess.Read, FileShare.Read,
                64 * 1024, FileOptions.Asynchronous | FileOptions.SequentialScan | FileOptions.DeleteOnClose);
            http.Response.RegisterForDispose(parquet);
            responseOwnsFile = true;
            http.Response.Headers.CacheControl = "no-store";
            http.Response.Headers["Server-Timing"] = string.Create(CultureInfo.InvariantCulture,
                $"upload;dur={uploadMs:F3}, queue;dur={duration.QueueWaitMs}, parquet;dur={duration.ConversionMs}");
            return Results.File(parquet, ParquetContentType, "converted.parquet");
        }
        catch (BadHttpRequestException ex) when (ex.StatusCode == 413)
        {
            return Problem(413, "JSON upload too large", $"The maximum raw upload is {maxBytes} bytes.");
        }
        catch (Exception ex) when (ct.IsCancellationRequested && ex is IOException or OperationCanceledException)
        {
            return Results.Empty;
        }
        catch (BadHttpRequestException ex) when (ex.StatusCode == 400)
        {
            return Problem(400, "Incomplete request body", "The upload ended before the full JSON body was received.");
        }
        catch (Exception ex) when (ex is JsonException or DecoderFallbackException)
        {
            return Problem(422, "Invalid JSON records", "Supply well-formed UTF-8 JSON objects in the selected format.");
        }
        catch (DuckDBException ex) when (!IsServerError(ex))
        {
            logger.LogDebug("DuckDB rejected JSON conversion {Id}", id);
            return Problem(422, "JSON could not be converted", "Check the JSON, date formats and declared column types. Empty arrays require a schema.");
        }
        catch (Exception ex) when (ex is DuckDBException or IOException or UnauthorizedAccessException)
        {
            logger.LogError(ex, "JSON conversion {Id} failed", id);
            return Problem(500, "Conversion failed", "The server could not write the Parquet response.");
        }
        finally
        {
            Delete(jsonPath, logger);
            if (!responseOwnsFile)
            {
                Delete(parquetPath, logger);
            }
        }
    }

    internal static async Task<JsonReadOptions> WriteUploadAsync(
        Stream input, Stream file, JsonReadOptions options, CancellationToken ct)
    {
        if (JsonDecimalFields.FromSchema(options.Schema) is { } precise)
        {
            // DuckDB 1.5.5 parses numeric JSON decimals through DOUBLE. Preserve typed decimals as exact text.
            await precise.WriteArrayAsync(input, file, options.Format, ct);
            return options with { Format = JsonInputFormat.Array };
        }

        await JsonUploadValidator.CopyAsync(input, file, options.Format, ct);
        return options;
    }

    internal static bool IsServerError(DuckDBException ex) =>
        ex.Message.StartsWith("Out of Memory Error", StringComparison.Ordinal) ||
        ex.Message.StartsWith("IO Error", StringComparison.Ordinal) ||
        ex.Message.StartsWith("Internal Error", StringComparison.Ordinal);

    private static bool ValidPattern(string? pattern) =>
        pattern is null || (pattern.Length is > 0 and <= 128 && !pattern.Contains('\0'));

    internal static Dictionary<string, string> ParseSchema(string header)
    {
        if (header.Length is 0 or > 8192)
        {
            throw new JsonException();
        }

        using var document = JsonDocument.Parse(header);
        if (document.RootElement.ValueKind != JsonValueKind.Object)
        {
            throw new JsonException();
        }

        var schema = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var column in document.RootElement.EnumerateObject())
        {
            if (column.Name.Length is 0 or > 256 || column.Name.Contains('\0') ||
                column.Value.ValueKind != JsonValueKind.String || schema.Count >= 256 ||
                column.Value.GetString() is not { Length: > 0 and <= 4096 } type ||
                type.Contains('\0') || !schema.TryAdd(column.Name, type))
            {
                throw new JsonException();
            }
        }

        return schema.Count == 0 ? throw new JsonException() : schema;
    }

    internal static async ValueTask<(JsonInputFormat? Format, long Whitespace)> DetectFormatAsync(
        PipeReader reader, long maxBytes, CancellationToken ct)
    {
        long consumed = 0;
        while (true)
        {
            var result = await reader.ReadAsync(ct);
            var first = FindFirstToken(result.Buffer);
            consumed += first.Whitespace;
            var position = result.Buffer.GetPosition(first.Whitespace);
            reader.AdvanceTo(position, position);

            if (consumed > maxBytes)
            {
                throw new BadHttpRequestException("Upload too large.", 413);
            }

            if (first.Token == (byte)'[') return (JsonInputFormat.Array, consumed);
            if (first.Token == (byte)'{') return (JsonInputFormat.Ndjson, consumed);
            if (first.Token is not null) throw new JsonException();
            if (result.IsCompleted) return (null, consumed);
        }
    }

    private static (byte? Token, long Whitespace) FindFirstToken(ReadOnlySequence<byte> buffer)
    {
        long whitespace = 0;
        foreach (var segment in buffer)
        {
            foreach (var value in segment.Span)
            {
                if (value is not ((byte)' ' or (byte)'\t' or (byte)'\n' or (byte)'\r'))
                {
                    return (value, whitespace);
                }

                whitespace++;
            }
        }

        return (null, whitespace);
    }

    private static IResult Problem(int status, string title, string detail) =>
        Results.Problem(statusCode: status, title: title, detail: detail);

    internal static void Delete(string path, ILogger logger)
    {
        try
        {
            File.Delete(path);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            logger.LogWarning(ex, "Could not delete conversion work file {Path}", path);
        }
    }

    // Also enforce the limit for hosts or test transports without a body-size feature.
    internal sealed class SizeLimitedInput(Stream source, long remaining) : Stream
    {
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken ct = default)
        {
            var count = await source.ReadAsync(buffer, ct);
            remaining -= count;
            return remaining < 0 ? throw new BadHttpRequestException("Upload too large.", 413) : count;
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken ct) =>
            ReadAsync(buffer.AsMemory(offset, count), ct).AsTask();

        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override void Flush() => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            if (disposing) source.Dispose();
            base.Dispose(disposing);
        }
    }
}
