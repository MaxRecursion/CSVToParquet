using System.Buffers;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using DuckDB.NET.Data;
using Microsoft.AspNetCore.WebUtilities;
using Microsoft.Net.Http.Headers;
using Microsoft.OpenApi;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Extensions.Options;

namespace CsvToParquet.Api;

internal static class NativeConversionEndpoints
{
    private const string ParquetMediaType = "application/vnd.apache.parquet";

    public static void MapZstdConversionEndpoints(this WebApplication app)
    {
        MapConversion(app, "/api/convert/base64-csv-to-zstd-parquet", "rust", NativeInputFormat.Base64Csv, core: true)
            .WithName("ConvertBase64CsvToZstdParquet").WithSummary("Convert Base64-encoded CSV to ZSTD Parquet")
            .WithDescription("Send the standard Base64 text of a UTF-8 CSV file, including its header. Whitespace in the Base64 text is allowed.")
            .Accepts<string>("text/plain", "application/octet-stream");

        MapConversion(app, "/api/convert/json-to-zstd-parquet", "rust", NativeInputFormat.Json, core: true)
            .WithName("ConvertJsonToZstdParquet").WithSummary("Convert raw JSON records to ZSTD Parquet")
            .WithDescription("Send an uncompressed UTF-8 JSON array of objects or one JSON object per line.")
            .Accepts<Stream>("application/json", "application/x-ndjson", "application/ndjson");

        MapConversion(app, "/api/convert/csv-to-zstd-parquet", "rust", NativeInputFormat.Csv, core: true)
            .WithName("ConvertCsvToZstdParquet").WithSummary("Convert a CSV file to ZSTD Parquet")
            .WithDescription("Send UTF-8 CSV bytes with a header, or upload one .csv file in the multipart form field named file.")
            .Accepts<Stream>("multipart/form-data", "text/csv", "application/octet-stream");
    }

    public static void MapNativeComparison(this WebApplication app)
    {
        _ = app.Services.GetRequiredService<RustParquetConverter>();
        foreach (var engine in new[] { "duckdb", "rust" })
        foreach (var format in Enum.GetValues<NativeInputFormat>())
        {
            var slug = format.ToString().ToLowerInvariant();
            MapConversion(app, $"/api/convert/{engine}/{slug}-to-parquet", engine, format, core: false);
        }
    }

    private static RouteHandlerBuilder MapConversion(WebApplication app, string path, string engine,
        NativeInputFormat format, bool core)
    {
        var route = app.MapPost(path, (HttpContext http, ParquetConverter duck, RustParquetConverter rust,
                IOptions<ConversionOptions> options, ILoggerFactory logs, int? level) =>
                ConvertAsync(http, options.Value, duck, rust, engine, format, core, level ?? 3,
                    logs.CreateLogger("NativeConversion")))
            .WithTags("ZSTD conversion")
            .RequireRateLimiting(ConvertEndpoint.RateLimiterPolicy)
            .Produces<Stream>(StatusCodes.Status200OK, ParquetMediaType)
            .Produces(StatusCodes.Status400BadRequest)
            .Produces(StatusCodes.Status413PayloadTooLarge)
            .Produces(StatusCodes.Status415UnsupportedMediaType)
            .ProducesProblem(StatusCodes.Status422UnprocessableEntity)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable);

        if (core)
            route.AddOpenApiOperationTransformer((operation, _, _) =>
            {
                DescribeUpload(operation, format);
                return Task.CompletedTask;
            });
        return route;
    }

    private static void DescribeUpload(OpenApiOperation operation, NativeInputFormat format)
    {
        operation.Parameters ??= [];
        operation.Parameters.Add(new OpenApiParameter
        {
            Name = "X-Parquet-Schema",
            In = ParameterLocation.Header,
            Description = """Optional JSON object mapping column names to types, for example {"amount":"DECIMAL(18,2)"}.""",
            Schema = new OpenApiSchema { Type = JsonSchemaType.String }
        });
        if (operation.Parameters.OfType<OpenApiParameter>().FirstOrDefault(p => p.Name == "level") is { } level)
            level.Description = "ZSTD compression level from 1 through 22. Defaults to 3.";

        var bytes = new OpenApiSchema { Type = JsonSchemaType.String, Format = "binary" };
        if (operation.Responses?["200"].Content is { } result)
            result[ParquetMediaType] = new OpenApiMediaType { Schema = bytes };
        if (operation.RequestBody?.Content is not { } content) return;

        if (format == NativeInputFormat.Json)
        {
            content["application/json"] = new OpenApiMediaType { Schema = new OpenApiSchema
            {
                Type = JsonSchemaType.Array,
                Items = new OpenApiSchema { Type = JsonSchemaType.Object }
            }};
            foreach (var type in new[] { "application/x-ndjson", "application/ndjson" })
                content[type] = new OpenApiMediaType { Schema = new OpenApiSchema { Type = JsonSchemaType.String } };
            return;
        }

        content["application/octet-stream"] = new OpenApiMediaType { Schema = bytes };
        if (format == NativeInputFormat.Csv)
        {
            content["text/csv"] = new OpenApiMediaType { Schema = bytes };
            content["multipart/form-data"] = new OpenApiMediaType { Schema = new OpenApiSchema
            {
                Type = JsonSchemaType.Object,
                Required = new HashSet<string> { "file" },
                Properties = new Dictionary<string, IOpenApiSchema> { ["file"] = bytes }
            }};
        }
    }

    private static async Task<IResult> ConvertAsync(HttpContext http, ConversionOptions options, ParquetConverter duck,
        RustParquetConverter rust, string engine, NativeInputFormat format, bool core, int level, ILogger logger)
    {
        var ct = http.RequestAborted;
        if (level is < 1 or > 22) return Results.BadRequest("ZSTD level must be 1 through 22.");
        if (!MediaTypeHeaderValue.TryParse(http.Request.ContentType, out var contentType))
            return Results.StatusCode(415);
        var media = contentType.MediaType.Value?.ToLowerInvariant();
        var multipart = core && media == "multipart/form-data" && format == NativeInputFormat.Csv;
        var supported = format switch
        {
            NativeInputFormat.Json => media is "application/json" or "application/x-ndjson" or "application/ndjson",
            NativeInputFormat.Csv => media == "text/csv" || multipart || (core && media == "application/octet-stream"),
            _ => media == "text/plain" || (core && media == "application/octet-stream")
        };
        if (!supported || (http.Request.Headers.ContentEncoding.Count > 0 &&
                !http.Request.Headers.ContentEncoding.ToString().Equals("identity", StringComparison.OrdinalIgnoreCase)) ||
            (core && contentType.Charset.HasValue &&
                !HeaderUtilities.RemoveQuotes(contentType.Charset).Equals("utf-8", StringComparison.OrdinalIgnoreCase)))
            return Results.StatusCode(415);

        var limit = options.EffectiveMaxJsonUploadBytes;
        if (http.Request.ContentLength > limit) return Results.StatusCode(413);
        if (http.Features.Get<IHttpMaxRequestBodySizeFeature>() is { IsReadOnly: false } feature)
            feature.MaxRequestBodySize = limit;
        var stem = Path.Combine(options.WorkDirectory, $"native-{Guid.NewGuid():N}");
        var input = stem + ".input";
        var output = stem + ".parquet";
        var ownsOutput = true;
        try
        {
            string? schemaText = null;
            Dictionary<string,string>? schema = null;
            if (http.Request.Headers.TryGetValue("X-Parquet-Schema", out var header))
            {
                schemaText = header.ToString();
                try { schema = JsonConvertEndpoint.ParseSchema(schemaText); }
                catch (JsonException) { return Results.BadRequest("Invalid X-Parquet-Schema."); }
            }

            var start = Stopwatch.GetTimestamp();
            var json = new JsonReadOptions(JsonInputFormat.Auto, schema);
            var prepareJson = engine == "duckdb" && format == NativeInputFormat.Json;
            long skipped = 0;
            if (prepareJson)
            {
                var detected = await JsonConvertEndpoint.DetectFormatAsync(http.Request.BodyReader, limit, ct);
                if (detected.Format is null) return Results.BadRequest("Empty input.");
                json = json with { Format = detected.Format.Value };
                skipped = detected.Whitespace;
            }

            using (var body = new JsonConvertEndpoint.SizeLimitedInput(http.Request.BodyReader.AsStream(leaveOpen: true), limit - skipped))
            await using (var spool = new FileStream(input, FileMode.CreateNew, FileAccess.Write, FileShare.None, 0, true))
            {
                if (prepareJson) json = await JsonConvertEndpoint.WriteUploadAsync(body, spool, json, ct);
                else if (multipart) await WriteCsvFormAsync(contentType, body, spool, ct);
                else if (engine == "duckdb" && format == NativeInputFormat.Base64Csv)
                    await Base64Csv.DecodeAsync(body, spool, ct);
                else await body.CopyToAsync(spool, 64 * 1024, ct);
                if (spool.Length == 0) return Results.BadRequest("Empty input.");
            }

            var upload = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
            var time = engine == "rust"
                ? await duck.RunInConversionSlotAsync(() => rust.ConvertAsync(input, output, format, schemaText, level, ct), ct)
                : await duck.ExportZstdAsync(SelectInput(input, format, json, schema), output, level, ct);
            if (time is not { } elapsed) return ConvertEndpoint.ServerBusy(http, "Conversion queue timed out.");
            var file = new FileStream(output, FileMode.Open, FileAccess.Read, FileShare.Read, 65536,
                FileOptions.Asynchronous | FileOptions.SequentialScan | FileOptions.DeleteOnClose);
            http.Response.RegisterForDispose(file);
            ownsOutput = false;
            http.Response.Headers.CacheControl = "no-store";
            http.Response.Headers["Server-Timing"] = FormattableString.Invariant(
                $"upload;dur={upload:F3}, queue;dur={elapsed.QueueWaitMs}, convert;dur={elapsed.ConversionMs}");
            return Results.File(file, ParquetMediaType, "converted.parquet");
        }
        catch (BadHttpRequestException ex) { return Results.StatusCode(ex.StatusCode); }
        catch (Exception ex) when (ct.IsCancellationRequested && ex is OperationCanceledException or IOException)
        { return Results.Empty; }
        catch (Exception ex) when (ex is JsonException or InvalidDataException or FormatException or DecoderFallbackException ||
                                   ex is DuckDBException de && !JsonConvertEndpoint.IsServerError(de))
        { return Results.Problem(statusCode: 422, title: "Invalid records or schema"); }
        finally
        {
            JsonConvertEndpoint.Delete(input, logger);
            if (ownsOutput) JsonConvertEndpoint.Delete(output, logger);
        }
    }

    private static async Task WriteCsvFormAsync(MediaTypeHeaderValue type, Stream body, Stream spool, CancellationToken ct)
    {
        var boundary = HeaderUtilities.RemoveQuotes(type.Boundary).Value;
        if (string.IsNullOrWhiteSpace(boundary) || boundary.Length > 70)
            throw new BadHttpRequestException("Invalid multipart boundary.");

        var reader = new MultipartReader(boundary, body);
        var section = await ReadMultipartAsync(new ValueTask<MultipartSection?>(reader.ReadNextSectionAsync(ct)));
        var file = section?.AsFileSection();
        if (file == null || !file.FileName.EndsWith(".csv", StringComparison.OrdinalIgnoreCase))
            throw new BadHttpRequestException("Supply one .csv file.");

        // Stream only the file content into the same spool used for raw CSV. Keep the
        // outer request size bound on the multipart headers, boundaries and payload.
        var buffer = ArrayPool<byte>.Shared.Rent(64 * 1024);
        try
        {
            int count;
            while ((count = await ReadMultipartAsync(section!.Body.ReadAsync(buffer.AsMemory(), ct))) > 0)
                await spool.WriteAsync(buffer.AsMemory(0, count), ct);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        if (await ReadMultipartAsync(new ValueTask<MultipartSection?>(reader.ReadNextSectionAsync(ct))) != null)
            throw new BadHttpRequestException("Supply exactly one .csv file.");
    }

    // MultipartReader reports incomplete boundaries as IOExceptions. Convert errors
    // reading the envelope into client errors while preserving 413 and disk-write failures.
    private static async ValueTask<T> ReadMultipartAsync<T>(ValueTask<T> pendingRead)
    {
        try { return await pendingRead; }
        catch (BadHttpRequestException) { throw; }
        catch (Exception ex) when (ex is InvalidDataException or IOException)
        {
            throw new BadHttpRequestException("Malformed multipart upload.", StatusCodes.Status400BadRequest, ex);
        }
    }

    private static string SelectInput(string path, NativeInputFormat format, JsonReadOptions json,
        Dictionary<string,string>? schema)
    {
        static string Literal(string text) => "'" + text.Replace("'", "''") + "'";
        static string Identifier(string text) => "\"" + text.Replace("\"", "\"\"") + "\"";
        if (format == NativeInputFormat.Json)
            return $"SELECT * FROM read_json({Literal(path)}, {json.BuildReaderOptions()})";
        if (schema != null && HeaderMatches(path, schema.Keys))
        {
            var layout = string.Join(", ", schema.Select(pair => $"{Literal(pair.Key)}: {Literal(pair.Value)}"));
            return $"SELECT * FROM read_csv({Literal(path)}, header=true, delim=',', auto_detect=false, columns={{{layout}}}, hive_partitioning=false)";
        }
        var types = schema == null ? "" : ", types={" +
            string.Join(", ", schema.Select(pair => $"{Literal(pair.Key)}: {Literal(pair.Value)}")) + "}";
        var columns = schema == null ? "*" : string.Join(", ", schema.Keys.Select(Identifier));
        return $"SELECT {columns} FROM read_csv({Literal(path)}, header=true, delim=',', hive_partitioning=false{types})";
    }

    // Only skip dialect/type inference for the simple, exact full-header case. Complex
    // quoted headers, reordered columns and projections still use DuckDB's named reader.
    private static bool HeaderMatches(string path, IEnumerable<string> names)
    {
        var header = string.Join(",", names);
        if (names.Any(name => name.IndexOfAny([',', '"', '\r', '\n']) >= 0)) return false;
        var expected = Encoding.UTF8.GetBytes(header);
        using var file = File.OpenRead(path);
        var bytes = new byte[expected.Length];
        if (file.Length < bytes.Length) return false;
        file.ReadExactly(bytes);
        if (!bytes.AsSpan().SequenceEqual(expected)) return false;
        var next = file.ReadByte();
        return next is -1 or '\n' || (next == '\r' && file.ReadByte() == '\n');
    }
}
