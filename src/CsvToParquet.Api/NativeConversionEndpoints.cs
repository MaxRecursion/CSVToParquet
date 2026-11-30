using System.Buffers;
using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.Json;
using DuckDB.NET.Data;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.WebUtilities;
using Microsoft.Extensions.Options;
using Microsoft.Net.Http.Headers;
using Microsoft.OpenApi;

namespace CsvToParquet.Api;

/// <summary>
/// The ZSTD Parquet routes: CSV (raw or a multipart file), Base64 CSV and JSON converted by the native Rust library, and
/// the same CSV and Base64 CSV routes under <c>/api/convert/c/</c> converted by the native C library.
/// </summary>
internal static class NativeConversionEndpoints
{
    private const string ParquetMediaType = "application/vnd.apache.parquet";
    private const string SchemaHeader = "X-Parquet-Schema";
    private const string RowsHeader = "X-Parquet-Rows";
    private const int MaxSchemaHeaderLength = 8 * 1024;
    private const int SpoolBufferSize = 1024 * 1024;

    /// <summary>Response headers a browser client (the Blazor app) may read when CORS is enabled.</summary>
    public static readonly string[] ExposedHeaders = [SchemaHeader, RowsHeader, "Server-Timing", "Content-Disposition"];

    private const string TypesDescription = """
        Column types are inferred from every value in the file, and a column is only typed when every value converts without loss:
        integers with leading zeros or a leading `+` (ZIP codes, account and phone numbers) stay VARCHAR; plain decimals become
        DECIMAL(18,s) or DECIMAL(38,s) with the largest scale seen, so money is exact; integers beyond 64 bits become DECIMAL(38,0);
        only scientific notation produces DOUBLE; ISO dates and timestamps (with nanoseconds and UTC offsets) become DATE, TIMESTAMP,
        TIMESTAMP_NS or TIMESTAMPTZ, and anything ambiguous or invalid (`01/02/2025`, `2025-02-30`) stays VARCHAR.

        Send `X-Parquet-Schema` with a JSON object such as `{"id":"BIGINT","amount":"DECIMAL(18,2)"}` to choose the columns, their
        order and their types instead. Values are never rounded: one with more decimal places than its declared scale is a 422.
        The response's `X-Parquet-Schema` header carries the written schema in the same form, and `X-Parquet-Rows` the row count.
        """;

    public static void MapZstdConversionEndpoints(this WebApplication app)
    {
        MapConversion(app, "/api/convert/base64-csv-to-zstd-parquet", "rust", NativeInputFormat.Base64Csv, core: true)
            .WithName("ConvertBase64CsvToZstdParquet").WithSummary("Convert Base64-encoded CSV to ZSTD Parquet")
            .WithDescription("Send the standard Base64 text of a UTF-8 CSV file, including its header. Whitespace and line breaks in the Base64 text are ignored. The body is decoded while it is received.\n\n" + TypesDescription)
            .Accepts<string>("text/plain", "application/octet-stream");

        MapConversion(app, "/api/convert/json-to-zstd-parquet", "rust", NativeInputFormat.Json, core: true)
            .WithName("ConvertJsonToZstdParquet").WithSummary("Convert JSON records to ZSTD Parquet")
            .WithDescription("Send an uncompressed UTF-8 JSON array of objects, or objects separated by whitespace such as newline-delimited JSON. Nested objects become STRUCT and arrays LIST columns; JSON strings are only ever converted to dates and timestamps.\n\n" + TypesDescription)
            .Accepts<Stream>("application/json", "application/x-ndjson", "application/ndjson");

        MapConversion(app, "/api/convert/csv-to-zstd-parquet", "rust", NativeInputFormat.Csv, core: true)
            .WithName("ConvertCsvToZstdParquet").WithSummary("Convert a CSV file to ZSTD Parquet")
            .WithDescription("Send UTF-8 CSV with a header row (RFC 4180 quoting), raw or as one .csv file in the multipart form field named file. Use `delimiter` for `;`, `|` or `tab`.\n\n" + TypesDescription)
            .Accepts<Stream>("multipart/form-data", "text/csv", "application/octet-stream");

        MapConversion(app, "/api/convert/c/base64-csv-to-zstd-parquet", "c", NativeInputFormat.Base64Csv, core: true)
            .WithName("ConvertBase64CsvToZstdParquetWithC").WithSummary("Convert Base64-encoded CSV to ZSTD Parquet with the C engine")
            .WithDescription("The Base64 CSV route, converted by the C library (`csvparquet`) instead of the Rust one: the same output types, values and error messages. The body is decoded while it is received.\n\n" + TypesDescription)
            .Accepts<string>("text/plain", "application/octet-stream");

        MapConversion(app, "/api/convert/c/csv-to-zstd-parquet", "c", NativeInputFormat.Csv, core: true)
            .WithName("ConvertCsvToZstdParquetWithC").WithSummary("Convert a CSV file to ZSTD Parquet with the C engine")
            .WithDescription("The CSV route, converted by the C library (`csvparquet`) instead of the Rust one: the same output types, values and error messages. Send UTF-8 CSV with a header row (RFC 4180 quoting), raw or as one .csv file in the multipart form field named file. Use `delimiter` for `;`, `|` or `tab`.\n\n" + TypesDescription)
            .Accepts<Stream>("multipart/form-data", "text/csv", "application/octet-stream");
    }

    /// <summary>Opt-in benchmark routes comparing the C and Rust libraries with DuckDB on the same uploads.</summary>
    public static void MapNativeComparison(this WebApplication app)
    {
        foreach (var engine in new[] { "duckdb", "rust", "c" })
        foreach (var format in Enum.GetValues<NativeInputFormat>())
        {
            if (engine == "c" && format == NativeInputFormat.Json) continue; // the C library converts CSV only
            var slug = format.ToString().ToLowerInvariant();
            MapConversion(app, $"/api/convert/{engine}/{slug}-to-parquet", engine, format, core: false);
        }
    }

    private static RouteHandlerBuilder MapConversion(WebApplication app, string path, string engine,
        NativeInputFormat format, bool core)
    {
        var route = app.MapPost(path, (HttpContext http, ParquetConverter duck, RustParquetConverter rust, CParquetConverter c,
                IOptions<ConversionOptions> options, ILoggerFactory logs, int? level, string? delimiter) =>
                ConvertAsync(http, options.Value, duck, rust, c, engine, format, core, level ?? 3, delimiter,
                    logs.CreateLogger(typeof(NativeConversionEndpoints).FullName!)))
            .WithTags("ZSTD conversion")
            .RequireRateLimiting(ConvertEndpoint.RateLimiterPolicy)
            .RequireCors(CorsPolicy)
            .Produces<Stream>(StatusCodes.Status200OK, ParquetMediaType)
            .ProducesProblem(StatusCodes.Status400BadRequest)
            .ProducesProblem(StatusCodes.Status413PayloadTooLarge)
            .ProducesProblem(StatusCodes.Status415UnsupportedMediaType)
            .ProducesProblem(StatusCodes.Status422UnprocessableEntity)
            .ProducesProblem(StatusCodes.Status500InternalServerError)
            .ProducesProblem(StatusCodes.Status503ServiceUnavailable)
            .ProducesProblem(StatusCodes.Status507InsufficientStorage);

        if (core)
            route.AddOpenApiOperationTransformer((operation, _, _) =>
            {
                DescribeUpload(operation, format);
                return Task.CompletedTask;
            });
        else
            route.ExcludeFromDescription();
        return route;
    }

    /// <summary>The CORS policy name; a no-op policy unless <c>Cors:AllowedOrigins</c> is configured.</summary>
    public const string CorsPolicy = "parquet-clients";

    private static void DescribeUpload(OpenApiOperation operation, NativeInputFormat format)
    {
        operation.Parameters ??= [];
        operation.Parameters.Add(new OpenApiParameter
        {
            Name = SchemaHeader,
            In = ParameterLocation.Header,
            Description = """Optional JSON object mapping column names to DuckDB types, for example {"id":"BIGINT","amount":"DECIMAL(18,2)"}. The output holds exactly these columns in this order.""",
            Schema = new OpenApiSchema { Type = JsonSchemaType.String }
        });
        foreach (var parameter in operation.Parameters.OfType<OpenApiParameter>())
        {
            parameter.Description = parameter.Name switch
            {
                "level" => "ZSTD compression level from 1 through 22. Defaults to 3.",
                "delimiter" => format == NativeInputFormat.Json
                    ? "Not used for JSON."
                    : "CSV field delimiter: one character such as ; or |, or tab. Defaults to a comma.",
                _ => parameter.Description
            };
        }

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

    private static IResult Problem(int status, string title, string? detail = null) =>
        Results.Problem(statusCode: status, title: title, detail: detail);

    private static async Task<IResult> ConvertAsync(HttpContext http, ConversionOptions options, ParquetConverter duck,
        RustParquetConverter rust, CParquetConverter c, string engine, NativeInputFormat format, bool core, int level,
        string? delimiterText, ILogger logger)
    {
        var ct = http.RequestAborted;
        if (level is < 1 or > 22) return Problem(400, "Invalid compression level", "level must be between 1 and 22.");

        string? delimiter = null;
        if (delimiterText is not null)
        {
            if (format == NativeInputFormat.Json || engine == "duckdb")
                return Problem(400, "Invalid option", "delimiter only applies to CSV uploads.");
            delimiter = delimiterText.Equals("tab", StringComparison.OrdinalIgnoreCase) || delimiterText == "\\t" ? "\t" : delimiterText;
            if (delimiter.Length != 1 || delimiter[0] > 127 || delimiter[0] is '"' or '\r' or '\n')
                return Problem(400, "Invalid option", "delimiter must be one ASCII character other than a quote or line break, or tab.");
        }

        if (!MediaTypeHeaderValue.TryParse(http.Request.ContentType, out var contentType))
            return Problem(415, "Unsupported content type", "Send a Content-Type header.");
        var media = contentType.MediaType.Value?.ToLowerInvariant();
        var multipart = core && media == "multipart/form-data" && format == NativeInputFormat.Csv;
        var supported = format switch
        {
            NativeInputFormat.Json => media is "application/json" or "application/x-ndjson" or "application/ndjson",
            NativeInputFormat.Csv => media == "text/csv" || multipart || (core && media == "application/octet-stream"),
            _ => media == "text/plain" || (core && media == "application/octet-stream")
        };
        if (!supported)
            return Problem(415, "Unsupported content type", $"This route does not accept {media}.");
        if (http.Request.Headers.ContentEncoding.Count > 0 &&
            !http.Request.Headers.ContentEncoding.ToString().Equals("identity", StringComparison.OrdinalIgnoreCase))
            return Problem(415, "Unsupported content encoding", "Send the body uncompressed.");
        if (core && contentType.Charset.HasValue &&
            !HeaderUtilities.RemoveQuotes(contentType.Charset).Equals("utf-8", StringComparison.OrdinalIgnoreCase))
            return Problem(415, "Unsupported charset", "Send UTF-8.");

        var limit = options.EffectiveMaxNativeUploadBytes;
        var contentLength = http.Request.ContentLength;
        if (contentLength > limit)
            return Problem(413, "Upload too large", $"The maximum upload is {limit} bytes (Conversion:MaxNativeUploadBytes).");
        if (http.Features.Get<IHttpMaxRequestBodySizeFeature>() is { IsReadOnly: false } feature)
            feature.MaxRequestBodySize = limit;

        // The upload and the Parquet (smaller than the upload for any realistic data) share the WorkDirectory drive.
        if (contentLength is long length &&
            new DriveInfo(Path.GetPathRoot(Path.GetFullPath(options.WorkDirectory))!).AvailableFreeSpace is var free && free < 2 * length)
            return Problem(507, "Insufficient storage",
                $"The server needs about {2 * length} bytes of free disk space to convert this upload but has {free}.");

        Dictionary<string, string>? schema = null;
        if (http.Request.Headers.TryGetValue(SchemaHeader, out var header))
        {
            try { schema = JsonConvertEndpoint.ParseSchema(header.ToString()); }
            catch (JsonException) { return Problem(400, "Invalid X-Parquet-Schema", "Send a JSON object mapping column names to DuckDB type names."); }

            // Both native libraries use these type rules, so a bad type is a 400 before the upload is read.
            if (engine != "duckdb")
            {
                try { _ = CParquetConverter.ParseSchema(schema); }
                catch (NativeConversionException ex) { return Problem(400, "Invalid conversion options", ex.Message); }
            }
        }

        var stem = Path.Combine(options.WorkDirectory, $"native-{Guid.NewGuid():N}");
        var input = stem + ".input";
        var output = stem + ".parquet";
        var ownsOutput = true;
        try
        {
            var start = Stopwatch.GetTimestamp();
            var json = new JsonReadOptions(JsonInputFormat.Auto, schema);
            var prepareJson = engine == "duckdb" && format == NativeInputFormat.Json;
            long skipped = 0;
            if (prepareJson)
            {
                var detected = await JsonConvertEndpoint.DetectFormatAsync(http.Request.BodyReader, limit, ct);
                if (detected.Format is null) return Problem(400, "Empty request body", "Send the records as the request body.");
                json = json with { Format = detected.Format.Value };
                skipped = detected.Whitespace;
            }

            long received;
            using (var body = new JsonConvertEndpoint.SizeLimitedInput(http.Request.BodyReader.AsStream(leaveOpen: true), limit - skipped))
            await using (var spool = new FileStream(input, new FileStreamOptions
            {
                Mode = FileMode.CreateNew,
                Access = FileAccess.Write,
                Options = FileOptions.Asynchronous,
                BufferSize = 0,
                PreallocationSize = !multipart && format != NativeInputFormat.Base64Csv ? contentLength ?? 0 : 0
            }))
            {
                if (prepareJson) json = await JsonConvertEndpoint.WriteUploadAsync(body, spool, json, ct);
                else if (multipart) await WriteCsvFormAsync(contentType, body, spool, ct);
                else if (format == NativeInputFormat.Base64Csv) await Base64Csv.DecodeAsync(body, spool, ct);
                else await body.CopyToAsync(spool, SpoolBufferSize, ct);
                received = spool.Length;
            }

            if (received == 0) return Problem(400, "Empty request body", "Send the file as the request body.");
            var uploadMs = Stopwatch.GetElapsedTime(start).TotalMilliseconds;

            NativeConversionResult? result = null;
            var time = engine switch
            {
                "rust" => await duck.RunInConversionSlotAsync(async () =>
                    result = await rust.ConvertAsync(input, output, format, NativeOptions(level, delimiter, schema), ct), ct),
                "c" => await duck.RunInConversionSlotAsync(async () =>
                    result = await c.ConvertAsync(input, output, level, delimiter, schema, ct), ct),
                _ => await duck.ExportZstdAsync(SelectInput(input, format, json, schema), output, level, ct)
            };
            if (time is not { } elapsed)
                return ConvertEndpoint.ServerBusy(http,
                    $"All {options.EffectiveMaxConcurrentConversions} conversion slots were busy for {options.ConversionQueueTimeoutSeconds} seconds.");

            var file = new FileStream(output, FileMode.Open, FileAccess.Read, FileShare.Read, 0,
                FileOptions.Asynchronous | FileOptions.SequentialScan | FileOptions.DeleteOnClose);
            http.Response.RegisterForDispose(file);
            ownsOutput = false;
            var headers = http.Response.Headers;
            headers.CacheControl = "no-store";
            headers["Server-Timing"] = string.Create(CultureInfo.InvariantCulture,
                $"upload;dur={uploadMs:F1}, queue;dur={elapsed.QueueWaitMs}, convert;dur={elapsed.ConversionMs}");
            if (result is not null)
            {
                headers[RowsHeader] = result.Rows.ToString(CultureInfo.InvariantCulture);
                // The default encoder escapes non-ASCII and control characters, so the value is a valid header.
                var written = result.Columns is { } columns
                    ? JsonSerializer.Serialize(columns.ToDictionary(column => column.Name, column => column.Type))
                    : null;
                if (written is { Length: <= MaxSchemaHeaderLength }) headers[SchemaHeader] = written;
            }

            logger.LogInformation(
                "Converted {Route} with {Engine}: {InputBytes} input bytes -> {ParquetBytes} Parquet bytes, {Rows} rows, upload {UploadMs:F0} ms, queued {QueueMs} ms, conversion {ConversionMs} ms",
                http.Request.Path.Value, engine, received, file.Length, result?.Rows, uploadMs, elapsed.QueueWaitMs, elapsed.ConversionMs);
            return Results.File(file, ParquetMediaType, "converted.parquet");
        }
        catch (Exception ex) when (ct.IsCancellationRequested && ex is OperationCanceledException or IOException)
        {
            return Results.Empty;
        }
        catch (BadHttpRequestException ex)
        {
            return ex.StatusCode == StatusCodes.Status413PayloadTooLarge
                ? Problem(413, "Upload too large", $"The maximum upload is {limit} bytes (Conversion:MaxNativeUploadBytes).")
                : Problem(ex.StatusCode, "Bad request", ex.Message);
        }
        catch (NativeConversionException ex)
        {
            logger.LogInformation("Rejected an upload to {Route}: {Message}", http.Request.Path.Value, ex.Message);
            return ex.StatusCode == StatusCodes.Status400BadRequest
                ? Problem(400, "Invalid conversion options", ex.Message)
                : Problem(422, "The upload could not be converted", ex.Message);
        }
        catch (FormatException ex) when (format == NativeInputFormat.Base64Csv)
        {
            return Problem(422, "Invalid Base64", ex.Message);
        }
        catch (Exception ex) when (ex is JsonException or InvalidDataException or DecoderFallbackException ||
                                   ex is DuckDBException de && !JsonConvertEndpoint.IsServerError(de))
        {
            return Problem(422, "The upload could not be converted", ex.Message);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or DuckDBException)
        {
            logger.LogError(ex, "Conversion on {Route} failed on the server", http.Request.Path.Value);
            return Problem(500, "Conversion failed on the server", ex.Message);
        }
        finally
        {
            JsonConvertEndpoint.Delete(input, logger);
            if (ownsOutput) JsonConvertEndpoint.Delete(output, logger);
        }
    }

    /// <summary>The options object for <c>fp_convert_v2</c>.</summary>
    internal static string NativeOptions(int level, string? delimiter, IReadOnlyDictionary<string, string>? schema)
    {
        var buffer = new ArrayBufferWriter<byte>(256);
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            writer.WriteNumber("zstdLevel", level);
            if (delimiter is not null) writer.WriteString("delimiter", delimiter);
            if (schema is not null)
            {
                writer.WriteStartObject("schema");
                foreach (var (name, type) in schema) writer.WriteString(name, type);
                writer.WriteEndObject();
            }
            writer.WriteEndObject();
        }

        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    private static async Task WriteCsvFormAsync(MediaTypeHeaderValue type, Stream body, Stream spool, CancellationToken ct)
    {
        var boundary = HeaderUtilities.RemoveQuotes(type.Boundary).Value;
        if (string.IsNullOrWhiteSpace(boundary) || boundary.Length > 70)
            throw new BadHttpRequestException("Invalid multipart boundary.");

        var reader = new MultipartReader(boundary, body) { BodyLengthLimit = null };
        var section = await ReadMultipartAsync(new ValueTask<MultipartSection?>(reader.ReadNextSectionAsync(ct)));
        var file = section?.AsFileSection();
        if (file == null || !file.FileName.EndsWith(".csv", StringComparison.OrdinalIgnoreCase))
            throw new BadHttpRequestException("Supply one .csv file in the form field named file.");

        // Stream only the file content into the same spool used for raw CSV. The outer request size bound still covers
        // the multipart headers, boundaries and payload.
        var buffer = ArrayPool<byte>.Shared.Rent(SpoolBufferSize);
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

    // MultipartReader reports incomplete boundaries as IOExceptions. Convert errors reading the envelope into client
    // errors while preserving 413 and disk-write failures.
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
        Dictionary<string, string>? schema)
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
        return $"SELECT {columns} FROM read_csv({Literal(path)}, header=true, delim=',', sample_size=-1, hive_partitioning=false{types})";
    }

    // Only skip dialect/type inference for the simple, exact full-header case. Complex quoted headers, reordered columns
    // and projections still use DuckDB's named reader.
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
