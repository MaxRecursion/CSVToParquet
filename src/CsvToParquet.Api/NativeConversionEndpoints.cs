using System.Buffers;
using System.Diagnostics;
using System.Globalization;
using System.IO.Compression;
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
/// the same routes under <c>/api/convert/c/</c> converted by the native C library.
/// </summary>
/// <remarks>
/// <para>CSV is converted while it is uploaded: the body is spooled to a memory-mapped file that a native session reads
/// as it grows, chunking, validating and type-checking it (and, with a known schema, encoding it) on the library's pool.
/// Once the last byte is in, a conversion slot is taken for what is left.</para>
/// <para>The Parquet file streams back from the moment the library knows it can no longer fail because of the data,
/// while later row groups are still being encoded; <c>keep=true</c> instead keeps it for range reads under
/// <c>/api/results/{id}</c>. Bodies may be compressed with <c>Content-Encoding: gzip</c>, <c>deflate</c> or <c>br</c>.
/// A CSV header seen before brings back the types last written for it (<see cref="SchemaCache"/>).</para>
/// </remarks>
internal static class NativeConversionEndpoints
{
    private const string ParquetMediaType = "application/vnd.apache.parquet";
    private const string SchemaHeader = "X-Parquet-Schema";
    private const string RowsHeader = "X-Parquet-Rows";
    private const string SchemaCacheHeader = "X-Parquet-Schema-Cache";
    private const string UncompressedLengthHeader = "X-Uncompressed-Length";
    private const int MaxSchemaHeaderLength = 8 * 1024;
    private const int SpoolBufferSize = 1024 * 1024;

    /// <summary>Bytes a CSV session is fed at a time while the upload arrives.</summary>
    private const long FeedStep = 1024 * 1024;

    /// <summary>Response headers a browser client (the Blazor app) may read when CORS is enabled.</summary>
    public static readonly string[] ExposedHeaders =
        [SchemaHeader, RowsHeader, SchemaCacheHeader, "Server-Timing", "Content-Disposition", "Location"];

    private const string TypesDescription = """
        Column types are inferred from every value in the file, and a column is only typed when every value converts without loss:
        integers with leading zeros or a leading `+` (ZIP codes, account and phone numbers) stay VARCHAR; plain decimals become
        DECIMAL(18,s) or DECIMAL(38,s) with the largest scale seen, so money is exact; integers beyond 64 bits become DECIMAL(38,0);
        only scientific notation produces DOUBLE; ISO dates and timestamps (with nanoseconds and UTC offsets) become DATE, TIMESTAMP,
        TIMESTAMP_NS or TIMESTAMPTZ, and anything ambiguous or invalid (`01/02/2025`, `2025-02-30`) stays VARCHAR.

        Send `X-Parquet-Schema` with a JSON object such as `{"id":"BIGINT","amount":"DECIMAL(18,2)"}` to choose the columns, their
        order and their types instead. Values are never rounded: one with more decimal places than its declared scale is a 422.
        The response's `X-Parquet-Schema` header carries the written schema in the same form, and `X-Parquet-Rows` the row count.

        The body may be compressed with `Content-Encoding: gzip`, `deflate` or `br` (in a browser, `CompressionStream`); send
        `X-Uncompressed-Length` with the original size if it is known. The Parquet file streams back while it is written.
        With `keep=true` the response is instead `201 Created` with a URL under `/api/results/` that serves the file with
        HTTP range requests for a while, so DuckDB-WASM can query it remotely without downloading it whole.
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

        MapConversion(app, "/api/convert/c/json-to-zstd-parquet", "c", NativeInputFormat.Json, core: true)
            .WithName("ConvertJsonToZstdParquetWithC").WithSummary("Convert JSON records to ZSTD Parquet with the C engine")
            .WithDescription("The JSON route, converted by the C library (`csvparquet`) instead of the Rust one: the same output types, values and error messages. Send an uncompressed UTF-8 JSON array of objects, or objects separated by whitespace such as newline-delimited JSON. Nested objects become STRUCT and arrays LIST columns; JSON strings are only ever converted to dates and timestamps.\n\n" + TypesDescription)
            .Accepts<Stream>("application/json", "application/x-ndjson", "application/ndjson");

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
            var slug = format.ToString().ToLowerInvariant();
            MapConversion(app, $"/api/convert/{engine}/{slug}-to-parquet", engine, format, core: false);
        }
    }

    private static RouteHandlerBuilder MapConversion(WebApplication app, string path, string engine,
        NativeInputFormat format, bool core)
    {
        var route = app.MapPost(path, (HttpContext http, ParquetConverter duck, RustParquetConverter rust, CParquetConverter c,
                SchemaCache cache, ResultStore results, IOptions<ConversionOptions> options, ILoggerFactory logs, int? level,
                string? delimiter, bool? keep) =>
                ConvertAsync(http, options.Value, duck, rust, c, cache, results, engine, format, core, level ?? 3, delimiter,
                    keep ?? false, logs.CreateLogger(typeof(NativeConversionEndpoints).FullName!)))
            .WithTags("ZSTD conversion")
            .RequireRateLimiting(ConvertEndpoint.RateLimiterPolicy)
            .RequireCors(CorsPolicy)
            .Produces<Stream>(StatusCodes.Status200OK, ParquetMediaType)
            .Produces<KeptResult>(StatusCodes.Status201Created)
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

    /// <summary>The body of a <c>keep=true</c> response.</summary>
    public sealed record KeptResult(string Id, string Url, long Rows, int RowGroups, long Bytes,
        IReadOnlyList<NativeColumn>? Columns, DateTimeOffset ExpiresAt);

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
        operation.Parameters.Add(new OpenApiParameter
        {
            Name = UncompressedLengthHeader,
            In = ParameterLocation.Header,
            Description = "Optional: the size of the body before Content-Encoding compression, if known. It sizes the conversion's work units and the disk-space check.",
            Schema = new OpenApiSchema { Type = JsonSchemaType.Integer, Format = "int64" }
        });
        foreach (var parameter in operation.Parameters.OfType<OpenApiParameter>())
        {
            parameter.Description = parameter.Name switch
            {
                "level" => "ZSTD compression level from 1 through 22. Defaults to 3.",
                "delimiter" => format == NativeInputFormat.Json
                    ? "Not used for JSON."
                    : "CSV field delimiter: one character such as ; or |, or tab. Defaults to a comma.",
                "keep" => "Keep the file under /api/results/ for range requests and answer 201 with its URL, instead of sending it.",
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
        RustParquetConverter rust, CParquetConverter c, SchemaCache cache, ResultStore results, string engine,
        NativeInputFormat format, bool core, int level, string? delimiterText, bool keep, ILogger logger)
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
        var encoding = ContentEncoding(http.Request);
        if (encoding is null || (engine == "duckdb" && encoding != "identity"))
            return Problem(415, "Unsupported content encoding",
                engine == "duckdb" ? "Send the body uncompressed." : "Send the body uncompressed, or with Content-Encoding gzip, deflate or br.");
        if (core && contentType.Charset.HasValue &&
            !HeaderUtilities.RemoveQuotes(contentType.Charset).Equals("utf-8", StringComparison.OrdinalIgnoreCase))
            return Problem(415, "Unsupported charset", "Send UTF-8.");

        var limit = options.EffectiveMaxNativeUploadBytes;
        var contentLength = http.Request.ContentLength;
        if (contentLength > limit)
            return Problem(413, "Upload too large", $"The maximum upload is {limit} bytes (Conversion:MaxNativeUploadBytes).");
        if (http.Features.Get<IHttpMaxRequestBodySizeFeature>() is { IsReadOnly: false } feature)
            feature.MaxRequestBodySize = limit;
        long? uncompressed = encoding == "identity" ? contentLength : null;
        if (encoding != "identity" && http.Request.Headers.TryGetValue(UncompressedLengthHeader, out var hint))
        {
            if (!long.TryParse(hint.ToString(), NumberStyles.None, CultureInfo.InvariantCulture, out var hinted))
                return Problem(400, "Invalid header", $"{UncompressedLengthHeader} must be a byte count.");
            uncompressed = hinted;
        }
        if (uncompressed > limit)
            return Problem(413, "Upload too large", $"The maximum upload is {limit} bytes (Conversion:MaxNativeUploadBytes).");

        // The upload and the Parquet (smaller than the upload for any realistic data) share the WorkDirectory drive.
        if (uncompressed is long length &&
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

        try
        {
            if (engine == "duckdb")
                return await DuckDbAsync(http, options, duck, results, format, multipart, contentType, schema, level, keep, limit, logger);

            using var body = OpenBody(http, encoding, limit);
            var expected = uncompressed is long known ? format == NativeInputFormat.Base64Csv ? known / 4 * 3 : known : 0;
            var job = new NativeJob(format, level, delimiter?[0] ?? ',', schema, expected);
            return await NativeAsync(http, options, duck, engine == "c" ? c : rust, cache, results, job, body,
                multipart ? contentType : null, keep, logger);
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
        catch (ServerBusyException)
        {
            return ConvertEndpoint.ServerBusy(http,
                $"All {options.EffectiveMaxConcurrentConversions} conversion slots were busy for {options.ConversionQueueTimeoutSeconds} seconds.");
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
    }

    /// <summary>The request's single content coding (identity, gzip, deflate or br), or null when unsupported.</summary>
    private static string? ContentEncoding(HttpRequest request)
    {
        var values = request.Headers.ContentEncoding;
        if (values.Count == 0) return "identity";
        var codings = values.SelectMany(v => (v ?? "").Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries))
            .Select(v => v.ToLowerInvariant()).Where(v => v != "identity").ToList();
        return codings.Count switch
        {
            0 => "identity",
            1 when codings[0] is "gzip" or "x-gzip" => "gzip",
            1 when codings[0] is "deflate" or "br" => codings[0],
            _ => null
        };
    }

    /// <summary>The body, decompressed, with the upload limit applied before and after decompression.</summary>
    private static Stream OpenBody(HttpContext http, string encoding, long limit)
    {
        var raw = new JsonConvertEndpoint.SizeLimitedInput(http.Request.BodyReader.AsStream(leaveOpen: true), limit);
        if (encoding == "identity") return raw;
        // The decompressors read their source a few kilobytes at a time; a large buffer makes that 20% faster.
        var compressed = new BufferedStream(raw, SpoolBufferSize);
        Stream decoded = encoding switch
        {
            "gzip" => new GZipStream(compressed, CompressionMode.Decompress),
            "deflate" => new ZLibStream(compressed, CompressionMode.Decompress),
            _ => new BrotliStream(compressed, CompressionMode.Decompress)
        };
        return new DecodedInput(new JsonConvertEndpoint.SizeLimitedInput(decoded, limit), encoding);
    }

    /// <summary>Reports corrupt compressed data as a 400 rather than a conversion error.</summary>
    private sealed class DecodedInput(Stream source, string encoding) : Stream
    {
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken ct = default)
        {
            try { return await source.ReadAsync(buffer, ct); }
            catch (InvalidDataException ex)
            {
                throw new BadHttpRequestException($"The request body is not valid {encoding} data: {ex.Message}", 400, ex);
            }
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

    /// <summary>What a native conversion needs to know about the request.</summary>
    private sealed record NativeJob(NativeInputFormat Format, int Level, char Delimiter, Dictionary<string, string>? Schema,
        long ExpectedLength);

    /// <summary>How a native conversion ended.</summary>
    private sealed record NativeRun(NativeConversionResult Result, ConversionTimings Timings, long SlotAt);

    /// <summary>Converts with a native library while the upload arrives, and streams or keeps the result.</summary>
    private static async Task<IResult> NativeAsync(HttpContext http, ConversionOptions options, ParquetConverter slots,
        INativeEngine engine, SchemaCache cache, ResultStore results, NativeJob job, Stream body,
        MediaTypeHeaderValue? multipart, bool keep, ILogger logger)
    {
        var ct = http.RequestAborted;
        var stem = Path.Combine(options.WorkDirectory, $"native-{Guid.NewGuid():N}");
        var start = Stopwatch.GetTimestamp();
        UploadSpool? spool = null;
        ParquetOutputFile? output = null;
        Task<NativeRun>? run = null;
        try
        {
            spool = new UploadSpool(stem + ".input", job.ExpectedLength);
            output = new ParquetOutputFile(stem + ".parquet");
            var (spooled, written) = (spool, output);
            run = Task.Factory.StartNew(
                () => job.Format == NativeInputFormat.Json
                    ? RunJson(engine, spooled, written, slots, job, ct)
                    : RunCsv(engine, spooled, written, slots, cache, job, ct),
                CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

            try
            {
                if (multipart is not null) await WriteCsvFormAsync(multipart, body, spool.Writer, ct);
                else if (job.Format == NativeInputFormat.Base64Csv) await Base64Csv.DecodeAsync(body, spool.Writer, ct);
                else await body.CopyToAsync(spool.Writer, SpoolBufferSize, ct);
            }
            catch (SpoolStoppedException)
            {
                // The conversion failed while the upload arrived, and its failure is final (a bad header, or invalid
                // UTF-8 with everything before it checked): answer it without spooling the rest.
                var failure = await FailureOf(run);
                await DrainAsync(http);
                throw failure;
            }
            catch (Exception ex)
            {
                spool.Stop(ex);
                throw;
            }

            if (spool.Written == 0)
            {
                spool.Stop(new BadHttpRequestException("Empty request body"));
                return Problem(400, "Empty request body", "Send the file as the request body.");
            }

            var received = spool.Written;
            spool.Complete();
            var uploaded = Stopwatch.GetTimestamp();
            await Task.WhenAny(output.Begun, run);
            if (!output.Begun.IsCompleted) await run; // it failed before it began: rethrows why

            if (keep)
            {
                var done = await run;
                var bytes = output.Length;
                var id = results.Keep(output);
                var path = results.PathOf(id)!;
                SetConversionHeaders(http, output, start, uploaded, done.SlotAt);
                logger.LogInformation(
                    "Converted {Route} with {Engine} and kept it as {Id}: {InputBytes} input bytes -> {ParquetBytes} Parquet bytes, {Rows} rows",
                    http.Request.Path.Value, engine.Name, id, received, bytes, done.Result.Rows);
                var url = $"{http.Request.PathBase}{ResultStore.Route}/{id}";
                return Results.Created(url, new KeptResult(id, url, done.Result.Rows, done.Result.RowGroups, bytes,
                    output.Columns, results.ExpiresAt(path)));
            }

            SetConversionHeaders(http, output, start, uploaded, null);
            http.Response.StatusCode = StatusCodes.Status200OK;
            http.Response.ContentType = ParquetMediaType;
            http.Response.Headers.ContentDisposition = "attachment; filename=converted.parquet";
            try
            {
                await output.CopyToAsync(http.Response.Body, ct);
                var done = await run;
                logger.LogInformation(
                    "Converted {Route} with {Engine}: {InputBytes} input bytes -> {ParquetBytes} Parquet bytes, {Rows} rows, upload {UploadMs:F0} ms, queued {QueueMs} ms, conversion {ConversionMs} ms",
                    http.Request.Path.Value, engine.Name, received, output.Length, done.Result.Rows,
                    Stopwatch.GetElapsedTime(start, uploaded).TotalMilliseconds, done.Timings.QueueWaitMs, done.Timings.ConversionMs);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                // The status line and part of the file are sent: only a broken connection tells the client it failed.
                logger.LogError(ex, "Conversion on {Route} failed after its response began", http.Request.Path.Value);
                http.Abort();
            }

            return Results.Empty;
        }
        finally
        {
            if (run is not null)
            {
                // The session reads the spool until it is closed, so the spool outlives it.
                spool?.Stop(new OperationCanceledException());
                try { await run; }
                catch (Exception) { /* reported above, or the request was abandoned */ }
            }

            spool?.Dispose();
            output?.Dispose();
        }
    }

    private static async Task<Exception> FailureOf(Task task)
    {
        try
        {
            await task;
            return new InvalidOperationException("The conversion stopped the upload without failing.");
        }
        catch (Exception ex)
        {
            return ex;
        }
    }

    /// <summary>
    /// After an early failure: an HTTP/1.x client reads the response only once its request is sent, so the rest of the
    /// body is read and dropped (without spooling it); HTTP/2 and later end the request stream instead.
    /// </summary>
    private static async Task DrainAsync(HttpContext http)
    {
        if (!HttpProtocol.IsHttp10(http.Request.Protocol) && !HttpProtocol.IsHttp11(http.Request.Protocol)) return;
        try
        {
            var reader = http.Request.BodyReader;
            while (true)
            {
                var read = await reader.ReadAsync(http.RequestAborted);
                reader.AdvanceTo(read.Buffer.End);
                if (read.IsCompleted) return;
            }
        }
        catch (Exception ex) when (ex is BadHttpRequestException or IOException or OperationCanceledException)
        {
            // over the size limit or gone: the server closes the connection after the response
        }
    }

    /// <summary>Rows, schema, schema-cache status and timings, known once the library has begun the file.</summary>
    private static void SetConversionHeaders(HttpContext http, ParquetOutputFile output, long start, long uploaded, long? slotAt)
    {
        var headers = http.Response.Headers;
        headers.CacheControl = "no-store";
        headers[RowsHeader] = output.Rows.ToString(CultureInfo.InvariantCulture);
        if (output.Columns is { } columns)
        {
            // The default encoder escapes non-ASCII and control characters, so the value is a valid header.
            var written = JsonSerializer.Serialize(columns.ToDictionary(column => column.Name, column => column.Type));
            if (written.Length <= MaxSchemaHeaderLength) headers[SchemaHeader] = written;
        }

        if (output.CacheStatus is { } status) headers[SchemaCacheHeader] = status;
        var queued = (slotAt ?? output.SlotAt) is var slot and > 0 ? Stopwatch.GetElapsedTime(uploaded, slot).TotalMilliseconds : 0;
        var converting = output.BegunAt > 0 && (slotAt ?? output.SlotAt) is > 0
            ? Stopwatch.GetElapsedTime(slotAt ?? output.SlotAt, output.BegunAt).TotalMilliseconds
            : 0;
        headers["Server-Timing"] = string.Create(CultureInfo.InvariantCulture,
            $"upload;dur={Stopwatch.GetElapsedTime(start, uploaded).TotalMilliseconds:F1}, queue;dur={queued:F1}, convert;dur={converting:F1}");
    }

    /// <summary>The CSV session: fed while the upload arrives, finished in a conversion slot.</summary>
    private static unsafe NativeRun RunCsv(INativeEngine engine, UploadSpool spool, ParquetOutputFile output,
        ParquetConverter slots, SchemaCache cache, NativeJob job, CancellationToken ct)
    {
        try
        {
            string? key = null;
            IReadOnlyList<NativeColumn>? guess = null;
            if (job.Schema is null && cache.Enabled)
            {
                for (long want = 64 * 1024; ; )
                {
                    var (pointer, length, complete) = spool.WaitForData(want, ct);
                    key = SchemaCache.KeyOf(spool.Bytes(pointer, length), job.Delimiter, complete, out var needMore);
                    if (!needMore) break;
                    want = Math.Max(length + 1, length * 2);
                }

                if (key is not null) guess = cache.Get(key);
            }

            output.Guess = guess;
            output.CacheKnown = key is not null;
            var schema = job.Schema?.ToList() ?? guess?.Select(c => KeyValuePair.Create(c.Name, c.Type)).ToList();
            var options = new CsvSessionOptions(job.Level, job.Delimiter, schema,
                job.Schema is null && guess is not null ? SchemaMode.Expected : SchemaMode.Exact, job.ExpectedLength);
            using var binding = new HostBinding(output, ct);
            using var session = engine.Open(options);
            long fed = 0;
            while (true)
            {
                var (pointer, length, complete) = spool.WaitForData(fed + FeedStep, ct);
                if (complete)
                {
                    NativeConversionResult? result = null;
                    var timings = slots.RunInConversionSlotAsync(() =>
                    {
                        output.SlotAt = Stopwatch.GetTimestamp();
                        result = session.Finish((byte*)pointer, (ulong)length, binding);
                        return Task.CompletedTask;
                    }, ct).GetAwaiter().GetResult() ?? throw new ServerBusyException();
                    if (key is not null && result!.Columns is { } columns) cache.Set(key, columns);
                    output.Complete();
                    return new NativeRun(result!, timings, output.SlotAt);
                }

                if (length > fed)
                {
                    session.Feed((byte*)pointer, (ulong)length, binding);
                    fed = length;
                }
            }
        }
        catch (Exception ex)
        {
            output.Fail(ex);
            spool.Stop(ex);
            throw;
        }
    }

    /// <summary>A JSON upload, converted once it is complete.</summary>
    private static unsafe NativeRun RunJson(INativeEngine engine, UploadSpool spool, ParquetOutputFile output,
        ParquetConverter slots, NativeJob job, CancellationToken ct)
    {
        try
        {
            var (pointer, length, _) = spool.WaitForData(long.MaxValue, ct);
            using var binding = new HostBinding(output, ct);
            NativeConversionResult? result = null;
            var timings = slots.RunInConversionSlotAsync(() =>
            {
                output.SlotAt = Stopwatch.GetTimestamp();
                result = engine.ConvertJson((byte*)pointer, (ulong)length, job.Level, job.Schema, binding);
                return Task.CompletedTask;
            }, ct).GetAwaiter().GetResult() ?? throw new ServerBusyException();
            output.Complete();
            return new NativeRun(result!, timings, output.SlotAt);
        }
        catch (Exception ex)
        {
            output.Fail(ex);
            spool.Stop(ex);
            throw;
        }
    }

    /// <summary>The DuckDB comparison routes: spool, convert from the file, send or keep the file.</summary>
    private static async Task<IResult> DuckDbAsync(HttpContext http, ConversionOptions options, ParquetConverter duck,
        ResultStore results, NativeInputFormat format, bool multipart, MediaTypeHeaderValue contentType,
        Dictionary<string, string>? schema, int level, bool keep, long limit, ILogger logger)
    {
        var ct = http.RequestAborted;
        var stem = Path.Combine(options.WorkDirectory, $"native-{Guid.NewGuid():N}");
        var input = stem + ".input";
        var output = stem + ".parquet";
        var ownsOutput = true;
        try
        {
            var start = Stopwatch.GetTimestamp();
            var json = new JsonReadOptions(JsonInputFormat.Auto, schema);
            var prepareJson = format == NativeInputFormat.Json;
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
                PreallocationSize = !multipart && format != NativeInputFormat.Base64Csv ? http.Request.ContentLength ?? 0 : 0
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
            var time = await duck.ExportZstdAsync(SelectInput(input, format, json, schema), output, level, ct);
            if (time is not { } elapsed)
                throw new ServerBusyException();

            var headers = http.Response.Headers;
            headers.CacheControl = "no-store";
            headers["Server-Timing"] = string.Create(CultureInfo.InvariantCulture,
                $"upload;dur={uploadMs:F1}, queue;dur={elapsed.QueueWaitMs}, convert;dur={elapsed.ConversionMs}");
            logger.LogInformation(
                "Converted {Route} with duckdb: {InputBytes} input bytes -> {ParquetBytes} Parquet bytes, upload {UploadMs:F0} ms, queued {QueueMs} ms, conversion {ConversionMs} ms",
                http.Request.Path.Value, received, new FileInfo(output).Length, uploadMs, elapsed.QueueWaitMs, elapsed.ConversionMs);
            if (keep)
            {
                Directory.CreateDirectory(results.Directory);
                var id = Convert.ToHexStringLower(System.Security.Cryptography.RandomNumberGenerator.GetBytes(16));
                var path = results.PathOf(id)!;
                File.Move(output, path);
                ownsOutput = false;
                var url = $"{http.Request.PathBase}{ResultStore.Route}/{id}";
                return Results.Created(url, new KeptResult(id, url, -1, -1, new FileInfo(path).Length, null, results.ExpiresAt(path)));
            }

            var file = new FileStream(output, FileMode.Open, FileAccess.Read, FileShare.Read, 0,
                FileOptions.Asynchronous | FileOptions.SequentialScan | FileOptions.DeleteOnClose);
            http.Response.RegisterForDispose(file);
            ownsOutput = false;
            return Results.File(file, ParquetMediaType, "converted.parquet");
        }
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

/// <summary>No conversion slot became free within <c>Conversion:ConversionQueueTimeoutSeconds</c>.</summary>
internal sealed class ServerBusyException() : Exception("All conversion slots are busy.");
