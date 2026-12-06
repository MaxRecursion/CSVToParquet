using System.Threading.RateLimiting;
using CsvToParquet;
using CsvToParquet.Api;
using Microsoft.Extensions.Hosting.WindowsServices;
using Microsoft.Extensions.Options;

var builder = WebApplication.CreateBuilder(new WebApplicationOptions
{
    Args = args,
    // As a Windows Service the working directory is System32; pin the content root to the app folder.
    ContentRootPath = WindowsServiceHelpers.IsWindowsService() ? AppContext.BaseDirectory : default
});
builder.Host.UseWindowsService(); // no-op unless started by the Service Control Manager

builder.Services.Configure<ConversionOptions>(builder.Configuration.GetSection(ConversionOptions.SectionName));
builder.Services.AddSingleton<ParquetConverter>();
builder.Services.AddSingleton(services =>
{
    var settings = services.GetRequiredService<IOptions<ConversionOptions>>().Value;
    var path = settings.NativeLibraryPath ?? services.GetRequiredService<IConfiguration>()["NativeComparison:LibraryPath"];
    var engine = new RustParquetConverter(path, settings.NativeThreads, "Conversion:NativeLibraryPath");
    services.GetRequiredService<ILogger<RustParquetConverter>>().LogInformation(
        "Native Parquet converter ready: {Path}, {Threads} worker threads", engine.LibraryPath, engine.Threads);
    return engine;
});
builder.Services.AddSingleton(services =>
{
    var settings = services.GetRequiredService<IOptions<ConversionOptions>>().Value;
    var engine = new CParquetConverter(settings.CLibraryPath, settings.NativeThreads, "Conversion:CLibraryPath");
    services.GetRequiredService<ILogger<CParquetConverter>>().LogInformation(
        "C Parquet converter ready: {Path}, {Threads} worker threads", engine.LibraryPath, engine.Threads);
    return engine;
});
builder.Services.AddSingleton<SchemaCache>();
builder.Services.AddSingleton<ResultStore>();
builder.Services.AddHostedService<ResultCleanup>();
builder.Services.AddSingleton<FinancialParquetSource>();
builder.Services.AddOpenApi();

// Admission control for parallel requests: at most MaxConcurrentRequests are in flight, the next
// MaxQueuedRequests wait, and anything beyond that is rejected with 503 instead of piling onto the disk.
builder.Services.AddRateLimiter(limiter =>
{
    limiter.OnRejected = async (context, ct) =>
    {
        var options = Options(context.HttpContext);
        await ConvertEndpoint.ServerBusy(context.HttpContext,
                $"The server already has {options.MaxConcurrentRequests} requests converting and "
                + $"{options.EffectiveMaxQueuedRequests} queued. Retry later or raise Conversion:MaxConcurrentRequests.")
            .ExecuteAsync(context.HttpContext);
    };

    // One partition for the whole endpoint, built from the options the first request sees.
    limiter.AddPolicy(ConvertEndpoint.RateLimiterPolicy, context =>
    {
        var options = Options(context);
        return options.MaxConcurrentRequests > 0
            ? RateLimitPartition.GetConcurrencyLimiter(ConvertEndpoint.RateLimiterPolicy, _ => new ConcurrencyLimiterOptions
            {
                PermitLimit = options.MaxConcurrentRequests,
                QueueLimit = options.EffectiveMaxQueuedRequests,
                QueueProcessingOrder = QueueProcessingOrder.OldestFirst
            })
            : RateLimitPartition.GetNoLimiter(ConvertEndpoint.RateLimiterPolicy);
    });

    static ConversionOptions Options(HttpContext context) =>
        context.RequestServices.GetRequiredService<IOptions<ConversionOptions>>().Value;
});

// Lets a browser app on another origin (such as the Blazor WebAssembly client) call the conversion routes and read the
// X-Parquet-* headers. Without Cors:AllowedOrigins the policy allows no origin, so no CORS headers are sent.
var corsOrigins = builder.Configuration.GetSection("Cors:AllowedOrigins").Get<string[]>() ?? [];
builder.Services.AddCors(cors =>
{
    cors.AddPolicy(NativeConversionEndpoints.CorsPolicy, policy =>
    {
        if (corsOrigins.Length > 0)
        {
            policy.WithOrigins(corsOrigins).WithMethods("POST").AllowAnyHeader()
                .WithExposedHeaders(NativeConversionEndpoints.ExposedHeaders);
        }
    });
    // Kept results are read with range requests, for example by DuckDB-WASM in the browser.
    cors.AddPolicy(ResultStore.CorsPolicy, policy =>
    {
        if (corsOrigins.Length > 0)
        {
            policy.WithOrigins(corsOrigins).WithMethods("GET", "HEAD", "DELETE").AllowAnyHeader()
                .WithExposedHeaders(ResultStore.ExposedHeaders);
        }
    });
});

// Enable this explicitly when running the synthetic benchmark, including a local Release build.
if (builder.Configuration.GetValue<bool>("Benchmark:Enabled"))
{
    builder.WebHost.UseStaticWebAssets();
}

var app = builder.Build();

PrepareWorkDirectory(app.Services.GetRequiredService<IOptions<ConversionOptions>>().Value.WorkDirectory, app.Logger);

// Opens the shared DuckDB instance now, so the first request does not pay for it and a bad setting fails at start-up.
_ = app.Services.GetRequiredService<ParquetConverter>();

// Loads the native converters now: a missing or stale library (wrong ABI version) fails the start-up, not a request.
_ = app.Services.GetRequiredService<RustParquetConverter>();
_ = app.Services.GetRequiredService<CParquetConverter>();

app.UseCors();
app.UseRateLimiter();

// Internal tool: the OpenAPI document and Swagger UI are served in every environment.
app.MapOpenApi();
app.UseSwaggerUI(o => o.SwaggerEndpoint("/openapi/v1.json", "CSV to Parquet v1"));
app.MapGet("/", () => Results.Redirect("/swagger")).ExcludeFromDescription();

app.MapConvertEndpoint();
app.MapJsonConvertEndpoint();
app.MapZstdConversionEndpoints();
app.Services.GetRequiredService<ResultStore>().MapEndpoints(app);
if (app.Configuration.GetValue<bool>("NativeComparison:Enabled")) app.MapNativeComparison();

if (app.Configuration.GetValue<bool>("Benchmark:Enabled"))
{
    app.Use(async (http, next) =>
    {
        if (http.Request.Path.Equals("/benchmark", StringComparison.OrdinalIgnoreCase))
        {
            http.Response.Redirect($"{http.Request.PathBase}/benchmark/");
            return;
        }

        if (http.Request.Path.StartsWithSegments("/benchmark"))
        {
            http.Response.Headers["Cross-Origin-Opener-Policy"] = "same-origin";
            http.Response.Headers["Cross-Origin-Embedder-Policy"] = "require-corp";
        }
        await next(http);
    });
    // Asset endpoints negotiate the precompressed files. The file provider also covers
    // unlisted dashboard assets in published or development static-web-asset layouts.
    app.UseWhen(http => http.Request.Path.StartsWithSegments("/benchmark"), branch => branch.UseStaticFiles());
    app.MapStaticAssets();
    app.MapFallbackToFile("/benchmark/{*path:nonfile}", "benchmark/index.html");
    app.MapBenchmarkEndpoints();
}

app.Run();

// Fails fast unless the WorkDirectory is on a local, writable drive, then removes leftovers from crashes.
static void PrepareWorkDirectory(string workDirectory, ILogger logger)
{
    var fullPath = Path.GetFullPath(workDirectory);
    try
    {
        _ = new DriveInfo(Path.GetPathRoot(fullPath)!);
    }
    catch (Exception ex)
    {
        throw new InvalidOperationException($"Conversion:WorkDirectory '{fullPath}' must be on a local drive. {ex.Message}", ex);
    }

    try
    {
        Directory.CreateDirectory(fullPath);
        var probe = Path.Combine(fullPath, $"probe-{Guid.NewGuid():N}");
        File.WriteAllText(probe, string.Empty);
        File.Delete(probe);
    }
    catch (Exception ex)
    {
        throw new InvalidOperationException($"Conversion:WorkDirectory '{fullPath}' is not writable. {ex.Message}", ex);
    }

    var cutoff = DateTime.UtcNow.AddHours(-24);
    foreach (var entry in new DirectoryInfo(fullPath).EnumerateFileSystemInfos())
    {
        if (entry.LastWriteTimeUtc >= cutoff)
        {
            continue;
        }

        try
        {
            if (entry is DirectoryInfo directory)
            {
                directory.Delete(recursive: true);
            }
            else
            {
                entry.Delete();
            }

            logger.LogInformation("Removed stale work item {Path}", entry.FullName);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            logger.LogWarning(ex, "Could not remove stale work item {Path}", entry.FullName);
        }
    }

    logger.LogInformation("WorkDirectory: {Path}", fullPath);
}
