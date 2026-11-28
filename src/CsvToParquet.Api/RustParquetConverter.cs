using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Options;

namespace CsvToParquet.Api;

/// <summary>How an upload arrives over HTTP. Base64 CSV is decoded while it is spooled, so the native library only sees CSV or JSON.</summary>
internal enum NativeInputFormat { Json = 0, Csv = 1, Base64Csv = 2 }

/// <summary>A column of the written file, with its DuckDB type name.</summary>
public sealed record NativeColumn(string Name, string Type);

/// <summary>What the native converter wrote.</summary>
public sealed record NativeConversionResult(long Rows, int RowGroups, IReadOnlyList<NativeColumn> Columns);

/// <summary>A conversion the native library refused: 422 when the data cannot be converted, 400 when the options are unusable.</summary>
public sealed class NativeConversionException(int statusCode, string message) : Exception(message)
{
    public int StatusCode { get; } = statusCode;
}

/// <summary>
/// Calls the bundled Rust library (<c>native/finance-parquet</c>) that converts CSV and JSON files to ZSTD Parquet with
/// lossless whole-file type inference, parsing and encoding row groups in parallel on its own process-wide thread pool.
/// </summary>
/// <remarks>
/// The library is loaded once at start-up. A library built for another ABI version (for example a stale DLL left in the
/// IIS site folder) fails the start-up with a message naming the file, instead of crashing on the first request.
/// The library is never unloaded: a conversion that outlives the host's shutdown timeout must not call into freed code.
/// </remarks>
internal sealed unsafe class RustParquetConverter
{
    public const int ExpectedAbiVersion = 2;

    private readonly delegate* unmanaged[Cdecl]<byte*, byte*, int, byte*, delegate* unmanaged[Cdecl]<nint, int>, nint, byte*, nuint, int> _convert;

    public string LibraryPath { get; }

    public int Threads { get; }

    public RustParquetConverter(IOptions<ConversionOptions> options, IConfiguration configuration, ILogger<RustParquetConverter> logger)
    {
        var settings = options.Value;
        var candidates = Candidates(settings.NativeLibraryPath ?? configuration["NativeComparison:LibraryPath"]).ToList();
        LibraryPath = candidates.FirstOrDefault(File.Exists)
            ?? throw new InvalidOperationException(
                "The native Parquet library was not found. Deploy the whole publish folder, including runtimes/<rid>/native, " +
                "or set Conversion:NativeLibraryPath. Searched: " + string.Join("; ", candidates));

        var library = NativeLibrary.Load(LibraryPath);
        if (!NativeLibrary.TryGetExport(library, "fp_abi_version", out var versionExport))
        {
            throw new InvalidOperationException(
                $"The native Parquet library '{LibraryPath}' is an older build without fp_abi_version. Redeploy it from this build.");
        }

        var version = ((delegate* unmanaged[Cdecl]<int>)versionExport)();
        if (version != ExpectedAbiVersion)
        {
            throw new InvalidOperationException(
                $"The native Parquet library '{LibraryPath}' implements ABI version {version}, but this build needs {ExpectedAbiVersion}. Redeploy it from this build.");
        }

        _convert = (delegate* unmanaged[Cdecl]<byte*, byte*, int, byte*, delegate* unmanaged[Cdecl]<nint, int>, nint, byte*, nuint, int>)
            NativeLibrary.GetExport(library, "fp_convert_v2");
        var configure = (delegate* unmanaged[Cdecl]<int, int>)NativeLibrary.GetExport(library, "fp_configure");
        Threads = configure(settings.NativeThreads);
        logger.LogInformation("Native Parquet converter ready: {Path}, {Threads} worker threads", LibraryPath, Threads);
    }

    /// <summary>The configured path, else the bundled library for this OS and process architecture, else one beside the app.</summary>
    /// <remarks>
    /// The portable RID (win-x64, linux-x64, ...) is derived from the OS and architecture rather than taken from
    /// <see cref="RuntimeInformation.RuntimeIdentifier"/>, which is a distro-specific RID such as <c>ubuntu.24.04-x64</c>
    /// on Linux distributions' own .NET builds and would miss the bundled file.
    /// </remarks>
    private static IEnumerable<string> Candidates(string? configured)
    {
        if (!string.IsNullOrWhiteSpace(configured))
        {
            yield return Path.GetFullPath(configured, AppContext.BaseDirectory);
            yield break;
        }

        var file = OperatingSystem.IsWindows() ? "finance_parquet.dll"
            : OperatingSystem.IsMacOS() ? "libfinance_parquet.dylib"
            : "libfinance_parquet.so";
        var os = OperatingSystem.IsWindows() ? "win" : OperatingSystem.IsMacOS() ? "osx" : "linux";
        var arch = RuntimeInformation.ProcessArchitecture.ToString().ToLowerInvariant();
        var portable = $"{os}-{arch}";
        yield return Path.Combine(AppContext.BaseDirectory, "runtimes", portable, "native", file);
        if (!string.Equals(RuntimeInformation.RuntimeIdentifier, portable, StringComparison.OrdinalIgnoreCase))
        {
            yield return Path.Combine(AppContext.BaseDirectory, "runtimes", RuntimeInformation.RuntimeIdentifier, "native", file);
        }

        yield return Path.Combine(AppContext.BaseDirectory, file);
    }

    /// <summary>Converts <paramref name="input"/> (CSV or JSON) to a new ZSTD Parquet file at <paramref name="output"/>.</summary>
    /// <param name="optionsJson">The options object documented on <c>fp_convert_v2</c>, for example <c>{"zstdLevel":3}</c>.</param>
    /// <remarks>
    /// Runs on a thread of its own because the call blocks for the whole conversion; the conversion slots bound how many exist.
    /// The parallel work happens on the library's shared pool, so concurrent conversions share the CPU instead of oversubscribing it.
    /// </remarks>
    public Task<NativeConversionResult> ConvertAsync(string input, string output, NativeInputFormat format, string optionsJson,
        CancellationToken ct)
    {
        var nativeFormat = format == NativeInputFormat.Json ? 0 : 1;
        return Task.Factory.StartNew(() => Convert(input, output, nativeFormat, optionsJson, ct), ct,
            TaskCreationOptions.LongRunning, TaskScheduler.Default);
    }

    private NativeConversionResult Convert(string input, string output, int format, string optionsJson, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var message = new byte[64 * 1024];
        var handle = GCHandle.Alloc(ct);
        int status;
        try
        {
            fixed (byte* inputPath = Utf8(input))
            fixed (byte* outputPath = Utf8(output))
            fixed (byte* options = Utf8(optionsJson))
            fixed (byte* text = message)
            {
                status = _convert(inputPath, outputPath, format, options, &IsCancelled, GCHandle.ToIntPtr(handle), text, (nuint)message.Length);
            }
        }
        finally
        {
            handle.Free();
        }

        var length = Array.IndexOf(message, (byte)0);
        var detail = Encoding.UTF8.GetString(message, 0, length < 0 ? message.Length : length);
        return status switch
        {
            0 => ParseSummary(detail),
            1 => throw new NativeConversionException(StatusCodes.Status422UnprocessableEntity, detail),
            3 => throw new OperationCanceledException(ct),
            4 => throw new NativeConversionException(StatusCodes.Status400BadRequest, detail),
            _ => throw new IOException($"Native Parquet conversion failed ({status}): {detail}")
        };
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int IsCancelled(nint context) =>
        ((CancellationToken)GCHandle.FromIntPtr(context).Target!).IsCancellationRequested ? 1 : 0;

    private static byte[] Utf8(string value)
    {
        var bytes = new byte[Encoding.UTF8.GetByteCount(value) + 1];
        Encoding.UTF8.GetBytes(value, bytes);
        return bytes;
    }

    private static NativeConversionResult ParseSummary(string json)
    {
        using var document = JsonDocument.Parse(json);
        var root = document.RootElement;
        var columns = root.GetProperty("columns").EnumerateArray()
            .Select(c => new NativeColumn(c.GetProperty("name").GetString()!, c.GetProperty("type").GetString()!))
            .ToList();
        return new NativeConversionResult(root.GetProperty("rows").GetInt64(), root.GetProperty("rowGroups").GetInt32(), columns);
    }
}
