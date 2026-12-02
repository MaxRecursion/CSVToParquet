using System.Buffers;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Options;

namespace CsvToParquet.Api;

/// <summary>
/// Calls the bundled Rust library (<c>native/finance-parquet</c>) that converts CSV and JSON to ZSTD Parquet with
/// lossless whole-file type inference, parsing and encoding row groups in parallel on its own process-wide thread pool.
/// </summary>
/// <remarks>
/// CSV conversions are sessions fed while the upload arrives; JSON is converted once the upload is complete. The library
/// does no file I/O: the spooled upload is memory-mapped and the Parquet bytes come back through callbacks.
/// The library is loaded once at start-up. A library built for another ABI version (for example a stale DLL left in the
/// IIS site folder) fails the start-up with a message naming the file, instead of crashing on the first request.
/// The library is never unloaded: a conversion that outlives the host's shutdown timeout must not call into freed code.
/// </remarks>
internal sealed unsafe class RustParquetConverter : INativeEngine
{
    public const int ExpectedAbiVersion = 3;

    private readonly delegate* unmanaged[Cdecl]<byte*, ulong, int, byte*, NativeHost*, byte*, nuint, int> _convert;
    private readonly delegate* unmanaged[Cdecl]<byte*, nint*, byte*, nuint, int> _open;
    private readonly delegate* unmanaged[Cdecl]<nint, byte*, ulong, NativeHost*, byte*, nuint, int> _feed;
    private readonly delegate* unmanaged[Cdecl]<nint, byte*, ulong, NativeHost*, byte*, nuint, int> _finish;
    private readonly delegate* unmanaged[Cdecl]<nint, void> _close;

    public string Name => "rust";

    public string LibraryPath { get; }

    public int Threads { get; }

    public RustParquetConverter(IOptions<ConversionOptions> options, IConfiguration configuration, ILogger<RustParquetConverter> logger)
    {
        var settings = options.Value;
        var candidates = NativeLibraryLocator.Candidates(
            settings.NativeLibraryPath ?? configuration["NativeComparison:LibraryPath"], "finance_parquet").ToList();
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

        _convert = (delegate* unmanaged[Cdecl]<byte*, ulong, int, byte*, NativeHost*, byte*, nuint, int>)
            NativeLibrary.GetExport(library, "fp_convert_v3");
        _open = (delegate* unmanaged[Cdecl]<byte*, nint*, byte*, nuint, int>)NativeLibrary.GetExport(library, "fp_session_open");
        _feed = (delegate* unmanaged[Cdecl]<nint, byte*, ulong, NativeHost*, byte*, nuint, int>)
            NativeLibrary.GetExport(library, "fp_session_feed");
        _finish = (delegate* unmanaged[Cdecl]<nint, byte*, ulong, NativeHost*, byte*, nuint, int>)
            NativeLibrary.GetExport(library, "fp_session_finish");
        _close = (delegate* unmanaged[Cdecl]<nint, void>)NativeLibrary.GetExport(library, "fp_session_close");
        var configure = (delegate* unmanaged[Cdecl]<int, int>)NativeLibrary.GetExport(library, "fp_configure");
        Threads = configure(settings.NativeThreads);
        logger.LogInformation("Native Parquet converter ready: {Path}, {Threads} worker threads", LibraryPath, Threads);
    }

    /// <summary>Opens a CSV session.</summary>
    /// <exception cref="NativeConversionException">400 for unusable options.</exception>
    public ICsvSession Open(CsvSessionOptions settings)
    {
        var message = new byte[NativeStatus.MessageCapacity];
        var options = NativeStatus.Utf8(OptionsJson(settings.Level, settings.Delimiter == ',' ? null : settings.Delimiter.ToString(),
            settings.Schema, settings.Mode, settings.ExpectedLength));
        nint session;
        int status;
        fixed (byte* json = options)
        fixed (byte* text = message)
            status = _open(json, &session, text, (nuint)message.Length);
        NativeStatus.ThrowIfFailed(status, NativeStatus.Text(message), null, "Native Parquet");
        return new Session(this, session, message);
    }

    /// <summary>Converts a whole JSON upload held in memory, writing the Parquet file through <paramref name="host"/>.</summary>
    /// <remarks>Blocks for the whole conversion; call it on a thread of its own.</remarks>
    public NativeConversionResult ConvertJson(byte* data, ulong length, int level,
        IReadOnlyCollection<KeyValuePair<string, string>>? schema, HostBinding host)
    {
        var message = new byte[NativeStatus.MessageCapacity];
        var options = NativeStatus.Utf8(OptionsJson(level, null, schema, SchemaMode.Exact, 0));
        var native = host.Host;
        int status;
        fixed (byte* json = options)
        fixed (byte* text = message)
            status = _convert(data, length, (int)NativeInputFormat.Json, json, &native, text, (nuint)message.Length);
        var detail = NativeStatus.Text(message);
        NativeStatus.ThrowIfFailed(status, detail, host, "Native Parquet");
        return NativeConversionResult.Parse(detail);
    }

    private sealed class Session(RustParquetConverter library, nint handle, byte[] message) : ICsvSession
    {
        private nint _handle = handle;

        public void Feed(byte* data, ulong length, HostBinding host)
        {
            var native = host.Host;
            int status;
            fixed (byte* text = message)
                status = library._feed(Handle, data, length, &native, text, (nuint)message.Length);
            NativeStatus.ThrowIfFailed(status, NativeStatus.Text(message), host, "Native Parquet");
        }

        public NativeConversionResult Finish(byte* data, ulong length, HostBinding host)
        {
            var native = host.Host;
            int status;
            fixed (byte* text = message)
                status = library._finish(Handle, data, length, &native, text, (nuint)message.Length);
            var detail = NativeStatus.Text(message);
            NativeStatus.ThrowIfFailed(status, detail, host, "Native Parquet");
            return NativeConversionResult.Parse(detail);
        }

        private nint Handle => _handle != 0 ? _handle : throw new ObjectDisposedException(nameof(Session));

        /// <summary>Stops the session's tasks and releases it; never calls the host.</summary>
        public void Dispose()
        {
            var handle = Interlocked.Exchange(ref _handle, 0);
            if (handle != 0) library._close(handle);
        }
    }

    /// <summary>The library's options object, for example <c>{"zstdLevel":3,"schema":{"id":"BIGINT"}}</c>.</summary>
    internal static string OptionsJson(int level, string? delimiter, IReadOnlyCollection<KeyValuePair<string, string>>? schema,
        SchemaMode mode, long expectedLength)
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
                if (mode == SchemaMode.Expected) writer.WriteString("schemaMode", "expected");
            }
            if (expectedLength > 0) writer.WriteNumber("expectedLength", expectedLength);
            writer.WriteEndObject();
        }

        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }
}
