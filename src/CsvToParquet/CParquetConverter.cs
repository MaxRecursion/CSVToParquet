using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;

namespace CsvToParquet;

/// <summary>
/// Calls the bundled C library (<c>native/csv-parquet-c</c>, <c>csvparquet.dll</c>) that converts CSV and JSON to ZSTD
/// Parquet with the same lossless whole-file type inference, nested types, error messages and schema rules as the Rust
/// library.
/// </summary>
/// <remarks>
/// <para>Conversions are sessions fed while the upload arrives: the library chunks, validates and type-checks what
/// has arrived (and with a known or remembered schema builds row groups) on its pool, and finishes once the last byte is
/// in. The library does no file I/O: the spooled upload is memory-mapped, and the Parquet bytes come back through
/// callbacks. It never terminates the process: every failure, out-of-memory included, comes back as a status code and a
/// message.</para>
/// <para>Every conversion runs on the library's one process-wide worker pool, started here with the constructor's
/// worker count (0 = one per logical processor, in every processor group on Windows).</para>
/// <para>The library is loaded once at start-up, and a missing library or one built for another ABI version fails the
/// start-up. It is never unloaded, so a conversion that outlives the host's shutdown timeout never calls freed code.</para>
/// </remarks>
internal sealed unsafe class CParquetConverter : INativeEngine
{
    public const int ExpectedAbiVersion = 5;

    /// <summary><c>cp_column_spec</c></summary>
    [StructLayout(LayoutKind.Sequential)]
    internal struct ColumnSpec
    {
        public byte* Name;
        public int Kind;
        public int Precision;
        public int Scale;
        public int Reserved;
        public byte* Type; // JSON: the type by name, nested ones included; Kind, Precision and Scale are then ignored
    }

    /// <summary><c>cp_options</c></summary>
    [StructLayout(LayoutKind.Sequential)]
    internal struct Options
    {
        public int StructSize;
        public int ZstdLevel;
        public int Delimiter;
        public int Threads;
        public long MaxRowGroupRows;
        public int SchemaCount;
        public int SchemaMode;
        public ColumnSpec* Schema;
        public long ExpectedLength;
        public int Format; // CP_FORMAT_CSV 0 or CP_FORMAT_JSON 1 (cp_session_open)
        public int Reserved;
    }

    /// <summary>The column kinds of <c>enum cp_kind</c>, by DuckDB type name.</summary>
    private static readonly Dictionary<string, int> Kinds = new(StringComparer.Ordinal)
    {
        ["VARCHAR"] = 1, ["TEXT"] = 1, ["STRING"] = 1, ["CHAR"] = 1, ["BPCHAR"] = 1,
        ["BOOLEAN"] = 2, ["BOOL"] = 2, ["LOGICAL"] = 2,
        ["TINYINT"] = 3, ["INT1"] = 3,
        ["SMALLINT"] = 4, ["INT2"] = 4, ["SHORT"] = 4,
        ["INTEGER"] = 5, ["INT"] = 5, ["INT4"] = 5, ["INT32"] = 5, ["SIGNED"] = 5,
        ["BIGINT"] = 6, ["INT8"] = 6, ["INT64"] = 6, ["LONG"] = 6,
        ["FLOAT"] = 7, ["REAL"] = 7, ["FLOAT4"] = 7,
        ["DOUBLE"] = 8, ["FLOAT8"] = 8,
        ["DATE"] = 10,
        ["TIMESTAMP"] = 11, ["DATETIME"] = 11, ["TIMESTAMP_US"] = 11,
        ["TIMESTAMP_NS"] = 12,
        ["TIMESTAMPTZ"] = 13, ["TIMESTAMP WITH TIME ZONE"] = 13,
        ["TIME"] = 14,
    };

    private const int DecimalKind = 9;

    private readonly delegate* unmanaged[Cdecl]<Options*, nint*, byte*, nuint, int> _open;
    private readonly delegate* unmanaged[Cdecl]<nint, byte*, ulong, NativeHost*, byte*, nuint, int> _feed;
    private readonly delegate* unmanaged[Cdecl]<nint, byte*, ulong, NativeHost*, byte*, nuint, int> _finish;
    private readonly delegate* unmanaged[Cdecl]<nint, void> _close;

    public string Name => "c";

    /// <summary>Workers in the library's shared pool.</summary>
    public int Threads { get; }

    public string LibraryPath { get; }

    /// <summary>Loads the library and starts its process-wide worker pool.</summary>
    /// <param name="libraryPath">The library file, absolute or relative to the app folder; null for the bundled one.</param>
    /// <param name="threads">Workers in the library's shared pool, 0 for one per logical processor. The pool is started
    /// once per process, by the first load.</param>
    /// <param name="setting">The host setting for <paramref name="libraryPath"/>, named when the library is missing.</param>
    public CParquetConverter(string? libraryPath, int threads, string? setting = null)
    {
        var library = NativeLibraryLocator.Load(libraryPath, "csvparquet", "The C Parquet library", setting, out var path);
        LibraryPath = path;
        if (!NativeLibrary.TryGetExport(library, "cp_abi_version", out var versionExport))
            throw new InvalidOperationException($"'{LibraryPath}' is not the C Parquet library: it has no cp_abi_version export.");

        var version = ((delegate* unmanaged[Cdecl]<int>)versionExport)();
        if (version != ExpectedAbiVersion)
        {
            throw new InvalidOperationException(
                $"The C Parquet library '{LibraryPath}' implements ABI version {version}, but this build needs {ExpectedAbiVersion}. Redeploy it from this build.");
        }

        _open = (delegate* unmanaged[Cdecl]<Options*, nint*, byte*, nuint, int>)NativeLibrary.GetExport(library, "cp_session_open");
        _feed = (delegate* unmanaged[Cdecl]<nint, byte*, ulong, NativeHost*, byte*, nuint, int>)NativeLibrary.GetExport(library, "cp_session_feed");
        _finish = (delegate* unmanaged[Cdecl]<nint, byte*, ulong, NativeHost*, byte*, nuint, int>)NativeLibrary.GetExport(library, "cp_session_finish");
        _close = (delegate* unmanaged[Cdecl]<nint, void>)NativeLibrary.GetExport(library, "cp_session_close");
        var configure = (delegate* unmanaged[Cdecl]<int, int>)NativeLibrary.GetExport(library, "cp_configure");
        Threads = configure(threads);
    }

    /// <summary>Opens a session. The schema is validated here, before any upload byte is read.</summary>
    /// <exception cref="NativeConversionException">400 for an unsupported type or an impossible DECIMAL.</exception>
    public INativeSession Open(SessionOptions settings)
    {
        var json = settings.Format == NativeInputFormat.Json;
        // remembered JSON types go by name (nested ones included); the library parses them, and ignores any it cannot
        using var schema = new PinnedSchema(settings.Schema, byName: json && settings.Mode == SchemaMode.Expected);
        var options = schema.Options(settings.Level, json ? '\0' : settings.Delimiter, settings.Mode, settings.ExpectedLength,
            json ? 1 : 0);
        var message = new byte[NativeStatus.MessageCapacity];
        nint session;
        int status;
        fixed (byte* text = message)
            status = _open(&options, &session, text, (nuint)message.Length);
        NativeStatus.ThrowIfFailed(status, NativeStatus.Text(message), null, "C Parquet");
        return new Session(this, session, message);
    }

    /// <summary>A schema as <c>cp_column_spec</c> entries, pinned (names included) until disposed. The library copies
    /// what it needs when the session opens.</summary>
    private sealed class PinnedSchema : IDisposable
    {
        private readonly List<GCHandle> _strings = [];
        private GCHandle _specs;

        /// <param name="schema">The columns and their DuckDB type names, or null for none.</param>
        /// <param name="byName">Pass each type as its name instead of parsing it here.</param>
        /// <exception cref="NativeConversionException">400 for an unsupported type or an impossible DECIMAL.</exception>
        public PinnedSchema(IReadOnlyCollection<KeyValuePair<string, string>>? schema, bool byName)
        {
            var native = new ColumnSpec[schema?.Count ?? 0];
            try
            {
                if (schema is not null && byName)
                {
                    var i = 0;
                    foreach (var (name, type) in schema)
                        native[i++] = new ColumnSpec { Name = Pin(NativeStatus.Utf8(name)), Type = Pin(NativeStatus.Utf8(type)) };
                }
                else if (schema is not null)
                {
                    var specs = ParseSchema(schema);
                    for (var i = 0; i < specs.Length; i++)
                    {
                        native[i] = new ColumnSpec
                        {
                            Name = Pin(specs[i].Name),
                            Kind = specs[i].Kind,
                            Precision = specs[i].Precision,
                            Scale = specs[i].Scale
                        };
                    }
                }

                _specs = GCHandle.Alloc(native, GCHandleType.Pinned);
            }
            catch
            {
                Dispose();
                throw;
            }

            Count = native.Length;
        }

        public int Count { get; }

        private byte* Pin(byte[] text)
        {
            var handle = GCHandle.Alloc(text, GCHandleType.Pinned);
            _strings.Add(handle);
            return (byte*)handle.AddrOfPinnedObject();
        }

        public Options Options(int level, char delimiter, SchemaMode mode, long expectedLength, int format) => new()
        {
            StructSize = sizeof(Options),
            ZstdLevel = level,
            Delimiter = delimiter,
            Threads = 0, // the whole shared pool
            SchemaCount = Count,
            SchemaMode = (int)mode,
            Schema = Count > 0 ? (ColumnSpec*)_specs.AddrOfPinnedObject() : null,
            ExpectedLength = Math.Max(expectedLength, 0),
            Format = format
        };

        public void Dispose()
        {
            foreach (var handle in _strings)
                if (handle.IsAllocated) handle.Free();
            if (_specs.IsAllocated) _specs.Free();
        }
    }

    private sealed class Session(CParquetConverter library, nint handle, byte[] message) : INativeSession
    {
        private nint _handle = handle;

        public void Feed(byte* data, ulong length, HostBinding host)
        {
            var native = host.Host;
            int status;
            fixed (byte* text = message)
                status = library._feed(Handle, data, length, &native, text, (nuint)message.Length);
            NativeStatus.ThrowIfFailed(status, NativeStatus.Text(message), host, "C Parquet");
        }

        public NativeConversionResult Finish(byte* data, ulong length, HostBinding host)
        {
            var native = host.Host;
            int status;
            fixed (byte* text = message)
                status = library._finish(Handle, data, length, &native, text, (nuint)message.Length);
            var detail = NativeStatus.Text(message);
            NativeStatus.ThrowIfFailed(status, detail, host, "C Parquet");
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

    /// <summary>Maps DuckDB type names to <c>cp_kind</c> values with the rules of the Rust library's <c>schema.rs</c>.</summary>
    /// <exception cref="NativeConversionException">400 for an unsupported type or an impossible DECIMAL.</exception>
    internal static (byte[] Name, int Kind, int Precision, int Scale)[] ParseSchema(
        IReadOnlyCollection<KeyValuePair<string, string>> schema)
    {
        if (schema.Count == 0) throw Options("the schema must name at least one column");
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var specs = new List<(byte[], int, int, int)>(schema.Count);
        foreach (var (name, type) in schema)
        {
            if (name.Length == 0) throw Options("schema column names cannot be empty");
            if (name.Contains('\0')) throw Options($"schema column {Quote(name)} contains a NUL character");
            if (!seen.Add(AsciiUpper(name)))
                throw Options($"schema column {Quote(name)} is repeated (DuckDB column names are case-insensitive)");
            var parsed = ParseType(type);
            if (parsed.Error is not null) throw Options($"schema column {Quote(name)}: {parsed.Error}");
            var utf8 = new byte[Encoding.UTF8.GetByteCount(name) + 1];
            Encoding.UTF8.GetBytes(name, utf8);
            specs.Add((utf8, parsed.Kind, parsed.Precision, parsed.Scale));
        }

        return [.. specs];

        static NativeConversionException Options(string message) => new(NativeConversionException.InvalidOptions, message);
    }

    private static (int Kind, int Precision, int Scale, string? Error) ParseType(string text)
    {
        var normalized = AsciiUpper(string.Join(' ', text.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries)));
        if (Kinds.TryGetValue(normalized, out var kind)) return (kind, 0, 0, null);
        if (normalized is "DECIMAL" or "NUMERIC") return (DecimalKind, 18, 3, null);

        var inner = normalized.StartsWith("DECIMAL(", StringComparison.Ordinal) ? normalized[8..]
            : normalized.StartsWith("NUMERIC(", StringComparison.Ordinal) ? normalized[8..]
            : null;
        if (inner is null || !inner.EndsWith(')')) return (0, 0, 0, $"unsupported type {Quote(text)}");
        inner = inner[..^1];
        var comma = inner.IndexOf(',');
        var (precisionText, scaleText) = comma < 0 ? (inner, "0") : (inner[..comma], inner[(comma + 1)..]);
        if (!int.TryParse(precisionText.Trim(), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var precision) ||
            precision is < 0 or > byte.MaxValue)
            return (0, 0, 0, $"bad DECIMAL precision in {Quote(text)}");
        if (!int.TryParse(scaleText.Trim(), NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out var scale) ||
            scale is < sbyte.MinValue or > sbyte.MaxValue)
            return (0, 0, 0, $"bad DECIMAL scale in {Quote(text)}");
        if (precision is < 1 or > 38 || scale < 0 || scale > precision)
            return (0, 0, 0, "DECIMAL needs precision 1-38 and scale 0-precision");
        return (DecimalKind, precision, scale, null);
    }

    /// <summary>Upper-cases ASCII letters only, as DuckDB and the Rust library compare names and type names.</summary>
    private static string AsciiUpper(string text) =>
        string.Create(text.Length, text, static (span, source) =>
        {
            for (var i = 0; i < source.Length; i++)
                span[i] = source[i] is >= 'a' and <= 'z' ? (char)(source[i] - 32) : source[i];
        });

    private static string Quote(string text) => "\"" + text.Replace("\\", "\\\\").Replace("\"", "\\\"") + "\"";
}
