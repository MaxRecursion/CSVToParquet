using System.Globalization;
using System.IO.MemoryMappedFiles;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Microsoft.Extensions.Options;

namespace CsvToParquet.Api;

/// <summary>
/// Calls the bundled C library (<c>native/csv-parquet-c</c>, <c>csvparquet.dll</c>) that converts CSV to ZSTD Parquet with
/// the same lossless whole-file type inference, error messages and schema rules as the Rust library.
/// </summary>
/// <remarks>
/// <para>The library does no file I/O: the spooled upload is memory-mapped and handed over as one span, and the Parquet
/// bytes come back through a write callback that appends them to the output file. It never terminates the process:
/// every failure, out-of-memory included, comes back as a status code and a message.</para>
/// <para>Each conversion runs its own worker threads. The threads are split between the conversions running at the same
/// time, so concurrent uploads share the CPU instead of each claiming every core.</para>
/// <para>The library is loaded once at start-up, and a missing library or one built for another ABI version fails the
/// start-up. It is never unloaded, so a conversion that outlives the host's shutdown timeout never calls freed code.</para>
/// </remarks>
internal sealed unsafe class CParquetConverter
{
    public const int ExpectedAbiVersion = 1;

    private const int StatusOk = 0, StatusInvalidInput = 1, StatusCancelled = 3, StatusBadOptions = 4;

    /// <summary><c>cp_column_spec</c></summary>
    [StructLayout(LayoutKind.Sequential)]
    private struct ColumnSpec
    {
        public byte* Name;
        public int Kind;
        public int Precision;
        public int Scale;
        public int Reserved;
    }

    /// <summary><c>cp_options</c></summary>
    [StructLayout(LayoutKind.Sequential)]
    private struct Options
    {
        public int StructSize;
        public int ZstdLevel;
        public int Delimiter;
        public int Threads;
        public long MaxRowGroupRows;
        public int SchemaCount;
        public int Reserved;
        public ColumnSpec* Schema;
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

    private readonly delegate* unmanaged[Cdecl]<byte*, ulong, Options*, delegate* unmanaged[Cdecl]<nint, byte*, nuint, int>,
        nint, delegate* unmanaged[Cdecl]<nint, int>, nint, byte*, nuint, int> _convert;

    private readonly int _threads;
    private int _running;

    public string LibraryPath { get; }

    public CParquetConverter(IOptions<ConversionOptions> options, ILogger<CParquetConverter> logger)
    {
        var settings = options.Value;
        var candidates = NativeLibraryLocator.Candidates(settings.CLibraryPath, "csvparquet").ToList();
        LibraryPath = candidates.FirstOrDefault(File.Exists)
            ?? throw new InvalidOperationException(
                "The C Parquet library was not found. Deploy the whole publish folder, including runtimes/<rid>/native, " +
                "or set Conversion:CLibraryPath. Searched: " + string.Join("; ", candidates));

        var library = NativeLibrary.Load(LibraryPath);
        if (!NativeLibrary.TryGetExport(library, "cp_abi_version", out var versionExport))
            throw new InvalidOperationException($"'{LibraryPath}' is not the C Parquet library: it has no cp_abi_version export.");

        var version = ((delegate* unmanaged[Cdecl]<int>)versionExport)();
        if (version != ExpectedAbiVersion)
        {
            throw new InvalidOperationException(
                $"The C Parquet library '{LibraryPath}' implements ABI version {version}, but this build needs {ExpectedAbiVersion}. Redeploy it from this build.");
        }

        _convert = (delegate* unmanaged[Cdecl]<byte*, ulong, Options*, delegate* unmanaged[Cdecl]<nint, byte*, nuint, int>,
            nint, delegate* unmanaged[Cdecl]<nint, int>, nint, byte*, nuint, int>)NativeLibrary.GetExport(library, "cp_convert_csv");
        _threads = settings.NativeThreads > 0 ? settings.NativeThreads : Environment.ProcessorCount;
        logger.LogInformation("C Parquet converter ready: {Path}, up to {Threads} threads per conversion", LibraryPath, _threads);
    }

    /// <summary>Converts the CSV file at <paramref name="input"/> to a new ZSTD Parquet file at <paramref name="output"/>.</summary>
    /// <param name="delimiter">One ASCII character, or null for a comma.</param>
    /// <param name="schema">Column names and DuckDB type names, in output order, or null to infer every column.</param>
    /// <exception cref="NativeConversionException">422 when the data cannot be converted, 400 when the options are unusable.</exception>
    public Task<NativeConversionResult> ConvertAsync(string input, string output, int level, string? delimiter,
        IReadOnlyDictionary<string, string>? schema, CancellationToken ct)
    {
        // Validated before the thread starts, so a bad schema costs nothing.
        var specs = schema is null ? null : ParseSchema(schema);
        return Task.Factory.StartNew(() => Convert(input, output, level, delimiter?[0] ?? ',', specs, ct), ct,
            TaskCreationOptions.LongRunning, TaskScheduler.Default);
    }

    private sealed class CallbackState(FileStream output, CancellationToken ct)
    {
        public FileStream Output { get; } = output;
        public CancellationToken Token { get; } = ct;
        public Exception? WriteError { get; set; }
    }

    private NativeConversionResult Convert(string input, string output, int level, char delimiter,
        (byte[] Name, int Kind, int Precision, int Scale)[]? specs, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var running = Interlocked.Increment(ref _running);
        try
        {
            var message = new byte[64 * 1024];
            var status = -1;
            var file = new FileStream(output, FileMode.CreateNew, FileAccess.Write, FileShare.None, 1024 * 1024);
            var state = new CallbackState(file, ct);
            try
            {
                var handle = GCHandle.Alloc(state);
                try
                {
                    status = Run(input, level, delimiter, Math.Max(1, _threads / running), specs, handle, message);
                }
                finally
                {
                    handle.Free();
                }

                if (status == StatusOk) file.Flush();
            }
            finally
            {
                // The caller deletes the partial file of a failed conversion; failing to flush it must not hide why.
                try { file.Dispose(); }
                catch (Exception ex) when (status != StatusOk && ex is IOException or UnauthorizedAccessException) { }
            }

            if (state.WriteError is { } error)
                throw new IOException($"Writing the Parquet file failed: {error.Message}", error);

            var length = Array.IndexOf(message, (byte)0);
            var detail = Encoding.UTF8.GetString(message, 0, length < 0 ? message.Length : length);
            return status switch
            {
                StatusOk => NativeConversionResult.Parse(detail),
                StatusInvalidInput => throw new NativeConversionException(StatusCodes.Status422UnprocessableEntity, detail),
                StatusCancelled => throw new OperationCanceledException(ct),
                StatusBadOptions => throw new NativeConversionException(StatusCodes.Status400BadRequest, detail),
                _ => throw new IOException($"C Parquet conversion failed ({status}): {detail}")
            };
        }
        finally
        {
            Interlocked.Decrement(ref _running);
        }
    }

    private int Run(string input, int level, char delimiter, int threads,
        (byte[] Name, int Kind, int Precision, int Scale)[]? specs, GCHandle state, byte[] message)
    {
        var columns = specs?.Length ?? 0;
        var names = new GCHandle[columns];
        var schema = stackalloc ColumnSpec[Math.Max(columns, 1)];
        try
        {
            for (var i = 0; i < columns; i++)
            {
                names[i] = GCHandle.Alloc(specs![i].Name, GCHandleType.Pinned);
                schema[i] = new ColumnSpec
                {
                    Name = (byte*)names[i].AddrOfPinnedObject(),
                    Kind = specs[i].Kind,
                    Precision = specs[i].Precision,
                    Scale = specs[i].Scale
                };
            }

            var options = new Options
            {
                StructSize = sizeof(Options),
                ZstdLevel = level,
                Delimiter = delimiter,
                Threads = threads,
                SchemaCount = columns,
                Schema = columns > 0 ? schema : null
            };

            using var map = MappedInput.Open(input);
            fixed (byte* text = message)
            {
                var context = GCHandle.ToIntPtr(state);
                return _convert(map.Pointer, map.Length, &options, &Write, context, &IsCancelled, context, text, (nuint)message.Length);
            }
        }
        finally
        {
            foreach (var name in names)
                if (name.IsAllocated) name.Free();
        }
    }

    /// <summary>A read-only view of the whole input file; a zero-length file maps to a null pointer.</summary>
    private sealed class MappedInput : IDisposable
    {
        private readonly MemoryMappedFile? _file;
        private readonly MemoryMappedViewAccessor? _view;

        public byte* Pointer { get; }

        public ulong Length { get; }

        private MappedInput(MemoryMappedFile? file, MemoryMappedViewAccessor? view, byte* pointer, ulong length)
        {
            _file = file;
            _view = view;
            Pointer = pointer;
            Length = length;
        }

        public static MappedInput Open(string path)
        {
            var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, 1, FileOptions.None);
            MemoryMappedFile? file = null;
            MemoryMappedViewAccessor? view = null;
            try
            {
                var length = (ulong)stream.Length;
                if (length == 0)
                {
                    stream.Dispose();
                    return new MappedInput(null, null, null, 0);
                }

                file = MemoryMappedFile.CreateFromFile(stream, null, 0, MemoryMappedFileAccess.Read, HandleInheritability.None, leaveOpen: false);
                view = file.CreateViewAccessor(0, 0, MemoryMappedFileAccess.Read);
                byte* pointer = null;
                view.SafeMemoryMappedViewHandle.AcquirePointer(ref pointer);
                return new MappedInput(file, view, pointer + view.PointerOffset, length);
            }
            catch
            {
                view?.Dispose();
                if (file is null) stream.Dispose();
                else file.Dispose();
                throw;
            }
        }

        public void Dispose()
        {
            if (_view is not null)
            {
                _view.SafeMemoryMappedViewHandle.ReleasePointer();
                _view.Dispose();
            }

            _file?.Dispose();
        }
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int Write(nint context, byte* data, nuint length)
    {
        var state = (CallbackState)GCHandle.FromIntPtr(context).Target!;
        try
        {
            while (length > 0)
            {
                var count = (int)Math.Min(length, (nuint)int.MaxValue);
                state.Output.Write(new ReadOnlySpan<byte>(data, count));
                data += count;
                length -= (nuint)count;
            }

            return 0;
        }
        catch (Exception ex)
        {
            // Exceptions must not cross into native code; the conversion stops and Convert rethrows this.
            state.WriteError = ex;
            return 1;
        }
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int IsCancelled(nint context) =>
        ((CallbackState)GCHandle.FromIntPtr(context).Target!).Token.IsCancellationRequested ? 1 : 0;

    /// <summary>Maps DuckDB type names to <c>cp_kind</c> values with the rules of the Rust library's <c>schema.rs</c>.</summary>
    /// <exception cref="NativeConversionException">400 for an unsupported type or an impossible DECIMAL.</exception>
    internal static (byte[] Name, int Kind, int Precision, int Scale)[] ParseSchema(IReadOnlyDictionary<string, string> schema)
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

        static NativeConversionException Options(string message) => new(StatusCodes.Status400BadRequest, message);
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
