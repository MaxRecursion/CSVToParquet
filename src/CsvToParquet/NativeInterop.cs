using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;

namespace CsvToParquet;

/// <summary>How an upload arrives over HTTP. Base64 CSV is decoded while it is spooled, so the native library only sees CSV or JSON.</summary>
internal enum NativeInputFormat { Json = 0, Csv = 1, Base64Csv = 2 }

/// <summary>A column of the written file, with its DuckDB type name.</summary>
/// <param name="Name">The column name.</param>
/// <param name="Type">The DuckDB type name, such as <c>DECIMAL(18,2)</c> or <c>STRUCT("a" BIGINT)</c>.</param>
public sealed record NativeColumn(string Name, string Type);

/// <summary>What a native converter wrote.</summary>
/// <param name="Rows">The rows written.</param>
/// <param name="RowGroups">The row groups written, of up to 122,880 rows each.</param>
/// <param name="Columns">The written schema, or null when it was too long for the summary (thousands of columns).</param>
public sealed record NativeConversionResult(long Rows, int RowGroups, IReadOnlyList<NativeColumn>? Columns)
{
    /// <summary>Reads the JSON summary both native libraries return: <c>{"rows":N,"rowGroups":N,"columns":[...]}</c>.</summary>
    internal static NativeConversionResult Parse(string json)
    {
        using var document = JsonDocument.Parse(json);
        var root = document.RootElement;
        var columns = root.TryGetProperty("columns", out var list) ? ParseColumns(list) : null;
        return new NativeConversionResult(root.GetProperty("rows").GetInt64(), root.GetProperty("rowGroups").GetInt32(), columns);
    }

    /// <summary>Reads <c>[{"name":..,"type":..}]</c>, as in the summary and in the libraries' begin callback.</summary>
    internal static List<NativeColumn> ParseColumns(JsonElement list) =>
        list.EnumerateArray()
            .Select(c => new NativeColumn(c.GetProperty("name").GetString()!, c.GetProperty("type").GetString()!))
            .ToList();
}

/// <summary>A conversion the native library refused. <see cref="StatusCode"/> is 422 when the data cannot be converted
/// (the message names the line or record and column) and 400 when the options are unusable, the HTTP status a web host
/// would answer with.</summary>
public sealed class NativeConversionException(int statusCode, string message) : Exception(message)
{
    /// <summary><see cref="StatusCode"/> when the input cannot be converted.</summary>
    public const int InvalidInput = 422;

    /// <summary><see cref="StatusCode"/> when the options or schema are unusable.</summary>
    public const int InvalidOptions = 400;

    /// <summary><see cref="InvalidInput"/> (422) or <see cref="InvalidOptions"/> (400).</summary>
    public int StatusCode { get; } = statusCode;
}

/// <summary>How a session uses a schema.</summary>
internal enum SchemaMode
{
    /// <summary>Exactly these columns and types: a value that does not fit is an error.</summary>
    Exact = 0,

    /// <summary>A guess at every column's inferred type, for example from an earlier upload with the same CSV header or
    /// the same first JSON record's keys: the conversion builds with it while the upload arrives and keeps the result
    /// only if inference over every value agrees. The output is always what inference alone would give.</summary>
    Expected = 1
}

/// <summary>Options of a session: CSV or JSON (Base64 CSV is decoded before the library sees it).
/// <paramref name="Schema"/> is null to infer every column; JSON expected types are passed by name, nested ones
/// included.</summary>
internal sealed record SessionOptions(
    NativeInputFormat Format,
    int Level,
    char Delimiter,
    IReadOnlyList<KeyValuePair<string, string>>? Schema,
    SchemaMode Mode,
    long ExpectedLength);

/// <summary>Receives a native conversion's output, on the thread that called the library.</summary>
internal interface IParquetOutput
{
    /// <summary>The next bytes of the Parquet file.</summary>
    void Write(ReadOnlySpan<byte> data);

    /// <summary>Drops everything written so far: the file starts again. Only before <see cref="Begin"/>, when an
    /// expected schema turned out wrong.</summary>
    void Restart();

    /// <summary>The output can no longer fail because of the data: from here on only internal failures (memory, the
    /// host, cancellation) can stop it.</summary>
    void Begin(IReadOnlyList<NativeColumn> columns, long rows);
}

/// <summary><c>cp_host</c> and <c>fp_host</c>, which have the same layout.</summary>
[StructLayout(LayoutKind.Sequential)]
internal unsafe struct NativeHost
{
    public int StructSize;
    public int Reserved;
    public nint Context;
    public delegate* unmanaged[Cdecl]<nint, byte*, nuint, int> Write;
    public delegate* unmanaged[Cdecl]<nint, byte*, long, int> Begin;
    public delegate* unmanaged[Cdecl]<nint, int> IsCancelled;
}

/// <summary>
/// Hands an <see cref="IParquetOutput"/> and a cancellation token to native code. The callbacks run on the thread of
/// the current library call; an exception never crosses into native code: the call fails and <see cref="Error"/>
/// says why.
/// </summary>
internal sealed unsafe class HostBinding : IDisposable
{
    private GCHandle _self;

    public HostBinding(IParquetOutput output, CancellationToken ct)
    {
        Output = output;
        Token = ct;
        _self = GCHandle.Alloc(this);
        Host = new NativeHost
        {
            StructSize = sizeof(NativeHost),
            Context = GCHandle.ToIntPtr(_self),
            Write = &OnWrite,
            Begin = &OnBegin,
            IsCancelled = &OnCancelled
        };
    }

    public IParquetOutput Output { get; }

    public CancellationToken Token { get; }

    public NativeHost Host { get; }

    /// <summary>Why a callback failed, if one did.</summary>
    public Exception? Error { get; private set; }

    public void Dispose()
    {
        if (_self.IsAllocated) _self.Free();
    }

    private static HostBinding Of(nint context) => (HostBinding)GCHandle.FromIntPtr(context).Target!;

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int OnWrite(nint context, byte* data, nuint length)
    {
        var binding = Of(context);
        try
        {
            if (data == null && length == 0)
            {
                binding.Output.Restart();
                return 0;
            }

            while (length > 0)
            {
                var count = (int)Math.Min(length, (nuint)int.MaxValue);
                binding.Output.Write(new ReadOnlySpan<byte>(data, count));
                data += count;
                length -= (nuint)count;
            }

            return 0;
        }
        catch (Exception ex)
        {
            binding.Error ??= ex;
            return 1;
        }
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int OnBegin(nint context, byte* columns, long rows)
    {
        var binding = Of(context);
        try
        {
            var json = Marshal.PtrToStringUTF8((nint)columns) ?? "[]";
            using var document = JsonDocument.Parse(json);
            binding.Output.Begin(NativeConversionResult.ParseColumns(document.RootElement), rows);
            return 0;
        }
        catch (Exception ex)
        {
            binding.Error ??= ex;
            return 1;
        }
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int OnCancelled(nint context) => Of(context).Token.IsCancellationRequested ? 1 : 0;
}

/// <summary>A conversion fed while the upload arrives (both libraries' session ABI).</summary>
internal unsafe interface INativeSession : IDisposable
{
    /// <summary>The input received so far. Throws the conversion's failure as soon as it is certain.</summary>
    void Feed(byte* data, ulong length, HostBinding host);

    /// <summary>The complete input: finishes the conversion.</summary>
    NativeConversionResult Finish(byte* data, ulong length, HostBinding host);
}

/// <summary>A native library: CSV and JSON in sessions fed while the upload arrives.</summary>
internal interface INativeEngine
{
    string Name { get; }

    /// <exception cref="NativeConversionException">400 for unusable options.</exception>
    INativeSession Open(SessionOptions options);
}

internal static class NativeStatus
{
    public const int Ok = 0, InvalidInput = 1, Internal = 2, Cancelled = 3, BadOptions = 4;

    public const int MessageCapacity = 64 * 1024;

    /// <summary>The message a library wrote into <paramref name="message"/>.</summary>
    public static string Text(byte[] message)
    {
        var length = Array.IndexOf(message, (byte)0);
        return Encoding.UTF8.GetString(message, 0, length < 0 ? message.Length : length);
    }

    /// <summary>Throws for a failed call: the host's own failure first, then by status.</summary>
    public static void ThrowIfFailed(int status, string detail, HostBinding? host, string library)
    {
        if (status == Ok) return;
        if (host?.Error is { } error)
        {
            if (error is OperationCanceledException) throw error;
            throw new IOException($"Writing the Parquet output failed: {error.Message}", error);
        }

        throw status switch
        {
            InvalidInput => new NativeConversionException(NativeConversionException.InvalidInput, detail),
            Cancelled => new OperationCanceledException(host?.Token ?? CancellationToken.None),
            BadOptions => new NativeConversionException(NativeConversionException.InvalidOptions, detail),
            _ => new IOException($"{library} conversion failed ({status}): {detail}")
        };
    }

    public static byte[] Utf8(string value)
    {
        var bytes = new byte[Encoding.UTF8.GetByteCount(value) + 1];
        Encoding.UTF8.GetBytes(value, bytes);
        return bytes;
    }
}
