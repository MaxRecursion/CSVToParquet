using System.Buffers;
using System.IO.MemoryMappedFiles;
using System.Runtime.ExceptionServices;
using System.Threading.Channels;

namespace CsvToParquet;

/// <summary>
/// Converts CSV and JSON to ZSTD-compressed Parquet with the bundled native libraries, inferring each column's type
/// from all of its values: <c>BIGINT</c>, exact <c>DECIMAL</c>, <c>DOUBLE</c>, <c>DATE</c>, <c>TIMESTAMP</c>,
/// <c>BOOLEAN</c> or <c>VARCHAR</c> for CSV, plus <c>STRUCT</c> and lists for nested JSON. Values are never rounded,
/// and text such as ZIP codes keeps its leading zeros.
/// </summary>
/// <remarks>
/// <para>Each library parses, encodes and compresses on one process-wide pool of worker threads, shared by every
/// conversion in the process. Row groups hold 122,880 rows, DuckDB's own size.</para>
/// <para>CSV must be UTF-8 with a header row; quoted fields follow RFC 4180. JSON is an array of objects or one object
/// per line. A file that cannot be converted throws <see cref="NativeConversionException"/>, naming the line or
/// record and the column.</para>
/// </remarks>
public static class CsvToParquetConverter
{
    private const long FeedStep = 1024 * 1024;
    private const int OutputChunks = 16;

    private static readonly ParquetConversionOptions Defaults = new();
    private static readonly Lazy<CParquetConverter> C = new(() => new CParquetConverter(null, WorkerThreads));
    private static readonly Lazy<RustParquetConverter> Rust = new(() => new RustParquetConverter(null, WorkerThreads));

    /// <summary>
    /// Worker threads in each library's process-wide pool: 0 (the default) for one per logical processor. Set it
    /// before the first conversion; a library's pool is sized when the library first loads.
    /// </summary>
    public static int WorkerThreads { get; set; }

    /// <summary>Converts a CSV file to a Parquet file, replacing any file at <paramref name="parquetPath"/>.</summary>
    /// <returns>The rows, row groups and columns written.</returns>
    /// <exception cref="NativeConversionException">The CSV cannot be converted, or the options are unusable.</exception>
    /// <exception cref="OperationCanceledException">The token was cancelled.</exception>
    public static NativeConversionResult ConvertCsv(string csvPath, string parquetPath,
        ParquetConversionOptions? options = null, CancellationToken cancellationToken = default) =>
        ConvertFile(NativeInputFormat.Csv, csvPath, parquetPath, options, cancellationToken);

    /// <summary>Converts a JSON file to a Parquet file, replacing any file at <paramref name="parquetPath"/>.</summary>
    /// <returns>The rows, row groups and columns written.</returns>
    /// <exception cref="NativeConversionException">The JSON cannot be converted, or the options are unusable.</exception>
    /// <exception cref="OperationCanceledException">The token was cancelled.</exception>
    public static NativeConversionResult ConvertJson(string jsonPath, string parquetPath,
        ParquetConversionOptions? options = null, CancellationToken cancellationToken = default) =>
        ConvertFile(NativeInputFormat.Json, jsonPath, parquetPath, options, cancellationToken);

    /// <summary>Converts a CSV file to a Parquet file on a thread-pool thread.</summary>
    /// <inheritdoc cref="ConvertCsv(string, string, ParquetConversionOptions?, CancellationToken)"/>
    public static Task<NativeConversionResult> ConvertCsvAsync(string csvPath, string parquetPath,
        ParquetConversionOptions? options = null, CancellationToken cancellationToken = default) =>
        Task.Run(() => ConvertCsv(csvPath, parquetPath, options, cancellationToken), cancellationToken);

    /// <summary>Converts a JSON file to a Parquet file on a thread-pool thread.</summary>
    /// <inheritdoc cref="ConvertJson(string, string, ParquetConversionOptions?, CancellationToken)"/>
    public static Task<NativeConversionResult> ConvertJsonAsync(string jsonPath, string parquetPath,
        ParquetConversionOptions? options = null, CancellationToken cancellationToken = default) =>
        Task.Run(() => ConvertJson(jsonPath, parquetPath, options, cancellationToken), cancellationToken);

    /// <summary>
    /// Converts CSV read from <paramref name="csv"/> to Parquet written to <paramref name="parquet"/>, converting while
    /// the input is still arriving (for example a request body). Neither stream is closed.
    /// </summary>
    /// <remarks>The input is spooled to a temporary file, deleted afterwards, because the libraries read it in place.
    /// The output is written asynchronously, at the pace <paramref name="parquet"/> accepts it. When the conversion
    /// fails, reading stops at once and part of the Parquet file may already have been written.</remarks>
    /// <returns>The rows, row groups and columns written.</returns>
    /// <exception cref="NativeConversionException">The CSV cannot be converted, or the options are unusable.</exception>
    /// <exception cref="OperationCanceledException">The token was cancelled.</exception>
    public static Task<NativeConversionResult> ConvertCsvAsync(Stream csv, Stream parquet,
        ParquetConversionOptions? options = null, CancellationToken cancellationToken = default) =>
        ConvertStreamAsync(NativeInputFormat.Csv, csv, parquet, options, cancellationToken);

    /// <summary>
    /// Converts JSON read from <paramref name="json"/> to Parquet written to <paramref name="parquet"/>, converting
    /// while the input is still arriving. Neither stream is closed.
    /// </summary>
    /// <inheritdoc cref="ConvertCsvAsync(Stream, Stream, ParquetConversionOptions?, CancellationToken)"/>
    public static Task<NativeConversionResult> ConvertJsonAsync(Stream json, Stream parquet,
        ParquetConversionOptions? options = null, CancellationToken cancellationToken = default) =>
        ConvertStreamAsync(NativeInputFormat.Json, json, parquet, options, cancellationToken);

    private static INativeEngine Engine(ParquetEngine engine) => engine switch
    {
        ParquetEngine.C => C.Value,
        ParquetEngine.Rust => Rust.Value,
        _ => throw new ArgumentOutOfRangeException(nameof(engine), engine, "Unknown engine."),
    };

    private static SessionOptions Session(NativeInputFormat format, ParquetConversionOptions options, long length)
    {
        if (options.Schema is { } schema && schema.Any(c => c.Key.Contains('\0') || c.Value.Contains('\0')))
        {
            throw new ArgumentException("A schema column name or type contains a NUL character.", nameof(options));
        }

        return new SessionOptions(format, options.CompressionLevel, options.Delimiter, options.Schema, SchemaMode.Exact, length);
    }

    private static unsafe NativeConversionResult ConvertFile(NativeInputFormat format, string inputPath,
        string outputPath, ParquetConversionOptions? options, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(inputPath);
        ArgumentException.ThrowIfNullOrEmpty(outputPath);
        options ??= Defaults;
        var engine = Engine(options.Engine);
        using var input = new FileStream(inputPath, FileMode.Open, FileAccess.Read, FileShare.Read, 1);
        var length = input.Length;
        // An empty file cannot be mapped; the library still gets a readable address for its zero bytes.
        using var map = length == 0 ? null
            : MemoryMappedFile.CreateFromFile(input, null, 0, MemoryMappedFileAccess.Read, HandleInheritability.None, true);
        using var view = map?.CreateViewAccessor(0, length, MemoryMappedFileAccess.Read);
        byte* data = null;
        byte empty = 0;
        view?.SafeMemoryMappedViewHandle.AcquirePointer(ref data);
        var output = new FileStream(outputPath, FileMode.Create, FileAccess.Write, FileShare.None, 1 << 20);
        try
        {
            var sink = new FileOutput(output);
            using var binding = new HostBinding(sink, ct);
            NativeConversionResult result;
            // The session closes before the input is unmapped: until then its tasks may read the input.
            using (var session = engine.Open(Session(format, options, length)))
            {
                result = session.Finish(view is null ? &empty : data + view.PointerOffset, (ulong)length, binding);
            }

            output.Dispose();
            return result;
        }
        catch
        {
            output.Dispose();
            TryDelete(outputPath);
            throw;
        }
        finally
        {
            if (data != null) view!.SafeMemoryMappedViewHandle.ReleasePointer();
        }
    }

    private static async Task<NativeConversionResult> ConvertStreamAsync(NativeInputFormat format, Stream input,
        Stream output, ParquetConversionOptions? options, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(output);
        if (!input.CanRead) throw new ArgumentException("The input stream cannot be read.", nameof(input));
        if (!output.CanWrite) throw new ArgumentException("The output stream cannot be written.", nameof(output));
        options ??= Defaults;
        var engine = Engine(options.Engine);
        var expected = input.CanSeek ? Math.Max(0, input.Length - input.Position) : 0;
        var session = Session(format, options, expected);

        var path = Path.Combine(Path.GetTempPath(), $"csvtoparquet-{Guid.NewGuid():N}.input");
        using var spool = new UploadSpool(path, expected);
        using var reading = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var pipe = new ChannelOutput();
        var conversion = Task.Factory.StartNew(() => Convert(engine, session, spool, pipe, ct), CancellationToken.None,
            TaskCreationOptions.LongRunning, TaskScheduler.Default);
        // a conversion that fails stops reading the input at once, rather than at the input's next chunk
        _ = conversion.ContinueWith(_ =>
        {
            try { reading.Cancel(); }
            catch (ObjectDisposedException) { }
        }, CancellationToken.None, TaskContinuationOptions.NotOnRanToCompletion, TaskScheduler.Default);
        var writing = pipe.DrainAsync(output, ct);

        Exception? readFailure = null;
        try
        {
            await input.CopyToAsync(spool.Writer, 81920, reading.Token).ConfigureAwait(false);
            spool.Complete();
        }
        catch (Exception ex) when (ex is not SpoolStoppedException && !conversion.IsFaulted && !conversion.IsCanceled)
        {
            readFailure = ex;
            spool.Stop(ex);
        }
        catch (Exception)
        {
            // the conversion failed first, and its exception is the one to throw
        }

        try
        {
            // Whatever happened, the conversion ends (closing its session) before the spool it reads is unmapped.
            var result = await conversion.ConfigureAwait(false);
            await writing.ConfigureAwait(false);
            return result;
        }
        catch (Exception) when (readFailure is not null)
        {
            ExceptionDispatchInfo.Capture(readFailure).Throw();
            throw;
        }
        finally
        {
            // the writer must have stopped before the caller gets its stream back
            pipe.Fail(new OperationCanceledException(ct));
            await writing.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    /// <summary>Feeds the session what has arrived, on a dedicated thread, then finishes it.</summary>
    private static unsafe NativeConversionResult Convert(INativeEngine engine, SessionOptions options, UploadSpool spool,
        ChannelOutput pipe, CancellationToken ct)
    {
        try
        {
            using var binding = new HostBinding(pipe, ct);
            using var session = engine.Open(options);
            long fed = 0;
            while (true)
            {
                var (pointer, length, complete) = spool.WaitForData(fed + FeedStep, ct);
                if (complete)
                {
                    var result = session.Finish((byte*)pointer, (ulong)length, binding);
                    pipe.Complete();
                    return result;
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
            spool.Stop(ex);
            pipe.Fail(ex);
            throw;
        }
    }

    private static void TryDelete(string path)
    {
        try { File.Delete(path); }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { }
    }

    /// <summary>Writes the Parquet bytes straight to a file the converter created.</summary>
    private sealed class FileOutput(FileStream file) : IParquetOutput
    {
        public void Write(ReadOnlySpan<byte> data) => file.Write(data);

        public void Restart()
        {
            file.SetLength(0);
            file.Position = 0;
        }

        public void Begin(IReadOnlyList<NativeColumn> columns, long rows) { }
    }

    /// <summary>
    /// Hands the Parquet bytes from the conversion thread to an asynchronous writer through a bounded channel, so a
    /// slow or async-only output stream holds the conversion back instead of buffering the whole file.
    /// </summary>
    private sealed class ChannelOutput : IParquetOutput
    {
        private readonly Channel<(byte[] Buffer, int Length)> _channel =
            Channel.CreateBounded<(byte[], int)>(new BoundedChannelOptions(OutputChunks) { SingleReader = true, SingleWriter = true });

        public void Write(ReadOnlySpan<byte> data)
        {
            var buffer = ArrayPool<byte>.Shared.Rent(data.Length);
            data.CopyTo(buffer);
            try
            {
                if (!_channel.Writer.TryWrite((buffer, data.Length)))
                {
                    _channel.Writer.WriteAsync((buffer, data.Length)).AsTask().GetAwaiter().GetResult();
                }
            }
            catch
            {
                ArrayPool<byte>.Shared.Return(buffer);
                throw;
            }
        }

        public void Restart() =>
            throw new NotSupportedException("A stream conversion cannot restart its output.");

        public void Begin(IReadOnlyList<NativeColumn> columns, long rows) { }

        public void Complete() => _channel.Writer.TryComplete();

        public void Fail(Exception reason) => _channel.Writer.TryComplete(reason);

        public async Task DrainAsync(Stream output, CancellationToken ct)
        {
            try
            {
                await foreach (var (buffer, length) in _channel.Reader.ReadAllAsync(ct).ConfigureAwait(false))
                {
                    try
                    {
                        await output.WriteAsync(buffer.AsMemory(0, length), ct).ConfigureAwait(false);
                    }
                    finally
                    {
                        ArrayPool<byte>.Shared.Return(buffer);
                    }
                }

                await output.FlushAsync(ct).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                // unblock a conversion waiting for room in the channel: its next write fails with this exception
                _channel.Writer.TryComplete(ex);
                while (_channel.Reader.TryRead(out var item)) ArrayPool<byte>.Shared.Return(item.Buffer);
                throw;
            }
        }
    }
}
