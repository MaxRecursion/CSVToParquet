namespace CsvToParquet.Api;

/// <summary>
/// A native conversion's Parquet output: written to a work file by the conversion thread and, once the library calls
/// <see cref="Begin"/>, sent to the client while it grows.
/// </summary>
/// <remarks>
/// The file decouples the two sides: the conversion writes at disk speed and frees its conversion slot when it is done,
/// however slowly the client reads; the client receives the first row groups while later ones are still being encoded.
/// Bytes written before <see cref="Begin"/> (a conversion that built row groups while the upload arrived) wait in the
/// file until then and can still be dropped by <see cref="Restart"/>.
/// </remarks>
internal sealed class ParquetOutputFile : IParquetOutput, IDisposable
{
    private readonly FileStream _file;
    private readonly object _gate = new();
    private readonly TaskCompletionSource _begun = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private TaskCompletionSource _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private long _length;
    private bool _done;
    private Exception? _failure;
    private bool _keepFile;

    public ParquetOutputFile(string path)
    {
        Path = path;
        // Unbuffered here (the OS still caches), so a reader of the file sees each write at once.
        _file = new FileStream(path, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.Read | FileShare.Delete, 0);
    }

    public string Path { get; }

    /// <summary>Completes when the library called <see cref="Begin"/>.</summary>
    public Task Begun => _begun.Task;

    public IReadOnlyList<NativeColumn>? Columns { get; private set; }

    public long Rows { get; private set; }

    /// <summary>When <see cref="Begin"/> was called (a <see cref="System.Diagnostics.Stopwatch"/> timestamp).</summary>
    public long BegunAt { get; private set; }

    /// <summary>The remembered schema the conversion was given, if any (see <see cref="SchemaCache"/>).</summary>
    public IReadOnlyList<NativeColumn>? Guess { get; set; }

    /// <summary>Whether the upload's header could be looked up in the schema cache at all.</summary>
    public bool CacheKnown { get; set; }

    /// <summary>When the conversion got its slot (a <see cref="System.Diagnostics.Stopwatch"/> timestamp, 0 before).</summary>
    public long SlotAt { get; set; }

    /// <summary>For <c>X-Parquet-Schema-Cache</c>: <c>hit</c> when the remembered schema was right, <c>stale</c> when it
    /// was not (the conversion fell back to inference), <c>miss</c> when there was none; null without a cache lookup.</summary>
    public string? CacheStatus => Guess is { } guess
        ? Columns is { } columns && guess.SequenceEqual(columns) ? "hit" : "stale"
        : CacheKnown ? "miss" : null;

    public long Length
    {
        get { lock (_gate) return _length; }
    }

    public void Write(ReadOnlySpan<byte> data)
    {
        _file.Write(data);
        var count = data.Length;
        Changed(() => _length += count);
    }

    public void Restart()
    {
        if (_begun.Task.IsCompleted) throw new InvalidOperationException("The output was dropped after it began.");
        _file.SetLength(0);
        _file.Position = 0;
        Changed(() => _length = 0);
    }

    public void Begin(IReadOnlyList<NativeColumn> columns, long rows)
    {
        Columns = columns;
        Rows = rows;
        BegunAt = System.Diagnostics.Stopwatch.GetTimestamp();
        _begun.TrySetResult();
    }

    /// <summary>The conversion finished: the file is complete.</summary>
    public void Complete()
    {
        _file.Flush();
        Changed(() => _done = true);
    }

    /// <summary>The conversion failed: a reader stops with <paramref name="error"/>.</summary>
    public void Fail(Exception error) => Changed(() => _failure ??= error);

    private void Changed(Action change)
    {
        TaskCompletionSource changed;
        lock (_gate)
        {
            change();
            changed = _changed;
            _changed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        changed.TrySetResult();
    }

    /// <summary>Sends the file to <paramref name="destination"/> as it grows, until the conversion completes.</summary>
    /// <exception cref="Exception">The conversion's failure, if it failed after it began.</exception>
    public async Task CopyToAsync(Stream destination, CancellationToken ct)
    {
        await using var reader = new FileStream(Path, new FileStreamOptions
        {
            Mode = FileMode.Open,
            Access = FileAccess.Read,
            Share = FileShare.ReadWrite | FileShare.Delete,
            Options = FileOptions.Asynchronous | FileOptions.SequentialScan,
            BufferSize = 0
        });
        var buffer = System.Buffers.ArrayPool<byte>.Shared.Rent(1024 * 1024);
        try
        {
            long sent = 0;
            while (true)
            {
                long length;
                bool done;
                Exception? failure;
                Task changed;
                lock (_gate)
                {
                    length = _length;
                    done = _done;
                    failure = _failure;
                    changed = _changed.Task;
                }

                if (failure is not null) throw failure;
                while (sent < length)
                {
                    var count = await reader.ReadAsync(buffer.AsMemory(0, (int)Math.Min(buffer.Length, length - sent)), ct);
                    if (count == 0) throw new IOException("The Parquet output ended before its writer did.");
                    await destination.WriteAsync(buffer.AsMemory(0, count), ct);
                    sent += count;
                }

                if (done) return;
                await changed.WaitAsync(ct);
            }
        }
        finally
        {
            System.Buffers.ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <summary>Closes the file and moves it to <paramref name="destination"/>; it is then no longer deleted on dispose.</summary>
    public void MoveTo(string destination)
    {
        _file.Dispose();
        File.Move(Path, destination);
        _keepFile = true;
    }

    public void Dispose()
    {
        _file.Dispose();
        if (_keepFile) return;
        try { File.Delete(Path); }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { }
    }
}
