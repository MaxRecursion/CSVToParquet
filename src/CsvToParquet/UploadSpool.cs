using System.IO.MemoryMappedFiles;
using Microsoft.Win32.SafeHandles;

namespace CsvToParquet;

/// <summary>
/// The upload on disk while it is received, memory-mapped for a native conversion that reads it as it grows.
/// </summary>
/// <remarks>
/// <para>The request thread appends through <see cref="Writer"/>; the conversion thread waits for data with
/// <see cref="WaitForData"/> and passes the newest mapping's address to the library.</para>
/// <para>The libraries require every byte they were given to stay readable at the address it was given at until their
/// session closes. So the file grows by creating a larger mapping, at least double the last (which is also how Windows
/// extends a mapped file), and every mapping stays open until the spool is disposed: about twice the upload in address
/// space, never in memory.</para>
/// <para>Bytes are written with ordinary file writes rather than through the mapping: a write into a mapped page fails
/// with SIGBUS (Linux) or an in-page error (Windows) when the disk is full, a file write with an exception. Cached file
/// writes and mappings of a local file share the same pages, so the library sees every byte once it is written.</para>
/// </remarks>
internal sealed unsafe class UploadSpool : IDisposable
{
    private const long MinimumCapacity = 4L * 1024 * 1024;

    private readonly string _path;
    private readonly SafeFileHandle _file;
    private readonly List<(MemoryMappedFile File, MemoryMappedViewAccessor View)> _maps = [];
    private readonly object _gate = new();
    private byte* _pointer;
    private long _capacity;
    private long _written;
    private bool _complete;
    private Exception? _stopped;
    private bool _disposed;

    /// <param name="path">The spool file, created here and deleted on dispose.</param>
    /// <param name="expectedLength">The upload's length when known in advance (0 if not): the first mapping covers it.</param>
    public UploadSpool(string path, long expectedLength)
    {
        _path = path;
        _file = File.OpenHandle(path, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.Read);
        Writer = new SpoolStream(this);
        try
        {
            Grow(Math.Max(expectedLength, MinimumCapacity));
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    /// <summary>Appends to the spool. Writing fails once the conversion stopped (see <see cref="Stop"/>).</summary>
    public Stream Writer { get; }

    public long Written
    {
        get { lock (_gate) return _written; }
    }

    /// <summary>The upload is complete.</summary>
    public void Complete()
    {
        lock (_gate)
        {
            _complete = true;
            Monitor.PulseAll(_gate);
        }
    }

    /// <summary>The upload or the conversion ended without success: waiting and writing stop with <paramref name="reason"/>.</summary>
    public void Stop(Exception reason)
    {
        lock (_gate)
        {
            _stopped ??= reason;
            Monitor.PulseAll(_gate);
        }
    }

    /// <summary>Waits until at least <paramref name="length"/> bytes are written, or the upload is complete.</summary>
    /// <returns>The newest mapping (valid until the spool is disposed), the bytes written so far, and whether that is all.</returns>
    /// <exception cref="OperationCanceledException">The token was cancelled.</exception>
    public (nint Pointer, long Length, bool Complete) WaitForData(long length, CancellationToken ct)
    {
        lock (_gate)
        {
            while (_written < length && !_complete && _stopped is null)
            {
                ct.ThrowIfCancellationRequested();
                Monitor.Wait(_gate, 50);
            }

            ct.ThrowIfCancellationRequested();
            if (_stopped is { } reason) throw new SpoolStoppedException(reason);
            return ((nint)_pointer, _written, _complete);
        }
    }

    /// <summary>The first <paramref name="length"/> bytes, which must be written already.</summary>
    public ReadOnlySpan<byte> Bytes(nint pointer, long length) =>
        new((byte*)pointer, (int)Math.Min(length, int.MaxValue));

    private void Append(ReadOnlySpan<byte> data)
    {
        long offset;
        lock (_gate)
        {
            if (_stopped is { } reason) throw new SpoolStoppedException(reason);
            offset = _written;
        }

        if (offset + data.Length > _capacity) Grow(Math.Max(offset + data.Length, _capacity * 2));
        RandomAccess.Write(_file, data, offset);
        lock (_gate)
        {
            _written = offset + data.Length;
            Monitor.PulseAll(_gate);
        }
    }

    /// <summary>Maps (and so extends) the file to <paramref name="capacity"/> bytes, rounded up to a megabyte.</summary>
    private void Grow(long capacity)
    {
        capacity = (capacity + (1L << 20) - 1) & ~((1L << 20) - 1);
        var file = MemoryMappedFile.CreateFromFile(_file, null, capacity, MemoryMappedFileAccess.ReadWrite,
            HandleInheritability.None, leaveOpen: true);
        MemoryMappedViewAccessor? view = null;
        try
        {
            view = file.CreateViewAccessor(0, capacity, MemoryMappedFileAccess.Read);
            byte* pointer = null;
            view.SafeMemoryMappedViewHandle.AcquirePointer(ref pointer);
            lock (_gate)
            {
                _maps.Add((file, view));
                _pointer = pointer + view.PointerOffset;
                _capacity = capacity;
            }
        }
        catch
        {
            view?.Dispose();
            file.Dispose();
            throw;
        }
    }

    /// <summary>Unmaps and deletes the file. Only once no native session can still read it.</summary>
    public void Dispose()
    {
        lock (_gate)
        {
            if (_disposed) return;
            _disposed = true;
            _stopped ??= new ObjectDisposedException(nameof(UploadSpool));
            Monitor.PulseAll(_gate);
        }

        foreach (var (file, view) in _maps)
        {
            view.SafeMemoryMappedViewHandle.ReleasePointer();
            view.Dispose();
            file.Dispose();
        }

        _maps.Clear();
        _file.Dispose();
        try { File.Delete(_path); }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { }
    }

    private sealed class SpoolStream(UploadSpool spool) : Stream
    {
        public override bool CanRead => false;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => spool.Written;
        public override long Position { get => spool.Written; set => throw new NotSupportedException(); }

        public override void Write(ReadOnlySpan<byte> buffer) => spool.Append(buffer);

        public override void Write(byte[] buffer, int offset, int count) => spool.Append(buffer.AsSpan(offset, count));

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken ct = default)
        {
            ct.ThrowIfCancellationRequested();
            spool.Append(buffer.Span);
            return ValueTask.CompletedTask;
        }

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken ct) =>
            WriteAsync(buffer.AsMemory(offset, count), ct).AsTask();

        public override void Flush() { }
        public override Task FlushAsync(CancellationToken ct) => Task.CompletedTask;
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
    }
}

/// <summary>The spool stopped: the conversion already failed, or the upload did.</summary>
internal sealed class SpoolStoppedException(Exception reason) : Exception(reason.Message, reason)
{
    public Exception Reason { get; } = reason;
}
