using System.Diagnostics;

namespace CsvToParquet.Api;

// Times only writes and finalization inside the codec, so serialization and compression don't overlap.
internal sealed class CompressionMeasurementStream(Stream codec, long started) : Stream
{
    private double _milliseconds = Stopwatch.GetElapsedTime(started).TotalMilliseconds;

    public double Milliseconds => _milliseconds;
    public long BytesWritten { get; private set; }
    public override bool CanRead => false;
    public override bool CanSeek => false;
    public override bool CanWrite => true;
    public override long Length => throw new NotSupportedException();
    public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }

    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
    {
        var start = Stopwatch.GetTimestamp();
        await codec.WriteAsync(buffer, cancellationToken);
        _milliseconds += Stopwatch.GetElapsedTime(start).TotalMilliseconds;
        BytesWritten += buffer.Length;
    }

    public override async ValueTask DisposeAsync()
    {
        var start = Stopwatch.GetTimestamp();
        await codec.DisposeAsync();
        _milliseconds += Stopwatch.GetElapsedTime(start).TotalMilliseconds;
        await base.DisposeAsync();
    }

    public override void Flush()
    {
        var start = Stopwatch.GetTimestamp();
        codec.Flush();
        _milliseconds += Stopwatch.GetElapsedTime(start).TotalMilliseconds;
    }

    public override async Task FlushAsync(CancellationToken cancellationToken)
    {
        var start = Stopwatch.GetTimestamp();
        await codec.FlushAsync(cancellationToken);
        _milliseconds += Stopwatch.GetElapsedTime(start).TotalMilliseconds;
    }

    public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();
    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
}
