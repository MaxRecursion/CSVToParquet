namespace CsvToParquet.Api;

/// <summary>Applies the upload limit and verifies the decoded length on the ordinary read path.</summary>
internal sealed class UploadInput(Stream source, long limit, string? encoding = null, long? expectedLength = null) : Stream
{
    private long _bytesRead;

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken ct = default)
    {
        int count;
        try { count = await source.ReadAsync(buffer, ct); }
        catch (InvalidDataException ex) when (encoding is not null)
        {
            throw new BadHttpRequestException($"The request body is not valid {encoding} data: {ex.Message}", 400, ex);
        }

        if (count > limit - _bytesRead) throw new BadHttpRequestException("Upload too large.", 413);
        _bytesRead += count;
        if (expectedLength is long length && (_bytesRead > length || (count == 0 && !buffer.IsEmpty && _bytesRead != length)))
            throw new BadHttpRequestException("The decoded request body length does not match X-Uncompressed-Length.", 400);
        return count;
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken ct) =>
        ReadAsync(buffer.AsMemory(offset, count), ct).AsTask();

    public override bool CanRead => true;
    public override bool CanSeek => false;
    public override bool CanWrite => false;
    public override long Length => throw new NotSupportedException();
    public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
    public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
    public override void SetLength(long value) => throw new NotSupportedException();
    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    public override void Flush() => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        if (disposing) source.Dispose();
        base.Dispose(disposing);
    }
}
