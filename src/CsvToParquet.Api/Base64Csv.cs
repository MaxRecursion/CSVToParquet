using System.Buffers;
using System.Buffers.Text;

namespace CsvToParquet.Api;

/// <summary>Decodes a standard Base64 body while it is received. Spaces, tabs and line breaks anywhere are ignored.</summary>
internal static class Base64Csv
{
    private const int DefaultBufferSize = 1024 * 1024;

    private static readonly SearchValues<byte> Whitespace = SearchValues.Create(" \r\n\t"u8);

    /// <remarks>
    /// The BCL decoder skips whitespace itself with vectorised code, so the body is never copied to strip line breaks
    /// first (that byte-by-byte pass used to cost three times as long as decoding). Each read is cut after a whole
    /// number of quartets, counting only Base64 characters, and the prefix is decoded as a complete block; the partial
    /// quartet and one more quartet are kept for the next read. Padding is only valid at the very end of the data, so it
    /// can only ever be in the kept quartet: a prefix that decodes to fewer bytes than its quartets imply ended in
    /// padding while more data follows, which is an error. What is kept is decoded as the final block at the end, which
    /// also rejects an incomplete quartet.
    /// </remarks>
    public static async Task DecodeAsync(Stream input, Stream output, CancellationToken ct, int bufferSize = DefaultBufferSize)
    {
        var source = ArrayPool<byte>.Shared.Rent(bufferSize);
        var decoded = ArrayPool<byte>.Shared.Rent(Base64.GetMaxDecodedFromUtf8Length(source.Length));
        var carry = 0;
        try
        {
            while (true)
            {
                var read = await input.ReadAsync(source.AsMemory(carry), ct);
                var available = carry + read;
                if (read == 0)
                {
                    if (Base64.DecodeFromUtf8(source.AsSpan(0, available), decoded, out _, out var last) != OperationStatus.Done)
                        throw new FormatException("The Base64 data is invalid or ends with an incomplete quartet.");
                    if (last > 0) await output.WriteAsync(decoded.AsMemory(0, last), ct);
                    return;
                }

                var data = source.AsSpan(0, available);
                var characters = available - CountWhitespace(data);
                var keep = characters % 4 + 4;
                if (characters > keep)
                {
                    var split = StartOfLast(data, keep);
                    var status = Base64.DecodeFromUtf8(data[..split], decoded, out _, out var written);
                    if (status != OperationStatus.Done)
                        throw new FormatException("The Base64 data is invalid: only A-Z, a-z, 0-9, '+', '/', '=' and whitespace may appear.");
                    if (written != (characters - keep) / 4 * 3)
                        throw new FormatException("Base64 padding ('=') appears before the end of the data.");
                    await output.WriteAsync(decoded.AsMemory(0, written), ct);
                    carry = available - split;
                    source.AsSpan(split, carry).CopyTo(source);
                }
                else
                {
                    carry = available;
                }

                // At most seven Base64 characters are kept, so only a long run of whitespace can fill the buffer.
                if (carry > source.Length / 2) carry = RemoveWhitespace(source.AsSpan(0, carry));
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(source);
            ArrayPool<byte>.Shared.Return(decoded);
        }
    }

    private static int CountWhitespace(ReadOnlySpan<byte> data) =>
        data.Count((byte)' ') + data.Count((byte)'\n') + data.Count((byte)'\r') + data.Count((byte)'\t');

    /// <summary>The index of the <paramref name="count"/>-th non-whitespace byte from the end; the caller knows there are more.</summary>
    private static int StartOfLast(ReadOnlySpan<byte> data, int count)
    {
        var end = data.Length;
        for (var i = 0; i < count; i++) end = data[..end].LastIndexOfAnyExcept(Whitespace);
        return end;
    }

    private static int RemoveWhitespace(Span<byte> bytes)
    {
        var count = 0;
        foreach (var value in bytes)
        {
            if (!Whitespace.Contains(value)) bytes[count++] = value;
        }

        return count;
    }
}
