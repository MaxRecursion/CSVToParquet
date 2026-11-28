using System.Buffers;
using System.Buffers.Text;

namespace CsvToParquet.Api;

internal static class Base64Csv
{
    private static readonly SearchValues<byte> Whitespace = SearchValues.Create(" \r\n\t"u8);

    public static async Task DecodeAsync(Stream input, Stream output, CancellationToken ct)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(1024 * 1024);
        var carry = 0;
        var finished = false;
        try
        {
            while (true)
            {
                var read = await input.ReadAsync(buffer.AsMemory(carry), ct);
                if (read == 0) break;
                var length = StripWhitespace(buffer.AsSpan(carry, read));
                if (length == 0) continue;
                if (finished) throw new FormatException("Unexpected bytes after Base64 padding.");

                var available = carry + length;
                var complete = available - available % 4;
                if (complete > 0)
                {
                    finished = buffer[complete - 1] == (byte)'=';
                    if (Base64.DecodeFromUtf8InPlace(buffer.AsSpan(0, complete), out var written) != OperationStatus.Done)
                        throw new FormatException("Invalid Base64 data.");
                    await output.WriteAsync(buffer.AsMemory(0, written), ct);
                }

                carry = available - complete;
                buffer.AsSpan(complete, carry).CopyTo(buffer);
            }

            if (carry != 0) throw new FormatException("Incomplete Base64 quartet.");
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private static int StripWhitespace(Span<byte> bytes)
    {
        var first = bytes.IndexOfAny(Whitespace);
        if (first < 0) return bytes.Length;
        var count = first;
        foreach (var value in bytes[(first + 1)..])
        {
            if (!Whitespace.Contains(value)) bytes[count++] = value;
        }
        return count;
    }
}
