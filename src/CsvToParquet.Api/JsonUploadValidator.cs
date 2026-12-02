using System.Buffers;
using System.Text.Json;

namespace CsvToParquet.Api;

internal static class JsonUploadValidator
{
    private const int MaxRecordBytes = 16 * 1024 * 1024; // DuckDB read_json default

    // DuckDB accepts trailing commas in objects and non-JSON numeric constants.
    // Validate uploads without object materialization, in the same pass that spools them.
    public static async Task CopyAsync(Stream input, Stream output, JsonInputFormat format, CancellationToken ct)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(64 * 1024);
        var buffered = 0;
        var readerState = new JsonReaderState();
        try
        {
            while (true)
            {
                var read = await input.ReadAsync(buffer.AsMemory(buffered, buffer.Length - buffered), ct);
                var final = read == 0;
                var length = buffered + read;
                var consumed = format == JsonInputFormat.Array
                    ? ValidateArrayChunk(buffer.AsSpan(0, length), final, ref readerState)
                    : ValidateLineChunk(buffer.AsSpan(0, length), final);
                if (final) return;

                // Only the bytes from this read are new. Retain any partial token for validation on the next read.
                await output.WriteAsync(buffer.AsMemory(buffered, read), ct);
                buffered = length - consumed;
                if (buffered == buffer.Length)
                {
                    if (buffer.Length >= MaxRecordBytes)
                    {
                        throw new JsonException("A JSON record or token exceeds the maximum supported size.");
                    }

                    var larger = ArrayPool<byte>.Shared.Rent(buffer.Length * 2);
                    buffer.AsSpan(0, buffered).CopyTo(larger);
                    ArrayPool<byte>.Shared.Return(buffer);
                    buffer = larger;
                }
                else if (consumed > 0 && buffered > 0)
                {
                    buffer.AsSpan(consumed, buffered).CopyTo(buffer);
                }
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private static int ValidateArrayChunk(ReadOnlySpan<byte> data, bool final, ref JsonReaderState state)
    {
        var reader = new Utf8JsonReader(data, final, state);
        while (reader.Read())
        {
            if (reader.CurrentDepth == 1 &&
                reader.TokenType is not (JsonTokenType.StartObject or JsonTokenType.EndObject))
            {
                throw new JsonException("Each record must be a JSON object.");
            }
        }

        state = reader.CurrentState;
        return (int)reader.BytesConsumed;
    }

    private static int ValidateLineChunk(ReadOnlySpan<byte> data, bool final)
    {
        var offset = 0;
        while (data[offset..].IndexOf((byte)'\n') is var lf and >= 0)
        {
            ValidateLine(data.Slice(offset, lf));
            offset += lf + 1;
        }

        if (final)
        {
            ValidateLine(data[offset..]);
            return data.Length;
        }

        return offset;
    }

    private static void ValidateLine(ReadOnlySpan<byte> line)
    {
        while (!line.IsEmpty && line[0] is (byte)' ' or (byte)'\t' or (byte)'\r') line = line[1..];
        if (line.IsEmpty) return;

        var reader = new Utf8JsonReader(line);
        if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
        {
            throw new JsonException("Each line must contain one JSON object.");
        }

        while (reader.Read()) { }
    }
}
