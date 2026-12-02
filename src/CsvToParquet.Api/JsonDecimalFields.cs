using System.Text;
using System.Text.Json;

namespace CsvToParquet.Api;

/// <summary>Protects explicit decimal values from DuckDB's intermediate DOUBLE conversion.</summary>
internal sealed record JsonDecimalFields(
    IReadOnlyDictionary<string, JsonDecimalFields>? Properties = null,
    JsonDecimalFields? ArrayItems = null,
    JsonDecimalFields? MapValues = null)
{
    private static readonly JsonDecimalFields Decimal = new();

    public static JsonDecimalFields? FromSchema(IReadOnlyDictionary<string, string>? schema)
    {
        if (schema is null) return null;

        var properties = new Dictionary<string, JsonDecimalFields>();
        foreach (var (name, type) in schema)
        {
            if (FromType(type.AsSpan()) is { } fields)
            {
                properties.Add(name, fields);
            }
        }

        return properties.Count == 0 ? null : new JsonDecimalFields(Properties: properties);
    }

    public async Task WriteArrayAsync(Stream input, Stream output, JsonInputFormat format, CancellationToken ct)
    {
        using var writer = new Utf8JsonWriter(output);
        writer.WriteStartArray();
        if (format == JsonInputFormat.Ndjson)
        {
            using var lines = new StreamReader(input, new UTF8Encoding(false, true), detectEncodingFromByteOrderMarks: false,
                bufferSize: 64 * 1024, leaveOpen: true);
            while (await lines.ReadLineAsync(ct) is { } line)
            {
                if (string.IsNullOrWhiteSpace(line)) continue;
                using var record = JsonDocument.Parse(line);
                await WriteRecordAsync(record.RootElement);
            }
        }
        else
        {
            await foreach (var record in JsonSerializer.DeserializeAsyncEnumerable<JsonElement>(input, cancellationToken: ct))
            {
                await WriteRecordAsync(record);
            }
        }

        writer.WriteEndArray();
        await writer.FlushAsync(ct);

        async ValueTask WriteRecordAsync(JsonElement record)
        {
            ct.ThrowIfCancellationRequested();
            if (record.ValueKind != JsonValueKind.Object)
            {
                throw new JsonException("Each record must be a JSON object.");
            }

            Write(record, writer);
            if (writer.BytesPending >= 64 * 1024)
            {
                await writer.FlushAsync(ct);
            }
        }
    }

    private void Write(JsonElement value, Utf8JsonWriter writer)
    {
        if (ReferenceEquals(this, Decimal) && value.ValueKind == JsonValueKind.Number)
        {
            writer.WriteStringValue(value.GetRawText());
        }
        else if (value.ValueKind == JsonValueKind.Array && ArrayItems is not null)
        {
            writer.WriteStartArray();
            foreach (var item in value.EnumerateArray())
            {
                ArrayItems.Write(item, writer);
            }

            writer.WriteEndArray();
        }
        else if (value.ValueKind == JsonValueKind.Object && (Properties is not null || MapValues is not null))
        {
            writer.WriteStartObject();
            foreach (var property in value.EnumerateObject())
            {
                writer.WritePropertyName(property.Name);
                if (MapValues is { } map)
                {
                    map.Write(property.Value, writer);
                }
                else if (Properties!.TryGetValue(property.Name, out var field))
                {
                    field.Write(property.Value, writer);
                }
                else
                {
                    property.Value.WriteTo(writer);
                }
            }

            writer.WriteEndObject();
        }
        else
        {
            value.WriteTo(writer);
        }
    }

    // Only discover the paths that need lossless decimal handling. DuckDB validates
    // the complete type declarations when binding the schema.
    private static JsonDecimalFields? FromType(ReadOnlySpan<char> type)
    {
        type = type.Trim();
        if (type.EndsWith("]") && type.LastIndexOf('[') is var arrayStart and > 0)
        {
            return FromType(type[..arrayStart]) is { } item ? new JsonDecimalFields(ArrayItems: item) : null;
        }

        var opening = type.IndexOf('(');
        var name = (opening < 0 ? type : type[..opening]).TrimEnd();
        if (name.Equals("DECIMAL", StringComparison.OrdinalIgnoreCase) ||
            name.Equals("NUMERIC", StringComparison.OrdinalIgnoreCase) ||
            name.Equals("DEC", StringComparison.OrdinalIgnoreCase))
        {
            return Decimal;
        }

        if (opening < 0 || !type.EndsWith(")")) return null;
        var arguments = type[(opening + 1)..^1];
        if (name.Equals("MAP", StringComparison.OrdinalIgnoreCase))
        {
            var comma = FirstComma(arguments);
            return comma < arguments.Length && FromType(arguments[(comma + 1)..]) is { } item
                ? new JsonDecimalFields(MapValues: item)
                : null;
        }

        if (!name.Equals("STRUCT", StringComparison.OrdinalIgnoreCase) &&
            !name.Equals("UNION", StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        var fields = new Dictionary<string, JsonDecimalFields>();
        while (!arguments.IsEmpty)
        {
            var comma = FirstComma(arguments);
            var field = arguments[..comma].Trim();
            var identifierLength = IdentifierLength(field);
            if (identifierLength > 0 && identifierLength < field.Length &&
                FromType(field[identifierLength..]) is { } nested)
            {
                var identifier = field[..identifierLength];
                var fieldName = identifier[0] == '"'
                    ? identifier[1..^1].ToString().Replace("\"\"", "\"")
                    : identifier.ToString();
                fields[fieldName] = nested;
            }

            arguments = comma == arguments.Length ? [] : arguments[(comma + 1)..];
        }

        return fields.Count == 0 ? null : new JsonDecimalFields(Properties: fields);
    }

    private static int IdentifierLength(ReadOnlySpan<char> field)
    {
        if (field.IsEmpty) return 0;
        if (field[0] == '"')
        {
            var end = EndQuote(field, 0);
            return end < field.Length ? end + 1 : 0;
        }

        var length = 0;
        while (length < field.Length && !char.IsWhiteSpace(field[length])) length++;
        return length;
    }

    private static int FirstComma(ReadOnlySpan<char> arguments)
    {
        var depth = 0;
        for (var i = 0; i < arguments.Length; i++)
        {
            switch (arguments[i])
            {
                case '"' or '\'':
                    i = EndQuote(arguments, i);
                    break;
                case '(' or '[':
                    depth++;
                    break;
                case ')' or ']':
                    depth--;
                    break;
                case ',' when depth == 0:
                    return i;
            }
        }

        return arguments.Length;
    }

    private static int EndQuote(ReadOnlySpan<char> text, int start)
    {
        var quote = text[start];
        for (var i = start + 1; i < text.Length; i++)
        {
            if (text[i] != quote) continue;
            if (i + 1 == text.Length || text[i + 1] != quote) return i;
            i++;
        }

        return text.Length;
    }
}
