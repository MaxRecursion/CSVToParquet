using System.Text;

namespace CsvToParquet.Api;

internal static class DuckDbCsv
{
    internal static string Select(string path, IReadOnlyDictionary<string, string>? schema, long sampleRows, bool commaDelimited)
    {
        var options = $"hive_partitioning=false, allow_quoted_nulls=false, sample_size={sampleRows}";
        if (commaDelimited) options += ", delim=','";
        if (commaDelimited || schema is not null) options += ", header=true";
        var columns = "*";
        if (schema is not null)
        {
            var layout = string.Join(", ", schema.Select(pair => $"{Literal(pair.Key)}: {Literal(pair.Value)}"));
            if (commaDelimited && HeaderMatches(path, schema.Keys))
                options += $", auto_detect=false, columns={{{layout}}}";
            else
            {
                options += $", types={{{layout}}}";
                columns = string.Join(", ", schema.Keys.Select(name => "\"" + name.Replace("\"", "\"\"") + "\""));
            }
        }
        return $"SELECT {columns} FROM read_csv({Literal(path)}, {options})";
    }

    private static string Literal(string text) => "'" + text.Replace("'", "''") + "'";

    // Only skip dialect/type inference for the simple, exact full-header case. Complex quoted headers, reordered columns
    // and projections still use DuckDB's named reader.
    private static bool HeaderMatches(string path, IEnumerable<string> names)
    {
        var header = string.Join(",", names);
        if (names.Any(name => name.IndexOfAny([',', '"', '\r', '\n']) >= 0)) return false;
        var expected = Encoding.UTF8.GetBytes(header);
        using var file = File.OpenRead(path);
        var bytes = new byte[expected.Length];
        if (file.Length < bytes.Length) return false;
        file.ReadExactly(bytes);
        if (!bytes.AsSpan().SequenceEqual(expected)) return false;
        var next = file.ReadByte();
        return next is -1 or '\n' || (next == '\r' && file.ReadByte() == '\n');
    }
}
