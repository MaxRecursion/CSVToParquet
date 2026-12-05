namespace CsvToParquet.Api;

public enum JsonInputFormat
{
    Auto,
    Array,
    Ndjson
}

public sealed record JsonReadOptions(
    JsonInputFormat Format = JsonInputFormat.Auto,
    IReadOnlyDictionary<string, string>? Schema = null,
    string? DateFormat = null,
    string? TimestampFormat = null)
{
    internal string Select(string path) => $"SELECT * FROM read_json({Literal(path)}, {BuildReaderOptions()})";

    private string BuildReaderOptions()
    {
        var format = Format switch
        {
            JsonInputFormat.Array => "array",
            JsonInputFormat.Ndjson => "newline_delimited",
            JsonInputFormat.Auto => "auto",
            _ => throw new ArgumentOutOfRangeException(nameof(Format))
        };
        var options = new List<string>
        {
            $"format = '{format}'", "records = 'true'", "compression = 'uncompressed'", "hive_partitioning = false"
        };
        if (Schema is { Count: > 0 })
        {
            var columns = string.Join(", ", Schema.Select(column => $"{Literal(column.Key)}: {Literal(column.Value)}"));
            options.Add($"auto_detect = false, columns = {{{columns}}}");
        }
        else
        {
            // Include properties introduced after the default inference sample.
            options.Add("sample_size = -1");
        }

        if (DateFormat is not null)
        {
            options.Add($"dateformat = {Literal(DateFormat)}");
        }

        if (TimestampFormat is not null)
        {
            options.Add($"timestampformat = {Literal(TimestampFormat)}");
        }

        return string.Join(", ", options);
    }

    // DuckDB parses type names from strings. Keep column names and types inside SQL literals.
    private static string Literal(string value) => $"'{value.Replace("'", "''")}'";
}
