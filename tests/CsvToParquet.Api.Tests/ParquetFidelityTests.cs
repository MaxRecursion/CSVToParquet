using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using DuckDB.NET.Data;

namespace CsvToParquet.Api.Tests;

public sealed class ParquetFidelityTests
{
    [Theory]
    [InlineData("/api/convert", "text/csv")]
    [InlineData("/api/convert/json-to-parquet", "application/json")]
    [InlineData("/api/convert/base64-csv-to-zstd-parquet", "text/plain")]
    [InlineData("/api/convert/csv-to-zstd-parquet", "text/csv")]
    [InlineData("/api/convert/csv-to-zstd-parquet", "multipart/form-data")]
    [InlineData("/api/convert/json-to-zstd-parquet", "application/json")]
    [InlineData("/api/convert/json-to-zstd-parquet", "application/x-ndjson")]
    [InlineData("/api/convert/c/base64-csv-to-zstd-parquet", "text/plain")]
    [InlineData("/api/convert/c/csv-to-zstd-parquet", "text/csv")]
    [InlineData("/api/convert/c/csv-to-zstd-parquet", "multipart/form-data")]
    [InlineData("/api/convert/c/json-to-zstd-parquet", "application/json")]
    [InlineData("/api/convert/c/json-to-zstd-parquet", "application/x-ndjson")]
    [InlineData("/api/convert/rust/base64csv-to-parquet", "text/plain")]
    [InlineData("/api/convert/rust/csv-to-parquet", "text/csv")]
    [InlineData("/api/convert/rust/json-to-parquet", "application/json")]
    [InlineData("/api/convert/c/base64csv-to-parquet", "text/plain")]
    [InlineData("/api/convert/c/csv-to-parquet", "text/csv")]
    [InlineData("/api/convert/c/json-to-parquet", "application/json")]
    [InlineData("/api/convert/duckdb/base64csv-to-parquet", "text/plain")]
    [InlineData("/api/convert/duckdb/csv-to-parquet", "text/csv")]
    [InlineData("/api/convert/duckdb/json-to-parquet", "application/json")]
    public async Task UploadedFileMatchesEveryTypedSourceValueAndDuplicate(string route, string format)
    {
        await using var app = new TestApp { HostSettings = { ["NativeComparison:Enabled"] = "true" } };
        using var client = app.CreateClient();
        using var reference = new DuckDBConnection("Data Source=:memory:");
        reference.Open();
        using var sql = reference.CreateCommand();
        // Each pair is intentionally identical, including its transaction ID.
        sql.CommandText = """
            CREATE TABLE expected AS
            SELECT
                lpad(k::VARCHAR, 9, '0') AS account,
                (9007199254740993::BIGINT + k) AS transaction_id,
                CASE WHEN k % 7 = 1 THEN NULL ELSE
                    ((123456789123456789.123456 + k::BIGINT * 0.000001)
                      * CASE WHEN k % 2 = 0 THEN 1 ELSE -1 END)::DECIMAL(28,6) END AS amount,
                CASE WHEN k % 7 = 1 THEN NULL ELSE DATE '2024-02-29' + (k % 21)::INT END AS posting_date,
                CASE WHEN k % 7 = 1 THEN NULL ELSE TIMESTAMPTZ '2024-02-29 23:59:59.123456+00' END AS posted_at,
                CASE WHEN k % 7 = 1 THEN NULL ELSE k % 2 = 0 END AS settled,
                CASE k % 6 WHEN 0 THEN '' WHEN 1 THEN NULL WHEN 2 THEN '  leading and trailing  '
                    WHEN 3 THEN 'révision, "東京"' || chr(13) || chr(10) || 'line two'
                    WHEN 4 THEN 'NULL' ELSE '000007' END AS note
            FROM (SELECT i, i // 2 AS k FROM range(40000) r(i)) ORDER BY i;
            """;
        sql.ExecuteNonQuery();
        var schema = Describe(sql, "expected");
        using var request = new HttpRequestMessage(HttpMethod.Post, route)
        {
            Content = CreateUpload(sql, app.WorkDirectory, format)
        };
        request.Headers.Add("X-Parquet-Schema", JsonSerializer.Serialize(schema));
        using var response = await client.SendAsync(request);

        await TestApp.InspectParquetAsync(response, path =>
        {
            sql.CommandText = $"CREATE VIEW result AS SELECT * FROM read_parquet('{path.Replace("'", "''")}')";
            sql.ExecuteNonQuery();
            // A set operation could silently coerce mismatched types. Check the physical
            // column order, names and logical types before comparing the rows.
            Assert.Equal(schema.ToArray(), Describe(sql, "result").ToArray());
            sql.CommandText = """
                SELECT (SELECT count(*) FROM result),
                       (SELECT count(*) FROM (FROM expected EXCEPT ALL FROM result)),
                       (SELECT count(*) FROM (FROM result EXCEPT ALL FROM expected))
                """;
            using var counts = sql.ExecuteReader();
            Assert.True(counts.Read());
            Assert.Equal(40_000L, counts.GetInt64(0));
            Assert.Equal(0L, counts.GetInt64(1)); // missing source rows, including duplicates
            Assert.Equal(0L, counts.GetInt64(2)); // extra rows, including duplicates
        });
    }

    private static Dictionary<string, string> Describe(DuckDBCommand sql, string relation)
    {
        sql.CommandText = $"DESCRIBE {relation}";
        using var reader = sql.ExecuteReader();
        var schema = new Dictionary<string, string>();
        while (reader.Read()) schema.Add(reader.GetString(0), reader.GetString(1));
        return schema;
    }

    private static HttpContent CreateUpload(DuckDBCommand sql, string directory, string format)
    {
        var isJson = format is "application/json" or "application/x-ndjson";
        var path = Path.Combine(directory, "reference-input");
        const string select = """
            SELECT account, transaction_id, amount, posting_date::VARCHAR AS posting_date,
                CASE WHEN posted_at IS NOT NULL THEN '2024-03-01T05:29:59.123456+05:30' END AS posted_at,
                settled, note FROM expected ORDER BY rowid
            """;
        if (isJson)
        {
            // DuckDB's JSON exporter converts fractional number tokens through DOUBLE.
            // Serialize the decimal text from the source table directly into each record.
            sql.CommandText = $"""
                SELECT to_json(struct_pack(account := account, transaction_id := transaction_id,
                    posting_date := posting_date, posted_at := posted_at, settled := settled, note := note))::VARCHAR,
                    coalesce(amount::VARCHAR, 'null') FROM ({select})
                """;
            using var rows = sql.ExecuteReader();
            using var writer = new StreamWriter(path, false, new UTF8Encoding(false));
            var array = format == "application/json";
            if (array) writer.Write('[');
            bool first = true;
            while (rows.Read())
            {
                if (array && !first) writer.Write(',');
                first = false;
                var record = rows.GetString(0);
                writer.Write(record.AsSpan(0, record.Length - 1));
                writer.Write(",\"amount\":");
                writer.Write(rows.GetString(1));
                writer.WriteLine('}');
            }
            if (array) writer.Write(']');
        }
        else
        {
            sql.CommandText = $"COPY ({select}) TO '{path.Replace("'", "''")}' (FORMAT CSV, HEADER true, FORCE_QUOTE (account, note))";
            sql.ExecuteNonQuery();
        }
        byte[] bytes = File.ReadAllBytes(path);
        if (format == "text/plain")
            return new StringContent(Convert.ToBase64String(bytes, Base64FormattingOptions.InsertLineBreaks), Encoding.UTF8, format);
        var data = new ByteArrayContent(bytes);
        data.Headers.ContentType = new MediaTypeHeaderValue(format == "multipart/form-data" ? "text/csv" : format);
        return format == "multipart/form-data" ? new MultipartFormDataContent { { data, "file", "ledger.csv" } } : data;
    }
}
