using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using DuckDB.NET.Data;

namespace CsvToParquet.Api.Tests;

/// <summary>
/// Values must come back exactly as sent, on every route and from both native engines (Rust and C), read back with DuckDB
/// (the engine the Blazor client queries with).
/// </summary>
public sealed class AccuracyTests(TestApp app) : IClassFixture<TestApp>
{
    private const string CsvRoute = "/api/convert/csv-to-zstd-parquet";
    private const string Base64Route = "/api/convert/base64-csv-to-zstd-parquet";
    private const string JsonRoute = "/api/convert/json-to-zstd-parquet";
    private const string CCsvRoute = "/api/convert/c/csv-to-zstd-parquet";
    private const string CBase64Route = "/api/convert/c/base64-csv-to-zstd-parquet";

    /// <summary>The CSV route of each engine.</summary>
    private static readonly string[] CsvRoutes = [CsvRoute, CCsvRoute];

    /// <summary>Each case: the column's values as CSV text and the DuckDB type the column must get.</summary>
    public static TheoryData<string, string[], string> InferenceCases => new()
    {
        { "zip", ["00501", "02134", "10001"], "VARCHAR" },
        { "phone", ["+14155551234", "+442071838750"], "VARCHAR" },
        { "padded", [" 42", "7 "], "VARCHAR" },
        { "hex", ["0x1F", "0x20"], "VARCHAR" },
        { "money", ["1200.05", "0.10", "-0.30", "19"], "DECIMAL(18,2)" },
        { "precise", ["123456789.123456789", "0.000000001"], "DECIMAL(18,9)" },
        { "huge", ["12345678901234567890", "1"], "DECIMAL(38,0)" },
        { "integers", ["9223372036854775807", "-9223372036854775808", "0"], "BIGINT" },
        { "scientific", ["1e5", "2.5E-3"], "DOUBLE" },
        { "tiny", ["0." + new string('0', 330) + "1"], "VARCHAR" },
        { "dates", ["2025-01-31", "2024-02-29"], "DATE" },
        { "bad_date", ["2025-01-31", "2025-02-30"], "VARCHAR" },
        { "us_date", ["01/31/2025", "12/01/2025"], "VARCHAR" },
        { "timestamps", ["2025-01-31 10:00:00", "2025-01-31T23:59:59.123456"], "TIMESTAMP" },
        { "nanos", ["2025-01-31 10:00:00.123456789", "2025-01-31 10:00:00.000000001"], "TIMESTAMP_NS" },
        { "offsets", ["2025-01-31T10:00:00Z", "2025-01-31T15:30:00+05:30"], "TIMESTAMP WITH TIME ZONE" },
        { "time", ["10:30:00", "23:59:59.5"], "TIME" },
        { "flags", ["true", "false", "TRUE"], "BOOLEAN" },
        { "unicode", ["café", "日本語", "😀"], "VARCHAR" },
    };

    [Theory]
    [MemberData(nameof(InferenceCases))]
    public async Task CsvAndBase64_InferLosslessTypes(string column, string[] values, string expectedType)
    {
        var csv = $"id,{column}\n" + string.Concat(values.Select((v, i) => $"{i},{v}\n"));
        foreach (var route in new[] { CsvRoute, Base64Route, CCsvRoute, CBase64Route })
        {
            using var response = await PostAsync(route, csv);
            await TestApp.InspectParquetAsync(response, path =>
            {
                Assert.Equal(expectedType, TestApp.ParquetColumnTypes(path)[column]);
                var text = ReadText(path, column);
                for (var i = 0; i < values.Length; i++) AssertSameValue(values[i], text[i], expectedType);
            });
            Assert.Equal(values.Length.ToString(), response.Headers.GetValues("X-Parquet-Rows").Single());
        }
    }

    [Fact]
    public async Task LateValues_DecideTheType_NotASample()
    {
        // DuckDB's default 20,480-row sample would type this BIGINT and silently round 12.5 to 13.
        var csv = new StringBuilder("v,code\n");
        for (var i = 0; i < 30_000; i++) csv.Append(i).Append(',').Append(i + 1).Append('\n');
        csv.Append("12.5,007\n");
        foreach (var route in new[] { CsvRoute, CCsvRoute, "/api/convert" })
        {
            using var response = await PostAsync(route, csv.ToString());
            await TestApp.InspectParquetAsync(response, path =>
            {
                var types = TestApp.ParquetColumnTypes(path);
                Assert.NotEqual("BIGINT", types["v"]);
                Assert.Equal("VARCHAR", types["code"]);
                Assert.Equal("12.5", Query(path, "SELECT v::VARCHAR FROM read_parquet('{0}') WHERE code = '007'"));
            });
        }
    }

    [Fact]
    public async Task Json_KeepsExactNumbersAndProducerTypedStrings()
    {
        const string json = """
            [{"id":1,"amount":123456789123456789.123456,"zip":"00501","count":"42","when":"2025-01-31T10:00:00+01:00","nested":{"rate":0.000001}},
             {"id":2,"amount":-0.5,"zip":"02134","count":"7","when":"2025-01-31T09:00:00Z","nested":null}]
            """;
        using var response = await PostAsync(JsonRoute, json, "application/json");
        await TestApp.InspectParquetAsync(response, path =>
        {
            var types = TestApp.ParquetColumnTypes(path);
            Assert.Equal("DECIMAL(38,6)", types["amount"]);
            Assert.Equal("VARCHAR", types["zip"]);
            Assert.Equal("VARCHAR", types["count"]); // a JSON string is never turned into a number
            Assert.Equal("TIMESTAMP WITH TIME ZONE", types["when"]);
            Assert.Equal("STRUCT(rate DECIMAL(18,6))", types["nested"]);
            Assert.Equal("123456789123456789.123456", Query(path, "SELECT amount::VARCHAR FROM read_parquet('{0}') WHERE id = 1"));
            Assert.Equal("-0.500000", Query(path, "SELECT amount::VARCHAR FROM read_parquet('{0}') WHERE id = 2"));
            Assert.Equal("0.000001", Query(path, "SELECT nested.rate::VARCHAR FROM read_parquet('{0}') WHERE id = 1"));
            Assert.Equal("1", Query(path, "SELECT count(DISTINCT \"when\")::VARCHAR FROM read_parquet('{0}')"));
        });
        using var schema = JsonDocument.Parse(response.Headers.GetValues("X-Parquet-Schema").Single());
        Assert.Equal("DECIMAL(38,6)", schema.RootElement.GetProperty("amount").GetString());
    }

    [Fact]
    public async Task SameData_GivesTheSameFileTypes_FromCsvAndJson()
    {
        const string csv = "id,amount,day,label\n1,10.50,2025-01-01,a\n2,-3.25,2025-02-28,b\n";
        const string ndjson = """
            {"id":1,"amount":10.50,"day":"2025-01-01","label":"a"}
            {"id":2,"amount":-3.25,"day":"2025-02-28","label":"b"}
            """;
        Dictionary<string, string>? fromCsv = null, fromC = null, fromJson = null;
        using (var response = await PostAsync(CsvRoute, csv))
            await TestApp.InspectParquetAsync(response, path => fromCsv = TestApp.ParquetColumnTypes(path));
        using (var response = await PostAsync(CCsvRoute, csv))
            await TestApp.InspectParquetAsync(response, path => fromC = TestApp.ParquetColumnTypes(path));
        using (var response = await PostAsync(JsonRoute, ndjson, "application/x-ndjson"))
            await TestApp.InspectParquetAsync(response, path => fromJson = TestApp.ParquetColumnTypes(path));
        Assert.Equal(fromCsv, fromJson);
        Assert.Equal(fromCsv, fromC);
    }

    [Theory]
    [InlineData(CsvRoute, "v\n16777217\n", "text/csv")]
    [InlineData(CCsvRoute, "v\n16777217\n", "text/csv")]
    [InlineData(JsonRoute, """[{"v":16777217}]""", "application/json")]
    [InlineData("/api/convert/c/json-to-zstd-parquet", """[{"v":16777217}]""", "application/json")]
    public async Task DeclaredFloatRejectsAnIntegerThatWouldRound(string route, string body, string media)
    {
        using var response = await PostAsync(route, body, media, schema: """{"v":"FLOAT"}""");
        Assert.Equal(HttpStatusCode.UnprocessableEntity, response.StatusCode);
        Assert.Contains("16777217", await Problem(response));
    }

    [Theory]
    [InlineData(JsonRoute)]
    [InlineData("/api/convert/c/json-to-zstd-parquet")]
    public async Task MixedJsonTokensKeepTheirOriginalKindsAfterAStringSchemaIsCached(string route)
    {
        using var warm = await PostAsync(route, """[{"v":"one"}]""", "application/json");
        warm.EnsureSuccessStatusCode();
        using var result = await PostAsync(route, """[{"v":1},{"v":"1"},{"v":true},{"v":null}]""", "application/json");
        await TestApp.InspectParquetAsync(result, path =>
        {
            Assert.Equal(["1", "\"1\"", "true", null], ReadText(path, "v"));
            Assert.Equal("UBIGINT,VARCHAR,BOOLEAN", Query(path, """
                SELECT string_agg(json_type(v), ',' ORDER BY file_row_number)
                FROM read_parquet('{0}', file_row_number=true)
                """));
        });
    }

    [Theory]
    [InlineData(CsvRoute)]
    [InlineData(CCsvRoute)]
    public async Task DeclaredSchema_NeverRounds_AndExplainsWhere(string route)
    {
        using var response = await PostAsync(route, "id,amount\n1,1.20\n2,1.235\n",
            schema: """{"id":"BIGINT","amount":"DECIMAL(10,2)"}""");
        Assert.Equal(HttpStatusCode.UnprocessableEntity, response.StatusCode);
        var problem = await Problem(response);
        Assert.Contains("line 3", problem);
        Assert.Contains("1.235", problem);
        Assert.Contains("amount", problem);
    }

    [Theory]
    [InlineData("id,name\n1,ok\n2\n", "line 3")]
    [InlineData("id,name\n1,\"never closed\n", "never closed")]
    [InlineData("id,name\n1,bad\"quote\n", "quote")]
    [InlineData("id,ID\n1,2\n", "repeats")]
    public async Task MalformedCsv_Returns422WithLocation(string csv, string expected)
    {
        var details = new List<string>();
        foreach (var route in CsvRoutes)
        {
            using var response = await PostAsync(route, csv);
            Assert.Equal(HttpStatusCode.UnprocessableEntity, response.StatusCode);
            Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
            details.Add(await Problem(response));
            Assert.Contains(expected, details[^1]);
            Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
        }

        Assert.Equal(details[0], details[1]); // both engines explain the problem in the same words
    }

    [Fact]
    public async Task InvalidUtf8_Returns422()
    {
        using var content = new ByteArrayContent([.. "id,name\n1,"u8, 0xFF, (byte)'\n']);
        content.Headers.ContentType = new MediaTypeHeaderValue("text/csv");
        using var client = app.CreateClient();
        foreach (var route in CsvRoutes)
        {
            using var response = await client.PostAsync(route, content);
            Assert.Equal(HttpStatusCode.UnprocessableEntity, response.StatusCode);
            Assert.Contains("UTF-8", await Problem(response));
        }
    }

    [Theory]
    [InlineData(";", "id;amount\n1;2,5\n")]
    [InlineData("tab", "id\tamount\n1\t2,5\n")]
    [InlineData("|", "id|amount\n1|2,5\n")]
    public async Task Delimiter_IsConfigurable(string delimiter, string csv)
    {
        foreach (var route in CsvRoutes)
        {
            using var response = await PostAsync($"{route}?delimiter={Uri.EscapeDataString(delimiter)}", csv);
            await TestApp.InspectParquetAsync(response, path =>
            {
                Assert.Equal("VARCHAR", TestApp.ParquetColumnTypes(path)["amount"]);
                Assert.Equal("2,5", Query(path, "SELECT amount FROM read_parquet('{0}')"));
            });
        }
    }

    [Theory]
    [InlineData(CsvRoute + "?level=0", "text/csv")]
    [InlineData(CsvRoute + "?delimiter=ab", "text/csv")]
    [InlineData(CsvRoute + "?delimiter=%22", "text/csv")]
    [InlineData(JsonRoute + "?delimiter=;", "application/json")]
    [InlineData(CCsvRoute + "?level=23", "text/csv")]
    [InlineData(CCsvRoute + "?delimiter=%0A", "text/csv")]
    public async Task BadOptions_Return400(string route, string media)
    {
        using var response = await PostAsync(route, media == "text/csv" ? "id\n1\n" : "[{\"id\":1}]", media);
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
    }

    [Theory]
    [InlineData("""{"id":"BLOB"}""", "unsupported type \"BLOB\"")]
    [InlineData("""{"id":"DECIMAL(39,2)"}""", "DECIMAL needs precision 1-38")]
    [InlineData("""{"id":"DECIMAL(5,6)"}""", "DECIMAL needs precision 1-38")]
    [InlineData("""{"id":"DECIMAL(x,2)"}""", "bad DECIMAL precision")]
    public async Task UnsupportedSchemaType_Returns400(string schema, string expected)
    {
        var details = new List<string>();
        foreach (var route in CsvRoutes)
        {
            using var response = await PostAsync(route, "id\n1\n", schema: schema);
            Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
            details.Add(await Problem(response));
            Assert.Contains(expected, details[^1]);
        }

        Assert.Equal(details[0], details[1]);
    }

    [Fact]
    public async Task ManyRowGroups_KeepRowOrderAndExactTotals()
    {
        var csv = new StringBuilder("id,amount\n");
        decimal total = 0;
        for (var i = 0; i < 400_000; i++)
        {
            var amount = (i % 100_000 - 50_000) / 100m;
            total += amount;
            csv.Append(i).Append(',').Append(amount.ToString("F2", System.Globalization.CultureInfo.InvariantCulture)).Append('\n');
        }

        foreach (var route in CsvRoutes)
        {
            using var response = await PostAsync(route, csv.ToString());
            await TestApp.InspectParquetAsync(response, path =>
            {
                Assert.Equal(total.ToString("F2", System.Globalization.CultureInfo.InvariantCulture),
                    Query(path, "SELECT sum(amount)::VARCHAR FROM read_parquet('{0}')"));
                Assert.Equal("0", Query(path,
                    "SELECT count(*)::VARCHAR FROM read_parquet('{0}', file_row_number = true) WHERE id <> file_row_number"));
                Assert.True(long.Parse(Query(path, "SELECT count(*)::VARCHAR FROM parquet_metadata('{0}') WHERE column_id = 0")) > 1);
            });
        }
    }

    private async Task<HttpResponseMessage> PostAsync(string route, string body, string media = "text/csv", string? schema = null)
    {
        var client = app.CreateClient();
        var base64 = route.Contains("/base64-csv-", StringComparison.Ordinal);
        var payload = base64
            ? Convert.ToBase64String(Encoding.UTF8.GetBytes(body), Base64FormattingOptions.InsertLineBreaks)
            : body;
        using var request = new HttpRequestMessage(HttpMethod.Post, route)
        {
            Content = new StringContent(payload, Encoding.UTF8, base64 ? "text/plain" : media)
        };
        if (schema is not null) request.Headers.Add("X-Parquet-Schema", schema);
        return await client.SendAsync(request);
    }

    private static async Task<string> Problem(HttpResponseMessage response)
    {
        using var problem = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        return problem.RootElement.GetProperty("detail").GetString() ?? "";
    }

    /// <summary>The column's values in file order, as DuckDB renders them.</summary>
    private static List<string?> ReadText(string path, string column)
    {
        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        // TIMESTAMPTZ renders in the session time zone; pin it to UTC and compare instants.
        command.CommandText = $"SET TimeZone = 'UTC'; SELECT \"{column}\"::VARCHAR FROM read_parquet('{path.Replace("'", "''")}', file_row_number = true) ORDER BY file_row_number";
        using var reader = command.ExecuteReader();
        var values = new List<string?>();
        while (reader.Read()) values.Add(reader.IsDBNull(0) ? null : reader.GetString(0));
        return values;
    }

    private static void AssertSameValue(string sent, string? read, string type)
    {
        Assert.NotNull(read);
        switch (type)
        {
            case "VARCHAR":
                Assert.Equal(sent, read);
                break;
            case "BOOLEAN":
                Assert.Equal(bool.Parse(sent), bool.Parse(read));
                break;
            case "DOUBLE":
                Assert.Equal(double.Parse(sent, System.Globalization.CultureInfo.InvariantCulture),
                    double.Parse(read, System.Globalization.CultureInfo.InvariantCulture));
                break;
            case var t when t.StartsWith("DECIMAL", StringComparison.Ordinal) || t == "BIGINT":
                Assert.Equal(decimal.Parse(sent, System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture),
                    decimal.Parse(read, System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture));
                break;
            case "TIMESTAMP WITH TIME ZONE":
                Assert.Equal(DateTimeOffset.Parse(sent, System.Globalization.CultureInfo.InvariantCulture),
                    DateTimeOffset.Parse(read, System.Globalization.CultureInfo.InvariantCulture));
                break;
            default:
                // DATE, TIME, TIMESTAMP and TIMESTAMP_NS: DuckDB renders ISO text; compare after normalising the separator
                // and trailing fractional zeros.
                static string Normal(string s) => s.Replace('T', ' ').TrimEnd('0').TrimEnd('.');
                Assert.Equal(Normal(sent), Normal(read));
                break;
        }
    }

    private static string Query(string path, string sql)
    {
        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = string.Format(System.Globalization.CultureInfo.InvariantCulture, sql, path.Replace("'", "''"));
        return Convert.ToString(command.ExecuteScalar(), System.Globalization.CultureInfo.InvariantCulture)!;
    }
}
