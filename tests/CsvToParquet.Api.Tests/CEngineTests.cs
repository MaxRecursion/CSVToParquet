using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;
using DuckDB.NET.Data;

namespace CsvToParquet.Api.Tests;

/// <summary>
/// The C engine routes (<c>/api/convert/c/...</c>): the same files, values, types and error messages as the Rust routes.
/// </summary>
public sealed class CEngineTests(TestApp app) : IClassFixture<TestApp>
{
    private const string RustCsvRoute = "/api/convert/csv-to-zstd-parquet";
    private const string CCsvRoute = "/api/convert/c/csv-to-zstd-parquet";
    private const string CBase64Route = "/api/convert/c/base64-csv-to-zstd-parquet";
    private const string RustJsonRoute = "/api/convert/json-to-zstd-parquet";
    private const string CJsonRoute = "/api/convert/c/json-to-zstd-parquet";

    /// <summary>NDJSON with nested objects and lists, mixed kinds, exact decimals, timestamps, escapes and non-ASCII
    /// text: every shape the JSON converters treat differently.</summary>
    private static string MixedJson()
    {
        var json = new StringBuilder();
        for (var i = 0; i < 4_000; i++)
        {
            json.Append(CultureInfo.InvariantCulture,
                $"{{\"id\":{i},\"amount\":{i * 7 % 100_000 - 50_000}.{i % 100:D2},\"zip\":\"{i % 99_999:D5}\",");
            json.Append(CultureInfo.InvariantCulture,
                $"\"at\":\"2025-01-31T10:{i % 60:D2}:00+05:30\",\"day\":\"2025-{i % 12 + 1:D2}-{i % 28 + 1:D2}\",");
            json.Append(CultureInfo.InvariantCulture, $"\"ratio\":{i % 9 + 1}.5e{i % 40 - 20},\"flag\":{(i % 2 == 0 ? "true" : "false")},");
            json.Append(CultureInfo.InvariantCulture,
                $"\"order\":{{\"lines\":[{{\"sku\":\"s{i % 13}\",\"qty\":{i % 5}}},{{\"sku\":null}}],\"tags\":{(i % 3 == 0 ? "[]" : "[\"a\",\"b\"]")}}},");
            json.Append((i % 4) switch
            {
                0 => "\"mixed\":5,",
                1 => "\"mixed\":\"five\",",
                2 => "\"mixed\":{\"k\": [1, 2]},",
                _ => ""
            });
            json.Append(CultureInfo.InvariantCulture, $"\"note\":{(i % 5 == 0 ? "null" : "\"caf\\u00e9 \\\"q\\\" 日本語 😀\"")}}}\n");
        }

        return json.ToString();
    }

    /// <summary>Every inferred type, NULLs, quoted empty strings, escaped quotes, multi-line fields and non-ASCII text.</summary>
    private static string MixedCsv()
    {
        var csv = new StringBuilder("id,amount,zip,big,ratio,day,at,at_ns,at_tz,clock,flag,note\r\n");
        for (var i = 0; i < 5_000; i++)
        {
            csv.Append(CultureInfo.InvariantCulture,
                $"{i},{i * 7 % 100_000 - 50_000}.{i % 100:D2},{i % 99_999:D5},{i + 1}12345678901234567890,{i % 9 + 1}.5e{i % 40 - 20},");
            csv.Append(CultureInfo.InvariantCulture,
                $"2025-{i % 12 + 1:D2}-{i % 28 + 1:D2},2025-01-31 10:{i % 60:D2}:00.{i % 1_000_000:D6},2025-01-31T10:00:00.{i:D9},");
            csv.Append(CultureInfo.InvariantCulture,
                $"2025-01-31T10:{i % 60:D2}:00+05:30,23:59:{i % 60:D2}.25,{(i % 2 == 0 ? "true" : "FALSE")},");
            csv.Append((i % 5) switch
            {
                0 => "",                          // NULL
                1 => "\"\"",                      // empty string
                2 => "\"say \"\"hi\"\", then\r\nleave\"",
                3 => "café 日本語 😀",
                _ => "plain"
            });
            csv.Append("\r\n");
        }

        return csv.ToString();
    }

    [Fact]
    public async Task CRoutes_AreDocumented()
    {
        using var client = app.CreateClient();
        using var openApi = JsonDocument.Parse(await client.GetStringAsync("/openapi/v1.json"));
        var paths = openApi.RootElement.GetProperty("paths");
        foreach (var (path, mediaTypes) in new Dictionary<string, string[]>
        {
            [CBase64Route] = ["text/plain", "application/octet-stream"],
            [CCsvRoute] = ["text/csv", "application/octet-stream", "multipart/form-data"],
            [CJsonRoute] = ["application/json", "application/x-ndjson", "application/ndjson"]
        })
        {
            var post = paths.GetProperty(path).GetProperty("post");
            var content = post.GetProperty("requestBody").GetProperty("content");
            foreach (var media in mediaTypes) Assert.True(content.TryGetProperty(media, out _), media);
            Assert.Contains(post.GetProperty("parameters").EnumerateArray(), p => p.GetProperty("name").GetString() == "X-Parquet-Schema");
        }
    }

    [Fact]
    public async Task CAndRust_WriteTheSameValuesAndTypes()
    {
        var csv = MixedCsv();
        var rust = await ConvertAsync(RustCsvRoute, csv);
        var c = await ConvertAsync(CCsvRoute, csv);
        try
        {
            Assert.Equal(TestApp.ParquetColumnTypes(rust.Path), TestApp.ParquetColumnTypes(c.Path));
            Assert.Equal(rust.Schema, c.Schema);
            Assert.Equal("5000", c.Rows);
            Assert.Equal("DECIMAL(18,2)", TestApp.ParquetColumnTypes(c.Path)["amount"]);
            Assert.Equal("VARCHAR", TestApp.ParquetColumnTypes(c.Path)["zip"]);
            Assert.Equal("DECIMAL(38,0)", TestApp.ParquetColumnTypes(c.Path)["big"]);
            Assert.Equal("DOUBLE", TestApp.ParquetColumnTypes(c.Path)["ratio"]);
            Assert.Equal("TIMESTAMP_NS", TestApp.ParquetColumnTypes(c.Path)["at_ns"]);
            Assert.Equal("TIMESTAMP WITH TIME ZONE", TestApp.ParquetColumnTypes(c.Path)["at_tz"]);

            using var connection = new DuckDBConnection("Data Source=:memory:");
            connection.Open();
            using var command = connection.CreateCommand();
            string Scalar(string sql)
            {
                command.CommandText = sql.Replace("{rust}", Escape(rust.Path)).Replace("{c}", Escape(c.Path));
                return Convert.ToString(command.ExecuteScalar(), CultureInfo.InvariantCulture)!;
            }

            // Row for row, value for value (EXCEPT ALL also compares NULLs and duplicates), in file order.
            Assert.Equal("0", Scalar("""
                SELECT count(*) FROM (
                  (SELECT * FROM read_parquet('{rust}', file_row_number = true) EXCEPT ALL SELECT * FROM read_parquet('{c}', file_row_number = true))
                  UNION ALL
                  (SELECT * FROM read_parquet('{c}', file_row_number = true) EXCEPT ALL SELECT * FROM read_parquet('{rust}', file_row_number = true)))
                """));
            Assert.Equal("1000", Scalar("SELECT count(*) FROM read_parquet('{c}') WHERE note IS NULL"));
            Assert.Equal("1000", Scalar("SELECT count(*) FROM read_parquet('{c}') WHERE note = ''"));
            Assert.Equal("say \"hi\", then\r\nleave", Scalar("SELECT note FROM read_parquet('{c}') WHERE id = 2"));
            Assert.StartsWith("csvparquet", Scalar("SELECT created_by FROM parquet_file_metadata('{c}')"));
            Assert.Equal("ZSTD", Scalar("SELECT string_agg(DISTINCT compression, ',') FROM parquet_metadata('{c}')"));

            // Filter push-down relies on the column statistics, which must hold the real minimum and maximum.
            Assert.Equal(Scalar("SELECT min(amount)::VARCHAR || max(amount)::VARCHAR FROM read_parquet('{rust}')"),
                Scalar("SELECT min(amount)::VARCHAR || max(amount)::VARCHAR FROM read_parquet('{c}')"));
            Assert.Equal("1", Scalar("SELECT count(*) FROM read_parquet('{c}') WHERE id = 4321 AND zip = '04321'"));
        }
        finally
        {
            File.Delete(rust.Path);
            File.Delete(c.Path);
        }
    }

    [Theory]
    [InlineData(";", "id;amount\n1;2,5\n")]
    [InlineData("tab", "id\tamount\n1\t2.5\n")]
    public async Task Base64Route_DecodesAndConverts(string delimiter, string csv)
    {
        using var client = app.CreateClient();
        using var request = new HttpRequestMessage(HttpMethod.Post, $"{CBase64Route}?delimiter={Uri.EscapeDataString(delimiter)}")
        {
            Content = new StringContent(Convert.ToBase64String(Encoding.UTF8.GetBytes(csv), Base64FormattingOptions.InsertLineBreaks),
                Encoding.UTF8, "text/plain")
        };
        using var response = await client.SendAsync(request);
        await TestApp.InspectParquetAsync(response, path =>
            Assert.Equal(delimiter == "tab" ? "DECIMAL(18,1)" : "VARCHAR", TestApp.ParquetColumnTypes(path)["amount"]));
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    [Fact]
    public async Task Multipart_WithDeclaredSchema_KeepsExactValues()
    {
        using var client = app.CreateClient();
        using var form = new MultipartFormDataContent
        {
            { new StringContent("tag,amount,extra\r\n\"desk, A\",1234567890123456.78,x\r\nB,,y\r\n", Encoding.UTF8, "text/csv"), "file", "ledger.csv" }
        };
        using var request = new HttpRequestMessage(HttpMethod.Post, CCsvRoute) { Content = form };
        request.Headers.Add("X-Parquet-Schema", """{"amount":"DECIMAL(18,2)","tag":"VARCHAR"}""");
        using var response = await client.SendAsync(request);
        Assert.Equal("""{"amount":"DECIMAL(18,2)","tag":"VARCHAR"}""", response.Headers.GetValues("X-Parquet-Schema").Single());
        await TestApp.InspectParquetAsync(response, path =>
        {
            Assert.Equal(["amount", "tag"], TestApp.ParquetColumnTypes(path).Keys);
            using var connection = new DuckDBConnection("Data Source=:memory:");
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = $"SELECT string_agg(coalesce(amount::VARCHAR, 'NULL') || '/' || tag, ';') FROM read_parquet('{Escape(path)}')";
            Assert.Equal("1234567890123456.78/desk, A;NULL/B", command.ExecuteScalar());
        });
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    [Fact]
    public async Task UnusualHeaderNames_RoundTripThroughTheSummary()
    {
        const string csv = "\"say \"\"hi\"\"\",back\\slash,\"tab\there\",\"new\nline\",café 日本,Ä,ä\n1,2,3,4,5,6,7\n";
        string? expected = null;
        foreach (var route in new[] { RustCsvRoute, CCsvRoute })
        {
            var result = await ConvertAsync(route, csv);
            try
            {
                Assert.NotNull(result.Schema);
                using var schema = JsonDocument.Parse(result.Schema);
                Assert.Equal(["say \"hi\"", "back\\slash", "tab\there", "new\nline", "café 日本", "Ä", "ä"],
                    schema.RootElement.EnumerateObject().Select(p => p.Name));
                Assert.Equal(7, TestApp.ParquetColumnTypes(result.Path).Count);
                expected ??= result.Schema;
                Assert.Equal(expected, result.Schema);
            }
            finally
            {
                File.Delete(result.Path);
            }
        }
    }

    [Fact]
    public async Task WideCsv_Succeeds_WithoutTheSchemaHeader()
    {
        // 3,000 columns: the written schema is too long for the summary and the header, but the conversion succeeds.
        var csv = new StringBuilder();
        csv.AppendJoin(',', Enumerable.Range(0, 3_000).Select(i => $"a_rather_long_column_name_{i:D4}")).Append('\n');
        csv.AppendJoin(',', Enumerable.Range(0, 3_000).Select(i => i.ToString(CultureInfo.InvariantCulture))).Append('\n');
        foreach (var route in new[] { RustCsvRoute, CCsvRoute })
        {
            var result = await ConvertAsync(route, csv.ToString());
            try
            {
                Assert.Null(result.Schema);
                Assert.Equal("1", result.Rows);
                var types = TestApp.ParquetColumnTypes(result.Path);
                Assert.Equal(3_000, types.Count);
                Assert.Equal("BIGINT", types["a_rather_long_column_name_2999"]);
            }
            finally
            {
                File.Delete(result.Path);
            }
        }
    }

    [Fact]
    public async Task ParallelRequests_EachGetTheirOwnExactFile()
    {
        // Concurrent conversions share the CPU (the C library divides its threads between them) without mixing data.
        var tasks = Enumerable.Range(0, 6).Select(async n =>
        {
            var csv = new StringBuilder("tag,amount\n");
            for (var i = 0; i < 60_000; i++) csv.Append("t").Append(n).Append(',').Append(n).Append('.').Append(i % 100).Append('\n');
            var result = await ConvertAsync(CCsvRoute, csv.ToString());
            try
            {
                Assert.Equal($"t{n}", TestApp.ParquetTags(result.Path));
                Assert.Equal(60_000, TestApp.CountParquetRows(result.Path));
            }
            finally
            {
                File.Delete(result.Path);
            }
        });
        await Task.WhenAll(tasks);
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    [Theory]
    [InlineData("a,b\n1,\"x\"y\n3,4\n5,ÿ\n", "UTF-8")] // invalid UTF-8 outranks an earlier syntax error
    [InlineData("id,name\n1,ok\n2\n", "has 1 fields but the header has 2")]
    [InlineData("a, \n1,2\n", "has no name")]
    [InlineData("a,b\r1,2\r", "CR alone")]
    public async Task Errors_MatchTheRustEngine(string csv, string expected)
    {
        // U+00FF in the test text stands for the invalid byte 0xFF.
        var bytes = csv.SelectMany(ch => ch == 'ÿ' ? [(byte)0xFF] : Encoding.UTF8.GetBytes(ch.ToString())).ToArray();
        var details = new List<string>();
        using var client = app.CreateClient();
        foreach (var route in new[] { RustCsvRoute, CCsvRoute })
        {
            using var content = new ByteArrayContent(bytes);
            content.Headers.ContentType = new System.Net.Http.Headers.MediaTypeHeaderValue("text/csv");
            using var response = await client.PostAsync(route, content);
            Assert.Equal(HttpStatusCode.UnprocessableEntity, response.StatusCode);
            using var problem = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
            details.Add(problem.RootElement.GetProperty("detail").GetString()!);
            Assert.Contains(expected, details[^1]);
        }

        Assert.Equal(details[0], details[1]);
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    [Fact]
    public async Task CAndRust_ConvertJsonToTheSameValuesAndTypes()
    {
        var json = MixedJson();
        var rust = await ConvertAsync(RustJsonRoute, json, "application/x-ndjson");
        var c = await ConvertAsync(CJsonRoute, json, "application/x-ndjson");
        try
        {
            Assert.Equal(rust.Schema, c.Schema);
            Assert.Equal("4000", c.Rows);
            var types = TestApp.ParquetColumnTypes(c.Path);
            Assert.Equal(TestApp.ParquetColumnTypes(rust.Path), types);
            Assert.Equal("DECIMAL(18,2)", types["amount"]);
            Assert.Equal("VARCHAR", types["zip"]);
            Assert.Equal("TIMESTAMP WITH TIME ZONE", types["at"]);
            Assert.Equal("DATE", types["day"]);
            Assert.Equal("DOUBLE", types["ratio"]);
            Assert.Equal("STRUCT(lines STRUCT(sku VARCHAR, qty BIGINT)[], tags VARCHAR[])", types["order"]);
            Assert.Equal("VARCHAR", types["mixed"]);

            using var connection = new DuckDBConnection("Data Source=:memory:");
            connection.Open();
            using var command = connection.CreateCommand();
            string Scalar(string sql)
            {
                command.CommandText = sql.Replace("{rust}", Escape(rust.Path)).Replace("{c}", Escape(c.Path));
                return Convert.ToString(command.ExecuteScalar(), CultureInfo.InvariantCulture)!;
            }

            Assert.Equal("0", Scalar("""
                SELECT count(*) FROM (
                  (SELECT * FROM read_parquet('{rust}', file_row_number = true) EXCEPT ALL SELECT * FROM read_parquet('{c}', file_row_number = true))
                  UNION ALL
                  (SELECT * FROM read_parquet('{c}', file_row_number = true) EXCEPT ALL SELECT * FROM read_parquet('{rust}', file_row_number = true)))
                """));
            Assert.Equal("{\"k\": [1, 2]}", Scalar("SELECT mixed FROM read_parquet('{c}') WHERE id = 2"));
            Assert.Equal("\"five\"", Scalar("SELECT mixed FROM read_parquet('{c}') WHERE id = 1"));
            Assert.Equal("café \"q\" 日本語 😀", Scalar("SELECT note FROM read_parquet('{c}') WHERE id = 1"));
            Assert.Equal("s4", Scalar("SELECT \"order\".lines[1].sku FROM read_parquet('{c}') WHERE id = 4"));
            Assert.Equal("0", Scalar("SELECT len(\"order\".tags) FROM read_parquet('{c}') WHERE id = 3"));
            Assert.Equal(Scalar("SELECT sum(amount)::VARCHAR FROM read_parquet('{rust}')"),
                Scalar("SELECT sum(amount)::VARCHAR FROM read_parquet('{c}')"));
            Assert.StartsWith("csvparquet", Scalar("SELECT created_by FROM parquet_file_metadata('{c}')"));
        }
        finally
        {
            File.Delete(rust.Path);
            File.Delete(c.Path);
        }
    }

    [Fact]
    public async Task JsonWithDeclaredSchema_KeepsExactValuesAndSkipsOtherKeys()
    {
        var json = """[{"amount":"12.50","id":1,"skip":{"x":[1]}},{"id":2,"amount":0.1}]""";
        using var client = app.CreateClient();
        using var request = new HttpRequestMessage(HttpMethod.Post, CJsonRoute)
        {
            Content = new StringContent(json, Encoding.UTF8, "application/json")
        };
        request.Headers.Add("X-Parquet-Schema", """{"id":"INTEGER","amount":"DECIMAL(10,2)"}""");
        using var response = await client.SendAsync(request);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal("""{"id":"INTEGER","amount":"DECIMAL(10,2)"}""", response.Headers.GetValues("X-Parquet-Schema").Single());
        var path = Path.Combine(Path.GetTempPath(), $"c-engine-test-{Guid.NewGuid():N}.parquet");
        await File.WriteAllBytesAsync(path, await response.Content.ReadAsByteArrayAsync());
        try
        {
            using var connection = new DuckDBConnection("Data Source=:memory:");
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = $"SELECT string_agg(amount::VARCHAR, ',' ORDER BY id) FROM read_parquet('{Escape(path)}')";
            Assert.Equal("12.50,0.10", command.ExecuteScalar());
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Theory]
    [InlineData("{\"a\":1}\n{\"a\":2,}", "line 2 (byte 15): expected a property name")]
    [InlineData("{\"a\":1,\"a\":2}", "duplicate key \"a\" in one object")]
    [InlineData("{\"a\":1}\n{\"A\":2}", "differ only in case")]
    [InlineData("{\"a\":\"\\ud800\"}", "an unpaired UTF-16 surrogate escape")]
    [InlineData("[{\"a\":1},]", "each array element must be an object")]
    [InlineData("{\"a\":\"ÿ\"}\n{\"a\":", "not valid UTF-8")] // invalid UTF-8 outranks a later syntax error
    public async Task JsonErrors_MatchTheRustEngine(string json, string expected)
    {
        // U+00FF in the test text stands for the invalid byte 0xFF.
        var bytes = json.SelectMany(ch => ch == 'ÿ' ? [(byte)0xFF] : Encoding.UTF8.GetBytes(ch.ToString())).ToArray();
        var details = new List<string>();
        using var client = app.CreateClient();
        foreach (var route in new[] { RustJsonRoute, CJsonRoute })
        {
            using var content = new ByteArrayContent(bytes);
            content.Headers.ContentType = new System.Net.Http.Headers.MediaTypeHeaderValue("application/x-ndjson");
            using var response = await client.PostAsync(route, content);
            Assert.Equal(HttpStatusCode.UnprocessableEntity, response.StatusCode);
            using var problem = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
            details.Add(problem.RootElement.GetProperty("detail").GetString()!);
            Assert.Contains(expected, details[^1]);
        }

        Assert.Equal(details[0], details[1]);
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    private sealed record Converted(string Path, string? Rows, string? Schema);

    private async Task<Converted> ConvertAsync(string route, string body, string mediaType = "text/csv")
    {
        using var client = app.CreateClient();
        using var response = await client.PostAsync(route, new StringContent(body, Encoding.UTF8, mediaType));
        if (!response.IsSuccessStatusCode) Assert.Fail(await response.Content.ReadAsStringAsync());
        var path = Path.Combine(Path.GetTempPath(), $"c-engine-test-{Guid.NewGuid():N}.parquet");
        await File.WriteAllBytesAsync(path, await response.Content.ReadAsByteArrayAsync());
        return new Converted(path,
            response.Headers.TryGetValues("X-Parquet-Rows", out var rows) ? rows.Single() : null,
            response.Headers.TryGetValues("X-Parquet-Schema", out var schema) ? schema.Single() : null);
    }

    private static string Escape(string path) => path.Replace("'", "''");
}
