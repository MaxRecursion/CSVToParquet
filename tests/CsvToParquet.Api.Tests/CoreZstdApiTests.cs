using System.IO.Pipelines;
using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using DuckDB.NET.Data;

namespace CsvToParquet.Api.Tests;

public sealed class CoreZstdApiTests(TestApp app) : IClassFixture<TestApp>
{
    private const string Base64Route = "/api/convert/base64-csv-to-zstd-parquet";
    private const string CsvRoute = "/api/convert/csv-to-zstd-parquet";
    private const string JsonRoute = "/api/convert/json-to-zstd-parquet";
    private const string Csv = "tag,amount\r\n\"desk, A\",1234567890123456.78\r\nB,\r\n";
    private const string JsonRecord = """{"tag":"desk, A","amount":1234567890123456.78}""";
    private const string NullRecord = """{"tag":"B","amount":null}""";

    [Fact]
    public async Task DefaultOpenApiListsNewAndLegacyRoutes()
    {
        using var client = app.CreateClient();
        using var openApi = JsonDocument.Parse(await client.GetStringAsync("/openapi/v1.json"));
        var paths = openApi.RootElement.GetProperty("paths");
        Assert.True(paths.TryGetProperty("/api/convert", out _));
        Assert.True(paths.TryGetProperty("/api/convert/json-to-parquet", out _));
        foreach (var (path, mediaTypes) in new Dictionary<string, string[]>
        {
            [Base64Route] = ["text/plain"],
            [JsonRoute] = ["application/json", "application/x-ndjson"],
            [CsvRoute] = ["text/csv", "application/octet-stream", "multipart/form-data"]
        })
        {
            var post = paths.GetProperty(path).GetProperty("post");
            var content = post.GetProperty("requestBody").GetProperty("content");
            foreach (var media in mediaTypes) Assert.True(content.TryGetProperty(media, out _), media);
            Assert.True(post.GetProperty("responses").GetProperty("200").GetProperty("content")
                .TryGetProperty("application/vnd.apache.parquet", out _));
        }
    }

    [Theory]
    [InlineData(Base64Route, "text/plain")]
    [InlineData(JsonRoute, "application/json")]
    [InlineData(JsonRoute, "application/x-ndjson")]
    [InlineData(CsvRoute, "text/csv")]
    [InlineData(CsvRoute, "application/octet-stream")]
    [InlineData(CsvRoute, "multipart/form-data")]
    public async Task DefaultRoutes_ReturnRustWrittenZstdFileWithExactValues(string route, string media)
    {
        using var client = app.CreateClient();
        using var request = new HttpRequestMessage(HttpMethod.Post, route)
        {
            Content = media switch
            {
                "application/json" => Text($"[{JsonRecord},{NullRecord}]", media),
                "application/x-ndjson" => Text($"{JsonRecord}\n{NullRecord}\n", media),
                "text/plain" => Text(Convert.ToBase64String(Encoding.UTF8.GetBytes(Csv)), media),
                "multipart/form-data" => new MultipartFormDataContent { { Text(Csv, "text/csv"), "file", "ledger.csv" } },
                _ => Text(Csv, media)
            }
        };
        request.Headers.Add("X-Parquet-Schema", """{"tag":"VARCHAR","amount":"DECIMAL(18,2)"}""");
        using var response = await client.SendAsync(request);
        await TestApp.InspectParquetAsync(response, path =>
        {
            Assert.Equal("ZSTD", TestApp.ParquetCompression(path));
            Assert.Equal("DECIMAL(18,2)", TestApp.ParquetColumnTypes(path)["amount"]);
            using var connection = new DuckDBConnection("Data Source=:memory:");
            connection.Open();
            using var command = connection.CreateCommand();
            var escaped = path.Replace("'", "''");
            command.CommandText = $"SELECT created_by FROM parquet_file_metadata('{escaped}')";
            Assert.StartsWith("finance-parquet", Assert.IsType<string>(command.ExecuteScalar()));
            command.CommandText = $"SELECT tag, amount::VARCHAR FROM read_parquet('{escaped}') ORDER BY amount NULLS LAST";
            using var rows = command.ExecuteReader();
            Assert.True(rows.Read());
            Assert.Equal("desk, A", rows.GetString(0));
            Assert.Equal("1234567890123456.78", rows.GetString(1));
            Assert.True(rows.Read());
            Assert.Equal("B", rows.GetString(0));
            Assert.True(rows.IsDBNull(1));
            Assert.False(rows.Read());
        });
        Assert.Equal("attachment", response.Content.Headers.ContentDisposition?.DispositionType);
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    [Theory]
    [InlineData(Base64Route, "text/plain", "not-base64***", null, HttpStatusCode.UnprocessableEntity)]
    [InlineData(JsonRoute, "application/json", "[{\"tag\":1},]", null, HttpStatusCode.UnprocessableEntity)]
    [InlineData(CsvRoute, "text/csv", "tag\n\"unfinished", null, HttpStatusCode.UnprocessableEntity)]
    [InlineData(JsonRoute, "application/json", "[]", "gzip", HttpStatusCode.BadRequest)] // not actually gzip
    [InlineData(CsvRoute, "text/csv", "tag\n1\n", "compress", HttpStatusCode.UnsupportedMediaType)]
    [InlineData(JsonRoute, "text/plain", "[]", null, HttpStatusCode.UnsupportedMediaType)]
    public async Task InvalidUpload_ReportsClientErrorAndCleansUp(
        string route, string media, string input, string? encoding, HttpStatusCode expected)
    {
        using var client = app.CreateClient();
        using var content = Text(input, media);
        if (encoding is not null) content.Headers.ContentEncoding.Add(encoding);
        using var response = await client.PostAsync(route, content);
        Assert.Equal(expected, response.StatusCode);
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    [Theory]
    [InlineData("no-file")]
    [InlineData("two-files")]
    [InlineData("wrong-extension")]
    public async Task Multipart_RequiresOneCsvFile(string scenario)
    {
        using var client = app.CreateClient();
        using var form = new MultipartFormDataContent();
        if (scenario == "no-file") form.Add(Text("ledger", "text/plain"), "description");
        else form.Add(Text(Csv, "text/csv"), "file", scenario == "wrong-extension" ? "ledger.txt" : "ledger.csv");
        if (scenario == "two-files") form.Add(Text(Csv, "text/csv"), "file", "second.csv");
        using var response = await client.PostAsync(CsvRoute, form);
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    [Theory]
    [InlineData(CsvRoute, "text/csv")]
    [InlineData(Base64Route, "text/plain")]
    [InlineData(JsonRoute, "application/json")]
    public async Task UploadLimit_AppliesToIncomingBytesWithoutContentLength(string route, string media)
    {
        // The Base64 payload exceeds the limit even though its decoded CSV fits.
        const string csv = "id,tag\n1,abcdefghij\n";
        await using var limited = new TestApp { MaxUploadBytes = 20 };
        using var client = limited.CreateClient();
        var payload = media switch
        {
            "text/plain" => Convert.ToBase64String(Encoding.UTF8.GetBytes(csv)),
            "text/csv" => csv + "2,A\n",
            _ => $"[{JsonRecord}]"
        };
        var pipe = new Pipe();
        await pipe.Writer.WriteAsync(Encoding.UTF8.GetBytes(payload));
        await pipe.Writer.CompleteAsync();
        using var content = new StreamContent(pipe.Reader.AsStream());
        content.Headers.ContentType = new MediaTypeHeaderValue(media);
        Assert.Null(content.Headers.ContentLength);
        using var response = await client.PostAsync(route, content);
        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, response.StatusCode);
        Assert.Empty(await limited.WaitForEmptyWorkDirectoryAsync());
    }

    private static StringContent Text(string data, string media) => new(data, Encoding.UTF8, media);
}
