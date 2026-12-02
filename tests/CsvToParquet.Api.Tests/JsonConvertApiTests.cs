using System.Net;
using System.Net.Http.Headers;
using System.Net.Sockets;
using System.Text;
using DuckDB.NET.Data;

namespace CsvToParquet.Api.Tests;

public sealed class JsonConvertApiTests(TestApp app) : IClassFixture<TestApp>
{
    private const string Route = "/api/convert/json-to-parquet";

    [Theory]
    [InlineData("application/json", "[{\"tag\":\"alpha\",\"day\":\"2025-01-01\",\"nested\":{\"hits\":[1,2]}},{\"tag\":\"alpha\",\"day\":null}]", "snappy", "SNAPPY")]
    [InlineData("application/x-ndjson", "{\"tag\":\"alpha\",\"day\":\"2025-01-01\",\"nested\":{\"hits\":[1,2]}}\n{\"tag\":\"alpha\",\"day\":null}", "zstd", "ZSTD")]
    public async Task ArrayAndNdjson_InferDatesAndNestedTypes(string mediaType, string body, string compression, string codec)
    {
        using var client = app.CreateClient();
        using var content = new StringContent(body, Encoding.UTF8, mediaType);
        using var response = await client.PostAsync($"{Route}?compression={compression}", content);

        await TestApp.InspectParquetAsync(response, path =>
        {
            Assert.Equal(2, TestApp.CountParquetRows(path));
            Assert.Equal(codec, TestApp.ParquetCompression(path));
            var columns = TestApp.ParquetColumnTypes(path);
            Assert.Equal("DATE", columns["day"]);
            Assert.Equal("STRUCT(hits BIGINT[])", columns["nested"]);
        });
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    [Theory]
    [InlineData("application/json", "[", "]", ",")]
    [InlineData("application/x-ndjson", "", "", "\r\n")]
    public async Task ExplicitSchema_PreservesExactDecimalsNestedValuesNullsAndTimestamps(
        string mediaType, string open, string close, string separator)
    {
        const string record = """
            {"amount":123456789123456789.123456,"meta":{"exact":123456789123456789.654321,"list":[-123456789123456789.987654],"flag":true},"stamp":"2025-01-01T08:00:00.123456+05:30","day":"27/11/2026"}
            """;
        const string missing = """{"amount":null,"meta":null,"stamp":null,"day":null}""";
        const string schema = """
            {"amount":"DECIMAL(38,6)","meta":"STRUCT(exact DECIMAL(38,6), list DECIMAL(38,6)[], flag BOOLEAN)","stamp":"TIMESTAMPTZ","day":"DATE","absent":"VARCHAR"}
            """;
        using var client = app.CreateClient();
        using var content = new StringContent(open + record + separator + missing + close, Encoding.UTF8, mediaType);
        using var request = new HttpRequestMessage(HttpMethod.Post, $"{Route}?dateFormat=%25d%2F%25m%2F%25Y") { Content = content };
        request.Headers.Add("X-Parquet-Schema", schema);
        using var response = await client.SendAsync(request);

        await TestApp.InspectParquetAsync(response, path =>
        {
            using var connection = new DuckDBConnection("Data Source=:memory:");
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = $"""
                SELECT amount::VARCHAR, meta.exact::VARCHAR, meta.list[1]::VARCHAR, meta.flag,
                       epoch_us(stamp), day::VARCHAR, absent IS NULL
                FROM read_parquet('{path.Replace("'", "''")}') ORDER BY amount NULLS LAST
                """;
            using var reader = command.ExecuteReader();
            Assert.True(reader.Read());
            Assert.Equal("123456789123456789.123456", reader.GetString(0));
            Assert.Equal("123456789123456789.654321", reader.GetString(1));
            Assert.Equal("-123456789123456789.987654", reader.GetString(2));
            Assert.True(reader.GetBoolean(3));
            Assert.Equal(1735698600123456L, reader.GetInt64(4));
            Assert.Equal("2026-11-27", reader.GetString(5));
            Assert.True(reader.GetBoolean(6));
            Assert.True(reader.Read());
            Assert.True(reader.IsDBNull(0));
            Assert.True(reader.IsDBNull(1));
            Assert.True(reader.IsDBNull(4));
            Assert.True(reader.IsDBNull(5));
            Assert.False(reader.Read());
        });
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    [Theory]
    [InlineData("", 400)]
    [InlineData("  \r\n\t ", 400)]
    [InlineData("[]", 422)]
    [InlineData("[true]", 422)]
    [InlineData("[null,{\"a\":1}]", 422)]
    [InlineData("[{\"a\":NaN}]", 422)]
    [InlineData("[{\"a\":1,}]", 422)]
    [InlineData("[{\"a\": 1},]", 422)]
    [InlineData("[{\"a\": 1", 422)]
    [InlineData("{\"a\": 1} {\"a\": 2}", 422)]
    [InlineData("[{\"a\": 1}] bad", 422)]
    public async Task InvalidOrSchemaLessEmptyBody_IsRejectedAndCleanedUp(string body, int expected)
    {
        using var client = app.CreateClient();
        using var content = new StringContent(body, Encoding.UTF8, "application/json");
        using var response = await client.PostAsync(Route, content);

        Assert.Equal((HttpStatusCode)expected, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    [Fact]
    public async Task EmptyArrayWithSchema_ProducesZeroRows()
    {
        using var client = app.CreateClient();
        using var request = new HttpRequestMessage(HttpMethod.Post, Route)
        {
            Content = new StringContent("[]", Encoding.UTF8, "application/json")
        };
        request.Headers.Add("X-Parquet-Schema", """{"amount":"DECIMAL(38,6)"}""");
        using var response = await client.SendAsync(request);

        await TestApp.InspectParquetAsync(response, path =>
        {
            Assert.Equal(0, TestApp.CountParquetRows(path));
            Assert.Equal("DECIMAL(38,6)", TestApp.ParquetColumnTypes(path)["amount"]);
        });
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    [Theory]
    [InlineData("application/json", "[", "]")]
    [InlineData("application/x-ndjson", "", "\n")]
    public async Task RecordAcrossUploadChunks_IsValidatedAndWrittenOnce(string mediaType, string open, string close)
    {
        using var client = app.CreateClient();
        var value = new string('x', 150 * 1024);
        using var body = new StringContent(open + $$"""{"tag":"{{value}}"}""" + close, Encoding.UTF8, mediaType);
        using var response = await client.PostAsync(Route, body);

        await TestApp.InspectParquetAsync(response, path => Assert.Equal(value, TestApp.ParquetTags(path)));
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    [Fact]
    public async Task ContentTypeAndCodec_AreValidated()
    {
        using var client = app.CreateClient();
        using var content = new StringContent("[{\"v\":1}]", Encoding.UTF8, "text/plain");
        using var unsupported = await client.PostAsync(Route, content);
        Assert.Equal(HttpStatusCode.UnsupportedMediaType, unsupported.StatusCode);

        using var json = new StringContent("[{\"v\":1}]", Encoding.UTF8, "application/json");
        using var invalid = await client.PostAsync($"{Route}?compression=csv", json);
        Assert.Equal(HttpStatusCode.BadRequest, invalid.StatusCode);
    }

    [Fact]
    public async Task JsonSizeLimit_AppliesWithOrWithoutContentLength()
    {
        await using var limited = new TestApp { Settings = { ["MaxJsonUploadBytes"] = "32" } };
        using var client = limited.CreateClient();
        var json = Encoding.UTF8.GetBytes($$"""[{"tag":"{{new string('a', 64)}}"}]""");
        using var knownLength = new ByteArrayContent(json);
        knownLength.Headers.ContentType = new MediaTypeHeaderValue("application/json");
        using var sized = await client.PostAsync(Route, knownLength);
        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, sized.StatusCode);

        using var chunked = new LengthlessContent(json);
        using var unsized = await client.PostAsync(Route, chunked);
        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, unsized.StatusCode);
        Assert.Empty(await limited.WaitForEmptyWorkDirectoryAsync());
    }

    [Fact]
    public async Task ConcurrentConversions_KeepIndependentFilesAndReleaseResources()
    {
        using var client = app.CreateClient();
        await Task.WhenAll(Enumerable.Range(0, 8).Select(async i =>
        {
            using var content = new StringContent($$"""[{"tag":"t{{i}}"}]""", Encoding.UTF8, "application/json");
            using var response = await client.PostAsync(Route, content);
            await TestApp.InspectParquetAsync(response, path => Assert.Equal($"t{i}", TestApp.ParquetTags(path)));
        }));

        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    [Fact]
    public async Task CancelledUpload_ReleasesPartialFileAndNextRequestSucceeds()
    {
        await using var kestrel = new TestApp();
        kestrel.UseKestrel(0);
        using var client = kestrel.CreateClient();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var address = client.BaseAddress!;
        using (var connection = new TcpClient())
        {
            await connection.ConnectAsync(address.Host, address.Port, timeout.Token);
            await connection.GetStream().WriteAsync(Encoding.ASCII.GetBytes(
                $"POST {Route} HTTP/1.1\r\nHost: {address.Authority}\r\nContent-Type: application/json\r\nContent-Length: 1024\r\n\r\n[{{\"id\":1}},"), timeout.Token);
            while (Directory.GetFiles(kestrel.WorkDirectory, "*.json").Length == 0)
            {
                await Task.Delay(10, timeout.Token);
            }
        }

        Assert.Empty(await kestrel.WaitForEmptyWorkDirectoryAsync());

        using var next = await client.PostAsync(Route, new StringContent("[{\"id\":1}]", Encoding.UTF8, "application/json"));
        Assert.Equal(HttpStatusCode.OK, next.StatusCode);
    }

    private sealed class LengthlessContent : HttpContent
    {
        private readonly byte[] _content;

        public LengthlessContent(byte[] content)
        {
            _content = content;
            Headers.ContentType = new MediaTypeHeaderValue("application/json");
        }

        protected override bool TryComputeLength(out long length)
        {
            length = 0;
            return false;
        }

        protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context) =>
            stream.WriteAsync(_content).AsTask();
    }

}
