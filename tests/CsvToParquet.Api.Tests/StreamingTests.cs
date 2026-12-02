using System.Globalization;
using System.IO.Compression;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;

namespace CsvToParquet.Api.Tests;

/// <summary>
/// Conversion while the upload arrives: compressed bodies, the streamed and kept results, the schema cache and failures
/// reported before the upload ends, on both native engines.
/// </summary>
public sealed class StreamingTests(TestApp app) : IClassFixture<TestApp>
{
    public static TheoryData<string> CsvRoutes => ["/api/convert/csv-to-zstd-parquet", "/api/convert/c/csv-to-zstd-parquet"];

    /// <summary>A few megabytes of mixed types, with quoted multi-line fields and a decimal that only appears late.</summary>
    private static byte[] Ledger(int rows, string header = "id,amount,zip,day,note", string? last = null)
    {
        var csv = new StringBuilder(header).Append('\n');
        for (var i = 0; i < rows; i++)
        {
            csv.Append(CultureInfo.InvariantCulture,
                $"{i},{i % 997}.{i % 100:D2},{i % 99_999:D5},2025-{i % 12 + 1:D2}-{i % 28 + 1:D2},\"line {i}\nwith \"\"quotes\"\"\"\n");
        }

        csv.Append(last ?? "999999,12.5,00001,2025-12-31,late\n");
        return Encoding.UTF8.GetBytes(csv.ToString());
    }

    private static byte[] Compress(byte[] data, string encoding)
    {
        using var buffer = new MemoryStream();
        using (Stream compressor = encoding switch
        {
            "gzip" => new GZipStream(buffer, CompressionLevel.Fastest, leaveOpen: true),
            "deflate" => new ZLibStream(buffer, CompressionLevel.Fastest, leaveOpen: true),
            _ => new BrotliStream(buffer, CompressionLevel.Fastest, leaveOpen: true)
        })
        {
            compressor.Write(data);
        }

        return buffer.ToArray();
    }

    private static async Task<(HttpResponseMessage Response, byte[] Body)> PostAsync(HttpClient client, string route, byte[] body,
        string? encoding = null, string media = "text/csv", Action<HttpRequestMessage>? configure = null)
    {
        var content = new ByteArrayContent(body);
        content.Headers.ContentType = new MediaTypeHeaderValue(media);
        if (encoding is not null) content.Headers.ContentEncoding.Add(encoding);
        var request = new HttpRequestMessage(HttpMethod.Post, route) { Content = content };
        configure?.Invoke(request);
        var response = await client.SendAsync(request);
        return (response, await response.Content.ReadAsByteArrayAsync());
    }

    /// <summary>Every value of the file, as DuckDB reads it, in row order.</summary>
    private static string Table(byte[] parquet)
    {
        var path = Path.Combine(Path.GetTempPath(), $"streaming-test-{Guid.NewGuid():N}.parquet");
        try
        {
            File.WriteAllBytes(path, parquet);
            using var connection = new DuckDB.NET.Data.DuckDBConnection("Data Source=:memory:");
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = $"SELECT * FROM read_parquet('{path.Replace("'", "''")}')";
            using var reader = command.ExecuteReader();
            var text = new StringBuilder();
            for (var c = 0; c < reader.FieldCount; c++) text.Append(reader.GetName(c)).Append(':').Append(reader.GetDataTypeName(c)).Append('|');
            text.Append('\n');
            while (reader.Read())
            {
                for (var c = 0; c < reader.FieldCount; c++)
                    text.Append(reader.IsDBNull(c) ? "NULL" : Convert.ToString(reader.GetValue(c), CultureInfo.InvariantCulture)).Append('|');
                text.Append('\n');
            }

            return text.ToString();
        }
        finally
        {
            File.Delete(path);
        }
    }

    [Theory]
    [MemberData(nameof(CsvRoutes))]
    public async Task CompressedUploads_GiveTheSameTable(string route)
    {
        var csv = Ledger(60_000);
        using var client = app.CreateClient();
        var (plain, plainBody) = await PostAsync(client, route, csv);
        Assert.Equal(HttpStatusCode.OK, plain.StatusCode);
        var expected = Table(plainBody);
        Assert.Contains("amount:Decimal", expected);
        foreach (var encoding in new[] { "gzip", "deflate", "br" })
        {
            var (response, body) = await PostAsync(client, route, Compress(csv, encoding), encoding,
                configure: r => r.Headers.Add("X-Uncompressed-Length", csv.Length.ToString(CultureInfo.InvariantCulture)));
            Assert.True(response.StatusCode == HttpStatusCode.OK, $"{encoding}: {Encoding.UTF8.GetString(body)}");
            Assert.Equal(expected, Table(body));
            Assert.Equal(plain.Headers.GetValues("X-Parquet-Schema").Single(), response.Headers.GetValues("X-Parquet-Schema").Single());
        }

        // Without a length hint the spool starts small and grows by new, larger mappings while the session reads it.
        var large = Ledger(250_000);
        Assert.True(large.Length > 12 << 20);
        var (expectedLarge, expectedLargeBody) = await PostAsync(client, route, large);
        Assert.Equal(HttpStatusCode.OK, expectedLarge.StatusCode);
        var (grown, grownBody) = await PostAsync(client, route, Compress(large, "gzip"), "gzip");
        Assert.Equal(HttpStatusCode.OK, grown.StatusCode);
        Assert.Equal(Table(expectedLargeBody), Table(grownBody));
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    [Theory]
    [MemberData(nameof(CsvRoutes))]
    public async Task CorruptOrOversizedCompressedBodies_AreClientErrors(string route)
    {
        using var client = app.CreateClient();
        var (corrupt, text) = await PostAsync(client, route, "tag\n1\n"u8.ToArray(), "gzip");
        Assert.Equal(HttpStatusCode.BadRequest, corrupt.StatusCode);
        Assert.Contains("gzip", Encoding.UTF8.GetString(text));

        await using var small = new TestApp { Settings = { ["MaxNativeUploadBytes"] = "100000" } };
        using var limited = small.CreateClient();
        var bomb = Compress(Encoding.ASCII.GetBytes("v\n" + new string('7', 1_000_000) + "\n"), "gzip");
        Assert.True(bomb.Length < 100_000);
        var (tooLarge, _) = await PostAsync(limited, route, bomb, "gzip");
        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, tooLarge.StatusCode);
        Assert.Empty(await small.WaitForEmptyWorkDirectoryAsync());
    }

    [Theory]
    [MemberData(nameof(CsvRoutes))]
    public async Task KeptResults_ServeRangeRequestsUntilDeleted(string route)
    {
        var csv = Ledger(20_000);
        using var client = app.CreateClient();
        var (sent, sentBody) = await PostAsync(client, route, csv);
        var (created, json) = await PostAsync(client, route + "?keep=true", csv);
        Assert.Equal(HttpStatusCode.Created, created.StatusCode);
        using var kept = JsonDocument.Parse(json);
        var url = kept.RootElement.GetProperty("url").GetString()!;
        Assert.Equal(url, created.Headers.Location?.OriginalString);
        Assert.Equal(20_001, kept.RootElement.GetProperty("rows").GetInt64());
        Assert.Equal(sentBody.Length, kept.RootElement.GetProperty("bytes").GetInt64());
        Assert.Equal("amount", kept.RootElement.GetProperty("columns")[1].GetProperty("name").GetString());
        Assert.True(kept.RootElement.GetProperty("expiresAt").GetDateTimeOffset() > DateTimeOffset.UtcNow);

        var whole = await client.GetByteArrayAsync(url);
        Assert.Equal(sentBody, whole); // the same conversion, kept instead of sent

        // DuckDB-WASM reads the footer first: the last eight bytes, then the metadata, then column chunks.
        using var tail = new HttpRequestMessage(HttpMethod.Get, url);
        tail.Headers.Range = new RangeHeaderValue(null, 8);
        using var partial = await client.SendAsync(tail);
        Assert.Equal(HttpStatusCode.PartialContent, partial.StatusCode);
        Assert.Equal(whole[^8..], await partial.Content.ReadAsByteArrayAsync());
        Assert.Equal(whole.Length, partial.Content.Headers.ContentRange?.Length);
        using var middle = new HttpRequestMessage(HttpMethod.Get, url);
        middle.Headers.Range = new RangeHeaderValue(4, 1003);
        using var piece = await client.SendAsync(middle);
        Assert.Equal(whole[4..1004], await piece.Content.ReadAsByteArrayAsync());
        using var head = await client.SendAsync(new HttpRequestMessage(HttpMethod.Head, url));
        Assert.Equal(HttpStatusCode.OK, head.StatusCode);
        Assert.Equal(whole.Length, head.Content.Headers.ContentLength);
        Assert.Equal("bytes", head.Headers.AcceptRanges.Single());

        Assert.Equal(HttpStatusCode.NoContent, (await client.DeleteAsync(url)).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync(url)).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync("/api/results/not-an-id")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync("/api/results/" + new string('0', 32))).StatusCode);
    }

    [Theory]
    [MemberData(nameof(CsvRoutes))]
    public async Task RememberedSchemas_NeverChangeTheOutput(string route)
    {
        await using var cached = new TestApp();
        using var client = cached.CreateClient();
        // a header only this test uses, so other tests' uploads never share its cache entry
        var header = $"id,amount,zip,day,note_{route.Length}";
        var csv = Ledger(30_000, header);
        var (first, firstBody) = await PostAsync(client, route, csv);
        Assert.Equal("miss", first.Headers.GetValues("X-Parquet-Schema-Cache").Single());
        var (second, secondBody) = await PostAsync(client, route, csv);
        Assert.Equal("hit", second.Headers.GetValues("X-Parquet-Schema-Cache").Single());
        Assert.Equal(firstBody, secondBody);

        // same header, other types: the remembered schema is wrong, and the output is what inference gives
        var changed = Ledger(30_000, header, last: "999999,not a number,00001,2025-12-31,late\n");
        var (third, thirdBody) = await PostAsync(client, route, changed);
        Assert.Equal("stale", third.Headers.GetValues("X-Parquet-Schema-Cache").Single());
        await using var fresh = new TestApp { Settings = { ["SchemaCacheEntries"] = "0" } };
        using var freshClient = fresh.CreateClient();
        var (inferred, inferredBody) = await PostAsync(freshClient, route, changed);
        Assert.False(inferred.Headers.Contains("X-Parquet-Schema-Cache"));
        Assert.Equal(inferredBody, thirdBody);
        Assert.Contains("\"amount\":\"VARCHAR\"", third.Headers.GetValues("X-Parquet-Schema").Single());

        // an explicit schema is never replaced by a remembered one
        var (exact, _) = await PostAsync(client, route, csv,
            configure: r => r.Headers.Add("X-Parquet-Schema", "{\"id\":\"BIGINT\",\"zip\":\"VARCHAR\"}"));
        Assert.Equal(HttpStatusCode.OK, exact.StatusCode);
        Assert.False(exact.Headers.Contains("X-Parquet-Schema-Cache"));
        Assert.Empty(await cached.WaitForEmptyWorkDirectoryAsync());
    }

    [Theory]
    [MemberData(nameof(CsvRoutes))]
    public async Task CertainFailures_AreReportedWithoutConvertingTheRest(string route)
    {
        using var client = app.CreateClient();
        // invalid UTF-8 in the first rows of a large upload: nothing later can outrank it
        var csv = Ledger(200_000);
        var bad = csv.ToArray();
        var at = Array.IndexOf(bad, (byte)'\n', 100) + 5;
        bad[at] = 0xFF;
        var line = bad.AsSpan(0, at).Count((byte)'\n') + 1;
        var (response, body) = await PostAsync(client, route, bad);
        Assert.Equal(HttpStatusCode.UnprocessableEntity, response.StatusCode);
        Assert.Contains($"not valid UTF-8 at line {line} ", Encoding.UTF8.GetString(body));

        var (header, headerBody) = await PostAsync(client, route, "a,A\n1,2\n"u8.ToArray());
        Assert.Equal(HttpStatusCode.UnprocessableEntity, header.StatusCode);
        Assert.Contains("repeats", Encoding.UTF8.GetString(headerBody));
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    [Theory]
    [MemberData(nameof(CsvRoutes))]
    public async Task LateDataErrors_StillWinOverEverythingElse(string route)
    {
        using var client = app.CreateClient();
        var (response, body) = await PostAsync(client, route, Ledger(50_000, last: "1,2\n"));
        Assert.Equal(HttpStatusCode.UnprocessableEntity, response.StatusCode);
        Assert.Contains("has 2 fields but the header has 5", Detail(body));
        var (exact, exactBody) = await PostAsync(client, route, Ledger(50_000, last: "x,1.5,1,2025-01-01,n\n"),
            configure: r => r.Headers.Add("X-Parquet-Schema", "{\"id\":\"BIGINT\"}"));
        Assert.Equal(HttpStatusCode.UnprocessableEntity, exact.StatusCode);
        Assert.Contains("column \"id\" (BIGINT): value \"x\"", Detail(exactBody));
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    private static string Detail(byte[] problem) =>
        JsonDocument.Parse(problem).RootElement.GetProperty("detail").GetString()!;

    [Fact]
    public async Task Json_StreamsAndKeeps()
    {
        using var client = app.CreateClient();
        var json = "[" + string.Join(",", Enumerable.Range(0, 5000).Select(i => $"{{\"id\":{i},\"v\":\"{i % 7}.5\"}}")) + "]";
        var bytes = Encoding.UTF8.GetBytes(json);
        var (response, body) = await PostAsync(client, "/api/convert/json-to-zstd-parquet", Compress(bytes, "gzip"), "gzip",
            "application/json");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal("5000", response.Headers.GetValues("X-Parquet-Rows").Single());
        Assert.Contains("\n4999|", Table(body));
        var (kept, keptJson) = await PostAsync(client, "/api/convert/json-to-zstd-parquet?keep=true", bytes, media: "application/json");
        Assert.Equal(HttpStatusCode.Created, kept.StatusCode);
        var url = JsonDocument.Parse(keptJson).RootElement.GetProperty("url").GetString()!;
        Assert.Equal(body, await client.GetByteArrayAsync(url));
    }
}
