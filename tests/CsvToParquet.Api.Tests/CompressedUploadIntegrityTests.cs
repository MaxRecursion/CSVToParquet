using System.Globalization;
using System.IO.Compression;
using System.Net;
using System.Net.Http.Headers;
using System.Text;

namespace CsvToParquet.Api.Tests;

public sealed class CompressedUploadIntegrityTests(TestApp app) : IClassFixture<TestApp>
{
    private const string Csv = "id\n1\n2\n3\n4\n";

    [Theory]
    [InlineData("gzip")]
    [InlineData("deflate")]
    [InlineData("br")]
    public async Task IncompleteCompressedBodyCannotPublishAPartialTable(string encoding)
    {
        var (complete, afterTwoRows) = Compress(encoding);
        using var client = app.CreateClient();
        foreach (var prefix in new[] { "", "c/" })
        {
            var route = $"/api/convert/{prefix}csv-to-zstd-parquet?keep=true";
            foreach (var cut in new[] { afterTwoRows, complete.Length - 1 })
            foreach (var declared in new int?[] { null, Csv.Length })
            {
                using var response = await Post(client, route, encoding, complete[..cut], declared);
                Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
                Assert.Null(response.Headers.Location);
                Assert.Contains(encoding, await response.Content.ReadAsStringAsync());
            }
        }

        Assert.False(Directory.Exists(app.ResultsDirectory));
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(1)]
    public async Task CompleteBodyMustMatchDeclaredUncompressedLength(int difference)
    {
        using var client = app.CreateClient();
        var (complete, _) = Compress("gzip");
        using var response = await Post(client, "/api/convert/csv-to-zstd-parquet", "gzip", complete, Csv.Length + difference);
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Contains("X-Uncompressed-Length", await response.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task CompressedBase64LengthCountsTheEntireEnvelopeBeforeBase64Decoding()
    {
        using var client = app.CreateClient();
        var envelope = Convert.ToBase64String(Encoding.UTF8.GetBytes(Csv)) + "\r\n";
        using var bytes = new MemoryStream();
        using (var gzip = new GZipStream(bytes, CompressionLevel.Fastest, leaveOpen: true))
            gzip.Write(Encoding.ASCII.GetBytes(envelope));
        using var response = await Post(client, "/api/convert/base64-csv-to-zstd-parquet", "gzip",
            bytes.ToArray(), envelope.Length, "text/plain");
        await TestApp.InspectParquetAsync(response, path => Assert.Equal(4, TestApp.CountParquetRows(path)));
    }

    [Fact]
    public async Task MultipartValidatesCompressedTrailerAndCountsBoundariesAndEpilogue()
    {
        using var form = new MultipartFormDataContent("ledger")
        {
            { new StringContent(Csv, Encoding.UTF8, "text/csv"), "file", "ledger.csv" }
        };
        var envelope = (await form.ReadAsStringAsync()) + new string(' ', 8_192);
        using var bytes = new MemoryStream();
        using (var gzip = new GZipStream(bytes, CompressionLevel.Fastest, leaveOpen: true))
            gzip.Write(Encoding.UTF8.GetBytes(envelope));
        var media = form.Headers.ContentType!.ToString();
        var complete = bytes.ToArray();
        const string route = "/api/convert/csv-to-zstd-parquet";
        using var client = app.CreateClient();
        using var valid = await Post(client, route, "gzip", complete, envelope.Length, media);
        await TestApp.InspectParquetAsync(valid, path => Assert.Equal(4, TestApp.CountParquetRows(path)));
        using var truncated = await Post(client, route, "gzip", complete[..^1], null, media);
        Assert.Equal(HttpStatusCode.BadRequest, truncated.StatusCode);
        using var wrongLength = await Post(client, route, "gzip", complete, Csv.Length, media);
        Assert.Equal(HttpStatusCode.BadRequest, wrongLength.StatusCode);
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    [Fact]
    public async Task ConcatenatedGzipMembersRetainEveryRecord()
    {
        using var members = new MemoryStream();
        foreach (var rows in new[] { "id\n1\n2\n", "3\n4\n" })
        {
            using var gzip = new GZipStream(members, CompressionLevel.Fastest, leaveOpen: true);
            gzip.Write(Encoding.UTF8.GetBytes(rows));
        }
        using var client = app.CreateClient();
        var bytes = members.ToArray();
        using var response = await Post(client, "/api/convert/csv-to-zstd-parquet", "gzip", bytes, Csv.Length);
        await TestApp.InspectParquetAsync(response, path => Assert.Equal(4, TestApp.CountParquetRows(path)));
        // The four rows can already have inflated when the incomplete second member is detected.
        using var truncated = await Post(client, "/api/convert/csv-to-zstd-parquet", "gzip", bytes[..^1], null);
        Assert.Equal(HttpStatusCode.BadRequest, truncated.StatusCode);
        bytes[^8] ^= 1; // second member's CRC32
        using var corrupt = await Post(client, "/api/convert/csv-to-zstd-parquet", "gzip", bytes, Csv.Length);
        Assert.Equal(HttpStatusCode.BadRequest, corrupt.StatusCode);
    }

    private static (byte[] Complete, int AfterTwoRows) Compress(string encoding)
    {
        using var bytes = new MemoryStream();
        int afterTwoRows;
        using (Stream encoder = encoding switch
        {
            "gzip" => new GZipStream(bytes, CompressionLevel.Fastest, leaveOpen: true),
            "deflate" => new ZLibStream(bytes, CompressionLevel.Fastest, leaveOpen: true),
            _ => new BrotliStream(bytes, CompressionLevel.Fastest, leaveOpen: true)
        })
        {
            encoder.Write("id\n1\n2\n"u8);
            encoder.Flush(); // a valid CSV prefix even though the compressor has not ended the frame
            afterTwoRows = (int)bytes.Length;
            encoder.Write("3\n4\n"u8);
        }
        return (bytes.ToArray(), afterTwoRows);
    }

    private static async Task<HttpResponseMessage> Post(HttpClient client, string route, string encoding,
        byte[] body, int? declared, string media = "text/csv")
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, route) { Content = new ByteArrayContent(body) };
        request.Content.Headers.ContentType = MediaTypeHeaderValue.Parse(media);
        request.Content.Headers.ContentEncoding.Add(encoding);
        if (declared is int length) request.Headers.Add("X-Uncompressed-Length", length.ToString(CultureInfo.InvariantCulture));
        return await client.SendAsync(request);
    }
}
