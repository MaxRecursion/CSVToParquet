using System.IO.Compression;
using System.Net;
using System.Text.Json;
using CsvToParquet.Bench.Shared;

namespace CsvToParquet.Api.Tests;

public sealed class FinanceBenchmarkTests
{
    [Fact]
    public void AnalyticsHandlesEmptyInputsTiesAndDecimalVariance()
    {
        var date = new DateOnly(2025, 3, 1);
        var timestamp = new DateTime(2025, 3, 1, 9, 0, 0, DateTimeKind.Utc);
        FinancialRow Row(int id, decimal actual, string division, string? memo) =>
            new(id, "Europe", "GB", division, "CC-001", "2025-03", "GBP",
                actual, 1.10m, 2.50m, date, timestamp, "INV-" + id, memo);

        FinancialRow[] rows = [Row(3, -2.02m, "Services", "Accrual"), Row(2, 1.05m, "Consumer", null),
            Row(1, 1.05m, "Services", null)];
        var query = new FinanceQuery(Region: "Europe", Sort: "variance", Descending: true, PageSize: 2);
        var first = FinanceAnalytics.Run(rows, query);
        Assert.Equal(new FinanceTotals(3, 0.08m, 3.30m, 7.50m), first.Totals);
        Assert.Equal([1, 2], first.Rows.Select(row => row.Id));
        Assert.All(first.Rows, row => Assert.Null(row.Memo));
        Assert.Equal(timestamp, first.Rows[0].Timestamp);
        Assert.Equal(["Consumer", "Services"], first.Groups.Select(group => group.Secondary));
        Assert.Equal(3, Assert.Single(FinanceAnalytics.Run(rows, query with { Page = 1 }).Rows).Id);
        Assert.Empty(FinanceAnalytics.Run(rows, query with { Region = "Asia" }).Groups);
        Assert.Equal(new FinanceTotals(0, 0, 0, 0), FinanceAnalytics.Run([], query).Totals);
    }

    [Fact]
    public async Task EncodingsAggregateAndParquetUseTheSameDataset()
    {
        await using var app = new TestApp { BenchmarkEnabled = true };
        app.UseKestrel(0);
        using var client = app.CreateClient();

        var identity = await client.GetByteArrayAsync("/api/benchmark/data/json");
        Assert.InRange(identity.Length, 7_000_000, 8_000_000);
        var rows = JsonSerializer.Deserialize(identity, FinanceJsonContext.Default.FinancialRowArray)!;
        Assert.Equal(40_000, rows.Length);
        Assert.Contains(rows, row => row.Memo is null);

        foreach (var codec in new[] { "gzip", "br" })
        {
            using var response = await client.GetAsync($"/api/benchmark/data/json?encoding={codec}");
            response.EnsureSuccessStatusCode();
            Assert.Equal(codec, Assert.Single(response.Content.Headers.ContentEncoding));
            await using var source = await response.Content.ReadAsStreamAsync();
            await using var decoded = codec == "gzip"
                ? (Stream)new GZipStream(source, CompressionMode.Decompress)
                : new BrotliStream(source, CompressionMode.Decompress);
            using var output = new MemoryStream();
            await decoded.CopyToAsync(output);
            Assert.Equal(identity, output.ToArray());
        }

        var query = new FinanceQuery(Region: "Europe", Sort: "timestamp", Descending: true, Page: 2,
            PageSize: 17, Group: "country", ThenGroup: "currency");
        var expected = FinanceAnalytics.Run(rows, query);
        var aggregate = await client.GetByteArrayAsync(
            "/api/benchmark/data/aggregate?region=Europe&sort=timestamp&descending=true&page=2&pageSize=17&group=country&thenGroup=currency");
        Assert.Equal(JsonSerializer.SerializeToUtf8Bytes(expected, FinanceJsonContext.Default.FinanceSnapshot), aggregate);
        var codes = await Task.WhenAll(new[] { "direct", "json" }.Select(async source =>
        {
            using var response = await client.GetAsync($"/api/benchmark/data/parquet?compression=snappy&source={source}");
            response.EnsureSuccessStatusCode();
            Assert.Equal("application/vnd.apache.parquet", response.Content.Headers.ContentType?.MediaType);
            var file = Path.Combine(Path.GetTempPath(), $"benchmark-test-{Guid.NewGuid():N}.parquet");
            try
            {
                await File.WriteAllBytesAsync(file, await response.Content.ReadAsByteArrayAsync());
                Assert.Equal(40_000, TestApp.CountParquetRows(file));
                Assert.Equal("DECIMAL(18,2)", TestApp.ParquetColumnTypes(file)["a"]);
                Assert.Equal("TIMESTAMP", TestApp.ParquetColumnTypes(file)["ts"]);
                return TestApp.ParquetCompression(file);
            }
            finally
            {
                File.Delete(file);
            }
        }));
        Assert.All(codes, codec => Assert.Equal("SNAPPY", codec));
        Assert.Empty(await app.WaitForEmptyWorkDirectoryAsync());
    }

    [Fact]
    public async Task DatasetAccessRequiresOptInAndAnAuthorizedPeer()
    {
        await using var root = new TestApp();
        using var off = root.CreateClient();
        using var unavailable = await off.GetAsync("/api/benchmark/data/json");
        Assert.Equal(HttpStatusCode.NotFound, unavailable.StatusCode);

        // In-memory TestServer deliberately has no remote IP and supplies no trusted identity.
        await using var enabled = new TestApp { BenchmarkEnabled = true };
        using var client = enabled.CreateClient();
        using var denied = await client.GetAsync("/api/benchmark/data/json");
        Assert.Equal(HttpStatusCode.Forbidden, denied.StatusCode);
    }
}
