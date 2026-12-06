// Converts a CSV and a JSON file with both engines, from file and from stream, and checks what the package wrote.
// Exits non-zero on the first failure.
using System.Text;
using CsvToParquet;

var dir = Path.Combine(Path.GetTempPath(), $"csvtoparquet-smoke-{Guid.NewGuid():N}");
Directory.CreateDirectory(dir);
try
{
    var csv = Path.Combine(dir, "in.csv");
    var rows = new StringBuilder("id,amount,day,posted_at,zip,flag,note\n");
    for (var i = 0; i < 50_000; i++)
    {
        rows.Append($"{i},{i % 1000}.{i % 100:D2},2025-{i % 12 + 1:D2}-{i % 28 + 1:D2},2025-01-31 10:{i % 60:D2}:00.123456,{i % 99_999:D5},{(i % 3 == 0 ? "true" : "false")},\"n, {i}\"\n");
    }

    File.WriteAllText(csv, rows.ToString());
    var json = Path.Combine(dir, "in.json");
    File.WriteAllText(json, """[{"id": 1, "price": 10.25, "order": {"sku": "a", "qty": 2}, "tags": ["x"]}, {"id": 2, "price": 0.75, "order": {"sku": "b", "qty": 5}, "tags": []}]""");

    foreach (var engine in new[] { ParquetEngine.C, ParquetEngine.Rust })
    {
        var options = new ParquetConversionOptions { Engine = engine };

        var output = Path.Combine(dir, $"{engine}.parquet");
        var result = CsvToParquetConverter.ConvertCsv(csv, output, options);
        Check(result.Rows == 50_000, $"{engine}: {result.Rows} rows");
        var types = result.Columns!.ToDictionary(c => c.Name, c => c.Type);
        Check(types["id"] == "BIGINT" && types["amount"] == "DECIMAL(18,2)" && types["day"] == "DATE"
              && types["posted_at"] == "TIMESTAMP" && types["zip"] == "VARCHAR" && types["flag"] == "BOOLEAN",
            $"{engine}: types {string.Join(", ", types)}");
        CheckParquet(File.ReadAllBytes(output), $"{engine} CSV file");

        await using (var input = File.OpenRead(csv))
        await using (var stream = new MemoryStream())
        {
            var fromStream = await CsvToParquetConverter.ConvertCsvAsync(input, stream, options);
            Check(fromStream.Rows == 50_000, $"{engine}: {fromStream.Rows} rows from a stream");
            CheckParquet(stream.ToArray(), $"{engine} CSV stream");
        }

        var nested = await CsvToParquetConverter.ConvertJsonAsync(json, Path.Combine(dir, $"{engine}-json.parquet"), options);
        var order = nested.Columns!.Single(c => c.Name == "order").Type;
        Check(nested.Rows == 2 && order.StartsWith("STRUCT(", StringComparison.Ordinal), $"{engine}: JSON {nested.Rows} rows, order {order}");

        try
        {
            CsvToParquetConverter.ConvertCsv(Write(dir, "bad.csv", "a,b\n1\n"), Path.Combine(dir, "bad.parquet"), options);
            Check(false, $"{engine}: an invalid CSV converted");
        }
        catch (NativeConversionException ex) when (ex.StatusCode == NativeConversionException.InvalidInput)
        {
        }

        Console.WriteLine($"{engine}: OK, {result.RowGroups} row groups, {new FileInfo(output).Length:N0} bytes");
    }

    Console.WriteLine($"CsvToParquet smoke test passed on {System.Runtime.InteropServices.RuntimeInformation.RuntimeIdentifier}, " +
                      $".NET {Environment.Version}");
    return 0;
}
catch (Exception ex)
{
    Console.Error.WriteLine($"CsvToParquet smoke test FAILED: {ex}");
    return 1;
}
finally
{
    Directory.Delete(dir, recursive: true);
}

static void Check(bool condition, string what)
{
    if (!condition) throw new InvalidOperationException($"check failed: {what}");
}

static void CheckParquet(byte[] file, string what) =>
    Check(file.Length > 8 && file.AsSpan(0, 4).SequenceEqual("PAR1"u8) && file.AsSpan(file.Length - 4).SequenceEqual("PAR1"u8),
        $"{what}: not a Parquet file ({file.Length} bytes)");

static string Write(string dir, string name, string text)
{
    var path = Path.Combine(dir, name);
    File.WriteAllText(path, text);
    return path;
}
