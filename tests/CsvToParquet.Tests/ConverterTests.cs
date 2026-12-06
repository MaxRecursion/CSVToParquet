using System.Globalization;
using System.Text;
using DuckDB.NET.Data;

namespace CsvToParquet.Tests;

/// <summary>The package's public API, with both engines: files, streams, types, values, errors and cancellation.</summary>
public sealed class ConverterTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"csvtoparquet-tests-{Guid.NewGuid():N}");

    public ConverterTests() => Directory.CreateDirectory(_dir);

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    public static TheoryData<ParquetEngine> Engines => [ParquetEngine.C, ParquetEngine.Rust];

    private const string Csv = """"
        id,amount,fx_rate,day,posted_at,zip,flag,note
        1,0.10,1.234567,2025-01-31,2025-01-31 10:00:00.123456,01504,true,plain
        2,-12345.67,0.500000,2025-12-01,2025-12-01 23:59:59.000001,90210,false,"quoted, with ""quotes"""
        3,99999999.99,150.000000,2024-02-29,2024-02-29 00:00:00,00007,true,
        """";

    private string Write(string name, string text)
    {
        var path = Path.Combine(_dir, name);
        File.WriteAllText(path, text.ReplaceLineEndings("\n"), new UTF8Encoding(false));
        return path;
    }

    private string Out(string name = "out.parquet") => Path.Combine(_dir, name);

    private static string Scalar(string parquet, string sql)
    {
        using var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql.Replace("{file}", $"read_parquet('{parquet.Replace("'", "''")}')", StringComparison.Ordinal);
        return Convert.ToString(command.ExecuteScalar(), CultureInfo.InvariantCulture) ?? "NULL";
    }

    private static Dictionary<string, string> Types(NativeConversionResult result) =>
        result.Columns!.ToDictionary(c => c.Name, c => c.Type);

    [Theory]
    [MemberData(nameof(Engines))]
    public void CsvFile_InfersExactTypes_AndKeepsEveryValue(ParquetEngine engine)
    {
        var output = Out();
        var result = CsvToParquetConverter.ConvertCsv(Write("in.csv", Csv), output, new() { Engine = engine });

        Assert.Equal(3, result.Rows);
        Assert.Equal(1, result.RowGroups);
        var types = Types(result);
        Assert.Equal("BIGINT", types["id"]);
        Assert.Equal("DECIMAL(18,2)", types["amount"]);
        Assert.Equal("DECIMAL(18,6)", types["fx_rate"]);
        Assert.Equal("DATE", types["day"]);
        Assert.Equal("TIMESTAMP", types["posted_at"]);
        Assert.Equal("VARCHAR", types["zip"]);
        Assert.Equal("BOOLEAN", types["flag"]);
        Assert.Equal("VARCHAR", types["note"]);

        Assert.Equal("99987654.42", Scalar(output, "SELECT sum(amount)::VARCHAR FROM {file}"));
        Assert.Equal("01504|90210|00007", Scalar(output, "SELECT string_agg(zip, '|' ORDER BY id) FROM {file}"));
        Assert.Equal("quoted, with \"quotes\"", Scalar(output, "SELECT note FROM {file} WHERE id = 2"));
        Assert.Equal("2025-12-01 23:59:59.000001", Scalar(output, "SELECT posted_at::VARCHAR FROM {file} WHERE id = 2"));
        Assert.Equal("NULL", Scalar(output, "SELECT coalesce(note, 'NULL') FROM {file} WHERE id = 3"));
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task JsonFile_InfersNestedTypes(ParquetEngine engine)
    {
        var json = Write("in.json", """
            [
              {"id": 1, "price": 10.25, "order": {"sku": "a-1", "qty": 2}, "tags": ["x", "y"]},
              {"id": 2, "price": 0.75, "order": {"sku": "b-2", "qty": 5}, "tags": []}
            ]
            """);
        var output = Out();
        var result = await CsvToParquetConverter.ConvertJsonAsync(json, output, new() { Engine = engine });

        Assert.Equal(2, result.Rows);
        var types = Types(result);
        Assert.Equal("BIGINT", types["id"]);
        Assert.Equal("DECIMAL(18,2)", types["price"]);
        Assert.StartsWith("STRUCT(", types["order"], StringComparison.Ordinal);
        Assert.EndsWith("[]", types["tags"], StringComparison.Ordinal);
        Assert.Equal("7", Scalar(output, "SELECT sum(\"order\".qty) FROM {file}"));
        Assert.Equal("2", Scalar(output, "SELECT sum(len(tags)) FROM {file}"));
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task Streams_ConvertWhileTheInputArrives_ToTheSameFileAsFromDisk(ParquetEngine engine)
    {
        // a few megabytes, so the converter feeds the session several times before finishing
        var csv = new StringBuilder("id,amount,day,zip\n");
        for (var i = 0; i < 120_000; i++)
        {
            csv.Append(CultureInfo.InvariantCulture, $"{i},{i % 10_000 - 5_000}.{i % 100:D2},2025-{i % 12 + 1:D2}-{i % 28 + 1:D2},{i % 99_999:D5}\n");
        }

        var bytes = Encoding.UTF8.GetBytes(csv.ToString());
        var fromDisk = CsvToParquetConverter.ConvertCsv(Write("in.csv", csv.ToString()), Out("disk.parquet"), new() { Engine = engine });

        await using var input = new TrickleStream(bytes, chunk: 65_521);
        await using var output = new AsyncOnlyStream();
        var fromStream = await CsvToParquetConverter.ConvertCsvAsync(input, output, new() { Engine = engine });

        Assert.Equal(120_000, fromStream.Rows);
        Assert.Equal(fromDisk.Rows, fromStream.Rows);
        Assert.Equal(fromDisk.RowGroups, fromStream.RowGroups);
        Assert.Equal(Types(fromDisk), Types(fromStream));
        Assert.False(input.Disposed, "the input stream stays open");

        // The same values, row for row. The bytes can differ: without a length to plan by, page boundaries move.
        await File.WriteAllBytesAsync(Out("stream.parquet"), output.ToArray());
        var disk = Out("disk.parquet").Replace("'", "''");
        var stream = Out("stream.parquet").Replace("'", "''");
        Assert.Equal("0", Scalar(disk, $"""
            SELECT count(*) FROM (
              (SELECT * FROM read_parquet('{disk}', file_row_number = true)
               EXCEPT ALL SELECT * FROM read_parquet('{stream}', file_row_number = true))
              UNION ALL
              (SELECT * FROM read_parquet('{stream}', file_row_number = true)
               EXCEPT ALL SELECT * FROM read_parquet('{disk}', file_row_number = true)))
            """));
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public void InvalidCsv_Throws422NamingTheLine_AndLeavesNoOutputFile(ParquetEngine engine)
    {
        var output = Out();
        var ex = Assert.Throws<NativeConversionException>(() =>
            CsvToParquetConverter.ConvertCsv(Write("bad.csv", "a,b\n1,2\n3\n"), output, new() { Engine = engine }));

        Assert.Equal(NativeConversionException.InvalidInput, ex.StatusCode);
        Assert.Contains("line 3", ex.Message, StringComparison.Ordinal);
        Assert.False(File.Exists(output));
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task InvalidJsonStream_Throws422(ParquetEngine engine)
    {
        await using var input = new MemoryStream(Encoding.UTF8.GetBytes("[{\"a\": 1}, {\"a\": "));
        await using var output = new MemoryStream();
        var ex = await Assert.ThrowsAsync<NativeConversionException>(() =>
            CsvToParquetConverter.ConvertJsonAsync(input, output, new() { Engine = engine }));
        Assert.Equal(NativeConversionException.InvalidInput, ex.StatusCode);
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public void Schema_SetsTheTypes_AndRejectsValuesThatDoNotFit(ParquetEngine engine)
    {
        var csv = Write("in.csv", "id,amount\n1,2.5\n2,3\n");
        var schema = new[] { KeyValuePair.Create("id", "INTEGER"), KeyValuePair.Create("amount", "DECIMAL(10,3)") };
        var result = CsvToParquetConverter.ConvertCsv(csv, Out(), new() { Engine = engine, Schema = schema });
        Assert.Equal("INTEGER", Types(result)["id"]);
        Assert.Equal("DECIMAL(10,3)", Types(result)["amount"]);

        var tooSmall = new[] { KeyValuePair.Create("id", "INTEGER"), KeyValuePair.Create("amount", "INTEGER") };
        var ex = Assert.Throws<NativeConversionException>(() =>
            CsvToParquetConverter.ConvertCsv(csv, Out("b.parquet"), new() { Engine = engine, Schema = tooSmall }));
        Assert.Equal(NativeConversionException.InvalidInput, ex.StatusCode);

        var unknown = new[] { KeyValuePair.Create("id", "NOT_A_TYPE"), KeyValuePair.Create("amount", "INTEGER") };
        ex = Assert.Throws<NativeConversionException>(() =>
            CsvToParquetConverter.ConvertCsv(csv, Out("c.parquet"), new() { Engine = engine, Schema = unknown }));
        Assert.Equal(NativeConversionException.InvalidOptions, ex.StatusCode);
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public void Delimiter_AndCompressionLevel_AreApplied(ParquetEngine engine)
    {
        var output = Out();
        var result = CsvToParquetConverter.ConvertCsv(Write("in.csv", "a;b\n1;x\n2;y\n"), output,
            new() { Engine = engine, Delimiter = ';', CompressionLevel = 19 });
        Assert.Equal(["a", "b"], result.Columns!.Select(c => c.Name));
        Assert.Equal("3", Scalar(output, "SELECT sum(a) FROM {file}"));
        Assert.Equal("ZSTD", Scalar(output,
            $"SELECT DISTINCT compression FROM parquet_metadata('{output.Replace("'", "''")}')"));
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task Cancellation_StopsTheConversion(ParquetEngine engine)
    {
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        var csv = Write("in.csv", Csv);
        Assert.ThrowsAny<OperationCanceledException>(() =>
            CsvToParquetConverter.ConvertCsv(csv, Out(), new() { Engine = engine }, cancelled.Token));
        Assert.False(File.Exists(Out()));

        await using var input = new MemoryStream(Encoding.UTF8.GetBytes(Csv));
        await using var output = new MemoryStream();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            CsvToParquetConverter.ConvertCsvAsync(input, output, new() { Engine = engine }, cancelled.Token));
    }

    [Theory]
    [MemberData(nameof(Engines))]
    public async Task AFailingInputStream_ThrowsItsOwnException_AndCleansUp(ParquetEngine engine)
    {
        var before = Directory.GetFiles(Path.GetTempPath(), "csvtoparquet-*.input").Length;
        await using var input = new TrickleStream(Encoding.UTF8.GetBytes(Csv), chunk: 16, failAfter: 64);
        await using var output = new MemoryStream();

        var ex = await Assert.ThrowsAsync<IOException>(() =>
            CsvToParquetConverter.ConvertCsvAsync(input, output, new() { Engine = engine }));

        Assert.Equal("network gone", ex.Message);
        Assert.Equal(before, Directory.GetFiles(Path.GetTempPath(), "csvtoparquet-*.input").Length);
    }

    [Fact]
    public void BothEngines_WriteTheSameValues()
    {
        var csv = Write("in.csv", Csv);
        CsvToParquetConverter.ConvertCsv(csv, Out("c.parquet"), new() { Engine = ParquetEngine.C });
        CsvToParquetConverter.ConvertCsv(csv, Out("rust.parquet"), new() { Engine = ParquetEngine.Rust });
        var c = Out("c.parquet").Replace("'", "''");
        var rust = Out("rust.parquet").Replace("'", "''");
        Assert.Equal("0", Scalar(c, $"""
            SELECT count(*) FROM (
              (SELECT * FROM read_parquet('{c}') EXCEPT ALL SELECT * FROM read_parquet('{rust}'))
              UNION ALL
              (SELECT * FROM read_parquet('{rust}') EXCEPT ALL SELECT * FROM read_parquet('{c}')))
            """));
    }

    [Fact]
    public void MissingInputFile_ThrowsFileNotFound()
    {
        Assert.Throws<FileNotFoundException>(() =>
            CsvToParquetConverter.ConvertCsv(Path.Combine(_dir, "missing.csv"), Out()));
    }

    /// <summary>Hands out a buffer a few bytes at a time, like a network body, optionally failing part way.</summary>
    private sealed class TrickleStream(byte[] data, int chunk, int failAfter = int.MaxValue) : Stream
    {
        private int _position;

        public bool Disposed { get; private set; }

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => _position; set => throw new NotSupportedException(); }

        public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));

        public override int Read(Span<byte> buffer)
        {
            if (_position >= failAfter) throw new IOException("network gone");
            var n = Math.Min(Math.Min(chunk, buffer.Length), data.Length - _position);
            data.AsSpan(_position, n).CopyTo(buffer);
            _position += n;
            return n;
        }

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken ct = default)
        {
            await Task.Yield();
            return Read(buffer.Span);
        }

        public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken ct) =>
            ReadAsync(buffer.AsMemory(offset, count), ct).AsTask();

        protected override void Dispose(bool disposing)
        {
            Disposed = true;
            base.Dispose(disposing);
        }

        public override void Flush() { }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    /// <summary>An output that refuses synchronous writes, like an ASP.NET Core response body.</summary>
    private sealed class AsyncOnlyStream : Stream
    {
        private readonly MemoryStream _bytes = new();

        public byte[] ToArray() => _bytes.ToArray();

        public override bool CanRead => false;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => _bytes.Length;
        public override long Position { get => _bytes.Position; set => throw new NotSupportedException(); }

        public override void Write(byte[] buffer, int offset, int count) =>
            throw new InvalidOperationException("Synchronous writes are not allowed.");

        public override void Write(ReadOnlySpan<byte> buffer) =>
            throw new InvalidOperationException("Synchronous writes are not allowed.");

        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken ct = default)
        {
            await Task.Yield();
            _bytes.Write(buffer.Span);
        }

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken ct) =>
            WriteAsync(buffer.AsMemory(offset, count), ct).AsTask();

        public override void Flush() => throw new InvalidOperationException("Synchronous flushes are not allowed.");
        public override Task FlushAsync(CancellationToken ct) => Task.CompletedTask;
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
    }
}
