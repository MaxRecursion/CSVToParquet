using System.Text;

namespace CsvToParquet.Api.Tests;

/// <summary>The streaming Base64 decoder must accept exactly what <see cref="Convert.FromBase64String"/> accepts, however the body is split into reads.</summary>
public sealed class Base64CsvTests
{
    [Theory]
    [InlineData("", "")]
    [InlineData(" \r\n\t ", "")]
    [InlineData("QUJD", "ABC")]
    [InlineData("QUJD\r\nRA==", "ABCD")]
    [InlineData("  QU\tJD\nRA= =\r\n\r\n", "ABCD")]
    [InlineData("QQ==", "A")]
    [InlineData("QUJD" + "                                                                                                    " + "RA==", "ABCD")]
    public async Task ValidInput_DecodesForEveryBufferAndReadSize(string base64, string expected)
    {
        foreach (var (bufferSize, maxRead) in Splits)
        {
            Assert.Equal(expected, Encoding.ASCII.GetString(await DecodeAsync(base64, bufferSize, maxRead)));
        }
    }

    [Theory]
    [InlineData("Q")]
    [InlineData("QUJDQQ")]
    [InlineData("QUJD*A==")]
    [InlineData("QQ==QUJD")] // padding before the end
    [InlineData("QQ==\r\nQUJD")]
    [InlineData("QUJDRA===")]
    [InlineData("====")]
    [InlineData("QUJD-_==")] // URL-safe alphabet
    public async Task InvalidInput_IsRejectedForEveryBufferAndReadSize(string base64)
    {
        foreach (var (bufferSize, maxRead) in Splits)
        {
            await Assert.ThrowsAsync<FormatException>(() => DecodeAsync(base64, bufferSize, maxRead));
        }
    }

    [Fact]
    public async Task RandomInputs_MatchConvertFromBase64String()
    {
        var random = new Random(20261129);
        for (var i = 0; i < 400; i++)
        {
            var data = new byte[random.Next(0, 300)];
            random.NextBytes(data);
            var base64 = Convert.ToBase64String(data);
            var input = (random.Next(5)) switch
            {
                0 when base64.Length > 0 => base64.Remove(random.Next(base64.Length), 1),
                1 when base64.Length > 0 => base64.Insert(random.Next(base64.Length), "!"),
                2 => base64 + Convert.ToBase64String([1, 2, 3, 4, 5]),
                _ => base64
            };
            input = Sprinkle(input, random);
            byte[]? expected = null;
            try { expected = Convert.FromBase64String(input); } catch (FormatException) { }

            foreach (var (bufferSize, maxRead) in Splits)
            {
                byte[]? actual = null;
                try { actual = await DecodeAsync(input, bufferSize, maxRead, random); } catch (FormatException) { }
                Assert.True(expected is null ? actual is null : actual is not null && actual.AsSpan().SequenceEqual(expected),
                    $"buffer {bufferSize}, reads up to {maxRead}: {input}");
            }
        }
    }

    [Fact]
    public async Task LargeWrappedInput_RoundTrips()
    {
        var data = new byte[3 * 1024 * 1024 + 7];
        new Random(5).NextBytes(data);
        var base64 = Convert.ToBase64String(data, Base64FormattingOptions.InsertLineBreaks);
        Assert.Equal(data, await DecodeAsync(base64, 1024 * 1024, 65536));
    }

    private static readonly (int BufferSize, int MaxRead)[] Splits = [(16, 1), (16, 1000), (37, 3), (64, 7), (1024 * 1024, 1000)];

    private static string Sprinkle(string text, Random random)
    {
        var result = new StringBuilder();
        foreach (var c in text)
        {
            if (random.Next(5) == 0) result.Append(random.Next(4) switch { 0 => " ", 1 => "\t", 2 => "\r\n", _ => "\n" });
            result.Append(c);
        }

        return result.ToString();
    }

    private static async Task<byte[]> DecodeAsync(string base64, int bufferSize, int maxRead, Random? random = null)
    {
        await using var input = new SmallReads(Encoding.ASCII.GetBytes(base64), maxRead, random ?? new Random(1));
        await using var output = new MemoryStream();
        await Base64Csv.DecodeAsync(input, output, CancellationToken.None, bufferSize);
        return output.ToArray();
    }

    /// <summary>Returns at most <paramref name="maxRead"/> bytes per read, as a network stream can.</summary>
    private sealed class SmallReads(byte[] data, int maxRead, Random random) : Stream
    {
        private int _position;
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => data.Length;
        public override long Position { get => _position; set => throw new NotSupportedException(); }

        public override int Read(byte[] buffer, int offset, int count)
        {
            var n = Math.Min(Math.Min(count, random.Next(1, maxRead + 1)), data.Length - _position);
            Array.Copy(data, _position, buffer, offset, n);
            _position += n;
            return n;
        }

        public override void Flush() { }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
