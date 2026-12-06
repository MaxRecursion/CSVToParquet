namespace CsvToParquet.Api.Tests;

/// <summary>T8: the configurable limits and their auto-sized defaults, without starting the app.</summary>
public sealed class ConversionOptionsTests
{
    [Fact]
    public void ShippedDefaultsAreValidAndScaleWithTheMachine()
    {
        var options = new ConversionOptions();

        options.Validate();

        Assert.Equal(Math.Clamp(Environment.ProcessorCount, 2, 8), options.EffectiveMaxConcurrentConversions);
        Assert.Equal(Environment.ProcessorCount, options.EffectiveDuckDbThreads);
        Assert.Equal(0, options.MaxConcurrentRequests); // no limit
        Assert.Equal(0, options.EffectiveMaxQueuedRequests);
        Assert.Equal(0, options.ConversionQueueTimeoutSeconds); // no timeout
        Assert.Equal(Path.Combine(Path.GetTempPath(), "csv2parquet"), options.WorkDirectory);
    }

    [Fact]
    public void ExplicitLimitsWin()
    {
        var options = new ConversionOptions
        {
            MaxConcurrentConversions = 32,
            MaxConcurrentRequests = 6,
            DuckDbThreads = 3,
            DuckDbMemoryLimit = "1.5GiB"
        };

        options.Validate();

        Assert.Equal(32, options.EffectiveMaxConcurrentConversions);
        Assert.Equal(3, options.EffectiveDuckDbThreads);
        Assert.Equal(6, options.EffectiveMaxQueuedRequests); // null queue = as many as are admitted
        Assert.Equal(0, new ConversionOptions { MaxConcurrentRequests = 6, MaxQueuedRequests = 0 }.EffectiveMaxQueuedRequests);
    }

    [Fact]
    public void BlankWorkDirectoryFallsBackToTheDefault()
    {
        Assert.Equal(new ConversionOptions().WorkDirectory, new ConversionOptions { WorkDirectory = "   " }.WorkDirectory);
        Assert.Equal("/data/csv2parquet", new ConversionOptions { WorkDirectory = "/data/csv2parquet" }.WorkDirectory);
    }

    [Theory]
    // A codec outside the allow-list never reaches SQL.
    [InlineData(nameof(ConversionOptions.ParquetCompression), "zstd'); DROP TABLE x; --")]
    [InlineData(nameof(ConversionOptions.ParquetCompression), "bzip2")]
    [InlineData(nameof(ConversionOptions.ParquetCompressionLevel), 0)]
    [InlineData(nameof(ConversionOptions.ParquetCompressionLevel), 23)]
    [InlineData(nameof(ConversionOptions.ParquetRowGroupSize), 0L)]
    // Negative is an error, not a quiet "auto": 0 is how you ask for one per CPU core.
    [InlineData(nameof(ConversionOptions.MaxConcurrentConversions), -1)]
    [InlineData(nameof(ConversionOptions.DuckDbThreads), -1)]
    [InlineData(nameof(ConversionOptions.MaxConcurrentRequests), -1)]
    [InlineData(nameof(ConversionOptions.MaxQueuedRequests), -1)]
    [InlineData(nameof(ConversionOptions.ConversionQueueTimeoutSeconds), -1)]
    // 3,000,000 s in milliseconds overflows an int, which would make every conversion throw.
    [InlineData(nameof(ConversionOptions.ConversionQueueTimeoutSeconds), 3_000_000)]
    [InlineData(nameof(ConversionOptions.MaxNativeUploadBytes), 0L)]
    [InlineData(nameof(ConversionOptions.NativeThreads), -1)]
    [InlineData(nameof(ConversionOptions.DuckDbCsvSampleRows), 0L)]
    [InlineData(nameof(ConversionOptions.DuckDbCsvSampleRows), -2L)]
    public void UnusableSettingsFailFast(string setting, object value)
    {
        var options = new ConversionOptions();
        typeof(ConversionOptions).GetProperty(setting)!.SetValue(options, value);

        var ex = Assert.Throws<InvalidOperationException>(options.Validate);

        Assert.Contains(setting, ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void NativeUploadLimit_CoversHalfGigabytePayloads_AndTheGeneralLimitWins()
    {
        var options = new ConversionOptions();
        Assert.True(options.EffectiveMaxNativeUploadBytes >= 1L << 30, "Base64 of a 500 MB CSV is about 667 MB");
        Assert.Equal(1000, new ConversionOptions { MaxUploadBytes = 1000 }.EffectiveMaxNativeUploadBytes);
    }

    [Fact]
    public async Task MissingNativeLibrary_FailsStartupNamingThePath()
    {
        var missing = MissingLibraryPath("finance_parquet.so");
        await using var app = new TestApp { Settings = { ["NativeLibraryPath"] = missing } };
        var ex = Assert.ThrowsAny<Exception>(() => app.CreateClient());
        Assert.Contains(missing, ex.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task MissingCLibrary_FailsStartupNamingThePath()
    {
        var missing = MissingLibraryPath("libcsvparquet.so");
        await using var app = new TestApp { Settings = { ["CLibraryPath"] = missing } };
        var ex = Assert.ThrowsAny<Exception>(() => app.CreateClient());
        Assert.Contains(missing, ex.ToString(), StringComparison.Ordinal);
    }

    /// <summary>
    /// A fully qualified path to a file that does not exist, so the startup error names it as configured. A rooted path
    /// such as <c>/nonexistent/x</c> has no drive on Windows, so it resolves against the app's drive, e.g. to <c>D:\nonexistent\x</c>.
    /// </summary>
    private static string MissingLibraryPath(string file) => Path.Combine(AppContext.BaseDirectory, "nonexistent", file);

    [Fact]
    public async Task AnotherLibraryInPlaceOfTheCLibrary_FailsStartup()
    {
        var configured = Environment.GetEnvironmentVariable("Conversion__NativeLibraryPath");
        var rust = NativeLibraryLocator.Candidates(configured, "finance_parquet").First(File.Exists);
        await using var app = new TestApp { Settings = { ["CLibraryPath"] = rust } };
        var ex = Assert.ThrowsAny<Exception>(() => app.CreateClient());
        Assert.Contains("is not the C Parquet library", ex.ToString(), StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("decimal(18, 2)", 9, 18, 2)]
    [InlineData("NUMERIC(10)", 9, 10, 0)]
    [InlineData("decimal", 9, 18, 3)]
    [InlineData("timestamp with  time zone", 13, 0, 0)]
    [InlineData("int8", 6, 0, 0)]
    [InlineData("Text", 1, 0, 0)]
    public void CSchemaTypes_FollowTheRustRules(string type, int kind, int precision, int scale)
    {
        var spec = Assert.Single(CParquetConverter.ParseSchema(new Dictionary<string, string> { ["c"] = type }));
        Assert.Equal((kind, precision, scale), (spec.Kind, spec.Precision, spec.Scale));
        Assert.Equal("c\0"u8.ToArray(), spec.Name);
    }

    [Theory]
    [InlineData("DECIMAL(39,2)", "DECIMAL needs precision 1-38 and scale 0-precision")]
    [InlineData("DECIMAL(5,6)", "DECIMAL needs precision 1-38 and scale 0-precision")]
    [InlineData("DECIMAL(300,2)", "bad DECIMAL precision in \"DECIMAL(300,2)\"")]
    [InlineData("DECIMAL(5,200)", "bad DECIMAL scale in \"DECIMAL(5,200)\"")]
    [InlineData("BLOB", "unsupported type \"BLOB\"")]
    [InlineData("dec\u0131mal", "unsupported type")] // dotless i: only ASCII letters are case-folded, as in Rust
    public void CSchemaTypes_RejectWhatRustRejects(string type, string expected)
    {
        var ex = Assert.Throws<NativeConversionException>(() =>
            CParquetConverter.ParseSchema(new Dictionary<string, string> { ["c"] = type }));
        Assert.Equal(400, ex.StatusCode);
        Assert.StartsWith($"schema column \"c\": {expected}", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void LongestQueueTimeoutIsAccepted() =>
        new ConversionOptions { ConversionQueueTimeoutSeconds = ConversionOptions.MaxConversionQueueTimeoutSeconds }.Validate();

    [Fact]
    public void CompressionLevelOnlyAppliesToZstd()
    {
        var options = new ConversionOptions { ParquetCompression = "snappy", ParquetCompressionLevel = 5 };

        // DuckDB itself rejects this combination: "Compression level is only supported for the ZSTD compression codec".
        var ex = Assert.Throws<InvalidOperationException>(options.Validate);

        Assert.Contains("only applies to zstd", ex.Message, StringComparison.Ordinal);
    }
}
