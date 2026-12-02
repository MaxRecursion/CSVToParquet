namespace CsvToParquet.Api;

/// <summary>Settings bound from the <c>Conversion</c> configuration section.</summary>
public sealed class ConversionOptions
{
    public const string SectionName = "Conversion";

    private static readonly string DefaultWorkDirectory = Path.Combine(Path.GetTempPath(), "csv2parquet");

    /// <summary>Longest <see cref="ConversionQueueTimeoutSeconds"/> whose milliseconds still fit in an int (about 24 days).</summary>
    public const int MaxConversionQueueTimeoutSeconds = int.MaxValue / 1000;

    /// <summary>Parquet codecs DuckDB accepts. Also an allow-list, because the value is written into SQL.</summary>
    private static readonly string[] Codecs = ["uncompressed", "snappy", "gzip", "zstd", "brotli", "lz4", "lz4_raw"];

    /// <summary>Local disk for temp CSV, Parquet and spill files. Empty means the default temp folder.</summary>
    public string WorkDirectory
    {
        get;
        set => field = string.IsNullOrWhiteSpace(value) ? DefaultWorkDirectory : value;
    } = DefaultWorkDirectory;

    /// <summary>DuckDB conversions at once; the rest queue. 0 = one per CPU core, at least 2 and at most 8.</summary>
    public int MaxConcurrentConversions { get; set; }

    /// <summary>Requests admitted to <c>/api/convert</c> at once; the rest queue. 0 = no limit.</summary>
    public int MaxConcurrentRequests { get; set; }

    /// <summary>Requests queued once <see cref="MaxConcurrentRequests"/> is reached; beyond it, 503. null = as many as are admitted.</summary>
    public int? MaxQueuedRequests { get; set; }

    /// <summary>Seconds a request waits for a conversion slot before giving up with 503. 0 = wait as long as the client does.</summary>
    public int ConversionQueueTimeoutSeconds { get; set; }

    /// <summary>Worker threads shared by every conversion, not per conversion. 0 = one per CPU core.</summary>
    public int DuckDbThreads { get; set; }

    /// <summary>Memory shared by every conversion, not per conversion, in any form DuckDB accepts ('4GB', '8G', 'none').
    /// Empty = DuckDB's own default (about 80% of RAM). DuckDB itself checks it when the converter starts.</summary>
    public string DuckDbMemoryLimit { get; set; } = "";

    /// <summary>Setting this to false is the single biggest speed-up, at the cost of reordering rows.</summary>
    public bool PreserveRowOrder { get; set; } = true;

    /// <summary>Parquet codec: uncompressed, snappy, gzip, zstd, brotli, lz4 or lz4_raw. snappy is faster, zstd is smaller.</summary>
    public string ParquetCompression { get; set; } = "zstd";

    /// <summary>Codec level, 1 = fastest. null = the codec's default (3 for zstd).</summary>
    public int? ParquetCompressionLevel { get; set; }

    /// <summary>Rows per Parquet row group. null = DuckDB's default (122880).</summary>
    public long? ParquetRowGroupSize { get; set; }

    /// <summary>Rows DuckDB reads to detect column types on <c>/api/convert</c>. -1 (the default) = every row.</summary>
    /// <remarks>DuckDB's own default is 20,480, and with a sample a column whose first decimal or text value comes later is
    /// typed from the sample: "12.5" in a column typed BIGINT is silently rounded to 13 and "007" loses its zeros. Reading
    /// every row costs about 2-3x the conversion time; the native ZSTD routes always use every row and stay faster.</remarks>
    public long DuckDbCsvSampleRows { get; set; } = -1;

    /// <summary>Maximum upload size in bytes; null = no limit.</summary>
    public long? MaxUploadBytes { get; set; }

    /// <summary>Maximum upload to the DuckDB JSON route (<c>/api/convert/json-to-parquet</c>). A smaller general upload limit still applies.</summary>
    public long MaxJsonUploadBytes { get; set; } = 256 * 1024 * 1024;

    public long EffectiveMaxJsonUploadBytes => Math.Min(MaxJsonUploadBytes, MaxUploadBytes ?? long.MaxValue);

    /// <summary>Maximum HTTP body for the ZSTD routes served by the native converter (CSV, Base64 CSV, JSON): 2 GiB by default.
    /// It bounds the whole body, including Base64 expansion and multipart framing. A smaller general upload limit still applies.</summary>
    /// <remarks>The converter memory-maps the spooled upload and works through it in row-group-sized chunks, so memory use
    /// does not grow with the upload; the limit protects the WorkDirectory drive.</remarks>
    public long MaxNativeUploadBytes { get; set; } = 2L * 1024 * 1024 * 1024;

    public long EffectiveMaxNativeUploadBytes => Math.Min(MaxNativeUploadBytes, MaxUploadBytes ?? long.MaxValue);

    /// <summary>Worker threads of each native converter's process-wide pool. 0 = one per logical processor.</summary>
    /// <remarks>The Rust and C libraries each run every conversion on one pool of this size, created at start-up. Work is
    /// split into small tasks, so one upload uses every worker and concurrent uploads share them. On Windows the workers
    /// are spread over every processor group, so servers with more than 64 logical processors use all of them.</remarks>
    public int NativeThreads { get; set; }

    /// <summary>Path of a custom Rust converter build. Empty = the library bundled for this OS and architecture.</summary>
    public string? NativeLibraryPath { get; set; }

    /// <summary>Path of a custom C converter build (<c>csvparquet</c>). Empty = the library bundled for this OS and architecture.</summary>
    public string? CLibraryPath { get; set; }

    /// <summary>CSV headers whose last written column types are remembered, so the next upload with the same header is
    /// converted while it arrives. 0 = off. The output never depends on it: a wrong guess falls back to inference.</summary>
    public int SchemaCacheEntries { get; set; } = 1000;

    /// <summary>Minutes a result kept with <c>keep=true</c> stays available under <c>/api/results/</c>.</summary>
    public int ResultRetentionMinutes { get; set; } = 60;

    public static bool IsSupportedParquetCompression(string value) => Codecs.Contains(value, StringComparer.OrdinalIgnoreCase);

    /// <summary><see cref="MaxConcurrentConversions"/> with 0 resolved to one per CPU core.</summary>
    public int EffectiveMaxConcurrentConversions =>
        MaxConcurrentConversions > 0 ? MaxConcurrentConversions : Math.Clamp(Environment.ProcessorCount, 2, 8);

    /// <summary><see cref="DuckDbThreads"/> with 0 resolved to one per CPU core.</summary>
    public int EffectiveDuckDbThreads => DuckDbThreads > 0 ? DuckDbThreads : Environment.ProcessorCount;

    /// <summary><see cref="MaxQueuedRequests"/> with null resolved to <see cref="MaxConcurrentRequests"/>.</summary>
    public int EffectiveMaxQueuedRequests => MaxQueuedRequests ?? MaxConcurrentRequests;

    /// <summary>Fails fast on a setting that would produce invalid SQL or an unusable limit.</summary>
    /// <remarks><see cref="DuckDbMemoryLimit"/> is checked by DuckDB instead, when the converter starts.</remarks>
    public void Validate()
    {
        if (!IsSupportedParquetCompression(ParquetCompression))
        {
            throw new InvalidOperationException(
                $"Conversion:ParquetCompression '{ParquetCompression}' must be one of: {string.Join(", ", Codecs)}.");
        }

        if (ParquetCompressionLevel is int level)
        {
            if (level is < 1 or > 22)
            {
                throw new InvalidOperationException($"Conversion:ParquetCompressionLevel {level} must be between 1 and 22.");
            }

            // DuckDB: "Compression level is only supported for the ZSTD compression codec".
            if (!ParquetCompression.Equals("zstd", StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException(
                    $"Conversion:ParquetCompressionLevel only applies to zstd, not '{ParquetCompression}'. Leave it null.");
            }
        }

        if (ParquetRowGroupSize is long rowGroupSize and < 1)
        {
            throw new InvalidOperationException($"Conversion:ParquetRowGroupSize {rowGroupSize} must be at least 1.");
        }

        if (MaxConcurrentConversions < 0)
        {
            throw new InvalidOperationException(
                $"Conversion:MaxConcurrentConversions {MaxConcurrentConversions} cannot be negative (0 = one per CPU core).");
        }

        if (DuckDbThreads < 0)
        {
            throw new InvalidOperationException($"Conversion:DuckDbThreads {DuckDbThreads} cannot be negative (0 = one per CPU core).");
        }

        if (MaxConcurrentRequests < 0)
        {
            throw new InvalidOperationException($"Conversion:MaxConcurrentRequests {MaxConcurrentRequests} cannot be negative (0 = no limit).");
        }

        if (MaxQueuedRequests is int queued and < 0)
        {
            throw new InvalidOperationException($"Conversion:MaxQueuedRequests {queued} cannot be negative.");
        }

        if (MaxJsonUploadBytes <= 0)
        {
            throw new InvalidOperationException("Conversion:MaxJsonUploadBytes must be positive.");
        }

        if (DuckDbCsvSampleRows is 0 or < -1)
        {
            throw new InvalidOperationException(
                $"Conversion:DuckDbCsvSampleRows {DuckDbCsvSampleRows} must be -1 (every row) or a positive row count.");
        }

        if (MaxNativeUploadBytes <= 0)
        {
            throw new InvalidOperationException("Conversion:MaxNativeUploadBytes must be positive.");
        }

        if (NativeThreads < 0)
        {
            throw new InvalidOperationException($"Conversion:NativeThreads {NativeThreads} cannot be negative (0 = one per CPU core).");
        }

        if (SchemaCacheEntries < 0)
        {
            throw new InvalidOperationException($"Conversion:SchemaCacheEntries {SchemaCacheEntries} cannot be negative (0 = off).");
        }

        if (ResultRetentionMinutes is < 1 or > 7 * 24 * 60)
        {
            throw new InvalidOperationException(
                $"Conversion:ResultRetentionMinutes {ResultRetentionMinutes} must be between 1 and {7 * 24 * 60} (a week).");
        }

        if (ConversionQueueTimeoutSeconds is < 0 or > MaxConversionQueueTimeoutSeconds)
        {
            throw new InvalidOperationException(
                $"Conversion:ConversionQueueTimeoutSeconds {ConversionQueueTimeoutSeconds} must be between 0 (no timeout) and {MaxConversionQueueTimeoutSeconds}.");
        }
    }
}
