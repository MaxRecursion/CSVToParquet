namespace CsvToParquet;

/// <summary>The native library that converts. Both write the same column types, values and error messages.</summary>
public enum ParquetEngine
{
    /// <summary>The C library (<c>csvparquet</c>), which depends on nothing but zstd. The default.</summary>
    C = 0,

    /// <summary>The Rust library (<c>finance_parquet</c>), built on the Apache Arrow <c>parquet</c> crate.</summary>
    Rust = 1,
}

/// <summary>How <see cref="CsvToParquetConverter"/> converts a file.</summary>
public sealed class ParquetConversionOptions
{
    /// <summary>The library that converts: <see cref="ParquetEngine.C"/> by default.</summary>
    public ParquetEngine Engine { get; set; } = ParquetEngine.C;

    /// <summary>The ZSTD level, from 1 (fastest) to 22 (smallest): 3 by default.</summary>
    public int CompressionLevel { get; set; } = 3;

    /// <summary>The CSV field delimiter: a comma by default. Ignored for JSON.</summary>
    public char Delimiter { get; set; } = ',';

    /// <summary>
    /// The exact columns to write, in order, with DuckDB type names such as <c>BIGINT</c>, <c>DECIMAL(18,2)</c>,
    /// <c>DATE</c>, <c>TIMESTAMP</c> or <c>VARCHAR</c>; a value that does not fit its column fails the conversion. For
    /// CSV it names the whole header. Null (the default) infers every column's type from all of its values.
    /// </summary>
    public IReadOnlyList<KeyValuePair<string, string>>? Schema { get; set; }
}
