using System.Collections.Concurrent;
using CsvToParquet.Bench.Shared;
using DuckDB.NET.Data;
using DuckDB.NET.Data.DataChunk.Writer;

namespace CsvToParquet.Api;

internal sealed class FinancialParquetSource(ParquetConverter converter)
{
    private static readonly ColumnInfo[] Columns =
    [
        new("id", typeof(int)), new("r", typeof(string)), new("c", typeof(string)), new("d", typeof(string)),
        new("cc", typeof(string)), new("p", typeof(string)), new("fx", typeof(string)),
        new("a", typeof(long)), new("b", typeof(long)), new("f", typeof(long)),
        new("dt", typeof(DateOnly)), new("ts", typeof(DateTime)), new("ref", typeof(string)), new("n", typeof(string))
    ];

    private readonly ConcurrentDictionary<long, FinancialRow[]> _active = new();
    private readonly object _registration = new();
    private long _nextKey;
    private bool _registered;

    public async Task<ConversionTimings?> ExportAsync(
        FinancialRow[] rows, string path, string compression, CancellationToken cancellationToken)
    {
        var key = Interlocked.Increment(ref _nextKey);
        _active[key] = rows;
        try
        {
            return await converter.ExportQueryAsync(connection =>
            {
                EnsureRegistered(connection);
                return FormattableString.Invariant($"""
                    SELECT id, r, c, d, cc, p, fx,
                        (a * 0.01::DECIMAL(3,2))::DECIMAL(18,2) AS a,
                        (b * 0.01::DECIMAL(3,2))::DECIMAL(18,2) AS b,
                        (f * 0.01::DECIMAL(3,2))::DECIMAL(18,2) AS f,
                        dt, ts, "ref", n
                    FROM benchmark_finance_rows({key}::BIGINT)
                    """);
            }, path, compression, cancellationToken);
        }
        finally
        {
            _active.TryRemove(key, out _);
        }
    }

    private void EnsureRegistered(DuckDBConnection connection)
    {
        lock (_registration)
        {
            if (_registered)
            {
                return;
            }

            // The function is registered in the shared DuckDB catalog. Only the currently executing COPY
            // retains its request's rows. The writer fills native vectors directly as DuckDB scans them.
            connection.RegisterTableFunction<long>("benchmark_finance_rows", parameters =>
            {
                var rows = _active[parameters[0].GetValue<long>()];
                return new TableFunction(Columns, rows, new((ulong)rows.Length, IsExact: true));
            }, WriteRow);
            _registered = true;
        }
    }

    private static void WriteRow(object? item, IDuckDBDataWriter[] writers, ulong index)
    {
        var row = (FinancialRow)item!;
        writers[0].WriteValue(row.Id, index);
        writers[1].WriteValue(row.Region, index);
        writers[2].WriteValue(row.Country, index);
        writers[3].WriteValue(row.Division, index);
        writers[4].WriteValue(row.Center, index);
        writers[5].WriteValue(row.Period, index);
        writers[6].WriteValue(row.Currency, index);
        writers[7].WriteValue((long)(row.Actual * 100m), index);
        writers[8].WriteValue((long)(row.Budget * 100m), index);
        writers[9].WriteValue((long)(row.Forecast * 100m), index);
        writers[10].WriteValue(row.Date, index);
        writers[11].WriteValue(row.Timestamp, index);
        writers[12].WriteValue(row.Reference, index);
        if (row.Memo is null)
        {
            writers[13].WriteNull(index);
        }
        else
        {
            writers[13].WriteValue(row.Memo, index);
        }
    }
}
