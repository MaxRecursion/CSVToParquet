using CsvToParquet.Bench.Shared;

namespace CsvToParquet.Api;

internal static class FinancialDataset
{
    public static bool IsSupportedSize(int size) => size is 10_000 or 40_000 or 100_000 or 250_000 or 500_000 or 1_000_000;

    private static readonly (string Region, string Country, string Currency)[] Markets =
    [
        ("Americas", "US", "USD"), ("Americas", "CA", "CAD"),
        ("Europe", "DE", "EUR"), ("Europe", "FR", "EUR"), ("Europe", "GB", "GBP"),
        ("Asia", "JP", "JPY"), ("Asia", "SG", "USD"),
        ("Oceania", "AU", "AUD"), ("Africa", "ZA", "USD")
    ];

    private static readonly string[] Divisions = ["Consumer", "Enterprise", "Operations", "Services"];
    private static readonly string[] Centers = Enumerable.Range(1, 24).Select(id => $"C{id:00}").ToArray();
    private static readonly string[] Periods = Enumerable.Range(0, 36)
        .Select(month => FormattableString.Invariant($"202{3 + month / 12}-{month % 12 + 1:00}"))
        .ToArray();
    private static readonly string?[] Memos = [null, null, null, null, "Accrual", "Cross-charge", "Recurring"];

    public static FinancialRow[] Generate(int size, CancellationToken cancellationToken)
    {
        var rows = new FinancialRow[size];
        uint seed = 0x4F97_13BC;
        for (var index = 0; index < size; index++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var (region, country, currency) = Markets[Next(ref seed, Markets.Length)];
            var division = Divisions[Next(ref seed, Divisions.Length)];
            var center = Centers[Next(ref seed, Centers.Length)];
            var period = Next(ref seed, Periods.Length);
            var date = new DateOnly(2023 + period / 12, period % 12 + 1, 1 + Next(ref seed, 28));
            var timestamp = date.ToDateTime(new TimeOnly(0, 0), DateTimeKind.Utc).AddSeconds(Next(ref seed, 86_400));
            var budgetCents = 5_000 + Next(ref seed, 2_500_000);
            var actualCents = budgetCents + Next(ref seed, 1_250_000) - 625_000;
            var forecastCents = budgetCents + Next(ref seed, 500_000) - 250_000;
            var reference = FormattableString.Invariant($"{index + 1:X5}{Next(ref seed, 4096):X3}");
            var memo = Memos[Next(ref seed, Memos.Length)];
            rows[index] = new(index + 1, region, country, division, center, Periods[period], currency,
                actualCents / 100m, budgetCents / 100m, forecastCents / 100m, date, timestamp, reference, memo);
        }

        return rows;
    }

    // Fix the algorithm as well as the seed to keep generated data stable across runtimes.
    private static int Next(ref uint state, int max)
    {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        return (int)(state % (uint)max);
    }
}
