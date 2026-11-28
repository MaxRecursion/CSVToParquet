namespace CsvToParquet.Bench.Shared;

public static class FinanceAnalytics
{
    public static FinanceSnapshot Run(FinancialRow[] rows, FinanceQuery query, CancellationToken cancellationToken = default)
    {
        if (!query.IsValid)
        {
            throw new ArgumentException("Invalid sort, group, filter or page.", nameof(query));
        }

        // Aggregate during the same pass as filtering. Sum each amount once per chart dimension.
        var matching = new List<FinancialRow>();
        var totals = new RunningTotal();
        var regions = new Dictionary<GroupKey, RunningTotal>();
        var periods = new Dictionary<GroupKey, RunningTotal>();
        var centers = new Dictionary<GroupKey, RunningTotal>();
        var groups = new Dictionary<GroupKey, RunningTotal>();
        var group = Dimension(query.Group);
        var thenGroup = query.ThenGroup is null ? null : Dimension(query.ThenGroup);

        foreach (var row in rows)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if ((query.Region is not null && row.Region != query.Region) ||
                (query.Division is not null && row.Division != query.Division) ||
                (query.Period is not null && row.Period != query.Period) ||
                (query.Currency is not null && row.Currency != query.Currency))
            {
                continue;
            }

            matching.Add(row);
            totals.Add(row);
            Add(regions, new(row.Region, null), row);
            Add(periods, new(row.Period, null), row);
            Add(centers, new(row.Center, null), row);
            Add(groups, new(group(row), thenGroup?.Invoke(row)), row);
        }

        // LINQ's ordered range only selects the needed slice after evaluating the order keys.
        var offset = query.Page * query.PageSize;
        var page = offset >= matching.Count
            ? []
            : SortRows(matching, query).Skip(offset).Take(query.PageSize).ToArray();

        return new(totals.ToTotals(), Format(regions), Format(periods), Format(centers), Format(groups), page);
    }

    private static void Add(Dictionary<GroupKey, RunningTotal> groups, GroupKey key, FinancialRow row)
    {
        ref var total = ref System.Runtime.InteropServices.CollectionsMarshal.GetValueRefOrAddDefault(groups, key, out _);
        total.Add(row);
    }

    private static FinanceGroup[] Format(Dictionary<GroupKey, RunningTotal> groups) =>
        groups.OrderBy(pair => pair.Key.Primary, StringComparer.Ordinal)
            .ThenBy(pair => pair.Key.Secondary, StringComparer.Ordinal)
            .Select(pair => new FinanceGroup(pair.Key.Primary, pair.Key.Secondary, pair.Value.Count,
                pair.Value.Actual, pair.Value.Budget, pair.Value.Forecast))
            .ToArray();

    private static Func<FinancialRow, string> Dimension(string dimension) => dimension switch
    {
        "region" => row => row.Region,
        "country" => row => row.Country,
        "division" => row => row.Division,
        "center" => row => row.Center,
        "period" => row => row.Period,
        "currency" => row => row.Currency,
        _ => throw new ArgumentOutOfRangeException(nameof(dimension))
    };

    private static IEnumerable<FinancialRow> SortRows(List<FinancialRow> rows, FinanceQuery query) => query.Sort switch
    {
        "id" => Order(rows, row => row.Id, query.Descending),
        "actual" => Order(rows, row => row.Actual, query.Descending),
        "variance" => Order(rows, row => row.Actual - row.Budget, query.Descending),
        "timestamp" => Order(rows, row => row.Timestamp, query.Descending),
        "center" => Order(rows, row => row.Center, query.Descending, StringComparer.Ordinal),
        _ => throw new ArgumentOutOfRangeException(nameof(query))
    };

    // The iterator implementation stays in LINQ for partial page sorting.
    private static IOrderedEnumerable<FinancialRow> Order<TKey>(
        IEnumerable<FinancialRow> rows, Func<FinancialRow, TKey> key, bool descending, IComparer<TKey>? comparer = null) =>
        (descending ? rows.OrderByDescending(key, comparer) : rows.OrderBy(key, comparer)).ThenBy(row => row.Id);

    private readonly record struct GroupKey(string Primary, string? Secondary);

    private struct RunningTotal
    {
        public int Count;
        public decimal Actual;
        public decimal Budget;
        public decimal Forecast;

        public void Add(FinancialRow row)
        {
            Count++;
            Actual += row.Actual;
            Budget += row.Budget;
            Forecast += row.Forecast;
        }

        public readonly FinanceTotals ToTotals() => new(Count, Actual, Budget, Forecast);
    }
}
