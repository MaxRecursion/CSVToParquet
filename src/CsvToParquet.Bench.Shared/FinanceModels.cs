using System.Text.Json;

using System.Text.Json.Serialization;

namespace CsvToParquet.Bench.Shared;

// Compact wire names model a projection-oriented API. Amounts use a common USD reporting basis.
public sealed record FinancialRow(
    [property: JsonPropertyName("id")] int Id,
    [property: JsonPropertyName("r")] string Region,
    [property: JsonPropertyName("c")] string Country,
    [property: JsonPropertyName("d")] string Division,
    [property: JsonPropertyName("cc")] string Center,
    [property: JsonPropertyName("p")] string Period,
    [property: JsonPropertyName("fx")] string Currency,
    [property: JsonPropertyName("a")] decimal Actual,
    [property: JsonPropertyName("b")] decimal Budget,
    [property: JsonPropertyName("f")] decimal Forecast,
    [property: JsonPropertyName("dt")] DateOnly Date,
    [property: JsonPropertyName("ts")] DateTime Timestamp,
    [property: JsonPropertyName("ref")] string Reference,
    [property: JsonPropertyName("n")] string? Memo);

public sealed record FinanceTotals(int Count, decimal Actual, decimal Budget, decimal Forecast);
public sealed record FinanceGroup(string Key, string? Secondary, int Count, decimal Actual, decimal Budget, decimal Forecast);
public sealed record FinanceSnapshot(
    FinanceTotals Totals, FinanceGroup[] Regions, FinanceGroup[] Periods, FinanceGroup[] Centers,
    FinanceGroup[] Groups, FinancialRow[] Rows);

public sealed record FinanceQuery(
    string? Region = null, string? Division = null, string? Period = null, string? Currency = null,
    string Sort = "id", bool Descending = false, int Page = 0, int PageSize = 25,
    string Group = "region", string? ThenGroup = "division")
{
    public static bool IsDimension(string? value) =>
        value is "region" or "country" or "division" or "center" or "period" or "currency";

    [JsonIgnore]
    public bool IsValid =>
        Sort is "id" or "actual" or "variance" or "timestamp" or "center" &&
        Page is >= 0 and <= 1_000_000 && PageSize is >= 1 and <= 100 &&
        IsDimension(Group) && (ThenGroup is null || IsDimension(ThenGroup)) &&
        Region?.Length is null or <= 32 && Division?.Length is null or <= 32 &&
        Period?.Length is null or <= 7 && Currency?.Length is null or <= 3;
}

[JsonSourceGenerationOptions(JsonSerializerDefaults.Web, NumberHandling = JsonNumberHandling.AllowReadingFromString)]
[JsonSerializable(typeof(FinancialRow[]))]
[JsonSerializable(typeof(FinanceQuery))]
[JsonSerializable(typeof(FinanceSnapshot))]
public sealed partial class FinanceJsonContext : JsonSerializerContext;
