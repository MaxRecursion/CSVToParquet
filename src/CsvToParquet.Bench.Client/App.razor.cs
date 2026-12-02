using System.Diagnostics;
using System.Text.Json;
using System.Globalization;
using CsvToParquet.Bench.Shared;
using Microsoft.AspNetCore.Components;
using Microsoft.JSInterop;

namespace CsvToParquet.Bench.Client;

public partial class App : IDisposable
{
    private static readonly string[] Regions = ["Africa", "Americas", "Asia", "Europe", "Oceania"];
    private static readonly string[] Divisions = ["Consumer", "Enterprise", "Operations", "Services"];
    private static readonly string[] Currencies = ["USD", "EUR", "GBP", "JPY", "CAD", "AUD"];
    private static readonly string[] Periods = Enumerable.Range(0, 36)
        .Select(month => new DateOnly(2023, 1, 1).AddMonths(month).ToString("yyyy-MM", CultureInfo.InvariantCulture)).ToArray();
    private static readonly (string Value, string Label)[] Dimensions =
        [("region", "Region"), ("country", "Country"), ("division", "Division"), ("center", "Cost center"), ("period", "Period"), ("currency", "Currency")];

    private readonly CancellationTokenSource _lifetime = new();
    private readonly List<BenchmarkSample> _samples = [];
    private DotNetObjectReference<App>? _bridge;
    private TaskCompletionSource? _rendered;
    private bool _busy;
    private bool _comparison;
    private bool _measureMemory;
    private int _size = 40_000;
    private int _repetitions = 3;
    private string _engine = "compressed-json";
    private string _secondaryEngine = "parquet";
    private string _jsonCodec = "br";
    private string _parquetCodec = "zstd";
    private string _mode = "warm";
    private string _scope = "all";
    private string _status = "Ready";
    private string? _error;
    private FinanceQuery _query = new();
    private FinanceSnapshot? _primarySnapshot;
    private FinanceSnapshot? _secondarySnapshot;
    private FinanceSnapshot? _sampleDisplay;
    private string _primaryLabel = "";
    private string _secondaryLabel = "";
    private string _sampleLabel = "";
    private LoadedDataset? _primaryData;
    private LoadedDataset? _secondaryData;

    private bool Comparing => _comparison && _engine != _secondaryEngine;
    private int RowCount => (_primarySnapshot ?? _secondarySnapshot)?.Totals.Count ?? 0;
    private int PageCount => Math.Max(1, (RowCount + _query.PageSize - 1) / _query.PageSize);

    [Inject] private BrowserBenchmark Benchmark { get; set; } = default!;
    [Inject] private NavigationManager Navigation { get; set; } = default!;

    protected override async Task OnAfterRenderAsync(bool firstRender)
    {
        _rendered?.TrySetResult();
        if (firstRender)
        {
            _bridge = DotNetObjectReference.Create(this);
            await Benchmark.InitializeBridgeAsync(_bridge);
            if (!new Uri(Navigation.Uri).Query.TrimStart('?').Split('&').Contains("automation=1"))
            {
                await LoadDashboardAsync();
            }
        }
    }

    [JSInvokable]
    public async Task<string> RunAutomation(string configJson)
    {
        var config = JsonSerializer.Deserialize(configJson, BenchmarkJsonContext.Default.BenchmarkConfig)
            ?? throw new ArgumentException("A benchmark configuration is required.");
        var measured = await RunAsync([config], propagateErrors: true);
        return JsonSerializer.Serialize(measured, BenchmarkJsonContext.Default.BenchmarkSampleArray);
    }

    [JSInvokable]
    public string SnapshotForAutomation(bool comparison)
    {
        var snapshot = comparison ? _secondarySnapshot : _sampleDisplay ?? _primarySnapshot;
        return snapshot is null ? "null" : JsonSerializer.Serialize(snapshot, FinanceJsonContext.Default.FinanceSnapshot);
    }

    private BenchmarkConfig Config(string engine) => new(engine, _size, _jsonCodec, _parquetCodec, _mode, _repetitions, _measureMemory);

    private Task LoadDashboardAsync() => LoadDashboardAsync(resetPage: true);

    private async Task LoadDashboardAsync(bool resetPage)
    {
        if (_busy) return;

        _busy = true;
        _error = null;
        _status = "Loading dataset and building charts…";
        await InvokeAsync(StateHasChanged);
        try
        {
            await Benchmark.ReleaseDataAsync();
            _primaryData = null;
            _secondaryData = null;
            if (resetPage) _query = _query with { Page = 0 };
            var primary = await Benchmark.LoadAsync(Config(_engine), _query, _lifetime.Token);
            var secondary = Comparing ? await Benchmark.LoadAsync(Config(_secondaryEngine), _query, _lifetime.Token) : null;
            _primaryData = primary;
            _secondaryData = secondary;
            _primarySnapshot = primary.Initial;
            _secondarySnapshot = secondary?.Initial;
            _primaryLabel = EngineCaption(primary.Config);
            _secondaryLabel = secondary is null ? "" : EngineCaption(secondary.Config);
            _status = "Dashboard ready";
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            _error = error.Message;
            _status = "Could not load the dashboard";
        }
        finally
        {
            _busy = false;
            await InvokeAsync(StateHasChanged);
        }
    }

    private async Task UpdateQueryAsync(FinanceQuery next)
    {
        if (_busy) return;
        if (!IsCurrentDataset(_primaryData, _engine) ||
            (Comparing && !IsCurrentDataset(_secondaryData, _secondaryEngine)) ||
            (!Comparing && _secondaryData is not null))
        {
            _query = next;
            await LoadDashboardAsync(resetPage: false);
            return;
        }

        _busy = true;
        _error = null;
        _status = "Updating dashboard…";
        var start = Stopwatch.GetTimestamp();
        try
        {
            await InvokeAsync(StateHasChanged);
            var primary = await Benchmark.QueryAsync(_primaryData!, next, _lifetime.Token);
            var secondary = _secondaryData is null ? null : await Benchmark.QueryAsync(_secondaryData, next, _lifetime.Token);
            _primarySnapshot = primary.Snapshot;
            _secondarySnapshot = secondary?.Snapshot;
            _query = next;
            await RenderAsync();
            _status = $"Dashboard updated · {Stopwatch.GetElapsedTime(start).TotalMilliseconds:N0} ms";
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            _error = error.Message;
            _status = "Could not apply the analysis controls";
        }
        finally
        {
            _busy = false;
            await InvokeAsync(StateHasChanged);
        }
    }

    private bool IsCurrentDataset(LoadedDataset? dataset, string engine) =>
        dataset is not null && dataset.Config.Engine == engine && dataset.Config.Size == _size &&
        (engine != "compressed-json" || dataset.Config.JsonCodec == _jsonCodec) &&
        (engine != "parquet" || dataset.Config.ParquetCodec == _parquetCodec);

    private Task SetRegion(ChangeEventArgs e) => UpdateQueryAsync(_query with { Region = Optional(e), Page = 0 });
    private Task SetDivision(ChangeEventArgs e) => UpdateQueryAsync(_query with { Division = Optional(e), Page = 0 });
    private Task SetPeriod(ChangeEventArgs e) => UpdateQueryAsync(_query with { Period = Optional(e), Page = 0 });
    private Task SetCurrency(ChangeEventArgs e) => UpdateQueryAsync(_query with { Currency = Optional(e), Page = 0 });
    private Task SetGroup(ChangeEventArgs e) => UpdateQueryAsync(_query with { Group = Optional(e) ?? "region", Page = 0 });
    private Task SetThenGroup(ChangeEventArgs e) => UpdateQueryAsync(_query with { ThenGroup = Optional(e), Page = 0 });
    private Task SetSort(ChangeEventArgs e) => UpdateQueryAsync(_query with { Sort = Optional(e) ?? "id", Page = 0 });
    private Task SetSortOrder(ChangeEventArgs e) => UpdateQueryAsync(_query with { Descending = Optional(e) == "desc", Page = 0 });
    private Task PreviousPage() => UpdateQueryAsync(_query with { Page = Math.Max(0, _query.Page - 1) });
    private Task NextPage() => UpdateQueryAsync(_query with { Page = Math.Min(PageCount - 1, _query.Page + 1) });
    private Task ResetFilters() => UpdateQueryAsync(new());
    private static string? Optional(ChangeEventArgs e) => e.Value?.ToString() is { Length: > 0 } value ? value : null;

    private Task RunBenchmarkAsync()
    {
        string[] engines = _scope == "all" ? BrowserBenchmark.Engines : Comparing ? [_engine, _secondaryEngine] : [_engine];
        return RunAsync(engines.Select(Config).ToArray(), propagateErrors: false);
    }

    private async Task<BenchmarkSample[]> RunAsync(BenchmarkConfig[] configs, bool propagateErrors)
    {
        if (_busy) throw new InvalidOperationException("The dashboard is already running an operation.");

        _busy = true;
        _error = null;
        var measured = new List<BenchmarkSample>();
        try
        {
            foreach (var config in configs) BrowserBenchmark.Validate(config);

            _primaryData = null;
            _secondaryData = null;
            await Benchmark.ReleaseDataAsync();
            foreach (var config in configs)
            {
                if (config.Mode == "warm")
                {
                    _status = $"Warming {EngineCaption(config)}…";
                    await InvokeAsync(StateHasChanged);
                    await WarmUpAsync(config);
                }

                for (var repetition = 1; repetition <= config.Repetitions; repetition++)
                {
                    _status = $"{EngineCaption(config)} · {repetition} of {config.Repetitions}";
                    _sampleDisplay = null;
                    await InvokeAsync(StateHasChanged);
                    if (config.Mode == "cold") await Benchmark.ResetAsync();
                    var sample = await MeasureAsync(config, repetition);
                    measured.Add(sample);
                    _samples.Add(sample);
                }
            }
            _status = $"Benchmark complete · {measured.Count} measured samples";
            return measured.ToArray();
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            _error = error.Message;
            _status = "Benchmark interrupted";
            if (propagateErrors) throw;
            return measured.ToArray();
        }
        finally
        {
            _sampleDisplay = null;
            _busy = false;
            await Benchmark.ReleaseDataAsync();
            await InvokeAsync(StateHasChanged);
        }
    }

    private async Task WarmUpAsync(BenchmarkConfig config)
    {
        var initial = await Benchmark.LoadAsync(config, new(), _lifetime.Token);
        _sampleDisplay = initial.Initial;
        _sampleLabel = EngineCaption(config);
        await RenderAsync();
        await Benchmark.QueryAsync(initial, FilterWorkload, _lifetime.Token);
    }

    private static readonly FinanceQuery FilterWorkload = new(Region: "Europe");

    private async Task<BenchmarkSample> MeasureAsync(BenchmarkConfig config, int repetition)
    {
        var managedBefore = GC.GetTotalMemory(forceFullCollection: false);
        var start = await Benchmark.TimestampAsync();
        var loaded = await Benchmark.LoadAsync(config, new(), _lifetime.Token);
        _sampleDisplay = loaded.Initial;
        _sampleLabel = EngineCaption(config);
        var renderStart = await Benchmark.TimestampAsync();
        var painted = await RenderAsync();
        var interactive = painted.InteractiveAt ?? await Benchmark.TimestampAsync();

        var filterStart = await Benchmark.TimestampAsync();
        var filtered = await Benchmark.QueryAsync(loaded, FilterWorkload, _lifetime.Token);
        _sampleDisplay = filtered.Snapshot;
        var filterPaint = await RenderAsync();
        var filterEnd = filterPaint.InteractiveAt ?? await Benchmark.TimestampAsync();

        var managedAfter = GC.GetTotalMemory(forceFullCollection: false);
        var browser = config.MeasureMemory ? await Benchmark.BrowserMemoryAsync() : null;
        var duckDb = config.Engine == "parquet" ? await Benchmark.DuckDbMemoryAsync() : null;
        // Keep the live JSON dataset rooted through the memory sample.
        GC.KeepAlive(loaded.Rows);
        if (_primarySnapshot is null)
        {
            _primarySnapshot = loaded.Initial;
            _primaryLabel = EngineCaption(config);
        }

        return new(config.Engine, config.Size, config.Mode,
            config.Engine == "json" ? "identity" : config.JsonCodec, config.ParquetCodec,
            repetition, interactive - start, painted.FirstChartAt - start, interactive - start, filterEnd - filterStart,
            filtered.QueryMs, filtered.InteropMs,
            loaded.InitializeMs, loaded.RegistrationMs, loaded.DeserializationMs, loaded.DeserializationWallMs,
            loaded.DeserializationTailMs, loaded.QueryMs, loaded.InteropMs, interactive - renderStart,
            loaded.Network, filtered.Network, loaded.Dependencies, new(managedBefore, managedAfter, browser, duckDb));
    }

    private async Task<PaintMeasurement> RenderAsync()
    {
        _rendered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        await InvokeAsync(StateHasChanged);
        await _rendered.Task.WaitAsync(_lifetime.Token);
        _rendered = null;
        return await Benchmark.PaintAsync();
    }

    private Task ExportAsync(string format) => Benchmark.ExportAsync(_samples.ToArray(), format);
    private void ClearSamples() => _samples.Clear();

    private static string EngineCaption(BenchmarkConfig config) =>
        BrowserBenchmark.EngineLabel(config.Engine) + (config.Engine switch
        {
            "compressed-json" => $" · {BrowserBenchmark.CodecLabel(config.JsonCodec)}",
            "parquet" => $" · {BrowserBenchmark.CodecLabel(config.ParquetCodec)}",
            _ => ""
        });

    public void Dispose()
    {
        _lifetime.Cancel();
        _bridge?.Dispose();
        _lifetime.Dispose();
    }
}
