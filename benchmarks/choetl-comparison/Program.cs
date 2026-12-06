using System.Diagnostics;
using System.Text.Json;
using ChoEtlComparison;

// usage: ChoEtlComparison <engine> <input> <output> [--runs N] [--warmup <small input>] [--threads N]
// Converts <input> to ZSTD Parquet at <output> N times in this process and prints one JSON line with the timings.
// Run every engine and input in a fresh process, so that peak memory belongs to one engine and one input.
if (args.Length < 3)
{
    Console.Error.WriteLine($"usage: ChoEtlComparison <{string.Join('|', Engines.Names)}> <input> <output> [--runs N] [--warmup <file>] [--threads N]");
    return 2;
}

string name = args[0], input = args[1], output = args[2];
int runs = 3, threads = 0;
string? warmup = null;
for (int i = 3; i + 1 < args.Length; i += 2)
{
    switch (args[i])
    {
        case "--runs": runs = int.Parse(args[i + 1]); break;
        case "--warmup": warmup = args[i + 1]; break;
        case "--threads": threads = int.Parse(args[i + 1]); break;
        default: throw new ArgumentException($"unknown option {args[i]}");
    }
}

IEngine engine = Engines.Create(name, threads);

// The first conversion pays for JIT compilation, ChoETL's reflection caches and the native worker pools.
if (warmup is not null)
{
    string scratch = output + ".warmup.parquet";
    engine.Convert(warmup, scratch);
    File.Delete(scratch);
}

var samples = new List<Sample>();
string summary = "";
using var process = Process.GetCurrentProcess();
for (int run = 0; run < runs; run++)
{
    File.Delete(output);
    GC.Collect();
    GC.WaitForPendingFinalizers();
    GC.Collect();
    process.Refresh();
    TimeSpan cpu = process.TotalProcessorTime;
    long allocated = GC.GetTotalAllocatedBytes(precise: true);
    var clock = Stopwatch.StartNew();

    summary = engine.Convert(input, output);

    clock.Stop();
    process.Refresh();
    samples.Add(new Sample(
        Math.Round(clock.Elapsed.TotalSeconds, 3),
        Math.Round((process.TotalProcessorTime - cpu).TotalSeconds, 3),
        GC.GetTotalAllocatedBytes(precise: true) - allocated));
}

var seconds = samples.Select(s => s.Seconds).Order().ToArray();
Console.WriteLine(JsonSerializer.Serialize(new
{
    engine = name,
    input = Path.GetFileName(input),
    inputBytes = (new FileInfo(input).ResolveLinkTarget(returnFinalTarget: true) as FileInfo ?? new FileInfo(input)).Length,
    outputBytes = new FileInfo(output).Length,
    threads,
    processors = Environment.ProcessorCount,
    best = seconds[0],
    median = seconds[seconds.Length / 2],
    peakRssMb = PeakRssMb(),
    samples,
    summary,
}));
return 0;

// The process's peak resident set: VmHWM on Linux, the peak working set elsewhere.
static long PeakRssMb()
{
    if (File.Exists("/proc/self/status"))
    {
        foreach (string line in File.ReadLines("/proc/self/status"))
        {
            if (line.StartsWith("VmHWM:", StringComparison.Ordinal))
            {
                // "VmHWM:\t  838000 kB", or with no spaces once the value reaches eight digits.
                return long.Parse(line.Split([' ', '\t'], StringSplitOptions.RemoveEmptyEntries)[1]) / 1024;
            }
        }
    }

    using var self = Process.GetCurrentProcess();
    return self.PeakWorkingSet64 >> 20;
}

internal sealed record Sample(double Seconds, double CpuSeconds, long AllocatedBytes);
