"""Turns run.sh's JSON lines into Markdown tables, one per input.

usage: python summarize.py <results.jsonl>
"""
import json
import sys

LABELS = {
    "rust-csv": "Ours: Rust engine", "c-csv": "Ours: C engine", "duckdb-csv": "Ours: DuckDB route",
    "rust-json": "Ours: Rust engine", "c-json": "Ours: C engine",
    "choetl-csv-typed": "ChoETL, typed class", "choetl-csv": "ChoETL, defaults",
    "choetl-csv-scan": "ChoETL, type detection", "choetl-json": "ChoETL, defaults",
}
BASELINES = ("choetl-csv-typed", "choetl-json")

results = [json.loads(line) for line in open(sys.argv[1]) if line.strip()]
for name in dict.fromkeys(r["input"] for r in results):
    rows = [r for r in results if r["input"] == name]
    base = next((r for r in rows if r["engine"] in BASELINES and "failed" not in r), None)
    size = next((r["inputBytes"] for r in rows if "inputBytes" in r), 0)
    print(f"\n### {name} ({size / 1e6:.0f} MB)\n")
    print("| Converter | Threads | Best | Median | CPU time | Peak memory | Output | Faster than ChoETL |")
    print("|---|---:|---:|---:|---:|---:|---:|---:|")
    for r in rows:
        label = LABELS.get(r["engine"], r["engine"])
        threads = "1" if r["threads"] == 1 else ("all" if r["engine"].split("-")[0] in ("rust", "c", "duckdb") else "-")
        if "failed" in r:
            reason = "out of memory" if "OutOfMemory" in r["failed"] else "failed"
            print(f"| {label} | {threads} | {reason} | | | | | |")
            continue
        cpu = min(s["CpuSeconds"] for s in r["samples"])
        if r is base or not base:
            ratio = "baseline" if r is base else ""
        else:
            speedup = base["best"] / r["best"]
            ratio = f"{speedup:.0f}x" if speedup >= 10 else f"{speedup:.1f}x"
        print(f"| {label} | {threads} | {r['best']:.2f} s | {r['median']:.2f} s | {cpu:.2f} s | {r['peakRssMb']:,} MB "
              f"| {r['outputBytes'] / 1e6:.1f} MB | {ratio} |")
