"""Plot warm HTTP conversion latency. Install matplotlib, then run python plot.py."""

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Patch
from matplotlib.lines import Line2D
from matplotlib.ticker import MaxNLocator

folder = Path(__file__).resolve().parent
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("inputs", nargs="*", type=Path)
parser.add_argument("--output", type=Path, default=folder / "response-time.png")
args = parser.parse_args()
inputs = args.inputs or [path for path in (folder / "results.json", folder / "scale.json") if path.exists()]
groups = [group for path in inputs for group in json.loads(path.read_text())["groups"]]
by_case = {(g["size"], g["format"], g["engine"]): g for g in groups}
colors = {"duckdb": "#376384", "c": "#117767", "rust": "#B5532B"}
names = {"duckdb": "DuckDB", "c": "C", "rust": "Rust"}
engines = [engine for engine in colors if any(group["engine"] == engine for group in groups)]
spacing = .74 / len(engines)
labels = {"json": "JSON array", "csv": "CSV", "base64csv": "Base64 CSV"}
sizes = sorted({g["size"] for g in groups})
rows = (len(sizes) + 2) // 3
fig, axes = plt.subplots(rows, min(3, len(sizes)), figsize=(12.6, 2.65 + 2.55 * rows), squeeze=False)
fig.subplots_adjust(left=.104, right=.969, top=1 - 1.38 / fig.get_figheight(),
                    bottom=.98 / fig.get_figheight(), wspace=.25, hspace=.60)
fig.patch.set_facecolor("white")

for index, (ax, size) in enumerate(zip(axes.flat, sizes)):
    upper = 0
    for i, (fmt, label) in enumerate(labels.items()):
        for lane, engine in enumerate(engines):
            case = by_case.get((size, fmt, engine))
            if case is None:
                continue
            y = 2 - i + ((len(engines) - 1) / 2 - lane) * spacing
            p50, p95 = case["p50Ms"], case["p95Ms"]
            upper = max(upper, p95)
            ax.barh(y, p50, height=spacing * .73, color=colors[engine], zorder=2)
            ax.plot([p50, p95], [y, y], color=colors[engine], lw=1.25, zorder=3)
            ax.scatter(p95, y, s=23, facecolor="white", edgecolor=colors[engine], zorder=4)
            ax.annotate(f"{p50:.1f} / {p95:.1f}", (p95, y), xytext=(5, 0), textcoords="offset points",
                        va="center", fontsize=8, color="#172E3B")
    ax.set_title(f"{size:,} records", loc="left", fontsize=14, fontweight="bold", pad=12)
    ax.set_yticks([2, 1, 0], labels=list(labels.values()) if index % 3 == 0 else [""] * 3)
    ax.set_ylim(-.52, 2.5)
    ax.set_xlim(0, upper * 1.46)
    ax.xaxis.set_major_locator(MaxNLocator(4, min_n_ticks=3))
    ax.tick_params(length=0, pad=7, labelcolor="#354A56", labelsize=9)
    ax.grid(axis="x", color="#DCE4E7", lw=.7, zorder=0)
    ax.set_axisbelow(True)
    for spine in ax.spines.values():
        spine.set_visible(False)
    ax.set_xlabel("Response time (ms)", color="#354A56", fontsize=9, labelpad=8)

for ax in list(axes.flat)[len(sizes):]:
    ax.set_visible(False)

fig.text(.032, 1 - .42 / fig.get_figheight(), "Time to convert and return ZSTD Parquet", fontsize=22,
         fontweight="bold", color="#152E3B")
fig.text(.032, 1 - .73 / fig.get_figheight(), "Warm loopback HTTP  ·  Upload through final response byte  ·  Lower is faster",
         fontsize=11, color="#435963")
legend = [Patch(color=colors[engine], label=names[engine]) for engine in engines]
legend.append(Line2D([], [], color="#425B68", marker="o", markerfacecolor="white",
                     label="95th percentile", lw=1))
fig.legend(handles=legend, loc="lower left", bbox_to_anchor=(.025, .24 / fig.get_figheight()), ncol=len(legend),
           frameon=False, fontsize=10)
fig.text(.032, .16 / fig.get_figheight(), "Labels show median / 95th percentile in milliseconds. Each panel uses its own scale.",
         fontsize=9, color="#435963")
fig.savefig(args.output, dpi=160, facecolor="white")
