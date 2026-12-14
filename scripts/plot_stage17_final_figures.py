#!/usr/bin/env python3
"""Render Figure 68 from the complete, verified Stage 17 CSVs."""

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import FuncFormatter
import numpy as np

from stage17_results import CORPORA, ENGINES, MANIFEST, QUERIES, read_results

DOCS = Path(__file__).resolve().parents[1] / "docs"
FIGURE = "fig68_stage17_final_showdown.png"
NAMES = ("ASTRSC05 Legacy", "ASTRSC06 TPDE-JIT", "Tantivy 0.27.0", "DuckDB Struct", "DuckDB JSON")
COLORS = ("#466499", "#008674", "#C55B08", "#8150AF", "#C43D65")
MARKERS = ("o", "s", "^", "D", "P")
LABELS = ("Bluesky", "HTTP logs", "BGL")
INK, SLATE, GRID = "#182D42", "#476078", "#DDE5EC"


def axes(fig, rect, grid="x"):
    ax = fig.add_axes(rect)
    ax.spines[:].set_visible(False)
    ax.set_axisbelow(True)
    ax.grid(axis=grid, color=GRID, lw=.8)
    ax.tick_params(which="both", length=0, pad=7)
    return ax


def heading(fig, x, y, title, detail):
    fig.text(x, y, title, size=14, weight="bold")
    fig.text(x, y - .026, detail, size=10, color=SLATE)


def latency_panel(fig, latency, manifest):
    heading(fig, .055, .817, "A    Query latency with eight threads",
            "Warm cache   /   Markers show the median. Whiskers extend to p95. Lower is faster.")
    ax = axes(fig, [.083, .485, .876, .245], "y")
    ax.set_yscale("log")
    ax.yaxis.set_major_formatter(FuncFormatter(lambda x, _: f"{x:g}"))
    ax.set_ylabel("Milliseconds  ·  log scale", labelpad=10)
    ax.set_xlim(-.52, 9.52)
    ax.axvline(4.5, lw=1.4, color="#AEBFCE")
    labels = ["Point", "Rare text", "Prefix", "Rollup", "Compute"]
    ax.set_xticks(range(10), labels * 2)
    for j, corpus in enumerate(CORPORA[1:]):
        count = manifest["corpora"][corpus]["rows"]
        ax.text(.25 + .5*j, 1.065, f"{LABELS[j+1]}   /   {count:,} documents",
                transform=ax.transAxes, ha="center", weight="bold", color=SLATE)
    for i, engine in enumerate(ENGINES):
        rows = [latency[c, engine, q, "warm"] for c in CORPORA[1:] for q in QUERIES]
        median = np.array([float(row["median_ms"]) for row in rows])
        p95 = np.array([float(row["p95_ms"]) for row in rows])
        ax.errorbar(np.arange(10) + (i - 2) * .15, median,
                    yerr=[np.zeros(10), np.maximum(p95 - median, 0)],
                    fmt=MARKERS[i], color=COLORS[i], markersize=7, capsize=3, lw=1.5)
    ax.margins(y=.12)


def serving_panel(fig, qps, manifest):
    seconds = manifest["qps_duration_s"]
    heading(fig, .055, .377, "B    Mixed throughput with eight clients",
            f"Queries per second over {seconds:g} s   /   Each client rotates through Q1–Q5.")
    ax = axes(fig, [.115, .109, .335, .213])
    peak = max(float(row["qps"]) for row in qps.values())
    for i, engine in enumerate(ENGINES[:4]):
        values = [float(qps[c, engine]["qps"]) for c in CORPORA]
        bars = ax.barh(np.arange(3) + (i-1.5)*.19, values, .153, color=COLORS[i])
        ax.bar_label(bars, labels=[f"{v:,.1f}" if v < 100 else f"{v:,.0f}" for v in values],
                     padding=4, color=INK, size=8.4)
    ax.set_yticks(range(3), LABELS)
    ax.set_ylim(2.46, -.46)
    ax.set_xlim(0, peak * 1.25)
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v/1000:g}k" if v >= 1000 else f"{v:g}"))
    ax.locator_params(axis="x", nbins=5)


def build_panel(fig, footprint, total):
    heading(fig, .515, .377, "C    Storage and build throughput",
            "All corpora combined   /   Throughput uses total rows divided by total build time.")
    sizes, rates = [], []
    for engine in ENGINES:
        rows = [footprint[c, engine.removesuffix("-SQL")] for c in CORPORA]
        sizes.append(sum(float(row["total_mb"]) for row in rows))
        rates.append(total / sum(float(row["build_8t_s"]) for row in rows))
    for j, (title, values) in enumerate([("Disk, MB   ↓", sizes), ("Docs per second   ↑", rates)]):
        ax = axes(fig, [.64 + j*.173, .109, .15, .185])
        ax.set_title(title, loc="left", color=SLATE, fontsize=10, weight="bold", pad=10)
        bars = ax.barh(range(5), values, .5, color=COLORS)
        ax.bar_label(bars, labels=[f"{v:.3f}" if v < 10 else f"{v:,.0f}" for v in values],
                     padding=4, size=8.5)
        ax.set_yticks(range(5), NAMES if j == 0 else [""] * 5)
        ax.set_xticks([])
        ax.set_xlim(0, max(values)*1.52)
        ax.set_ylim(4.5, -.5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", "--docs", "--data", type=Path, default=DOCS / "stage17")
    parser.add_argument("--output", "--out", type=Path, help="PNG file or figure directory")
    args = parser.parse_args()
    manifest = json.loads((args.input / MANIFEST).read_text())
    footprint, latency, qps = read_results(args.input, manifest)
    total = sum(manifest["corpora"][c]["rows"] for c in CORPORA)
    output = args.output or args.input.parent / "figures"
    if output.suffix.lower() != ".png":
        output = output / FIGURE
    output.parent.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "text.color": INK,
                         "axes.labelcolor": SLATE, "xtick.color": SLATE, "ytick.color": SLATE})
    fig = plt.figure(figsize=(14, 10), facecolor="white")
    profile = "FIXTURE" if manifest["fixture"] else "FULL CORPORA"
    fig.text(.055, .953, f"FIGURE 68     /     STAGE 17     /     {profile}", color=COLORS[1], weight="bold")
    fig.text(.055, .906, "Search and analytics across three JSON corpora", size=22, weight="bold")
    fig.text(.96, .91, f"{total:,} documents", ha="right", size=13, color=SLATE)
    handles = [Line2D([], [], marker=m, color=c, label=n, ls="", markersize=8)
               for m, c, n in zip(MARKERS, COLORS, NAMES, strict=True)]
    fig.legend(handles=handles, loc="center left", bbox_to_anchor=(.044, .867), ncol=5,
               frameon=False, columnspacing=2.1, handletextpad=.4)
    latency_panel(fig, latency, manifest)
    serving_panel(fig, qps, manifest)
    build_panel(fig, footprint, total)
    fig.text(.055, .033, "All results passed parity checks.   /   Tantivy uses multiple segments and FastFields."
             "   /   DuckDB 2.0.1 uses the Struct layout for concurrent queries.", color=SLATE, size=9)
    fig.savefig(output, dpi=300)
    plt.close(fig)
    print(output)


if __name__ == "__main__":
    main()
