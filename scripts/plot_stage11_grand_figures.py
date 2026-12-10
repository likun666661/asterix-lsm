#!/usr/bin/env python3
"""Render the complete six-engine Stage 11 snapshot as 300 DPI figures."""

import argparse
import csv
import math
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import LogNorm
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
from matplotlib.ticker import FuncFormatter, MaxNLocator
import numpy as np


ROOT = Path(__file__).resolve().parents[1]
CORPORA = ("bluesky", "http_logs", "bgl")
CORPUS_LABELS = ("Bluesky", "HTTP logs", "BGL")
CASES = ("Bluesky-4R1W", "Bluesky-8R1W", "HttpLogs-4R1W", "BGL-4R1W")
CASE_LABELS = ("Bluesky · 4 readers", "Bluesky · 8 readers", "HTTP logs · 4 readers", "BGL · 4 readers")
ENGINES = (
    "ASTRSC05-Unified-SQL", "ASTRSC05-Unified-Native", "Tantivy-0.27.0-Tokenized-MultiSeg",
    "Tantivy-0.27.0-Tokenized-1Seg", "DuckDB-2.0.1-Struct", "DuckDB-2.0.1-JSON",
)
NAMES = ("ASTRSC05 SQL", "ASTRSC05 Native", "Tantivy MultiSeg", "Tantivy 1Seg", "DuckDB Struct", "DuckDB JSON")
LIVE_IDS = (0, 1, 2, 4, 5)
LIVE_ENGINES = ("ASTRSC05-Unified-MOW-SQL", "ASTRSC05-Unified-MOW-Native", ENGINES[2], ENGINES[4], ENGINES[5])
COLORS = ("#0072B2", "#48A3D2", "#B25E00", "#E69F00", "#00835E", "#A14678")
MARKERS = ("o", "s", "^", "v", "D", "P")
QUERY_IDS = tuple(f"{prefix}{number}" for prefix in "BHL" for number in range(1, 6))
QUERY_LABELS = (
    "Point hit + miss", "Orthogonal 500 µs range", "Rare text", "Text AND + collection groups", "Collection top 10",
    "Point hit + miss", "Rare text", "Medium text + size sum", "Text + time + status groups", "Status groups + size sum",
    "Point hit + miss", "Rare text", "Text + FATAL + component groups", "Text + time window", "Level groups",
)


def load(docs, suffix, keys, expected, numbers):
    path = docs / f"stage11-grand-{suffix}.csv"
    with path.open(newline="", encoding="utf-8") as stream:
        rows = {}
        for row in csv.DictReader(stream):
            key = tuple(row[field] for field in keys)
            if key in rows or (suffix != "footprint" and row.get("exact_parity", "").lower() != "true"):
                raise ValueError(f"{path}: duplicate or non-parity row {key}")
            for field in numbers:
                row[field] = float(row[field])
                if not math.isfinite(row[field]) or row[field] < 0:
                    raise ValueError(f"{path}: invalid {field} for {key}")
            rows[key] = row
    if set(rows) != expected:
        raise ValueError(f"{path}: run both Stage 11 drivers first (missing {len(expected - rows.keys())}, unexpected {len(rows.keys() - expected)} rows)")
    return rows


def axis_style(ax, xlabel, title):
    ax.set_title(title, loc="left", fontsize=12, fontweight="bold", pad=10)
    ax.set_xlabel(xlabel, labelpad=7)
    ax.grid(axis="x", color="#E3E8F0", linewidth=.8)
    ax.set_axisbelow(True)
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.spines["bottom"].set_color("#A5B1C2")
    ax.tick_params(axis="y", length=0, pad=7)


def units(number, _):
    if abs(number) >= 1_000_000:
        return f"{number / 1_000_000:g}M"
    if abs(number) >= 1_000:
        return f"{number / 1_000:g}k"
    return f"{number:g}"


def bars(ax, rows, metric, xlabel, title):
    axis_style(ax, xlabel, title)
    for lane, (engine, color) in enumerate(zip(ENGINES, COLORS, strict=True)):
        offsets = np.arange(len(CORPORA)) + (lane - 2.5) * .126
        values = [rows[corpus, engine][metric] for corpus in CORPORA]
        ax.barh(offsets, values, height=.108, color=color)
    ax.set_yticks(range(3), CORPUS_LABELS)
    ax.set_ylim(2.55, -.55)
    ax.xaxis.set_major_locator(MaxNLocator(nbins=5))
    ax.xaxis.set_major_formatter(FuncFormatter(units))
    ax.margins(x=.06)


def heading(fig, title, subtitle):
    fig.text(.055, .958, title, fontsize=23, fontweight="bold", color="#17243A", va="top")
    fig.text(.055, .913, subtitle, fontsize=11, color="#4F6178", va="top")


def figure60(footprint, latency, output):
    fig = plt.figure(figsize=(16, 9.4), facecolor="white")
    heading(fig, "Stage 11  /  Unified build and query latency",
            "Six engines · identical settled keys, documents and query answers · 8-thread build and execution")
    fig.legend([Patch(facecolor=color) for color in COLORS], NAMES, loc="upper left",
               bbox_to_anchor=(.052, .883), ncols=6, frameon=False, columnspacing=1.65, handlelength=1.15)
    grid = fig.add_gridspec(2, 2, left=.11, right=.92, bottom=.10, top=.80, wspace=.69, hspace=.49,
                            width_ratios=(1, 1.47))
    bars(fig.add_subplot(grid[0, 0]), footprint, "total_mb", "On-disk size · MB (lower is better)", "A  /  Unified footprint")
    bars(fig.add_subplot(grid[1, 0]), footprint, "build_8t_docs_per_s", "Documents / second (higher is better)", "B  /  Build throughput")

    heat = fig.add_subplot(grid[:, 1])
    values = np.array([[latency[CORPORA[index // 5], query, "warm", engine]["median_ms"] for engine in ENGINES]
                       for index, query in enumerate(QUERY_IDS)])
    positive = values[values > 0]
    floor = min(positive) / 2 if positive.size else 1e-6
    norm = LogNorm(vmin=floor, vmax=max(values.max(), floor * 2))
    image = heat.imshow(np.maximum(values, floor), cmap="cividis", norm=norm, aspect="auto")
    heat.set_title("C  /  Warm 8-thread latency · milliseconds", loc="left", pad=12, fontsize=12, fontweight="bold")
    heat.set_xticks(range(6), ("ASTRSC05\nSQL", "ASTRSC05\nNative", "Tantivy\nMultiSeg", "Tantivy\n1Seg", "DuckDB\nStruct", "DuckDB\nJSON"))
    heat.set_yticks(range(15), [f"{query}   {label}" for query, label in zip(QUERY_IDS, QUERY_LABELS, strict=True)], fontsize=9)
    heat.tick_params(axis="both", length=0, pad=7)
    for boundary in (4.5, 9.5):
        heat.axhline(boundary, linewidth=2, color="white")
    for row, column in np.ndindex(values.shape):
        value = values[row, column]
        rgb = image.cmap(norm(max(value, floor)))[:3]
        brightness = sum(channel * weight for channel, weight in zip(rgb, (.2126, .7152, .0722), strict=True))
        txt = f"{value:.0f}" if value >= 100 else f"{value:.3g}"
        heat.text(column, row, txt, ha="center", va="center", fontsize=9,
                  color="#101C2F" if brightness > .57 else "white")
    bar = fig.colorbar(image, ax=heat, pad=.03, fraction=.045)
    bar.set_label("Median milliseconds · log scale", labelpad=11)
    heat.spines[:].set_visible(False)
    fig.text(.055, .025, "Warm: second execution on the same reader. Point hit/miss latency is averaged per statement.", fontsize=9, color="#4F6178")
    fig.savefig(output, dpi=300)
    plt.close(fig)


def figure61(qps, live, output):
    fig = plt.figure(figsize=(14, 13.3), facecolor="white")
    heading(fig, "Stage 11  /  Mixed serving and live HTAP",
            "Eight-client mixed serving above · four generation-verified reader/writer cases below")
    handles = [Line2D([0], [0], marker=marker, markersize=8, linestyle="", color=color)
               for marker, color in zip(MARKERS, COLORS, strict=True)]
    fig.legend(handles, NAMES, loc="upper left", bbox_to_anchor=(.053, .891), ncols=6,
               frameon=False, columnspacing=1.5, handletextpad=.35)
    grid = fig.add_gridspec(3, 2, left=.10, right=.96, bottom=.083, top=.825,
                            width_ratios=(1, 1), height_ratios=(1.23, 1, 1), hspace=.68, wspace=.28)
    bars(fig.add_subplot(grid[0, :]), qps, "qps", "Logical requests / second (higher is better)",
         "A  /  Eight concurrent clients · mixed QPS")

    for index, (case, label) in enumerate(zip(CASES, CASE_LABELS, strict=True)):
        ax = fig.add_subplot(grid[1 + index // 2, index % 2])
        axis_style(ax, "Committed operations / second", f"{'BCDE'[index]}  /  {label} + 1 writer")
        offer = float(live[case, LIVE_ENGINES[0]]["offered_ops_per_s"])
        ax.axvline(offer, color="#8694A8", linestyle="--", linewidth=1.1, zorder=1)
        for lane, engine in zip(LIVE_IDS, LIVE_ENGINES, strict=True):
            point = live[case, engine]
            size = {0: 138, 1: 98, 2: 72, 4: 56, 5: 41}[lane]
            ax.scatter(point["write_ops_per_s"], point["read_qps"], c=COLORS[lane], marker=MARKERS[lane],
                       s=size, alpha=.87, edgecolor="white", linewidth=.7, zorder=3 + lane)
        max_write = max(offer, *(live[case, engine]["write_ops_per_s"] for engine in LIVE_ENGINES))
        ax.set_xlim(-.045 * offer, max_write * 1.08)
        ax.set_yscale("log")
        ax.margins(y=.12)
        ax.set_ylabel("Read requests / second · log scale", labelpad=6)
        ax.xaxis.set_major_locator(MaxNLocator(nbins=5, prune="lower"))
        ax.xaxis.set_major_formatter(FuncFormatter(units))
        ax.yaxis.set_major_formatter(FuncFormatter(units))
    fig.text(.055, .027, "Dashed line: offered write rate. Counts include only in-window completions; the writer drains and verifies all remaining batches.", fontsize=9, color="#4F6178")
    fig.savefig(output, dpi=300)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--docs", type=Path, default=ROOT / "docs")
    parser.add_argument("--output", type=Path, help="default: figures/ under --docs")
    args = parser.parse_args()
    expected = {(corpus, engine) for corpus in CORPORA for engine in ENGINES}
    footprint = load(args.docs, "footprint", ("corpus", "engine"), expected, ("total_mb", "build_8t_docs_per_s"))
    latency = load(args.docs, "8t-latency", ("corpus", "query", "mode", "engine"),
                   {(CORPORA[index // 5], query, mode, engine) for index, query in enumerate(QUERY_IDS)
                    for mode in ("cold", "warm") for engine in ENGINES}, ("median_ms",))
    qps = load(args.docs, "8c-qps", ("corpus", "engine"), expected, ("qps",))
    live = load(args.docs, "live-htap", ("case", "engine"),
                {(case, engine) for case in CASES for engine in LIVE_ENGINES}, ("offered_ops_per_s", "read_qps", "write_ops_per_s"))
    output = args.output or args.docs / "figures"
    output.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "text.color": "#17243A",
                         "axes.labelcolor": "#293A50", "xtick.color": "#293A50", "ytick.color": "#293A50"})
    figure60(footprint, latency, output / "fig60_stage11_grand_6engine_8t_and_footprint.png")
    figure61(qps, live, output / "fig61_stage11_grand_8c_qps_and_live_htap.png")


if __name__ == "__main__":
    main()
