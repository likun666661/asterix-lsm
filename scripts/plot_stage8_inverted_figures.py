#!/usr/bin/env python3
"""Render Stage 8 publication figures from a completed host benchmark."""

import argparse
import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

CORPORA = ("bluesky", "http_logs", "bgl")
FOOTPRINT = (
    "ASTRSC05-15K",
    "ASTRSC05-15K+Inv",
    "Tantivy-0.27.0-Tokenized-MultiSeg",
    "Tantivy-0.27.0-Tokenized-1Seg",
)
SERVING = (
    "ASTRSC05-ColScan-SQL",
    "ASTRSC05-Inv-SQL",
    "ASTRSC05-Inv-Native",
    "Tantivy-MultiSeg",
    "Tantivy-1Seg",
)
LIVE = (
    "ASTRSC05-MOW-ColScan-SQL",
    "ASTRSC05-MOW-Inv-SQL",
    "ASTRSC05-MOW-Inv-Native",
    "Tantivy-Tokenized-MultiSeg",
)
COLORS = ("#61758A", "#146B77", "#269665", "#B35C32", "#7A579A")


def load(root, filename):
    path = root / filename
    with path.open(newline="") as source:
        rows = list(csv.DictReader(source))
    if not rows:
        raise SystemExit(f"No measurements in {path}. Run the Stage 8 benchmark first.")
    if any(row.get("exact_parity", "true") != "true" for row in rows):
        raise SystemExit(f"Exact parity failed in {path}.")
    return rows


def bars(axis, names, series, ylabel, colors=COLORS, logarithmic=False, fmt=None):
    width = 0.82 / len(series)
    max_val = 0.0
    for index, (label, values) in enumerate(series):
        offset = (index - (len(series) - 1) / 2) * width
        xs = [i + offset for i in range(len(names))]
        rects = axis.bar(
            xs,
            values,
            width=width,
            label=label,
            color=colors[index],
            edgecolor="white",
            linewidth=0.6,
        )
        if fmt is not None:
            for rect, val in zip(rects, values):
                max_val = max(max_val, val)
                y = val * 1.15 if logarithmic else val
                axis.annotate(
                    fmt(val),
                    xy=(rect.get_x() + rect.get_width() / 2, y),
                    xytext=(0, 2 if not logarithmic else 1),
                    textcoords="offset points",
                    ha="center",
                    va="bottom",
                    fontsize=7.6,
                    fontweight="bold" if index in (1, 2) else "normal",
                    color="#1E293B",
                )
    axis.set_xticks(range(len(names)), names)
    axis.set_ylabel(ylabel)
    if logarithmic:
        axis.set_yscale("log")
        if fmt is not None and max_val > 0:
            ymin, ymax = axis.get_ylim()
            axis.set_ylim(ymin, max(ymax, max_val * 2.6))
    elif fmt is not None and max_val > 0:
        axis.set_ylim(0, max_val * 1.16)
    axis.set_axisbelow(True)
    axis.grid(axis="y", alpha=0.23)
    axis.spines[["top", "right"]].set_visible(False)


def save(fig, path):
    fig.savefig(path, dpi=300, facecolor="white")
    plt.close(fig)


def footprint_and_latency(footprint, latency, output):
    fig = plt.figure(figsize=(13.5, 8.5), layout="constrained")
    fig.suptitle("Stage 8 · Full-text footprint, build, and query latency", fontsize=16)
    grid = fig.add_gridspec(3, 6, height_ratios=(1, 0.09, 1.30))
    footprint_by_key = {
        (row["corpus"], row["engine"]): row for row in footprint
    }
    labels = ("AMAX", "AMAX + inverted", "Tantivy MultiSeg", "Tantivy 1Seg")
    for index, (metric, title, unit, fmt) in enumerate(
        [
            ("total_mb", "Index footprint (Lower = Better)", "MB", lambda v: f"{v:.0f}"),
            (
                "build_8t_docs_per_s",
                "Build throughput with 8 workers (Higher = Better)",
                "Documents / second",
                lambda v: f"{v/1e6:.2f}M" if v >= 1e6 else f"{v/1e3:.0f}k",
            ),
        ]
    ):
        axis = fig.add_subplot(grid[0, index * 3 : index * 3 + 3])
        series = [
            (
                label,
                [float(footprint_by_key[corpus, engine][metric]) for corpus in CORPORA],
            )
            for label, engine in zip(labels, FOOTPRINT)
        ]
        bars(axis, CORPORA, series, unit, colors=[COLORS[i] for i in (0, 1, 3, 4)], fmt=fmt)
        axis.set_title(title, loc="left")
        if index == 0:
            legend_axis = fig.add_subplot(grid[1, :])
            legend_axis.set_axis_off()
            legend_axis.legend(*axis.get_legend_handles_labels(), loc="center", frameon=False, ncols=4)
    serving_labels = ("Column SQL", "Inverted SQL", "Inverted native", "Tantivy MultiSeg", "Tantivy 1Seg")
    for index, corpus in enumerate(CORPORA):
        axis = fig.add_subplot(grid[2, index * 2 : index * 2 + 2])
        selected = {
            (row["query"], row["engine"]): float(row["median_ms"])
            for row in latency
            if row["corpus"] == corpus and row["threads"] == "8" and row["mode"] == "warm"
        }
        queries = sorted({query for query, _ in selected})
        series = [
            (label, [selected[query, engine] for query in queries])
            for label, engine in zip(serving_labels, SERVING)
        ]
        bars(axis, [query.split("-")[1] for query in queries], series, "Median latency (ms)", logarithmic=True)
        axis.set_title(f"{corpus} · warm, 8 threads", loc="left")
        if index == 0:
            fig.legend(*axis.get_legend_handles_labels(), loc="outside lower center", frameon=False, ncols=5)
    save(fig, output / "fig54_stage8_inverted_footprint_and_latency.png")


def live_htap(rows, output):
    fig, axes = plt.subplots(2, 2, figsize=(11.5, 7.0), layout="constrained")
    fig.suptitle("Stage 8 · Live full-text and analytical queries (4R + 1W, 10 s)", fontsize=15)
    by_key = {(row["corpus"], row["engine"]): row for row in rows}
    corpora = ("bluesky", "bgl")
    labels = ("MOW column SQL", "MOW inverted SQL", "MOW inverted native", "Tantivy MultiSeg")
    metrics = [
        ("read_qps", "Live read throughput (Higher = Better)", "Queries / second", False, lambda v: f"{v:,.0f}" if v >= 100 else f"{v:.1f}"),
        ("write_ops_per_s", "Durable write throughput (Higher = Better)", "Mutations / second", False, lambda v: f"{v/1e3:.1f}k"),
        ("read_p95_ms", "Live read P95 latency (log, Lower = Better)", "P95 latency (ms)", True, lambda v: f"{v:.1f}" if v >= 10 else f"{v:.2f}"),
        ("commit_p50_ms", "Durable commit P50 latency (Lower = Better)", "Median latency (ms)", False, lambda v: f"{v:.1f}"),
    ]
    for index, (axis, (metric, title, unit, is_log, fmt)) in enumerate(zip(axes.flat, metrics)):
        series = [
            (label, [float(by_key[corpus, engine][metric]) for corpus in corpora])
            for label, engine in zip(labels, LIVE)
        ]
        bars(axis, corpora, series, unit, logarithmic=is_log, fmt=fmt)
        axis.set_title(title, loc="left")
        if index == 0:
            fig.legend(*axis.get_legend_handles_labels(), loc="outside lower center", frameon=False, ncols=4)
    save(fig, output / "fig55_stage8_inverted_live_htap.png")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--docs", type=Path, default=Path("docs"))
    parser.add_argument("--output", type=Path, default=Path("docs/figures"))
    args = parser.parse_args()
    footprint = load(args.docs, "stage8-inverted-footprint.csv")
    latency = load(args.docs, "stage8-inverted-sql-latency.csv")
    live = load(args.docs, "stage8-inverted-live-htap.csv")
    args.output.mkdir(parents=True, exist_ok=True)
    footprint_and_latency(footprint, latency, args.output)
    live_htap(live, args.output)


if __name__ == "__main__":
    main()
