#!/usr/bin/env python3
"""Render the Stage 9 figures from the host benchmark CSVs."""

import argparse
import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt

FILTERS = {
    "BlockedBloom": "#687585",
    "SuRF-Hash": "#8660a8",
    "SuRF-Real": "#3465a4",
    "Proteus": "#137c80",
    "SNARF": "#c46816",
    "Memento": "#ab435a",
    "Aeris": "#237c48",
    "ZoneMap-Only": "#283442",
}
ENGINES = {
    "PerRun-BlockedBloom": "#687585",
    "Monkey-BlockedBloom": "#8660a8",
    "PerRun-SuRF-Real": "#3465a4",
    "PerRun-SNARF": "#c46816",
    "Global-GRF (Shape Encoding)": "#237c48",
}
SKEWS = ("Uniform", "Zipf(0.99)", "Zipf(1.2)", "Zipf(1.5)")
RANGES = ("Point", "ShortRange", "MedRange")


def load(root, filename):
    path = root / filename
    if not path.is_file():
        raise SystemExit(f"Missing {path}. Run the Stage 9 host benchmark first.")
    with path.open(newline="") as source:
        rows = list(csv.DictReader(source))
    if not rows:
        raise SystemExit(f"No measurements in {path}.")
    for row in rows:
        for metric in ("false_negatives", "mvcc_false_negatives"):
            if int(row.get(metric, "0")) != 0:
                raise SystemExit(f"False negatives recorded in {path}.")
        if row.get("exact_parity", "true") != "true":
            raise SystemExit(f"Exact parity failed in {path}.")
    return rows


def select(rows, **criteria):
    return [row for row in rows if all(row[field] == val for field, val in criteria.items())]


def style(ax, title, ylabel, xlabel=None):
    ax.set(title=title, ylabel=ylabel, xlabel=xlabel)
    ax.spines[["top", "right"]].set_visible(False)
    ax.set_axisbelow(True)
    ax.grid(axis="y", linewidth=0.6, alpha=0.29)


def legend(axis, palette, columns):
    handles = [
        plt.Line2D([], [], color=color, marker="o", markersize=4, label=label)
        for label, color in palette.items()
    ]
    axis.set_axis_off()
    axis.legend(handles=handles, ncols=columns, loc="center", frameon=False, fontsize=9)


def save(fig, output):
    fig.savefig(output, dpi=300, facecolor="white")
    plt.close(fig)


def plot_filter_tradeoffs(pareto, temporal, output):
    fig = plt.figure(figsize=(13, 10), layout="constrained")
    fig.suptitle("Stage 9 · Filter trade-offs and adaptation under temporal skew", fontsize=16)
    grid = fig.add_gridspec(4, 2, height_ratios=(1, 1, 0.15, 0.82))
    panels = [
        ("uniform_u64", "ShortRange", "Uniform integers · R = 16"),
        ("correlated_u64", "ShortRange", "Clustered integers · R = 16"),
        ("bluesky_time_us", "MedRange", "Bluesky timestamps · R = 256"),
        ("bluesky_did", "Point", "Bluesky DIDs · point lookups"),
    ]
    for i, (dataset, workload, title) in enumerate(panels):
        ax = fig.add_subplot(grid[i // 2, i % 2])
        for name, color in FILTERS.items():
            band = select(pareto, dataset=dataset, workload=workload, filter=name)
            band.sort(key=lambda row: float(row["actual_bpk"]))
            if band:
                ax.plot(
                    [float(row["actual_bpk"]) for row in band],
                    [float(row["fpr_pct"]) for row in band],
                    marker="o", markersize=4, color=color,
                )
        ax.set_yscale("symlog", linthresh=0.01)
        ax.set_ylim(0, 125)
        style(ax, title, "False positive rate (%)", "Actual bits per distinct key")
    legend(
        fig.add_subplot(grid[2, :]),
        {key: val for key, val in FILTERS.items() if key != "ZoneMap-Only"},
        7,
    )

    for i, (dataset, title) in enumerate([
        ("uniform_u64", "Uniform integers"), ("bluesky_time_us", "Bluesky timestamps"),
    ]):
        ax = fig.add_subplot(grid[3, i])
        for name, color in FILTERS.items():
            band = select(temporal, dataset=dataset, workload="ShortRange", target_bpk="12", filter=name)
            by_skew = {row["skew"]: float(row["effective_fpr_pct"]) for row in band}
            if by_skew:
                ax.plot(SKEWS, [by_skew[skew] for skew in SKEWS], marker="o", markersize=4, color=color)
        ax.set_yscale("symlog", linthresh=0.01)
        ax.set_ylim(0, 125)
        style(ax, f"{title} · R = 16 at 12 target bits/key", "Effective false positive rate (%)")
    save(fig, output)


def plot_lsm_and_leaves(multirun, leaves, output):
    fig = plt.figure(figsize=(13, 9), layout="constrained")
    fig.suptitle("Stage 9 · Global probes and AMAX leaf pruning", fontsize=16)
    grid = fig.add_gridspec(4, 2, height_ratios=(1, 0.15, 1.1, 0.15))
    for i, (metric, ylabel) in enumerate([
        ("filter_probes_per_query", "Filter probes per query"),
        ("fp_runs_per_query", "False-positive runs per query"),
    ]):
        ax = fig.add_subplot(grid[0, i])
        for name, color in ENGINES.items():
            band = select(multirun, engine=name, target_bpk="16")
            values = {row["workload"]: float(row[metric]) for row in band}
            ax.plot(RANGES, [values[label] for label in RANGES], marker="o", markersize=4, color=color)
        ax.set_ylim(bottom=0)
        style(ax, "12-run LSM · 16 target bits/key", ylabel)
    legend(fig.add_subplot(grid[1, :]), ENGINES, 5)

    datasets = [
        ("Bluesky-1M", "time_us_R500", "Zipf(1.2)", "Time · R = 500"),
        ("Bluesky-1M", "time_us_R5000", "Zipf(1.2)", "Time · R = 5,000"),
        ("Bluesky-1M", "did_Point", "Mixed", "Bluesky DID"),
        ("BGL-4.75M", "node_Point", "Mixed", "BGL node"),
    ]
    for i, (metric, ylabel) in enumerate([
        ("leaves_pruned_pct", "Leaves pruned (%)"),
        ("median_ms", "Median latency (ms)"),
    ]):
        ax = fig.add_subplot(grid[2, i])
        for group, (corpus, workload, skew, _) in enumerate(datasets):
            band = select(leaves, corpus=corpus, workload=workload, skew=skew)
            width = 0.8 / len(band)
            for j, row in enumerate(band):
                pos = group + (j - (len(band) - 1) / 2) * width
                ax.bar(pos, float(row[metric]), width=width, color=FILTERS[row["filter"]])
        ax.set_xticks(range(len(datasets)), [label for _, _, _, label in datasets])
        if metric == "leaves_pruned_pct":
            ax.set_ylim(0, 105)
        else:
            ax.set_yscale("log")
        style(ax, "ASTRSC05-15K · exact row parity", ylabel)
    legend(
        fig.add_subplot(grid[3, :]),
        {key: val for key, val in FILTERS.items()},
        8,
    )
    save(fig, output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--docs", type=Path, default=Path("docs"), help="directory containing Stage 9 CSVs")
    parser.add_argument("--output", type=Path, default=Path("docs/figures"), help="directory for the two PNGs")
    args = parser.parse_args()
    pareto = load(args.docs, "stage9-filter-pareto.csv")
    temporal = load(args.docs, "stage9-aeris-temporal-skew.csv")
    multirun = load(args.docs, "stage9-grf-lsm-multirun.csv")
    leaves = load(args.docs, "stage9-astrsc05-leaf-pruning.csv")
    args.output.mkdir(parents=True, exist_ok=True)
    fig56 = args.output / "fig56_stage9_filter_pareto.png"
    fig57 = args.output / "fig57_stage9_grf_leaf_pruning.png"
    plot_filter_tradeoffs(pareto, temporal, fig56)
    plot_lsm_and_leaves(multirun, leaves, fig57)
    print(fig56)
    print(fig57)


if __name__ == "__main__":
    main()
