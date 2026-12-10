#!/usr/bin/env python3
"""Plot the Stage 10 host SQL, cloud, and live HTAP results at 300 DPI."""

import argparse
import csv
import math
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import TwoSlopeNorm

QUERIES = (
    "BSKY-LF1", "BSKY-LF2", "BSKY-LF3", "BSKY-LF4",
    "HTTP-LF1", "HTTP-LF2", "BGL-LF1", "BGL-LF2",
)
REMOTE = ("BSKY-LF1", "BSKY-LF4", "BGL-LF1")
MODES = (("1", "cold"), ("1", "warm"), ("8", "cold"), ("8", "warm"))
CONFIGS = ("ZoneMap-Only (SQL)", "Persistent .flt (SQL)")
ENGINES = ("ASTRSC05-MOW-ZoneMap-SQL", "ASTRSC05-MOW-LeafFilter-SQL")
COLORS = ("#516477", "#087d74")


def load(root, filename):
    path = root / filename
    if not path.is_file():
        raise SystemExit(f"Missing {path}. Run the Stage 10 host benchmark first.")
    with path.open(newline="") as source:
        rows = list(csv.DictReader(source))
    if not rows:
        raise SystemExit(f"No measurements in {path}.")
    if any(row["exact_parity"].lower() != "true" for row in rows):
        raise SystemExit(f"Exact parity failed in {path}.")
    return rows


def index(rows, keys):
    table = {tuple(row[key] for key in keys): row for row in rows}
    if len(table) != len(rows):
        raise SystemExit(f"Duplicate measurements for {', '.join(keys)}.")
    return table


def bars(ax, labels, series, title, units, *, log=False, fmt=None):
    ax.set(title=title, ylabel=units, xticks=range(len(labels)), xticklabels=labels)
    width = 0.34
    max_val = 0.0
    for side, values, color, label in zip((-1, 1), series, COLORS, ("ZoneMap", "Persistent .flt")):
        rects = ax.bar([i + side * width / 2 for i in range(len(labels))], values,
                       width=width, color=color, label=label, zorder=2)
        if fmt is not None:
            for rect, val in zip(rects, values):
                max_val = max(max_val, val)
                y = val * 1.12 if log else val
                ax.annotate(
                    fmt(val),
                    xy=(rect.get_x() + rect.get_width() / 2, y),
                    xytext=(0, 2 if not log else 1),
                    textcoords="offset points",
                    ha="center",
                    va="bottom",
                    fontsize=8.0,
                    fontweight="bold" if side == 1 else "normal",
                    color="#0f292e" if side == 1 else "#334155",
                )
    if log:
        ax.set_yscale("log")
        if fmt is not None and max_val > 0:
            ymin, ymax = ax.get_ylim()
            ax.set_ylim(ymin, max(ymax, max_val * 2.2))
    elif fmt is not None and max_val > 0:
        ax.set_ylim(0, max_val * 1.16)
    ax.spines[["top", "right"]].set_visible(False)
    ax.tick_params(axis="x", labelsize=8)
    ax.grid(axis="y", color="#dbe1e7", linewidth=0.6, zorder=0)


def plot_sql(sql, output):
    fig, (heat, leaves) = plt.subplots(
        2, 1, figsize=(11.2, 6.8), layout="constrained",
        gridspec_kw={"height_ratios": (1.1, 1)},
    )
    fig.suptitle("Stage 10  |  Persistent leaf filters in DataFusion SQL",
                 x=0.05, ha="left", fontweight="bold")
    speedups = []
    for threads, mode in MODES:
        ratio = []
        for query in QUERIES:
            before, after = [float(sql["local", query, threads, mode, config]["median_ms"])
                             for config in CONFIGS]
            ratio.append(before / after)
        speedups.append(ratio)
    scale = max(1.0, max(abs(math.log2(value)) for row in speedups for value in row))
    image = heat.imshow([[math.log2(value) for value in row] for row in speedups],
                        cmap="BrBG", norm=TwoSlopeNorm(vmin=-scale, vcenter=0, vmax=scale),
                        aspect="auto")
    heat.set(title="Local median latency improvement", xticks=range(len(QUERIES)),
             xticklabels=QUERIES, yticks=range(len(MODES)),
             yticklabels=[f"{threads}T {mode}" for threads, mode in MODES])
    heat.tick_params(axis="both", length=0, labelsize=9)
    for i, row in enumerate(speedups):
        for j, value in enumerate(row):
            color = "white" if abs(math.log2(value)) >= 0.64 * scale else "#1d2c33"
            txt = f"{value:.0f}×" if value >= 10 else f"{value:.1f}×"
            heat.text(j, i, txt, ha="center", va="center", color=color, fontsize=9, fontweight="bold" if value >= 10 else "normal")
    fig.colorbar(image, ax=heat, shrink=0.85, label="log₂(ZoneMap / .flt)")
    shares = []
    for config in CONFIGS:
        rows = [sql["local", query, "8", "cold", config] for query in QUERIES]
        shares.append([100 * float(row["avg_leaves_scanned"]) / int(row["leaves_total"])
                       for row in rows])
    bars(leaves, QUERIES, shares, "Local leaves scanned, 8T cold", "% of table leaves")
    handles, labels = leaves.get_legend_handles_labels()
    fig.legend(handles, labels, frameon=False, loc="outside lower center", ncols=2)
    fig.savefig(output / "fig58_stage10_persistent_leaf_filters_sql.png", dpi=300)
    plt.close(fig)


def plot_cloud_live(sql, live, output):
    fig, axes = plt.subplots(2, 2, figsize=(11.2, 7.0), layout="constrained")
    fig.suptitle("Stage 10  |  Cloud data reads and live MOW throughput",
                 x=0.05, ha="left", fontweight="bold")
    for ax, field, title, units, log, fmt in (
        (axes[0, 0], "remote_gets", "S3 Standard requests, 8T cold", "GETs per sample", False, lambda v: f"{v:.0f}"),
        (axes[0, 1], "median_ms", "S3 Standard latency, 8T cold", "Median query ms", True, lambda v: f"{v:.0f} ms"),
    ):
        series = [[float(sql["S3Standard", query, "8", "cold", config][field])
                   for query in REMOTE] for config in CONFIGS]
        bars(ax, REMOTE, series, title, units, log=log, fmt=fmt)
    for ax, field, title, units, fmt in (
        (axes[1, 0], "read_qps", "Live MOW SQL, 4 readers + 1 writer", "Reads per second", lambda v: f"{v:,.0f}"),
        (axes[1, 1], "write_ops_per_s", "Durable 1,000-document batches", "Documents per second", lambda v: f"{v/1e3:.1f}k"),
    ):
        series = [[float(live[corpus, engine][field]) for corpus in ("bluesky", "bgl")]
                  for engine in ENGINES]
        bars(ax, ("Bluesky", "BGL"), series, title, units, fmt=fmt)
    handles, labels = axes[0, 0].get_legend_handles_labels()
    fig.legend(handles, labels, frameon=False, loc="outside lower center", ncols=2)
    fig.savefig(output / "fig59_stage10_leaf_filters_cloud_and_htap.png", dpi=300)
    plt.close(fig)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--docs", type=Path, default=Path("docs"))
    cli.add_argument("--output", type=Path, help="Figure directory (default: DOCS/figures)")
    args = cli.parse_args()
    files = args.docs
    sql = index(load(files, "stage10-leaf-filter-sql-e2e.csv"),
                ("storage", "query", "threads", "mode", "config"))
    live = index(load(files, "stage10-leaf-filter-live-htap.csv"), ("corpus", "engine"))
    output = args.output or files / "figures"
    output.mkdir(parents=True, exist_ok=True)
    try:
        plot_sql(sql, output)
        plot_cloud_live(sql, live, output)
    except KeyError as error:
        raise SystemExit(f"Missing Stage 10 measurement {error}.") from error


if __name__ == "__main__":
    main()
