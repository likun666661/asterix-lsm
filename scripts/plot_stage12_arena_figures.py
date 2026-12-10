#!/usr/bin/env python3
"""Render the Stage 12 benchmark figures from the arena CSVs."""

import argparse
import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.path import Path as MarkerPath
import numpy as np


INK = "#182438"
MUTED = "#58677c"
GRID = "#e2e8f0"
FAMILIES = {
    "Leveling": "#24658a",
    "Tiering": "#a84e26",
    "Lazy leveling": "#537a34",
    "Fluid LSM": "#7552a1",
    "Pebbles guards": "#008174",
    "Binomial": "#b13f68",
}
POLICIES = {
    "leveling_rr_t10": ("Leveling RR · T10", "Leveling"),
    "leveling_minoverlap_t10": ("Leveling MO · T10", "Leveling"),
    "leveling_minoverlap_t4": ("Leveling MO · T4", "Leveling"),
    "tiering_t4": ("Tiering · T4", "Tiering"),
    "tiering_t10": ("Tiering · T10", "Tiering"),
    "dostoevsky_lazy_t4": ("Lazy leveling · T4", "Lazy leveling"),
    "dostoevsky_lazy_t10": ("Lazy leveling · T10", "Lazy leveling"),
    "dostoevsky_fluid_k2_z1_t4": ("Fluid LSM · K2 Z1", "Fluid LSM"),
    "dostoevsky_fluid_k4_z2_t4": ("Fluid LSM · K4 Z2", "Fluid LSM"),
    "pebbles_guards_t4": ("Pebbles guards · T4", "Pebbles guards"),
    "binomial_k8": ("Binomial · K8", "Binomial"),
}
BLOOMS = {
    "uniform": ("Uniform", "#52657b"),
    "monkey": ("Monkey", "#2b6cb0"),
    "elastic_bf": ("ElasticBF", "#b75020"),
}
LAYOUTS = {
    "leveling_t4": ("Leveling", "-", "o"),
    "lazy_leveling_t4": ("Lazy leveling", "--", "s"),
}
BUDGETS = [2, 4, 6, 8, 10]


def read_csv(folder, name):
    with (folder / f"stage12-{name}.csv").open(newline="", encoding="utf-8") as stream:
        return list(csv.DictReader(stream))


def panel(ax, label, title, subtitle=None):
    ax.set_title(f"{label}   {title}", loc="left", pad=25 if subtitle else 12,
                 fontsize=14, fontweight="bold", color=INK)
    if subtitle:
        ax.text(0, 1.015, subtitle, transform=ax.transAxes, color=MUTED, fontsize=9)
    ax.spines[["top", "right"]].set_visible(False)
    ax.spines[["left", "bottom"]].set_color(GRID)
    ax.tick_params(length=0)


def heading(fig, title, subtitle):
    fig.text(0.055, 0.973, title, fontsize=25, fontweight="bold", color=INK, va="top")
    fig.text(0.055, 0.932, subtitle, fontsize=11, color=MUTED, va="top")


def footer(fig, copy):
    fig.text(0.055, 0.022, copy, fontsize=9, color=MUTED, va="bottom")


def heatmap(ax, values, columns, rows, *, cmap="Blues", color_values=None, precision=2):
    values = np.asarray(values, dtype=float)
    colors = values if color_values is None else color_values
    colormap = plt.get_cmap(cmap).copy()
    colormap.set_bad("#f3f5f8")
    low, high = np.nanmin(colors), np.nanmax(colors)
    image = ax.imshow(colors, aspect="auto", interpolation="nearest", cmap=colormap,
                      vmin=low, vmax=high if high > low else low + 1)
    ax.set_xticks(range(len(columns)), columns)
    ax.set_yticks(range(len(rows)), rows)
    ax.tick_params(axis="x", labeltop=True, labelbottom=False, pad=6)
    ax.tick_params(axis="y", pad=6)
    ax.spines[:].set_visible(False)
    ax.set_xticks(np.arange(values.shape[1] + 1) - 0.5, minor=True)
    ax.set_yticks(np.arange(values.shape[0] + 1) - 0.5, minor=True)
    ax.grid(which="minor", color="white", linewidth=1.8)
    ax.tick_params(which="minor", bottom=False, left=False)
    for (row, col), value in np.ndenumerate(values):
        label = f"{value:.{precision}f}" if np.isfinite(value) else "–"
        shade = image.norm(colors[row, col])
        ax.text(col, row, label, ha="center", va="center", fontsize=9,
                color="white" if shade > 0.61 else INK)


def pareto(ax, rows):
    metrics = ["write_amp", "zero_point_reads_per_op", "space_amp"]
    values = np.array([[float(row[metric]) for metric in metrics] for row in rows])
    points = {}
    for i, (write, reads, _) in enumerate(values):
        points.setdefault((write, reads), []).append(i)
    for (write, reads), indices in points.items():
        frontier_area = 0
        for j, i in enumerate(indices):
            space = values[i, 2]
            color = FAMILIES[POLICIES[rows[i]["policy"]][1]]
            dominated = np.any(np.all(values <= values[i], axis=1)
                               & np.any(values < values[i], axis=1))
            marker = "o"
            if len(indices) > 1:
                # Draw proportional sectors for policies sharing coordinates.
                angles = np.linspace(j, j + 1, 24) * (2 * np.pi / len(indices))
                vertices = [(0, 0), *zip(np.cos(angles), np.sin(angles)),
                            (0, 0), (-1, -1)]
                codes = [MarkerPath.MOVETO, *([MarkerPath.LINETO] * len(angles)),
                         MarkerPath.CLOSEPOLY, MarkerPath.MOVETO]
                marker = MarkerPath(vertices, codes)
            ax.scatter(write, reads, s=100 * space, color=color, alpha=0.85,
                       marker=marker, edgecolor="white", linewidth=0.8, zorder=3)
            if not dominated:
                frontier_area = max(frontier_area, 100 * space + 60)
        if frontier_area:
            ax.scatter(write, reads, s=frontier_area, facecolor="none",
                       edgecolor=INK, linewidth=1.15, zorder=4)
    ax.set_xlabel("Write amplification (×)")
    ax.set_ylabel("Zero-point block reads/op")
    ax.grid(color=GRID, linewidth=0.8)
    ax.margins(x=0.10, y=0.19)
    handles = [
        Line2D([], [], marker="o", color="none", markerfacecolor=color,
               markeredgecolor="white", markersize=8, label=family)
        for family, color in FAMILIES.items()
    ]
    handles.append(Line2D([], [], marker="o", color="none", markeredgecolor=INK,
                          markerfacecolor="none", label="RUM frontier", markersize=8))
    return handles


def compaction_figure(source, out):
    rows = read_csv(source, "compaction-rum")
    combos = read_csv(source, "combo-synergy")
    lookup = {(row["workload"], row["policy"]): row for row in rows}
    uniform = [lookup["uniform_update", name] for name in POLICIES]
    labels = [label for label, _ in POLICIES.values()]
    fig, axs = plt.subplots(2, 2, figsize=(15.5, 11.5))
    fig.subplots_adjust(left=0.14, right=0.975, top=0.812, bottom=0.075,
                        wspace=0.36, hspace=0.51)
    heading(fig, "Compaction RUM Pareto arena", "On-disk LSM policies under identical engine geometry")
    ax = axs[0, 0]
    panel(ax, "A", "Write, read, and space trade-offs", "Uniform-update workload · marker area represents space amplification")
    handles = pareto(ax, uniform)
    fig.legend(handles=handles, loc="upper left", bbox_to_anchor=(0.048, 0.904),
               ncol=7, frameon=False, fontsize=10, columnspacing=1.5)

    ax = axs[0, 1]
    workloads = ["uniform_update", "zipf_skew", "append_mostly"]
    names = ["Uniform", "Zipf", "Append"]
    costs = np.array([
        [float(lookup[workload, policy][metric])
         for metric in ["write_amp", "space_amp"] for workload in workloads]
        for policy in POLICIES
    ])
    color_values = np.hstack([group / group.max() for group in np.hsplit(costs, 2)])
    panel(ax, "B", "Write and space amplification")
    heatmap(ax, costs, [f"{name}\n{measure} (×)" for measure in ["write", "space"] for name in names],
            labels, color_values=color_values)
    ax.axvline(2.5, color=INK, linewidth=1)

    ax = axs[1, 0]
    reads = np.array([[float(row[f"{metric}_reads_per_op"]) for metric in
                       ["zero_point", "short_range", "long_range"]] for row in uniform])
    panel(ax, "C", "Read cost spectrum · uniform update")
    heatmap(ax, reads, ["Zero-point\nreads/op", "Short range\nreads/op", "Long range\nreads/op"],
            labels, cmap="PuBu", color_values=np.log1p(reads))

    ax = axs[1, 1]
    combo_labels = ["Leveling + Uniform 10", "Leveling + Uniform 4", "Lazy + Monkey 10",
                    "Lazy + Monkey 4", "Lazy + ElasticBF 4¹"]
    metrics = ["write_amp", "zero_point_reads_per_op", "short_range_reads_per_op"]
    values = np.array([[float(row[metric]) for metric in metrics] for row in combos])
    scale = np.maximum(values.max(axis=0), 1e-12)
    panel(ax, "D", "Compaction and Bloom combinations")
    heatmap(ax, values, ["Write\namp (×)", "Zero-point\nreads/op", "Short range\nreads/op"],
            combo_labels, cmap="YlGn", color_values=values / scale)
    footer(fig, "Lower values indicate lower cost. Heatmap cells show measured values.  ¹ Zipf-skewed point queries.")
    fig.savefig(out / "fig62_stage12_compaction_rum_pareto.png", dpi=220)
    plt.close(fig)


def curves(ax, rows, distribution):
    lookup = {(row["compaction_policy"], row["bloom_policy"], int(row["budget_bpk"])): row
              for row in rows if row["query_dist"] == distribution}
    for layout, (_, style, marker) in LAYOUTS.items():
        for bloom, (_, color) in BLOOMS.items():
            reads = [float(lookup[layout, bloom, bpk]["zero_point_reads_per_op"])
                     for bpk in BUDGETS]
            ax.plot(BUDGETS, reads, linestyle=style, marker=marker, color=color,
                    linewidth=1.9, markersize=5)
    ax.set_xticks(BUDGETS)
    ax.set_ylim(bottom=0)
    ax.set_xlabel("Nominal Bloom budget (bits/key)")
    ax.set_ylabel("Zero-point block reads/op")
    ax.grid(axis="y", color=GRID, linewidth=0.8)


def bloom_figure(source, out):
    rows = read_csv(source, "bloom-wars")
    monkey = read_csv(source, "monkey-levels")
    elastic = read_csv(source, "elastic-slices")
    fig, axs = plt.subplots(2, 2, figsize=(15.5, 10.5))
    fig.subplots_adjust(left=0.14, right=0.975, top=0.798, bottom=0.103,
                        wspace=0.34, hspace=0.53)
    heading(fig, "Bloom filter memory wars",
            "Uniform, Monkey, and ElasticBF use identical SSTables and matched filter bytes within each comparison")
    for ax, label, title, distribution in [
        (axs[0, 0], "A", "Uniform queries", "uniform_query"),
        (axs[0, 1], "B", "Zipf-skewed queries", "zipf_hot_query"),
    ]:
        panel(ax, label, title)
        curves(ax, rows, distribution)
    limit = max(ax.get_ylim()[1] for ax in axs[0])
    for ax in axs[0]:
        ax.set_ylim(0, limit)
    handles = [
        Line2D([], [], color=color, linewidth=2.1, label=label)
        for label, color in BLOOMS.values()
    ] + [
        Line2D([], [], color=INK, linestyle=style, marker=marker, label=label)
        for label, style, marker in LAYOUTS.values()
    ]
    fig.legend(handles=handles, loc="upper left", bbox_to_anchor=(0.048, 0.897),
               ncol=5, frameon=False, fontsize=10, columnspacing=1.8)

    ax = axs[1, 0]
    panel(ax, "C", "Monkey allocation by level")
    look = {(row["compaction_policy"], int(row["level"]), int(row["budget_bpk"])):
            float(row["monkey_bpk"]) for row in monkey}
    levels = range(1, 5)
    budgets = [2, 4, 6, 10]
    values = [[look.get((layout, level, budget), np.nan) for budget in budgets]
              for layout in LAYOUTS for level in levels]
    heatmap(ax, values, [f"{budget} bpk" for budget in budgets],
            [f"{label} · L{level}" for label, _, _ in LAYOUTS.values() for level in levels],
            cmap="PuBuGn", precision=1)
    ax.axhline(3.5, color=INK, linewidth=1)

    ax = axs[1, 1]
    panel(ax, "D", "ElasticBF allocation by SSTable heat")
    buckets = ["hot", "warm", "cold"]
    look = {(row["compaction_policy"], int(row["budget_bpk"]), row["table_rank_bucket"]):
            float(row["avg_active_slices"]) for row in elastic if row["query_dist"] == "zipf_hot_query"}
    positions = np.array([0, 1, 2, 4, 5, 6])
    for budget, shift, color in [(4, -0.19, "#e7a16d"), (10, 0.19, "#a44620")]:
        slices = [look[layout, budget, bucket] for layout in LAYOUTS for bucket in buckets]
        ax.bar(positions + shift, slices, width=0.35, label=f"{budget} bpk", color=color, zorder=3)
    ax.set_xticks(positions, [bucket.title() for bucket in buckets] * 2)
    ax.set_ylabel("Mean active slices per SSTable")
    ax.set_ylim(0, 9)
    ax.set_yticks([0, 2, 4, 6, 8])
    ax.grid(axis="y", color=GRID)
    ax.legend(loc="upper right", frameon=False, ncol=2)
    for x, (label, _, _) in zip([1, 5], LAYOUTS.values()):
        ax.text(x, -0.115, label, transform=ax.get_xaxis_transform(), ha="center",
                va="top", color=MUTED, fontsize=10)
    ax.axvline(3, color=GRID, linewidth=1)
    footer(fig, "An empty Monkey cell means the level held no entries. ElasticBF buckets rank SSTables by warmup access count.")
    fig.savefig(out / "fig63_stage12_bloom_memory_wars.png", dpi=220)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--in-dir", type=Path, default=Path("docs"))
    parser.add_argument("--out-dir", type=Path, default=Path("docs/figures"))
    args = parser.parse_args()
    args.out_dir.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({
        "font.family": "DejaVu Sans", "font.size": 10,
        "axes.labelcolor": INK, "xtick.color": MUTED, "ytick.color": MUTED,
        "text.color": INK, "figure.facecolor": "white", "axes.facecolor": "white",
        "savefig.facecolor": "white",
    })
    compaction_figure(args.in_dir, args.out_dir)
    bloom_figure(args.in_dir, args.out_dir)


if __name__ == "__main__":
    main()
