#!/usr/bin/env python3
"""Render the Stage 13 closure figures from the verified benchmark CSVs."""
import argparse
import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import PercentFormatter
import numpy as np


WORKLOADS = {
    "bluesky_zipf_htap": "Bluesky Zipf",
    "bluesky_uniform_htap": "Bluesky Uniform",
    "httplogs_append_htap": "HTTP Logs Append",
}
COMPACTION = {
    "leveling": ("Leveling", "#5278A0"),
    "dostoevsky_lazy": ("Dostoevsky Lazy-Leveling", "#008675"),
    "binomial_k6": ("Binomial K=6", "#BC6429"),
}
FILTER = {
    "uniform": ("Uniform", "#5278A0", "o"),
    "monkey": ("Monkey", "#935088", "s"),
    "elastic": ("ElasticBF", "#008675", "D"),
}
STACK_FILTER = {
    "uniform": FILTER["uniform"],
    "pk_monkey_naive": ("Naive PK-Monkey", "#935088", "s"),
    "leaf_monkey": ("Leaf-Probe Monkey", "#008675", "D"),
}
CORPORA = {"bluesky": "Bluesky", "bgl": "BGL", "http_logs": "HTTP Logs"}
TIER_COLORS = {"L0": "#3C6087", "L1": "#2A827B", "L2": "#B27235", "Base": "#8E5E97"}
HEAT_COLORS = {"Hot": "#BC6429", "Warm": "#935088", "Cold": "#5278A0"}
FIG64 = "fig64_stage13_schemaless_compaction_and_monkey_flt.png"
FIG65 = "fig65_stage13_cloud_multitenant_elastic_flt.png"


def read(root, name):
    with (root / f"stage13-{name}.csv").open(encoding="utf-8", newline="") as source:
        rows = list(csv.DictReader(source))
    if not rows:
        raise ValueError(f"empty Stage 13 data: {name}")
    for row in rows:
        for check in ("exact_parity", "reopen_parity"):
            if check in row and row[check] != "true":
                raise ValueError(f"failed {check} in {name}")
    return rows


def indexed(rows, *fields):
    return {tuple(row[field] for field in fields): row for row in rows}


def number(row, name):
    return float(row[name])


def setup():
    plt.rcParams.update({
        "font.family": "DejaVu Sans",
        "font.size": 10.5,
        "axes.labelcolor": "#27354A",
        "axes.edgecolor": "#96A5B6",
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.titleweight": "bold",
        "axes.titlepad": 12,
        "axes.axisbelow": True,
        "xtick.color": "#27354A",
        "ytick.color": "#27354A",
        "grid.color": "#DFE5EC",
        "grid.linewidth": 0.8,
        "legend.frameon": False,
        "legend.fontsize": 8.5,
        "figure.facecolor": "white",
        "savefig.facecolor": "white",
    })


def figure(title):
    fig, axes = plt.subplots(2, 2, figsize=(14.5, 9.5), layout="constrained")
    fig.get_layout_engine().set(w_pad=0.22, h_pad=0.19, wspace=0.12, hspace=0.12)
    fig.suptitle(title, fontsize=17, fontweight="bold", color="#17283E")
    for ax in axes.flat:
        ax.grid(axis="y")
        ax.tick_params(length=3)
    return fig, axes.flat


def heading(ax, letter, title):
    ax.set_title(f"{letter}   {title}", loc="left", color="#17283E")


def baseline(ax, label, headroom=0.0):
    ax.set_ylabel(label)
    ax.set_ylim(0, ax.get_ylim()[1] * (1 + headroom))


def legend(ax, **options):
    return ax.legend(handlelength=2.2, columnspacing=1.0, labelspacing=0.42, **options)


def compaction_panels(wa, through, rows):
    pos = np.arange(len(WORKLOADS))
    width = 0.22
    read_axis = through.twinx()
    read_axis.spines["right"].set_visible(True)
    heading(wa, "A", "Live MOW write amplification")
    heading(through, "B", "Live writes and DataFusion SQL reads")
    for i, (policy, (label, color)) in enumerate(COMPACTION.items()):
        group = [rows[(name, policy)] for name in WORKLOADS]
        x = pos + (i - 1) * width
        wa.bar(x, [number(row, "write_amp") for row in group], width * 0.90,
               color=color, label=label)
        through.bar(x, [number(row, "write_ops_per_sec") / 1_000 for row in group],
                    width * 0.87, color=color, alpha=0.75)
        read_axis.scatter(x, [number(row, "sql_read_qps") for row in group],
                          marker="D", facecolors="white", edgecolors=color, linewidths=1.6,
                          s=29, zorder=3)
    for ax in (wa, through):
        ax.set_xticks(pos, WORKLOADS.values())
        ax.set_xlim(-0.49, len(pos) - 0.51)
    baseline(wa, "Bytes written / logical bytes", 0.20)
    baseline(through, "Write throughput (1,000 ops/s)", 0.20)
    baseline(read_axis, "DataFusion reads (queries/s)", 0.20)
    legend(wa, loc="upper center", ncol=3)
    from matplotlib.lines import Line2D
    from matplotlib.patches import Patch
    through.legend(handles=[
        Patch(color="#6385A8", alpha=0.75, label="Write throughput (left)"),
        Line2D([], [], marker="D", linestyle="none", color="#5278A0",
               markerfacecolor="white", label="SQL read QPS (right)"),
    ], loc="upper center", ncol=2)


def cloud_lines(ax, rows, corpora, policies, budgets, metric, ylabel):
    for corpus, line in zip(corpora, ("-", "--")):
        for policy, (label, color, marker) in policies.items():
            # The tenant stack has a single tier, so Monkey overlaps Uniform.
            uniform_ring = policy == "uniform" and "monkey" in policies
            ax.plot(budgets, [number(rows[(corpus, str(bpk), policy)], metric) for bpk in budgets],
                    color=color, linestyle=line, marker=marker,
                    markersize=8 if uniform_ring else 4.2,
                    markerfacecolor="none" if uniform_ring else color,
                    linewidth=1.7, label=f"{CORPORA[corpus]} · {label}")
    ax.set_xticks(budgets)
    ax.set_xlabel("Filter budget (bits / distinct key)")
    baseline(ax, ylabel, 0.26)
    legend(ax, loc="upper center", ncol=2)


def tier_panel(ax, rows):
    budgets = [2, 4, 6, 8, 12]
    pos = np.arange(len(budgets))
    heading(ax, "D", "Bluesky Leaf-Probe Monkey allocation")
    for i, (tier, color) in enumerate(TIER_COLORS.items()):
        realized = [number(rows[("bluesky", str(bpk), tier)], "leaf_monkey_bpk") for bpk in budgets]
        ax.bar(pos + (i - 1.5) * 0.18, realized, 0.16, label=tier, color=color)
    ax.set_xticks(pos, budgets)
    ax.set_xlabel("Stack budget (bits / distinct key)")
    baseline(ax, "Filter bits / distinct key in tier", 0.20)
    legend(ax, loc="upper center", ncol=4)


def latency_panel(ax, rows):
    from matplotlib.lines import Line2D
    from matplotlib.patches import Patch

    heading(ax, "B", "Mean cloud latency and GET cost")
    cost = ax.twinx()
    cost.spines["right"].set_visible(True)
    groups = [(corpus, bpk) for corpus in ("http_logs", "bgl") for bpk in (2, 4)]
    pos = np.arange(len(groups))
    for i, (policy, (_, color, _)) in enumerate(FILTER.items()):
        x = pos + (i - 1) * 0.19
        values = [rows[(corpus, str(bpk), policy)] for corpus, bpk in groups]
        ax.bar(x, [number(row, "mean_ms") for row in values], 0.16, color=color, alpha=0.77)
        cost.scatter(x, [number(row, "s3_cost_per_1m_usd") for row in values],
                     s=30, marker="D", edgecolor=color, facecolor="white", linewidth=1.4, zorder=3)
    ax.set_xticks(pos, [f"{CORPORA[c]}\n{bpk} bpk" for c, bpk in groups])
    baseline(ax, "Modeled mean latency (ms)", 0.23)
    baseline(cost, "GET cost (USD / 1M queries)", 0.23)
    ax.legend(handles=[
        *[Patch(color=color, label=label) for label, color, _ in FILTER.values()],
        Line2D([], [], marker="D", linestyle="none", color="#5278A0",
               markerfacecolor="white", label="Cost (right)"),
    ], loc="upper center", ncol=4)


def slices_panel(ax, rows):
    corpora = ("http_logs", "bgl")
    budgets = [2, 4, 6, 10]
    groups = [(corpus, bpk) for corpus in corpora for bpk in budgets]
    pos = np.arange(len(groups), dtype=float)
    pos[len(budgets):] += 0.65
    heading(ax, "C", "ElasticBF slices by partition heat")
    for i, (bucket, color) in enumerate(HEAT_COLORS.items()):
        slices = [number(rows[(corpus, str(bpk), bucket)], "avg_active_slices") for corpus, bpk in groups]
        ax.bar(pos + (i - 1) * 0.21, slices, 0.19, color=color, label=bucket)
    ax.set_xticks(pos, budgets * len(corpora))
    ax.set_xlabel("Filter budget (bits / distinct key)", labelpad=20)
    for corpus, positions in zip(corpora, np.split(pos, len(corpora))):
        ax.text(positions.mean(), -0.11, CORPORA[corpus], transform=ax.get_xaxis_transform(),
                ha="center", va="top", color="#27354A")
    ax.axvline(pos.mean(), color="#DFE5EC", linewidth=0.8)
    ax.set_ylim(0, 9.3)
    ax.set_yticks([0, 2, 4, 6, 8])
    ax.set_ylabel("Mean active slices / leaf")
    legend(ax, loc="upper center", ncol=3)


def reduction_panel(ax, rows):
    heading(ax, "D", "ElasticBF savings versus Uniform")
    groups = [(corpus, str(bpk)) for corpus in ("http_logs", "bgl") for bpk in (2, 4)]
    pos = np.arange(len(groups))
    measures = [
        ("Miss GETs", "miss_s3_gets_per_query", "#935088"),
        ("Total GETs / cost", "s3_gets_per_query", "#5278A0"),
        ("Mean latency", "mean_ms", "#008675"),
    ]
    for i, (name, metric, color) in enumerate(measures):
        values = []
        for group in groups:
            uniform = number(rows[(*group, "uniform")], metric)
            elastic = number(rows[(*group, "elastic")], metric)
            values.append(100 * (1 - elastic / uniform) if uniform else np.nan)
        bars = ax.bar(pos + (i - 1) * 0.23, values, 0.21, color=color, label=name)
        ax.bar_label(bars, fmt="%.0f%%", padding=3, fontsize=8.5, color="#27354A")
    ax.set_xticks(pos, [f"{CORPORA[c]}\n{bpk} bpk" for c, bpk in groups])
    ax.set_ylabel("Reduction per query")
    ax.yaxis.set_major_formatter(PercentFormatter(decimals=0))
    ax.set_ylim(min(0, ax.get_ylim()[0] * 1.1), ax.get_ylim()[1] + 20)
    legend(ax, loc="upper center", ncol=3)


def run(in_dir, out_dir):
    setup()
    out_dir.mkdir(parents=True, exist_ok=True)
    compaction = indexed(read(in_dir, "schemaless-compaction"), "workload", "policy")
    monkey = indexed((row for row in read(in_dir, "monkey-flt-cloud")
                      if row["backend"] == "S3Standard" and row["query_kind"] == "point_miss"),
                     "corpus", "budget_bpk", "policy")
    tiers = indexed(read(in_dir, "monkey-flt-levels"), "corpus", "budget_bpk", "tier")
    elastic = indexed(read(in_dir, "cloud-elastic-multitenant"), "corpus", "budget_bpk", "policy")
    slices = indexed(read(in_dir, "cloud-elastic-slices"), "corpus", "budget_bpk", "heat_bucket")

    fig, (a, b, c, d) = figure("Schemaless compaction and multi-component leaf filters")
    compaction_panels(a, b, compaction)
    heading(c, "C", "S3 Standard point misses across the AMAX stack")
    cloud_lines(c, monkey, ("bluesky", "bgl"), STACK_FILTER, [2, 4, 6, 8, 12],
                "s3_gets_per_query", "S3 Range-GETs / point miss")
    tier_panel(d, tiers)
    fig.savefig(out_dir / FIG64, dpi=300)
    plt.close(fig)

    fig, (a, b, c, d) = figure("Cloud multi-tenant leaf filters under a shared RAM budget")
    heading(a, "A", "S3 Standard point misses across 16 tenants")
    cloud_lines(a, elastic, ("http_logs", "bgl"), FILTER, [2, 4, 6, 10],
                "miss_s3_gets_per_query", "S3 Range-GETs / point miss")
    latency_panel(b, elastic)
    slices_panel(c, slices)
    reduction_panel(d, elastic)
    fig.savefig(out_dir / FIG65, dpi=300)
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--in-dir", type=Path, default=Path("docs"))
    parser.add_argument("--out-dir", type=Path, default=Path("docs/figures"))
    args = parser.parse_args()
    run(args.in_dir, args.out_dir)
