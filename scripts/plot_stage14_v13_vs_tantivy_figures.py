#!/usr/bin/env python3
"""Render the Stage 14 endurance, serving, and tenant comparisons."""
from __future__ import annotations

import argparse
import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.colors import LinearSegmentedColormap, LogNorm
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
from matplotlib.ticker import FuncFormatter, LogLocator, NullLocator
import numpy as np

CORPORA = ("bluesky", "http_logs", "bgl")
CORPUS_LABELS = ("Bluesky", "http_logs", "BGL")
LIVE = (
    "astrsc05_v13_lazy_sql",
    "astrsc05_v13_lazy_native",
    "astrsc05_v13_binomial_sql",
    "tantivy_multiseg",
)
SERVING = (
    "astrsc05_v13_lazy_monkey_sql",
    "astrsc05_v13_lazy_monkey_native",
    "astrsc05_v13_binomial_monkey_sql",
    "tantivy_multiseg_postchurn",
    "tantivy_1seg_forcemerged",
)
LOCAL = (
    "astrsc05_v13_elastic_4bpk_sql",
    "astrsc05_v13_elastic_4bpk_native",
    "tantivy_16tenant",
)
POLICIES = ("uniform", "elastic")
ENGINE_LABELS = ("Lazy SQL", "Lazy Native", "Binomial SQL", "Tantivy MultiSeg", "Tantivy 1Seg")
ENGINE_COLORS = ("#2b639f", "#008479", "#7157a5", "#b65a28", "#b39125")
POLICY_COLORS = ("#77849c", "#007b79")
CHART_INK = "#203247"
GRID = "#e2e8f0"
FIGURE_BG = "#ffffff"
QUERY_LABELS = ("Point", "Range", "Rare text", "Hybrid", "Group by")

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 10,
    "text.color": CHART_INK,
    "axes.labelcolor": CHART_INK,
    "axes.edgecolor": GRID,
    "axes.titlecolor": CHART_INK,
    "xtick.color": CHART_INK,
    "ytick.color": CHART_INK,
    "figure.facecolor": FIGURE_BG,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.spines.left": False,
    "axes.spines.bottom": False,
    "axes.axisbelow": True,
    "savefig.facecolor": FIGURE_BG,
    "legend.frameon": False,
})


def load(path, keys):
    with path.open(newline="", encoding="utf-8") as stream:
        rows = {}
        for row in csv.DictReader(stream):
            key = tuple(row[field] for field in keys)
            if key in rows:
                raise ValueError(f"duplicate row in {path.name}: {key}")
            if row["exact_parity"] != "true" or row.get("reopen_parity", "true") != "true":
                raise ValueError(f"parity failed in {path.name}: {key}")
            rows[key] = row
    return rows


def number(value):
    if abs(value) >= 1_000:
        return f"{value:,.0f}"
    if abs(value) >= 100:
        return f"{value:.0f}"
    if abs(value) >= 10:
        return f"{value:.1f}"
    if abs(value) >= 1:
        return f"{value:.2f}"
    if value == 0:
        return "0"
    return f"{value:.2g}"


def axis_style(ax, title, labels, *, log=False):
    ax.set_title(title, loc="left", fontsize=10.5, fontweight="bold", pad=7)
    if log:
        ax.set_yscale("log")
        ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1, 2, 5), numticks=5))
        ax.yaxis.set_minor_locator(NullLocator())
    ax.set_xticks(np.arange(len(labels)), labels)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda value, _: number(value)))
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.tick_params(axis="both", length=0, pad=6)
    ax.margins(x=0.075)


def grouped(ax, title, data, colors, labels=CORPUS_LABELS, *, log=False):
    axis_style(ax, title, labels, log=log)
    xs = np.arange(len(labels))
    width = 0.76 / len(data)
    for i, (values, color) in enumerate(zip(data, colors)):
        offset = (i - (len(data) - 1) / 2) * width
        if log:
            ax.scatter(xs + offset, values, marker="s", s=40, color=color, zorder=3)
        else:
            ax.bar(xs + offset, values, width=width * 0.92, color=color, zorder=3)
    if log:
        values = np.asarray(data)
        ax.set_ylim(values.min() / 1.4, values.max() * 1.4)
    else:
        ax.set_ylim(bottom=0)


def metric(rows, engines, field, suffix=()):
    return [[float(rows[(corpus, engine, *suffix)][field]) for corpus in CORPORA]
            for engine in engines]


def paper(title, subtitle):
    fig = plt.figure(figsize=(16.8, 12))
    fig.text(0.065, 0.955, title, fontsize=25, fontweight="bold", va="top")
    fig.text(0.065, 0.913, subtitle, fontsize=12, va="top", color="#496078")
    grid = fig.add_gridspec(2, 2, left=0.066, right=0.955, top=0.813, bottom=0.07,
                           wspace=0.30, hspace=0.31, height_ratios=(1, 1.18))
    return fig, grid


def panel(fig, cell, title, rows=1, *, heights=None, space=0.46):
    fig.text(cell.get_position(fig).x0, cell.get_position(fig).y1 + 0.019, title,
             fontweight="bold", fontsize=13, va="bottom")
    inner = cell.subgridspec(rows, 1, hspace=space, height_ratios=heights)
    return [fig.add_subplot(inner[i, 0]) for i in range(rows)]


def legend(fig, labels, colors):
    fig.legend([Patch(facecolor=color) for color in colors], labels, ncol=len(labels),
               loc="upper left", bbox_to_anchor=(0.065, 0.888), borderaxespad=0,
               columnspacing=1.65, handlelength=1.3, fontsize=10.5)


def commit_tails(ax, p95, p99):
    axis_style(ax, "Commit tail latency (ms, log scale)", CORPUS_LABELS, log=True)
    xs = np.arange(len(CORPORA))
    for idx, (lo, hi, color) in enumerate(zip(p95, p99, ENGINE_COLORS)):
        positions = xs + (idx - 1.5) * 0.19
        ax.vlines(positions, lo, hi, color=color, alpha=0.8, linewidth=1.4, zorder=3)
        ax.scatter(positions, lo, color=color, marker="o", s=23, zorder=4)
        ax.scatter(positions, hi, color=color, marker="D", s=22, zorder=4)
    ax.legend([Line2D([], [], marker=marker, color="#627389", linestyle="None", markersize=4)
               for marker in ("o", "D")], ["P95", "P99"], loc="upper right",
              ncol=2, fontsize=9, handletextpad=0.3, columnspacing=0.6)


def heatmap(fig, ax, colorbar, serving):
    data = np.asarray([
        [float(serving[(corpus, engine, f"Q{query}")]["p50_ms"]) for engine in SERVING]
        for corpus in CORPORA for query in range(1, 6)
    ])
    # Log normalization retains both fast lookups and analytical scans.
    cmap = LinearSegmentedColormap.from_list("latency", ["#eef7fd", "#72afc2", "#253353"])
    img = ax.imshow(data, cmap=cmap, norm=LogNorm(vmin=data.min(), vmax=data.max()),
                    aspect="auto", interpolation="none")
    ax.set_xticks(np.arange(len(SERVING)),
                  ["Lazy\nSQL", "Lazy\nNative", "Binomial\nSQL", "MultiSeg", "1Seg"])
    ax.xaxis.tick_top()
    ax.tick_params(axis="both", length=0, labelsize=9, pad=4)
    labels = [f"{prefix}{i}  {query}" for prefix in ("B", "H", "L")
              for i, query in enumerate(QUERY_LABELS, 1)]
    ax.set_yticks(np.arange(len(labels)), labels)
    for y in (4.5, 9.5):
        ax.axhline(y, color="white", linewidth=2.2)
    for (row, col), value in np.ndenumerate(data):
        ax.text(col, row, number(value), ha="center", va="center", fontsize=8,
                color="white" if img.norm(value) > 0.67 else CHART_INK)
    bar = fig.colorbar(img, cax=colorbar)
    bar.set_label("P50 latency (ms)", labelpad=7)
    bar.ax.tick_params(length=0, labelsize=8, pad=4)
    bar.outline.set_visible(False)


def finish(fig, out):
    fig.savefig(out, dpi=300)
    plt.close(fig)


def endurance_figure(live, serving, out):
    commits = live[(CORPORA[0], LIVE[0])]["commits"]
    fig, grid = paper("Stage 14  |  Live HTAP and post-churn serving",
                      f"{commits} durable commits per corpus  ·  Eight concurrent readers  ·  Generation-exact parity")
    legend(fig, ENGINE_LABELS, ENGINE_COLORS)
    written, wa = panel(fig, grid[0, 0], "A   Sustained writes", 2)
    physical = np.asarray(metric(live, LIVE, "physical_bytes_written")) / 1_000_000
    grouped(written, "Filesystem payload written (MB, log scale)", physical,
            ENGINE_COLORS[:4], log=True)
    grouped(wa, "Write amplification (physical / logical bytes, log scale)",
            metric(live, LIVE, "write_amp"), ENGINE_COLORS[:4], log=True)

    read, tails = panel(fig, grid[0, 1], "B   Live reads and durable commit tails", 2)
    grouped(read, "Live mixed throughput (requests/s, log scale)",
            metric(live, LIVE, "read_8c_qps"), ENGINE_COLORS[:4], log=True)
    commit_tails(tails, metric(live, LIVE, "commit_p95_ms"), metric(live, LIVE, "commit_p99_ms"))

    mix, = panel(fig, grid[1, 0], "C   Settled mixed throughput")
    grouped(mix, "Eight clients cycling Q1–Q5 (requests/s, log scale)",
            metric(serving, SERVING, "qps", ("MIXED",)), ENGINE_COLORS, log=True)

    cell = grid[1, 1]
    bounds = cell.get_position(fig)
    fig.text(bounds.x0, bounds.y1 + 0.052, "D   Settled per-query latency",
             fontweight="bold", fontsize=13, va="bottom")
    columns = cell.subgridspec(1, 2, width_ratios=(1, 0.035), wspace=0.10)
    heatmap(fig, fig.add_subplot(columns[0, 0]), fig.add_subplot(columns[0, 1]), serving)
    finish(fig, out)


def cloud_metric(rows, field):
    return [[float(rows[(corpus, bpk, policy)][field])
             for corpus in CORPORA for bpk in ("2", "4")] for policy in POLICIES]


def efficiency(ax, local, cloud):
    amax, native, tantivy = LOCAL
    metrics = [
        ("Disk footprint  ·  Tantivy / ASTRSC05", [
            float(local[(c, tantivy)]["total_disk_mb"]) /
            float(local[(c, amax)]["total_disk_mb"]) for c in CORPORA]),
        ("Cold open  ·  Tantivy / ASTRSC05", [
            float(local[(c, tantivy)]["cold_open_16_ms"]) /
            float(local[(c, amax)]["cold_open_16_ms"]) for c in CORPORA]),
    ]
    for engine, label in [(amax, "SQL"), (native, "Native")]:
        metrics.append((f"Mixed QPS  ·  ASTRSC05 {label} / Tantivy", [
            float(local[(c, engine)]["mixed_8c_qps"]) /
            float(local[(c, tantivy)]["mixed_8c_qps"]) for c in CORPORA]))
    for bpk in ("2", "4"):
        reductions = []
        for corpus in CORPORA:
            uniform = float(cloud[(corpus, bpk, "uniform")]["miss_s3_gets_per_query"])
            elastic = float(cloud[(corpus, bpk, "elastic")]["miss_s3_gets_per_query"])
            reductions.append(100 * (1 - elastic / uniform) if uniform else None)
        metrics.append((f"Cloud miss GET reduction  ·  {bpk} bpk", reductions))

    ax.set_axis_off()
    table = ax.table(
        cellText=[[label, *[
            "—" if value is None else f"{value:+.1f}%" if idx >= 4 else f"{value:.2f}×"
            for value in values]] for idx, (label, values) in enumerate(metrics)],
        colLabels=["Metric", *CORPUS_LABELS], cellLoc="center",
        colWidths=[0.53, 0.15, 0.17, 0.15], bbox=[0, 0.10, 1, 0.85],
    )
    table.auto_set_font_size(False)
    table.set_fontsize(9.5)
    for (row, col), cell in table.get_celld().items():
        cell.set_edgecolor("white")
        cell.set_linewidth(1.1)
        cell.set_facecolor("#e5edf6" if row == 0 else "#f1f5f9" if row % 2 else "#ffffff")
        cell.get_text().set_color(CHART_INK)
        if row == 0:
            cell.get_text().set_weight("bold")
        if col == 0:
            cell.get_text().set_ha("left")
            cell.PAD = 0.04
    ax.text(0, 0.025, "GET reduction is relative to Uniform.  —  means zero Uniform miss GETs.",
            fontsize=9, color="#496078", va="bottom")


def tenants_figure(local, cloud, out, *, full):
    profile = "All 8.40 million base documents" if full else "Quick smoke profile"
    fig, grid = paper("Stage 14  |  Sixteen tenants per corpus",
                      f"{profile}  ·  Zipf(2.0) tenant access  ·  Byte-matched cloud filters")
    colors = (ENGINE_COLORS[0], ENGINE_COLORS[1], ENGINE_COLORS[3])
    legend(fig, ("ASTRSC05 ElasticBF SQL", "ASTRSC05 ElasticBF Native", "Tantivy"),
           colors)
    disk, opened = panel(fig, grid[0, 0], "A   Local footprint and cold open", 2)
    shared = (LOCAL[0], LOCAL[2])
    paired = (colors[0], colors[2])
    grouped(disk, "Total disk footprint for 16 tenants (MB)", metric(local, shared, "total_disk_mb"), paired)
    grouped(opened, "Cold open for 16 tenants (ms, log scale)",
            metric(local, shared, "cold_open_16_ms"), paired, log=True)

    mixed, point = panel(fig, grid[0, 1], "B   Eight-client Zipf serving", 2)
    grouped(mixed, "Mixed serving (requests/s, log scale)",
            metric(local, LOCAL, "mixed_8c_qps"), colors, log=True)
    grouped(point, "Pure point misses (requests/s, log scale)",
            metric(local, LOCAL, "point_miss_8c_qps"), colors, log=True)

    gets, latency = panel(fig, grid[1, 0], "C   Modeled S3 Standard  ·  20 ms per GET", 2)
    labels = [f"{name}\n{bpk} bpk" for name in CORPUS_LABELS for bpk in (2, 4)]
    grouped(gets, "Range GETs per point miss", cloud_metric(cloud, "miss_s3_gets_per_query"),
            POLICY_COLORS, labels)
    gets.legend([Patch(facecolor=color) for color in POLICY_COLORS], ["Uniform", "ElasticBF"],
                loc="upper right", fontsize=9)
    grouped(latency, "Mean cloud latency across hits and misses (ms)",
            cloud_metric(cloud, "mean_cloud_ms"), POLICY_COLORS, labels)

    ratios, = panel(fig, grid[1, 1], "D   Space and serving efficiency")
    efficiency(ratios, local, cloud)
    finish(fig, out)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--in-dir", type=Path, default=Path("docs"))
    parser.add_argument("--out-dir", type=Path, default=Path("docs/figures"))
    args = parser.parse_args()
    live = load(args.in_dir / "stage14-htap-endurance.csv", ("corpus", "engine"))
    serving = load(args.in_dir / "stage14-8c-mixed-qps.csv", ("corpus", "engine", "query_id"))
    local = load(args.in_dir / "stage14-multitenant-tight-ram.csv", ("corpus", "engine"))
    cloud = load(args.in_dir / "stage14-multitenant-cloud-s3.csv", ("corpus", "budget_bpk", "policy"))
    args.out_dir.mkdir(parents=True, exist_ok=True)
    endurance_figure(live, serving, args.out_dir / "fig66_stage14_htap_endurance_and_8c_qps.png")
    tenants_figure(local, cloud, args.out_dir / "fig67_stage14_16tenant_tight_ram_showdown.png",
                   full=all(row["commits"] == "80" for row in live.values()))


if __name__ == "__main__":
    main()
