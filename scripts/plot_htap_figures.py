#!/usr/bin/env python3
"""Generate publication-grade 300 DPI figures for the HTAP Columnar PAX LSM vs. DuckDB 2.0 study.

Usage:
    uv run --with matplotlib --with numpy scripts/plot_htap_figures.py
"""

from __future__ import annotations

import ast
import csv
from pathlib import Path

import matplotlib as mpl
import matplotlib.pyplot as plt
from matplotlib.patches import Patch
import numpy as np

ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"
FIG_DIR = DOCS / "figures"

# Consistent colorblind-friendly academic palette matching Stages 1 & 2
C_ROW = "#9ca3af"          # Cool gray (Row LSM v1 baseline)
C_HTAP = "#1f5a8c"         # Deep steel blue (HTAP PAX LSM v2)
C_HTAP_LIGHT = "#3b82f6"   # Bright steel blue (secondary accent)
C_DUCK_IDX = "#2a7b5f"     # Deep teal-green (DuckDB 2.0 ART Indexed)
C_DUCK_SCAN = "#c0392b"    # Brick red (DuckDB 2.0 Scan / No Index)
C_AMBER = "#d97706"        # Warm amber
C_PURPLE = "#7c3aed"       # Royal purple


def configure_style() -> None:
    mpl.rcParams.update(
        {
            "font.family": "sans-serif",
            "font.sans-serif": ["Helvetica Neue", "Arial", "DejaVu Sans"],
            "font.size": 10,
            "axes.titlesize": 11,
            "axes.titleweight": "bold",
            "axes.labelsize": 10,
            "axes.edgecolor": "#374151",
            "axes.linewidth": 0.9,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.grid": True,
            "grid.color": "#d1d5db",
            "grid.linestyle": "--",
            "grid.linewidth": 0.6,
            "grid.alpha": 0.75,
            "xtick.labelsize": 9,
            "ytick.labelsize": 9,
            "legend.fontsize": 8.0,
            "legend.frameon": True,
            "legend.facecolor": "white",
            "legend.edgecolor": "#d1d5db",
            "legend.framealpha": 0.94,
            "figure.facecolor": "white",
            "savefig.dpi": 300,
            "savefig.bbox": "tight",
            "savefig.pad_inches": 0.14,
        }
    )


def load_rows(name: str) -> list[dict[str, str]]:
    with (DOCS / name).open(newline="") as f:
        return list(csv.DictReader(f))


def median_list(cell: str) -> float:
    vals = ast.literal_eval(cell)
    return float(np.median(vals))


def fig12_three_way_latency() -> None:
    rows = load_rows("jsonbench-htap-comparison.csv")
    lookup = {(r["query"], r["htap_mode"], r["cache"]): r for r in rows if r["metric"] == "query"}

    queries = ["JQ1", "JQ2", "JQ3", "JQ4", "JQ5", "JQ6", "JQ6-json"]
    q_labels = [
        "JQ1\nFull\nGROUP BY",
        "JQ2\nCOUNT\nDISTINCT",
        "JQ3\nDID Lookup\n+ Payload",
        "JQ4\nDID\nIndex-Only",
        "JQ5\nHist. 30s\nWindow",
        "JQ6\nRecent 30s\n+ Filter",
        "JQ6-json\nRecent 30s\n+ JSON UDF",
    ]

    row_cold = [float(lookup[(q, "single", "cold")]["row_lsm_ms"]) for q in queries]
    htap_cold = [float(lookup[(q, "single", "cold")]["htap_lsm_ms"]) for q in queries]
    idx_cold = [float(lookup[(q, "single", "cold")]["duckdb_indexed_ms"]) for q in queries]
    scan_cold = [float(lookup[(q, "single", "cold")]["duckdb_scan_ms"]) for q in queries]

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(13.6, 5.1), gridspec_kw={"width_ratios": [1.42, 1.0]}
    )

    # Panel (a): 4-way cold median latency (log scale)
    x = np.arange(len(queries))
    w = 0.20
    b_row = ax1.bar(x - 1.5 * w, row_cold, w * 0.94, color=C_ROW, alpha=0.88, label="Row LSM v1 (Baseline)")
    b_htap = ax1.bar(x - 0.5 * w, htap_cold, w * 0.94, color=C_HTAP, alpha=0.96, label="HTAP PAX LSM v2 (Ours)")
    b_idx = ax1.bar(x + 0.5 * w, idx_cold, w * 0.94, color=C_DUCK_IDX, alpha=0.92, label="DuckDB 2.0.1 (ART Indexed)")
    b_scan = ax1.bar(x + 1.5 * w, scan_cold, w * 0.94, color=C_DUCK_SCAN, alpha=0.88, label="DuckDB 2.0.1 (Scan / No Index)")

    def fmt_ms(v: float) -> str:
        if v < 1.0:
            return f"{v:.2f}"
        if v < 10.0:
            return f"{v:.1f}"
        return f"{v:.0f}"

    for bars, col in [(b_row, "#4b5563"), (b_htap, "#123a5c"), (b_idx, "#14532d"), (b_scan, "#7f1d1d")]:
        for rect in bars:
            h = rect.get_height()
            ax1.text(
                rect.get_x() + rect.get_width() / 2,
                h * 1.14,
                fmt_ms(h),
                ha="center",
                va="bottom",
                fontsize=6.5,
                fontweight="bold",
                color=col,
                rotation=90,
            )

    # Highlight massive v1 -> v2 drops on JQ1 and JQ5
    ax1.annotate(
        "60x faster\n(0 B raw_json)",
        xy=(0 - 0.5 * w, htap_cold[0] * 1.9),
        xytext=(0.75, 2500),
        ha="center",
        fontsize=7.6,
        fontweight="bold",
        color=C_HTAP,
        bbox=dict(boxstyle="round,pad=0.20", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_HTAP, lw=1.0, connectionstyle="arc3,rad=0.14"),
    )
    ax1.annotate(
        "40x faster\n(filter-ordered pages)",
        xy=(4 - 0.5 * w, htap_cold[4] * 1.9),
        xytext=(3.05, 1900),
        ha="center",
        fontsize=7.6,
        fontweight="bold",
        color=C_HTAP,
        bbox=dict(boxstyle="round,pad=0.20", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_HTAP, lw=1.0, connectionstyle="arc3,rad=-0.14"),
    )

    ax1.set_yscale("log")
    ax1.set_ylim(0.08, 12000)
    ax1.set_xticks(x)
    ax1.set_xticklabels(q_labels, fontsize=8.0)
    ax1.set_ylabel("Cold Median Query Latency (ms, log scale)")
    ax1.set_title("(a) Cold-Cache Latency: Row LSM v1 vs. HTAP PAX v2 vs. DuckDB 2.0")
    ax1.legend(loc="upper right", fontsize=7.3, ncol=1)

    # Panel (b): Warm Speedup Frontier (HTAP PAX v2 vs DuckDB 2.0.1)
    order = ["JQ4", "JQ3", "JQ6", "JQ2", "JQ6-json", "JQ5", "JQ1"]
    order_labels = [
        "JQ4 (Index-Only)",
        "JQ3 (DID + JSON)",
        "JQ6 (Recent 30s)",
        "JQ2 (COUNT DIST.)",
        "JQ6-json (30s+UDF)",
        "JQ5 (Hist. 30s)",
        "JQ1 (GROUP BY)",
    ]
    ratio_scan = [float(lookup[(q, "single", "warm")]["duckdb_scan_over_htap"]) for q in order]
    ratio_idx = [float(lookup[(q, "single", "warm")]["duckdb_indexed_over_htap"]) for q in order]

    y = np.arange(len(order))
    h_bar = 0.34
    log_scan = np.log10(ratio_scan)
    log_idx = np.log10(ratio_idx)

    ax2.barh(
        y - h_bar / 2,
        log_scan,
        h_bar * 0.92,
        color=[C_HTAP if v >= 0 else C_DUCK_SCAN for v in log_scan],
        alpha=0.92,
    )
    ax2.barh(
        y + h_bar / 2,
        log_idx,
        h_bar * 0.92,
        color=[C_HTAP_LIGHT if v >= 0 else C_DUCK_IDX for v in log_idx],
        alpha=0.92,
    )
    ax2.axvline(0.0, color="#111827", lw=1.1)

    for i, (r_s, r_i) in enumerate(zip(ratio_scan, ratio_idx)):
        if r_s >= 1.0:
            ax2.text(
                np.log10(r_s) + 0.05,
                y[i] - h_bar / 2,
                f"HTAP {r_s:.1f}x" if r_s >= 10 else f"HTAP {r_s:.2f}x",
                va="center",
                ha="left",
                fontsize=7.3,
                fontweight="bold",
                color=C_HTAP,
            )
        else:
            ax2.text(
                np.log10(r_s) - 0.05,
                y[i] - h_bar / 2,
                f"Duck {1.0 / r_s:.2f}x",
                va="center",
                ha="right",
                fontsize=7.3,
                fontweight="bold",
                color="#7f1d1d",
            )
        if r_i >= 1.0:
            ax2.text(
                np.log10(r_i) + 0.05,
                y[i] + h_bar / 2,
                f"HTAP {r_i:.1f}x" if r_i >= 10 else f"HTAP {r_i:.2f}x",
                va="center",
                ha="left",
                fontsize=7.3,
                fontweight="bold",
                color="#1d4ed8",
            )
        else:
            ax2.text(
                np.log10(r_i) - 0.05,
                y[i] + h_bar / 2,
                f"Duck {1.0 / r_i:.2f}x",
                va="center",
                ha="right",
                fontsize=7.3,
                fontweight="bold",
                color="#14532d",
            )

    ax2.set_yticks(y)
    ax2.set_yticklabels(order_labels, fontsize=8.2)
    ax2.invert_yaxis()
    ax2.set_xlim(-1.55, 2.95)
    ax2.set_xticks([-1, 0, 1, 2])
    ax2.set_xticklabels(["Duck\n10x", "1x\n(Tie)", "HTAP\n10x", "HTAP\n100x"], fontsize=8.0)
    ax2.set_xlabel("Warm-Cache Relative Speedup (log10 scale)")
    ax2.set_title("(b) Warm Speedup Frontier: HTAP PAX v2 Wins 4/7 vs. DuckDB ART!")

    legend_handles = [
        Patch(facecolor=C_HTAP, label="HTAP faster vs. DuckDB Scan"),
        Patch(facecolor=C_HTAP_LIGHT, label="HTAP faster vs. DuckDB ART"),
        Patch(facecolor=C_DUCK_SCAN, label="DuckDB Scan faster"),
        Patch(facecolor=C_DUCK_IDX, label="DuckDB ART faster"),
    ]
    ax2.legend(handles=legend_handles, loc="lower right", fontsize=7.1)

    fig.suptitle(
        "Figure 12: Bluesky 1M HTAP Revenge — PAX Columnar LSM + Merge-Free Bitmap vs. DuckDB 2.0.1 (Single-Threaded, 943,687 Live Rows)",
        y=1.02,
        fontsize=10.8,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig12_htap_three_way_latency.png")
    plt.close(fig)


def fig13_io_and_speedup_breakdown() -> None:
    htap_rows = load_rows("jsonbench-htap-lsm.csv")
    comp_rows = load_rows("jsonbench-htap-comparison.csv")

    htap_q = {
        (r["query"], r["cache"]): r
        for r in htap_rows
        if r["metric"] == "query" and r["mode"] == "single"
    }
    comp_q = {
        (r["query"], r["cache"]): r
        for r in comp_rows
        if r["metric"] == "query" and r["htap_mode"] == "single"
    }

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(13.0, 4.7), gridspec_kw={"width_ratios": [1.12, 1.05]}
    )

    # Panel (a): Exact HTAP PAX column bytes read per query (MB, stacked horizontal)
    queries = ["JQ4", "JQ1", "JQ3", "JQ5", "JQ2", "JQ6"]
    q_labels = [
        "JQ4 (Index-Only)",
        "JQ1 (GROUP BY)",
        "JQ3 (DID + JSON)",
        "JQ5 (Hist. 30s)",
        "JQ2 (COUNT DIST.)",
        "JQ6 / JQ6-json",
    ]
    dict_mb = []
    time_mb = []
    did_pk_mb = []
    json_mb = []
    for q in queries:
        r = htap_q[(q, "cold")]
        d_b = (
            median_list(r["collection_bytes_read"])
            + median_list(r["kind_bytes_read"])
            + median_list(r["operation_bytes_read"])
        )
        t_b = median_list(r["time_us_bytes_read"])
        p_b = (
            median_list(r["did_bytes_read"])
            + median_list(r["primary_key_bytes_read"])
            + median_list(r["sequence_bytes_read"])
        )
        j_b = median_list(r["raw_json_bytes_read"])
        dict_mb.append(d_b / 1e6)
        time_mb.append(t_b / 1e6)
        did_pk_mb.append(p_b / 1e6)
        json_mb.append(j_b / 1e6)

    y = np.arange(len(queries))
    dict_arr = np.array(dict_mb)
    time_arr = np.array(time_mb)
    did_arr = np.array(did_pk_mb)
    json_arr = np.array(json_mb)
    totals = dict_arr + time_arr + did_arr + json_arr

    h = 0.56
    ax1.barh(y, dict_arr, h, color=C_DUCK_IDX, alpha=0.92, label="Dict cols (collection/kind/op)")
    ax1.barh(y, time_arr, h, left=dict_arr, color=C_AMBER, alpha=0.92, label="time_us (i64 vector)")
    ax1.barh(y, did_arr, h, left=dict_arr + time_arr, color=C_HTAP, alpha=0.92, label="did / pk / seq")
    ax1.barh(
        y,
        json_arr,
        h,
        left=dict_arr + time_arr + did_arr,
        color=C_DUCK_SCAN,
        alpha=0.88,
        label="raw_json (filter-clustered pages)",
    )

    notes = [
        "0.00 MB (0 primary reads)",
        "1.03 MB (0 B raw_json, 0 B pk)",
        "2.54 MB (5 chunks, 150 rows)",
        "30.80 MB (95.3% raw_json skipped!)",
        "38.27 MB (0 B raw_json, 0 B pk)",
        "50.98 MB (186/317 stripes pruned)",
    ]
    for i, (tot, note) in enumerate(zip(totals, notes)):
        ax1.text(
            tot + 1.2,
            y[i],
            note,
            va="center",
            ha="left",
            fontsize=7.6,
            fontweight="bold",
            color="#111827",
        )

    ax1.set_yticks(y)
    ax1.set_yticklabels(q_labels, fontsize=8.3)
    ax1.invert_yaxis()
    ax1.set_xlim(0, 96)
    ax1.set_xlabel("Exact Primary Column Bytes Read per Cold Query (MB, vs. ~585 MB Row LSM Scan)")
    ax1.set_title("(a) PAX Column Projection & Filter-Clustered Page I/O Reduction")
    ax1.legend(loc="upper right", fontsize=7.4)

    # Panel (b): Speedup of HTAP PAX v2 over Row LSM v1 (Cold & Warm, log scale)
    s_queries = ["JQ1", "JQ5", "JQ6", "JQ2", "JQ6-json", "JQ3", "JQ4"]
    s_labels = [
        "JQ1\n(GROUP BY)",
        "JQ5\n(Hist. 30s)",
        "JQ6\n(Recent 30s)",
        "JQ2\n(DISTINCT)",
        "JQ6-json\n(+JSON UDF)",
        "JQ3\n(DID+JSON)",
        "JQ4\n(Index-Only)",
    ]
    sp_cold = [float(comp_q[(q, "cold")]["row_lsm_over_htap"]) for q in s_queries]
    sp_warm = [float(comp_q[(q, "warm")]["row_lsm_over_htap"]) for q in s_queries]

    x2 = np.arange(len(s_queries))
    w2 = 0.36
    b1 = ax2.bar(x2 - w2 / 2, sp_cold, w2 * 0.94, color=C_HTAP, alpha=0.92, label="Cold Speedup (Row v1 / HTAP v2)")
    b2 = ax2.bar(x2 + w2 / 2, sp_warm, w2 * 0.94, color=C_HTAP_LIGHT, alpha=0.92, label="Warm Speedup (Row v1 / HTAP v2)")

    for bars, col in [(b1, "#123a5c"), (b2, "#1d4ed8")]:
        for rect in bars:
            val = rect.get_height()
            ax2.text(
                rect.get_x() + rect.get_width() / 2,
                val * 1.12,
                f"{val:.0f}x" if val >= 10 else f"{val:.1f}x",
                ha="center",
                va="bottom",
                fontsize=7.3,
                fontweight="bold",
                color=col,
            )

    ax2.annotate(
        "fill_cache=false eliminates v1\nwarm-cache LRU thrashing\n(cold/warm within <3%!)",
        xy=(1.18, sp_warm[1]),
        xytext=(3.8, 52),
        ha="center",
        fontsize=7.6,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.22", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_HTAP, lw=1.0, connectionstyle="arc3,rad=0.14"),
    )

    ax2.set_yscale("log")
    ax2.set_ylim(1.0, 145)
    ax2.set_xticks(x2)
    ax2.set_xticklabels(s_labels, fontsize=7.8)
    ax2.set_ylabel("Speedup Over Row LSM v1 (x faster, log scale)")
    ax2.set_title("(b) End-to-End Acceleration: HTAP PAX v2 Over Row LSM v1")
    ax2.legend(loc="lower left", fontsize=7.5)

    fig.suptitle(
        "Figure 13: Why HTAP PAX LSM Works — Zero-Raw-JSON Narrow Scans, Filter-Clustered Pages & Scan Cache Bypass",
        y=1.02,
        fontsize=10.8,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig13_htap_io_and_pruning_breakdown.png")
    plt.close(fig)


def fig14_wal_group_commit() -> None:
    row_lsm = load_rows("jsonbench-lsm.csv")
    htap_lsm = load_rows("jsonbench-htap-lsm.csv")
    duck = load_rows("jsonbench-duckdb.csv")

    def find_row(rows: list[dict[str, str]], **kw: str) -> dict[str, str]:
        return next(r for r in rows if all(r[k] == v for k, v in kw.items()))

    r_s = find_row(row_lsm, metric="historical", mode="single")
    h_s = find_row(htap_lsm, metric="historical", mode="single")
    h_m = find_row(htap_lsm, metric="historical", mode="microbatch")
    ds_s = find_row(duck, engine="duckdb-scan", metric="historical", mode="single")
    ds_m = find_row(duck, engine="duckdb-scan", metric="historical", mode="microbatch")
    di_s = find_row(duck, engine="duckdb-indexed", metric="historical", mode="single")
    di_m = find_row(duck, engine="duckdb-indexed", metric="historical", mode="microbatch")

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(12.8, 4.7), gridspec_kw={"width_ratios": [1.22, 1.0]}
    )

    # Panel (a): 50k Historical Online Mutation Throughput (Single vs 1k Microbatch, log scale)
    labels = [
        "DuckDB Scan\n(1 op/txn)",
        "Row LSM v1\n(1 op/txn,\n3x fsync)",
        "HTAP LSM v2\n(1 op/txn,\n1x fsync)",
        "DuckDB ART\n(1 op/txn)",
        "DuckDB Scan\n(1k batch)",
        "DuckDB ART\n(1k batch)",
        "HTAP LSM v2\n(1k Group\nCommit)",
    ]
    ops = [
        float(ds_s["ops_per_sec"]),
        float(r_s["ops_per_sec"]),
        float(h_s["ops_per_sec"]),
        float(di_s["ops_per_sec"]),
        float(ds_m["ops_per_sec"]),
        float(di_m["ops_per_sec"]),
        float(h_m["ops_per_sec"]),
    ]
    colors = [C_DUCK_SCAN, C_ROW, C_HTAP, C_DUCK_IDX, "#e07a5f", "#52b788", C_HTAP_LIGHT]

    x1 = np.arange(len(labels))
    bars1 = ax1.bar(x1, ops, 0.58, color=colors, alpha=0.93)
    ax1.axvline(3.5, color="#6b7280", ls=":", lw=1.2)
    ax1.text(1.5, 95000, "Single-Op Commits (1 op/txn)", ha="center", va="top", fontsize=8.1, fontweight="bold", color="#374151")
    ax1.text(5.0, 95000, "Microbatch (1,000 ops/txn)", ha="center", va="top", fontsize=8.1, fontweight="bold", color="#374151")

    for rect, val in zip(bars1, ops):
        ax1.text(
            rect.get_x() + rect.get_width() / 2,
            val * 1.18,
            f"{val:,.0f}",
            ha="center",
            va="bottom",
            fontsize=7.6,
            fontweight="bold",
            color="#111827",
        )

    ax1.annotate(
        "2.8x vs v1 (3->1 fsync)\n6.1x vs DuckDB Scan",
        xy=(2.0, ops[2] * 1.8),
        xytext=(1.45, 9500),
        ha="center",
        fontsize=7.4,
        fontweight="bold",
        color=C_HTAP,
        bbox=dict(boxstyle="round,pad=0.20", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_HTAP, lw=1.0),
    )
    ax1.annotate(
        "4.94x faster than\nDuckDB ART 1k!",
        xy=(6.0, ops[6] * 0.72),
        xytext=(4.65, 24000),
        ha="center",
        fontsize=7.6,
        fontweight="bold",
        color="#1d4ed8",
        bbox=dict(boxstyle="round,pad=0.20", fc="#dbeafe", ec="#3b82f6", lw=0.8),
        arrowprops=dict(arrowstyle="->", color="#1d4ed8", lw=1.1),
    )

    ax1.set_yscale("log")
    ax1.set_ylim(10, 140000)
    ax1.set_xticks(x1)
    ax1.set_xticklabels(labels, fontsize=7.5)
    ax1.set_ylabel("Online Mutation Throughput (ops/s, log scale)")
    ax1.set_title("(a) 50,000 Historical Online Mutations: Throughput (ops/s)")

    # Panel (b): Commit Latency (p50 & p99, ms, log scale) — Single & Microbatch
    lat_labels = [
        "Row LSM v1\n(1 op)",
        "HTAP v2\n(1 op)",
        "DuckDB ART\n(1 op)",
        "HTAP v2\n(1k batch)",
        "DuckDB Scan\n(1k batch)",
        "DuckDB ART\n(1k batch)",
    ]
    p50s = [
        float(r_s["p50_ms"]),
        float(h_s["p50_ms"]),
        float(di_s["p50_ms"]),
        float(h_m["p50_ms"]),
        float(ds_m["p50_ms"]),
        float(di_m["p50_ms"]),
    ]
    p99s = [
        float(r_s["p99_ms"]),
        float(h_s["p99_ms"]),
        float(di_s["p99_ms"]),
        float(h_m["p99_ms"]),
        float(ds_m["p99_ms"]),
        float(di_m["p99_ms"]),
    ]

    x2 = np.arange(len(lat_labels))
    w2 = 0.35
    b_p50 = ax2.bar(x2 - w2 / 2, p50s, w2 * 0.94, color=C_HTAP, alpha=0.92, label="p50 Transaction Latency (ms)")
    b_p99 = ax2.bar(x2 + w2 / 2, p99s, w2 * 0.94, color=C_AMBER, alpha=0.92, label="p99 Transaction Latency (ms)")

    ax2.axvline(2.5, color="#6b7280", ls=":", lw=1.2)

    def fmt_lat(v: float) -> str:
        if v < 1.0:
            return f"{v:.2f}"
        if v < 10.0:
            return f"{v:.1f}"
        return f"{v:.0f}"

    for bars, col in [(b_p50, "#123a5c"), (b_p99, "#92400e")]:
        for rect in bars:
            val = rect.get_height()
            ax2.text(
                rect.get_x() + rect.get_width() / 2,
                val * 1.16,
                fmt_lat(val),
                ha="center",
                va="bottom",
                fontsize=7.2,
                fontweight="bold",
                color=col,
                rotation=90,
            )

    ax2.annotate(
        "18.7x lower p99 tail\nthan DuckDB ART 1k!\n(87 ms vs 1,630 ms)",
        xy=(3.18, p99s[3] * 1.9),
        xytext=(3.75, 11500),
        ha="center",
        fontsize=7.4,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.20", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_HTAP, lw=1.0),
    )

    ax2.set_yscale("log")
    ax2.set_ylim(0.2, 42000)
    ax2.set_xticks(x2)
    ax2.set_xticklabels(lat_labels, fontsize=7.6)
    ax2.set_ylabel("End-to-End Transaction Latency (ms, log scale)")
    ax2.set_title("(b) Commit Tail Latency: Single-Op & 1k Microbatch")
    ax2.legend(loc="upper left", fontsize=7.4)

    fig.suptitle(
        "Figure 14: Authoritative Single-WAL & 1,000-Op Group Commit — 34,415 ops/s & 18.7x Lower Tail Latency Than DuckDB 2.0",
        y=1.02,
        fontsize=10.8,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig14_htap_wal_group_commit.png")
    plt.close(fig)


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig12_three_way_latency()
    fig13_io_and_speedup_breakdown()
    fig14_wal_group_commit()
    print(f"Generated 3 HTAP publication figures in {FIG_DIR}")


if __name__ == "__main__":
    main()
