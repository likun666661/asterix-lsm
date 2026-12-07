#!/usr/bin/env python3
"""Generate publication-grade 300 DPI figures for the Bluesky 1M JSONBench vs. DuckDB 2.0 study.

Usage:
    uv run --with matplotlib --with numpy scripts/plot_jsonbench_figures.py
"""

from __future__ import annotations

import csv
from pathlib import Path

import matplotlib as mpl
import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"
FIG_DIR = DOCS / "figures"

# Consistent colorblind-friendly academic palette matching Stages 1 & 2
C_LSM = "#1f5a8c"          # Deep steel blue (asterix-lsm + DataFusion)
C_DUCK_SCAN = "#c0392b"    # Brick red (DuckDB scan / no index)
C_DUCK_IDX = "#2a7b5f"     # Deep teal-green (DuckDB ART indexed)
C_DUCK_SCAN_MB = "#e07a5f" # Muted salmon (DuckDB scan 1k microbatch)
C_DUCK_IDX_MB = "#52b788"  # Lighter green (DuckDB indexed 1k microbatch)
C_AMBER = "#d97706"        # Warm amber highlight
C_GRAY = "#6b7280"         # Neutral slate gray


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
            "legend.fontsize": 8.2,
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


def fig9_query_latency() -> None:
    comp_rows = load_rows("jsonbench-comparison.csv")
    lookup = {
        (r["query"], r["cache"], r["duckdb_engine"], r["duckdb_mutation_mode"]): r
        for r in comp_rows
    }

    queries = ["JQ1", "JQ2", "JQ3", "JQ4", "JQ5", "JQ6", "JQ6-json"]
    q_labels = [
        "JQ1\nFull\nGROUP BY",
        "JQ2\nCOUNT\nDISTINCT",
        "JQ3\nDID Lookup\n+ Payload",
        "JQ4\nDID\nIndex-Only",
        "JQ5\nHist. 30s\nZone Map",
        "JQ6\nRecent 30s\n+ Filter",
        "JQ6-json\nRecent 30s\n+ JSON UDF",
    ]

    lsm_cold = [float(lookup[(q, "cold", "duckdb-scan", "single")]["lsm_median_ms"]) for q in queries]
    scan_cold = [float(lookup[(q, "cold", "duckdb-scan", "single")]["duckdb_median_ms"]) for q in queries]
    idx_cold = [float(lookup[(q, "cold", "duckdb-indexed", "single")]["duckdb_median_ms"]) for q in queries]

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(13.2, 4.9), gridspec_kw={"width_ratios": [1.38, 1.0]}
    )

    # Panel (a): Cold median latency (log scale)
    x = np.arange(len(queries))
    w = 0.255
    b_lsm = ax1.bar(x - w, lsm_cold, w * 0.94, color=C_LSM, alpha=0.94, label="asterix-lsm + DataFusion 56")
    b_idx = ax1.bar(x, idx_cold, w * 0.94, color=C_DUCK_IDX, alpha=0.92, label="DuckDB 2.0.1 (ART Indexed)")
    b_scan = ax1.bar(x + w, scan_cold, w * 0.94, color=C_DUCK_SCAN, alpha=0.90, label="DuckDB 2.0.1 (No Index / Scan)")

    # Highlight the secondary-index zone where LSM wins decisively
    ax1.axvspan(1.55, 3.45, color="#dbeafe", alpha=0.38, zorder=0)
    ax1.text(
        2.5,
        2400,
        "LSM Secondary Index Wins\n(5.7x-42.8x faster cold)",
        ha="center",
        va="top",
        fontsize=8.0,
        fontweight="bold",
        color=C_LSM,
        bbox=dict(boxstyle="round,pad=0.22", fc="#eff6ff", ec="#60a5fa", lw=0.8),
    )

    def fmt_ms(v: float) -> str:
        if v < 1.0:
            return f"{v:.2f}"
        if v < 10.0:
            return f"{v:.1f}"
        return f"{v:.0f}"

    for bars, col in [(b_lsm, "#123a5c"), (b_idx, "#14532d"), (b_scan, "#7f1d1d")]:
        for rect in bars:
            h = rect.get_height()
            ax1.text(
                rect.get_x() + rect.get_width() / 2,
                h * 1.15,
                fmt_ms(h),
                ha="center",
                va="bottom",
                fontsize=7.0,
                fontweight="bold",
                color=col,
                rotation=90,
            )

    ax1.set_yscale("log")
    ax1.set_ylim(0.15, 3600)
    ax1.set_xticks(x)
    ax1.set_xticklabels(q_labels, fontsize=8.0)
    ax1.set_ylabel("Cold Median Query Latency (ms, log scale)")
    ax1.set_title("(a) Cold-Cache Query Latency Across 7 Bluesky SQL Workloads")
    ax1.legend(loc="upper right", fontsize=7.6, ncol=1)

    # Panel (b): Warm relative speedup (DuckDB / LSM, log scale diverging at 1.0)
    # > 1.0 means asterix-lsm is faster; < 1.0 means DuckDB is faster
    order = ["JQ4", "JQ3", "JQ6-json", "JQ6", "JQ2", "JQ5", "JQ1"]
    order_labels = [
        "JQ4 (Index-Only)",
        "JQ3 (DID + JSON)",
        "JQ6-json (30s+UDF)",
        "JQ6 (Recent 30s)",
        "JQ2 (COUNT DIST.)",
        "JQ5 (Hist. 30s)",
        "JQ1 (GROUP BY)",
    ]
    ratio_idx = [float(lookup[(q, "warm", "duckdb-indexed", "single")]["duckdb_over_lsm"]) for q in order]
    ratio_scan = [float(lookup[(q, "warm", "duckdb-scan", "single")]["duckdb_over_lsm"]) for q in order]

    y = np.arange(len(order))
    h_bar = 0.34
    # Plot log10(ratio) as horizontal bars from 0 so diverging direction is immediately legible
    log_idx = np.log10(ratio_idx)
    log_scan = np.log10(ratio_scan)

    bars_s = ax2.barh(
        y - h_bar / 2,
        log_scan,
        h_bar * 0.92,
        color=[C_LSM if v > 0 else C_DUCK_SCAN for v in log_scan],
        alpha=0.88,
        label="vs. DuckDB Scan (No Index)",
    )
    bars_i = ax2.barh(
        y + h_bar / 2,
        log_idx,
        h_bar * 0.92,
        color=["#3b82f6" if v > 0 else C_DUCK_IDX for v in log_idx],
        alpha=0.92,
        label="vs. DuckDB ART Indexed",
    )

    ax2.axvline(0.0, color="#111827", lw=1.1)

    for i, (r_s, r_i) in enumerate(zip(ratio_scan, ratio_idx)):
        # Scan label
        if r_s >= 1.0:
            ax2.text(
                np.log10(r_s) + 0.06,
                y[i] - h_bar / 2,
                f"LSM {r_s:.1f}x",
                va="center",
                ha="left",
                fontsize=7.4,
                fontweight="bold",
                color=C_LSM,
            )
        else:
            ax2.text(
                np.log10(r_s) - 0.06,
                y[i] - h_bar / 2,
                f"Duck {1.0 / r_s:.1f}x",
                va="center",
                ha="right",
                fontsize=7.4,
                fontweight="bold",
                color="#7f1d1d",
            )
        # Indexed label
        if r_i >= 1.0:
            ax2.text(
                np.log10(r_i) + 0.06,
                y[i] + h_bar / 2,
                f"LSM {r_i:.1f}x",
                va="center",
                ha="left",
                fontsize=7.4,
                fontweight="bold",
                color="#1d4ed8",
            )
        else:
            ax2.text(
                np.log10(r_i) - 0.06,
                y[i] + h_bar / 2,
                f"Duck {1.0 / r_i:.1f}x",
                va="center",
                ha="right",
                fontsize=7.4,
                fontweight="bold",
                color="#14532d",
            )

    ax2.set_yticks(y)
    ax2.set_yticklabels(order_labels, fontsize=8.3)
    ax2.invert_yaxis()
    ax2.set_xlim(-3.50, 2.85)
    ax2.set_xticks([-2, -1, 0, 1, 2])
    ax2.set_xticklabels(["Duck\n100x", "Duck\n10x", "1x\n(Tie)", "LSM\n10x", "LSM\n100x"], fontsize=8.0)
    ax2.set_xlabel("Warm-Cache Relative Speedup (log10 scale)")
    ax2.set_title("(b) Warm Speedup Frontier: LSM vs. Columnar OLAP")

    # Custom clean legend for Panel (b)
    from matplotlib.patches import Patch

    legend_handles = [
        Patch(facecolor=C_LSM, label="LSM faster vs. DuckDB Scan"),
        Patch(facecolor="#3b82f6", label="LSM faster vs. DuckDB ART"),
        Patch(facecolor=C_DUCK_SCAN, label="DuckDB Scan faster"),
        Patch(facecolor=C_DUCK_IDX, label="DuckDB ART faster"),
    ]
    ax2.legend(handles=legend_handles, loc="lower right", fontsize=7.2)

    fig.suptitle(
        "Figure 9: Bluesky 1M JSONBench SQL Latency — asterix-lsm + DataFusion vs. DuckDB 2.0.1 (943,687 Live Rows, Exact Match)",
        y=1.02,
        fontsize=11.0,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig9_jsonbench_query_latency.png")
    plt.close(fig)


def fig10_mutations_and_ingest() -> None:
    lsm_rows = load_rows("jsonbench-lsm.csv")
    duck_rows = load_rows("jsonbench-duckdb.csv")

    def find_row(rows: list[dict[str, str]], **kw: str) -> dict[str, str]:
        return next(r for r in rows if all(r[k] == v for k, v in kw.items()))

    lsm_nat = find_row(lsm_rows, metric="native_total")
    ds_nat = find_row(duck_rows, engine="duckdb-scan", metric="native_total")
    di_nat = find_row(duck_rows, engine="duckdb-indexed", metric="native_total")

    lsm_mut = find_row(lsm_rows, metric="historical", mode="single")
    ds_mut_1 = find_row(duck_rows, engine="duckdb-scan", mode="single", metric="historical")
    ds_mut_1k = find_row(duck_rows, engine="duckdb-scan", mode="microbatch", metric="historical")
    di_mut_1 = find_row(duck_rows, engine="duckdb-indexed", mode="single", metric="historical")
    di_mut_1k = find_row(duck_rows, engine="duckdb-indexed", mode="microbatch", metric="historical")

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(12.6, 4.6), gridspec_kw={"width_ratios": [0.95, 1.35]}
    )

    # Panel (a): 1M Native Replay throughput & disk footprint
    nat_labels = [
        "asterix-lsm\n(3 Trees,\nBuffered WAL)",
        "DuckDB Scan\n(50k MERGE\nWaves)",
        "DuckDB ART\n(50k MERGE\nWaves + PK/DID)",
    ]
    nat_ops = [
        float(lsm_nat["ops_per_sec"]) / 1000.0,
        float(ds_nat["ops_per_sec"]) / 1000.0,
        float(di_nat["ops_per_sec"]) / 1000.0,
    ]
    nat_mb = [
        float(lsm_nat["disk_bytes"]) / 1e6,
        float(ds_nat["disk_bytes"]) / 1e6,
        float(di_nat["disk_bytes"]) / 1e6,
    ]
    nat_sec = [
        float(lsm_nat["elapsed_ms"]) / 1000.0,
        float(ds_nat["elapsed_ms"]) / 1000.0,
        float(di_nat["elapsed_ms"]) / 1000.0,
    ]
    nat_colors = [C_LSM, C_DUCK_SCAN, C_DUCK_IDX]

    x1 = np.arange(len(nat_labels))
    bars1 = ax1.bar(x1, nat_ops, 0.50, color=nat_colors, alpha=0.92)
    for rect, ops, mb, sec in zip(bars1, nat_ops, nat_mb, nat_sec):
        ax1.text(
            rect.get_x() + rect.get_width() / 2,
            ops + 3.0,
            f"{ops:.1f}k/s\n({sec:.1f}s | {mb:.0f} MB)",
            ha="center",
            va="bottom",
            fontsize=8.0,
            fontweight="bold",
            color="#111827",
        )

    ax1.set_xticks(x1)
    ax1.set_xticklabels(nat_labels, fontsize=8.3)
    ax1.set_ylabel("End-to-End Replay Throughput (k events/s)")
    ax1.set_ylim(0, 148)
    ax1.set_title("(a) 1M Bluesky Native Event Replay (480 MB Raw JSON)")

    # Panel (b): 50k Historical Online Mutations (Throughput log scale + p99 callouts)
    mut_labels = [
        "DuckDB Scan\n(1 op/txn)",
        "asterix-lsm\n(1 op/txn,\n3x WAL fsync)",
        "DuckDB Scan\n(1k batch)",
        "DuckDB ART\n(1 op/txn,\n1x WAL)",
        "DuckDB ART\n(1k batch)",
    ]
    mut_ops = [
        float(ds_mut_1["ops_per_sec"]),
        float(lsm_mut["ops_per_sec"]),
        float(ds_mut_1k["ops_per_sec"]),
        float(di_mut_1["ops_per_sec"]),
        float(di_mut_1k["ops_per_sec"]),
    ]
    mut_p99 = [
        float(ds_mut_1["p99_ms"]),
        float(lsm_mut["p99_ms"]),
        float(ds_mut_1k["p99_ms"]),
        float(di_mut_1["p99_ms"]),
        float(di_mut_1k["p99_ms"]),
    ]
    mut_colors = [C_DUCK_SCAN, C_LSM, C_DUCK_SCAN_MB, C_DUCK_IDX, C_DUCK_IDX_MB]

    x2 = np.arange(len(mut_labels))
    bars2 = ax2.bar(x2, mut_ops, 0.54, color=mut_colors, alpha=0.92)
    ax2.set_yscale("log")
    ax2.set_ylim(10, 42000)

    for rect, ops, p99, is_batch in zip(bars2, mut_ops, mut_p99, [False, False, True, False, True]):
        p99_txt = f"p99 {p99:.0f}ms/1k" if is_batch else f"p99 {p99:.1f}ms"
        ax2.text(
            rect.get_x() + rect.get_width() / 2,
            ops * 1.18,
            f"{ops:,.0f} ops/s\n({p99_txt})",
            ha="center",
            va="bottom",
            fontsize=7.6,
            fontweight="bold",
            color="#111827",
        )

    ax2.annotate(
        "2.2x faster than unindexed DuckDB,\nbut capped by 3 separate APFS fsyncs/op\n(~4 ms x 3 = 12.0 ms p50; no shared WAL)",
        xy=(1.0, 245),
        xytext=(0.82, 8500),
        ha="center",
        fontsize=7.8,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.25", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_LSM, lw=1.1, connectionstyle="arc3,rad=0.10"),
    )

    ax2.set_xticks(x2)
    ax2.set_xticklabels(mut_labels, fontsize=8.0)
    ax2.set_ylabel("Online Mutation Throughput (ops/s, log scale)")
    ax2.set_title("(b) 50,000 Historical Online Edits & Deletes (Durable Ack)")

    fig.suptitle(
        "Figure 10: Bluesky 1M Replay Ingestion & 50k Historical Online Mutation Performance",
        y=1.02,
        fontsize=11.0,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig10_jsonbench_mutations_and_ingest.png")
    plt.close(fig)


def fig11_pruning_orthogonality() -> None:
    comp_rows = load_rows("jsonbench-comparison.csv")
    lookup = {
        (r["query"], r["cache"], r["duckdb_engine"], r["duckdb_mutation_mode"]): r
        for r in comp_rows
    }

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(12.8, 4.7), gridspec_kw={"width_ratios": [1.08, 1.05]}
    )

    # Panel (a): LSM Component Pruning Rate — Stage 2 Correlated PK vs Bluesky DID-Ordered PK
    scen_labels = [
        "Stage 2 Tweets\nHist. 7d Window\n(PK ~ created_ts)",
        "Bluesky JQ6\nRecent 30s Window\n(PK = DID, L0-heavy)",
        "Bluesky JQ5\nHist. 30s Window\n(PK = DID, L1-L3)",
    ]
    pruned_pct = [
        100.0 * 34 / 35,  # 97.1%
        100.0 * 46 / 83,  # 55.4%
        100.0 * 9 / 83,   # 10.8%
    ]
    pruned_txt = [
        "97.1%\n(34 / 35 SSTs)\n399 blocks read",
        "55.4%\n(46 / 83 SSTs)\n34.6k blocks read",
        "10.8%\n(9 / 83 SSTs)\n71.5k blocks read",
    ]
    scen_colors = [C_DUCK_IDX, C_AMBER, C_DUCK_SCAN]

    x1 = np.arange(len(scen_labels))
    bars1 = ax1.bar(x1, pruned_pct, 0.50, color=scen_colors, alpha=0.92)
    for rect, p, txt in zip(bars1, pruned_pct, pruned_txt):
        ax1.text(
            rect.get_x() + rect.get_width() / 2,
            p + 2.2,
            txt,
            ha="center",
            va="bottom",
            fontsize=8.0,
            fontweight="bold",
            color="#111827",
        )

    ax1.annotate(
        "Partitioned Leveling sorts L1-L3 by DID,\nshattering time locality across all deep SSTs\n(even with 36.0k bitmap entries skipped!)",
        xy=(2.0, 29.0),
        xytext=(1.55, 86.0),
        ha="center",
        fontsize=7.8,
        fontweight="bold",
        color="#7f1d1d",
        bbox=dict(boxstyle="round,pad=0.25", fc="#fee2e2", ec="#f87171", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DUCK_SCAN, lw=1.1),
    )

    ax1.set_xticks(x1)
    ax1.set_xticklabels(scen_labels, fontsize=8.3)
    ax1.set_ylim(0, 122)
    ax1.set_ylabel("LSM SSTable Components Pruned (%)")
    ax1.set_title("(a) LSM Range-Filter Orthogonality: Correlated vs. DID-Ordered PK")

    # Panel (b): DuckDB 2.0 Zone-Map Pollution under In-Place UPDATE vs INSERT OR REPLACE
    q_sub = ["JQ5", "JQ6", "JQ6-json"]
    q_sub_labels = [
        "JQ5\nHistorical 30s\n(min time_us intact)",
        "JQ6\nRecent 30s\n(max time_us tested)",
        "JQ6-json\nRecent 30s + JSON\n(max time_us tested)",
    ]
    scan_ms = [float(lookup[(q, "cold", "duckdb-scan", "single")]["duckdb_median_ms"]) for q in q_sub]
    idx_ms = [float(lookup[(q, "cold", "duckdb-indexed", "single")]["duckdb_median_ms"]) for q in q_sub]
    scan_rg = ["1/10 RGs", "10/10 RGs", "10/10 RGs"]
    idx_rg = ["1/11 RGs", "3/11 RGs", "3/11 RGs"]

    x2 = np.arange(len(q_sub))
    w = 0.34
    b_s = ax2.bar(
        x2 - w / 2,
        scan_ms,
        w * 0.94,
        color=C_DUCK_SCAN,
        alpha=0.90,
        label="DuckDB Scan (In-Place UPDATE)",
    )
    b_i = ax2.bar(
        x2 + w / 2,
        idx_ms,
        w * 0.94,
        color=C_DUCK_IDX,
        alpha=0.92,
        label="DuckDB ART (Delete + Append REPLACE)",
    )

    for rect, ms, rg in zip(b_s, scan_ms, scan_rg):
        ax2.text(
            rect.get_x() + rect.get_width() / 2,
            ms + 1.8,
            f"{ms:.1f} ms\n({rg})",
            ha="center",
            va="bottom",
            fontsize=7.8,
            fontweight="bold",
            color="#7f1d1d",
        )
    for rect, ms, rg in zip(b_i, idx_ms, idx_rg):
        ax2.text(
            rect.get_x() + rect.get_width() / 2,
            ms + 1.8,
            f"{ms:.1f} ms\n({rg})",
            ha="center",
            va="bottom",
            fontsize=7.8,
            fontweight="bold",
            color="#14532d",
        )

    ax2.annotate(
        "In-place UPDATE pollutes max(time_us)\nof old Row Groups (10/10 scanned);\nREPLACE appends tail RGs (2.8x faster!)",
        xy=(1.83, 82.0),
        xytext=(0.72, 69.0),
        ha="center",
        fontsize=7.7,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.25", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DUCK_SCAN, lw=1.1, connectionstyle="arc3,rad=-0.12"),
    )

    ax2.set_xticks(x2)
    ax2.set_xticklabels(q_sub_labels, fontsize=8.3)
    ax2.set_ylim(0, 114)
    ax2.set_ylabel("DuckDB Cold Median Query Latency (ms)")
    ax2.set_title("(b) Columnar Zone-Map Pollution: DuckDB UPDATE vs. REPLACE")
    ax2.legend(loc="upper left", fontsize=7.9)

    fig.suptitle(
        "Figure 11: Real-World Zone-Map Physics — Key-Order Orthogonality (LSM) & In-Place Update Pollution (DuckDB)",
        y=1.02,
        fontsize=11.0,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig11_jsonbench_pruning_orthogonality.png")
    plt.close(fig)


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig9_query_latency()
    fig10_mutations_and_ingest()
    fig11_pruning_orthogonality()
    print(f"Generated 3 JSONBench publication figures in {FIG_DIR}")


if __name__ == "__main__":
    main()
