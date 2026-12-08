#!/usr/bin/env python3
"""Generate publication-grade 300 DPI figures for Stage 5.5 (Multi-Core Scalability & Mixed HTAP).

Usage:
    uv run --with matplotlib --with numpy scripts/plot_stage5_concurrency_figures.py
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

# Consistent colorblind-friendly academic palette matching Stages 1-5
C_DIRECT = "#1f5a8c"       # Deep steel blue (asterix-lsm DirectFst)
C_DIRECT_SQL = "#3b82f6"   # Medium blue (DataFusion SQL)
C_BLOCK = "#2a7b5f"        # Deep teal-green (asterix-lsm BlockFst)
C_TANT = "#d97706"         # Warm amber (Tantivy-MultiSeg)
C_DUCK = "#7c3aed"         # Royal violet (DuckDB 2.0.1)
C_RED = "#c0392b"          # Brick red


def configure_style() -> None:
    mpl.rcParams.update(
        {
            "font.family": "sans-serif",
            "font.sans-serif": ["Helvetica Neue", "Arial", "DejaVu Sans"],
            "font.size": 10,
            "axes.titlesize": 10.6,
            "axes.titleweight": "bold",
            "axes.labelsize": 9.6,
            "axes.edgecolor": "#374151",
            "axes.linewidth": 0.9,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.grid": True,
            "grid.color": "#d1d5db",
            "grid.linestyle": "--",
            "grid.linewidth": 0.6,
            "grid.alpha": 0.75,
            "xtick.labelsize": 8.5,
            "ytick.labelsize": 8.5,
            "legend.fontsize": 7.3,
            "legend.frameon": True,
            "legend.facecolor": "white",
            "legend.edgecolor": "#d1d5db",
            "legend.framealpha": 0.95,
            "figure.facecolor": "white",
            "savefig.dpi": 300,
            "savefig.bbox": "tight",
            "savefig.pad_inches": 0.14,
        }
    )


def load_rows(name: str) -> list[dict[str, str]]:
    with (DOCS / name).open(newline="") as f:
        return list(csv.DictReader(f))


def fig29_read_scaling_and_intra_query() -> None:
    qps_rows = load_rows("stage5-concurrency-read-qps.csv")
    intra_rows = load_rows("stage5-concurrency-intra-query.csv")

    by_qps = {(r["engine"], r["query"], int(r["threads"])): r for r in qps_rows}

    intra_buckets: dict[tuple[str, str, str, int, str], list[float]] = {}
    for r in intra_rows:
        key = (r["query"], r["engine"], r["api"], int(r["threads"]), r["temperature"])
        intra_buckets.setdefault(key, []).append(float(r["elapsed_ms"]))
    intra_med = {k: float(np.median(v)) for k, v in intra_buckets.items()}

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(14.2, 5.1), gridspec_kw={"width_ratios": [1.05, 1.05]}
    )

    threads = [1, 2, 4, 8]

    # Panel (a): Suite A Concurrent Multi-Client Read QPS Scaling (log scale QPS)
    lines = [
        ("asterix-lsm-DirectFst", "BGL6", "DirectFst BGL6 (5.46x -> 34.1k)", C_DIRECT, "o", "-"),
        ("asterix-lsm-DirectFst", "BGL2", "DirectFst BGL2 (2.10x -> 25.0k)", C_DIRECT_SQL, "s", "--"),
        ("asterix-lsm-DirectFst", "BGL3", "DirectFst BGL3 (5.01x -> 3.08k)", C_BLOCK, "D", "-"),
        ("Tantivy-MultiSeg", "BGL2", "Tantivy BGL2 (0.66x -> 8.1k!)", "#f59e0b", "s", ":"),
        ("Tantivy-MultiSeg", "BGL6", "Tantivy BGL6 (1.37x -> 2.0k!)", C_TANT, "o", "-."),
        ("Tantivy-MultiSeg", "BGL3", "Tantivy BGL3 (0.87x -> 50 QPS!)", C_RED, "^", "-"),
    ]

    for eng, q, lbl, col, mk, ls in lines:
        ys = [float(by_qps[(eng, q, t)]["qps"]) for t in threads]
        ax1.plot(threads, ys, color=col, marker=mk, linestyle=ls, linewidth=2.1, markersize=6.2, label=lbl)
        # Endpoint label at 8T
        y8 = ys[-1]
        txt = f"{y8/1000:.1f}k" if y8 >= 1000 else f"{y8:.0f}"
        dx = 0.16
        dy_mult = 1.0
        if eng == "asterix-lsm-DirectFst" and q == "BGL6":
            dy_mult = 1.15
        elif eng == "asterix-lsm-DirectFst" and q == "BGL2":
            dy_mult = 0.85
        ax1.text(
            8 + dx,
            y8 * dy_mult,
            txt,
            va="center",
            ha="left",
            fontsize=7.3,
            fontweight="bold",
            color=col,
        )

    ax1.annotate(
        "61.6x gap at 8T on BGL3!\nTantivy StoreReader per-segment\nMutex collapses to 0.87x (50 QPS);\nLSM 16-shard cache scales 5.01x!",
        xy=(8.0, 56.0),
        xytext=(4.55, 220.0),
        ha="center",
        fontsize=6.9,
        fontweight="bold",
        color="#7f1d1d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#fef2f2", ec="#f87171", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_RED, lw=1.0, connectionstyle="arc3,rad=0.14"),
    )
    ax1.annotate(
        "BGL2 flips at 8T!\nLSM 25.0k vs Tantivy 8.1k (3.1x)",
        xy=(8.0, 8126.0),
        xytext=(5.85, 92000.0),
        ha="center",
        fontsize=6.8,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.20", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DIRECT, lw=0.9, connectionstyle="arc3,rad=-0.16"),
    )

    ax1.set_yscale("log")
    ax1.set_xlim(0.7, 9.25)
    ax1.set_ylim(25, 1.2e6)
    ax1.set_xticks(threads)
    ax1.set_xticklabels(["1T", "2T", "4T", "8T"], fontweight="bold")
    ax1.set_xlabel("Concurrent Client Reader Threads (Apple M5: 4P + 6E Cores)")
    ax1.set_ylabel("Aggregate Verified Read Throughput (QPS, log scale)")
    ax1.set_title("(a) Suite A: Concurrent Multi-Client Read QPS (1.70M Queries)")
    ax1.legend(loc="upper left", fontsize=6.4, ncol=2)

    # Panel (b): Suite B Intra-Query Parallel Latency Scaling (BGL3 & HTTP6 warm median)
    b_series = [
        ("BGL3", "asterix-lsm-DirectFst", "direct", "BGL3 LSM Direct (3.14x -> 0.68 ms)", C_DIRECT, "o", "-"),
        ("BGL3", "asterix-lsm-DirectFst", "datafusion", "BGL3 LSM SQL (2.67x -> 1.35 ms)", C_DIRECT_SQL, "s", "--"),
        ("BGL3", "Tantivy-MultiSeg", "searcher", "BGL3 Tantivy (2.08x -> 8.28 ms)", C_TANT, "^", "-"),
        ("BGL3", "DuckDB-2.0.1", "sql", "BGL3 DuckDB (3.80x -> 23.2 ms)", C_DUCK, "D", ":"),
        ("HTTP6", "DuckDB-2.0.1", "sql", "HTTP6 DuckDB (4.57x -> 1.65 ms)", "#9333ea", "P", "-."),
        ("HTTP6", "asterix-lsm-DirectFst", "datafusion", "HTTP6 LSM SQL (3.28x -> 6.13 ms)", C_BLOCK, "v", "-"),
        ("HTTP6", "Tantivy-MultiSeg", "searcher", "HTTP6 Tantivy (1.69x, 2-seg cap!)", C_RED, "X", "--"),
    ]

    for q, eng, api, lbl, col, mk, ls in b_series:
        ys = [intra_med[(q, eng, api, t, "warm")] for t in threads]
        ax2.plot(threads, ys, color=col, marker=mk, linestyle=ls, linewidth=2.0, markersize=5.8, label=lbl)
        y8 = ys[-1]
        txt = f"{y8:.2f}" if y8 < 10 else f"{y8:.1f}"
        dy_mult = 1.0
        if q == "BGL3" and eng == "DuckDB-2.0.1":
            dy_mult = 0.85
        elif q == "HTTP6" and eng == "Tantivy-MultiSeg":
            dy_mult = 1.15
        elif q == "HTTP6" and eng == "DuckDB-2.0.1":
            dy_mult = 1.15
        elif q == "BGL3" and api == "datafusion":
            dy_mult = 0.88
        ax2.text(
            8.16,
            y8 * dy_mult,
            f"{txt}ms",
            va="center",
            ha="left",
            fontsize=6.9,
            fontweight="bold",
            color=col,
        )

    ax2.annotate(
        "Sub-ms 34k-row BGL3 (0.675 ms)!\n12.3x faster than 8T Tantivy,\n34.4x faster than 8T DuckDB!",
        xy=(8.0, 0.72),
        xytext=(4.35, 0.25),
        ha="center",
        fontsize=6.9,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.22", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DIRECT, lw=1.0, connectionstyle="arc3,rad=0.14"),
    )

    ax2.set_yscale("log")
    ax2.set_xlim(0.7, 9.45)
    ax2.set_ylim(0.14, 700.0)
    ax2.set_xticks(threads)
    ax2.set_xticklabels(["1T", "2T", "4T", "8T"], fontweight="bold")
    ax2.set_xlabel("Intra-Query Worker Threads / DataFusion Partitions")
    ax2.set_ylabel("Warm Median Single-Query Latency (ms, log scale)")
    ax2.set_title("(b) Suite B: Single-Query Multi-Core Parallelism (BGL3 & HTTP6)")
    ax2.legend(loc="upper right", fontsize=6.2, ncol=2)

    fig.suptitle(
        "Figure 29: Stage 5.5 Multi-Core Read Scalability & Intra-Query Parallelism on 7.46M Real Logs",
        y=1.02,
        fontsize=10.6,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig29_concurrency_read_scaling_and_intra_query.png")
    plt.close(fig)


def fig30_mixed_htap_tradeoff() -> None:
    rows = load_rows("stage5-concurrency-mixed-htap.csv")
    by_ep = {(r["engine"], r["phase"]): r for r in rows}

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(13.8, 4.9), gridspec_kw={"width_ratios": [1.0, 1.15]}
    )

    # Panel (a): Mixed HTAP Throughput Trade-Off (Durable Write rows/s vs Read QPS)
    metrics = [
        "Durable Write\n(rows/s)\n[Mixed 1W+4R]",
        "Read QPS\nBaseline\n[4R, 0W]",
        "Read QPS\nUnder Writes\n[4R + 1W]",
    ]
    lsm_vals = [
        float(by_ep[("asterix-lsm-BlockFst", "mixed-htap")]["write_rows_per_s"]),
        float(by_ep[("asterix-lsm-BlockFst", "read-only")]["read_qps"]),
        float(by_ep[("asterix-lsm-BlockFst", "mixed-htap")]["read_qps"]),
    ]
    tant_vals = [
        float(by_ep[("Tantivy-MultiSeg", "mixed-htap")]["write_rows_per_s"]),
        float(by_ep[("Tantivy-MultiSeg", "read-only")]["read_qps"]),
        float(by_ep[("Tantivy-MultiSeg", "mixed-htap")]["read_qps"]),
    ]

    x1 = np.arange(len(metrics))
    w1 = 0.34
    b1 = ax1.bar(x1 - w1 / 2, lsm_vals, w1 * 0.92, color=C_BLOCK, alpha=0.94, label="asterix-lsm BlockFst (WAL + 64 MiB MemTable)")
    b2 = ax1.bar(x1 + w1 / 2, tant_vals, w1 * 0.92, color=C_TANT, alpha=0.93, label="Tantivy-MultiSeg (commit + reader.reload)")

    for rect, v in zip(b1, lsm_vals):
        txt = f"{v/1000:.1f}k" if v >= 1000 else f"{v:.1f}"
        ax1.text(rect.get_x() + rect.get_width() / 2, v * 1.16, txt, ha="center", va="bottom", fontsize=7.5, fontweight="bold", color="#14532d")
    for rect, v in zip(b2, tant_vals):
        txt = f"{v/1000:.1f}k" if v >= 1000 else f"{v:.1f}"
        ax1.text(rect.get_x() + rect.get_width() / 2, v * 1.16, txt, ha="center", va="bottom", fontsize=7.5, fontweight="bold", color="#92400e")

    ax1.annotate(
        "LSM wins durable write\n1.61x (25k vs 15.5k/s)\n& 1.79x lower P99!",
        xy=(0 - w1 / 2, 42000),
        xytext=(0.22, 1.5e5),
        ha="center",
        fontsize=7.0,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_BLOCK, lw=1.0),
    )
    ax1.annotate(
        "Honest Bottleneck Caught!\nLSM drops 3,481 -> 49.8 QPS\n(readers lock & scan unindexed\n64 MiB MemTable; Tantivy stays 95.8!)",
        xy=(2 - w1 / 2, 90),
        xytext=(1.78, 1.2e4),
        ha="center",
        fontsize=6.9,
        fontweight="bold",
        color="#7f1d1d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#fef2f2", ec="#f87171", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_RED, lw=1.0, connectionstyle="arc3,rad=0.14"),
    )

    ax1.set_yscale("log")
    ax1.set_ylim(15, 5e5)
    ax1.set_xticks(x1)
    ax1.set_xticklabels(metrics, fontsize=7.9)
    ax1.set_ylabel("Throughput (rows/s or QPS, log scale)")
    ax1.set_title("(a) Suite C: 10 s Mixed HTAP Throughput (4 Readers + 1 Writer)")
    ax1.legend(loc="lower left", fontsize=7.0)

    # Panel (b): P50 & P99 Tail Latency Anatomy (Write Commit + BGL3 + BGL6)
    lat_cfg = [
        ("Write Commit\nP50", "mixed-htap", "write_p50_ms"),
        ("Write Commit\nP99", "mixed-htap", "write_p99_ms"),
        ("BGL3 Read\nP99 (Base)", "read-only", "bgl3_p99_ms"),
        ("BGL3 Read\nP99 (Mixed)", "mixed-htap", "bgl3_p99_ms"),
        ("BGL6 Read\nP99 (Mixed)", "mixed-htap", "bgl6_p99_ms"),
    ]
    x2 = np.arange(len(lat_cfg))
    w2 = 0.34
    lsm_lat = [float(by_ep[("asterix-lsm-BlockFst", ph)][col]) for _, ph, col in lat_cfg]
    tant_lat = [float(by_ep[("Tantivy-MultiSeg", ph)][col]) for _, ph, col in lat_cfg]

    b3 = ax2.bar(x2 - w2 / 2, lsm_lat, w2 * 0.92, color=C_BLOCK, alpha=0.94, label="asterix-lsm BlockFst")
    b4 = ax2.bar(x2 + w2 / 2, tant_lat, w2 * 0.92, color=C_TANT, alpha=0.93, label="Tantivy-MultiSeg")

    for rect, v in zip(b3, lsm_lat):
        ax2.text(rect.get_x() + rect.get_width() / 2, v + 3.0, f"{v:.1f}", ha="center", va="bottom", fontsize=7.2, fontweight="bold", color="#14532d")
    for rect, v in zip(b4, tant_lat):
        ax2.text(rect.get_x() + rect.get_width() / 2, v + 3.0, f"{v:.1f}", ha="center", va="bottom", fontsize=7.2, fontweight="bold", color="#92400e")

    ax2.annotate(
        "Tantivy NRT segment isolation:\nBGL3 P99 stays flat (65 -> 53 ms)\nwhile LSM jumps 3.9 -> 125 ms\n(state.lock() + MemTable text scan!)",
        xy=(3 - w2 / 2, 134.0),
        xytext=(2.20, 178.0),
        ha="center",
        fontsize=6.9,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.22", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DIRECT, lw=1.0, connectionstyle="arc3,rad=-0.12"),
    )

    ax2.set_xticks(x2)
    ax2.set_xticklabels([c[0] for c in lat_cfg], fontsize=7.7)
    ax2.set_ylim(0, 215)
    ax2.set_ylabel("Latency (ms, linear scale, Lower is Better)")
    ax2.set_title("(b) Mixed HTAP P50/P99 Latency Breakdown & Contention Diagnosis")
    ax2.legend(loc="upper left", fontsize=7.2)

    fig.suptitle(
        "Figure 30: Stage 5.5 Mixed Concurrent Read + Durable Streaming Write (HTAP Log Stress on 4.70M BGL)",
        y=1.02,
        fontsize=10.6,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig30_concurrency_mixed_htap_tradeoff.png")
    plt.close(fig)


def fig31_membatch_htap_revenge() -> None:
    before_rows = load_rows("stage5-concurrency-mixed-htap.csv")
    after_rows = load_rows("stage5-membatch-mixed-htap.csv")

    b_map = {(r["engine"], r["phase"]): r for r in before_rows}
    a_map = {(r["engine"], r["phase"]): r for r in after_rows}

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(14.0, 5.1), gridspec_kw={"width_ratios": [1.0, 1.18]}
    )

    lsm_b = b_map[("asterix-lsm-BlockFst", "mixed-htap")]
    lsm_a = a_map[("asterix-lsm-BlockFst", "mixed-htap")]
    tant_a = a_map[("Tantivy-MultiSeg", "mixed-htap")]

    # Panel (a): Mixed HTAP Throughput Revenge (log scale: Durable Write rows/s & Mixed Read QPS)
    cats = ["Durable Streaming Write\n(rows/s, 1k/commit)", "Concurrent Mixed Read\n(QPS, 4 Readers + 1 Writer)"]
    v_before = [float(lsm_b["write_rows_per_s"]), float(lsm_b["read_qps"])]
    v_after = [float(lsm_a["write_rows_per_s"]), float(lsm_a["read_qps"])]
    v_tant = [float(tant_a["write_rows_per_s"]), float(tant_a["read_qps"])]

    x1 = np.arange(len(cats))
    w1 = 0.25
    bars_b = ax1.bar(x1 - w1, v_before, w1 * 0.92, color="#9ca3af", alpha=0.92, label="Stage 5.5 Before (Mutex + Unindexed 64M MemTable)")
    bars_a = ax1.bar(x1, v_after, w1 * 0.92, color=C_BLOCK, alpha=0.95, label="Stage 5.6 After (Lock-Free Indexed Arc<MemBatch>)")
    bars_t = ax1.bar(x1 + w1, v_tant, w1 * 0.92, color=C_TANT, alpha=0.93, label="Tantivy-MultiSeg (commit + reader.reload)")

    for bars, col in [(bars_b, "#4b5563"), (bars_a, "#14532d"), (bars_t, "#92400e")]:
        for rect in bars:
            v = rect.get_height()
            txt = f"{v/1000:.1f}k" if v >= 1000 else f"{v:.1f}"
            ax1.text(rect.get_x() + rect.get_width() / 2, v * 1.18, txt, ha="center", va="bottom", fontsize=7.6, fontweight="bold", color=col)

    ax1.annotate(
        "5.92x write boost!\n148.1k vs 15.7k rows/s\n(9.43x faster than Tantivy!)",
        xy=(0.0, 2.5e5),
        xytext=(0.18, 1.5e6),
        ha="center",
        fontsize=7.0,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_BLOCK, lw=1.0),
    )
    ax1.annotate(
        "10.29x mixed read QPS jump!\n512.6 vs 92.0 QPS\n(5.57x faster than Tantivy\nwith 10x more live BGL6 rows!)",
        xy=(1.0, 950.0),
        xytext=(1.02, 5.5e4),
        ha="center",
        fontsize=6.9,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.22", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DIRECT, lw=1.0),
    )

    ax1.set_yscale("log")
    ax1.set_ylim(20, 1.2e7)
    ax1.set_xticks(x1)
    ax1.set_xticklabels(cats, fontsize=8.0, fontweight="bold")
    ax1.set_ylabel("Throughput (rows/s or QPS, log scale)")
    ax1.set_title("(a) Mixed HTAP Throughput Revenge (10 s, 4R + 1W)")
    ax1.legend(loc="lower left", fontsize=6.7)

    # Panel (b): Mixed HTAP Tail Latency Collapse (ms, log scale: Write P50/P99, BGL3 P50/P99, BGL6 P50/P99)
    l_cols = [
        ("Write\nP50", "write_p50_ms"),
        ("Write\nP99", "write_p99_ms"),
        ("BGL3\nP50", "bgl3_p50_ms"),
        ("BGL3\nP99", "bgl3_p99_ms"),
        ("BGL6\nP50", "bgl6_p50_ms"),
        ("BGL6\nP99", "bgl6_p99_ms"),
    ]
    x2 = np.arange(len(l_cols))
    w2 = 0.25
    lb = [float(lsm_b[c]) for _, c in l_cols]
    la = [float(lsm_a[c]) for _, c in l_cols]
    lt = [float(tant_a[c]) for _, c in l_cols]

    bb = ax2.bar(x2 - w2, lb, w2 * 0.90, color="#9ca3af", alpha=0.92, label="Stage 5.5 Before")
    ba = ax2.bar(x2, la, w2 * 0.90, color=C_BLOCK, alpha=0.95, label="Stage 5.6 After (Arc<MemBatch>)")
    bt = ax2.bar(x2 + w2, lt, w2 * 0.90, color=C_TANT, alpha=0.93, label="Tantivy-MultiSeg")

    for bars, col in [(bb, "#4b5563"), (ba, "#14532d"), (bt, "#92400e")]:
        for rect in bars:
            v = rect.get_height()
            txt = f"{v:.1f}" if v < 100 else f"{v:.0f}"
            ax2.text(
                rect.get_x() + rect.get_width() / 2,
                v * 1.15,
                txt,
                ha="center",
                va="bottom",
                fontsize=6.5,
                fontweight="bold",
                color=col,
                rotation=90,
            )

    ax2.annotate(
        "Write P50: 42.9 -> 4.9 ms (-8.7x)\n11.0x lower than Tantivy (54.2 ms)!",
        xy=(0.0, 10.5),
        xytext=(0.55, 640.0),
        ha="center",
        fontsize=6.8,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.20", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_BLOCK, lw=1.0, connectionstyle="arc3,rad=0.08"),
    )
    ax2.annotate(
        "BGL3 P50: 84.0 -> 2.77 ms (-30.3x)!\n14.8x lower than Tantivy (40.9 ms)!\nBGL6 P99 (1.33M live rows): 32.5 vs 143.3 ms!",
        xy=(2.0, 6.4),
        xytext=(3.20, 620.0),
        ha="center",
        fontsize=6.8,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.20", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DIRECT, lw=1.0, connectionstyle="arc3,rad=0.10"),
    )

    ax2.set_yscale("log")
    ax2.set_ylim(0.75, 2400.0)
    ax2.set_xticks(x2)
    ax2.set_xticklabels([c[0] for c in l_cols], fontsize=7.9, fontweight="bold")
    ax2.set_ylabel("Latency (ms, log scale, Lower is Better)")
    ax2.set_title("(b) Mixed HTAP P50 & P99 Latency Collapse (Total Sweep)")
    ax2.legend(loc="lower left", fontsize=6.9, ncol=3)

    fig.suptitle(
        "Figure 31: Stage 5.6 Lock-Free Indexed Arc<MemBatch> Revenge — Total Sweep in Mixed HTAP (4 Readers + 1 Durable Writer)",
        y=1.02,
        fontsize=10.5,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig31_membatch_htap_revenge.png")
    plt.close(fig)


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig29_read_scaling_and_intra_query()
    fig30_mixed_htap_tradeoff()
    fig31_membatch_htap_revenge()
    print(f"Generated 3 Stage 5.5/5.6 concurrency & MemBatch figures in {FIG_DIR}")


if __name__ == "__main__":
    main()
