#!/usr/bin/env python3
"""Generate publication-grade 300 DPI figures for Stage 5 (7.46M Real-World Log Benchmark).

Usage:
    uv run --with matplotlib --with numpy scripts/plot_stage5_logbench_figures.py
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

# Consistent colorblind-friendly academic palette matching Stages 1-4.6
C_DIRECT = "#1f5a8c"       # Deep steel blue (asterix-lsm DirectFst)
C_DIRECT_SQL = "#60a5fa"   # Lighter steel blue (DirectFst DataFusion SQL)
C_BLOCK = "#2a7b5f"        # Deep teal-green (asterix-lsm BlockFst)
C_TANT_MULTI = "#d97706"   # Warm amber (Tantivy-MultiSeg)
C_TANT_1SEG = "#c0392b"    # Brick red (Tantivy-1Seg)
C_DUCK = "#7c3aed"         # Royal violet (DuckDB 2.0.1)
C_FST = "#1f5a8c"
C_DCT = "#3b82f6"
C_PST = "#d97706"
C_GRAY = "#9ca3af"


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
            "xtick.labelsize": 8.4,
            "ytick.labelsize": 8.4,
            "legend.fontsize": 7.4,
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


def load_query_medians() -> dict[tuple[str, str, str, str, str, str], float]:
    rows = load_rows("stage5-logbench-queries.csv")
    buckets: dict[tuple[str, str, str, str, str, str], list[float]] = {}
    for r in rows:
        key = (r["dataset"], r["engine"], r["api"], r["query"], r["mode"], r["temperature"])
        buckets.setdefault(key, []).append(float(r["elapsed_ms"]))
    return {k: float(np.median(v)) for k, v in buckets.items()}


def fmt_ms(v: float) -> str:
    if v < 0.001:
        return f"{v * 1000:.1f}us"
    if v < 0.01:
        return f"{v * 1000:.1f}us"
    if v < 0.1:
        return f"{v:.3f}"
    if v < 1.0:
        return f"{v:.2f}"
    if v < 10.0:
        return f"{v:.1f}"
    return f"{v:.0f}"


def fig26_bgl_ablation_and_ingest() -> None:
    abl_rows = load_rows("stage5-logbench-ablation.csv")
    fp_rows = load_rows("stage5-logbench-footprint.csv")
    ing_rows = load_rows("stage5-logbench-ingest.csv")

    by_cfg: dict[tuple[str, str], dict[str, str]] = {}
    for r in abl_rows:
        by_cfg[(r["layout"], r["policy"])] = r
    by_fp = {(r["dataset"], r["engine"]): r for r in fp_rows}
    by_ing = {(r["dataset"], r["engine"], r["phase"]): r for r in ing_rows}

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(14.0, 5.0), gridspec_kw={"width_ratios": [1.22, 1.0]}
    )

    # Panel (a): 6-Way BGL Inverted Ablation (29.4M postings) + Tantivy-MultiSeg ref
    order = [
        ("BlockFst", "PureRoaring", "BlockFst\nPureRoar."),
        ("DirectFst", "PureRoaring", "DirectFst\nPureRoar."),
        ("BlockFst", "InlineRoaring", "BlockFst\nInline+R"),
        ("DirectFst", "InlineRoaring", "DirectFst\nInline+R"),
        ("BlockFst", "Hybrid3Tier", "BlockFst\nHybrid3T"),
        ("DirectFst", "Hybrid3Tier", "DirectFst\nHybrid3T"),
    ]
    fst_mb = [int(by_cfg[(l, p)]["fst_bytes"]) / 1e6 for l, p, _ in order]
    dct_mb = [int(by_cfg[(l, p)]["dct_bytes"]) / 1e6 for l, p, _ in order]
    pst_mb = [int(by_cfg[(l, p)]["pst_bytes"]) / 1e6 for l, p, _ in order]
    tot_mb = [int(by_cfg[(l, p)]["total_inv_bytes"]) / 1e6 for l, p, _ in order]
    meta_mb = [max(0.0, t - f - d - p) for t, f, d, p in zip(tot_mb, fst_mb, dct_mb, pst_mb)]

    # Append Tantivy-MultiSeg BGL index as 7th reference bar
    tm = by_fp[("bgl", "Tantivy-MultiSeg")]
    fst_mb.append(int(tm["dictionary_bytes"]) / 1e6)
    dct_mb.append(0.0)
    pst_mb.append(int(tm["postings_bytes"]) / 1e6)
    t_tot = int(tm["index_bytes"]) / 1e6
    tot_mb.append(t_tot)
    meta_mb.append(max(0.0, t_tot - fst_mb[-1] - pst_mb[-1]))

    fst_a = np.array(fst_mb)
    dct_a = np.array(dct_mb)
    pst_a = np.array(pst_mb)
    meta_a = np.array(meta_mb)
    tot_a = np.array(tot_mb)

    x1 = np.arange(len(order) + 1)
    w1 = 0.56
    ax1.bar(x1, fst_a, w1, color=C_FST, alpha=0.94, label="FST / Tantivy .term Dict")
    ax1.bar(x1, dct_a, w1, bottom=fst_a, color=C_DCT, alpha=0.90, label="Prefix-Compressed DCT (.dct)")
    ax1.bar(x1, pst_a, w1, bottom=fst_a + dct_a, color=C_PST, alpha=0.92, label="Postings (.pst / Tantivy .idx)")
    ax1.bar(x1, meta_a, w1, bottom=fst_a + dct_a + pst_a, color=C_GRAY, alpha=0.82, label="Framing & CRC32")

    labels1 = [o[2] for o in order] + ["Tantivy\nMultiSeg\n(Ref)"]
    for i, (tot, pst) in enumerate(zip(tot_a, pst_a)):
        bpp = (tot * 1e6 * 8.0) / 29_414_997.0
        ax1.text(
            x1[i],
            tot + 1.1,
            f"{tot:.1f} MB\n({bpp:.1f} b/p)",
            ha="center",
            va="bottom",
            fontsize=6.8,
            fontweight="bold",
            color="#111827",
        )

    ax1.annotate(
        "DirectFst blows up +159%\n(4.0 -> 10.4 MB) from inline IDs;\nBlockFst stays 97 KB RAM (107x less)!",
        xy=(3.28, 10.0),
        xytext=(3.15, 51.0),
        ha="center",
        fontsize=7.0,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.22", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DIRECT, lw=1.0, connectionstyle="arc3,rad=-0.22"),
    )
    ax1.annotate(
        "Hybrid3Tier .pst (15.84 MB)\nBEATS Tantivy .idx (16.85 MB)\nby -6.0% on 29.4M postings!\n(-56.8% vs PureRoaring)",
        xy=(5.28, 22.0),
        xytext=(5.45, 43.0),
        ha="center",
        fontsize=6.9,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_BLOCK, lw=1.0, connectionstyle="arc3,rad=-0.18"),
    )

    ax1.set_xticks(x1)
    ax1.set_xticklabels(labels1, fontsize=7.3)
    ax1.set_ylim(0, 74)
    ax1.set_ylabel("Total Inverted Index Footprint (MB, 29.4M Postings)")
    ax1.set_title("(a) BGL 4.75M 6-Way Inverted Ablation vs. Tantivy Ref")
    ax1.legend(loc="upper right", fontsize=6.9)

    # Panel (b): Bulk vs Streaming Durable Append Throughput (log scale rows/s)
    phases = [
        ("bgl", "bulk", "BGL Bulk\n4.70M rows\n(1 commit)"),
        ("http_logs", "bulk", "http_logs Bulk\n2.71M rows\n(1 commit)"),
        ("bgl", "streaming", "BGL Streaming\n50k rows\n(1k/commit)"),
    ]
    x2 = np.arange(len(phases))
    w2 = 0.25
    engs = [
        ("asterix-lsm-BlockFst", "asterix-lsm (WAL + PAX LZ4 + .inv)", C_BLOCK, "#14532d"),
        ("Tantivy-MultiSeg", "Tantivy 0.27 (No WAL, Segment Flush)", C_TANT_MULTI, "#92400e"),
        ("DuckDB-2.0.1", "DuckDB 2.0.1 (No Inverted Index)", C_DUCK, "#5b21b6"),
    ]
    offs2 = [-w2, 0.0, w2]

    for (eng, lbl, col, tcol), off in zip(engs, offs2):
        vals = [
            float(by_ing[(ds, eng, ph)]["online_rows_per_s" if ph == "streaming" else "settled_rows_per_s"])
            for ds, ph, _ in phases
        ]
        bars = ax2.bar(x2 + off, vals, w2 * 0.92, color=col, alpha=0.94, label=lbl)
        for rect, v in zip(bars, vals):
            txt = f"{v/1e6:.2f}M" if v >= 1e6 else f"{v/1e3:.1f}k"
            ax2.text(
                rect.get_x() + rect.get_width() / 2,
                v * 1.16,
                txt,
                ha="center",
                va="bottom",
                fontsize=7.0,
                fontweight="bold",
                color=tcol,
                rotation=90,
            )

    ax2.annotate(
        "Streaming Append Reversal!\nasterix-lsm (235.8k/s, P50 4.0 ms)\ncrushes Tantivy (14.1k/s, P50 62 ms)\nby 16.8x tput & 15.4x P50!",
        xy=(2 - w2, 9.5e5),
        xytext=(1.75, 2.4e7),
        ha="center",
        fontsize=6.9,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_BLOCK, lw=1.0, connectionstyle="arc3,rad=0.16"),
    )

    ax2.set_yscale("log")
    ax2.set_ylim(5e3, 1.8e8)
    ax2.set_xticks(x2)
    ax2.set_xticklabels([p[2] for p in phases], fontsize=7.8)
    ax2.set_ylabel("Throughput (rows / sec, log scale)")
    ax2.set_title("(b) 7.46M Bulk Load vs. Durable 1k-Batch Log Append")
    ax2.legend(loc="lower left", fontsize=7.0)

    fig.suptitle(
        "Figure 26: Stage 5 Full-Scale LogHub BGL (4.75M) & http_logs (2.71M) — Inverted Scaling & Streaming Append",
        y=1.02,
        fontsize=10.6,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig26_logbench_bgl_ablation_and_ingest.png")
    plt.close(fig)


def fig27_bgl_queries() -> None:
    med = load_query_medians()

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(14.4, 5.2), gridspec_kw={"width_ratios": [1.14, 1.0]}
    )

    engines = [
        ("asterix-lsm-DirectFst", "direct", "asterix-lsm DirectFst Rust", C_DIRECT, "#123a5c"),
        ("asterix-lsm-BlockFst", "direct", "asterix-lsm BlockFst Rust", C_BLOCK, "#14532d"),
        ("Tantivy-MultiSeg", "searcher", "Tantivy-MultiSeg (12 seg)", C_TANT_MULTI, "#92400e"),
        ("Tantivy-1Seg", "searcher", "Tantivy-1Seg (Force-Merged)", C_TANT_1SEG, "#7f1d1d"),
        ("DuckDB-2.0.1", "sql", "DuckDB 2.0.1 (No .inv)", C_DUCK, "#5b21b6"),
    ]

    # Panel (a): BGL1-BGL6 Payload Agg + BGL7 Group-By (warm median ms)
    q_pay = [
        ("BGL1", "payload-agg", "BGL1\nRare Hex\n(2 rows)"),
        ("BGL2", "payload-agg", "BGL2\nMed Hex\n(220 rows)"),
        ("BGL3", "payload-agg", "BGL3\nerrors\n(34.2k)"),
        ("BGL4", "payload-agg", "BGL4\nsymbol&bit\n(35.7k)"),
        ("BGL5", "payload-agg", "BGL5\nFATAL+txt\n(28.5k)"),
        ("BGL6", "payload-agg", "BGL6\n7d+error\n(2,977)"),
        ("BGL7", "group-by", "BGL7\n7d GROUP\n(4,832)"),
    ]
    x1 = np.arange(len(q_pay))
    w1 = 0.165
    offs = [-2 * w1, -w1, 0.0, w1, 2 * w1]

    for (eng, api, lbl, col, tcol), off in zip(engines, offs):
        vals = [med[("bgl", eng, api, q, m, "warm")] for q, m, _ in q_pay]
        bars = ax1.bar(x1 + off, vals, w1 * 0.90, color=col, alpha=0.94, label=lbl)
        for rect, v in zip(bars, vals):
            ax1.text(
                rect.get_x() + rect.get_width() / 2,
                v * 1.16,
                fmt_ms(v),
                ha="center",
                va="bottom",
                fontsize=5.8,
                fontweight="bold",
                color=tcol,
                rotation=90,
            )

    ax1.annotate(
        "BGL3-BGL5 (28k-36k rows):\nasterix-lsm (1.2-2.5 ms) beats\nTantivy 7.0x-10.0x & DuckDB 23x-52x!",
        xy=(3 - 1.5 * w1, 6.2),
        xytext=(3.25, 420.0),
        ha="center",
        fontsize=6.7,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_BLOCK, lw=1.0, connectionstyle="arc3,rad=0.14"),
    )
    ax1.annotate(
        "7-Day Zone-Map Sweep!\nBGL6 (0.16 ms): 4.1x MultiSeg, 39x 1Seg!\nBGL7 (0.11 ms): beats DuckDB 2.1x\n& Tantivy-1Seg 46.3x!",
        xy=(6 - 1.5 * w1, 0.28),
        xytext=(5.55, 760.0),
        ha="center",
        fontsize=6.6,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.22", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DIRECT, lw=1.0, connectionstyle="arc3,rad=0.14"),
    )

    ax1.set_yscale("log")
    ax1.set_ylim(0.001, 14000.0)
    ax1.set_xticks(x1)
    ax1.set_xticklabels([q[2] for q in q_pay], fontsize=7.1)
    ax1.set_ylabel("Warm Median Latency (ms, log scale, Lower is Better)")
    ax1.set_title("(a) BGL 4.75M Payload Agg (SUM(LENGTH(message))) & 7d Dashboard")
    ax1.legend(loc="upper left", fontsize=6.4, ncol=2)

    # Panel (b): BGL1-BGL6 Count-Only (warm median ms)
    q_cnt = [
        ("BGL1", "BGL1\nRare\n(2)"),
        ("BGL2", "BGL2\nMed\n(220)"),
        ("BGL3", "BGL3\nerrors\n(34.2k)"),
        ("BGL4", "BGL4\nAND\n(35.7k)"),
        ("BGL5", "BGL5\nFATAL\n(28.5k)"),
        ("BGL6", "BGL6\n7d+err\n(2,977)"),
    ]
    x2 = np.arange(len(q_cnt))

    for (eng, api, lbl, col, tcol), off in zip(engines, offs):
        vals = [med[("bgl", eng, api, q, "count-only", "warm")] for q, _ in q_cnt]
        bars = ax2.bar(x2 + off, vals, w1 * 0.90, color=col, alpha=0.94, label=lbl)
        for rect, v in zip(bars, vals):
            ax2.text(
                rect.get_x() + rect.get_width() / 2,
                v * 1.16,
                fmt_ms(v),
                ha="center",
                va="bottom",
                fontsize=5.8,
                fontweight="bold",
                color=tcol,
                rotation=90,
            )

    ax2.annotate(
        "Pure term counts:\nTantivy wins (0.3-1.3 us)\nvs 78-SST fanout;\nLSM beats DuckDB 54x-3,004x!",
        xy=(1 + w1, 0.0022),
        xytext=(1.78, 7.5),
        ha="center",
        fontsize=6.6,
        fontweight="bold",
        color="#7f1d1d",
        bbox=dict(boxstyle="round,pad=0.20", fc="#fef2f2", ec="#f87171", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_TANT_1SEG, lw=0.9, connectionstyle="arc3,rad=-0.10"),
    )
    ax2.annotate(
        "BGL6 Zone-Map Reversal:\nLSM (0.10 ms) beats\nTantivy-1Seg (5.07 ms) 49.2x!",
        xy=(5 - w1, 0.30),
        xytext=(4.35, 650.0),
        ha="center",
        fontsize=6.7,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.20", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DIRECT, lw=1.0, connectionstyle="arc3,rad=-0.12"),
    )

    ax2.set_yscale("log")
    ax2.set_ylim(0.00014, 7500.0)
    ax2.set_xticks(x2)
    ax2.set_xticklabels([q[1] for q in q_cnt], fontsize=7.4)
    ax2.set_ylabel("Warm Median Latency (ms, log scale, Lower is Better)")
    ax2.set_title("(b) BGL 4.75M Count-Only Queries (Zero Payload Read)")
    ax2.legend(loc="upper left", fontsize=6.6, ncol=2)

    fig.suptitle(
        "Figure 27: Full-Scale LogHub BGL (4,747,963 Real Supercomputer Logs) Query Showdown — Single-Threaded",
        y=1.02,
        fontsize=10.6,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig27_logbench_bgl_queries.png")
    plt.close(fig)


def fig28_http_and_footprint() -> None:
    med = load_query_medians()
    fp_rows = load_rows("stage5-logbench-footprint.csv")
    by_fp = {(r["dataset"], r["engine"]): r for r in fp_rows}

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(14.2, 5.1), gridspec_kw={"width_ratios": [1.28, 1.0]}
    )

    # Panel (a): http_logs HTTP1-HTTP5 metric-agg + HTTP6 group-by (warm median ms)
    engines = [
        ("asterix-lsm-DirectFst", "direct", "asterix-lsm DirectFst Rust", C_DIRECT, "#123a5c"),
        ("asterix-lsm-DirectFst", "datafusion", "asterix-lsm DataFusion SQL", C_DIRECT_SQL, "#1d4ed8"),
        ("Tantivy-MultiSeg", "searcher", "Tantivy-MultiSeg (2 seg)", C_TANT_MULTI, "#92400e"),
        ("Tantivy-1Seg", "searcher", "Tantivy-1Seg (1 seg)", C_TANT_1SEG, "#7f1d1d"),
        ("DuckDB-2.0.1", "sql", "DuckDB 2.0.1 (No .inv)", C_DUCK, "#5b21b6"),
    ]
    q_http = [
        ("HTTP1", "metric-agg", "HTTP1\nRare URL\n(2 rows)"),
        ("HTTP2", "metric-agg", "HTTP2\nMed URL\n(498 rows)"),
        ("HTTP3", "metric-agg", "HTTP3\nhtml SUM\n(149.4k)"),
        ("HTTP4", "metric-agg", "HTTP4\n404+img\n(762 rows)"),
        ("HTTP5", "metric-agg", "HTTP5\n1h+html\n(1,741)"),
        ("HTTP6", "group-by", "HTTP6\n2.71M GRP\nBY status"),
    ]
    x1 = np.arange(len(q_http))
    w1 = 0.165
    offs = [-2 * w1, -w1, 0.0, w1, 2 * w1]

    for (eng, api, lbl, col, tcol), off in zip(engines, offs):
        vals = [med[("http_logs", eng, api, q, m, "warm")] for q, m, _ in q_http]
        bars = ax1.bar(x1 + off, vals, w1 * 0.90, color=col, alpha=0.94, label=lbl)
        for rect, v in zip(bars, vals):
            ax1.text(
                rect.get_x() + rect.get_width() / 2,
                v * 1.16,
                fmt_ms(v),
                ha="center",
                va="bottom",
                fontsize=5.9,
                fontweight="bold",
                color=tcol,
                rotation=90,
            )

    ax1.annotate(
        "HTTP1 (16 us): LSM beats\nTantivy 3.5x & DuckDB 583x!",
        xy=(0 - 2 * w1, 0.06),
        xytext=(0.75, 62.0),
        ha="center",
        fontsize=6.7,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.20", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DIRECT, lw=0.9, connectionstyle="arc3,rad=0.18"),
    )
    ax1.annotate(
        "HTTP5 (1h Spike + html):\nLSM (32 us) beats MultiSeg 39.5x,\n1Seg 93.6x & DuckDB 28.2x!",
        xy=(4 - 2 * w1, 0.10),
        xytext=(3.78, 72.0),
        ha="center",
        fontsize=6.7,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.20", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_BLOCK, lw=1.0, connectionstyle="arc3,rad=0.14"),
    )
    ax1.annotate(
        "HTTP6 (2.71M GROUP BY):\nDuckDB 6.9 ms > DataFusion 19.9 ms\n> Tantivy 43.0 ms (2.16x slower!)",
        xy=(5 + 2 * w1, 15.0),
        xytext=(4.30, 880.0),
        ha="center",
        fontsize=6.7,
        fontweight="bold",
        color="#5b21b6",
        bbox=dict(boxstyle="round,pad=0.20", fc="#f5f3ff", ec="#a78bfa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DUCK, lw=0.9, connectionstyle="arc3,rad=-0.22"),
    )

    ax1.set_yscale("log")
    ax1.set_ylim(0.005, 4200.0)
    ax1.set_xticks(x1)
    ax1.set_xticklabels([q[2] for q in q_http], fontsize=7.3)
    ax1.set_ylabel("Warm Median Latency (ms, log scale, Lower is Better)")
    ax1.set_title("(a) Elastic Rally http_logs (2.71M) Metric Agg & Status Dashboard")
    ax1.legend(loc="upper left", fontsize=6.6, ncol=2)

    # Panel (b): Settled Footprint in Bytes/Row across BGL & http_logs
    bars_cfg = [
        ("bgl", "asterix-lsm-BlockFst", "BGL\nLSM\nBlockFst"),
        ("bgl", "Tantivy-MultiSeg", "BGL\nTantivy\nMultiSeg"),
        ("bgl", "DuckDB-2.0.1", "BGL\nDuckDB\n2.0.1"),
        ("http_logs", "asterix-lsm-BlockFst", "HTTP\nLSM\nBlockFst"),
        ("http_logs", "Tantivy-MultiSeg", "HTTP\nTantivy\nMultiSeg"),
        ("http_logs", "DuckDB-2.0.1", "HTTP\nDuckDB\n2.0.1"),
    ]
    x2 = np.arange(len(bars_cfg))
    w2 = 0.56
    data_bpr = []
    idx_bpr = []
    meta_bpr = []
    tot_bpr = []
    tot_mib = []
    for ds, eng, _ in bars_cfg:
        r = by_fp[(ds, eng)]
        rows = float(r["rows"])
        data_bpr.append(float(r["data_bytes"]) / rows)
        idx_bpr.append(float(r["index_bytes"]) / rows)
        other = float(r["fast_field_bytes"]) + float(r["bitmap_bytes"]) + float(r["metadata_other_bytes"])
        meta_bpr.append(other / rows)
        tot_bpr.append(float(r["bytes_per_row"]))
        tot_mib.append(float(r["total_bytes"]) / (1024 * 1024))

    d_a = np.array(data_bpr)
    i_a = np.array(idx_bpr)
    m_a = np.array(meta_bpr)

    ax2.bar(x2, d_a, w2, color=C_BLOCK, alpha=0.92, label="Table Data (PAX LZ4 / .store / DuckDB)")
    ax2.bar(x2, i_a, w2, bottom=d_a, color=C_DIRECT, alpha=0.94, label="Inverted Index (.inv / .term+.idx)")
    ax2.bar(x2, m_a, w2, bottom=d_a + i_a, color=C_GRAY, alpha=0.86, label="Fast Fields / Bitmaps / Meta")
    ax2.axvline(2.5, color="#6b7280", ls=":", lw=1.1)

    for i, (bpr, mib) in enumerate(zip(tot_bpr, tot_mib)):
        ax2.text(
            x2[i],
            bpr + 1.5,
            f"{bpr:.1f} B/r\n({mib:.0f} MiB)",
            ha="center",
            va="bottom",
            fontsize=6.9,
            fontweight="bold",
            color="#111827",
        )

    ax2.annotate(
        "LSM stores 24 B/row uncompressed\n(PK + seq + ts) per log row;\nDuckDB uses 0 B index + FSST/ALP!",
        xy=(3.0, 56.0),
        xytext=(1.75, 76.0),
        ha="center",
        fontsize=6.8,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.20", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DIRECT, lw=0.9, connectionstyle="arc3,rad=-0.12"),
    )

    ax2.set_xticks(x2)
    ax2.set_xticklabels([b[2] for b in bars_cfg], fontsize=7.4)
    ax2.set_ylim(0, 96)
    ax2.set_ylabel("Settled On-Disk Footprint (Bytes / Log Row)")
    ax2.set_title("(b) 7.46M-Row Storage Anatomy (Bytes/Row & Total MiB)")
    ax2.legend(loc="upper right", fontsize=6.7)

    fig.suptitle(
        "Figure 28: Stage 5 Elastic Rally http_logs (2.71M) Showdown & Cross-Corpus Storage Anatomy",
        y=1.02,
        fontsize=10.6,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig28_logbench_http_and_footprint.png")
    plt.close(fig)


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig26_bgl_ablation_and_ingest()
    fig27_bgl_queries()
    fig28_http_and_footprint()
    print(f"Generated 3 Stage 5 log benchmark figures in {FIG_DIR}")


if __name__ == "__main__":
    main()
