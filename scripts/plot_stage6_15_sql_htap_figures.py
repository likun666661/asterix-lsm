#!/usr/bin/env python3
"""Generate publication-grade 300 DPI figures for Stage 6.15 (Full Multi-Core SQL Serving, Relational SQL & Live HTAP).

Usage:
    uv run --with matplotlib --with numpy scripts/plot_stage6_15_sql_htap_figures.py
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

# Consistent colorblind-friendly academic palette matching Stages 1-6.14
C_DF_PREP = "#1f5a8c"   # Deep steel blue (DataFusion-56-Prepared / ASTRSC05+DF)
C_DF_SQL = "#3b82f6"    # Bright blue (DataFusion-56-SQL)
C_DSTRUCT = "#2a7b5f"   # Deep teal-green (DuckDB 2.0.1 Struct)
C_DJSON = "#c0392b"     # Brick red (DuckDB 2.0.1 JSON)
C_AMBER = "#d97706"     # Warm amber (Utf8 baseline / Tantivy)
C_VIOLET = "#7c3aed"    # Royal violet (Live DataFusion SQL)


def configure_style() -> None:
    mpl.rcParams.update(
        {
            "font.family": "sans-serif",
            "font.sans-serif": ["Helvetica Neue", "Arial", "DejaVu Sans"],
            "font.size": 9.4,
            "axes.titlesize": 10.2,
            "axes.titleweight": "bold",
            "axes.labelsize": 9.1,
            "axes.edgecolor": "#374151",
            "axes.linewidth": 0.9,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.grid": True,
            "grid.color": "#d1d5db",
            "grid.linestyle": "--",
            "grid.linewidth": 0.6,
            "grid.alpha": 0.75,
            "xtick.labelsize": 7.9,
            "ytick.labelsize": 8.1,
            "legend.fontsize": 6.9,
            "legend.frameon": True,
            "legend.facecolor": "white",
            "legend.edgecolor": "#d1d5db",
            "legend.framealpha": 0.96,
            "figure.facecolor": "white",
            "savefig.dpi": 300,
            "savefig.bbox": "tight",
            "savefig.pad_inches": 0.14,
        }
    )


def load_rows(name: str) -> list[dict[str, str]]:
    with (DOCS / name).open(newline="") as f:
        return list(csv.DictReader(f))


def fig47_concurrent_qps_and_dict() -> None:
    qps_rows = load_rows("stage6.15-sql-concurrent-qps.csv")

    q8: dict[tuple[str, str], float] = {}
    for r in qps_rows:
        if int(r["readers"]) == 8:
            q8[(r["engine"], r["query"])] = float(r["qps"])

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(16.7, 5.4), gridspec_kw={"width_ratios": [1.52, 0.78]}
    )

    # ---------------- Panel (a): 8-Client Concurrent SQL Serving QPS ----------------
    qs = ["SQ1", "SQ3", "SQ6", "SQ7", "SQ8", "HQ1", "HQ3", "HQ4", "BQ1", "BQ3", "BQ4"]
    q_lbls = [
        "SQ1\ngrp", "SQ3\nt+txt", "SQ6\n2D", "SQ7\nUnion", "SQ8\nTop10",
        "HQ1\n2.7M", "HQ3\n1h", "HQ4\n404",
        "BQ1\n4.7M", "BQ3\n7d", "BQ4\nFATAL",
    ]
    engines = [
        ("DataFusion-56-Prepared", "DataFusion-56 Prepared (8C)", C_DF_PREP),
        ("DataFusion-56-SQL", "DataFusion-56 Plan+Exec (8C)", C_DF_SQL),
        ("DuckDB-2.0.1-Struct", "DuckDB 2.0.1 Struct (8C)", C_DSTRUCT),
        ("DuckDB-2.0.1-JSON", "DuckDB 2.0.1 JSON (8C)", C_DJSON),
    ]

    x1 = np.arange(len(qs))
    w1 = 0.195
    ax1.axvline(4.5, color="#9ca3af", linestyle=":", lw=1.1, zorder=2)
    ax1.axvline(7.5, color="#9ca3af", linestyle=":", lw=1.1, zorder=2)

    for idx, (eng, lbl, col) in enumerate(engines):
        vals = [q8[(eng, q)] for q in qs]
        offset = (idx - 1.5) * w1
        bars = ax1.bar(x1 + offset, vals, width=w1, color=col, edgecolor="white", linewidth=0.45, label=lbl, zorder=3)
        if eng == "DataFusion-56-Prepared":
            for qi, (b, v) in enumerate(zip(bars, vals)):
                if qi in (1, 2, 3, 4, 6, 9):
                    txt = f"{v/1000:.1f}k" if v >= 1000 else f"{v:.0f}"
                    ax1.text(b.get_x() + b.get_width() / 2, v * 1.18, txt, ha="center", va="bottom", fontsize=6.4, fontweight="bold", color=C_DF_PREP)

    ax1.text(
        10.42,
        145_000,
        "DataFusion 56 beats static DuckDB Struct on 6/11 8C SQL workloads:\n"
        "SQ3 (1.96x), SQ6 (1.48x), SQ7 (13.8x), SQ8 (1.57x), HQ3 (1.64x), BQ3 (4.31x: 46.8k QPS)!\n"
        "Beats DuckDB JSON on 11/11 workloads by 10x to 5,711x!",
        fontsize=6.5,
        fontweight="bold",
        color="#1e3a5f",
        ha="right",
        va="bottom",
        bbox=dict(boxstyle="round,pad=0.26", fc="#eff6ff", ec=C_DF_PREP, lw=0.85),
        zorder=6,
    )

    ax1.set_yscale("log")
    ax1.set_ylim(4, 1_900_000)
    ax1.set_xticks(x1)
    ax1.set_xticklabels(q_lbls)
    ax1.set_ylabel("8-Client Sustained SQL Serving QPS (log scale, higher better)")
    ax1.set_title("(a) Suite 1: 8-Client Concurrent SQL Serving Across All 3 Corpora (8.40M Docs)")
    ax1.legend(loc="upper left", ncol=2, frameon=True, fontsize=6.7)

    # ---------------- Panel (b): Dictionary-Direct GROUP BY Speedup (12-Pair Median, 8T Warm) ----------------
    dq = ["SQ1\n(Bluesky 944k)", "BQ1\n(BGL 4.75M)"]
    utf8_ms = [4.391, 14.458]
    dict_ms = [2.313, 6.675]
    x2 = np.arange(len(dq))
    w2 = 0.34

    bu = ax2.bar(x2 - w2 / 2, utf8_ms, width=w2, color=C_AMBER, edgecolor="white", label="Utf8 Expanded Scan (Stage 6.14)", zorder=3)
    bd = ax2.bar(x2 + w2 / 2, dict_ms, width=w2, color=C_DF_PREP, edgecolor="white", label="Dictionary(UInt32, Utf8) Direct GROUP BY", zorder=3)

    for b_u, b_d, vu, vd in zip(bu, bd, utf8_ms, dict_ms):
        sp = vu / vd
        ax2.text(b_u.get_x() + b_u.get_width() / 2, vu + 0.35, f"{vu:.2f} ms", ha="center", va="bottom", fontsize=7.2, color="#92400e")
        ax2.text(b_d.get_x() + b_d.get_width() / 2, vd + 0.35, f"{vd:.2f} ms", ha="center", va="bottom", fontsize=7.3, fontweight="bold", color=C_DF_PREP)
        ax2.text(
            (b_u.get_x() + b_d.get_x() + w2) / 2,
            vu + 1.8,
            f"{sp:.2f}x faster!",
            ha="center",
            va="bottom",
            fontsize=7.6,
            fontweight="bold",
            color="#dc2626",
        )

    ax2.text(
        0.5,
        18.2,
        "CAST(... AS Utf8) hoisted ABOVE Aggregate\n(10-15 output groups instead of 4.75M rows!)",
        fontsize=6.8,
        fontweight="bold",
        color="#1e3a5f",
        ha="center",
        va="bottom",
        bbox=dict(boxstyle="round,pad=0.26", fc="#eff6ff", ec=C_DF_PREP, lw=0.85),
        zorder=6,
    )

    ax2.set_ylim(0, 24.5)
    ax2.set_xticks(x2)
    ax2.set_xticklabels(dq)
    ax2.set_ylabel("8T Warm Prepared Median Latency (ms, lower better)")
    ax2.set_title("(b) Dictionary(UInt32, Utf8) GROUP BY Pushdown")
    ax2.legend(loc="upper left", frameon=True, fontsize=6.7)

    fig.suptitle(
        "Stage 6.15 (Part 1): 8-Client Concurrent DataFusion SQL Serving & Dictionary-Direct GROUP BY (8.40M Docs)",
        fontsize=10.8,
        fontweight="bold",
        y=1.01,
    )
    plt.tight_layout()
    out = FIG_DIR / "fig47_stage6_15_sql_concurrent_qps_and_dict.png"
    fig.savefig(out)
    plt.close(fig)
    print(f"Wrote {out}")


def fig48_relational_and_live_htap() -> None:
    rel_rows = load_rows("stage6.15-relational-sql.csv")
    htap_rows = load_rows("stage6.15-live-htap-sql.csv")

    rb: dict[tuple[str, str], list[float]] = {}
    for r in rel_rows:
        if int(r["threads"]) == 8 and r["cache"] == "warm":
            rb.setdefault((r["engine"], r["query"]), []).append(float(r["elapsed_ms"]))
    rm = {k: float(np.median(v)) for k, v in rb.items()}

    h_map = {r["engine"]: r for r in htap_rows}

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(16.7, 5.4), gridspec_kw={"width_ratios": [1.05, 1.15]}
    )

    # ---------------- Panel (a): Complex Relational SQL (8T Warm, 216/216 Exact Parity) ----------------
    rqs = ["RQ1", "RQ2", "RQ3", "RQ4"]
    rq_lbls = [
        "RQ1 (1M)\nHASH JOIN + agg",
        "RQ2 (1M)\nROW_NUMBER() Top-3",
        "RQ3 (2.71M)\nHAVING + Top-20",
        "RQ4 (4.75M)\nJOIN + DISTINCT",
    ]
    r_engines = [
        ("ASTRSC05-15K + DataFusion 56.0", "ASTRSC05 + DataFusion 56 (8T)", C_DF_PREP),
        ("DuckDB-2.0.1-Struct", "DuckDB 2.0.1 Struct (8T)", C_DSTRUCT),
        ("DuckDB-2.0.1-JSON", "DuckDB 2.0.1 JSON (8T)", C_DJSON),
    ]

    x1 = np.arange(len(rqs))
    w1 = 0.255
    for idx, (eng, lbl, col) in enumerate(r_engines):
        vals = [rm[(eng, q)] for q in rqs]
        offset = (idx - 1) * w1
        bars = ax1.bar(x1 + offset, vals, width=w1, color=col, edgecolor="white", linewidth=0.5, label=lbl, zorder=3)
        for b, v in zip(bars, vals):
            txt = f"{v:.2f}" if v < 5 else (f"{v:.1f}" if v < 100 else f"{v:.0f}")
            ax1.text(
                b.get_x() + b.get_width() / 2,
                v * 1.14,
                txt,
                ha="center",
                va="bottom",
                fontsize=6.8,
                fontweight="bold" if idx == 0 else "normal",
                color=col,
            )

    ax1.text(
        3.42,
        620,
        "216/216 exact parity across all 3 engines (Tantivy-impossible SQL)!\n"
        "RQ2 Window: 77.49 vs 77.47 ms dead heat with static DuckDB Struct (beats it at 1T & 4T)!\n"
        "Crushes DuckDB JSON by 3.2x-37.4x across all 4 relational queries!",
        fontsize=6.6,
        fontweight="bold",
        color="#1e3a5f",
        ha="right",
        va="bottom",
        bbox=dict(boxstyle="round,pad=0.26", fc="#eff6ff", ec=C_DF_PREP, lw=0.85),
        zorder=6,
    )

    ax1.set_yscale("log")
    ax1.set_ylim(0.7, 3200)
    ax1.set_xticks(x1)
    ax1.set_xticklabels(rq_lbls)
    ax1.set_ylabel("8-Thread Warm Median Latency (ms, log scale, lower better)")
    ax1.set_title("(a) Suite 2: Complex Relational SQL (JOIN / WINDOW / HAVING)")
    ax1.legend(loc="upper left", frameon=True, fontsize=6.8)

    # ---------------- Panel (b): Suite 3 10 s Live Mixed HTAP SQL ----------------
    eng_c = [
        ("ASTRSC05-15K-NoCompact", "ASTRSC05\nNoCompact\n(60 runs)"),
        ("ASTRSC05-15K-BgCompact", "ASTRSC05\nBgCompact\n(4 runs)"),
        ("ASTRSC05-15K-BgCompact-DataFusionSQL", "ASTRSC05\nLive SQL\n(3 runs)"),
        ("Tantivy-MultiSeg", "Tantivy\nMultiSeg\n(Stage 6.12)"),
    ]
    x2 = np.arange(len(eng_c))
    w2 = 0.25

    writes_k = [
        float(h_map["ASTRSC05-15K-NoCompact"]["write_docs_per_s"]) / 1000.0,
        float(h_map["ASTRSC05-15K-BgCompact"]["write_docs_per_s"]) / 1000.0,
        float(h_map["ASTRSC05-15K-BgCompact-DataFusionSQL"]["write_docs_per_s"]) / 1000.0,
        2.7,
    ]
    read_qps = [
        float(h_map["ASTRSC05-15K-NoCompact"]["read_qps"]),
        float(h_map["ASTRSC05-15K-BgCompact"]["read_qps"]),
        float(h_map["ASTRSC05-15K-BgCompact-DataFusionSQL"]["read_qps"]),
        703.4,
    ]
    final_runs = [
        int(h_map["ASTRSC05-15K-NoCompact"]["final_disk_runs"]),
        int(h_map["ASTRSC05-15K-BgCompact"]["final_disk_runs"]),
        int(h_map["ASTRSC05-15K-BgCompact-DataFusionSQL"]["final_disk_runs"]),
        1,
    ]

    bw = ax2.bar(x2 - w2, writes_k, width=w2, color=C_DF_PREP, edgecolor="white", label="Durable Write Rate (k ops/s)", zorder=3)
    br = ax2.bar(x2, read_qps, width=w2, color=C_DSTRUCT, edgecolor="white", label="Concurrent 4R Read QPS", zorder=3)
    bd = ax2.bar(x2 + w2, final_runs, width=w2, color=C_AMBER, edgecolor="white", label="Final On-Disk Runs (lower better)", zorder=3)

    for b, v in zip(bw, writes_k):
        ax2.text(b.get_x() + b.get_width() / 2, v * 1.16, f"{v:.1f}k", ha="center", va="bottom", fontsize=6.9, fontweight="bold", color=C_DF_PREP)
    for b, v in zip(br, read_qps):
        ax2.text(b.get_x() + b.get_width() / 2, v * 1.16, f"{v:.1f}" if v < 100 else f"{v:.0f}", ha="center", va="bottom", fontsize=6.9, fontweight="bold", color=C_DSTRUCT)
    for i, (b, v) in enumerate(zip(bd, final_runs)):
        if i < 3:
            ax2.text(b.get_x() + b.get_width() / 2, v * 1.16, f"{v}", ha="center", va="bottom", fontsize=6.9, fontweight="bold", color="#92400e")

    ax2.text(
        -0.42,
        1400,
        "BgCompact slashes runs 60 -> 3-4 (13-14 compactions, 0 B leak)\n"
        "while Live DataFusion SQL sustains 46.2k/s writes (17.1x Tantivy)!\n"
        "Honest MOR bound: scattered base updates force ~1M-key merge ->\n"
        "MOW MutableBitmap invalidation on base is the unlock for >3k QPS!",
        fontsize=6.5,
        fontweight="bold",
        color="#78350f",
        ha="left",
        va="bottom",
        bbox=dict(boxstyle="round,pad=0.26", fc="#fffbeb", ec="#d97706", lw=0.85),
        zorder=6,
    )

    ax2.set_yscale("log")
    ax2.set_ylim(0.7, 26000)
    ax2.set_xticks(x2)
    ax2.set_xticklabels([e[1] for e in eng_c])
    ax2.set_ylabel("Value (log scale; units in legend)")
    ax2.set_title("(b) Suite 3: 10 s Live Mixed HTAP (4 Readers + 1 Durable Writer)")
    ax2.legend(loc="upper right", frameon=True, fontsize=6.7)

    fig.suptitle(
        "Stage 6.15 (Part 2): Complex Relational SQL vs DuckDB 2.0.1 & Live Mixed HTAP SQL with Async L0->L1 Compaction",
        fontsize=10.8,
        fontweight="bold",
        y=1.01,
    )
    plt.tight_layout()
    out = FIG_DIR / "fig48_stage6_15_relational_sql_and_live_htap.png"
    fig.savefig(out)
    plt.close(fig)
    print(f"Wrote {out}")


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig47_concurrent_qps_and_dict()
    fig48_relational_and_live_htap()


if __name__ == "__main__":
    main()
