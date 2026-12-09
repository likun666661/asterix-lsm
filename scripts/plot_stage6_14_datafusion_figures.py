#!/usr/bin/env python3
"""Generate publication-grade 300 DPI figure for Stage 6.14 (DataFusion 56.0 Schemaless SQL Integration).

Usage:
    uv run --with matplotlib --with numpy scripts/plot_stage6_14_datafusion_figures.py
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

# Consistent colorblind-friendly academic palette matching Stages 1-6.13
C_DF = "#1f5a8c"        # Deep steel blue (ASTRSC05 + DataFusion 56 SQL)
C_NATIVE = "#3b82f6"    # Bright blue (Native Rust ASTRSC05-15K)
C_DSTRUCT = "#2a7b5f"   # Deep teal-green (DuckDB 2.0.1 Struct)
C_DJSON = "#c0392b"     # Brick red (DuckDB 2.0.1 JSON)
C_FALLBACK = "#d97706"  # Warm amber (DataFusion Fallback _doc parse)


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
            "xtick.labelsize": 8.0,
            "ytick.labelsize": 8.1,
            "legend.fontsize": 7.0,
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


def fig46_datafusion_schemaless_sql() -> None:
    abl_rows = load_rows("stage6.14-sql-pushdown-ablation.csv")
    df_rows = load_rows("stage6.14-sql-multicore-showdown.csv")
    s12_rows = load_rows("stage6.12-intra-query.csv")
    s13_rows = load_rows("stage6.13-multicorpus-intra.csv")

    # Exp A medians
    ab: dict[tuple[str, str], list[float]] = {}
    for r in abl_rows:
        ab.setdefault((r["engine"], r["query"]), []).append(float(r["elapsed_ms"]))
    am = {k: float(np.median(v)) for k, v in ab.items()}

    # Exp B 8T warm medians across all 3 corpora
    b: dict[tuple[str, str], list[float]] = {}
    for r in df_rows:
        if int(r["threads"]) == 8 and r["cache"] == "warm":
            b.setdefault(("DataFusion56", r["query"]), []).append(float(r["elapsed_ms"]))
    for r in s12_rows + s13_rows:
        if int(r["threads"]) == 8 and r["cache"] == "warm":
            if r["engine"] in ("ASTRSC05-15K", "DuckDB-2.0.1-Struct", "DuckDB-2.0.1-JSON"):
                b.setdefault((r["engine"], r["query"]), []).append(float(r["elapsed_ms"]))
    bm = {k: float(np.median(v)) for k, v in b.items()}

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(16.6, 5.4), gridspec_kw={"width_ratios": [0.82, 1.48]}
    )

    # ---------------- Panel (a): JsonPathPushdownRule Ablation ----------------
    aq = ["SQ1", "SQ3", "SQ6", "SQ7"]
    aq_lbls = ["SQ1\nGROUP coll", "SQ3\ntime+text", "SQ6\nUNNEST 2D", "SQ7\nUnion type"]
    x1 = np.arange(len(aq))
    w1 = 0.35

    v_fb = [am[("DataFusion-56.0.0-Fallback", q)] for q in aq]
    v_pd = [am[("DataFusion-56.0.0-Pushdown", q)] for q in aq]

    bfb = ax1.bar(x1 - w1 / 2, v_fb, width=w1, color=C_FALLBACK, edgecolor="white", label="DataFusion Fallback (_doc JSON parse)", zorder=3)
    bpd = ax1.bar(x1 + w1 / 2, v_pd, width=w1, color=C_DF, edgecolor="white", label="DataFusion + JsonPathPushdownRule", zorder=3)

    for b_f, b_p, vf, vp in zip(bfb, bpd, v_fb, v_pd):
        sp = vf / vp
        ax1.text(b_f.get_x() + b_f.get_width() / 2, vf * 1.15, f"{vf:.0f}", ha="center", va="bottom", fontsize=7.0, color="#92400e")
        ax1.text(b_p.get_x() + b_p.get_width() / 2, vp * 1.16, f"{vp:.2f}", ha="center", va="bottom", fontsize=7.1, fontweight="bold", color=C_DF)
        ax1.text(
            (b_f.get_x() + b_p.get_x() + w1) / 2,
            vf * 1.95,
            f"{sp:.0f}x!",
            ha="center",
            va="bottom",
            fontsize=7.6,
            fontweight="bold",
            color="#dc2626",
        )

    ax1.text(
        1.5,
        2900,
        "materialize_doc = false on all 4 SQL plans;\nSQ7 cold: 0 preads, 0 B read (PageZero summary)!",
        fontsize=6.9,
        fontweight="bold",
        color="#1e3a5f",
        ha="center",
        va="bottom",
        bbox=dict(boxstyle="round,pad=0.28", fc="#eff6ff", ec=C_DF, lw=0.85),
        zorder=6,
    )

    ax1.set_yscale("log")
    ax1.set_ylim(0.8, 16000)
    ax1.set_xticks(x1)
    ax1.set_xticklabels(aq_lbls)
    ax1.set_ylabel("8T Warm Median Latency (ms, log scale)")
    ax1.set_title("(a) Exp A: JsonPathPushdownRule Ablation (Bluesky 1M)")
    ax1.legend(loc="upper left", frameon=True, fontsize=6.9)

    # ---------------- Panel (b): 3-Corpus 8T Warm SQL Showdown ----------------
    qs = ["SQ2", "SQ3", "SQ4", "SQ6", "SQ7", "HQ1", "HQ2", "HQ3", "BQ2", "BQ3"]
    q_lbls = [
        "SQ2\ndist.did",
        "SQ3\ntime+txt",
        "SQ4\nlangs[]",
        "SQ6\n2D unnest",
        "SQ7\nUnion",
        "HQ1\n2.7M grp",
        "HQ2\n2.7M dist",
        "HQ3\nlast-1h",
        "BQ2\n4.7M dist",
        "BQ3\nlast-7d",
    ]
    engines_b = [
        ("DataFusion56", "ASTRSC05 + DataFusion 56 SQL", C_DF),
        ("ASTRSC05-15K", "Native Rust ASTRSC05-15K", C_NATIVE),
        ("DuckDB-2.0.1-Struct", "DuckDB 2.0.1 Struct (Static)", C_DSTRUCT),
        ("DuckDB-2.0.1-JSON", "DuckDB 2.0.1 JSON (Schemaless)", C_DJSON),
    ]

    x2 = np.arange(len(qs))
    w2 = 0.19
    ax2.axvline(4.5, color="#9ca3af", linestyle=":", lw=1.1, zorder=2)
    ax2.axvline(7.5, color="#9ca3af", linestyle=":", lw=1.1, zorder=2)

    for idx, (eng, lbl, col) in enumerate(engines_b):
        vals = [bm[(eng, q)] for q in qs]
        offset = (idx - 1.5) * w2
        bars = ax2.bar(x2 + offset, vals, width=w2, color=col, edgecolor="white", linewidth=0.45, label=lbl, zorder=3)
        if eng == "DataFusion56":
            for b_i, v in zip(bars, vals):
                txt = f"{v:.2f}" if v < 1.0 else (f"{v:.1f}" if v < 20 else f"{v:.0f}")
                ax2.text(
                    b_i.get_x() + b_i.get_width() / 2,
                    v * 1.18,
                    txt,
                    ha="center",
                    va="bottom",
                    fontsize=6.5,
                    fontweight="bold",
                    color=C_DF,
                    rotation=90,
                )

    ax2.text(
        9.42,
        290,
        "COUNT(DISTINCT) 8T redemption: BQ2 73.4 -> 14.8 ms (4.96x vs Native & 1.17x vs DuckDB Struct!)\n"
        "Pure schemaless SQL beats static DuckDB Struct on SQ3/SQ4/SQ6/SQ7/BQ2 & DuckDB JSON on 15/15 (6.5x-266x)!",
        fontsize=6.6,
        fontweight="bold",
        color="#1e3a5f",
        ha="right",
        va="bottom",
        bbox=dict(boxstyle="round,pad=0.26", fc="#eff6ff", ec=C_DF, lw=0.85),
        zorder=6,
    )

    ax2.set_yscale("log")
    ax2.set_ylim(0.05, 2200)
    ax2.set_xticks(x2)
    ax2.set_xticklabels(q_lbls)
    ax2.set_ylabel("8-Thread Warm Median Latency (ms, log scale, lower better)")
    ax2.set_title("(b) Exp B: 8T Warm SQL Showdown Across All 3 Corpora (8.40M Docs)")
    ax2.legend(loc="upper left", ncol=2, frameon=True, fontsize=6.7)

    fig.suptitle(
        "Stage 6.14: Schemaless ASTRSC05 x Apache DataFusion 56.0 SQL Engine (JsonPathPushdownRule + Zero-Copy Arrow Bridge)",
        fontsize=10.8,
        fontweight="bold",
        y=1.01,
    )
    plt.tight_layout()
    out = FIG_DIR / "fig46_stage6_14_datafusion_schemaless_sql.png"
    fig.savefig(out)
    plt.close(fig)
    print(f"Wrote {out}")


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig46_datafusion_schemaless_sql()


if __name__ == "__main__":
    main()
