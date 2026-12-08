#!/usr/bin/env python3
"""Generate publication-grade 300 DPI figure for Stage 6.8 (ASTRSC04 Single-Stream AD Encoding).

Usage:
    uv run --with matplotlib --with numpy scripts/plot_stage6_8_array_delimiter_figures.py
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

# Consistent colorblind-friendly academic palette matching Stages 1-6.7
C_V3 = "#d97706"       # Warm amber (ASTRSC03 3-stream Def+Rep+Coords)
C_V4 = "#1f5a8c"       # Deep steel blue (ASTRSC04 1-stream AD)
C_RAW = "#60a5fa"      # Sky blue (Raw structural reduction before LZ4)
C_WIRE = "#2a7b5f"     # Deep teal-green (Wire structural reduction after LZ4)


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
            "xtick.labelsize": 8.3,
            "ytick.labelsize": 8.3,
            "legend.fontsize": 7.5,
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


def fig38_array_delimiter() -> None:
    bsky_rows = load_rows("stage6.8-ad-bluesky.csv")
    nest_rows = load_rows("stage6.8-ad-nested-arrays.csv")

    bsky_q = {
        (r["format"], int(r["max_leaf_rows"]), r["subject"], r["cache"]): float(r["value"])
        for r in bsky_rows
        if r["metric"] == "query" and r["sample"] == "median"
    }
    bsky_m = {
        (r["format"], int(r["max_leaf_rows"]), r["metric"], r["subject"]): float(r["value"])
        for r in bsky_rows
        if r["metric"] != "query"
    }
    nest_q = {
        (r["format"], r["subject"], r["cache"]): float(r["value"])
        for r in nest_rows
        if r["metric"] == "query" and r["sample"] == "median"
    }
    nest_m = {
        (r["format"], r["metric"], r["subject"]): float(r["value"])
        for r in nest_rows
        if r["metric"] != "query"
    }

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(15.4, 5.3), gridspec_kw={"width_ratios": [1.18, 1.02]}
    )

    # Panel (a): Cold Scan Latency Drop across Bluesky & 1D/2D/3D Nested Arrays
    labels = [
        "Bluesky SQ4\nlangs[] (4K)",
        "Bluesky SQ6\nfacets[][] (4K)",
        "Bluesky SQ6\nfacets[][] (15K)",
        "Nested 1D\nreadings[32]",
        "Nested 2D\ngames[][]",
        "Nested 3D\nmatrix[][][]",
    ]
    v3_ms = [
        bsky_q[("ASTRSC03", 4096, "SQ4", "cold")],
        bsky_q[("ASTRSC03", 4096, "SQ6", "cold")],
        bsky_q[("ASTRSC03", 15000, "SQ6", "cold")],
        nest_q[("ASTRSC03", "readings[]", "cold")],
        nest_q[("ASTRSC03", "games[].consoles[]", "cold")],
        nest_q[("ASTRSC03", "matrix[][][]", "cold")],
    ]
    v4_ms = [
        bsky_q[("ASTRSC04", 4096, "SQ4", "cold")],
        bsky_q[("ASTRSC04", 4096, "SQ6", "cold")],
        bsky_q[("ASTRSC04", 15000, "SQ6", "cold")],
        nest_q[("ASTRSC04", "readings[]", "cold")],
        nest_q[("ASTRSC04", "games[].consoles[]", "cold")],
        nest_q[("ASTRSC04", "matrix[][][]", "cold")],
    ]

    x = np.arange(len(labels))
    w = 0.35
    b3 = ax1.bar(
        x - w / 2, v3_ms, width=w, color=C_V3,
        label="ASTRSC03 (3-stream: Def + Rep + Coords)", edgecolor="white", zorder=3
    )
    b4 = ax1.bar(
        x + w / 2, v4_ms, width=w, color=C_V4,
        label="ASTRSC04 (1-stream: Alkowaileet Sec. 3.1 AD)", edgecolor="white", zorder=3
    )

    for i, (bar3, bar4, t3, t4) in enumerate(zip(b3, b4, v3_ms, v4_ms)):
        pct = (t4 - t3) / t3 * 100.0
        sp = t3 / t4
        ax1.text(
            bar3.get_x() + bar3.get_width() / 2.0,
            t3 + 0.35,
            f"{t3:.2f}",
            ha="center",
            va="bottom",
            fontsize=7.3,
            color="#92400e",
        )
        ax1.text(
            bar4.get_x() + bar4.get_width() / 2.0,
            t4 + 0.35,
            f"{t4:.2f}\n({pct:.0f}%)",
            ha="center",
            va="bottom",
            fontsize=7.2,
            fontweight="bold",
            color=C_V4,
        )
        if i == 3:
            ax1.annotate(
                f"{sp:.2f}x faster cold!\n(1 RLE stream vs 3 LZ4 streams)",
                xy=(bar4.get_x() + bar4.get_width() / 2.0, t4 + 2.4),
                xytext=(3.75, 16.2),
                fontsize=7.3,
                fontweight="bold",
                color=C_V4,
                ha="center",
                bbox=dict(boxstyle="round,pad=0.28", fc="#eff6ff", ec=C_V4, lw=0.85),
                arrowprops=dict(arrowstyle="->", color=C_V4, lw=0.9, connectionstyle="arc3,rad=0.14"),
                zorder=5,
            )

    ax1.set_ylim(0, 21.5)
    ax1.set_xticks(x)
    ax1.set_xticklabels(labels)
    ax1.set_ylabel("Cold Query Median Wall Time (ms)")
    ax1.set_title("(a) Cold Repeated-Column Decode Latency: 3 Streams -> 1 AD Stream")
    ax1.legend(loc="upper left", frameon=True)

    # Panel (b): Repeated-Column Structural Byte Reduction (% saved before & after LZ4)
    s_labels = [
        "Bluesky 4K\nAll Repeated",
        "Bluesky 15K\nAll Repeated",
        "Bluesky 15K\nfacets[][]",
        "Nested 50k\nAll 1D/2D/3D",
        "Nested 50k\nreadings[32]",
    ]

    def pct_drop(old: float, new: float) -> float:
        return (old - new) / old * 100.0

    raw_drops = [
        pct_drop(
            bsky_m[("ASTRSC03", 4096, "structure_raw", "all_repeated")],
            bsky_m[("ASTRSC04", 4096, "structure_raw", "all_repeated")],
        ),
        pct_drop(
            bsky_m[("ASTRSC03", 15000, "structure_raw", "all_repeated")],
            bsky_m[("ASTRSC04", 15000, "structure_raw", "all_repeated")],
        ),
        pct_drop(
            bsky_m[("ASTRSC03", 15000, "structure_raw", "facets[].features[].$type")],
            bsky_m[("ASTRSC04", 15000, "structure_raw", "facets[].features[].$type")],
        ),
        pct_drop(
            nest_m[("ASTRSC03", "structure_raw", "all_repeated")],
            nest_m[("ASTRSC04", "structure_raw", "all_repeated")],
        ),
        pct_drop(
            nest_m[("ASTRSC03", "structure_raw", "readings[]")],
            nest_m[("ASTRSC04", "structure_raw", "readings[]")],
        ),
    ]
    wire_drops = [
        pct_drop(
            bsky_m[("ASTRSC03", 4096, "structure_wire", "all_repeated")],
            bsky_m[("ASTRSC04", 4096, "structure_wire", "all_repeated")],
        ),
        pct_drop(
            bsky_m[("ASTRSC03", 15000, "structure_wire", "all_repeated")],
            bsky_m[("ASTRSC04", 15000, "structure_wire", "all_repeated")],
        ),
        pct_drop(
            bsky_m[("ASTRSC03", 15000, "structure_wire", "facets[].features[].$type")],
            bsky_m[("ASTRSC04", 15000, "structure_wire", "facets[].features[].$type")],
        ),
        pct_drop(
            nest_m[("ASTRSC03", "structure_wire", "all_repeated")],
            nest_m[("ASTRSC04", "structure_wire", "all_repeated")],
        ),
        pct_drop(
            nest_m[("ASTRSC03", "structure_wire", "readings[]")],
            nest_m[("ASTRSC04", "structure_wire", "readings[]")],
        ),
    ]

    x2 = np.arange(len(s_labels))
    w2 = 0.35
    br = ax2.bar(
        x2 - w2 / 2, raw_drops, width=w2, color=C_RAW,
        label="Raw Structural Bytes Saved (before LZ4)", edgecolor="white", zorder=3
    )
    bw = ax2.bar(
        x2 + w2 / 2, wire_drops, width=w2, color=C_WIRE,
        label="Wire Structural Bytes Saved (after LZ4)", edgecolor="white", zorder=3
    )

    for bar, v in zip(br, raw_drops):
        ax2.text(
            bar.get_x() + bar.get_width() / 2.0,
            v + 1.4,
            f"-{v:.1f}%",
            ha="center",
            va="bottom",
            fontsize=7.3,
            color="#1d4ed8",
            fontweight="bold",
        )
    for bar, v in zip(bw, wire_drops):
        ax2.text(
            bar.get_x() + bar.get_width() / 2.0,
            v + 1.4,
            f"-{v:.1f}%",
            ha="center",
            va="bottom",
            fontsize=7.4,
            color=C_WIRE,
            fontweight="bold",
        )

    ax2.set_ylim(0, 108)
    ax2.set_xticks(x2)
    ax2.set_xticklabels(s_labels)
    ax2.set_ylabel("Structural Size Reduction (%)")
    ax2.set_title("(b) Structural Overhead Saved by Single-Stream AD")
    ax2.legend(loc="upper left", frameon=True)

    ax2.text(
        1.1,
        66,
        "100% lossless across:\n"
        "- 1D/2D/3D arrays & holes\n"
        "- Sparse Union arrays\n"
        "- O(1) RLE gap skipping\n"
        "  (100k gap < 64 B!)",
        fontsize=7.3,
        color="#1f2937",
        ha="center",
        va="center",
        bbox=dict(boxstyle="round,pad=0.32", fc="#f8fafc", ec="#94a3b8", lw=0.85),
        zorder=5,
    )

    fig.suptitle(
        "Stage 6.8: ASTRSC04 Single-Stream Array-Delimiter-Level (AD) Encoding (Alkowaileet PVLDB 2022, Sec. 3.1)",
        fontsize=11.6,
        fontweight="bold",
        y=1.01,
    )
    plt.tight_layout()
    out = FIG_DIR / "fig38_stage6_8_array_delimiter.png"
    fig.savefig(out)
    plt.close(fig)
    print(f"Wrote {out}")


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig38_array_delimiter()


if __name__ == "__main__":
    main()
