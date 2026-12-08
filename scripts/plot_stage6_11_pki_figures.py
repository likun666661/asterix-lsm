#!/usr/bin/env python3
"""Generate publication-grade 300 DPI figure for Stage 6.11 (PKI & Secondary Index Sorted Batched AMAX Scan).

Usage:
    uv run --with matplotlib --with numpy scripts/plot_stage6_11_pki_figures.py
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

# Consistent colorblind-friendly academic palette matching Stages 1-6.10
C_SORTED = "#1f5a8c"    # Deep steel blue (SortedBatched / With-PKI)
C_SCAN = "#2a7b5f"      # Deep teal-green (FullColumnarScan / No-PKI)
C_NAIVE = "#d97706"     # Warm amber (NaiveUnsorted)
C_SCAN10 = "#c0392b"    # Brick red (FullScan 10-col)
C_SORT10 = "#7c3aed"    # Royal violet (SortedBatched 10-col)


def configure_style() -> None:
    mpl.rcParams.update(
        {
            "font.family": "sans-serif",
            "font.sans-serif": ["Helvetica Neue", "Arial", "DejaVu Sans"],
            "font.size": 9.5,
            "axes.titlesize": 10.1,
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
            "legend.fontsize": 7.1,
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


def fig41_pki_secondary_index() -> None:
    q_rows = load_rows("stage6.11-table3-secondary-index.csv")
    u_rows = load_rows("stage6.11-pki-upsert.csv")

    # Median total_ms keyed by (max_leaf_rows, width, sel_str, strategy, temperature)
    q_buckets: dict[tuple[int, str, str, str, str], list[float]] = {}
    for r in q_rows:
        sel = f"{float(r['selectivity_pct']):g}"
        key = (int(r["max_leaf_rows"]), r["width"], sel, r["strategy"], r["temperature"])
        q_buckets.setdefault(key, []).append(float(r["total_ms"]))
    q_med = {k: float(np.median(v)) for k, v in q_buckets.items()}

    # Upsert lookup keyed by (max_leaf_rows, update_pct, mode)
    u_map: dict[tuple[int, int, str], dict[str, str]] = {}
    for r in u_rows:
        u_map[(int(r["max_leaf_rows"]), int(r["update_pct"]), r["mode"])] = r

    fig, (ax1, ax2, ax3) = plt.subplots(
        1, 3, figsize=(16.9, 5.2), gridspec_kw={"width_ratios": [1.12, 1.04, 1.02]}
    )

    # ---------------- Panel (a): Cold Table 3 Selectivity Crossover (4K Leaves) ----------------
    sels = ["0.001", "0.01", "0.1", "1", "10"]
    x1 = np.arange(len(sels))
    x1_lbls = [
        "0.001%\n(4/231)",
        "0.01%\n(61/231)",
        "0.1%\n(223/231)",
        "1.0%\n(231/231)",
        "10.0%\n(231/231)",
    ]

    scan1 = [q_med[(4096, "1", s, "FullColumnarScan", "cold")] for s in sels]
    sort1 = [q_med[(4096, "1", s, "SortedBatchedSinglePass", "cold")] for s in sels]
    scan10 = [q_med[(4096, "10", s, "FullColumnarScan", "cold")] for s in sels]
    sort10 = [q_med[(4096, "10", s, "SortedBatchedSinglePass", "cold")] for s in sels]

    ax1.plot(x1, scan10, marker="s", linestyle="--", color=C_SCAN10, lw=2.0, markersize=5.8, label="FullScan (10 cols)", zorder=3)
    ax1.plot(x1, sort10, marker="D", linestyle="-", color=C_SORT10, lw=2.2, markersize=6.0, label="SortedBatched (10 cols)", zorder=4)
    ax1.plot(x1, scan1, marker="^", linestyle="--", color=C_SCAN, lw=2.0, markersize=6.0, label="FullScan (1 col)", zorder=3)
    ax1.plot(x1, sort1, marker="o", linestyle="-", color=C_SORTED, lw=2.3, markersize=6.3, label="SortedBatched (1 col)", zorder=5)

    # Shaded crossover boundary around 0.01% -> 0.1%
    ax1.axvline(1.5, color="#9ca3af", linestyle=":", lw=1.15, zorder=2)

    ax1.annotate(
        "0.001% (9 rows, 4/231 leaves):\n23.1x faster cold (5.36 -> 0.23 ms)\n3.46x faster on 10 cols!",
        xy=(0.0, sort1[0] * 1.12),
        xytext=(0.18, 0.24),
        fontsize=6.8,
        fontweight="bold",
        color="#1e3a5f",
        ha="left",
        bbox=dict(boxstyle="round,pad=0.25", fc="#eff6ff", ec=C_SORTED, lw=0.85),
        arrowprops=dict(arrowstyle="->", color=C_SORTED, lw=0.9, connectionstyle="arc3,rad=0.14"),
        zorder=6,
    )

    ax1.text(
        2.45,
        0.25,
        "Yao leaf fan-out (>=0.1%):\n>=96.5% leaves touched\n-> FullScan wins\n(0 B KeySeqBlock!)",
        fontsize=6.7,
        color="#374151",
        ha="left",
        va="bottom",
        bbox=dict(boxstyle="round,pad=0.24", fc="#f9fafb", ec="#9ca3af", lw=0.75),
    )

    ax1.set_yscale("log")
    ax1.set_ylim(0.14, 480)
    ax1.set_xticks(x1)
    ax1.set_xticklabels(x1_lbls)
    ax1.set_xlabel("Timestamp Selectivity (Touched / Total 4K Leaves)")
    ax1.set_ylabel("Cold Median Wall Time (ms, log scale)")
    ax1.set_title("(a) Table 3 Crossover: Scan vs Sorted Index (4K)")
    ax1.legend(loc="upper left", ncol=2, frameon=True, fontsize=6.7)

    # ---------------- Panel (b): Sorted Batched vs Naive Unsorted (1.0% Warm, 4K Leaves) ----------------
    widths = ["1", "5", "10", "full_doc"]
    w_lbls = ["1 col", "5 cols", "10 cols", "Full Doc\n(9.4k docs)"]
    x2 = np.arange(len(widths))
    bw = 0.26

    v_naive = [q_med[(4096, w, "1", "NaiveUnsortedPointLookup", "warm")] for w in widths]
    v_sort = [q_med[(4096, w, "1", "SortedBatchedSinglePass", "warm")] for w in widths]
    v_scan = [q_med[(4096, w, "1", "FullColumnarScan", "warm")] for w in widths]

    bn = ax2.bar(x2 - bw, v_naive, width=bw, color=C_NAIVE, edgecolor="white", label="Naive Unsorted Probes", zorder=3)
    bs = ax2.bar(x2, v_sort, width=bw, color=C_SORTED, edgecolor="white", label="SortedBatched Cursor", zorder=3)
    bf = ax2.bar(x2 + bw, v_scan, width=bw, color=C_SCAN, edgecolor="white", label="FullColumnarScan", zorder=3)

    for b_n, b_s, b_f, vn, vs, vf in zip(bn, bs, bf, v_naive, v_sort, v_scan):
        sp = vn / vs
        ax2.text(b_n.get_x() + b_n.get_width() / 2, vn * 1.13, f"{vn:.1f}", ha="center", va="bottom", fontsize=6.8, color="#92400e")
        ax2.text(b_s.get_x() + b_s.get_width() / 2, vs * 1.13, f"{vs:.1f}", ha="center", va="bottom", fontsize=6.9, fontweight="bold", color=C_SORTED)
        ax2.text(b_f.get_x() + b_f.get_width() / 2, vf * 1.13, f"{vf:.2f}" if vf < 2 else f"{vf:.1f}", ha="center", va="bottom", fontsize=6.8, color=C_SCAN)
        ax2.text(
            (b_n.get_x() + b_s.get_x() + bw) / 2,
            vn * 1.72,
            f"Sort {sp:.1f}x",
            ha="center",
            va="bottom",
            fontsize=6.9,
            fontweight="bold",
            color="#dc2626",
        )

    ax2.text(
        -0.36,
        70,
        "15K leaves at 1% warm:\nSorted vs Naive = 5.37x (10-col)\n& 4.09x (Full Doc: 101.9 -> 24.9 ms)",
        fontsize=6.7,
        fontweight="bold",
        color="#1e3a5f",
        ha="left",
        va="bottom",
        bbox=dict(boxstyle="round,pad=0.25", fc="#eff6ff", ec=C_SORTED, lw=0.8),
        zorder=5,
    )

    ax2.set_yscale("log")
    ax2.set_ylim(0.35, 1150)
    ax2.set_xticks(x2)
    ax2.set_xticklabels(w_lbls)
    ax2.set_xlabel("Projected Width at 1.0% Selectivity (9,437 Rows)")
    ax2.set_ylabel("Warm Median Wall Time (ms, log scale)")
    ax2.set_title("(b) Sorted Cursor vs Naive Probes (1.0% Warm)")
    ax2.legend(loc="upper left", frameon=True, fontsize=6.8)

    # ---------------- Panel (c): Exp B PKI Upsert Maintenance (50k Ops, 4K Leaves) ----------------
    ratios = [0, 20, 100]
    x3 = np.arange(len(ratios))
    w3 = 0.34

    no_pki = [float(u_map[(4096, r, "No-PKI")]["ops_per_second"]) / 1000.0 for r in ratios]
    with_pki = [float(u_map[(4096, r, "With-PKI")]["ops_per_second"]) / 1000.0 for r in ratios]

    b_no = ax3.bar(x3 - w3 / 2, no_pki, width=w3, color=C_SCAN, edgecolor="white", label="No-PKI (Direct AMAX KeySeqBlock)", zorder=3)
    b_wi = ax3.bar(x3 + w3 / 2, with_pki, width=w3, color=C_SORTED, edgecolor="white", label="With-PKI (40.2 MB Bloom LSM)", zorder=3)

    probes_lbl = ["0 probes\n0.0 MB I/O", "10k probes\n(-80%)", "50k probes\n(0% skip)"]
    for i, (bn_i, bw_i, vn, vw) in enumerate(zip(b_no, b_wi, no_pki, with_pki)):
        ax3.text(bn_i.get_x() + bn_i.get_width() / 2, vn + 18, f"{vn:.0f}k", ha="center", va="bottom", fontsize=7.3, fontweight="bold", color=C_SCAN)
        ax3.text(bw_i.get_x() + bw_i.get_width() / 2, vw + 18, f"{vw:.0f}k", ha="center", va="bottom", fontsize=7.3, fontweight="bold", color=C_SORTED)
        ax3.text(
            bw_i.get_x() + bw_i.get_width() / 2,
            vw + 76,
            probes_lbl[i],
            ha="center",
            va="bottom",
            fontsize=6.4,
            color="#374151",
        )

    ax3.text(
        0.58,
        705,
        "Honest break-even insight:\nAll AMAX KeySeqBlocks = 14.5 MB\n(fits in cache -> <0.5 us probe).\nSeparate 40.2 MB PKI LSM only\nwins when KeySeq >> cache RAM!",
        fontsize=6.6,
        fontweight="bold",
        color="#78350f",
        ha="left",
        va="bottom",
        bbox=dict(boxstyle="round,pad=0.25", fc="#fffbeb", ec="#d97706", lw=0.85),
        zorder=5,
    )

    ax3.set_ylim(0, 1160)
    ax3.set_xticks(x3)
    ax3.set_xticklabels(["0% Updates\n(50k fresh)", "20% Updates\n(10k old)", "100% Updates\n(50k old)"])
    ax3.set_xlabel("Update Ratio in 50k-Op Upsert Batch (4K Leaves)")
    ax3.set_ylabel("Upsert Maintenance Throughput (k ops/s)")
    ax3.set_title("(c) PKI Maintenance: AMAX I/O vs Throughput")
    ax3.legend(loc="upper right", frameon=True, fontsize=6.7)

    fig.suptitle(
        "Stage 6.11: PKI & Secondary Index Sorted Batched AMAX Scan (Alkowaileet PVLDB 2022, Sec. 4.6 & Table 3)",
        fontsize=11.1,
        fontweight="bold",
        y=1.01,
    )
    plt.tight_layout()
    out = FIG_DIR / "fig41_stage6_11_pki_secondary_index.png"
    fig.savefig(out)
    plt.close(fig)
    print(f"Wrote {out}")


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig41_pki_secondary_index()


if __name__ == "__main__":
    main()
