#!/usr/bin/env python3
"""Generate publication-grade 300 DPI figure for Stage 6.9 (Multi-Component Lazy Batched Column Skip).

Usage:
    uv run --with matplotlib --with numpy scripts/plot_stage6_9_lazy_skip_figures.py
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

# Consistent colorblind-friendly academic palette matching Stages 1-6.8
C_LAZY = "#1f5a8c"       # Deep steel blue (LazyBatched)
C_EAGER = "#d97706"      # Warm amber (EagerCursor)
C_COMPACT = "#2a7b5f"    # Deep teal-green (CompactedSingleRun)
C_DISK_LAZY = "#7c3aed"  # Royal violet (LazyBatched Disk upper)
C_DISK_EAG = "#c0392b"   # Brick red (EagerCursor Disk upper)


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
            "legend.fontsize": 7.3,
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


def fig39_lazy_batched_reconcile() -> None:
    bsky_rows = load_rows("stage6.9-reconcile-bluesky.csv")
    sweep_rows = load_rows("stage6.9-shadowing-sweep.csv")

    # Aggregate Exp B medians per (scenario, upper, pct, engine, query, cache)
    sb: dict[tuple[str, str, int, str, int, str], list[float]] = {}
    s_bytes: dict[tuple[str, str, int, str, int, str], list[float]] = {}
    for r in sweep_rows:
        key = (
            r["scenario"],
            r["upper"],
            int(r["target_shadow_percent"]),
            r["engine"],
            int(r["query"]),
            r["cache"],
        )
        sb.setdefault(key, []).append(float(r["wall_ms"]))
        s_bytes.setdefault(key, []).append(float(r["column_bytes_read"]))
    s_col_med = {k: float(np.median(v)) for k, v in s_bytes.items()}

    def sum_col_kb(scenario: str, upper: str, pct: int, eng: str) -> float:
        return sum(s_col_med[(scenario, upper, pct, eng, q, "cold")] for q in (1, 3, 6)) / 1000.0

    # Aggregate Exp A medians per (engine, query, cache)
    ab: dict[tuple[str, int, str], list[float]] = {}
    for r in bsky_rows:
        key = (r["engine"], int(r["query"]), r["cache"])
        ab.setdefault(key, []).append(float(r["wall_ms"]))
    a_ms_med = {k: float(np.median(v)) for k, v in ab.items()}

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(15.4, 5.4), gridspec_kw={"width_ratios": [1.06, 1.16]}
    )

    # Panel (a): Shadowing Ratio Sweep (Cold Column Bytes Read across SQ1+SQ3+SQ6)
    x_cats = [0, 1, 2, 3, 4, 5]
    x_lbls = ["0%\n(0/13)", "25%\n(3/13)", "50%\n(7/13)", "75%\n(10/13)", "100%\n(13/13)", "Scattered\n50% (0/13)"]
    pcts = [0, 25, 50, 75, 100]

    mem_eag = [sum_col_kb("contiguous", "memory", p, "EagerCursor") for p in pcts]
    mem_laz = [sum_col_kb("contiguous", "memory", p, "LazyBatched") for p in pcts]
    dsk_eag = [sum_col_kb("contiguous", "disk", p, "EagerCursor") for p in pcts]
    dsk_laz = [sum_col_kb("contiguous", "disk", p, "LazyBatched") for p in pcts]

    # Plot contiguous lines (x = 0..4)
    ax1.plot(range(5), dsk_eag, marker="s", linestyle="--", color=C_DISK_EAG, lw=2.0, markersize=6, label="EagerCursor (Disk Run 1 upper)", zorder=3)
    ax1.plot(range(5), mem_eag, marker="o", linestyle="--", color=C_EAGER, lw=2.0, markersize=6, label="EagerCursor (MemComponent upper)", zorder=3)
    ax1.plot(range(5), dsk_laz, marker="D", linestyle="-", color=C_DISK_LAZY, lw=2.2, markersize=6.2, label="LazyBatched (Disk Run 1 upper)", zorder=4)
    ax1.plot(range(5), mem_laz, marker="^", linestyle="-", color=C_LAZY, lw=2.4, markersize=6.8, label="LazyBatched (MemComponent upper)", zorder=5)

    # Plot scattered 50% honest control at x = 5 (separated by vertical divider)
    ax1.axvline(4.5, color="#9ca3af", linestyle=":", linewidth=1.1, zorder=2)
    sc_mem_e = sum_col_kb("scattered", "memory", 50, "EagerCursor")
    sc_mem_l = sum_col_kb("scattered", "memory", 50, "LazyBatched")
    sc_dsk_e = sum_col_kb("scattered", "disk", 50, "EagerCursor")
    sc_dsk_l = sum_col_kb("scattered", "disk", 50, "LazyBatched")

    ax1.scatter([4.93, 5.07], [sc_mem_e, sc_mem_l], c=[C_EAGER, C_LAZY], marker="o", s=58, zorder=5, edgecolors="white", linewidths=0.7)
    ax1.scatter([4.93, 5.07], [sc_dsk_e, sc_dsk_l], c=[C_DISK_EAG, C_DISK_LAZY], marker="D", s=54, zorder=5, edgecolors="white", linewidths=0.7)

    # Clean endpoint annotations
    ax1.text(4.0, 24, "0 KB\n(-100%!)", ha="center", va="bottom", fontsize=7.6, fontweight="bold", color=C_LAZY)
    ax1.text(4.0, dsk_laz[-1] + 24, f"{dsk_laz[-1]:.0f} KB\n(-67.1%)", ha="center", va="bottom", fontsize=7.3, fontweight="bold", color=C_DISK_LAZY)
    ax1.text(4.0, dsk_eag[-1] + 22, f"{dsk_eag[-1]:.0f} KB", ha="center", va="bottom", fontsize=7.2, color=C_DISK_EAG)
    ax1.text(4.0, mem_eag[-1] + 22, f"{mem_eag[-1]:.0f} KB", ha="center", va="bottom", fontsize=7.2, color="#92400e")
    ax1.text(5.0, sc_dsk_l + 32, "734 KB\n(equal)", ha="center", va="bottom", fontsize=7.0, color="#374151")
    ax1.text(5.0, sc_mem_l - 72, "550 KB\n(equal)", ha="center", va="top", fontsize=7.0, color="#374151")

    ax1.annotate(
        "0% disjoint fast-path:\n0 B KeySeqBlock read!\n7.4x cold / 38.9x warm\n(7.40 -> 0.19 ms)",
        xy=(0.0, mem_laz[0] - 18),
        xytext=(0.95, 195),
        fontsize=7.1,
        fontweight="bold",
        color=C_LAZY,
        ha="center",
        bbox=dict(boxstyle="round,pad=0.28", fc="#eff6ff", ec=C_LAZY, lw=0.85),
        arrowprops=dict(arrowstyle="->", color=C_LAZY, lw=0.9, connectionstyle="arc3,rad=-0.16"),
        zorder=5,
    )

    ax1.set_ylim(-35, 1080)
    ax1.set_xlim(-0.35, 5.42)
    ax1.set_xticks(x_cats)
    ax1.set_xticklabels(x_lbls)
    ax1.set_ylabel("Cold Column Bytes Read: SQ1 + SQ3 + SQ6 (KB)")
    ax1.set_title("(a) Shadowing Sweep (50k Docs, 13 Base Leaves): I/O vs Override Ratio")
    ax1.legend(loc="upper left", ncol=2, frameon=True)

    # Panel (b): Uncompacted Bluesky 1M Live Stack (16 Flushed Runs + 50k MemComponent)
    qs = [1, 2, 3, 4, 5, 6, 7]
    q_lbls = ["SQ1\ncoll.", "SQ2\ndid", "SQ3\ntime+txt", "SQ4\nlangs[]", "SQ5\nembed", "SQ6\nfacets", "SQ7\nUnion"]
    x2 = np.arange(len(qs))
    w = 0.26

    eag_c = [a_ms_med[("EagerCursor", q, "cold")] for q in qs]
    laz_c = [a_ms_med[("LazyBatched", q, "cold")] for q in qs]
    cmp_c = [a_ms_med[("CompactedSingleRun", q, "cold")] for q in qs]

    be = ax2.bar(x2 - w, eag_c, width=w, color=C_EAGER, label="Uncompacted EagerCursor (16 runs + 50k mem)", edgecolor="white", zorder=3)
    bl = ax2.bar(x2, laz_c, width=w, color=C_LAZY, label="Uncompacted LazyBatched (16 runs + 50k mem)", edgecolor="white", zorder=3)
    bc = ax2.bar(x2 + w, cmp_c, width=w, color=C_COMPACT, label="Compacted Single-Run ASTRSC04 (0 merge)", edgecolor="white", zorder=3)

    for idx, (b_e, b_l, b_c, ve, vl, vc) in enumerate(zip(be, bl, bc, eag_c, laz_c, cmp_c)):
        ax2.text(
            b_l.get_x() + b_l.get_width() / 2.0,
            vl * 1.18,
            f"{vl:.0f}",
            ha="center",
            va="bottom",
            fontsize=7.0,
            fontweight="bold",
            color=C_LAZY,
        )
        ax2.text(
            b_c.get_x() + b_c.get_width() / 2.0,
            vc * 1.18,
            f"{vc:.2f}" if vc < 1 else (f"{vc:.1f}" if vc < 10 else f"{vc:.0f}"),
            ha="center",
            va="bottom",
            fontsize=6.9,
            fontweight="bold",
            color=C_COMPACT,
            rotation=90 if idx == 6 else 0,
        )

    ax2.set_yscale("log")
    ax2.set_ylim(0.08, 4800)
    ax2.set_xticks(x2)
    ax2.set_xticklabels(q_lbls)
    ax2.set_ylabel("Cold Query Median Wall Time (ms, log scale)")
    ax2.set_title("(b) Uncompacted Bluesky 1M Stack (16 Runs + 50k Churn) vs Compacted")
    ax2.legend(loc="upper right", frameon=True)

    ax2.annotate(
        "SQ3 LazyBatched: -91.8% col I/O!\n(10.57 MB -> 868.6 KB; 12.4x less than compacted)",
        xy=(2.0, 245),
        xytext=(1.75, 1150),
        fontsize=7.1,
        fontweight="bold",
        color=C_LAZY,
        ha="center",
        bbox=dict(boxstyle="round,pad=0.28", fc="#eff6ff", ec=C_LAZY, lw=0.85),
        arrowprops=dict(arrowstyle="->", color=C_LAZY, lw=0.9),
        zorder=5,
    )

    fig.suptitle(
        "Stage 6.9: Multi-Component LSM Reconciliation with Lazy Batched Column Skip (Alkowaileet PVLDB 2022, Sec. 4.4)",
        fontsize=11.4,
        fontweight="bold",
        y=1.01,
    )
    plt.tight_layout()
    out = FIG_DIR / "fig39_stage6_9_lazy_batched_reconcile.png"
    fig.savefig(out)
    plt.close(fig)
    print(f"Wrote {out}")


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig39_lazy_batched_reconcile()


if __name__ == "__main__":
    main()
