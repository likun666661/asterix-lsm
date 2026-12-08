#!/usr/bin/env python3
"""Generate publication-grade 300 DPI figure for Stage 6.7 (ASTRSC03 Page Zero Delta-Strings & Leaf Granularity).

Usage:
    uv run --with matplotlib --with numpy scripts/plot_stage6_7_page_zero_figures.py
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

# Consistent colorblind-friendly academic palette matching Stages 1-6.6
C_V2 = "#d97706"      # Warm amber (ASTRSC02 4K legacy)
C_V3_4K = "#1f5a8c"   # Deep steel blue (ASTRSC03 4K)
C_V3_15K = "#2a7b5f"  # Deep teal-green (ASTRSC03 15K)
C_V3_32K = "#7c3aed"  # Royal violet (ASTRSC03 32K)
C_RED = "#c0392b"     # Brick red (Cold doc assembly)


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


def fig37_page_zero_and_leaf_tradeoff() -> None:
    fp_rows = load_rows("stage6.7-leaf-granularity-footprint.csv")
    pl_rows = load_rows("stage6.7-leaf-granularity-point-lookups.csv")
    q_rows = load_rows("stage6.7-leaf-granularity-queries.csv")

    fp = {(r["engine"], r["max_leaf_rows"]): r for r in fp_rows}
    pl = {
        (int(r["max_leaf_rows"]), r["operation"], r["cache"], r["population"]): r
        for r in pl_rows
    }
    q_buckets: dict[tuple[str, str, str, str], list[float]] = {}
    for r in q_rows:
        q_buckets.setdefault(
            (r["engine"], r["max_leaf_rows"], r["query"], r["cache"]), []
        ).append(float(r["wall_ms"]))
    qm = {k: float(np.median(v)) for k, v in q_buckets.items()}

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(15.4, 5.4), gridspec_kw={"width_ratios": [1.18, 1.02]}
    )

    # Panel (a): ASTRSC02 vs ASTRSC03 (4K / 15K / 32K) Footprint, RAM & Open Time
    metrics = [
        "Page Zero\nOn-Disk\n(MB)",
        "Resident Meta\nRAM Est.\n(MB)",
        "Table::open()\nLatency\n(ms)",
        "Total File\nFootprint\n(MB)",
    ]
    configs = [
        ("ASTRSC02-Vectorized", "4096", "ASTRSC02 (4K, eager PKs)", C_V2),
        ("ASTRSC03", "4096", "ASTRSC03 (4K, lazy KeyBlock)", C_V3_4K),
        ("ASTRSC03", "15000", "ASTRSC03 (15K, paper default)", C_V3_15K),
        ("ASTRSC03", "32768", "ASTRSC03 (32K, scan-heavy)", C_V3_32K),
    ]

    x = np.arange(len(metrics))
    w = 0.20
    offsets = [-1.5 * w, -0.5 * w, 0.5 * w, 1.5 * w]
    units = ["MB", "MB", "ms", "MB"]

    for (eng, leaf, label, color), off in zip(configs, offsets):
        row = fp[(eng, leaf)]
        vals = [
            float(row["total_page_zero_bytes"]) / 1e6,
            float(row["resident_metadata_bytes_estimate"]) / 1e6,
            float(row["open_ms"]),
            float(row["total_file_bytes"]) / 1e6,
        ]
        bars = ax1.bar(
            x + off, vals, width=w, color=color, label=label, edgecolor="white", linewidth=0.5, zorder=3
        )
        for idx, (bar, v, u) in enumerate(zip(bars, vals, units)):
            if eng == "ASTRSC03" and leaf == "15000" and idx in (0, 3):
                continue  # avoid crowding near-identical 18.0/17.8 and 180/179 labels
            lbl = f"{v:.1f}" if v < 100 else f"{v:.0f}"
            ax1.text(
                bar.get_x() + bar.get_width() / 2.0,
                v * 1.15,
                lbl,
                ha="center",
                va="bottom",
                fontsize=6.8,
                fontweight="bold" if eng == "ASTRSC03" and leaf in ("4096", "32768") else "normal",
                color=color,
                rotation=90 if idx == 3 else 0,
            )

    ax1.set_yscale("log")
    ax1.set_ylim(1.5, 2400)
    ax1.set_xticks(x)
    ax1.set_xticklabels(metrics)
    ax1.set_ylabel("Magnitude (MB or ms, log scale)")
    ax1.set_title("(a) ASTRSC03 Page Zero, RAM & Open Gains on Bluesky 1M")
    ax1.legend(loc="upper left", ncol=2, frameon=True)

    # Callouts in wide-open space
    ax1.annotate(
        "-98.1% Meta RAM!\n(163.6 -> 3.15 MB)\n0 PK allocs on open!",
        xy=(1 + 1.5 * w, 5.2),
        xytext=(1.02, 340),
        fontsize=7.2,
        fontweight="bold",
        color=C_V3_32K,
        ha="center",
        bbox=dict(boxstyle="round,pad=0.28", fc="#f5f3ff", ec=C_V3_32K, lw=0.85),
        arrowprops=dict(arrowstyle="->", color=C_V3_32K, lw=0.9, connectionstyle="arc3,rad=0.12"),
        zorder=5,
    )
    ax1.annotate(
        "27.7x faster open!\n(87.1 -> 3.14 ms)\n179.2 MB (-9.2% vs Duck STRUCT)",
        xy=(2 + 1.5 * w, 5.2),
        xytext=(2.32, 620),
        fontsize=7.2,
        fontweight="bold",
        color=C_V3_4K,
        ha="center",
        bbox=dict(boxstyle="round,pad=0.28", fc="#eff6ff", ec=C_V3_4K, lw=0.85),
        arrowprops=dict(arrowstyle="->", color=C_V3_4K, lw=0.9, connectionstyle="arc3,rad=0.10"),
        zorder=5,
    )

    # Panel (b): Alkowaileet Sec. 4.3 Leaf-Size Trade-Off Curve (4K -> 15K -> 32K, all in us)
    sizes = [4096, 15000, 32768]
    x_pos = np.arange(len(sizes))
    x_lbl = ["4,096 rows/leaf\n(242 leaves,\nHTAP sweet spot)", "15,000 rows/leaf\n(66 leaves,\npaper default)", "32,768 rows/leaf\n(31 leaves,\nscan-heavy)"]

    cold_doc = [float(pl[(s, "get_document", "cold", "hit")]["median_us"]) for s in sizes]
    cold_key = [float(pl[(s, "lookup_key", "cold", "mixed")]["median_us"]) for s in sizes]
    warm_doc = [float(pl[(s, "get_document", "warm", "hit")]["median_us"]) for s in sizes]
    warm_key = [float(pl[(s, "lookup_key", "warm", "mixed")]["median_us"]) for s in sizes]
    open_us = [float(fp[("ASTRSC03", str(s))]["open_ms"]) * 1000.0 for s in sizes]
    sq7_us = [qm[("ASTRSC03", str(s), "SQ7", "warm")] * 1000.0 for s in sizes]

    lines = [
        (cold_doc, "Cold get_document hit (10.0x slower)", C_RED, "o", "-"),
        (open_us, "Table::open() (4.1x faster)", C_V3_4K, "s", "--"),
        (cold_key, "Cold lookup_key (11.8x slower)", C_V2, "^", "-"),
        (warm_doc, "Warm get_document (8.5->26.9 us)", C_V3_32K, "D", "-."),
        (sq7_us, "Warm SQ7 Union (24->3 us, 8.0x!)", C_V3_15K, "v", "--"),
        (warm_key, "Warm lookup_key (< 0.46 us flat!)", "#374151", "P", ":"),
    ]

    for vals, label, color, marker, ls in lines:
        ax2.plot(x_pos, vals, label=label, color=color, marker=marker, linestyle=ls, linewidth=2.0, markersize=6.2, zorder=4)

    # Clean non-overlapping endpoint annotations
    ax2.text(0.0, cold_doc[0] * 0.56, f"{cold_doc[0]/1000:.2f} ms", fontsize=7.1, fontweight="bold", color=C_RED, ha="center")
    ax2.text(2.0, cold_doc[2] * 1.28, f"{cold_doc[2]/1000:.2f} ms", fontsize=7.1, fontweight="bold", color=C_RED, ha="center")

    ax2.text(0.0, open_us[0] * 1.32, f"{open_us[0]/1000:.1f} ms", fontsize=7.1, fontweight="bold", color=C_V3_4K, ha="center")
    ax2.text(2.0, open_us[2] * 0.54, f"{open_us[2]/1000:.1f} ms", fontsize=7.1, fontweight="bold", color=C_V3_4K, ha="center")

    ax2.text(0.14, cold_key[0] * 2.35, f"{cold_key[0]:.1f} us", fontsize=7.1, fontweight="bold", color=C_V2, ha="left")
    ax2.text(2.0, cold_key[2] * 1.30, f"{cold_key[2]:.1f} us", fontsize=7.1, fontweight="bold", color=C_V2, ha="center")

    ax2.text(0.0, warm_doc[0] * 0.52, f"{warm_doc[0]:.1f} us", fontsize=7.1, fontweight="bold", color=C_V3_32K, ha="center")
    ax2.text(2.0, warm_doc[2] * 1.30, f"{warm_doc[2]:.1f} us", fontsize=7.1, fontweight="bold", color=C_V3_32K, ha="center")

    ax2.text(-0.04, sq7_us[0] * 1.36, f"{sq7_us[0]:.0f} us", fontsize=7.1, fontweight="bold", color=C_V3_15K, ha="center")
    ax2.text(2.0, sq7_us[2] * 0.54, f"{sq7_us[2]:.0f} us", fontsize=7.1, fontweight="bold", color=C_V3_15K, ha="center")

    ax2.text(0.0, warm_key[0] * 0.52, f"{warm_key[0]:.2f} us", fontsize=7.1, fontweight="bold", color="#374151", ha="center")
    ax2.text(2.0, warm_key[2] * 0.52, f"{warm_key[2]:.2f} us", fontsize=7.1, fontweight="bold", color="#374151", ha="center")

    ax2.set_yscale("log")
    ax2.set_ylim(0.14, 750000)
    ax2.set_xlim(-0.34, 2.34)
    ax2.set_xticks(x_pos)
    ax2.set_xticklabels(x_lbl)
    ax2.set_ylabel("Latency (microseconds, log scale)")
    ax2.set_title("(b) Alkowaileet Sec. 4.3 Trade-Off: Leaf Size vs Point Lookup & Open")
    ax2.legend(loc="upper center", ncol=2, fontsize=6.9, frameon=True)

    fig.suptitle(
        "Stage 6.7: ASTRSC03 Lazy Restart-Point KeySeqBlock & Tunable Leaf Granularity (Bluesky 1M)",
        fontsize=11.8,
        fontweight="bold",
        y=1.01,
    )
    plt.tight_layout()
    out = FIG_DIR / "fig37_stage6_7_page_zero_and_leaf_tradeoff.png"
    fig.savefig(out)
    plt.close(fig)
    print(f"Wrote {out}")


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig37_page_zero_and_leaf_tradeoff()


if __name__ == "__main__":
    main()
