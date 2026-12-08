#!/usr/bin/env python3
"""Generate publication-grade 300 DPI figure for Stage 6.5 (64-Bucket Binary Shared Data & Top-K Promotion).

Usage:
    uv run --with matplotlib --with numpy scripts/plot_stage6_5_shared_data_figures.py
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

# Consistent colorblind-friendly academic palette matching Stages 1-6
C_V2 = "#1f5a8c"       # Deep steel blue (Stage 6.5 ASTRSC02 cap=256 / FrequencyRanked)
C_V2_4K = "#2a7b5f"    # Deep teal-green (Stage 6.5 ASTRSC02 cap=4096)
C_V1 = "#c0392b"       # Brick red (Stage 6 ASTRSC01 monolithic _overflow)
C_ARR = "#d97706"      # Warm amber (ArrivalOrder FIFO baseline)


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


def fig35_shared_data_revenge() -> None:
    exp_a = load_rows("stage6.5-shared-data-ablation.csv")
    exp_b = load_rows("stage6.5-poison-skew.csv")

    a_map = {
        (r["format"], int(r["max_dynamic_paths"]), r["projected_key"], r["cache"]): r
        for r in exp_a
    }
    b_map = {
        (r["phase"], r["policy"], r["projected_key"], r["cache"]): r
        for r in exp_b
    }

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(15.4, 5.4), gridspec_kw={"width_ratios": [1.26, 0.96]}
    )

    # Panel (a): Schema-Explosion Revenge (50k docs x 2,000 UUID keys)
    metrics = [
        "Page Zero\nMetadata\n(MB)",
        "Total File\nFootprint\n(MB)",
        "last_key Cold\nScan\n(ms)",
        "last_key Warm\nScan\n(ms)",
    ]

    v1_256 = [
        float(a_map[("ASTRSC01", 256, "last_key", "cold")]["page_zero_bytes"]) / 1e6,
        float(a_map[("ASTRSC01", 256, "last_key", "cold")]["file_bytes"]) / 1e6,
        float(a_map[("ASTRSC01", 256, "last_key", "cold")]["wall_ms"]),
        float(a_map[("ASTRSC01", 256, "last_key", "warm")]["wall_ms"]),
    ]
    v2_256 = [
        float(a_map[("ASTRSC02", 256, "last_key", "cold")]["page_zero_bytes"]) / 1e6,
        float(a_map[("ASTRSC02", 256, "last_key", "cold")]["file_bytes"]) / 1e6,
        float(a_map[("ASTRSC02", 256, "last_key", "cold")]["wall_ms"]),
        float(a_map[("ASTRSC02", 256, "last_key", "warm")]["wall_ms"]),
    ]
    v2_4096 = [
        float(a_map[("ASTRSC02", 4096, "last_key", "cold")]["page_zero_bytes"]) / 1e6,
        float(a_map[("ASTRSC02", 4096, "last_key", "cold")]["file_bytes"]) / 1e6,
        float(a_map[("ASTRSC02", 4096, "last_key", "cold")]["wall_ms"]),
        float(a_map[("ASTRSC02", 4096, "last_key", "warm")]["wall_ms"]),
    ]

    x = np.arange(len(metrics))
    w = 0.26

    b1 = ax1.bar(
        x - w, v1_256, width=w, color=C_V1,
        label="Stage 6 ASTRSC01 (cap=256, row JSON _overflow)",
        edgecolor="white", zorder=3,
    )
    b2 = ax1.bar(
        x, v2_256, width=w, color=C_V2,
        label="Stage 6.5 ASTRSC02 (cap=256, 64-Bucket SharedData)",
        edgecolor="white", zorder=3,
    )
    b3 = ax1.bar(
        x + w, v2_4096, width=w, color=C_V2_4K,
        label="Stage 6.5 ASTRSC02 (cap=4,096, all 2,000 typed)",
        edgecolor="white", zorder=3,
    )

    units = ["MB", "MB", "ms", "ms"]
    for bars, vals, color, is_bold in [
        (b1, v1_256, C_V1, False),
        (b2, v2_256, C_V2, True),
        (b3, v2_4096, C_V2_4K, False),
    ]:
        for bar, val, unit in zip(bars, vals, units):
            lbl = f"{val:.2f}" if val < 10 else (f"{val:.1f}" if val < 100 else f"{val:.0f}")
            ax1.text(
                bar.get_x() + bar.get_width() / 2.0,
                val * 1.20,
                f"{lbl}\n{unit}",
                ha="center",
                va="bottom",
                fontsize=6.9,
                fontweight="bold" if is_bold else "normal",
                color=color,
            )

    ax1.set_yscale("log")
    ax1.set_ylim(0.05, 320000)
    ax1.set_xticks(x)
    ax1.set_xticklabels(metrics)
    ax1.set_ylabel("Magnitude (MB or ms, log scale)")
    ax1.set_title("(a) Schema-Explosion Revenge: 50k Docs x 2,000 UUID Keys")
    ax1.legend(loc="upper left", frameon=True)

    # Crisp callout boxes placed in wide-open whitespace with zero bar/legend overlap
    ax1.annotate(
        "43.8x smaller file!\n(1,356 -> 30.9 MB)\n-41% vs cap=4,096!",
        xy=(1.0, 92),
        xytext=(0.04, 1500),
        fontsize=7.3,
        fontweight="bold",
        color=C_V2,
        ha="center",
        bbox=dict(boxstyle="round,pad=0.30", fc="#eff6ff", ec=C_V2, lw=0.9),
        arrowprops=dict(arrowstyle="->", color=C_V2, lw=0.95, connectionstyle="arc3,rad=-0.16"),
        zorder=5,
    )
    ax1.annotate(
        "1,747x faster cold (335 KB I/O)\n5,933x faster warm (0 B I/O)\n1 of 64 buckets read per leaf!",
        xy=(2.0, 10.5),
        xytext=(2.58, 52000),
        fontsize=7.3,
        fontweight="bold",
        color=C_V2,
        ha="center",
        bbox=dict(boxstyle="round,pad=0.30", fc="#eff6ff", ec=C_V2, lw=0.9),
        arrowprops=dict(arrowstyle="->", color=C_V2, lw=0.95, connectionstyle="arc3,rad=0.12"),
        zorder=5,
    )

    # Panel (b): Poison-Doc + Zipfian Skew Ablation (Cold I/O & Hot-Key Admission)
    probes = [
        "hot_key\n(49,999 rows,\nbusiness-00)",
        "mid_tail_key\n(127 rows,\nSharedData)",
        "poison_key\n(1 row,\nDoc #0 UUID)",
    ]
    probe_keys = ["hot_key", "mid_tail_key", "poison_key"]
    arr_kb = [
        float(b_map[("flush", "ArrivalOrder", k, "cold")]["engine_page_bytes_read"]) / 1000.0
        for k in probe_keys
    ]
    freq_kb = [
        float(b_map[("flush", "FrequencyRanked", k, "cold")]["engine_page_bytes_read"]) / 1000.0
        for k in probe_keys
    ]

    x2 = np.arange(len(probes))
    w2 = 0.34
    ba = ax2.bar(
        x2 - w2 / 2, arr_kb, width=w2, color=C_ARR,
        label="ArrivalOrder (FIFO: 0/50 hot keys typed in Leaf 0)",
        edgecolor="white", zorder=3,
    )
    bf = ax2.bar(
        x2 + w2 / 2, freq_kb, width=w2, color=C_V2,
        label="FrequencyRanked (Top-K: 50/50 hot keys typed!)",
        edgecolor="white", zorder=3,
    )

    for bar, val in zip(ba, arr_kb):
        ax2.text(
            bar.get_x() + bar.get_width() / 2.0,
            val + 1.0,
            f"{val:.2f} KB" if val < 10 else f"{val:.1f} KB",
            ha="center",
            va="bottom",
            fontsize=7.6,
            fontweight="bold",
            color="#92400e",
        )
    for bar, val in zip(bf, freq_kb):
        ax2.text(
            bar.get_x() + bar.get_width() / 2.0,
            val + 1.0,
            f"{val:.2f} KB" if val < 10 else f"{val:.1f} KB",
            ha="center",
            va="bottom",
            fontsize=7.6,
            fontweight="bold",
            color=C_V2,
        )

    ax2.set_ylim(0, 62)
    ax2.set_xticks(x2)
    ax2.set_xticklabels(probes)
    ax2.set_ylabel("Cold Storage-Engine Bytes Read (KB, 10^3 B)")
    ax2.set_title("(b) Poison-Doc (500 UUIDs) + Zipfian Skew (50k Docs, cap=256)")
    ax2.legend(loc="upper right", frameon=True)

    # Highlight -85.5% hot_key I/O + Cross-Run Compaction Promotion card
    ax2.annotate(
        "-85.5% cold I/O!\n(6.35 -> 0.92 KB)\n50/50 hot keys typed\nvs 0/50 in FIFO",
        xy=(0 + w2 / 2, freq_kb[0] + 3.2),
        xytext=(0.08, 28.5),
        fontsize=7.5,
        fontweight="bold",
        color=C_V2,
        ha="center",
        bbox=dict(boxstyle="round,pad=0.30", fc="#eff6ff", ec=C_V2, lw=0.9),
        arrowprops=dict(arrowstyle="->", color=C_V2, lw=0.95),
        zorder=5,
    )

    ax2.text(
        1.98,
        29.5,
        "Cross-Run Compaction:\n"
        "5 runs -> 423.6 ms\n"
        "+50 hot keys promoted\n"
        "-255 poison demoted\n"
        "0 JSON parses/serializes!",
        fontsize=7.4,
        fontweight="bold",
        color=C_V2_4K,
        ha="center",
        va="center",
        bbox=dict(boxstyle="round,pad=0.35", fc="#ecfdf5", ec=C_V2_4K, lw=0.9),
        zorder=5,
    )

    fig.suptitle(
        "Stage 6.5 Revenge: ClickHouse-Style 64-Bucket Binary Shared Data & Top-K Frequency Promotion (ASTRSC02)",
        fontsize=11.8,
        fontweight="bold",
        y=1.01,
    )
    plt.tight_layout()
    out = FIG_DIR / "fig35_stage6_5_shared_data_revenge.png"
    fig.savefig(out)
    plt.close(fig)
    print(f"Wrote {out}")


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig35_shared_data_revenge()


if __name__ == "__main__":
    main()
