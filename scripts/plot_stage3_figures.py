#!/usr/bin/env python3
"""Generate publication-grade 300 DPI figures for Stage 3 (Chen Luo Ch. 6 Adaptive Memory Management).

Usage:
    uv run --with matplotlib --with numpy scripts/plot_stage3_figures.py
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
C_STATIC = "#9ca3af"     # Cool gray
C_MAXMEM = "#d97706"     # Warm amber
C_MINLSN = "#1f5a8c"     # Deep steel blue
C_OPT = "#2a7b5f"        # Deep teal-green
C_RED = "#c0392b"        # Brick red
C_PURPLE = "#7c3aed"     # Royal purple
C_BLUE_LT = "#3b82f6"    # Bright blue


def configure_style() -> None:
    mpl.rcParams.update(
        {
            "font.family": "sans-serif",
            "font.sans-serif": ["Helvetica Neue", "Arial", "DejaVu Sans"],
            "font.size": 10,
            "axes.titlesize": 10.8,
            "axes.titleweight": "bold",
            "axes.labelsize": 9.8,
            "axes.edgecolor": "#374151",
            "axes.linewidth": 0.9,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.grid": True,
            "grid.color": "#d1d5db",
            "grid.linestyle": "--",
            "grid.linewidth": 0.6,
            "grid.alpha": 0.75,
            "xtick.labelsize": 8.8,
            "ytick.labelsize": 8.8,
            "legend.fontsize": 8.0,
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


def fig15_flush_policies() -> None:
    rows = load_rows("stage3-ch6-flush-policies.csv")
    mem_rows = {(r["policy"], int(r["write_mem_mb"])): r for r in rows if r["sweep"] == "memory"}
    skew_rows = {(r["policy"], r["skew"]): r for r in rows if r["sweep"] == "skew"}

    fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(13.8, 4.4))

    policies = [
        ("Static", "Static (M/K)", C_STATIC, "s", "--"),
        ("MaxMemory", "MaxMemory (RocksDB)", C_MAXMEM, "^", "-."),
        ("MinLsn", "MinLsn (Luo Sec. 6.4.2)", C_MINLSN, "o", "-"),
        ("Optimal", "Optimal (Luo Eq. 6.2)", C_OPT, "D", "-"),
    ]

    # Panel (a): Write amplification vs Write Memory (80-20 skew)
    mems = [2, 4, 8, 16]
    x1 = np.arange(len(mems))
    for key, label, col, mk, ls in policies:
        ys = [float(mem_rows[(key, m)]["write_amp"]) for m in mems]
        ax1.plot(x1, ys, color=col, marker=mk, ls=ls, lw=2.1, ms=5.8, label=label)

    ax1.annotate(
        "-31.5% WA vs Static\n(3.18x vs 4.65x at 8 MiB)",
        xy=(2, 3.183),
        xytext=(1.65, 7.6),
        ha="center",
        fontsize=7.7,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_OPT, lw=1.0),
    )
    ax1.set_xticks(x1)
    ax1.set_xticklabels([f"{m} MiB" for m in mems])
    ax1.set_ylim(1.2, 11.4)
    ax1.set_xlabel("Shared Write Memory Budget (80-20 Skew)")
    ax1.set_ylabel("SSTable Write Amplification (x)")
    ax1.set_title("(a) Write Amplification vs. Write Memory")
    ax1.legend(loc="upper right", fontsize=7.5)

    # Panel (b): Sustained Throughput vs Skewness (8 MiB)
    skews = ["50-50", "70-30", "80-20", "90-10"]
    x2 = np.arange(len(skews))
    for key, label, col, mk, ls in policies:
        ys = [float(skew_rows[(key, s)]["ops_per_sec"]) / 1000.0 for s in skews]
        ax2.plot(x2, ys, color=col, marker=mk, ls=ls, lw=2.1, ms=5.8, label=label)

    ax2.annotate(
        "+62.4% vs Static\n(21.6k vs 13.3k ops/s)",
        xy=(3, 21.56),
        xytext=(1.65, 22.8),
        ha="center",
        fontsize=7.7,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_OPT, lw=1.0),
    )
    ax2.set_xticks(x2)
    ax2.set_xticklabels(skews)
    ax2.set_ylim(7.0, 25.5)
    ax2.set_xlabel("Hot-Cold Tree Write Skew (8 Trees, 8 MiB)")
    ax2.set_ylabel("Sustained Write Throughput (k ops/s)")
    ax2.set_title("(b) Throughput Across Tree Skewness")
    ax2.legend(loc="lower left", fontsize=7.3, ncol=2)

    # Panel (c): Hot-Tree Pooled Memory Share (%) across Skewness
    w = 0.19
    offsets = np.linspace(-1.5 * w, 1.5 * w, len(policies))
    for (key, label, col, _, _), off in zip(policies, offsets):
        vals = [float(skew_rows[(key, s)]["hot_mem_share_pct"]) for s in skews]
        bars = ax3.bar(x2 + off, vals, w * 0.92, color=col, alpha=0.92, label=label)
        if key == "MinLsn":
            for rect, v in zip(bars, vals):
                ax3.text(rect.get_x() + rect.get_width() / 2, v + 1.8, f"{v:.0f}%", ha="center", va="bottom", fontsize=7.2, fontweight="bold", color=C_MINLSN)

    # Reference line showing true hot write traffic share (50, 70, 80, 90%)
    ax3.plot(x2, [50, 70, 80, 90], color="#111827", ls=":", lw=1.4, marker="*", ms=6.5, label="Ideal Write Share")
    ax3.set_xticks(x2)
    ax3.set_xticklabels(skews)
    ax3.set_ylim(0, 108)
    ax3.set_xlabel("Hot-Cold Tree Write Skew (8 Trees, 8 MiB)")
    ax3.set_ylabel("Hot Trees' Pooled Memory Share (%)")
    ax3.set_title("(c) Memory Allocation Tracking Write Skew")
    ax3.legend(loc="upper left", fontsize=7.1, ncol=2)

    fig.suptitle(
        "Figure 15: Multi-LSM Shared Write Memory Pool — Flush Policies Under Skew (8 Trees, 83 MiB Base, Luo Fig. 6.11)",
        y=1.03,
        fontsize=10.8,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig15_ch6_flush_policies.png")
    plt.close(fig)


def fig16_cost_curve_and_accuracy() -> None:
    rows = load_rows("stage3-ch6-cost-curve.csv")
    grid16 = [r for r in rows if r["experiment"] == "grid" and abs(float(r["total_mem_mb"]) - 16.0) < 1e-6]
    comp = {(r["mode"], int(round(float(r["total_mem_mb"])))): r for r in rows if r["experiment"] == "comparison"}

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(12.8, 4.6), gridspec_kw={"width_ratios": [1.18, 1.0]}
    )

    # Panel (a): 16 MiB I/O Cost U-Curve (Luo Fig. 6.5)
    xs = [float(r["write_mem_mb"]) for r in grid16]
    w_cost = [float(r["write_kb_op"]) for r in grid16]
    m_cost = [float(r["merge_read_kb_op"]) for r in grid16]
    q_cost = [float(r["query_read_kb_op"]) for r in grid16]
    tot_cost = [float(r["weighted_cost_kb_op"]) for r in grid16]

    ax1.plot(xs, tot_cost, color="#111827", marker="o", lw=2.5, ms=6.0, label="Weighted Total (2w + m + q)")
    ax1.plot(xs, w_cost, color=C_RED, marker="s", ls="--", lw=1.8, ms=4.8, label="Write Cost (w)")
    ax1.plot(xs, m_cost, color=C_MAXMEM, marker="^", ls="-.", lw=1.8, ms=4.8, label="Merge Read Cost (m)")
    ax1.plot(xs, q_cost, color=C_MINLSN, marker="D", ls=":", lw=1.9, ms=4.8, label="Query Read Cost (q)")

    # Plot tuned point on 16 MiB curve
    t16 = comp[("tuned", 16)]
    tx, ty = float(t16["write_mem_mb"]), float(t16["weighted_cost_kb_op"])
    ax1.scatter([tx], [ty], color=C_OPT, s=110, zorder=6, edgecolors="white", linewidth=1.2, label="White-Box Tuned (6.28 MiB)")

    ax1.annotate(
        "Tuned: 2.23 KiB/op\n(+3.8% of 8 MiB grid opt)",
        xy=(tx, ty),
        xytext=(8.6, 3.85),
        ha="center",
        fontsize=7.8,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_OPT, lw=1.1, connectionstyle="arc3,rad=0.12"),
    )
    ax1.annotate(
        "Coupled cache surprise:\nquery reads drop -23.5% (1->4 MiB)\nas compaction churn subsides!",
        xy=(4.0, 0.739),
        xytext=(8.8, 0.32),
        ha="center",
        fontsize=7.3,
        fontweight="bold",
        color=C_MINLSN,
        bbox=dict(boxstyle="round,pad=0.20", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_MINLSN, lw=1.0),
    )

    ax1.set_xlim(0.5, 14.8)
    ax1.set_ylim(0, 6.9)
    ax1.set_xlabel("Write Memory Allocation x (MiB, out of 16 MiB Total Budget)")
    ax1.set_ylabel("I/O Cost per Operation (KiB/op)")
    ax1.set_title("(a) Measured I/O Cost U-Curve (M = 16 MiB, 50% Writes, Luo Fig. 6.5)")
    ax1.legend(loc="upper right", fontsize=7.4)

    # Panel (b): Accuracy across 12, 16, 24 MiB (Luo Fig. 6.15)
    budgets = [12, 16, 24]
    x2 = np.arange(len(budgets))
    w = 0.19
    modes = [
        ("min-static", "1 MiB Static (Cold Start)", C_RED),
        ("50%-static", "50/50 Static Split", C_STATIC),
        ("tuned", "White-Box MemoryTuner", C_OPT),
        ("opt", "Exhaustive Grid Opt", C_MINLSN),
    ]
    offsets = np.linspace(-1.5 * w, 1.5 * w, len(modes))
    for (m_key, label, col), off in zip(modes, offsets):
        vals = [float(comp[(m_key, b)]["weighted_cost_kb_op"]) for b in budgets]
        bars = ax2.bar(x2 + off, vals, w * 0.92, color=col, alpha=0.92, label=label)
        for rect, v in zip(bars, vals):
            ax2.text(
                rect.get_x() + rect.get_width() / 2,
                v + 0.12,
                f"{v:.2f}",
                ha="center",
                va="bottom",
                fontsize=7.3,
                fontweight="bold",
                color="#111827",
                rotation=90,
            )

    ax2.annotate(
        "-59% to -72% vs 1 MiB start;\nwithin 3.8%-6.6% of grid opt!",
        xy=(1.0 + offsets[2], 2.95),
        xytext=(1.10, 5.05),
        ha="center",
        fontsize=7.6,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_OPT, lw=1.0),
    )

    ax2.set_xticks(x2)
    ax2.set_xticklabels([f"{b} MiB Total" for b in budgets])
    ax2.set_ylim(0, 9.2)
    ax2.set_ylabel("Weighted I/O Cost (KiB/op, w=2, r=1)")
    ax2.set_title("(b) Tuner Accuracy vs. Exhaustive Grid (Luo Fig. 6.15)")
    ax2.legend(loc="upper right", fontsize=7.4)

    fig.suptitle(
        "Figure 16: White-Box Online Memory Tuner — Real I/O U-Curve & Zero-Training Convergence Across Budgets",
        y=1.02,
        fontsize=10.8,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig16_ch6_cost_curve_and_accuracy.png")
    plt.close(fig)


def fig17_tuner_mechanics() -> None:
    rows = load_rows("stage3-ch6-tuner-mechanics.csv")
    by_case: dict[tuple[int, int], list[dict[str, str]]] = {}
    for r in rows:
        key = (int(r["total_mem_mb"]), int(r["write_ratio_pct"]))
        by_case.setdefault(key, []).append(r)

    fig, axes = plt.subplots(2, 2, figsize=(12.2, 7.0), sharex=True)
    ratios = [
        (10, "10% Writes", C_MINLSN, "o", "-"),
        (25, "25% Writes", C_MAXMEM, "s", "--"),
        (50, "50% Writes", C_RED, "D", "-"),
    ]

    for row_idx, mem in enumerate([12, 24]):
        ax_m = axes[row_idx, 0]
        ax_c = axes[row_idx, 1]
        for ratio, label, col, mk, ls in ratios:
            series = by_case[(mem, ratio)]
            cycles = [int(r["cycle"]) for r in series]
            wm = [float(r["write_mem_mb"]) for r in series]
            io = [float(r["total_io_kb_op"]) for r in series]
            ax_m.plot(cycles, wm, color=col, marker=mk, ls=ls, lw=2.0, ms=4.8, label=label)
            ax_c.plot(cycles, io, color=col, marker=mk, ls=ls, lw=2.0, ms=4.8, label=label)

        ax_m.set_ylabel("Write Memory (MiB)")
        ax_c.set_ylabel("Total I/O Cost (KiB/op)")
        ax_m.set_title(f"({chr(97 + row_idx * 2)}) M = {mem} MiB: Tuned Write Memory Trajectory")
        ax_c.set_title(f"({chr(98 + row_idx * 2)}) M = {mem} MiB: Total I/O Cost Reduction")
        ax_m.set_ylim(0, 6.2 if mem == 12 else 11.4)
        ax_c.set_ylim(0, 4.6 if mem == 12 else 4.2)
        ax_m.legend(loc="upper left", fontsize=7.8)
        ax_c.legend(loc="upper right", fontsize=7.8)

    axes[1, 0].set_xlabel("Tuning Cycle (24,576 ops / cycle)")
    axes[1, 1].set_xlabel("Tuning Cycle (24,576 ops / cycle)")
    for ax in axes.flat:
        ax.set_xticks([1, 3, 5, 7, 9, 11, 13, 14])

    fig.suptitle(
        "Figure 17: Memory Tuner Basic Mechanics — Monotonic Write-Memory Scaling With Write Ratio & Budget (Luo Fig. 6.14)",
        y=1.01,
        fontsize=10.8,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig17_ch6_tuner_mechanics.png")
    plt.close(fig)


def fig18_phase_shift_stability() -> None:
    rows = load_rows("stage3-ch6-tuner-responsiveness.csv")
    by_cap: dict[int, list[dict[str, str]]] = {}
    for r in rows:
        by_cap.setdefault(int(r["max_step_pct"]), []).append(r)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(13.0, 4.7))

    caps = [
        (10, "10% cap (Luo default: 0 reversals)", C_OPT, "o", "-", 2.5),
        (30, "30% cap (3 reversals)", C_MINLSN, "s", "--", 1.8),
        (50, "50% cap (3 reversals)", C_MAXMEM, "^", "-.", 1.8),
        (100, "100% cap (4 reversals, hits floor)", C_RED, "D", ":", 2.0),
    ]

    for cap, label, col, mk, ls, lw in caps:
        series = by_cap[cap]
        cycles = [int(r["cycle"]) for r in series]
        wm = [float(r["write_mem_mb"]) for r in series]
        io = [float(r["weighted_io_kb_op"]) for r in series]
        ax1.plot(cycles, wm, color=col, marker=mk, ls=ls, lw=lw, ms=4.5, label=label)
        ax2.plot(cycles, io, color=col, marker=mk, ls=ls, lw=lw, ms=4.5, label=label)

    for ax in (ax1, ax2):
        ax.axvline(10.5, color="#111827", ls="--", lw=1.2)
        ax.axvspan(10.5, 22.6, color="#f3f4f6", alpha=0.55, zorder=0)
        ax.set_xticks([1, 4, 7, 10, 13, 16, 19, 22])
        ax.set_xlim(0.6, 22.5)
        ax.set_xlabel("Tuning Cycle (Phase 1: 50% Writes | Phase 2: 5% Writes)")

    ax1.text(5.5, 7.85, "Phase 1: 50% Writes", ha="center", va="top", fontsize=8.1, fontweight="bold", color="#374151")
    ax1.text(16.5, 7.85, "Phase 2: 5% Writes (Read-Heavy)", ha="center", va="top", fontsize=8.1, fontweight="bold", color="#374151")
    ax1.annotate(
        "100% cap slams into 1 MiB\nfloor twice (oscillates!)",
        xy=(15, 1.05),
        xytext=(16.9, 6.25),
        ha="center",
        fontsize=7.5,
        fontweight="bold",
        color="#7f1d1d",
        bbox=dict(boxstyle="round,pad=0.20", fc="#fee2e2", ec="#f87171", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_RED, lw=1.0, connectionstyle="arc3,rad=0.14"),
    )
    ax1.set_ylim(0.5, 8.3)
    ax1.set_ylabel("Allocated Write Memory (MiB)")
    ax1.set_title("(a) Write Memory Response & Oscillation (Luo Fig. 6.17a)")
    ax1.legend(loc="lower left", fontsize=7.2)

    ax2.annotate(
        "100% cap overshoot spikes\nI/O to 3.84 KiB/op (4.8x worse!)",
        xy=(15, 3.845),
        xytext=(9.8, 5.15),
        ha="center",
        fontsize=7.5,
        fontweight="bold",
        color="#7f1d1d",
        bbox=dict(boxstyle="round,pad=0.20", fc="#fee2e2", ec="#f87171", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_RED, lw=1.0, connectionstyle="arc3,rad=-0.12"),
    )
    ax2.annotate(
        "10% cap glides smoothly\nto 0.80 KiB/op (lowest tail I/O)",
        xy=(22, 0.771),
        xytext=(18.5, 3.55),
        ha="center",
        fontsize=7.5,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.20", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_OPT, lw=1.0, connectionstyle="arc3,rad=-0.10"),
    )
    ax2.set_ylim(0.2, 6.4)
    ax2.set_ylabel("Weighted I/O Cost (KiB/op, w=2, r=1)")
    ax2.set_title("(b) Weighted I/O Stability Across Step Caps (Luo Fig. 6.17b)")
    ax2.legend(loc="upper right", fontsize=7.3)

    fig.suptitle(
        "Figure 18: Online Phase-Shift Responsiveness & Step-Size Stability (M = 16 MiB, 50% -> 5% Writes, Luo Fig. 6.16-6.17)",
        y=1.02,
        fontsize=10.8,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig18_ch6_phase_shift_stability.png")
    plt.close(fig)


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig15_flush_policies()
    fig16_cost_curve_and_accuracy()
    fig17_tuner_mechanics()
    fig18_phase_shift_stability()
    print(f"Generated 4 Stage 3 publication figures in {FIG_DIR}")


if __name__ == "__main__":
    main()
