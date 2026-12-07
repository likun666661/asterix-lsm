#!/usr/bin/env python3
"""Generate publication-grade figures for the Stage 1 LSM write-stability study.

Usage:
    uv run --with matplotlib --with numpy scripts/plot_figures.py
"""

from __future__ import annotations

import csv
from collections import defaultdict
from pathlib import Path

import matplotlib as mpl
import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"
FIG_DIR = DOCS / "figures"

# Colorblind-friendly academic palette
C_HARD = "#c0392b"       # Brick red: NoLimitHardStall (Theorem 5.1)
C_PACE = "#1f5a8c"       # Deep steel blue: RateLimiterPacing (RocksDB-style)
C_ELASTIC = "#d97706"    # Warm amber: Elastic L0 batching
C_STRICT = "#2a7b5f"     # Deep teal-green: Strict T0 batching
C_GRAY = "#6b7280"
C_SHADE = "#e5e7eb"


def configure_style() -> None:
    mpl.rcParams.update(
        {
            "font.family": "sans-serif",
            "font.sans-serif": ["Helvetica Neue", "Arial", "DejaVu Sans"],
            "font.size": 10,
            "axes.titlesize": 11,
            "axes.titleweight": "bold",
            "axes.labelsize": 10,
            "axes.edgecolor": "#374151",
            "axes.linewidth": 0.9,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.grid": True,
            "grid.color": "#d1d5db",
            "grid.linestyle": "--",
            "grid.linewidth": 0.6,
            "grid.alpha": 0.75,
            "xtick.labelsize": 9,
            "ytick.labelsize": 9,
            "legend.fontsize": 8.8,
            "legend.frameon": True,
            "legend.facecolor": "white",
            "legend.edgecolor": "#d1d5db",
            "legend.framealpha": 0.92,
            "figure.facecolor": "white",
            "savefig.dpi": 300,
            "savefig.bbox": "tight",
            "savefig.pad_inches": 0.12,
        }
    )


def load_csv(path: Path) -> dict[str, list[dict[str, str]]]:
    groups: dict[str, list[dict[str, str]]] = defaultdict(list)
    with path.open(newline="") as f:
        for row in csv.DictReader(f):
            groups[row["run"]].append(row)
    return groups


def fig1_calibration_inflation(exp1: dict[str, list[dict[str, str]]]) -> None:
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.2, 4.3), gridspec_kw={"width_ratios": [1.0, 1.35]})

    # Panel (a): Elastic vs Strict Wmax across both experiments
    labels = ["Exp 1\n(8 MB/s, L0 3/5/8)", "Exp 2\n(10 MB/s, L0 3/5/16)"]
    elastic_vals = [1287.78, 1196.90]
    strict_vals = [790.72, 409.63]
    elastic_batch = ["8.0 L0/job", "13.6 L0/job"]
    strict_batch = ["3.0 L0/job", "3.0 L0/job"]
    inflations = ["+62.9%", "+192.2%"]

    x = np.arange(len(labels))
    width = 0.34

    b1 = ax1.bar(x - width / 2, elastic_vals, width, label="Elastic L0 (LevelDB/RocksDB default)", color=C_ELASTIC, alpha=0.9)
    b2 = ax1.bar(x + width / 2, strict_vals, width, label="Strict $T_0$ L0 (Luo Ch. 5.6.2 fix)", color=C_STRICT, alpha=0.92)

    for i, rect in enumerate(b1):
        h = rect.get_height()
        ax1.text(
            rect.get_x() + rect.get_width() / 2,
            h + 28,
            f"{h:,.0f}\n({elastic_batch[i]})",
            ha="center",
            va="bottom",
            fontsize=8.2,
            fontweight="bold",
            color="#92400e",
        )
    for i, rect in enumerate(b2):
        h = rect.get_height()
        ax1.text(
            rect.get_x() + rect.get_width() / 2,
            h + 28,
            f"{h:,.0f}\n({strict_batch[i]})",
            ha="center",
            va="bottom",
            fontsize=8.2,
            fontweight="bold",
            color="#14532d",
        )

    # Inflation callout badges
    for i in range(len(labels)):
        y_top = max(elastic_vals[i], strict_vals[i]) + 220
        ax1.annotate(
            f"Inflated {inflations[i]}",
            xy=(x[i] - width / 2, elastic_vals[i] + 150),
            xytext=(x[i] + 0.05, y_top),
            ha="center",
            fontsize=8.5,
            fontweight="bold",
            color="#991b1b",
            bbox=dict(boxstyle="round,pad=0.25", fc="#fee2e2", ec="#f87171", lw=0.8),
        )

    ax1.set_xticks(x)
    ax1.set_xticklabels(labels)
    ax1.set_ylabel("Closed-System $W_{\\max}$ (writes/s)")
    ax1.set_ylim(0, 1780)
    ax1.set_title("(a) Unsustainable Throughput Inflation")
    ax1.legend(loc="upper right", fontsize=8.0)

    # Panel (b): Exp 1 instantaneous closed-system write throughput time series
    t_e = [float(r["elapsed_s"]) for r in exp1["closed-elastic"]]
    w_e = [float(r["write_ops_s"]) for r in exp1["closed-elastic"]]
    t_s = [float(r["elapsed_s"]) for r in exp1["closed-strict"]]
    w_s = [float(r["write_ops_s"]) for r in exp1["closed-strict"]]

    ax2.axvspan(0, 12, color=C_SHADE, alpha=0.65, label="Warmup (0–12 s)")
    ax2.plot(t_e, w_e, color=C_ELASTIC, lw=1.8, marker="o", ms=2.6, label="Elastic L0 (instantaneous)")
    ax2.plot(t_s, w_s, color=C_STRICT, lw=1.8, marker="s", ms=2.6, label="Strict $T_0$ L0 (instantaneous)")

    ax2.hlines(1287.78, 12, 44, colors=C_ELASTIC, linestyles="--", lw=1.4)
    ax2.hlines(790.72, 12, 44, colors=C_STRICT, linestyles="--", lw=1.4)
    ax2.text(44.4, 1287.78, "1,288", va="center", ha="left", fontsize=8.2, color="#92400e", fontweight="bold")
    ax2.text(44.4, 790.72, "791", va="center", ha="left", fontsize=8.2, color="#14532d", fontweight="bold")

    ax2.axvline(12, color="#6b7280", ls=":", lw=1.0)
    ax2.text(6, 2820, "Warmup", ha="center", va="center", fontsize=8.5, color="#4b5563")
    ax2.text(22.5, 2820, "Measured Window (12–44 s)", ha="center", va="center", fontsize=8.5, color="#374151")

    ax2.set_xlim(0, 48.5)
    ax2.set_ylim(0, 3150)
    ax2.set_xlabel("Elapsed Time (s)")
    ax2.set_ylabel("Instantaneous Write Throughput (writes/s)")
    ax2.set_title("(b) Closed-System Calibration Time Series (Exp 1)")
    ax2.legend(loc="upper right", fontsize=8.0)

    fig.suptitle("Figure 1: Reproducing the Closed-System Unsustainable Throughput Trap (Luo Ch. 5.6.2)", y=1.02, fontsize=11.5, fontweight="bold")
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig1_calibration_inflation.png")
    plt.close(fig)


def fig2_burst_latency_and_stalls() -> None:
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.2, 4.4), gridspec_kw={"width_ratios": [1.18, 1.0]})

    # Panel (a): Exp 1 Write-Only Burst latency percentiles (Total vs Service)
    pcts = ["P50", "P90", "P95", "P99", "P99.9"]
    x = np.arange(len(pcts))

    hs_total = [0.961, 239.206, 378.536, 592.445, 685.244]
    pa_total = [60.326, 1137.705, 1312.817, 1674.576, 1754.268]
    hs_svc = [0.036, 0.128, 0.514, 6.029, 56.263]
    pa_svc = [0.058, 3.400, 4.993, 10.707, 34.996]

    ax1.plot(x, pa_total, color=C_PACE, lw=2.2, marker="o", ms=5.5, label="Pacing — Total (Queue + Service)")
    ax1.plot(x, hs_total, color=C_HARD, lw=2.2, marker="s", ms=5.5, label="HardStall — Total (Queue + Service)")
    ax1.plot(x, pa_svc, color=C_PACE, lw=1.5, ls="--", marker="^", ms=4.5, alpha=0.85, label="Pacing — Service only")
    ax1.plot(x, hs_svc, color=C_HARD, lw=1.5, ls="--", marker="v", ms=4.5, alpha=0.85, label="HardStall — Service only")

    ax1.set_yscale("log")
    ax1.set_xticks(x)
    ax1.set_xticklabels(pcts)
    ax1.set_ylim(0.02, 5500)
    ax1.set_ylabel("Write Latency (ms, log scale)")
    ax1.set_title("(a) Write-Only 8× Burst: Service vs. End-to-End Latency")

    # Key annotations
    ax1.annotate(
        "P99: 1,675 ms\n(2.8× worse)",
        xy=(3, 1674.576),
        xytext=(1.75, 2350),
        fontsize=8.2,
        fontweight="bold",
        color=C_PACE,
        arrowprops=dict(arrowstyle="->", color=C_PACE, lw=1.0),
    )
    ax1.annotate(
        "P99: 592 ms",
        xy=(3, 592.445),
        xytext=(2.15, 155),
        fontsize=8.2,
        fontweight="bold",
        color=C_HARD,
        arrowprops=dict(arrowstyle="->", color=C_HARD, lw=1.0),
    )
    ax1.annotate(
        "Service P99.9:\n56.3 to 35.0 ms",
        xy=(4, 34.996),
        xytext=(2.0, 22),
        fontsize=8.0,
        color="#374151",
        bbox=dict(boxstyle="round,pad=0.2", fc="white", ec="#d1d5db", lw=0.7),
        arrowprops=dict(arrowstyle="->", color="#6b7280", lw=0.9),
    )
    ax1.legend(loc="lower right", fontsize=7.8)

    # Panel (b): Internal L0 Stall vs External SLA Violations (>200ms, >1000ms)
    metrics = ["L0 Stall Time\n(Write Burst, s)", "L0 Stall Time\n(Mixed Burst, s)", "Writes >200 ms\n(Write Burst, %)", "Writes >1 s\n(Write Burst, %)"]
    ax2_r = ax2.twinx()
    ax2_r.spines["top"].set_visible(False)
    ax2_r.spines["right"].set_visible(True)
    ax2_r.spines["right"].set_color("#374151")
    ax2_r.grid(False)

    w = 0.34
    x_left = np.array([0, 1])
    b_hs_s = ax2.bar(x_left - w / 2, [4.016, 3.225], w, color=C_HARD, alpha=0.9, label="NoLimitHardStall (Theorem 5.1)")
    b_pa_s = ax2.bar(x_left + w / 2, [0.210, 0.317], w, color=C_PACE, alpha=0.9, label="RateLimiterPacing (RocksDB-style)")

    x_right = np.array([2.25, 3.25])
    b_hs_p = ax2_r.bar(x_right - w / 2, [11.925, 0.0], w, color=C_HARD, alpha=0.9, hatch="//", edgecolor="white")
    b_pa_p = ax2_r.bar(x_right + w / 2, [37.278, 13.700], w, color=C_PACE, alpha=0.9, hatch="//", edgecolor="white")

    for rect in list(b_hs_s) + list(b_pa_s):
        h = rect.get_height()
        ax2.text(rect.get_x() + rect.get_width() / 2, h + 0.12, f"{h:.2f}s", ha="center", va="bottom", fontsize=8.0, fontweight="bold")
    for rect in list(b_hs_p) + list(b_pa_p):
        h = rect.get_height()
        ax2_r.text(rect.get_x() + rect.get_width() / 2, h + 1.0, f"{h:.1f}%", ha="center", va="bottom", fontsize=8.0, fontweight="bold")

    ax2.axvline(1.625, color="#9ca3af", ls=":", lw=1.2)
    ax2.set_xticks([0, 1, 2.25, 3.25])
    ax2.set_xticklabels(metrics, fontsize=8.2)
    ax2.set_ylim(0, 5.7)
    ax2_r.set_ylim(0, 52)
    ax2.set_ylabel("L0 Hard-Stall Duration (s)", color="#111827")
    ax2_r.set_ylabel("End-to-End SLA Violation (%)", color="#111827")
    ax2.set_title("(b) Internal L0 Stalls vs. End-to-End Queue SLA")
    ax2.legend(loc="upper center", fontsize=8.0)

    fig.suptitle("Figure 2: Experiment 1 (8× Burst) — Pacing Eliminates L0 Stalls at the Cost of Queue Tail Latency", y=1.02, fontsize=11.5, fontweight="bold")
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig2_burst_latency_and_stalls.png")
    plt.close(fig)


def fig3_cache_miss_burst_timeseries(exp2: dict[str, list[dict[str, str]]]) -> None:
    hs = exp2["mixed-burst-hard-stall"]
    pa = exp2["mixed-burst-pacing"]

    t_hs = [float(r["elapsed_s"]) for r in hs]
    w_hs = [float(r["write_ops_s"]) for r in hs]
    l0_hs = [int(r["l0_files"]) for r in hs]
    r_hs = [float(r["read_ops_s"]) / 1000.0 for r in hs]

    t_pa = [float(r["elapsed_s"]) for r in pa]
    w_pa = [float(r["write_ops_s"]) for r in pa]
    l0_pa = [int(r["l0_files"]) for r in pa]
    r_pa = [float(r["read_ops_s"]) / 1000.0 for r in pa]

    fig, axes = plt.subplots(3, 1, figsize=(11.2, 8.2), sharex=True, gridspec_kw={"height_ratios": [1.0, 0.95, 1.15]})

    burst_windows = [(24, 32), (56, 64)]
    for ax in axes:
        for idx, (s, e) in enumerate(burst_windows):
            ax.axvspan(s, e, color="#fde68a", alpha=0.35, label="12× Write Burst Window" if (ax is axes[0] and idx == 0) else None)
        ax.axvline(64, color="#6b7280", ls=":", lw=1.0)

    # Panel A: Write throughput
    ax = axes[0]
    ax.plot(t_hs, w_hs, color=C_HARD, lw=2.0, label="NoLimitHardStall (Theorem 5.1)")
    ax.plot(t_pa, w_pa, color=C_PACE, lw=2.0, label="RateLimiterPacing (RocksDB-style)")
    ax.set_ylabel("Write Throughput\n(writes/s)")
    ax.set_ylim(-50, 1680)
    ax.set_title("(a) Instantaneous Write Throughput — HardStall Absorbs Bursts; Pacing Drags a 3.9 s Drain Tail")
    ax.annotate(
        "Pacing backlog drains\n3.91 s past cutoff",
        xy=(66.0, 560),
        xytext=(43.5, 1180),
        fontsize=8.3,
        fontweight="bold",
        color=C_PACE,
        arrowprops=dict(arrowstyle="->", color=C_PACE, lw=1.1),
    )
    ax.legend(loc="upper left", ncol=3, fontsize=8.3)

    # Panel B: L0 File Depth
    ax = axes[1]
    ax.step(t_hs, l0_hs, where="post", color=C_HARD, lw=2.1, label="HardStall L0 depth (peak = 16)")
    ax.step(t_pa, l0_pa, where="post", color=C_PACE, lw=2.1, label="Pacing L0 depth (peak = 8)")
    ax.axhline(16, color=C_HARD, ls="--", lw=1.0, alpha=0.7)
    ax.axhline(5, color=C_PACE, ls="--", lw=1.0, alpha=0.7)
    ax.text(35.0, 16.5, "l0_stop = 16", fontsize=8.0, color=C_HARD, fontweight="bold")
    ax.text(1.0, 5.5, "l0_slowdown = 5", fontsize=8.0, color=C_PACE, fontweight="bold")
    ax.annotate(
        "Hits L0=16 ceiling\n(331 ms hard stall)",
        xy=(64.0, 16),
        xytext=(45.5, 13.5),
        fontsize=8.3,
        fontweight="bold",
        color=C_HARD,
        arrowprops=dict(arrowstyle="->", color=C_HARD, lw=1.1),
    )
    ax.set_ylabel("L0 SSTable\nCount")
    ax.set_ylim(-0.5, 20.5)
    ax.set_title("(b) L0 File Accumulation — HardStall Uses L0 as a Burst Buffer up to 16; Pacing Caps L0 at 6–8")
    ax.legend(loc="upper left", ncol=2, fontsize=8.3)

    # Panel C: Concurrent Read Throughput (kops/s)
    ax = axes[2]
    ax.plot(t_hs, r_hs, color=C_HARD, lw=2.0, label="HardStall Read Throughput (50% 100-key Scan)")
    ax.plot(t_pa, r_pa, color=C_PACE, lw=2.0, label="Pacing Read Throughput (50% 100-key Scan)")
    ax.scatter([64.005], [35.430], color=C_HARD, s=48, zorder=5)
    ax.scatter([62.001], [47.540], color=C_PACE, s=48, zorder=5)
    ax.annotate(
        "Read cliff: 35.4k ops/s\n(-35% from burst onset)",
        xy=(64.005, 35.43),
        xytext=(44.0, 35.5),
        fontsize=8.5,
        fontweight="bold",
        color=C_HARD,
        bbox=dict(boxstyle="round,pad=0.25", fc="#fee2e2", ec="#f87171", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_HARD, lw=1.2),
    )
    ax.annotate(
        "Pacing floor: 47.5k ops/s\n(+34% higher read trough)",
        xy=(62.001, 47.54),
        xytext=(33.5, 48.0),
        fontsize=8.3,
        fontweight="bold",
        color=C_PACE,
        bbox=dict(boxstyle="round,pad=0.25", fc="#dbeafe", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_PACE, lw=1.2),
    )
    ax.set_ylabel("Concurrent Read\nThroughput (kops/s)")
    ax.set_xlabel("Elapsed Time (s)  [Shaded = 12× Write Burst; Vertical Dotted Line = 64 s Schedule Cutoff]")
    ax.set_ylim(28, 108)
    ax.set_xlim(0, 69)
    ax.set_title("(c) Concurrent Read Throughput (32× Cache-Miss, 4 Readers) — L0 Pile-Up Directly Erodes Scan Throughput")
    ax.legend(loc="upper right", fontsize=8.3)

    fig.suptitle("Figure 3: Experiment 2 (32× Cache-Miss Mixed Burst) — Synchronized Write, L0 Depth, and Read Telemetry", y=1.01, fontsize=11.8, fontweight="bold")
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig3_cache_miss_burst_timeseries.png")
    plt.close(fig)


def fig4_l0_read_vs_write_tradeoff(exp2: dict[str, list[dict[str, str]]]) -> None:
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.2, 4.4), gridspec_kw={"width_ratios": [1.05, 1.15]})

    # Panel (a): Experiment 2 Write Total Latency Percentiles (420x gap!)
    pcts = ["P50", "P90", "P95", "P99", "P99.9"]
    x = np.arange(len(pcts))
    hs_total = [0.223, 2.386, 3.635, 9.101, 15.163]
    pa_total = [99.615, 2432.696, 2933.916, 3818.914, 3963.617]

    ax1.plot(x, pa_total, color=C_PACE, lw=2.3, marker="o", ms=6, label="RateLimiterPacing (Total)")
    ax1.plot(x, hs_total, color=C_HARD, lw=2.3, marker="s", ms=6, label="NoLimitHardStall (Total)")
    ax1.fill_between(x, hs_total, pa_total, color="#bfdbfe", alpha=0.25)

    ax1.set_yscale("log")
    ax1.set_xticks(x)
    ax1.set_xticklabels(pcts)
    ax1.set_ylim(0.1, 12000)
    ax1.set_ylabel("End-to-End Write Latency (ms, log scale)")
    ax1.set_title("(a) Exp 2 Write Latency: Over-Throttling Penalty")

    ax1.annotate(
        "P99: 3,819 ms\n(420× higher!)",
        xy=(3, 3818.914),
        xytext=(1.2, 5200),
        fontsize=8.5,
        fontweight="bold",
        color=C_PACE,
        arrowprops=dict(arrowstyle="->", color=C_PACE, lw=1.1),
    )
    ax1.annotate(
        "P99: 9.10 ms",
        xy=(3, 9.101),
        xytext=(2.2, 0.8),
        fontsize=8.5,
        fontweight="bold",
        color=C_HARD,
        arrowprops=dict(arrowstyle="->", color=C_HARD, lw=1.1),
    )
    ax1.legend(loc="lower right", fontsize=8.3)

    # Panel (b): Empirical correlation between L0 file count and concurrent read throughput
    hs_rows = [r for r in exp2["mixed-burst-hard-stall"] if r["phase"].startswith("measure")]
    pa_rows = [r for r in exp2["mixed-burst-pacing"] if r["phase"].startswith("measure")]

    l0_h = np.array([int(r["l0_files"]) for r in hs_rows], dtype=float)
    rd_h = np.array([float(r["read_ops_s"]) / 1000.0 for r in hs_rows], dtype=float)
    l0_p = np.array([int(r["l0_files"]) for r in pa_rows], dtype=float)
    rd_p = np.array([float(r["read_ops_s"]) / 1000.0 for r in pa_rows], dtype=float)

    ax2.scatter(l0_h, rd_h, color=C_HARD, alpha=0.72, s=34, marker="s", label="HardStall (1 s samples)")
    ax2.scatter(l0_p, rd_p, color=C_PACE, alpha=0.72, s=34, marker="o", label="Pacing (1 s samples)")

    # Fit linear trend across all samples
    all_l0 = np.concatenate([l0_h, l0_p])
    all_rd = np.concatenate([rd_h, rd_p])
    slope, intercept = np.polyfit(all_l0, all_rd, 1)
    corr = np.corrcoef(all_l0, all_rd)[0, 1]
    r2 = corr * corr
    xs = np.linspace(0, 16, 100)
    ax2.plot(xs, slope * xs + intercept, color="#111827", lw=1.8, ls="--", label=f"Linear fit ({slope:.2f} kops/s per L0 file, $R^2$={r2:.2f})")

    ax2.set_xlabel("L0 SSTable File Count (l0_files)")
    ax2.set_ylabel("Concurrent Read Throughput (kops/s)")
    ax2.set_xlim(-0.5, 17.0)
    ax2.set_ylim(30, 108)
    ax2.set_title("(b) Empirical Cost of L0 Depth on Cache-Miss Reads")
    ax2.legend(loc="upper right", fontsize=8.0)

    fig.suptitle("Figure 4: The Fundamental Write-Queue vs. Read-Amplification Trade-Off (Experiment 2)", y=1.02, fontsize=11.5, fontweight="bold")
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig4_l0_read_vs_write_tradeoff.png")
    plt.close(fig)


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    exp1 = load_csv(DOCS / "stage1-benchmark-timeseries.csv")
    exp2 = load_csv(DOCS / "stage1-cache-miss-mixed-timeseries.csv")

    fig1_calibration_inflation(exp1)
    fig2_burst_latency_and_stalls()
    fig3_cache_miss_burst_timeseries(exp2)
    fig4_l0_read_vs_write_tradeoff(exp2)
    print(f"Generated 4 publication figures in {FIG_DIR}")


if __name__ == "__main__":
    main()
