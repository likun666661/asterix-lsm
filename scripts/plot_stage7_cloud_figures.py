#!/usr/bin/env python3
"""Generate Stage 7 publication figures (fig52 & fig53, 300 DPI):
- fig52: Ephemeral Cloud Cold Start (ASTRMT01 Single-GET) & Real S3 Megapage/CloudGap Range-GET Coalescing
- fig53: Tier-2 NVMe Selective Column Cache Under Scan Storm & Disaggregated 1/2/4 Reader Node Scaling
"""

from __future__ import annotations

import csv
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
FIGURES = DOCS / "figures"
FIGURES.mkdir(parents=True, exist_ok=True)

C_TEAL = "#0F766E"
C_BLUE = "#1D4ED8"
C_SKY = "#0284C7"
C_AMBER = "#D97706"
C_RED = "#DC2626"
C_SLATE = "#64748B"
C_DARK = "#1E293B"
C_MUTED = "#475569"
C_GRID = "#E2E8F0"

plt.rcParams.update(
    {
        "font.family": "DejaVu Sans",
        "font.size": 9.3,
        "axes.titlesize": 10.6,
        "axes.titleweight": "bold",
        "axes.labelsize": 9.3,
        "axes.edgecolor": "#CBD5E1",
        "axes.linewidth": 0.8,
        "xtick.color": C_DARK,
        "ytick.color": C_DARK,
        "text.color": C_DARK,
        "figure.facecolor": "white",
        "axes.facecolor": "white",
        "savefig.dpi": 300,
    }
)


def load_csv(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def plot_fig52() -> None:
    cold_rows = load_csv(DOCS / "stage7-cloud-cold-start.csv")
    coal_rows = load_csv(DOCS / "stage7-s3-megapage-coalescing.csv")

    cold_map = {(r["corpus"], r["profile"], r["mode"]): r for r in cold_rows}
    coal_map = {(int(r["threads"]), r["workload"], r["mode"]): r for r in coal_rows}

    fig, axes = plt.subplots(1, 2, figsize=(16.8, 5.6), gridspec_kw={"width_ratios": [1.0, 1.18]})
    fig.suptitle(
        "Stage 7 (Part 1): Real RustFS S3 Cold-Start Recovery & Megapage/CloudGap Range-GET Coalescing (SigV4 HTTP)",
        fontsize=12.4,
        fontweight="bold",
        y=0.985,
    )

    # --- Panel (a): Cold-Start Open Latency (ms, log) ---
    ax = axes[0]
    groups = [
        ("Bluesky 1M\nS3-Express (2ms)", "Bluesky 1M", "S3Express"),
        ("Bluesky 1M\nS3-Standard (20ms)", "Bluesky 1M", "S3Standard"),
        ("BGL 4.75M\nS3-Express (2ms)", "BGL 4.75M", "S3Express"),
        ("BGL 4.75M\nS3-Standard (20ms)", "BGL 4.75M", "S3Standard"),
    ]
    modes = [
        ("SerialPageZeroWalk", "Serial PageZero Walk", C_RED),
        ("FullDownload", "Full Table Download", C_AMBER),
        ("LazyMetaSingleGet", "Lazy .meta Single-GET", C_TEAL),
    ]
    x = np.arange(len(groups))
    w = 0.25

    for idx, (mode_key, label, col) in enumerate(modes):
        vals = [float(cold_map[(c, p, mode_key)]["open_ms"]) for _, c, p in groups]
        bars = ax.bar(x + (idx - 1) * w, vals, w, color=col, edgecolor="white", linewidth=0.9, label=label, zorder=3)
        for bar, val in zip(bars, vals):
            txt = f"{val/1000:.1f}s" if val >= 1000 else (f"{val:.0f}" if val >= 50 else f"{val:.1f}")
            ax.text(
                bar.get_x() + bar.get_width() / 2,
                val * 1.14,
                txt,
                ha="center",
                va="bottom",
                fontsize=7.5,
                fontweight="bold" if mode_key == "LazyMetaSingleGet" else "normal",
                color=col if mode_key == "LazyMetaSingleGet" else C_DARK,
            )

    ax.set_yscale("log")
    ax.grid(True, axis="y", which="major", color=C_GRID, linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)
    ax.set_ylim(2, 62000)
    ax.set_xticks(x)
    ax.set_xticklabels([g[0] for g in groups], fontsize=8.3)
    ax.set_ylabel("Table Cold-Open Latency (ms, log; Lower = Better)")
    ax.set_title("(a) Ephemeral Compute Cold-Open (1 GET vs 127–952 GETs)")
    ax.text(
        0.03,
        0.96,
        "S3-Standard (20 ms) Lazy .meta Single-GET:\n"
        "• Bluesky (177 MB): 43.9 ms (85× vs Serial, 13.2× vs Full, 0.94 MB)\n"
        "• BGL (4.75M, 317 leaves): 36.6 ms (510× vs Serial 18.7 s!)",
        transform=ax.transAxes,
        fontsize=7.6,
        fontweight="bold",
        color=C_TEAL,
        va="top",
        ha="left",
        bbox=dict(boxstyle="round,pad=0.25", facecolor="#F0FDFA", edgecolor="#5EEAD4", lw=0.8),
        zorder=6,
    )
    ax.legend(loc="upper right", bbox_to_anchor=(0.99, 0.77), frameon=True, facecolor="white", edgecolor=C_GRID, fontsize=7.8)

    # --- Panel (b): Megapage & CloudGap Range-GET Coalescing (8T, S3-Standard 20 ms) ---
    ax = axes[1]
    workloads = ["5-col", "10-col", "15-col", "FullAssembly"]
    w_labels = ["5 Columns\n(13.8 MB raw)", "10 Columns\n(15.9 MB raw)", "15 Columns\n(17.2 MB raw)", "Full Assembly\n(944k docs, 161 MB)"]
    c_modes = [
        ("Disabled", "Uncoalesced (Disabled)", C_RED),
        ("Megapage (16K)", "Megapage (16 KiB)", C_AMBER),
        ("CloudGap (64K)", "CloudGap (64 KiB)", C_SKY),
        ("CloudGap (256K)", "CloudGap (256 KiB)", C_BLUE),
    ]
    x2 = np.arange(len(workloads))
    w2 = 0.20

    for idx, (m_key, label, col) in enumerate(c_modes):
        vals = [float(coal_map[(8, wl, m_key)]["elapsed_ms"]) for wl in workloads]
        gets = [int(coal_map[(8, wl, m_key)]["s3_get_calls"]) for wl in workloads]
        bars = ax.bar(x2 + (idx - 1.5) * w2, vals, w2, color=col, edgecolor="white", linewidth=0.8, label=label, zorder=3)
        for bar, val, g in zip(bars, vals, gets):
            lbl = f"{val/1000:.1f}s" if val >= 2000 else f"{val:.0f}"
            if m_key in ("Disabled", "CloudGap (256K)"):
                lbl = f"{lbl}\n({g})"
            ax.text(
                bar.get_x() + bar.get_width() / 2,
                val * 1.13,
                lbl,
                ha="center",
                va="bottom",
                fontsize=7.0,
                fontweight="bold" if m_key == "CloudGap (256K)" else "normal",
                color=col if m_key in ("Disabled", "CloudGap (256K)") else C_MUTED,
            )

    ax.set_yscale("log")
    ax.grid(True, axis="y", which="major", color=C_GRID, linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)
    ax.set_ylim(120, 145000)
    ax.set_xticks(x2)
    ax.set_xticklabels(w_labels, fontsize=8.3)
    ax.set_ylabel("8-Thread Cold S3 Read Latency (ms, log; Lower = Better)")
    ax.set_title("(b) Stage 6.10 Megapage & CloudGap Revenge on Real S3 (20 ms)")
    ax.text(
        0.03,
        0.96,
        "Real S3-Standard (20 ms, numbers in () = S3 GET calls):\n"
        "• 15-col: 3,404 -> 375 ms (9.1× faster), 945 -> 84 GETs ($378 -> $33.6/1M)\n"
        "• FullAssembly: 44.4 s -> 0.98 s (45.4× faster!), 11,884 -> 189 GETs ($4,754 -> $75.6/1M)",
        transform=ax.transAxes,
        fontsize=7.5,
        fontweight="bold",
        color=C_BLUE,
        va="top",
        ha="left",
        bbox=dict(boxstyle="round,pad=0.25", facecolor="#EFF6FF", edgecolor="#93C5FD", lw=0.8),
        parse_math=False,
        zorder=6,
    )
    ax.legend(loc="upper left", bbox_to_anchor=(0.02, 0.77), ncol=2, frameon=True, facecolor="white", edgecolor=C_GRID, fontsize=7.6)

    for a in axes:
        a.spines["top"].set_visible(False)
        a.spines["right"].set_visible(False)

    plt.tight_layout(rect=[0.0, 0.0, 1.0, 0.945])
    out = FIGURES / "fig52_stage7_cloud_cold_start_and_coalescing.png"
    fig.savefig(out, dpi=300)
    plt.close(fig)
    print(f"Wrote {out}")


def plot_fig53() -> None:
    nvme_rows = load_csv(DOCS / "stage7-nvme-selective-cache.csv")
    node_rows = load_csv(DOCS / "stage7-disaggregated-multinode.csv")

    nvme_map = {(int(r["nvme_budget_mb"]), r["policy"]): r for r in nvme_rows}
    node_map = {(int(r["reader_nodes"]), r["phase"]): r for r in node_rows}

    fig, axes = plt.subplots(1, 2, figsize=(16.8, 5.6), gridspec_kw={"width_ratios": [1.1, 1.05]})
    fig.suptitle(
        "Stage 7 (Part 2): Tier-2 NVMe Selective Column Caching & Disaggregated Stateless Compute Scaling (Real RustFS S3)",
        fontsize=12.4,
        fontweight="bold",
        y=0.985,
    )

    # --- Panel (a): Selective NVMe Cache vs Naive LRU Post-Storm SQL Latency ---
    ax = axes[0]
    budgets = [0, 16, 48, 96, 256]
    b_labels = ["0 MB\n(S3 Direct)", "16 MB\n(9% table)", "48 MB\n(27% table)", "96 MB\n(54% table)", "256 MB\n(Full)"]
    x = np.arange(len(budgets))
    w = 0.35

    all_ms = [float(nvme_map[(b, "All")]["post_storm_sql_ms"]) for b in budgets]
    sel_ms = [float(nvme_map[(b, "Selective")]["post_storm_sql_ms"]) for b in budgets]
    all_hr = [float(nvme_map[(b, "All")]["nvme_hit_rate_pct"]) for b in budgets]
    sel_hr = [float(nvme_map[(b, "Selective")]["nvme_hit_rate_pct"]) for b in budgets]

    b1 = ax.bar(x - w / 2, all_ms, w, color=C_RED, alpha=0.78, edgecolor="white", linewidth=0.9, label="All (Naive LRU)", zorder=3)
    b2 = ax.bar(x + w / 2, sel_ms, w, color=C_TEAL, edgecolor="white", linewidth=0.9, label="Selective (Scan-Resistant)", zorder=3)

    for bar, val, hr in zip(b1, all_ms, all_hr):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            val * 1.13,
            f"{val:.0f} ms\n({hr:.0f}%)" if val >= 50 else f"{val:.1f}\n({hr:.0f}%)",
            ha="center",
            va="bottom",
            fontsize=7.3,
            color=C_RED if hr == 0 and val > 500 else C_MUTED,
        )
    for bar, val, hr in zip(b2, sel_ms, sel_hr):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            val * 1.13,
            f"{val:.0f} ms\n({hr:.0f}%)" if val >= 50 else f"{val:.1f} ms\n({hr:.0f}%)",
            ha="center",
            va="bottom",
            fontsize=7.3,
            fontweight="bold",
            color=C_TEAL,
        )

    ax.annotate(
        "48 MB (27% NVMe): 64.5× faster!\n100% NVMe hit, 0 S3 GETs ($0.00)\nvs Naive LRU 0% hit (322 evictions)",
        xy=(2 + w / 2 + 0.05, 42),
        xytext=(3.0, 310),
        ha="center",
        va="center",
        fontsize=7.8,
        fontweight="bold",
        color=C_TEAL,
        arrowprops=dict(arrowstyle="->", color=C_TEAL, lw=1.6, connectionstyle="arc3,rad=-0.16"),
        bbox=dict(boxstyle="round,pad=0.25", facecolor="#F0FDFA", edgecolor=C_TEAL, lw=0.9),
        parse_math=False,
        zorder=6,
    )

    ax.set_yscale("log")
    ax.grid(True, axis="y", which="major", color=C_GRID, linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)
    ax.set_ylim(8, 3600)
    ax.set_xticks(x)
    ax.set_xticklabels(b_labels, fontsize=8.3)
    ax.set_ylabel("Post-Storm 4-Query DataFusion SQL Latency (ms, log)")
    ax.set_title("(a) Tier-2 NVMe Cache Survival After Adversarial SELECT * Storm")
    ax.legend(loc="upper right", frameon=True, facecolor="white", edgecolor=C_GRID, fontsize=8.2)

    # --- Panel (b): Disaggregated 1 / 2 / 4 Stateless DataFusion Reader Nodes ---
    ax = axes[1]
    nodes = [1, 2, 4]
    xn = np.arange(len(nodes))
    phases = [
        ("Warm", "Warm NVMe (0 S3 GETs, 100% NVMe hit)", C_TEAL, "o", "-"),
        ("LiveCommits", "Live MOW Commits (S3 manifest refresh, 86% NVMe hit)", C_BLUE, "s", "--"),
        ("ColdStart", "Ephemeral ColdStart (empty RAM + empty NVMe)", C_AMBER, "^", ":"),
    ]
    for phase, label, col, marker, ls in phases:
        qps = [float(node_map[(n, phase)]["aggregate_qps"]) for n in nodes]
        ax.plot(xn, qps, color=col, marker=marker, markersize=8, linewidth=2.3, linestyle=ls, label=label, zorder=4)
        for xi, q, n in zip(xn, qps, nodes):
            scale = q / qps[0]
            txt = f"{q:.0f} QPS" if q >= 100 else f"{q:.1f} QPS"
            if n > 1:
                txt += f" ({scale:.2f}×)"
            dy = 10 if phase != "ColdStart" else -14
            va = "bottom" if dy > 0 else "top"
            ax.annotate(
                txt,
                xy=(xi, q),
                xytext=(0, dy),
                textcoords="offset points",
                ha="center",
                va=va,
                fontsize=7.6,
                fontweight="bold",
                color=col,
                bbox=dict(boxstyle="round,pad=0.14", facecolor="white", edgecolor="none", alpha=0.85),
                zorder=6,
            )

    ax.set_yscale("log")
    ax.grid(True, which="major", color=C_GRID, linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)
    ax.set_ylim(2.2, 1600)
    ax.set_xticks(xn)
    ax.set_xticklabels(["1 Reader Node\n(48 MB NVMe)", "2 Reader Nodes\n(2×48 MB NVMe)", "4 Reader Nodes\n(4×48 MB NVMe)"], fontsize=8.3)
    ax.set_ylabel("Aggregate DataFusion 56.0 SQL QPS (log)")
    ax.set_title("(b) Disaggregated Multi-Node Compute Scaling (1 Shared S3 Bucket)")
    ax.text(
        0.03,
        0.96,
        "1 Writer + 1/2/4 Stateless Reader Nodes (100% exact_parity=true):\n"
        "• Warm: 395 -> 599 QPS (0 S3 GETs!)  • Live MOW: 3.97× scaling  • Cold: 4.23× scaling",
        transform=ax.transAxes,
        fontsize=7.5,
        fontweight="bold",
        color=C_DARK,
        va="top",
        ha="left",
        bbox=dict(boxstyle="round,pad=0.25", facecolor="#F8FAFC", edgecolor="#CBD5E1", lw=0.8),
        zorder=6,
    )
    ax.legend(loc="lower right", frameon=True, facecolor="white", edgecolor=C_GRID, fontsize=7.6)

    for a in axes:
        a.spines["top"].set_visible(False)
        a.spines["right"].set_visible(False)

    plt.tight_layout(rect=[0.0, 0.0, 1.0, 0.945])
    out = FIGURES / "fig53_stage7_nvme_selective_and_disaggregated_nodes.png"
    fig.savefig(out, dpi=300)
    plt.close(fig)
    print(f"Wrote {out}")


if __name__ == "__main__":
    plot_fig52()
    plot_fig53()
