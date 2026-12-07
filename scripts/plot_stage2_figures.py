#!/usr/bin/env python3
"""Generate publication-grade figures for the Stage 2 (Chapter 4 + DataFusion) study.

Usage:
    uv run --with matplotlib --with numpy scripts/plot_stage2_figures.py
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

# Consistent colorblind-friendly academic palette matching Stage 1
C_NAIVE = "#9ca3af"      # Cool gray
C_BATCH = "#d97706"      # Warm amber
C_STATEFUL = "#1f5a8c"   # Deep steel blue
C_FULL = "#c0392b"       # Brick red

C_EAGER = "#c0392b"      # Brick red
C_VAL = "#d97706"        # Warm amber
C_VAL_ST = "#6366f1"     # Indigo
C_VAL_MG = "#9333ea"     # Purple
C_BITMAP = "#2a7b5f"     # Deep teal-green
C_LOCK = "#c0392b"
C_SIDE = "#2a7b5f"
C_BASE = "#6b7280"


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
            "legend.fontsize": 8.4,
            "legend.frameon": True,
            "legend.facecolor": "white",
            "legend.edgecolor": "#d1d5db",
            "legend.framealpha": 0.94,
            "figure.facecolor": "white",
            "savefig.dpi": 300,
            "savefig.bbox": "tight",
            "savefig.pad_inches": 0.12,
        }
    )


def load_rows(name: str) -> list[dict[str, str]]:
    with (DOCS / name).open(newline="") as f:
        return list(csv.DictReader(f))


def fig5_navigation_selectivity() -> None:
    rows = load_rows("stage2-ch4-navigation.csv")
    by_path: dict[str, list[dict[str, str]]] = {}
    for r in rows:
        by_path.setdefault(r["path"], []).append(r)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.4, 4.4), gridspec_kw={"width_ratios": [1.22, 1.0]})

    # Panel (a): Query latency across selectivity 0.01% -> 100%
    styles = [
        ("naive-sorted", "Naive Sorted PK Lookup", C_NAIVE, "^", "--", 1.7),
        ("batched", "Batched Point Lookup", C_BATCH, "s", "-", 1.9),
        ("batched-stateful", "Batched + Stateful Cursor (Exp. Search)", C_STATEFUL, "o", "-", 2.3),
        ("full-scan", "Full Table Scan Baseline", C_FULL, "D", ":", 2.1),
    ]
    for key, label, color, marker, ls, lw in styles:
        xs = [float(r["selectivity_pct"]) for r in by_path[key]]
        ys = [float(r["ms"]) for r in by_path[key]]
        ax1.plot(xs, ys, color=color, marker=marker, ls=ls, lw=lw, ms=5.0, label=label)

    ax1.axvspan(50, 70, color="#fde68a", alpha=0.35, label="Observed Crossover (50%–70%)")
    ax1.set_xscale("log")
    ax1.set_xlabel("Query Selectivity (%, log scale)")
    ax1.set_ylabel("Median Query Latency (ms)")
    ax1.set_ylim(-2, 66)
    ax1.set_xlim(0.008, 130)
    ax1.set_title("(a) Secondary Index Navigation vs. Full Scan (100k Rows)")
    ax1.annotate(
        "At 50%: 33.4 ms\nbeats Full Scan (40.8 ms)",
        xy=(50, 33.37),
        xytext=(1.6, 51.5),
        fontsize=8.2,
        fontweight="bold",
        color=C_STATEFUL,
        bbox=dict(boxstyle="round,pad=0.22", fc="#dbeafe", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_STATEFUL, lw=1.1),
    )
    ax1.legend(loc="upper left", fontsize=7.6)

    # Panel (b): Cache lookup elimination by Stateful Cursor (selectivities 5% to 100%)
    sel_targets = [5.0, 10.0, 20.0, 50.0, 70.0, 100.0]
    sel_labels = ["5%", "10%", "20%", "50%", "70%", "100%"]
    batched_hits = []
    stateful_hits = []
    for s in sel_targets:
        b_row = next(r for r in by_path["batched"] if abs(float(r["selectivity_pct"]) - s) < 1e-6)
        st_row = next(r for r in by_path["batched-stateful"] if abs(float(r["selectivity_pct"]) - s) < 1e-6)
        batched_hits.append(int(b_row["cache_hits"]) / 1000.0)
        stateful_hits.append(int(st_row["cache_hits"]) / 1000.0)

    x = np.arange(len(sel_targets))
    w = 0.36
    b1 = ax2.bar(x - w / 2, batched_hits, w, color=C_BATCH, alpha=0.9, label="Batched (LRU cache probes)")
    b2 = ax2.bar(x + w / 2, stateful_hits, w, color=C_STATEFUL, alpha=0.92, label="Batched + Stateful Cursor")

    for rect in b1:
        h = rect.get_height()
        ax2.text(rect.get_x() + rect.get_width() / 2, h + 1.5, f"{h:.1f}k", ha="center", va="bottom", fontsize=7.8, fontweight="bold", color="#92400e")
    for idx, rect in enumerate(b2):
        raw = int(round(stateful_hits[idx] * 1000))
        ax2.text(rect.get_x() + rect.get_width() / 2, rect.get_height() + 1.5, f"{raw}", ha="center", va="bottom", fontsize=7.8, fontweight="bold", color=C_STATEFUL)

    ax2.set_xticks(x)
    ax2.set_xticklabels(sel_labels)
    ax2.set_xlabel("Query Selectivity")
    ax2.set_ylabel("Block Cache Lock / Hash Hits (thousands)")
    ax2.set_ylim(0, 108)
    ax2.set_title("(b) Block Cache Lookups Eliminated by Stateful Cursor")
    ax2.legend(loc="upper left", fontsize=8.0)

    fig.suptitle("Figure 5: Index-to-Index Navigation — Batched + Stateful Cursor Extends Secondary Index Viability Past 50% (Luo Fig. 4.9)", y=1.02, fontsize=11.0, fontweight="bold")
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig5_ch4_navigation_selectivity.png")
    plt.close(fig)


def fig6_ingestion_and_repair() -> None:
    rows = load_rows("stage2-ch4-ingestion.csv")
    lookup = {(r["strategy"], int(r["updates_pct"]), r["distribution"]): r for r in rows}

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.6, 4.4), gridspec_kw={"width_ratios": [1.32, 1.0]})

    # Panel (a): Sustained ingestion throughput across workloads
    workloads = [(0, "uniform", "0% Updates\n(Append-Only)"), (50, "uniform", "50% Uniform\nUpdates"), (50, "zipf-0.99", "50% Zipf (0.99)\nUpdates")]
    strategies = [
        ("eager", "Eager (Primary Lookup)", C_EAGER),
        ("validation", "Validation (No Repair)", C_VAL),
        ("validation-standalone", "Validation + Standalone Repair", C_VAL_ST),
        ("validation-merge", "Validation + Merge Filter", C_VAL_MG),
        ("mutable-bitmap", "Mutable-Bitmap (PKI)", C_BITMAP),
    ]

    x = np.arange(len(workloads))
    w = 0.155
    offsets = np.linspace(-2 * w, 2 * w, len(strategies))

    for (strat, label, color), off in zip(strategies, offsets):
        vals = [float(lookup[(strat, u, d)]["records_per_second"]) / 1000.0 for u, d, _ in workloads]
        bars = ax1.bar(x + off, vals, w * 0.92, color=color, alpha=0.92, label=label)
        for rect in bars:
            h = rect.get_height()
            ax1.text(rect.get_x() + rect.get_width() / 2, h + 0.35, f"{h:.1f}k", ha="center", va="bottom", fontsize=7.0, fontweight="bold", rotation=90)

    ax1.set_xticks(x)
    ax1.set_xticklabels([wl[2] for wl in workloads])
    ax1.set_ylabel("Sustained Ingestion Throughput (k records/s)")
    ax1.set_ylim(0, 29.0)
    ax1.set_title("(a) Upsert Ingestion Throughput (50k Ops on 100k Base)")
    ax1.legend(loc="upper right", ncol=2, fontsize=7.4)

    # Panel (b): Block fetches under 50% Uniform Updates (log scale — Primary vs PKI vs Merge/Standalone Repair)
    cats = ["Eager\n(Primary)", "Mutable-\nBitmap\n(PKI)", "Validation\nStandalone\n(Batch PKI)", "Validation\nMerge\n(Per-Key PKI)"]
    p_blocks = [
        int(lookup[("eager", 50, "uniform")]["primary_blocks"]),
        int(lookup[("mutable-bitmap", 50, "uniform")]["pki_blocks"]),
        int(lookup[("validation-standalone", 50, "uniform")]["pki_blocks"]),
        int(lookup[("validation-merge", 50, "uniform")]["pki_blocks"]),
    ]
    colors = [C_EAGER, C_BITMAP, C_VAL_ST, C_VAL_MG]
    x2 = np.arange(len(cats))
    bars2 = ax2.bar(x2, p_blocks, 0.52, color=colors, alpha=0.9)
    ax2.set_yscale("log")
    ax2.set_ylim(100, 450000)

    for rect, val in zip(bars2, p_blocks):
        ax2.text(rect.get_x() + rect.get_width() / 2, val * 1.18, f"{val:,}", ha="center", va="bottom", fontsize=8.2, fontweight="bold")

    ax2.annotate(
        "257× fewer PKI reads\nvia sorted batch repair",
        xy=(2.0, 780),
        xytext=(1.65, 3800),
        fontsize=8.0,
        fontweight="bold",
        color="#312e81",
        bbox=dict(boxstyle="round,pad=0.22", fc="#e0e7ff", ec="#818cf8", lw=0.8),
        arrowprops=dict(arrowstyle="->", color="#4338ca", lw=1.0),
    )

    ax2.set_xticks(x2)
    ax2.set_xticklabels(cats, fontsize=8.3)
    ax2.set_ylabel("Foreground / Repair Block Reads (log scale)")
    ax2.set_title("(b) 50% Uniform Updates: Primary vs. PKI Block Reads")

    fig.suptitle("Figure 6: Upsert Ingestion & Repair I/O Cost Across Auxiliary Maintenance Strategies (Luo Fig. 4.13)", y=1.02, fontsize=11.0, fontweight="bold")
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig6_ch4_ingestion_and_repair.png")
    plt.close(fig)


def fig7_range_pruning() -> None:
    rows = load_rows("stage2-ch4-pruning.csv")
    lookup = {(r["strategy"], r["window"], int(r["days"])): r for r in rows}
    days = [1, 7, 30, 90, 180]
    x = np.arange(len(days))
    day_labels = ["1d", "7d", "30d", "90d", "180d"]

    fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(13.2, 4.3))

    strats = [
        ("eager", "Eager", C_EAGER, "s", "--"),
        ("validation", "Validation", C_VAL, "^", ":"),
        ("mutable-bitmap", "Mutable-Bitmap", C_BITMAP, "o", "-"),
    ]

    # Panel (a): Historical (Old) query latency (log scale)
    for key, label, color, marker, ls in strats:
        ys = [float(lookup[(key, "old", d)]["ms"]) for d in days]
        ax1.plot(x, ys, color=color, marker=marker, ls=ls, lw=2.2, ms=6, label=label)
    ax1.set_yscale("log")
    ax1.set_ylim(1.2, 160)
    ax1.set_xticks(x)
    ax1.set_xticklabels(day_labels)
    ax1.set_xlabel("Historical Query Window (Old + 50% Updates)")
    ax1.set_ylabel("Median Query Time (ms, log scale)")
    ax1.set_title("(a) Historical Query Latency")
    ax1.annotate(
        "2.8 ms vs 55–84 ms\n(20×–30× faster!)",
        xy=(0, 2.77),
        xytext=(0.75, 4.2),
        fontsize=8.2,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_BITMAP, lw=1.1),
    )
    ax1.legend(loc="lower right", fontsize=8.0)

    # Panel (b): Historical Component Pruning Ratio (%)
    w = 0.26
    for idx, (key, label, color, _, _) in enumerate(strats):
        pcts = [100.0 * int(lookup[(key, "old", d)]["components_pruned"]) / int(lookup[(key, "old", d)]["components_total"]) for d in days]
        bars = ax2.bar(x + (idx - 1) * w, pcts, w * 0.92, color=color, alpha=0.92, label=label)
        if key == "mutable-bitmap":
            for rect, p in zip(bars, pcts):
                ax2.text(rect.get_x() + rect.get_width() / 2, p + 1.8, f"{p:.0f}%", ha="center", va="bottom", fontsize=7.8, fontweight="bold", color="#14532d")
    ax2.set_xticks(x)
    ax2.set_xticklabels(day_labels)
    ax2.set_ylim(0, 118)
    ax2.set_xlabel("Historical Query Window (35 Total Components)")
    ax2.set_ylabel("Components Pruned (%)")
    ax2.set_title("(b) Historical Zone-Map Pruning Rate")
    ax2.text(3.25, 58, "Validation = 0%\nEager = 0%–5.7%", fontsize=7.9, color="#7f1d1d", bbox=dict(boxstyle="round,pad=0.22", fc="#fee2e2", ec="#f87171", lw=0.7))
    ax2.legend(loc="upper right", fontsize=8.0)

    # Panel (c): Recent query latency (log scale)
    for key, label, color, marker, ls in strats:
        ys = [float(lookup[(key, "recent", d)]["ms"]) for d in days]
        ax3.plot(x, ys, color=color, marker=marker, ls=ls, lw=2.2, ms=6, label=label)
    ax3.set_yscale("log")
    ax3.set_ylim(6, 85)
    ax3.set_xticks(x)
    ax3.set_xticklabels(day_labels)
    ax3.set_xlabel("Recent Query Window (Recent + 50% Updates)")
    ax3.set_ylabel("Median Query Time (ms, log scale)")
    ax3.set_title("(c) Recent Query Latency")
    ax3.annotate(
        "13.6 ms (27/35 pruned)\nvs 24.2 ms Eager / 36.0 ms Val",
        xy=(0, 13.55),
        xytext=(0.55, 8.0),
        fontsize=7.7,
        fontweight="bold",
        color="#14532d",
        arrowprops=dict(arrowstyle="->", color=C_BITMAP, lw=1.0),
    )
    ax3.legend(loc="lower right", fontsize=8.0)

    fig.suptitle("Figure 7: Range Filter (Zone Map) Pruning Under 50% Updates — Only Mutable-Bitmap Preserves Historical Pruning (Luo Fig. 4.18)", y=1.03, fontsize=11.0, fontweight="bold")
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig7_ch4_range_pruning.png")
    plt.close(fig)


def fig8_concurrency_and_datafusion() -> None:
    cc_rows = load_rows("stage2-ch4-concurrency.csv")
    cc = {(r["mode"], int(r["updates_pct"])): r for r in cc_rows}
    sql_rows = load_rows("stage2-ch4-sql.csv")

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.4, 4.4), gridspec_kw={"width_ratios": [1.05, 1.1]})

    # Panel (a): Compaction concurrency control (Baseline vs SideFile vs Lock)
    ratios = [0, 25, 50]
    x = np.arange(len(ratios))
    w = 0.25
    modes = [
        ("baseline", "Baseline (No Bitmap CC)", C_BASE),
        ("side-file", "Side-File (Lock-Free, Alg. 3)", C_SIDE),
        ("lock", "Lock (Blocking, Alg. 2)", C_LOCK),
    ]
    for idx, (m, label, color) in enumerate(modes):
        vals = [float(cc[(m, u)]["records_per_second"]) / 1000.0 for u in ratios]
        bars = ax1.bar(x + (idx - 1) * w, vals, w * 0.92, color=color, alpha=0.92, label=label)
        for rect in bars:
            h = rect.get_height()
            ax1.text(rect.get_x() + rect.get_width() / 2, h + 0.35, f"{h:.1f}k", ha="center", va="bottom", fontsize=7.6, fontweight="bold")

    ax1.annotate(
        "+35.4% vs Lock\n(0 vs 11 lock waits)",
        xy=(2.0, 11.4),
        xytext=(1.65, 15.2),
        ha="center",
        fontsize=8.0,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_SIDE, lw=1.1),
    )

    ax1.set_xticks(x)
    ax1.set_xticklabels(["0% Updates", "25% Updates", "50% Updates"])
    ax1.set_ylabel("4-Writer Concurrent Throughput (k records/s)")
    ax1.set_ylim(0, 26.8)
    ax1.set_title("(a) Mutable-Bitmap Compaction Concurrency (Luo Fig. 4.22)")
    ax1.legend(loc="upper left", ncol=1, fontsize=7.8)

    # Panel (b): DataFusion SQL End-to-End Speedup
    q_order = [
        ("user-payload", "Q1: Secondary Index\n+ Payload Agg\n(user_id BETWEEN)"),
        ("index-only", "Q2: Index-Only\nCOUNT(id)\n(0 Primary Reads)"),
        ("time-payload", "Q3: Historical Time\nZone-Map + Bitmap\n(created_ts < 7d)"),
    ]
    full_ms = []
    opt_ms = []
    speedups = []
    for q_id, _ in q_order:
        f_row = next(r for r in sql_rows if r["query"] == q_id and r["operator"] == "AsterixFullScanExec")
        o_row = next(r for r in sql_rows if r["query"] == q_id and r["operator"] != "AsterixFullScanExec")
        full_ms.append(float(f_row["ms"]))
        opt_ms.append(float(o_row["ms"]))
        speedups.append(float(o_row["speedup"]))

    y = np.arange(len(q_order))
    h_bar = 0.34
    ax2.barh(y + h_bar / 2, full_ms, h_bar, color=C_FULL, alpha=0.88, label="DataFusion Full Scan (No Pushdown)")
    ax2.barh(y - h_bar / 2, opt_ms, h_bar, color=C_STATEFUL, alpha=0.92, label="DataFusion Custom Pushdown Exec")

    for i in range(len(q_order)):
        ax2.text(full_ms[i] + 1.3, y[i] + h_bar / 2, f"{full_ms[i]:.1f} ms", va="center", ha="left", fontsize=8.0, color="#7f1d1d", fontweight="bold")
        ax2.text(
            opt_ms[i] + 1.3,
            y[i] - h_bar / 2,
            f"{opt_ms[i]:.2f} ms  ({speedups[i]:.1f}× faster)",
            va="center",
            ha="left",
            fontsize=8.2,
            color=C_STATEFUL,
            fontweight="bold",
        )

    ax2.set_yticks(y)
    ax2.set_yticklabels([q[1] for q in q_order], fontsize=8.3)
    ax2.invert_yaxis()
    ax2.set_xlim(0, 96)
    ax2.set_ylim(2.55, -0.75)
    ax2.set_xlabel("End-to-End SQL Latency incl. Planning & Collection (ms)")
    ax2.set_title("(b) Apache DataFusion SQL Predicate Pushdown")
    ax2.legend(loc="upper right", fontsize=7.8)

    fig.suptitle("Figure 8: Lock-Free Side-File Compaction & Apache DataFusion SQL End-to-End Acceleration", y=1.02, fontsize=11.0, fontweight="bold")
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig8_ch4_concurrency_and_datafusion.png")
    plt.close(fig)


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig5_navigation_selectivity()
    fig6_ingestion_and_repair()
    fig7_range_pruning()
    fig8_concurrency_and_datafusion()
    print(f"Generated 4 Stage 2 publication figures in {FIG_DIR}")


if __name__ == "__main__":
    main()
