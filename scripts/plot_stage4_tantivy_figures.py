#!/usr/bin/env python3
"""Generate publication-grade 300 DPI figures for Stage 4.5 (asterix-lsm vs. Tantivy 0.27.0).

Usage:
    uv run --with matplotlib --with numpy scripts/plot_stage4_tantivy_figures.py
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

# Consistent colorblind-friendly academic palette matching Stages 1-4
C_DIRECT = "#1f5a8c"       # Deep steel blue (asterix-lsm DirectFst)
C_BLOCK = "#2a7b5f"        # Deep teal-green (asterix-lsm BlockFst)
C_BLOCK_LIGHT = "#52b788"  # Lighter green (asterix-lsm Online Ack / SQL)
C_DIRECT_LIGHT = "#60a5fa" # Lighter steel blue (DirectFst SQL)
C_TANT_MULTI = "#d97706"   # Warm amber (Tantivy-MultiSeg)
C_TANT_1SEG = "#c0392b"    # Brick red (Tantivy-1Seg)
C_AUX = "#6b7280"          # Slate gray (Auxiliary trees / overhead)
C_META = "#9ca3af"         # Light cool gray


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
            "xtick.labelsize": 8.5,
            "ytick.labelsize": 8.5,
            "legend.fontsize": 7.6,
            "legend.frameon": True,
            "legend.facecolor": "white",
            "legend.edgecolor": "#d1d5db",
            "legend.framealpha": 0.95,
            "figure.facecolor": "white",
            "savefig.dpi": 300,
            "savefig.bbox": "tight",
            "savefig.pad_inches": 0.14,
        }
    )


def load_rows(name: str) -> list[dict[str, str]]:
    with (DOCS / name).open(newline="") as f:
        return list(csv.DictReader(f))


def load_query_medians(filename: str = "stage4-tantivy-queries.csv") -> dict[tuple[str, str, str, str, str], float]:
    rows = load_rows(filename)
    buckets: dict[tuple[str, str, str, str, str], list[float]] = {}
    for r in rows:
        key = (r["engine"], r["api"], r["query"], r["mode"], r["temperature"])
        buckets.setdefault(key, []).append(float(r["elapsed_ms"]))
    return {k: float(np.median(v)) for k, v in buckets.items()}


def fmt_latency_ms(v: float) -> str:
    if v < 0.001:
        return f"{v * 1000:.2f}us"
    if v < 0.01:
        return f"{v * 1000:.1f}us"
    if v < 0.1:
        return f"{v:.3f}"
    if v < 1.0:
        return f"{v:.2f}"
    if v < 10.0:
        return f"{v:.1f}"
    return f"{v:.1f}"


def fig22_ingest_and_mutations() -> None:
    rows = load_rows("stage4-tantivy-ingest.csv")
    by_ep = {(r["engine"], r["phase"]): r for r in rows}

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(13.6, 4.9), gridspec_kw={"width_ratios": [1.22, 1.0]}
    )

    # Panel (a): Throughput inversion across 3 write regimes (ops/s, log scale)
    phases = [
        ("native", "1M Native Replay\n(1 Final Commit)"),
        ("microbatch", "50k Historical Churn\n(1,000 ops/commit)"),
        ("single-op", "250 Durable Ops\n(1 op/commit)"),
    ]
    x = np.arange(len(phases))
    w = 0.25

    lsm_settled = [float(by_ep[("asterix-lsm-BlockFst", p)]["events_per_sec"]) for p, _ in phases]
    lsm_online = [
        np.nan
        if not by_ep[("asterix-lsm-BlockFst", p)]["online_ops_per_sec"]
        else float(by_ep[("asterix-lsm-BlockFst", p)]["online_ops_per_sec"])
        for p, _ in phases
    ]
    tant_settled = [float(by_ep[("Tantivy-MultiSeg", p)]["events_per_sec"]) for p, _ in phases]

    # Plot native with 2 centered bars, microbatch and single-op with 3 bars
    # Keep consistent bar positions using 3 slots so labels align cleanly
    b_lsm_on = ax1.bar(
        x[1:] - w,
        lsm_online[1:],
        w * 0.92,
        color=C_BLOCK_LIGHT,
        alpha=0.95,
        hatch="//",
        edgecolor="#14532d",
        linewidth=0.6,
        label="asterix-lsm BlockFst (Online WAL Ack)",
    )
    b_lsm_set = ax1.bar(
        [x[0] - w * 0.55, x[1], x[2]],
        lsm_settled,
        w * 0.92,
        color=C_BLOCK,
        alpha=0.95,
        label="asterix-lsm BlockFst (Settled incl. Drain)",
    )
    b_tant = ax1.bar(
        [x[0] + w * 0.55, x[1] + w, x[2] + w],
        tant_settled,
        w * 0.92,
        color=C_TANT_MULTI,
        alpha=0.93,
        label="Tantivy 0.27.0 (Online == Settled)",
    )

    def fmt_rate(v: float) -> str:
        if v >= 10000:
            return f"{v / 1000:.1f}k"
        if v >= 1000:
            return f"{v / 1000:.2f}k"
        return f"{v:.1f}"

    for rect, v in zip(b_lsm_on, lsm_online[1:]):
        ax1.text(
            rect.get_x() + rect.get_width() / 2,
            v * 1.15,
            fmt_rate(v),
            ha="center",
            va="bottom",
            fontsize=7.3,
            fontweight="bold",
            color="#14532d",
        )
    for rect, v in zip(b_lsm_set, lsm_settled):
        ax1.text(
            rect.get_x() + rect.get_width() / 2,
            v * 1.15,
            fmt_rate(v),
            ha="center",
            va="bottom",
            fontsize=7.3,
            fontweight="bold",
            color="#14532d",
        )
    for rect, v in zip(b_tant, tant_settled):
        ax1.text(
            rect.get_x() + rect.get_width() / 2,
            v * 1.15,
            fmt_rate(v),
            ha="center",
            va="bottom",
            fontsize=7.3,
            fontweight="bold",
            color="#92400e",
        )

    ax1.annotate(
        "Tantivy 10.7x faster\n(64 MiB RAM batch, no WAL)",
        xy=(x[0] + w * 0.55, tant_settled[0] * 1.6),
        xytext=(0.45, 1.35e6),
        ha="center",
        fontsize=7.4,
        fontweight="bold",
        color="#92400e",
        bbox=dict(boxstyle="round,pad=0.22", fc="#fffbeb", ec="#f59e0b", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_TANT_MULTI, lw=1.0),
    )
    ax1.annotate(
        "asterix-lsm 4.95x online\n(2.09x settled)",
        xy=(x[1] - w, lsm_online[1] * 1.7),
        xytext=(1.15, 2.3e5),
        ha="center",
        fontsize=7.4,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_BLOCK, lw=1.0),
    )
    ax1.annotate(
        "asterix-lsm 18.7x online\n(13.1x settled!)",
        xy=(x[2] - w, lsm_online[2] * 1.7),
        xytext=(2.0, 2.2e3),
        ha="center",
        fontsize=7.5,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_BLOCK, lw=1.0),
    )

    ax1.set_yscale("log")
    ax1.set_ylim(5, 4.2e6)
    ax1.set_xticks(x)
    ax1.set_xticklabels([p[1] for p in phases], fontsize=8.0)
    ax1.set_ylabel("Throughput (events or ops / sec, log scale)")
    ax1.set_title("(a) Exact Architectural Inversion: Bulk Replay vs. Durable Online Mutations")
    ax1.legend(loc="lower left", fontsize=7.2)

    # Panel (b): Per-commit durable latency P50 & P99 (ms, log scale)
    metrics = [
        ("microbatch", "p50_ms", "Microbatch (1k)\nP50"),
        ("microbatch", "p99_ms", "Microbatch (1k)\nP99"),
        ("single-op", "p50_ms", "Single-Op (1)\nP50"),
        ("single-op", "p99_ms", "Single-Op (1)\nP99"),
    ]
    x2 = np.arange(len(metrics))
    w2 = 0.34
    lsm_lat = [float(by_ep[("asterix-lsm-BlockFst", ph)][col]) for ph, col, _ in metrics]
    tant_lat = [float(by_ep[("Tantivy-MultiSeg", ph)][col]) for ph, col, _ in metrics]

    b1 = ax2.bar(x2 - w2 / 2, lsm_lat, w2 * 0.92, color=C_BLOCK, alpha=0.95, label="asterix-lsm (WAL sync_data + MutableBitmap)")
    b2 = ax2.bar(x2 + w2 / 2, tant_lat, w2 * 0.92, color=C_TANT_MULTI, alpha=0.93, label="Tantivy 0.27.0 (Segment Flush + meta.json)")

    for rect, v in zip(b1, lsm_lat):
        ax2.text(
            rect.get_x() + rect.get_width() / 2,
            v * 1.13,
            f"{v:.1f} ms",
            ha="center",
            va="bottom",
            fontsize=7.4,
            fontweight="bold",
            color="#14532d",
        )
    for rect, v in zip(b2, tant_lat):
        ax2.text(
            rect.get_x() + rect.get_width() / 2,
            v * 1.13,
            f"{v:.1f} ms",
            ha="center",
            va="bottom",
            fontsize=7.4,
            fontweight="bold",
            color="#92400e",
        )

    ax2.annotate(
        "5.6x lower P50\n(24.1 vs 136.0 ms)",
        xy=(0 - w2 / 2, lsm_lat[0] * 1.55),
        xytext=(0.05, 430),
        ha="center",
        fontsize=7.4,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_BLOCK, lw=1.0, connectionstyle="arc3,rad=0.14"),
    )
    ax2.annotate(
        "20.9x lower P50!\n(4.0 vs 84.1 ms)\nNo WAL in Tantivy",
        xy=(2 - w2 / 2, lsm_lat[2] * 1.65),
        xytext=(1.88, 420),
        ha="center",
        fontsize=7.5,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_BLOCK, lw=1.0, connectionstyle="arc3,rad=0.10"),
    )

    ax2.set_yscale("log")
    ax2.set_ylim(2.0, 1050)
    ax2.set_xticks(x2)
    ax2.set_xticklabels([m[2] for m in metrics], fontsize=8.0)
    ax2.set_ylabel("Per-Commit Wall Latency (ms, log scale, Lower is Better)")
    ax2.set_title("(b) Durable Commit Latency: WAL vs. Segment Flush")
    ax2.legend(loc="lower left", fontsize=7.2)

    fig.suptitle(
        "Figure 22: Bluesky 1M Ingestion & Durable Online Mutation Showdown — asterix-lsm vs. Tantivy 0.27.0",
        y=1.02,
        fontsize=10.8,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig22_tantivy_ingest_and_mutations.png")
    plt.close(fig)


def fig23_count_and_payload_queries() -> None:
    med = load_query_medians()

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(14.0, 5.1), gridspec_kw={"width_ratios": [1.14, 1.0]}
    )

    engines = [
        ("asterix-lsm-DirectFst", "direct", "asterix-lsm (DirectFst Rust)", C_DIRECT, "#123a5c"),
        ("asterix-lsm-BlockFst", "direct", "asterix-lsm (BlockFst Rust)", C_BLOCK, "#14532d"),
        ("Tantivy-MultiSeg", "searcher", "Tantivy-MultiSeg (13 seg)", C_TANT_MULTI, "#92400e"),
        ("Tantivy-1Seg", "searcher", "Tantivy-1Seg (Force-Merged)", C_TANT_1SEG, "#7f1d1d"),
    ]

    # Panel (a): Count-only warm median latency across FTQ0-FTQ5
    q_count = ["FTQ0", "FTQ1", "FTQ2", "FTQ3", "FTQ4", "FTQ5"]
    q_count_lbl = [
        "FTQ0\nMiss\n(0 rows)",
        "FTQ1\n00056\n(2 rows)",
        "FTQ2\n000\n(164 rows)",
        "FTQ3\nedit\n(35.2k rows)",
        "FTQ4\nedit & 100\n(134 rows)",
        "FTQ5\nOR + 30s\n(209 rows)",
    ]
    x1 = np.arange(len(q_count))
    w1 = 0.20
    offsets = [-1.5 * w1, -0.5 * w1, 0.5 * w1, 1.5 * w1]

    for (eng, api, label, col, txt_col), off in zip(engines, offsets):
        vals = [med[(eng, api, q, "count-only", "warm")] for q in q_count]
        bars = ax1.bar(x1 + off, vals, w1 * 0.92, color=col, alpha=0.94, label=label)
        for rect, v in zip(bars, vals):
            ax1.text(
                rect.get_x() + rect.get_width() / 2,
                v * 1.16,
                fmt_latency_ms(v),
                ha="center",
                va="bottom",
                fontsize=6.3,
                fontweight="bold",
                color=txt_col,
                rotation=90,
            )

    ax1.annotate(
        "Tantivy-1Seg: ~0.3 us!\nO(1) FST doc_freq shortcut\n(1 seg, 0 deletes)",
        xy=(3 + offsets[3], 0.0009),
        xytext=(4.32, 0.00055),
        ha="center",
        va="center",
        fontsize=7.1,
        fontweight="bold",
        color="#7f1d1d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#fef2f2", ec="#f87171", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_TANT_1SEG, lw=1.0, connectionstyle="arc3,rad=0.10"),
    )
    ax1.annotate(
        "FTQ5 Reversal!\nDirectFst (64 us) beats\nMultiSeg 4.5x & 1Seg 13.0x\n(47/84 SSTs Zone-Map pruned!)",
        xy=(5 + offsets[0], 0.16),
        xytext=(3.78, 3.1),
        ha="center",
        fontsize=7.2,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.22", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DIRECT, lw=1.0, connectionstyle="arc3,rad=-0.12"),
    )

    ax1.set_yscale("log")
    ax1.set_ylim(0.00014, 18.0)
    ax1.set_xticks(x1)
    ax1.set_xticklabels(q_count_lbl, fontsize=7.6)
    ax1.set_ylabel("Warm Median Latency (ms, log scale, Lower is Better)")
    ax1.set_title("(a) Count-Only Queries (FTQ0-FTQ5, Zero Payload Read)")
    ax1.legend(loc="upper left", fontsize=7.0, ncol=2)

    # Panel (b): Payload aggregation warm median latency across FTQ1-FTQ5
    q_pay = ["FTQ1", "FTQ2", "FTQ3", "FTQ4", "FTQ5"]
    q_pay_lbl = [
        "FTQ1\n2 rows\n(1.9 KB)",
        "FTQ2\n164 rows\n(147 KB)",
        "FTQ3\n35,195 rows\n(28.5 MB!)",
        "FTQ4\n134 rows\n(116 KB)",
        "FTQ5\n209 rows\n(181 KB)",
    ]
    x2 = np.arange(len(q_pay))
    w2 = 0.20

    for (eng, api, label, col, txt_col), off in zip(engines, offsets):
        vals = [med[(eng, api, q, "payload-agg", "warm")] for q in q_pay]
        bars = ax2.bar(x2 + off, vals, w2 * 0.92, color=col, alpha=0.94, label=label)
        for rect, v in zip(bars, vals):
            ax2.text(
                rect.get_x() + rect.get_width() / 2,
                v * 1.16,
                fmt_latency_ms(v),
                ha="center",
                va="bottom",
                fontsize=6.5,
                fontweight="bold",
                color=txt_col,
                rotation=90,
            )

    ax2.annotate(
        "Low fanout: Tantivy wins 10x-38x\n(16 KiB LZ4 DocStore; MultiSeg's\n13x100 cache beats 1Seg's 1x100!)",
        xy=(0 + offsets[2], 0.012),
        xytext=(0.56, 48.0),
        ha="center",
        fontsize=7.0,
        fontweight="bold",
        color="#92400e",
        bbox=dict(boxstyle="round,pad=0.22", fc="#fffbeb", ec="#f59e0b", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_TANT_MULTI, lw=1.0, connectionstyle="arc3,rad=0.14"),
    )
    ax2.annotate(
        "35k-Row High-Fanout Flip!\nBlockFst (17.4 ms) beats\nMultiSeg (20.1) & 1Seg (24.3 ms)\n(Zero-decompression PAX!)",
        xy=(2 + offsets[1], 44.0),
        xytext=(3.48, 175.0),
        ha="center",
        fontsize=7.1,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_BLOCK, lw=1.0, connectionstyle="arc3,rad=0.10"),
    )

    ax2.set_yscale("log")
    ax2.set_ylim(0.001, 2200.0)
    ax2.set_xticks(x2)
    ax2.set_xticklabels(q_pay_lbl, fontsize=7.6)
    ax2.set_ylabel("Warm Median Latency (ms, log scale, Lower is Better)")
    ax2.set_title("(b) Payload Aggregation: AVG(LENGTH(raw_json))")
    ax2.legend(loc="upper left", fontsize=7.0, ncol=2)

    fig.suptitle(
        "Figure 23: Bluesky 1M Query Latency Showdown — asterix-lsm vs. Tantivy 0.27.0 (943,687 Live Rows, Single-Threaded)",
        y=1.02,
        fontsize=10.8,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig23_tantivy_count_and_payload_queries.png")
    plt.close(fig)


def fig24_footprint_and_sql_overhead() -> None:
    fp_rows = load_rows("stage4-tantivy-footprint.csv")
    by_eng = {r["engine"]: r for r in fp_rows}
    med = load_query_medians()

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(13.8, 4.9), gridspec_kw={"width_ratios": [1.12, 1.08]}
    )

    # Panel (a): Settled on-disk footprint stacked breakdown (MB)
    order = [
        ("asterix-lsm-BlockFst", "asterix-lsm\nBlockFst\n(84 SSTs)"),
        ("asterix-lsm-DirectFst", "asterix-lsm\nDirectFst\n(84 SSTs)"),
        ("Tantivy-MultiSeg", "Tantivy\nMultiSeg\n(13 segs)"),
        ("Tantivy-1Seg", "Tantivy\n1Seg\n(1 seg)"),
    ]
    x1 = np.arange(len(order))
    w1 = 0.54

    payload_mb = np.array([
        (int(by_eng[e]["sst_bytes"]) + int(by_eng[e]["store_bytes"])) / 1e6 for e, _ in order
    ])
    inv_mb = np.array([
        (int(by_eng[e]["inv_file_bytes"]) + int(by_eng[e]["term_bytes"]) + int(by_eng[e]["idx_bytes"]) + int(by_eng[e]["pos_bytes"])) / 1e6
        for e, _ in order
    ])
    aux_mb = np.array([
        (int(by_eng[e]["pki_bytes"]) + int(by_eng[e]["secondary_did_bytes"])) / 1e6 for e, _ in order
    ])
    meta_mb = np.array([
        (
            int(by_eng[e]["bitmap_bytes"])
            + int(by_eng[e]["fast_bytes"])
            + int(by_eng[e]["del_bytes"])
            + int(by_eng[e]["fieldnorm_bytes"])
            + int(by_eng[e]["other_bytes"])
        ) / 1e6
        for e, _ in order
    ])
    tot_mb = np.array([int(by_eng[e]["total_bytes"]) / 1e6 for e, _ in order])

    # Split payload visually: uncompressed PAX (.sst) vs LZ4 DocStore (.store)
    pax_mb = np.array([int(by_eng[e]["sst_bytes"]) / 1e6 for e, _ in order])
    store_mb = np.array([int(by_eng[e]["store_bytes"]) / 1e6 for e, _ in order])

    ax1.bar(x1, pax_mb, w1, color=C_BLOCK, alpha=0.92, label="Uncompressed PAX .sst (asterix-lsm)")
    ax1.bar(x1, store_mb, w1, bottom=pax_mb, color=C_TANT_MULTI, alpha=0.90, label="LZ4 DocStore .store (Tantivy)")
    ax1.bar(x1, inv_mb, w1, bottom=payload_mb, color=C_DIRECT, alpha=0.94, label="Inverted Index (.inv vs .term+.idx)")
    ax1.bar(x1, aux_mb, w1, bottom=payload_mb + inv_mb, color=C_AUX, alpha=0.88, label="OLTP Aux Trees (pki + secondary_did)")
    ax1.bar(x1, meta_mb, w1, bottom=payload_mb + inv_mb + aux_mb, color=C_META, alpha=0.88, label="Fast / Norms / Bitmaps / Meta")

    for i, (tot, inv) in enumerate(zip(tot_mb, inv_mb)):
        ax1.text(
            x1[i],
            tot + 14,
            f"{tot:.1f} MB\n(inv: {inv:.1f} MB)",
            ha="center",
            va="bottom",
            fontsize=7.3,
            fontweight="bold",
            color="#111827",
        )

    ax1.annotate(
        "Tantivy-1Seg: 2.66x smaller total\n(LZ4 DocStore, no aux OLTP trees;\n2.98 s force-merge drops 60.6k dels)",
        xy=(3.08, tot_mb[3] + 75),
        xytext=(2.62, 685),
        ha="center",
        fontsize=7.0,
        fontweight="bold",
        color="#92400e",
        bbox=dict(boxstyle="round,pad=0.22", fc="#fffbeb", ec="#f59e0b", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_TANT_MULTI, lw=1.0, connectionstyle="arc3,rad=-0.28"),
    )
    ax1.annotate(
        "Note: Tantivy .term (32-41 MB)\nalso indexes 943k PKs for delete_term;\nasterix-lsm text .inv is 7.0-8.0 MB",
        xy=(2.27, payload_mb[2] + inv_mb[2] * 0.5),
        xytext=(2.15, 495),
        ha="center",
        fontsize=6.9,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.20", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DIRECT, lw=0.9, connectionstyle="arc3,rad=-0.18"),
    )

    ax1.set_xticks(x1)
    ax1.set_xticklabels([o[1] for o in order], fontsize=7.8)
    ax1.set_ylim(0, 1080)
    ax1.set_ylabel("Settled On-Disk Footprint After 50k Churn (MB)")
    ax1.set_title("(a) Settled Storage Breakdown (943,687 Live Rows)")
    ax1.legend(loc="upper right", fontsize=6.7, ncol=2)

    # Panel (b): Isolating Direct Rust API vs DataFusion SQL planning floor (count-only warm)
    queries = ["FTQ0", "FTQ1", "FTQ2", "FTQ3", "FTQ4", "FTQ5"]
    x2 = np.arange(len(queries))
    w2 = 0.20
    series = [
        ("asterix-lsm-DirectFst", "direct", "DirectFst Rust API", C_DIRECT, "#123a5c"),
        ("asterix-lsm-DirectFst", "datafusion", "DirectFst DataFusion SQL", C_DIRECT_LIGHT, "#1d4ed8"),
        ("asterix-lsm-BlockFst", "direct", "BlockFst Rust API", C_BLOCK, "#14532d"),
        ("asterix-lsm-BlockFst", "datafusion", "BlockFst DataFusion SQL", C_BLOCK_LIGHT, "#166534"),
    ]
    offs2 = [-1.5 * w2, -0.5 * w2, 0.5 * w2, 1.5 * w2]

    for (eng, api, label, col, txt_col), off in zip(series, offs2):
        vals = [med[(eng, api, q, "count-only", "warm")] for q in queries]
        bars = ax2.bar(x2 + off, vals, w2 * 0.92, color=col, alpha=0.94, label=label)
        for rect, v in zip(bars, vals):
            ax2.text(
                rect.get_x() + rect.get_width() / 2,
                v + 0.015,
                f"{v:.3f}" if v < 0.1 else f"{v:.2f}",
                ha="center",
                va="bottom",
                fontsize=6.3,
                fontweight="bold",
                color=txt_col,
                rotation=90,
            )

    ax2.axhspan(0.0, 0.105, color="#eff6ff", alpha=0.55, zorder=0)
    ax2.axhline(0.105, color="#3b82f6", ls=":", lw=1.0, zorder=1)
    ax2.annotate(
        "DataFusion SQL parse/plan floor: ~0.10-0.15 ms\n(8.5x-9.1x overhead on 13 us FTQ0/FTQ1,\nso direct Rust API is essential for fair engine parity!)",
        xy=(0.5, 0.14),
        xytext=(1.28, 0.72),
        ha="center",
        fontsize=7.1,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.22", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DIRECT, lw=1.0, connectionstyle="arc3,rad=0.14"),
    )

    ax2.set_xticks(x2)
    ax2.set_xticklabels(queries, fontsize=8.3, fontweight="bold")
    ax2.set_ylim(0, 1.08)
    ax2.set_ylabel("Warm Median Count-Only Latency (ms, linear scale)")
    ax2.set_title("(b) Isolating DataFusion SQL Overhead vs. Direct Rust API")
    ax2.legend(loc="upper left", fontsize=7.0, ncol=2)

    fig.suptitle(
        "Figure 24: Settled Disk Footprint Anatomy & SQL Execution Layer Overhead Isolation",
        y=1.02,
        fontsize=10.8,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig24_tantivy_footprint_and_architecture.png")
    plt.close(fig)


def fig25_pax_lz4_before_after() -> None:
    med_before = load_query_medians("stage4-tantivy-queries.csv")
    med_after = load_query_medians("stage4-pax-lz4-queries.csv")

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(14.0, 5.2), gridspec_kw={"width_ratios": [1.0, 1.0]}
    )

    queries = ["FTQ1", "FTQ2", "FTQ3", "FTQ4", "FTQ5"]
    q_lbl = [
        "FTQ1\n2 rows\n(1.9 KB)",
        "FTQ2\n164 rows\n(147 KB)",
        "FTQ3\n35,195 rows\n(28.5 MB!)",
        "FTQ4\n134 rows\n(116 KB)",
        "FTQ5\n209 rows\n(OR + 30s)",
    ]
    x = np.arange(len(queries))
    w = 0.20
    offsets = [-1.5 * w, -0.5 * w, 0.5 * w, 1.5 * w]

    series = [
        (med_before, "asterix-lsm-DirectFst", "direct", "PAX v1 Before (Uncomp 32K, Stripe Cache)", "#9ca3af", "#4b5563"),
        (med_after, "asterix-lsm-DirectFst", "direct", "PAX v2 After (LZ4 16K, Per-Page Cache)", C_DIRECT, "#123a5c"),
        (med_after, "Tantivy-MultiSeg", "searcher", "Tantivy-MultiSeg (13 seg, LZ4 16K)", C_TANT_MULTI, "#92400e"),
        (med_after, "Tantivy-1Seg", "searcher", "Tantivy-1Seg (Force-Merged)", C_TANT_1SEG, "#7f1d1d"),
    ]

    for ax, temp, title in [
        (ax1, "cold", "(a) Cold Payload Aggregation (Cache Cleared, Disk/OS -> LZ4 Decode)"),
        (ax2, "warm", "(b) Warm Payload Aggregation (Decoded Per-Page Cache -> 0 CRC, 0 LZ4!)"),
    ]:
        for (src, eng, api, label, col, txt_col), off in zip(series, offsets):
            vals = [src[(eng, api, q, "payload-agg", temp)] for q in queries]
            bars = ax.bar(x + off, vals, w * 0.92, color=col, alpha=0.94, label=label)
            for rect, v in zip(bars, vals):
                ax.text(
                    rect.get_x() + rect.get_width() / 2,
                    v * 1.16,
                    fmt_latency_ms(v),
                    ha="center",
                    va="bottom",
                    fontsize=6.5,
                    fontweight="bold",
                    color=txt_col,
                    rotation=90,
                )
        ax.set_yscale("log")
        ax.set_xticks(x)
        ax.set_xticklabels(q_lbl, fontsize=7.6)
        ax.set_ylabel("Median Payload Latency (ms, log scale, Lower is Better)")
        ax.set_title(title)

    # Panel (a) Cold callouts
    ax1.set_ylim(0.004, 2800.0)
    ax1.legend(loc="upper left", fontsize=6.9, ncol=1)
    ax1.annotate(
        "FTQ2 cold: 23.4x faster!\n(19.1 -> 0.82 ms)\nMatches Tantivy MultiSeg!",
        xy=(1 + offsets[1], 2.2),
        xytext=(0.24, 62.0),
        ha="center",
        fontsize=7.0,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.22", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DIRECT, lw=1.0, connectionstyle="arc3,rad=0.22"),
    )
    ax1.annotate(
        "FTQ3 cold: 2.5x faster (11.9 ms)!\nBeats Tantivy 1.8x-2.0x EVEN COLD!\n(PAX .sst -46.4%: 622 -> 333 MB)",
        xy=(2 + offsets[1], 26.0),
        xytext=(3.42, 460.0),
        ha="center",
        fontsize=7.0,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_BLOCK, lw=1.0, connectionstyle="arc3,rad=0.22"),
    )

    # Panel (b) Warm callouts
    ax2.set_ylim(0.001, 4200.0)
    ax2.legend(loc="upper left", fontsize=6.9, ncol=1)
    ax2.annotate(
        "FTQ2 warm: 49.0x faster!\n(5.27 -> 0.108 ms)\nBeats Tantivy-1Seg 4.15x!",
        xy=(1 + offsets[1], 0.30),
        xytext=(0.32, 16.0),
        ha="center",
        fontsize=7.0,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.22", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DIRECT, lw=1.0, connectionstyle="arc3,rad=0.22"),
    )
    ax2.annotate(
        "FTQ3 warm: 4.76 ms (BlockFst 4.57 ms)!\nBeats MultiSeg 4.1x & 1Seg 4.8x!\nFTQ5 warm (0.108 ms): beats BOTH\nMultiSeg 3.7x & 1Seg 12.9x!",
        xy=(2 + offsets[1], 11.5),
        xytext=(3.40, 420.0),
        ha="center",
        fontsize=7.0,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_BLOCK, lw=1.0, connectionstyle="arc3,rad=0.22"),
    )

    fig.suptitle(
        "Figure 25: Stage 4.6 PAX LZ4 + 16 KiB Per-Page Decoded Cache — Before vs. After vs. Tantivy 0.27.0 (943,687 Live Rows)",
        y=1.02,
        fontsize=10.6,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig25_pax_lz4_before_after_tantivy.png")
    plt.close(fig)


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig22_ingest_and_mutations()
    fig23_count_and_payload_queries()
    fig24_footprint_and_sql_overhead()
    fig25_pax_lz4_before_after()
    print(f"Generated 4 Stage 4.5/4.6 Tantivy & PAX LZ4 figures in {FIG_DIR}")


if __name__ == "__main__":
    main()
