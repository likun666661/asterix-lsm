#!/usr/bin/env python3
"""Generate publication-grade 300 DPI figures for Stage 4 (Hybrid FST + Inline/FOR-Delta/Roaring Inverted Index).

Usage:
    uv run --with matplotlib --with numpy scripts/plot_stage4_figures.py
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

# Consistent colorblind-friendly academic palette matching Stages 1-3
C_DIRECT = "#1f5a8c"       # Deep steel blue
C_BLOCK = "#2a7b5f"        # Deep teal-green
C_PAX = "#d97706"          # Warm amber
C_DUCK = "#c0392b"         # Brick red
C_FST = "#1f5a8c"          # FST bytes
C_DCT = "#3b82f6"          # DCT block bytes
C_PST = "#d97706"          # PST bytes
C_GRAY = "#9ca3af"         # Cool gray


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
            "xtick.labelsize": 8.6,
            "ytick.labelsize": 8.6,
            "legend.fontsize": 7.8,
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


def fig19_codec_ablation() -> None:
    rows = load_rows("stage4-inverted-ablation.csv")
    by_cfg = {(r["layout"], r["policy"]): r for r in rows}

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(13.4, 4.8), gridspec_kw={"width_ratios": [1.22, 1.0]}
    )

    # Panel (a): 6-way storage breakdown (FST + DCT + PST + overhead -> MB)
    order = [
        ("BlockFst", "PureRoaring", "BlockFst\nPureRoaring"),
        ("DirectFst", "PureRoaring", "DirectFst\nPureRoaring"),
        ("DirectFst", "InlineRoaring", "DirectFst\nInline+Roar."),
        ("BlockFst", "InlineRoaring", "BlockFst\nInline+Roar."),
        ("DirectFst", "Hybrid3Tier", "DirectFst\nHybrid 3-Tier"),
        ("BlockFst", "Hybrid3Tier", "BlockFst\nHybrid 3-Tier"),
    ]
    fst_mb = np.array([int(by_cfg[(l, p)]["fst_bytes"]) / 1e6 for l, p, _ in order])
    dct_mb = np.array([int(by_cfg[(l, p)]["dct_bytes"]) / 1e6 for l, p, _ in order])
    pst_mb = np.array([int(by_cfg[(l, p)]["pst_bytes"]) / 1e6 for l, p, _ in order])
    tot_mb = np.array([int(by_cfg[(l, p)]["total_inv_bytes"]) / 1e6 for l, p, _ in order])
    meta_mb = np.maximum(0.0, tot_mb - fst_mb - dct_mb - pst_mb)

    x = np.arange(len(order))
    w = 0.56
    ax1.bar(x, fst_mb, w, color=C_FST, alpha=0.94, label="FST (.fst resident)")
    ax1.bar(x, dct_mb, w, bottom=fst_mb, color=C_DCT, alpha=0.90, label="Prefix-Compressed DCT (.dct)")
    ax1.bar(x, pst_mb, w, bottom=fst_mb + dct_mb, color=C_PST, alpha=0.90, label="Postings (.pst: FOR / Roaring)")
    ax1.bar(x, meta_mb, w, bottom=fst_mb + dct_mb + pst_mb, color=C_GRAY, alpha=0.80, label="Headers & CRC32")

    for i, tot in enumerate(tot_mb):
        bpp = float(by_cfg[(order[i][0], order[i][1])]["bits_per_posting"])
        ax1.text(
            x[i],
            tot + 0.35,
            f"{tot:.2f} MB\n({bpp:.1f} b/p)",
            ha="center",
            va="bottom",
            fontsize=7.3,
            fontweight="bold",
            color="#111827",
        )

    ax1.annotate(
        "Inline doc_ids inflate\nDirectFst +35.9% (3.26->4.43 MB)!\nBlockFst keeps FST at 42 KB",
        xy=(2.0, 9.1),
        xytext=(2.55, 14.5),
        ha="center",
        fontsize=7.4,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.22", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DIRECT, lw=1.0, connectionstyle="arc3,rad=0.14"),
    )
    ax1.annotate(
        "2.91x smaller (-65.7%)\nthan Pure Roaring!",
        xy=(5.0, tot_mb[5] + 1.8),
        xytext=(4.6, 10.6),
        ha="center",
        fontsize=7.6,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_BLOCK, lw=1.1),
    )

    ax1.set_xticks(x)
    ax1.set_xticklabels([o[2] for o in order], fontsize=7.6)
    ax1.set_ylim(0, 20.5)
    ax1.set_ylabel("Total .inv Index Footprint Across 84 SSTables (MB)")
    ax1.set_title("(a) 6-Way Index Size Ablation (FST + DCT + PST)")
    ax1.legend(loc="upper right", fontsize=7.3)

    # Panel (b): Local SSTable tier distribution (% of terms vs % of postings)
    hyb = by_cfg[("BlockFst", "Hybrid3Tier")]
    t_counts = np.array([
        int(hyb["tag_single_terms"]),
        int(hyb["tag_pair_terms"]),
        int(hyb["tag_for_delta_terms"]),
        int(hyb["tag_roaring_terms"]),
    ], dtype=float)
    p_counts = np.array([
        int(hyb["tag_single_postings"]),
        int(hyb["tag_pair_postings"]),
        int(hyb["tag_for_delta_postings"]),
        int(hyb["tag_roaring_postings"]),
    ], dtype=float)
    t_pct = 100.0 * t_counts / t_counts.sum()
    p_pct = 100.0 * p_counts / p_counts.sum()

    tiers = [
        "0b00: Single\n(df=1)\n0 B .pst",
        "0b01: Pair\n(df=2)\n0 B .pst",
        "0b10: FOR-Delta\n(df=3..2048)\n1.99 MB",
        "0b11: Roaring\n(df>2048)\n77 KB",
    ]
    x2 = np.arange(len(tiers))
    w2 = 0.36
    b1 = ax2.bar(x2 - w2 / 2, t_pct, w2 * 0.94, color=C_DIRECT, alpha=0.92, label="% of Local SSTable Terms (436k)")
    b2 = ax2.bar(x2 + w2 / 2, p_pct, w2 * 0.94, color=C_PST, alpha=0.92, label="% of Postings (1.19M)")

    for rect, v in zip(b1, t_pct):
        lbl = f"{v:.1f}%" if v >= 0.1 else "<0.01%"
        ax2.text(rect.get_x() + rect.get_width() / 2, v + 1.4, lbl, ha="center", va="bottom", fontsize=7.5, fontweight="bold", color="#123a5c")
    for rect, v in zip(b2, p_pct):
        ax2.text(rect.get_x() + rect.get_width() / 2, v + 1.4, f"{v:.1f}%", ha="center", va="bottom", fontsize=7.5, fontweight="bold", color="#92400e")

    ax2.annotate(
        "86.2% of SSTable terms\ninlined in 62 bits\n(ZERO .pst I/O!)",
        xy=(0.15, 76.0),
        xytext=(1.22, 84.0),
        ha="center",
        fontsize=7.5,
        fontweight="bold",
        color="#14532d",
        bbox=dict(boxstyle="round,pad=0.22", fc="#dcfce7", ec="#4ade80", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_BLOCK, lw=1.0),
    )

    ax2.set_xticks(x2)
    ax2.set_xticklabels(tiers, fontsize=7.8)
    ax2.set_ylim(0, 108)
    ax2.set_ylabel("Share of Local Terms / Postings (%)")
    ax2.set_title("(b) Real Bluesky 1M Zipfian Tier Distribution")
    ax2.legend(loc="upper right", fontsize=7.4)

    fig.suptitle(
        "Figure 19: Hybrid 3-Tier Inverted Index Ablation on Real Bluesky 1M Text (141,099 Unique Terms, 1.19M Postings)",
        y=1.02,
        fontsize=10.8,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig19_inverted_codec_ablation.png")
    plt.close(fig)


def fig20_lookup_pareto() -> None:
    rows = load_rows("stage4-inverted-ablation.csv")
    by_cfg = {(r["layout"], r["policy"]): r for r in rows}

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(13.0, 4.7), gridspec_kw={"width_ratios": [1.18, 1.0]}
    )

    # Panel (a): Per-tier warm lookup latency (ns, log scale)
    tiers = ["df = 1\n(Inline)", "df = 2\n(Inline Pair)", "df = 3..2048\n(FOR-Delta)", "df > 2048\n(Roaring)"]
    cols = ["df_single_warm_ns", "df_pair_warm_ns", "df_for_delta_warm_ns", "df_roaring_warm_ns"]
    configs = [
        ("DirectFst", "Hybrid3Tier", "DirectFst + Hybrid 3-Tier", C_DIRECT),
        ("DirectFst", "PureRoaring", "DirectFst + PureRoaring", "#60a5fa"),
        ("BlockFst", "Hybrid3Tier", "BlockFst + Hybrid 3-Tier", C_BLOCK),
        ("BlockFst", "PureRoaring", "BlockFst + PureRoaring", C_GRAY),
    ]
    x = np.arange(len(tiers))
    w = 0.19
    offsets = np.linspace(-1.5 * w, 1.5 * w, len(configs))

    for (l, p, label, col), off in zip(configs, offsets):
        vals = [float(by_cfg[(l, p)][c]) for c in cols]
        bars = ax1.bar(x + off, vals, w * 0.92, color=col, alpha=0.93, label=label)
        for rect, v in zip(bars, vals):
            txt = f"{v:.0f}" if v < 1000 else f"{v/1000:.1f}k"
            ax1.text(
                rect.get_x() + rect.get_width() / 2,
                v * 1.13,
                txt,
                ha="center",
                va="bottom",
                fontsize=6.8,
                fontweight="bold",
                color="#111827",
                rotation=90,
            )

    ax1.annotate(
        "4.6x faster inline lookup\n(90 ns vs 414 ns!)",
        xy=(0 + offsets[0], 115),
        xytext=(0.75, 6200),
        ha="center",
        fontsize=7.6,
        fontweight="bold",
        color=C_DIRECT,
        bbox=dict(boxstyle="round,pad=0.20", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DIRECT, lw=1.0, connectionstyle="arc3,rad=0.14"),
    )

    ax1.set_yscale("log")
    ax1.set_ylim(45, 16000)
    ax1.set_xticks(x)
    ax1.set_xticklabels(tiers, fontsize=8.0)
    ax1.set_ylabel("Mean Repeat Term Lookup Latency (ns, log scale)")
    ax1.set_title("(a) Per-Tier Dictionary + Posting Decode Latency")
    ax1.legend(loc="lower right", fontsize=7.3)

    # Panel (b): Space vs. Latency Pareto Frontier across all 6 configs
    pts = [
        ("BlockFst", "Hybrid3Tier", "BlockFst + Hybrid\n(5.77 MB | 42 KB FST)", C_BLOCK, "o", (3.6, 650)),
        ("BlockFst", "InlineRoaring", "BlockFst + Inline\n(6.66 MB)", "#52b788", "s", (2.4, 2750)),
        ("BlockFst", "PureRoaring", "BlockFst + PureRoar.\n(16.83 MB)", C_GRAY, "^", (-2.8, 2800)),
        ("DirectFst", "Hybrid3Tier", "DirectFst + Hybrid\n(6.55 MB | 4.4 MB FST)", C_DIRECT, "D", (3.2, 165)),
        ("DirectFst", "InlineRoaring", "DirectFst + Inline\n(7.46 MB)", "#60a5fa", "P", (3.4, 62)),
        ("DirectFst", "PureRoaring", "DirectFst + PureRoar.\n(16.53 MB)", C_DUCK, "X", (-3.8, 290)),
    ]
    for l, p, lbl, col, mk, (dx, y_text) in pts:
        r = by_cfg[(l, p)]
        xv = int(r["total_inv_bytes"]) / 1e6
        yv = float(r["df_single_warm_ns"])
        ax2.scatter([xv], [yv], color=col, marker=mk, s=110, zorder=5, edgecolors="white", linewidth=1.1)
        ax2.annotate(
            lbl,
            xy=(xv, yv),
            xytext=(xv + dx, y_text),
            ha="center",
            fontsize=7.2,
            fontweight="bold",
            color="#111827",
            arrowprops=dict(arrowstyle="->", color=col, lw=0.9),
        )

    # Pareto frontier dashed line between BlockFst+Hybrid and DirectFst+Hybrid
    x_p = [int(by_cfg[("BlockFst", "Hybrid3Tier")]["total_inv_bytes"]) / 1e6,
           int(by_cfg[("DirectFst", "Hybrid3Tier")]["total_inv_bytes"]) / 1e6]
    y_p = [float(by_cfg[("BlockFst", "Hybrid3Tier")]["df_single_warm_ns"]),
           float(by_cfg[("DirectFst", "Hybrid3Tier")]["df_single_warm_ns"])]
    ax2.plot(x_p, y_p, color="#111827", ls="--", lw=1.2, alpha=0.75, label="Pareto Frontier")

    ax2.set_yscale("log")
    ax2.set_xlim(4.0, 18.8)
    ax2.set_ylim(42, 5200)
    ax2.set_xlabel("Total .inv Index Footprint (MB, Lower is Better)")
    ax2.set_ylabel("Warm df=1 Lookup Latency (ns, Lower is Better)")
    ax2.set_title("(b) Space vs. Resident FST RAM vs. Latency Pareto")
    ax2.legend(loc="lower right", fontsize=7.8)

    fig.suptitle(
        "Figure 20: Microbenchmark Lookup Latency & FST Architecture Pareto Frontier (BlockFst vs. DirectFst)",
        y=1.02,
        fontsize=10.8,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig20_inverted_lookup_pareto.png")
    plt.close(fig)


def fig21_sql_showdown() -> None:
    rows = load_rows("stage4-inverted-sql.csv")
    grouped: dict[tuple[str, str, str], list[float]] = {}
    for r in rows:
        grouped.setdefault((r["engine"], r["query"], r["phase"]), []).append(float(r["elapsed_ms"]))

    def med(engine: str, query: str, phase: str) -> float:
        return float(np.median(grouped[(engine, query, phase)]))

    queries = ["FTQ1", "FTQ2", "FTQ3", "FTQ4", "FTQ5"]
    q_labels = [
        "FTQ1\nInline df=2\n(0 B .pst)",
        "FTQ2\nFOR-Delta\n(164 rows)",
        "FTQ3\nRoaring Count\n(0 B json)",
        "FTQ4\nHybrid AND\n(Roar & FOR)",
        "FTQ5\nOR + 30s\n(47/84 pruned)",
    ]

    dir_w = [med("DirectFst-Hybrid3Tier", q, "warm") for q in queries]
    blk_w = [med("BlockFst-Hybrid3Tier", q, "warm") for q in queries]
    pax_w = [med("PAX-no-inv", q, "warm") for q in queries]
    duck_w = [med("DuckDB-2.0.1", q, "warm") for q in queries]

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(13.4, 4.9), gridspec_kw={"width_ratios": [1.32, 1.0]}
    )

    # Panel (a): Warm median SQL latency (ms, log scale)
    x = np.arange(len(queries))
    w = 0.20
    b_d = ax1.bar(x - 1.5 * w, dir_w, w * 0.94, color=C_DIRECT, alpha=0.95, label="asterix-lsm (DirectFst + Hybrid)")
    b_b = ax1.bar(x - 0.5 * w, blk_w, w * 0.94, color=C_BLOCK, alpha=0.94, label="asterix-lsm (BlockFst + Hybrid)")
    b_p = ax1.bar(x + 0.5 * w, pax_w, w * 0.94, color=C_PAX, alpha=0.90, label="asterix-lsm PAX (No .inv)")
    b_k = ax1.bar(x + 1.5 * w, duck_w, w * 0.94, color=C_DUCK, alpha=0.90, label="DuckDB 2.0.1 (Full Scan)")

    def fmt_ms(v: float) -> str:
        if v < 1.0:
            return f"{v:.2f}"
        if v < 10.0:
            return f"{v:.1f}"
        return f"{v:.0f}"

    for bars, col in [(b_d, "#123a5c"), (b_b, "#14532d"), (b_p, "#92400e"), (b_k, "#7f1d1d")]:
        for rect in bars:
            h = rect.get_height()
            ax1.text(
                rect.get_x() + rect.get_width() / 2,
                h * 1.15,
                fmt_ms(h),
                ha="center",
                va="bottom",
                fontsize=6.8,
                fontweight="bold",
                color=col,
                rotation=90,
            )

    ax1.annotate(
        "Sub-millisecond (<1 ms)\nacross ALL 5 full-text queries!",
        xy=(1.5, 0.72),
        xytext=(1.75, 16.0),
        ha="center",
        fontsize=7.8,
        fontweight="bold",
        color="#123a5c",
        bbox=dict(boxstyle="round,pad=0.22", fc="#eff6ff", ec="#60a5fa", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DIRECT, lw=1.0),
    )

    ax1.set_yscale("log")
    ax1.set_ylim(0.06, 6800)
    ax1.set_xticks(x)
    ax1.set_xticklabels(q_labels, fontsize=7.9)
    ax1.set_ylabel("Warm Median SQL Latency (ms, log scale)")
    ax1.set_title("(a) End-to-End Full-Text SQL Latency (943,687 Live Rows)")
    ax1.legend(loc="upper right", fontsize=7.3, ncol=2)

    # Panel (b): Warm Speedup of BlockFst + DirectFst over DuckDB 2.0.1 (log scale)
    sp_dir = [d / v for d, v in zip(duck_w, dir_w)]
    sp_blk = [d / v for d, v in zip(duck_w, blk_w)]
    y = np.arange(len(queries))
    h_bar = 0.35

    ax2.barh(y - h_bar / 2, sp_dir, h_bar * 0.92, color=C_DIRECT, alpha=0.94, label="DirectFst + Hybrid vs. DuckDB 2.0.1")
    ax2.barh(y + h_bar / 2, sp_blk, h_bar * 0.92, color=C_BLOCK, alpha=0.92, label="BlockFst + Hybrid vs. DuckDB 2.0.1")

    for i, (sd, sb) in enumerate(zip(sp_dir, sp_blk)):
        ax2.text(sd * 1.12, y[i] - h_bar / 2, f"{sd:,.0f}x", va="center", ha="left", fontsize=7.7, fontweight="bold", color=C_DIRECT)
        ax2.text(sb * 1.12, y[i] + h_bar / 2, f"{sb:,.0f}x", va="center", ha="left", fontsize=7.7, fontweight="bold", color="#14532d")

    ax2.set_xscale("log")
    ax2.set_xlim(10, 14000)
    ax2.set_yticks(y)
    ax2.set_yticklabels([f"{q}" for q in queries], fontsize=8.5, fontweight="bold")
    ax2.invert_yaxis()
    ax2.set_xlabel("End-to-End Speedup Over DuckDB 2.0.1 (x faster, log scale)")
    ax2.set_title("(b) Full-Text SQL Acceleration Factor (225x to 3,624x)")
    ax2.legend(loc="lower right", fontsize=7.4)

    fig.suptitle(
        "Figure 21: Bluesky 1M Full-Text SQL Showdown — Hybrid .inv + MutableBitmap vs. PAX Scan & DuckDB 2.0.1 (Single-Threaded)",
        y=1.02,
        fontsize=10.8,
        fontweight="bold",
    )
    fig.tight_layout()
    fig.savefig(FIG_DIR / "fig21_inverted_sql_showdown.png")
    plt.close(fig)


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig19_codec_ablation()
    fig20_lookup_pareto()
    fig21_sql_showdown()
    print(f"Generated 3 Stage 4 publication figures in {FIG_DIR}")


if __name__ == "__main__":
    main()
