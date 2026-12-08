#!/usr/bin/env python3
"""Generate publication-grade 300 DPI figures for Stage 6.12 (Multi-Core E2E Showdown).

Usage:
    uv run --with matplotlib --with numpy scripts/plot_stage6_12_e2e_figures.py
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

# Consistent colorblind-friendly academic palette matching Stages 1-6.11
C_AMAX15 = "#1f5a8c"    # Deep steel blue (ASTRSC05-15K)
C_AMAX4 = "#3b82f6"     # Bright blue (ASTRSC05-4K)
C_TMULTI = "#d97706"    # Warm amber (Tantivy-JSON-MultiSeg)
C_T1SEG = "#b45309"     # Dark ochre (Tantivy-JSON-1Seg)
C_DSTRUCT = "#2a7b5f"   # Deep teal-green (DuckDB-2.0.1-Struct)
C_DJSON = "#c0392b"     # Brick red (DuckDB-2.0.1-JSON)


def configure_style() -> None:
    mpl.rcParams.update(
        {
            "font.family": "sans-serif",
            "font.sans-serif": ["Helvetica Neue", "Arial", "DejaVu Sans"],
            "font.size": 9.5,
            "axes.titlesize": 10.3,
            "axes.titleweight": "bold",
            "axes.labelsize": 9.2,
            "axes.edgecolor": "#374151",
            "axes.linewidth": 0.9,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.grid": True,
            "grid.color": "#d1d5db",
            "grid.linestyle": "--",
            "grid.linewidth": 0.6,
            "grid.alpha": 0.75,
            "xtick.labelsize": 8.2,
            "ytick.labelsize": 8.2,
            "legend.fontsize": 7.2,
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


def fig42_ingest_and_intra() -> None:
    foot_rows = load_rows("stage6.12-footprint-ingest.csv")
    intra_rows = load_rows("stage6.12-intra-query.csv")

    # Suite 0 (8T settled build)
    f8: dict[str, tuple[float, float]] = {}
    for r in foot_rows:
        if int(r["threads"]) == 8:
            f8[r["engine"]] = (float(r["mb"]), float(r["docs_per_s"]) / 1000.0)

    # Suite A (8T warm median per engine & query)
    ib: dict[tuple[str, str], list[float]] = {}
    for r in intra_rows:
        if int(r["threads"]) == 8 and r["cache"] == "warm":
            ib.setdefault((r["engine"], r["query"]), []).append(float(r["elapsed_ms"]))
    im = {k: float(np.median(v)) for k, v in ib.items()}

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(16.2, 5.35), gridspec_kw={"width_ratios": [0.95, 1.35]}
    )

    # ---------------- Panel (a): Footprint vs 8T Ingest Pareto ----------------
    points = [
        ("ASTRSC05-15K", "ASTRSC05-15K\n(177 MB, 682k/s)", C_AMAX15, "o", 145, (14, 34)),
        ("ASTRSC05-4K", "ASTRSC05-4K\n(182 MB, 661k/s)", C_AMAX4, "s", 110, (14, -46)),
        ("DuckDB-2.0.1-JSON", "DuckDB JSON\n(346 MB, 404k/s)", C_DJSON, "^", 115, (14, 8)),
        ("DuckDB-2.0.1-Struct", "DuckDB Struct*\n(538 MB, 130k/s)", C_DSTRUCT, "D", 105, (-24, -8)),
        ("Tantivy-0.27.0-JSON-MultiSeg", "Tantivy MultiSeg\n(560 MB, 169k/s)", C_TMULTI, "P", 125, (-2, 58)),
        ("Tantivy-0.27.0-JSON-1Seg", "Tantivy 1Seg\n(489 MB, 51k/s)", C_T1SEG, "X", 115, (-18, 6)),
    ]

    for eng, lbl, col, mk, sz, (dx, dy) in points:
        mb, kps = f8[eng]
        ax1.scatter([mb], [kps], c=col, marker=mk, s=sz, edgecolors="white", linewidths=1.0, zorder=5)
        ha = "center" if eng == "Tantivy-0.27.0-JSON-MultiSeg" else ("right" if dx < 0 else "left")
        ax1.annotate(
            lbl,
            xy=(mb, kps),
            xytext=(mb + dx, kps + dy),
            fontsize=7.2,
            fontweight="bold" if eng.startswith("ASTRSC05") else "normal",
            color=col,
            ha=ha,
            va="center",
            arrowprops=dict(arrowstyle="-", color=col, lw=0.7, alpha=0.6) if abs(dx) > 16 or abs(dy) > 36 else None,
            zorder=6,
        )

    ax1.annotate(
        "Pareto optimal corner:\n1.95x-3.16x smaller AND\n1.69x-13.4x faster 8T ingest!",
        xy=(190, 676),
        xytext=(348, 560),
        fontsize=7.3,
        fontweight="bold",
        color="#1e3a5f",
        ha="left",
        bbox=dict(boxstyle="round,pad=0.30", fc="#eff6ff", ec=C_AMAX15, lw=0.9),
        arrowprops=dict(arrowstyle="->", color=C_AMAX15, lw=1.0, connectionstyle="arc3,rad=0.10"),
        zorder=6,
    )

    ax1.set_xlim(130, 625)
    ax1.set_ylim(0, 790)
    ax1.set_xlabel("Settled On-Disk Footprint (MB, lower is better)")
    ax1.set_ylabel("8-Thread Ingest Throughput (k docs/s, higher is better)")
    ax1.set_title("(a) Suite 0: Footprint vs 8T Ingest Pareto (943.7k Docs)")

    # ---------------- Panel (b): Suite A 8T Warm Intra-Query Showdown ----------------
    qs = ["SQ1", "SQ2", "SQ3", "SQ4", "SQ5", "SQ6", "SQ7"]
    q_lbls = ["SQ1\ncoll.", "SQ2\ndid", "SQ3\ntime+txt", "SQ4\nlangs[]", "SQ5\nembed", "SQ6\nfacets", "SQ7\nUnion"]
    engines_a = [
        ("ASTRSC05-15K", "ASTRSC05-15K (8T)", C_AMAX15),
        ("Tantivy-0.27.0-JSON-MultiSeg", "Tantivy MultiSeg (8T)", C_TMULTI),
        ("Tantivy-0.27.0-JSON-1Seg", "Tantivy 1Seg (8T)", C_T1SEG),
        ("DuckDB-2.0.1-Struct", "DuckDB Struct (8T)", C_DSTRUCT),
        ("DuckDB-2.0.1-JSON", "DuckDB JSON (8T)", C_DJSON),
    ]

    x2 = np.arange(len(qs))
    w = 0.158
    for idx, (eng, lbl, col) in enumerate(engines_a):
        vals = [im[(eng, q)] for q in qs]
        offset = (idx - 2) * w
        bars = ax2.bar(x2 + offset, vals, width=w, color=col, edgecolor="white", linewidth=0.5, label=lbl, zorder=3)
        if eng == "ASTRSC05-15K":
            for b, v in zip(bars, vals):
                txt = f"{v:.2f}" if v < 1.0 else (f"{v:.1f}" if v < 20 else f"{v:.0f}")
                ax2.text(
                    b.get_x() + b.get_width() / 2,
                    v * 1.18,
                    txt,
                    ha="center",
                    va="bottom",
                    fontsize=6.5,
                    fontweight="bold",
                    color=C_AMAX15,
                    rotation=90,
                )

    ax2.text(
        6.42,
        290,
        "SQ3 #1 of ALL 6 engines: 0.262 ms (1.78x Tantivy-MS, 7.45x Duck-Struct)\n"
        "ASTRSC05 beats DuckDB Struct on 6/7 warm 8T queries (3x-280x; SQ7 1T = 0.007 ms)!",
        fontsize=6.7,
        fontweight="bold",
        color="#1e3a5f",
        ha="right",
        va="bottom",
        bbox=dict(boxstyle="round,pad=0.28", fc="#eff6ff", ec=C_AMAX15, lw=0.85),
        zorder=6,
    )

    ax2.set_yscale("log")
    ax2.set_ylim(0.005, 1900)
    ax2.set_xticks(x2)
    ax2.set_xticklabels(q_lbls)
    ax2.set_ylabel("8-Thread Warm Median Latency (ms, log scale, lower better)")
    ax2.set_title("(b) Suite A: 8T Warm Intra-Query Showdown (1,008/1,008 Exact Parity)")
    ax2.legend(loc="upper left", ncol=3, frameon=True, fontsize=6.8)

    fig.suptitle(
        "Stage 6.12 (Part 1): Multi-Core E2E Footprint, 8T Ingest & 8T Intra-Query Showdown — ASTRSC05 vs DuckDB 2.0.1 vs Tantivy 0.27.0",
        fontsize=10.9,
        fontweight="bold",
        y=1.01,
    )
    plt.tight_layout()
    out = FIG_DIR / "fig42_stage6_12_multicore_e2e_ingest_and_intra.png"
    fig.savefig(out)
    plt.close(fig)
    print(f"Wrote {out}")


def fig43_concurrent_and_htap() -> None:
    qps_rows = load_rows("stage6.12-concurrent-qps.csv")
    htap_rows = load_rows("stage6.12-mixed-htap.csv")

    q8: dict[tuple[str, str], float] = {}
    q4: dict[tuple[str, str], float] = {}
    for r in qps_rows:
        if int(r["readers"]) == 8:
            q8[(r["engine"], r["query"])] = float(r["qps"])
        elif int(r["readers"]) == 4:
            q4[(r["engine"], r["query"])] = float(r["qps"])

    h_map = {r["engine"]: r for r in htap_rows}

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(16.2, 5.35), gridspec_kw={"width_ratios": [1.32, 0.98]}
    )

    # ---------------- Panel (a): Suite B 8-Client Concurrent Serving QPS ----------------
    queries = ["SQ1", "SQ3", "SQ6", "SQ7", "PointLookup"]
    q_lbls = ["SQ1\nGROUP BY", "SQ3\nrange+txt", "SQ6\n2D facets", "SQ7\nUnion", "PointLookup\n(full JSON)"]
    engines_b = [
        ("ASTRSC05-15K", "ASTRSC05-15K (8C)", C_AMAX15),
        ("ASTRSC05-4K", "ASTRSC05-4K (8C)", C_AMAX4),
        ("Tantivy-0.27.0-JSON-MultiSeg", "Tantivy MultiSeg (8C)", C_TMULTI),
        ("Tantivy-0.27.0-JSON-1Seg", "Tantivy 1Seg (8C)", C_T1SEG),
        ("DuckDB-2.0.1-Struct", "DuckDB Struct (8C)", C_DSTRUCT),
        ("DuckDB-2.0.1-JSON", "DuckDB JSON (8C)", C_DJSON),
    ]

    x1 = np.arange(len(queries))
    w1 = 0.132
    for idx, (eng, lbl, col) in enumerate(engines_b):
        vals = [q8[(eng, q)] for q in queries]
        offset = (idx - 2.5) * w1
        bars = ax1.bar(x1 + offset, vals, width=w1, color=col, edgecolor="white", linewidth=0.45, label=lbl, zorder=3)
        if eng == "ASTRSC05-15K":
            for q_i, (b, v) in enumerate(zip(bars, vals)):
                if q_i in (1, 3):
                    txt = f"{v/1000:.0f}k" if v >= 100000 else f"{v/1000:.1f}k"
                    ax1.text(b.get_x() + b.get_width() / 2, v * 1.18, txt, ha="center", va="bottom", fontsize=6.7, fontweight="bold", color=C_AMAX15)

    ax1.annotate(
        "#1 of ALL 6 on SQ3 (7.3k QPS, 5.42x)\n& SQ7 (810k QPS, 5.20x)!",
        xy=(3 - 2.5 * w1, 860_000),
        xytext=(1.22, 1_550_000),
        fontsize=6.9,
        fontweight="bold",
        color="#1e3a5f",
        ha="left",
        bbox=dict(boxstyle="round,pad=0.26", fc="#eff6ff", ec=C_AMAX15, lw=0.85),
        arrowprops=dict(arrowstyle="->", color=C_AMAX15, lw=0.95, connectionstyle="arc3,rad=-0.12"),
        zorder=6,
    )

    ax1.annotate(
        "DuckDB 8C PointLookup drops -50%\n(4C: 36.6k -> 8C: 18.0k QPS);\nTantivy row-store leads (377k QPS)",
        xy=(4 + 1.5 * w1, 22_000),
        xytext=(4.42, 1_450_000),
        fontsize=6.6,
        color="#374151",
        ha="right",
        bbox=dict(boxstyle="round,pad=0.24", fc="#f9fafb", ec="#9ca3af", lw=0.8),
        arrowprops=dict(arrowstyle="->", color="#6b7280", lw=0.85, connectionstyle="arc3,rad=-0.12"),
        zorder=6,
    )

    ax1.set_yscale("log")
    ax1.set_ylim(4, 12_000_000)
    ax1.set_xticks(x1)
    ax1.set_xticklabels(q_lbls)
    ax1.set_ylabel("8-Client Sustained Throughput (QPS, log scale, higher better)")
    ax1.set_title("(a) Suite B: 8-Client Concurrent Serving (29.65M Verified Requests)")
    ax1.legend(loc="upper left", ncol=2, frameon=True, fontsize=6.7)

    # ---------------- Panel (b): Suite C 10s Mixed HTAP (4 Readers + 1 Durable Writer) ----------------
    eng_c = ["ASTRSC05-4K", "ASTRSC05-15K", "Tantivy-0.27.0-JSON-MultiSeg"]
    eng_lbls = ["ASTRSC05\n4K", "ASTRSC05\n15K", "Tantivy\nMultiSeg"]
    x2 = np.arange(len(eng_c))
    w2 = 0.25

    writes_k = [float(h_map[e]["write_docs_per_s"]) / 1000.0 for e in eng_c]
    commit_p50 = [float(h_map[e]["commit_p50_ms"]) for e in eng_c]
    read_qps = [float(h_map[e]["read_qps"]) for e in eng_c]

    bw = ax2.bar(x2 - w2, writes_k, width=w2, color=C_AMAX15, edgecolor="white", label="Durable Write Rate (k docs/s)", zorder=3)
    bp = ax2.bar(x2, commit_p50, width=w2, color=C_DJSON, edgecolor="white", label="Write Commit P50 (ms, lower better)", zorder=3)
    br = ax2.bar(x2 + w2, read_qps, width=w2, color=C_DSTRUCT, edgecolor="white", label="Concurrent 4R Mixed Read QPS", zorder=3)

    for b, v in zip(bw, writes_k):
        ax2.text(b.get_x() + b.get_width() / 2, v * 1.15, f"{v:.1f}k", ha="center", va="bottom", fontsize=7.0, fontweight="bold", color=C_AMAX15)
    for b, v in zip(bp, commit_p50):
        ax2.text(b.get_x() + b.get_width() / 2, v * 1.15, f"{v:.1f}ms", ha="center", va="bottom", fontsize=6.8, fontweight="bold", color=C_DJSON)
    for b, v in zip(br, read_qps):
        ax2.text(b.get_x() + b.get_width() / 2, v * 1.15, f"{v:.0f}", ha="center", va="bottom", fontsize=7.0, fontweight="bold", color=C_DSTRUCT)

    ax2.annotate(
        "AMAX writes 16.6x faster (44.9k vs 2.7k/s)\n& 35x lower commit P50 (10.3 vs 361 ms)!\n56 flushes, 0 B cache leaked.\nHonest gap: 56 uncompacted L0 runs cut\nread QPS (36 vs 703) -> needs bg compaction!",
        xy=(1 - w2, 44.9),
        xytext=(-0.38, 1200),
        fontsize=6.8,
        fontweight="bold",
        color="#1e3a5f",
        ha="left",
        bbox=dict(boxstyle="round,pad=0.28", fc="#fffbeb", ec="#d97706", lw=0.85),
        zorder=6,
    )

    ax2.set_yscale("log")
    ax2.set_ylim(1.5, 16000)
    ax2.set_xticks(x2)
    ax2.set_xticklabels(eng_lbls)
    ax2.set_ylabel("Value (log scale; units in legend)")
    ax2.set_title("(b) Suite C: 10 s Mixed HTAP (4 Readers + 1 Durable 1k-Doc Writer)")
    ax2.legend(loc="upper right", frameon=True, fontsize=6.8)

    fig.suptitle(
        "Stage 6.12 (Part 2): 8-Client Concurrent Serving QPS & 10 s Mixed HTAP Stress — ASTRSC05 vs DuckDB 2.0.1 vs Tantivy 0.27.0",
        fontsize=10.9,
        fontweight="bold",
        y=1.01,
    )
    plt.tight_layout()
    out = FIG_DIR / "fig43_stage6_12_concurrent_serving_and_htap.png"
    fig.savefig(out)
    plt.close(fig)
    print(f"Wrote {out}")


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig42_ingest_and_intra()
    fig43_concurrent_and_htap()


if __name__ == "__main__":
    main()
