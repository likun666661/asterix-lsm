#!/usr/bin/env python3
"""Generate publication-grade 300 DPI figures for Stage 6.13 (7.46M Multi-Corpus E2E Showdown).

Usage:
    uv run --with matplotlib --with numpy scripts/plot_stage6_13_multicorpus_figures.py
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

# Consistent colorblind-friendly academic palette matching Stages 1-6.12
C_AMAX = "#1f5a8c"      # Deep steel blue (ASTRSC05-15K)
C_TMULTI = "#d97706"    # Warm amber (Tantivy-JSON-MultiSeg)
C_T1SEG = "#b45309"     # Dark ochre (Tantivy-JSON-1Seg)
C_DSTRUCT = "#2a7b5f"   # Deep teal-green (DuckDB-2.0.1-Struct)
C_DJSON = "#c0392b"     # Brick red (DuckDB-2.0.1-JSON)

ENGINES = [
    ("ASTRSC05-15K", "ASTRSC05-15K (Schemaless)", C_AMAX),
    ("Tantivy-0.27.0-JSON-MultiSeg", "Tantivy MultiSeg", C_TMULTI),
    ("Tantivy-0.27.0-JSON-1Seg", "Tantivy 1Seg", C_T1SEG),
    ("DuckDB-2.0.1-Struct", "DuckDB Struct*", C_DSTRUCT),
    ("DuckDB-2.0.1-JSON", "DuckDB JSON", C_DJSON),
]


def configure_style() -> None:
    mpl.rcParams.update(
        {
            "font.family": "sans-serif",
            "font.sans-serif": ["Helvetica Neue", "Arial", "DejaVu Sans"],
            "font.size": 9.4,
            "axes.titlesize": 10.2,
            "axes.titleweight": "bold",
            "axes.labelsize": 9.1,
            "axes.edgecolor": "#374151",
            "axes.linewidth": 0.9,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.grid": True,
            "grid.color": "#d1d5db",
            "grid.linestyle": "--",
            "grid.linewidth": 0.6,
            "grid.alpha": 0.75,
            "xtick.labelsize": 8.1,
            "ytick.labelsize": 8.1,
            "legend.fontsize": 7.0,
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


def fig44_footprint_and_intra() -> None:
    foot_rows = load_rows("stage6.13-multicorpus-footprint.csv")
    intra_rows = load_rows("stage6.13-multicorpus-intra.csv")

    f_map: dict[tuple[str, str], tuple[float, float]] = {}
    for r in foot_rows:
        f_map[(r["corpus"], r["engine"])] = (float(r["mb"]), float(r["docs_per_s"]) / 1e6)

    ib: dict[tuple[str, str], list[float]] = {}
    for r in intra_rows:
        if int(r["threads"]) == 8 and r["cache"] == "warm":
            ib.setdefault((r["engine"], r["query"]), []).append(float(r["elapsed_ms"]))
    im = {k: float(np.median(v)) for k, v in ib.items()}

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(16.5, 5.4), gridspec_kw={"width_ratios": [0.96, 1.38]}
    )

    # ---------------- Panel (a): Footprint + 8T Ingest Rate ----------------
    corpora = ["http_logs", "bgl"]
    c_lbls = ["Elastic Rally http_logs\n(2,708,746 NDJSON Docs)", "LogHub BGL Supercomputer\n(4,747,963 JSON Docs)"]
    x1 = np.arange(len(corpora))
    w1 = 0.158

    for idx, (eng, lbl, col) in enumerate(ENGINES):
        mbs = [f_map[(c, eng)][0] for c in corpora]
        mps = [f_map[(c, eng)][1] for c in corpora]
        offset = (idx - 2) * w1
        bars = ax1.bar(x1 + offset, mbs, width=w1, color=col, edgecolor="white", linewidth=0.5, label=lbl, zorder=3)
        for b, mb, mp in zip(bars, mbs, mps):
            ax1.text(
                b.get_x() + b.get_width() / 2,
                mb + 10,
                f"{mb:.0f}M\n({mp:.1f}M/s)" if mp >= 1.0 else f"{mb:.0f}M\n({mp:.2f}M/s)",
                ha="center",
                va="bottom",
                fontsize=6.2,
                fontweight="bold" if eng == "ASTRSC05-15K" else "normal",
                color=col,
            )

    ax1.annotate(
        "Smallest by 3.9x-11.0x!\nhttp: 46.7 MB (2.38M docs/s)\nbgl: 49.6 MB (2.00M docs/s, 10.5 B/doc!)",
        xy=(0 - 2 * w1, 96),
        xytext=(-0.38, 420),
        fontsize=6.9,
        fontweight="bold",
        color="#1e3a5f",
        ha="left",
        bbox=dict(boxstyle="round,pad=0.28", fc="#eff6ff", ec=C_AMAX, lw=0.88),
        arrowprops=dict(arrowstyle="->", color=C_AMAX, lw=0.95, connectionstyle="arc3,rad=0.14"),
        zorder=6,
    )

    ax1.set_ylim(0, 680)
    ax1.set_xticks(x1)
    ax1.set_xticklabels(c_lbls)
    ax1.set_ylabel("Settled On-Disk Footprint (MB, lower better; 8T M docs/s above)")
    ax1.set_title("(a) Suite 0: 7.46M-Doc Footprint & 8T Ingest Throughput")
    ax1.legend(loc="upper left", ncol=2, frameon=True, fontsize=6.7)

    # ---------------- Panel (b): Suite A 8T Warm Intra-Query (HQ1-HQ4 + BQ1-BQ4) ----------------
    qs = ["HQ1", "HQ2", "HQ3", "HQ4", "BQ1", "BQ2", "BQ3", "BQ4"]
    q_lbls = [
        "HQ1\nstatus+sum",
        "HQ2\ndist. ip",
        "HQ3\nlast-1h",
        "HQ4\n404 sum",
        "BQ1\nGROUP lvl",
        "BQ2\ndist. node",
        "BQ3\nlast-7d",
        "BQ4\nFATAL grp",
    ]
    x2 = np.arange(len(qs))
    w2 = 0.158

    ax2.axvline(3.5, color="#9ca3af", linestyle=":", lw=1.2, zorder=2)

    for idx, (eng, lbl, col) in enumerate(ENGINES):
        vals = [im[(eng, q)] for q in qs]
        offset = (idx - 2) * w2
        bars = ax2.bar(x2 + offset, vals, width=w2, color=col, edgecolor="white", linewidth=0.5, label=lbl, zorder=3)
        if eng == "ASTRSC05-15K":
            for b, v in zip(bars, vals):
                txt = f"{v:.2f}" if v < 1.0 else (f"{v:.1f}" if v < 20 else f"{v:.0f}")
                ax2.text(
                    b.get_x() + b.get_width() / 2,
                    v * 1.18,
                    txt,
                    ha="center",
                    va="bottom",
                    fontsize=6.4,
                    fontweight="bold",
                    color=C_AMAX,
                    rotation=90,
                )

    ax2.text(
        7.45,
        290,
        "ASTRSC05-15K #1 of ALL 5 on HQ3 (0.058 ms 2T), HQ4 (0.34 ms 8T), BQ3 (0.026 ms 1T)!\n"
        "Beats DuckDB-Struct on 5/8 warm 8T queries & crushes DuckDB-JSON on 8/8 (up to 3,712x)!",
        fontsize=6.6,
        fontweight="bold",
        color="#1e3a5f",
        ha="right",
        va="bottom",
        bbox=dict(boxstyle="round,pad=0.26", fc="#eff6ff", ec=C_AMAX, lw=0.85),
        zorder=6,
    )

    ax2.set_yscale("log")
    ax2.set_ylim(0.0005, 2200)
    ax2.set_xticks(x2)
    ax2.set_xticklabels(q_lbls)
    ax2.set_ylabel("8-Thread Warm Median Latency (ms, log scale, lower better)")
    ax2.set_title("(b) Suite A: 8T Warm Intra-Query Showdown (960/960 Exact Parity)")
    ax2.legend(loc="upper left", ncol=3, frameon=True, fontsize=6.6)

    fig.suptitle(
        "Stage 6.13 (Part 1): 7.46M-Doc Multi-Corpus Footprint, 8T Ingest & 8T Intra-Query Showdown (http_logs 2.71M + BGL 4.75M)",
        fontsize=10.8,
        fontweight="bold",
        y=1.01,
    )
    plt.tight_layout()
    out = FIG_DIR / "fig44_stage6_13_multicorpus_footprint_and_intra.png"
    fig.savefig(out)
    plt.close(fig)
    print(f"Wrote {out}")


def fig45_concurrent_qps() -> None:
    qps_rows = load_rows("stage6.13-multicorpus-qps.csv")

    q8: dict[tuple[str, str], float] = {}
    for r in qps_rows:
        if int(r["readers"]) == 8:
            q8[(r["engine"], r["query"])] = float(r["qps"])

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(16.5, 5.35))

    def plot_corpus(ax: plt.Axes, queries: list[str], labels: list[str], title: str, callout: str) -> None:
        x = np.arange(len(queries))
        w = 0.158
        for idx, (eng, lbl, col) in enumerate(ENGINES):
            vals = [q8[(eng, q)] for q in queries]
            offset = (idx - 2) * w
            bars = ax.bar(x + offset, vals, width=w, color=col, edgecolor="white", linewidth=0.5, label=lbl, zorder=3)
            if eng == "ASTRSC05-15K":
                for b, v in zip(bars, vals):
                    txt = f"{v/1000:.1f}k" if v >= 1000 else f"{v:.0f}"
                    ax.text(
                        b.get_x() + b.get_width() / 2,
                        v * 1.18,
                        txt,
                        ha="center",
                        va="bottom",
                        fontsize=6.8,
                        fontweight="bold",
                        color=C_AMAX,
                    )

        ax.text(
            len(queries) - 0.56,
            1_350_000,
            callout,
            fontsize=6.8,
            fontweight="bold",
            color="#1e3a5f",
            ha="right",
            va="bottom",
            bbox=dict(boxstyle="round,pad=0.28", fc="#eff6ff", ec=C_AMAX, lw=0.85),
            zorder=6,
        )
        ax.set_yscale("log")
        ax.set_ylim(4, 12_000_000)
        ax.set_xticks(x)
        ax.set_xticklabels(labels)
        ax.set_ylabel("8-Client Sustained Throughput (QPS, log scale, higher better)")
        ax.set_title(title)
        ax.legend(loc="upper left", ncol=2, frameon=True, fontsize=6.7)

    plot_corpus(
        ax1,
        ["HQ1", "HQ3", "HQ4", "HTTP-PointLookup"],
        ["HQ1\nstatus+sum", "HQ3\nlast-1h", "HQ4\n404 sum", "HTTP\nPointLookup"],
        "(a) Elastic Rally http_logs (2.71M): 8-Client Serving QPS",
        "ASTRSC05 #1 on HQ3 (65.6k QPS) & HQ4 (5.95k QPS)!\n"
        "PointLookup 183.4k QPS = 9.68x DuckDB-Struct (8C collapse)!",
    )

    plot_corpus(
        ax2,
        ["BQ1", "BQ3", "BQ4", "BGL-PointLookup"],
        ["BQ1\nGROUP lvl", "BQ3\nlast-7d", "BQ4\nFATAL grp", "BGL\nPointLookup"],
        "(b) LogHub BGL Supercomputer (4.75M): 8-Client Serving QPS",
        "ASTRSC05 #1 on BQ3 (179.6k QPS = 12.6x Tantivy-MS,\n"
        "16.5x Duck-Struct!) & PointLookup 2.09x Duck-Struct!",
    )

    fig.suptitle(
        "Stage 6.13 (Part 2): 8-Client Concurrent Serving QPS Across 7.46M Docs (26.90M Verified Requests, 4.68x-6.38x Scaling)",
        fontsize=10.8,
        fontweight="bold",
        y=1.01,
    )
    plt.tight_layout()
    out = FIG_DIR / "fig45_stage6_13_multicorpus_concurrent_qps.png"
    fig.savefig(out)
    plt.close(fig)
    print(f"Wrote {out}")


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig44_footprint_and_intra()
    fig45_concurrent_qps()


if __name__ == "__main__":
    main()
