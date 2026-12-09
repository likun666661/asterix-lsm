#!/usr/bin/env python3
"""Generate Stage 6.16 publication figure (fig49, 300 DPI):
Merge-on-Write (MutableBitmap) Live HTAP Revenge & Update-Ratio Sweep.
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

C_MOR_NAT = "#94A3B8"
C_MOR_SQL = "#CBD5E1"
C_MOW_NAT = "#0F766E"
C_MOW_SQL = "#2563EB"
C_MOW_PREP = "#1D4ED8"
C_TANTIVY = "#DC2626"
C_DARK = "#1E293B"
C_MUTED = "#475569"
C_GRID = "#E2E8F0"

plt.rcParams.update(
    {
        "font.family": "DejaVu Sans",
        "font.size": 9.5,
        "axes.titlesize": 10.8,
        "axes.titleweight": "bold",
        "axes.labelsize": 9.5,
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


def plot_fig49() -> None:
    htap_rows = {row["engine"]: row for row in load_csv(DOCS / "stage6.16-mow-live-htap.csv")}
    sweep_rows = load_csv(DOCS / "stage6.16-mow-update-sweep.csv")

    fig, axes = plt.subplots(1, 3, figsize=(17.2, 5.5), gridspec_kw={"width_ratios": [1.22, 1.05, 1.13]})
    fig.suptitle(
        "Stage 6.16: Merge-on-Write (MutableBitmap) Live Schemaless HTAP Revenge (Bluesky 1M, 4 Readers + 1 Durable WAL-Fsync Writer)",
        fontsize=12.6,
        fontweight="bold",
        y=0.985,
    )

    # --- Panel (a): 10 s Live HTAP Pareto Frontier (Durable Writes vs Live Read QPS) ---
    ax = axes[0]
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.grid(True, which="major", color=C_GRID, linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)

    # Shaded Pareto dominance region over Tantivy (x > 2700, y > 703.4)
    y_lo, y_hi = 18.0, 6500.0
    ymin_frac = float(np.log(703.4 / y_lo) / np.log(y_hi / y_lo))
    ax.axvspan(2700, 125000, ymin=ymin_frac, ymax=1.0, color="#CCFBF1", alpha=0.35, zorder=0)
    ax.axvline(2700, color=C_TANTIVY, linestyle="--", linewidth=0.9, alpha=0.55, zorder=1)
    ax.axhline(703.4, color=C_TANTIVY, linestyle="--", linewidth=0.9, alpha=0.55, zorder=1)

    pts = [
        ("Tantivy-0.27\nJSON-MultiSeg\n(Historical)", 2700.0, 703.4, C_TANTIVY, "D", 95, (10, -24), "left"),
        (
            "MOR Native\n(LazyBatched)",
            float(htap_rows["ASTRSC05-15K-BgCompact-MOR"]["write_docs_per_s"]),
            float(htap_rows["ASTRSC05-15K-BgCompact-MOR"]["read_qps"]),
            C_MOR_NAT,
            "s",
            85,
            (-10, 10),
            "right",
        ),
        (
            "MOR DataFusion SQL",
            float(htap_rows["ASTRSC05-15K-BgCompact-MOR-DataFusionSQL"]["write_docs_per_s"]),
            float(htap_rows["ASTRSC05-15K-BgCompact-MOR-DataFusionSQL"]["read_qps"]),
            "#64748B",
            "^",
            85,
            (-10, -4),
            "right",
        ),
        (
            "MOW Native\n1,942 QPS | 44.7k/s",
            float(htap_rows["ASTRSC05-15K-BgCompact-MOW"]["write_docs_per_s"]),
            float(htap_rows["ASTRSC05-15K-BgCompact-MOW"]["read_qps"]),
            C_MOW_NAT,
            "*",
            240,
            (-12, 12),
            "right",
        ),
        (
            "MOW DataFusion SQL\n244.5 QPS | 43.2k/s",
            float(htap_rows["ASTRSC05-15K-BgCompact-MOW-DataFusionSQL"]["write_docs_per_s"]),
            float(htap_rows["ASTRSC05-15K-BgCompact-MOW-DataFusionSQL"]["read_qps"]),
            "#60A5FA",
            "o",
            95,
            (-14, -14),
            "right",
        ),
        (
            "MOW DF Prepared\n267.2 QPS | 46.3k/s",
            float(htap_rows["ASTRSC05-15K-BgCompact-MOW-DataFusionPrepared"]["write_docs_per_s"]),
            float(htap_rows["ASTRSC05-15K-BgCompact-MOW-DataFusionPrepared"]["read_qps"]),
            C_MOW_PREP,
            "P",
            125,
            (-12, 14),
            "right",
        ),
    ]

    for label, x, y, color, marker, size, offset, ha in pts:
        ax.scatter([x], [y], s=size, color=color, marker=marker, edgecolor="white", linewidth=1.1, zorder=5)
        ax.annotate(
            label,
            xy=(x, y),
            xytext=offset,
            textcoords="offset points",
            fontsize=8.2,
            fontweight="bold" if "MOW" in label or "Tantivy" in label else "normal",
            color=color if color != "#60A5FA" else C_MOW_SQL,
            ha=ha,
            va="center",
            bbox=dict(boxstyle="round,pad=0.22", facecolor="white", edgecolor="none", alpha=0.82),
            zorder=6,
        )

    # Arrows showing MOR -> MOW vertical leaps
    mor_n = htap_rows["ASTRSC05-15K-BgCompact-MOR"]
    mow_n = htap_rows["ASTRSC05-15K-BgCompact-MOW"]
    ax.annotate(
        "",
        xy=(float(mow_n["write_docs_per_s"]), float(mow_n["read_qps"]) * 0.82),
        xytext=(float(mor_n["write_docs_per_s"]), float(mor_n["read_qps"]) * 1.25),
        arrowprops=dict(arrowstyle="->", color=C_MOW_NAT, lw=1.8, connectionstyle="arc3,rad=0.14"),
        zorder=4,
    )
    ax.text(
        76000,
        490,
        "41.0× QPS\n(Native)",
        fontsize=8.2,
        fontweight="bold",
        color=C_MOW_NAT,
        ha="center",
        va="center",
        bbox=dict(boxstyle="round,pad=0.2", facecolor="#F0FDFA", edgecolor=C_MOW_NAT, lw=0.8),
        zorder=6,
    )

    mor_s = htap_rows["ASTRSC05-15K-BgCompact-MOR-DataFusionSQL"]
    mow_p = htap_rows["ASTRSC05-15K-BgCompact-MOW-DataFusionPrepared"]
    ax.annotate(
        "",
        xy=(float(mow_p["write_docs_per_s"]) * 0.96, float(mow_p["read_qps"]) * 0.80),
        xytext=(float(mor_s["write_docs_per_s"]) * 0.96, float(mor_s["read_qps"]) * 1.25),
        arrowprops=dict(arrowstyle="->", color=C_MOW_PREP, lw=1.5, ls="--", connectionstyle="arc3,rad=-0.12"),
        zorder=4,
    )
    ax.text(
        19500,
        92,
        "7.5× QPS\n(DF SQL)",
        fontsize=8.0,
        fontweight="bold",
        color=C_MOW_PREP,
        ha="center",
        va="center",
        bbox=dict(boxstyle="round,pad=0.2", facecolor="#EFF6FF", edgecolor=C_MOW_PREP, lw=0.8),
        zorder=6,
    )

    ax.text(
        3300,
        4600,
        "Beats Tantivy on BOTH\nReads (2.76×) & Writes (16.6×)",
        fontsize=8.0,
        fontweight="bold",
        color="#0F766E",
        ha="left",
        va="top",
        bbox=dict(boxstyle="round,pad=0.25", facecolor="#F0FDFA", edgecolor="#5EEAD4", lw=0.8),
        zorder=6,
    )

    ax.set_xlim(1800, 125000)
    ax.set_ylim(y_lo, y_hi)
    ax.set_xlabel("Durable Write Throughput (mutations/s, log)")
    ax.set_ylabel("4-Reader Live Read QPS (log)")
    ax.set_title("(a) 10 s Live HTAP Pareto Frontier (Up & Right = Better)")

    # --- Panel (b): Live Read Latency Collapse (P50 & P99 ms, Log Scale) ---
    ax = axes[1]
    order = [
        ("MOR\nNative", "ASTRSC05-15K-BgCompact-MOR", C_MOR_NAT),
        ("MOR\nDF SQL", "ASTRSC05-15K-BgCompact-MOR-DataFusionSQL", "#64748B"),
        ("MOW\nNative", "ASTRSC05-15K-BgCompact-MOW", C_MOW_NAT),
        ("MOW\nDF SQL", "ASTRSC05-15K-BgCompact-MOW-DataFusionSQL", "#60A5FA"),
        ("MOW DF\nPrepared", "ASTRSC05-15K-BgCompact-MOW-DataFusionPrepared", C_MOW_PREP),
    ]
    x = np.arange(len(order))
    width = 0.36
    p50 = [float(htap_rows[k]["read_p50_ms"]) for _, k, _ in order]
    p99 = [float(htap_rows[k]["read_p99_ms"]) for _, k, _ in order]
    colors = [c for _, _, c in order]

    bars1 = ax.bar(x - width / 2, p50, width, color=colors, edgecolor="white", linewidth=0.8, label="Read P50", zorder=3)
    bars2 = ax.bar(
        x + width / 2,
        p99,
        width,
        color=colors,
        alpha=0.45,
        edgecolor=colors,
        linewidth=1.1,
        hatch="///",
        label="Read P99",
        zorder=3,
    )

    ax.set_yscale("log")
    ax.grid(True, axis="y", which="major", color=C_GRID, linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)
    ax.set_ylim(1.0, 460)
    ax.set_xticks(x)
    ax.set_xticklabels([lbl for lbl, _, _ in order], fontsize=8.4)
    ax.set_ylabel("Live Read Latency (ms, log; Lower = Better)")
    ax.set_title("(b) Live Read Latency Collapse (0 B Cache Leak)")

    for bar, val in zip(bars1, p50):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            val * 1.10,
            f"{val:.1f}" if val >= 10 else f"{val:.2f}",
            ha="center",
            va="bottom",
            fontsize=7.6,
            fontweight="bold",
            color=C_DARK,
        )
    for bar, val in zip(bars2, p99):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            val * 1.12,
            f"{val:.0f}" if val >= 10 else f"{val:.2f}",
            ha="center",
            va="bottom",
            fontsize=7.4,
            color=C_MUTED,
        )

    ax.annotate(
        "40.6× lower P50\n27.6× lower P99",
        xy=(2.0, 6.2),
        xytext=(2.0, 120),
        ha="center",
        va="center",
        fontsize=8.0,
        fontweight="bold",
        color=C_MOW_NAT,
        arrowprops=dict(arrowstyle="->", color=C_MOW_NAT, lw=1.3),
        bbox=dict(boxstyle="round,pad=0.22", facecolor="#F0FDFA", edgecolor=C_MOW_NAT, lw=0.8),
        zorder=6,
    )
    ax.legend(loc="upper right", frameon=True, facecolor="white", edgecolor=C_GRID, fontsize=8.2)

    # --- Panel (c): MOW Update-Ratio Sensitivity Sweep (0% / 20% / 50% / 100%) ---
    ax = axes[2]
    ratios = [0, 20, 50, 100]
    xi = np.arange(len(ratios))

    nat_qps, nat_wr = [], []
    sql_qps, sql_wr = [], []
    for r in ratios:
        for row in sweep_rows:
            if int(row["update_ratio_pct"]) == r:
                if row["reader_mode"] == "Native MOW":
                    nat_qps.append(float(row["read_qps"]))
                    nat_wr.append(float(row["write_docs_per_s"]) / 1000.0)
                else:
                    sql_qps.append(float(row["read_qps"]))
                    sql_wr.append(float(row["write_docs_per_s"]) / 1000.0)

    ax2 = ax.twinx()
    ax.grid(True, axis="y", color=C_GRID, linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)

    # Bars on left axis: Durable Write Throughput (k mut/s)
    w = 0.34
    b_nat = ax.bar(
        xi - w / 2,
        nat_wr,
        w,
        color="#99F6E4",
        edgecolor=C_MOW_NAT,
        linewidth=1.0,
        label="Write kops/s (Native MOW)",
        zorder=2,
    )
    b_sql = ax.bar(
        xi + w / 2,
        sql_wr,
        w,
        color="#BFDBFE",
        edgecolor=C_MOW_PREP,
        linewidth=1.0,
        label="Write kops/s (DF Prepared)",
        zorder=2,
    )

    for bar, val in zip(b_nat, nat_wr):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            val - 3.8,
            f"{val:.1f}k",
            ha="center",
            va="top",
            fontsize=7.3,
            fontweight="bold",
            color="#115E59",
        )
    for bar, val in zip(b_sql, sql_wr):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            val - 3.8,
            f"{val:.1f}k",
            ha="center",
            va="top",
            fontsize=7.3,
            fontweight="bold",
            color="#1E40AF",
        )

    # Lines on right axis: Live Read QPS
    l1 = ax2.plot(
        xi,
        nat_qps,
        color=C_MOW_NAT,
        marker="o",
        markersize=7,
        linewidth=2.2,
        label="Read QPS (Native MOW)",
        zorder=5,
    )
    l2 = ax2.plot(
        xi,
        sql_qps,
        color=C_MOW_PREP,
        marker="s",
        markersize=6.5,
        linewidth=2.0,
        linestyle="--",
        label="Read QPS (DF Prepared)",
        zorder=5,
    )

    for xval, q in zip(xi, nat_qps):
        offset_y = 110 if xval != 1 else -265
        ax2.text(
            xval,
            q + offset_y,
            f"{q:,.0f}",
            ha="center",
            va="bottom" if offset_y > 0 else "top",
            fontsize=8.0,
            fontweight="bold",
            color=C_MOW_NAT,
            bbox=dict(boxstyle="round,pad=0.14", facecolor="white", edgecolor="none", alpha=0.86),
            zorder=7,
        )
    for xval, q in zip(xi, sql_qps):
        ax2.text(
            xval,
            q + 95,
            f"{q:.0f}",
            ha="center",
            va="bottom",
            fontsize=7.8,
            fontweight="bold",
            color=C_MOW_PREP,
            bbox=dict(boxstyle="round,pad=0.14", facecolor="white", edgecolor="none", alpha=0.8),
        )

    ax.set_xticks(xi)
    ax.set_xticklabels(["0%\n(Append)", "20%\n(200u/50d)", "50%\n(500u/125d)", "100%\n(800u/200d)"], fontsize=8.2)
    ax.set_ylim(0, 82)
    ax2.set_ylim(0, 2950)
    ax.set_xlabel("Update + Delete Ratio per 1k-Doc Commit")
    ax.set_ylabel("Durable Write Throughput (k mutations/s)", color=C_DARK)
    ax2.set_ylabel("4-Reader Live Read QPS", color=C_MOW_NAT)
    ax2.tick_params(axis="y", colors=C_MOW_NAT)
    ax.set_title("(c) MOW Update-Ratio Sweep (5 s, Zero Cliff)")

    handles = [b_nat, b_sql, l1[0], l2[0]]
    labels = [h.get_label() for h in handles]
    ax.legend(handles, labels, loc="upper center", ncol=2, frameon=True, facecolor="white", edgecolor=C_GRID, fontsize=7.2)

    for a in axes:
        a.spines["top"].set_visible(False)
    ax2.spines["top"].set_visible(False)
    axes[0].spines["right"].set_visible(False)
    axes[1].spines["right"].set_visible(False)

    plt.tight_layout(rect=[0.0, 0.0, 1.0, 0.945])
    out = FIGURES / "fig49_stage6_16_mow_live_htap_revenge.png"
    fig.savefig(out, dpi=300)
    plt.close(fig)
    print(f"Wrote {out}")


if __name__ == "__main__":
    plot_fig49()
