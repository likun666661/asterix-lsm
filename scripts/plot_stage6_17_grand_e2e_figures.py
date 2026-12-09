#!/usr/bin/env python3
"""Generate Stage 6.17 publication figures (fig50 & fig51, 300 DPI):
- fig50: Grand 5-Engine Multi-Client Live HTAP Showdown (Bluesky 4R/8R + Live HASH JOIN + 7.46M Logs)
- fig51: Multi-Client Concurrent Complex Relational SQL Serving (1/4/8 Clients, RQ1-RQ4)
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

C_MOW = "#0F766E"
C_DF = "#1D4ED8"
C_TANTIVY = "#DC2626"
C_DUCK_S = "#D97706"
C_DUCK_J = "#64748B"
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


def plot_fig50() -> None:
    a_rows = load_csv(DOCS / "stage6.17-live-htap-scaling.csv")
    c_rows = load_csv(DOCS / "stage6.17-multicorpus-live-htap.csv")

    a_map = {(r["workload"], int(r["readers"]), r["engine"]): r for r in a_rows}
    c_map = {(r["corpus"], r["engine"]): r for r in c_rows}

    fig, axes = plt.subplots(1, 3, figsize=(18.0, 5.7), gridspec_kw={"width_ratios": [1.18, 1.0, 1.22]})
    fig.suptitle(
        "Stage 6.17 (Part 1): Grand 5-Engine Multi-Client Live HTAP Showdown (8.40M Real Docs, Exact Parity, 0 DuckDB Conflicts)",
        fontsize=12.6,
        fontweight="bold",
        y=0.985,
    )

    # --- Panel (a): Bluesky 1M A1 Scaling (4R+1W vs 8R+1W) ---
    ax = axes[0]
    engines = [
        ("ASTRSC05\nMOW", "ASTRSC05-15K-MOW", C_MOW),
        ("ASTRSC05\nDF SQL", "ASTRSC05-15K-MOW-DataFusionPrepared", C_DF),
        ("DuckDB\nStruct", "DuckDB-2.0.1-Struct", C_DUCK_S),
        ("Tantivy\nMultiSeg", "Tantivy-0.27.0-JSON-MultiSeg", C_TANTIVY),
        ("DuckDB\nJSON", "DuckDB-2.0.1-JSON", C_DUCK_J),
    ]
    x = np.arange(len(engines))
    w = 0.36
    q4 = [float(a_map[("A1", 4, e)]["read_qps"]) for _, e, _ in engines]
    q8 = [float(a_map[("A1", 8, e)]["read_qps"]) for _, e, _ in engines]
    wr8 = [float(a_map[("A1", 8, e)]["write_docs_per_s"]) / 1000.0 for _, e, _ in engines]
    cols = [c for _, _, c in engines]

    b4 = ax.bar(x - w / 2, q4, w, color=cols, alpha=0.58, edgecolor=cols, linewidth=1.0, label="4 Readers + 1 Writer", zorder=3)
    b8 = ax.bar(x + w / 2, q8, w, color=cols, edgecolor="white", linewidth=0.9, label="8 Readers + 1 Writer", zorder=3)

    ax.set_yscale("log")
    ax.grid(True, axis="y", which="major", color=C_GRID, linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)
    ax.set_ylim(5, 3600)
    ax.set_xticks(x)
    ax.set_xticklabels([lbl for lbl, _, _ in engines], fontsize=8.3)
    ax.set_ylabel("Live Read QPS (log, {SQ1,3,6,7,8})")
    ax.set_title("(a) Bluesky 1M Live HTAP (4R vs 8R, Offered 6.4k/s)")

    for bar, val in zip(b4, q4):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            val * 1.12,
            f"{val:.0f}" if val >= 20 else f"{val:.1f}",
            ha="center",
            va="bottom",
            fontsize=7.3,
            color=C_MUTED,
        )
    for bar, val, wr in zip(b8, q8, wr8):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            val * 1.15,
            f"{val:.0f}\n({wr:.1f}k/s)" if val >= 20 else f"{val:.1f}\n({wr:.1f}k/s)",
            ha="center",
            va="bottom",
            fontsize=7.3,
            fontweight="bold",
            color=C_DARK,
        )

    ax.text(
        0.03,
        0.96,
        "8R+1W: MOW Native 971 QPS (13.9× Duck-S / 15.7× Tantivy)\nMOW DF SQL 353 QPS (5.0× Duck-S / 27.8× Duck-J)",
        transform=ax.transAxes,
        fontsize=7.6,
        fontweight="bold",
        color=C_MOW,
        va="top",
        ha="left",
        bbox=dict(boxstyle="round,pad=0.25", facecolor="#F0FDFA", edgecolor="#5EEAD4", lw=0.8),
        zorder=6,
    )
    ax.legend(loc="upper right", bbox_to_anchor=(0.99, 0.80), frameon=True, facecolor="white", edgecolor=C_GRID, fontsize=7.6)

    # --- Panel (b): Bluesky 1M A2 Live Relational SQL HTAP (incl. Live HASH JOIN RQ1!) ---
    ax = axes[1]
    a2_engines = [
        ("ASTRSC05 MOW\n+ DataFusion 56", "ASTRSC05-15K-MOW-DataFusionPrepared", C_DF),
        ("DuckDB 2.0.1\nStruct", "DuckDB-2.0.1-Struct", C_DUCK_S),
        ("DuckDB 2.0.1\nJSON", "DuckDB-2.0.1-JSON", C_DUCK_J),
    ]
    x2 = np.arange(len(a2_engines))
    a2_qps = [float(a_map[("A2", 4, e)]["read_qps"]) for _, e, _ in a2_engines]
    a2_p95 = [float(a_map[("A2", 4, e)]["read_p95_ms"]) for _, e, _ in a2_engines]
    a2_wr = [float(a_map[("A2", 4, e)]["write_docs_per_s"]) / 1000.0 for _, e, _ in a2_engines]
    a2_cp50 = [float(a_map[("A2", 4, e)]["commit_p50_ms"]) for _, e, _ in a2_engines]
    a2_cols = [c for _, _, c in a2_engines]

    bars = ax.bar(x2, a2_qps, width=0.52, color=a2_cols, edgecolor="white", linewidth=1.0, zorder=3)
    ax.set_yscale("log")
    ax.grid(True, axis="y", which="major", color=C_GRID, linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)
    ax.set_ylim(4, 1150)
    ax.set_xticks(x2)
    ax.set_xticklabels([lbl for lbl, _, _ in a2_engines], fontsize=8.3)
    ax.set_ylabel("4-Reader Live Relational SQL QPS (log)")
    ax.set_title("(b) Live Relational SQL + HASH JOIN (A2, 4R+1W)")

    for bar, q, p95, wr, cp50 in zip(bars, a2_qps, a2_p95, a2_wr, a2_cp50):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            q * 1.14,
            f"{q:.1f} QPS\nP95 {p95:.0f} ms\n{wr:.1f}k/s (cp50 {cp50:.0f}ms)",
            ha="center",
            va="bottom",
            fontsize=7.3,
            fontweight="bold",
            color=C_DARK,
        )

    ax.text(
        0.50,
        0.96,
        "Live SQL w/ HASH JOIN (RQ1): 5.4× QPS, 16.2× lower P95,\n2.9× writes vs DuckDB-Struct (Tantivy: N/A no JOIN)",
        transform=ax.transAxes,
        fontsize=7.5,
        fontweight="bold",
        color=C_DF,
        va="top",
        ha="center",
        bbox=dict(boxstyle="round,pad=0.25", facecolor="#EFF6FF", edgecolor="#93C5FD", lw=0.8),
        zorder=6,
    )

    # --- Panel (c): Multi-Corpus 7.46M Log Live HTAP Pareto (http_logs 2.71M & BGL 4.75M) ---
    ax = axes[2]
    ax.set_yscale("log")
    ax.grid(True, which="major", color=C_GRID, linewidth=0.8, zorder=0)
    ax.set_axisbelow(True)

    # Offered write SLA line = 8.0 k ops/s
    ax.axvline(8.0, color=C_MOW, linestyle="--", linewidth=1.1, alpha=0.6, zorder=1)
    ax.axvspan(7.55, 8.45, ymin=0.45, ymax=1.0, color="#CCFBF1", alpha=0.35, zorder=0)

    specs = [
        ("ASTRSC05-15K-MOW", C_MOW, "ASTRSC05 MOW"),
        ("ASTRSC05-15K-MOW-DataFusionPrepared", C_DF, "ASTRSC05 DF SQL"),
        ("DuckDB-2.0.1-Struct", C_DUCK_S, "DuckDB Struct"),
        ("Tantivy-0.27.0-JSON-MultiSeg", C_TANTIVY, "Tantivy MultiSeg"),
        ("DuckDB-2.0.1-JSON", C_DUCK_J, "DuckDB JSON"),
    ]
    offsets = {
        ("bgl", "ASTRSC05-15K-MOW"): (-10, 6, "right"),
        ("http_logs", "ASTRSC05-15K-MOW"): (-10, 8, "right"),
        ("bgl", "ASTRSC05-15K-MOW-DataFusionPrepared"): (-10, -4, "right"),
        ("http_logs", "ASTRSC05-15K-MOW-DataFusionPrepared"): (-10, -14, "right"),
        ("bgl", "DuckDB-2.0.1-Struct"): (8, -6, "left"),
        ("http_logs", "DuckDB-2.0.1-Struct"): (8, 6, "left"),
        ("bgl", "Tantivy-0.27.0-JSON-MultiSeg"): (8, 2, "left"),
        ("http_logs", "Tantivy-0.27.0-JSON-MultiSeg"): (8, -6, "left"),
        ("bgl", "DuckDB-2.0.1-JSON"): (-10, -10, "right"),
        ("http_logs", "DuckDB-2.0.1-JSON"): (-10, 8, "right"),
    }

    for corpus, marker, tag in [("bgl", "o", "BGL"), ("http_logs", "s", "HTTP")]:
        for eng, col, short in specs:
            row = c_map[(corpus, eng)]
            xval = float(row["write_docs_per_s"]) / 1000.0
            yval = float(row["read_qps"])
            ax.scatter([xval], [yval], s=95, color=col, marker=marker, edgecolor="white", linewidth=1.0, zorder=5)
            dx, dy, ha = offsets[(corpus, eng)]
            label = f"{tag} {short.split()[1]}: {yval:.0f}" if yval >= 20 else f"{tag} JSON: {yval:.1f}"
            ax.annotate(
                label,
                xy=(xval, yval),
                xytext=(dx, dy),
                textcoords="offset points",
                fontsize=7.3,
                fontweight="bold" if eng.startswith("ASTRSC05") else "normal",
                color=col,
                ha=ha,
                va="center",
                bbox=dict(boxstyle="round,pad=0.14", facecolor="white", edgecolor="none", alpha=0.82),
                zorder=6,
            )

    ax.text(
        7.85,
        1350,
        "100% Write SLA\n(8.0k/s) + High QPS:\nONLY ASTRSC05 MOW!",
        fontsize=7.5,
        fontweight="bold",
        color=C_MOW,
        ha="right",
        va="top",
        bbox=dict(boxstyle="round,pad=0.22", facecolor="#F0FDFA", edgecolor="#5EEAD4", lw=0.8),
        zorder=6,
    )
    # Legend for shapes
    h_bgl = ax.scatter([], [], s=65, color=C_DARK, marker="o", label="BGL 4.75M (circle)")
    h_http = ax.scatter([], [], s=65, color=C_DARK, marker="s", label="http_logs 2.71M (square)")
    ax.legend(handles=[h_bgl, h_http], loc="lower left", frameon=True, facecolor="white", edgecolor=C_GRID, fontsize=7.6)

    ax.set_xlim(0.6, 8.7)
    ax.set_ylim(3.5, 1700)
    ax.set_xlabel("Achieved Durable Write Throughput (k ops/s; Offered = 8.0k)")
    ax.set_ylabel("4-Reader Live Read QPS (log)")
    ax.set_title("(c) 7.46M Log Live HTAP (http_logs + BGL, 4R+1W)")

    for a in axes:
        a.spines["top"].set_visible(False)
        a.spines["right"].set_visible(False)

    plt.tight_layout(rect=[0.0, 0.0, 1.0, 0.945])
    out = FIGURES / "fig50_stage6_17_grand_live_htap_showdown.png"
    fig.savefig(out, dpi=300)
    plt.close(fig)
    print(f"Wrote {out}")


def plot_fig51() -> None:
    b_rows = load_csv(DOCS / "stage6.17-relational-concurrent-qps.csv")
    b_map = {(r["query"], r["engine"], int(r["clients"])): r for r in b_rows}

    fig, axes = plt.subplots(1, 4, figsize=(17.6, 4.7))
    fig.suptitle(
        "Stage 6.17 (Part 2): Multi-Client Concurrent Complex Relational SQL Serving (1 / 4 / 8 Clients, 5 s Warm, Tantivy N/A)",
        fontsize=12.3,
        fontweight="bold",
        y=0.985,
    )

    queries = [
        ("RQ1", "Bluesky 1M: HASH JOIN + Agg", (1.5, 1800), True),
        ("RQ2", "Bluesky 1M: ROW_NUMBER() Top-3", (0.0, 18.0), False),
        ("RQ3", "http_logs 2.71M: HAVING Top-20", (1.0, 1100), True),
        ("RQ4", "BGL 4.75M: JOIN + DISTINCT + HAVING", (0.5, 320), True),
    ]
    clients = [1, 4, 8]
    x = np.arange(len(clients))
    series = [
        ("DataFusion-56-Prepared", "ASTRSC05 + DataFusion 56", C_DF, "o", "-"),
        ("DuckDB-2.0.1-Struct", "DuckDB 2.0.1 Struct", C_DUCK_S, "s", "--"),
        ("DuckDB-2.0.1-JSON", "DuckDB 2.0.1 JSON", C_DUCK_J, "^", ":"),
    ]

    for ax, (q, title, ylim, use_log) in zip(axes, queries):
        if use_log:
            ax.set_yscale("log")
        ax.grid(True, which="major", color=C_GRID, linewidth=0.8, zorder=0)
        ax.set_axisbelow(True)

        for eng, label, col, marker, ls in series:
            vals = [float(b_map[(q, eng, c)]["qps"]) for c in clients]
            ax.plot(x, vals, color=col, marker=marker, markersize=7, linewidth=2.1, linestyle=ls, label=label, zorder=4)
            for xi, v in zip(x, vals):
                dx = 0
                if q == "RQ2" and xi == 0 and eng == "DuckDB-2.0.1-Struct":
                    continue  # labeled jointly with DataFusion as 2.6 (tie)
                elif q == "RQ2" and xi == 0 and eng == "DataFusion-56-Prepared":
                    dx, dy, va, ha = 4, 9, "bottom", "left"
                elif q == "RQ2" and xi == 0 and eng == "DuckDB-2.0.1-JSON":
                    dx, dy, va, ha = 10, 0, "center", "left"
                elif q == "RQ1" and eng == "DuckDB-2.0.1-Struct" and xi in (0, 1):
                    dy, va, ha = -13, "top", "center"
                elif q == "RQ1" and eng == "DataFusion-56-Prepared" and xi == 2:
                    dy, va, ha = -13, "top", "center"
                elif eng == "DuckDB-2.0.1-JSON":
                    dy, va, ha = -12, "top", "center"
                else:
                    dy, va, ha = 8, "bottom", "center"
                text = "2.6 (tie)" if (q == "RQ2" and xi == 0 and eng == "DataFusion-56-Prepared") else (f"{v:.0f}" if v >= 50 else f"{v:.1f}")
                ax.annotate(
                    text,
                    xy=(xi, v),
                    xytext=(dx, dy),
                    textcoords="offset points",
                    ha=ha,
                    va=va,
                    fontsize=7.6,
                    fontweight="bold" if eng == "DataFusion-56-Prepared" else "normal",
                    color=col,
                    bbox=dict(boxstyle="round,pad=0.12", facecolor="white", edgecolor="none", alpha=0.82),
                    zorder=6,
                )

        if q == "RQ1":
            ax.text(
                0.04,
                0.95,
                "DF beats Duck-Struct:\n1C 1.25× | 4C 1.48×\n(61.6× vs Duck-JSON!)",
                transform=ax.transAxes,
                fontsize=7.4,
                fontweight="bold",
                color=C_DF,
                va="top",
                ha="left",
                bbox=dict(boxstyle="round,pad=0.22", facecolor="#EFF6FF", edgecolor="#93C5FD", lw=0.8),
            )
        elif q == "RQ2":
            ax.text(
                0.04,
                0.95,
                "1C dead heat (2.6 QPS)\n8C 2.5× vs Duck-JSON",
                transform=ax.transAxes,
                fontsize=7.4,
                fontweight="bold",
                color=C_DF,
                va="top",
                ha="left",
                bbox=dict(boxstyle="round,pad=0.22", facecolor="#EFF6FF", edgecolor="#93C5FD", lw=0.8),
            )
        elif q == "RQ3":
            ax.text(
                0.04,
                0.95,
                "DF scales 6.07×\n(6.5× vs Duck-JSON)",
                transform=ax.transAxes,
                fontsize=7.4,
                fontweight="bold",
                color=C_DF,
                va="top",
                ha="left",
                bbox=dict(boxstyle="round,pad=0.22", facecolor="#EFF6FF", edgecolor="#93C5FD", lw=0.8),
            )
        elif q == "RQ4":
            ax.text(
                0.04,
                0.95,
                "DF scales 4.88×\n(2.4× vs Duck-JSON)",
                transform=ax.transAxes,
                fontsize=7.4,
                fontweight="bold",
                color=C_DF,
                va="top",
                ha="left",
                bbox=dict(boxstyle="round,pad=0.22", facecolor="#EFF6FF", edgecolor="#93C5FD", lw=0.8),
            )

        ax.set_xticks(x)
        ax.set_xticklabels(["1 Client", "4 Clients", "8 Clients"], fontsize=8.4)
        ax.set_ylim(*ylim)
        ax.set_title(f"{q}: {title}", fontsize=9.8)
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)

    axes[0].set_ylabel("Concurrent SQL Serving QPS" + (" (log)" if queries[0][3] else ""))
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower center", ncol=3, frameon=True, facecolor="white", edgecolor=C_GRID, fontsize=9.0, bbox_to_anchor=(0.5, 0.01))

    plt.tight_layout(rect=[0.0, 0.08, 1.0, 0.935])
    out = FIGURES / "fig51_stage6_17_relational_concurrent_sql.png"
    fig.savefig(out, dpi=300)
    plt.close(fig)
    print(f"Wrote {out}")


if __name__ == "__main__":
    plot_fig50()
    plot_fig51()
