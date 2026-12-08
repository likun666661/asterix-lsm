#!/usr/bin/env python3
"""Generate publication-grade 300 DPI figures for Stage 6 (Schemaless Columnar AMAX).

Usage:
    uv run --with matplotlib --with numpy scripts/plot_stage6_schemaless_figures.py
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

# Consistent colorblind-friendly academic palette matching Stages 1-5
C_AMAX = "#1f5a8c"         # Deep steel blue (asterix-lsm Schemaless AMAX)
C_AMAX_PZ = "#60a5fa"      # Light sky blue (Page Zero metadata slice)
C_PAX = "#d97706"          # Warm amber (asterix-lsm FixedPAX)
C_DUCK_JSON = "#7c3aed"    # Royal violet (DuckDB 2.0.1 JSON)
C_DUCK_STRUCT = "#2a7b5f"  # Deep teal-green (DuckDB 2.0.1 STRUCT ceiling)
C_RAW = "#6b7280"          # Neutral slate gray (Raw NDJSON)
C_RED = "#c0392b"          # Brick red (Oracle / overflow penalty)


def configure_style() -> None:
    mpl.rcParams.update(
        {
            "font.family": "sans-serif",
            "font.sans-serif": ["Helvetica Neue", "Arial", "DejaVu Sans"],
            "font.size": 10,
            "axes.titlesize": 10.6,
            "axes.titleweight": "bold",
            "axes.labelsize": 9.6,
            "axes.edgecolor": "#374151",
            "axes.linewidth": 0.9,
            "axes.spines.top": False,
            "axes.spines.right": False,
            "axes.grid": True,
            "grid.color": "#d1d5db",
            "grid.linestyle": "--",
            "grid.linewidth": 0.6,
            "grid.alpha": 0.75,
            "xtick.labelsize": 8.4,
            "ytick.labelsize": 8.4,
            "legend.fontsize": 7.6,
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


def load_query_medians() -> tuple[
    dict[tuple[str, str, str], float],
    dict[tuple[str, str, str], float],
]:
    rows = load_rows("stage6-schemaless-queries.csv")
    ms_buckets: dict[tuple[str, str, str], list[float]] = {}
    bytes_buckets: dict[tuple[str, str, str], list[float]] = {}
    for r in rows:
        key = (r["engine"], r["query"], r["cache"])
        ms_buckets.setdefault(key, []).append(float(r["wall_ms"]))
        if r["engine_page_bytes_read"]:
            bytes_buckets.setdefault(key, []).append(float(r["engine_page_bytes_read"]))
    ms_med = {k: float(np.median(v)) for k, v in ms_buckets.items()}
    bytes_med = {k: float(np.median(v)) for k, v in bytes_buckets.items()}
    return ms_med, bytes_med


def fmt_ms(val: float) -> str:
    if val < 0.1:
        return f"{val:.3f}"
    if val < 10.0:
        return f"{val:.2f}"
    if val < 100.0:
        return f"{val:.1f}"
    return f"{val:.0f}"


def fmt_bytes_dec(b: float) -> str:
    """Decimal KB/MB (10^3 / 10^6) matching raw-report.md consistently."""
    if b <= 0:
        return "0 B"
    if b < 1_000_000:
        return f"{b / 1_000:.0f} KB"
    return f"{b / 1_000_000:.1f} MB"


def fig32_schemaless_queries() -> None:
    ms_med, bytes_med = load_query_medians()

    queries = ["SQ1", "SQ2", "SQ3", "SQ4", "SQ5", "SQ6", "SQ7"]
    q_labels = [
        "SQ1\ncollection\n(flat)",
        "SQ2\ndid\n(distinct)",
        "SQ3\ntime+text\n(JQ6 rev.)",
        "SQ4\nlangs[]\n(1D array)",
        "SQ5\nembed.$type\n(opt. obj)",
        "SQ6\nfacets[][]\n(2D array)",
        "SQ7\nsubject\n(Union)",
    ]

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(15.6, 5.6), gridspec_kw={"width_ratios": [1.34, 0.98]}
    )

    # Panel (a): Warm Query Latency across 4 layouts (log scale)
    x = np.arange(len(queries))
    w = 0.20

    engines = [
        ("asterix-lsm-Schemaless", "Schemaless AMAX (0 schema)", C_AMAX),
        ("DuckDB-2.0.1-Struct", "DuckDB 2.0.1 STRUCT (ceiling)", C_DUCK_STRUCT),
        ("DuckDB-2.0.1-JSON", "DuckDB 2.0.1 JSON", C_DUCK_JSON),
        ("asterix-lsm-FixedPAX", "FixedPAX (ASTRPX02 + UDF)", C_PAX),
    ]

    offsets = [-1.5 * w, -0.5 * w, 0.5 * w, 1.5 * w]
    for (eng, label, color), off in zip(engines, offsets):
        vals = [ms_med[(eng, q, "warm")] for q in queries]
        bars = ax1.bar(
            x + off, vals, width=w, color=color, label=label,
            edgecolor="white", linewidth=0.5, zorder=3
        )
        for idx, (bar, v) in enumerate(zip(bars, vals)):
            if eng in ("asterix-lsm-Schemaless", "DuckDB-2.0.1-Struct"):
                ax1.text(
                    bar.get_x() + bar.get_width() / 2.0,
                    v * 1.18,
                    fmt_ms(v),
                    ha="center",
                    va="bottom",
                    fontsize=6.8,
                    fontweight="bold" if eng == "asterix-lsm-Schemaless" else "normal",
                    color=color,
                    rotation=90 if (v > 80 or (eng == "asterix-lsm-Schemaless" and idx == 6)) else 0,
                )

    ax1.set_yscale("log")
    ax1.set_ylim(0.015, 6500)
    ax1.set_xticks(x)
    ax1.set_xticklabels(q_labels)
    ax1.set_ylabel("Warm Query Median Wall Time (ms, log scale)")
    ax1.set_title("(a) Bluesky 1M (943.7k Live) Warm Latency: SQ1-SQ7 (1 Thread)")
    ax1.legend(loc="upper left", ncol=2, frameon=True)

    # Clean callouts placed in wide-open upper whitespace band (y = 1000..4500)
    ax1.annotate(
        "SQ6 2D array: 2.53 ms\n4.95x vs STRUCT | 179x vs PAX",
        xy=(5 - 1.5 * w, ms_med[("asterix-lsm-Schemaless", "SQ6", "warm")] * 2.2),
        xytext=(3.75, 1150),
        fontsize=7.3,
        fontweight="bold",
        color=C_AMAX,
        ha="center",
        bbox=dict(boxstyle="round,pad=0.28", fc="#eff6ff", ec=C_AMAX, lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_AMAX, lw=0.9, connectionstyle="arc3,rad=-0.16"),
        zorder=5,
    )
    ax1.annotate(
        "SQ7 Union(Obj,Str): 0.029 ms\nPage Zero -> 3,807x vs STRUCT!",
        xy=(6 - 1.5 * w, 0.14),
        xytext=(5.55, 1850),
        fontsize=7.3,
        fontweight="bold",
        color=C_AMAX,
        ha="center",
        bbox=dict(boxstyle="round,pad=0.28", fc="#eff6ff", ec=C_AMAX, lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_AMAX, lw=0.9, connectionstyle="arc3,rad=0.14"),
        zorder=5,
    )

    # Panel (b): Cold Storage-Engine Page Bytes Read (AMAX vs FixedPAX, log scale decimal MB)
    w2 = 0.34
    amax_mb = [max(bytes_med[("asterix-lsm-Schemaless", q, "cold")] / 1e6, 0.012) for q in queries]
    amax_raw = [bytes_med[("asterix-lsm-Schemaless", q, "cold")] for q in queries]
    pax_mb = [bytes_med[("asterix-lsm-FixedPAX", q, "cold")] / 1e6 for q in queries]
    pax_raw = [bytes_med[("asterix-lsm-FixedPAX", q, "cold")] for q in queries]

    b_amax = ax2.bar(
        x - w2 / 2, amax_mb, width=w2, color=C_AMAX, label="Schemaless AMAX (cold I/O)",
        edgecolor="white", linewidth=0.5, zorder=3
    )
    b_pax = ax2.bar(
        x + w2 / 2, pax_mb, width=w2, color=C_PAX, label="FixedPAX (cold I/O)",
        edgecolor="white", linewidth=0.5, zorder=3
    )

    # Visual hatch for SQ7 0-byte bar
    b_amax[-1].set_facecolor("#dbeafe")
    b_amax[-1].set_edgecolor(C_AMAX)
    b_amax[-1].set_hatch("///")

    for i, (ba, bp) in enumerate(zip(b_amax, b_pax)):
        va_raw = amax_raw[i]
        vp_raw = pax_raw[i]
        ax2.text(
            ba.get_x() + ba.get_width() / 2.0,
            amax_mb[i] * 1.18,
            fmt_bytes_dec(va_raw),
            ha="center",
            va="bottom",
            fontsize=7.0,
            fontweight="bold",
            color=C_AMAX,
            rotation=90 if i < 3 else 0,
        )
        ax2.text(
            bp.get_x() + bp.get_width() / 2.0,
            pax_mb[i] * 1.16,
            fmt_bytes_dec(vp_raw),
            ha="center",
            va="bottom",
            fontsize=7.0,
            color="#92400e",
            rotation=90 if i >= 3 else 0,
        )

    ax2.set_yscale("log")
    ax2.set_ylim(0.008, 3500)
    ax2.set_xticks(x)
    ax2.set_xticklabels(q_labels)
    ax2.set_ylabel("Cold Engine Page Bytes Read (MB, 10^6 B, log scale)")
    ax2.set_title("(b) Cold Storage-Engine I/O: Typed Projection vs Raw JSON Scan")
    ax2.legend(loc="upper left", frameon=True)

    # Place callout cleanly in open space above SQ4-SQ6 AMAX bars without touching labels
    ax2.annotate(
        "SQ4-SQ6: 1,123x - 1,972x less I/O\n(116-203 KB vs 227.9 MB raw_json)",
        xy=(4 - w2 / 2, 0.34),
        xytext=(3.9, 6.2),
        fontsize=7.2,
        fontweight="bold",
        color=C_AMAX,
        ha="center",
        bbox=dict(boxstyle="round,pad=0.28", fc="#eff6ff", ec=C_AMAX, lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_AMAX, lw=0.9),
        zorder=5,
    )

    fig.suptitle(
        "Stage 6: Schemaless Columnar AMAX (ASTRSC01) vs FixedPAX & DuckDB 2.0.1 on Bluesky 1M",
        fontsize=12.0,
        fontweight="bold",
        y=1.01,
    )
    plt.tight_layout()
    out = FIG_DIR / "fig32_stage6_schemaless_queries.png"
    fig.savefig(out)
    plt.close(fig)
    print(f"Wrote {out}")


def fig33_footprint_and_cold_warm() -> None:
    fp_rows = load_rows("stage6-schemaless-footprint.csv")
    fp = {r["engine"]: r for r in fp_rows}
    ms_med, _ = load_query_medians()

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(15.2, 5.2), gridspec_kw={"width_ratios": [1.05, 1.18]}
    )

    # Panel (a): On-Disk Storage Footprint (MB, horizontal bars)
    labels = [
        "Raw NDJSON\n(1,000,000 events)",
        "Raw NDJSON\n(943,687 live)",
        "FixedPAX\n(ASTRPX02 + raw)",
        "DuckDB 2.0.1\nJSON / VARCHAR",
        "DuckDB 2.0.1\nSTRUCT (ceiling)",
        "Schemaless AMAX\n(ASTRSC01, 0 schema)",
    ]
    mb_vals = [
        float(fp["Raw-NDJSON"]["file_bytes"]) / 1e6,
        float(fp["Raw-NDJSON-Live"]["file_bytes"]) / 1e6,
        float(fp["asterix-lsm-FixedPAX"]["file_bytes"]) / 1e6,
        float(fp["DuckDB-2.0.1-JSON"]["file_bytes"]) / 1e6,
        float(fp["DuckDB-2.0.1-Struct"]["file_bytes"]) / 1e6,
        float(fp["asterix-lsm-Schemaless"]["file_bytes"]) / 1e6,
    ]
    pz_mb = float(fp["asterix-lsm-Schemaless"]["page_zero_bytes"]) / 1e6
    amax_data_mb = mb_vals[-1] - pz_mb

    y = np.arange(len(labels))
    colors = [C_RAW, "#9ca3af", C_PAX, C_DUCK_JSON, C_DUCK_STRUCT, C_AMAX]

    for i in range(len(labels) - 1):
        ax1.barh(y[i], mb_vals[i], height=0.56, color=colors[i], edgecolor="white", zorder=3)
        ax1.text(
            mb_vals[i] + 8,
            y[i],
            f"{mb_vals[i]:.2f} MB",
            va="center",
            ha="left",
            fontsize=8.3,
            fontweight="bold" if i >= 4 else "normal",
            color="#1f2937",
        )

    # Stacked bar for Schemaless AMAX: Column Pages + Page Zero
    ax1.barh(
        y[-1], amax_data_mb, height=0.56, color=C_AMAX, edgecolor="white",
        label="AMAX Typed Column Pages (164.08 MB)", zorder=3
    )
    ax1.barh(
        y[-1], pz_mb, left=amax_data_mb, height=0.56, color=C_AMAX_PZ, edgecolor="white",
        label="AMAX Page Zero Metadata (31.77 MB)", zorder=3
    )
    ax1.text(
        mb_vals[-1] + 8,
        y[-1],
        f"{mb_vals[-1]:.2f} MB  (-41.7% vs PAX, < STRUCT!)",
        va="center",
        ha="left",
        fontsize=8.3,
        fontweight="bold",
        color=C_AMAX,
    )

    ax1.set_yticks(y)
    ax1.set_yticklabels(labels)
    ax1.invert_yaxis()
    ax1.set_xlim(0, 620)
    ax1.set_xlabel("On-Disk Footprint (MB, 10^6 bytes)")
    ax1.set_title("(a) Storage Footprint on 943,687 Live Bluesky Docs")
    # Place legend cleanly in the wide-open middle-right space (x = 360..615, y = 3..4)
    ax1.legend(loc="center right", bbox_to_anchor=(0.99, 0.36), frameon=True, fontsize=7.4)

    # Panel (b): Cold vs Warm Latency on SQ3-SQ7 (AMAX vs DuckDB STRUCT vs FixedPAX)
    sub_q = ["SQ3\n(JQ6 rev.)", "SQ4\n(langs[])", "SQ5\n(embed)", "SQ6\n(facets[][])", "SQ7\n(Union)"]
    sub_keys = ["SQ3", "SQ4", "SQ5", "SQ6", "SQ7"]
    x = np.arange(len(sub_keys))
    w = 0.13

    series = [
        ("asterix-lsm-Schemaless", "cold", "AMAX Cold", "#93c5fd", "//", -2.5 * w),
        ("asterix-lsm-Schemaless", "warm", "AMAX Warm", C_AMAX, "", -1.5 * w),
        ("DuckDB-2.0.1-Struct", "cold", "DuckDB STRUCT Cold", "#86efac", "//", -0.5 * w),
        ("DuckDB-2.0.1-Struct", "warm", "DuckDB STRUCT Warm", C_DUCK_STRUCT, "", 0.5 * w),
        ("asterix-lsm-FixedPAX", "cold", "FixedPAX Cold", "#fcd34d", "//", 1.5 * w),
        ("asterix-lsm-FixedPAX", "warm", "FixedPAX Warm", C_PAX, "", 2.5 * w),
    ]

    for eng, cache, label, color, hatch, off in series:
        vals = [ms_med[(eng, q, cache)] for q in sub_keys]
        bars = ax2.bar(
            x + off,
            vals,
            width=w,
            color=color,
            edgecolor="#1f2937" if hatch else "white",
            linewidth=0.45,
            hatch=hatch,
            label=label,
            zorder=3,
        )
        if eng == "asterix-lsm-Schemaless":
            for bar, v in zip(bars, vals):
                ax2.text(
                    bar.get_x() + bar.get_width() / 2.0,
                    v * 1.18,
                    fmt_ms(v),
                    ha="center",
                    va="bottom",
                    fontsize=6.6,
                    fontweight="bold" if cache == "warm" else "normal",
                    color=C_AMAX,
                    rotation=90,
                )

    ax2.set_yscale("log")
    ax2.set_ylim(0.015, 7500)
    ax2.set_xticks(x)
    ax2.set_xticklabels(sub_q)
    ax2.set_ylabel("Median Wall Time (ms, log scale)")
    ax2.set_title("(b) Cold vs Warm BlockCache Impact on Nested & Union Queries")
    ax2.legend(loc="upper center", ncol=3, fontsize=7.1, frameon=True)

    # Giant wide-open whitespace directly above SQ3 (tallest SQ3 bar is only 47.9 ms!)
    ax2.annotate(
        "AMAX BlockCache:\nSQ3 32.1 -> 5.24 ms (6.1x)\nFixedPAX SQ4-SQ7: 0 cache\nbenefit (228 MB raw scan)",
        xy=(0 - 1.5 * w, 14.0),
        xytext=(0.06, 200),
        fontsize=7.2,
        color="#1f2937",
        ha="left",
        bbox=dict(boxstyle="round,pad=0.30", fc="#f8fafc", ec="#94a3b8", lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_AMAX, lw=0.9, connectionstyle="arc3,rad=0.22"),
        zorder=5,
    )

    fig.suptitle(
        "Stage 6: Footprint Compression & Cold/Warm Cache Behavior (100% Lossless Reconstruction)",
        fontsize=12.0,
        fontweight="bold",
        y=1.01,
    )
    plt.tight_layout()
    out = FIG_DIR / "fig33_stage6_footprint_and_cold_warm.png"
    fig.savefig(out)
    plt.close(fig)
    print(f"Wrote {out}")


def fig34_compaction_and_overflow_ablation() -> None:
    rows = load_rows("stage6-schemaless-ablation.csv")

    comp = {r["method"]: r for r in rows if r["experiment"] == "compaction"}
    exp_rows = {
        (int(r["max_dynamic_paths"]), r["projected_key"], r["cache"]): r
        for r in rows
        if r["experiment"] == "schema_explosion"
    }

    fig, (ax1, ax2) = plt.subplots(
        1, 2, figsize=(15.0, 5.2), gridspec_kw={"width_ratios": [0.92, 1.28]}
    )

    # Panel (a): Compaction Ablation (Zero-Reparse Columnar vs Reassemble+Reshred Oracle)
    methods = ["Zero-Reparse\nColumnar Merge\n(AMAX)", "Reassemble +\nReshred Oracle\n(JSON round-trip)"]
    times_s = [
        float(comp["columnar"]["wall_ms"]) / 1000.0,
        float(comp["reassemble_reshred"]["wall_ms"]) / 1000.0,
    ]
    x1 = np.arange(2)
    bars1 = ax1.bar(
        x1, times_s, width=0.44, color=[C_AMAX, C_RED], edgecolor="white", linewidth=0.7, zorder=3
    )
    for bar, t, note in zip(
        bars1,
        times_s,
        ["2.24 s\n(0 JSON parses,\n189.6 MB read)", "3.31 s\n(943.7k JSON\nreassemblies)"],
    ):
        ax1.text(
            bar.get_x() + bar.get_width() / 2.0,
            t + 0.12,
            note,
            ha="center",
            va="bottom",
            fontsize=8.2,
            fontweight="bold",
            color="#1f2937",
        )

    ax1.annotate(
        "1.48x faster\n100% identical\n943,687 live docs",
        xy=(0.22, times_s[0] * 0.92),
        xytext=(0.50, 3.85),
        fontsize=8.0,
        fontweight="bold",
        color=C_AMAX,
        ha="center",
        bbox=dict(boxstyle="round,pad=0.30", fc="#eff6ff", ec=C_AMAX, lw=0.9),
        arrowprops=dict(arrowstyle="->", color=C_AMAX, lw=1.0, connectionstyle="arc3,rad=0.18"),
        zorder=5,
    )

    ax1.set_ylim(0, 4.75)
    ax1.set_xticks(x1)
    ax1.set_xticklabels(methods)
    ax1.set_ylabel("Compaction Wall Time (seconds, cold)")
    ax1.set_title("(a) Compaction Ablation: 17 Bluesky Runs (233.1 MB Input)")

    # Panel (b): Schema-Explosion Stress Test (50k docs x 2,000 UUID keys)
    metrics = [
        "Page Zero\nMetadata\n(MB)",
        "Total File\nFootprint\n(MB)",
        "first_key\nWarm Scan\n(ms, typed)",
        "last_key\nWarm Scan\n(ms, spilled@256)",
    ]
    cap256_vals = [
        float(exp_rows[(256, "first_key", "warm")]["page_zero_bytes"]) / 1e6,
        float(exp_rows[(256, "first_key", "warm")]["file_bytes"]) / 1e6,
        float(exp_rows[(256, "first_key", "warm")]["wall_ms"]),
        float(exp_rows[(256, "last_key", "warm")]["wall_ms"]),
    ]
    cap4096_vals = [
        float(exp_rows[(4096, "first_key", "warm")]["page_zero_bytes"]) / 1e6,
        float(exp_rows[(4096, "first_key", "warm")]["file_bytes"]) / 1e6,
        float(exp_rows[(4096, "first_key", "warm")]["wall_ms"]),
        float(exp_rows[(4096, "last_key", "warm")]["wall_ms"]),
    ]

    x2 = np.arange(len(metrics))
    w2 = 0.34
    b256 = ax2.bar(
        x2 - w2 / 2, cap256_vals, width=w2, color=C_PAX,
        label="max_dynamic_paths = 256 (bounded Page Zero + _overflow)",
        edgecolor="white", zorder=3
    )
    b4096 = ax2.bar(
        x2 + w2 / 2, cap4096_vals, width=w2, color=C_AMAX,
        label="max_dynamic_paths = 4,096 (all 2,000 keys shredded)",
        edgecolor="white", zorder=3
    )

    units = ["MB", "MB", "ms", "ms"]
    for b1, b2, v1, v2, u in zip(b256, b4096, cap256_vals, cap4096_vals, units):
        s1 = f"{v1:.3f} {u}" if v1 < 1 else (f"{v1:.2f} {u}" if v1 < 100 else f"{v1:.0f} {u}")
        s2 = f"{v2:.3f} {u}" if v2 < 1 else (f"{v2:.2f} {u}" if v2 < 100 else f"{v2:.0f} {u}")
        ax2.text(
            b1.get_x() + b1.get_width() / 2.0,
            v1 * 1.22,
            s1,
            ha="center",
            va="bottom",
            fontsize=7.3,
            fontweight="bold",
            color="#92400e",
        )
        ax2.text(
            b2.get_x() + b2.get_width() / 2.0,
            v2 * 1.22,
            s2,
            ha="center",
            va="bottom",
            fontsize=7.3,
            fontweight="bold",
            color=C_AMAX,
        )

    ax2.set_yscale("log")
    ax2.set_ylim(0.03, 90000)
    ax2.set_xticks(x2)
    ax2.set_xticklabels(metrics)
    ax2.set_ylabel("Magnitude (MB or ms, log scale)")
    ax2.set_title("(b) Schema-Explosion Trade-Off: 50k Docs x 2,000 UUID Keys")
    ax2.legend(loc="upper left", frameon=True)

    # Clean callouts in wide-open whitespace above shorter bars
    ax2.annotate(
        "-83.2% Page Zero\n(5.38 vs 31.94 MB)",
        xy=(0 - w2 / 2, 11.5),
        xytext=(-0.05, 420),
        fontsize=7.4,
        fontweight="bold",
        color="#92400e",
        ha="center",
        bbox=dict(boxstyle="round,pad=0.28", fc="#fffbeb", ec=C_PAX, lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_PAX, lw=0.9),
        zorder=5,
    )
    ax2.annotate(
        "Typed first_key\ncompletely isolated\nfrom _overflow!",
        xy=(2 - w2 / 2, 0.25),
        xytext=(2.0, 4.5),
        fontsize=7.3,
        fontweight="bold",
        color=C_DUCK_STRUCT,
        ha="center",
        bbox=dict(boxstyle="round,pad=0.28", fc="#ecfdf5", ec=C_DUCK_STRUCT, lw=0.8),
        arrowprops=dict(arrowstyle="->", color=C_DUCK_STRUCT, lw=0.9),
        zorder=5,
    )

    fig.suptitle(
        "Stage 6 Ablations: Zero-Reparse Columnar Merge & Bounded Schema-Explosion Guard",
        fontsize=12.0,
        fontweight="bold",
        y=1.01,
    )
    plt.tight_layout()
    out = FIG_DIR / "fig34_stage6_compaction_and_overflow_ablation.png"
    fig.savefig(out)
    plt.close(fig)
    print(f"Wrote {out}")


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig32_schemaless_queries()
    fig33_footprint_and_cold_warm()
    fig34_compaction_and_overflow_ablation()


if __name__ == "__main__":
    main()
