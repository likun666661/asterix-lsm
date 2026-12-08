#!/usr/bin/env python3
"""Generate publication-grade 300 DPI figure for Stage 6.10 (Megapage Packing & Cache Page Confiscation).

Usage:
    uv run --with matplotlib --with numpy scripts/plot_stage6_10_megapage_figures.py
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

# Consistent colorblind-friendly academic palette matching Stages 1-6.9
C_PACK16 = "#1f5a8c"    # Deep steel blue (Packed 16 KiB / Shared Flush)
C_PACK32 = "#7c3aed"    # Royal violet (Packed 32 KiB)
C_UNPACK = "#d97706"    # Warm amber (Unpacked / Dedicated Flush)
C_DED_CMP = "#b45309"   # Dark ochre (Dedicated Compact)
C_SHR_CMP = "#2a7b5f"   # Deep teal-green (Shared Compact)


def configure_style() -> None:
    mpl.rcParams.update(
        {
            "font.family": "sans-serif",
            "font.sans-serif": ["Helvetica Neue", "Arial", "DejaVu Sans"],
            "font.size": 9.6,
            "axes.titlesize": 10.2,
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
            "legend.fontsize": 7.3,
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


def fig40_megapage_confiscation() -> None:
    tol_rows = load_rows("stage6.10-megapage-tolerance.csv")
    iops_rows = load_rows("stage6.10-multicol-iops.csv")
    conf_rows = load_rows("stage6.10-page-confiscation.csv")

    # Panel (a): Exp A Pareto frontier (4K leaves, 16 KiB & 32 KiB)
    p16 = []
    p32 = []
    for r in tol_rows:
        if r["workload"] == "layout" and r["layout"] == "packed" and int(r["max_rows"]) == 4096:
            pt = (float(r["tolerance"]), float(r["padding_pct"]), int(r["cross_page_splits"]))
            if int(r["page_size"]) == 16384:
                p16.append(pt)
            elif int(r["page_size"]) == 32768:
                p32.append(pt)
    p16.sort(key=lambda t: t[0])
    p32.sort(key=lambda t: t[0])

    # Panel (b): Exp B + Exp A pread collapse (4K leaves, unpacked vs packed 16 KiB tol=0.25)
    def med_preads(rows: list[dict[str, str]], layout: str, workload: str, tol_filter: float | None = None) -> float:
        vals = []
        for r in rows:
            if r["layout"] != layout or int(r["max_rows"]) != 4096 or r["workload"] != workload:
                continue
            if tol_filter is not None:
                if layout == "packed" and (int(r["page_size"]) != 16384 or abs(float(r["tolerance"]) - tol_filter) > 1e-9):
                    continue
            vals.append(float(r["preads"]))
        return float(np.median(vals))

    b_labels = ["5-col\nproj", "10-col\nproj", "15-col\nproj", "Full\nassembly", "1k point\nreads"]
    b_unpacked = [
        med_preads(iops_rows, "unpacked", "project_5"),
        med_preads(tol_rows, "unpacked", "project_10"),
        med_preads(iops_rows, "unpacked", "project_15"),
        med_preads(iops_rows, "unpacked", "assemble_all"),
        med_preads(tol_rows, "unpacked", "get_document_1000"),
    ]
    b_packed = [
        med_preads(iops_rows, "packed", "project_5"),
        med_preads(tol_rows, "packed", "project_10", tol_filter=0.25),
        med_preads(iops_rows, "packed", "project_15"),
        med_preads(iops_rows, "packed", "assemble_all"),
        med_preads(tol_rows, "packed", "get_document_1000", tol_filter=0.25),
    ]

    # Panel (c): Exp C Shared BlockCache Page Confiscation (4 / 8 / 16 MiB)
    budgets_mb = [4, 8, 16]
    hit_map: dict[tuple[int, str, str], float] = {}
    for r in conf_rows:
        mb = int(r["total_budget_bytes"]) // (1024 * 1024)
        hit_map[(mb, r["policy"], r["operation"])] = float(r["steady_hit_pct"])

    fig, (ax1, ax2, ax3) = plt.subplots(
        1, 3, figsize=(16.8, 5.15), gridspec_kw={"width_ratios": [1.05, 1.08, 1.05]}
    )

    # ---------------- Panel (a): Pareto Frontier ----------------
    x16 = [t[1] for t in p16]
    y16 = [t[2] for t in p16]
    x32 = [t[1] for t in p32]
    y32 = [t[2] for t in p32]

    ax1.plot(x16, y16, marker="o", color=C_PACK16, lw=2.2, markersize=6.5, label="16 KiB Megapage (ASTRSC05 default)", zorder=4)
    ax1.plot(x32, y32, marker="D", color=C_PACK32, lw=2.0, linestyle="--", markersize=6.0, label="32 KiB Megapage", zorder=3)

    # Highlight tol=0.25 sweet spot on 16 KiB
    ax1.scatter([x16[2]], [y16[2]], s=135, facecolors="none", edgecolors="#dc2626", linewidths=1.9, zorder=5)

    # Clean tolerance labels without overlap
    offsets_16 = {
        0.0: (0.45, 70),
        0.1: (0.55, 80),
        0.25: (0.52, 165),
        0.5: (-0.30, -175),
        1.0: (0.0, 140),
    }
    for tol, px, py in p16:
        dx, dy = offsets_16[tol]
        lbl = f"tol={tol:.2f}" if tol in (0.0, 0.25, 1.0) else f"{tol:.2f}"
        fw = "bold" if tol == 0.25 else "normal"
        ax1.text(px + dx, py + dy, lbl, fontsize=7.2, fontweight=fw, color=C_PACK16, ha="left" if tol < 1.0 else "center")

    offsets_32 = {
        0.0: (0.45, -15),
        0.1: (-0.15, -185),
        0.25: (-0.15, -185),
        0.5: (0.20, 125),
        1.0: (0.0, 140),
    }
    for tol, px, py in p32:
        dx, dy = offsets_32[tol]
        lbl = f"{tol:.2f}"
        ha = "right" if tol in (0.1, 0.25) else ("center" if tol == 1.0 else "left")
        ax1.text(px + dx, py + dy, lbl, fontsize=7.0, color=C_PACK32, ha=ha)

    ax1.annotate(
        "Default knee (16 KiB, tol=0.25):\n+1.11% pad (+2.06 MB) cuts\n-56.1% splits (2,493 -> 1,095)\n[15K leaves: +0.63% -> -63.9%!]",
        xy=(x16[2] + 0.18, y16[2] + 25),
        xytext=(5.2, 1660),
        fontsize=7.2,
        fontweight="bold",
        color="#1e3a5f",
        ha="left",
        bbox=dict(boxstyle="round,pad=0.30", fc="#eff6ff", ec=C_PACK16, lw=0.9),
        arrowprops=dict(arrowstyle="->", color="#dc2626", lw=1.0, connectionstyle="arc3,rad=-0.15"),
        zorder=5,
    )

    ax1.set_xlim(-1.15, 17.2)
    ax1.set_ylim(-160, 2820)
    ax1.set_xlabel("Padding Overhead (% of Total File Size)")
    ax1.set_ylabel("Extra Cross-Page Splits (4K Leaves)")
    ax1.set_title("(a) empty_page_tolerance Pareto Frontier")
    ax1.legend(loc="upper right", frameon=True)

    # ---------------- Panel (b): Multi-Col pread Collapse ----------------
    x2 = np.arange(len(b_labels))
    w2 = 0.36
    bu = ax2.bar(x2 - w2 / 2, b_unpacked, width=w2, color=C_UNPACK, edgecolor="white", label="Unpacked (1 pread/col)", zorder=3)
    bp = ax2.bar(x2 + w2 / 2, b_packed, width=w2, color=C_PACK16, edgecolor="white", label="Packed Megapage (16 KiB, tol=0.25)", zorder=3)

    for b_u, b_p, vu, vp in zip(bu, bp, b_unpacked, b_packed):
        ratio = vu / vp
        ax2.text(
            b_u.get_x() + b_u.get_width() / 2,
            vu * 1.15,
            f"{int(vu):,}" if vu < 10000 else f"{vu / 1000:.1f}k",
            ha="center",
            va="bottom",
            fontsize=6.9,
            color="#92400e",
        )
        ax2.text(
            b_p.get_x() + b_p.get_width() / 2,
            vp * 1.15,
            f"{int(vp):,}",
            ha="center",
            va="bottom",
            fontsize=7.0,
            fontweight="bold",
            color=C_PACK16,
        )
        badge_y = max(vu, vp) * 2.15 if vu < 50000 else vu * 1.85
        ax2.text(
            (b_u.get_x() + b_p.get_x() + w2) / 2,
            badge_y,
            f"-{(1 - vp / vu) * 100:.0f}%\n({ratio:.1f}x)" if ratio >= 10 else f"({ratio:.2f}x)",
            ha="center",
            va="bottom",
            fontsize=7.0,
            fontweight="bold",
            color="#dc2626" if ratio >= 10 else C_PACK16,
        )

    ax2.set_yscale("log")
    ax2.set_ylim(80, 1_550_000)
    ax2.set_xticks(x2)
    ax2.set_xticklabels(b_labels)
    ax2.set_ylabel("Cold pread() Syscalls (log scale)")
    ax2.set_title("(b) Coalesced Multi-Column pread Collapse (4K)")
    ax2.legend(loc="upper left", frameon=True)

    # ---------------- Panel (c): Shared BlockCache Page Confiscation ----------------
    x3 = np.arange(len(budgets_mb))
    w3 = 0.19
    ded_fl = [hit_map[(m, "dedicated", "flush")] for m in budgets_mb]
    shr_fl = [hit_map[(m, "shared", "flush")] for m in budgets_mb]
    ded_cp = [hit_map[(m, "dedicated", "compact")] for m in budgets_mb]
    shr_cp = [hit_map[(m, "shared", "compact")] for m in budgets_mb]

    b1 = ax3.bar(x3 - 1.5 * w3, ded_fl, width=w3, color=C_UNPACK, edgecolor="white", label="Dedicated 50/50 (Flush)", zorder=3)
    b2 = ax3.bar(x3 - 0.5 * w3, shr_fl, width=w3, color=C_PACK16, edgecolor="white", label="Shared Confiscation (Flush)", zorder=3)
    b3 = ax3.bar(x3 + 0.5 * w3, ded_cp, width=w3, color=C_DED_CMP, edgecolor="white", hatch="///", alpha=0.88, label="Dedicated 50/50 (Compact)", zorder=3)
    b4 = ax3.bar(x3 + 1.5 * w3, shr_cp, width=w3, color=C_SHR_CMP, edgecolor="white", label="Shared Confiscation (Compact)", zorder=3)

    for bars, col in ((b1, "#92400e"), (b2, C_PACK16), (b3, "#78350f"), (b4, C_SHR_CMP)):
        for bar in bars:
            h = bar.get_height()
            ax3.text(
                bar.get_x() + bar.get_width() / 2,
                h + 1.6,
                f"{h:.0f}%" if h >= 99.5 else f"{h:.1f}%",
                ha="center",
                va="bottom",
                fontsize=6.5,
                fontweight="bold" if col in (C_PACK16, C_SHR_CMP) else "normal",
                color=col,
            )

    ax3.annotate(
        "8 MiB: 4.18x hit rate\n(20.5% -> 85.7%, 1 evict)\n16 MiB: 100% (0 miss/leak)",
        xy=(1 - 0.5 * w3 - 0.08, 82.0),
        xytext=(-0.44, 64.0),
        fontsize=6.8,
        fontweight="bold",
        color="#1e3a5f",
        ha="left",
        bbox=dict(boxstyle="round,pad=0.26", fc="#f0fdf4", ec=C_SHR_CMP, lw=0.85),
        arrowprops=dict(arrowstyle="->", color=C_PACK16, lw=0.95, connectionstyle="arc3,rad=-0.10"),
        zorder=5,
    )

    ax3.set_ylim(0, 124)
    ax3.set_xticks(x3)
    ax3.set_xticklabels(["4 MiB\nTotal Budget", "8 MiB\nTotal Budget", "16 MiB\nTotal Budget"])
    ax3.set_ylabel("Steady-State Read Hit Rate (%)")
    ax3.set_title("(c) Shared BlockCache Page Confiscation")
    ax3.legend(loc="upper left", ncol=2, frameon=True, fontsize=6.7)

    fig.suptitle(
        "Stage 6.10: ASTRSC05 Physical Megapage Packing & Shared BlockCache Page Confiscation (Alkowaileet PVLDB 2022, Sec. 4.2-4.3)",
        fontsize=11.1,
        fontweight="bold",
        y=1.01,
    )
    plt.tight_layout()
    out = FIG_DIR / "fig40_stage6_10_megapage_confiscation.png"
    fig.savefig(out)
    plt.close(fig)
    print(f"Wrote {out}")


def main() -> None:
    configure_style()
    FIG_DIR.mkdir(parents=True, exist_ok=True)
    fig40_megapage_confiscation()


if __name__ == "__main__":
    main()
