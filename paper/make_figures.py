#!/usr/bin/env python3
"""Generate every figure and table of the paper from ``results/raw``.

The figures are deliberately plain: a serif face to match the body text, a
colour-blind-safe qualitative palette, thin rules, no chart junk, and direct
labelling wherever the number of series allows it.  All numbers come from
``bench/analyze.py``'s aggregation (median over repetitions, IQR carried).
"""
from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
from matplotlib.ticker import FuncFormatter

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "results" / "raw"
FIG = ROOT / "paper" / "figures"
TAB = ROOT / "results" / "tables"

# --------------------------------------------------------------------------- #
#                          style (ACM-like, print-first)                      #
# --------------------------------------------------------------------------- #
plt.rcParams.update({
    "font.family": "serif",
    "font.serif": ["Libertinus Serif", "DejaVu Serif", "Times New Roman"],
    "font.size": 8,
    "axes.labelsize": 8,
    "axes.titlesize": 8,
    "legend.fontsize": 7,
    "xtick.labelsize": 7,
    "ytick.labelsize": 7,
    "axes.linewidth": 0.6,
    "xtick.major.width": 0.6,
    "ytick.major.width": 0.6,
    "xtick.major.size": 2.5,
    "ytick.major.size": 2.5,
    "lines.linewidth": 1.2,
    "lines.markersize": 3.2,
    "grid.linewidth": 0.4,
    "grid.alpha": 0.35,
    "figure.dpi": 300,
    "savefig.dpi": 300,
    "savefig.bbox": "tight",
    "savefig.pad_inches": 0.02,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "legend.frameon": False,
    "pdf.fonttype": 42,
})

# Okabe–Ito qualitative palette (colour-blind safe)
C = {
    "baseline": "#0072B2",          # blue
    "pointer_first": "#D55E00",     # vermillion
    "pointer_first_eager": "#CC79A7",
    "filter_first": "#009E73",      # bluish green
    "daft-pushdown": "#0072B2",
    "daft-opaque": "#56B4E9",
    "ray-postfilter": "#E69F00",
    "ray-prefilter": "#F0E442",
    "dask": "#999999",
}
LABEL = {
    "baseline": "Aura baseline",
    "pointer_first": "Aura pointer-first",
    "pointer_first_eager": "Aura PF-eager (A1)",
    "filter_first": "Aura push-down (A2)",
    "daft-pushdown": "Daft (push-down plan)",
    "daft-opaque": "Daft (post-shuffle)",
    "ray-postfilter": "Ray Data (post-shuffle)",
    "ray-prefilter": "Ray Data (pre-filter)",
    "dask": "Dask",
}
MARKER = {
    "baseline": "o", "pointer_first": "D", "pointer_first_eager": "s",
    "filter_first": "^", "daft-pushdown": "v", "daft-opaque": "P",
    "ray-postfilter": "X", "ray-prefilter": "*", "dask": "h",
}
STYLE = {
    "baseline": "-", "pointer_first": "-", "pointer_first_eager": "--",
    "filter_first": "--", "daft-pushdown": "-.", "daft-opaque": ":",
    "ray-postfilter": "-", "ray-prefilter": "--", "dask": "-.",
}


def plan_of(r: dict) -> str:
    eng = r["engine"]
    if eng == "aura":
        return r["mode"]
    if eng == "daft":
        return "daft-pushdown" if r.get("pred_pushdown") else "daft-opaque"
    if eng == "ray":
        return "ray-" + r.get("ray_mode", "post_filter").replace("_", "")
    return "dask"


def load(*names: str) -> list[dict]:
    rows = []
    for name in names:
        f = RAW / f"{name}.jsonl"
        if not f.exists():
            continue
        for line in f.open():
            line = line.strip()
            if not line:
                continue
            d = json.loads(line)
            d["plan"] = plan_of(d)
            d["_src"] = name
            rows.append(d)
    return rows


def med(rows: list[dict], field: str) -> float:
    vals = [r[field] for r in rows if r.get("status") == "ok" and r.get(field) is not None]
    return float(np.median(vals)) if vals else float("nan")


def iqr(rows: list[dict], field: str) -> tuple[float, float]:
    vals = np.asarray([r[field] for r in rows
                       if r.get("status") == "ok" and r.get(field) is not None])
    if vals.size == 0:
        return (float("nan"), float("nan"))
    lo, hi = np.percentile(vals, [25, 75])
    return float(lo), float(hi)


def group(rows: list[dict], key) -> dict:
    out = defaultdict(list)
    for r in rows:
        out[key(r)].append(r)
    return out


def kb(x, _pos=None):
    if x >= 1e9:
        return f"{x / 1e9:.1f}"
    if x >= 1e6:
        return f"{x / 1e6:.0f}"
    if x >= 1e3:
        return f"{x / 1e3:.0f}"
    return f"{x:.0f}"


# --------------------------------------------------------------------------- #
#                                   figures                                   #
# --------------------------------------------------------------------------- #
def fig_selectivity(rows: list[dict], arena: str, field: str, ylabel: str,
                    fname: str, logy: bool = False, plans: list[str] | None = None,
                    title: str = "") -> None:
    sel_rows = [r for r in rows if r.get("arena") == arena
                and r.get("predicate") == "global"]
    g = group(sel_rows, lambda r: (r["plan"], r["selectivity"]))
    plans = plans or sorted({r["plan"] for r in sel_rows})
    fig, ax = plt.subplots(figsize=(3.4, 2.25))
    for plan in plans:
        xs, ys, los, his = [], [], [], []
        for s in [0.1, 0.3, 0.5, 0.7, 1.0]:
            rs = g.get((plan, s), [])
            if not rs:
                continue
            xs.append(s * 100)
            ys.append(med(rs, field))
            lo, hi = iqr(rs, field)
            los.append(lo)
            his.append(hi)
        if not xs:
            continue
        ys = np.asarray(ys)
        ax.plot(xs, ys, STYLE.get(plan, "-"), color=C.get(plan, "k"),
                marker=MARKER.get(plan, "o"), label=LABEL.get(plan, plan))
        if field in ("wall_s", "peak_rss_bytes"):
            lo = np.asarray(los)
            hi = np.asarray(his)
            if np.all(np.isfinite(lo)):
                ax.fill_between(xs, lo, hi, color=C.get(plan, "k"), alpha=0.12,
                                linewidth=0)
    ax.set_xlabel("Filter selectivity (% of rows retained)")
    ax.set_ylabel(ylabel)
    ax.set_xticks([10, 30, 50, 70, 100])
    if logy:
        ax.set_yscale("log")
    if ylabel.startswith("Shuffle"):
        ax.yaxis.set_major_formatter(FuncFormatter(kb))
        ax.set_ylabel("Shuffle volume (MB)")
    ax.grid(True, axis="y")
    if title:
        ax.set_title(title, pad=3)
    ax.legend(loc="best", handlelength=1.6, borderaxespad=0.2)
    fig.savefig(FIG / fname)
    plt.close(fig)


def fig_exchange_bytes(rows: list[dict]) -> None:
    """Structural result: bytes moved by the exchange, all engines, both predicates."""
    fig, axes = plt.subplots(1, 2, figsize=(7.0, 2.35), sharey=False)
    for ax, pred, title in zip(axes, ("global", "adaptive"),
                               ("(a) pushable predicate", "(b) non-pushable predicate")):
        subset = [r for r in rows if r.get("arena") == "images_x32"
                  and r.get("predicate") == pred]
        g = group(subset, lambda r: (r["plan"], r["selectivity"]))
        plans = ["baseline", "filter_first", "pointer_first",
                 "daft-pushdown", "daft-opaque", "ray-postfilter", "ray-prefilter", "dask"]
        for plan in plans:
            if plan.startswith("ray-pre") and pred != "global":
                continue
            xs, ys = [], []
            for s in [0.1, 0.3, 0.5, 0.7, 1.0]:
                rs = g.get((plan, s), [])
                if not rs or not any(r.get("status") == "ok" for r in rs):
                    continue
                xs.append(s * 100)
                ys.append(med(rs, "shuffled_bytes"))
            if not xs:
                continue
            ax.plot(xs, np.asarray(ys) / 1e6, STYLE.get(plan, "-"),
                    color=C.get(plan, "k"), marker=MARKER.get(plan, "o"),
                    label=LABEL.get(plan, plan))
        ax.set_title(title, pad=3)
        ax.set_xlabel("Selectivity (%)")
        ax.set_xticks([10, 30, 50, 70, 100])
        ax.grid(True, axis="y")
    axes[0].set_ylabel("Exchange volume (MB)")
    axes[0].legend(loc="upper left", ncol=1, handlelength=1.5,
                   borderaxespad=0.2, fontsize=6)
    fig.savefig(FIG / "fig_exchange_bytes.pdf")
    plt.close(fig)


def fig_memory_ladder(rows: list[dict]) -> None:
    """Memory-pressure ladder: 0.5 selectivity, growing payload."""
    order = ["images", "images_x2", "images_x4", "images_x8", "images_x16", "images_x32"]
    labels = {"images": "0.03", "images_x2": "0.07", "images_x4": "0.13",
              "images_x8": "0.27", "images_x16": "0.53", "images_x32": "1.06"}
    fig, ax = plt.subplots(figsize=(3.4, 2.3))
    plans = ["pointer_first", "baseline", "daft-opaque", "ray-postfilter", "dask"]
    for plan in plans:
        xs, ys, failed = [], [], []
        for i, arena in enumerate(order):
            rs = [r for r in rows if r["plan"] == plan and r.get("arena") == arena]
            if not rs:
                continue
            if any(r.get("status") == "ok" for r in rs):
                xs.append(i)
                ys.append(med(rs, "peak_rss_bytes") / 1e6)
            else:
                failed.append(i)
        if not xs:
            continue
        ax.plot(xs, ys, STYLE.get(plan, "-"), color=C.get(plan, "k"),
                marker=MARKER.get(plan, "o"), label=LABEL.get(plan, plan))
        for i in failed:
            ax.plot(i, 60, "x", color=C.get(plan, "k"), markersize=5,
                    label=None)
    ax.axhline(3850, color="0.35", linestyle=":", linewidth=0.7)
    ax.text(0.15, 3600, "node memory limit (3.85 GB)", fontsize=6, color="0.35")
    ax.set_xticks(range(len(order)))
    ax.set_xticklabels([labels[o] for o in order])
    ax.set_xlabel("Payload volume (GB)")
    ax.set_ylabel("Peak RSS, process tree (GB)")
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, p: f"{v/1000:.0f}"))
    ax.set_ylim(0, 4300)
    ax.grid(True, axis="y")
    ax.legend(loc="upper left", handlelength=1.6, fontsize=6)
    fig.savefig(FIG / "fig_memory_ladder.pdf")
    plt.close(fig)


def fig_ablation(rows: list[dict]) -> None:
    """Mechanism isolation: eager vs late, push-down vs pointer-only."""
    subset = [r for r in rows if r.get("predicate") == "global"
              and r.get("arena") in ("images", "images_x32")]
    fig, axes = plt.subplots(1, 2, figsize=(7.0, 2.2))
    for ax, arena, title in zip(axes, ("images", "images_x32"),
                                ("(a) 33 MB payload", "(b) 1.06 GB payload")):
        plans = ["baseline", "filter_first", "pointer_first_eager", "pointer_first"]
        data = [r for r in subset if r["arena"] == arena]
        g = group(data, lambda r: (r["plan"], r["selectivity"]))
        width = 0.2
        xs = np.arange(2)  # sel 0.1, 0.5
        for i, plan in enumerate(plans):
            ys = []
            for s in (0.1, 0.5):
                rs = g.get((plan, s), [])
                ys.append(med(rs, "wall_s") if rs else np.nan)
            ax.bar(xs + (i - 1.5) * width, ys, width * 0.92, color=C[plan],
                   label=LABEL[plan], edgecolor="white", linewidth=0.4)
        ax.set_xticks(xs)
        ax.set_xticklabels(["10%", "50%"])
        ax.set_xlabel("Selectivity")
        ax.set_title(title, pad=3)
        ax.grid(True, axis="y")
    axes[0].set_ylabel("End-to-end time (s)")
    axes[1].legend(loc="upper right", handlelength=1.2, fontsize=6)
    fig.savefig(FIG / "fig_ablation.pdf")
    plt.close(fig)


def fig_partitions(rows: list[dict]) -> None:
    data = [r for r in rows if r.get("predicate") == "global"
            and r.get("arena") == "images"]
    fig, ax = plt.subplots(figsize=(3.4, 2.1))
    g = group(data, lambda r: (r["plan"], r["partitions"]))
    for plan in ("baseline", "pointer_first"):
        xs, ys = [], []
        for p in (2, 4, 8, 16):
            rs = g.get((plan, p), [])
            if not rs:
                continue
            xs.append(p)
            ys.append(med(rs, "pad") if False else med(rs, "wall_s"))
        ax.plot(xs, ys, STYLE[plan], color=C[plan], marker=MARKER[plan],
                label=LABEL[plan])
    ax.set_xscale("log", base=2)
    ax.set_xticks([2, 4, 8, 16])
    ax.set_xticklabels(["2", "4", "8", "16"])
    ax.set_xlabel("Reduce partitions")
    ax.set_ylabel("End-to-end time (s)")
    ax.grid(True, axis="y")
    ax.legend(loc="best", handlelength=1.6)
    fig.savefig(FIG / "fig_partitions.pdf")
    plt.close(fig)


def fig_modalities(rows: list[dict]) -> None:
    """Per-modality benefit at 10% selectivity, normalised to baseline."""
    subset = [r for r in rows if r.get("_src") == "modalities"
              and r.get("selectivity") == 0.1]
    arenas = ["images_r64", "images_r256", "images", "images_webp",
              "audio", "audio_flac", "video"]
    names = {"images_r64": "JPEG 64px", "images_r256": "JPEG 256px",
             "images": "JPEG 640px", "images_webp": "WebP",
             "audio": "WAV", "audio_flac": "FLAC", "video": "MP4"}
    fig, ax = plt.subplots(figsize=(3.4, 2.2))
    width = 0.36
    xs = np.arange(len(arenas))
    for i, (plan, colour) in enumerate((("baseline", C["baseline"]),
                                        ("pointer_first", C["pointer_first"]))):
        ys = []
        for arena in arenas:
            rs = [r for r in subset if r.get("arena") == arena and r["plan"] == plan]
            ys.append(med(rs, "wall_s") if rs else np.nan)
        ax.bar(xs + (i - 0.5) * width, ys, width * 0.9, color=colour,
               label=LABEL[plan], edgecolor="white", linewidth=0.4)
    ax.set_xticks(xs)
    ax.set_xticklabels([names[a] for a in arenas], rotation=30, ha="right")
    ax.set_ylabel("End-to-end time at 10% (s)")
    ax.grid(True, axis="y")
    ax.legend(loc="upper right", handlelength=1.2)
    fig.savefig(FIG / "fig_modalities.pdf")
    plt.close(fig)


def fig_blobsize(rows: list[dict]) -> None:
    """Benefit vs payload size (re-encoded COCO at three resolutions)."""
    order = ["images_r64", "images_r256", "images"]
    names = {"images_r64": "1.7 KB", "images_r256": "12 KB", "images": "156 KB"}
    fig, ax = plt.subplots(figsize=(3.4, 2.1))
    for sel, marker in ((0.1, "o"), (0.5, "s")):
        xs, ys = [], []
        for arena in order:
            rs = [r for r in rows if r.get("_src") == "blobsize"
                  and r.get("arena") == arena and r.get("selectivity") == sel]
            b = med([r for r in rs if r["plan"] == "baseline"], "wall_s")
            p = med([r for r in rs if r["plan"] == "pointer_first"], "wall_s")
            if np.isfinite(b) and np.isfinite(p) and p > 0:
                xs.append(names[arena])
                ys.append(b / p)
        ax.plot(range(len(xs)), ys, "-", marker=marker,
                label=f"selectivity {int(sel*100)}%", color=C["pointer_first"])
    ax.set_xticks(range(len(order)))
    ax.set_xticklabels([names[a] for a in order])
    ax.set_xlabel("Median payload size")
    ax.set_ylabel("Speed-up vs baseline")
    ax.grid(True, axis="y")
    ax.legend(loc="upper left", handlelength=1.6)
    fig.savefig(FIG / "fig_blobsize.pdf")
    plt.close(fig)


def fig_scale(rows: list[dict]) -> None:
    fig, ax = plt.subplots(figsize=(3.4, 2.1))
    for plan in ("baseline", "pointer_first"):
        xs, ys = [], []
        for reps, label in ((1, 200), (4, 800), (16, 3200), (32, 6400)):
            rs = [r for r in rows if r.get("_src") == "scale"
                  and r["plan"] == plan and r.get("selectivity") == 0.1]
            # rows are identified by repetitions in the raw record
            rs = [r for r in rs if r.get("repetitions") == reps]
            if not rs:
                continue
            xs.append(label)
            ys.append(med(rs, "wall_s"))
        if xs:
            ax.plot(range(len(xs)), ys, STYLE[plan], color=C[plan],
                    marker=MARKER[plan], label=LABEL[plan])
            ax.set_xticks(range(len(xs)))
            ax.set_xticklabels([str(x) for x in xs])
    ax.set_xlabel("Rows processed (replayed)")
    ax.set_ylabel("End-to-end time at 10% (s)")
    ax.grid(True, axis="y")
    ax.legend(loc="upper left", handlelength=1.6)
    fig.savefig(FIG / "fig_scale.pdf")
    plt.close(fig)


def fig_architecture() -> None:
    """Hand-drawn data-flow schematic (vector), no external assets."""
    fig, ax = plt.subplots(figsize=(7.0, 2.5))
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 34)
    ax.axis("off")

    def box(x, y, w, h, text, fc="#eef2f7", ec="0.45", fs=6.4, bold=False):
        ax.add_patch(plt.Rectangle((x, y), w, h, fc=fc, ec=ec, lw=0.7, zorder=2))
        ax.text(x + w / 2, y + h / 2, text, ha="center", va="center",
                fontsize=fs, zorder=3,
                fontweight="bold" if bold else "normal")

    def arrow(x1, y1, x2, y2, text="", style="-|>", color="0.25", dy=1.2):
        ax.annotate("", xy=(x2, y2), xytext=(x1, y1), zorder=1,
                    arrowprops=dict(arrowstyle=style, lw=0.8, color=color,
                                    shrinkA=0, shrinkB=0))
        if text:
            ax.text((x1 + x2) / 2, (y1 + y2) / 2 + dy, text, ha="center",
                    fontsize=5.8, color=color, style="italic")

    ax.text(25, 32, "(a) Baseline shuffle", ha="center", fontsize=7.5,
            fontweight="bold")
    ax.text(75, 32, "(b) Pointer-first shuffle", ha="center", fontsize=7.5,
            fontweight="bold")
    # baseline row
    box(2, 18, 12, 8, "Map\nemit row")
    box(18, 18, 14, 8, "Exchange\n(write payload)", fc="#fdeceb")
    box(36, 18, 14, 8, "Reduce\nmaterialise\nwhole partition", fc="#fdeceb")
    box(54, 18, 12, 8, "Filter\n(10%)")
    arrow(14, 22, 18, 22, "payload")
    arrow(32, 22, 36, 22, "payload", color="#c0392b")
    arrow(50, 22, 54, 22)
    ax.text(60, 15.2, "~90% discarded\nafter being moved", fontsize=5.8,
            color="#c0392b", ha="left")
    # pointer-first row
    box(2, 3, 12, 8, "Map\nemit ptr")
    box(18, 3, 14, 8, "Exchange\n(pointer only)", fc="#e8f6ef")
    box(36, 3, 14, 8, "Filter on\nmetadata")
    box(54, 3, 12, 8, "Materialise\nsurvivors", fc="#e8f6ef")
    box(70, 3, 14, 8, "UDF / decode")
    box(70, 18, 14, 8, "Blob arena\n(global ptr + refcount)", fc="#eef2f7")
    arrow(14, 7, 18, 7, "24 B")
    arrow(32, 7, 36, 7, "24 B")
    arrow(50, 7, 54, 7, "~10%")
    arrow(66, 7, 70, 7)
    ax.annotate("", xy=(76, 11), xytext=(76, 18), zorder=1,
                arrowprops=dict(arrowstyle="-|>", lw=0.8, color="#1e8449",
                                linestyle="--"))
    ax.text(77, 14.2, "late\ndereference", fontsize=5.8, color="#1e8449")
    ax.annotate("", xy=(36, 11.5), xytext=(36, 18), zorder=1,
                arrowprops=dict(arrowstyle="-|>", lw=0.7, color="0.4",
                                linestyle=":"))
    ax.text(36.6, 14.5, "refcount\nrelease", fontsize=5.6, color="0.35")
    ax.annotate("", xy=(54, 11.5), xytext=(54, 18), zorder=1,
                arrowprops=dict(arrowstyle="-|>", lw=0.8, color="#1e8449",
                                linestyle="--"))
    fig.savefig(FIG / "fig_architecture.pdf")
    plt.close(fig)


# --------------------------------------------------------------------------- #
#                                   tables                                    #
# --------------------------------------------------------------------------- #
def latex_row(cells: list[str]) -> str:
    return " & ".join(cells) + r" \\"


def fmt_bytes(x: float) -> str:
    if not np.isfinite(x):
        return "--"
    if x >= 1e9:
        return f"{x/1e9:.2f} GB"
    if x >= 1e6:
        return f"{x/1e6:.1f} MB"
    if x >= 1e3:
        return f"{x/1e3:.1f} KB"
    return f"{x:.0f} B"


def fmt_s(x: float) -> str:
    return "--" if not np.isfinite(x) else f"{x:.2f}"


def table_main(rows: list[dict]) -> dict:
    """Table 2: main results at 10% and 50% selectivity, both predicates."""
    data = [r for r in rows if r.get("_src") in ("main", "large")]
    out = {}
    for pred in ("global", "adaptive"):
        for arena in ("images", "images_x32"):
            key = f"{pred}|{arena}"
            out[key] = []
            for plan in ("baseline", "filter_first", "pointer_first_eager",
                         "pointer_first", "daft-pushdown", "daft-opaque",
                         "ray-postfilter", "dask"):
                for sel in (0.1, 0.5):
                    rs = [r for r in data if r["plan"] == plan
                          and r.get("predicate") == pred
                          and r.get("arena") == arena
                          and r.get("selectivity") == sel]
                    if not rs:
                        continue
                    failed = all(r.get("status") != "ok" for r in rs)
                    out[key].append({
                        "plan": plan, "sel": sel,
                        "wall": None if failed else med(rs, "wall_s"),
                        "rss": None if failed else med(rs, "peak_rss_bytes"),
                        "exch": None if failed else med(rs, "shuffled_bytes"),
                        "n": len(rs), "failed": failed,
                    })
    return out


def main() -> None:
    FIG.mkdir(parents=True, exist_ok=True)
    TAB.mkdir(parents=True, exist_ok=True)
    rows = load("main", "large", "memory", "modalities", "scale", "ablations",
                "partitions", "blobsize", "coldstart")
    print(f"{len(rows)} raw runs")

    fig_architecture()
    for arena in ("images", "images_x32"):
        fig_selectivity([r for r in rows if r.get("predicate") == "global"],
                        arena, "wall_s", "End-to-end time (s)",
                        f"fig_time_{'small' if arena == 'images' else 'large'}.pdf",
                        logy=True)
        fig_selectivity([r for r in rows if r.get("predicate") == "global"],
                        arena, "shuffled_bytes", "Shuffle volume (MB)",
                        f"fig_shuffle_{'small' if arena == 'images' else 'large'}.pdf",
                        logy=True)
        fig_selectivity([r for r in rows if r.get("predicate") == "adaptive"],
                        arena, "wall_s", "End-to-end time (s)",
                        f"fig_time_adaptive_{'small' if arena == 'images' else 'large'}.pdf",
                        logy=True)
        fig_selectivity([r for r in rows if r.get("predicate") == "adaptive"],
                        arena, "peak_rss_bytes", "Peak RSS (MB)",
                        f"fig_mem_adaptive_{'small' if arena == 'images' else 'large'}.pdf")
    fig_exchange_bytes(rows)
    fig_memory_ladder(rows)
    fig_ablation(rows)
    fig_partitions(rows)
    fig_modalities(rows)
    fig_blobsize(rows)
    fig_scale(rows)

    table = table_main(rows)
    (TAB / "table_main.json").write_text(json.dumps(table, indent=2))
    print("figures + table_main.json written")

    # render the LaTeX body of the main table (paper imports it verbatim)
    lines = []
    for key, entries in table.items():
        pred, arena = key.split("|")
        lines.append(f"% ---- predicate={pred} arena={arena} ----")
        lines.append(latex_row(["Plan", "Sel.", "Time (s)", "Peak RSS",
                                "Exchange volume", "Status"]))
        for e in entries:
            lines.append(latex_row([
                LABEL.get(e["plan"], e["plan"]), f"{int(e['sel']*100)}\\%",
                fmt_s(e["wall"]) if not e["failed"] else "--",
                fmt_bytes(e["rss"]) if not e["failed"] else "--",
                fmt_bytes(e["exch"]) if not e["failed"] else "--",
                "OOM" if e["failed"] else "ok"]))
        lines.append("")
    (TAB / "table_main.tex").write_text("\n".join(lines))
    print("table_main.tex written")


if __name__ == "__main__":
    main()
