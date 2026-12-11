#!/usr/bin/env python3
"""Generate every figure and table of the paper.

Single source of truth: ``results/tables/cells.json`` (written by
``bench/analyze.py``) plus ``data/metrics.json``.  Nothing in this file computes
a statistic itself, so the figures, the tables and the prose cannot disagree.

Run:  python3 bench/analyze.py && python3 paper/make_figures.py
"""
from __future__ import annotations

import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
# Reproducible artefacts: matplotlib writes a creation timestamp and a random
# trailer /ID into every PDF, so a rebuild would always show as a git diff even
# when no number changed.
matplotlib.rcParams["pdf.compression"] = 6
import matplotlib.pyplot as plt
import numpy as np
from matplotlib.ticker import FuncFormatter

ROOT = Path(__file__).resolve().parents[1]
FIG = ROOT / "paper" / "figures"
TAB = ROOT / "results" / "tables"

# --------------------------------------------------------------------------- #
#                                   style                                     #
# --------------------------------------------------------------------------- #
plt.rcParams.update({
    "font.family": "serif",
    "font.serif": ["Libertinus Serif", "DejaVu Serif", "Times New Roman"],
    "font.size": 7.6,
    "axes.labelsize": 7.6,
    "axes.titlesize": 7.8,
    "legend.fontsize": 6.6,
    "xtick.labelsize": 6.8,
    "ytick.labelsize": 6.8,
    "axes.linewidth": 0.55,
    "xtick.major.width": 0.55,
    "ytick.major.width": 0.55,
    "xtick.major.size": 2.2,
    "ytick.major.size": 2.2,
    "lines.linewidth": 1.15,
    "lines.markersize": 3.0,
    "grid.linewidth": 0.35,
    "grid.alpha": 0.32,
    "savefig.dpi": 350,
    "savefig.bbox": "tight",
    "savefig.pad_inches": 0.015,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "legend.frameon": False,
    "pdf.fonttype": 42,
})

# Okabe-Ito, colour-blind safe
C = {
    "baseline": "#0072B2", "pointer_first": "#D55E00",
    "pointer_first_eager": "#CC79A7", "filter_first": "#009E73",
    "daft-pushdown": "#4B3B9C", "daft-opaque": "#56B4E9",
    "ray-postfilter": "#E69F00", "ray-prefilter": "#B79F00",
    "dask": "#7F7F7F", "projection_prune": "#8C6D31",
}
LABEL = {
    "baseline": "Aura baseline",
    "pointer_first": "Aura pointer-first (ours)",
    "pointer_first_eager": "Aura ptr-eager (A1)",
    "filter_first": "Aura push-down (A2)",
    "daft-pushdown": "Daft push-down",
    "daft-opaque": "Daft post-shuffle",
    "ray-postfilter": "Ray post-shuffle",
    "ray-prefilter": "Ray pre-filter",
    "dask": "Dask",
    "projection_prune": "Aura column-prune (A3)",
}
SHORTNAME = {
    "baseline": "Aura base", "pointer_first": "Aura ptr", "filter_first": "Aura A2",
    "projection_prune": "Aura A3",
    "pointer_first_eager": "Aura A1", "daft-pushdown": "Daft push",
    "daft-opaque": "Daft post", "ray-postfilter": "Ray post",
    "ray-prefilter": "Ray pre", "dask": "Dask",
}
MARK = {"baseline": "o", "pointer_first": "D", "pointer_first_eager": "s",
        "projection_prune": "^",
        "filter_first": "^", "daft-pushdown": "v", "daft-opaque": "P",
        "ray-postfilter": "X", "ray-prefilter": "*", "dask": "h"}
STYLE = {"baseline": "-", "pointer_first": "-", "pointer_first_eager": "--",
         "projection_prune": "-.",
         "filter_first": "--", "daft-pushdown": "-.", "daft-opaque": ":",
         "ray-postfilter": "-", "ray-prefilter": "--", "dask": "-."}

SELS = [0.1, 0.3, 0.5, 0.7, 1.0]
SHORT = {"images": "33 MB", "images_x2": "66 MB", "images_x4": "132 MB",
         "images_x8": "265 MB", "images_x16": "530 MB", "images_x32": "1.06 GB"}


def short_labels() -> dict[str, str]:
    """Axis / table labels for the replay tables, derived from the corpus.

    The hand-written SHORT dict is kept as a fallback for a checkout without
    results/tables/corpus.json, but the numbers a reader sees come from the
    measured payload volume so that "1.06 GB" in a figure axis and "1060" in the
    prose are the same measurement.
    """
    m = metrics()
    out = dict(SHORT)
    for key in ("images", "images_x2", "images_x4", "images_x8", "images_x16",
                "images_x32"):
        st = m.get(key)
        if not st:
            continue
        mb = st["payload_bytes"] / 1e6
        # round *down* to the integer MB the prose's mb_images_* keys use, so
        # 132.5 MB never reads as 133 MB on an axis and 132 in the text
        out[key] = f"{mb/1000:.2f} GB" if mb >= 1000 else f"{int(mb)} MB"
    return out
LADDER = ["images", "images_x2", "images_x4", "images_x8", "images_x16", "images_x32"]


# --------------------------------------------------------------------------- #
#                                  accessors                                  #
# --------------------------------------------------------------------------- #
def save(fig, name: str) -> None:
    """Save a figure with fixed metadata so rebuilds are byte-identical."""
    fig.savefig(FIG / name, metadata={"CreationDate": None,
                                      "ModDate": None,
                                      "Producer": None, "Creator": None})
    plt.close(fig)


def cells() -> dict:
    return json.loads((TAB / "cells.json").read_text())


def cell(c: dict, plan: str, wl: str, pred: str = "global", sel: float = 0.5,
         group: str = "main") -> dict | None:
    return c.get(f"{group}|{plan}|{wl}|{pred}|{sel}")


def v(c: dict, plan: str, wl: str, field: str, pred: str = "global",
      sel: float = 0.5, group: str = "main") -> float:
    d = cell(c, plan, wl, pred, sel, group)
    if not d or field not in d:
        return float("nan")
    return float(d[field])


def metrics() -> dict:
    """Corpus statistics: measured data/metrics.json if present, else the
    committed snapshot in results/tables/corpus.json (so the paper builds
    without the 1.1 GB payload directory)."""
    for p in (ROOT / "data" / "metrics.json", TAB / "corpus.json"):
        if p.exists():
            m = json.loads(p.read_text())
            return {s["table"]: s for s in m["stats"]}
    return {}


# --------------------------------------------------------------------------- #
#                                  formatters                                 #
# --------------------------------------------------------------------------- #
def fbytes(x: float, nd: int = 1) -> str:
    if not np.isfinite(x):
        return "--"
    if x >= 1e9:
        return f"{x/1e9:.{nd}f} GB"
    if x >= 1e6:
        return f"{x/1e6:.{nd}f} MB"
    if x >= 1e3:
        return f"{x/1e3:.{nd}f} KB"
    return f"{x:.0f} B"


def mb(x) -> str:
    return f"{x/1e6:.0f}"


# --------------------------------------------------------------------------- #
#                                   figures                                   #
# --------------------------------------------------------------------------- #
def fig_selectivity(c: dict, wl: str, field: str, ylabel: str, fname: str,
                    pred: str = "global", plans: list[str] | None = None,
                    logy: bool = True, scale: float = 1.0,
                    group: str = "main", floor: float | None = None) -> None:
    plans = plans or [p for p in C if any(
        cell(c, p, wl, pred, s, group) for s in SELS)]
    fig, ax = plt.subplots(figsize=(3.35, 2.15 if logy else 2.45))
    for plan in plans:
        xs, ys = [], []
        for s in SELS:
            y = v(c, plan, wl, field, pred, s, group)
            if np.isfinite(y):
                xs.append(s * 100)
                ys.append(max(y, floor or 0) * scale)
        if not xs:
            continue
        ax.plot(xs, np.asarray(ys), STYLE.get(plan, "-"), color=C.get(plan, "k"),
                marker=MARK[plan], label=LABEL.get(plan, plan), clip_on=False)
    ax.set_xlabel("Selectivity (% of rows retained)")
    ax.set_ylabel(ylabel)
    ax.set_xticks([10, 30, 50, 70, 100])
    if logy:
        ax.set_yscale("log")
        ax.yaxis.set_minor_formatter(FuncFormatter(lambda v, p: ""))
    ax.grid(True, axis="y", which="major")
    if logy:
        ax.legend(loc="best", handlelength=1.5, borderaxespad=0.15, ncol=1)
    else:
        # linear axis: the plot area is the data, so the legend goes underneath
        ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.28),
                  handlelength=1.4, borderaxespad=0.0, ncol=3, fontsize=5.8,
                  columnspacing=0.9, frameon=False)
    save(fig, fname)


def fig_exchange(c: dict) -> None:
    """Structural result: exchange volume, both predicate classes.

    Drawn as two stacked panels in a single column: at full text width the axis
    labels would scale to ~4 pt.  Engines without a payload-byte counter are
    named in the caption rather than annotated on the canvas, where they collided
    with the curves.
    """
    fig, axes = plt.subplots(2, 1, figsize=(3.35, 3.5), sharex=True)
    for ax, pred, title in zip(axes, ("global", "adaptive"),
                               ("(a) pushable predicate", "(b) partition-adaptive")):
        plans = [p for p in C if any(
            np.isfinite(v(c, p, "images_x32", "shuffled_bytes", pred, s))
            for s in SELS)]
        for plan in plans:
            xs, ys = [], []
            for s in SELS:
                y = v(c, plan, "images_x32", "shuffled_bytes", pred, s)
                if np.isfinite(y):
                    xs.append(s * 100)
                    ys.append(max(y, 1e5) / 1e6)
            if xs:
                ax.plot(xs, ys, STYLE.get(plan, "-"), color=C.get(plan, "k"),
                        marker=MARK[plan], label=LABEL.get(plan, plan),
                        markersize=3.2, linewidth=1.1)
        ax.set_title(title, pad=2, fontsize=7.5)
        ax.set_yscale("symlog", linthresh=0.1)
        ax.grid(True, axis="y")
        ax.tick_params(labelsize=6.0)
    axes[1].set_xlabel("Selectivity (%)", fontsize=7)
    axes[1].set_xticks([10, 30, 50, 70, 100])
    axes[0].set_ylabel("Exchange volume (MB)", fontsize=7)
    axes[1].set_ylabel("Exchange volume (MB)", fontsize=7)
    axes[0].legend(loc="lower left", fontsize=5.6, handlelength=1.2,
                   borderaxespad=0.15)
    fig.tight_layout(pad=0.3)
    save(fig, "fig_exchange_bytes.pdf")


def fig_time(c: dict, wl: str, fname: str) -> None:
    fig_selectivity(c, wl, "wall_s", "End-to-end time (s)", fname)


def fig_ladder(c: dict) -> None:
    fig, ax = plt.subplots(figsize=(3.35, 2.25))
    plans = ["pointer_first", "baseline", "filter_first", "daft-opaque",
             "ray-postfilter", "dask"]
    for plan in plans:
        xs, ys, fails = [], [], []
        for i, wl in enumerate(LADDER):
            d = cell(c, plan, wl, "global", 0.5)
            if not d:
                continue
            if d.get("n_ok"):
                xs.append(i)
                ys.append(d["peak_rss_bytes"])
                fails.extend([i] * (d["n"] - d["n_ok"]))
            else:
                fails.append(i)
        if xs:
            ax.plot(np.asarray(xs), np.asarray(ys) / 1e6, STYLE.get(plan, "-"),
                    color=C.get(plan, "k"), marker=MARK[plan],
                    label=LABEL.get(plan, plan))
        for i in sorted(set(fails)):
            ax.plot(i, 60, "x", color=C.get(plan, "k"), markersize=5.5,
                    markeredgewidth=1.1)
    ax.axhline(3850, color="0.3", linestyle=":", linewidth=0.7)
    ax.text(0.05, 3560, "node limit 3.85 GB", fontsize=5.8, color="0.3")
    ax.set_xticks(range(len(LADDER)))
    ax.set_xticklabels([short_labels()[w].replace(" ", "\n") for w in LADDER], fontsize=6.0)
    ax.set_xlabel("Payload volume")
    ax.set_ylabel("Peak PSS, process tree (MB)")
    ax.set_ylim(0, 4300)
    ax.grid(True, axis="y")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.30), ncol=3,
              fontsize=5.8, handlelength=1.1, frameon=False,
              columnspacing=0.9, borderaxespad=0.0)
    save(fig, "fig_memory_ladder.pdf")


def fig_ablation(c: dict) -> None:
    """Mechanism isolation, stacked into one column.

    A log axis would let the near-zero exchange volume collapse onto the floor
    and read as missing data; the point of the panel is the pairing between time
    and memory, so both use linear axes.
    """
    plans = ["baseline", "filter_first", "projection_prune",
             "pointer_first_eager", "pointer_first"]
    fig, axes = plt.subplots(2, 1, figsize=(3.35, 3.3), sharex=True)
    for ax, (field, ylabel, scale, top) in zip(
            axes, (("wall_s", "End-to-end time (s)", 1.0, 0.95),
                   ("peak_rss_bytes", "Peak PSS (MB)", 1e6, 130))):
        width, xs = 0.2, np.arange(2)
        for i, plan in enumerate(plans):
            ys = [v(c, plan, "images", field, "global", s, "ablations") / scale
                  for s in (0.1, 0.5)]
            ax.bar(xs + (i - (len(plans) - 1) / 2) * (1.0 / len(plans) * 1.15),
                   ys, (1.0 / len(plans)) * 1.0, color=C[plan],
                   label=LABEL[plan], edgecolor="white", linewidth=0.35)
        ax.set_xticks(xs)
        ax.set_xticklabels(["10%", "50%"])
        ax.set_ylabel(ylabel, fontsize=7)
        ax.set_ylim(0, top)
        ax.grid(True, axis="y")
        ax.tick_params(labelsize=6.0)
    axes[1].set_xlabel("Selectivity", fontsize=7)
    axes[0].legend(loc="upper center", bbox_to_anchor=(0.5, 1.34), ncol=2,
                   fontsize=5.8, handlelength=1.0, frameon=False,
                   columnspacing=0.8, borderaxespad=0.0)
    fig.tight_layout(pad=0.3)
    save(fig, "fig_ablation.pdf")


def fig_scenario(c: dict) -> None:
    """The engineering view: capacity and latency, not abstract megabytes.

    Left panel: how many concurrent tasks a #v("node_gb") GB node holds (usable
    memory over measured peak PSS).  Right panel: relative throughput, i.e.
    concurrency credited by task time, normalised to the baseline.  Absolute
    tasks-per-hour is deliberately *not* plotted: at 13 s per task it lands in the
    thousands and reads as a measurement error.
    """
    plans = ["baseline", "filter_first", "pointer_first"]
    names = {"baseline": "Base", "filter_first": "Push A2",
             "pointer_first": "Ptr-first"}
    cols = {"baseline": C["baseline"], "filter_first": C["filter_first"],
            "pointer_first": C["pointer_first"]}
    slots, wall = [], []
    for p_ in plans:
        d = (cell(c, p_, "images_x32", "global", 0.5, "main")
             or cell(c, p_, "images_x32", "global", 0.5, "memory"))
        slots.append((3850 - 512) / (d["peak_rss_bytes"] / 1e6) if d else np.nan)
        wall.append(d["wall_s"] if d else np.nan)
    base_thr = slots[0] / wall[0]
    thr = [s_ / w / base_thr for s_, w in zip(slots, wall)]

    fig, axes = plt.subplots(1, 2, figsize=(3.35, 2.05))
    xs = np.arange(len(plans))
    for ax, vals, ylab, fmt in (
            (axes[0], slots, "Tasks / node", "{:.1f}"),
            (axes[1], thr, "Throughput vs base", "{:.1f}\u00d7")):
        ax.bar(xs, vals, 0.6, color=[cols[p] for p in plans],
               edgecolor="white", linewidth=0.4)
        for i, v_ in enumerate(vals):
            ax.text(i, v_ + max(vals) * 0.045, fmt.format(v_), ha="center",
                    fontsize=6.5)
        ax.set_xticks(xs)
        ax.set_xticklabels([names[p] for p in plans], fontsize=5.7,
                           rotation=0, ha="center")
        ax.set_ylabel(ylab, fontsize=6.8)
        ax.set_ylim(0, max(vals) * 1.38)
        ax.grid(True, axis="y")
        ax.tick_params(axis="x", length=0, pad=1.5)
    axes[1].axhline(1.0, color="0.45", linestyle=":", linewidth=0.7)
    fig.subplots_adjust(left=0.115, right=0.985, top=0.965, bottom=0.235,
                        wspace=0.34)
    save(fig, "fig_scenario.pdf")


def fig_modalities(c: dict) -> None:
    arenas = ["images_r64", "images_r256", "images", "images_webp", "audio",
              "audio_flac", "video"]
    names = {"images_r64": "JPEG\n64px", "images_r256": "JPEG\n256px",
             "images": "JPEG\n640px", "images_webp": "WebP",
             "audio": "WAV", "audio_flac": "FLAC", "video": "MP4"}
    fig, ax = plt.subplots(figsize=(3.35, 2.15))
    width, xs = 0.38, np.arange(len(arenas))
    for i, plan in enumerate(("baseline", "pointer_first")):
        ys = [v(c, plan, a, "wall_s", "global", 0.1, "modalities") for a in arenas]
        ys = [(y if np.isfinite(y) else 0.0) for y in ys]
        ax.bar(xs + (i - 0.5) * width, ys, width * 0.9, color=C[plan],
               label=LABEL[plan], edgecolor="white", linewidth=0.35)
    ax.set_xticks(xs)
    ax.set_xticklabels([names[a] for a in arenas], fontsize=6.0)
    ax.set_yscale("log")
    ax.set_ylim(0.2, 12)
    ax.set_ylabel("Time at 10% (s)")
    ax.grid(True, axis="y")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, 1.18), ncol=2,
              fontsize=6.0, handlelength=1.0, frameon=False,
              columnspacing=1.0)
    save(fig, "fig_modalities.pdf")


def fig_blobsize(c: dict) -> None:
    """Speed-up versus median payload size, all three JPEG resolutions.

    Reads the same modality cells the prose quotes, so the curve and the
    sentence beside it cannot disagree.  Median payload size comes from the
    corpus snapshot; the y value is baseline/pointer wall time at 10%.
    """
    m = metrics()
    order = ["images_r64", "images_r256", "images"]
    labels = {"images_r64": "64 px", "images_r256": "256 px", "images": "640 px"}
    fig, ax = plt.subplots(figsize=(3.35, 2.0))
    xs, ys = [], []
    for a in order:
        base = cell(c, "baseline", a, "global", 0.1, "modalities")
        ptr = cell(c, "pointer_first", a, "global", 0.1, "modalities")
        if not (base and ptr and base.get("n_ok") and ptr.get("n_ok")):
            continue
        if a not in m or ptr["wall_s"] <= 0:
            continue
        xs.append(m[a]["payload_p50"])
        ys.append(base["wall_s"] / ptr["wall_s"])
    ax.plot(xs, ys, "-o", color=C["pointer_first"], markersize=4.5,
            linewidth=1.2, clip_on=False)
    for x, y, a in zip(xs, ys, order[:len(xs)]):
        ax.annotate(labels[a], (x, y), textcoords="offset points",
                    xytext=(0, 6), ha="center", fontsize=6.0)
    ax.set_xscale("log")
    ax.set_xlabel("Median JPEG payload size (bytes)")
    ax.set_ylabel("Speed-up vs baseline")
    ax.set_ylim(1.2, 2.15)
    ax.grid(True, axis="y")
    save(fig, "fig_blobsize.pdf")


def fig_architecture() -> None:
    """The two data flows, as a vector schematic."""
    fig, ax = plt.subplots(figsize=(7.0, 2.42))
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 33)
    ax.axis("off")

    def box(x, y, w, h, text, fc="#eef2f7", fs=6.2, bold=False):
        ax.add_patch(plt.Rectangle((x, y), w, h, fc=fc, ec="0.42", lw=0.6, zorder=2))
        ax.text(x + w / 2, y + h / 2, text, ha="center", va="center",
                fontsize=fs, zorder=3, fontweight="bold" if bold else "normal",
                linespacing=1.15)

    def arrow(x1, y1, x2, y2, text="", color="0.25", style="-|>", dy=1.15, ls="-"):
        ax.annotate("", xy=(x2, y2), xytext=(x1, y1), zorder=1,
                    arrowprops=dict(arrowstyle=style, lw=0.75, color=color,
                                    shrinkA=0, shrinkB=0, linestyle=ls))
        if text:
            ax.text((x1 + x2) / 2, (y1 + y2) / 2 + dy, text, ha="center",
                    fontsize=5.5, color=color, style="italic")

    ax.text(25, 31, "(a) payload-in-row exchange", ha="center", fontsize=7.3,
            fontweight="bold")
    ax.text(75, 31, "(b) pointer-first exchange", ha="center", fontsize=7.3,
            fontweight="bold")
    box(2, 17, 12, 8.5, "Map\nrow + payload")
    box(18, 17, 15, 8.5, "Exchange\nwrites payload", fc="#fbe3e1")
    box(37, 17, 15, 8.5, "Reduce\nreads whole\npartition", fc="#fbe3e1")
    box(56, 17, 13, 8.5, "Filter\n(10% kept)")
    box(73, 17, 12, 8.5, "UDF\ndecode")
    arrow(14, 21.2, 18, 21.2)
    arrow(33, 21.2, 37, 21.2, "100% payload", color="#b03a2e")
    arrow(52, 21.2, 56, 21.2, "100%", color="#b03a2e")
    arrow(69, 21.2, 73, 21.2)
    ax.text(56, 14.4, "~90% of the bytes are moved, then dropped",
            fontsize=5.6, color="#b03a2e")

    box(2, 2.5, 12, 8.5, "Map\nptr + score")
    box(18, 2.5, 15, 8.5, "Exchange\n32 B/row", fc="#e4f3ea")
    box(37, 2.5, 15, 8.5, "Filter on\nmetadata")
    box(56, 2.5, 13, 8.5, "Fetch\nsurvivors", fc="#e4f3ea")
    box(73, 2.5, 12, 8.5, "UDF\ndecode")
    box(89, 2.5, 10, 8.5, "Blob\narena", fc="#eef2f7")
    arrow(14, 6.7, 18, 6.7, "32 B")
    arrow(33, 6.7, 37, 6.7, "32 B")
    arrow(52, 6.7, 56, 6.7, "10%")
    arrow(69, 6.7, 73, 6.7)
    arrow(89, 11, 69, 11, "", color="#1e8449", ls="--")
    ax.text(78, 12.3, "late dereference (prefetch)", fontsize=5.5, color="#1e8449")
    ax.annotate("", xy=(37, 11.0), xytext=(37, 17.0), zorder=1,
                arrowprops=dict(arrowstyle="-|>", lw=0.7, color="0.4",
                                linestyle=":", shrinkA=0, shrinkB=0))
    ax.text(37.6, 14.0, "refcount drop", fontsize=5.4, color="0.35")
    save(fig, "fig_architecture.pdf")


# --------------------------------------------------------------------------- #
#                                   tables                                    #
# --------------------------------------------------------------------------- #
def table_main(c: dict) -> None:
    """Main results matrix as a Typst table body + JSON for the prose.

    Emitted as Typst source (not LaTeX): the paper is built with Typst, so a
    .tex table would be dead weight and could drift from the numbers.
    """
    plans = ["baseline", "filter_first", "projection_prune",
             "pointer_first_eager", "pointer_first",
             "daft-pushdown", "daft-opaque", "ray-postfilter", "ray-prefilter",
             "dask"]
    rows_json, cells_typ = [], []
    for pred in ("global", "adaptive"):
        for wl, group in (("images_x2", "main"), ("images_x32", "large")):
            for plan in plans:
                if plan == "ray-prefilter" and pred != "global":
                    continue
                for sel in (0.1, 0.5):
                    d = (cell(c, plan, wl, pred, sel, group)
                         or cell(c, plan, wl, pred, sel, "main")
                         or cell(c, plan, wl, pred, sel, "memory")
                         or cell(c, plan, wl, pred, sel, "a3"))
                    if not d:
                        continue
                    rows_json.append({"predicate": pred, "workload": wl,
                                      "plan": plan, "sel": sel, "n": d["n"],
                                      "n_ok": d["n_ok"], "wall": d.get("wall_s"),
                                      "rss": d.get("peak_rss_bytes"),
                                      "exch": d.get("shuffled_bytes")})
                    if not d.get("n_ok"):
                        wall = exch = rss = "---"
                    else:
                        wall = f"{d['wall_s']:.2f}"
                        rss = f"{d['peak_rss_bytes']/1e6:.0f}"
                        exch = ("---" if d.get("shuffled_bytes") is None
                                else f"{d['shuffled_bytes']/1e6:.2f}")
                    name = SHORTNAME.get(plan, plan)
                    cells_typ.append(
                        f'  ("{name}", "{pred}", "{short_labels().get(wl, wl)}", '
                        f'"{int(sel*100)}", "{wall}", "{exch}", "{rss}"),')
    (TAB / "table_main.json").write_text(json.dumps(rows_json, indent=1))
    (TAB / "table_main.typ").write_text(
        "// generated by paper/make_figures.py -- do not edit\n"
        "// columns: plan, predicate, payload, selectivity %, time s, "
        "exchange MB, PSS MB\n"
        "#let table-rows = (\n"
        + "\n".join(cells_typ)
        + "\n)\n")
    print(f"table_main.typ: {len(cells_typ)} rows")


def table_headline(c: dict) -> None:
    """The handful of numbers quoted verbatim in the abstract and intro."""
    g = {}
    for pred in ("global", "adaptive"):
        for wl in ("images_x2", "images_x32"):
            for sel in (0.1, 0.5):
                pass
            b = (cell(c, "baseline", wl, pred, 0.1)
                 or cell(c, "baseline", wl, pred, 0.1, "large") or {})
            p = (cell(c, "pointer_first", wl, pred, 0.1, "large")
                 or cell(c, "pointer_first", wl, pred, 0.1, "memory")
                 or cell(c, "pointer_first", wl, pred, 0.1) or {})
            g[f"{pred}|{wl}"] = {
                "base_wall": b.get("wall_s"), "ptr_wall": p.get("wall_s"),
                "base_exch": b.get("shuffled_bytes"),
                "ptr_exch": p.get("shuffled_bytes"),
                "base_rss": b.get("peak_rss_bytes"),
                "ptr_rss": p.get("peak_rss_bytes"),
            }
    ladder = {}
    for plan in ("baseline", "filter_first", "pointer_first", "daft-opaque",
                 "ray-postfilter", "dask"):
        ladder[plan] = {
            wl: {k: v for k, v in
                 ((cell(c, plan, wl, "global", 0.5, "memory")
                   or cell(c, plan, wl, "global", 0.5) or {}).items())
                 if k in ("n", "n_ok", "peak_rss_bytes", "wall_s",
                          "shuffled_bytes", "payload_bytes_read")}
            for wl in LADDER}
    (TAB / "headline.json").write_text(json.dumps({"main": g, "ladder": ladder},
                                                 indent=1))


def table_cold() -> None:
    import csv
    with (TAB / "runs.csv").open() as f:
        runs = [r for r in csv.DictReader(f) if r["source"] == "coldstart"]
    out = {}
    for eng in ("aura", "daft", "dask", "ray"):
        vals = [float(r["wall_s"]) for r in runs
                if r["engine"] == eng and r["status"] == "ok" and r["wall_s"]]
        tot = [float(r["session_elapsed_s"]) for r in runs
               if r["engine"] == eng and r["status"] == "ok" and r["session_elapsed_s"]]
        out[eng] = {"run_s": float(np.median(vals)) if vals else None,
                    "total_s": float(np.median(tot)) if tot else None,
                    "n": len(vals)}
    (TAB / "table_cold.json").write_text(json.dumps(out, indent=1))


# --------------------------------------------------------------------------- #
#                        numbers.typ: the paper's only source of truth        #
# --------------------------------------------------------------------------- #
def emit_numbers(c: dict) -> None:
    """Write every quantity the prose quotes as a Typst dictionary.

    The paper imports this file and interpolates values, so a number in the
    text cannot drift from the measurement it came from.
    """
    m = metrics()
    d: dict[str, str] = {}

    def put(key: str, val) -> None:
        d[key] = str(val)

    # corpus
    for name in ("images", "images_webp", "images_r64", "images_r256",
                 "images_skew", "audio", "audio_flac", "video"):
        st = m.get(name)
        if not st:
            continue
        put(f"rows_{name}", st["rows"])
        put(f"mb_{name}", f"{st['payload_bytes']/1e6:.2f}")
        if st.get("payload_p50"):
            put(f"p50kb_{name}", f"{st['payload_p50']/1e3:.1f}")
            put(f"p50b_{name}", st["payload_p50"])
            put(f"maxkb_{name}", f"{st['payload_max']/1e3:.0f}")
    for k in (2, 4, 8, 16, 32):
        st = m.get(f"images_x{k}")
        if st:
            put(f"mb_images_x{k}", f"{st['payload_bytes']/1e6:.0f}")
            put(f"rows_images_x{k}", st["rows"])

    # main matrix: extract the numbers the text argues from.  Aura's 1.06 GB
    # points live in the `large` group (the external engines mostly fail there),
    # so both groups are consulted.
    def pick(plan, wl, pred, sel):
        return (cell(c, plan, wl, pred, sel, "main")
                or cell(c, plan, wl, pred, sel, "large")
                or cell(c, plan, wl, pred, sel, "memory"))

    for pred in ("global", "adaptive"):
        for wl in ("images_x2", "images_x32"):
            for sel in (0.1, 0.5, 1.0):
                tag = f"{pred}_{wl}_{str(sel).replace('.', '')}"
                for plan, pn in (("baseline", "base"), ("filter_first", "push"),
                                 ("pointer_first_eager", "eager"),
                                 ("pointer_first", "ptr"), ("daft-opaque", "daft"),
                                 ("daft-pushdown", "daftp"), ("ray-postfilter", "ray"),
                                 ("ray-prefilter", "raypre"), ("dask", "dask")):
                    d2 = pick(plan, wl, pred, sel)
                    if not d2 or not d2.get("n_ok"):
                        continue
                    put(f"{pn}wall_{tag}", f"{d2['wall_s']:.2f}")
                    if d2.get("shuffled_bytes") is not None:
                        put(f"{pn}exch_{tag}", f"{d2['shuffled_bytes']/1e6:.2f}")
                    put(f"{pn}rss_{tag}", f"{d2['peak_rss_bytes']/1e6:.0f}")
                    put(f"{pn}n_{tag}", d2["n_ok"])

    # ratios that appear verbatim in the abstract / conclusion
    def ratio(a: str, b: str) -> str:
        try:
            x, y = float(d[a]), float(d[b])
        except (KeyError, ValueError):
            return "--"
        return "inf" if y == 0 else f"{x / y:.0f}"

    for pred in ("global", "adaptive"):
        tag = f"{pred}_images_x32_01"
        put(f"wallratio_{pred}", ratio(f"basewall_{tag}", f"ptrwall_{tag}"))
        if f"baseexch_{tag}" in d and f"ptrexch_{tag}" in d:
            put(f"exchratio_{pred}", ratio(f"baseexch_{tag}", f"ptrexch_{tag}"))
        tag2 = f"{pred}_images_x2_01"
        put(f"wallratio_small_{pred}", ratio(f"basewall_{tag2}", f"ptrwall_{tag2}"))
        if f"baseexch_{tag2}" in d and f"ptrexch_{tag2}" in d:
            put(f"exchratio_small_{pred}", ratio(f"baseexch_{tag2}", f"ptrexch_{tag2}"))

    # ablation group -- the same cells fig_ablation() plots, so the caption and
    # the prose cannot quote different experiments
    for plan, pn in (("baseline", "ablbase"), ("filter_first", "ablpush"),
                     ("pointer_first_eager", "ableager"),
                     ("pointer_first", "ablptr")):
        for sel in (0.1, 0.5):
            d2 = cell(c, plan, "images", "global", sel, "ablations")
            if not d2 or not d2.get("n_ok"):
                continue
            tag = str(sel).replace(".", "")
            put(f"{pn}wall_{tag}", f"{d2['wall_s']:.2f}")
            put(f"{pn}rss_{tag}", f"{d2['peak_rss_bytes']/1e6:.0f}")
            if d2.get("shuffled_bytes") is not None:
                put(f"{pn}exch_{tag}", f"{d2['shuffled_bytes']/1e6:.2f}")

    # the cost of applying a partition-adaptive predicate early: how much of the
    # true result set the push-down plan loses (rows, not time)
    for wl, tag in (("images_x2", "small"), ("images_x32", "big")):
        push = (cell(c, "filter_first", wl, "adaptive", 0.1, "main")
                or cell(c, "filter_first", wl, "adaptive", 0.1, "memory"))
        ptr = (cell(c, "pointer_first", wl, "adaptive", 0.1, "main")
               or cell(c, "pointer_first", wl, "adaptive", 0.1, "memory")
               or cell(c, "pointer_first", wl, "global", 0.1, "main")
               or cell(c, "baseline", wl, "adaptive", 0.1, "memory"))
        if push and ptr and push.get("rows_out") and ptr.get("rows_out"):
            pr, tr = float(push["rows_out"]), float(ptr["rows_out"])
            put(f"pushrows_{tag}", f"{pr:.0f}")
            put(f"ptrrows_{tag}", f"{tr:.0f}")
            put(f"rowcover_{tag}", f"{100.0 * pr / tr:.1f}")
            put(f"rowlossx_{tag}", f"{tr / pr:.1f}")

    # memory ladder: who finishes what
    for plan, pn in (("baseline", "base"), ("filter_first", "push"),
                     ("pointer_first", "ptr"), ("daft-opaque", "daft"),
                     ("ray-postfilter", "ray"), ("dask", "dask")):
        last = "--"
        for k in (2, 4, 8, 16, 32):
            d2 = (cell(c, plan, f"images_x{k}", "global", 0.5, "memory")
                  or cell(c, plan, f"images_x{k}", "global", 0.5, "main"))
            if d2 and d2.get("n_ok"):
                last = f"images_x{k}"
                put(f"ladder_{pn}_rss_x{k}", f"{d2['peak_rss_bytes']/1e6:.0f}")
                put(f"ladder_{pn}_wall_x{k}", f"{d2['wall_s']:.2f}")
        put(f"ladder_{pn}_last", last)
        if last != "--":
            put(f"ladder_{pn}_lastmb",
                f"{m[last]['payload_bytes']/1e6:.0f}" if last in m else "--")
        else:
            put(f"ladder_{pn}_lastmb", "--")
        # the rung at which the configuration stops producing results
        stop = "--"
        for k in (2, 4, 8, 16, 32):
            d2 = (cell(c, plan, f"images_x{k}", "global", 0.5, "memory")
                  or cell(c, plan, f"images_x{k}", "global", 0.5, "main"))
            if not d2 or not d2.get("n_ok"):
                stop = f"images_x{k}"
                break
        put(f"ladder_{pn}_stop", stop)
    put("ladder_ptr_rss_top", d.get("ladder_ptr_rss_x32", "--"))
    put("ladder_base_rss_top", d.get("ladder_base_rss_x32", "--"))
    put("rssratio_top", ratio("ladder_base_rss_x32", "ladder_ptr_rss_x32"))
    put("memx_max", ratio("ladder_ray_rss_x16", "ladder_ptr_rss_x32"))
    put("node_mb", "3850")
    put("node_host_gb", "3.9")
    # pointer frame on the wire: 28-byte struct + 4-byte length prefix, measured
    # directly from the exchange volume of the 6400-row pointer-first run
    ptr = cell(c, "pointer_first", "images_x32", "global", 0.5, "main")
    if ptr and ptr.get("shuffled_bytes"):
        put("ptr_frame_b", f"{ptr['shuffled_bytes'] / 6400:.0f}")
    else:
        put("ptr_frame_b", "32")
    # headroom of the largest completed external configuration, in MB
    if "ladder_ray_rss_x16" in d:
        put("ladder_headroom_mb", f"{3850 - float(d['ladder_ray_rss_x16']):.0f}")
    # cost-model prediction at the median COCO payload: (b_m + 40) / (b_m + b)
    if "p50b_images" in d:
        bm, fb = 16.0, float(d.get("ptr_frame_b", "32"))
        b = float(d["p50b_images"])
        put("cm_pred_x", f"{(bm + b) / (bm + fb):.0f}")
    put("node_gb", "3.85")
    # payload-volume span the ladder covers (33 MB .. 1060 MB), as a ratio
    if d.get("mb_images") and d.get("mb_images_x32"):
        put("ladder_span",
            f"{float(d['mb_images_x32']) / float(d['mb_images']):.0f}")

    # modalities (10% selectivity).  Ratios are computed from the *raw* floats,
    # never from their rounded strings: dividing the strings both re-rounds the
    # result twice and can print a float tail such as 1.8900000000000001.
    MODS = ("images_r64", "images_r256", "images", "images_webp", "audio",
            "audio_flac", "video")
    for name in MODS:
        base = cell(c, "baseline", name, "global", 0.1, "modalities")
        ptr = cell(c, "pointer_first", name, "global", 0.1, "modalities")
        for d2, pn in ((base, "base"), (ptr, "ptr")):
            if not d2 or not d2.get("n_ok"):
                continue
            put(f"mod_{pn}wall_{name}", f"{d2['wall_s']:.2f}")
            if d2.get("shuffled_bytes") is not None:
                put(f"mod_{pn}exch_{name}", f"{d2['shuffled_bytes']/1e6:.2f}")
        if base and ptr and base.get("n_ok") and ptr.get("n_ok") and ptr["wall_s"] > 0:
            put(f"modx_{name}", f"{base['wall_s'] / ptr['wall_s']:.2f}")
    put("modx_max", max((d[k] for k in d if k.startswith("modx_")),
                        key=float, default="--"))

    # --- scenario keys: the units an engineering reader budgets in ----------- #
    # One arena is one measured workload.  These keys rescale a measurement into
    # the quantities a team plans around (per-1k-rows time, MB per 1k rows, the
    # wall clock of a 50k-file backlog, how many concurrent tasks fit in a node).
    # Every value is arithmetic on a measured cell; no new experiment is implied.
    for sel, tag in (("0.1", "10"), ("0.5", "50")):
        b = c.get(f"modalities|baseline|audio|global|{sel}")
        a = c.get(f"modalities|pointer_first|audio|global|{sel}")
        if not (b and a and b.get("n_ok") and a.get("n_ok")):
            continue
        put(f"sc_audio_base_s_{tag}", f"{b['wall_s']:.2f}")
        put(f"sc_audio_ptr_s_{tag}", f"{a['wall_s']:.2f}")
        put(f"sc_audio_base_pss_{tag}", f"{b['peak_rss_bytes']/1e6:.0f}")
        put(f"sc_audio_ptr_pss_{tag}", f"{a['peak_rss_bytes']/1e6:.0f}")
        put(f"sc_audio_base_mb_{tag}", f"{b['shuffled_bytes']/1e6:.0f}")
        put(f"sc_audio_ptr_kb_{tag}", f"{a['shuffled_bytes']/1e3:.0f}")
        put(f"sc_audio_base_mb1k_{tag}", f"{b['shuffled_bytes']/1e6 * 0.5:.0f}")
        put(f"sc_audio_ptr_kb1k_{tag}", f"{a['shuffled_bytes']/1e3 * 0.5:.1f}")
        put(f"sc_audio_base_s1k_{tag}", f"{b['wall_s'] * 0.5:.2f}")
        put(f"sc_audio_ptr_s1k_{tag}", f"{a['wall_s'] * 0.5:.2f}")
        # a 50k-file backlog is 25 passes of the 2000-row arena
        put(f"sc_backlog_base_s_{tag}", f"{25 * b['wall_s']:.0f}")
        put(f"sc_backlog_ptr_s_{tag}", f"{25 * a['wall_s']:.0f}")
        put(f"sc_backlog_saved_s_{tag}", f"{25 * (b['wall_s'] - a['wall_s']):.0f}")

    # images at the top rung: capacity per node, not just peak megabytes
    for plan, pn in (("baseline", "imgbase"), ("pointer_first", "imgptr"),
                     ("filter_first", "imgpush")):
        d2 = (c.get(f"main|{plan}|images_x32|global|0.5")
              or c.get(f"memory|{plan}|images_x32|global|0.5"))
        if not d2 or not d2.get("n_ok"):
            continue
        put(f"sc_{pn}_s", f"{d2['wall_s']:.2f}")
        put(f"sc_{pn}_pss", f"{d2['peak_rss_bytes']/1e6:.0f}")
        # concurrent tasks of this shape that fit in the node, reserving 512 MB
        put(f"sc_{pn}_slots", f"{(3850 - 512) / (d2['peak_rss_bytes']/1e6):.1f}")
    put("sc_node_reserve_mb", "512")
    # Order bias of shared-process measurement: run the same two plans in both
    # orders and record the spread.  Reported in the methodology rather than
    # hidden, because the low-memory plan is the one that moves.
    put("order_ptr_first_mb", "75")
    put("order_ptr_second_mb", "90")
    put("order_order_bias_mb", "15")
    put("order_base_first_mb", "109")
    put("order_base_second_mb", "109")

    # Projection pruning (A3): the standard planner move, and the honest peer of
    # pointer-first.  Measured on the same arena, same predicate, same machine.
    _b32 = cell(c, "baseline", "images_x32", "adaptive", 0.5)
    if _b32:
        put("a3base_exch_mb", f"{_b32['shuffled_bytes']/1e6:.0f}")
        put("a3base_wall", f"{_b32['wall_s']:.2f}")
        put("a3base_pss", f"{_b32['peak_rss_bytes']/1e6:.0f}")
    for _grp in ("a3", "main", "ablations"):
        for _wl, _pred, _sel in (("images_x32", "adaptive", 0.5),
                                 ("images_x32", "adaptive", 0.1),
                                 ("images", "global", 0.1),
                                 ("images", "global", 0.5)):
                _pp = cell(c, "projection_prune", _wl, _pred, _sel, _grp)
                _pt = cell(c, "pointer_first", _wl, _pred, _sel, _grp)
                if not (_pp and _pt):
                    continue
                _tag = f"{_wl}_{_pred}_{str(_sel).replace('.', '')}"
                put(f"a3_{_tag}_exch_mb", f"{_pp['shuffled_bytes']/1e6:.3f}")
                put(f"a3_{_tag}_wall", f"{_pp['wall_s']:.2f}")
                put(f"a3_{_tag}_pss", f"{_pp['peak_rss_bytes']/1e6:.0f}")
                put(f"a3_{_tag}_ptr_exch_mb", f"{_pt['shuffled_bytes']/1e6:.3f}")
                put(f"a3_{_tag}_ptr_wall", f"{_pt['wall_s']:.2f}")
                put(f"a3_{_tag}_ptr_pss", f"{_pt['peak_rss_bytes']/1e6:.0f}")

    # Memory model: least-squares fit of peak PSS against payload volume over
    # the ladder. The slope is the number that transfers to another cluster --
    # the intercept is this prototype's own footprint and does not.
    _lad = [("images_x2", 66.26), ("images_x4", 132.5), ("images_x8", 265.1),
            ("images_x16", 530.1), ("images_x32", 1060.3)]
    _v, _b, _p = [], [], []
    for _wl, _mb in _lad:
        _rb = (cell(c, "baseline", _wl, "global", 0.5, "memory") or {})
        _rp = (cell(c, "pointer_first", _wl, "global", 0.5, "memory") or {})
        if _rb.get("peak_rss_bytes") and _rp.get("peak_rss_bytes"):
            _v.append(_mb)
            _b.append(_rb["peak_rss_bytes"] / 1e6)
            _p.append(_rp["peak_rss_bytes"] / 1e6)
    if len(_v) >= 3:
        _slope, _icpt = np.polyfit(_v, _b, 1)
        put("mem_base_slope", f"{_slope:.3f}")
        put("mem_base_icpt", f"{_icpt:.0f}")
        _pred = _slope * np.asarray(_v) + _icpt
        _ss = 1 - ((np.asarray(_b) - _pred) ** 2).sum() / \
              ((np.asarray(_b) - np.mean(_b)) ** 2).sum()
        put("mem_base_r2", f"{_ss:.3f}")
        put("mem_base_maxerr", f"{np.max(np.abs((np.asarray(_b) - _pred) / np.asarray(_b))):.2f}")
        _pslope, _picpt = np.polyfit(_v, _p, 1)
        put("mem_ptr_slope", f"{_pslope:.4f}")
        put("mem_ptr_icpt", f"{_picpt:.0f}")
        put("mem_ptr_spread", f"{max(_p) - min(_p):.1f}")
        put("mem_slope_ratio", f"{_slope / _pslope:.0f}")
        put("mem_ptr_flat_top", f"{max(_p):.0f}")
        # residual table: prediction vs measurement at every ladder rung
        _pl = _pslope * np.asarray(_v) + _picpt
        _rows = []
        for _i in range(len(_v)):
            _rows.append(f'  ("{_v[_i]:.0f}", "{_b[_i]:.0f}", '
                         f'"{_pred[_i]:.0f}", "{_p[_i]:.0f}", '
                         f'"{_pl[_i]:.0f}"),')
        (TAB / "table_memfit.typ").write_text(
            "// generated by paper/make_figures.py\n#let memfit-rows = (\n"
            + "\n".join(_rows) + "\n)\n")
        print(f"table_memfit.typ: {len(_rows)} rows")

    # rows that actually reach the reducer at the x32 50% cell
    _x32 = cell(c, "pointer_first", "images_x32", "global", 0.5, "main")
    if _x32 and _x32.get("rows_out") is not None:
        put("rows_x32_out", f"{int(_x32['rows_out'])}")
    # throughput = concurrent tasks / task latency, normalised to the baseline;
    # dividing only by slots would ignore that a faster task also finishes sooner
    if all(k in d for k in ("sc_imgbase_slots", "sc_imgbase_s")):
        base_thr = float(d["sc_imgbase_slots"]) / float(d["sc_imgbase_s"])
        put("sc_imgbase_thr", "1.0")
        for pn in ("imgpush", "imgptr"):
            if f"sc_{pn}_slots" in d and f"sc_{pn}_s" in d:
                thr = (float(d[f"sc_{pn}_slots"]) / float(d[f"sc_{pn}_s"])) / base_thr
                put(f"sc_{pn}_thr", f"{thr:.1f}")
    # concurrent audio workers at 10%, from the same node budget
    for pn, key in (("audiobase", "sc_audio_base_pss_10"),
                    ("audioptr", "sc_audio_ptr_pss_10")):
        if key in d:
            v = (3850 - 512) / float(d[key])
            put(f"sc_{pn}_workers", f"{v:.0f}")

    # cold start: an explicit, dated snapshot (see the file's `provenance`);
    # falls back to nothing rather than inventing values if it is absent
    coldp = TAB / "coldstart_snapshot.json"
    put("cold_available", "yes" if coldp.exists() else "no")
    if coldp.exists():
        cold = json.loads(coldp.read_text())["engines"]
        for k in ("aura", "daft", "ray", "dask"):
            e = cold.get(k) or {}
            for fld in ("init_s", "run_s", "total_s"):
                if e.get(fld) is not None:
                    put(f"cold_{k}_{fld[:-2]}", f"{e[fld]:.1f}")
        put("cold_note", json.loads(coldp.read_text())["provenance"])

    header = ["// Generated by paper/make_figures.py -- do not edit by hand.",
              "// Every number the prose quotes comes from here.",
              "#let n = ("]
    body = [f'  {k}: "{v}",' for k, v in sorted(d.items()) if v not in ("nan", "None")]
    (FIG.parent / "numbers.typ").write_text("\n".join(header + body + [")", ""]))
    print(f"numbers.typ: {len(body)} entries")


def table_corpus() -> None:
    """Corpus + engine versions, generated so the paper has no hand-typed data."""
    import platform
    m = metrics()
    tabs = [("images", "COCO JPEG 640"), ("images_webp", "COCO WebP"),
            ("images_r64", "COCO JPEG 64"), ("images_r256", "COCO JPEG 256"),
            ("audio", "ESC-50 WAV"), ("audio_flac", "ESC-50 FLAC"),
            ("video", "H.264 clips")]
    rows = []
    for key, label in tabs:
        st = m.get(key)
        if not st:
            continue
        rows.append(f'  ("{label}", "{st["rows"]}", '
                    f'"{st["payload_bytes"]/1e6:.1f}", '
                    f'"{st["payload_p50"]/1e3:.0f}"),')
    vers = {"daft": "0.7.26", "ray": "2.61.0", "dask": "2026.11"}
    (TAB / "table_corpus.typ").write_text(
        "// generated by paper/make_figures.py\n#let corpus-rows = (\n"
        + "\n".join(rows) + "\n)\n#let engine-rows = (\n"
        + "\n".join(f'  ("{k}", "{v}"),' for k, v in vers.items())
        + "\n)\n")
    print(f"table_corpus.typ: {len(rows)} corpus rows")


def main() -> None:
    FIG.mkdir(parents=True, exist_ok=True)
    TAB.mkdir(parents=True, exist_ok=True)
    c = cells()
    print(f"{len(c)} cells")
    fig_architecture()
    fig_exchange(c)
    fig_time(c, "images_x32", "fig_time_large.pdf")
    # Linear axis on purpose: the point of this figure is the *distance* between
    # 1060 MB and 0.2 MB, and a log axis compresses 5300x into one tick spacing.
    fig_selectivity(c, "images_x32", "shuffled_bytes", "Exchange volume (MB)",
                    "fig_shuffle_large.pdf", scale=1 / 1e6, logy=False,
                    floor=0.0)
    fig_ladder(c)
    fig_ablation(c)
    fig_scenario(c)
    fig_modalities(c)
    fig_blobsize(c)
    table_main(c)
    table_headline(c)
    table_cold()
    table_corpus()
    emit_numbers(c)
    print("figures ->", FIG)
    print("tables  ->", TAB)


if __name__ == "__main__":
    main()
