#!/usr/bin/env python3
"""Aggregate raw measurements into the exact numbers quoted in the paper.

Every figure/table generator calls :func:`series`, so the paper, the tables and
the figures cannot drift apart.  Aggregation is the **median** over repeated
runs, with min/max carried so that dispersion is reportable.

Run:  python3 bench/analyze.py     -> results/tables/cells.json
"""
from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "results" / "raw"
TAB = ROOT / "results" / "tables"
FIELDS = ("wall_s", "peak_rss_bytes", "tree_rss_peak_bytes", "shuffled_bytes",
          "payload_bytes_read", "object_store_peak_bytes", "spill_peak_bytes",
          "rows_out")


def plan_of(r: dict) -> str:
    eng = r["engine"]
    if eng == "aura":
        return r["mode"]
    if eng == "daft":
        return "daft-pushdown" if r.get("pred_pushdown") else "daft-opaque"
    if eng == "ray":
        return "ray-" + r.get("ray_mode", "post_filter").replace("_", "")
    return "dask"


def identity(d: dict) -> tuple:
    """One row per (engine, workload, plan, predicate, selectivity, partitions).

    Crash-retry sessions can append the same configuration more than once; the
    analysis keeps every run (for dispersion) but deduplicates exact re-runs by
    keeping the first successful row and dropping later duplicates of the same
    configuration.
    """
    return (d.get("engine"), str(d.get("arena")), str(d.get("mode")),
            str(d.get("predicate")), str(d.get("selectivity")),
            str(d.get("partitions")), str(d.get("pred_pushdown")),
            str(d.get("ray_mode")), str(d.get("udf")))


def dedupe(rows: list[dict]) -> list[dict]:
    """Drop phantom failure rows produced by the session-restart path.

    When a warm session dies, the sweep records a ``session crashed`` row for
    the configuration it was about to run and then restarts.  If the restart
    later completes that configuration, the phantom row must not be counted as
    a failure.  Genuine failures (OOM, timeout, engine exception) are kept.
    """
    ok_ids = {identity(r) for r in rows if r.get("status") == "ok"}
    out = []
    for r in rows:
        if (r.get("status") == "error"
                and "session crashed" in str(r.get("error", ""))
                and identity(r) in ok_ids):
            continue
        out.append(r)
    return out


def load(*names: str) -> list[dict]:
    rows = []
    names = names or [p.stem for p in RAW.glob("*.jsonl")]
    for name in names:  # noqa: B007 -- name is the experiment file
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
            # normalise the workload identity: Aura records repetitions while
            # external engines read a materialised table of the same volume
            # Replay normalisation applies only where the *volume* is the
            # variable being studied (main/large/memory).  In the modality
            # sweep a replayed 200-row arena is a different payload *size*
            # experiment, so it keeps its own arena identity.
            if (name in ("main", "large", "memory")
                    and d["engine"] == "aura" and d.get("arena") == "images"
                    and d.get("repetitions", 1) >= 2):
                d["_workload"] = f"images_x{d['repetitions']}"
                d["_rows_in"] = 200 * d["repetitions"]
            elif d.get("arena") in ("images", "images_x2", "images_x4",
                                    "images_x8", "images_x16", "images_x32"):
                d["_workload"] = d["arena"]
                d["_rows_in"] = {"images": 200, "images_x2": 400, "images_x4": 800,
                                 "images_x8": 1600, "images_x16": 3200,
                                 "images_x32": 6400}.get(d["arena"], 0)
            else:
                d["_workload"] = d.get("arena")
                d["_rows_in"] = d.get("rows_out", 0)
            rows.append(d)
    return dedupe(rows)


def matches(r: dict, workload: str) -> bool:
    """Logical workload name; Aura replays and materialised tables coincide."""
    return r["_workload"] == workload


GROUPS = {
    "main": ("main", "large"),
    "modalities": ("modalities",),
    "memory": ("memory",),
    "partitions": ("partitions",),
    "blobsize": ("blobsize",),
    "ablations": ("ablations",),
    "coldstart": ("coldstart",),
}


def series(rows: list[dict], plan: str, workload: str,
           predicate: str | None = None, **filters) -> dict:
    """One aggregate point for (plan, workload, predicate) with optional filters."""
    sel_rows = [r for r in rows if r["plan"] == plan and matches(r, workload)
                and (predicate is None or r.get("predicate") == predicate)]
    for k, v in filters.items():
        sel_rows = [r for r in sel_rows if r.get(k) == v]
    ok = [r for r in sel_rows if r.get("status") == "ok"]
    out = {"n": len(sel_rows), "n_ok": len(ok),
           "failed": bool(sel_rows) and not ok}
    for field in FIELDS:
        vals = [r[field] for r in ok if r.get(field) is not None]
        if vals:
            out[field] = float(np.median(vals))
            out[field + "_min"] = float(np.min(vals))
            out[field + "_max"] = float(np.max(vals))
    return out


def main() -> int:
    TAB.mkdir(parents=True, exist_ok=True)
    rows = load()
    cells = {}
    for group, srcs in GROUPS.items():
        sub = [r for r in rows if r["_src"] in srcs]
        plans = sorted({r["plan"] for r in sub})
        workloads = sorted({r["_workload"] for r in sub if r["_workload"]})
        preds = sorted({r.get("predicate") or "global" for r in sub})
        for plan in plans:
            for w in workloads:
                for pred in preds:
                    for sel in (0.1, 0.3, 0.5, 0.7, 1.0):
                        pt = series(sub, plan, w, pred, selectivity=sel)
                        if pt["n"]:
                            cells[f"{group}|{plan}|{w}|{pred}|{sel}"] = pt
    # Never let an empty raw/ directory destroy committed measurements.  A fresh
    # clone ships cells.json but not results/raw/ (the JSONL is git-ignored), so
    # running this script before any sweep used to overwrite 268 measured cells
    # with {} and silently break every number in the paper.
    existing = TAB / "cells.json"
    had = len(json.loads(existing.read_text())) if existing.exists() else 0
    if not cells and had:
        print(f"refusing to overwrite {existing} ({had} cells): "
              f"no runs found under {RAW}")
        print("  run a sweep first, e.g.  python3 -m bench.sweep --experiment main")
        print("  (cells.json is committed; results/raw/ is not)")
        return 3
    if cells and had and len(cells) < had:
        print(f"warning: {len(cells)} cells from raw, keeping {had - len(cells)} "
              f"committed cells that have no raw counterpart in this checkout")
        cells = {**json.loads(existing.read_text()), **cells}
    (TAB / "cells.json").write_text(json.dumps(cells, indent=1))

    import csv
    with (TAB / "runs.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=[
            "source", "engine", "plan", "arena", "workload", "rows_in", "partitions",
            "predicate", "selectivity", "status", "wall_s", "peak_rss_bytes",
            "tree_rss_peak_bytes",
            "shuffled_bytes", "payload_bytes_read", "rows_out", "udf",
            "repetitions", "session_index"], extrasaction="ignore")
        w.writeheader()
        for r in sorted(rows, key=lambda x: (x["engine"], x["plan"],
                                             x["_workload"] or "",
                                             x.get("predicate") or "",
                                             x.get("selectivity") or 0)):
            w.writerow({"source": r["_src"], **r})
    n_ok = sum(1 for r in rows if r.get("status") == "ok")
    print(f"{len(rows)} runs ({n_ok} ok) -> {len(cells)} cells -> {TAB/'cells.json'}")
    print(f"  {TAB/'runs.csv'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
