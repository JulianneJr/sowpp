#!/usr/bin/env python3
"""Turn raw JSONL measurements into the paper's tables and figures.

Design rules
------------
* Nothing is hand-edited: every number in the paper comes from
  ``results/tables/*.json`` produced here from ``results/raw/*.jsonl``.
* Runs are aggregated per (engine, plan, workload) using the **median** across
  repetitions, with the interquartile range carried alongside so the paper can
  report dispersion instead of hiding it.
* Failed runs (OOM, timeout) are *not* dropped: they become explicit
  ``status`` cells, because "the baseline cannot finish this config" is a
  finding, not missing data.
"""
from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "results" / "raw"
TAB = ROOT / "results" / "tables"


def load(*names: str) -> list[dict]:
    rows = []
    for name in names:
        f = RAW / f"{name}.jsonl"
        if not f.exists():
            continue
        for line in f.open():
            line = line.strip()
            if line:
                d = json.loads(line)
                d["_source"] = name
                rows.append(d)
    return rows


def plan_of(r: dict) -> str:
    eng = r["engine"]
    if eng == "aura":
        return r["mode"]
    if eng == "daft":
        return "daft-pushdown" if r.get("pred_pushdown") else "daft-opaque"
    if eng == "ray":
        return "ray-" + r.get("ray_mode", "post_filter").replace("_", "")
    return "dask"


def agg(rows: list[dict], keys: tuple[str, ...]) -> dict[tuple, dict]:
    groups = defaultdict(list)
    for r in rows:
        groups[tuple(r.get(k) for k in keys)].append(r)
    out = {}
    for k, rs in groups.items():
        ok = [r for r in rs if r.get("status") == "ok"]
        entry = {"n": len(rs), "n_ok": len(ok), "status": "ok" if ok else "failed"}
        for field in ("wall_s", "peak_rss_bytes", "shuffled_bytes",
                      "payload_bytes_read", "object_store_peak_bytes",
                      "rows_out", "spill_peak_bytes"):
            vals = [r[field] for r in ok if r.get(field) is not None]
            if vals:
                entry[field + "_median"] = float(np.median(vals))
                entry[field + "_iqr"] = float(np.percentile(vals, 75) - np.percentile(vals, 25))
                entry[field + "_min"] = float(np.min(vals))
                entry[field + "_max"] = float(np.max(vals))
        errs = [r.get("error", "") for r in rs if r.get("status") != "ok"]
        if errs:
            entry["error"] = errs[0][:160]
        out[k] = entry
    return out


def main() -> None:
    TAB.mkdir(parents=True, exist_ok=True)
    rows = load("main", "large", "memory", "modalities", "scale", "ablations",
                "partitions", "blobsize", "coldstart")
    print(f"loaded {len(rows)} runs")
    by = defaultdict(list)
    for r in rows:
        r["plan"] = plan_of(r)
        by[r.get("_source")].append(r)

    out = {}
    for name, group in by.items():
        keys = ("engine", "plan", "arena", "predicate", "selectivity", "partitions")
        table = {}
        for k, v in agg(group, keys).items():
            table["|".join("" if x is None else str(x) for x in k)] = v
        out[name] = table
        print(f"{name}: {len(table)} cells")

    (TAB / "summary.json").write_text(json.dumps(out, indent=2))
    print("wrote", TAB / "summary.json")


if __name__ == "__main__":
    main()
