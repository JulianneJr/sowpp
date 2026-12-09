#!/usr/bin/env python3
"""Experiment orchestrator for the Pointer-First Shuffle study.

Two measurement modes, both driven from declarative matrices:

``warm`` (default)
    ``bench/runner_session.py`` initialises each engine **once** and then runs
    the whole configuration matrix back-to-back, rebuilding the shuffle
    directory before every run.  This is the mode used for all comparative
    numbers: it isolates pipeline execution from engine bootstrap, which for a
    200-row corpus would otherwise dominate the measurement.

``cold``
    ``bench/runner.py`` measures a single configuration in a fresh interpreter,
    including engine initialisation.  Reported separately (§5.1) because the
    cost is an engine property, not a property of the shuffle representation.

Usage
-----
    python -m bench.sweep --experiment all --sessions 3
    python -m bench.sweep --list
"""
from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "results" / "raw"
DATA = ROOT / "data"
ARENA = DATA / "_arena"
SHUFFLE = Path("/tmp/sowpp-shuffle")

AURA_MODES = ["baseline", "filter_first", "pointer_first_eager", "pointer_first",
              "projection_prune"]
SELECTIVITIES = [0.1, 0.3, 0.5, 0.7, 1.0]
REPS_IMAGES = 2      # 400 rows / 66 MB, same volume as images_x2


def aura_cfg(arena: str, mode: str, sel: float, predicate: str = "global", **kw) -> dict:
    cfg = {
        "data_root": str(DATA), "arena_dir": str(ARENA),
        "shuffle_dir": str(SHUFFLE / "aura"),
        "arena": arena, "mode": mode, "selectivity": sel,
        "predicate": predicate,
        "partitions": kw.pop("partitions", 4),
        "udf": kw.pop("udf", "image"),
        "repetitions": kw.pop("repetitions", REPS_IMAGES),
        "zipf_skew": kw.pop("zipf_skew", 0.0),
    }
    cfg.update(kw)
    return cfg


def ext_cfg(engine: str, arena: str, sel: float, predicate: str, **kw) -> dict:
    cfg = {
        "parquet": str(DATA / f"{arena}.parquet"),
        "selectivity": sel, "predicate": predicate,
        "partitions": kw.pop("partitions", 4),
        "udf": kw.pop("udf", "image"),
        "shuffle_dir": str(SHUFFLE / engine),
    }
    if engine == "daft":
        cfg["runner"] = "ray"
        cfg["pred_pushdown"] = kw.pop("pred_pushdown", True)
    if engine == "ray":
        cfg["ray_mode"] = kw.pop("ray_mode", "post_filter")
        cfg["batch_size"] = kw.pop("batch_size", 16)
    cfg.update(kw)
    return cfg


# --------------------------------------------------------------------------- #
#                                 matrices                                    #
# --------------------------------------------------------------------------- #
def m_large() -> dict[str, list[dict]]:
    """E1b: the same workload as E1 at 16x the volume, for every engine.

    ``images_x32`` is the 200-image COCO subset replayed 32 times: 6,400 rows and
    1.06 GB of payload.  Aura replays *in process* from the 200-row arena
    (``repetitions=32``) so that no engine is advantaged by on-disk layout; the
    external engines read the materialised ``images_x32`` table.  Engines that
    cannot finish a configuration on the 3.85 GB node are recorded as failures
    after a bounded per-configuration timeout -- that is a result about the
    execution model, not missing data.
    """
    out = {"aura": [], "daft": [], "ray": [], "dask": []}
    for sel, pred in [(s, p) for p in ("global", "adaptive") for s in SELECTIVITIES]:
        for mode in ("baseline", "filter_first", "pointer_first"):
            out["aura"].append(aura_cfg("images", mode, sel, pred, repetitions=32))
        for push in (True, False):
            out["daft"].append(ext_cfg("daft", "images_x32", sel, pred,
                                       pred_pushdown=push))
        if pred == "global":
            for mode in ("post_filter", "pre_filter"):
                out["ray"].append(ext_cfg("ray", "images_x32", sel, pred, ray_mode=mode))
        else:
            out["ray"].append(ext_cfg("ray", "images_x32", sel, pred))
        out["dask"].append(ext_cfg("dask", "images_x32", sel, pred))
    return out


def m_memory() -> dict[str, list[dict]]:
    """E6: memory-pressure ladder -- fixed 50% selectivity, growing payload.

    Every engine processes the *same* rung: Aura replays the 200-row arena in
    process (2x, 4x, 8x, 16x, 32x) and the external engines read the
    materialised ``images_x*`` tables of identical volume.  Rungs are ordered by
    volume, not by arena name, so Aura's replay rows and the external rows are
    aggregated into the same point by ``bench/analyze.py``.
    """
    out = {"aura": [], "daft": [], "ray": [], "dask": []}
    ladder = [("images", 2, "images_x2"), ("images", 4, "images_x4"),
              ("images", 8, "images_x8"), ("images", 16, "images_x16"),
              ("images", 32, "images_x32")]
    for arena, reps, ext in ladder:
        for mode in ("baseline", "filter_first", "pointer_first"):
            out["aura"].append(aura_cfg(arena, mode, 0.5, repetitions=reps))
        out["daft"].append(ext_cfg("daft", ext, 0.5, "global", pred_pushdown=False))
        out["ray"].append(ext_cfg("ray", ext, 0.5, "global"))
        out["dask"].append(ext_cfg("dask", ext, 0.5, "global"))
    return out


def m_main() -> dict[str, list[dict]]:
    """E1: every engine on an identical 400-row / 66 MB workload.

    Aura replays the 200-row arena twice in process (``repetitions=2``); the
    external engines read the materialised ``images_x2`` table, which is the
    same 400 rows / 66 MB.  Comparing different volumes would silently give the
    prototype a 2x handicap and the external engines a 2x advantage.
    """
    out = {"aura": [], "daft": [], "ray": [], "dask": []}
    for sel, pred in [(s, p) for p in ("global", "adaptive") for s in SELECTIVITIES]:
        for mode in AURA_MODES:
            out["aura"].append(aura_cfg("images", mode, sel, pred))
        for push in (True, False):
            out["daft"].append(ext_cfg("daft", "images_x2", sel, pred,
                                       pred_pushdown=push))
        if pred == "global":
            for mode in ("post_filter", "pre_filter"):
                out["ray"].append(ext_cfg("ray", "images_x2", sel, pred, ray_mode=mode))
        else:
            out["ray"].append(ext_cfg("ray", "images_x2", sel, pred))
        out["dask"].append(ext_cfg("dask", "images_x2", sel, pred))
    return out


def m_modalities() -> dict[str, list[dict]]:
    """E2: container / modality matrix."""
    matrix = [
        ("images", "image", 32),
        ("images_webp", "image", 32),
        ("images_r64", "image", 32),
        ("images_r256", "image", 32),
        ("audio", "audio", 1),
        ("audio_flac", "audio", 1),
        ("video", "video", 128),
    ]
    out = {"aura": [], "daft": [], "ray": []}
    for arena, udf, reps in matrix:
        for sel in (0.1, 0.5, 1.0):
            out["aura"].append(aura_cfg(arena, "baseline", sel, udf=udf,
                                        repetitions=reps))
            out["aura"].append(aura_cfg(arena, "pointer_first", sel, udf=udf,
                                        repetitions=reps))
            out["daft"].append(ext_cfg("daft", arena, sel, "global", udf=udf,
                                       pred_pushdown=False))
            out["ray"].append(ext_cfg("ray", arena, sel, "global", udf=udf))
    return out


def m_scale() -> dict[str, list[dict]]:
    """E3: row-count scaling at fixed selectivity."""
    out = {"aura": [], "daft": [], "ray": []}
    for reps in (1, 4, 16, 32):
        for sel in (0.1, 0.5):
            for mode in ("baseline", "pointer_first"):
                out["aura"].append(aura_cfg("images", mode, sel, repetitions=reps))
            out["daft"].append(ext_cfg("daft", "images", sel, "global",
                                       pred_pushdown=False))
            out["ray"].append(ext_cfg("ray", "images", sel, "global"))
    return out


def m_ablations() -> dict[str, list[dict]]:
    """E4: mechanism isolation (eager vs late, pushdown vs pointer, ragged, skew)."""
    out = {"aura": []}
    for sel in (0.1, 0.5):
        for mode in AURA_MODES:
            out["aura"].append(aura_cfg("images", mode, sel))
        for mode in ("baseline", "pointer_first"):
            out["aura"].append(aura_cfg("images", mode, sel, zipf_skew=1.2))
    return out


def m_partitions() -> dict[str, list[dict]]:
    """E5: partition-count sensitivity."""
    out = {"aura": []}
    for parts in (2, 4, 8, 16):
        for mode in ("baseline", "pointer_first"):
            out["aura"].append(aura_cfg("images", mode, 0.1, partitions=parts))
    return out


def m_blobsize() -> dict[str, list[dict]]:
    """E5b: payload-size sensitivity with re-encoded COCO resolutions."""
    out = {"aura": []}
    for arena in ("images_r64", "images_r256", "images"):
        for sel in (0.1, 0.5):
            for mode in ("baseline", "pointer_first"):
                out["aura"].append(aura_cfg(arena, mode, sel))
    return out


def m_coldstart() -> dict[str, list[dict]]:
    """E0: single-shot cold start, one configuration per process."""
    out = {"aura": [aura_cfg("images", "pointer_first", 0.1)],
           "daft": [ext_cfg("daft", "images", 0.1, "global", pred_pushdown=False)],
           "ray": [ext_cfg("ray", "images", 0.1, "global")],
           "dask": [ext_cfg("dask", "images", 0.1, "global")]}
    return out


EXPERIMENTS = {
    "main": m_main,
    "large": m_large,
    "memory": m_memory,
    "modalities": m_modalities,
    "ablations": m_ablations,
    "partitions": m_partitions,
    "blobsize": m_blobsize,
    "coldstart": m_coldstart,
}

ENGINE_TIMEOUT = {"aura": 2400, "daft": 3600, "ray": 3600, "dask": 1800}
# hard per-configuration cap: an OOM-looping engine must become a recorded
# failure, not an unbounded session
CFG_TIMEOUT = {"aura": 180, "daft": 240, "ray": 120, "dask": 150}


def _load_done(out: Path, session: int | None = None) -> set[str]:
    """Configurations already completed (optionally only in ``session``)."""
    done = set()
    if out.exists():
        for line in out.open():
            try:
                d = json.loads(line)
            except json.JSONDecodeError:
                continue
            if d.get("status") != "ok":
                continue
            if session is not None and d.get("session_index") != session:
                continue
            done.add(_cfg_key(d))
    return done


def _cfg_key(d: dict) -> str:
    """Canonical identity of a configuration.

    A config dict carries ``parquet`` while a result record carries ``arena``
    (the parquet stem); both must hash to the same key, otherwise the crash
    retry in :func:`run_warm_session` re-runs configurations that already
    succeeded and the JSONL accumulates duplicates.
    """
    arena = d.get("arena")
    if not arena and d.get("parquet"):
        Path_ = Path(d["parquet"]).stem
        arena = Path_
    # deliberately *engine-free*: the key is used both on config dicts (which
    # carry no engine) and on result rows (which do), and it must agree
    return "|".join(str(x) for x in
                    (arena, d.get("mode"), d.get("predicate"),
                     d.get("selectivity"), d.get("partitions"),
                     d.get("pred_pushdown"), d.get("ray_mode")))


def run_warm_session(engine: str, cfgs: list[dict], out: Path, seed: int,
                     session: int = 0) -> int:
    """Run one warm session, retrying configuration-by-configuration on a crash.

    Resume bookkeeping is scoped to **this session**: a configuration already
    completed in an earlier session must be run again, because sessions are
    independent repetitions.  Only rows carrying this session's index count as
    "done", and phantom crash rows are written with the same index so that a
    successful retry supersedes them.
    """
    order = list(range(len(cfgs)))
    random.Random(seed).shuffle(order)
    remaining = [cfgs[i] for i in order]
    attempt = 0
    while remaining and attempt <= 6:
        attempt += 1
        cmd = [sys.executable, "-u", "-m", "bench.runner_session", "--engine", engine,
               "--configs", json.dumps(remaining), "--out", str(out),
               "--session", str(session)]
        env = {**os.environ, "SOWPP_CFG_TIMEOUT": str(CFG_TIMEOUT.get(engine, 300))}
        try:
            subprocess.run(cmd, cwd=ROOT, timeout=ENGINE_TIMEOUT[engine], env=env)
        except subprocess.TimeoutExpired:
            pass
        done = _load_done(out, session=session)
        remaining = [c for c in remaining if _cfg_key(c) not in done]
        if not remaining:
            return 0
        # the session crashed without finishing every configuration: record the
        # next one as a failure and continue with the rest
        crash_cfg = remaining[0]
        with out.open("a") as f:
            f.write(json.dumps({"engine": engine, "status": "error",
                                "error": "session crashed (see sweep log)",
                                "session_index": session, **crash_cfg}) + "\n")
        remaining = remaining[1:]
    return 0


def _reset_engines(out: Path, engines: list[str]) -> None:
    """Remove the rows of ``engines`` from ``out``, keeping every other row.

    The reset used to truncate the whole file, which silently deleted other
    engines' measurements when the matrices were collected engine by engine.
    """
    keep = []
    for line in out.open():
        line = line.strip()
        if not line:
            continue
        try:
            d = json.loads(line)
        except json.JSONDecodeError:
            continue
        if d.get("engine") not in engines:
            keep.append(line)
    out.write_text("\n".join(keep) + ("\n" if keep else ""))


def run_cold(engine: str, cfg: dict, out: Path) -> int:
    cmd = [sys.executable, "-u", "-m", "bench.runner", "--engine", engine,
           "--config", json.dumps(cfg), "--out", str(out)]
    proc = subprocess.run(cmd, cwd=ROOT, timeout=ENGINE_TIMEOUT[engine])
    return proc.returncode


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--experiment", default="main")
    ap.add_argument("--sessions", type=int, default=1,
                    help="independent warm sessions (repetitions of the matrix)")
    ap.add_argument("--engines", default="aura,daft,ray,dask")
    ap.add_argument("--list", action="store_true")
    ap.add_argument("--reset", action="store_true",
                    help="drop rows of the engines being run from the "
                         "experiment's JSONL before running (other engines are "
                         "preserved)")
    args = ap.parse_args()

    if args.list:
        for name, fn in EXPERIMENTS.items():
            m = fn()
            print(f"{name:12s} " + " ".join(f"{k}={len(v)}" for k, v in m.items()))
        return 0

    names = list(EXPERIMENTS) if args.experiment == "all" else args.experiment.split(",")
    engines = [e.strip() for e in args.engines.split(",") if e.strip()]
    RAW.mkdir(parents=True, exist_ok=True)
    for name in names:
        matrix = EXPERIMENTS[name]()
        out = RAW / f"{name}.jsonl"
        if args.reset and out.exists():
            _reset_engines(out, engines)
        total = sum(len(v) for k, v in matrix.items() if k in engines)
        print(f"[sweep] {name}: {total} configs x {args.sessions} sessions", flush=True)
        for session in range(args.sessions):
            for engine in engines:
                cfgs = matrix.get(engine) or []
                if not cfgs:
                    continue
                t0 = time.time()
                if name == "coldstart":
                    for cfg in cfgs:
                        run_cold(engine, cfg, out)
                else:
                    run_warm_session(engine, cfgs, out,
                                     seed=session * 977 + sum(map(ord, engine)),
                                     session=session)
                print(f"[sweep]   session {session + 1}/{args.sessions} "
                      f"{engine}: {len(cfgs)} runs in {time.time() - t0:.0f}s",
                      flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
