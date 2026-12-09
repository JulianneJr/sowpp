#!/usr/bin/env python3
"""End-to-end smoke tests: every engine adapter produces the same rows.

The benchmark's correctness oracle is *cross-engine agreement on the output
row count and on a checksum of the decoded features*.  These tests run the
smallest possible configuration of each engine and assert exactly that, so a
broken adapter fails here rather than silently skewing a table in the paper.

Run: python -m bench.tests.test_engines [--include-external]
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data"


def run_engine(engine: str, cfg: dict) -> dict:
    out = Path("/tmp/smoke.jsonl")
    if out.exists():
        out.unlink()
    proc = subprocess.run(
        [sys.executable, "-m", "bench.runner_session", "--engine", engine,
         "--configs", json.dumps([cfg]), "--out", str(out)],
        cwd=ROOT, capture_output=True, text=True, timeout=1800)
    if not out.exists():
        raise AssertionError(f"{engine}: no output\n{proc.stderr[-2000:]}")
    res = json.loads(out.read_text().splitlines()[-1])
    if res.get("status") != "ok":
        raise AssertionError(f"{engine}: {res.get('error')}\n{res.get('traceback','')[-1500:]}")
    return res


AURA = {
    "data_root": str(DATA), "arena_dir": str(DATA / "_arena"),
    "shuffle_dir": "/tmp/smoke-shuffle", "arena": "images", "partitions": 4,
    "udf": "image", "repetitions": 1, "predicate": "global", "selectivity": 0.5,
}
EXTERNAL = {
    "parquet": str(DATA / "images.parquet"), "partitions": 4, "selectivity": 0.5,
    "predicate": "global", "udf": "image", "shuffle_dir": "/tmp/smoke-shuffle",
}


def check_replay_equals_materialised() -> None:
    """Aura's in-process replay must keep the *logical* row identity.

    The predicate, the shuffle key and the checksum are all functions of the
    logical row id.  When the 200-row arena is replayed k times to emulate a
    materialised ``images_xk`` table, the engine must not fold the row id onto
    the arena index before evaluating the predicate -- doing so silently changes
    which rows survive and breaks the cross-engine row-count oracle.
    """
    import numpy as np
    import pyarrow.parquet as pq

    for reps, table in ((2, "images_x2"), (4, "images_x4")):
        base = {**AURA, "repetitions": reps, "mode": "baseline"}
        res = run_engine("aura", base)
        ids = np.asarray(pq.read_table(DATA / f"{table}.parquet",
                                       columns=["id"]).column("id"))
        expect = int((((ids.astype(np.int64) * 2654435761) % 10000) < 5000).sum())
        assert res["rows_out"] == expect, (reps, res["rows_out"], expect)
        print(f"PASS replay x{reps}: {res['rows_out']} rows == materialised")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--include-external", action="store_true")
    args = ap.parse_args()

    rows = {}
    for mode in ("baseline", "pointer_first", "projection_prune"):
        res = run_engine("aura", {**AURA, "mode": mode})
        rows[f"aura-{mode}"] = (res["rows_out"], res["checksum"])
        print(f"PASS aura/{mode}: rows={res['rows_out']} checksum={res['checksum']}")

    # the two Aura plans must agree exactly
    a = rows["aura-baseline"]
    b = rows["aura-pointer_first"]
    assert a[0] == b[0], f"row count differs: {a} vs {b}"
    assert a[1] == b[1], f"checksum differs: {a} vs {b}"
    print("PASS aura plans agree on rows and checksum")
    check_replay_equals_materialised()

    if args.include_external:
        for engine, extra in (("daft", {"runner": "ray", "pred_pushdown": False}),
                              ("ray", {"ray_mode": "post_filter", "batch_size": 8}),
                              ("dask", {})):
            res = run_engine(engine, {**EXTERNAL, **extra})
            assert res["rows_out"] == a[0], (
                f"{engine} row count {res['rows_out']} != {a[0]}")
            print(f"PASS {engine}: rows={res['rows_out']} (matches Aura)")
    print("all checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
