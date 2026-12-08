#!/usr/bin/env python3
"""Isolated, one-configuration-per-process benchmark driver.

Usage
-----
    python -m bench.runner --engine aura --config '<json>' --out results/raw/x.jsonl

Every configuration runs in a *fresh* interpreter (the sweep tool shells out to
this module), which removes cross-run contamination of allocator state, page
cache residency and engine thread pools -- the main methodological hazard when
benchmarking payload-heavy shuffles.
"""
from __future__ import annotations

import argparse
import json
import sys
import traceback
from pathlib import Path


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--engine", required=True,
                    choices=["aura", "daft", "ray", "dask"])
    ap.add_argument("--config", required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    cfg = json.loads(args.config)

    try:
        if args.engine == "aura":
            from bench.engines.aura_adapter import run as run_aura
            res = run_aura(cfg, args.out)
        elif args.engine == "daft":
            from bench.engines.daft_engine import run as run_daft
            res = run_daft(cfg, args.out)
        elif args.engine == "ray":
            from bench.engines.ray_engine import run as run_ray
            res = run_ray(cfg, args.out)
        else:
            from bench.engines.dask_engine import run as run_dask
            res = run_dask(cfg, args.out)
        print(json.dumps({k: v for k, v in res.items()
                          if isinstance(v, (int, float, str, bool))}))
    except Exception as exc:  # keep the sweep going; record the failure
        err = {
            "engine": args.engine,
            "status": "error",
            "error": f"{type(exc).__name__}: {exc}",
            "traceback": traceback.format_exc()[-4000:],
            **cfg,
        }
        from bench.engines.common import write_result
        write_result(args.out, err)
        print(json.dumps({"status": "error", "error": err["error"]}), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
