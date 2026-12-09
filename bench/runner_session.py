#!/usr/bin/env python3
"""Warm-session driver: many configurations, one engine initialisation.

Cold-start cost (interpreter start, Ray/Dask bootstrap) can dominate a
single-shot measurement of a small pipeline.  This driver initialises the
engine **once**, then executes a list of configurations back-to-back, timing
only the pipeline execution and rebuilding the shuffle directory between runs.
Cold-start numbers are measured separately by ``bench/runner.py`` and reported
as such in the paper (Sec. 5.1).
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time
import traceback


def _prepare(engine: str):
    if engine == "daft":
        import daft
        daft.set_runner_ray(noop_if_initialized=True)
        from bench.engines.daft_engine import run_warm
        return run_warm
    if engine == "ray":
        import ray
        ray.init(num_cpus=int(os.environ.get("SOWPP_RAY_CPUS", os.cpu_count() or 1)),
                 include_dashboard=False, log_to_driver=False,
                 object_store_memory=512 * 1024 ** 2,
                 _temp_dir="/tmp/ray-sowpp-warm", ignore_reinit_error=True)
        from bench.engines.ray_engine import run_warm
        return run_warm
    if engine == "dask":
        from bench.engines.dask_engine import run_warm
        return run_warm
    from bench.engines.aura_adapter import run_warm
    return run_warm


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--engine", required=True,
                    choices=["aura", "daft", "ray", "dask"])
    ap.add_argument("--configs", required=True, help="JSON list of configs")
    ap.add_argument("--out", required=True)
    ap.add_argument("--session", type=int, default=0,
                    help="session index stamped on every row (resume scope)")
    args = ap.parse_args()
    cfgs = json.loads(args.configs)
    runner = _prepare(args.engine)
    limit = float(os.environ.get("SOWPP_CFG_TIMEOUT", "600"))

    class _Timeout(Exception):
        pass

    def _alarm(signum, frame):
        raise _Timeout(f"configuration exceeded {limit:.0f}s")

    class _Duplicate(Exception):
        pass

    for k, cfg in enumerate(cfgs, 1):
        t0 = time.time()
        old = signal.signal(signal.SIGALRM, _alarm)
        signal.setitimer(signal.ITIMER_REAL, limit)
        try:
            res = runner(cfg)
            res["status"] = "ok"
        except Exception as exc:
            res = {"status": "error", "error": f"{type(exc).__name__}: {exc}",
                   "traceback": traceback.format_exc()[-3000:], **cfg}
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, old)
        res["engine"] = args.engine
        res["session_index"] = args.session
        res["session_run_index"] = k
        res["session_elapsed_s"] = time.time() - t0
        with open(args.out, "a") as f:
            f.write(json.dumps(res) + "\n")
        print(f"{k}/{len(cfgs)} {args.engine} sel={cfg['selectivity']} "
              f"pred={cfg.get('predicate')} mode={cfg.get('mode', cfg.get('ray_mode', ''))} "
              f"-> {res['status']} {res.get('wall_s', 0):.2f}s", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
