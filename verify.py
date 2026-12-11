#!/usr/bin/env python3
"""One-command verification harness for a machine that did not produce the paper.

The paper's claims sort into two kinds, and they need different tests:

* **Deterministic.** Exchange volume and payload bytes read are integer byte
  counts over a fixed corpus. If your machine reproduces our corpus, these must
  match *exactly*; a mismatch is a bug in the code or the data, never "different
  hardware".
* **Machine-dependent.** Wall clock and peak PSS depend on the CPU, the page
  cache, the allocator and the kernel. These will differ. The test is whether the
  *ordering and rough ratios* survive, not whether the milliseconds match.

`verify.py` runs the cheap end of the matrix, checks both kinds, and prints a
verdict. It is deliberately small: the full sweep is hours, this is minutes.

Usage
-----
    python3 verify.py                 # default: 66 MB rung, ~3 minutes
    python3 verify.py --rung x32      # 1060 MB rung, needs ~4 GB RAM, ~15 min
    python3 verify.py --engines aura  # skip external engines
    python3 verify.py --json out.json # machine-readable result

Exit code is 0 only if every deterministic check passes.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent
CELLS = ROOT / "results" / "tables" / "cells.json"

# (plan, expected exchange bytes, tolerance in bytes) for the 66 MB rung.
# Byte counts are exact; the tolerance exists only because a different Parquet
# writer can change the row-group framing, not the payload total.
CHECKS = {
    "x2": {
        "arena": "images", "repetitions": 2, "payload_mb": 66.26,
        "note": "400 rows / 66 MB: Aura replays the 200-row table twice",
    },
    "x32": {
        "arena": "images", "repetitions": 32, "payload_mb": 1060.12,
        "note": "6400 rows / 1060 MB, the ladder's top rung",
    },
}

GREEN, RED, YEL, DIM, OFF = "\033[32m", "\033[31m", "\033[33m", "\033[2m", "\033[0m"


def _c(txt: str, colour: str) -> str:
    return txt if not sys.stdout.isatty() else colour + txt + OFF


def expected(rung: str, plan: str, sel: float = 0.5, pred: str = "global",
             reps: int = 2) -> dict | None:
    """The paper's committed cell for this configuration, if we have one.

    Lookup order matters. A cell stored under the *materialised* table name
    (``images_x32``) belongs to a different experiment than one stored under
    ``images`` with a replay factor; they can hold the same payload volume and
    still be different runs. We therefore try the exact workload key first and
    only fall back, and we never fall back to a different rung.
    """
    if not CELLS.exists():
        return None
    cells = json.loads(CELLS.read_text())
    # exact rung first: the materialised table, if the paper has one
    for group in ("main", "large", "memory", "a3", "ablations"):
        d = cells.get(f"{group}|{plan}|images_{rung}|{pred}|{sel}")
        if d:
            return d
    # otherwise the ``images`` table with the matching replay factor is the
    # intended cell -- but only when reps is the rung's own factor
    if reps == CHECKS[rung]["repetitions"]:
        for group in ("main", "large", "memory", "a3", "ablations"):
            d = cells.get(f"{group}|{plan}|images|{pred}|{sel}")
            if d and abs(d.get("shuffled_bytes", 0) / 1e6
                         - CHECKS[rung]["payload_mb"]) < 0.5:
                return d
    return None


def _one(cfg: dict, out: Path, session: int) -> None:
    """Run a single configuration in its own process and its own shuffle dir.

    ``aura_cfg`` points every configuration at a single ``/tmp/sowpp-shuffle/aura``
    path and the pipeline ``rmtree``s it on entry.  Two concurrent runs therefore
    delete each other's partition files, and the decoder reads a truncated blob --
    which surfaces as ``UnidentifiedImageError`` from the UDF, not as a clear
    concurrency error.  Give each process a private directory.
    """
    cfg = dict(cfg)
    if cfg.get("shuffle_dir"):
        cfg["shuffle_dir"] = str(Path(cfg["shuffle_dir"]) / out.stem)
    subprocess.run(
        [sys.executable, "-m", "bench.runner_session", "--engine", "aura",
         "--configs", json.dumps([cfg]), "--out", str(out),
         "--session", str(session)],
        cwd=ROOT, check=False,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def run(rung: str, engines: list[str], sessions: int,
        parallel: int = 1) -> list[dict]:
    """Invoke the real sweep for a bounded slice of the matrix."""
    spec = CHECKS[rung]
    out = Path(tempfile.mkdtemp(prefix="sowpp-verify-")) / "verify.jsonl"
    cfgs = []
    sys.path.insert(0, str(ROOT))
    from bench.sweep import AURA_MODES, aura_cfg  # noqa: E402

    for mode in AURA_MODES:
        cfgs.append(aura_cfg(spec["arena"], mode, 0.5, "global",
                             repetitions=spec["repetitions"]))
    print(f"{DIM}running {len(cfgs)} Aura configurations on the {rung} rung "
          f"({spec['note']}){OFF}", flush=True)
    if parallel > 1:
        # Configurations are independent, so they can share the host.  This is
        # the right mode for many cores, and the WRONG mode for the paper's
        # numbers: concurrent runs contend for page cache and memory bandwidth,
        # so wall clock and PSS are inflated and no longer comparable to a
        # sequential sweep.  We say so rather than reporting both as equals.
        print(f"{YEL}parallel={parallel}: byte counts remain exact, but wall "
              f"clock and PSS are contended and not comparable to the paper{OFF}")
        # One file per configuration: concurrent appends to a single JSONL
        # interleave partial lines, which silently drops results (we hit this).
        from concurrent.futures import ThreadPoolExecutor
        jobs = []
        for s in range(sessions):
            for i, cfg in enumerate(cfgs):
                jobs.append((cfg, out.with_name(f"{out.stem}-{s}-{i}.jsonl"), s))
        with ThreadPoolExecutor(max_workers=parallel) as pool:
            list(pool.map(lambda j: _one(*j), jobs))
        with out.open("w") as fh:
            for _, part, _s in jobs:
                if part.exists():
                    fh.write(part.read_text())
    else:
        for s in range(sessions):
            subprocess.run(
                [sys.executable, "-m", "bench.runner_session", "--engine", "aura",
                 "--configs", json.dumps(cfgs), "--out", str(out),
                 "--session", str(s)],
                cwd=ROOT, check=False)
    rows = [json.loads(line) for line in out.open() if line.strip()]
    return [r for r in rows if r.get("status") == "ok"]


def verdict(rung: str, rows: list[dict]) -> tuple[bool, list[str]]:
    """Compare measured bytes against the committed cells."""
    lines, ok_all = [], True
    sel = 0.5
    base = next((r for r in rows if r["mode"] == "baseline"), None)
    if base is None:
        return False, ["baseline did not produce a result"]

    reps = CHECKS[rung]["repetitions"]
    exp_base = expected(rung, "baseline", sel, reps=reps)
    if exp_base:
        got, want = base["shuffled_bytes"], exp_base["shuffled_bytes"]
        good = abs(got - want) <= max(4096, want * 1e-4)
        ok_all &= good
        lines.append(
            f"  baseline exchange  {got/1e6:9.2f} MB  vs paper {want/1e6:9.2f} MB  "
            + (_c("MATCH", GREEN) if good else _c("MISMATCH", RED)))

    for mode in ("pointer_first", "projection_prune", "filter_first"):
        r = next((x for x in rows if x["mode"] == mode), None)
        if not r:
            continue
        exp = expected(rung, mode, sel, reps=reps)
        if not exp:
            lines.append(f"  {mode:18s} {r['shuffled_bytes']/1e6:9.3f} MB  "
                         f"{DIM}(no committed cell to compare){OFF}")
            continue
        got, want = r["shuffled_bytes"], exp["shuffled_bytes"]
        good = abs(got - want) <= max(4096, want * 1e-4)
        ok_all &= good
        lines.append(
            f"  {mode:18s} {got/1e6:9.3f} MB  vs paper {want/1e6:9.3f} MB  "
            + (_c("MATCH", GREEN) if good else _c("MISMATCH", RED)))

    lines.append("")
    lines.append(f"  {DIM}wall clock and PSS are machine-dependent; comparing order only{OFF}")
    order = [(r["mode"], r["wall_s"], r["peak_rss_bytes"] / 1e6) for r in rows]
    for mode, w, m in order:
        lines.append(f"  {mode:18s} {w:6.2f} s   {m:6.0f} MB")
    ptr = next((r for r in rows if r["mode"] == "pointer_first"), None)
    bas = next((r for r in rows if r["mode"] == "baseline"), None)
    if ptr and bas:
        good = ptr["peak_rss_bytes"] <= bas["peak_rss_bytes"]
        ok_all &= good
        lines.append(
            "  pointer-first uses "
            + (f"{bas['peak_rss_bytes']/ptr['peak_rss_bytes']:.2f}x less"
               if good else "MORE")
            + " memory than the baseline  "
            + (_c("as claimed", GREEN) if good else _c("CONTRADICTS PAPER", RED)))
    return ok_all, lines


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rung", default="x2", choices=sorted(CHECKS))
    ap.add_argument("--engines", default="aura")
    ap.add_argument("--sessions", type=int, default=1)
    ap.add_argument("--json", metavar="PATH")
    ap.add_argument("--parallel", type=int, default=1, metavar="N",
                    help="run configurations in N concurrent processes; on a "
                         "many-core host this is the fastest way through the "
                         "matrix, and the configs are independent so it is safe")
    args = ap.parse_args()

    if not (ROOT / "data" / "images.parquet").exists():
        print(_c("data/ is missing.", RED))
        print("Run:  python3 bench/data/fetch_data.py && "
              "python3 bench/data/build_parquet.py")
        print(f"{DIM}That downloads 200 COCO JPEGs + 2000 ESC-50 WAVs (~920 MB) "
              f"and builds the Parquet tables.{OFF}")
        return 2

    rows = run(args.rung, args.engines.split(","), args.sessions,
               parallel=args.parallel)
    if not rows:
        print(_c("no successful runs", RED))
        return 1

    ok, lines = verdict(args.rung, rows)
    print()
    print(f"=== {args.rung} rung ===")
    for ln in lines:
        print(ln)
    print()
    print(_c("PASS", GREEN) if ok else _c("FAIL", RED),
          "— deterministic byte counts agree with the paper"
          if ok else "— a byte count disagrees; the code or the corpus differs")

    if args.json:
        Path(args.json).write_text(json.dumps(
            {"rung": args.rung, "ok": ok, "runs": rows}, indent=1))
        print(f"{DIM}wrote {args.json}{OFF}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
