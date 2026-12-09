"""Adapter that exposes the Aura operator-layer prototype to the drivers."""
from __future__ import annotations

import time
from pathlib import Path

from bench.aura.engine import RunSpec, run_once


def _spec(config: dict) -> RunSpec:
    return RunSpec(
        arena=config["arena"],
        mode=config["mode"],
        predicate=config.get("predicate", "global"),
        selectivity=config["selectivity"],
        partitions=config["partitions"],
        udf=config.get("udf", "image"),
        repetitions=config.get("repetitions", 1),
        zipf_skew=config.get("zipf_skew", 0.0),
        udf_enabled=config.get("udf_enabled", True),
        label=config.get("label", ""),
    )


def run_warm(config: dict) -> dict:
    root = Path(config["data_root"])
    arena_dir = Path(config["arena_dir"])
    work = Path(config.get("shuffle_dir", "/tmp/aura-shuffle"))
    spec = _spec(config)
    t0 = time.perf_counter()
    res = run_once(spec, root, arena_dir, work)
    wall_incl_prep = time.perf_counter() - t0
    return {
        "engine": "aura",
        "mode": config["mode"],
        "arena": config["arena"],
        "partitions": config["partitions"],
        "selectivity": config["selectivity"],
        "predicate": spec.predicate,
        "udf": spec.udf,
        "repetitions": spec.repetitions,
        "zipf_skew": spec.zipf_skew,
        "label": config.get("label", ""),
        "rows_in": res.rows_in,
        "rows_out": res.rows_out,
        "wall_s": res.wall_s,
        "wall_incl_prep_s": wall_incl_prep,
        "shuffled_bytes": res.shuffled_bytes,
        "payload_bytes_read": res.payload_bytes_read,
        "blob_bytes_read": res.extra.get("blob_bytes_read", 0),
        "blobs_fetched": res.extra.get("blobs_fetched", 0),
        "pins": res.extra.get("pins", 0),
        "refs_outstanding": res.extra.get("refs_outstanding", 0),
        "peak_rss_bytes": res.peak_rss_bytes,
        "tree_rss_peak_bytes": res.extra.get("tree_rss_peak_bytes", 0),
        "checksum": res.checksum,
        "stages_s": res.stages_s,
        "engine_version": "aura-op-0.1",
    }


def run(config: dict, out_path: str) -> dict:
    from .common import write_result

    res = run_warm(config)
    write_result(out_path, res)
    return res
