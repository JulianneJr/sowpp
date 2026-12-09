"""Daft adapter -- *public API only*, no source modification.

Logical plan (identical business logic to every other engine):

    read payload parquet -> add shuffle key -> repartition(num, on=key)
    -> filter on metadata -> UDF over surviving payloads -> collect

Two plans are measured, because Daft's optimiser is good enough to change the
comparison:

``pushdown`` (``pred_pushdown=True``, global predicate only)
    A predicate the optimiser can push below the exchange.  This is Daft's
    strongest plan and the correct baseline for *pushable* predicates.

``opaque`` (``pred_pushdown=False``)
    The same predicate hidden behind a ``@daft.udf``, which the optimiser cannot
    push, so filtering happens after the exchange like in the Aura baseline.
    Used for the non-pushable (partition-adaptive) workload and for the
    apples-to-apples post-shuffle comparison.

Daft has no public API to keep a payload column out of an exchange: the payload
is a column, and ``repartition`` exchanges columns.  That limitation is the
paper's starting point, not an implementation gap in this adapter.
"""
from __future__ import annotations

import time
from pathlib import Path

from .common import (DirSampler, RayObjectStoreSampler, RssSampler, dir_bytes,
                     reset_dir, write_result)


def _build(parquet: str, partitions: int, selectivity: float, udf: str,
           predicate: str = "global", pred_pushdown: bool = True):
    import daft
    from daft import col

    df = daft.read_parquet(parquet)
    df = df.with_column("shuffle_key", (col("id") * 2654435761) % partitions)
    df = df.repartition(partitions, "shuffle_key")

    thr = int(round(selectivity * 10_000))
    if pred_pushdown and predicate == "global":
        df = df.where(((col("id") * 2654435761) % 10_000) < thr)
    else:
        import daft as _d

        # ``@daft.func`` is the row-wise UDF form in Daft >= 0.7; the legacy
        # ``@daft.udf`` decorator no longer receives scalar python values.
        @_d.func(return_dtype=_d.DataType.bool())
        def keep(i: int) -> bool:
            return (i * 2654435761) % 10_000 < thr

        df = df.where(keep(col("id")))

    if udf == "image":
        df = df.select(col("id"),
                       col("payload").decode_image().resize(8, 8).alias("thumb"))
    elif udf == "audio":
        import daft as _d

        # ``@daft.func`` (row-wise, Daft >= 0.7) is the working form; the legacy
        # ``@daft.udf`` decorator fails on plain binary columns in 0.7.26.
        @_d.func(return_dtype=_d.DataType.float64())
        def rms(payload: bytes) -> float:
            from bench.aura.udf import audio_feature

            return audio_feature(payload)[1]

        df = df.select(col("id"), rms(col("payload")).alias("energy"))
    elif udf == "video":
        import daft as _d

        @_d.func(return_dtype=_d.DataType.float64())
        def vbright(payload: bytes) -> float:
            from bench.aura.udf import video_feature

            return video_feature(payload)[1]

        df = df.select(col("id"), vbright(col("payload")).alias("bright"))
    else:
        df = df.select(col("id"))
    return df


def run_warm(config: dict) -> dict:
    """One measured run on an already-initialised Daft runtime."""
    import daft

    shuffle_dir = Path(config.get("shuffle_dir", "/tmp/daft-shuffle"))
    reset_dir(shuffle_dir)
    sampler, os_sampler, dir_sampler = RssSampler(), RayObjectStoreSampler(), DirSampler(shuffle_dir)
    with sampler, os_sampler, dir_sampler:
        t0 = time.perf_counter()
        df = _build(config["parquet"], config["partitions"], config["selectivity"],
                    config.get("udf", "image"),
                    predicate=config.get("predicate", "global"),
                    pred_pushdown=config.get("pred_pushdown", True))
        rows = len(df.to_pylist())
        wall = time.perf_counter() - t0
    return {
        "engine": "daft",
        "runner": "ray",
        "arena": Path(config["parquet"]).stem,
        "partitions": config["partitions"],
        "selectivity": config["selectivity"],
        "predicate": config.get("predicate", "global"),
        "pred_pushdown": config.get("pred_pushdown", True),
        "udf": config.get("udf", "image"),
        "label": config.get("label", ""),
        "rows_out": rows,
        "wall_s": wall,
        "peak_rss_bytes": sampler.peak,
        "tree_rss_peak_bytes": sampler.tree_peak,
        "object_store_peak_bytes": os_sampler.peak,
        "spill_peak_bytes": dir_sampler.peak,
        "shuffle_dir_bytes": dir_bytes(shuffle_dir),
        "engine_version": daft.__version__,
    }


def run(config: dict, out_path: str) -> dict:
    import daft

    daft.set_runner_ray(noop_if_initialized=True)
    res = run_warm(config)
    res["status"] = "ok"
    write_result(out_path, res)
    return res
