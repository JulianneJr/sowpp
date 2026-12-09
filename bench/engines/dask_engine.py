"""Dask (distributed DataFrame) adapter -- third external baseline.

    dd.read_parquet -> assign(key) -> shuffle(on=key) -> filter
    -> map_partitions(UDF)

Dask's shuffle exchanges whole partitions, payload column included, and exposes
no public knob to exchange a pointer column while keeping payloads in place.
Dask is included because it shares Daft's lazy, block-granular model without its
multimodal operators -- which separates "execution-model primitive" from
"payload handling" in the attribution (§5.4).
"""
from __future__ import annotations

import os
import time
from pathlib import Path

from .common import DirSampler, RssSampler, dir_bytes, reset_dir, write_result

_CLUSTER: dict = {}


def _client(config: dict):
    import dask
    from dask.distributed import Client, LocalCluster

    if "client" in _CLUSTER:
        return _CLUSTER["client"]
    shuffle_dir = Path(config.get("shuffle_dir", "/tmp/dask-shuffle"))
    reset_dir(shuffle_dir)
    dask.config.set({"temporary-directory": str(shuffle_dir),
                     "dataframe.shuffle.method": "disk"})
    cluster = LocalCluster(
        n_workers=1,
        threads_per_worker=int(os.environ.get("SOWPP_DASK_WORKERS", os.cpu_count() or 1)),
        memory_limit=config.get("memory_limit", "2GB"),
        local_directory=str(shuffle_dir / "worker"),
        dashboard_address=None, silence_logs=50)
    client = Client(cluster)
    _CLUSTER.update({"client": client, "cluster": cluster})
    return client


def _apply(part, udf_name: str):
    from bench.aura.udf import get_udf

    udf = get_udf(udf_name)
    part = part.copy()
    part["feat"] = [udf(b)[1] for b in part["payload"]]
    return part[["id", "feat"]]


def run_warm(config: dict) -> dict:
    import dask
    import dask.dataframe as dd

    _client(config)
    shuffle_dir = Path(config.get("shuffle_dir", "/tmp/dask-shuffle"))
    sampler, dir_sampler = RssSampler(), DirSampler(shuffle_dir)
    with sampler, dir_sampler:
        t0 = time.perf_counter()
        df = dd.read_parquet(config["parquet"])
        parts = config["partitions"]
        sel = int(round(config["selectivity"] * 10_000))
        df = df.assign(shuffle_key=(df["id"] * 2654435761) % parts)
        df = df.shuffle("shuffle_key", npartitions=parts)
        df = df[(df["id"] * 2654435761) % 10_000 < sel]
        df = df.map_partitions(
            _apply, config.get("udf", "image"),
            meta={"id": "int64", "feat": "float64"}, align_dataframes=False)
        rows = int(df.shape[0].compute())
        wall = time.perf_counter() - t0
    return {
        "engine": "dask",
        "arena": Path(config["parquet"]).stem,
        "partitions": parts,
        "selectivity": config["selectivity"],
        "predicate": config.get("predicate", "global"),
        "label": config.get("label", ""),
        "rows_out": rows,
        "wall_s": wall,
        "peak_rss_bytes": sampler.peak,
        "tree_rss_peak_bytes": sampler.tree_peak,
        "spill_peak_bytes": dir_sampler.peak,
        "shuffled_bytes": dir_bytes(shuffle_dir),
        "engine_version": dask.__version__,
    }


def run(config: dict, out_path: str) -> dict:
    try:
        res = run_warm(config)
        res["status"] = "ok"
    finally:
        if "client" in _CLUSTER:
            _CLUSTER["client"].close()
            _CLUSTER["cluster"].close()
            _CLUSTER.clear()
    write_result(out_path, res)
    return res
