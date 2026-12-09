"""Ray Data adapter (measured, not only qualitative).

    read_parquet -> map(add key) -> repartition(hash) -> filter -> map_batches(UDF)

Two plans:

``post_filter``
    Filter after the exchange: the block-granular plan Ray Data produces for an
    opaque predicate, i.e. the comparison point for late materialisation.

``pre_filter``
    Filter before the exchange -- the only public-API workaround for pushable
    predicates.  It changes *where* the filter runs, not what the exchange
    moves, which is why it cannot reproduce late materialisation.

Memory discipline
-----------------
Ray Data's streaming executor operates on *blocks* (Arrow batches), and a block
that carries a payload column is materialised in full.  To keep the comparison
honest on a 4 GB node we cap the block size (``batch_size``) and record it, and
we let Ray's own object store spilling do its job instead of hand-tuning it.
The bytes the hash-shuffle reduce operator receives are read from Ray's own
operator stats (``bytes_inputs_received``), a real data-movement number.
"""
from __future__ import annotations

import os
import re
import time
from pathlib import Path

from .common import (DirSampler, RayObjectStoreSampler, RssSampler, dir_bytes,
                     reset_dir, write_result)


def _walk(node):
    yield node
    for child in getattr(node, "children", []) or []:
        yield from _walk(child)


def _shuffle_reduce_input_bytes(stats) -> int:
    total = 0
    for root in stats:
        if isinstance(root, str):
            m = re.findall(
                r"HashShuffleReduce.*?\n(?:.*?\n)*?.*?Output size bytes per block:"
                r" [\d.]+ \w+ min, [\d.]+ \w+ max, [\d.]+ \w+ mean, (\d+) total", root)
            if m:
                total += int(m[-1])
            continue
        for op in _walk(root):
            if "ShuffleReduce" in type(op).__name__:
                total += int(getattr(op, "extra_metrics", {})
                             .get("bytes_inputs_received", 0) or 0)
    return total


_UDF_BATCH = {}


def _batch_fn(udf_name: str):
    if udf_name in _UDF_BATCH:
        return _UDF_BATCH[udf_name]

    def fn(batch):
        from bench.aura.udf import get_udf

        udf = get_udf(udf_name)
        return {"feat": [udf(b)[1] for b in batch["payload"]]}

    _UDF_BATCH[udf_name] = fn
    return fn


def _apply_udf(ds, udf_name: str, batch_size: int):
    """Run the payload-consuming UDF over survivors.

    For images we use Daft-equivalent work: decode (PIL) + 8x8 grayscale resize
    + mean, executed *vectorised over the batch* -- Ray Data's fast path.  For
    audio/video the extractor is row-wise, also over a bounded batch.
    """
    if udf_name == "image":
        import io

        import numpy as np
        from PIL import Image

        def fn(batch):
            imgs = []
            for p in batch["payload"]:
                im = Image.open(io.BytesIO(p)).convert("L").resize((8, 8))
                imgs.append(np.asarray(im, dtype=np.float32).mean() / 255.0)
            return {"thumb_mean": imgs}

        return ds.map_batches(fn, batch_format="numpy", batch_size=batch_size)
    return ds.map_batches(_batch_fn(udf_name), batch_format="numpy",
                          batch_size=batch_size)


def run_warm(config: dict) -> dict:
    import ray
    import ray.data as rd

    shuffle_dir = Path(config.get("shuffle_dir", "/tmp/ray-shuffle"))
    reset_dir(shuffle_dir)
    ctx = ray.data.DataContext.get_current()
    ctx.execution_options.locality_with_output = False
    ctx.enable_progress_bars = False

    sampler, os_sampler, dir_sampler = RssSampler(), RayObjectStoreSampler(), DirSampler(shuffle_dir)
    with sampler, os_sampler, dir_sampler:
        t0 = time.perf_counter()
        ds = rd.read_parquet(config["parquet"])
        parts = config["partitions"]
        sel = int(round(config["selectivity"] * 10_000))
        mode = config.get("ray_mode", "post_filter")
        if mode == "pre_filter":
            ds = ds.filter(lambda r: (r["id"] * 2654435761) % 10_000 < sel)
        ds = ds.map(lambda r: {"id": r["id"], "payload": r["payload"],
                               "shuffle_key": (r["id"] * 2654435761) % parts})
        ds = ds.repartition(parts, keys=["shuffle_key"])
        if mode != "pre_filter":
            ds = ds.filter(lambda r: (r["id"] * 2654435761) % 10_000 < sel)
        ds = _apply_udf(ds, config.get("udf", "image"),
                        int(config.get("batch_size", 16)))
        dsm = ds.materialize()
        rows = dsm.count()
        exchange_bytes = _shuffle_reduce_input_bytes(dsm.stats())
        wall = time.perf_counter() - t0
    return {
        "engine": "ray",
        "ray_mode": mode,
        "arena": Path(config["parquet"]).stem,
        "partitions": parts,
        "selectivity": config["selectivity"],
        "predicate": config.get("predicate", "global"),
        "batch_size": config.get("batch_size", 16),
        "label": config.get("label", ""),
        "rows_out": rows,
        "wall_s": wall,
        "peak_rss_bytes": sampler.peak,
        "tree_rss_peak_bytes": sampler.tree_peak,
        "object_store_peak_bytes": os_sampler.peak,
        "spill_peak_bytes": dir_sampler.peak,
        "shuffled_bytes": exchange_bytes,
        "engine_version": ray.__version__,
    }


def run(config: dict, out_path: str) -> dict:
    import ray

    ray.init(num_cpus=int(os.environ.get("SOWPP_RAY_CPUS", os.cpu_count() or 1)),
             include_dashboard=False, log_to_driver=False,
             object_store_memory=config.get("object_store_bytes", 512 * 1024 ** 2),
             _temp_dir=config.get("ray_temp", "/tmp/ray-sowpp"),
             ignore_reinit_error=True)
    try:
        res = run_warm(config)
        res["status"] = "ok"
    finally:
        ray.shutdown()
    write_result(out_path, res)
    return res
