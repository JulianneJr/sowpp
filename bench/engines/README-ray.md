# Ray Data baseline

`Ray Data` is the data layer of the Ray ecosystem. It streams *blocks* through
operators and has no query optimiser, so it is the natural "engine without
push-down, without multimodal types" comparison point.

## Pipeline

```python
ds = ray.data.read_parquet(path)
ds = ds.filter(pred) if plan == "pre_filter" else ds           # pushable only
ds = ds.map(lambda r: {**r, "shuffle_key": (r["id"] * 2654435761) % P})
ds = ds.repartition(P, keys=["shuffle_key"])                   # hash exchange
ds = ds.filter(pred) if plan == "post_filter" else ds
ds = ds.map_batches(udf, batch_format="numpy", batch_size=B)   # decode survivors
rows = ds.materialize().count()
```

* Version: `ray==2.61.0`, local cluster, `num_cpus = os.cpu_count()`,
  `object_store_memory = 512 MB`, dashboard disabled.
* `post_filter` is the block-granular plan Ray produces for an opaque predicate;
  `pre_filter` is the only public-API workaround for pushable predicates.
* **Exchange volume is measured**, not estimated: it is the
  `bytes_inputs_received` counter of the `HashShuffleReduce` operator in
  `ds.stats()`.
* `batch_size` bounds the resident set of a block; we report the value used and
  treat it as a Ray tuning parameter (it is the analogue of a morsel size).

## What it shows

Ray Data is fast for small payloads (it is the closest in absolute time to the
Aura prototype on 200 rows) and becomes memory-bound as payloads grow: it is
killed by the node OOM handler at 0.27 GB of payload on a 3.85 GB node. The
`pre_filter` plan is the interesting near-miss — moving the filter before the
exchange recovers *some* of the payload saving, but only for pushable
predicates.
