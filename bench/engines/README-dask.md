# Dask baseline

`dask.dataframe` shares Daft's lazy, block-granular model without its multimodal
types, which makes it useful for separating "execution-model primitive" from
"payload handling" in the attribution.

## Pipeline

```python
df = dd.read_parquet(path)
df = df.assign(shuffle_key=(df["id"] * 2654435761) % P)
df = df.shuffle("shuffle_key", npartitions=P)      # disk-backed exchange
df = df[(df["id"] * 2654435761) % 10_000 < q]
df = df.map_partitions(udf, meta={"id": "int64", "feat": "float64"})
rows = int(df.shape[0].compute())
```

* Version: `dask 2026.11`, `distributed` `LocalCluster(n_workers=1,
  threads_per_worker=cpu_count())`, `dataframe.shuffle.method="disk"`.
* Local directory and `temporary-directory` are set to the experiment's shuffle
  dir so that shuffle spill is measured, not just written to `/tmp`.
* Exchange volume = peak bytes in that directory (a disk-shuffle proxy, since
  Dask does not expose bytes-per-operator); it is labelled as a proxy in the
  paper.
