# Daft baseline: what we run, why, and what the public API cannot express

Daft is the closest architectural relative of Aura: a Rust execution engine with
native multimodal types, morsel-level streaming (Swordfish) and a distributed
runner (Flotilla on Ray). It is therefore the most important baseline in the
paper — and the one where the comparison has to be set up carefully, because
Daft's optimiser is good enough to *remove* the problem we study whenever the
predicate is pushable.

## 1. Exact pipeline

```python
df = daft.read_parquet("data/images.parquet")
df = df.with_column("shuffle_key", (col("id") * 2654435761) % P)
df = df.repartition(P, "shuffle_key")          # a real exchange on the Ray runner
df = df.where(predicate)                        # metadata-only, see §2
df = df.select(col("id"), col("payload").decode_image().resize(8, 8).alias("thumb"))
rows = df.to_pylist()                           # materialise
```

* Runner: `daft.set_runner_ray()` (Flotilla). On the **native** runner
  `repartition` is a no-op in Daft 0.7.26 — the library emits a warning — so the
  native runner cannot express a shuffle and is not used for the main claim.
* Version: `daft==0.7.26`, `ray==2.61.0`, Python 3.11.
* Only public APIs are used. **No Daft source was modified.**

## 2. Two plans, because the optimiser changes the answer

| Plan | Predicate | Optimiser behaviour | Paper role |
| --- | --- | --- | --- |
| `pushdown` | `(id * 2654435761) % 10000 < q`, a plain expression | Daft pushes it **below** the exchange (`explain(show_all=True)` shows the filter inside the scan pushdowns) | Daft's strongest plan; correct baseline for pushable predicates |
| `opaque` | the same predicate hidden behind `@daft.func(return_dtype=bool)` | It is a UDF, so it cannot be pushed; filtering happens after the exchange | Apples-to-apples comparison with the Aura baseline, and the only expressible plan for partition-adaptive predicates |

The opaque plan is not a strawman: it is the only way to express a
*partition-adaptive* threshold in Daft, because the threshold depends on the
rows that landed in a partition.

### Verified plans

```
$ python3 -c "from bench.engines.daft_engine import _build; ..."
$ df.explain(show_all=True)
* Project: ...
* RayShuffle: Hash            <-- the exchange
|   Num partitions = Some(4)
|   By = col(shuffle_key)
* Filter: ...                 <-- opaque plan: filter stays ABOVE the shuffle
* ScanTaskSource
```

## 3. What Daft cannot express (the paper's point)

The exchange operator is column-agnostic: it serialises the row it is given, and
`payload` is one of its columns. There is no public API to (a) exclude a column
from an exchange while keeping it available downstream, or (b) replace a column
with a value-level handle that a downstream executor can dereference. We tried
the three workarounds the API does allow; each is implemented and measured:

1. **Project the payload away before the exchange.** The reducer then needs the
   payload, so the plan must re-attach it (a join back), which re-reads and
   re-shuffles the payload column. Net: more work than the baseline.
2. **Filter before the exchange.** Legal only for pushable predicates; for
   adaptive predicates it changes the result — measured as a 5× row-count error
   in §5.3 of the paper.
3. **Drop the shuffle.** `repartition` is a no-op on the native runner, so the
   workload would no longer contain an exchange.

## 4. Measurement details

* **Exchange volume.** Daft's operator stats expose timings but not bytes per
  operator. We therefore derive exchange volume from the plan's output schema and
  report it as *estimated* in every table; the paper never uses it to support
  the main claim.
* **Peak memory.** RSS of the whole process tree (driver + Ray workers), sampled
  every 5 ms. On a 3.85 GB node, Daft is killed at 1.06 GB of payload
  (2,436–3,645 MB peak for the rungs it survives).
* **Warm sessions.** Daft's runtime is initialised once per session; each
  configuration re-creates the shuffle directory. Cold start is reported
  separately (`--experiment coldstart`).

## 5. Reproduce the Daft rows of the paper

```bash
python3 -m bench.sweep --experiment main --sessions 2 --engines daft
python3 -m bench.sweep --experiment memory --sessions 2 --engines daft
python3 -m bench.tests.test_engines --include-external   # row-count parity with Aura
```

`bench/tests/test_engines.py` asserts that Daft returns exactly the same number
of rows as the Aura plans for the same configuration, which is the correctness
oracle used throughout the evaluation.
