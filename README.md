# Pointer-First Shuffle — reproducibility package

This repository contains the prototype, the benchmark harness, the raw
measurements and the paper for

> **Pointer-First Shuffle: Lazy Payload Materialisation for Selective Filters
> in Multimodal Pipelines**

* **Run it yourself:** [`RUNNING.md`](RUNNING.md) — one command gets a verdict
  (`python3 verify.py`), including what the data download is and what a
  different machine can and cannot reproduce.
* **Paper (PDF):** [`paper/sowpp-paper.pdf`](paper/sowpp-paper.pdf)
* **Paper source (Typst, ACM SIGOPS layout):** [`paper/main.typ`](paper/main.typ)
* **Raw measurements:** [`results/raw/`](results/raw) (JSONL, one line per run)
* **Generated tables/figures:** [`results/tables/`](results/tables),
  [`paper/figures/`](paper/figures)

---

## 1. The claim in one paragraph

A shuffle in a multimodal pipeline moves payload bytes because the payload is a
*column*, and block-granular engines materialise a whole partition before the
predicate runs. If the exchange instead carries a 32-byte
`(id, partition, offset, length, score)` frame and the reducer filters on
metadata before dereferencing, the payload movement collapses — but only engines
with a **global blob pointer** and **reference counting** can express that.
Aura has both; Daft, Ray Data and Dask do not, and this repository measures the
consequence across images, audio and video.

## 2. Quick start

> **No data in this repository.** The corpora are downloaded from public sources
> (~920 MB, two commands, `bench/data/`). Details in
> [`RUNNING.md`](RUNNING.md) §3.

```bash
python3 -m pip install -r requirements.txt
python3 bench/data/fetch_data.py && python3 bench/data/build_parquet.py
python3 verify.py                    # ~1 min -> PASS / FAIL against the paper
```

Original walkthrough of every step:

```bash
python3 -m pip install -r requirements.txt

# 1. data (real corpora, ~1 GB, git-ignored)
python3 bench/data/fetch_data.py          # COCO subset, ESC-50, MP4 clips
python3 bench/data/build_parquet.py      # Parquet tables + payload variants

# 2. correctness first (fails loudly if an engine adapter is wrong)
python3 -m bench.tests.test_lifetime
python3 -m bench.tests.test_engines --include-external

# 3. experiments (each matrix is resumable and crash-tolerant)
python3 -m bench.sweep --list
python3 -m bench.sweep --experiment main --sessions 2 --engines aura,daft,dask
python3 -m bench.sweep --experiment memory --sessions 2

# 4. paper
python3 paper/make_figures.py            # figures + tables from results/raw
python3 paper/build.py                   # -> paper/sowpp-paper.pdf
```

Everything is measured on a *warm session* (engine initialised once, shuffle
directory re-created per run) except the `coldstart` experiment. Peak memory is
proportional set size (PSS) of the whole process tree, sampled every 20 ms.

## 3. Where the paper argues from

The paper opens with three deployment shapes (Section 2) before any mechanism,
because that is the decision a reader actually has to make:

| Deployment | The measured number that decides it |
| --- | --- |
| Speech curation, 50k clips, loudness gate | exchange 441 MB -> 32.0 KB per 1k rows; 50k-clip backlog 48 s -> 13 s |
| Photo re-encoding, per-shard quality gate | 20.2 concurrent 1060 MB tasks per node vs 7.3; 3.4x throughput |
| Nightly job at the memory ceiling | 1060 MB task finishes at 458 MB peak on a 3.85 GB node; no external engine completes it |

Every figure in that section is a cell in `results/tables/cells.json` rescaled
arithmetically by `paper/make_figures.py` into `paper/numbers.typ`; the
rescalings (25x backlog, tasks-per-node from a 3.85 GB budget less a 512 MB
reservation) are stated in the paper, and the prose interpolates them rather
than typing them. Section 2.4 says where each rescaling stops being trustworthy.

## 4. The three equations a reader can reuse

Section 4.1 states the design as three predictions rather than a pile of
measurements, so another team can apply them without reproducing our rig:

| # | Prediction | What transfers |
| --- | --- | --- |
| 1 | Exchange ratio `R ≈ f / b̄` (frame size over mean payload) | No engine constant; holds for any exchange that adopts pointer frames |
| 2 | Reducer memory `M = αV + M₀`, with α = 0.303 (R² = 0.988) for eager and 0.0009 for late | The *slope* transfers; the intercept `M₀` is this prototype's footprint |
| 3 | Predicate invariance: if `φ(r)` depends only on columns the exchange preserves, push-down is legal and this technique buys nothing | A property of the predicate, not a heuristic |

`paper/tables/table_memfit.typ` is the measured-vs-fit residual table (Table 5),
so a reader can disagree with the fit before trusting the conclusions. Section 4.2
separates what a retrofit must change (two primitives) from what it must not
(scheduler, wire protocol, fault tolerance, query language).

## 4b. The baseline that can beat us

`projection_prune` (A3) is standard column pruning: the planner drops the payload
column from the exchange and ships only the predicate columns plus the arena
address. On the partition-adaptive workload at 1060 MB it is statistically
indistinguishable from pointer-first (0.205 MB of exchange both, 13.79 s vs
13.13 s, 209 MB vs 209 MB). The paper reports this first, in Section 6.6, before
any external engine, because a baseline that matches you is more informative than
one that loses.

What pointer-first adds is what pruning cannot express: payloads stored inline in
the row (nothing to prune to), multi-consumer reuse (a pruned projection re-reads;
a pointer keeps the bytes live and releases them once), and ownership across a
shuffle. If none of those apply, adopt pruning — it is a planner change, not a
runtime one.

## 5. Repository map

| Path | What it is |
| --- | --- |
| `bench/aura/blobstore.py` | Global blob pointer + reference-counted arena store |
| `bench/aura/engine.py` | The five plans: `baseline`, `filter_first`, `pointer_first_eager`, `pointer_first` |
| `bench/aura/udf.py` | Real payload UDFs (JPEG/WebP decode, WAV/FLAC energy, MP4 frames) |
| `bench/engines/daft_engine.py` | Daft adapter, public API only — see [`bench/engines/README-daft.md`](bench/engines/README-daft.md) |
| `bench/engines/ray_engine.py` | Ray Data adapter (post-shuffle and pre-filter plans) |
| `bench/engines/dask_engine.py` | Dask distributed-DataFrame adapter |
| `bench/sweep.py` | Declarative experiment matrices, warm sessions, crash retries |
| `bench/analyze.py`, `paper/make_figures.py` | Aggregation → tables and figures |
| `bench/tests/` | Lifetime-rule unit tests and cross-engine correctness oracle |

## 6. Plans under test

| Plan | Exchange carries | Materialises |
| --- | --- | --- |
| `baseline` | full payload rows | whole partition, then filters |
| `filter_first` | surviving payload rows | whole partition (ablation: push-down) |
| `pointer_first_eager` | 32-byte frames | everything on arrival (ablation A1) |
| `projection_prune` | metadata only, no payload column (A3) | survivors, via the arena address |
| `pointer_first` | 32-byte frames | only survivors, one morsel at a time |
| `daft-pushdown` / `daft-opaque` | payload rows | Daft's optimiser / post-shuffle |
| `ray-postfilter` / `ray-prefilter` | blocks | after / before the exchange |
| `dask` | partitions | after the shuffle |

## 7. Data and honesty notes

* All payloads are **real** files from COCO-2017 val (via `lightly-ai/coco128_yolo`),
  ESC-50 and public demo clips. Row-replayed tables (`images_x8/16/32`) scale the
  row count while keeping every payload byte real.
* `data/` is git-ignored; `bench/data/*.py` regenerates it deterministically.
* Failed runs (OOM, timeout) are kept in `results/raw` with `status: "error"` and
  are reported as failures in the paper, not silently dropped.
* Only Aura and Dask expose a payload-byte counter. Ray Data's hash-shuffle
  counter never matched in our parser and came back zero, and Daft has none at
  all, so the paper never compares exchange volume across all four engines; Ray
  and Daft are drawn absent rather than at zero.
* **Field-name trap.** `cells.json` stores peak proportional set size under the
  key `peak_rss_bytes`. The sampler reads `/proc/*/smaps_rollup` and only falls
  back to RSS if that file is unreadable (never observed on the ladder runs).
  Reproduce memory figures from `peak_rss_bytes`; `tree_rss_peak_bytes` is the
  raw-RSS cross-check and is larger because shared pages are double-counted.
* `results/raw/` is git-ignored. The aggregates in `results/tables/cells.json`
  and `runs.csv` are committed and are what every number in the paper derives
  from, so the PDF rebuilds without re-running the sweep.

## 8. Licence / provenance

Prototype and harness: this repository.  Datasets retain their original licences
(COCO, ESC-50, PyTorch Vision / MMAction2 demo assets).
