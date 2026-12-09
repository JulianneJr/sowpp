# Pointer-First Shuffle — reproducibility package

This repository contains the prototype, the benchmark harness, the raw
measurements and the paper for

> **Pointer-First Shuffle: Lazy Payload Materialisation for Selective Filters
> in Multimodal Pipelines**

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

## 3. Repository map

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

## 4. Plans under test

| Plan | Exchange carries | Materialises |
| --- | --- | --- |
| `baseline` | full payload rows | whole partition, then filters |
| `filter_first` | surviving payload rows | whole partition (ablation: push-down) |
| `pointer_first_eager` | 32-byte frames | everything on arrival (ablation A1) |
| `pointer_first` | 32-byte frames | only survivors, one morsel at a time |
| `daft-pushdown` / `daft-opaque` | payload rows | Daft's optimiser / post-shuffle |
| `ray-postfilter` / `ray-prefilter` | blocks | after / before the exchange |
| `dask` | partitions | after the shuffle |

## 5. Data and honesty notes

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
* `results/raw/` is git-ignored. The aggregates in `results/tables/cells.json`
  and `runs.csv` are committed and are what every number in the paper derives
  from, so the PDF rebuilds without re-running the sweep.

## 6. Licence / provenance

Prototype and harness: this repository.  Datasets retain their original licences
(COCO, ESC-50, PyTorch Vision / MMAction2 demo assets).
