# Multimodal pointer-first study (preliminary)

This repository contains a reproducible **single-host, operator-level study**, an English research draft and its PDF, and raw experiment results. The binding statement of work is `sow.docx`; `sowpp.md` supplies a possible pointer-first topic. Where they conflict, this work follows the user's request and the statement of work: mixed image/audio/video and three tested external engines. It does **not** claim to complete the overall statement of work.

## Deliverables

- `paper/paper.pdf` — preliminary two-column manuscript, rendered from the same Markdown as the LaTeX using ReportLab, not compiled from `acmart`; do not submit it as an official ACM-formatted PDF.
- `paper/paper.tex` — `acmart` SIGCONF / anonymous review LaTeX source, with PDF figures. Obtain the current official ACM template and the specific conference's submission rules and compile it locally. Venue, year, page limits, author metadata, policies, and deadlines have **not** been verified. A SIGOPS-associated conference is not automatically the USENIX ATC conference; confirm the actual venue before submission.
- `paper/manuscript.md` — canonical manuscript. `paper/build.py` regenerates both TeX and fallback PDF. `paper/latency.pdf` and `paper/proxy.pdf` are figures generated from the raw results.
- `bench/data.py` — synthetic JPEG / WAV / H.264 MP4 generation; `bench/run_one.py` — workload; `bench/run_all.py` — isolated repetitions and cross-engine equivalence checks; `bench/plot.py` — plots.
- `results/raw.csv` — all 75 individual observations, 5 engines × 5 selectivities × 3 repetitions. `results/local_spill.csv` — 30 separate local serialization observations. `results/failures.json` reports execution failures for the engine trials (empty for this run). `results/environment.txt` describes this run.
- `review/critical_review.md` — adversarial self-review and explicit publication blockers; this is not an independent review.

## What is and is not implemented

`aura-adapter` and `aura-eager` are **not Aura** and do not access its source or runtime. They use local Python objects and in-process integer handles to illustrate the proposed dataflow; no global blob pointer, reference counting, distributed shuffle, actor pool, dynamic resource allocation, adaptive batch sizing, GNN, RL, or CPU/NPU scheduler is implemented. Both load all encoded bytes before sorting and filter before decoding. The logical byte proxy is calculated, not observed I/O. The eager variant sorts payload references, not serialized payload copies; consequently it is not a faithful eager network shuffle or late-materialization ablation.

Daft, Ray Data and DuckDB use their public APIs and unmodified installations. Their optimizers and implementations differ and can change operation order. All surviving records are decoded in the driver, not engine workers. Equality checks cover selected IDs and encoded-payload hashes and total decoded bytes, not exact decoded pixel/sample equality. There are no actual embedding models, OCR or ASR. Results are a smoke test on a small synthetic dataset, not evidence that Aura is faster or that project acceptance targets have been met.

## Reproduce

Requires Linux x86-64, Python 3.11, about 4 GiB RAM, and access to PyPI. The generated video uses the FFmpeg binary supplied by `imageio-ffmpeg`. Run from the repository root:

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements-lock.txt
python bench/data.py --per-kind 20
python bench/run_all.py
python bench/run_spill.py
python bench/validate_results.py
python bench/plot.py
python paper/build.py
```

`run_all.py` **overwrites** the checked-in raw CSV and failures log; `run_spill.py` overwrites `results/local_spill.csv`. Preserve them first if you want to retain the original run. Each engine process has a 120-second timeout. Failures are retained in `results/failures.json`; execution exits nonzero for any failed trial or output mismatch. The program uses fresh processes but does not clear OS caches or randomize execution order. Running another machine, versions, or FFmpeg build can change times and generated video bytes. `requirements-lock.txt` captures the original experiment's packages; `requirements.txt` lists direct dependencies. `pypdf` is not needed for reproduction.

Run one configuration for debugging:

```bash
python bench/run_one.py --engine daft --threshold 3
python bench/run_one.py --engine ray --threshold 3
```

Engines: `aura-adapter`, `aura-eager`, `daft`, `ray`, `duckdb`; thresholds 1, 3, 5, 7, 10 correspond to 10%, 30%, 50%, 70%, 100% selection. For a native `acmart` build, install a standard TeX distribution containing `acmart`, then `cd paper && pdflatex paper.tex && pdflatex paper.tex`. This sandbox cannot download a TeX distribution, so this command has **not** been validated here. The included PDF is a parallel ReportLab rendering, not evidence of a successful LaTeX build.

## Metrics and caveats

Wall time starts after the common PyArrow import and includes engine initialization, input read, sort, filter, collection and media decode, but not interpreter startup or dataset generation. Ray's local-cluster startup is included. RSS is `RUSAGE_SELF` for the driver, excluding child processes and workers; do not compare it as whole-system peak memory. Logical byte estimates omit storage reads, object overhead, actual serialization, spills, network traffic, and downstream access. The data fits in memory, the OS cache is uncontrolled, and trial order is fixed. The synthetic dataset is not representative of production workloads and cannot support general performance claims. The separate Arrow IPC test measures local intermediate file sizes via `stat`, not physical writes or network bytes; the handle arm retains a separate full payload store, which is excluded from that file size. It does not call Aura.

## Remaining work before submission / acceptance

1. Confirm the target conference, exact date, review format, pages, authors, and permission to publish Aura details. Obtain the real Aura 26.6 adapter/API and production hardware; integrate with real actor-pool and object lifetime mechanisms.
2. Acquire licensed COCO, LibriSpeech and relevant video sets; record manifests, checksums, model checkpoints, and identical UDF semantics. Include actual embedding/OCR/ASR pipelines and supported formats beyond JPEG/WAV/MP4.
3. Implement native elastic scheduling and adaptive batching plus separate baselines/ablations; test CPU/NPU resource caps, failures, retries, OOM and correctness. Compare native Aura against Daft, Ray Data and another appropriate engine on the same cluster, without modifying competitor source.
4. Capture physical plans, network/spill bytes, aggregate process and accelerator memory, device utilization, percentiles, throughput, cost, reproducible cache state, repeated randomized trials and statistical uncertainty. Validate 20% project targets, <1700 s and the 30% comparison separately. Specify whether 30% means time reduction or throughput gain.
5. Revise the paper based on those measurements, obtain internal review, compile and validate the actual venue template, and prepare the separately required patent briefs and presentation. These deliverables are not supplied or claimed completed here.
