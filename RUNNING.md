# Running this on your own machine

Everything here runs on **one CPU node**. The paper's measurements are single
node, two vCPU, 3.9 GB — so a GPU box is more than enough, and most of the
instructions below take a couple of minutes.

> **Read this first.** The prototype is a *single-node operator layer*: 733 lines
> that implement the two primitives the paper argues for (a global blob pointer
> and reference counting) and nothing else. It is not a production engine and it
> is not a distributed SOTA system. What it is: a measurement harness that
> isolates one variable — what the shuffle carries — and keeps every other
> variable fixed. That is why it can be compared fairly against Daft, Ray Data
> and Dask, and why the absolute numbers are small. See
> [What this is and is not](#what-this-is-and-is-not).

---

## 1. Hardware and time budget

| What | Requirement | Wall time |
| --- | --- | --- |
| `verify.py --rung x2` (66 MB) | 2 GB RAM, any CPU | ~1 min |
| `verify.py --rung x32` (1060 MB) | 4 GB RAM, any CPU | ~1 min |
| Full paper sweep (all 8 matrices) | 8 GB RAM, 4+ cores | hours |
| GPU | **not used** | — |

A GPU is not exercised by anything in this repository: there is no CUDA code and
no torch dependency. Your GPU box is useful for two reasons — it has cores and
RAM to spare, and it is a *different machine*, which is exactly what makes it a
useful reproduction target (§4).

## 2. Setup, from zero

```bash
git clone https://github.com/JulianneJr/sowpp.git
cd sowpp
git checkout arena/91d6c64b-sowpp

# Python 3.10+. Use a venv if your distro guards the system interpreter.
python3 -m pip install -r requirements.txt
```

If your system Python is externally managed (Debian/Ubuntu 23+), either create a
venv

```bash
python3 -m venv .venv && . .venv/bin/activate
python3 -m pip install -r requirements.txt
```

or add `--break-system-packages`.

### External engines (optional, only for the cross-engine comparison)

Aura is pure Python and needs nothing beyond `requirements.txt`. To reproduce the
Daft / Ray Data / Dask columns as well:

```bash
python3 -m pip install "daft==0.7.26" "ray[data]==2.61.0" "dask[dataframe]==2026.11"
```

Version pins matter: the paper's external numbers are for those versions. Numbers
from other versions are legitimate measurements but are not the paper's.

## 3. Get the data (~920 MB, one command)

**The data is not in the repository.** It is downloaded from public sources and
is git-ignored, because 920 MB of binaries does not belong in a git history.

```bash
python3 bench/data/fetch_data.py      # ~30 s on a fast link
python3 bench/data/build_parquet.py   # ~70 s
```

That gives you, all real files:

| Table | Rows | Payload | Use |
| --- | --- | --- | --- |
| `images` | 200 | 33.1 MB | COCO JPEG, the base corpus |
| `images_webp` | 200 | 12.4 MB | same pixels, WebP |
| `images_r64` / `images_r256` | 200 | 0.4 / 3.3 MB | resolution sweep |
| `images_skew` | 270 | 60.0 MB | deliberately skewed |
| `audio` / `audio_flac` | 2000 | 882.1 / 406.6 MB | ESC-50 |
| `video` | 9 | 0.3 MB | H.264 clips |
| `images_x2 … images_x32` | 400–6400 | 66–1060 MB | replay ladder |

`images_x32` is 6400 rows and 1060 MB of genuine JPEG bytes — rows are duplicated,
payloads are not synthesised — which is how the 1 GB experiment is real on a
small machine.

If you only want the small test, you can stop after `fetch_data.py`:
`verify.py --rung x2` needs only `images.parquet` and `images_x2.parquet`.
But `build_parquet.py` is cheap and gives you the whole matrix.

## 4. The one command you actually want

```bash
python3 verify.py                 # 66 MB rung, 5 plans, ~1 minute
python3 verify.py --rung x32      # 1060 MB rung, ~1 minute, needs 4 GB RAM
```

Output looks like this:

```
=== x32 rung ===
  baseline exchange    1060.25 MB  vs paper   1060.25 MB  MATCH
  pointer_first          0.205 MB  vs paper     0.205 MB  MATCH
  filter_first          530.390 MB  vs paper   530.390 MB  MATCH

  wall clock and PSS are machine-dependent; comparing order only
  baseline             10.19 s      454 MB
  filter_first          9.20 s      308 MB
  pointer_first         8.84 s      160 MB
  projection_prune      8.80 s      161 MB
  pointer-first uses 2.84x less memory than the baseline  as claimed

PASS — deterministic byte counts agree with the paper
```

Exit code is 0 on pass. `--json out.json` writes the runs for diffing.

### Using all your cores

```bash
python3 verify.py --parallel 8          # 8 configurations at once
python3 verify.py --rung x32 --parallel 5
```

Configurations are independent, so on a many-core host this is the fastest way
through the matrix — 5 plans finish in the time of the slowest one. Two caveats,
both measured rather than assumed:

* **Byte counts stay exact.** That is the point: 32.250 MB is 32.250 MB whether
  you run one process or eight.
* **Time and memory are optimistic.** Concurrent runs get a fresh process each,
  so their PSS does *not* carry the allocator's high-water mark from earlier runs
  (in our test 45 MB parallel vs 107 MB sequential for the same baseline). The
  parallel numbers are the *cleaner* measurement but the *less comparable* one —
  never mix parallel and sequential timing in one table.

Each configuration gets a private shuffle directory. This matters: `aura_cfg`
defaults every run to one shared `/tmp/sowpp-shuffle/aura`, and the pipeline
`rmtree`s it on entry, so a naive parallel driver makes runs delete each other's
partition files. The symptom is not a concurrency error — it is
`UnidentifiedImageError` from the image UDF, reading a half-written blob. If you
write your own parallel driver, give each run its own `shuffle_dir`.

### Why this is the right test on a different machine

The paper's claims split into two kinds, and they need different checks:

**Deterministic — must match exactly.** Exchange volume and bytes read are
integer counts over a fixed corpus. `1060.25 MB` is `6400 × 165 664 B` of JPEG
plus frame headers; on any machine, with the same corpus and the same code, it is
the same integer. A mismatch is a bug, never "different hardware". `verify.py`
checks these and **fails** if one is off by more than 0.01%.

**Machine-dependent — order must survive, values will not.** Wall clock and peak
PSS depend on CPU, page cache, allocator and kernel. Your numbers *will* differ
from ours; a 3.9 GB vCPU pair and a GPU host will not agree on milliseconds. The
test is whether pointer-first still uses less memory and still moves fewer bytes,
by roughly the same ratio.

That is why `verify.py` prints a verdict on bytes and only an ordering check on
time. Treating timing as reproducible across machines is the most common way
benchmark suites mislead their own authors.

## 5. Running individual experiments

The sweep is a set of declarative matrices. Each is resumable: re-running skips
configurations already recorded.

```bash
python3 -m bench.sweep --list              # matrices and their sizes
python3 -m bench.sweep --experiment main --engines aura --sessions 1
python3 -m bench.sweep --experiment main --engines aura,daft,ray,dask
python3 -m bench.sweep --experiment memory --engines aura
```

Results append to `results/raw/<experiment>.jsonl`. **`results/raw/` is
git-ignored and absent from a fresh clone**, so `cells.json` ships committed;
`analyze.py` refuses to overwrite it when it finds no raw runs (exit code 3) and
keeps any committed cells that this checkout has no raw data for. You cannot
destroy the paper's numbers by running the pipeline in the wrong order.

Then regenerate the numbers and the PDF:

```bash
python3 bench/analyze.py         # -> results/tables/cells.json
python3 paper/make_figures.py    # -> paper/numbers.typ + figures
python3 paper/build.py           # -> paper/sowpp-paper.pdf
```

`paper/build.py` prints a page count and runs margin, orphan and traceability
checks. Two consecutive builds are byte-identical (the PDF's `/ID` and metadata
dates are pinned), so `md5sum` is a valid regression test.

### Correctness before performance

```bash
python3 -m bench.tests.test_lifetime                       # 6 lifetime-rule tests
python3 -m bench.tests.test_engines                        # Aura's plans agree
python3 -m bench.tests.test_engines --include-external     # + Daft/Ray/Dask
```

The important one is `test_engines`: every plan must produce the **same checksum**
over decoded features. If `pointer_first` and `baseline` disagree, a measurement
is meaningless no matter how good it looks. All four Aura modes currently produce
`2742050828955306204` on the 101-row oracle.

## 6. Scaling up

The single node is a deliberate scope choice, not a limitation of the idea. In
order of increasing effort:

**More rows, same node.** `images_x32` is already 6400 rows / 1 GB. For more,
build your own replay table — `bench/data/build_parquet.py:build_scale()` is 15
lines and duplicates rows without duplicating bytes.

**More partitions.** `aura_cfg(..., partitions=16)`. `--experiment partitions`
sweeps 2/4/8/16 and the paper reports the shuffle cost is flat in partition count.

**Multi-node with Ray.** The honest starting point: `bench/engines/ray_engine.py`
already drives Ray Data, so a distributed Aura would replace `GlobalBlobStore`'s
local `pread` with a ranged GET against a real object store, and the reference
count would move into that store's metadata service. Nothing in the
`BlobRef` contract (a `(arena, offset, length, format)` tuple that is valid
anywhere) changes. That is the experiment this repository does **not** contain,
and §9 of the paper lists it as future work rather than claiming it.

**GPU.** There is no GPU code here. The natural place a GPU enters is the UDF
(JPEG decode, audio feature extraction), not the shuffle: the argument of the
paper is that the exchange, not the decode, is the binding constraint under
selective filters. Making the UDF faster would compress the measured wall-clock
gains and leave the byte and memory results untouched — which is a testable
prediction, and an interesting one.

## 7. Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| `FileNotFoundError: data/images.parquet` | data not built | §3 |
| `ModuleNotFoundError: numpy` | deps not installed | §2 |
| `ffmpeg not found` during fetch | video clips need ffmpeg | `apt install ffmpeg`; the other corpora still build |
| `verify.py` says MISMATCH on bytes | code or corpus differs from the paper's | check `git log -1`, then rebuild data |
| Numbers differ only in `wall_s` / PSS | a different machine | expected; see §4 |
| OOM on `--rung x32` | needs ~4 GB | use `--rung x2`, or add RAM |

`fetch_data.py` is idempotent — re-running keeps files of the right size, so a
partial download is safe to resume.

## 8. What this is and is not

Worth being blunt, because it determines what a successful test means.

**Is:** a faithful implementation of two primitives (global blob pointer,
reference counting) and of the map / exchange / reduce / reclaim path that uses
them; a harness that holds the logical plan fixed and varies only the exchange
representation; a set of measurements that are byte-exact and traceable to
`results/tables/cells.json`, which the paper interpolates and never hand-types.

**Is not:** a distributed engine. There is no cluster scheduler, no replication,
no fault-tolerant arena, no network transport — the arena is a local file and a
dereference is a `pread`. There is no GPU path. Absolute throughput is small
because the operator is Python and the corpus is 1 GB.

**So if you are asking "is Aura SOTA on my cluster?"** — this repository cannot
answer that, and neither does the paper. What it answers is narrower and, we
think, more useful: *given that an engine can address a payload by value and
count references to it, what does that change about a selective shuffle?* The
answer is measurable here, and the answer is what transfers.

The baseline that can match it — standard column pruning — is measured too, in
`projection_prune`, and reported before any external engine (paper §6.6). If your
pipeline keeps payloads in object storage and consumes each once, pruning is
simpler and performs the same. That is stated in the paper, not buried here.
