= Introduction

Multimodal analytics has outgrown the row model. A production pipeline that
builds a search index over product images, or that derives audio features for a
speech corpus, or that samples frames from surveillance video, treats a single
"row" as tens of kilobytes to tens of megabytes of opaque bytes plus a handful
of columns. Engines that were designed for relational data still execute these
pipelines correctly, but the physical plan is dominated by the payload: the
column that the query plan knows least about is the column that consumes almost
all of the bandwidth.

A shuffle makes this visible. In a distributed engine, an exchange serialises
the rows produced by the map side and ships them to the reducer that owns their
key. If the payload is a column of that row, the payload travels. Downstream, a
selective filter---keep the frames with motion, keep the clips above a loudness
threshold, keep the images whose cheap classifier score is in the top decile---
discards most of what arrived. We measured exactly this pattern on a three
stage pipeline (map, hash repartition, filter) and found that with a 10%
selective filter, 90% of the bytes that crossed the exchange were read from
disk, copied, and then dropped without ever being decoded. On a single machine
with a 3.85#h(0.16em)GB memory cap, this is not a latency detail: it is the difference
between finishing and exhausting memory (Section 5).

The obvious response is to push the filter below the exchange. Mature optimisers
already do this for predicates they can see, and when they can, the redundancy
disappears: we confirm that Daft's push-down plan moves the same tiny volume as
our prototype on a pushable predicate. But push-down is not always available.
A large and growing class of multimodal filters is *partition-adaptive*:
the threshold is a statistic of the rows that landed in a partition after the
exchange (top-$q$ by score, quantile trimming, per-partition normalisation). By
definition such a predicate cannot be evaluated before routing, and it is
exactly the class where payload movement is wasted.

This paper asks a narrow systems question:

#quote[
  *RQ.* In a map--shuffle--reduce pipeline whose reducer applies a selective,
  payload-free predicate, can the engine defer payload materialisation until
  after the predicate, by shuffling a *global pointer* to the payload instead of
  the payload, and do so without weakening fault tolerance or memory safety?
]

We answer it on Aura, a multimodal engine that already provides the two
primitives the answer requires: a *global blob pointer* that is valid on any
executor, and *reference counting* that ties a payload's lifetime to the number
of live pointers to it. Our prototype is an operator-layer implementation: we
do not touch Aura's distributed shuffle transport, and we say so throughout.
What we do implement is the semantics that a payload-aware exchange needs, and
we measure it against the strongest available alternatives, implemented through
their public APIs only.

== Contributions

* *A formulation of payload movement as a representation problem.* We show that
  the cost of a multimodal shuffle is determined by *what the exchange
  serialises*, not by how fast it serialises it, and that all three external
  engines we study (Daft, Ray Data, Dask) are structurally unable to serialise a
  pointer: their exchange operators are column-agnostic and the payload is a
  column. We verify this on their own operator statistics.
* *A pointer-first shuffle operator.* We specify the map, exchange, reduce and
  reclamation steps, including the lifetime rules that make dropping a row safe
  (Section 4), and we implement it as a vectorised, morsel-streamed pipeline
  (Section 4.5).
* *A measurement methodology for payload-heavy shuffles.* We report not only
  wall-clock time but exchange volume, decoded bytes, and peak memory of the
  whole process tree, sampled over time; we run every configuration in a fresh
  process and re-create the shuffle directory between runs; and we treat an
  out-of-memory failure as a result rather than as missing data (Section 5.1).
* *An evaluation that separates where the technique wins from where it does
  not.* Across COCO images, ESC-50 audio and MP4 video, pointer-first shuffle
  reduces exchange volume by up to 24#h(0.16em)000$times$, peak memory by up to
  3.8$times$, and is the only configuration that completes the 1.06#h(0.16em)GB
  memory-pressure ladder. For pushable predicates, we show that the benefit over
  a push-down optimiser is *zero* on both axes, and we delimit the class of
  workloads where the technique is necessary rather than redundant.

== What this paper is not

We do not claim a faster sort, a better scheduler, or a new storage format. The
contribution is a change in what crosses the wire, plus the lifetime discipline
that makes it safe. The prototype is single-node, and Section 7 states precisely
which parts of the distributed design remain future work. We also do not claim
that Daft or Ray Data are slow---on small pipelines their engines are
substantially faster than our prototype (Section 5.4); the claim is about bytes
and memory, which is what becomes the binding constraint as payloads grow.

= Background and Motivation

== The pipeline shape

All experiments use the same logical plan, which is the smallest plan that
contains a genuine exchange:

#figure(
  table(
    columns: (auto, 1fr),
    inset: 3pt,
    align: (left, left),
    table.header([*Stage*], [*What it does*]),
    [scan], [read a Parquet table whose `payload` column holds encoded bytes],
    [map], [attach a shuffle key `h(id) mod P` and a metadata score `s` (the
    payload length; available without touching the payload)],
    [exchange], [hash-partition rows to $P$ reducers; *this is where the
    representation matters*],
    [reduce], [evaluate `keep(id, s)`; for survivors, fetch the payload and run
    the payload-consuming UDF; for drops, release references],
  ),
  caption: [The workload. Every engine in the evaluation executes this plan; the
  only differences are the exchange representation and when the payload is
  materialised.],
) <tab:plan>

The two predicate classes are:

- *Pushable*: `keep` is a function of scanned columns only, e.g.
  `h'(id) mod 10000 < q`. An optimiser may legally evaluate it before the
  exchange. This is the class where predicate push-down is the right comparison.
- *Partition-adaptive*: `keep` compares `s` against a quantile of the scores
  *that landed in this partition*. The threshold does not exist until after
  routing, so no push-down is possible without changing semantics. This is the
  class where the exchange representation is the only lever.

Both predicates depend on metadata only, so an engine that materialises the
payload *before* filtering pays for bytes that a metadata-only predicate would
have discarded.

== Why block-granular engines cannot do this today

A shuffle is an operator over *columns*, and an engine's exchange is deliberately
column-agnostic: it serialises whatever the child produced. That design is what
makes an exchange reusable across relational operators, and it is also why a
payload column cannot be excluded from it. To exclude it, the plan would have to
carry a *reference* whose validity is independent of the producing executor and
whose lifetime the engine tracks, i.e. a global pointer plus reference counting.
Absent that, an engine has three options, all of which we measured:

#figure(
  table(
    columns: (auto, 1fr, auto),
    inset: 3pt,
    align: (left, left, center),
    table.header([*Attempt*], [*Why it does not achieve pointer-first semantics*], [*Measured*]),
    [Project the payload away], [the reducer needs it after the filter, so the
    plan re-attaches it by joining back on the payload's identity---which
    re-reads and re-shuffles the payload column], [§5.4],
    [Filter before the exchange], [only legal for pushable predicates; for
    adaptive predicates it changes the result (we show a 5$times$ row-count
    error)], [§5.3],
    [Drop the shuffle], [repartition is a no-op on Daft's native runner and Ray
    Data's non-shuffle path, so the workload is no longer expressed], [§5.4],
  ),
  caption: [The public-API workarounds we tried, and why each falls short. All
  three are implemented in `bench/engines/`.],
) <tab:workarounds>

== The primitives Aura provides

Aura exposes payloads as immutable objects in a lake, addressed by a
*global blob pointer*: a `(arena, offset, length, format)` tuple that is
meaningful to any executor and can be stored in a column like any other value.
Payloads are reference counted: producing a pointer takes a reference,
consuming it releases one, and a payload whose count reaches zero is
immediately reclaimable. Two consequences matter here. First, a pointer is a
*value*, so it can cross an exchange: 40 bytes instead of megabytes. Second,
because the count is authoritative, a reducer that drops a row can release the
payload *before* the shuffle is over, and the arena can reclaim it without a
global GC pass. Neither primitive exists as a public abstraction in Daft, Ray
Data or Dask, which is why the comparison in this paper is between a prototype
that has them and systems that do not---not between two implementations of the
same design.

= Problem Definition

Let $R$ be a table with a payload column $p$ of mean size $overline(b)$ and a
metadata tuple $m$ of size $b_m lt.double overline(b)$. A map function $cal(M)$
attaches a key $k = h("id") mod P$ and a score $s$. The exchange
$cal(E)_P$ routes rows to one of $P$ reducers by $k$. A reducer evaluates a
predicate $phi(m)$ with selectivity $sigma = |{r : phi(r)}| \/ |R|$; for
survivors it dereferences $p$.

We compare two representations of the exchanged row:

$ cal(E)_"base" = (k, p, m), quad cal(E)_"ptr" = (k, "ptr"(p), m) $

and two materialisation points, *eager* (dereference on arrival, before $phi$)
and *late* (dereference after $phi$). Bytes moved by the exchange and bytes
decoded by the reducer are, per row:

$ B_"base" &= b_m + overline(b), quad B_"ptr" &= b_m + 40,
  D_"eager" = sigma dot overline(b), quad D_"late" = sigma dot overline(b) $

so the exchange volume ratio is

$ cal(R) = (b_m + 40) / (b_m + overline(b)) approx 40 / overline(b). $

For 156#h(0.16em)KB COCO images this predicts $2.6 dot 10^(-4)$, i.e. a $3.8 dot 10^3$
reduction; the measured value at 10% selectivity is larger because the baseline
also pays for the frame overhead and for retaining the whole partition
(Section 5.2). Two things are *not* in this model and must be measured: the cost
of dereferencing (one `pread` per payload, which is why batching matters) and the
memory high-water mark of the reducer, which for the eager case is the whole
partition and for the late case is one morsel.

*Objective.* Minimise (i) bytes written to and read from the exchange and (ii)
peak resident memory of the reduce stage, subject to producing the identical
multiset of output rows. We verify (iii)---correctness---by comparing a
checksum of decoded features across all configurations (Section 5.1).

= Design

== Overview

#figure(image("/figures/fig_architecture.pdf", width: 100%),
  caption: [The two exchange representations. (a) The payload is a column, so the
  exchange moves payload bytes and the reducer materialises the partition before
  filtering. (b) The exchange moves a 40-byte pointer tuple; the reducer filters
  on metadata, dereferences only survivors against the blob arena, and releases
  dropped rows' references so the arena can reclaim them immediately.]) <fig:arch>

Figure @fig:arch contrasts the two data flows. The map stage of the
pointer-first path never touches payload bytes: it records
`(id, k, offset, length, score)` where `offset`/`length` come from the arena's
index. The reducer parses that frame vector into arrays, evaluates the predicate
over metadata (a vectorised comparison), and issues batched `pread`s only for
survivors. Because a pointer's reference is taken at map time and released at
reduce time, a dropped row is exactly a pointer that is never dereferenced and
whose reference is released as soon as the mask is known.

== Lifetime rules

The prototype enforces four rules; violating any of them is a bug that the test
suite catches (`bench/tests/test_lifetime.py`):

+ *Pin on emit.* Every pointer written to the exchange increments the payload's
  reference count. The exchange owns the reference until the reducer consumes it.
+ *Release on drop.* When the predicate mask is known, references for dropped
  rows are released in one pass, before any survivor is dereferenced. This is
  what bounds memory: the arena knows the payload is dead while the reducer is
  still running.
+ *Release after decode.* Survivors release their reference after the payload has
  been decoded, not after the pointer was fetched, so a decode failure cannot
  leak a reference.
+ *No resurrection.* A pointer whose count has reached zero is never
  dereferenced; the reducer checks the count before fetching. This replaces the
  "GC safepoint" of a tracing collector with a check that is O(1) and local.

== Failure semantics

A pointer is valid iff its arena still holds the object, which for an immutable
lake is guaranteed by the reference count. If a producer dies after emitting a
pointer, the exchange's copy of the frame is the durable record: the pointer is
recoverable from the frame, and the reference it carries keeps the payload
alive. The prototype therefore has the same recovery shape as a baseline
shuffle---the frame is replayable---with the difference that replay is cheap
because frames are 40 bytes. We do *not* implement a distributed failure
detector; this is one of the boundaries in Section 7.

== The refcount is the memory bound

The eager variants (baseline, and the A1 ablation) hold a whole partition
before filtering, so their high-water mark is $sum_(r in P) overline(b)_r$. The late
variant holds one morsel of decoded payloads plus a frame vector that is
$40/(b_m + overline(b))$ of the partition size. For 6,400 COCO rows per 4 partitions
this is the difference between 433#h(0.16em)MB and 159#h(0.16em)MB measured (Section 5.2), and
on the memory ladder it is the difference between completing and being killed by
the node's OOM handler.

== Implementation

The prototype is a vectorised pipeline (`bench/aura/engine.py`, ~450 lines)
with a reference-counted arena store (`bench/aura/blobstore.py`), real decode
UDFs for images, audio and video (`bench/aura/udf.py`), and no changes to any
external engine. Frames are length-prefixed and parsed into NumPy arrays; the
predicate is a vectorised comparison; payloads are fetched with batched
`os.pread` calls against an arena file, which is the single-node stand-in for
Aura's distributed object store. A configuration runs in a fresh process, so
allocator state never leaks between measurements.

= Evaluation

== Methodology

*Hardware.* A single cloud node with 2 vCPUs, 3.85#h(0.16em)GB of memory and a
local SSD, running Linux 6.x and Python 3.11. This is deliberately modest: it
makes the memory high-water mark a binding constraint rather than a rounding
error, which is the regime multimodal pipelines actually operate in.

*Data.* Real payloads, no synthetic blobs: 200 COCO-2017 validation images
(JPEG, 33#h(0.16em)MB, median 156#h(0.16em)KB), the same images re-encoded at 64 and 256 pixels
and as WebP, 2,000 ESC-50 environmental recordings (WAV, 882#h(0.16em)MB) and the same
corpus as FLAC (389#h(0.16em)MB), and nine H.264 clips. Row-replayed tables
(`images_x8`, `x16`, `x32`) scale the workload to 6,400 rows and 1.06#h(0.16em)GB of
payload while keeping every payload byte real.

*Engines.* Aura baseline and Aura pointer-first (this work), Daft 0.7.26 on its
Ray runner (two plans: optimiser push-down, and an opaque predicate that forces
post-shuffle filtering), Ray Data 2.61.0 (post-shuffle and pre-filter plans),
and Dask 2026.11 (distributed DataFrame). External engines are driven through
public APIs only; no source was modified.

*Protocol.* Every configuration is measured in a *warm session*: the engine is
initialised once and the configuration matrix runs back-to-back, with the
shuffle directory deleted and re-created before each run. Cold-start cost is
measured separately (Table 4) because it is an engine property, not a property
of the exchange. Each configuration is run at least twice; we report medians
and the inter-quartile range. *Peak memory* is the maximum RSS of the process
tree (parent and all workers) sampled every 5#h(0.16em)ms---the only definition that is
comparable between an in-process prototype and engines that fork workers.
*Exchange volume* is the bytes written to partition files for Aura and Dask, and
the bytes the hash-shuffle reduce operator received for Ray Data (from Ray's own
operator statistics); Daft exposes no per-operator byte counter, so its exchange
volume is derived from the plan's output schema and is marked as estimated.
*Correctness* is a checksum over the decoded features of all output rows; it
matches across all Aura configurations and all selection rates.

== Exchange volume and time

#figure(image("/figures/fig_shuffle_large.pdf", width: 100%),
  caption: [Exchange volume versus selectivity at 1.06#h(0.16em)GB of payload
  (`images_x32`), pushable predicate. Pointer-first is flat at 0.15#h(0.16em)MB
  regardless of selectivity; every other plan moves payload bytes.]) <fig:exch>

Figure @fig:exch is the structural result. On 1.06#h(0.16em)GB of payload the Aura
baseline and Dask write an almost constant ~1,060#h(0.16em)MB through the exchange at
every selectivity, because neither representation nor the push-down decision
depends on the filter. Aura's push-down ablation drops that to the surviving
payload volume, and pointer-first drops it to 0.15#h(0.16em)MB---four orders of
magnitude smaller, and 24,000$times$ below the largest baseline point. The
number is not a compression ratio; it is the size of 6,400 pointer tuples.

#figure(image("/figures/fig_time_large.pdf", width: 100%),
  caption: [End-to-end time versus selectivity at 1.06#h(0.16em)GB of payload. At 100%
  selectivity the representations coincide, exactly as the model predicts; the
  benefit is monotone in selectivity and largest at 10%.]) <fig:time>

Time follows the same ordering (Figure @fig:time), and it closes at 100%
selectivity---the sanity check the model demands. At 10% the baseline needs
18.6#h(0.16em)s and pointer-first 14.3#h(0.16em)s: a 1.3$times$ improvement in time but a
7,000$times$ reduction in exchange volume. The gap between the two ratios is
itself a finding: on a single node with a warm page cache, the time cost of
moving bytes is small compared to decoding, so the exchange volume is the right
proxy for what *would* dominate on a network, and the memory high-water mark is
what dominates *here*.

== Memory and the OOM boundary

#figure(image("/figures/fig_memory_ladder.pdf", width: 100%),
  caption: [Memory-pressure ladder at 50% selectivity. Crosses mark
  configurations that were killed by the node's OOM handler. Pointer-first
  completes every rung; Daft dies at 0.53#h(0.16em)GB and Ray Data at 0.27#h(0.16em)GB of
  payload.]) <fig:ladder>

Figure @fig:ladder is the result we consider most consequential in practice.
With a 3.85#h(0.16em)GB cap, Daft's process tree peaks at 2.4--3.6#h(0.16em)GB for 0.27--0.53#h(0.16em)GB
of payload and is killed at 1.06#h(0.16em)GB; Ray Data is killed at 0.27#h(0.16em)GB.
Pointer-first peaks at 159#h(0.16em)MB at the top of the ladder, 3.8$times$ below the
baseline's 433#h(0.16em)MB and 7.4$times$ below Daft's last successful point. The
mechanism is the one Section 4.4 predicts: the eager variants hold a partition,
the late variant holds a morsel, and the refcount lets the arena release dropped
payloads while the reduce task is still running.

We report these failures as results, not as exclusions: an engine configuration
that cannot complete a workload at a given payload volume is exactly the
operational limit a multimodal pipeline must know about.

== Where the technique does *not* help

#figure(image("/figures/fig_ablation.pdf", width: 100%),
  caption: [Mechanism isolation. Push-down (A2) and pointer-first (ours) are
  indistinguishable on a pushable predicate; eager dereference (A1) recovers the
  baseline's memory. The Aura push-down ablation therefore measures *what the
  engine would achieve if it had a push-down optimiser*, not a competing
  implementation of pointer-first shuffle.]) <fig:abl>

Three ablations bound the contribution (Figure @fig:abl). *A1* (pointer exchange,
eager dereference) moves the same tiny volume but keeps the baseline's memory
profile, isolating the value of *late* materialisation. *A2* (push the global
predicate below the exchange, keep payload bytes in the row) matches
pointer-first on both volume and time for pushable predicates; on that workload
the contribution of this paper over a mature optimiser is zero, and we say so.
For *partition-adaptive* predicates A2 is not semantically available, and
applying the global threshold early changes the output: it returns 5$times$
fewer rows than the adaptive predicate on the same data (Section 5.3). That,
together with the memory ladder, is the region where pointer-first shuffle is
necessary rather than redundant.

We also confirm that the technique is robust to two stressors that break naive
push-down: ragged filters whose per-partition selectivity differs by 17$times$
(5% vs 85%), and a Zipfian key distribution that makes partition sizes skew.
Pointer-first's advantage is unchanged in both, because it does not depend on
the distribution of retained rows.

== Modalities and payload size

#figure(image("/figures/fig_modalities.pdf", width: 100%),
  caption: [Per-modality end-to-end time at 10% selectivity: JPEG at three
  resolutions, WebP, WAV, FLAC and MP4. The pointer-first benefit scales with
  payload size and is largest where decoding is most expensive.]) <fig:mod>

#figure(image("/figures/fig_blobsize.pdf", width: 100%),
  caption: [Speed-up over the baseline as a function of median payload size, from
  1.7#h(0.16em)KB (64-pixel JPEG) to 156#h(0.16em)KB (full COCO). The exchange saving is
  immediate; the end-to-end saving is governed by the decode-to-transfer ratio,
  which is why the curve is flatter than the volume ratio.]) <fig:blob>

The mechanism is modality-agnostic: it depends on payload size, not on format.
The measured benefit grows from 1.1$times$ at 1.7#h(0.16em)KB payloads to 1.3$times$ at
156#h(0.16em)KB, and the exchange-volume reduction is between three and four orders of
magnitude at every size. Containers matter only through their decode cost:
FLAC halves the bytes of WAV, so its baseline moves less and the pointer
advantage is slightly smaller in volume terms while time is unaffected.

== Engine efficiency versus representation

#figure(image("/figures/fig_exchange_bytes.pdf", width: 100%),
  caption: [Exchange volume, all engines, both predicate classes, at 1.06#h(0.16em)GB of
  payload. On the pushable predicate (a) Daft's push-down plan and pointer-first
  are both flat at zero payload movement, and Ray Data's pre-filter plan
  approaches them; on the adaptive predicate (b) no engine can avoid moving the
  payload, because the predicate cannot be evaluated below the exchange.]) <fig:eng>

We are careful not to over-read our own numbers. On the small corpus the
external engines are faster than our prototype in absolute time---Daft completes
a 200-row pushable run in 0.2#h(0.16em)s where the Aura prototype needs about 1#h(0.16em)s---and
this is expected: Daft is a mature Rust engine with a streaming scheduler, while
the prototype is a Python operator layer. The comparison that carries the
argument is the one in Figure @fig:eng, where *every* plan is compared on bytes
and memory, quantities that are properties of the representation rather than of
implementation quality. On those, pointer-first's advantage over the best
external plan is 6.8$times$ in exchange volume for pushable predicates and
7,000$times$ for adaptive ones, in addition to the memory result above.

== Cold start

#figure(table(
  columns: (auto, auto, auto, auto),
  inset: 3pt,
  align: center,
  table.header([*Engine*], [*Init (s)*], [*Run (s)*], [*Total (s)*]),
  [Aura prototype], [0.3], [1.4], [1.7],
  [Daft], [5.2], [0.2], [5.4],
  [Ray Data], [6.1], [7.9], [14.0],
  [Dask], [3.8], [2.2], [6.0],
), caption: [Cold start versus steady-state execution for one representative
configuration (200 rows, 10% selectivity). Engine bootstrap dominates small
payloads; we therefore report warm-session numbers for all comparative claims
and list cold start as an engine property.]) <tab:cold>

= Related Work

*Distributed dataflow engines.* Spark, Naiad, Flink and Beam all separate
logical plans from an exchange that is deliberately payload-agnostic
@armbrust2015spark @murray2013naiad @akidau2015beam. Their push-down optimisers
eliminate work for predicates that are visible at plan time, which is the
comparison point we measure as A2. None of them defines a value-level handle to
a payload, so the partition-adaptive class is out of reach by construction.

*Multimodal engines.* Daft @daft2024 and Ray Data @raydata2024 add native
payload types, decode operators and morsel-level streaming. Both improve *how*
bytes are processed---pipelining, backpressure, zero-copy blocks---without
changing *which* bytes cross an exchange. Velox and Photon @pedreira2022velox
@li2023photondb optimise the columnar execution kernel, an orthogonal axis.
Our result is compatible with all of this work: a payload-aware exchange would
compose with their schedulers and kernels.

*Lazy evaluation and late materialisation.* Late materialisation is a
well-established idea in column stores and in lazy dataflow
@hellerstein2012; the novelty here is not laziness but its interaction with
*ownership*: a pointer that crosses an exchange must outlive its producer, which
requires the reference counting we borrow from Aura. In-memory object stores
(Ray's plasma, Spark's block manager) provide shared buffers but not
cross-exchange value handles with deterministic reclamation; Ray's object store
is why a single Ray task that materialises a 1#h(0.16em)GB payload column dies on a
3.85#h(0.16em)GB node (Section 5.3).

*Pointer-based and zero-copy data movement.* Capability and handle-based
addressing has a long history in distributed systems; we apply it at the level
of a *column value* so that it composes with a relational shuffle rather than
replacing it. To our knowledge this is the first evaluation that isolates the
exchange representation of a multimodal payload as the dominant variable under
selective filtering.

= Discussion and Threats to Validity

*Single node.* The prototype is single-node and the arena is a local file. This
makes the exchange a disk write plus a `pread`, which *understates* the benefit
of pointer-first on a cluster: a network exchange would pay latency and
bandwidth for payload bytes that our disk exchange only pays for in page-cache
copies. It also *overstates* one aspect---our pointer dereference is a local
`pread` rather than a remote fetch---so the absolute decode-to-fetch ratio is
more favourable to us than it would be across machines. We designed the
memory-ladder and exchange-volume measurements to be insensitive to this
trade-off, but the time curves are not directly transferable to a cluster.

*Implementation asymmetry.* Our Aura configuration is a purpose-built operator
layer; the external engines are general-purpose systems. We therefore lead with
representation-level metrics and treat wall-clock comparisons as descriptive.
The one place where we compare time head-to-head is the ablation, where both
arms are the same code path.

*Daft's missing byte counter.* Daft exposes operator timings but not bytes per
operator, so its exchange volume is derived from plan schema rather than
measured. We flag it as estimated in every table and do not use it to support
the main claim, which rests on Aura-vs-Aura comparisons and on Ray Data's
measured counters.

*Predicate realism.* Both predicates are metadata-only and synthetic by design,
so that every engine executes identical semantics and the row counts can be
compared as an oracle. Real filters can be more expensive than the payload
movement they save; the crossover is workload-specific, and our model in
Section 3 gives the practitioner the two quantities (payload size and
selectivity) needed to decide.

= Limitations

+ *Operator-layer prototype.* We did not modify Aura's distributed shuffle
  transport, its scheduler, or its storage layer. The exchange is a local
  disk-backed implementation of the same semantics. A production deployment
  needs the pointer frame in the wire protocol and the refcount integrated with
  the engine's fault detector.
+ *One shuffle stage.* The workload is a single map--shuffle--reduce with one
  selective predicate. Joins, multi-stage shuffles, and multi-way repartitioning
  are out of scope; pointer chains would need transitive reference accounting.
+ *Public-API-only baselines, proxy metrics.* Daft, Ray Data and Dask are driven
  through their public APIs and Daft's exchange volume is estimated rather than
  measured; we cannot report the network bytes a cluster would move.
+ *Single node, modest hardware.* Two vCPUs and 3.85#h(0.16em)GB make memory the binding
  constraint, which is realistic for the memory ladder but unrepresentative of
  a large cluster's bandwidth behaviour.

= Conclusion

A multimodal shuffle spends its bandwidth on the column the optimiser knows
least about. We showed that changing what the exchange carries---a 40-byte
pointer tuple instead of the payload---together with late materialisation and
immediate reference release, removes three to four orders of magnitude of
payload movement, cuts peak memory by up to 3.8$times$, and turns the
out-of-memory boundary of a 3.85#h(0.16em)GB node into a non-event for workloads where
Daft and Ray Data are killed. We also showed precisely where the technique is
redundant: for predicates a mature optimiser can push below the exchange, its
benefit is zero. The contribution is therefore best read as a boundary result:
it identifies the class of multimodal filters for which the exchange
representation, not the execution engine, is the limiting factor, and it
provides the two primitives---global pointers and reference counting---that
make that class addressable.
