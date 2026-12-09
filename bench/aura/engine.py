"""Aura-style operator layer: a vectorised, morsel-streamed map/shuffle/reduce
pipeline with two exchange representations of the multimodal payload.

Why this file exists
--------------------
The paper's claim is about *what travels through a shuffle*.  To isolate that,
every engine configuration in the benchmark runs the same logical plan

    scan(arena) -[map: attach shuffle key + metadata score]-> exchange -[reduce:
    filter on metadata]-> materialise survivors -> UDF over payload bytes

and differs only in the representation of the payload column inside the
exchange and in *when* payloads are materialised:

``baseline``
    The map output row carries the full payload.  The exchange serialises and
    copies payload bytes into per-partition files, and -- like every
    block-granular engine -- the reduce task materialises its **entire
    partition** before the predicate is evaluated.  Bytes moved by the exchange
    are the payload bytes themselves.

``filter_first`` (ablation: predicate push-down)
    The global predicate is applied *before* the exchange.  This is what a
    mature optimiser (Daft, Spark Catalyst) does when the predicate is
    pushable, and it is the correct comparison baseline for the *pushable*
    workload.

``projection_prune`` (ablation A3: column pruning)
    The reducer needs the predicate columns and the payload *reference*, not
    the payload.  A planner that knows the schema can therefore drop the
    payload from the exchange entirely and ship ``(id, part, score)`` plus the
    arena address, dereferencing survivors exactly as pointer-first does.
    This is standard projection pruning (SIGMOD/VLDB plans apply it whenever
    the projection is known) and it is the **strongest legitimate baseline for
    a pushable predicate**: it beats ``filter_first`` on bytes, because it
    discards the payload of dropped rows *and* the bytes of the payload column
    for survivors that are never dereferenced by the UDF.

``pointer_first_eager`` (ablation A1: eager dereference)
    Rows carry a 28-byte pointer tuple through the exchange, but the reduce
    task dereferences every pointer before filtering.  Isolates the value of
    *late* materialisation from the value of *pointer-only* exchange.

``pointer_first`` (this paper's contribution)
    Rows carry a 28-byte pointer tuple; the reduce task evaluates the predicate
    on metadata, dereferences only survivors, one morsel at a time, and
    **unpins dropped rows immediately** so the arena can reclaim them with no
    global GC pass.

Predicates
----------
``global``
    A deterministic integer hash on ``id`` with a 10 000-bucket grid, so a
    selectivity of 0.1/0.3/0.5/0.7/1.0 is exact and identical across engines.
    Because it depends only on a scanned column it *can* be pushed below the
    shuffle, which is why ``filter_first`` matters.

``adaptive``
    ``payload_length >= quantile_q(this partition's scores)``: a top-q filter
    whose threshold is a statistic of the partition *after* the exchange
    routing.  It cannot be pushed below the shuffle without changing its
    semantics, so it is the workload class where late materialisation is the
    only way to avoid moving bytes the pipeline will discard.

Everything is measured per stage; the process is forked per run by
``bench/runner.py`` so caches never leak between configurations.
"""
from __future__ import annotations

import gc
import json
import os
import shutil
import struct
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq

from .blobstore import BlobRef, GlobalBlobStore
from .udf import get_udf

BATCH_ROWS = 512                      # morsel size in rows
FRAME_PREFIX = struct.Struct("<I")    # payload/pointer frame length
PTR_FRAME = struct.Struct("<IdIIIf")  # logical id, part, arena slot, offset, length, score
BASE_FRAME = struct.Struct("<Idf")    # id, part, score  (baseline row header)

ARENA_FORMATS = {"images": "jpeg", "images_webp": "webp", "images_skew": "jpeg",
                 "images_r64": "jpeg", "images_r256": "jpeg",
                 "audio": "wav", "audio_flac": "flac", "video": "mp4"}


# --------------------------------------------------------------------------- #
#                              filter predicates                              #
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class FilterSpec:
    """Deterministic, payload-free predicate shared by all engines."""

    selectivity: float
    tier: int = 0

    def mask(self, ids: np.ndarray) -> np.ndarray:
        salt = 1 if self.tier == 0 else 3
        h = (ids.astype(np.int64) * 2654435761 * salt) % 10_000
        return h < int(round(self.selectivity * 10_000))


def adaptive_keep(scores: np.ndarray, q: float) -> np.ndarray:
    """Top-``q`` rows by score inside one partition (post-shuffle statistic)."""
    if scores.size == 0:
        return np.zeros(0, dtype=bool)
    thr = float(np.quantile(scores, 1.0 - q))
    return scores >= thr


# --------------------------------------------------------------------------- #
#                                statistics                                   #
# --------------------------------------------------------------------------- #
class ProcSampler:
    """Peak memory of this process tree, sampled from a background thread.

    Uses the same definition as the engine adapters (sum of proportional set
    sizes, see ``bench/engines/common.py``): it is the only cross-process number
    that can be summed without counting a shared page once per process.
    """

    def __init__(self, interval: float = 0.02) -> None:
        import psutil

        from bench.engines.common import cgroup_usage

        self.proc = psutil.Process()
        self.interval = interval
        self.peak = 0
        self.tree_peak = 0
        self.cgroup_peak = 0
        self._cgroup_usage = cgroup_usage
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        from bench.engines.common import _pss_kb

        while not self._stop.is_set():
            try:
                pids = [self.proc.pid] + [c.pid for c in self.proc.children(recursive=True)]
            except Exception:
                pids = [self.proc.pid]
            pss = sum(_pss_kb(pid) for pid in pids) * 1024
            rss = 0
            for pid in pids:
                try:
                    with open(f"/proc/{pid}/statm") as f:
                        rss += int(f.read().split()[1]) * 4096
                except OSError:
                    pass
            self.tree_peak = max(self.tree_peak, rss)
            cg = self._cgroup_usage()
            if cg is not None:
                self.cgroup_peak = max(self.cgroup_peak, cg)
            if pss > self.peak:
                self.peak = pss
            self._stop.wait(self.interval)

    def __enter__(self) -> "ProcSampler":
        self._thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self._stop.set()
        self._thread.join()


class StageTimer:
    """Accumulated wall time per pipeline stage."""

    STAGES = ("scan", "map", "shuffle_write", "shuffle_read", "filter",
              "materialize", "udf")

    def __init__(self) -> None:
        self.t = {s: 0.0 for s in self.STAGES}

    def __call__(self, stage: str):
        timer = self

        class _Ctx:
            __slots__ = ("s",)

            def __enter__(self):
                self.s = time.perf_counter()

            def __exit__(self, *exc):
                timer.t[stage] += time.perf_counter() - self.s

        return _Ctx()


# --------------------------------------------------------------------------- #
#                                arena source                                 #
# --------------------------------------------------------------------------- #
class ArenaSource:
    """An immutable payload arena addressed by global pointers."""

    def __init__(self, root: Path, name: str) -> None:
        self.root = Path(root)
        self.name = name
        meta = json.loads((self.root / f"{name}.json").read_text())
        self.index: list[tuple[int, int]] = [(o, n) for o, n, _f in meta["objects"]]
        self.fmt = ARENA_FORMATS.get(name, "bin")
        self.n = len(self.index)
        self.bytes = int(meta["bytes"])

    def ref(self, i: int) -> BlobRef:
        off, ln = self.index[i]
        return BlobRef(self.name, off, ln, self.fmt)

    def score(self, i: int) -> float:
        """Cheap metadata score available at map time (blob size in bytes)."""
        return float(self.index[i][1])


def prepare_arena(parquet_path: Path, arena_dir: Path, name: str) -> ArenaSource:
    """Materialise a payload Parquet table as an append-only arena + index."""
    arena_dir.mkdir(parents=True, exist_ok=True)
    bin_path = arena_dir / f"{name}.bin"
    meta_path = arena_dir / f"{name}.json"
    if not (bin_path.exists() and meta_path.exists()):
        tbl = pq.read_table(parquet_path, columns=["payload"]).combine_chunks()
        # stream payloads out in row-group order so a 1 GB table never has to be
        # resident as one Python list
        objects = []
        with open(bin_path, "wb") as f:
            off = 0
            for batch in tbl.to_batches(max_chunksize=256):
                for b in batch.column("payload").to_pylist():
                    f.write(b)
                    objects.append([off, len(b), ARENA_FORMATS.get(name, "bin")])
                    off += len(b)
                del batch
            del tbl
        meta_path.write_text(json.dumps({"n": len(objects), "bytes": off,
                                         "objects": objects}))
    return ArenaSource(arena_dir, name)


# --------------------------------------------------------------------------- #
#                                  run spec                                   #
# --------------------------------------------------------------------------- #
@dataclass
class RunSpec:
    arena: str = "images"
    mode: str = "pointer_first"      # baseline|filter_first|pointer_first_eager|pointer_first
    predicate: str = "global"        # global | adaptive
    selectivity: float = 0.1         # retained fraction (global) or q (adaptive)
    partitions: int = 4
    udf: str = "image"
    repetitions: int = 1             # replay rows R times (scale knob)
    zipf_skew: float = 0.0           # 0 = uniform key distribution
    udf_enabled: bool = True
    label: str = ""


@dataclass
class RunResult:
    spec: dict = field(default_factory=dict)
    status: str = "ok"
    rows_in: int = 0
    rows_out: int = 0
    bytes_in: int = 0
    shuffled_bytes: int = 0
    payload_bytes_read: int = 0
    wall_s: float = 0.0
    stages_s: dict = field(default_factory=dict)
    peak_rss_bytes: int = 0
    checksum: int = 0
    extra: dict = field(default_factory=dict)


# --------------------------------------------------------------------------- #
#                                  pipeline                                   #
# --------------------------------------------------------------------------- #
class Pipeline:
    def __init__(self, source: ArenaSource, workdir: Path, spec: RunSpec,
                 store: GlobalBlobStore) -> None:
        self.src = source
        self.workdir = Path(workdir)
        self.spec = spec
        self.store = store
        self.timer = StageTimer()
        self.udf = get_udf(spec.udf) if spec.udf_enabled else None

    # ---------------------------------------------------------------- helpers
    def _keys(self, ids: np.ndarray) -> np.ndarray:
        p = self.spec.partitions
        if self.spec.zipf_skew <= 0:
            return (ids * 2654435761) % p
        u = ((ids * 2654435761) % 10_000) / 10_000.0
        return np.minimum((u ** self.spec.zipf_skew * p).astype(np.int64), p - 1)

    def _scores(self, ids: np.ndarray) -> np.ndarray:
        return np.asarray([self.src.score(int(i)) for i in ids], dtype=np.float32)

    def _keep(self, ids: np.ndarray, scores: np.ndarray) -> np.ndarray:
        if self.spec.predicate == "adaptive":
            return adaptive_keep(scores, self.spec.selectivity)
        return FilterSpec(self.spec.selectivity).mask(ids)

    # -------------------------------------------------------------------- run
    def run(self) -> RunResult:
        spec, res = self.spec, RunResult(spec=self.spec.__dict__.copy())
        n_rows = self.src.n * spec.repetitions
        res.rows_in, res.bytes_in = n_rows, self.src.bytes * spec.repetitions
        t_start = time.perf_counter()

        shutil.rmtree(self.workdir, ignore_errors=True)
        self.workdir.mkdir(parents=True, exist_ok=True)
        part_paths = [self.workdir / f"p{p}.bin" for p in range(spec.partitions)]
        pointer_mode = spec.mode in ("pointer_first", "pointer_first_eager")
        # A3: column pruning -- the payload column never enters the exchange,
        # but (unlike pointer_first) it is not *counted as moved* either.
        prune_mode = spec.mode == "projection_prune"

        # ---------------- map + exchange write (streaming, morsel at a time) --
        with self.timer("scan"), self.timer("map"), self.timer("shuffle_write"):
            files = [open(p, "wb", buffering=1 << 20) for p in part_paths]
            try:
                for start in range(0, n_rows, BATCH_ROWS):
                    # ``rid`` is the logical row id: it drives the shuffle key,
                    # the predicate and the checksum, exactly as the materialised
                    # ``images_x*`` tables do.  ``aid`` is the arena slot the
                    # payload lives in; replay makes the two differ, and mixing
                    # them up silently changes which rows a predicate keeps.
                    rid = np.arange(start, min(start + BATCH_ROWS, n_rows),
                                    dtype=np.int64)
                    aid = rid % self.src.n
                    keys = self._keys(rid)
                    scores = np.asarray([self.src.score(int(i)) for i in aid],
                                        dtype=np.float32)
                    if spec.mode == "filter_first":
                        keep = FilterSpec(spec.selectivity).mask(rid)
                        src_rid, src_aid, src_keys, src_scores = (
                            rid[keep], aid[keep], keys[keep], scores[keep])
                    else:
                        src_rid, src_aid, src_keys, src_scores = rid, aid, keys, scores
                    order = np.argsort(src_keys, kind="stable")
                    for j in order:
                        i = int(src_aid[j])
                        logical = int(src_rid[j])
                        pid = int(src_keys[j])
                        ref = self.src.ref(i)
                        if prune_mode:
                            # the planner pruned the payload column: the row
                            # still carries its address, but no payload bytes
                            # are serialised into the partition file
                            self.store.pin(ref)
                            files[pid].write(FRAME_PREFIX.pack(PTR_FRAME.size) +
                                             PTR_FRAME.pack(logical, pid, i, ref.offset,
                                                            ref.length, float(src_scores[j])))
                        elif pointer_mode:
                            self.store.pin(ref)       # the pointer owns a reference
                            files[pid].write(FRAME_PREFIX.pack(PTR_FRAME.size) +
                                             PTR_FRAME.pack(logical, pid, i, ref.offset,
                                                            ref.length, float(src_scores[j])))
                        else:
                            buf = self.store.fetch(ref)
                            hdr = BASE_FRAME.pack(logical, pid, float(src_scores[j]))
                            files[pid].write(FRAME_PREFIX.pack(len(hdr) + len(buf)) +
                                             hdr + buf)
                    del rid, aid, keys, scores, order, src_rid, src_aid, \
                        src_keys, src_scores
            finally:
                for f in files:
                    f.close()
        res.shuffled_bytes = sum(p.stat().st_size for p in part_paths)

        # ---------------- reduce: filter, materialise survivors, UDF ----------
        checksum, rows_out, payload_read = 0, 0, 0
        with self.timer("shuffle_read"), self.timer("filter"), \
                self.timer("materialize"), self.timer("udf"):
            for pid in range(spec.partitions):
                if part_paths[pid].stat().st_size == 0:
                    continue
                t0 = time.perf_counter()
                blob = part_paths[pid].read_bytes()
                self.timer.t["shuffle_read"] += time.perf_counter() - t0
                ids, slots, offs, lens, scores = self._decode(
                    blob, pointer_mode or prune_mode)
                t0 = time.perf_counter()
                keep = self._keep(ids, scores)
                self.timer.t["filter"] += time.perf_counter() - t0
                n_kept = int(keep.sum())
                rows_out += n_kept

                if pointer_mode or prune_mode:
                    # refcount: dropped rows release their payload immediately
                    t0 = time.perf_counter()
                    for i in slots[~keep]:
                        self.store.unpin(self.src.ref(int(i)))
                    self.timer.t["shuffle_read"] += time.perf_counter() - t0
                    kept_offs, kept_lens = offs[keep], lens[keep]
                    chk = 0
                    for s0 in range(0, n_kept, BATCH_ROWS):
                        sl = slice(s0, s0 + BATCH_ROWS)
                        refs = [BlobRef(self.src.name, int(o), int(l), self.src.fmt)
                                for o, l in zip(kept_offs[sl], kept_lens[sl])]
                        t0 = time.perf_counter()
                        bufs = self.store.fetch_many(refs)
                        self.timer.t["materialize"] += time.perf_counter() - t0
                        payload_read += sum(len(b) for b in bufs)
                        if self.udf is not None:
                            t0 = time.perf_counter()
                            for b in bufs:
                                chk = (chk + self.udf(b)[0]) % (2**63)
                            self.timer.t["udf"] += time.perf_counter() - t0
                        del bufs, refs
                    t0 = time.perf_counter()
                    for i in slots[keep]:
                        self.store.unpin(self.src.ref(int(i)))
                    self.timer.t["shuffle_read"] += time.perf_counter() - t0
                else:
                    # engine default: the whole partition is already materialised
                    payload_read += int(lens.sum())
                    kept_offs, kept_lens = offs[keep], lens[keep]
                    chk = 0
                    t0 = time.perf_counter()
                    for s0 in range(0, n_kept, BATCH_ROWS):
                        sl = slice(s0, s0 + BATCH_ROWS)
                        bufs = [blob[int(o):int(o + l)]
                                for o, l in zip(kept_offs[sl], kept_lens[sl])]
                        if self.udf is not None:
                            for b in bufs:
                                chk = (chk + self.udf(b)[0]) % (2**63)
                        del bufs
                    self.timer.t["materialize"] += time.perf_counter() - t0
                checksum = (checksum + chk) % (2**63)
                del blob, ids, slots, offs, lens, scores, keep
                gc.collect()

        res.wall_s = time.perf_counter() - t_start
        res.rows_out = rows_out
        res.payload_bytes_read = payload_read
        res.checksum = checksum
        res.stages_s = dict(self.timer.t)
        res.stages_s["total"] = res.wall_s
        return res

    @staticmethod
    def _decode(blob: bytes, pointer: bool):
        """Parse one partition file.

        Returns ``(ids, slots, offsets, lengths, scores)``; ``slots`` is the
        arena index of each payload and is only meaningful in pointer mode (in
        baseline mode the payload bytes are inline, so slots is ``-1``).
        """
        n = 0
        off = 0
        starts = []
        while off < len(blob):
            (ln,) = FRAME_PREFIX.unpack_from(blob, off)
            starts.append(off)
            off += FRAME_PREFIX.size + ln
            n += 1
        ids = np.empty(n, dtype=np.int64)
        slots = np.full(n, -1, dtype=np.int64)
        offs = np.empty(n, dtype=np.int64)
        lens = np.empty(n, dtype=np.int64)
        scores = np.empty(n, dtype=np.float32)
        if pointer:
            for k, o in enumerate(starts):
                (rid, _pid, slot, bo, bl,
                 sc) = PTR_FRAME.unpack_from(blob, o + FRAME_PREFIX.size)
                ids[k], slots[k], offs[k], lens[k], scores[k] = rid, slot, bo, bl, sc
        else:
            for k, o in enumerate(starts):
                rid, _pid, sc = BASE_FRAME.unpack_from(blob, o + FRAME_PREFIX.size)
                (ln,) = FRAME_PREFIX.unpack_from(blob, o)
                ids[k] = rid
                offs[k] = o + FRAME_PREFIX.size + BASE_FRAME.size
                lens[k] = ln - BASE_FRAME.size
                scores[k] = sc
        return ids, slots, offs, lens, scores


# --------------------------------------------------------------------------- #
#                                 entrypoint                                  #
# --------------------------------------------------------------------------- #
def run_once(spec: RunSpec, data_root: Path, arena_dir: Path,
             workdir: Path) -> RunResult:
    """Run one configuration in the current process."""
    arena = prepare_arena(Path(data_root) / f"{spec.arena}.parquet", Path(arena_dir),
                          spec.arena)
    store = GlobalBlobStore(Path(arena_dir))
    sampler = ProcSampler()
    res = RunResult()
    try:
        with sampler:
            gc.collect()
            res = Pipeline(arena, Path(workdir), spec, store).run()
    finally:
        res.peak_rss_bytes = int(sampler.peak)
        res.extra["tree_rss_peak_bytes"] = int(sampler.tree_peak)
        res.extra["cgroup_peak_bytes"] = int(sampler.cgroup_peak)
        res.extra["blob_bytes_read"] = store.bytes_read
        res.extra["blobs_fetched"] = store.blobs_fetched
        res.extra["refs_outstanding"] = store.outstanding()
        res.extra["pins"] = store.pins
        store.close()
    return res
