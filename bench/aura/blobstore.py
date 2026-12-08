"""Global blob store with reference counting (Aura-adapted prototype).

This module implements the *operator-layer* abstractions that the Aura engine
exposes to its execution layer and that make pointer-first shuffle possible:

* :class:`BlobRef` -- a location-independent, globally valid pointer to an
  immutable payload ("global data pointer" in Aura's terminology).  A pointer
  is a pure value: it can be stored in a column, shipped through a shuffle,
  copied between actors, and dereferenced from any process that can reach the
  backing arena.
* :class:`GlobalBlobStore` -- an append-only, memory-mappable object store
  with reference counting.  Producers *pin* a payload when a downstream
  consumer takes a reference; consumers *unpin* after the payload has been
  consumed.  A payload whose reference count drops to zero is immediately
  reclaimable, which is what lets the engine drop whole arena chunks (and,
  in the distributed deployment, release the corresponding remote objects)
  without a global GC pass.

The prototype is single-node: arenas are ordinary files, dereference is
``pread``, and eviction is bookkeeping plus file truncation.  The semantics
(pointer validity, refcount transitions, reclaimability) match the distributed
design one-for-one; only the transport is local.  See the paper's
Implementation section for the explicit boundary of this prototype.
"""
from __future__ import annotations

import os
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Tuple


@dataclass(frozen=True, slots=True)
class BlobRef:
    """A global pointer to an immutable payload."""

    arena: str          # object identity, e.g. "images" (a lake arena / object key)
    offset: int         # byte offset inside the arena
    length: int         # payload length in bytes
    fmt: str = ""       # payload encoding hint ("jpeg", "wav", "mp4", "flac", ...)

    def __str__(self) -> str:  # pragma: no cover - debugging aid
        return f"BlobRef({self.arena}, +{self.offset}, {self.length}B, {self.fmt})"


class GlobalBlobStore:
    """Reference-counted blob store over append-only arena files.

    Parameters
    ----------
    arena_dir:
        Directory that holds ``<arena>.bin`` files.  In the prototype these are
        produced once at dataset preparation time and then shared read-only by
        every engine configuration, exactly like a data-lake object store whose
        blobs are immutable.
    """

    def __init__(self, arena_dir: str | os.PathLike[str]) -> None:
        self.arena_dir = Path(arena_dir)
        self._fds: Dict[str, int] = {}
        self._refcounts: Dict[Tuple[str, int, int], int] = {}
        self._lock = threading.Lock()
        # metrics
        self.bytes_read = 0
        self.blobs_fetched = 0
        self.pins = 0
        self.unpins = 0
        self.reclaimed_bytes = 0
        self.live_epochs = 0

    # ------------------------------------------------------------------ io
    def _fd(self, arena: str) -> int:
        fd = self._fds.get(arena)
        if fd is None:
            fd = os.open(self.arena_dir / f"{arena}.bin", os.O_RDONLY)
            self._fds[arena] = fd
        return fd

    def fetch(self, ref: BlobRef) -> bytes:
        """Dereference a pointer (one ``pread``; no deserialisation)."""
        buf = os.pread(self._fd(ref.arena), ref.length, ref.offset)
        with self._lock:
            self.bytes_read += len(buf)
            self.blobs_fetched += 1
        if len(buf) != ref.length:
            raise IOError(f"short read for {ref}: got {len(buf)}B")
        return buf

    def fetch_many(self, refs: list[BlobRef]) -> list[bytes]:
        """Dereference a batch of pointers, in pointer order."""
        fd_cache = self._fds
        out = []
        total = 0
        for r in refs:
            fd = fd_cache.get(r.arena)
            if fd is None:
                fd = self._fd(r.arena)
            buf = os.pread(fd, r.length, r.offset)
            if len(buf) != r.length:
                raise IOError(f"short read for {r}")
            out.append(buf)
            total += len(buf)
        with self._lock:
            self.bytes_read += total
            self.blobs_fetched += len(refs)
        return out

    # -------------------------------------------------------------- lifetime
    def pin(self, ref: BlobRef) -> None:
        """Take a reference: the payload may not be reclaimed."""
        with self._lock:
            k = (ref.arena, ref.offset, ref.length)
            self._refcounts[k] = self._refcounts.get(k, 0) + 1
            self.pins += 1

    def unpin(self, ref: BlobRef) -> int:
        """Drop a reference; returns the remaining reference count.

        A zero return means the payload just became reclaimable, which the
        engine may use to evict it eagerly (this is the mechanism that keeps
        the pool's blob cache from pinning dead payloads under LRU).
        """
        with self._lock:
            k = (ref.arena, ref.offset, ref.length)
            rc = self._refcounts.get(k, 0) - 1
            self.unpins += 1
            if rc <= 0:
                self._refcounts.pop(k, None)
                self.reclaimed_bytes += ref.length
                self.live_epochs += 1
                return 0
            self._refcounts[k] = rc
            return rc

    def refcount(self, ref: BlobRef) -> int:
        with self._lock:
            return self._refcounts.get((ref.arena, ref.offset, ref.length), 0)

    def outstanding(self) -> int:
        """Number of live references (leak detector for the test suite)."""
        with self._lock:
            return sum(self._refcounts.values())

    def close(self) -> None:
        for fd in self._fds.values():
            try:
                os.close(fd)
            except OSError:
                pass
        self._fds.clear()
