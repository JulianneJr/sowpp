"""Shared instrumentation for external engine adapters.

Peak-memory and data-movement accounting has to be done *the same way* for an
in-process prototype and for engines that fork worker processes, or the
comparison is meaningless.  The samplers below are therefore used by every
adapter:

``RssSampler``
    Peak RSS of the process **tree** (parent + descendants), sampled from a
    background thread.  For Aura this is a single process; for Daft/Ray/Dask it
    includes every worker.
``DirSampler``
    Peak on-disk footprint of a directory (shuffle spill), sampled over time so
    that files deleted at the end of the shuffle are still accounted for.
``RayObjectStoreSampler``
    Peak bytes held by the Ray object store (the medium Daft's Flight shuffle
    and Ray Data's operators use).  Uses the public ``ray.util.state`` API and
    degrades to a documented zero if that API is unavailable.
"""
from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path


class _ThreadSampler:
    interval = 0.01

    def __init__(self, interval: float | None = None) -> None:
        if interval:
            self.interval = interval
        self.peak = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _sample(self) -> int:  # pragma: no cover - overridden
        raise NotImplementedError

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                v = self._sample()
            except Exception:
                v = 0
            if v > self.peak:
                self.peak = v
            self._stop.wait(self.interval)

    def __enter__(self):
        try:
            self.peak = self._sample()
        except Exception:
            self.peak = 0
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._thread.join()


def cgroup_memory_files() -> tuple[Path, Path, Path] | None:
    """Locate the cgroup v2 memory.current / memory.max / memory.peak files."""
    import os

    root = Path("/sys/fs/cgroup")
    if not (root / "memory.current").exists() and not (root / "user").exists():
        return None
    # prefer the container's own cgroup: the one whose memory.max is not "max"
    cands = [root, root / "user"]
    try:
        for line in Path("/proc/self/cgroup").read_text().splitlines():
            m = line.split("::", 1)
            if len(m) == 2 and m[1].strip("/"):
                cands.insert(0, root / m[1].strip("/"))
    except OSError:
        pass
    for c in cands:
        if (c / "memory.current").exists():
            return (c / "memory.current", c / "memory.max", c / "memory.peak")
    return None


def cgroup_usage(anon_only: bool = True) -> int | None:
    """Memory the container is charged for.

    With ``anon_only`` the file-backed pages are subtracted: a passive shuffle
    write fills the page cache, and counting that as "memory pressure" would
    charge an engine for the operating system's readahead.  What remains is
    anonymous memory plus kernel structures -- what a memory-capacity claim
    should be about, and what the cgroup OOM killer ultimately rations.
    """
    f = cgroup_memory_files()
    if not f:
        return None
    try:
        total = int(f[0].read_text().strip())
    except (OSError, ValueError):
        return None
    if not anon_only:
        return total
    try:
        for line in (f[0].parent / "memory.stat").read_text().splitlines():
            k, v = line.split()
            if k in ("inactive_file", "active_file"):
                total -= int(v)
    except (OSError, ValueError):
        pass
    return max(total, 0)


def _pss_kb(pid: int) -> int:
    """Proportional set size of one process (shared pages divided by sharers).

    ``/proc/<pid>/smaps_rollup`` is the only cheap way to get a number that can
    be *summed* across a process tree: plain RSS counts a shared page once per
    process and therefore over-reports a worker tree (we measured 4-5 GB on a
    3.85 GB node), while the cgroup charge under-reports nothing but is polluted
    by any process the container still holds.
    """
    try:
        with open(f"/proc/{pid}/smaps_rollup", "rb") as f:
            for line in f:
                if line.startswith(b"Pss:"):
                    return int(line.split()[1])
    except OSError:
        pass
    return 0


class RssSampler(_ThreadSampler):
    """Peak memory of the process tree, as the sum of proportional set sizes.

    Secondary metrics kept for the paper's methodology section:
      * ``tree_peak``  -- naive RSS sum (over-counts shared pages; upper bound)
      * ``cgroup_peak`` -- whole-container charge (polluted by unrelated
        processes the container still holds; lower bound for a single engine)
    """

    def __init__(self, interval: float = 0.02) -> None:
        import psutil

        self.psutil = psutil
        self.proc = psutil.Process()
        self.tree_peak = 0
        self.cgroup_peak = 0
        super().__init__(interval)

    def _sample(self) -> int:
        pss_total, rss_total = 0, 0
        try:
            procs = [self.proc] + self.proc.children(recursive=True)
        except Exception:
            procs = [self.proc]
        for p in procs:
            try:
                pss_total += _pss_kb(p.pid)
                rss_total += p.memory_info().rss
            except Exception:
                pass
        if pss_total == 0:                     # smaps unavailable: fall back
            pss_total = rss_total
        self.tree_peak = max(self.tree_peak, rss_total)
        cg = cgroup_usage()
        if cg is not None:
            self.cgroup_peak = max(self.cgroup_peak, cg)
        return pss_total * 1024


def dir_bytes(path: str | os.PathLike[str]) -> int:
    total = 0
    for root, _dirs, files in os.walk(path):
        for f in files:
            try:
                total += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    return total


class DirSampler(_ThreadSampler):
    def __init__(self, path: str | os.PathLike[str], interval: float = 0.01) -> None:
        self.path = path
        super().__init__(interval)

    def _sample(self) -> int:
        return dir_bytes(self.path)


def ray_store_bytes() -> int:
    """Resident bytes in the Ray object store, via Ray's memory summary.

    ``ray._private.internal_api.memory_summary()`` requires ``grpcio`` and talks
    to the local raylett; it reports ``Mem Used by Objects`` per node, which is
    the object-store footprint (plasma / shared-memory).  Returns 0 if the
    summary is unavailable so that adapters can flag the metric as missing
    instead of inventing a number.
    """
    try:
        from ray._private.internal_api import memory_summary

        text = memory_summary()
    except Exception:
        return 0
    import re

    m = re.search(r"Mem Used by Objects\s+([\d.]+) (\w+)", text)
    if not m:
        return 0
    value, unit = float(m.group(1)), m.group(2)
    scale = {"B": 1, "KB": 1e3, "MB": 1e6, "GB": 1e9, "KiB": 1024,
             "MiB": 1024 ** 2, "GiB": 1024 ** 3}.get(unit, 1)
    return int(value * scale)


class RayObjectStoreSampler(_ThreadSampler):
    """Peak object-store bytes (see :func:`ray_store_bytes`)."""

    def __init__(self, interval: float = 0.02) -> None:
        super().__init__(interval)
        self.available = True

    def _sample(self) -> int:
        return ray_store_bytes()


def reset_dir(path: str | os.PathLike[str]) -> None:
    import shutil

    shutil.rmtree(path, ignore_errors=True)
    os.makedirs(path, exist_ok=True)


def write_result(out_path: str | os.PathLike[str], result: dict) -> None:
    p = Path(out_path)
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("a") as f:
        f.write(json.dumps(result) + "\n")
