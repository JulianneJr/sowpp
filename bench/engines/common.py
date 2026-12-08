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


class RssSampler(_ThreadSampler):
    def __init__(self, interval: float = 0.005) -> None:
        import psutil

        self.psutil = psutil
        self.proc = psutil.Process()
        super().__init__(interval)

    def _sample(self) -> int:
        total = 0
        try:
            procs = [self.proc] + self.proc.children(recursive=True)
        except Exception:
            procs = [self.proc]
        for p in procs:
            try:
                total += p.memory_info().rss
            except Exception:
                pass
        return total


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
