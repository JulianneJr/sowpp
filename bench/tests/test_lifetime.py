"""Unit tests for the pointer-first lifetime rules (Section 4.2 of the paper).

Run: python -m bench.tests.test_lifetime
"""
from __future__ import annotations

import struct
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from bench.aura.blobstore import BlobRef, GlobalBlobStore
from bench.aura.engine import BASE_FRAME, FRAME_PREFIX, PTR_FRAME, FilterSpec, Pipeline


def _store(tmp: Path) -> GlobalBlobStore:
    (tmp / "a.bin").write_bytes(b"hello" * 100)
    return GlobalBlobStore(tmp)


def test_pin_unpin_countdown() -> None:
    with tempfile.TemporaryDirectory() as d:
        st = _store(Path(d))
        ref = BlobRef("a", 0, 500, "raw")
        assert st.refcount(ref) == 0
        st.pin(ref)
        st.pin(ref)
        assert st.refcount(ref) == 2
        assert st.unpin(ref) == 1
        assert st.unpin(ref) == 0
        assert st.refcount(ref) == 0
        assert st.outstanding() == 0


def test_fetch_is_bounded_and_exact() -> None:
    with tempfile.TemporaryDirectory() as d:
        st = _store(Path(d))
        ref = BlobRef("a", 100, 50, "raw")
        assert st.fetch(ref) == b"hello" * 10
        refs = [BlobRef("a", 0, 10, "raw"), BlobRef("a", 490, 10, "raw")]
        assert st.fetch_many(refs) == [b"hellohello", b"hellohello"]


def test_double_unpin_does_not_underflow() -> None:
    with tempfile.TemporaryDirectory() as d:
        st = _store(Path(d))
        ref = BlobRef("a", 0, 5, "raw")
        st.pin(ref)
        st.unpin(ref)
        # a second unpin of a dead pointer must not produce a negative count
        assert st.unpin(ref) == 0
        assert st.refcount(ref) == 0


def test_frame_layouts_are_stable() -> None:
    # the wire format is part of the contribution; changing it silently would
    # invalidate every measurement in the paper
    assert FRAME_PREFIX.size == 4
    assert PTR_FRAME.size == 28
    assert BASE_FRAME.size == 16
    packed = PTR_FRAME.pack(7, 3, 11, 1024, 2048, 0.5)
    assert PTR_FRAME.unpack(packed)[0] == 7


def test_predicate_grid_is_exact_and_stable() -> None:
    import numpy as np

    ids = np.arange(10_000)
    for s in (0.1, 0.3, 0.5, 0.7, 1.0):
        keep = FilterSpec(s).mask(ids)
        assert abs(keep.mean() - s) < 0.005, (s, keep.mean())
    # tier salts must actually differ, otherwise the ragged-filter test is void
    a = FilterSpec(0.5, tier=0).mask(ids)
    b = FilterSpec(0.5, tier=1).mask(ids)
    assert abs(a.mean() - b.mean()) < 0.02 and not np.array_equal(a, b)


def test_decode_roundtrip() -> None:
    import numpy as np

    ids = np.array([1, 2, 3], dtype=np.int64)
    # logical id and arena slot are deliberately different: replay must not
    # confuse the row that the predicate sees with the payload it dereferences
    ptr = b"".join(FRAME_PREFIX.pack(PTR_FRAME.size) +
                   PTR_FRAME.pack(int(i), 0, int(i) % 2, i * 10, 10, 1.5)
                   for i in ids)
    got_ids, slots, offs, lens, scores = Pipeline._decode(ptr, pointer=True)
    assert list(got_ids) == [1, 2, 3]
    assert list(slots) == [1, 0, 1]
    assert list(offs) == [10, 20, 30]
    assert list(lens) == [10, 10, 10]
    base = b"".join(FRAME_PREFIX.pack(BASE_FRAME.size + 4) +
                    BASE_FRAME.pack(int(i), 0, 1.0) + b"abcd" for i in ids)
    got_ids, slots, offs, lens, scores = Pipeline._decode(base, pointer=False)
    assert list(lens) == [4, 4, 4]
    assert list(slots) == [-1, -1, -1]


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print(f"PASS {t.__name__}")
    print(f"{len(tests)} tests passed")
