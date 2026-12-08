"""Payload-consuming user-defined functions used by every engine.

The functions here are deliberately *real* work (decode + feature extraction)
rather than sleeps: they are where late materialisation pays off, because they
are the only operators that must touch the payload bytes at all.

All three extractors are deterministic and bit-identical across engines, which
lets the benchmark compare result checksums as a correctness oracle.
"""
from __future__ import annotations

import hashlib
import io
import struct

import numpy as np


def _digest(vec: np.ndarray, extra: float) -> int:
    h = hashlib.blake2b(vec.astype(np.float32).tobytes(), digest_size=8)
    h.update(struct.pack("<d", float(extra)))
    return int.from_bytes(h.digest(), "little") % (2**61 - 1)


def image_feature(payload: bytes) -> tuple[int, float]:
    """Decode a JPEG/WebP image and return an 8x8 luminance fingerprint."""
    from PIL import Image

    im = Image.open(io.BytesIO(payload)).convert("L")
    w, h = im.size
    small = im.resize((8, 8), Image.Resampling.BILINEAR)
    vec = np.asarray(small, dtype=np.float32).ravel() / 255.0
    return _digest(vec, w * h), float(vec.mean())


def audio_feature(payload: bytes) -> tuple[int, float]:
    """Decode a WAV/FLAC clip and return RMS energy + zero-crossing rate."""
    import soundfile as sf

    data, sr = sf.read(io.BytesIO(payload), dtype="float32", always_2d=False)
    if data.ndim > 1:
        data = data.mean(axis=1)
    rms = float(np.sqrt(np.mean(data**2))) if data.size else 0.0
    zcr = float(np.mean(np.abs(np.diff(np.sign(data))) > 0)) if data.size > 1 else 0.0
    vec = np.array([rms, zcr, len(data) / max(sr, 1)], dtype=np.float32)
    return _digest(vec, rms), float(np.mean(np.abs(data))) if data.size else 0.0


def video_feature(payload: bytes) -> tuple[int, float]:
    """Decode the first frames of an H.264 clip; return brightness statistics."""
    import av

    frames = 0
    acc = []
    with av.open(io.BytesIO(payload), mode="r") as container:
        for frame in container.decode(video=0):
            img = frame.to_ndarray(format="gray")
            acc.append(float(np.asarray(img, dtype=np.float32).mean()) / 255.0)
            frames += 1
            if frames >= 8:
                break
    vec = np.array(acc or [0.0], dtype=np.float32)
    return _digest(vec, float(frames)), float(vec.mean())


UDFS = {"image": image_feature, "audio": audio_feature, "video": video_feature}


def get_udf(kind: str):
    return UDFS[kind]
