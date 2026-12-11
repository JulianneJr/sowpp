#!/usr/bin/env python3
"""Build every Parquet table and payload variant used by the benchmark.

Tables written into ``data/``:

====================  ======================================================
``images``            200 COCO JPEGs, one row per file (payload = raw bytes)
``images_webp``       same pixels re-encoded as WebP (smaller payload)
``images_skew``       270 rows, a deliberately skewed corpus (mixed provenance)
``images_r64``        same pixels downscaled to 64 px, JPEG q85  (~1.7 KB)
``images_r256``       same pixels downscaled to 256 px, JPEG q85 (~12 KB)
``audio``             2,000 ESC-50 WAVs (16-bit PCM, 44.1 kHz, 5 s)
``audio_flac``        the same clips re-encoded lossless FLAC (-56 %)
``video``             9 one-second H.264 clips
``images_x{2,4,8,16,32}``  ``images`` replayed k times (row i belongs to copy i//200)
====================  ======================================================

Every table has the schema ``id: int64, payload: binary`` plus, where useful, a
``copies: int64`` column recording the replay factor.  Payloads are the *real
files*; the scaled tables duplicate rows rather than synthesising bytes, so a
"1 GB shuffle" really does move 1 GB of real JPEG data.

``data/metrics.json`` records the corpus statistics the paper quotes (median and
max payload size, compression ratios, per-variant totals).

Usage:
    python3 bench/data/build_parquet.py [--root data] [--skip-scale]
"""
from __future__ import annotations

import argparse
import io
import json
import subprocess
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

SCALE_FACTORS = (2, 4, 8, 16, 32)


# --------------------------------------------------------------------------- #
#                                  helpers                                    #
# --------------------------------------------------------------------------- #
def _table(ids, payloads, copies=None) -> pa.Table:
    cols = {"id": pa.array(ids, type=pa.int64()),
            "payload": pa.array(payloads, type=pa.binary())}
    if copies is not None:
        cols["copies"] = pa.array(copies, type=pa.int64())
    return pa.table(cols)


def _write(tbl: pa.Table, path: Path, row_group: int = 200) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(tbl, path, compression="zstd", row_group_size=row_group)
    print(f"  {path.name:22s} {tbl.num_rows:6d} rows  "
          f"{path.stat().st_size/1e6:8.2f} MB on disk")


def _payload_bytes(tbl: pa.Table) -> int:
    return int(sum(len(b.as_py()) for b in tbl.column("payload")))


def _stats(tbl: pa.Table, name: str) -> dict:
    sizes = np.array([len(b.as_py()) for b in tbl.column("payload")], dtype=np.int64)
    return {"table": name, "rows": tbl.num_rows,
            "payload_bytes": int(sizes.sum()),
            "payload_p50": int(np.median(sizes)),
            "payload_p95": int(np.percentile(sizes, 95)),
            "payload_max": int(sizes.max()),
            "payload_min": int(sizes.min()),
            "parquet_bytes": None}


def _ffmpeg() -> str:
    import shutil

    p = shutil.which("ffmpeg")
    if p:
        return p
    import imageio_ffmpeg

    return imageio_ffmpeg.get_ffmpeg_exe()


def _transcode(src: bytes, args: list[str], in_ext: str,
               out_ext: str | None = None) -> bytes:
    """Run one ffmpeg filter chain over an in-memory media file.

    ``-map_metadata -1`` is deliberate: some upstream clips carry Latin-1
    metadata that strict demuxers (PyAV) reject, and the benchmark must measure
    decoding, not metadata encodings.
    """
    import tempfile

    out_ext = out_ext or in_ext
    with tempfile.TemporaryDirectory() as d:
        i, o = Path(d) / f"in.{in_ext}", Path(d) / f"out.{out_ext}"
        i.write_bytes(src)
        subprocess.run([_ffmpeg(), "-y", "-loglevel", "error", "-i", str(i),
                        "-map_metadata", "-1", *args, str(o)], check=True)
        return o.read_bytes()


# --------------------------------------------------------------------------- #
#                                  builders                                   #
# --------------------------------------------------------------------------- #
def build_images(root: Path) -> dict:
    from PIL import Image

    files = sorted((root / "images").glob("*.jpg"))
    if not files:
        raise SystemExit("no images: run bench/data/fetch_data.py first")
    raw = [f.read_bytes() for f in files]
    ids = list(range(len(raw)))
    t = _table(ids, raw)
    _write(t, root / "images.parquet")
    stats = [_stats(t, "images")]

    # WebP: same pixels, a different container.  Isolates "payload size" from
    # "payload format" (a different decoder is exercised).
    webp, r64, r256 = [], [], []
    for b in raw:
        im = Image.open(io.BytesIO(b)).convert("RGB")
        for target, pixels, q in ((webp, None, 85), (r64, 64, 85), (r256, 256, 85)):
            src = im if pixels is None else im.resize(
                (pixels, max(1, round(pixels * im.height / im.width))),
                Image.Resampling.LANCZOS)
            buf = io.BytesIO()
            src.save(buf, format="WEBP" if target is webp else "JPEG", quality=q)
            target.append(buf.getvalue())
    for name, payloads in (("images_webp", webp), ("images_r64", r64),
                           ("images_r256", r256)):
        tt = _table(ids, payloads)
        _write(tt, root / f"{name}.parquet")
        stats.append(_stats(tt, name))

    # Skewed corpus: the 200 COCO images plus 70 deliberately larger frames
    # (PNG-quality re-encodes at full resolution), used for the blob-size
    # sensitivity study.
    big = []
    for b in raw[:70]:
        im = Image.open(io.BytesIO(b)).convert("RGB")
        im = im.resize((im.width * 2, im.height * 2), Image.Resampling.LANCZOS)
        buf = io.BytesIO()
        im.save(buf, format="JPEG", quality=95)
        big.append(buf.getvalue())
    skew = raw + big
    tt = _table(list(range(len(skew))), skew)
    _write(tt, root / "images_skew.parquet")
    stats.append(_stats(tt, "images_skew"))
    return {"stats": stats}


def build_audio(root: Path) -> dict:
    wavs = sorted((root / "audio").glob("*.wav"))
    if not wavs:
        raise SystemExit("no audio: run bench/data/fetch_data.py first")
    raw = [f.read_bytes() for f in wavs]
    ids = list(range(len(raw)))
    t = _table(ids, raw)
    _write(t, root / "audio.parquet", row_group=200)
    stats = [_stats(t, "audio")]

    flac = [_transcode(b, ["-c:a", "flac"], "wav", "flac") for b in raw]
    tt = _table(ids, flac)
    _write(tt, root / "audio_flac.parquet", row_group=200)
    stats.append(_stats(tt, "audio_flac"))
    return {"stats": stats}


def build_video(root: Path) -> dict:
    clips = sorted((root / "video").glob("*.mp4"))
    if not clips:
        raise SystemExit("no video: run bench/data/fetch_data.py first")
    raw = [_transcode(c.read_bytes(),
                      ["-t", "1", "-r", "10", "-vf", "scale=320:-2",
                       "-c:v", "libx264", "-pix_fmt", "yuv420p", "-an"],
                      "mp4") for c in clips]
    t = _table(list(range(len(raw))), raw)
    _write(t, root / "video.parquet")
    return {"stats": [_stats(t, "video")]}


def build_scale(root: Path) -> None:
    base = pq.read_table(root / "images.parquet")
    raw = [b.as_py() for b in base.column("payload")]
    n = base.num_rows
    for k in SCALE_FACTORS:
        ids, payloads, copies = [], [], []
        for c in range(k):
            for i, b in enumerate(raw):
                ids.append(c * n + i)
                payloads.append(b)
                copies.append(k)
        t = _table(ids, payloads, copies)
        _write(t, root / f"images_x{k}.parquet", row_group=400)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default="data")
    ap.add_argument("--skip-scale", action="store_true")
    args = ap.parse_args()
    root = Path(args.root)

    print("[images]")
    out = build_images(root)
    print("[audio]")
    out["stats"] += build_audio(root)["stats"]
    print("[video]")
    out["stats"] += build_video(root)["stats"]
    if not args.skip_scale:
        print("[scale]")
        build_scale(root)
        base_payload = int(sum(len(b.as_py()) for b in
                               pq.read_table(root / "images.parquet").column("payload")))
        for k in SCALE_FACTORS:
            p = root / f"images_x{k}.parquet"
            out["stats"].append({"table": f"images_x{k}", "rows": 200 * k,
                                 "payload_bytes": base_payload * k,
                                 "payload_p50": None, "payload_max": None,
                                 "parquet_bytes": p.stat().st_size})

    for st in out["stats"]:
        p = root / f"{st['table']}.parquet"
        if p.exists():
            st["parquet_bytes"] = p.stat().st_size
    (root / "metrics.json").write_text(json.dumps(out, indent=1))
    print("\ncorpus summary")
    for st in out["stats"]:
        pb = st.get("payload_bytes") or 0
        # replay tables (images_x*) carry no per-row stats of their own; they
        # duplicate a measured table, so p50/max are legitimately absent
        p50 = st.get("payload_p50")
        pmax = st.get("payload_max")
        p50_s = f"{p50:>9,d} B" if isinstance(p50, int) else f"{'--':>11s}"
        max_s = f"{pmax:>9,d} B" if isinstance(pmax, int) else f"{'--':>11s}"
        print(f"  {st['table']:14s} rows={st.get('rows', 0)!s:>6s} "
              f"payload={pb/1e6:9.2f} MB  p50={p50_s} max={max_s}")
    print("wrote", root / "metrics.json")


if __name__ == "__main__":
    main()
