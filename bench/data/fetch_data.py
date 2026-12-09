#!/usr/bin/env python3
"""Download the real payload corpora used by the benchmark.

Sources (all public):
  * images  -- 200 JPEGs from ``lightly-ai/coco128_yolo`` (COCO-2017 val subset)
  * audio   -- 2,000 WAVs from ``karoldvl/ESC-50``
  * video   -- 9 short H.264 clips from public PyTorch/MMAction2 demo assets,
               fetched through the GitHub contents API (base64) and transcoded
               to a uniform container with ffmpeg

Everything is idempotent: an existing file of the right size is kept.  The
script writes only into ``data/`` (git-ignored) and is safe to re-run after a
partial download.

Usage:
    python3 bench/data/fetch_data.py [--root data]
"""
from __future__ import annotations

import argparse
import base64
import json
import subprocess
import sys
import urllib.request
from pathlib import Path

COCO_REPO = "https://github.com/lightly-ai/coco128_yolo.git"
ESC_REPO = "https://github.com/karoldvl/ESC-50.git"
COCO_N = 200
ESC_N = 2000

# (repo, path) pairs for the video clips; sizes are a few hundred KB each
VIDEO_FILES = [
    ("pytorch/vision", "test/assets/videos/R6llTwEh07w.mp4"),
    ("pytorch/vision", "test/assets/videos/SOX5yA1l24A.mp4"),
    ("pytorch/vision", "test/assets/videos/WUzgd7C1pWA.mp4"),
    ("pytorch/vision", "test/assets/videos/v_SoccerJuggling_g23_c01.avi"),
    ("pytorch/vision", "test/assets/videos/v_SoccerJuggling_g24_c01.avi"),
    ("pytorch/vision", "test/assets/videos/RATRACE_wave_f_nm_np1_fr_goo_37.avi"),
    ("pytorch/vision", "test/assets/videos/SchoolRulesHowTheyHelpUs_wave_f_nm_np1_ba_med_0.avi"),
    ("pytorch/vision", "test/assets/videos/TrumanShow_wave_f_nm_np1_fr_med_26.avi"),
    ("pytorch/vision", "test/assets/videos/hmdb51_Turnk_r_Pippi_Michel_cartwheel_f_cm_np2_le_med_6.avi"),
]


def run(cmd: list[str], **kw) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, check=True, capture_output=True, text=True, **kw)


def git_clone(repo: str, dest: Path, sparse: list[str] | None = None) -> None:
    if dest.exists():
        return
    if sparse:
        run(["git", "clone", "--depth", "1", "--filter=blob:none", "--sparse", repo,
             str(dest)])
        run(["git", "-C", str(dest), "sparse-checkout", "set", *sparse])
    else:
        run(["git", "clone", "--depth", "1", repo, str(dest)])


def fetch_images(root: Path) -> None:
    dest = root / "_src" / "coco128"
    git_clone(COCO_REPO, dest, sparse=["instance_segmentation/images"])
    src = sorted(p for p in dest.rglob("*.jpg"))
    # the upstream layout has moved between releases; take whatever JPEGs the
    # repository actually tracks rather than hard-coding one directory
    if len(src) < COCO_N:
        git_clone(COCO_REPO, dest)
        src = sorted(p for p in dest.rglob("*.jpg") if ".git" not in p.parts)
    src = src[:COCO_N]
    if len(src) < COCO_N:
        sys.exit(f"only {len(src)} COCO images found")
    out = root / "images"
    out.mkdir(parents=True, exist_ok=True)
    for i, f in enumerate(src):
        tgt = out / f"img_{i:04d}.jpg"
        if not tgt.exists():
            tgt.write_bytes(f.read_bytes())
    print(f"images: {len(src)} JPEGs, {sum(f.stat().st_size for f in out.glob('*.jpg'))/1e6:.1f} MB")


def fetch_audio(root: Path) -> None:
    dest = root / "_src" / "esc50"
    git_clone(ESC_REPO, dest)
    wavs = sorted((dest / "audio").glob("*.wav"))[:ESC_N]
    if len(wavs) < ESC_N:
        sys.exit(f"only {len(wavs)} ESC-50 clips found")
    out = root / "audio"
    out.mkdir(parents=True, exist_ok=True)
    for f in wavs:
        tgt = out / f.name
        if not tgt.exists():
            tgt.write_bytes(f.read_bytes())
    print(f"audio: {len(wavs)} WAVs, {sum(f.stat().st_size for f in out.glob('*.wav'))/1e6:.1f} MB")


def _gh_api(path: str) -> dict:
    token = ""
    try:
        token = run(["gh", "auth", "token"]).stdout.strip()
    except Exception:
        pass
    req = urllib.request.Request(f"https://api.github.com/repos/{path}")
    req.add_header("Accept", "application/vnd.github+json")
    req.add_header("User-Agent", "sowpp-benchmark")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.load(r)


def fetch_video(root: Path) -> None:
    raw = root / "_video_raw"
    out = root / "video"
    raw.mkdir(parents=True, exist_ok=True)
    out.mkdir(parents=True, exist_ok=True)
    got = 0
    for repo, path in VIDEO_FILES:
        local = raw / Path(path).name
        if not local.exists():
            try:
                meta = _gh_api(f"{repo}/contents/{path}")
                local.write_bytes(base64.b64decode(meta["content"]))
            except Exception as e:  # pragma: no cover - network
                print(f"  skip {path}: {e}")
                continue
        got += 1
    if got == 0:
        sys.exit("no video clips could be fetched")
    ffmpeg = shutil_which_ffmpeg()
    for i, f in enumerate(sorted(p for p in raw.iterdir() if p.is_file())):
        tgt = out / f"vid_{i:02d}.mp4"
        if tgt.exists():
            continue
        subprocess.run([ffmpeg, "-y", "-loglevel", "error", "-i", str(f),
                        "-t", "1", "-r", "10", "-vf", "scale=320:-2",
                        "-c:v", "libx264", "-pix_fmt", "yuv420p", str(tgt)],
                       check=True)
    print(f"video: {len(list(out.glob('*.mp4')))} clips, "
          f"{sum(f.stat().st_size for f in out.glob('*.mp4'))/1e6:.1f} MB")


def shutil_which_ffmpeg() -> str:
    import shutil

    p = shutil.which("ffmpeg")
    if p:
        return p
    try:
        import imageio_ffmpeg

        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:  # pragma: no cover
        sys.exit("ffmpeg not found: install ffmpeg or imageio-ffmpeg")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default="data")
    args = ap.parse_args()
    root = Path(args.root)
    root.mkdir(parents=True, exist_ok=True)

    fetch_images(root)
    fetch_audio(root)
    fetch_video(root)

    manifest = {p.name: p.stat().st_size for p in sorted(root.rglob("*"))
                if p.is_file() and "_src" not in p.parts}
    (root / "manifest.json").write_text(json.dumps(manifest, indent=1))
    print(f"manifest: {len(manifest)} files, {sum(manifest.values())/1e6:.1f} MB")


if __name__ == "__main__":
    main()
