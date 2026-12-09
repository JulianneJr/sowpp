#!/usr/bin/env python3
"""Bookkeeping tests for the experiment orchestrator.

These guard the two bugs that silently corrupted a collection run:
  1. the resume key must agree between a *config dict* and a *result row*;
  2. ``--reset`` must be engine-scoped (never delete other engines' rows).
"""
from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from bench.sweep import _cfg_key, _load_done, _reset_engines

RAY_CFG = {"parquet": "/d/images_x2.parquet", "selectivity": 0.1,
           "predicate": "global", "partitions": 4, "ray_mode": "post_filter"}
RAY_ROW = {"engine": "ray", "arena": "images_x2", "status": "ok",
           "selectivity": 0.1, "predicate": "global", "partitions": 4,
           "ray_mode": "post_filter"}


def test_resume_key_agrees_between_config_and_row() -> None:
    assert _cfg_key(RAY_CFG) == _cfg_key(RAY_ROW)


def test_load_done_finds_finished_config() -> None:
    d = Path(tempfile.mkdtemp()) / "x.jsonl"
    d.write_text(json.dumps(RAY_ROW) + "\n")
    assert _cfg_key(RAY_CFG) in _load_done(d)


def test_load_done_ignores_failures() -> None:
    d = Path(tempfile.mkdtemp()) / "x.jsonl"
    d.write_text(json.dumps({**RAY_ROW, "status": "error"}) + "\n")
    assert _cfg_key(RAY_CFG) not in _load_done(d)


def test_reset_is_engine_scoped() -> None:
    d = Path(tempfile.mkdtemp()) / "x.jsonl"
    rows = [{"engine": "aura", "arena": "images", "status": "ok"},
            {"engine": "ray", "arena": "images_x2", "status": "ok"},
            {"engine": "dask", "arena": "images_x2", "status": "ok"}]
    d.write_text("\n".join(json.dumps(r) for r in rows) + "\n")
    _reset_engines(d, ["ray"])
    kept = [json.loads(line)["engine"] for line in d.open() if line.strip()]
    assert kept == ["aura", "dask"], kept


def test_reset_all_engines_empties_file() -> None:
    d = Path(tempfile.mkdtemp()) / "x.jsonl"
    d.write_text(json.dumps(RAY_ROW) + "\n")
    _reset_engines(d, ["ray", "aura", "daft", "dask"])
    assert d.read_text().strip() == ""


if __name__ == "__main__":
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_")]
    for t in tests:
        t()
        print(f"PASS {t.__name__}")
    print(f"{len(tests)} tests passed")
