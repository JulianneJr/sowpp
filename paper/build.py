#!/usr/bin/env python3
"""Build paper/sowpp-paper.pdf and check the result.

Checks performed after compiling: page count, that every figure and table
reference resolved, that no text overflows the text block, and that the
bibliography rendered (no "[?]").  Failing any check exits non-zero.

Run: python3 paper/build.py
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

import pymupdf
import typst

ROOT = Path(__file__).resolve().parents[1]
PAPER = ROOT / "paper"
OUT = PAPER / "sowpp-paper.pdf"


def _pin_pdf_metadata(path: Path) -> None:
    """Rewrite the PDF with a fixed timestamp and no incremental update.

    Typst stamps the wall clock, so an unmodified rebuild always differs by a few
    bytes.  A full rewrite (not ``saveIncr``) keeps the file byte-stable.
    """
    doc = pymupdf.open(path)
    meta = doc.metadata or {}
    meta.update({"creationDate": "D:20260101000000Z",
                 "modDate": "D:20260101000000Z"})
    doc.set_metadata(meta)
    # Typst also writes an XMP stream that carries the same wall clock, so the
    # Metadata entry has to go for the file to be byte-stable.
    cat = doc.pdf_catalog()
    if doc.xref_get_key(cat, "Metadata")[0] == "xref":
        doc.xref_set_key(cat, "Metadata", "null")
    # PyMuPDF mints a random /ID on save; clear it and write our own fixed one,
    # otherwise the trailer differs on every machine despite identical content.
    tmp = path.with_suffix(".tmp.pdf")
    doc.save(tmp, garbage=4, deflate=True, clean=True)
    raw = tmp.read_bytes()
    # match both the literal-string and hex-string forms PyMuPDF may emit
    raw = re.sub(rb"/ID\s*\[[^\]]*\]", b"/ID[(0000000000000000)(0000000000000000)]", raw)
    tmp.write_bytes(raw)
    doc.close()
    tmp.replace(path)


def main() -> int:
    # the generated table lives with the results; mirror it into paper/ so the
    # document tree is self-contained for Typst
    (PAPER / "tables").mkdir(exist_ok=True)
    for name in ("table_main.typ", "table_corpus.typ", "table_memfit.typ"):
        src = ROOT / "results" / "tables" / name
        if src.exists():
            (PAPER / "tables" / name).write_text(src.read_text())

    compiler = typst.Compiler(root=str(PAPER))
    warnings = compiler.compile_with_warnings(str(PAPER / "main.typ"), output=str(OUT))
    for w in warnings:
        print("typst warning:", w)

    # Typst stamps the wall clock into the PDF, which makes every rebuild show up
    # as a diff.  Pin it so the committed PDF is byte-stable; the paper's content
    # has no timestamps of its own.
    _pin_pdf_metadata(OUT)
    doc = pymupdf.open(OUT)
    text = "\n".join(p.get_text() for p in doc)
    problems = []

    if len(doc) < 5:
        problems.append(f"only {len(doc)} pages")
    if "[?]" in text or "??" in text:
        problems.append("unresolved reference or citation")
    for n in re.findall(r"Figure (\d+):", text):
        pass
    if not re.search(r"Figure[\s\u00a0]*1:", text):
        problems.append("figure captions missing")
    if "References" not in text and not re.search(r"^\[1\]", text, re.M):
        problems.append("bibliography missing")

    # text-block overflow: ink must stay inside the page margins
    for i, page in enumerate(doc):
        rect = page.rect
        for block in page.get_text("blocks"):
            x0, y0, x1, y1 = block[:4]
            if x0 < 36 or x1 > rect.width - 36 or y1 > rect.height - 36:
                problems.append(f"page {i+1}: block escapes margins "
                                f"({x0:.0f},{y0:.0f},{x1:.0f},{y1:.0f})")
                break

    # every generated figure must be referenced by the body, and every figure
    # reference must have a caption (an orphan figure is dead weight; a dangling
    # reference is a build that silently drops a panel)
    body = (PAPER / "sections" / "10-body.typ").read_text()
    flat = re.sub(r"\s+", " ", text)
    for fig in sorted((PAPER / "figures").glob("*.pdf")):
        if fig.name not in body:
            problems.append(f"unreferenced figure {fig.name}")
    caps = {int(n) for n in re.findall(r"Figure\s*(\d+):", flat)}
    refs = {int(n) for n in re.findall(r"Figure\s*(\d+)", flat)}
    for n in sorted(refs - caps):
        problems.append(f"Figure {n} is referenced but has no caption")

    print(f"{len(doc)} pages, {len(text)} chars, {len(doc[0].get_images())} images on p1")
    for p in problems:
        print("FAIL:", p)
    if problems:
        return 1
    print("OK ->", OUT.relative_to(ROOT))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
