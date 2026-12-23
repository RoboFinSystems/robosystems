"""What code reads from the PDF itself: where the pages open, a few pages as a
file of their own, and the scale the pages state in words."""

from __future__ import annotations

import io
import re
from pathlib import Path

_OPENING_CHARS = 500
# "in millions", "CHF million", "(thousands)", "billions of euros".
_SCALE_WORDS = {"thousand": 1e3, "million": 1e6, "billion": 1e9}
_SCALE = re.compile(r"\b(thousand|million|billion)s?\b", re.IGNORECASE)


def page_texts(pdf: Path) -> list[str]:
  """The text layer of every page, in order. A page with none is empty."""
  import pypdfium2

  document = pypdfium2.PdfDocument(str(pdf))
  try:
    texts = []
    for number in range(len(document)):
      page = document[number]
      textpage = page.get_textpage()
      try:
        texts.append(textpage.get_text_range())
      finally:
        textpage.close()
        page.close()
    return texts
  finally:
    document.close()


def openings(texts: list[str]) -> str:
  """Each page's opening words, for finding the statements among them."""
  return "\n".join(
    f"--- page {number + 1} ---\n{' '.join(text.split())[:_OPENING_CHARS]}"
    for number, text in enumerate(texts)
  )


def pages_pdf(pdf: Path, pages: list[int]) -> bytes:
  """The chosen pages (from 1) as a PDF of their own."""
  from pypdf import PdfReader, PdfWriter

  source = PdfReader(str(pdf))
  writer = PdfWriter()
  for page in pages:
    writer.add_page(source.pages[page - 1])
  buffer = io.BytesIO()
  writer.write(buffer)
  return buffer.getvalue()


def stated_scales(texts: list[str], pages: list[int]) -> set[float]:
  """Every scale the given pages name in words. Empty when they name none."""
  found: set[float] = set()
  for page in pages:
    if 1 <= page <= len(texts):
      for word in _SCALE.findall(texts[page - 1]):
        found.add(_SCALE_WORDS[word.lower()])
  return found
