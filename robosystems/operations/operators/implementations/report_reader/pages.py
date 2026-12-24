"""What code reads from the PDF itself: where the pages open, a few pages as a
file of their own, and the scale the pages state in words.

The file is opened only by the stored-file reader (`StoredPdfReader`), in its
own process and within its bounds; nothing here parses it.
"""

from __future__ import annotations

import re
from collections.abc import Sequence

from robosystems.operations.document_service import StoredPdfReader

_OPENING_CHARS = 500
# "in millions", "CHF million", "(thousands)", "billions of euros".
_SCALE_WORDS = {"thousand": 1e3, "million": 1e6, "billion": 1e9}
_SCALE = re.compile(r"\b(thousand|million|billion)s?\b", re.IGNORECASE)
# Every page of the longest file read whole, in as many reads as it takes.
TEXT_READ_SECONDS = 120


def page_count(pdf: StoredPdfReader) -> int:
  """How many pages the file has, before any of them is read."""
  return pdf.page_count()


def page_texts(
  pdf: StoredPdfReader, count: int, pages: Sequence[int] = ()
) -> list[str]:
  """One entry a page of the file, in order: the text layer of the pages
  named, or of every page when none is. A page not read is empty, and so is
  one with no text layer.

  When every page is read to find the statements among them, a page past the
  reader's decoded size is left unread, as a report's cover or a chart may
  be; the statements themselves are held to that size when they are read. A
  file with nothing else to read is refused for it.
  """
  numbers = range(1, count + 1)
  if pages:
    read = pdf.page_texts(list(pages), seconds=TEXT_READ_SECONDS)
  else:
    read = pdf.page_texts(numbers, seconds=TEXT_READ_SECONDS, leave_large=True)
  texts = [read.get(number) or "" for number in numbers]
  unread = [number for number, text in read.items() if text is None]
  if unread and not any(text.strip() for text in texts):
    # Asked for by name, the first such page refuses the read and says why.
    pdf.page_texts(unread[:1], seconds=TEXT_READ_SECONDS)
  return texts


def openings(texts: list[str]) -> str:
  """Each page's opening words, for finding the statements among them."""
  return "\n".join(
    f"--- page {number + 1} ---\n{' '.join(text.split())[:_OPENING_CHARS]}"
    for number, text in enumerate(texts)
  )


def pages_pdf(pdf: StoredPdfReader, pages: list[int]) -> bytes:
  """The chosen pages (from 1) as a PDF of their own."""
  return pdf.subset(pages)


def check_places(pdf: StoredPdfReader, pages: list[int]) -> None:
  """Read the chosen pages once the way values are found on them, so a page
  past a bound of the reader is refused before a reading of it is asked for."""
  pdf.places([(page, []) for page in pages])


def stated_scales(texts: list[str], pages: list[int]) -> set[float]:
  """Every scale the given pages name in words. Empty when they name none."""
  found: set[float] = set()
  for page in pages:
    if 1 <= page <= len(texts):
      for word in _SCALE.findall(texts[page - 1]):
        found.add(_SCALE_WORDS[word.lower()])
  return found
