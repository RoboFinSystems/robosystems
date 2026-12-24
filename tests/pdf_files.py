"""Small PDFs built in memory for tests that read a stored file."""

from __future__ import annotations

import zlib


def printed(*lines: str) -> bytes:
  """A page's content: these lines, one under another."""
  return b"".join(
    f"BT /F1 10 Tf 72 {720 - 18 * n} Td ({line}) Tj ET\n".encode()
    for n, line in enumerate(lines)
  )


def text_of(decoded_bytes: int) -> bytes:
  """A page's content: this many bytes of printed text."""
  line = b"(" + b"A" * 1000 + b") Tj\n"
  return b"BT /F1 10 Tf 72 700 Td\n" + line * (decoded_bytes // len(line)) + b"ET\n"


def pdf_of(contents: list[bytes], pages: list[int] | None = None) -> bytes:
  """A PDF whose page n draws ``contents[pages[n]]``; one page a content by
  default."""
  drawn = list(range(len(contents))) if pages is None else pages
  first_content = 4
  first_page = first_content + len(contents)
  kids = " ".join(f"{first_page + n} 0 R" for n in range(len(drawn)))
  objects = [
    b"<< /Type /Catalog /Pages 2 0 R >>",
    f"<< /Type /Pages /Kids [{kids}] /Count {len(drawn)} >>".encode(),
    b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
  ]
  for content in contents:
    packed = zlib.compress(content, 9)
    objects.append(
      f"<< /Length {len(packed)} /Filter /FlateDecode >>\nstream\n".encode()
      + packed
      + b"\nendstream"
    )
  objects += [
    b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
    b"/Resources << /Font << /F1 3 0 R >> >> /Contents "
    + f"{first_content + content} 0 R >>".encode()
    for content in drawn
  ]
  out = b"%PDF-1.4\n"
  offsets = []
  for number, body in enumerate(objects, 1):
    offsets.append(len(out))
    out += f"{number} 0 obj\n".encode() + body + b"\nendobj\n"
  xref = len(out)
  out += f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode()
  out += b"".join(f"{offset:010d} 00000 n \n".encode() for offset in offsets)
  out += (
    f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n"
  ).encode()
  return out


# A five-page report whose fourth page prints an income statement.
STATEMENT_LINES = [
  "Consolidated income statement",
  "In millions of euros          2024",
  "Sales                          100",
  "Costs                         \\(60\\)",
  "Profit                          40",
]
STATEMENT_TEXT = (
  "Consolidated income statement\r\nIn millions of euros 2024\r\n"
  "Sales 100\r\nCosts (60)\r\nProfit 40"
)
REPORT = pdf_of(
  [
    printed("Cover"),
    printed("Contents"),
    printed("Review of the year"),
    printed(*STATEMENT_LINES),
    printed("Notes"),
  ]
)
