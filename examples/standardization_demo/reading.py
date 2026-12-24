"""The reading record and its checks, which live in the platform.

Kept as a module of the example so its own imports read the same; the one copy
is ``robosystems.operations.roboinvestor.reading``. What opens the PDF is here:
the example reads a file on the machine it runs on, with xbrlkit.
"""

from pathlib import Path

from robosystems.operations.roboinvestor.reading import (
  BlockType,
  Borrowed,
  Built,
  Line,
  Locator,
  PageLines,
  Period,
  PeriodType,
  Reading,
  Statement,
  Sum,
  build_report,
  footing,
  latest,
  namespace,
  report_id,
)

__all__ = [
  "BlockType",
  "Borrowed",
  "Built",
  "Line",
  "PageLines",
  "Period",
  "PeriodType",
  "Reading",
  "Statement",
  "Sum",
  "build_report",
  "footing",
  "latest",
  "locate_in",
  "namespace",
  "render_pages",
  "report_id",
]


def locate_in(pdf: Path) -> Locator:
  """The locator ``build_report`` takes, for a PDF on this machine."""
  from xbrlkit.locate import locate

  return lambda tables: [
    locate(pdf, page, [(label, list(values)) for label, values in rows])
    for page, rows in tables
  ]


def render_pages(pdf: Path, built: Built, folder: Path) -> list[Path]:
  """Each statement page as an image with its boxes drawn."""
  from xbrlkit.locate import render

  folder.mkdir(parents=True, exist_ok=True)
  written = []
  for page, boxes in sorted(built.pages.items()):
    path = folder / f"page-{page}-boxed.png"
    render(pdf, page, boxes, path)
    written.append(path)
  return written
