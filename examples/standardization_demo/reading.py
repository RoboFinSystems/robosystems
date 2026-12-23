"""The reading record and its checks, which live in the platform.

Kept as a module of the example so its own imports read the same; the one copy
is ``robosystems.operations.roboinvestor.reading``.
"""

from robosystems.operations.roboinvestor.reading import (
  BlockType,
  Borrowed,
  Built,
  Line,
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
  render_pages,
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
  "namespace",
  "render_pages",
  "report_id",
]
