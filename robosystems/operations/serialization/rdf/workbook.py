"""The workbook: a report's holon projected into an Excel file.

One sheet per section of the report behind a contents sheet that names the
holon by IRI and digest. A row is a line, a column a period, and a line's
breakdowns by the section's own axes sit beneath it. Every number is the
reported fact and no cell is a formula. xbrlkit writes it from the holon
alone, so it is derived from the stored artifact and never from the rows.
"""

from __future__ import annotations

from xbrlkit import __version__ as XBRLKIT_VERSION
from xbrlkit.holon.workbook import CONTENT_TYPE, EXTENSION, workbook_from_holon

from robosystems.operations.roboledger.report_work import require_inline_context

WORKBOOK_EXTENSION = EXTENSION
# Where a built workbook is kept; the writer's version is in the name, as for
# the DataBook, so an upgrade of xbrlkit is not answered from an older file.
WORKBOOK_CACHE_EXTENSION = f".xbrlkit-{XBRLKIT_VERSION}{WORKBOOK_EXTENSION}"
WORKBOOK_CONTENT_TYPE = CONTENT_TYPE

# What the holon carries that the workbook does not. It draws every section
# with its breakdowns, so the facts it leaves out are only those dated on a
# period too sparse to get a column; its contents sheet counts them.
WORKBOOK_OMITTED_CONTENT: tuple[str, ...] = (
  "sparse_period_facts",
  "presentation_links",
  "calculation_links",
  "definition_links",
  "ib_envelopes",
  "framework_pins",
  "filing_lifecycle",
)


def serialize_holon_to_workbook(holon: str, *, holon_filename: str) -> bytes:
  """The workbook for ``holon``, naming ``holon_filename`` as where to get it."""
  require_inline_context(holon)
  return workbook_from_holon(holon, href=holon_filename)
