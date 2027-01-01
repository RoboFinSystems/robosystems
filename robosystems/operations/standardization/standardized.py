"""One statement as standardized: every row and total of the style with its
value and how it was arrived at, and every line of the report with where it
went.

Two readings. **Standardized** is the report read into the style: lines placed,
mapping fixes applied, a line stated only by member given its value, a total
the filer does not state derived from the rows. Nothing the filer stated is
changed. **Corrected** adds the adjustments, where a report is wrong as filed
(a sign, a figure the report states differently elsewhere, a part left out).
It is given only for a statement that has one, so that a statement with a
corrected reading is one somebody found an error in.

No number here comes from outside the report: a value is a line's, a sum of
lines, or a figure an adjustment computed from the report or cited from it.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from robosystems.operations.standardization.layers import Fixes
from robosystems.operations.standardization.overrides import adjusted, judge
from robosystems.operations.standardization.place import TOTAL, place, totals_above
from robosystems.operations.standardization.rollup import DERIVED, STATED, rollup
from robosystems.operations.standardization.styles import Style
from robosystems.operations.standardization.types import (
  DERIVED as FROM_MEMBERS,
)
from robosystems.operations.standardization.types import (
  READING,
  ReportLine,
)

# An amount added for no reason but that the filer's own total needs it.
TO_FOOT = "does not foot"

STANDARDIZED = "standardized"
CORRECTED = "corrected"
# How a row that is not a total has its value: the lines placed on it.
PLACED = "placed"
# A total the filer states as one figure, with nothing under it to check.
GIVEN = "given"


@dataclass(frozen=True)
class RowValue:
  """One row or total of the style in one reading of one statement."""

  statement: str
  reading: str
  row: str
  is_total: bool
  # None for a total the filer does not state and that is not derived.
  value: float | None
  # ``PLACED`` for a row; for a total, how it stands (``rollup.StyleTotal``).
  how: str
  # A total the filer states: how the style's rows compare with it, or
  # ``GIVEN``. None for a row and for a total the filer does not state.
  check: str | None = None
  # A total not derived: why, and what the lines in doubt come to.
  reason: str | None = None
  unsure: float = 0.0
  # The lines that make a row, or the terms a derived total is added up from.
  parts: int = 0
  # For a total derived from the rows: each term with a value and the weight
  # it enters at. Empty for a row and for a total the filer states.
  terms: tuple[tuple[str, float], ...] = ()
  # How many lines on the row, or beneath the total, a fix placed or changed.
  fix_lines: int = 0
  # What the lines on the row, or beneath the total, come to that were added
  # only so that a total of the filer's foots. A check that holds over such
  # an amount holds because the amount was sized to make it.
  added_to_foot: float = 0.0


@dataclass(frozen=True)
class LineSource:
  """One line of the report in one reading: its value and where it went."""

  statement: str
  reading: str
  line: str
  label: str
  value: float
  # The row its value lands on, and the weight it carries there. None for a
  # line that carries no value to a row (a total, a subtotal of the report,
  # a line counted in its parent, set aside or unplaced).
  row: str | None
  weight: float | None
  how: str
  calc_parent: str | None
  # None for a line as filed; else the adjustment or derivation that made it.
  adjusted: str | None
  derived_from: tuple[str, ...]
  # True where a mapping fix decided how the line is read.
  overridden: bool
  # The identifiers of the filed facts the value is read from, where known.
  facts: tuple[str, ...] = ()
  # The style total this line states, where it is one.
  total: str | None = None


def standardized(
  lines: Sequence[ReportLine],
  style: Style,
  fixes: Fixes | None = None,
  settled: Mapping[str, str] | None = None,
) -> tuple[list[RowValue], list[LineSource]]:
  """One statement's rows and line sources, in the standardized reading and,
  where the statement has an adjustment that corrects it, the corrected one.

  ``settled`` is line -> row for lines an answer has put on a row: ``place``
  reads it only for a line code leaves on a total's other row, and only where
  no total the report states would come to something else by it."""
  if not lines:
    return [], []
  fixes = fixes or Fixes()
  readings = [STANDARDIZED]
  if any(READING.get(fix.type) == CORRECTED for fix in fixes.adjustments):
    readings.append(CORRECTED)
  rows: list[RowValue] = []
  sources: list[LineSource] = []
  for reading in readings:
    applied = [
      fix
      for fix in fixes.adjustments
      if reading == CORRECTED or READING.get(fix.type) == STANDARDIZED
    ]
    read = adjusted(lines, applied)
    with_fixes = fixes
    if reading == STANDARDIZED and len(readings) > 1 and fixes.overrides:
      # The mapping fixes were accepted together with the corrections. On
      # their own they stay only where no total is the worse for them.
      if not judge(read, style, fixes.overrides).harmless:
        with_fixes = Fixes(adjustments=fixes.adjustments)
    found = _one(read, style, with_fixes, reading, settled)
    rows.extend(found[0])
    sources.extend(found[1])
  return rows, sources


def _one(
  lines: Sequence[ReportLine],
  style: Style,
  fixes: Fixes,
  reading: str,
  settled: Mapping[str, str] | None = None,
) -> tuple[list[RowValue], list[LineSource]]:
  statement = lines[0].statement
  placed = place(lines, style, settled, overrides=fixes.overrides)
  rolled = rollup(lines, placed, style)
  status = {check.total: check.status for check in rolled.checks}
  above = totals_above(style, statement)
  fix_lines: dict[str, int] = {}
  to_foot: dict[str, float] = {}
  for line in lines:
    placement = placed[line.name]
    changed = placement.overridden or line.adjusted not in (None, FROM_MEMBERS)
    if not changed:
      continue
    # The row or total the line is on, else the total the filer adds it into.
    at = placement.row if placement.row else placement.under
    if at is None:
      continue
    for row in (at, *above.get(at, {})):
      fix_lines[row] = fix_lines.get(row, 0) + 1
      if line.adjusted == TO_FOOT:
        to_foot[row] = to_foot.get(row, 0.0) + abs(line.value)
  rows: list[RowValue] = []
  for row in style.rows.get(statement, ()):
    total = rolled.totals.get(row)
    if total is not None:
      check = status.get(row) or (GIVEN if total.how == STATED else None)
      rows.append(
        RowValue(
          statement=statement,
          reading=reading,
          row=row,
          is_total=True,
          value=total.value,
          how=total.how,
          check=check,
          reason=total.reason,
          unsure=total.unsure,
          parts=len(total.summed_from),
          terms=tuple((term, weight) for term, weight, _ in total.summed_from)
          if total.how == DERIVED
          else (),
          fix_lines=fix_lines.get(row, 0),
          added_to_foot=to_foot.get(row, 0.0),
        )
      )
    elif row in rolled.values:
      rows.append(
        RowValue(
          statement=statement,
          reading=reading,
          row=row,
          is_total=False,
          value=rolled.values[row],
          how=PLACED,
          parts=len(rolled.made_from.get(row, ())),
          fix_lines=fix_lines.get(row, 0),
          added_to_foot=to_foot.get(row, 0.0),
        )
      )
  weight_on = {
    (row, name): weight
    for row, parts in rolled.made_from.items()
    for name, weight in parts
  }
  sources = [
    LineSource(
      statement=statement,
      reading=reading,
      line=line.name,
      label=line.label,
      value=line.value,
      row=placement.row if placement.carries_value else None,
      # A line that carries a value has a row, and its weight there.
      weight=weight_on.get((placement.row or "", line.name))
      if placement.carries_value
      else None,
      how=placement.how,
      calc_parent=line.calc_parent,
      adjusted=line.adjusted,
      derived_from=line.derived_from,
      overridden=placement.overridden,
      facts=line.facts,
      total=placement.row if placement.how == TOTAL else None,
    )
    for line in lines
    for placement in (placed[line.name],)
  ]
  return rows, sources
