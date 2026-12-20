"""Fixes to a statement's reading, each one tested before it is kept.

Two kinds, and the difference is who was wrong. A **mapping fix**
(``Override``) corrects how a line was read: the report is right and nothing in
it changes. An **adjustment** (``Adjustment``) corrects the report: a sign, a
scale, a figure the report itself states differently elsewhere, a part left
out of a sum. It adds a marked line beside what was filed and never edits a
filed one.

Whoever proposes a fix (a rule, a model, a person), ``judge`` decides whether
it is kept, by the one test there is: the totals the filer states. A fix is
accepted where a total that failed now holds and none that held now fails.
Nothing is taken on the word of what proposed it.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass

from robosystems.operations.standardization.place import TOTAL, place
from robosystems.operations.standardization.rollup import FAILS, NOT_STATED, rollup
from robosystems.operations.standardization.styles import Style
from robosystems.operations.standardization.types import (
  DERIVED,
  Adjustment,
  Override,
  ReportLine,
)

ADDS = ("missing part", "does not foot", DERIVED)


def adjusted(
  lines: Sequence[ReportLine], adjustments: Iterable[Adjustment]
) -> list[ReportLine]:
  """The statement's lines as adjusted: a restated line in place of the filed
  one, an added line just before the line it adds into, where a statement
  lists the parts of a total. Each carries the type of the
  adjustment that made it. An adjustment the statement cannot take (a line it
  does not have, a parent it does not have, a name already taken, a restated
  figure that cites no fact) is left out."""
  out = list(lines)
  names = {line.name for line in out}
  for adjustment in adjustments:
    if adjustment.type in ADDS:
      if adjustment.amount is None or adjustment.parent not in names:
        continue
      if adjustment.line in names:
        continue
      parent = next(i for i, line in enumerate(out) if line.name == adjustment.parent)
      out.insert(
        parent,
        ReportLine(
          name=adjustment.line,
          label=adjustment.line.rsplit(":", 1)[-1],
          statement=out[parent].statement,
          value=adjustment.amount,
          statement_name=out[parent].statement_name,
          calc_parent=adjustment.parent,
          adjusted=adjustment.type,
          derived_from=adjustment.sources,
        ),
      )
      names.add(adjustment.line)
    elif adjustment.type == "restated":
      if adjustment.amount is None or not adjustment.sources:
        continue
      if adjustment.line not in names:
        continue
      at = next(i for i, line in enumerate(out) if line.name == adjustment.line)
      out[at] = dataclasses.replace(
        out[at],
        value=adjustment.amount,
        adjusted=adjustment.type,
        derived_from=adjustment.sources,
      )
    elif adjustment.type == "weight":
      if adjustment.factor is None or adjustment.line not in names:
        continue
      at = next(i for i, line in enumerate(out) if line.name == adjustment.line)
      out[at] = dataclasses.replace(
        out[at],
        calc_weight=out[at].calc_weight * adjustment.factor,
        adjusted=adjustment.type,
      )
    elif adjustment.factor is not None and adjustment.line in names:
      at = next(i for i, line in enumerate(out) if line.name == adjustment.line)
      out[at] = dataclasses.replace(
        out[at], value=out[at].value * adjustment.factor, adjusted=adjustment.type
      )
  return out


@dataclass(frozen=True)
class Verdict:
  """What a proposed set of fixes does to the totals the filer states."""

  fixed: tuple[str, ...]  # failed before, hold now
  broken: tuple[str, ...]  # held before, fail now
  # Checked before and not now, unless its line is read as another total
  # that is checked and does not fail.
  dropped: tuple[str, ...]
  failing: tuple[str, ...]  # still failing

  @property
  def accepted(self) -> bool:
    """Something was fixed and nothing was paid for it. A fix that stops a
    total being checked (by reading the line as no total) has not fixed it.
    Reading a line as another total is no such fix where that total is then
    checked and holds: total liabilities filed under the element for
    noncurrent liabilities."""
    return bool(self.fixed) and not self.broken and not self.dropped

  @property
  def clean(self) -> bool:
    """Accepted, and every total the statement states now holds."""
    return self.accepted and not self.failing


def statuses(
  lines: Sequence[ReportLine],
  style: Style,
  overrides: Iterable[Override] = (),
  adjustments: Iterable[Adjustment] = (),
  settled: Mapping[str, str] | None = None,
) -> dict[str, str]:
  """total -> how it compares with the filer's, for one statement as read
  with the given fixes."""
  return _read(lines, style, overrides, adjustments, settled)[0]


def _read(
  lines: Sequence[ReportLine],
  style: Style,
  overrides: Iterable[Override],
  adjustments: Iterable[Adjustment],
  settled: Mapping[str, str] | None,
) -> tuple[dict[str, str], dict[str, str]]:
  """The statuses, and line -> the total it is read as."""
  read = adjusted(lines, adjustments)
  placed = place(read, style, settled, overrides)
  checks = rollup(read, placed, style).checks
  return (
    {check.total: check.status for check in checks},
    {p.line: p.row for p in placed.values() if p.how == TOTAL and p.row},
  )


def judge(
  lines: Sequence[ReportLine],
  style: Style,
  overrides: Iterable[Override] = (),
  adjustments: Iterable[Adjustment] = (),
  standing: tuple[Iterable[Override], Iterable[Adjustment]] = ((), ()),
  settled: Mapping[str, str] | None = None,
) -> Verdict:
  """Compare the statement read with the proposed fixes against the statement
  read with only the ``standing`` ones (those already accepted)."""
  kept_overrides, kept_adjustments = (list(standing[0]), list(standing[1]))
  before, was = _read(lines, style, kept_overrides, kept_adjustments, settled)
  after, now = _read(
    lines,
    style,
    [*kept_overrides, *overrides],
    [*kept_adjustments, *adjustments],
    settled,
  )
  # A total whose line is now read as another total, checked and not failing.
  read_again = {
    total
    for line, total in was.items()
    if (to := now.get(line)) and to != total and after.get(to, FAILS) != FAILS
  }
  return Verdict(
    fixed=tuple(
      total
      for total, status in before.items()
      if status == FAILS and (after.get(total, FAILS) != FAILS or total in read_again)
    ),
    broken=tuple(
      total
      for total, status in after.items()
      if status == FAILS and before.get(total) != FAILS
    ),
    dropped=tuple(
      total for total in before if total not in after and total not in read_again
    ),
    failing=tuple(total for total, status in after.items() if status == FAILS),
  )


def sound(
  lines: Sequence[ReportLine],
  style: Style,
  overrides: Iterable[Override] = (),
  adjustments: Iterable[Adjustment] = (),
) -> bool:
  """Whether fixes that were accepted once can still be applied: read with
  them, no total that holds without them fails, and none is read away. Fixes
  are kept as files and the reader and the styles change under them, so a
  build asks this each time and applies none of a statement's fixes where the
  answer is no. (A fix the reader has since made needless would count its
  amount twice.)"""
  verdict = judge(lines, style, overrides, adjustments)
  return not verdict.broken and not verdict.dropped


def _valued(
  lines: Sequence[ReportLine],
  style: Style,
  overrides: Iterable[Override],
  adjustments: Iterable[Adjustment],
) -> int:
  """How many of the style's totals have a value in the statement so read."""
  read = adjusted(lines, adjustments)
  totals = rollup(read, place(read, style, overrides=overrides), style).totals
  return sum(1 for total in totals.values() if total.how != NOT_STATED)


def carried(
  lines: Sequence[ReportLine],
  style: Style,
  overrides: Iterable[Override] = (),
  adjustments: Iterable[Adjustment] = (),
) -> tuple[list[Override], list[Adjustment]]:
  """The fixes accepted for one statement that hold for another statement of
  the same filer: its report for another period.

  A filer names its lines the same way year after year, and makes the same
  mistakes, so a fix found once is the first thing to try the next time. It
  is still only a proposal: a fix is carried where the statement has the line
  it names and this statement's own totals take it (a failing total holds, or
  a total that had no value has one, and nothing that held fails). A fix that
  carries an amount is never carried: an amount belongs to its report.

  Tried together first, the way they were accepted; then one at a time, for a
  statement where only some of them apply."""
  names = {line.name for line in lines}
  moves = [fix for fix in overrides if fix.line in names]
  changes = [
    fix
    for fix in adjustments
    if fix.line in names and fix.amount is None and fix.factor is not None
  ]

  if not moves and not changes:
    return [], []
  as_read = _valued(lines, style, (), ())

  def worth(some: list[Override], more: list[Adjustment]) -> bool:
    verdict = judge(lines, style, some, more)
    if verdict.broken or verdict.dropped:
      return False
    return bool(verdict.fixed) or _valued(lines, style, some, more) > as_read

  if worth(moves, changes):
    return moves, changes
  kept_moves = [fix for fix in moves if worth([fix], [])]
  kept_changes = [fix for fix in changes if worth([], [fix])]
  if (kept_moves or kept_changes) and sound(lines, style, kept_moves, kept_changes):
    return kept_moves, kept_changes
  return [], []
