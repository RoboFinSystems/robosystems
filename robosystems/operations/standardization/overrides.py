"""Fixes to a statement's reading, each one tested before it is kept.

Two kinds, and the difference is who was wrong. A **mapping fix**
(``Override``) corrects how a line was read: the report is right and nothing in
it changes. An **adjustment** (``Adjustment``) corrects the report: a sign, a
scale, a part left out of a sum. It adds a marked line beside what was filed
and never edits a filed one.

Whoever proposes a fix (a rule, a model, a person), ``judge`` decides whether
it is kept, by the one test there is: the totals the filer states. A fix is
accepted where a total that failed now holds and none that held now fails.
Nothing is taken on the word of what proposed it.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass

from robosystems.operations.standardization.place import place
from robosystems.operations.standardization.rollup import FAILS, rollup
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
  does not have, a parent it does not have, a name already taken) is left
  out."""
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
  dropped: tuple[str, ...]  # checked before, not checked now
  failing: tuple[str, ...]  # still failing

  @property
  def accepted(self) -> bool:
    """Something was fixed and nothing was paid for it. A fix that stops a
    total being checked (by reading the line as no total) has not fixed it."""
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
  read = adjusted(lines, adjustments)
  placed = place(read, style, settled, overrides)
  return {check.total: check.status for check in rollup(read, placed, style).checks}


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
  before = statuses(lines, style, kept_overrides, kept_adjustments, settled)
  after = statuses(
    lines,
    style,
    [*kept_overrides, *overrides],
    [*kept_adjustments, *adjustments],
    settled,
  )
  return Verdict(
    fixed=tuple(
      total
      for total, status in before.items()
      if status == FAILS and after.get(total, FAILS) != FAILS
    ),
    broken=tuple(
      total
      for total, status in after.items()
      if status == FAILS and before.get(total) != FAILS
    ),
    dropped=tuple(total for total in before if total not in after),
    failing=tuple(total for total, status in after.items() if status == FAILS),
  )
