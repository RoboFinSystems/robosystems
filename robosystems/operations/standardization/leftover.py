"""The lines code left on an "other" row, put to a narrow question.

Code places a line it cannot name on the row for what is left under a total.
That keeps every total right and says nothing about which row the line belongs
on. The total is already known, so the question that remains is small: which of
the few rows under that total holds this line, if any does. One request per
total, the target narrowed to the rows beneath it.

An answer moves a line only between rows of the same total, so no total changes
by it. It is kept as a candidate with its probabilities, and ``place`` applies
the settled ones only where they are handed to it.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from robosystems.operations.standardization.place import OTHER, Placement
from robosystems.operations.standardization.styles import Style
from robosystems.operations.standardization.types import Answer, ReportLine, Target


@dataclass(frozen=True)
class Leftover:
  """The lines left under one total, and the rows they could belong on."""

  total: str
  target: Target  # the style's target, narrowed to the rows beneath the total
  indices: tuple[int, ...]  # the lines to ask about, by place in the statement


def rows_beneath(style: Style, statement: str, total: str) -> tuple[str, ...]:
  """The rows a line under a total could belong on: every row beneath it that
  is no total itself and no row for what is left."""
  totals = style.totals.get(statement, {})
  remainder = set(style.outside.values()) | {
    row for (on, _), row in style.others.items() if on == statement
  }
  rows: list[str] = []
  seen: set[str] = set()

  def walk(at: str) -> None:
    for term, _ in totals.get(at, ()):
      if term in seen:
        continue
      seen.add(term)
      if term in totals:
        walk(term)
      elif term not in remainder:
        rows.append(term)

  walk(total)
  return tuple(rows)


def leftovers(
  lines: Sequence[ReportLine], placed: Mapping[str, Placement], style: Style
) -> list[Leftover]:
  """What to ask about one statement: per total, the lines with a value that
  sit on its other row. A total with fewer than two rows beneath it leaves
  nothing to choose between, so its lines are not asked about."""
  if not lines:
    return []
  statement = lines[0].statement
  total_of = {
    row: total for (on, total), row in style.others.items() if on == statement
  }
  left: dict[str, list[int]] = defaultdict(list)
  for i, line in enumerate(lines):
    placement = placed[line.name]
    if placement.how == OTHER and placement.row in total_of and line.value:
      left[total_of[placement.row]].append(i)
  out: list[Leftover] = []
  for total, indices in left.items():
    rows = set(rows_beneath(style, statement, total))
    offered = tuple(
      line for line in style.target.lines_of(statement) if line.id in rows
    )
    if len(offered) < 2:
      continue
    target = Target(
      name=style.target.name,
      version=style.target.version,
      lines=offered,
      totals={},
    )
    out.append(Leftover(total, target, tuple(indices)))
  return out


def settled(
  answers: Mapping[str, Answer], fits: float = 0.7, choice: float = 0.7
) -> dict[str, str]:
  """line -> row, for the answers firm on both questions: that some row holds
  the line, and which. Anything less stays on the other row."""
  return {
    name: answer.choice
    for name, answer in answers.items()
    if answer.fits >= fits and answer.probability >= choice
  }
