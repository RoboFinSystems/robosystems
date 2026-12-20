"""What a placement comes to, checked against what the filer reported.

Each placed line's value lands on its row. A style total the filer also
reports is then computed from the style's own rows and compared with the
reported figure, so a placement that drops, doubles or misplaces a line shows
up as a difference on the total it belongs to.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from robosystems.operations.standardization.place import (
  TOTAL,
  Placement,
  totals_above,
)
from robosystems.operations.standardization.styles import Style
from robosystems.operations.standardization.types import ReportLine

HOLDS = "holds"
RECLASSIFIED = "differs by reclassification"
FAILS = "fails"


@dataclass(frozen=True)
class TotalCheck:
  """One total the report states, beside the same total computed from the
  style's rows.

  The two can differ for a reason that is no error: the filer adds a line into
  this total and the style's row for it sits under another (a gain on a sale
  inside operating income), or the reverse. ``reclassified`` names those lines
  with what each adds to the difference.
  """

  total: str
  reported: float
  computed: float
  allowed: float
  reclassified: tuple[tuple[str, float], ...] = ()

  @property
  def ok(self) -> bool:
    return abs(self.reported - self.computed) <= self.allowed

  @property
  def status(self) -> str:
    if self.ok:
      return HOLDS
    moved = sum(amount for _, amount in self.reclassified)
    explained = abs(self.reported - self.computed - moved) <= self.allowed
    return RECLASSIFIED if self.reclassified and explained else FAILS


@dataclass(frozen=True)
class Rollup:
  values: dict[str, float]  # row -> the standardized value
  made_from: dict[str, tuple[tuple[str, float], ...]]  # row -> [(line, weight)]
  checks: tuple[TotalCheck, ...]


def rounding(values: Sequence[float]) -> float:
  """The unit the values are stated in: the largest power of ten, up to a
  million, that divides nearly all of them. Nearly, so that one figure stated
  to the dollar among figures in thousands (a par value) does not set it."""
  stated = [value for value in values if value]
  unit = 1_000_000.0
  while unit > 1.0:
    fits = sum(1 for value in stated if not abs(value) % unit)
    if fits >= 0.9 * len(stated):
      break
    unit /= 10.0
  return unit


def rollup(
  lines: Sequence[ReportLine], placed: Mapping[str, Placement], style: Style
) -> Rollup:
  """Standardize one statement's placed lines and check the reported totals."""
  if not lines:
    return Rollup(values={}, made_from={}, checks=())
  statement = lines[0].statement
  above = totals_above(style, statement)
  by_name = {line.name: line for line in lines}

  def carried(name: str, total_line: str) -> float | None:
    """The weight a line carries into one of its totals in the report."""
    weight, at, seen = 1.0, name, set()
    while at != total_line:
      line = by_name.get(at)
      if line is None or line.calc_parent is None or at in seen:
        return None
      seen.add(at)
      weight *= line.calc_weight
      at = line.calc_parent
    return weight

  reported = {
    p.row: by_name[p.line] for p in placed.values() if p.how == TOTAL and p.row
  }
  made: dict[str, list[tuple[str, float]]] = defaultdict(list)
  weight_of: dict[str, float] = {}
  for line in lines:
    placement = placed[line.name]
    if not placement.carries_value or placement.row is None:
      continue
    weight = 1.0
    total = reported.get(placement.under) if placement.under else None
    in_style = above.get(placement.row, {}).get(placement.under or "")
    if total is not None and in_style:
      in_report = carried(line.name, total.name)
      if in_report is not None:
        # What the line adds to the filer's total, stated as the row adds to
        # the same total in the style: an expense the filer subtracts, placed
        # on a row the style adds, changes sign.
        weight = in_report / in_style
    made[placement.row].append((line.name, weight))
    weight_of[line.name] = weight
  values = {
    row: sum(by_name[name].value * weight for name, weight in parts)
    for row, parts in made.items()
  }

  totals = style.totals.get(statement, {})
  # A total the filer reports as one figure, with nothing under it on the
  # face, is given: there are no parts to compute it from.
  has_parts = {line.calc_parent for line in lines}
  for row, line in reported.items():
    if line.name not in has_parts:
      values[row] = line.value
      made[row].append((line.name, 1.0))

  def compute(row: str, path: frozenset[str] = frozenset()) -> tuple[float, int]:
    if row not in totals or row in path or row in values:
      return values.get(row, 0.0), len(made.get(row, ()))
    amount, count = 0.0, 0
    for term, weight in totals[row]:
      part, n = compute(term, path | {row})
      amount += weight * part
      count += n
    return amount, count

  unit = rounding([line.value for line in lines])
  checks = []
  for row, line in reported.items():
    if row in values:
      continue
    computed, count = compute(row)
    moved: list[tuple[str, float]] = []
    for name, weight in weight_of.items():
      placed_row = placed[name].row or ""
      in_report = carried(name, line.name) or 0.0
      in_style = weight * above.get(placed_row, {}).get(row, 0.0)
      # In one total and not the other: the line was moved, not lost.
      if (in_report != 0.0) != (in_style != 0.0):
        moved.append((name, (in_report - in_style) * by_name[name].value))
    checks.append(
      TotalCheck(row, line.value, computed, unit * max(1, count), tuple(moved))
    )
  return Rollup(
    values=values,
    made_from={row: tuple(parts) for row, parts in made.items()},
    checks=tuple(checks),
  )
