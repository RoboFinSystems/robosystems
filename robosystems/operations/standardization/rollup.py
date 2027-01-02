"""What a placement comes to, checked against what the filer reported.

Each placed line's value lands on its row. A style total the filer also
reports is then computed from the style's own rows and compared with the
reported figure, so a placement that drops, doubles or misplaces a line shows
up as a difference on the total it belongs to.

Every total of the style then gets a standing (``StyleTotal``): the filer's
own figure where the report states one, the rows added up where it states
none and the rows can be relied on for it, and no value otherwise. A derived
total is a figure the report does not contain, so it is always marked, with
the terms it was added up from.

A total is derived only where no line of unknown place could be a part of
it. Measured by hiding totals filers do state and deriving them again
(``score_filer_styles``): with that rule the derived figure is the filer's in
nearly every case, and with lines of unknown place allowed up to a twentieth
of the total it is not in about one case in ten.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from robosystems.operations.standardization.place import (
  OTHER,
  TOTAL,
  UNPLACED,
  Placement,
  rounding,
  totals_above,
)
from robosystems.operations.standardization.styles import Style
from robosystems.operations.standardization.types import ReportLine, allowance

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


# How a total of the style stands in one standardized statement.
STATED = "stated by the filer"
DERIVED = "derived from the rows"
NOT_STATED = "the filer states none"

# Why a total the filer does not state is not derived either.
NOTHING_BENEATH = "no row beneath it has a value"
ONE_SIDE = "a total it is the difference of has no value"
MAY_HOLD_MORE = "lines that may belong to it are on no row of it"
TOTAL_BENEATH_FAILS = (
  "a total beneath it holds a line counted elsewhere, and its rows do not add up"
)


@dataclass(frozen=True)
class StyleTotal:
  """One total of the style, as a standardized statement carries it.

  ``STATED``: the report has a line for it, and ``value`` is that line's (how
  the style's rows compare with it is the ``TotalCheck`` of the same name).
  ``DERIVED``: the report has none, and ``value`` is the style's terms added
  up; a figure of the standardized reading, never of the report. ``NOT_STATED``:
  the report has none and the rows are not enough to say, for ``reason``.
  """

  total: str
  how: str
  value: float | None = None
  # A total the filer does not state: each term that has a value, its weight
  # and that value. A term that is a total the filer states has the filer's
  # figure. For a total not derived, what is known of it and no more.
  summed_from: tuple[tuple[str, float, float], ...] = ()
  # A total the filer does not state: what the lines come to that may be
  # parts of it and are on no row of it.
  unsure: float = 0.0
  reason: str | None = None
  # The lines that amount is made of.
  in_doubt: tuple[str, ...] = ()


@dataclass(frozen=True)
class Rollup:
  values: dict[str, float]  # row -> the standardized value
  made_from: dict[str, tuple[tuple[str, float], ...]]  # row -> [(line, weight)]
  checks: tuple[TotalCheck, ...]
  # total -> how it stands, every total of the style in the style's order
  totals: dict[str, StyleTotal]


def rollup(
  lines: Sequence[ReportLine], placed: Mapping[str, Placement], style: Style
) -> Rollup:
  """Standardize one statement's placed lines, check the totals the report
  states and give every total of the style its standing."""
  if not lines:
    return Rollup(values={}, made_from={}, checks=(), totals={})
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

  def sense(row: str) -> float:
    """1, or -1 where the report states a total the other way round from the
    style: net interest and other as an expense, taken off, where the style's
    non-operating total is income, added on. How the line adds into a total
    the report states above it, against how the style's total adds into that
    same total, says which."""
    line = reported[row]
    for higher, weight in above.get(row, {}).items():
      up = reported.get(higher)
      if up is None or up is line:
        continue
      into = carried(line.name, up.name)
      if into:
        return -1.0 if into * weight < 0 else 1.0
    return 1.0

  def stated(row: str) -> float:
    """A total the report states, in the sense the style's total has."""
    return reported[row].value * sense(row)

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
        weight = in_report * sense(placement.under or "") / in_style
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
      values[row] = stated(row)
      made[row].append((line.name, sense(row)))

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
      in_report = (carried(name, line.name) or 0.0) * sense(row)
      in_style = weight * above.get(placed_row, {}).get(row, 0.0)
      # In one total and not the other: the line was moved, not lost.
      if (in_report != 0.0) != (in_style != 0.0):
        moved.append((name, (in_report - in_style) * by_name[name].value))
    checks.append(
      TotalCheck(row, stated(row), computed, allowance(unit, count), tuple(moved))
    )
  status = {check.total: check.status for check in checks}
  # The totals the filer states whose own sum and the style's do not hold the
  # same lines.
  moved_in = {check.total for check in checks if check.reclassified}
  # Among them, those the style's rows do not come to either: neither the
  # filer's figure (it holds a line the style counts elsewhere) nor the rows
  # can be added into a total above.
  no_figure = {total for total in moved_in if status[total] == FAILS}
  met: set[str] = set()

  def standing(row: str, path: frozenset[str] = frozenset()) -> float | None:
    """What a row or total brings to a total derived above it: the filer's
    own figure for a total the report states, else the rows. Where the
    filer's total holds a line the style counts elsewhere, the rows: the
    filer's figure and the row that line sits on would count it twice.
    Where the rows do not come to that total either, it is noted in ``met``
    and nothing derived above it is a figure."""
    if row in no_figure:
      met.add(row)
    if row in reported and row not in moved_in:
      return stated(row)
    if row in values:
      return values[row]
    if row not in totals or row in path:
      return None
    found = [
      weight * part
      for term, weight in totals[row]
      if (part := standing(term, path | {row})) is not None
    ]
    return sum(found) if found else None

  outside = style.outside.get(statement)
  # total -> the ways a row beneath it adds into it: 1, -1 or both.
  ways: dict[str, set[float]] = defaultdict(set)
  for beneath, higher in above.items():
    if beneath not in totals:
      for total, weight in higher.items():
        ways[total].add(1.0 if weight > 0 else -1.0)

  def top(name: str) -> str:
    """The line at the head of the sums a line is in."""
    seen = {name}
    while (up := by_name[name].calc_parent) in by_name and up not in seen:
      seen.add(up)
      name = up
    return name

  parts_of: dict[str, list[ReportLine]] = defaultdict(list)
  for line in lines:
    if line.calc_parent in by_name and line.calc_parent != line.name:
      parts_of[line.calc_parent].append(line)

  def adds_up(name: str) -> bool:
    """Whether a line of the report is the sum of the parts stated under it,
    to the same allowance placement uses for a filer's own sums."""
    below = parts_of.get(name, [])
    added = sum(part.value * part.calc_weight for part in below)
    return bool(below) and abs(added - by_name[name].value) <= allowance(
      unit, len(below)
    )

  def taken_off(name: str, total_line: str, way: float) -> bool:
    """Whether a line sits in a block of the report that adds into the
    filer's total the other way round from ``way``: a gain netted inside
    total costs and expenses is on the cost side, whatever its own sign."""
    at, seen = by_name[name].calc_parent, {name}
    while at in by_name and at != total_line and at not in seen:
      seen.add(at)
      into = carried(at, total_line)
      if into and into * way < 0:
        return True
      at = by_name[at].calc_parent
    return False

  def unsure(row: str) -> tuple[str, ...]:
    """What the lines come to that may be parts of an unstated total and are
    on no row of it: lines code could not name, left on the other row of
    another total or on no row, that the filer adds into the same total this
    one sits in. Not a line the filer adds in the other way round from every
    row of the total: an expense taken off on the way to operating income is
    no part of revenue."""
    higher = above.get(row, {})
    # The nearest total above it that the filer states. A line the filer adds
    # in higher than that is outside that total, and so outside this one.
    within = next((total for total in higher if total in reported), None)
    head = top(reported[within].name) if within else None
    # That total is whole where the filer's own parts come to it: a line
    # the filer adds into nothing is then no part of it, or of this one,
    # since every row of this total is beneath that one in the style. (Of
    # forty filers read whose revenue such a line held back, it was a part
    # of revenue in none.)
    whole = bool(within) and adds_up(reported[within].name)
    found: list[str] = []
    for line in lines:
      placement = placed[line.name]
      if placement.how not in (OTHER, UNPLACED) or not line.value:
        continue
      if outside and placement.row == outside:
        continue
      if placement.under is not None and placement.under != within:
        continue
      if placement.under is None and (whole or top(line.name) == head):
        # In the same sums as that total and not under it: comprehensive
        # income, which net income adds into.
        continue
      if placement.row and row in above.get(placement.row, {}):
        continue
      if placement.under in reported:
        # How the line adds into the filer's total, as a row of this total
        # would have to add into this one for that.
        total_line = reported[placement.under].name
        into = carried(line.name, total_line)
        way = (into or 0.0) * higher[placement.under]
        if way and (1.0 if way > 0 else -1.0) not in ways[row]:
          continue
        if len(ways[row]) == 1 and taken_off(
          line.name, total_line, next(iter(ways[row])) * higher[placement.under]
        ):
          continue
      found.append(line.name)
    return tuple(found)

  standings: dict[str, StyleTotal] = {}
  for row in style.rows.get(statement, ()):
    if row not in totals:
      continue
    if row in reported:
      standings[row] = StyleTotal(row, STATED, stated(row))
      continue
    met.clear()
    terms = tuple(
      (term, weight, part)
      for term, weight in totals[row]
      if (part := standing(term, frozenset({row}))) is not None
    )
    beneath = tuple(sorted(met))
    if not terms:
      standings[row] = StyleTotal(row, NOT_STATED, reason=NOTHING_BENEATH)
      continue
    doubtful = unsure(row)
    doubt = sum(abs(by_name[name].value) for name in doubtful)
    # A total the style reaches by taking one total from another (a margin)
    # is no figure with one of the two missing.
    sides = [term for term, _ in totals[row] if term in totals]
    have = {term for term, _, _ in terms}
    if any(w < 0 for t, w in totals[row] if t in totals) and set(sides) - have:
      standings[row] = StyleTotal(
        row, NOT_STATED, None, terms, doubt, ONE_SIDE, doubtful
      )
    elif beneath:
      standings[row] = StyleTotal(
        row, NOT_STATED, None, terms, doubt, TOTAL_BENEATH_FAILS, beneath
      )
    elif doubtful:
      standings[row] = StyleTotal(
        row, NOT_STATED, None, terms, doubt, MAY_HOLD_MORE, doubtful
      )
    else:
      value = sum(weight * part for _, weight, part in terms)
      standings[row] = StyleTotal(row, DERIVED, value, terms)
  return Rollup(
    values=values,
    made_from={row: tuple(parts) for row, parts in made.items()},
    checks=tuple(checks),
    totals=standings,
  )
