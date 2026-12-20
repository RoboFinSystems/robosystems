"""Place a report's lines on a reporting style's rows with code alone.

No model is asked. In order:

- a line carrying a row's own name goes to that row, and a line carrying a
  total's name is that total (computed by the style, never mapped into);
- a line under a line of the report that already has a row is counted through
  it, so it goes nowhere: a filer's own detail under inventory is inventory;
- a line the framework anchors to a row, or that is a kind of a row, goes to it;
- a subtotal of the report with no row of its own goes nowhere: its parts are
  placed, each on its own;
- any other line goes to the "other" row under the style total it belongs to:
  the total the filer adds it into, or the one the framework anchors it to.

The report's totals find the style's by name, so what was placed is checked
against what the filer reported (``rollup``).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from robosystems.operations.standardization.styles import Style
from robosystems.operations.standardization.types import ReportLine

NAME = "name"  # the row's own name
TOTAL = "total"  # a total's own name
COUNTED = "counted in its parent"  # under a line of the report that has a row
PINNED = "pinned"  # anchored to the row, or a kind of it
OTHER = "other"  # the other row under the total it belongs to
SUBTOTAL = "subtotal of the report"  # no row of its own; its parts are placed
UNPLACED = "unplaced"


@dataclass(frozen=True)
class Placement:
  line: str
  row: str | None
  how: str
  # The style total the filer's own tree puts this line under, where one of the
  # line's totals in the report carries a style total's name.
  under: str | None = None
  # False where the row is not under that total in the style.
  agrees: bool = True

  @property
  def carries_value(self) -> bool:
    """Whether the line's value lands on its row."""
    return self.row is not None and self.how in (NAME, PINNED, OTHER)


def totals_above(style: Style, statement: str) -> dict[str, dict[str, float]]:
  """row -> each style total it adds into, with the weight it carries there."""
  parent: dict[str, tuple[str, float]] = {}
  for total, terms in style.totals.get(statement, {}).items():
    for term, weight in terms:
      parent.setdefault(term, (total, weight))
  out: dict[str, dict[str, float]] = {}
  for row in style.rows.get(statement, ()):
    above: dict[str, float] = {}
    at, carried = row, 1.0
    while at in parent and parent[at][0] not in above:
      at, weight = parent[at]
      carried *= weight
      above[at] = carried
    out[row] = above
  return out


def place(lines: Sequence[ReportLine], style: Style) -> dict[str, Placement]:
  """Place the lines of one statement."""
  statements = {line.statement for line in lines}
  if len(statements) != 1:
    raise ValueError(f"one statement at a time, got {sorted(statements) or 'none'}")
  statement = statements.pop()
  above = totals_above(style, statement)
  by_name = {line.name: line for line in lines}
  named = {line.name: style.row_for(line.name, statement) for line in lines}

  def is_total(row: str) -> bool:
    return style.is_total(row, statement)

  parts: dict[str, list[str]] = {}
  for line in lines:
    if line.calc_parent in by_name and line.calc_parent != line.name:
      parts.setdefault(line.calc_parent, []).append(line.name)

  def own_row(name: str) -> str | None:
    found = named[name]
    return found[0] if found and found[1] else None

  def carries(name: str) -> bool:
    """Whether a line with a row of its own takes its value there. Not where
    the report also states its parts and each has a row or is a total: then
    the parts are placed, and the line is their subtotal."""
    row = own_row(name)
    if row is None or is_total(row):
      return False
    below = parts.get(name, [])
    return not below or not all(own_row(part) for part in below)

  def in_report(name: str) -> tuple[str | None, str | None]:
    """Walking up the line's totals in the report: the row of a line above it
    that takes its own value, at any height, and the nearest style total."""
    seen: set[str] = set()
    under: str | None = None
    at = by_name[name].calc_parent
    while at in by_name and at not in seen:
      seen.add(at)
      row = own_row(at)
      if row and carries(at):
        return row, under
      if row and is_total(row) and under is None:
        under = row
      at = by_name[at].calc_parent
    return None, under

  totals = style.totals.get(statement, {})
  reported = {
    found[0] for found in named.values() if found and found[1] and is_total(found[0])
  }

  def carried_into(name: str, total_row: str) -> float | None:
    """The weight a line carries into the line of the report that is a total,
    or None where the report's tree does not lead there."""
    weight, at, seen = 1.0, name, set()
    while at in by_name and at not in seen:
      seen.add(at)
      line = by_name[at]
      if line.calc_parent is None:
        break
      weight *= line.calc_weight
      at = line.calc_parent
      if at in by_name and own_row(at) == total_row:
        return weight
    return None

  def other_under(total: str | None, name: str) -> str | None:
    """The row that takes what is left under a total. Where the total has
    none of its own, the one of a total beneath it that the report does not
    state: a balance sheet with no total for what is not current adds those
    lines straight into total assets. Where two such totals are beneath it,
    the one the line adds into the same way: a cost a filer subtracts in
    reaching operating income belongs with the expenses, not the revenue."""
    sign = carried_into(name, total) if total else None
    seen: set[str] = set()
    while total and total not in seen:
      seen.add(total)
      own = style.others.get((statement, total))
      if own:
        return own
      below = [
        (term, weight)
        for term, weight in totals.get(total, ())
        if term in totals and term not in reported and has_other(term)
      ]
      if len(below) > 1:
        # Which side the line is on decides it; where the report's tree does
        # not say, nothing does, and the line is left for a reader.
        if sign is None:
          return None
        below = [(term, weight) for term, weight in below if weight * sign > 0]
      if len(below) != 1:
        return None
      total, weight = below[0]
      if sign is not None:
        sign *= weight
    return None

  takes_remainder: dict[str, bool] = {}

  def has_other(total: str, path: frozenset[str] = frozenset()) -> bool:
    """Whether a total has a row for the remainder, its own or one beneath it."""
    if total in takes_remainder:
      return takes_remainder[total]
    if (statement, total) in style.others:
      found = True
    elif total in path:
      return False
    else:
      found = any(
        term in totals and term not in reported and has_other(term, path | {total})
        for term, _ in totals.get(total, ())
      )
    takes_remainder[total] = found
    return found

  has_parts = {line.calc_parent for line in lines if line.calc_parent in by_name}
  out: dict[str, Placement] = {}
  for line in lines:
    found = named[line.name]
    counted_in, under = in_report(line.name)
    agrees = True
    if counted_in:
      # A line above this one takes its value on a row of its own, so nothing
      # under it is counted again: not its parts, and not a total among them.
      row, how = counted_in, COUNTED
    elif found and found[1] and is_total(found[0]):
      row, how = found[0], TOTAL
      if under and row != under:
        agrees = under in above.get(row, {})
    elif found and found[1] and not carries(line.name):
      row, how = None, SUBTOTAL
    elif found and found[1]:
      row, how = found[0], NAME
      if under:
        agrees = under in above.get(row, {})
    elif line.name in has_parts:
      row, how = None, SUBTOTAL
    elif found and not is_total(found[0]):
      row, how = found[0], PINNED
      if under:
        agrees = under in above.get(row, {})
    else:
      # The filer's own total first: where the filer put the line is a fact
      # about this report, and the framework's anchor is a default.
      row = other_under(under, line.name) or other_under(
        found[0] if found else None, line.name
      )
      if row is None and under is None and line.calc_parent is None:
        # Added into nothing: the statement's row for what sits outside its
        # totals, where the style has one.
        row = style.outside.get(statement)
      how = OTHER if row else UNPLACED
    out[line.name] = Placement(line.name, row, how, under, agrees)
  return out
