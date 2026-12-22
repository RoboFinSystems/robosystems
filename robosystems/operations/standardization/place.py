"""Place a report's lines on a reporting style's rows with code alone.

No model is asked. In order:

- a line carrying a row's own name goes to that row, and a line carrying a
  total's name is that total (computed by the style, never mapped into);
- a line under a line of the report that already has a row is counted through
  it, so it goes nowhere: a filer's own detail under inventory is inventory;
- a line the framework anchors to a row, or that is a kind of a row, goes to it;
- a subtotal of the report with no row of its own goes nowhere: its parts are
  placed, each on its own;
- a security the filer counts in current assets is a short-term investment;
- any other line goes to the "other" row under the style total it belongs to:
  the total the filer adds it into, or the one the framework anchors it to.

A line left on an other row can be moved by an answer handed in (``settled``),
and only to a row under the same total, so no total changes by it.

The report's totals find the style's by name, so what was placed is checked
against what the filer reported (``rollup``).
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass

from robosystems.operations.standardization.styles import Style
from robosystems.operations.standardization.types import (
  Override,
  ReportLine,
  allowance,
  rounding,
)

NAME = "name"  # the row's own name
TOTAL = "total"  # a total's own name
COUNTED = "counted in its parent"  # under a line of the report that has a row
PINNED = "pinned"  # anchored to the row, or a kind of it
OTHER = "other"  # the other row under the total it belongs to
ANSWERED = "answered"  # moved off that other row, to a row beside it, by an answer
SUBTOTAL = "subtotal of the report"  # no row of its own; its parts are placed
SET_ASIDE = "set aside"  # read as carrying nothing, by a mapping fix
OUTSIDE = "outside the sums"  # stated again beside a total that does not count it
UNPLACED = "unplaced"


# Securities a filer holds as current assets, by the words of the element's name:
# the framework anchors only the names that say current, and a filer's own
# element has no anchor. Not the ones held for someone else or for a purpose,
# and not what is due on them.
_SECURITIES = re.compile(
  r"MarketableSecurit|MarketableInvest|ShortTermInvest|EquitySecuritiesF[Vv]"
  r"|HeldToMaturitySecurit|DebtSecuritiesHeldToMaturity|TradingSecurit"
  r"|AvailableForSaleSecurit|DebtSecuritiesAvailableForSale|^Investments(Current)?$"
)
_NOT_SHORT_TERM = re.compile(
  r"non-?marketable|restricted|trust|receivable|interestincome|equitymethod|cash"
  r"|deferred|pledged|collateral|customer|client|segregated|noncurrent",
  re.IGNORECASE,
)
_CURRENT_ASSETS = "rs-gaap:AssetsCurrent"
_SHORT_TERM_INVESTMENTS = "rs-gaap:ShortTermInvestments"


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
  # True where a mapping fix decided how the line is read.
  overridden: bool = False

  @property
  def carries_value(self) -> bool:
    """Whether the line's value lands on its row."""
    return self.row is not None and self.how in (NAME, PINNED, OTHER, ANSWERED)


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


def place(
  lines: Sequence[ReportLine],
  style: Style,
  settled: Mapping[str, str] | None = None,
  overrides: Iterable[Override] = (),
) -> dict[str, Placement]:
  """Place the lines of one statement.

  ``overrides`` are mapping fixes, read before anything else: a line that
  "is" a row or total is placed as if it carried that name, one that "is not"
  is placed as a line with no name the style knows, and one with "no value"
  goes nowhere. A fix naming a line or a row the statement does not have is
  ignored.

  ``settled`` is line -> row for lines an answer has put on a row. It is read
  only for a line code leaves on a total's other row, and only where the row
  is a line of that same total; any other entry is ignored."""
  statements = {line.statement for line in lines}
  if len(statements) != 1:
    raise ValueError(f"one statement at a time, got {sorted(statements) or 'none'}")
  statement = statements.pop()
  above = totals_above(style, statement)
  by_name = {line.name: line for line in lines}
  named = {
    line.name: style.row_for(line.element or line.name, statement) for line in lines
  }
  # A second line on an element (its members, read beside the plain figure)
  # is a part stated beside that line. On a total's element it is not the
  # total stated again: placed as one it would take the total's place.
  for line in lines:
    found = named[line.name]
    if line.element and found and found[1] and style.is_total(found[0], statement):
      named[line.name] = (found[0], False)
  fixed: dict[str, Override] = {}
  for fix in overrides:
    if fix.line not in by_name:
      continue
    if fix.move == "is" and fix.row in style.rows.get(statement, ()):
      named[fix.line] = (fix.row, True)
    elif fix.move == "is not":
      named[fix.line] = None
    elif fix.move != "no value":
      continue
    fixed[fix.line] = fix

  def is_total(row: str) -> bool:
    return style.is_total(row, statement)

  parts: dict[str, list[str]] = {}
  for line in lines:
    if line.calc_parent in by_name and line.calc_parent != line.name:
      parts.setdefault(line.calc_parent, []).append(line.name)

  # A total the report states only under its other name is the style's total:
  # cash from investing activities of continuing operations, in a report with
  # no line for cash from investing activities.
  stated = {found[0] for found in named.values() if found and found[1]}
  stands_for: dict[str, list[str]] = {}
  for name in parts:
    total = style.options.get((statement, f"rs-gaap:{name.rsplit(':', 1)[-1]}"))
    if total and is_total(total) and total not in stated:
      stands_for.setdefault(total, []).append(name)
  for total, names in stands_for.items():
    if len(names) == 1:
      # Written over the name's own lookup on purpose: everything below reads
      # ``named``, and all of it is to see this line as the style's total.
      named[names[0]] = (total, True)

  def own_row(name: str) -> str | None:
    found = named[name]
    return found[0] if found and found[1] else None

  # row -> the lines that are on it by anchor, not by its own name, and add
  # into a line of the report.
  stands_in: dict[str, set[str]] = {}
  for line in lines:
    at = named[line.name]
    if line.calc_parent in by_name and at and not at[1]:
      stands_in.setdefault(at[0], set()).add(line.name)

  def carries(name: str) -> bool:
    """Whether a line with a row of its own takes its value there. Not where
    the report also states its parts and each has a row or is a total: then
    the parts are placed, and the line is their subtotal. Nor, on a cash flow
    statement, where the line adds into nothing and another line on the same
    row is in the filer's sums: profit or loss printed at the head of a
    statement that starts from its continuing part."""
    row = own_row(name)
    if row is None or is_total(row):
      return False
    below = parts.get(name, [])
    if (
      below
      and statement == "cashflow"
      and by_name[name].calc_parent is None
      and name not in fixed
      and stands_in.get(row)
    ):
      return False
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

  def stated_beside(name: str) -> bool:
    """Whether a line with a total's name is the rest of that total, not the
    total: it has no parts in the report, and a line beside it sits on a row
    the style counts in the same total. "Other income, net" under the name of
    total non-operating income, with interest expense on the line above it.

    The other line need not add into the same line of the report, only into
    some line of it: a line with no parts of its own cannot be the sum of a
    line the report adds in elsewhere, wherever that is."""
    found, line = named[name], by_name[name]
    if not (found and found[1] and is_total(found[0])) or name in parts:
      return False
    if (statement, found[0]) not in style.others or line.calc_parent is None:
      return False
    for other in lines:
      row = named[other.name]
      if other.name == name or not row or is_total(row[0]):
        continue
      if found[0] in above.get(row[0], {}) and other.calc_parent in by_name:
        return True
    return False

  unit = rounding([line.value for line in lines])

  def weight_in(
    name: str, total: str, seen: frozenset[str] = frozenset()
  ) -> float | None:
    """How a line adds into a style total it sits beneath: by its own row, or
    by its parts' where it has none and they all add the same way."""
    if found := named[name]:
      return above.get(found[0], {}).get(total)
    if name in seen:
      return None
    weights = {weight_in(part, total, seen | {name}) for part in parts.get(name, ())}
    return weights.pop() if len(weights) == 1 else None

  def sums_the_loose(name: str) -> bool:
    """Whether a line with a total's name comes to the lines beneath that total
    that the report adds into nothing. Those are the total's parts, left
    unlinked, and the line is the total: read as the rest of it, the figure
    would be counted twice."""
    total, value = named[name], by_name[name].value
    if not total or not value:
      return False
    loose = [
      line.value * weight
      for line in lines
      if line.name != name
      and line.calc_parent not in by_name
      and (weight := weight_in(line.name, total[0]))
    ]
    return bool(loose) and abs(sum(loose) - value) <= allowance(unit, len(loose))

  beside: dict[str, str] = {}
  for line in lines:
    found = named[line.name]
    # A line a mapping fix reads as a total is that total, whatever sits
    # beside it.
    if (
      found
      and line.name not in fixed
      and stated_beside(line.name)
      and not sums_the_loose(line.name)
    ):
      beside[line.name] = style.others[(statement, found[0])]
  reported = {
    found[0]
    for name, found in named.items()
    if found and found[1] and is_total(found[0]) and name not in beside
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
    """The row for what is left under a total, and where neither the total nor
    an unstated total beneath it has one, the row of a total beneath it that
    the report does state: a cost a filer subtracts between its total for
    operating expenses and operating income is an operating expense, and the
    filer's own total then differs from the style's by that line."""
    row = left_under(total, name)
    if row or not total:
      return row
    sign = carried_into(name, total)
    below = [
      (term, weight)
      for term, weight in totals.get(total, ())
      if (statement, term) in style.others
    ]
    if len(below) > 1:
      if sign is None:
        return None
      below = [(term, weight) for term, weight in below if weight * sign > 0]
    return style.others[(statement, below[0][0])] if len(below) == 1 else None

  def left_under(total: str | None, name: str) -> str | None:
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
      if len(below) > 1 and sign is not None:
        # Which side the line is on decides it.
        sided = [(term, weight) for term, weight in below if weight * sign > 0]
        below = sided if len(sided) == 1 else beside_it(name, sided) or sided
      if len(below) != 1:
        # Where the report's tree does not say, nothing does, and the line
        # is left for a reader.
        return None
      total, weight = below[0]
      if sign is not None:
        sign *= weight
    return None

  def beside_it(name: str, among: list[tuple[str, float]]) -> list[tuple[str, float]]:
    """Of the totals a line could be under, the one every named line beside
    it is under: on a balance sheet with no total for what is current, a
    liability of the filer's own among payables and accruals is current.
    Empty where the lines beside it are under more than one, or none."""
    parent = by_name[name].calc_parent
    held = {
      term
      for line in lines
      if line.name != name and line.calc_parent == parent and (row := named[line.name])
      for term, _ in among
      if term in above.get(row[0], {})
    }
    return (
      [(term, weight) for term, weight in among if term in held]
      if len(held) == 1
      else []
    )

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

  left_of = {row: total for (on, total), row in style.others.items() if on == statement}

  def answered(name: str, row: str, under: str | None) -> str | None:
    """The row an answer moves a line to, off the other row it was left on:
    a row beneath the same total, and only where no total the filer states
    would come to something else by it."""
    to = (settled or {}).get(name)
    if not to or name in beside or row not in left_of:
      return None
    if is_total(to) or to in left_of or to in style.outside.values():
      return None
    was, into = above[row], above.get(to, {})
    if left_of[row] not in into or set(was) - set(into):
      return None
    # A total between the two rows that the filer states does not hold this
    # line in the filer's own sums, or the line would not have been left
    # above it.
    if (set(into) - set(was)) & reported:
      return None
    # Where the filer's own total sits above both rows, the line's sign is
    # carried from that total. Anywhere else the two rows have to add up the
    # same way, or a row the style subtracts would turn the line over.
    if under in reported and under in into and under in was:
      return to
    return to if all(into[total] == weight for total, weight in was.items()) else None

  # The style totals the filer states with their parts: sums the filer did.
  summed = {
    row: name
    for name in parts
    if (row := own_row(name)) and is_total(row) and name not in beside
  }
  # The style totals the filer states as one figure, with no parts under it.
  given = {
    row
    for name in by_name
    if name not in parts
    and name not in beside
    and (row := own_row(name))
    and is_total(row)
  }
  # The style totals some line in the filer's sums is a part of.
  supplied = {
    total
    for line in lines
    if line.calc_parent in by_name and (found := named[line.name])
    for total in above.get(found[0], {})
  }

  def foots(name: str) -> bool:
    """Whether a line of the report is the sum of the parts stated under it."""
    below = [by_name[part] for part in parts[name]]
    added = sum(part.value * part.calc_weight for part in below)
    return abs(added - by_name[name].value) <= allowance(unit, len(below))

  def restated(line: ReportLine, found: tuple[str, bool] | None) -> bool:
    """Whether a line is a figure stated again outside the filer's sums: it
    adds into nothing and has no parts, and its row sits beneath a total the
    filer summed without it, and that sum is whole. (Where the filer's parts
    do not come to its total, a line with no link may be the part left out,
    so it is kept.) The case this is for: earnings from continuing operations
    attributable to the parent, printed under net income. Counted as a part
    it would be counted twice, and taken as a total it would stand in for the
    filer's own."""
    if line.calc_parent is not None or line.name in parts or not found:
      return False
    # The row's own name adding into nothing, where the filer's sums carry
    # another figure for that row: net income printed above a cash flow
    # statement that starts from income from continuing operations.
    if found[1] and not is_total(found[0]) and stands_in.get(found[0]):
      return True
    higher = above.get(found[0], {})
    without = summed.keys() & higher.keys()
    if not without or not all(foots(summed[row]) for row in without):
      return False
    # Beneath a total the filer states as one figure, with no parts: the line
    # is a part the filer did not link, and that figure, not the line, is
    # what the totals above it count.
    if higher.keys() & given:
      return False
    # A total stated this way is still the only statement of it where nothing
    # the filer summed is a part of it: revenue as one figure above a tree
    # that starts at the costs.
    return not is_total(found[0]) or found[0] in supplied

  def is_security(line: ReportLine) -> bool:
    name = (line.element or line.name).rsplit(":", 1)[-1]
    return (
      _SHORT_TERM_INVESTMENTS in style.rows.get(statement, ())
      and bool(_SECURITIES.search(name))
      and not _NOT_SHORT_TERM.search(name)
    )

  has_parts = {line.calc_parent for line in lines if line.calc_parent in by_name}
  out: dict[str, Placement] = {}
  for line in lines:
    found = named[line.name]
    counted_in, under = in_report(line.name)
    agrees = True
    if line.name in fixed and fixed[line.name].move == "no value":
      row, how = None, SET_ASIDE
    elif counted_in:
      # A line above this one takes its value on a row of its own, so nothing
      # under it is counted again: not its parts, and not a total among them.
      row, how = counted_in, COUNTED
    elif restated(line, found) and line.name not in fixed:
      row, how = None, OUTSIDE
    elif line.name in beside:
      row, how = beside[line.name], OTHER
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
      if under and under not in above.get(row, {}):
        # The row a line is a kind of sits under another total than the one
        # the filer adds the line into. Where the filer put it is a fact about
        # this report and the kind is a default, so the filer's total keeps it
        # where that total has a row for what is left.
        left = other_under(under, line.name)
        if left:
          row, how = left, OTHER
        else:
          agrees = False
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
      if row == style.others.get((statement, _CURRENT_ASSETS)) and is_security(line):
        row, how = _SHORT_TERM_INVESTMENTS, PINNED
    if how == OTHER and row and (to := answered(line.name, row, under)):
      row, how = to, ANSWERED
    out[line.name] = Placement(
      line.name, row, how, under, agrees, overridden=line.name in fixed
    )
  return out
