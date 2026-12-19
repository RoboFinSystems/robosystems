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

# The row that takes what a total's named rows do not. A draft: it belongs in
# the framework once the styles carry it, and each entry is a judgement.
OTHER_ROW: dict[str, str] = {
  "rs-gaap:AssetsCurrent": "rs-gaap:OtherAssetsCurrent",
  "rs-gaap:AssetsNoncurrent": "rs-gaap:OtherAssetsNoncurrent",
  # A balance sheet with no total for what is not current adds those lines
  # straight into the statement's total.
  "rs-gaap:Assets": "rs-gaap:OtherAssetsNoncurrent",
  "rs-gaap:LiabilitiesCurrent": "rs-gaap:OtherLiabilitiesCurrent",
  "rs-gaap:LiabilitiesNoncurrent": "rs-gaap:OtherLiabilitiesNoncurrent",
  "rs-gaap:Liabilities": "rs-gaap:OtherLiabilitiesNoncurrent",
  "rs-gaap:CostOfRevenue": "rs-gaap:OtherCostOfOperatingRevenue",
  "rs-gaap:OperatingExpenses": "rs-gaap:OtherCostAndExpenseOperating",
  "rs-gaap:OperatingIncomeLoss": "rs-gaap:OtherCostAndExpenseOperating",
  "rs-gaap:NonoperatingIncomeExpense": "rs-gaap:OtherNonoperatingIncomeExpense",
  "rs-gaap:IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest": (
    "rs-gaap:OtherNonoperatingIncomeExpense"
  ),
  "rs-gaap:NetCashProvidedByUsedInOperatingActivities": (
    "rs-gaap:OtherNoncashIncomeExpense"
  ),
  "rs-gaap:NetCashProvidedByUsedInInvestingActivities": (
    "rs-gaap:PaymentsForProceedsFromOtherInvestingActivities"
  ),
  "rs-gaap:NetCashProvidedByUsedInFinancingActivities": (
    "rs-gaap:ProceedsFromPaymentsForOtherFinancingActivities"
  ),
}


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

  def in_report(name: str) -> tuple[str | None, str | None]:
    """Walking up the line's totals in the report: the row of the first that
    is a line with a row of its own, or else the first style total."""
    seen: set[str] = set()
    at = by_name[name].calc_parent
    while at in by_name and at not in seen:
      seen.add(at)
      found = named[at]
      if found and found[1]:
        return (None, found[0]) if is_total(found[0]) else (found[0], None)
      at = by_name[at].calc_parent
    return None, None

  def other_under(total: str | None) -> str | None:
    return OTHER_ROW.get(total) if total and OTHER_ROW.get(total) in above else None

  has_parts = {line.calc_parent for line in lines if line.calc_parent in by_name}
  out: dict[str, Placement] = {}
  for line in lines:
    found = named[line.name]
    counted_in, under = in_report(line.name)
    agrees = True
    if found and found[1]:
      row, how = found[0], TOTAL if is_total(found[0]) else NAME
      if under and row != under:
        agrees = under in above.get(row, {})
    elif counted_in:
      row, how = counted_in, COUNTED
    elif line.name in has_parts:
      row, how = None, SUBTOTAL
    elif found and not is_total(found[0]):
      row, how = found[0], PINNED
      if under:
        agrees = under in above.get(row, {})
    else:
      # The filer's own total first: where the filer put the line is a fact
      # about this report, and the framework's anchor is a default.
      row = other_under(under) or other_under(found[0] if found else None)
      how = OTHER if row else UNPLACED
    out[line.name] = Placement(line.name, row, how, under, agrees)
  return out
