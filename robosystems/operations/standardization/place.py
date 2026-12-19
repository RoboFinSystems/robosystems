"""Place a report's lines on a reporting style's rows with code alone.

No model is asked. A line carrying a row's own name goes to that row; a line
that is a kind of a row goes to it; any other line goes to the "other" row
under the style total its own total in the report was placed on. The report's
totals find the style's totals by name, so what was placed can be checked
against what the filer reported: a line placed under a different total than
the one the filer adds it into is a disagreement, and a line that fell to an
"other" row is a line the style does not name.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from robosystems.operations.standardization.styles import Style
from robosystems.operations.standardization.types import ReportLine

NAME = "name"  # the row's own name
TOTAL = "total"  # a total's own name: computed by the style, not mapped into
KIND = "kind of"  # reached through the elements it is a kind of
OTHER = "other"  # the other row under the total its own total was placed on
UNPLACED = "unplaced"

# The row that takes what a total's named rows do not. Belongs in the framework
# once the styles carry it; kept here until then.
OTHER_ROW: dict[str, str] = {
  "rs-gaap:AssetsCurrent": "rs-gaap:OtherAssetsCurrent",
  "rs-gaap:AssetsNoncurrent": "rs-gaap:OtherAssetsNoncurrent",
  "rs-gaap:LiabilitiesCurrent": "rs-gaap:OtherLiabilitiesCurrent",
  "rs-gaap:LiabilitiesNoncurrent": "rs-gaap:OtherLiabilitiesNoncurrent",
  "rs-gaap:CostOfRevenue": "rs-gaap:OtherCostOfOperatingRevenue",
  "rs-gaap:OperatingExpenses": "rs-gaap:OtherCostAndExpenseOperating",
  "rs-gaap:NonoperatingIncomeExpense": "rs-gaap:OtherNonoperatingIncomeExpense",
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


def _totals_above(style: Style, statement: str) -> dict[str, set[str]]:
  """row -> every total of the style it adds into, on one statement."""
  parent: dict[str, str] = {}
  for total, terms in style.totals.get(statement, {}).items():
    for term, _ in terms:
      parent.setdefault(term, total)
  out: dict[str, set[str]] = {}
  for row in style.rows.get(statement, ()):
    above: set[str] = set()
    at = row
    while at in parent and parent[at] not in above:
      at = parent[at]
      above.add(at)
    out[row] = above
  return out


def place(lines: Sequence[ReportLine], style: Style) -> dict[str, Placement]:
  """Place the lines of one statement."""
  statements = {line.statement for line in lines}
  if len(statements) != 1:
    raise ValueError(f"one statement at a time, got {sorted(statements) or 'none'}")
  statement = statements.pop()
  above = _totals_above(style, statement)
  by_name = {line.name: line for line in lines}
  named = {line.name: style.row_for(line.name, statement) for line in lines}

  def reported_total(name: str) -> str | None:
    """The nearest of the line's totals in the report that is a style total
    with a row for what is left over."""
    seen: set[str] = set()
    at = by_name[name].calc_parent
    while at in by_name and at not in seen:
      seen.add(at)
      found = named[at]
      if found and found[1] and style.is_total(found[0], statement):
        return found[0]
      at = by_name[at].calc_parent
    return None

  out: dict[str, Placement] = {}
  for line in lines:
    found = named[line.name]
    under = reported_total(line.name)
    if found and found[1] and style.is_total(found[0], statement):
      row, how = found[0], TOTAL
    elif found and found[1]:
      row, how = found[0], NAME
    elif found and not style.is_total(found[0], statement):
      row, how = found[0], KIND
    else:
      # The nearest total above with an "other" row, in the style's own tree.
      row, how = None, UNPLACED
      at = under
      while at:
        if at in OTHER_ROW and OTHER_ROW[at] in above:
          row, how = OTHER_ROW[at], OTHER
          break
        at = next(iter(sorted(above.get(at, set()) & set(OTHER_ROW))), None)
    agrees = True
    if row and under and how in (NAME, KIND, TOTAL):
      agrees = row == under or under in above.get(row, set())
    out[line.name] = Placement(line.name, row, how, under, agrees)
  return out
