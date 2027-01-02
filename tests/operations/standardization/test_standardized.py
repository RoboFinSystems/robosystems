"""One statement as standardized: its rows, its totals and where each line
went, in the standardized reading and the corrected one."""

import pytest

from robosystems.operations.standardization import ReportLine
from robosystems.operations.standardization.layers import Fixes
from robosystems.operations.standardization.rollup import (
  DERIVED,
  FAILS,
  HOLDS,
  STATED,
)
from robosystems.operations.standardization.standardized import (
  CORRECTED,
  GIVEN,
  PLACED,
  STANDARDIZED,
  standardized,
)
from robosystems.operations.standardization.styles import read_style
from robosystems.operations.standardization.types import Adjustment, Override

pytestmark = pytest.mark.unit

BOTH = "us-gaap:LiabilitiesAndStockholdersEquity"
CURRENT = "us-gaap:LiabilitiesCurrent"
EQUITY = "us-gaap:StockholdersEquity"
PAYABLE = "us-gaap:AccountsPayableCurrent"


@pytest.fixture(scope="module")
def style():
  return read_style("CorporateFiler")


def line(name, value, parent=None, weight=1.0) -> ReportLine:
  return ReportLine(
    name=name,
    label=name,
    statement="balance",
    value=value,
    calc_parent=parent,
    calc_weight=weight,
  )


def sheet(payable: float = 40.0) -> list[ReportLine]:
  return [
    line(PAYABLE, payable, CURRENT),
    line("us-gaap:AccruedLiabilitiesCurrent", 20.0, CURRENT),
    line(CURRENT, 60.0, BOTH),
    line("us-gaap:LongTermDebtNoncurrent", 100.0, BOTH),
    line("us-gaap:CommonStockValue", 90.0, EQUITY),
    line(EQUITY, 90.0, BOTH),
    line(BOTH, 250.0),
  ]


def by_row(rows, reading=STANDARDIZED):
  return {
    row.row.removeprefix("rs-gaap:"): row for row in rows if row.reading == reading
  }


def test_a_row_carries_its_lines_and_a_total_how_it_stands(style):
  rows, _ = standardized(sheet(), style)
  found = by_row(rows)
  payable = found["AccountsPayableCurrent"]
  assert (payable.value, payable.how, payable.is_total) == (40.0, PLACED, False)
  assert payable.parts == 1
  current = found["LiabilitiesCurrent"]
  assert (current.value, current.how, current.check) == (60.0, STATED, HOLDS)
  # A total the filer does not state, added up from the rows and said to be.
  liabilities = found["Liabilities"]
  assert (liabilities.value, liabilities.how, liabilities.check) == (
    160.0,
    DERIVED,
    None,
  )
  assert liabilities.parts == 2


def test_a_total_stated_with_nothing_under_it_is_given(style):
  rows, _ = standardized([line(EQUITY, 90.0, BOTH), line(BOTH, 90.0)], style)
  equity = by_row(rows)["StockholdersEquity"]
  assert (equity.value, equity.check) == (90.0, GIVEN)


def test_every_line_says_where_it_went(style):
  _, sources = standardized(sheet(), style)
  found = {source.line: source for source in sources}
  assert found[PAYABLE].row == "rs-gaap:AccountsPayableCurrent"
  assert found[PAYABLE].weight == 1.0
  # A total is a line of the report too, and carries no value to a row.
  assert found[CURRENT].row is None and found[CURRENT].how == "total"
  assert all(source.reading == STANDARDIZED for source in sources)


def test_a_statement_with_no_correction_has_one_reading(style):
  fixes = Fixes(overrides=(Override("us-gaap:CommonStockValue", "is not"),))
  rows, _ = standardized(sheet(), style, fixes)
  assert {row.reading for row in rows} == {STANDARDIZED}


def test_a_correction_is_a_second_reading_and_leaves_the_first_as_filed(style):
  # Payables filed as 4, in a total that only adds up with 40.
  fix = Adjustment(
    "restated", PAYABLE, amount=40.0, sources=(f"{PAYABLE}[x:Axis=x:Member]",)
  )
  rows, sources = standardized(sheet(payable=4.0), style, Fixes(adjustments=(fix,)))
  filed, corrected = by_row(rows), by_row(rows, CORRECTED)
  assert filed["AccountsPayableCurrent"].value == 4.0
  assert filed["LiabilitiesCurrent"].check == FAILS
  assert corrected["AccountsPayableCurrent"].value == 40.0
  assert corrected["LiabilitiesCurrent"].check == HOLDS
  restated = [s for s in sources if s.line == PAYABLE and s.reading == CORRECTED]
  assert restated[0].adjusted == "restated"
  assert restated[0].derived_from == fix.sources


def test_an_amount_added_to_make_a_total_foot_marks_what_rests_on_it(style):
  # Payables filed as 4 and nothing in the report says what they are: an
  # amount is added so the filer's own total foots.
  plug = Adjustment("does not foot", "x:NotFooting", amount=36.0, parent=CURRENT)
  rows, _ = standardized(sheet(payable=4.0), style, Fixes(adjustments=(plug,)))
  filed, corrected = by_row(rows), by_row(rows, CORRECTED)

  assert corrected["LiabilitiesCurrent"].check == HOLDS
  assert corrected["LiabilitiesCurrent"].added_to_foot == 36.0
  assert corrected["LiabilitiesCurrent"].fix_lines == 1
  # A row the amount is not on is not marked, nor anything as filed.
  assert corrected["AccountsPayableCurrent"].added_to_foot == 0.0
  assert all(row.added_to_foot == 0.0 and row.fix_lines == 0 for row in filed.values())


def test_a_mapping_fix_that_harms_a_total_alone_stays_out_of_the_reading_as_filed(
  style,
):
  current, later, both = CURRENT, "us-gaap:LiabilitiesNoncurrent", "us-gaap:Liabilities"
  accrued = "us-gaap:AccruedLiabilitiesCurrent"
  debt = "us-gaap:LongTermDebtNoncurrent"
  lines = [
    line(PAYABLE, 40.0, current),
    line(accrued, 20.0, current),
    line(current, 60.0, both),
    line(debt, -100.0, later),
    line(later, 120.0, both),
    line(both, 180.0),
  ]
  # Read together, the debt's sign and the accrual moved beside it come to
  # the long-term total. Alone, the move only takes a line from current
  # liabilities, which held.
  fixes = Fixes(
    overrides=(Override(accrued, "is", "rs-gaap:OtherLiabilitiesNoncurrent"),),
    adjustments=(Adjustment("sign", debt, factor=-1.0),),
  )
  _, sources = standardized(lines, style, fixes)
  moved = {
    source.reading: source.overridden for source in sources if source.line == accrued
  }

  assert moved == {STANDARDIZED: False, CORRECTED: True}


def test_an_empty_statement_has_nothing(style):
  assert standardized([], style) == ([], [])


def test_a_total_the_report_states_the_other_way_round_is_read_in_the_styles_sense():
  """Net interest stated as an expense and taken off, named as the style's
  non-operating total, which is income and added on."""
  from robosystems.operations.standardization import Override
  from robosystems.operations.standardization.layers import Fixes
  from robosystems.operations.standardization.styles import load_style
  from robosystems.operations.standardization.types import ReportLine

  def row(name, value, parent=None, weight=1.0, subtotal=False):
    return ReportLine(
      name=f"co:{name}",
      label=name,
      statement="income",
      value=value,
      calc_parent=f"co:{parent}" if parent else None,
      calc_weight=weight,
      is_subtotal=subtotal,
    )

  lines = [
    row("Operating", 100.0, "Pretax", subtotal=True),
    row("InterestCost", 25.0, "InterestNet"),
    row("InterestEarned", -5.0, "InterestNet"),
    row("InterestNet", 20.0, "Pretax", -1.0, subtotal=True),
    row("Pretax", 80.0, subtotal=True),
  ]
  pretax = (
    "rs-gaap:IncomeLossFromContinuingOperationsBeforeIncomeTaxes"
    "ExtraordinaryItemsNoncontrollingInterest"
  )
  named = {
    "Operating": "rs-gaap:OperatingIncomeLoss",
    "InterestCost": "rs-gaap:InterestExpenseNonoperating",
    "InterestEarned": "rs-gaap:InvestmentIncomeInterest",
    "InterestNet": "rs-gaap:NonoperatingIncomeExpense",
    "Pretax": pretax,
  }
  fixes = Fixes(
    overrides=tuple(Override(f"co:{line}", "is", to) for line, to in named.items())
  )
  rows, _ = standardized(lines, load_style("CorporateFiler"), fixes)
  got = {r.row: r for r in rows}
  assert got["rs-gaap:NonoperatingIncomeExpense"].value == -20.0
  assert got["rs-gaap:InterestExpenseNonoperating"].value == 25.0
  assert got["rs-gaap:InvestmentIncomeInterest"].value == 5.0
  assert got[pretax].check == "holds"
