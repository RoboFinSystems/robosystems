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


def test_an_empty_statement_has_nothing(style):
  assert standardized([], style) == ([], [])
