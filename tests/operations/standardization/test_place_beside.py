"""A line of the filer's own under a total with two totals beneath it and
nothing to say which: it goes where the named lines beside it are."""

import pytest

from robosystems.operations.standardization import ReportLine
from robosystems.operations.standardization.place import OTHER, PINNED, UNPLACED, place
from robosystems.operations.standardization.rollup import rollup
from robosystems.operations.standardization.styles import read_style

pytestmark = pytest.mark.unit

LIABILITIES = "us-gaap:Liabilities"
BOTH = "us-gaap:LiabilitiesAndStockholdersEquity"
EQUITY = "us-gaap:StockholdersEquity"
OPERATING = "us-gaap:NetCashProvidedByUsedInOperatingActivities"


@pytest.fixture(scope="module")
def style():
  return read_style("CorporateFiler")


def line(name, value, parent=None, statement="balance", weight=1.0) -> ReportLine:
  return ReportLine(
    name=name,
    label=name,
    statement=statement,
    value=value,
    calc_parent=parent,
    calc_weight=weight,
  )


def sheet(*liabilities: ReportLine) -> list[ReportLine]:
  """Liabilities with one total and none for what is current."""
  total = sum(found.value for found in liabilities)
  return [
    *liabilities,
    line(LIABILITIES, total, BOTH),
    line("us-gaap:CommonStockValue", 5.0, EQUITY),
    line(EQUITY, 5.0, BOTH),
    line(BOTH, total + 5.0),
  ]


def test_a_liability_among_current_ones_is_current(style):
  lines = sheet(
    line("us-gaap:AccountsPayableCurrent", 40.0, LIABILITIES),
    line("us-gaap:AccruedLiabilitiesCurrent", 20.0, LIABILITIES),
    line("acme:AccruedOfferingCosts", 30.0, LIABILITIES),
  )
  placed = place(lines, style)
  found = placed["acme:AccruedOfferingCosts"]
  assert (found.how, found.row) == (OTHER, "rs-gaap:OtherLiabilitiesCurrent")
  assert all(check.ok for check in rollup(lines, placed, style).checks)


def test_among_current_and_long_term_ones_it_is_left_for_a_reader(style):
  lines = sheet(
    line("us-gaap:AccountsPayableCurrent", 40.0, LIABILITIES),
    line("us-gaap:LongTermDebtNoncurrent", 20.0, LIABILITIES),
    line("acme:AccruedOfferingCosts", 30.0, LIABILITIES),
  )
  assert place(lines, style)["acme:AccruedOfferingCosts"].how == UNPLACED


def test_with_no_named_line_beside_it_it_is_left_for_a_reader(style):
  lines = sheet(line("acme:AccruedOfferingCosts", 30.0, LIABILITIES))
  assert place(lines, style)["acme:AccruedOfferingCosts"].how == UNPLACED


def test_income_from_continuing_operations_starts_the_operating_section(style):
  lines = [
    line("us-gaap:IncomeLossFromContinuingOperations", 50.0, OPERATING, "cashflow"),
    line("us-gaap:ShareBasedCompensation", 8.0, OPERATING, "cashflow"),
    line(OPERATING, 58.0, None, "cashflow"),
  ]
  placed = place(lines, style)
  found = placed["us-gaap:IncomeLossFromContinuingOperations"]
  assert (found.how, found.row) == (PINNED, "rs-gaap:NetIncomeLoss")
  assert all(check.ok for check in rollup(lines, placed, style).checks)


def test_accruals_with_no_split_have_a_row(style):
  found = style.row_for("us-gaap:AccruedLiabilitiesCurrentAndNoncurrent", "balance")
  assert found == ("rs-gaap:AccruedLiabilitiesAndOtherLiabilities", False)


def test_a_second_line_on_an_element_is_placed_by_that_element(style):
  second = ReportLine(
    name="us-gaap:AccountsPayableCurrent[x:Axis=x:AffiliateMember]",
    label="Accounts payable, affiliate",
    statement="balance",
    value=5.0,
    calc_parent="us-gaap:LiabilitiesCurrent",
    element="us-gaap:AccountsPayableCurrent",
  )
  lines = [
    line("us-gaap:AccountsPayableCurrent", 40.0, "us-gaap:LiabilitiesCurrent"),
    second,
    line("us-gaap:LiabilitiesCurrent", 45.0, BOTH),
    line("us-gaap:CommonStockValue", 5.0, EQUITY),
    line(EQUITY, 5.0, BOTH),
    line(BOTH, 50.0),
  ]
  placed = place(lines, style)
  assert placed[second.name].row == "rs-gaap:AccountsPayableCurrent"
  assert all(check.ok for check in rollup(lines, placed, style).checks)


def test_net_income_above_a_start_from_continuing_operations_is_set_outside(style):
  lines = [
    # Printed at the head of the statement, adding into nothing.
    line("us-gaap:NetIncomeLoss", 40.0, None, "cashflow"),
    line("us-gaap:IncomeLossFromContinuingOperations", 50.0, OPERATING, "cashflow"),
    line("us-gaap:ShareBasedCompensation", 8.0, OPERATING, "cashflow"),
    line(OPERATING, 58.0, None, "cashflow"),
  ]
  placed = place(lines, style)
  assert placed["us-gaap:NetIncomeLoss"].how == "outside the sums"
  assert all(check.ok for check in rollup(lines, placed, style).checks)


def test_net_income_that_starts_the_statement_itself_is_kept(style):
  lines = [
    line("us-gaap:NetIncomeLoss", 50.0, OPERATING, "cashflow"),
    line("us-gaap:ShareBasedCompensation", 8.0, OPERATING, "cashflow"),
    line(OPERATING, 58.0, None, "cashflow"),
  ]
  assert place(lines, style)["us-gaap:NetIncomeLoss"].row == "rs-gaap:NetIncomeLoss"
