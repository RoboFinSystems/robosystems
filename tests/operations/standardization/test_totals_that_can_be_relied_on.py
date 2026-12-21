"""What a total may be taken for: a filer's own sum only within rounding, a
derived total only where the totals beneath it can be added, a total's own
figure never replaced by a part stated beside it, and a line stated by member
never short a member that happens to equal the others."""

import pytest

from robosystems.operations.standardization import ReportLine
from robosystems.operations.standardization.place import TOTAL, place
from robosystems.operations.standardization.report_lines import (
  _derive,
  _leaves,
  _readings,
)
from robosystems.operations.standardization.rollup import (
  DERIVED,
  FAILS,
  HOLDS,
  NOT_STATED,
  RECLASSIFIED,
  STATED,
  TOTAL_BENEATH_FAILS,
  rollup,
)
from robosystems.operations.standardization.styles import read_style
from robosystems.operations.standardization.types import allowance

pytestmark = pytest.mark.unit

BOTH = "us-gaap:LiabilitiesAndStockholdersEquity"
CURRENT = "us-gaap:LiabilitiesCurrent"
EQUITY = "us-gaap:StockholdersEquity"
GROSS = "us-gaap:GrossProfit"
REVENUES = "us-gaap:Revenues"


@pytest.fixture(scope="module")
def style():
  return read_style("CorporateFiler")


def line(name, value, parent=None, statement="balance", weight=1.0, **more):
  return ReportLine(
    name=name,
    label=name,
    statement=statement,
    value=value,
    calc_parent=parent,
    calc_weight=weight,
    **more,
  )


def rolled(lines, style):
  found = rollup(lines, place(lines, style), style)
  short = lambda name: name.removeprefix("rs-gaap:")  # noqa: E731
  return (
    {short(check.total): check for check in found.checks},
    {short(total): standing for total, standing in found.totals.items()},
  )


def test_rounding_allows_half_a_unit_a_figure():
  assert allowance(1000.0, 1) == 1000.0
  assert allowance(1000.0, 3) == 2000.0
  assert allowance(1_000_000.0, 30) == 15_500_000.0


def test_a_missing_line_the_size_of_the_unit_is_not_rounding(style):
  # Three parts in thousands and a total 3,000 over them: a line is missing.
  lines = [
    line("us-gaap:AccountsPayableCurrent", 400_000.0, CURRENT),
    line("us-gaap:AccruedLiabilitiesCurrent", 200_000.0, CURRENT),
    line("us-gaap:EmployeeRelatedLiabilitiesCurrent", 100_000.0, CURRENT),
    line(CURRENT, 703_000.0),
  ]
  checks, _ = rolled(lines, style)
  assert checks["LiabilitiesCurrent"].status == FAILS

  lines[-1] = line(CURRENT, 702_000.0)
  checks, _ = rolled(lines, style)
  assert checks["LiabilitiesCurrent"].status == HOLDS


def sheet(current: float, long_term_in_current: float = 10.0):
  """A long-term debt line the filer adds into current liabilities, a lease
  liability straight into the foot of the sheet, and no total for liabilities."""
  return [
    line("us-gaap:AccountsPayableCurrent", 40.0, CURRENT),
    line("us-gaap:AccruedLiabilitiesCurrent", 20.0, CURRENT),
    line("us-gaap:LongTermDebtNoncurrent", long_term_in_current, CURRENT),
    line(CURRENT, current, BOTH),
    line("us-gaap:OperatingLeaseLiabilityNoncurrent", 115.0, BOTH),
    line("us-gaap:CommonStockValue", 75.0, EQUITY),
    line(EQUITY, 75.0, BOTH),
    line(BOTH, current + 115.0 + 75.0),
  ]


def test_a_total_derived_over_a_moved_line_counts_the_line_once(style):
  checks, totals = rolled(sheet(current=70.0), style)

  assert checks["LiabilitiesCurrent"].status == RECLASSIFIED
  # 40 + 20 current, 10 + 115 long-term: the debt once, on its own row.
  assert totals["Liabilities"].how == DERIVED
  assert totals["Liabilities"].value == 185.0


def test_nothing_is_derived_over_a_total_that_fails_with_a_line_moved(style):
  # The filer's own current total is off by 5 and holds the long-term line:
  # its figure would count that line twice, and its rows do not come to it.
  checks, totals = rolled(sheet(current=75.0), style)

  assert checks["LiabilitiesCurrent"].status == FAILS
  assert totals["LiabilitiesCurrent"].how == STATED
  liabilities = totals["Liabilities"]
  assert liabilities.how == NOT_STATED and liabilities.value is None
  assert liabilities.reason == TOTAL_BENEATH_FAILS
  assert liabilities.in_doubt == ("rs-gaap:LiabilitiesCurrent",)


def test_a_part_stated_beside_a_total_does_not_take_its_place(style):
  beside = f"{REVENUES}[us-gaap:RelatedPartyTransactionsByRelatedPartyAxis=x]"
  lines = [
    line(REVENUES, 912.0, GROSS, "income"),
    # What the reader adds for revenue stated again under a member, where
    # only both together make gross profit whole.
    line(beside, 88.0, GROSS, "income", element=REVENUES),
    line("us-gaap:CostOfRevenue", 601.0, GROSS, "income", weight=-1.0),
    line(GROSS, 399.0, None, "income"),
  ]
  placed = place(lines, style)
  assert placed[REVENUES].how == TOTAL
  assert placed[beside].how != TOTAL and placed[beside].carries_value

  checks, totals = rolled(lines, style)
  assert totals["Revenues"].how == STATED and totals["Revenues"].value == 912.0
  assert checks["GrossProfit"].status == HOLDS


def test_a_member_with_no_amount_takes_no_member_out():
  assert _leaves({"a": 10.0, "b": 10.0, "none": 0.0}) == {
    "a": 10.0,
    "b": 10.0,
    "none": 0.0,
  }
  # A member that is the sum of the others is still taken out.
  assert _leaves({"group": 30.0, "a": 10.0, "b": 20.0}) == {"a": 10.0, "b": 20.0}


def test_a_total_can_choose_every_member_over_the_members_left():
  members = {"axis": {"east": 300.0, "west": 200.0, "north": 100.0}}
  # Untested, the member that equals the others is read as their group.
  assert _readings(members)[0][0] == 300.0
  assert 600.0 in [value for value, _ in _readings(members)]

  found = _derive(
    plain={"total": 1000.0, "stated": 400.0},
    by_member={"by_region": members},
    calc_parent={"stated": "total", "by_region": "total"},
    calc_weight={},
  )
  assert found["by_region"][0] == 600.0
  assert len(found["by_region"][1]) == 3
