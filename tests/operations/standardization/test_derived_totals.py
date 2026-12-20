"""The standing of every total of a style in one standardized statement: the
filer's figure, the rows added up where the filer states none, or no value."""

import pytest

from robosystems.operations.standardization import ReportLine
from robosystems.operations.standardization.place import place
from robosystems.operations.standardization.rollup import (
  DERIVED,
  MAY_HOLD_MORE,
  NOT_STATED,
  NOTHING_BENEATH,
  ONE_SIDE,
  STATED,
  StyleTotal,
  rollup,
)
from robosystems.operations.standardization.styles import read_style
from robosystems.taxonomy.scripts.score_filer_styles import (
  FROM_ROWS,
  TRUSTED,
  WITHHELD,
  hidden,
  score_concepts,
  score_hidden,
)

pytestmark = pytest.mark.unit

BOTH = "us-gaap:LiabilitiesAndStockholdersEquity"
CURRENT = "us-gaap:LiabilitiesCurrent"
EQUITY = "us-gaap:StockholdersEquity"
OPERATING = "us-gaap:OperatingIncomeLoss"
NET = "us-gaap:NetIncomeLoss"
REVENUE = "us-gaap:RevenueFromContractWithCustomerExcludingAssessedTax"


@pytest.fixture(scope="module")
def style():
  return read_style("CorporateFiler")


def line(
  name: str,
  value: float,
  parent: str | None = None,
  statement: str = "balance",
  weight: float = 1.0,
) -> ReportLine:
  return ReportLine(
    name=name,
    label=name,
    statement=statement,
    value=value,
    calc_parent=parent,
    calc_weight=weight,
  )


def totals(lines: list[ReportLine], style) -> dict[str, StyleTotal]:
  found = rollup(lines, place(lines, style), style).totals
  return {total.removeprefix("rs-gaap:"): standing for total, standing in found.items()}


def balance(*more: ReportLine) -> list[ReportLine]:
  """Liabilities and equity with a total for what is current and none for
  liabilities: the long-term lines add straight into the foot of the sheet."""
  return [
    line("us-gaap:AccountsPayableCurrent", 40.0, CURRENT),
    line("us-gaap:AccruedLiabilitiesCurrent", 20.0, CURRENT),
    line(CURRENT, 60.0, BOTH),
    line("us-gaap:LongTermDebtNoncurrent", 100.0, BOTH),
    line("us-gaap:OperatingLeaseLiabilityNoncurrent", 15.0, BOTH),
    *more,
    line("us-gaap:CommonStockValue", 5.0, EQUITY),
    line("us-gaap:RetainedEarningsAccumulatedDeficit", 70.0, EQUITY),
    line(EQUITY, 75.0, BOTH),
    line(BOTH, 250.0 + sum(extra.value for extra in more)),
  ]


def income(*more: ReportLine, cost: bool = True) -> list[ReportLine]:
  """Revenue and costs under operating income, with no total between."""
  return [
    line(REVENUE, 500.0, OPERATING, "income"),
    *(
      [line("us-gaap:CostOfGoodsAndServicesSold", 300.0, OPERATING, "income", -1.0)]
      if cost
      else []
    ),
    line(
      "us-gaap:SellingGeneralAndAdministrativeExpense",
      120.0,
      OPERATING,
      "income",
      -1.0,
    ),
    *more,
    line(
      OPERATING,
      (200.0 if cost else 500.0)
      - 120.0
      + sum(extra.value * extra.calc_weight for extra in more),
      NET,
      "income",
    ),
    line("us-gaap:IncomeTaxExpenseBenefit", 20.0, NET, "income", -1.0),
    line(
      NET,
      (200.0 if cost else 500.0)
      - 140.0
      + sum(extra.value * extra.calc_weight for extra in more),
      None,
      "income",
    ),
  ]


def test_a_total_the_filer_states_keeps_the_filers_figure(style):
  found = totals(balance(), style)
  assert found["LiabilitiesCurrent"] == StyleTotal(
    "rs-gaap:LiabilitiesCurrent", STATED, 60.0
  )
  assert found["LiabilitiesAndStockholdersEquity"].how == STATED


def test_a_total_the_filer_does_not_state_is_the_rows_added_up(style):
  found = totals(balance(), style)
  liabilities = found["Liabilities"]
  assert liabilities.how == DERIVED
  assert liabilities.value == 175.0
  # The filer's own figure for the total beneath it that the filer states,
  # and the rows for the one it does not.
  assert {term: value for term, _, value in liabilities.summed_from} == {
    "rs-gaap:LiabilitiesCurrent": 60.0,
    "rs-gaap:LiabilitiesNoncurrent": 115.0,
  }
  assert found["LiabilitiesNoncurrent"].how == DERIVED
  assert found["LiabilitiesNoncurrent"].value == 115.0


def test_a_line_of_unknown_place_keeps_a_total_from_being_derived(style):
  # The filer's own line between the debt and the equity: a liability, or
  # not. Code cannot say, so total liabilities gets no figure.
  found = totals(balance(line("acme:DeferredConsideration", 30.0, BOTH)), style)
  liabilities = found["Liabilities"]
  assert liabilities.how == NOT_STATED
  assert liabilities.reason == MAY_HOLD_MORE
  assert liabilities.value is None
  assert liabilities.unsure == 30.0
  # What is known of it is still shown.
  assert liabilities.summed_from


def test_a_margin_is_derived_only_with_both_of_its_sides(style):
  found = totals(income(), style)
  assert found["GrossProfit"].how == DERIVED
  assert found["GrossProfit"].value == 200.0
  assert found["OperatingIncomeLoss"].how == STATED

  without = totals(income(cost=False), style)
  assert without["GrossProfit"].how == NOT_STATED
  assert without["GrossProfit"].reason == ONE_SIDE
  # Revenue is still revenue.
  assert without["Revenues"].how == DERIVED
  assert without["Revenues"].value == 500.0


def test_a_line_added_in_the_other_way_round_is_no_part_of_the_total(style):
  # A cost of the filer's own, taken off on the way to operating income, is
  # no part of revenue, whatever it is.
  cost = line("acme:IntegrationCosts", 10.0, OPERATING, "income", -1.0)
  assert totals(income(cost), style)["Revenues"].how == DERIVED
  # An amount of the filer's own added in beside revenue may be revenue.
  added = line("acme:LicenceAndOther", 10.0, OPERATING, "income")
  revenue = totals(income(added), style)["Revenues"]
  assert (revenue.how, revenue.reason) == (NOT_STATED, MAY_HOLD_MORE)


def test_a_line_the_filers_total_adds_into_casts_no_doubt_on_it(style):
  comprehensive = "us-gaap:ComprehensiveIncomeNetOfTax"
  lines = [
    replace_parent(found, comprehensive) if found.name == NET else found
    for found in income()
  ]
  lines += [
    line("acme:TranslationAdjustment", 7.0, comprehensive, "income"),
    line(comprehensive, 67.0, None, "income"),
  ]
  assert totals(lines, style)["Revenues"].how == DERIVED


def replace_parent(found: ReportLine, parent: str) -> ReportLine:
  return line(found.name, found.value, parent, found.statement, found.calc_weight)


def test_a_total_with_nothing_beneath_it_has_no_standing_to_derive(style):
  found = totals(income(), style)
  assert found["NonoperatingIncomeExpense"] == StyleTotal(
    "rs-gaap:NonoperatingIncomeExpense", NOT_STATED, reason=NOTHING_BENEATH
  )


def test_every_total_of_the_style_has_a_standing(style):
  found = rollup(balance(), place(balance(), style), style).totals
  assert list(found) == [
    row for row in style.rows["balance"] if row in style.totals["balance"]
  ]


def test_hiding_a_total_leaves_its_parts_adding_into_the_line_above(style):
  without = hidden(balance(), CURRENT)
  assert CURRENT not in {found.name for found in without}
  assert {found.calc_parent for found in without if "Current" in found.name} == {BOTH}
  # Hidden, it is derived again and comes to the filer's figure.
  again = totals(without, style)["LiabilitiesCurrent"]
  assert (again.how, again.value) == (DERIVED, 60.0)
  counted = score_hidden([balance()], style)
  assert counted["rs-gaap:LiabilitiesCurrent"] == (1, 1, 1)


def test_the_scorecard_tells_a_derived_concept_from_a_stated_one(style):
  scored = score_concepts([balance()], style)
  assert scored["Current liabilities"][TRUSTED] == 1
  assert scored["Liabilities"][FROM_ROWS] == 1
  unsure = balance(line("acme:DeferredConsideration", 30.0, BOTH))
  assert score_concepts([unsure], style)["Liabilities"][WITHHELD] == 1


def test_the_lines_in_doubt_are_named(style):
  found = totals(balance(line("acme:DeferredConsideration", 30.0, BOTH)), style)
  assert found["Liabilities"].in_doubt == ("acme:DeferredConsideration",)


def test_a_loose_line_casts_no_doubt_on_a_total_that_is_whole_without_it(style):
  # A figure the filer adds into nothing, beside an operating income whose
  # own parts come to it: nothing in operating income is missing, so the
  # figure is no part of revenue.
  memo = line("acme:AdjustedEarningsMemo", 9.0, None, "income")
  assert totals([*income(), memo], style)["Revenues"].how == DERIVED

  # Where those parts do not come to it, the loose figure may be the one
  # left out.
  short = [
    line(found.name, 95.0, found.calc_parent, "income")
    if found.name == OPERATING
    else found
    for found in income()
  ]
  revenue = totals([*short, memo], style)["Revenues"]
  assert (revenue.how, revenue.in_doubt) == (NOT_STATED, (memo.name,))


def test_a_line_with_no_value_casts_no_doubt(style):
  nothing = line("acme:LicenceAndOther", 0.0, OPERATING, "income")
  assert totals(income(nothing), style)["Revenues"].how == DERIVED


def test_a_gain_netted_among_the_costs_is_on_the_cost_side(style):
  costs = "us-gaap:CostsAndExpenses"
  lines = [
    line(REVENUE, 500.0, OPERATING, "income"),
    line("us-gaap:SellingGeneralAndAdministrativeExpense", 420.0, costs, "income"),
    # Taken off the costs, so added to operating income, as revenue is: but
    # it sits in the block the filer subtracts.
    line("acme:GainOnLeaseTermination", 20.0, costs, "income", -1.0),
    line(costs, 400.0, OPERATING, "income", -1.0),
    line(OPERATING, 100.0, NET, "income"),
    line("us-gaap:IncomeTaxExpenseBenefit", 20.0, NET, "income", -1.0),
    line(NET, 80.0, None, "income"),
  ]
  revenue = totals(lines, style)["Revenues"]
  assert (revenue.how, revenue.value) == (DERIVED, 500.0)


def test_a_line_left_unlinked_beneath_a_total_given_as_one_figure_is_kept(style):
  # Operating income stated with nothing under it, and revenue adding into
  # nothing: the revenue is a part the filer did not link, not a figure
  # stated twice.
  lines = [
    line(REVENUE, 500.0, None, "income"),
    line(OPERATING, 100.0, NET, "income"),
    line("us-gaap:IncomeTaxExpenseBenefit", 20.0, NET, "income", -1.0),
    line(NET, 80.0, None, "income"),
  ]
  placed = place(lines, style)
  assert placed[REVENUE].row == "rs-gaap:" + REVENUE.split(":")[1]
  rolled = rollup(lines, placed, style)
  assert rolled.totals["rs-gaap:Revenues"].value == 500.0
  # The given figure is still what the totals above it count.
  assert all(check.ok for check in rolled.checks)


@pytest.mark.parametrize(
  ("name", "row"),
  [
    ("GainLossOnDispositionOfAssets", "GainLossOnDispositionOfAssets1"),
    ("OtherOperatingIncome", "OtherOperatingIncomeExpenseNet"),
    (
      "DisposalGroupNotDiscontinuedOperationGainLossOnDisposal",
      "GainLossOnSaleOfBusiness",
    ),
    ("InterestRevenueExpenseNet", "InterestIncomeExpenseNet"),
    (
      "RevenueFromCollaborativeArrangementExcludingRevenueFromContractWithCustomer",
      "RevenuesNotSeparatelyReported",
    ),
  ],
)
def test_standard_names_that_put_revenue_in_doubt_have_a_row(style, name, row):
  assert style.row_for("us-gaap:" + name, "income") == ("rs-gaap:" + row, False)


def test_net_interest_revenue_sits_with_a_banks_interest_not_its_other_income():
  bank = read_style("BankFiler")
  found = bank.row_for("us-gaap:InterestRevenueExpenseNet", "income")
  assert found == ("rs-gaap:InterestIncomeExpenseNet", False)
