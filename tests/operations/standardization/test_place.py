"""Placing a report's lines on a style's rows with code alone."""

import pytest

from robosystems.operations.standardization import ReportLine
from robosystems.operations.standardization.place import place
from robosystems.operations.standardization.styles import load_style

pytestmark = pytest.mark.unit


def line(
  name: str, parent: str | None = None, statement: str = "balance"
) -> ReportLine:
  return ReportLine(
    name=name, label=name, statement=statement, value=1.0, calc_parent=parent
  )


def placed(*lines: ReportLine):
  return place(list(lines), load_style())


def test_a_rows_own_name_takes_the_row():
  out = placed(
    line("us-gaap:AssetsCurrent"), line("us-gaap:InventoryNet", "us-gaap:AssetsCurrent")
  )
  inventory = out["us-gaap:InventoryNet"]
  assert (inventory.row, inventory.how) == ("rs-gaap:InventoryNet", "name")
  assert inventory.under == "rs-gaap:AssetsCurrent" and inventory.agrees
  assert out["us-gaap:AssetsCurrent"].how == "total"


def test_a_line_no_name_settles_goes_to_the_other_row_under_its_total():
  out = placed(
    line("us-gaap:AssetsCurrent"),
    line("exf:PrepaidsAndSundry", "us-gaap:AssetsCurrent"),
  )
  other = out["exf:PrepaidsAndSundry"]
  assert (other.row, other.how) == ("rs-gaap:OtherAssetsCurrent", "other")


def test_a_line_under_no_reported_total_is_left_unplaced():
  out = placed(line("exf:SomethingOfItsOwn"))
  assert (out["exf:SomethingOfItsOwn"].row, out["exf:SomethingOfItsOwn"].how) == (
    None,
    "unplaced",
  )


def test_a_row_under_a_different_total_than_the_filers_is_a_disagreement():
  out = placed(
    line("us-gaap:AssetsCurrent"),
    line("us-gaap:Goodwill", "us-gaap:AssetsCurrent"),
  )
  goodwill = out["us-gaap:Goodwill"]
  assert goodwill.row == "rs-gaap:Goodwill" and not goodwill.agrees


def test_one_statement_at_a_time():
  with pytest.raises(ValueError, match="one statement"):
    placed(line("us-gaap:Goodwill"), line("us-gaap:Revenues", statement="income"))


def test_a_line_under_a_placed_line_is_counted_through_it():
  out = placed(
    line("us-gaap:InventoryNet"),
    line("exf:InventoryAtDepots", "us-gaap:InventoryNet"),
  )
  detail = out["exf:InventoryAtDepots"]
  assert (detail.row, detail.how) == ("rs-gaap:InventoryNet", "counted in its parent")
  assert not detail.carries_value


def test_a_subtotal_of_the_report_with_no_row_is_not_placed_beside_its_parts():
  out = placed(
    line("us-gaap:AssetsCurrent"),
    line("exf:LiquidAssets", "us-gaap:AssetsCurrent"),
    line("exf:Deposits", "exf:LiquidAssets"),
  )
  assert out["exf:LiquidAssets"].how == "subtotal of the report"
  assert out["exf:Deposits"].row == "rs-gaap:OtherAssetsCurrent"


def test_a_line_the_framework_anchors_is_pinned_to_its_row():
  style = load_style()
  (statement, element), anchor = next(
    (key, row)
    for key, row in style.anchors.items()
    if row in style.rows[key[0]] and not style.is_total(row, key[0])
  )
  out = place(
    [line(element.replace("rs-gaap:", "us-gaap:"), statement=statement)], style
  )
  (only,) = out.values()
  assert (only.row, only.how) == (anchor, "pinned")


def value_line(name: str, value: float, parent: str | None = None, weight: float = 1.0):
  return ReportLine(
    name=name,
    label=name,
    statement="balance",
    value=value,
    calc_parent=parent,
    calc_weight=weight,
  )


def rolled(*lines: ReportLine):
  from robosystems.operations.standardization.rollup import rollup

  style = load_style()
  return rollup(list(lines), place(list(lines), style), style)


def test_a_reported_total_is_recomputed_from_the_placed_rows():
  out = rolled(
    value_line("us-gaap:AssetsCurrent", 9_000_000.0),
    value_line("us-gaap:InventoryNet", 4_000_000.0, "us-gaap:AssetsCurrent"),
    value_line("exf:PrepaidsAndSundry", 5_000_000.0, "us-gaap:AssetsCurrent"),
  )
  assert out.values == {
    "rs-gaap:InventoryNet": 4_000_000.0,
    "rs-gaap:OtherAssetsCurrent": 5_000_000.0,
  }
  (check,) = out.checks
  assert check.total == "rs-gaap:AssetsCurrent" and check.ok


def test_a_line_left_unplaced_shows_as_a_difference_on_its_total():
  out = rolled(
    value_line("us-gaap:StockholdersEquity", 9_000_000.0),
    value_line("us-gaap:CommonStockValue", 4_000_000.0, "us-gaap:StockholdersEquity"),
    value_line("exf:OtherReserves", 5_000_000.0, "us-gaap:StockholdersEquity"),
  )
  (check,) = out.checks
  assert not check.ok and check.computed == 4_000_000.0


def test_a_line_the_filer_subtracts_changes_sign_on_a_row_the_style_adds():
  out = rolled(
    value_line("us-gaap:AssetsCurrent", 3_000_000.0),
    value_line("us-gaap:InventoryNet", 4_000_000.0, "us-gaap:AssetsCurrent"),
    value_line("exf:Reserve", 1_000_000.0, "us-gaap:AssetsCurrent", -1.0),
  )
  assert out.values["rs-gaap:OtherAssetsCurrent"] == -1_000_000.0
  assert out.checks[0].ok


def test_a_total_reported_with_nothing_under_it_is_given():
  out = rolled(value_line("us-gaap:AssetsCurrent", 9_000_000.0))
  assert out.values == {"rs-gaap:AssetsCurrent": 9_000_000.0} and out.checks == ()


def test_a_line_whose_parts_all_have_rows_is_their_subtotal():
  out = rolled(
    value_line("us-gaap:AssetsCurrent", 9_000_001.0),
    value_line(
      "us-gaap:PrepaidExpenseAndOtherAssetsCurrent",
      4_000_001.0,
      "us-gaap:AssetsCurrent",
    ),
    value_line(
      "us-gaap:PrepaidExpenseCurrent",
      1_000_000.0,
      "us-gaap:PrepaidExpenseAndOtherAssetsCurrent",
    ),
    value_line(
      "us-gaap:OtherAssetsCurrent",
      3_000_001.0,
      "us-gaap:PrepaidExpenseAndOtherAssetsCurrent",
    ),
    value_line("us-gaap:InventoryNet", 5_000_000.0, "us-gaap:AssetsCurrent"),
  )
  assert out.values == {
    "rs-gaap:PrepaidExpenseCurrent": 1_000_000.0,
    "rs-gaap:OtherAssetsCurrent": 3_000_001.0,
    "rs-gaap:InventoryNet": 5_000_000.0,
  }
  assert out.checks[0].ok


def test_a_line_with_a_part_that_has_no_row_takes_the_value_itself():
  out = rolled(
    value_line("us-gaap:AssetsCurrent", 9_000_001.0),
    value_line("us-gaap:InventoryNet", 4_000_001.0, "us-gaap:AssetsCurrent"),
    value_line("us-gaap:PrepaidExpenseCurrent", 1_000_000.0, "us-gaap:InventoryNet"),
    value_line("exf:StockAtDepots", 3_000_001.0, "us-gaap:InventoryNet"),
    value_line("us-gaap:OtherAssetsCurrent", 5_000_000.0, "us-gaap:AssetsCurrent"),
  )
  assert out.values == {
    "rs-gaap:InventoryNet": 4_000_001.0,
    "rs-gaap:OtherAssetsCurrent": 5_000_000.0,
  }
  assert out.checks[0].ok


def test_a_line_with_no_row_goes_with_the_side_its_total_takes_it_on():
  # No gross profit and no total of operating expenses: a cost the filer
  # subtracts in reaching operating income belongs with the expenses.
  lines = [
    ReportLine(
      name="us-gaap:OperatingIncomeLoss", label="", statement="income", value=1.0
    ),
    ReportLine(
      name="exf:DepotCosts",
      label="",
      statement="income",
      value=1.0,
      calc_parent="us-gaap:OperatingIncomeLoss",
      calc_weight=-1.0,
    ),
    ReportLine(
      name="exf:LicenceIncome",
      label="",
      statement="income",
      value=1.0,
      calc_parent="us-gaap:OperatingIncomeLoss",
      calc_weight=1.0,
    ),
  ]
  out = place(lines, load_style("CorporateFiler"))
  assert out["exf:DepotCosts"].row == "rs-gaap:OtherCostAndExpenseOperating"
  assert out["exf:LicenceIncome"].row == "rs-gaap:GrossProfitNotSeparatelyReported"


def test_a_cash_flow_line_added_into_nothing_goes_to_the_row_outside_the_totals():
  lines = [
    ReportLine(
      name="exf:SharesIssuedForDebt", label="", statement="cashflow", value=1.0
    )
  ]
  (only,) = place(lines, load_style("CorporateFiler")).values()
  assert only.how == "other"
  assert only.row == "rs-gaap:SupplementalCashFlowInformationNotSeparatelyReported"
  # The style a ledger renders has no such row, and the line stays unplaced.
  (plain,) = place(lines, load_style()).values()
  assert plain.how == "unplaced"


# -- the corporate filer style: what the corpus showed --------------------

GAAP = "us-gaap:"
PRETAX = (
  GAAP + "IncomeLossFromContinuingOperationsBeforeIncomeTaxes"
  "ExtraordinaryItemsNoncontrollingInterest"
)


def stated(
  name: str,
  value: float,
  parent: str | None = None,
  weight: float = 1.0,
  statement: str = "income",
) -> ReportLine:
  qname = name if ":" in name else GAAP + name
  return ReportLine(
    name=qname,
    label=name,
    statement=statement,
    value=value,
    calc_parent=parent,
    calc_weight=weight,
  )


def checked(*lines: ReportLine):
  from robosystems.operations.standardization.rollup import rollup

  style = load_style("CorporateFiler")
  out = place(list(lines), style)
  return out, {c.total: c.status for c in rollup(list(lines), out, style).checks}


def test_a_totals_name_on_a_line_beside_its_parts_is_what_is_left_of_it():
  # "Other income, net" under the name of total non-operating income, with
  # interest expense on its own line beside it.
  out, checks = checked(
    stated("OperatingIncomeLoss", 100.0, PRETAX),
    stated("InterestExpenseNonoperating", 10.0, PRETAX, -1.0),
    stated("NonoperatingIncomeExpense", 2.0, PRETAX),
    stated(PRETAX, 92.0),
  )
  rest = out[GAAP + "NonoperatingIncomeExpense"]
  assert (rest.row, rest.how) == ("rs-gaap:OtherNonoperatingIncomeExpense", "other")
  assert checks["rs-gaap:" + PRETAX.split(":")[1]] == "holds"


def test_a_totals_name_on_a_line_with_no_parts_beside_it_is_the_total():
  out, checks = checked(
    stated("OperatingIncomeLoss", 100.0, PRETAX),
    stated("NonoperatingIncomeExpense", -8.0, PRETAX),
    stated(PRETAX, 92.0),
  )
  assert out[GAAP + "NonoperatingIncomeExpense"].how == "total"
  assert checks["rs-gaap:" + PRETAX.split(":")[1]] == "holds"


def test_a_line_between_two_stated_totals_goes_with_the_one_it_adds_like():
  # A cost subtracted after the filer's total for operating expenses: an
  # operating expense, and the filer's total then differs by that line.
  operating = GAAP + "OperatingIncomeLoss"
  out, checks = checked(
    stated("GrossProfit", 501.0, operating),
    stated("SellingGeneralAndAdministrativeExpense", 303.0, GAAP + "OperatingExpenses"),
    stated("OperatingExpenses", 303.0, operating, -1.0),
    stated("exf:IntegrationCosts", 27.0, operating, -1.0),
    stated("OperatingIncomeLoss", 171.0),
  )
  cost = out["exf:IntegrationCosts"]
  assert (cost.row, cost.how) == ("rs-gaap:OtherCostAndExpenseOperating", "other")
  assert checks["rs-gaap:OperatingIncomeLoss"] == "holds"
  assert checks["rs-gaap:OperatingExpenses"] == "differs by reclassification"


def test_a_total_stated_only_under_its_other_name_is_the_total():
  investing = GAAP + "NetCashProvidedByUsedInInvestingActivitiesContinuingOperations"
  out, checks = checked(
    stated(
      "PaymentsToAcquirePropertyPlantAndEquipment", 40.0, investing, -1.0, "cashflow"
    ),
    stated("exf:PaymentsForLicences", 5.0, investing, -1.0, "cashflow"),
    stated(investing, -45.0, statement="cashflow"),
  )
  total = "rs-gaap:NetCashProvidedByUsedInInvestingActivities"
  assert (out[investing].row, out[investing].how) == (total, "total")
  assert out["exf:PaymentsForLicences"].row == (
    "rs-gaap:PaymentsForProceedsFromOtherInvestingActivities"
  )
  assert checks[total] == "holds"


def test_a_kind_the_filer_adds_into_another_total_stays_under_the_filers():
  # A litigation gain is a kind of operating cost by name; a filer that adds
  # it into non-operating income has said where it belongs in this report.
  nonoperating = GAAP + "NonoperatingIncomeExpense"
  out, checks = checked(
    stated("InvestmentIncomeInterest", 3.0, nonoperating),
    stated("GainLossRelatedToLitigationSettlement", 4.0, nonoperating),
    stated("NonoperatingIncomeExpense", 7.0),
  )
  gain = out[GAAP + "GainLossRelatedToLitigationSettlement"]
  assert (gain.row, gain.how) == ("rs-gaap:OtherNonoperatingIncomeExpense", "other")
  assert checks["rs-gaap:NonoperatingIncomeExpense"] == "holds"


def test_a_line_between_two_stated_totals_with_nothing_to_choose_by_is_left():
  # Added straight into total assets beside both of its totals, and both take
  # a line the same way: nothing says which one it belongs to.
  assets = GAAP + "Assets"
  out, _ = checked(
    stated("AssetsCurrent", 301.0, assets, statement="balance"),
    stated("AssetsNoncurrent", 502.0, assets, statement="balance"),
    stated("exf:AssetsHeldElsewhere", 27.0, assets, statement="balance"),
    stated("Assets", 830.0, statement="balance"),
  )
  left = out["exf:AssetsHeldElsewhere"]
  assert (left.row, left.how) == (None, "unplaced")
