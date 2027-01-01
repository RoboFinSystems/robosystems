"""A line of the filer's own under a total with two totals beneath it and
nothing to say which: it goes where the named lines beside it are."""

import json

import pytest

from robosystems.operations.standardization import ReportLine
from robosystems.operations.standardization.place import (
  OTHER,
  PINNED,
  TOTAL,
  UNPLACED,
  place,
)
from robosystems.operations.standardization.rollup import rollup
from robosystems.operations.standardization.styles import load_style, read_style
from robosystems.taxonomy.scripts.generate_filer_styles import (
  OUT,
  chain_totals,
  merge_totals,
  open_on_profit_loss,
)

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
  assert (found.how, found.row) == (PINNED, "rs-gaap:ProfitLoss")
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


@pytest.mark.parametrize("heading", ["ProfitLoss", "NetIncomeLoss"])
@pytest.mark.parametrize("starts_under", [OPERATING, None])
def test_profit_split_at_the_head_of_a_cash_flow_is_counted_once(
  style, heading, starts_under
):
  # Profit, its two parts, and operating cash from the continuing part: the
  # filer's tree links that part to operating cash or only to the profit.
  profit, continuing = (
    f"us-gaap:{heading}",
    "us-gaap:IncomeLossFromContinuingOperations",
  )
  lines = [
    line(profit, 40.0, None, "cashflow"),
    line(continuing, 50.0, starts_under or profit, "cashflow"),
    line(
      "us-gaap:IncomeLossFromDiscontinuedOperationsNetOfTax", -10.0, profit, "cashflow"
    ),
    line("us-gaap:ShareBasedCompensation", 8.0, OPERATING, "cashflow"),
    line(OPERATING, 58.0, None, "cashflow"),
  ]
  placed = place(lines, style)
  assert placed[continuing].row == "rs-gaap:ProfitLoss"
  assert placed[profit].row is None


def test_net_income_that_starts_the_statement_itself_is_kept(style):
  lines = [
    line("us-gaap:NetIncomeLoss", 50.0, OPERATING, "cashflow"),
    line("us-gaap:ShareBasedCompensation", 8.0, OPERATING, "cashflow"),
    line(OPERATING, 58.0, None, "cashflow"),
  ]
  assert place(lines, style)["us-gaap:NetIncomeLoss"].row == "rs-gaap:ProfitLoss"


@pytest.mark.parametrize(
  "name", ["CorporateFiler", "BankFiler", "InsurerFiler", "ReitFiler"]
)
@pytest.mark.parametrize(
  "tag",
  [
    "NetIncomeLoss",
    "ProfitLoss",
    "IncomeLossFromContinuingOperations",
    "IncomeLossFromContinuingOperationsIncludingPortionAttributableToNoncontrollingInterest",
  ],
)
def test_a_cash_flow_opens_on_one_row_whatever_the_filer_tags(name, tag):
  filer = load_style(name)
  assert filer.row_for(f"us-gaap:{tag}", "cashflow")[0] == "rs-gaap:ProfitLoss"
  assert "rs-gaap:NetIncomeLoss" not in filer.rows["cashflow"]
  # The income statement keeps net income to shareholders as its own row.
  assert "rs-gaap:NetIncomeLoss" in filer.rows["income"]


@pytest.mark.parametrize(
  "name", ["CorporateFiler", "BankFiler", "InsurerFiler", "ReitFiler"]
)
def test_cash_tagged_with_discontinued_operations_is_on_the_cash_row(name):
  tag = "us-gaap:CashAndCashEquivalentsAtCarryingValueIncludingDiscontinuedOperations"
  cash = "rs-gaap:CashAndCashEquivalentsAtCarryingValue"
  assert load_style(name).row_for(tag, "balance") == (cash, False)


def test_the_shipped_styles_are_what_the_generator_leaves():
  nodes = json.loads(OUT.read_text())["@graph"]
  assert open_on_profit_loss(nodes) == nodes


def test_two_opening_rows_become_one():
  role = "https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-filer-styles/"
  flow, net, profit = "rs-gaap:Cash", "rs-gaap:NetIncomeLoss", "rs-gaap:ProfitLoss"

  def arc(up, down, kind="presentation", network="CashFlow-x"):
    return {
      "@id": f"_:{kind}-{network.lower()}-{up[8:]}-{down[8:]}",
      "from": {"@id": up},
      "to": {"@id": down},
      "associationType": kind,
      "role": role + ("calc/" if kind == "calculation" else "") + network,
    }

  nodes = [
    arc(flow, net),
    arc(flow, net, "calculation"),
    arc(flow, profit),
    arc(flow, profit, "calculation"),
    arc(net, "rs-gaap:Other", "definition"),
    arc(flow, net, network="IS-x"),
  ]
  found = [
    (n["from"]["@id"], n["to"]["@id"], n["associationType"])
    for n in open_on_profit_loss(nodes)
  ]
  assert found == [
    (profit, net, "definition"),
    (flow, profit, "presentation"),
    (flow, profit, "calculation"),
    (profit, "rs-gaap:Other", "definition"),
    # Another statement's net income is left as it is.
    (flow, net, "presentation"),
  ]


INTEREST_INCOME = "us-gaap:InterestAndDividendIncomeOperating"
INTEREST_EXPENSE = "us-gaap:InterestExpenseOperating"
NET_INTEREST = "us-gaap:InterestIncomeExpenseNet"
AFTER_PROVISION = "us-gaap:InterestIncomeExpenseAfterProvisionForLoanLoss"


def bank_income(net_interest):
  """A bank that links neither interest total to its net interest income."""
  return [
    line("us-gaap:InterestExpenseDeposits", 30e6, INTEREST_EXPENSE, "income"),
    line(
      "us-gaap:InterestAndFeeIncomeLoansAndLeases", 100e6, INTEREST_INCOME, "income"
    ),
    line(INTEREST_INCOME, 100e6, None, "income"),
    line(INTEREST_EXPENSE, 30e6, None, "income"),
    line(NET_INTEREST, net_interest, AFTER_PROVISION, "income"),
    line(
      "us-gaap:ProvisionForLoanLossesExpensed", 5e6, AFTER_PROVISION, "income", -1.0
    ),
    line(AFTER_PROVISION, net_interest - 5e6, None, "income"),
  ]


def test_a_total_that_comes_to_its_unlinked_parts_is_the_total():
  placed = place(bank_income(70e6), read_style("BankFiler"))
  assert (placed[NET_INTEREST].row, placed[NET_INTEREST].how) == (
    "rs-gaap:InterestIncomeExpenseNet",
    TOTAL,
  )


def test_a_total_that_does_not_is_still_the_rest_of_it():
  placed = place(bank_income(12e6), read_style("BankFiler"))
  assert placed[NET_INTEREST].how == OTHER


def test_an_unlinked_subtotal_counts_by_the_rows_of_its_parts():
  debt = "us-gaap:DebtCurrent"
  lines = [
    line("us-gaap:NoninterestBearingDepositLiabilities", 80e6, "us-gaap:Deposits"),
    line("us-gaap:Deposits", 80e6),
    line("us-gaap:ShortTermBorrowings", 7e6, debt),
    line("us-gaap:SubordinatedDebt", 3e6, debt),
    line(debt, 10e6),
    line("us-gaap:OtherLiabilities", 5e6),
    line(LIABILITIES, 95e6, BOTH),
    line(EQUITY, 20e6, BOTH),
    line(BOTH, 115e6),
  ]
  assert place(lines, read_style("BankFiler"))[LIABILITIES].how == TOTAL


CURRENT = "us-gaap:AssetsCurrent"


@pytest.mark.parametrize(
  "name, short_term",
  [
    ("abc:MarketableSecuritiesAndEquitySecuritiesFVNI", True),
    ("us-gaap:MarketableSecurities", True),
    ("us-gaap:EquitySecuritiesFvNi", True),
    ("us-gaap:HeldToMaturitySecuritiesCurrent", True),
    ("us-gaap:Investments", True),
    ("abc:NonMarketableSecurities", False),
    ("abc:RestrictedShortTermInvestments", False),
    ("abc:MarketableSecuritiesHeldInTrustCurrent", False),
    ("abc:InterestReceivableOnMarketableSecuritiesCurrent", False),
    ("abc:CapitalizedRoyalties", False),
  ],
)
def test_a_security_in_current_assets_is_a_short_term_investment(
  style, name, short_term
):
  lines = [
    line("us-gaap:InventoryNet", 5e6, CURRENT),
    line(name, 10e6, CURRENT),
    line(CURRENT, 15e6, "us-gaap:Assets"),
    line("us-gaap:Assets", 15e6),
  ]
  row = "ShortTermInvestments" if short_term else "OtherAssetsCurrent"
  assert place(lines, style)[name].row == f"rs-gaap:{row}"


def test_a_security_outside_current_assets_is_left_where_it_was(style):
  lines = [
    line("us-gaap:InventoryNet", 5e6, CURRENT),
    line(CURRENT, 5e6, "us-gaap:Assets"),
    line("abc:MarketableSecuritiesFairValueOption", 10e6, "us-gaap:Assets"),
    line("us-gaap:Assets", 15e6),
  ]
  placed = place(lines, style)["abc:MarketableSecuritiesFairValueOption"]
  assert placed.row == "rs-gaap:OtherAssetsNoncurrent"


def test_lines_that_add_into_each_other_do_not_loop():
  lines = [
    *bank_income(70e6),
    line("abc:One", 1e6, "abc:Two", "income"),
    line("abc:Two", 1e6, "abc:One", "income"),
  ]
  assert place(lines, read_style("BankFiler"))[NET_INTEREST].how == TOTAL


PRETAX = (
  "rs-gaap:IncomeLossFromContinuingOperationsBeforeIncomeTaxes"
  "ExtraordinaryItemsNoncontrollingInterest"
)


def test_the_shipped_styles_hold_the_chains_of_totals():
  nodes = json.loads(OUT.read_text())["@graph"]
  assert chain_totals(nodes) == nodes


def test_an_insurer_profit_is_income_before_tax_less_tax():
  totals = read_style("InsurerFiler").totals["income"]
  profit = dict(totals["rs-gaap:ProfitLoss"])
  assert profit[PRETAX] == 1.0
  assert profit["rs-gaap:IncomeTaxExpenseBenefit"] == -1.0
  # Net income is profit less the minority's share, and nothing counted twice.
  net = dict(totals["rs-gaap:NetIncomeLoss"])
  assert net["rs-gaap:ProfitLoss"] == 1.0
  assert PRETAX not in net and "rs-gaap:IncomeTaxExpenseBenefit" not in net


def test_a_chain_moves_a_row_under_its_total():
  role = "https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-filer-styles/"
  top, net, profit = "rs-gaap:Top", "rs-gaap:NetIncomeLoss", "rs-gaap:ProfitLoss"
  tax, loose = "rs-gaap:IncomeTaxExpenseBenefit", "rs-gaap:Loose"

  def arc(up, down, kind="presentation", network="IS-x", weight=None):
    node = {
      "@id": f"_:filer-{kind[:4]}-{network.lower()}-{up[8:]}-{down[8:]}",
      "@type": "rs:Association",
      "from": {"@id": up},
      "to": {"@id": down},
      "associationType": kind,
      "role": role + ("calc/" if kind == "calculation" else "") + network,
      "order": 10.0,
    }
    return node | ({"weight": weight} if weight is not None else {})

  nodes = [
    arc(top, net),
    arc(net, profit),
    arc(net, profit, "calculation", weight=1.0),
    arc(net, tax),
    arc(net, tax, "calculation", weight=-1.0),
    arc(top, loose),
    arc(net, tax, network="IS-y"),
  ]
  chains = {
    "IS-x": {
      "IncomeTaxExpenseBenefit": ("ProfitLoss", -1.0),
      "Loose": ("ProfitLoss", 1.0),
      "ProfitLoss": ("Missing", 1.0),
    }
  }
  moved = chain_totals(nodes, chains)
  found = [
    (
      n["from"]["@id"],
      n["to"]["@id"],
      n["associationType"],
      n.get("weight"),
      n["role"].rsplit("/", 1)[-1],
    )
    for n in moved
  ]
  assert found == [
    (top, net, "presentation", None, "IS-x"),
    # Its total is not in the network, so the row stays where it was.
    (net, profit, "presentation", None, "IS-x"),
    (net, profit, "calculation", 1.0, "IS-x"),
    (profit, tax, "presentation", None, "IS-x"),
    (profit, tax, "calculation", -1.0, "IS-x"),
    # A row that added into nothing now adds into its total.
    (profit, loose, "presentation", None, "IS-x"),
    (profit, loose, "calculation", 1.0, "IS-x"),
    # Another network is not this chain's.
    (net, tax, "presentation", None, "IS-y"),
  ]
  assert moved[3]["@id"] == "_:filer-pres-is-x-ProfitLoss-IncomeTaxExpenseBenefit"
  assert chain_totals(moved, chains) == moved


def test_a_real_estate_trust_adds_up_through_income_before_tax():
  totals = read_style("ReitFiler").totals["income"]
  profit = dict(totals["rs-gaap:ProfitLoss"])
  assert profit[PRETAX] == 1.0
  assert profit["rs-gaap:IncomeTaxExpenseBenefit"] == -1.0
  # Operating income is a part of income before tax, and of nothing above it.
  assert "rs-gaap:OperatingIncomeLoss" not in profit
  assert dict(totals[PRETAX])["rs-gaap:OperatingIncomeLoss"] == 1.0
  # Operating expenses are inside costs and expenses, and hold the named costs.
  costs = dict(totals["rs-gaap:CostsAndExpenses"])
  assert costs["rs-gaap:OperatingExpenses"] == 1.0
  assert "rs-gaap:GeneralAndAdministrativeExpense" not in costs
  operating = dict(totals["rs-gaap:OperatingExpenses"])
  assert operating["rs-gaap:GeneralAndAdministrativeExpense"] == 1.0
  assert "rs-gaap:OperatingExpenses" not in dict(totals["rs-gaap:OperatingIncomeLoss"])


def test_rows_added_into_an_outer_total_move_under_the_inner_one():
  role = "https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-filer-styles/"

  def arcs(up, down, weight):
    ends = {"from": {"@id": f"rs-gaap:{up}"}, "to": {"@id": f"rs-gaap:{down}"}}
    return [
      {
        "@id": f"_:filer-pres-is-x-{up}-{down}",
        "@type": "rs:Association",
        "associationType": "presentation",
        "role": role + "IS-x",
      }
      | ends,
      {
        "@id": f"_:filer-calc-is-x-{up}-{down}",
        "@type": "rs:Association",
        "associationType": "calculation",
        "role": role + "calc/IS-x",
        "weight": weight,
      }
      | ends,
    ]

  nodes = [
    *arcs("Outer", "Inner", 1.0),
    *arcs("Outer", "Cost", -1.0),
    *arcs("Outer", "Kept", 1.0),
    *arcs("Outer", "OuterNotSeparatelyReported", 1.0),
    *arcs("Inner", "Other", 1.0),
  ]
  within = {"IS-x": {"Outer": ("Inner", ("Kept",))}}
  moved = chain_totals(nodes, {}, within)
  assert [
    (n["from"]["@id"][8:], n["to"]["@id"][8:], n.get("weight"))
    for n in moved
    if n["associationType"] == "calculation"
  ] == [
    ("Outer", "Inner", 1.0),
    ("Inner", "Cost", -1.0),
    ("Outer", "Kept", 1.0),
    ("Outer", "OuterNotSeparatelyReported", 1.0),
    ("Inner", "Other", 1.0),
  ]
  assert [n["@id"] for n in moved][2:4] == [
    "_:filer-pres-is-x-Inner-Cost",
    "_:filer-calc-is-x-Inner-Cost",
  ]
  assert chain_totals(moved, {}, within) == moved


@pytest.mark.parametrize("name", ["BankFiler", "InsurerFiler", "ReitFiler"])
def test_shareholders_equity_is_inside_equity_with_the_minority_share(name):
  totals = read_style(name).totals["balance"]
  whole = (
    "rs-gaap:StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"
  )
  assert dict(totals[whole])["rs-gaap:StockholdersEquity"] == 1.0
  both = dict(totals["rs-gaap:LiabilitiesAndStockholdersEquity"])
  assert both[whole] == 1.0
  assert "rs-gaap:StockholdersEquity" not in both


def test_the_shipped_styles_hold_each_total_on_one_row():
  nodes = json.loads(OUT.read_text())["@graph"]
  assert merge_totals(nodes) == nodes


def test_an_insurer_total_of_expenses_is_one_row_under_three_names():
  insurer = read_style("InsurerFiler")
  row = "rs-gaap:BenefitsLossesAndExpenses"
  assert row in insurer.rows["income"]
  for name in ("rs-gaap:OperatingExpenses", "rs-gaap:CostsAndExpenses"):
    assert name not in insurer.rows["income"]
    assert insurer.options[("income", name)] == row
    assert insurer.row_for(name.replace("rs-gaap", "us-gaap"), "income")[0] == row
  # A real estate trust keeps both: there one is inside the other.
  assert "rs-gaap:OperatingExpenses" in read_style("ReitFiler").rows["income"]


def test_a_total_under_a_second_name_is_merged_into_its_row():
  role = "https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-filer-styles/"

  def arcs(up, down, weight=1.0):
    ends = {"from": {"@id": f"rs-gaap:{up}"}, "to": {"@id": f"rs-gaap:{down}"}}
    base = {"@type": "rs:Association"} | ends
    return [
      base
      | {
        "@id": f"_:filer-pres-is-x-{up}-{down}",
        "associationType": "presentation",
        "role": role + "IS-x",
      },
      base
      | {
        "@id": f"_:filer-calc-is-x-{up}-{down}",
        "associationType": "calculation",
        "role": role + "calc/IS-x",
        "weight": weight,
      },
    ]

  nodes = [
    *arcs("Top", "Row"),
    *arcs("Top", "Name", -1.0),
    *arcs("Row", "Shared"),
    *arcs("Name", "Shared"),
    *arcs("Name", "Part"),
    *arcs("Name", "NameNotSeparatelyReported"),
  ]
  merged = merge_totals(nodes, {"IS-x": {"Name": "Row"}})
  assert [
    (n["from"]["@id"][8:], n["to"]["@id"][8:], n["associationType"]) for n in merged
  ] == [
    ("Top", "Row", "presentation"),
    ("Top", "Row", "calculation"),
    ("Row", "Shared", "presentation"),
    ("Row", "Shared", "calculation"),
    ("Row", "Part", "presentation"),
    ("Row", "Part", "calculation"),
    ("Row", "Name", "definition"),
  ]
  assert merged[4]["@id"] == "_:filer-pres-is-x-Row-Part"
  assert merged[-1]["arcrole"].endswith("/placement-option")
  assert merge_totals(merged, {"IS-x": {"Name": "Row"}}) == merged
