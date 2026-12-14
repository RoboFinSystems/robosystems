"""Shape tests for the rs-gaap calculation structures.

The calc package collapses to THREE per-statement calculation structures
(Balance Sheet / Income Statement / Cash Flow), one per statement, mirroring
the presentation layer. Each arc carries the per-statement ``role``; an
individual roll-up equation is isolated by its parent ``from_qname``. The calc
DAG itself (from/to/weight) is unchanged from the prior per-equation layout —
only the structure grouping and the arc roles differ. All parents and children
are rs-gaap concepts; FAC is out of the reporting layer entirely.
"""

from __future__ import annotations

import pytest

from robosystems.operations.roboledger.reports.fact_grid import (
  cash_effect_wording,
)
from robosystems.taxonomy import load_taxonomy_package
from robosystems.taxonomy.discovery import framework_root
from robosystems.taxonomy.model import TaxonomyPackage

_PACKAGES = framework_root("rs-gaap") / "packages"
_ROLE_BASE = "https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-calculations/"


@pytest.fixture(scope="module")
def calculations() -> TaxonomyPackage:
  return load_taxonomy_package(
    _PACKAGES / "rs-gaap-calculations" / "v1" / "taxonomy.jsonld"
  )


def _equation(
  pkg: TaxonomyPackage, statement: str, parent_qname: str
) -> dict[str, float | None]:
  """The children (``to_qname`` → ``weight``) of one roll-up equation: arcs
  under the per-statement ``role`` whose parent is ``parent_qname``."""
  role = _ROLE_BASE + statement
  return {
    a.to_qname: a.weight
    for a in pkg.associations
    if a.role == role and a.from_qname == parent_qname
  }


class TestStatementStructures:
  """The package exposes exactly the three per-statement calc structures —
  one Network per statement, mirroring the presentation layer (the prior
  per-equation structures were collapsed into these)."""

  EXPECTED = {
    "rs-gaap — Balance Sheet calculation": "balance_sheet",
    "rs-gaap — Income Statement calculation": "income_statement",
    "rs-gaap — Cash Flow Statement calculation": "cash_flow_statement",
  }

  def test_exactly_three_statement_structures(
    self, calculations: TaxonomyPackage
  ) -> None:
    assert {s.name for s in calculations.structures} == set(self.EXPECTED)

  def test_block_type_is_the_statement_type(
    self, calculations: TaxonomyPackage
  ) -> None:
    by_name = {s.name: s for s in calculations.structures}
    for name, block_type in self.EXPECTED.items():
      assert by_name[name].block_type == block_type

  def test_arithmetic_pattern(self, calculations: TaxonomyPackage) -> None:
    for s in calculations.structures:
      assert s.concept_arrangement == "arithmetic"


class TestBalanceSheetCalcs:
  STATEMENT = "BalanceSheet"

  def test_top_level_identity_uses_rs_gaap_subhubs(
    self, calculations: TaxonomyPackage
  ) -> None:
    """rs-gaap:Assets = rs-gaap:AssetsCurrent + rs-gaap:AssetsNoncurrent —
    parent and children are all rs-gaap concepts."""
    assert _equation(calculations, self.STATEMENT, "rs-gaap:Assets") == {
      "rs-gaap:AssetsCurrent": 1.0,
      "rs-gaap:AssetsNoncurrent": 1.0,
    }

  def test_balance_sheet_identity(self, calculations: TaxonomyPackage) -> None:
    """rs-gaap:LiabilitiesAndStockholdersEquity = Liabilities + StockholdersEquity
    + MinorityInterest — the outside owners' share sits beside the parent's
    equity, not inside it."""
    assert _equation(
      calculations, self.STATEMENT, "rs-gaap:LiabilitiesAndStockholdersEquity"
    ) == {
      "rs-gaap:Liabilities": 1.0,
      "rs-gaap:StockholdersEquity": 1.0,
      "rs-gaap:MinorityInterest": 1.0,
    }

  def test_equity_has_treasury_with_negative_weight(
    self, calculations: TaxonomyPackage
  ) -> None:
    """TreasuryStock is a contra-equity account — must roll up with weight=-1."""
    equity = _equation(calculations, self.STATEMENT, "rs-gaap:StockholdersEquity")
    assert equity.get("rs-gaap:TreasuryStockValue") == -1.0


class TestCashFlowCalcs:
  STATEMENT = "CashFlowStatement"

  def test_net_change_sums_three_subactivities_and_exchange(
    self, calculations: TaxonomyPackage
  ) -> None:
    """CashAndCashEquivalentsPeriodIncreaseDecrease = Op + Inv + Fin + Exchange,
    all rs-gaap concepts."""
    assert _equation(
      calculations,
      self.STATEMENT,
      "rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect",
    ) == {
      "rs-gaap:NetCashProvidedByUsedInOperatingActivities": 1.0,
      "rs-gaap:NetCashProvidedByUsedInInvestingActivities": 1.0,
      "rs-gaap:NetCashProvidedByUsedInFinancingActivities": 1.0,
      "rs-gaap:EffectOfExchangeRateOnCashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents": 1.0,
    }


class TestIncomeStatementCalcs:
  STATEMENT = "IncomeStatement"

  def test_gross_profit_subtracts_cost_of_revenue(
    self, calculations: TaxonomyPackage
  ) -> None:
    assert _equation(calculations, self.STATEMENT, "rs-gaap:GrossProfit") == {
      "rs-gaap:Revenues": 1.0,
      "rs-gaap:CostOfRevenue": -1.0,
    }

  def test_operating_income_subtracts_opex(self, calculations: TaxonomyPackage) -> None:
    assert _equation(calculations, self.STATEMENT, "rs-gaap:OperatingIncomeLoss") == {
      "rs-gaap:GrossProfit": 1.0,
      "rs-gaap:OperatingExpenses": -1.0,
    }

  def test_net_income_sums_continuing_and_discontinued(
    self, calculations: TaxonomyPackage
  ) -> None:
    """Net income attributable to the parent: continuing + discontinued,
    less the share attributable to noncontrolling interests."""
    assert _equation(calculations, self.STATEMENT, "rs-gaap:NetIncomeLoss") == {
      "rs-gaap:IncomeLossFromContinuingOperations": 1.0,
      "rs-gaap:IncomeLossFromDiscontinuedOperationsNetOfTax": 1.0,
      "rs-gaap:NetIncomeLossAttributableToNoncontrollingInterest": -1.0,
    }


class TestEquityMethodRows:
  """The associate's investment and its share of income (migration 0052):
  an asset leaf beside the investment in subsidiaries, a nonoperating income
  leaf, and on the cash flow the income removed as non-cash while the
  investment's purchase and sale are investing flows."""

  def test_the_investment_is_a_noncurrent_asset(
    self, calculations: TaxonomyPackage
  ) -> None:
    equation = _equation(calculations, "BalanceSheet", "rs-gaap:AssetsNoncurrent")
    assert equation["rs-gaap:EquityMethodInvestments"] == 1.0
    assert (
      equation["rs-gaap:InvestmentsInAffiliatesSubsidiariesAssociatesAndJointVentures"]
      == 1.0
    )

  def test_the_share_of_income_is_nonoperating(
    self, calculations: TaxonomyPackage
  ) -> None:
    equation = _equation(
      calculations, "IncomeStatement", "rs-gaap:NonoperatingIncomeExpense"
    )
    assert equation["rs-gaap:IncomeLossFromEquityMethodInvestments"] == 1.0

  def test_the_cash_flow_removes_the_income_and_shows_the_flows(
    self, calculations: TaxonomyPackage
  ) -> None:
    operating = _equation(
      calculations,
      "CashFlowStatement",
      "rs-gaap:NetCashProvidedByUsedInOperatingActivities",
    )
    assert operating["rs-gaap:IncomeLossFromEquityMethodInvestments"] == -1.0
    # A distribution is a return on the investment (migration 0068).
    assert operating["rs-gaap:EquityMethodInvestmentDividendsOrDistributions"] == 1.0
    investing = _equation(
      calculations,
      "CashFlowStatement",
      "rs-gaap:NetCashProvidedByUsedInInvestingActivities",
    )
    # The payment is stated, positive, and subtracted.
    assert investing["rs-gaap:PaymentsToAcquireEquityMethodInvestments"] == -1.0
    assert investing["rs-gaap:ProceedsFromSaleOfEquityMethodInvestments"] == 1.0
    assert (
      investing[
        "rs-gaap:ProceedsFromEquityMethodInvestmentDividendsOrDistributionsReturnOfCapital"
      ]
      == 1.0
    )

  def test_cash_received_on_the_investment_defaults_to_a_distribution(
    self, calculations: TaxonomyPackage
  ) -> None:
    """The investment's default rows: a payment is a purchase, a receipt a
    distribution, operating. A sale or a return of capital is tagged."""
    defaults = {
      (a.from_qname, a.weight)
      for a in calculations.associations
      if a.association_type == "derivation"
      and a.to_qname == "rs-gaap:EquityMethodInvestments"
    }
    assert defaults == {
      ("rs-gaap:PaymentsToAcquireEquityMethodInvestments", -1.0),
      ("rs-gaap:EquityMethodInvestmentDividendsOrDistributions", 1.0),
    }


class TestSubsidiarySaleGain:
  """The gain on selling a member's shares (migration 0066) has its own
  nonoperating row beside the disposal gain, which us-gaap narrowed to
  property, plant and equipment, and the cash flow removes it as non-cash."""

  def test_the_gain_is_nonoperating(self, calculations: TaxonomyPackage) -> None:
    equation = _equation(
      calculations, "IncomeStatement", "rs-gaap:NonoperatingIncomeExpense"
    )
    assert equation["rs-gaap:GainOrLossOnSaleOfStockInSubsidiary"] == 1.0
    assert equation["rs-gaap:GainLossOnSaleOfPropertyPlantEquipment"] == 1.0

  def test_the_cash_flow_removes_the_gain(self, calculations: TaxonomyPackage) -> None:
    operating = _equation(
      calculations,
      "CashFlowStatement",
      "rs-gaap:NetCashProvidedByUsedInOperatingActivities",
    )
    assert operating["rs-gaap:GainOrLossOnSaleOfStockInSubsidiary"] == -1.0


class TestCashEffectRows:
  """A change row states the change in its balance, as the concept names it
  and as filers tag it: a rise in receivables is a positive fact. Operating
  cash subtracts a change in an asset and adds a change in a liability, and a
  subtracted row is worded "(Increase) Decrease" for its cash effect."""

  def _operating(self, pkg: TaxonomyPackage) -> dict[str, float | None]:
    return _equation(
      pkg, "CashFlowStatement", "rs-gaap:NetCashProvidedByUsedInOperatingActivities"
    )

  def test_a_change_row_states_the_change_in_its_balance(
    self, calculations: TaxonomyPackage
  ) -> None:
    derived = [
      a
      for a in calculations.associations
      if a.association_type == "derivation"
      and a.role == _ROLE_BASE + "CashFlowStatement"
      and a.from_qname.startswith("rs-gaap:IncreaseDecreaseIn")
    ]
    assert derived
    assert {a.weight for a in derived} == {1.0}

  def test_operating_cash_subtracts_an_assets_change_and_adds_a_liabilitys(
    self, calculations: TaxonomyPackage
  ) -> None:
    library = load_taxonomy_package(_PACKAGES / "rs-gaap" / "v1" / "taxonomy.jsonld")
    balance = {e.qname: e.balance_type for e in library.elements}
    operating = self._operating(calculations)
    checked = 0
    for arc in calculations.associations:
      if (
        arc.association_type == "derivation"
        and arc.role == _ROLE_BASE + "CashFlowStatement"
        and arc.from_qname.startswith("rs-gaap:IncreaseDecreaseIn")
        and arc.from_qname in operating
      ):
        expected = -1.0 if balance[arc.to_qname] == "debit" else 1.0
        assert operating[arc.from_qname] == expected, arc.from_qname
        checked += 1
    assert checked >= 10

  def test_the_reconciling_leaf_is_a_change_in_operating_capital(
    self, calculations: TaxonomyPackage
  ) -> None:
    """Net operating capital rises as cash goes out, so it is subtracted too."""
    operating = self._operating(calculations)
    assert operating["rs-gaap:IncreaseDecreaseInOtherOperatingCapitalNet"] == -1.0

  def test_every_row_worded_for_cash_has_a_pair_to_swap(
    self, calculations: TaxonomyPackage
  ) -> None:
    """A library label the wording does not recognise would read backwards."""
    library = load_taxonomy_package(_PACKAGES / "rs-gaap" / "v1" / "taxonomy.jsonld")
    labels = {e.qname: e.name for e in library.elements}
    subtracted = {
      a.to_qname
      for a in calculations.associations
      if a.role == _ROLE_BASE + "CashFlowStatement"
      and a.association_type == "calculation"
      and a.from_qname == "rs-gaap:NetCashProvidedByUsedInOperatingActivities"
      and a.weight == -1.0
    }
    rows = subtracted
    assert len(rows) == 12
    unchanged = {q for q in rows if cash_effect_wording(labels[q]) == labels[q]}
    assert unchanged == set()


class TestGrossFlowRows:
  """A gross investing or financing flow states the flow, as the concept names
  it and as filers tag it: a 40,000 purchase of equipment is a positive
  ``PaymentsToAcquirePropertyPlantAndEquipment``. Its section subtracts a
  payment (a credit-balance concept) and adds proceeds (a debit-balance one),
  and a subtracted row is shown at its cash effect."""

  SECTIONS = (
    "rs-gaap:NetCashProvidedByUsedInInvestingActivities",
    "rs-gaap:NetCashProvidedByUsedInFinancingActivities",
  )

  def _children(self, calculations: TaxonomyPackage) -> dict[str, float | None]:
    children: dict[str, float | None] = {}
    for section in self.SECTIONS:
      children.update(_equation(calculations, "CashFlowStatement", section))
    return children

  def test_a_section_subtracts_a_payment_and_adds_proceeds(
    self, calculations: TaxonomyPackage
  ) -> None:
    library = load_taxonomy_package(_PACKAGES / "rs-gaap" / "v1" / "taxonomy.jsonld")
    balance = {e.qname: e.balance_type for e in library.elements}
    children = self._children(calculations)
    payments = {q for q in children if balance[q] == "credit"}
    assert len(payments) == 23
    wrong = {
      q: w
      for q, w in children.items()
      if w != (-1.0 if balance[q] == "credit" else 1.0)
    }
    assert wrong == {}
