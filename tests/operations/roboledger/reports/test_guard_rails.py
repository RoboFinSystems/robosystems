"""Tests for guard rails — structural and semantic validation."""

from __future__ import annotations

from robosystems.operations.roboledger.reports.facts import (
  FactRow,
)
from robosystems.operations.roboledger.reports.guard_rails import validate_report


def _row(
  name: str,
  value: float,
  classification: str = "revenue",
  is_subtotal: bool = False,
  depth: int = 0,
  qname: str = "",
  prior: float | None = None,
  balance_type: str | None = None,
) -> FactRow:
  vals = [value]
  if prior is not None:
    vals.append(prior)
  # IS reconciliation keys on balance_type, not classification, so callers
  # can model gains/losses (credit/debit-nature items whose classification
  # isn't revenue/expense) by overriding balance_type explicitly.
  resolved_balance = balance_type or (
    "credit" if classification in ("revenue", "liability", "equity") else "debit"
  )
  return FactRow(
    element_id=f"elem_{name.lower().replace(' ', '_')}",
    element_qname=qname or f"us-gaap:{name.replace(' ', '')}",
    element_name=name,
    classification=classification,
    balance_type=resolved_balance,
    values=vals,
    is_subtotal=is_subtotal,
    depth=depth,
  )


class TestIncomeStatementValidation:
  def test_valid_income_statement(self):
    # As the renderer lays them out: each total after its lines.
    rows = [
      _row("Revenue", 1000.0, depth=1, qname="us-gaap:Revenues"),
      _row("Revenues", 1000.0, is_subtotal=True, depth=0),
      _row(
        "Cost of Revenue",
        300.0,
        classification="expense",
        depth=1,
        qname="us-gaap:CostOfRevenue",
      ),
      _row("R&D", 200.0, classification="expense", depth=2),
      _row("SG&A", 200.0, classification="expense", depth=2),
      _row(
        "Operating Expenses", 400.0, classification="expense", is_subtotal=True, depth=1
      ),
      _row("Expenses", 700.0, classification="expense", is_subtotal=True, depth=0),
      _row("Net Income", 300.0, depth=0, qname="us-gaap:NetIncomeLoss"),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is True
    assert len(result.failures) == 0

  def test_a_company_with_no_revenue_yet_reconciles_on_its_expenses(self):
    """A pre-revenue month is a fact about the company. Its net income is its
    expenses, and a wrong one still fails."""
    rows = [
      _row("SG&A", 500.0, classification="expense", depth=1),
      _row("Expenses", 500.0, classification="expense", is_subtotal=True, depth=0),
      _row(
        "Net Income",
        -500.0,
        classification="",
        qname="rs-gaap:NetIncomeLoss",
        is_subtotal=True,
        depth=0,
      ),
    ]
    assert validate_report("income_statement", rows).passed is True

    rows[-1] = _row(
      "Net Income",
      -400.0,
      classification="",
      qname="rs-gaap:NetIncomeLoss",
      is_subtotal=True,
      depth=0,
    )
    result = validate_report("income_statement", rows)
    assert result.passed is False
    assert any("Net Income mismatch" in f for f in result.failures)

  def test_a_concept_with_accounts_under_it_counts_once(self):
    """A chart's own accounts render under the concept they map to. The concept
    is not flagged a subtotal, and it must not count beside them."""
    rows = [
      _row("Subscription", 128000.0, classification="revenue", depth=3),
      _row("Services", 10000.0, classification="revenue", depth=3),
      _row("Revenue from Contracts", 138000.0, classification="revenue", depth=2),
      _row("Revenues", 138000.0, classification="revenue", is_subtotal=True, depth=1),
      _row("G&A", 246389.0, classification="expense", depth=2),
      _row(
        "Net Income",
        -108389.0,
        classification="",
        qname="rs-gaap:NetIncomeLoss",
        is_subtotal=True,
        depth=0,
      ),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is True, result.failures

  def test_the_line_after_accounts_that_netted_to_zero_still_counts(self):
    """Their concept nets to zero and leaves no row, so interest follows rows
    deeper than itself without summing them."""
    rows = [
      _row("Revenue", 1000.0, classification="revenue", depth=0),
      _row("Software", 300.0, classification="expense", depth=1),
      _row("Software Credits", -300.0, classification="expense", depth=1),
      _row("Interest", 50.0, classification="expense", depth=0),
      _row(
        "Net Income",
        950.0,
        classification="",
        qname="rs-gaap:NetIncomeLoss",
        is_subtotal=True,
        depth=0,
      ),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is True, result.failures

  def test_a_concept_counts_what_its_accounts_do_not_cover(self):
    """One account maps to the concept itself and another sits under it."""
    rows = [
      _row("Subscription", 600.0, classification="revenue", depth=1),
      _row("Revenue", 1000.0, classification="revenue", depth=0),
      _row(
        "Net Income",
        1000.0,
        classification="",
        qname="rs-gaap:NetIncomeLoss",
        is_subtotal=True,
        depth=0,
      ),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is True, result.failures

  def test_a_real_mismatch_after_a_concept_with_accounts_still_fails(self):
    rows = [
      _row("Subscription", 1000.0, classification="revenue", depth=1),
      _row("Revenue", 1000.0, classification="revenue", depth=0),
      _row("G&A", 400.0, classification="expense", depth=0),
      _row(
        "Net Income",
        700.0,
        classification="",
        qname="rs-gaap:NetIncomeLoss",
        is_subtotal=True,
        depth=0,
      ),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is False
    assert "Net Income mismatch" in result.failures[0]

  def test_a_window_with_no_activity_is_not_checked_and_not_failed(self):
    rows = [
      _row("Assets", 0.0, classification="asset", is_subtotal=True, depth=0),
      _row("Equity", 0.0, classification="equity", is_subtotal=True, depth=0),
    ]
    for block in ("balance_sheet", "income_statement"):
      result = validate_report(block, rows)
      assert result.status == "inconclusive"
      assert result.failures == []
      assert validate_report(block, []).status == "inconclusive"

  def test_missing_net_income_emits_implied_warning(self):
    """No NetIncome row but revenue + expense both present — the
    validator surfaces the implied NI as an informational warning rather
    than failing (multi-step structures often end at 'Income from
    Continuing Operations' without an explicit NetIncome line)."""
    rows = [
      _row("Revenues", 1000.0, is_subtotal=True, depth=0),
      _row("Revenue", 1000.0, depth=1, qname="us-gaap:Revenues"),
      _row("Expenses", 600.0, classification="expense", is_subtotal=True, depth=0),
      _row("SG&A", 600.0, classification="expense", depth=1),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is True
    assert any("implied NI" in w for w in result.warnings)


class TestIncomeStatementStructuralValidation:
  """Cover the Net Income = Revenue - Expenses check, which the prior
  IS validator was missing entirely."""

  def test_net_income_matches_revenue_minus_expenses_passes(self):
    rows = [
      _row("Revenues", 200.0, classification="revenue", is_subtotal=True, depth=1),
      _row("Expenses", 120.0, classification="expense", is_subtotal=True, depth=1),
      _row(
        "Net Income",
        80.0,
        classification="",
        qname="us-gaap:NetIncomeLoss",
        is_subtotal=True,
        depth=1,
      ),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is True, f"Failures: {result.failures}"
    assert "net_income_equation" in result.checks

  def test_multistep_with_nonoperating_gain_and_loss_leaves_passes(self):
    """The motivating case for the natural-balance refactor: a multi-step
    statement with nonoperating items (a gain and interest expense) below
    operating income. Summing leaves by balance_type captures these; the
    prior single-step Revenue - Expenses identity dropped them and failed
    spuriously. NI = 1000 - 400 - 300 + 50 - 20 = 330."""
    rows = [
      _row("Revenue", 1000.0, classification="revenue", depth=2),
      _row("Cost of Revenue", 400.0, classification="expense", depth=2),
      _row("SG&A", 300.0, classification="expense", depth=2),
      # Nonoperating gain — credit-nature but not classified 'revenue'.
      _row(
        "Gain on Sale of Asset",
        50.0,
        classification="gain",
        balance_type="credit",
        depth=2,
      ),
      # Nonoperating debit-nature item below operating income.
      _row("Interest Expense", 20.0, classification="expense", depth=2),
      _row(
        "Net Income",
        330.0,
        classification="",
        qname="us-gaap:NetIncomeLoss",
        is_subtotal=True,
        depth=0,
      ),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is True, f"Failures: {result.failures}"
    assert "net_income_equation" in result.checks
    assert len(result.failures) == 0

  @staticmethod
  def _totals_only(net_income: float) -> list[FactRow]:
    """A received multi-step statement that states only totals: every line
    is a total in the library, and none has a line under it here."""

    def total(name: str, value: float, classification: str, balance: str):
      return _row(
        name,
        value,
        classification=classification,
        balance_type=balance,
        is_subtotal=True,
        depth=1,
      )

    return [
      total("Revenues", 385.0, "revenue", "credit"),
      total("Cost of Revenue", 240.0, "expense", "debit"),
      total("Gross Profit", 145.0, "metric", "credit"),
      total("Operating Expenses", 410.0, "expense", "debit"),
      total("Operating Income Loss", -265.0, "metric", "credit"),
      _row(
        "Net Income",
        net_income,
        classification="metric",
        balance_type="credit",
        qname="us-gaap:NetIncomeLoss",
        is_subtotal=True,
        depth=1,
      ),
    ]

  def test_a_statement_of_totals_counts_every_cost_line(self):
    """Each total with nothing under it is the whole of its line: cost of
    revenue counts beside operating expenses, and the computed lines
    (gross profit, operating income) are not counted again."""
    result = validate_report("income_statement", self._totals_only(-265.0))
    assert result.passed is True, f"Failures: {result.failures}"

  def test_a_statement_of_totals_with_a_wrong_net_income_fails(self):
    result = validate_report("income_statement", self._totals_only(-25.0))
    assert result.passed is False
    assert any("Net Income mismatch" in f for f in result.failures)

  def test_a_revenue_total_beside_an_expense_line_counts_both(self):
    rows = [
      _row("Revenues", 250.0, classification="revenue", is_subtotal=True, depth=1),
      _row("Costs and Expenses", 200.0, classification="expense", depth=1),
      _row(
        "Net Income",
        50.0,
        classification="metric",
        balance_type="credit",
        qname="us-gaap:NetIncomeLoss",
        is_subtotal=True,
        depth=1,
      ),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is True, f"Failures: {result.failures}"

  @staticmethod
  def _total_beside_its_lines(
    lines: dict[str, float], total: float | None, net_income: float
  ) -> list[FactRow]:
    """The usual filing layout: costs, then their total, all at one depth,
    tied by a calculation and not by indentation."""
    cost_rows = [
      _row(name, value, classification="expense", depth=1)
      for name, value in lines.items()
    ]
    costs = _row(
      "Costs and Expenses", 0.0, classification="expense", is_subtotal=True, depth=1
    )
    costs.values = [total]
    costs.summands = tuple(
      (f"elem_{name.lower().replace(' ', '_')}", 1.0)
      for name in ("Cost of Revenue", "Research and Development", "Selling General")
    )
    return [
      _row("Revenues", 940.0, classification="revenue", depth=1),
      *cost_rows,
      costs,
      _row(
        "Net Income",
        net_income,
        classification="metric",
        balance_type="credit",
        qname="us-gaap:NetIncomeLoss",
        is_subtotal=True,
        depth=1,
      ),
    ]

  _COST_LINES = {
    "Cost of Revenue": 300.0,
    "Research and Development": 250.0,
    "Selling General": 150.0,
  }

  def test_total_beside_its_lines_passes_net_income_check(self):
    """A total that is the last sibling of its lines is those lines again:
    it adds nothing to net income when they foot."""
    rows = self._total_beside_its_lines(self._COST_LINES, 700.0, 240.0)
    result = validate_report("income_statement", rows)
    assert result.passed is True, f"Failures: {result.failures}"

  def test_total_beside_its_lines_with_a_wrong_net_income_fails(self):
    rows = self._total_beside_its_lines(self._COST_LINES, 700.0, 300.0)
    result = validate_report("income_statement", rows)
    assert result.passed is False
    assert any("Net Income mismatch" in f for f in result.failures)

  def test_total_beside_its_lines_counts_what_they_leave_unstated(self):
    """Two of three lines stated: the total carries the third."""
    lines = {"Cost of Revenue": 300.0, "Research and Development": 250.0}
    rows = self._total_beside_its_lines(lines, 700.0, 240.0)
    result = validate_report("income_statement", rows)
    assert result.passed is True, f"Failures: {result.failures}"

  def test_lines_beside_a_total_the_report_does_not_state_count_once(self):
    rows = self._total_beside_its_lines(self._COST_LINES, None, 240.0)
    result = validate_report("income_statement", rows)
    assert result.passed is True, f"Failures: {result.failures}"

  def test_total_over_its_lines_is_not_reduced_twice_by_its_calculation(self):
    """The library layout: lines under their total, and the calculation
    names the same lines. Each is taken off the total once."""
    costs = _row(
      "Costs and Expenses", 700.0, classification="expense", is_subtotal=True, depth=1
    )
    costs.summands = (
      ("elem_cost_of_revenue", 1.0),
      ("elem_selling_general", 1.0),
    )
    rows = [
      _row("Revenues", 940.0, classification="revenue", depth=1),
      _row("Cost of Revenue", 300.0, classification="expense", depth=2),
      # Stated lines cover 550 of the 700: the total carries the other 150.
      _row("Selling General", 250.0, classification="expense", depth=2),
      costs,
      self._net_income(240.0),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is True, f"Failures: {result.failures}"

  def test_a_line_its_total_subtracts_is_taken_off_at_its_weight(self):
    """Net revenue beside gross sales and the returns it subtracts: the
    calculation's -1 on returns is what makes the total add nothing."""
    revenues = _row(
      "Revenues", 900.0, classification="revenue", is_subtotal=True, depth=1
    )
    revenues.summands = (("elem_gross_sales", 1.0), ("elem_sales_returns", -1.0))
    rows = [
      _row("Gross Sales", 1000.0, classification="revenue", depth=1),
      _row("Sales Returns", 100.0, classification="expense", depth=1),
      revenues,
      _row("Cost of Revenue", 660.0, classification="expense", depth=1),
      self._net_income(240.0),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is True, f"Failures: {result.failures}"

  def test_an_unstated_total_beside_its_lines_keeps_their_weights(self):
    """Costs and expenses sums a net cost of revenue the report does not
    state, which itself subtracts a rebate: the rebate comes off at -1."""
    net_cost = _row(
      "Net Cost of Revenue", 0.0, classification="expense", is_subtotal=True, depth=1
    )
    net_cost.values = [None]
    net_cost.summands = (("elem_cost_of_revenue", 1.0), ("elem_rebates", -1.0))
    costs = _row(
      "Costs and Expenses", 700.0, classification="expense", is_subtotal=True, depth=1
    )
    costs.summands = (
      ("elem_net_cost_of_revenue", 1.0),
      ("elem_operating_expenses", 1.0),
    )
    rows = [
      _row("Revenues", 940.0, classification="revenue", depth=1),
      _row("Cost of Revenue", 400.0, classification="expense", depth=1),
      _row("Rebates", 100.0, classification="revenue", depth=1),
      net_cost,
      _row("Operating Expenses", 400.0, classification="expense", depth=1),
      costs,
      self._net_income(240.0),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is True, f"Failures: {result.failures}"

  def test_a_total_beside_a_total_beside_its_lines(self):
    """Costs and expenses sums cost of revenue and operating expenses, and
    operating expenses sums its own two lines, every row at one depth."""
    operating = _row(
      "Operating Expenses", 400.0, classification="expense", is_subtotal=True, depth=1
    )
    operating.summands = (
      ("elem_research_and_development", 1.0),
      ("elem_selling_general", 1.0),
    )
    costs = _row(
      "Costs and Expenses", 700.0, classification="expense", is_subtotal=True, depth=1
    )
    costs.summands = (
      ("elem_cost_of_revenue", 1.0),
      ("elem_operating_expenses", 1.0),
    )
    rows = [
      _row("Revenues", 940.0, classification="revenue", depth=1),
      _row("Cost of Revenue", 300.0, classification="expense", depth=1),
      _row("Research and Development", 250.0, classification="expense", depth=1),
      _row("Selling General", 150.0, classification="expense", depth=1),
      operating,
      costs,
      self._net_income(240.0),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is True, f"Failures: {result.failures}"

  @staticmethod
  def _net_income(value: float | list[float]) -> FactRow:
    row = _row(
      "Net Income",
      0.0,
      classification="metric",
      balance_type="credit",
      qname="us-gaap:NetIncomeLoss",
      is_subtotal=True,
      depth=1,
    )
    row.values = value if isinstance(value, list) else [value]
    return row

  @staticmethod
  def _total(name: str, value, classification: str, depth: int = 1) -> FactRow:
    row = _row(name, 0.0, classification=classification, is_subtotal=True, depth=depth)
    row.values = value if isinstance(value, list) else [value]
    return row

  def test_a_grouping_total_over_totals_counts_each_once(self):
    """Totals only, nested: cost of revenue and operating expenses under a
    costs-and-expenses total. Rows come children first."""
    rows = [
      self._total("Revenues", 1000.0, "revenue"),
      self._total("Cost of Revenue", 400.0, "expense", depth=2),
      self._total("Operating Expenses", 300.0, "expense", depth=2),
      self._total("Costs and Expenses", 700.0, "expense"),
      self._net_income(300.0),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is True, f"Failures: {result.failures}"

  def test_a_lone_total_before_the_next_totals_lines_counts_whole(self):
    """A deeper row after a total is the next total's line, never its own."""
    rows = [
      self._total("Revenues", 1000.0, "revenue"),
      _row("Cost of Goods Sold", 400.0, classification="expense", depth=2),
      self._total("Cost of Revenue", 400.0, "expense"),
      self._total("Gross Profit", 600.0, "metric"),
      self._net_income(600.0),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is True, f"Failures: {result.failures}"

  def test_a_total_is_read_per_column(self):
    """Its line is stated in the current year and not the prior: the prior
    year's total is the whole of it."""
    rows = [
      _row("Revenue From Contracts", 1000.0, prior=0.0, depth=2),
      self._total("Revenues", [1000.0, 900.0], "revenue"),
      self._total("Cost of Revenue", [400.0, 300.0], "expense"),
      self._net_income([600.0, 600.0]),
    ]
    result = validate_report(
      "income_statement", rows, period_labels=["Current", "Prior"]
    )
    assert result.passed is True, f"Failures: {result.failures}"

  def test_a_result_line_with_no_trait_is_not_counted_as_a_loss(self):
    rows = [
      self._total("Revenues", 1000.0, "revenue"),
      self._total("Cost of Revenue", 400.0, "expense"),
      _row(
        "Operating Income Loss",
        600.0,
        classification="",
        balance_type="credit",
        qname="rs-gaap:OperatingIncomeLoss",
        is_subtotal=True,
        depth=1,
      ),
      self._net_income(600.0),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is True, f"Failures: {result.failures}"

  def test_a_total_the_report_does_not_state_leaves_its_lines_to_count(self):
    """A received report states its expense lines and not the total over
    them: the null total is a heading, not a zero, so its lines count on
    their own rows, the total over it foots on them, and nothing is a zero
    section."""
    unstated = self._total("Costs And Expenses", 0.0, "expense")
    unstated.values = [None]
    rows = [
      self._total("Revenues", 1000.0, "revenue"),
      _row("Cost Of Revenue", 400.0, classification="expense", depth=2),
      _row("Selling Expense", 300.0, classification="expense", depth=2),
      unstated,
      self._net_income(300.0),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is True, f"Failures: {result.failures}"
    assert not [w for w in result.warnings if "zero balance" in w]

    rows[-1] = self._net_income(400.0)
    assert validate_report("income_statement", rows).passed is False

  def test_a_balance_sheet_reads_a_total_it_does_not_state_from_its_lines(self):
    equity = _row("Stockholders Equity", 0.0, classification="equity", is_subtotal=True)
    equity.values = [None]
    rows = [
      _row("Assets", 1000.0, classification="asset", is_subtotal=True),
      _row("Liabilities", 300.0, classification="liability", is_subtotal=True),
      _row("Members Equity", 700.0, classification="equity", depth=1),
      equity,
    ]
    result = validate_report("balance_sheet", rows)
    assert result.passed is True, f"Failures: {result.failures}"

  def test_a_net_income_short_of_an_expense_total_fails(self):
    rows = [
      self._total("Revenues", 1000.0, "revenue"),
      self._total("Cost of Revenue", 400.0, "expense"),
      self._total("Operating Expenses", 300.0, "expense"),
      self._net_income(600.0),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is False
    assert any("Net Income mismatch" in f for f in result.failures)

  def test_net_income_mismatch_fails(self):
    rows = [
      _row("Revenues", 200.0, classification="revenue", is_subtotal=True, depth=1),
      _row("Expenses", 120.0, classification="expense", is_subtotal=True, depth=1),
      # Reports 100 but math says 80 — mismatch.
      _row(
        "Net Income",
        100.0,
        classification="",
        qname="us-gaap:NetIncomeLoss",
        is_subtotal=True,
        depth=1,
      ),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is False
    assert any("Net Income mismatch" in f for f in result.failures)

  def test_missing_revenue_classification_is_inconclusive_not_silent_pass(self):
    """Regression: prior IS validator had NO structural check. With FAC
    elements having no classifications, it would just emit warnings and
    return passed=True. The new validator fails loudly so a missing-
    classification rendering can't read as green."""
    rows = [
      # Subtotal with no classification and no inferable qname.
      _row(
        "Container",
        100.0,
        classification="",
        qname="x:Container",
        is_subtotal=True,
        depth=0,
      ),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is False
    assert any("inconclusive" in f for f in result.failures)

  def test_no_net_income_row_emits_warning_not_failure(self):
    """Multi-step structures may end at 'Income from Continuing
    Operations' without an explicit NetIncome line. Validator should
    surface the implied NI as info (warning), not fail."""
    rows = [
      _row("Revenues", 200.0, classification="revenue", is_subtotal=True, depth=1),
      _row("Expenses", 120.0, classification="expense", is_subtotal=True, depth=1),
    ]
    result = validate_report("income_statement", rows)
    assert result.passed is True
    assert any("implied NI" in w for w in result.warnings)

  def test_classification_inferred_from_fac_qnames(self):
    rows = [
      # No FASB classifications — qname inference does the work.
      _row(
        "Revenues Roll Up",
        192_500.0,
        classification="",
        qname="fac:RevenuesRollUp",
        is_subtotal=True,
        depth=3,
      ),
      _row(
        "Costs and Expenses Roll Up",
        157_950.0,
        classification="",
        qname="fac:CostsAndExpensesRollUp",
        is_subtotal=True,
        depth=3,
      ),
    ]
    result = validate_report("income_statement", rows)
    # No NetIncome row — implied NI = 192500 - 157950 = 34550, warning only.
    assert result.passed is True, f"Failures: {result.failures}"
    assert any("34550" in w for w in result.warnings)


class TestBalanceSheetValidation:
  def test_balanced_sheet(self):
    rows = [
      _row("Assets", 1000.0, classification="asset", is_subtotal=True, depth=0),
      _row("Cash", 1000.0, classification="asset", depth=1),
      _row("Liabilities", 600.0, classification="liability", is_subtotal=True, depth=0),
      _row("AP", 600.0, classification="liability", depth=1),
      _row("Equity", 400.0, classification="equity", is_subtotal=True, depth=0),
      _row("Retained Earnings", 400.0, classification="equity", depth=1),
    ]
    result = validate_report("balance_sheet", rows)
    assert result.passed is True
    assert len(result.failures) == 0
    assert "accounting_equation" in result.checks

  def test_unbalanced_sheet(self):
    rows = [
      _row("Assets", 1000.0, classification="asset", is_subtotal=True, depth=0),
      _row("Cash", 1000.0, classification="asset", depth=1),
      _row("Liabilities", 500.0, classification="liability", is_subtotal=True, depth=0),
      _row("AP", 500.0, classification="liability", depth=1),
      _row("Equity", 300.0, classification="equity", is_subtotal=True, depth=0),
      _row("RE", 300.0, classification="equity", depth=1),
    ]
    result = validate_report("balance_sheet", rows)
    assert result.passed is False
    assert len(result.failures) == 1
    assert "does not balance" in result.failures[0]

  def test_an_all_zero_balance_sheet_is_not_checked_and_not_failed(self):
    rows = [
      _row("Assets", 0.0, classification="asset", is_subtotal=True, depth=0),
      _row("Liabilities", 0.0, classification="liability", is_subtotal=True, depth=0),
      _row("Equity", 0.0, classification="equity", is_subtotal=True, depth=0),
    ]
    result = validate_report("balance_sheet", rows)
    assert result.status == "inconclusive"
    assert result.failures == []

  def test_a_company_with_no_debts_balances(self):
    """No liability rows is a fact about the company, not a wiring gap."""
    rows = [
      _row("Assets", 43000.0, classification="asset", is_subtotal=True, depth=0),
      _row("Cash", 43000.0, classification="asset", depth=1),
      _row("Equity", 43000.0, classification="equity", is_subtotal=True, depth=0),
      _row("Members Equity", 43000.0, classification="equity", depth=1),
    ]
    result = validate_report("balance_sheet", rows)
    assert result.passed is True
    assert result.failures == []

  def test_no_debts_does_not_excuse_assets_that_differ_from_equity(self):
    rows = [
      _row("Assets", 43000.0, classification="asset", is_subtotal=True, depth=0),
      _row("Cash", 43000.0, classification="asset", depth=1),
      _row("Equity", 40000.0, classification="equity", is_subtotal=True, depth=0),
      _row("Members Equity", 40000.0, classification="equity", depth=1),
    ]
    result = validate_report("balance_sheet", rows)
    assert result.passed is False
    assert any("does not balance" in f for f in result.failures)

  def test_no_rollup_rows_is_inconclusive_not_silent_pass(self):
    """Regression test: prior behaviour silently returned passed=True when
    no rows matched the classification filter (zero rollups found).
    The validator now treats missing rollups as a hard failure so a green
    check can't mask a misclassified or empty rendering."""
    # Rows with no asset/liability/equity classification at all — could
    # happen when FASB element_traits aren't wired and qname inference
    # also fails (e.g. abstract container rows only).
    rows = [
      _row(
        "Container",
        100.0,
        classification="",
        qname="x:Container",
        is_subtotal=True,
        depth=0,
      ),
    ]
    result = validate_report("balance_sheet", rows)
    assert result.passed is False
    assert any("inconclusive" in f for f in result.failures)
    assert any("asset" in f for f in result.failures)

  def test_classification_inferred_from_fac_qnames(self):
    """FAC elements have no FASB traits — classification falls back to
    qname inference. Top-most subtotal per classification wins."""
    rows = [
      # Combined L+E rollup at depth 3 — should be skipped, not double-count.
      _row(
        "Liabilities and Equity Roll Up",
        85_150.0,
        classification="",
        qname="fac:LiabilitiesAndEquityRollUp",
        is_subtotal=True,
        depth=3,
      ),
      # Asset rollup at depth 3 — top-most asset subtotal.
      _row(
        "Assets Roll Up",
        85_150.0,
        classification="",
        qname="fac:AssetsRollUp",
        is_subtotal=True,
        depth=3,
      ),
      # Liabilities rollup at depth 4.
      _row(
        "Liabilities Roll Up",
        800.0,
        classification="",
        qname="fac:LiabilitiesRollUp",
        is_subtotal=True,
        depth=4,
      ),
      # Equity rollup at depth 4.
      _row(
        "Equity Roll Up",
        84_350.0,
        classification="",
        qname="fac:EquityRollUp",
        is_subtotal=True,
        depth=4,
      ),
    ]
    result = validate_report("balance_sheet", rows)
    assert result.passed is True, f"Failures: {result.failures}"

  def test_among_ties_at_same_depth_largest_value_wins(self):
    """FAC structures place several equity-classified subtotals at the
    same depth (Temporary Equity, Redeemable Noncontrolling Interest,
    Equity [Roll Up] all at depth=4). The one with actual data — largest
    absolute value — must win, otherwise a zero-valued placeholder hides
    the real total and the equation falsely reports a $0 equity."""
    rows = [
      _row("Assets", 100.0, classification="asset", is_subtotal=True, depth=0),
      _row("Liabilities", 20.0, classification="liability", is_subtotal=True, depth=0),
      # Three equity subtotals at the same depth — the placeholder zeros
      # appear FIRST so the tie-breaker (largest value) is what saves us.
      _row(
        "Temporary Equity",
        0.0,
        classification="equity",
        qname="fac:TemporaryEquity",
        is_subtotal=True,
        depth=4,
      ),
      _row(
        "Redeemable Noncontrolling Interest",
        0.0,
        classification="equity",
        qname="fac:RedeemableNoncontrollingInterest",
        is_subtotal=True,
        depth=4,
      ),
      _row(
        "Equity Roll Up",
        80.0,
        classification="equity",
        qname="fac:EquityRollUp",
        is_subtotal=True,
        depth=4,
      ),
    ]
    result = validate_report("balance_sheet", rows)
    # 100 = 20 + 80 ✓ — only true if Equity Roll Up wins the tie.
    assert result.passed is True, f"Failures: {result.failures}"

  def test_top_most_subtotal_wins_when_multiple_per_classification(self):
    """Avoid double-counting: nested rollups at multiple depths must not
    sum together. The smallest-depth subtotal per classification is used."""
    rows = [
      # depth=0 top-level Assets rollup is the canonical total.
      _row("Assets", 100.0, classification="asset", is_subtotal=True, depth=0),
      # Nested asset subtotals — should NOT contribute to the equation.
      _row("Current Assets", 60.0, classification="asset", is_subtotal=True, depth=1),
      _row(
        "Noncurrent Assets", 40.0, classification="asset", is_subtotal=True, depth=1
      ),
      _row("Liabilities", 60.0, classification="liability", is_subtotal=True, depth=0),
      _row("Equity", 40.0, classification="equity", is_subtotal=True, depth=0),
    ]
    result = validate_report("balance_sheet", rows)
    # Equation: 100 = 60 + 40 (NOT 100 + 60 + 40 = 60 + 40)
    assert result.passed is True, f"Failures: {result.failures}"


class TestTotalsFoot:
  # ``_build_rows`` emits post-order (children BEFORE their parent
  # subtotal), so fixtures list leaves first.

  def test_matching_subtotals(self):
    rows = [
      _row("A", 100.0, depth=1),
      _row("B", 200.0, depth=1),
      _row("Total", 300.0, is_subtotal=True, depth=0),
    ]
    result = validate_report("income_statement", rows)
    # totals_foot check should pass
    foot_warnings = [
      w for w in result.warnings if "Subtotal" in w and "does not match" in w
    ]
    assert len(foot_warnings) == 0

  def test_mismatched_subtotals(self):
    rows = [
      _row("A", 100.0, depth=1),
      _row("B", 200.0, depth=1),
      _row("Total", 999.0, is_subtotal=True, depth=0),
    ]
    result = validate_report("income_statement", rows)
    foot_warnings = [w for w in result.warnings if "does not match" in w]
    assert len(foot_warnings) == 1

  def test_subtotal_not_footed_against_next_sections_children(self):
    """Post-order regression: 'Revenues' must foot against its OWN leaf,
    not the Cost of Revenue leaves that FOLLOW it in row order (the old
    forward scan warned 'Revenues (189599.96) ≠ children (84000.00)')."""
    rows = [
      _row("Contract Revenue", 189599.96, depth=2),
      _row("Revenues", 189599.96, is_subtotal=True, depth=1),
      _row("COGS", 84000.0, classification="expense", depth=2),
      _row(
        "Cost of Revenue", 84000.0, classification="expense", is_subtotal=True, depth=1
      ),
    ]
    result = validate_report("income_statement", rows)
    foot_warnings = [w for w in result.warnings if "does not match" in w]
    assert foot_warnings == []

  def test_calc_target_subtotal_without_children_is_skipped(self):
    """A calc-DAG subtotal (Gross Profit) has no presentation children —
    no preceding deeper rows — and must not be footed against siblings."""
    rows = [
      _row("Revenues", 300.0, depth=1),
      _row("Cost of Revenue", 100.0, classification="expense", depth=1),
      _row(
        "Gross Profit",
        200.0,
        classification="",
        is_subtotal=True,
        depth=1,
        balance_type="credit",
      ),
    ]
    result = validate_report("income_statement", rows)
    foot_warnings = [w for w in result.warnings if "does not match" in w]
    assert foot_warnings == []

  def test_mixed_balance_children_foot_by_calc_weight(self):
    """Harbinger FY2025, verbatim: the calc DAG subtracts the debit-nature
    interest expense under the credit-nature nonoperating subtotal. A plain
    sum reported a 7,511.40 difference on a subtotal that was right."""
    rows = [
      _row("Revenues", 96062.5, depth=1, qname="us-gaap:Revenues"),
      _row(
        "Investment Income, Interest",
        250.87,
        classification="revenue",
        depth=2,
        balance_type="credit",
      ),
      _row(
        "Interest Expense",
        3755.7,
        classification="expense",
        depth=2,
        balance_type="debit",
      ),
      _row(
        "Other Nonoperating Income (Expense)",
        -979.62,
        classification="revenue",
        depth=2,
        balance_type="credit",
      ),
      _row(
        "Nonoperating Income (Expense)",
        -4484.45,
        classification="revenue",
        is_subtotal=True,
        depth=1,
        balance_type="credit",
      ),
      _row("Net Income", 10612.03, depth=1, qname="us-gaap:NetIncomeLoss"),
    ]
    result = validate_report("income_statement", rows)
    assert not any("does not match" in w for w in result.warnings)

  def test_mixed_balance_children_still_flag_a_real_mismatch(self):
    rows = [
      _row("Interest Income", 250.87, depth=2, balance_type="credit"),
      _row(
        "Interest Expense",
        3755.7,
        classification="expense",
        depth=2,
        balance_type="debit",
      ),
      # Should be -3504.83; reports -3000.
      _row(
        "Nonoperating Income (Expense)",
        -3000.0,
        is_subtotal=True,
        depth=1,
        balance_type="credit",
      ),
    ]
    result = validate_report("income_statement", rows)
    foot = [w for w in result.warnings if "does not match" in w]
    assert len(foot) == 1
    assert "(-3000.00) does not match sum of children (-3504.83)" in foot[0]

  def test_contra_revenue_under_revenues_foots(self):
    rows = [
      _row("Gross Sales", 1000.0, depth=1, balance_type="credit"),
      _row("Sales Returns", 100.0, depth=1, balance_type="debit"),
      _row("Revenues", 900.0, is_subtotal=True, depth=0, balance_type="credit"),
    ]
    result = validate_report("income_statement", rows)
    assert not any("does not match" in w for w in result.warnings)

  def test_contra_asset_under_net_ppe_foots(self):
    rows = [
      _row("PP&E Gross", 10000.0, classification="asset", depth=2),
      _row(
        "Accumulated Depreciation",
        2500.0,
        classification="asset",
        depth=2,
        balance_type="credit",
      ),
      _row("PP&E Net", 7500.0, classification="asset", is_subtotal=True, depth=1),
      _row("Assets", 7500.0, classification="asset", is_subtotal=True, depth=0),
      _row("Liabilities", 0.0, classification="liability", is_subtotal=True),
      _row("Equity", 7500.0, classification="equity", is_subtotal=True),
    ]
    result = validate_report("balance_sheet", rows)
    assert not any("does not match" in w for w in result.warnings)

  def test_cash_flow_sections_foot_as_a_plain_sum(self):
    """CF rows are cash-effect signed: net income (credit) and the
    working-capital deltas add straight into the debit-nature operating
    subtotal. Harbinger July 2026, verbatim."""
    rows = [
      _row("Net Income", -545.19, depth=2, balance_type="credit"),
      _row("D&A", 205.32, classification="expense", depth=2, balance_type="debit"),
      _row("Δ Receivables", -8279.54, depth=2, balance_type="credit"),
      _row("Δ Prepaids", 2724.29, depth=2, balance_type="credit"),
      _row("Δ Payables", 350.0, depth=2, balance_type="debit"),
      _row("Other operating capital, net", 4153.73, depth=2, balance_type="debit"),
      _row(
        "Operating",
        -1391.39,
        is_subtotal=True,
        depth=1,
        balance_type="debit",
        qname="rs-gaap:NetCashProvidedByUsedInOperatingActivities",
      ),
    ]
    result = validate_report("cash_flow_statement", rows)
    assert not any("does not match" in w for w in result.warnings)

  def test_valueless_abstract_header_is_skipped(self):
    """A multi-subtotal abstract header renders value-less (all None) and
    must not warn when the backward scan reaches its depth-1 children."""
    abstract = _row("Income Statement Abstract", 0.0, is_subtotal=True, depth=0)
    abstract.values = [None]
    abstract.is_abstract = True
    rows = [
      _row("A", 100.0, depth=1),
      _row("B", 200.0, depth=1),
      abstract,
    ]
    result = validate_report("income_statement", rows)
    foot_warnings = [w for w in result.warnings if "does not match" in w]
    assert foot_warnings == []


class TestSemanticChecks:
  def test_zero_subtotal_warning(self):
    rows = [
      _row("Empty Section", 0.0, is_subtotal=True, depth=0),
      _row("Revenue", 500.0, depth=0, qname="us-gaap:Revenues"),
    ]
    result = validate_report("income_statement", rows)
    assert any("zero balance" in w.lower() for w in result.warnings)

  def test_comparative_all_zeros_warning(self):
    rows = [
      _row("Revenue", 500.0, depth=0, prior=0.0, qname="us-gaap:Revenues"),
    ]
    result = validate_report("income_statement", rows)
    assert any("no data" in w for w in result.warnings)

  def test_unknown_report_type_is_inconclusive_not_passed(self):
    """A block type with no rules was not checked — that is not a pass."""
    result = validate_report("unknown_type", [])
    assert result.passed is False
    assert result.status == "inconclusive"
    assert result.failures == []
    assert "no_validation_rules" in result.checks
    assert any("nothing was checked" in w for w in result.warnings)

  def test_equity_statement_without_its_balances_fails_inconclusive(self):
    """A roll-forward with no beginning and ending rows cannot be checked,
    and says so rather than passing."""
    rows = [_row("Total Equity", 500.0, classification="equity", is_subtotal=True)]
    result = validate_report("equity_statement", rows)
    assert result.status == "failed"
    assert any("no beginning or ending" in f for f in result.failures)

  def test_status_tracks_failures(self):
    passing = validate_report(
      "balance_sheet",
      [
        _row("Assets", 100.0, classification="asset", is_subtotal=True),
        _row("Liabilities", 40.0, classification="liability", is_subtotal=True),
        _row("Equity", 60.0, classification="equity", is_subtotal=True),
      ],
    )
    assert (passing.status, passing.passed) == ("passed", True)

    failing = validate_report(
      "balance_sheet",
      [
        _row("Assets", 100.0, classification="asset", is_subtotal=True),
        _row("Liabilities", 40.0, classification="liability", is_subtotal=True),
        _row("Equity", 50.0, classification="equity", is_subtotal=True),
      ],
    )
    assert (failing.status, failing.passed) == ("failed", False)


class TestCashFlowOperatingPlug:
  """`_check_operating_plug` — warn when the reconciling plug dwarfs operating cash."""

  _OP = "rs-gaap:NetCashProvidedByUsedInOperatingActivities"
  _PLUG = "rs-gaap:IncreaseDecreaseInOtherOperatingCapitalNet"

  def _cf(self, op_value: float, plug_value: float) -> list[FactRow]:
    # Plain (non-subtotal, single-period) rows so the other CF checks stay quiet
    # and only _check_operating_plug can speak.
    return [
      _row("Operating", op_value, qname=self._OP),
      _row("Other operating capital net", plug_value, qname=self._PLUG),
    ]

  def test_large_plug_warns(self):
    # 400 / 1000 = 40% > 25% threshold
    result = validate_report("cash_flow_statement", self._cf(1000.0, 400.0))
    assert "operating_plug" in result.checks
    assert any("Other operating capital" in w for w in result.warnings)

  def test_small_plug_is_silent(self):
    # 100 / 1000 = 10% < 25% threshold
    result = validate_report("cash_flow_statement", self._cf(1000.0, 100.0))
    assert "operating_plug" in result.checks
    assert not any("Other operating capital" in w for w in result.warnings)

  def test_material_plug_with_zero_operating_warns(self):
    # operating ≈ 0 but a material plug is the worst case — must surface.
    result = validate_report("cash_flow_statement", self._cf(0.0, 500.0))
    assert any("Other operating capital" in w for w in result.warnings)

  def test_no_plug_row_is_silent(self):
    result = validate_report(
      "cash_flow_statement", [_row("Operating", 1000.0, qname=self._OP)]
    )
    assert not any("Other operating capital" in w for w in result.warnings)


class TestPerColumnValidation:
  """Every rule runs on every rendered column, and names the column it fails in.

  Before this, each structural check read ``values[0]`` only: the envelope
  path (ascending sort) validated the oldest column and the saved-report
  path validated ``Current`` — two surfaces, one boolean, different columns.
  """

  def _balance_sheet(self, current_equity: float, prior_equity: float):
    return [
      _row("Assets", 100.0, classification="asset", is_subtotal=True, prior=100.0),
      _row(
        "Liabilities", 40.0, classification="liability", is_subtotal=True, prior=40.0
      ),
      _row(
        "Equity",
        current_equity,
        classification="equity",
        is_subtotal=True,
        prior=prior_equity,
      ),
    ]

  def test_prior_column_imbalance_fails_and_names_the_column(self):
    result = validate_report(
      "balance_sheet",
      self._balance_sheet(60.0, 55.0),
      period_labels=["Current", "Prior"],
    )
    assert result.passed is False
    assert result.status == "failed"
    assert len(result.failures) == 1
    assert result.failures[0].startswith("[Prior] Balance sheet does not balance")
    assert "difference: 5.00" in result.failures[0]

  def test_current_column_imbalance_names_current(self):
    result = validate_report(
      "balance_sheet",
      self._balance_sheet(55.0, 60.0),
      period_labels=["Current", "Prior"],
    )
    assert [f[: len("[Current]")] for f in result.failures] == ["[Current]"]

  def test_both_columns_balanced_passes(self):
    result = validate_report(
      "balance_sheet",
      self._balance_sheet(60.0, 60.0),
      period_labels=["Current", "Prior"],
    )
    assert result.passed is True
    assert result.failures == []

  def test_missing_labels_fall_back_to_column_numbers(self):
    result = validate_report("balance_sheet", self._balance_sheet(60.0, 55.0))
    assert result.failures[0].startswith("[column 2] ")

  def test_single_column_messages_carry_no_prefix(self):
    rows = [
      _row("Assets", 100.0, classification="asset", is_subtotal=True),
      _row("Liabilities", 40.0, classification="liability", is_subtotal=True),
      _row("Equity", 55.0, classification="equity", is_subtotal=True),
    ]
    result = validate_report("balance_sheet", rows, period_labels=["Current"])
    assert result.failures[0].startswith("Balance sheet does not balance")

  def test_checks_are_recorded_once_across_columns(self):
    result = validate_report(
      "balance_sheet",
      self._balance_sheet(60.0, 60.0),
      period_labels=["Current", "Prior"],
    )
    assert result.checks.count("accounting_equation") == 1
    assert result.checks.count("totals_foot") == 1
    assert result.checks.count("zero_subtotals") == 1
    assert result.checks.count("comparative_data") == 1

  def test_column_independent_inconclusive_failure_is_stated_once(self):
    rows = [
      _row("Assets", 100.0, classification="asset", is_subtotal=True, prior=90.0),
    ]
    result = validate_report("balance_sheet", rows, period_labels=["Current", "Prior"])
    assert len(result.failures) == 1
    assert "inconclusive" in result.failures[0]

  def test_net_income_mismatch_in_prior_column_only(self):
    rows = [
      _row("Revenue", 1000.0, depth=1, qname="us-gaap:Revenues", prior=900.0),
      _row("Cost", 700.0, classification="expense", depth=1, prior=600.0),
      # Correct in Current (300), wrong in Prior (should be 300, reports 250).
      _row("Net Income", 300.0, qname="us-gaap:NetIncomeLoss", prior=250.0),
    ]
    result = validate_report(
      "income_statement", rows, period_labels=["Current", "Prior"]
    )
    assert result.passed is False
    assert len(result.failures) == 1
    assert result.failures[0].startswith("[Prior] Net Income mismatch")

  def test_totals_foot_warning_names_the_column(self):
    rows = [
      _row("R&D", 200.0, classification="expense", depth=1, prior=200.0),
      _row("SG&A", 200.0, classification="expense", depth=1, prior=200.0),
      # Foots in Current (400), not in Prior (410 vs 400).
      _row(
        "Operating Expenses",
        400.0,
        classification="expense",
        is_subtotal=True,
        depth=0,
        prior=410.0,
      ),
      _row("Revenue", 1000.0, depth=0, qname="us-gaap:Revenues", prior=1000.0),
      _row("Net Income", 600.0, qname="us-gaap:NetIncomeLoss", prior=600.0),
    ]
    result = validate_report(
      "income_statement", rows, period_labels=["Current", "Prior"]
    )
    foot = [w for w in result.warnings if "does not match" in w]
    assert len(foot) == 1
    assert foot[0].startswith("[Prior] Subtotal 'Operating Expenses'")

  def test_empty_prior_column_is_reported_once_not_per_section(self):
    rows = [
      _row("Assets", 100.0, classification="asset", is_subtotal=True, prior=0.0),
      _row(
        "Liabilities", 40.0, classification="liability", is_subtotal=True, prior=None
      ),
      _row("Equity", 60.0, classification="equity", is_subtotal=True, prior=0.0),
    ]
    result = validate_report("balance_sheet", rows, period_labels=["Current", "Prior"])
    assert result.passed is True
    assert result.warnings == ["Period 'Prior' has no data — column will be empty"]

  def test_operating_plug_warns_per_column(self):
    op = "rs-gaap:NetCashProvidedByUsedInOperatingActivities"
    plug = "rs-gaap:IncreaseDecreaseInOtherOperatingCapitalNet"
    rows = [
      _row("Operating", 1000.0, qname=op, prior=100.0),
      # 10% of operating in Current (quiet), 500% in Prior (loud).
      _row("Other operating capital net", 100.0, qname=plug, prior=500.0),
    ]
    result = validate_report(
      "cash_flow_statement", rows, period_labels=["Current", "Prior"]
    )
    plug_warnings = [w for w in result.warnings if "Other operating capital" in w]
    assert len(plug_warnings) == 1
    assert plug_warnings[0].startswith("[Prior] ")


class TestGenerationWarnings:
  """Findings made while the facts were generated ride with the rendered
  statement's validation as warnings, never as failures."""

  def test_warnings_are_reported_without_failing(self):
    rows = [
      _row(
        "Net cash from operations",
        100.0,
        qname="rs-gaap:NetCashProvidedByUsedInOperatingActivities",
        is_subtotal=True,
      ),
    ]
    result = validate_report(
      "cash_flow_statement",
      rows,
      warnings=[
        "rs-gaap:ProceedsFromNotesPayable (50.00) has no row on this company's cash flow statement"
      ],
    )
    assert result.passed
    assert any("ProceedsFromNotesPayable" in w for w in result.warnings)

  def test_an_inconclusive_block_still_carries_them(self):
    result = validate_report("comprehensive_income", [], warnings=["a finding"])
    assert result.status == "inconclusive"
    assert "a finding" in result.warnings


class TestBalanceSheetNoncontrollingInterest:
  def test_nci_beside_equity_counts_toward_the_equation(self):
    """A consolidated balance sheet presents the outside owners' share as a
    leaf beside stockholders' equity, at the subtotal's own depth. The
    equation reads equity as the subtotal plus that sibling."""
    rows = [
      _row("Assets", 130.0, classification="asset", is_subtotal=True, depth=0),
      _row("Liabilities", 20.0, classification="liability", is_subtotal=True, depth=1),
      _row(
        "Stockholders Equity", 80.0, classification="equity", is_subtotal=True, depth=1
      ),
      _row("Retained Earnings", 80.0, classification="equity", depth=2),
      _row(
        "Minority Interest",
        30.0,
        classification="equity",
        qname="rs-gaap:MinorityInterest",
        depth=1,
      ),
      _row(
        "Liabilities and Equity",
        130.0,
        classification="",
        qname="rs-gaap:LiabilitiesAndStockholdersEquity",
        is_subtotal=True,
        depth=0,
      ),
    ]
    result = validate_report("balance_sheet", rows)
    assert result.passed is True, f"Failures: {result.failures}"

  def test_without_nci_the_subtotal_alone_decides(self):
    rows = [
      _row("Assets", 100.0, classification="asset", is_subtotal=True, depth=0),
      _row("Liabilities", 20.0, classification="liability", is_subtotal=True, depth=1),
      _row(
        "Stockholders Equity", 80.0, classification="equity", is_subtotal=True, depth=1
      ),
      _row("Retained Earnings", 80.0, classification="equity", depth=2),
    ]
    result = validate_report("balance_sheet", rows)
    assert result.passed is True, f"Failures: {result.failures}"

  def test_nci_deficit_reduces_equity(self):
    """An outside owner's share can be a deficit; it carries its sign."""
    rows = [
      _row("Assets", 70.0, classification="asset", is_subtotal=True, depth=0),
      _row("Liabilities", 20.0, classification="liability", is_subtotal=True, depth=1),
      _row(
        "Stockholders Equity", 80.0, classification="equity", is_subtotal=True, depth=1
      ),
      _row("Retained Earnings", 80.0, classification="equity", depth=2),
      _row(
        "Minority Interest",
        -30.0,
        classification="equity",
        qname="rs-gaap:MinorityInterest",
        depth=1,
      ),
    ]
    result = validate_report("balance_sheet", rows)
    assert result.passed is True, f"Failures: {result.failures}"

  def test_nci_absent_in_one_column_present_in_another(self):
    """Each column is its own equation: the prior period, before the outside
    owner came in, balances on the subtotal alone."""
    rows = [
      _row(
        "Assets", 130.0, classification="asset", is_subtotal=True, depth=0, prior=100.0
      ),
      _row(
        "Liabilities",
        20.0,
        classification="liability",
        is_subtotal=True,
        depth=1,
        prior=20.0,
      ),
      _row(
        "Stockholders Equity",
        80.0,
        classification="equity",
        is_subtotal=True,
        depth=1,
        prior=80.0,
      ),
      _row("Retained Earnings", 80.0, classification="equity", depth=2, prior=80.0),
      _row(
        "Minority Interest",
        30.0,
        classification="equity",
        qname="rs-gaap:MinorityInterest",
        depth=1,
        prior=0.0,
      ),
    ]
    result = validate_report("balance_sheet", rows, period_labels=["Current", "Prior"])
    assert result.passed is True, f"Failures: {result.failures}"


def _equity_rows(opening: float, changes: list[float], closing: float) -> list[FactRow]:
  """A roll-forward as the renderer lays it out: the beginning balance, the
  changes beneath the root, then the root as the ending balance."""
  qname = "rs-gaap:StockholdersEquity"
  rows = [
    FactRow(
      element_id="se",
      element_qname=qname,
      element_name="Equity, beginning balance",
      classification="equity",
      balance_type="credit",
      values=[opening],
      period_role="start",
    )
  ]
  rows += [
    FactRow(
      element_id=f"change_{i}",
      element_qname=f"rs-gaap:Change{i}",
      element_name=f"Change {i}",
      classification=None,
      balance_type="credit",
      values=[value],
      depth=1,
    )
    for i, value in enumerate(changes)
  ]
  rows.append(
    FactRow(
      element_id="se",
      element_qname=qname,
      element_name="Equity, ending balance",
      classification="equity",
      balance_type="credit",
      values=[closing],
      is_subtotal=True,
      period_role="end",
    )
  )
  return rows


class TestEquityStatementValidation:
  def test_a_rollforward_that_reaches_its_closing_balance_passes(self):
    """Beginning + net income + contributions - distributions = ending."""
    rows = _equity_rows(69152.94, [10612.03, 45156.00, -2500.00], 122420.97)
    result = validate_report("equity_statement", rows)
    assert (result.status, result.passed) == ("passed", True)
    assert "rollforward_articulates" in result.checks
    # The ending balance is not the sum of the changes; no foot warning.
    assert not any("does not match sum of children" in w for w in result.warnings)

  def test_a_column_before_the_books_is_named_and_not_checked(self):
    """The comparison column carries only the ending balance the balance
    sheet holds; it reaches back before the books, so it is named once and
    the roll-forward runs on the current column alone."""
    rows = _equity_rows(120000.0, [5000.0], 125000.0)
    for row in rows:
      row.values.append(172550.70 if row.period_role == "end" else 0.0)
    result = validate_report(
      "equity_statement",
      rows,
      period_labels=["Current", "Prior"],
      before_the_books={1},
    )
    assert (result.status, result.passed) == ("passed", True)
    assert result.warnings == [
      "Period 'Prior' starts before the books begin: it shows no activity and "
      "is not checked"
    ]

  def test_a_rollforward_that_misses_its_closing_balance_fails(self):
    """The gap the statement had when it read cash flows only: the owner's
    non-cash contribution and distribution missing."""
    rows = _equity_rows(69152.94, [10612.03, 35000.00], 122420.97)
    result = validate_report("equity_statement", rows)
    assert result.status == "failed"
    assert any("difference: 7656.00" in f for f in result.failures)


def _cash_flow_rows(
  opening: float, sections: list[float], closing: float
) -> list[FactRow]:
  """A cash flow as the renderer lays it out: cash at the beginning of the
  period, the sections under net change, net change, then the cash total as
  the end of the period."""
  total = "rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents"
  rows = [
    FactRow(
      element_id="cash_total",
      element_qname=total,
      element_name="Cash, beginning of period",
      classification=None,
      balance_type="debit",
      values=[opening],
      period_role="start",
    )
  ]
  rows += [
    FactRow(
      element_id=f"section_{i}",
      element_qname=f"rs-gaap:NetCashProvidedByUsedInSection{i}",
      element_name=f"Section {i}",
      classification=None,
      balance_type="debit",
      values=[value],
      depth=2,
    )
    for i, value in enumerate(sections)
  ]
  rows.append(
    FactRow(
      element_id="net_change",
      element_qname="rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect",
      element_name="Net change in cash",
      classification=None,
      balance_type="debit",
      values=[sum(sections)],
      is_subtotal=True,
      depth=1,
    )
  )
  rows.append(
    FactRow(
      element_id="cash_total",
      element_qname=total,
      element_name="Cash, end of period",
      classification=None,
      balance_type="debit",
      values=[closing],
      is_subtotal=True,
      period_role="end",
    )
  )
  return rows


class TestCashFlowRollForward:
  def test_beginning_cash_plus_net_change_is_ending_cash(self):
    rows = _cash_flow_rows(1000.0, [250.0, -100.0, 50.0], 1200.0)
    result = validate_report("cash_flow_statement", rows)
    assert (result.status, result.passed) == ("passed", True), result.failures
    assert "rollforward_articulates" in result.checks
    # The ending cash is not the sum of net change; no foot warning on it.
    assert not any("does not match sum of children" in w for w in result.warnings)

  def test_a_cash_flow_that_does_not_reach_the_balance_sheet_fails(self):
    """The ΔCash tie-out, on the page: net change that misses the balance
    sheet's cash is a failure, not a logged warning."""
    rows = _cash_flow_rows(1000.0, [250.0, -100.0], 1200.0)
    result = validate_report("cash_flow_statement", rows)
    assert result.status == "failed"
    assert any(
      "does not roll forward" in f and "difference: 50.00" in f for f in result.failures
    )


class TestReceivedStatementThroughTheRowBuilder:
  """A received statement as the row builder lays it out: every row at one
  depth, the total last among its lines, tied to them by its calculation."""

  @staticmethod
  def _node(element_id: str, qname: str, classification: str, balance: str):
    from robosystems.operations.roboledger.reports.facts import _HierarchyNode

    return _HierarchyNode(
      element_id=element_id,
      qname=qname,
      name=element_id,
      classification=classification,
      balance_type=balance,
      is_abstract=False,
      depth=1,
    )

  @staticmethod
  def _balance(element_id: str, value: float, balance: str):
    from robosystems.operations.roboledger.reports.facts import _Balance

    return _Balance(
      element_id=element_id,
      qname=element_id,
      name=element_id,
      classification=None,
      balance_type=balance,
      total_debits=0.0,
      total_credits=0.0,
      net_balance=value,
    )

  def test_a_filing_layout_passes_the_net_income_check(self):
    from robosystems.operations.roboledger.reports.structure import _build_rows

    hierarchy = [
      self._node("rev", "us-gaap:Revenues", "revenue", "credit"),
      self._node("cor", "us-gaap:CostOfRevenue", "expense", "debit"),
      self._node("rnd", "us-gaap:ResearchAndDevelopmentExpense", "expense", "debit"),
      self._node(
        "sga", "us-gaap:SellingGeneralAndAdministrativeExpense", "expense", "debit"
      ),
      self._node("costs", "us-gaap:CostsAndExpenses", "expense", "debit"),
      self._node("ni", "us-gaap:NetIncomeLoss", "metric", "credit"),
    ]
    stated = {
      "rev": ("credit", 940.0),
      "cor": ("debit", 300.0),
      "rnd": ("debit", 250.0),
      "sga": ("debit", 150.0),
      "costs": ("debit", 700.0),
      "ni": ("credit", 240.0),
    }
    balances = {k: self._balance(k, v, b) for k, (b, v) in stated.items()}
    calculations = {
      "costs": [("cor", 1.0), ("rnd", 1.0), ("sga", 1.0)],
      "ni": [("rev", 1.0), ("costs", -1.0)],
    }

    rows = _build_rows(
      hierarchy,
      [balances],
      calculations,
      pre_signed=True,
      absent_as_none=True,
      stated_only=True,
    )

    costs = next(r for r in rows if r.element_id == "costs")
    assert costs.is_subtotal and costs.summands == (
      ("cor", 1.0),
      ("rnd", 1.0),
      ("sga", 1.0),
    )
    result = validate_report("income_statement", rows)
    assert result.passed is True, f"Failures: {result.failures}"
