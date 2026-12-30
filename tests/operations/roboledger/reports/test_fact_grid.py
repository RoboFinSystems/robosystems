"""Tests for fact generation, structure rendering, and hierarchy rollup."""

from __future__ import annotations

import math
from datetime import date, timedelta
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from robosystems.operations.roboledger.reports.balances import (
  _append_empty_equity_facts,
  _emit_net_income_facts,
  _synthesize_ppe_net_facts,
)
from robosystems.operations.roboledger.reports.cash_flow import (
  _check_cash_flow_tie_out,
  _derive_cash_flow_facts,
  _emit_flow_facts,
  _load_opening_facts,
  _reconcile_operating_to_cash,
  state_gross_flows,
)
from robosystems.operations.roboledger.reports.fact_grid import (
  _compute_prior_period,
  _show_cash_signed,
  cash_effect_wording,
)
from robosystems.operations.roboledger.reports.facts import (
  _EQUITY_FLOW_REDUCER_QNAMES,
  FactRow,
  PeriodSpec,
  ReportFact,
  _Balance,
  _facts_to_balance_dict,
  _HierarchyNode,
  _infer_classification,
  _infer_period_type,
  _is_equity_flow_reducer,
  _natural_sign,
)
from robosystems.operations.roboledger.reports.retained_earnings import (
  _close_prior_periods_to_retained_earnings,
  _close_to_retained_earnings,
  _find_close_target,
)
from robosystems.operations.roboledger.reports.structure import (
  _build_rows,
  _roll_up_facts_to_structure,
  _root_sort_key,
)


class TestNaturalSign:
  def test_debit_normal_positive(self):
    assert _natural_sign(100.0, "debit") == 100.0

  def test_debit_normal_negative(self):
    assert _natural_sign(-50.0, "debit") == -50.0

  def test_credit_normal_positive_credits(self):
    # Credits exceed debits → net_balance = -100 → display as +100
    assert _natural_sign(-100.0, "credit") == 100.0

  def test_credit_normal_negative_credits(self):
    # Debits exceed credits → net_balance = 50 → display as -50
    assert _natural_sign(50.0, "credit") == -50.0

  def test_zero(self):
    assert _natural_sign(0.0, "debit") == 0.0
    assert _natural_sign(0.0, "credit") == 0.0

  def test_zero_credit_balance_is_not_negative_zero(self):
    # ``-0.0 == 0.0`` is True, so the equality above cannot see the sign;
    # a zero Accounts Payable rendered as "-$0.00" on a live balance sheet.
    result = _natural_sign(0.0, "credit")
    assert math.copysign(1.0, result) == 1.0


class TestComputePriorPeriod:
  """A whole-month range compares against whole calendar months.

  These assertions used to be written against day-count arithmetic — the
  quarterly case pinned "prior period is 90 days" and the monthly case
  allowed `start.month == 1 or start.month == 2`, which is loose enough to
  accept 2026-01-29. Both encoded the defect: months differ in length, so
  subtracting a duration walks a monthly period off its own boundaries and
  the comparative column queries a window no FactSet was ever stamped into.
  """

  @pytest.mark.parametrize(
    ("label", "start", "end", "want_start", "want_end"),
    [
      (
        "month",
        date(2026, 3, 1),
        date(2026, 3, 31),
        date(2026, 2, 1),
        date(2026, 2, 28),
      ),
      (
        "short month",
        date(2026, 2, 1),
        date(2026, 2, 28),
        date(2026, 1, 1),
        date(2026, 1, 31),
      ),
      (
        "year boundary",
        date(2026, 1, 1),
        date(2026, 1, 31),
        date(2025, 12, 1),
        date(2025, 12, 31),
      ),
      (
        "quarter",
        date(2026, 1, 1),
        date(2026, 3, 31),
        date(2025, 10, 1),
        date(2025, 12, 31),
      ),
      (
        "full year",
        date(2026, 1, 1),
        date(2026, 12, 31),
        date(2025, 1, 1),
        date(2025, 12, 31),
      ),
      (
        "leap February",
        date(2024, 3, 1),
        date(2024, 3, 31),
        date(2024, 2, 1),
        date(2024, 2, 29),
      ),
      (
        "second quarter",
        date(2026, 4, 1),
        date(2026, 6, 30),
        date(2026, 1, 1),
        date(2026, 3, 31),
      ),
    ],
  )
  def test_whole_month_ranges_step_back_by_calendar(
    self, label, start, end, want_start, want_end
  ):
    assert _compute_prior_period(start, end) == (want_start, want_end)

  @pytest.mark.parametrize(
    ("label", "start", "end", "want_start", "want_end"),
    [
      (
        "year to date",
        date(2026, 1, 1),
        date(2026, 10, 31),
        date(2025, 1, 1),
        date(2025, 10, 31),
      ),
      (
        "three months that are not a quarter",
        date(2026, 2, 1),
        date(2026, 4, 30),
        date(2025, 2, 1),
        date(2025, 4, 30),
      ),
      (
        "a span ending in a leap February",
        date(2025, 1, 1),
        date(2025, 2, 28),
        date(2024, 1, 1),
        date(2024, 2, 29),
      ),
    ],
  )
  def test_any_other_span_compares_the_same_months_a_year_earlier(
    self, label, start, end, want_start, want_end
  ):
    """Year to date against the months before it would set Jan-Oct beside
    Mar-Dec of the year before; a reader compares Jan-Oct with Jan-Oct."""
    assert _compute_prior_period(start, end) == (want_start, want_end)

  @pytest.mark.parametrize(
    ("label", "start", "end", "want_start", "want_end"),
    [
      (
        "fiscal quarter of a February year",
        date(2026, 2, 1),
        date(2026, 4, 30),
        date(2025, 11, 1),
        date(2026, 1, 31),
      ),
      (
        "fiscal year from February",
        date(2026, 2, 1),
        date(2027, 1, 31),
        date(2025, 2, 1),
        date(2026, 1, 31),
      ),
      (
        "calendar quarter in a February year is not a quarter",
        date(2026, 1, 1),
        date(2026, 3, 31),
        date(2025, 1, 1),
        date(2025, 3, 31),
      ),
    ],
  )
  def test_a_fiscal_quarter_or_year_steps_back_one(
    self, label, start, end, want_start, want_end
  ):
    """With a fiscal year that starts in February, its quarters are Feb-Apr,
    May-Jul, Aug-Oct and Nov-Jan."""
    assert _compute_prior_period(start, end, fiscal_year_start_month=2) == (
      want_start,
      want_end,
    )

  @pytest.mark.parametrize(
    ("start", "end", "want_start", "want_end"),
    [
      (date(2025, 1, 1), date(2026, 12, 31), date(2023, 1, 1), date(2024, 12, 31)),
      (date(2025, 1, 1), date(2026, 6, 30), date(2023, 7, 1), date(2024, 12, 31)),
    ],
  )
  def test_a_span_over_a_year_steps_back_its_own_length(
    self, start, end, want_start, want_end
  ):
    """A year back would set two years beside an overlapping window."""
    prior = _compute_prior_period(start, end)
    assert prior == (want_start, want_end)
    assert prior[1] < start

  @pytest.mark.parametrize(
    ("start", "end", "want_start", "want_end"),
    [
      (date(2026, 1, 1), date(2026, 11, 15), date(2025, 1, 1), date(2025, 11, 15)),
      (date(2026, 1, 1), date(2026, 12, 30), date(2025, 1, 1), date(2025, 12, 30)),
      (date(2026, 10, 1), date(2026, 11, 15), date(2025, 10, 1), date(2025, 11, 15)),
      (date(2025, 7, 1), date(2026, 2, 10), date(2024, 7, 1), date(2025, 2, 10)),
      (date(2024, 1, 1), date(2024, 2, 28), date(2023, 1, 1), date(2023, 2, 28)),
    ],
  )
  def test_a_year_to_date_ending_mid_month_compares_the_same_dates(
    self, start, end, want_start, want_end
  ):
    assert _compute_prior_period(start, end) == (want_start, want_end)

  @pytest.mark.parametrize(
    ("start", "end", "want_start", "want_end"),
    [
      (date(2026, 3, 1), date(2026, 3, 15), date(2026, 2, 1), date(2026, 2, 15)),
      (date(2026, 3, 1), date(2026, 3, 30), date(2026, 2, 1), date(2026, 2, 28)),
      (date(2026, 1, 1), date(2026, 1, 1), date(2025, 12, 1), date(2025, 12, 1)),
    ],
  )
  def test_a_month_to_date_compares_the_same_days_of_the_month_before(
    self, start, end, want_start, want_end
  ):
    """The equal-length window would set rent booked on the 1st beside a
    fortnight that has none."""
    assert _compute_prior_period(start, end) == (want_start, want_end)

  def test_a_mid_month_span_over_a_year_never_overlaps(self):
    start, end = date(2025, 1, 1), date(2026, 1, 15)
    prior = _compute_prior_period(start, end)
    assert prior[1] == date(2024, 12, 31)
    assert (prior[1] - prior[0]) == (end - start)

  def test_arbitrary_range_falls_back_to_equal_length(self):
    """Only whole-month ranges get calendar treatment.

    "The previous one" has no calendar meaning for an arbitrary window, so
    equal length is the honest reading — and the original behaviour.
    """
    start, end = _compute_prior_period(date(2026, 3, 5), date(2026, 3, 20))

    assert end == date(2026, 3, 4)
    assert (end - start).days + 1 == 16  # same span as Mar 5-20

  def test_single_day(self):
    start, end = _compute_prior_period(date(2026, 6, 15), date(2026, 6, 15))
    assert start == date(2026, 6, 14)
    assert end == date(2026, 6, 14)

  def test_both_call_sites_agree(self):
    """The duplicate is gone; reads/reports.py delegates to this function.

    That file imported this helper *and* kept a hand-copy of its body, so a
    fix to one silently left the other behind. Pinning the agreement is what
    stops the copy growing back.
    """
    from robosystems.operations.roboledger.reads.reports import (
      build_current_and_prior_periods,
    )

    start, end = date(2026, 3, 1), date(2026, 3, 31)
    specs = build_current_and_prior_periods(start, end)

    assert (specs[1].start, specs[1].end) == _compute_prior_period(start, end)
    assert (specs[1].start, specs[1].end) == (date(2026, 2, 1), date(2026, 2, 28))

  def test_the_fiscal_year_reaches_every_way_a_prior_column_is_built(self, monkeypatch):
    """A report's stored columns, a report read without stored columns and
    the live statement all place the quarter in the graph's fiscal year."""
    from types import SimpleNamespace

    from robosystems.operations.roboledger.commands import report_columns as rc
    from robosystems.operations.roboledger.reads.reports import (
      build_current_and_prior_periods,
      build_periods,
    )

    start, end = date(2026, 2, 1), date(2026, 4, 30)
    want = (date(2025, 11, 1), date(2026, 1, 31))
    specs = build_current_and_prior_periods(start, end, fiscal_year_start_month=2)
    assert (specs[1].start, specs[1].end) == want
    specs = build_periods(start, end, True, fiscal_year_start_month=2)
    assert (specs[1].start, specs[1].end) == want

    monkeypatch.setattr(rc, "get_fiscal_year_start_month", lambda _session: 2)
    report = SimpleNamespace(
      period_start=start, period_end=end, comparative=True, periods=None
    )
    columns = rc.report_columns(object(), report)  # pyright: ignore[reportArgumentType]
    assert (columns[1].start, columns[1].end) == want


class TestBuildRows:
  """Test the hierarchy rollup logic with mock data."""

  def _make_balances(
    self, data: dict[str, float], balance_type: str = "credit"
  ) -> dict[str, _Balance]:
    """Helper to create balances dict from {element_id: net_balance}."""
    return {
      eid: _Balance(
        element_id=eid,
        qname=f"us-gaap:{eid}",
        name=eid,
        classification="revenue",
        balance_type=balance_type,
        total_debits=0.0,
        total_credits=abs(val),
        net_balance=-abs(val) if balance_type == "credit" else abs(val),
      )
      for eid, val in data.items()
    }

  def test_simple_hierarchy(self):
    """Revenue parent with two children. Post-order emit: leaves first,
    then the parent subtotal — matches financial-statement reading
    convention (line items above their total)."""
    hierarchy = [
      _HierarchyNode(
        element_id="root",
        qname="fac:Revenues",
        name="Revenues",
        classification="revenue",
        balance_type="credit",
        is_abstract=True,
        depth=0,
        children=[
          _HierarchyNode(
            element_id="rev_product",
            qname="us-gaap:ProductRevenue",
            name="Product Revenue",
            classification="revenue",
            balance_type="credit",
            is_abstract=False,
            depth=1,
          ),
          _HierarchyNode(
            element_id="rev_service",
            qname="us-gaap:ServiceRevenue",
            name="Service Revenue",
            classification="revenue",
            balance_type="credit",
            is_abstract=False,
            depth=1,
          ),
        ],
      )
    ]

    balances = self._make_balances({"rev_product": 300.0, "rev_service": 200.0})
    rows = _build_rows(hierarchy, [balances], {})

    assert len(rows) == 3
    # Post-order: children first, then their parent subtotal.
    assert rows[0].element_name == "Product Revenue"
    assert rows[0].values == [300.0]
    assert rows[0].is_subtotal is False
    assert rows[1].element_name == "Service Revenue"
    assert rows[1].values == [200.0]
    assert rows[1].is_subtotal is False
    # Parent rolls up to 500.0; flagged as subtotal because it has children.
    assert rows[2].element_name == "Revenues"
    assert rows[2].values == [500.0]
    assert rows[2].is_subtotal is True

  def _revenues(self) -> list[_HierarchyNode]:
    """A stated total over two lines, as a report presents it."""
    leaf = lambda eid: _HierarchyNode(  # noqa: E731
      element_id=eid,
      qname=f"us-gaap:{eid}",
      name=eid,
      classification="revenue",
      balance_type="credit",
      is_abstract=False,
      depth=1,
    )
    return [
      _HierarchyNode(
        element_id="Revenues",
        qname="us-gaap:Revenues",
        name="Revenues",
        classification="revenue",
        balance_type="credit",
        is_abstract=False,
        depth=0,
        children=[leaf("Product"), leaf("Service")],
      )
    ]

  def test_a_column_with_no_fact_reads_null_and_a_stated_zero_reads_zero(self):
    columns = [
      self._make_balances({"Product": 300.0, "Service": 0.0}),
      self._make_balances({"Service": 75.0}),
    ]

    rows = {
      r.element_id: r.values
      for r in _build_rows(self._revenues(), columns, {}, absent_as_none=True)
    }

    assert rows == {
      "Product": [300.0, None],
      "Service": [0.0, 75.0],
      "Revenues": [300.0, 75.0],
    }

  def test_a_report_as_received_states_its_totals_or_leaves_them_out(self):
    """No total computed from its lines: one the sender stated reads as
    stated, one it left out reads null over the lines it heads."""
    stated = self._make_balances({"Product": 300.0, "Revenues": 350.0})
    unstated = self._make_balances({"Product": 200.0})

    rows = {
      r.element_id: r.values
      for r in _build_rows(
        self._revenues(),
        [stated, unstated],
        {"Revenues": [("Product", 1.0), ("Service", 1.0)]},
        absent_as_none=True,
        stated_only=True,
      )
    }

    assert rows == {"Product": [300.0, 200.0], "Revenues": [350.0, None]}

  def test_zero_credit_leaf_carries_no_sign(self):
    """A credit-normal leaf whose current balance is exactly zero (debits
    equal credits) rendered as ``-0.0`` — "-$0.00" on the balance sheet —
    while its prior-period value kept the row visible."""
    hierarchy = [
      _HierarchyNode(
        element_id="ap",
        qname="rs-gaap:AccountsPayableCurrent",
        name="Accounts Payable, Current",
        classification="liability",
        balance_type="credit",
        is_abstract=False,
        depth=0,
      )
    ]
    current = {
      "ap": _Balance(
        element_id="ap",
        qname="rs-gaap:AccountsPayableCurrent",
        name="Accounts Payable, Current",
        classification="liability",
        balance_type="credit",
        total_debits=195.94,
        total_credits=195.94,
        net_balance=0.0,
      )
    }
    prior = self._make_balances({"ap": 195.94})

    rows = _build_rows(hierarchy, [current, prior], {})

    assert len(rows) == 1
    assert rows[0].values == [0.0, 195.94]
    assert math.copysign(1.0, rows[0].values[0]) == 1.0

  def test_nested_hierarchy(self):
    """Two-level nesting: root → abstract parent → leaves."""
    hierarchy = [
      _HierarchyNode(
        element_id="expenses_root",
        qname="fac:Expenses",
        name="Expenses",
        classification="expense",
        balance_type="debit",
        is_abstract=True,
        depth=0,
        children=[
          _HierarchyNode(
            element_id="opex",
            qname="us-gaap:OperatingExpenses",
            name="Operating Expenses",
            classification="expense",
            balance_type="debit",
            is_abstract=True,
            depth=1,
            children=[
              _HierarchyNode(
                element_id="rnd",
                qname="us-gaap:RnD",
                name="R&D",
                classification="expense",
                balance_type="debit",
                is_abstract=False,
                depth=2,
              ),
              _HierarchyNode(
                element_id="sga",
                qname="us-gaap:SGA",
                name="SG&A",
                classification="expense",
                balance_type="debit",
                is_abstract=False,
                depth=2,
              ),
            ],
          ),
        ],
      )
    ]

    balances = {
      "rnd": _Balance(
        "rnd", "us-gaap:RnD", "R&D", "expense", "debit", 85000.0, 0.0, 85000.0
      ),
      "sga": _Balance(
        "sga", "us-gaap:SGA", "SG&A", "expense", "debit", 120000.0, 0.0, 120000.0
      ),
    }
    rows = _build_rows(hierarchy, [balances], {})

    assert len(rows) == 4
    # Post-order: deepest leaves first, then ascending parent subtotals.
    assert rows[0].element_name == "R&D"
    assert rows[0].values == [85000.0]
    assert rows[0].depth == 2
    assert rows[1].element_name == "SG&A"
    assert rows[1].values == [120000.0]
    assert rows[1].depth == 2
    # Operating expenses rolls up its leaves
    assert rows[2].element_name == "Operating Expenses"
    assert rows[2].values == [205000.0]
    assert rows[2].depth == 1
    # Root rolls up everything below (same value here — only one branch)
    assert rows[3].element_name == "Expenses"
    assert rows[3].values == [205000.0]
    assert rows[3].depth == 0

  def test_empty_balances(self):
    """No mapped balances → every row is zero, and the renderer
    suppresses zero-value rows so the grid comes back empty. Readers
    should never see a wall of $0.00 lines for a structure no facts
    populate."""
    hierarchy = [
      _HierarchyNode(
        element_id="root",
        qname="fac:Revenues",
        name="Revenues",
        classification="revenue",
        balance_type="credit",
        is_abstract=True,
        depth=0,
        children=[
          _HierarchyNode(
            element_id="rev",
            qname="us-gaap:Revenues",
            name="Revenue",
            classification="revenue",
            balance_type="credit",
            is_abstract=False,
            depth=1,
          ),
        ],
      )
    ]

    rows = _build_rows(hierarchy, [{}], {})
    assert rows == []

  def test_multi_period(self):
    """Multiple period columns should produce values list per row."""
    hierarchy = [
      _HierarchyNode(
        element_id="rev",
        qname="us-gaap:Revenues",
        name="Revenue",
        classification="revenue",
        balance_type="credit",
        is_abstract=False,
        depth=0,
      ),
    ]

    current = self._make_balances({"rev": 500.0})
    prior = self._make_balances({"rev": 400.0})
    rows = _build_rows(hierarchy, [current, prior], {})

    assert len(rows) == 1
    assert rows[0].values == [500.0, 400.0]

  def test_single_period(self):
    """Single period produces one-element values list."""
    hierarchy = [
      _HierarchyNode(
        element_id="rev",
        qname="us-gaap:Revenues",
        name="Revenue",
        classification="revenue",
        balance_type="credit",
        is_abstract=False,
        depth=0,
      ),
    ]

    current = self._make_balances({"rev": 500.0})
    rows = _build_rows(hierarchy, [current], {})

    assert len(rows) == 1
    assert rows[0].values == [500.0]

  def test_calculation_elements(self):
    """Computed elements resolve via calculation associations."""
    hierarchy = [
      _HierarchyNode(
        element_id="root",
        qname="fac:Revenues",
        name="Revenues",
        classification="revenue",
        balance_type="credit",
        is_abstract=True,
        depth=0,
        children=[
          _HierarchyNode(
            element_id="revenue",
            qname="us-gaap:Revenue",
            name="Revenue",
            classification="revenue",
            balance_type="credit",
            is_abstract=False,
            depth=1,
          ),
          _HierarchyNode(
            element_id="cogs",
            qname="us-gaap:COGS",
            name="Cost of Revenue",
            classification="expense",
            balance_type="debit",
            is_abstract=False,
            depth=1,
          ),
          _HierarchyNode(
            element_id="gross_profit",
            qname="us-gaap:GrossProfit",
            name="Gross Profit",
            classification="revenue",
            balance_type="credit",
            is_abstract=False,
            depth=1,
          ),
        ],
      )
    ]

    current = self._make_balances({"revenue": 1000.0, "cogs": 400.0}, "credit")
    # COGS is debit-normal, set it separately
    current["cogs"] = _Balance(
      "cogs", "us-gaap:COGS", "COGS", "expense", "debit", 400.0, 0.0, 400.0
    )

    calculations = {
      "gross_profit": [("revenue", 1.0), ("cogs", -1.0)],
    }

    rows = _build_rows(hierarchy, [current], calculations)

    assert len(rows) == 4
    # Post-order: leaves first, then parent.
    assert rows[0].element_name == "Revenue"
    assert rows[0].values == [1000.0]
    assert rows[1].element_name == "Cost of Revenue"
    assert rows[1].values == [400.0]
    # Gross Profit is a calc-DAG target — flagged as subtotal even though
    # its summands (Revenue, COGS) are siblings, not children.
    assert rows[2].element_name == "Gross Profit"
    assert rows[2].values == [600.0]
    assert rows[2].is_subtotal is True
    # Root parent rolls up its concrete-fact children (Revenue + COGS),
    # NOT Gross Profit (which would double-count).
    assert rows[3].element_name == "Revenues"
    assert rows[3].is_subtotal is True

  def test_chained_calculations(self):
    """Calculations can reference other calculated elements."""
    hierarchy = [
      _HierarchyNode(
        element_id="root",
        qname="report:Root",
        name="Root",
        classification="revenue",
        balance_type="credit",
        is_abstract=True,
        depth=0,
        children=[
          _HierarchyNode(
            element_id="a",
            qname="a",
            name="A",
            classification="revenue",
            balance_type="credit",
            is_abstract=False,
            depth=1,
          ),
          _HierarchyNode(
            element_id="b",
            qname="b",
            name="B",
            classification="expense",
            balance_type="debit",
            is_abstract=False,
            depth=1,
          ),
          _HierarchyNode(
            element_id="subtotal",
            qname="subtotal",
            name="Subtotal",
            classification="revenue",
            balance_type="credit",
            is_abstract=False,
            depth=1,
          ),
          _HierarchyNode(
            element_id="c",
            qname="c",
            name="C",
            classification="expense",
            balance_type="debit",
            is_abstract=False,
            depth=1,
          ),
          _HierarchyNode(
            element_id="total",
            qname="total",
            name="Total",
            classification="revenue",
            balance_type="credit",
            is_abstract=False,
            depth=1,
          ),
        ],
      )
    ]

    current = self._make_balances({"a": 100.0}, "credit")
    current["b"] = _Balance("b", "b", "B", "expense", "debit", 30.0, 0.0, 30.0)
    current["c"] = _Balance("c", "c", "C", "expense", "debit", 10.0, 0.0, 10.0)

    # subtotal = a - b, total = subtotal - c (chained)
    calculations = {
      "subtotal": [("a", 1.0), ("b", -1.0)],
      "total": [("subtotal", 1.0), ("c", -1.0)],
    }

    rows = _build_rows(hierarchy, [current], calculations)

    subtotal_row = next(r for r in rows if r.element_id == "subtotal")
    total_row = next(r for r in rows if r.element_id == "total")
    assert subtotal_row.values == [70.0]  # 100 - 30
    assert total_row.values == [60.0]  # 70 - 10

  def test_calculation_multi_period(self):
    """Calculations resolve correctly across multiple periods."""
    hierarchy = [
      _HierarchyNode(
        element_id="root",
        qname="report:Root",
        name="Root",
        classification="revenue",
        balance_type="credit",
        is_abstract=True,
        depth=0,
        children=[
          _HierarchyNode(
            element_id="rev",
            qname="rev",
            name="Revenue",
            classification="revenue",
            balance_type="credit",
            is_abstract=False,
            depth=1,
          ),
          _HierarchyNode(
            element_id="cogs",
            qname="cogs",
            name="COGS",
            classification="expense",
            balance_type="debit",
            is_abstract=False,
            depth=1,
          ),
          _HierarchyNode(
            element_id="gp",
            qname="gp",
            name="Gross Profit",
            classification="revenue",
            balance_type="credit",
            is_abstract=False,
            depth=1,
          ),
        ],
      )
    ]

    p1 = self._make_balances({"rev": 1000.0}, "credit")
    p1["cogs"] = _Balance("cogs", "cogs", "COGS", "expense", "debit", 400.0, 0.0, 400.0)

    p2 = self._make_balances({"rev": 800.0}, "credit")
    p2["cogs"] = _Balance("cogs", "cogs", "COGS", "expense", "debit", 350.0, 0.0, 350.0)

    calculations = {"gp": [("rev", 1.0), ("cogs", -1.0)]}

    rows = _build_rows(hierarchy, [p1, p2], calculations)

    gp_row = next(r for r in rows if r.element_id == "gp")
    assert gp_row.values == [600.0, 450.0]  # 1000-400, 800-350

  def test_calc_subtotal_present_when_one_source_absent(self):
    """Calc-DAG presence propagation: a subtotal whose calc has one present
    source and one absent source is computed (absent = 0) AND marked present,
    so it still renders — a single-account trial balance produces its
    subtotal rather than dropping out. Regression guard for the presence-set
    propagation in ``_build_rows`` pass 2."""
    hierarchy = [
      _HierarchyNode(
        element_id="rev",
        qname="rev",
        name="Revenue",
        classification="revenue",
        balance_type="credit",
        is_abstract=False,
        depth=0,
      ),
      _HierarchyNode(
        element_id="cogs",
        qname="cogs",
        name="COGS",
        classification="expense",
        balance_type="debit",
        is_abstract=False,
        depth=0,
      ),
      _HierarchyNode(
        element_id="gp",
        qname="gp",
        name="Gross Profit",
        classification="revenue",
        balance_type="credit",
        is_abstract=False,
        depth=0,
      ),
    ]
    # Only Revenue is reported; COGS is absent (no fact at all, not a 0).
    balances = self._make_balances({"rev": 1000.0}, "credit")
    calculations = {"gp": [("rev", 1.0), ("cogs", -1.0)]}

    rows = _build_rows(hierarchy, [balances], calculations)
    by_id = {r.element_id: r for r in rows}

    # GP = 1000 - 0, marked present (a source is present), so it renders.
    assert "gp" in by_id
    assert by_id["gp"].values == [1000.0]
    assert by_id["gp"].is_subtotal is True
    # Absent COGS (→ 0) is suppressed as an all-zero row.
    assert "cogs" not in by_id


class TestInferPeriodType:
  def test_balance_sheet_items_are_instant(self):
    assert _infer_period_type("asset") == "instant"
    assert _infer_period_type("liability") == "instant"
    assert _infer_period_type("equity") == "instant"

  def test_income_items_are_duration(self):
    assert _infer_period_type("revenue") == "duration"
    assert _infer_period_type("expense") == "duration"


class TestFactsToBalanceDict:
  def test_filters_by_period(self):
    facts = [
      ReportFact(
        element_id="rev1",
        element_qname="us-gaap:Revenue",
        element_name="Revenue",
        classification="revenue",
        balance_type="credit",
        value=500.0,
        period_start=date(2026, 1, 1),
        period_end=date(2026, 3, 31),
        period_type="duration",
      ),
      ReportFact(
        element_id="rev1",
        element_qname="us-gaap:Revenue",
        element_name="Revenue",
        classification="revenue",
        balance_type="credit",
        value=400.0,
        period_start=date(2025, 10, 3),
        period_end=date(2025, 12, 31),
        period_type="duration",
      ),
    ]

    current = _facts_to_balance_dict(facts, date(2026, 1, 1), date(2026, 3, 31))
    assert len(current) == 1
    assert current["rev1"].net_balance == 500.0

    prior = _facts_to_balance_dict(facts, date(2025, 10, 3), date(2025, 12, 31))
    assert len(prior) == 1
    assert prior["rev1"].net_balance == 400.0

  def test_empty_for_no_matching_period(self):
    facts = [
      ReportFact(
        element_id="rev1",
        element_qname="us-gaap:Revenue",
        element_name="Revenue",
        classification="revenue",
        balance_type="credit",
        value=500.0,
        period_start=date(2026, 1, 1),
        period_end=date(2026, 3, 31),
        period_type="duration",
      ),
    ]

    result = _facts_to_balance_dict(facts, date(2025, 1, 1), date(2025, 3, 31))
    assert len(result) == 0


# TestDeriveClosedThroughFromLedger removed — the helper it tested
# (`_derive_closed_through_from_ledger`) was deleted along with
# `_ledger_has_re_postings`. The synthetic retained-earnings close now
# always runs from inception, because real closing entries zero out the
# rev/exp accounts they close so the cumulative sum naturally returns
# only the still-unclosed portion. See the module docstring of
# `_close_prior_periods_to_retained_earnings` for the full argument.


class TestClosePriorPeriodsToRetainedEarnings:
  """Pins the retained-earnings math for the three data shapes the
  private OLTP path can produce.

  The SQL query itself is trivial (SUM aggregation); the risk surface
  is the Python arithmetic that subtracts current-period NI from the
  cumulative total and adds the remainder to retained earnings. These
  tests mock `session.execute` with canned rows representing each
  scenario and assert the resulting RE fact value.
  """

  MAPPING_ID = "struct_coa_mapping"
  PERIOD_START = date(2026, 1, 1)
  PERIOD_END = date(2026, 1, 31)

  def _mock_session(self, revenue_cents: int, expense_cents: int) -> MagicMock:
    """Mock an extensions_session that returns cumulative rev/exp rows.

    Amounts are in cents (minor currency units) because that's what the
    line_items table stores. `cents_to_dollars` converts during read.
    """
    rows = []
    if revenue_cents:
      rows.append(
        SimpleNamespace(
          # qname is required for the equity-flow-reducer check that
          # runs ahead of the classification branch (per fix #11 — the
          # close logic now inspects qname to detect dividend / buyback
          # concepts). Synthetic test rows use canonical us-gaap qnames
          # that the equity-flow-reducer check will not match.
          # source_id: the cumulative close dedupes by SOURCE account
          # (mapping fan-out must count postings once); one distinct
          # source per row = the plain single-mapped shape.
          source_id="src_revenue_account",
          qname="us-gaap:Revenues",
          classification="revenue",
          balance_type="credit",
          total_debits=0,
          total_credits=revenue_cents,
        )
      )
    if expense_cents:
      rows.append(
        SimpleNamespace(
          source_id="src_expense_account",
          qname="us-gaap:OperatingExpenses",
          classification="expense",
          balance_type="debit",
          total_debits=expense_cents,
          total_credits=0,
        )
      )
    session = MagicMock()
    session.execute.return_value = iter(rows)
    return session

  def _current_period_facts(self, revenue: float, expense: float) -> list[ReportFact]:
    """Build a minimal facts list for the current period after
    `_close_to_retained_earnings` has already run.

    Matches what `generate_report_facts` passes into
    `_close_prior_periods_to_retained_earnings` — revenue and expense
    facts for the current period plus the RE fact created by the
    current-period close.
    """
    facts = [
      ReportFact(
        element_id="elem_gaap_revenues",
        element_qname="us-gaap:Revenues",
        element_name="Revenue",
        classification="revenue",
        balance_type="credit",
        value=revenue,
        period_start=self.PERIOD_START,
        period_end=self.PERIOD_END,
        period_type="duration",
      ),
      ReportFact(
        element_id="elem_gaap_operating_expenses",
        element_qname="us-gaap:OperatingExpenses",
        element_name="Operating Expenses",
        classification="expense",
        balance_type="debit",
        value=expense,
        period_start=self.PERIOD_START,
        period_end=self.PERIOD_END,
        period_type="duration",
      ),
    ]
    _close_to_retained_earnings(facts, self.PERIOD_START, self.PERIOD_END)
    return facts

  def _get_re_fact(self, facts: list[ReportFact]) -> ReportFact:
    return next(
      f for f in facts if "retainedearnings" in (f.element_qname or "").lower()
    )

  def test_qb_history_no_closes(self):
    """QuickBooks shape: 12 months of history with no closing entries.

    QB soft-closes — it never posts year-end journal entries. A 3-year
    history means the cumulative rev/exp query returns everything from
    inception, and RE must roll up all of that prior-period NI.

    Scenario: 12 prior months at $10k rev / $6k exp = $4k NI each,
    plus a current month at $10k rev / $6k exp = $4k NI.
    Cumulative: 13 * $10k rev, 13 * $6k exp → cumulative NI = $52k.
    Current period NI is $4k (already added to RE by
    `_close_to_retained_earnings`), so prior-period NI = $48k rolled
    into the existing RE fact. Final RE = $4k + $48k = $52k.
    """
    facts = self._current_period_facts(revenue=10_000.0, expense=6_000.0)
    # Sanity check: current-period close set RE = $4k
    assert self._get_re_fact(facts).value == 4_000.0

    session = self._mock_session(
      revenue_cents=13_000_000,  # 13 * $10k
      expense_cents=7_800_000,  # 13 * $6k
    )
    _close_prior_periods_to_retained_earnings(
      session, self.MAPPING_ID, facts, self.PERIOD_START, self.PERIOD_END
    )

    re = self._get_re_fact(facts)
    assert re.value == 52_000.0, (
      "RE should contain cumulative NI from inception; this is the "
      "exact QB-history shape Risk 1 flagged as untested."
    )

  def test_post_real_close_is_noop(self):
    """After a well-formed closing entry, cumulative rev/exp are zero.

    Real closing entries (roboledger `close_period`, manual year-end
    JEs) zero out the rev/exp accounts they close:
        DR Revenue 100k / CR Expense 60k / CR RE 40k
    After this, `SUM(debits) - SUM(credits)` on rev/exp accounts for
    closed periods is zero, so the cumulative query returns only
    still-unclosed activity. If *everything* is closed, the query
    returns 0 rows or only the current period's activity.

    Scenario: all prior periods real-closed (zeroed). Cumulative query
    returns only the current month's $10k rev / $6k exp. Current NI =
    prior_NI, so prior_NI = 0 and the function early-returns.
    """
    facts = self._current_period_facts(revenue=10_000.0, expense=6_000.0)
    re_before = self._get_re_fact(facts).value

    session = self._mock_session(
      revenue_cents=1_000_000,  # current period only
      expense_cents=600_000,
    )
    _close_prior_periods_to_retained_earnings(
      session, self.MAPPING_ID, facts, self.PERIOD_START, self.PERIOD_END
    )

    assert self._get_re_fact(facts).value == re_before, (
      "Real closing entries zero out rev/exp; cumulative NI equals "
      "current NI so prior-period NI is zero — function must be a no-op."
    )

  def test_partial_close_rolls_only_unclosed(self):
    """Only some periods are real-closed; unclosed ones roll into RE.

    Scenario: 6 months were real-closed (zeroed out), 6 months plus
    the current month are unclosed. Cumulative query returns the
    7 months of unclosed activity: $70k rev, $42k exp → $28k NI.
    Current month is $4k (already in RE). Prior periods to roll:
    $28k - $4k = $24k.

    This is the "mixed" scenario that the old
    `_derive_closed_through_from_ledger` code path tried to handle
    with a lower-bound filter on posting_date. The simpler "from
    inception" approach gets the same answer naturally because the
    closed periods contribute zero to the sum.
    """
    facts = self._current_period_facts(revenue=10_000.0, expense=6_000.0)

    session = self._mock_session(
      revenue_cents=7_000_000,  # 7 unclosed months at $10k
      expense_cents=4_200_000,  # 7 unclosed months at $6k
    )
    _close_prior_periods_to_retained_earnings(
      session, self.MAPPING_ID, facts, self.PERIOD_START, self.PERIOD_END
    )

    re = self._get_re_fact(facts)
    assert re.value == 28_000.0, (
      "Partial close: RE = current-period NI ($4k already posted) + "
      "unclosed prior-period NI ($24k) = $28k total."
    )

  def test_creates_re_fact_when_none_exists(self):
    """If the current period has no rev/exp activity, the current-period
    close is a no-op and no RE fact is created. The prior-period close
    must still create an RE fact from the cumulative query.
    """
    # No revenue/expense facts — current period is empty
    facts: list[ReportFact] = []
    _close_to_retained_earnings(facts, self.PERIOD_START, self.PERIOD_END)
    assert facts == [], "No RE fact yet — current period had no activity"

    session = self._mock_session(
      revenue_cents=13_000_000,
      expense_cents=7_800_000,
    )
    _close_prior_periods_to_retained_earnings(
      session, self.MAPPING_ID, facts, self.PERIOD_START, self.PERIOD_END
    )

    re = self._get_re_fact(facts)
    assert re.value == 52_000.0
    assert re.period_start == self.PERIOD_START
    assert re.period_end == self.PERIOD_END
    assert re.period_type == "instant"
    assert re.classification == "equity"

  def test_anonymous_fallback_row_uses_the_close_target_label(self):
    facts: list[ReportFact] = []
    session = self._mock_session(revenue_cents=1_000_000, expense_cents=600_000)
    _close_prior_periods_to_retained_earnings(
      session,
      self.MAPPING_ID,
      facts,
      self.PERIOD_START,
      self.PERIOD_END,
      close_target_qname="rs-gaap:PartnersCapital",
    )

    (row,) = facts
    assert row.element_qname == "rs-gaap:PartnersCapital"
    assert row.element_name == "Partners' Capital"

  def test_loss_position_reduces_re(self):
    """Cumulative expenses exceed revenue — prior-period NI is negative
    and reduces RE. Verifies sign handling.
    """
    facts = self._current_period_facts(revenue=10_000.0, expense=6_000.0)

    # 13 months total: $130k rev, $156k exp → cumulative NI = -$26k
    # Current period NI = $4k, so prior_NI = -$30k
    # RE = $4k + (-$30k) = -$26k
    session = self._mock_session(
      revenue_cents=13_000_000,
      expense_cents=15_600_000,
    )
    _close_prior_periods_to_retained_earnings(
      session, self.MAPPING_ID, facts, self.PERIOD_START, self.PERIOD_END
    )

    assert self._get_re_fact(facts).value == -26_000.0


class TestFormAwareCloseTarget:
  """Derived cumulative earnings close to the active Style's earnings-home
  concept — CORP→RetainedEarnings, PART→PartnersCapital, LLC→MembersEquity.
  Exactly one target per Style (a single passed qname), matched exactly so
  the routing is deterministic (no "scan equity, pick first")."""

  PS = date(2026, 1, 1)
  PE = date(2026, 1, 31)

  def _equity(self, qname: str, value: float = 0.0) -> ReportFact:
    return ReportFact(
      element_id=f"elem_{qname}",
      element_qname=qname,
      element_name=qname,
      classification="equity",
      balance_type="credit",
      value=value,
      period_start=self.PS,
      period_end=self.PE,
      period_type="instant",
    )

  def _flow(self, classification: str, value: float) -> ReportFact:
    return ReportFact(
      element_id=f"elem_{classification}",
      element_qname=f"rs-gaap:{classification}",
      element_name=classification,
      classification=classification,
      balance_type="credit" if classification == "revenue" else "debit",
      value=value,
      period_start=self.PS,
      period_end=self.PE,
      period_type="duration",
    )

  def test_find_target_matches_passed_qname_not_other_equity(self):
    facts = [
      self._equity("rs-gaap:AdditionalPaidInCapital"),
      self._equity("rs-gaap:PartnersCapital"),
    ]
    target = _find_close_target(
      facts, self.PS, self.PE, close_target_qname="rs-gaap:PartnersCapital"
    )
    assert target is not None
    assert target.element_qname == "rs-gaap:PartnersCapital"

  def test_find_target_defaults_to_retained_earnings(self):
    facts = [
      self._equity("rs-gaap:PartnersCapital"),
      self._equity("rs-gaap:RetainedEarningsAccumulatedDeficit"),
    ]
    target = _find_close_target(facts, self.PS, self.PE)
    assert target is not None
    assert target.element_qname == "rs-gaap:RetainedEarningsAccumulatedDeficit"

  def test_find_target_none_when_target_absent(self):
    facts = [self._equity("rs-gaap:AdditionalPaidInCapital")]
    assert (
      _find_close_target(
        facts, self.PS, self.PE, close_target_qname="rs-gaap:PartnersCapital"
      )
      is None
    )

  def test_close_routes_net_income_to_partners_capital(self):
    # Partnership: 49,800 contributed capital + 28,387 NI → 78,187 (the
    # exact figures from the live partnership demo that previously didn't foot).
    facts = [
      self._equity("rs-gaap:PartnersCapital", 49_800.0),
      self._flow("revenue", 175_000.0),
      self._flow("expense", 146_613.0),
    ]
    _close_to_retained_earnings(
      facts, self.PS, self.PE, close_target_qname="rs-gaap:PartnersCapital"
    )
    pc = next(f for f in facts if f.element_qname == "rs-gaap:PartnersCapital")
    assert pc.value == 78_187.0

  def test_close_defaults_route_to_retained_earnings(self):
    facts = [
      self._equity("rs-gaap:RetainedEarningsAccumulatedDeficit", 0.0),
      self._flow("revenue", 100.0),
      self._flow("expense", 40.0),
    ]
    _close_to_retained_earnings(facts, self.PS, self.PE)
    re = next(f for f in facts if "RetainedEarnings" in f.element_qname)
    assert re.value == 60.0

  def test_close_fallback_row_uses_target_qname_and_label(self):
    # No materialized target fact → anonymous fallback carries the form's
    # qname AND a form-appropriate label (not the corporate "Retained
    # Earnings" string).
    facts = [self._flow("revenue", 100.0), self._flow("expense", 40.0)]
    _close_to_retained_earnings(
      facts, self.PS, self.PE, close_target_qname="rs-gaap:MembersEquity"
    )
    appended = next(f for f in facts if f.classification == "equity")
    assert appended.element_qname == "rs-gaap:MembersEquity"
    assert appended.element_name == "Members' Equity"
    assert appended.value == 60.0


class TestInferClassification:
  """Qname/balance_type fallback for elements without FASB traits.

  Reference taxonomies (FAC, rs-gaap, rs-gaap-type-subtype) often ship without
  the elementsOfFinancialStatements trait wired. The close-to-RE
  pipeline depends on classification to compute Net Income; this
  fallback restores it from the qname + balance_type.
  """

  def test_revenue_inferred_from_qname_and_credit_balance(self):
    assert _infer_classification("fac:Revenues", "credit") == "revenue"
    assert _infer_classification("us-gaap:SalesRevenueNet", "credit") == "revenue"

  def test_expense_inferred_from_debit_balance_and_token(self):
    assert _infer_classification("fac:CostsAndExpenses", "debit") == "expense"
    assert _infer_classification("us-gaap:DepreciationExpense", "debit") == "expense"
    assert _infer_classification("us-gaap:LossOnDisposal", "debit") == "expense"

  def test_equity_takes_precedence_over_liability_for_credit_capital(self):
    assert _infer_classification("fac:Equity", "credit") == "equity"
    assert (
      _infer_classification("us-gaap:RetainedEarningsAccumulatedDeficit", "credit")
      == "equity"
    )

  def test_asset_inferred_from_debit_balance_and_token(self):
    assert _infer_classification("fac:CurrentAssets", "debit") == "asset"
    assert _infer_classification("fac:FixedAssets", "debit") == "asset"

  def test_liability_inferred_from_credit_balance_and_token(self):
    assert _infer_classification("fac:CurrentLiabilities", "credit") == "liability"

  def test_returns_none_for_unrecognized_qname(self):
    assert _infer_classification("fac:Foo", "debit") is None
    assert _infer_classification(None, "debit") is None
    assert _infer_classification("", "credit") is None


class TestFindCloseTarget:
  """Resolution order: seed RE → us-gaap-shaped RE → any equity fact."""

  P_START = date(2026, 1, 1)
  P_END = date(2026, 12, 31)

  def _equity_fact(self, *, qname: str, value: float, element_id: str) -> ReportFact:
    return ReportFact(
      element_id=element_id,
      element_qname=qname,
      element_name=qname,
      classification="equity",
      balance_type="credit",
      value=value,
      period_start=self.P_START,
      period_end=self.P_END,
      period_type="instant",
    )

  def test_matches_retainedearnings_qname(self):
    """Canonical case: rs-gaap:RetainedEarningsAccumulatedDeficit wins."""
    re = self._equity_fact(
      qname="rs-gaap:RetainedEarningsAccumulatedDeficit",
      value=100.0,
      element_id="elem_xyz",
    )
    apic = self._equity_fact(
      qname="rs-gaap:AdditionalPaidInCapital",
      value=200.0,
      element_id="elem_apic",
    )
    target = _find_close_target([apic, re], self.P_START, self.P_END)
    assert target is re

  def test_matches_retaineddeficit_qname(self):
    """Loose qname matcher: ``*RetainedDeficit*`` shape also wins."""
    re = self._equity_fact(
      qname="us-gaap:RetainedDeficit",
      value=100.0,
      element_id="elem_xyz",
    )
    target = _find_close_target([re], self.P_START, self.P_END)
    assert target is re

  def test_does_not_fall_back_to_generic_equity(self):
    """Without a RetainedEarnings-shaped fact, no close target is picked.

    Generic equity facts (APIC, fac:Equity, etc.) are NOT acceptable
    fallbacks under the rs-gaap-anchored architecture — dumping NI on
    APIC corrupts the equity composition. Caller appends a fresh
    anonymous RE fact instead.
    """
    apic = self._equity_fact(
      qname="rs-gaap:AdditionalPaidInCapital",
      value=49_800.0,
      element_id="elem_apic",
    )
    assert _find_close_target([apic], self.P_START, self.P_END) is None

  def test_returns_none_when_no_equity_fact(self):
    asset = ReportFact(
      element_id="a",
      element_qname="fac:CurrentAssets",
      element_name="Current Assets",
      classification="asset",
      balance_type="debit",
      value=100.0,
      period_start=self.P_START,
      period_end=self.P_END,
      period_type="instant",
    )
    assert _find_close_target([asset], self.P_START, self.P_END) is None


class TestCloseToRetainedEarningsRsGaap:
  """End-to-end: close NI into rs-gaap:RetainedEarningsAccumulatedDeficit."""

  P_START = date(2025, 1, 1)
  P_END = date(2025, 12, 31)

  def _fact(
    self,
    *,
    qname: str,
    classification: str,
    balance_type: str,
    value: float,
    element_id: str,
    period_type: str = "duration",
  ) -> ReportFact:
    return ReportFact(
      element_id=element_id,
      element_qname=qname,
      element_name=qname,
      classification=classification,
      balance_type=balance_type,
      value=value,
      period_start=self.P_START,
      period_end=self.P_END,
      period_type=period_type,
    )

  def test_net_income_added_to_rs_gaap_re(self):
    """When an rs-gaap RE fact exists, close routes NI to it."""
    facts = [
      self._fact(
        qname="rs-gaap:SalesRevenueNet",
        classification="revenue",
        balance_type="credit",
        value=192_500.0,
        element_id="r",
      ),
      self._fact(
        qname="rs-gaap:SellingGeneralAndAdministrativeExpense",
        classification="expense",
        balance_type="debit",
        value=157_950.0,
        element_id="c",
      ),
      self._fact(
        qname="rs-gaap:RetainedEarningsAccumulatedDeficit",
        classification="equity",
        balance_type="credit",
        value=0.0,
        element_id="re",
        period_type="instant",
      ),
    ]

    _close_to_retained_earnings(facts, self.P_START, self.P_END)

    re = next(
      f
      for f in facts
      if f.element_qname == "rs-gaap:RetainedEarningsAccumulatedDeficit"
    )
    assert re.value == 192_500.0 - 157_950.0
    # No phantom legacy RE fact created.
    assert not any(f.element_id == "elem_gaap_retained_earnings" for f in facts)


class TestDefaultFamilyFooting:
  """The default family (BSC-{CORP|PART|LLC}-IS02-CF1) must foot after the
  form-aware close: Assets = Liabilities + Equity, with net income folded
  into the form's earnings home (CORP→RetainedEarnings,
  PART→PartnersCapital, LLC→MembersEquity). Pins the equity-form axis so a
  form's earnings never land in another form's equity account."""

  PS = date(2025, 1, 1)
  PE = date(2025, 12, 31)

  # (form label, close-target equity concept)
  _FORMS = [
    ("CORP", "rs-gaap:RetainedEarningsAccumulatedDeficit"),
    ("PART", "rs-gaap:PartnersCapital"),
    ("LLC", "rs-gaap:MembersEquity"),
  ]

  def _fact(
    self, qname, classification, balance_type, value, period_type="duration"
  ) -> ReportFact:
    return ReportFact(
      element_id=qname,
      element_qname=qname,
      element_name=qname,
      classification=classification,
      balance_type=balance_type,
      value=value,
      period_start=self.PS,
      period_end=self.PE,
      period_type=period_type,
    )

  def test_accounting_equation_holds_for_each_form(self) -> None:
    for form, close_target in self._FORMS:
      # Balanced double-entry fixture: Cash 1000 = AP 400 + Equity 600,
      # where Equity 600 = contributed 0 + net income (Rev 1000 - Exp 400).
      facts = [
        self._fact(
          "rs-gaap:CashAndCashEquivalentsAtCarryingValue",
          "asset",
          "debit",
          1000.0,
          "instant",
        ),
        self._fact(
          "rs-gaap:AccountsPayableCurrent", "liability", "credit", 400.0, "instant"
        ),
        self._fact(close_target, "equity", "credit", 0.0, "instant"),
        self._fact("rs-gaap:SalesRevenueNet", "revenue", "credit", 1000.0),
        self._fact(
          "rs-gaap:SellingGeneralAndAdministrativeExpense", "expense", "debit", 400.0
        ),
      ]

      _close_to_retained_earnings(
        facts, self.PS, self.PE, close_target_qname=close_target
      )

      # Net income folded into the form's earnings home.
      target = next(f for f in facts if f.element_qname == close_target)
      assert target.value == 600.0, form

      # Balance-sheet classifications foot (revenue/expense are temporary
      # accounts now closed into equity, so they're excluded).
      assets = sum(f.value for f in facts if f.classification == "asset")
      liabilities = sum(f.value for f in facts if f.classification == "liability")
      equity = sum(f.value for f in facts if f.classification == "equity")
      assert assets == liabilities + equity, (
        f"{form}: Assets {assets} != Liabilities {liabilities} + Equity {equity}"
      )


class TestPpeNetSynthesisAuditOnly:
  """PP&E Gross + Accumulated Depreciation, once consumed by
  ``_synthesize_ppe_net_facts`` to produce PropertyPlantAndEquipmentNet, must
  be flagged ``audit_only`` so the render roll-up doesn't ALSO resolve them
  into the noncurrent section and double-count PP&E (the footing bug where
  AssetsNoncurrent rendered Gross + Net)."""

  PS = date(2025, 1, 1)
  PE = date(2025, 12, 31)
  _NET_ID, _GROSS_ID, _AD_ID = "net1", "gross1", "ad1"
  _GROSS_Q = "rs-gaap:PropertyPlantAndEquipmentGross"
  _AD_Q = (
    "rs-gaap:AccumulatedDepreciationDepletionAndAmortizationPropertyPlantAndEquipment"
  )

  def _session(self) -> MagicMock:
    session = MagicMock()
    net_res = MagicMock()
    net_res.fetchone.return_value = (self._NET_ID, "debit")
    src_res = MagicMock()
    src_res.fetchall.return_value = [
      (self._GROSS_Q, self._GROSS_ID),
      (self._AD_Q, self._AD_ID),
    ]
    session.execute.side_effect = [net_res, src_res]
    return session

  def _detail(self, eid: str, qname: str, value: float) -> ReportFact:
    return ReportFact(
      element_id=eid,
      element_qname=qname,
      element_name=qname,
      classification="asset",
      balance_type="debit",
      value=value,
      period_start=self.PS,
      period_end=self.PE,
      period_type="instant",
    )

  def test_synthesizes_net_and_flags_components_audit_only(self) -> None:
    facts = [
      self._detail(self._GROSS_ID, self._GROSS_Q, 6300.0),
      self._detail(self._AD_ID, self._AD_Q, 158.33),
    ]
    _synthesize_ppe_net_facts(
      self._session(), facts, [PeriodSpec(self.PS, self.PE, "FY2025")]
    )
    net = next(
      f for f in facts if f.element_qname == "rs-gaap:PropertyPlantAndEquipmentNet"
    )
    assert net.value == 6300.0 - 158.33
    assert net.audit_only is False
    # The consumed components are now audit-only.
    gross = next(f for f in facts if f.element_id == self._GROSS_ID)
    ad = next(f for f in facts if f.element_id == self._AD_ID)
    assert gross.audit_only is True
    assert ad.audit_only is True

  def test_direct_net_present_skips_synthesis_but_flags_components(self) -> None:
    """Early-continue path: a direct PropertyPlantAndEquipmentNet fact already
    exists (e.g. an all-in-Net mapping), so synthesis is skipped — but any
    stray Gross/AD facts must STILL be flagged audit_only so the render
    roll-up doesn't double-count them, and no duplicate Net fact is created."""
    direct_net = self._detail(
      self._NET_ID, "rs-gaap:PropertyPlantAndEquipmentNet", 4766.70
    )
    facts = [
      direct_net,
      self._detail(self._GROSS_ID, self._GROSS_Q, 6300.0),
      self._detail(self._AD_ID, self._AD_Q, 158.33),
    ]
    _synthesize_ppe_net_facts(
      self._session(), facts, [PeriodSpec(self.PS, self.PE, "FY2025")]
    )
    # No duplicate Net fact — the direct one is left untouched.
    nets = [
      f for f in facts if f.element_qname == "rs-gaap:PropertyPlantAndEquipmentNet"
    ]
    assert len(nets) == 1
    assert nets[0].value == 4766.70
    assert direct_net.audit_only is False
    # Stray components still flagged so they don't roll up into the BS.
    assert next(f for f in facts if f.element_id == self._GROSS_ID).audit_only is True
    assert next(f for f in facts if f.element_id == self._AD_ID).audit_only is True


class TestRollUpSkipsAuditOnly:
  """``_roll_up_facts_to_structure`` drops ``audit_only`` facts entirely so a
  component already represented by a synthesized parent never resolves to an
  in-structure ancestor and double-counts."""

  def _fact(self, eid: str, audit_only: bool) -> ReportFact:
    return ReportFact(
      element_id=eid,
      element_qname=f"rs-gaap:{eid}",
      element_name=eid,
      classification="asset",
      balance_type="debit",
      value=100.0,
      period_start=date(2025, 1, 1),
      period_end=date(2025, 12, 31),
      period_type="instant",
      audit_only=audit_only,
    )

  def test_audit_only_fact_dropped_not_resolved(self) -> None:
    facts = [
      self._fact("inStructure", audit_only=False),
      self._fact("grossDetail", audit_only=True),
    ]
    # session is never consulted: the in-structure fact passes through and
    # the audit-only fact is dropped before ancestor resolution.
    result = _roll_up_facts_to_structure(MagicMock(), facts, {"inStructure"})
    ids = {f.element_id for f in result}
    assert ids == {"inStructure"}


# ── _is_equity_flow_reducer + dividend handling in close ─────────────────


class TestIsEquityFlowReducer:
  """Boolean check for the curated equity-reduction qname set."""

  def test_payments_of_dividends_recognized(self):
    assert _is_equity_flow_reducer("rs-gaap:PaymentsOfDividends") is True

  def test_payments_for_repurchase_recognized(self):
    assert _is_equity_flow_reducer("rs-gaap:PaymentsForRepurchaseOfCommonStock") is True

  def test_distributions_recognized(self):
    assert _is_equity_flow_reducer("rs-gaap:DistributionsMade") is True
    assert (
      _is_equity_flow_reducer(
        "rs-gaap:DistributionsMadeToLimitedLiabilityCompanyLlcMember"
      )
      is True
    )

  def test_revenues_not_recognized(self):
    """Revenue concepts must not be picked up — they have their own
    classification branch in the close logic."""
    assert _is_equity_flow_reducer("rs-gaap:Revenues") is False
    assert (
      _is_equity_flow_reducer(
        "rs-gaap:RevenueFromContractWithCustomerExcludingAssessedTax"
      )
      is False
    )

  def test_retained_earnings_not_recognized(self):
    """RetainedEarnings is the close *target*, not a flow that reduces it."""
    assert (
      _is_equity_flow_reducer("rs-gaap:RetainedEarningsAccumulatedDeficit") is False
    )

  def test_apic_not_recognized(self):
    """AdditionalPaidInCapital is a balance-sheet stock concept, not an
    equity-reduction flow."""
    assert _is_equity_flow_reducer("rs-gaap:AdditionalPaidInCapital") is False

  def test_none_qname_safe(self):
    """None must not crash the lookup."""
    assert _is_equity_flow_reducer(None) is False

  def test_set_is_frozenset(self):
    """The constant is frozen — accidental mutations from caller side
    would silently break the close logic for every tenant."""
    assert isinstance(_EQUITY_FLOW_REDUCER_QNAMES, frozenset)


class TestAppendEmptyEquityFactsAutoRE:
  """Regression pin: `_append_empty_equity_facts` always materializes
  ``rs-gaap:RetainedEarningsAccumulatedDeficit`` at $0 — even when no
  source CoA element maps to it.

  The QuickBooks / Xero / mini pattern: RE is *derived* from cumulative
  (revenue - expense - dividends) at render time, not a posted GL
  balance. Without this seed fact, `_close_to_retained_earnings` falls
  back to an anonymous fact whose element_id isn't in any presentation
  network and silently disappears from the rendered BS.

  Surfaced by the Seattle Method demo (mini has no source RE concept;
  cumulative NI must still close onto the BS for Assets = L+E).
  """

  MAPPING_ID = "struct_coa_mapping"
  PERIOD_START = date(2024, 1, 1)
  PERIOD_END = date(2024, 3, 31)
  RE_ELEMENT_ID = "elem_re_canonical"

  def _mock_session(self, mapped_equity_rows: list[SimpleNamespace]) -> MagicMock:
    """Two session.execute calls in order:

    1. Mapped-equity-target query (returns ``mapped_equity_rows``)
    2. Canonical RE lookup (returns the rs-gaap RE element row)
    """
    re_row = SimpleNamespace(
      id=self.RE_ELEMENT_ID,
      qname="rs-gaap:RetainedEarningsAccumulatedDeficit",
      name="Retained Earnings (Accumulated Deficit)",
      balance_type="credit",
    )
    re_lookup = MagicMock()
    re_lookup.fetchone.return_value = re_row

    session = MagicMock()
    session.execute.side_effect = [iter(mapped_equity_rows), re_lookup]
    return session

  def test_materializes_re_when_no_source_mapping(self):
    """mini-shape graph: no CoA element maps to RE. The auto-seed
    injects the canonical rs-gaap:RetainedEarningsAccumulatedDeficit
    at $0 so `_close_to_retained_earnings` has a real (not anonymous)
    close target."""
    session = self._mock_session(mapped_equity_rows=[])
    facts: list[ReportFact] = []

    _append_empty_equity_facts(
      session, self.MAPPING_ID, facts, self.PERIOD_START, self.PERIOD_END
    )

    assert len(facts) == 1
    re = facts[0]
    assert re.element_qname == "rs-gaap:RetainedEarningsAccumulatedDeficit"
    assert re.element_id == self.RE_ELEMENT_ID
    assert re.classification == "equity"
    assert re.balance_type == "credit"
    assert re.value == 0.0
    assert re.period_type == "instant"
    assert re.period_start == self.PERIOD_START
    assert re.period_end == self.PERIOD_END

  def test_does_not_duplicate_when_re_already_mapped(self):
    """Tenant maps a CoA element directly to rs-gaap RE. The mapped
    target gets materialized in the first loop; the auto-seed must NOT
    add a second copy (would create two equity facts at the same qname
    and confuse the close target picker)."""
    mapped_re = SimpleNamespace(
      id=self.RE_ELEMENT_ID,
      qname="rs-gaap:RetainedEarningsAccumulatedDeficit",
      name="Retained Earnings (Accumulated Deficit)",
      balance_type="credit",
      classification="equity",
    )
    session = self._mock_session(mapped_equity_rows=[mapped_re])
    facts: list[ReportFact] = []

    _append_empty_equity_facts(
      session, self.MAPPING_ID, facts, self.PERIOD_START, self.PERIOD_END
    )

    re_facts = [
      f
      for f in facts
      if f.element_qname == "rs-gaap:RetainedEarningsAccumulatedDeficit"
    ]
    assert len(re_facts) == 1, "Auto-seed must not double up on mapped RE"

  def test_coexists_with_other_mapped_equity(self):
    """APIC mapped (typical), RE not mapped. Both APIC and the
    auto-seeded RE should land in the facts list."""
    mapped_apic = SimpleNamespace(
      id="elem_apic",
      qname="rs-gaap:AdditionalPaidInCapital",
      name="Additional Paid In Capital",
      balance_type="credit",
      classification="equity",
    )
    session = self._mock_session(mapped_equity_rows=[mapped_apic])
    facts: list[ReportFact] = []

    _append_empty_equity_facts(
      session, self.MAPPING_ID, facts, self.PERIOD_START, self.PERIOD_END
    )

    qnames = {f.element_qname for f in facts}
    assert "rs-gaap:AdditionalPaidInCapital" in qnames
    assert "rs-gaap:RetainedEarningsAccumulatedDeficit" in qnames
    assert len(facts) == 2

  def test_unnamed_close_target_row_uses_the_close_target_label(self):
    pc_row = SimpleNamespace(
      id="elem_pc", qname="rs-gaap:PartnersCapital", name=None, balance_type=None
    )
    pc_lookup = MagicMock()
    pc_lookup.fetchone.return_value = pc_row
    session = MagicMock()
    session.execute.side_effect = [iter([]), pc_lookup]
    facts: list[ReportFact] = []

    _append_empty_equity_facts(
      session,
      self.MAPPING_ID,
      facts,
      self.PERIOD_START,
      self.PERIOD_END,
      close_target_qname="rs-gaap:PartnersCapital",
    )

    assert facts[0].element_name == "Partners' Capital"

  def test_no_re_when_element_missing_from_taxonomy(self):
    """Defensive: if the rs-gaap taxonomy isn't loaded
    (``elements`` lookup returns None), don't add a phantom fact."""
    re_lookup = MagicMock()
    re_lookup.fetchone.return_value = None
    session = MagicMock()
    session.execute.side_effect = [iter([]), re_lookup]
    facts: list[ReportFact] = []

    _append_empty_equity_facts(
      session, self.MAPPING_ID, facts, self.PERIOD_START, self.PERIOD_END
    )

    assert facts == []


class TestRootSortKey:
  """Regression pin: multi-root presentation hierarchies sort
  deterministically with conventional accounting order as the fallback.

  Surfaced by the rs-gaap Balance Sheet — Classified structure rendering
  Liabilities-first instead of Assets-first. Root cause: ``root_parent_ids``
  is a Python set with hash-dependent iteration order; without a
  deterministic secondary key the sort preserved that order. Single-root
  statements (IS / CF / SE) don't hit this path so they were unaffected.
  """

  ASSETS_ID = "elem_assets"
  L_AND_E_ID = "elem_liab_and_equity"
  EQUITY_ID = "elem_equity"

  ELEMENT_INFO = {
    ASSETS_ID: {"qname": "rs-gaap:Assets", "balance_type": "debit"},
    L_AND_E_ID: {
      "qname": "rs-gaap:LiabilitiesAndStockholdersEquity",
      "balance_type": "credit",
    },
    EQUITY_ID: {
      "qname": "rs-gaap:StockholdersEquity",
      "balance_type": "credit",
    },
  }

  def _sort_ids(
    self, ids: list[str], root_order: dict[str, float] | None = None
  ) -> list[str]:
    """Apply ``_root_sort_key`` and return the resulting id order."""
    order = root_order or {}
    return sorted(ids, key=lambda rid: _root_sort_key(rid, order, self.ELEMENT_INFO))

  def test_debit_root_sorts_before_credit_root(self):
    """Conventional BS order — Assets (debit) before
    LiabilitiesAndStockholdersEquity (credit) — emerges from the
    balance-type fallback when no explicit root_order rows exist."""
    # Pass IDs in deliberately-wrong (credit-first) order so the test
    # actually exercises the sort logic, not the input order.
    result = self._sort_ids([self.L_AND_E_ID, self.ASSETS_ID])
    assert result == [self.ASSETS_ID, self.L_AND_E_ID]

  def test_explicit_root_order_wins_over_balance_type(self):
    """Tenants who seed root_order rows override the balance-type
    fallback — pin a Liabilities-first layout if that's what their
    Reporting Style dictates."""
    root_order = {self.L_AND_E_ID: 1.0, self.ASSETS_ID: 2.0}
    result = self._sort_ids([self.ASSETS_ID, self.L_AND_E_ID], root_order)
    assert result == [self.L_AND_E_ID, self.ASSETS_ID]

  def test_qname_tiebreak_for_same_balance_type(self):
    """Two credit-balance roots — sort by qname so the order is stable
    across runs. ``StockholdersEquity`` < ``LiabilitiesAndStockholdersEquity``
    lexicographically? Actually 'L' < 'S' — so L+E comes first."""
    result = self._sort_ids([self.EQUITY_ID, self.L_AND_E_ID])
    assert result == [self.L_AND_E_ID, self.EQUITY_ID]

  def test_explicit_partial_order_doesnt_break_fallback(self):
    """One root has explicit order, two don't. The explicit-ordered
    root wins outright (its order_value < inf); the remaining two fall
    back to balance-type and then qname."""
    root_order = {self.EQUITY_ID: 0.0}  # Force equity first
    result = self._sort_ids(
      [self.ASSETS_ID, self.L_AND_E_ID, self.EQUITY_ID], root_order
    )
    assert result == [self.EQUITY_ID, self.ASSETS_ID, self.L_AND_E_ID]

  def test_unknown_balance_type_treated_as_credit(self):
    """A root whose element_info is missing (or balance_type is None)
    must not crash. Default to credit-priority so unknown roots sort
    after known debit roots — produces stable output without throwing."""
    info = dict(self.ELEMENT_INFO)
    info["elem_mystery"] = {"qname": "rs-gaap:MysteryRoot"}  # no balance_type
    result = sorted(
      [self.ASSETS_ID, "elem_mystery"],
      key=lambda rid: _root_sort_key(rid, {}, info),
    )
    # Mystery has no balance_type → bt_priority=1 (credit-tier);
    # Assets is debit → bt_priority=0 → wins.
    assert result == [self.ASSETS_ID, "elem_mystery"]

  def test_empty_element_info_doesnt_crash(self):
    """Defensive: if element_info is empty for a given root_id (race
    condition where the root was discovered but its row didn't load),
    the key still returns a comparable tuple."""
    key = _root_sort_key("elem_unknown", {}, {})
    assert key == (float("inf"), 1, "")


class TestCloseToRetainedEarningsWithDividends:
  """Dividend / distribution flows must reduce Retained Earnings on the BS.

  Regression test for the live finding on Harbinger Consultants: when a
  CoA Distributions account maps to rs-gaap:PaymentsOfDividends (correct
  for SE/CF presentation), the close logic must net the dividend out of
  RetainedEarnings or the balance sheet misbalances by the cumulative
  dividend amount.
  """

  P_START = date(2025, 1, 1)
  P_END = date(2025, 12, 31)

  def _fact(
    self,
    *,
    qname: str,
    classification: str,
    balance_type: str,
    value: float,
    element_id: str,
    period_type: str = "duration",
  ) -> ReportFact:
    return ReportFact(
      element_id=element_id,
      element_qname=qname,
      element_name=qname,
      classification=classification,
      balance_type=balance_type,
      value=value,
      period_start=self.P_START,
      period_end=self.P_END,
      period_type=period_type,
    )

  def _re_value(self, facts: list[ReportFact]) -> float:
    re = next(
      f
      for f in facts
      if f.element_qname == "rs-gaap:RetainedEarningsAccumulatedDeficit"
    )
    return re.value

  def test_dividend_reduces_retained_earnings(self):
    """NI = $40k revenue - $30k expenses = $10k; dividends -$2.5k;
    RE should land at $7.5k, not $10k."""
    facts = [
      self._fact(
        qname="rs-gaap:Revenues",
        classification="revenue",
        balance_type="credit",
        value=40_000.0,
        element_id="rev",
      ),
      self._fact(
        qname="rs-gaap:OperatingExpenses",
        classification="expense",
        balance_type="debit",
        value=30_000.0,
        element_id="exp",
      ),
      self._fact(
        qname="rs-gaap:PaymentsOfDividends",
        # qname-based detection — classification/balance_type don't drive
        # the equity-flow-reducer check (PaymentsOfDividends has no EFS
        # trait in seed data and is balance_type=credit, so the older
        # classification-based logic missed it entirely).
        classification="equity",
        balance_type="credit",
        value=-2_500.0,  # natural-signed negative per _natural_sign
        element_id="div",
      ),
      self._fact(
        qname="rs-gaap:RetainedEarningsAccumulatedDeficit",
        classification="equity",
        balance_type="credit",
        value=0.0,
        element_id="re",
        period_type="instant",
      ),
    ]

    _close_to_retained_earnings(facts, self.P_START, self.P_END)

    # Net income (10000) + dividend value (-2500) = 7500 net change to RE
    assert self._re_value(facts) == 7_500.0

  def test_dividend_alone_reduces_re_when_no_net_income(self):
    """A pure dividend payment with no revenue/expense activity still
    reduces RE. Guards against silently dropping the equity-reduction
    branch when net_income is otherwise zero."""
    facts = [
      self._fact(
        qname="rs-gaap:PaymentsOfDividends",
        classification="equity",
        balance_type="credit",
        value=-1_000.0,
        element_id="div",
      ),
      self._fact(
        qname="rs-gaap:RetainedEarningsAccumulatedDeficit",
        classification="equity",
        balance_type="credit",
        value=50_000.0,  # pre-existing RE from earlier closes
        element_id="re",
        period_type="instant",
      ),
    ]

    _close_to_retained_earnings(facts, self.P_START, self.P_END)

    # RE was 50000, dividend was -1000, so RE → 49000
    assert self._re_value(facts) == 49_000.0

  def test_buyback_also_reduces_re(self):
    """PaymentsForRepurchaseOfCommonStock must net out of RE the same
    way dividends do — it's the buyback variant of the same accounting
    treatment."""
    facts = [
      self._fact(
        qname="rs-gaap:PaymentsForRepurchaseOfCommonStock",
        classification="equity",
        balance_type="credit",
        value=-5_000.0,
        element_id="buy",
      ),
      self._fact(
        qname="rs-gaap:RetainedEarningsAccumulatedDeficit",
        classification="equity",
        balance_type="credit",
        value=10_000.0,
        element_id="re",
        period_type="instant",
      ),
    ]

    _close_to_retained_earnings(facts, self.P_START, self.P_END)

    assert self._re_value(facts) == 5_000.0

  def test_no_dividend_no_change(self):
    """Sanity check: revenue/expense-only close still produces the
    correct RE (no double-counting from the new branch)."""
    facts = [
      self._fact(
        qname="rs-gaap:Revenues",
        classification="revenue",
        balance_type="credit",
        value=20_000.0,
        element_id="rev",
      ),
      self._fact(
        qname="rs-gaap:OperatingExpenses",
        classification="expense",
        balance_type="debit",
        value=8_000.0,
        element_id="exp",
      ),
      self._fact(
        qname="rs-gaap:RetainedEarningsAccumulatedDeficit",
        classification="equity",
        balance_type="credit",
        value=0.0,
        element_id="re",
        period_type="instant",
      ),
    ]

    _close_to_retained_earnings(facts, self.P_START, self.P_END)

    assert self._re_value(facts) == 12_000.0

  def test_equity_stock_concept_does_not_reduce_re(self):
    """A non-flow equity fact (CommonStockValue, AdditionalPaidInCapital)
    must not be treated as an equity reducer. These are balance-sheet
    stock concepts whose value is the period-end balance, not a flow."""
    facts = [
      self._fact(
        qname="rs-gaap:Revenues",
        classification="revenue",
        balance_type="credit",
        value=10_000.0,
        element_id="rev",
      ),
      self._fact(
        qname="rs-gaap:AdditionalPaidInCapital",
        classification="equity",
        balance_type="credit",
        value=50_000.0,  # cumulative stock contributions
        element_id="apic",
        period_type="instant",
      ),
      self._fact(
        qname="rs-gaap:RetainedEarningsAccumulatedDeficit",
        classification="equity",
        balance_type="credit",
        value=0.0,
        element_id="re",
        period_type="instant",
      ),
    ]

    _close_to_retained_earnings(facts, self.P_START, self.P_END)

    # APIC must not affect RE — only net income should flow.
    assert self._re_value(facts) == 10_000.0


# ── _emit_net_income_facts ───────────────────────────────────────────────


def _bs_fact(
  element_id: str,
  classification: str,
  value: float,
  start: date,
  end: date,
) -> ReportFact:
  return ReportFact(
    element_id=element_id,
    element_qname="x:" + element_id,
    element_name=element_id,
    classification=classification,
    balance_type="debit" if classification == "expense" else "credit",
    value=value,
    period_start=start,
    period_end=end,
    period_type="duration",
  )


def _session_with_ni_lookup(ni_id: str = "ni_id", balance_type: str = "credit"):
  """Return a MagicMock session whose `execute().fetchone()` returns the
  rs-gaap:NetIncomeLoss element row used by `_emit_net_income_facts`."""
  session = MagicMock()
  session.execute.return_value.fetchone.return_value = (ni_id, balance_type)
  return session


class TestEmitNetIncomeFacts:
  P_START = date(2025, 1, 1)
  P_END = date(2025, 12, 31)

  def test_emits_one_fact_per_period(self):
    facts = [
      _bs_fact("rev1", "revenue", 100.0, self.P_START, self.P_END),
      _bs_fact("exp1", "expense", 30.0, self.P_START, self.P_END),
    ]
    session = _session_with_ni_lookup()
    _emit_net_income_facts(
      session, facts, [PeriodSpec(self.P_START, self.P_END, "Current")]
    )
    ni = [f for f in facts if f.element_qname == "rs-gaap:NetIncomeLoss"]
    assert len(ni) == 1
    assert ni[0].value == 70.0
    assert ni[0].period_type == "duration"
    assert ni[0].classification is None  # never re-counted by close logic

  def test_skips_zero_net_income(self):
    facts = [
      _bs_fact("rev1", "revenue", 50.0, self.P_START, self.P_END),
      _bs_fact("exp1", "expense", 50.0, self.P_START, self.P_END),
    ]
    session = _session_with_ni_lookup()
    _emit_net_income_facts(
      session, facts, [PeriodSpec(self.P_START, self.P_END, "Current")]
    )
    assert not any(f.element_qname == "rs-gaap:NetIncomeLoss" for f in facts)

  def test_no_op_when_element_missing(self):
    facts = [_bs_fact("rev1", "revenue", 100.0, self.P_START, self.P_END)]
    session = MagicMock()
    session.execute.return_value.fetchone.return_value = None
    _emit_net_income_facts(
      session, facts, [PeriodSpec(self.P_START, self.P_END, "Current")]
    )
    assert not any(f.element_qname == "rs-gaap:NetIncomeLoss" for f in facts)

  def test_direct_fact_wins_over_synthesis(self):
    """If a NetIncomeLoss fact already exists for the period (rare —
    tenant maps a CoA element directly), don't synthesize a second."""
    facts = [
      _bs_fact("rev1", "revenue", 100.0, self.P_START, self.P_END),
      _bs_fact("exp1", "expense", 30.0, self.P_START, self.P_END),
      ReportFact(
        element_id="ni_id",
        element_qname="rs-gaap:NetIncomeLoss",
        element_name="NI",
        classification=None,
        balance_type="credit",
        value=999.0,  # direct value differs from rev-exp
        period_start=self.P_START,
        period_end=self.P_END,
        period_type="duration",
      ),
    ]
    session = _session_with_ni_lookup()
    _emit_net_income_facts(
      session, facts, [PeriodSpec(self.P_START, self.P_END, "Current")]
    )
    ni = [f for f in facts if f.element_qname == "rs-gaap:NetIncomeLoss"]
    assert len(ni) == 1
    assert ni[0].value == 999.0  # direct wins, not 70.0


# ── _derive_cash_flow_facts ──────────────────────────────────────────────


class TestEmitFlowFacts:
  """``_emit_flow_facts`` — investing/financing CF facts. Two passes per period:
  Pass 1 (explicit per-line flow tags) and Pass 2 (element-default fallback for
  untagged QB data). The SQL aggregation (cash-anchor + activityType filtering +
  direction-by-sign default resolution) is exercised end-to-end by the Seattle
  Method demo; these unit tests cover the Python logic: sign, cents→dollars,
  zero-skip, authoritative-replace, and explicit+fallback combination.
  """

  S = date(2024, 1, 1)
  E = date(2024, 3, 31)

  def _row(self, flow_id, qname, value_cents, *, balance_type="debit", name="Flow"):
    return SimpleNamespace(
      flow_id=flow_id,
      flow_qname=qname,
      flow_name=name,
      flow_balance_type=balance_type,
      value_cents=value_cents,
    )

  def _session(self, *periods):
    """Two executes per period (explicit pass, then fallback pass). Each period
    arg is an ``(explicit_rows, fallback_rows)`` tuple."""
    session = MagicMock()
    results = []
    for explicit_rows, fallback_rows in periods:
      for rows in (explicit_rows, fallback_rows):
        r = MagicMock()
        r.fetchall.return_value = list(rows)
        results.append(r)
    session.execute.side_effect = results
    return session

  def _period(self):
    return [PeriodSpec(self.S, self.E, "Current")]

  def test_investing_outflow_emits_negative(self):
    """Capex (explicit): cash-side credit (debit - credit < 0) → negative."""
    facts: list[ReportFact] = []
    session = self._session(
      (
        [
          self._row(
            "inv1", "rs-gaap:PaymentsToAcquirePropertyPlantAndEquipment", -100000
          )
        ],
        [],
      )
    )
    _emit_flow_facts(session, facts, self._period(), "map1", "mapping")
    assert len(facts) == 1
    assert facts[0].element_id == "inv1"
    assert facts[0].value == -1000.0
    assert facts[0].period_type == "duration"
    assert facts[0].classification is None

  def test_financing_inflow_emits_positive(self):
    """Stock issuance (explicit): cash-side debit (debit - credit > 0) → +."""
    facts: list[ReportFact] = []
    session = self._session(
      (
        [
          self._row(
            "fin1",
            "rs-gaap:ProceedsFromIssuanceOfCommonStock",
            1000000,
            balance_type="credit",
          )
        ],
        [],
      )
    )
    _emit_flow_facts(session, facts, self._period(), "map1", "mapping")
    assert facts[0].value == 10000.0

  def test_fallback_emits_when_no_explicit_tag(self):
    """Pass 2: an untagged entry resolves its non-cash line to the element
    default (the load-bearing path for real QuickBooks data)."""
    facts: list[ReportFact] = []
    session = self._session(
      (
        [],  # no explicit tags
        [
          self._row(
            "inv1", "rs-gaap:PaymentsToAcquirePropertyPlantAndEquipment", -100000
          )
        ],
      )
    )
    _emit_flow_facts(session, facts, self._period(), "map1", "mapping")
    assert len(facts) == 1
    assert facts[0].element_id == "inv1"
    assert facts[0].value == -1000.0

  def test_explicit_and_fallback_combine_for_same_leaf(self):
    """A flow leaf fed by both passes (mixed tagged/untagged entries) sums —
    neither pass clobbers the other."""
    facts: list[ReportFact] = []
    session = self._session(
      (
        [
          self._row(
            "inv1", "rs-gaap:PaymentsToAcquirePropertyPlantAndEquipment", -100000
          )
        ],
        [
          self._row(
            "inv1", "rs-gaap:PaymentsToAcquirePropertyPlantAndEquipment", -50000
          )
        ],
      )
    )
    _emit_flow_facts(session, facts, self._period(), "map1", "mapping")
    inv = [f for f in facts if f.element_id == "inv1"]
    assert len(inv) == 1
    assert inv[0].value == -1500.0

  def test_zero_movement_skipped(self):
    facts: list[ReportFact] = []
    session = self._session(([self._row("z", "rs-gaap:Foo", 0)], []))
    _emit_flow_facts(session, facts, self._period(), "map1", "mapping")
    assert facts == []

  def test_replaces_preexisting_placeholder(self):
    """A pre-existing 0/instant placeholder for the flow leaf is replaced by
    the flow-derived duration fact — not duplicated. This is the bug that
    suppressed the long-term-debt financing line in the demo."""
    placeholder = ReportFact(
      element_id="fin1",
      element_qname="rs-gaap:ProceedsFromIssuanceOfLongTermDebt",
      element_name="Debt",
      classification=None,
      balance_type="debit",
      value=0.0,
      period_start=self.S,
      period_end=self.E,
      period_type="instant",
    )
    facts: list[ReportFact] = [placeholder]
    session = self._session(
      (
        [self._row("fin1", "rs-gaap:ProceedsFromIssuanceOfLongTermDebt", 100000)],
        [],
      )
    )
    _emit_flow_facts(session, facts, self._period(), "map1", "mapping")
    debt = [f for f in facts if f.element_id == "fin1"]
    assert len(debt) == 1
    assert debt[0].value == 1000.0
    assert debt[0].period_type == "duration"


class TestStateGrossFlows:
  """``state_gross_flows``: a payment its section subtracts is stated as the
  payment, with every part of the fact; nothing else is touched."""

  S = date(2024, 1, 1)
  E = date(2024, 3, 31)

  def _fact(self, element_id, value, *, period_type="duration", **extra):
    return ReportFact(
      element_id=element_id,
      element_qname=f"rs-gaap:{element_id}",
      element_name=element_id,
      classification=None,
      balance_type="credit",
      value=value,
      period_start=self.S,
      period_end=self.E,
      period_type=period_type,
      **extra,
    )

  def _state(self, facts):
    with patch(
      "robosystems.operations.roboledger.reports.cash_flow.flow_fact_signs",
      return_value={"capex": -1.0, "proceeds": 1.0},
    ):
      state_gross_flows(MagicMock(), facts)

  def test_a_subtracted_flow_is_stated_positive_with_its_parts(self):
    fact = self._fact(
      "capex",
      -1500.0,
      close_value=-1500.0,
      source_values={"acct": -1500.0},
      origin="derived",
      derivation={
        "computations": ["noncash_and_settlement"],
        "amounts": {"pivot": -1000.0, "noncash_and_settlement": -500.0},
      },
    )
    self._state([fact])
    assert fact.value == 1500.0
    assert fact.close_value == 1500.0
    assert fact.source_values == {"acct": 1500.0}
    assert fact.derivation["amounts"] == {
      "pivot": 1000.0,
      "noncash_and_settlement": 500.0,
    }
    assert fact.derivation["computations"] == ["noncash_and_settlement"]

  def test_an_added_flow_a_flow_with_no_arc_and_a_balance_are_left(self):
    facts = [
      self._fact("proceeds", 700.0),
      self._fact("other", -100.0),
      self._fact("capex", -40.0, period_type="instant"),
    ]
    self._state(facts)
    assert [f.value for f in facts] == [700.0, -100.0, -40.0]


class TestCheckCashFlowTieOut:
  """``_check_cash_flow_tie_out`` — CF net change in cash vs ΔCash from the BS.

  ΔCash uses the prior-period-end cash balance as the opening (instant facts
  sit at period boundaries), so the comparison is cash(end) - cash(prior end).
  """

  P0 = date(2023, 12, 31)
  P1 = date(2024, 12, 31)

  def _periods(self):
    return [
      PeriodSpec(date(2023, 1, 1), self.P0, "Prior"),
      PeriodSpec(date(2024, 1, 1), self.P1, "Current"),
    ]

  def _cash(self, value, end):
    return ReportFact(
      element_id=f"cash-{end}",
      element_qname="rs-gaap:CashAndCashEquivalentsAtCarryingValue",
      element_name="Cash",
      classification=None,
      balance_type="debit",
      value=value,
      period_start=None,
      period_end=end,
      period_type="instant",
    )

  def _net_change(self, value):
    return ReportFact(
      element_id="cfnc",
      element_qname="rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect",
      element_name="Net change in cash",
      classification=None,
      balance_type="debit",
      value=value,
      period_start=date(2024, 1, 1),
      period_end=self.P1,
      period_type="duration",
    )

  _LOGGER = "robosystems.operations.roboledger.reports.cash_flow.logger"

  def test_ties_no_warning(self):
    # Cash 1000 → 1850, ΔCash = 850; net change = 850 → ties.
    facts = [
      self._cash(1000.0, self.P0),
      self._cash(1850.0, self.P1),
      self._net_change(850.0),
    ]
    with patch(self._LOGGER) as log:
      _check_cash_flow_tie_out(facts, self._periods())
    assert not log.warning.called

  def test_mismatch_warns(self):
    # ΔCash = 850 but net change reports 800 → residual 50 → warns.
    facts = [
      self._cash(1000.0, self.P0),
      self._cash(1850.0, self.P1),
      self._net_change(800.0),
    ]
    with patch(self._LOGGER) as log:
      _check_cash_flow_tie_out(facts, self._periods())
    assert log.warning.called

  def test_single_period_noop(self):
    facts = [self._cash(1000.0, self.P0), self._net_change(800.0)]
    with patch(self._LOGGER) as log:
      _check_cash_flow_tie_out(facts, [PeriodSpec(date(2023, 1, 1), self.P0, "Only")])
    assert not log.warning.called

  def test_warns_when_no_cash_fact(self):
    # A net-change fact exists but no instant cash-balance fact does, so the
    # reconciliation can't run. It must WARN (not silently skip) — "couldn't
    # check" must be distinguishable from "checked and tied".
    facts = [self._net_change(800.0)]
    with patch(self._LOGGER) as log:
      _check_cash_flow_tie_out(facts, self._periods())
    assert log.warning.called

  def test_no_cash_moved_and_none_held_is_quiet(self):
    # A consolidation entity holds no cash: its net change is 0.00 and it has
    # no balance to tie to, which is consistent, not unchecked.
    facts = [self._net_change(0.0)]
    with patch(self._LOGGER) as log:
      _check_cash_flow_tie_out(facts, self._periods())
    assert not log.warning.called


class TestReconcileOperatingToCash:
  """``_reconcile_operating_to_cash`` — foot the CF to actual ΔCash.

  The indirect operating section reverses only depreciation, so non-cash
  gains/losses in net income leave the derived CF net change ≠ ΔCash. This
  emits the gap as a grounded adjustment on the operating catch-all leaf so
  the statement foots to the real cash-balance movement.
  """

  P0 = date(2024, 12, 31)
  P1 = date(2025, 12, 31)
  NET_CHANGE_Q = "rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect"
  RECON_Q = "rs-gaap:IncreaseDecreaseInOtherOperatingCapitalNet"

  def _periods(self):
    return [
      PeriodSpec(date(2024, 1, 1), self.P0, "Prior"),
      PeriodSpec(date(2025, 1, 1), self.P1, "Current"),
    ]

  def _session(self):
    # Element-id lookup + a minimal rs-gaap-calculations DAG:
    #   net_change = operating ;  operating = NetIncome + OtherOperatingCapital
    def execute(stmt, params=None):
      sql = str(stmt)
      result = MagicMock()
      if "FROM elements" in sql:
        result.fetchall.return_value = [
          SimpleNamespace(
            id="nc", qname=self.NET_CHANGE_Q, name="Net change", balance_type="credit"
          ),
          SimpleNamespace(
            id="ooc",
            qname=self.RECON_Q,
            name="Other Operating, Net",
            balance_type="debit",
          ),
        ]
      elif "calculation" in sql:
        result.fetchall.return_value = [
          SimpleNamespace(parent="nc", child="op", weight=1),
          SimpleNamespace(parent="op", child="ni", weight=1),
          SimpleNamespace(parent="op", child="ooc", weight=1),
        ]
      else:
        result.fetchall.return_value = []
      return result

    session = MagicMock()
    session.execute.side_effect = execute
    return session

  def _cash(self, value, end):
    return ReportFact(
      element_id=f"cash-{end}",
      element_qname="rs-gaap:CashAndCashEquivalentsAtCarryingValue",
      element_name="Cash",
      classification=None,
      balance_type="debit",
      value=value,
      period_start=None,
      period_end=end,
      period_type="instant",
    )

  def _ni(self, value):
    return ReportFact(
      element_id="ni",
      element_qname="rs-gaap:NetIncomeLoss",
      element_name="NI",
      classification=None,
      balance_type="credit",
      value=value,
      period_start=date(2025, 1, 1),
      period_end=self.P1,
      period_type="duration",
    )

  def test_emits_reconciling_adjustment(self):
    # Cash 150 → 100 ⇒ ΔCash = -50. Derived net change = NI = -80.
    # Residual = -50 - (-80) = +30 booked to the operating catch-all so the
    # bottom line foots to -50.
    facts = [self._cash(150.0, self.P0), self._cash(100.0, self.P1), self._ni(-80.0)]
    _reconcile_operating_to_cash(
      self._session(), facts, self._periods(), self._opening_flat()
    )
    recon = [f for f in facts if f.element_id == "ooc"]
    assert len(recon) == 1
    assert recon[0].value == 30.0
    assert recon[0].period_end == self.P1
    assert recon[0].element_qname == self.RECON_Q

  def test_no_adjustment_when_already_ties(self):
    # Derived net change (-50) already equals ΔCash (-50) ⇒ no fact added.
    facts = [self._cash(150.0, self.P0), self._cash(100.0, self.P1), self._ni(-50.0)]
    _reconcile_operating_to_cash(
      self._session(), facts, self._periods(), self._opening_flat()
    )
    assert not [f for f in facts if f.element_id == "ooc"]

  def test_noop_when_no_cash_anchor(self):
    # No instant cash balance for the period ⇒ can't reconcile ⇒ no fact.
    facts = [self._ni(-80.0)]
    _reconcile_operating_to_cash(self._session(), facts, self._periods())
    assert not [f for f in facts if f.element_id == "ooc"]

  def _opening_flat(self):
    """The prior column's opening, equal to its close: no movement there."""
    return [self._cash(150.0, date(2023, 12, 31))]

  def test_a_single_period_reconciles_from_its_opening(self):
    facts = [self._cash(100.0, self.P1), self._ni(-80.0)]
    _reconcile_operating_to_cash(
      self._session(),
      facts,
      [PeriodSpec(date(2025, 1, 1), self.P1, "Only")],
      [self._cash(150.0, self.P0)],
    )
    recon = [f for f in facts if f.element_id == "ooc"]
    assert [f.value for f in recon] == [30.0]


class TestDeriveCashFlowFacts:
  PRIOR_S = date(2024, 1, 1)
  PRIOR_E = date(2024, 12, 31)
  CURR_S = date(2025, 1, 1)
  CURR_E = date(2025, 12, 31)

  def _instant(
    self, element_id: str, value: float, end: date, balance_type: str = "debit"
  ) -> ReportFact:
    return ReportFact(
      element_id=element_id,
      element_qname="x:" + element_id,
      element_name=element_id,
      classification="asset" if balance_type == "debit" else "liability",
      balance_type=balance_type,
      value=value,
      period_start=end,  # instant: start == end
      period_end=end,
      period_type="instant",
    )

  def _session_with_derivations(self, deriv_rows, meta_rows):
    """Two-call MagicMock: derivation arcs query, then element-meta query."""
    session = MagicMock()
    deriv_result = MagicMock()
    deriv_result.fetchall.return_value = deriv_rows
    meta_result = MagicMock()
    meta_result.fetchall.return_value = meta_rows
    session.execute.side_effect = [deriv_result, meta_result]
    return session

  def test_a_single_period_derives_from_its_opening(self):
    facts: list[ReportFact] = [self._instant("ar_src", 1000.0, self.CURR_E)]
    session = self._session_with_derivations(
      deriv_rows=[("cf_ar_leaf", "ar_src", -1.0)],
      meta_rows=[("cf_ar_leaf", "rs-gaap:IncreaseDecreaseInAR", "AR Δ", "credit")],
    )
    _derive_cash_flow_facts(
      session,
      facts,
      [PeriodSpec(self.CURR_S, self.CURR_E, "Current")],
      [self._instant("ar_src", 400.0, self.PRIOR_E)],
    )
    cf = [f for f in facts if f.element_id == "cf_ar_leaf"]
    assert [f.value for f in cf] == [-600.0]

  def test_asset_up_yields_negative_cf_leaf(self):
    """Indirect method: AR up → -Δ → cash use (negative for credit-balance leaf)."""
    facts = [
      self._instant("ar_src", 0.0, self.PRIOR_E),
      self._instant("ar_src", 1000.0, self.CURR_E),  # AR up by 1000
    ]
    session = self._session_with_derivations(
      deriv_rows=[("cf_ar_leaf", "ar_src", -1.0)],
      meta_rows=[("cf_ar_leaf", "rs-gaap:IncreaseDecreaseInAR", "AR Δ", "credit")],
    )
    _derive_cash_flow_facts(
      session,
      facts,
      [
        PeriodSpec(self.CURR_S, self.CURR_E, "Current"),
        PeriodSpec(self.PRIOR_S, self.PRIOR_E, "Prior"),  # newest-first
      ],
    )
    cf = [f for f in facts if f.element_id == "cf_ar_leaf"]
    assert len(cf) == 1
    assert cf[0].value == -1000.0  # weight -1 * (1000 - 0)
    assert cf[0].period_end == self.CURR_E  # tagged at current period
    assert cf[0].period_type == "duration"

  def test_liability_up_yields_positive_cf_leaf(self):
    """Indirect method: AP up → +Δ → cash source (positive for debit-balance leaf)."""
    facts = [
      self._instant("ap_src", 0.0, self.PRIOR_E, balance_type="credit"),
      self._instant("ap_src", 500.0, self.CURR_E, balance_type="credit"),
    ]
    session = self._session_with_derivations(
      deriv_rows=[("cf_ap_leaf", "ap_src", 1.0)],
      meta_rows=[("cf_ap_leaf", "rs-gaap:IncreaseDecreaseInAP", "AP Δ", "debit")],
    )
    _derive_cash_flow_facts(
      session,
      facts,
      [
        PeriodSpec(self.PRIOR_S, self.PRIOR_E, "Prior"),  # chronological
        PeriodSpec(self.CURR_S, self.CURR_E, "Current"),
      ],
    )
    cf = [f for f in facts if f.element_id == "cf_ap_leaf"]
    assert len(cf) == 1
    assert cf[0].value == 500.0  # weight +1 * (500 - 0)

  def test_zero_delta_skipped(self):
    facts = [
      self._instant("src", 100.0, self.PRIOR_E),
      self._instant("src", 100.0, self.CURR_E),  # no change
    ]
    session = self._session_with_derivations(
      deriv_rows=[("cf_leaf", "src", -1.0)],
      meta_rows=[("cf_leaf", "x:cf", "CF", "credit")],
    )
    _derive_cash_flow_facts(
      session,
      facts,
      [
        PeriodSpec(self.PRIOR_S, self.PRIOR_E, "Prior"),
        PeriodSpec(self.CURR_S, self.CURR_E, "Current"),
      ],
      [self._instant("src", 100.0, date(2023, 12, 31))],
    )
    assert not any(f.element_id == "cf_leaf" for f in facts)

  def test_direct_fact_wins_over_derivation(self):
    """When a direct fact for the CF leaf already exists at the current
    period, derivation is skipped — covers the DDA case where a tenant
    maps Depreciation Expense directly to DDA AND also maps Accumulated
    Depreciation (so both paths could produce a DDA fact). Direct wins."""
    direct_dda = ReportFact(
      element_id="cf_dda",
      element_qname="rs-gaap:DepreciationDepletionAndAmortization",
      element_name="DDA",
      classification="expense",
      balance_type="debit",
      value=700.0,
      period_start=self.CURR_S,
      period_end=self.CURR_E,
      period_type="duration",
    )
    bs_source = [
      self._instant("accum_depn", 0.0, self.PRIOR_E, balance_type="credit"),
      self._instant("accum_depn", 700.0, self.CURR_E, balance_type="credit"),
    ]
    facts = [direct_dda, *bs_source]
    session = self._session_with_derivations(
      deriv_rows=[("cf_dda", "accum_depn", 1.0)],
      meta_rows=[
        ("cf_dda", "rs-gaap:DepreciationDepletionAndAmortization", "DDA", "debit")
      ],
    )
    _derive_cash_flow_facts(
      session,
      facts,
      [
        PeriodSpec(self.PRIOR_S, self.PRIOR_E, "Prior"),
        PeriodSpec(self.CURR_S, self.CURR_E, "Current"),
      ],
    )
    dda_facts = [f for f in facts if f.element_id == "cf_dda"]
    # Only the direct fact remains; derivation skipped.
    assert len(dda_facts) == 1
    assert dda_facts[0].value == 700.0
    assert dda_facts[0].classification == "expense"  # the direct one


# ── _synthesize_ppe_net_facts ────────────────────────────────────────────


def _ppe_session(net_row, src_rows):
  """Two-call MagicMock: first call returns the PPE Net element lookup,
  second returns the (Gross, AD) source element ids."""
  session = MagicMock()
  net_result = MagicMock()
  net_result.fetchone.return_value = net_row
  src_result = MagicMock()
  src_result.fetchall.return_value = src_rows
  session.execute.side_effect = [net_result, src_result]
  return session


class TestSynthesizePpeNetFacts:
  P_START = date(2025, 1, 1)
  P_END = date(2025, 12, 31)

  def _src(self, element_id: str, value: float) -> ReportFact:
    """Mirror how `_read_mapped_balances` emits source facts: period_start
    and period_end match the PeriodSpec's bounds, regardless of period_type."""
    return ReportFact(
      element_id=element_id,
      element_qname="x:" + element_id,
      element_name=element_id,
      classification="asset",
      balance_type="debit",
      value=value,
      period_start=self.P_START,
      period_end=self.P_END,
      period_type="instant",
    )

  def test_computes_gross_minus_ad(self):
    facts = [self._src("gross_id", 6300.0), self._src("ad_id", 1533.30)]
    session = _ppe_session(
      net_row=("net_id", "debit"),
      src_rows=[
        ("rs-gaap:PropertyPlantAndEquipmentGross", "gross_id"),
        (
          "rs-gaap:AccumulatedDepreciationDepletionAndAmortizationPropertyPlantAndEquipment",
          "ad_id",
        ),
      ],
    )
    _synthesize_ppe_net_facts(
      session, facts, [PeriodSpec(self.P_START, self.P_END, "Current")]
    )
    net = [f for f in facts if f.element_id == "net_id"]
    assert len(net) == 1
    assert abs(net[0].value - 4766.70) < 0.01  # 6300 - 1533.30
    assert net[0].period_type == "instant"
    assert net[0].classification == "asset"

  def test_skips_when_direct_net_fact_exists(self):
    direct_net = ReportFact(
      element_id="net_id",
      element_qname="rs-gaap:PropertyPlantAndEquipmentNet",
      element_name="PPE Net",
      classification="asset",
      balance_type="debit",
      value=9999.0,  # direct value differs from gross-ad
      period_start=self.P_START,
      period_end=self.P_END,
      period_type="instant",
    )
    facts = [direct_net, self._src("gross_id", 6300.0), self._src("ad_id", 1500.0)]
    session = _ppe_session(
      net_row=("net_id", "debit"),
      src_rows=[
        ("rs-gaap:PropertyPlantAndEquipmentGross", "gross_id"),
        (
          "rs-gaap:AccumulatedDepreciationDepletionAndAmortizationPropertyPlantAndEquipment",
          "ad_id",
        ),
      ],
    )
    _synthesize_ppe_net_facts(
      session, facts, [PeriodSpec(self.P_START, self.P_END, "Current")]
    )
    net = [f for f in facts if f.element_id == "net_id"]
    assert len(net) == 1
    assert net[0].value == 9999.0  # direct wins

  def test_no_op_when_net_element_missing(self):
    facts = [self._src("gross_id", 6300.0)]
    session = MagicMock()
    session.execute.return_value.fetchone.return_value = None
    _synthesize_ppe_net_facts(
      session, facts, [PeriodSpec(self.P_START, self.P_END, "Current")]
    )
    assert not any(
      f.element_qname == "rs-gaap:PropertyPlantAndEquipmentNet" for f in facts
    )

  def test_no_op_when_both_sources_missing(self):
    facts: list[ReportFact] = []
    session = _ppe_session(
      net_row=("net_id", "debit"),
      src_rows=[],  # neither Gross nor AD in library
    )
    _synthesize_ppe_net_facts(
      session, facts, [PeriodSpec(self.P_START, self.P_END, "Current")]
    )
    assert facts == []

  def test_works_with_only_gross_source(self):
    """Tenant maps PP&E gross but doesn't track Accumulated Depreciation
    as a separate BS leaf — PPE Net = Gross - 0."""
    facts = [self._src("gross_id", 5000.0)]
    session = _ppe_session(
      net_row=("net_id", "debit"),
      src_rows=[("rs-gaap:PropertyPlantAndEquipmentGross", "gross_id")],
    )
    _synthesize_ppe_net_facts(
      session, facts, [PeriodSpec(self.P_START, self.P_END, "Current")]
    )
    net = [f for f in facts if f.element_id == "net_id"]
    assert len(net) == 1
    assert net[0].value == 5000.0

  def test_zero_when_no_source_activity(self):
    """Both source elements exist in the library but no facts in this
    period — skip emitting (a 0 PPE Net fact would clutter the BS for
    every tenant without PP&E)."""
    facts: list[ReportFact] = []
    session = _ppe_session(
      net_row=("net_id", "debit"),
      src_rows=[
        ("rs-gaap:PropertyPlantAndEquipmentGross", "gross_id"),
        (
          "rs-gaap:AccumulatedDepreciationDepletionAndAmortizationPropertyPlantAndEquipment",
          "ad_id",
        ),
      ],
    )
    _synthesize_ppe_net_facts(
      session, facts, [PeriodSpec(self.P_START, self.P_END, "Current")]
    )
    assert facts == []

  def test_refuses_negative_net_when_only_ad_present(self):
    """If AD has a fact but Gross doesn't, synthesizing Net = -AD is
    arithmetically wrong. The guard skips and emits no PPE Net fact."""
    facts = [self._src("ad_id", 700.0)]
    session = _ppe_session(
      net_row=("net_id", "debit"),
      src_rows=[
        ("rs-gaap:PropertyPlantAndEquipmentGross", "gross_id"),
        (
          "rs-gaap:AccumulatedDepreciationDepletionAndAmortizationPropertyPlantAndEquipment",
          "ad_id",
        ),
      ],
    )
    _synthesize_ppe_net_facts(
      session, facts, [PeriodSpec(self.P_START, self.P_END, "Current")]
    )
    assert not any(f.element_id == "net_id" for f in facts)

  def test_warns_on_legacy_all_in_net_mapping(self):
    """When a direct PPE Net fact exists but no PPE Gross fact, the
    tenant is using the legacy all-in-Net mapping. The synthesis is
    correctly skipped (direct fact wins), but a warning fires so the
    operator knows CF Investing will be 0 — the derivation now sources
    from Gross which has no fact in this configuration."""
    from unittest.mock import patch

    direct_net = ReportFact(
      element_id="net_id",
      element_qname="rs-gaap:PropertyPlantAndEquipmentNet",
      element_name="PPE Net",
      classification="asset",
      balance_type="debit",
      value=6300.0,
      period_start=self.P_START,
      period_end=self.P_END,
      period_type="instant",
    )
    facts = [direct_net]  # No Gross fact in the mix
    session = _ppe_session(
      net_row=("net_id", "debit"),
      src_rows=[
        ("rs-gaap:PropertyPlantAndEquipmentGross", "gross_id"),
        (
          "rs-gaap:AccumulatedDepreciationDepletionAndAmortizationPropertyPlantAndEquipment",
          "ad_id",
        ),
      ],
    )
    with patch(
      "robosystems.operations.roboledger.reports.balances.logger.warning"
    ) as mock_warn:
      _synthesize_ppe_net_facts(
        session, facts, [PeriodSpec(self.P_START, self.P_END, "Current")]
      )
    assert mock_warn.call_count == 1
    msg = mock_warn.call_args[0][0]
    assert "CF Investing" in msg
    assert "PaymentsToAcquirePropertyPlantAndEquipment" in msg


class TestCloseSourceDedupe:
  """The close is over POSTINGS, not mapping fan-out (Cadence bug,
  2026-07-23): revenue accounts double-mapped to a statement anchor AND
  disclosure disaggregation concepts (revenue-by-stream) inflated net
  income by exactly the disaggregated amount, unbalancing the BS
  through retained earnings. These tests pin the source-once semantics
  at each layer: the pivot's close_value stamping, the in-memory close
  sweeps, and the cumulative prior-period sum."""

  PS = date(2026, 1, 1)
  PE = date(2026, 1, 31)

  def _fan_out_rows(self):
    """One revenue account mapped to BOTH the rs-gaap anchor (trait-
    classified) and a tenant disaggregation concept (trait-less,
    classification inferred from the qname) — each (source, target) row
    carries the source's full postings, exactly as the fan-out join
    produces them."""
    return [
      SimpleNamespace(
        source_id="src_4000",
        reporting_element_id="el_rs_gaap_rev",
        qname="rs-gaap:RevenueFromContractWithCustomerExcludingAssessedTax",
        reporting_name="Revenue from Contract with Customer",
        classification="revenue",  # trait-carrying anchor
        balance_type="credit",
        period_type="duration",
        total_debits=0,
        total_credits=1_000_000,  # $10k
      ),
      SimpleNamespace(
        source_id="src_4000",
        reporting_element_id="el_cadence_sub_rev",
        qname="cadence:SubscriptionRevenue",
        reporting_name="Subscription Revenue",
        classification=None,  # trait-less; inferred 'revenue' from qname
        balance_type="credit",
        period_type="duration",
        total_debits=0,
        total_credits=1_000_000,
      ),
      SimpleNamespace(
        source_id="src_5000",
        reporting_element_id="el_rs_gaap_cogs",
        qname="rs-gaap:CostOfRevenue",
        reporting_name="Cost of Revenue",
        classification="expense",
        balance_type="debit",
        period_type="duration",
        total_debits=600_000,  # $6k
        total_credits=0,
      ),
    ]

  def test_read_mapped_balances_stamps_primary_only_close_value(self):
    from robosystems.operations.roboledger.reports.balances import (
      _read_mapped_balances,
    )

    session = MagicMock()
    session.execute.return_value = iter(self._fan_out_rows())
    balances = _read_mapped_balances(session, "struct_map", self.PS, self.PE)

    anchor = balances["el_rs_gaap_rev"]
    disagg = balances["el_cadence_sub_rev"]
    cogs = balances["el_rs_gaap_cogs"]

    # Both targets render the full disaggregated balance — the feature.
    assert anchor.net_balance == -10_000.0  # debits - credits
    assert disagg.net_balance == -10_000.0
    # But the close contribution lives on the trait-classified anchor
    # ONLY — the inferred disaggregation copy carries 0.
    assert anchor.close_net_balance == -10_000.0
    assert disagg.close_net_balance == 0.0
    # Single-mapped sources: close == full, unchanged semantics.
    assert cogs.close_net_balance == cogs.net_balance == 6_000.0

  def test_close_counts_fanned_out_revenue_once(self):
    """The full Cadence shape through the in-memory close: the anchor
    fact carries the close portion, the disaggregation fact carries 0 —
    RE lands at the TRUE net income, not truth + revenue-again."""

    def _fact(element_id, qname, cls, value, close_value):
      return ReportFact(
        element_id=element_id,
        element_qname=qname,
        element_name=qname,
        classification=cls,
        balance_type="credit" if cls == "revenue" else "debit",
        value=value,
        period_start=self.PS,
        period_end=self.PE,
        period_type="duration",
        close_value=close_value,
      )

    facts = [
      _fact("el_rs_gaap_rev", "rs-gaap:Revenues", "revenue", 10_000.0, 10_000.0),
      _fact(
        "el_cadence_sub_rev", "cadence:SubscriptionRevenue", "revenue", 10_000.0, 0.0
      ),
      _fact("el_cogs", "rs-gaap:CostOfRevenue", "expense", 6_000.0, 6_000.0),
    ]
    _close_to_retained_earnings(facts, self.PS, self.PE)
    re = next(f for f in facts if "retainedearnings" in (f.element_qname or "").lower())
    assert re.value == 4_000.0, (
      "NI must be 10k - 6k = 4k; the pre-fix per-fact sweep produced "
      "14k (revenue counted twice through the disaggregation fact)."
    )

  def test_emit_net_income_counts_fanned_out_revenue_once(self):
    session = MagicMock()
    session.execute.return_value.fetchone.return_value = ("el_ni", "credit")

    def _fact(element_id, qname, cls, value, close_value):
      return ReportFact(
        element_id=element_id,
        element_qname=qname,
        element_name=qname,
        classification=cls,
        balance_type="credit" if cls == "revenue" else "debit",
        value=value,
        period_start=self.PS,
        period_end=self.PE,
        period_type="duration",
        close_value=close_value,
      )

    facts = [
      _fact("el_rs_gaap_rev", "rs-gaap:Revenues", "revenue", 10_000.0, 10_000.0),
      _fact(
        "el_cadence_sub_rev", "cadence:SubscriptionRevenue", "revenue", 10_000.0, 0.0
      ),
      _fact("el_cogs", "rs-gaap:CostOfRevenue", "expense", 6_000.0, 6_000.0),
    ]
    periods = [PeriodSpec(start=self.PS, end=self.PE, label="Jan")]
    _emit_net_income_facts(session, facts, periods)
    ni = next(f for f in facts if f.element_id == "el_ni")
    assert ni.value == 4_000.0

  def test_cumulative_sums_dedupe_by_source(self):
    from robosystems.operations.roboledger.reports.retained_earnings import (
      _cumulative_closeable_sums,
    )

    session = MagicMock()
    session.execute.return_value = iter(self._fan_out_rows())
    revenue, expense, reductions = _cumulative_closeable_sums(
      session, "struct_map", self.PE
    )
    assert revenue == 10_000.0, "fan-out source counted once (trait target wins)"
    assert expense == 6_000.0
    assert reductions == 0.0


class TestNonContiguousPeriods:
  """A period's cash-flow change runs from the day before it starts, not from
  whichever column precedes it (year-over-year, YTD, rolling layouts)."""

  PRIOR_YEAR_Q3 = PeriodSpec(date(2024, 7, 1), date(2024, 9, 30), "Q3 2024")
  Q3 = PeriodSpec(date(2025, 7, 1), date(2025, 9, 30), "Q3 2025")
  Q3_OPENING = date(2025, 6, 30)

  def _instant(self, element_id, value, end, qname=None):
    return ReportFact(
      element_id=element_id,
      element_qname=qname or "x:" + element_id,
      element_name=element_id,
      classification="asset",
      balance_type="debit",
      value=value,
      period_start=end,
      period_end=end,
      period_type="instant",
    )

  def test_derivation_measures_from_the_period_opening(self):
    facts = [
      self._instant("ar_src", 0.0, self.PRIOR_YEAR_Q3.end),
      self._instant("ar_src", 1000.0, self.Q3.end),
    ]
    opening = [self._instant("ar_src", 900.0, self.Q3_OPENING)]
    session = MagicMock()
    derivations, meta = MagicMock(), MagicMock()
    derivations.fetchall.return_value = [("cf_ar_leaf", "ar_src", -1.0)]
    meta.fetchall.return_value = [
      ("cf_ar_leaf", "rs-gaap:IncreaseDecreaseInAR", "AR", "credit")
    ]
    session.execute.side_effect = [derivations, meta]

    _derive_cash_flow_facts(session, facts, [self.Q3, self.PRIOR_YEAR_Q3], opening)

    cf = [f for f in facts if f.element_id == "cf_ar_leaf"]
    assert [f.value for f in cf] == [-100.0]  # 1000 - 900, not 1000 - 0

  def test_tie_out_measures_cash_from_the_period_opening(self):
    cash = "rs-gaap:CashAndCashEquivalentsAtCarryingValue"
    facts = [
      self._instant("cash", 5000.0, self.PRIOR_YEAR_Q3.end, qname=cash),
      self._instant("cash", 1850.0, self.Q3.end, qname=cash),
      ReportFact(
        element_id="cfnc",
        element_qname="rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect",
        element_name="Net change in cash",
        classification=None,
        balance_type="debit",
        value=850.0,
        period_start=self.Q3.start,
        period_end=self.Q3.end,
        period_type="duration",
      ),
    ]
    opening = [self._instant("cash", 1000.0, self.Q3_OPENING, qname=cash)]
    with patch("robosystems.operations.roboledger.reports.cash_flow.logger") as log:
      _check_cash_flow_tie_out(facts, [self.PRIOR_YEAR_Q3, self.Q3], opening)
    assert not log.warning.called

  def test_openings_load_only_where_no_column_ends(self):
    contiguous = [
      PeriodSpec(date(2025, 4, 1), date(2025, 6, 30), "Q2"),
      self.Q3,
    ]
    with patch(
      "robosystems.operations.roboledger.reports.cash_flow._read_mapped_balances",
      return_value={},
    ) as read:
      # Only the earliest column's opening; Q3's is Q2's end.
      _load_opening_facts(MagicMock(), "map", contiguous, "mapping")
      assert [c.args[2] for c in read.call_args_list] == [date(2025, 3, 31)]
      read.reset_mock()

      _load_opening_facts(MagicMock(), "map", [self.PRIOR_YEAR_Q3, self.Q3], "mapping")
      assert read.call_args.args[2:4] == (self.Q3_OPENING, self.Q3_OPENING)

  def test_openings_keep_contra_balances(self):
    """A contra account is a stock balance whatever its classification; its
    opening must be kept or the whole balance reads as one period's change."""
    contra = _Balance(
      element_id="accum_dep",
      qname="rs-gaap:AccumulatedDepreciationDepletionAndAmortizationPropertyPlantAndEquipment",
      name="Accumulated depreciation",
      classification="contra-asset",
      balance_type="credit",
      total_debits=0.0,
      total_credits=500.0,
      net_balance=-500.0,
    )
    with patch(
      "robosystems.operations.roboledger.reports.cash_flow._read_mapped_balances",
      return_value={"accum_dep": contra},
    ):
      openings = _load_opening_facts(
        MagicMock(), "map", [self.PRIOR_YEAR_Q3, self.Q3], "mapping"
      )
    assert [(f.element_id, f.period_end) for f in openings] == [
      ("accum_dep", self.PRIOR_YEAR_Q3.start - timedelta(days=1)),
      ("accum_dep", self.Q3_OPENING),
    ]


class TestGroupColumnsBeforeTheBooks:
  """A member's opening balance holds back only the group columns the member
  is summed in."""

  FY = PeriodSpec(start=date(2026, 1, 1), end=date(2026, 12, 31), label="FY2026")
  PRIOR = PeriodSpec(start=date(2025, 1, 1), end=date(2025, 12, 31), label="FY2025")

  def _omitted(self, members, starts, statement_type="income_statement"):
    from robosystems.operations.roboledger.reports import fact_grid

    with patch.object(
      fact_grid, "books_start", side_effect=lambda _s, ids: starts.get(ids[0])
    ):
      return fact_grid.group_columns_before_the_books(
        MagicMock(), statement_type, [self.FY, self.PRIOR], members
      )

  def test_a_member_that_joined_this_year_leaves_last_years_column(self) -> None:
    from robosystems.operations.roboledger.entity_scope import GroupMember

    members = [
      GroupMember("parent", "operating", None, None),
      GroupMember("sub", "operating", date(2026, 7, 1), None),
    ]
    # Its months of the year it joined are within its books; the year before
    # it is not in.
    assert self._omitted(members, {"sub": date(2026, 7, 1)}) == set()
    # Books that start after it joined leave its months short of them.
    assert self._omitted(members, {"sub": date(2026, 8, 1)}) == {0}

  def test_the_parents_books_hold_every_column_before_them(self) -> None:
    from robosystems.operations.roboledger.entity_scope import GroupMember

    members = [GroupMember("parent", "operating", None, None)]
    assert self._omitted(members, {"parent": date(2026, 7, 1)}) == {0, 1}


class TestCashFlowRowWording:
  def _row(self, element_id: str, qname: str, name: str, value: float) -> FactRow:
    return FactRow(
      element_id=element_id,
      element_qname=qname,
      element_name=name,
      classification="",
      balance_type="credit",
      values=[value],
    )

  def _shown(
    self,
    *rows: FactRow,
    subtract: str | None = None,
    arrangement_holds_the_section: bool = True,
  ) -> list[FactRow]:
    children = [
      _HierarchyNode(
        element_id=row.element_id,
        qname=row.element_qname,
        name=row.element_name,
        classification="",
        balance_type="credit",
        is_abstract=False,
        depth=1,
      )
      for row in rows
    ]
    hierarchy = [
      _HierarchyNode(
        element_id="operating",
        qname="rs-gaap:NetCashProvidedByUsedInOperatingActivities",
        name="Operating",
        classification="",
        balance_type="debit",
        is_abstract=False,
        depth=0,
        children=children,
      )
    ]
    weights = [(r.element_id, -1.0 if r.element_id == subtract else 1.0) for r in rows]
    if arrangement_holds_the_section:
      _show_cash_signed(list(rows), hierarchy, {"operating": weights})
    else:
      _show_cash_signed(list(rows), hierarchy, {}, {"operating": weights})
    return list(rows)

  def test_a_payment_is_shown_at_its_cash_effect_when_the_style_drops_its_section(
    self,
  ) -> None:
    """An LLC statement presents some of financing's rows, so its footing
    arrangement holds no financing section; the distribution it subtracts
    still reads as cash out."""
    [row] = self._shown(
      self._row(
        "distribution",
        "rs-gaap:PaymentsOfCapitalDistribution",
        "Payments of Capital Distribution",
        2000.0,
      ),
      subtract="distribution",
      arrangement_holds_the_section=False,
    )
    assert row.values == [-2000.0]
    assert row.element_name == "Payments of Capital Distribution"

  def test_an_asset_change_is_shown_at_its_cash_effect(self) -> None:
    """Receivables rose 667: the fact says so, and operating cash subtracts it,
    so the row reads -667 under "(Increase) Decrease"."""
    [row] = self._shown(
      self._row(
        "ar",
        "rs-gaap:IncreaseDecreaseInAccountsReceivable",
        "Increase (Decrease) in Accounts Receivable",
        667.0,
      ),
      subtract="ar",
    )
    assert row.element_name == "(Increase) Decrease in Accounts Receivable"
    assert row.values == [-667.0]

  def test_a_subtracted_gain_flips_under_the_cash_wording(self) -> None:
    [row] = self._shown(
      self._row(
        "gain",
        "rs-gaap:GainOrLossOnSaleOfStockInSubsidiary",
        "Gain (Loss) on Disposition of Stock in Subsidiary",
        8360.0,
      ),
      subtract="gain",
    )
    assert row.element_name == "(Gain) Loss on Disposition of Stock in Subsidiary"
    assert row.values == [-8360.0]

  def test_a_liability_change_reads_as_named(self) -> None:
    [row] = self._shown(
      self._row(
        "deferred",
        "rs-gaap:IncreaseDecreaseInContractWithCustomerLiability",
        "Increase (Decrease) in Contract with Customer, Liability",
        1133.0,
      )
    )
    assert row.element_name == (
      "Increase (Decrease) in Contract with Customer, Liability"
    )
    assert row.values == [1133.0]

  @pytest.mark.parametrize(
    ("label", "worded"),
    [
      (
        "Income (Loss) from Equity Method Investments",
        "(Income) Loss from Equity Method Investments",
      ),
      (
        "Gains (Losses) on Extinguishment of Debt",
        "(Gains) Losses on Extinguishment of Debt",
      ),
      ("Other Noncash Income (Expense)", "Other Noncash (Income) Expense"),
      ("Gain", "Gain"),
      ("Receivables (Net)", "Receivables (Net)"),
      (
        "(Increase) Decrease in Accounts Receivable",
        "(Increase) Decrease in Accounts Receivable",
      ),
    ],
  )
  def test_the_wording_swaps_the_paired_words(self, label: str, worded: str) -> None:
    assert cash_effect_wording(label) == worded


class TestCashEffectSign:
  CALCULATIONS = {"operating": [("d_ap", 1.0), ("d_ar", -1.0)]}

  @pytest.mark.parametrize(
    ("parent", "leaf", "sign"),
    [
      ("operating", "d_ap", 1.0),
      ("operating", "d_ar", -1.0),
      ("operating", "absent", 1.0),
      ("other", "d_ar", 1.0),
      (None, "d_ar", 1.0),
    ],
  )
  def test_the_sign_is_the_leafs_weight_into_its_subtotal(
    self, parent: str | None, leaf: str, sign: float
  ) -> None:
    from robosystems.operations.roboledger.reports.cash_flow import (
      cash_effect_sign,
    )

    assert cash_effect_sign(self.CALCULATIONS, parent, leaf) == sign
