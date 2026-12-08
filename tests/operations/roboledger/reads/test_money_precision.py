"""Money reads carry the ledger's precision: whole cents, never float noise.

Dollars summed or subtracted as floats drift off the cent (0.1 + 0.2 is
0.30000000000000004), and the drift reached readers as 44686.70999999999.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from robosystems.operations.roboledger.reads.reports import _add_into
from robosystems.operations.roboledger.reads.taxonomies import (
  get_mapped_trial_balance,
)
from robosystems.operations.roboledger.reads.trial_balance import get_trial_balance
from robosystems.operations.roboledger.reports.facts import (
  FactGrid,
  FactRow,
  _Balance,
  _HierarchyNode,
  is_money_element,
)
from robosystems.operations.roboledger.reports.structure import _build_rows

pytestmark = pytest.mark.unit


def _account(code: str, debits: int, credits: int) -> SimpleNamespace:
  return SimpleNamespace(
    id=f"elem_{code}",
    code=code,
    name=code,
    trait="asset",
    account_type=None,
    total_debits=debits,
    total_credits=credits,
  )


def test_trial_balance_totals_and_nets_are_whole_cents():
  session = MagicMock()
  session.execute.return_value = [
    _account("1000", 10, 0),
    _account("1100", 20, 0),
    _account("1200", 30, 10),
  ]

  with patch(
    "robosystems.operations.roboledger.reads.trial_balance.find_entity_id",
    return_value=None,
  ):
    tb = get_trial_balance(session)

  assert tb.total_debits == 0.6
  assert tb.total_credits == 0.1
  assert tb.rows[2].net_balance == 0.2


def test_mapped_trial_balance_nets_are_whole_cents():
  session = MagicMock()
  session.execute.return_value = [
    SimpleNamespace(
      reporting_element_id="elem_x",
      qname="rs-gaap:Cash",
      reporting_name="Cash",
      trait="asset",
      balance_type="debit",
      part_of=None,
      total_debits=30,
      total_credits=10,
      counted_debits=30,
      counted_credits=10,
    )
  ]

  tb = get_mapped_trial_balance(session, "map_1")

  assert tb.rows[0].net_balance == 0.2


def _leaf(element_id: str) -> _HierarchyNode:
  return _HierarchyNode(
    element_id=element_id,
    qname=f"rs-gaap:{element_id}",
    name=element_id,
    classification="asset",
    balance_type="debit",
    is_abstract=False,
    depth=1,
  )


def _balance(element_id: str, value: float) -> _Balance:
  return _Balance(
    element_id=element_id,
    qname=f"rs-gaap:{element_id}",
    name=element_id,
    classification="asset",
    balance_type="debit",
    total_debits=value,
    total_credits=0.0,
    net_balance=value,
  )


def test_a_rolled_up_subtotal_is_whole_cents():
  parent = _HierarchyNode(
    element_id="total",
    qname="rs-gaap:total",
    name="total",
    classification="asset",
    balance_type="debit",
    is_abstract=False,
    depth=0,
    children=[_leaf("a"), _leaf("b")],
  )
  balances = {"a": _balance("a", 0.1), "b": _balance("b", 0.2)}

  rows = _build_rows([parent], [balances], {})

  assert rows[-1].values == [0.3]


def test_a_calculated_subtotal_is_whole_cents():
  rows = _build_rows(
    [_leaf("a"), _leaf("b"), _leaf("total")],
    [{"a": _balance("a", 0.1), "b": _balance("b", 0.2)}],
    {"total": [("a", 1.0), ("b", 1.0)]},
  )

  assert next(r for r in rows if r.element_id == "total").values == [0.3]


def test_a_forecast_equity_walk_articulates_with_net_income():
  """A forecast carries sub-cent amounts (a 3% growth compounds them). Equity
  and net income rounded each to the cent on their own stop agreeing: equity
  rounds 389,715.040 and 412,081.125 to a 22,366.09 move while net income
  rounds 22,366.085 to 22,366.08. The rows keep the amounts they were given."""
  rows = _build_rows(
    [_leaf("equity"), _leaf("ni")],
    [
      {"equity": _balance("equity", 389715.04005199997)},
      {
        "equity": _balance("equity", 412081.12500556),
        "ni": _balance("ni", 22366.084953560014),
      },
    ],
    {},
  )

  by_id = {r.element_id: r.values for r in rows}
  move = by_id["equity"][1] - by_id["equity"][0]
  assert abs(move - by_id["ni"][1]) < 0.000_01


def test_a_per_share_row_keeps_its_precision():
  """Earnings per share or a ratio in a received report is not money: it is
  read as reported, not rounded to cents."""
  eps = _HierarchyNode(
    element_id="eps",
    qname="us-gaap:EarningsPerShareBasic",
    name="EPS",
    classification="",
    balance_type="debit",
    is_abstract=False,
    depth=1,
    is_monetary=False,
  )

  rows = _build_rows(
    [eps, _leaf("a")], [{"eps": _balance("eps", 1.2345), "a": _balance("a", 0.125)}], {}
  )

  by_id = {r.element_id: r for r in rows}
  assert by_id["eps"].values == [1.2345]
  assert by_id["a"].values == [0.125]


def test_a_per_share_row_never_reads_negative_zero():
  """A non-money column that nets to zero reads 0.0, not -0.0 ("-$0.00")."""
  eps = _HierarchyNode(
    element_id="eps",
    qname="us-gaap:EarningsPerShareBasic",
    name="EPS",
    classification="",
    balance_type="debit",
    is_abstract=False,
    depth=1,
    is_monetary=False,
  )

  rows = _build_rows(
    [eps], [{"eps": _balance("eps", -0.0)}, {"eps": _balance("eps", 1.5)}], {}
  )

  value = next(r for r in rows if r.element_id == "eps").values[0]
  assert value == 0.0
  assert str(value) == "0.0"


def _abstract(*children: _HierarchyNode) -> _HierarchyNode:
  """Abstracts are stored with no item type and is_monetary false."""
  return _HierarchyNode(
    element_id="abs",
    qname="rs-gaap:SupplementalCashFlowInformationAbstract",
    name="abs",
    classification="",
    balance_type="debit",
    is_abstract=True,
    depth=0,
    children=list(children),
    is_monetary=False,
  )


def test_an_abstract_over_money_rounds_as_money():
  rows = _build_rows(
    [_abstract(_leaf("a"), _leaf("b"))],
    [{"a": _balance("a", 0.1), "b": _balance("b", 0.2)}],
    {},
  )

  assert next(r for r in rows if r.element_id == "abs").values == [0.3]


def test_an_abstract_over_a_per_share_row_keeps_its_precision():
  eps = _HierarchyNode(
    element_id="eps",
    qname="us-gaap:EarningsPerShareBasic",
    name="EPS",
    classification="",
    balance_type="debit",
    is_abstract=False,
    depth=1,
    is_monetary=False,
  )

  rows = _build_rows([_abstract(eps)], [{"eps": _balance("eps", 1.2345)}], {})

  assert next(r for r in rows if r.element_id == "abs").values == [1.2345]


@pytest.mark.parametrize(
  ("item_type", "is_monetary", "rounds"),
  [
    ("monetary", True, True),
    ("perShare", True, False),
    ("ratio", False, False),
    (None, True, True),
    (None, False, False),
    (None, None, True),
  ],
)
def test_a_row_is_money_by_its_item_type_then_its_flag(item_type, is_monetary, rounds):
  assert is_money_element(item_type, is_monetary) is rounds


def _grid(value: float) -> FactGrid:
  return FactGrid(
    structure_id="s",
    structure_name="s",
    block_type="balance_sheet",
    periods=[],
    rows=[
      FactRow(
        element_id="a",
        element_qname="rs-gaap:a",
        element_name="a",
        classification="asset",
        balance_type="debit",
        values=[value],
      )
    ],
  )


def test_summing_entities_grids_is_whole_cents():
  base = _grid(0.1)
  _add_into(base, _grid(0.2))

  assert base.rows[0].values == [0.3]
