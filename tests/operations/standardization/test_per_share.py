"""Share counts and per-share amounts read beside the face lines."""

from datetime import date
from types import SimpleNamespace

import pytest

from robosystems.operations.standardization import (
  PerShareLine,
  face_lines,
  per_share,
  per_share_lines,
)

pytestmark = pytest.mark.unit

END = date(2025, 12, 31)
YEAR = SimpleNamespace(id="fy", period_type="duration", start=date(2025, 1, 1), end=END)
NOW = SimpleNamespace(id="now", period_type="instant", start=None, end=END)


def concept(name: str, item_type: str = "monetaryItemType", abstract: bool = False):
  return SimpleNamespace(
    name=name, pref_label=name, is_abstract=abstract, item_type=item_type, labels=[]
  )


def fact(qname: str, value: float, period=YEAR, dims=()):
  return SimpleNamespace(
    concept_qname=qname,
    period_id=period.id,
    numeric_value=value,
    decimals="0",
    dims=list(dims),
    is_nil=False,
  )


def arc(up: str, down: str, order: float):
  return SimpleNamespace(
    from_qname=up, to_qname=down, order=order, weight=None, preferred_label=None
  )


def model(facts):
  names = {
    "us-gaap:IncomeStatementAbstract": concept(
      "IncomeStatementAbstract", abstract=True
    ),
    "us-gaap:NetIncomeLoss": concept("NetIncomeLoss"),
    "us-gaap:EarningsPerShareBasic": concept(
      "EarningsPerShareBasic", "perShareItemType"
    ),
    "us-gaap:WeightedAverageNumberOfSharesOutstandingBasic": concept(
      "WeightedAverageNumberOfSharesOutstandingBasic", "sharesItemType"
    ),
    "us-gaap:CommonStockSharesIssued": concept(
      "CommonStockSharesIssued", "sharesItemType"
    ),
    "us-gaap:TreasuryStockCommonShares": concept(
      "TreasuryStockCommonShares", "sharesItemType"
    ),
  }
  root = "us-gaap:IncomeStatementAbstract"
  income = SimpleNamespace(
    kind="presentation",
    definition="0000004 - Statement - Consolidated Statements of Operations",
    role_uri="is",
    arcs=[
      arc(root, "us-gaap:NetIncomeLoss", 1.0),
      arc(root, "us-gaap:EarningsPerShareBasic", 2.0),
      arc(root, "us-gaap:WeightedAverageNumberOfSharesOutstandingBasic", 3.0),
    ],
  )
  beside = SimpleNamespace(
    kind="presentation",
    definition="0000003 - Statement - Consolidated Balance Sheets (Parenthetical)",
    role_uri="bsp",
    arcs=[
      arc(root, "us-gaap:CommonStockSharesIssued", 1.0),
      arc(root, "us-gaap:TreasuryStockCommonShares", 2.0),
    ],
  )
  return SimpleNamespace(
    concepts=names, periods=[YEAR, NOW], facts=facts, networks=[income, beside]
  )


def test_per_share_lines_are_read_beside_the_face_and_not_on_it():
  report = model(
    [
      fact("us-gaap:NetIncomeLoss", 500.0),
      fact("us-gaap:EarningsPerShareBasic", 2.5),
      fact("us-gaap:WeightedAverageNumberOfSharesOutstandingBasic", 200.0),
      fact("us-gaap:CommonStockSharesIssued", 230.0, NOW),
      fact("us-gaap:TreasuryStockCommonShares", 20.0, NOW),
    ]
  )
  assert [line.name for line in face_lines(report, END)] == ["us-gaap:NetIncomeLoss"]
  read = {line.name: line for line in per_share_lines(report, END)}
  assert read["us-gaap:EarningsPerShareBasic"].measure == "per_share"
  assert read["us-gaap:CommonStockSharesIssued"].measure == "shares"
  assert read["us-gaap:CommonStockSharesIssued"].statement_name.endswith(
    "(Parenthetical)"
  )
  out = per_share(list(read.values()))
  assert out["EarningsPerShareBasic"].value == 2.5
  # Only the shares issued are stated: outstanding is those less treasury.
  assert out["CommonStockSharesOutstanding"].value == 210.0
  assert out["CommonStockSharesOutstanding"].line == "us-gaap:CommonStockSharesIssued"


def test_a_share_count_by_class_is_added_up_and_a_per_share_amount_is_not():
  def by_class(member: str):
    return [
      SimpleNamespace(
        axis_qname="us-gaap:StatementClassOfStockAxis", member_qname=member
      )
    ]

  report = model(
    [
      fact("us-gaap:CommonStockSharesIssued", 100.0, NOW, by_class("a")),
      fact("us-gaap:CommonStockSharesIssued", 40.0, NOW, by_class("b")),
      fact("us-gaap:EarningsPerShareBasic", 2.0, YEAR, by_class("a")),
      fact("us-gaap:EarningsPerShareBasic", 2.0, YEAR, by_class("b")),
    ]
  )
  read = {line.name: line.value for line in per_share_lines(report, END)}
  assert read == {"us-gaap:CommonStockSharesIssued": 140.0}


def line(name: str, value: float, measure="per_share") -> PerShareLine:
  return PerShareLine(name="us-gaap:" + name, label=name, measure=measure, value=value)


def test_one_line_for_basic_and_diluted_gives_both():
  out = per_share([line("EarningsPerShareBasicAndDiluted", -0.4)])
  assert out["EarningsPerShareBasic"].value == -0.4
  assert out["EarningsPerShareDiluted"].value == -0.4


def test_continuing_operations_per_share_stands_only_with_nothing_discontinued():
  continuing = line("IncomeLossFromContinuingOperationsPerBasicShare", 1.2)
  assert per_share([continuing])["EarningsPerShareBasic"].value == 1.2
  discontinued = line("IncomeLossFromDiscontinuedOperationsNetOfTaxPerBasicShare", 0.3)
  assert "EarningsPerShareBasic" not in per_share([continuing, discontinued])
