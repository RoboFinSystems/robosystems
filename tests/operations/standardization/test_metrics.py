"""A filer's metrics, from its series: flows at a span, stocks at its end, an
average over its two ends, and nothing where an operand is missing."""

from datetime import date

import pytest

from robosystems.operations.information_block.rules.expressions import (
  InvalidRuleExpression,
)
from robosystems.operations.standardization.metric_packages import read_metrics
from robosystems.operations.standardization.metrics import (
  Held,
  Metric,
  compute,
  read,
)
from robosystems.operations.standardization.styles import load_style

pytestmark = pytest.mark.unit

REVENUE, INCOME, EQUITY, ASSETS, DEBTS, CASH, INVESTED = (
  "rs-gaap:Revenues",
  "rs-gaap:NetIncomeLoss",
  "rs-gaap:StockholdersEquity",
  "rs-gaap:AssetsCurrent",
  "rs-gaap:LiabilitiesCurrent",
  "rs-gaap:CashAndCashEquivalentsAtCarryingValue",
  "rs-gaap:ShortTermInvestments",
)
YEAR = (date(2025, 1, 1), date(2025, 12, 31))
TRAILING = (date(2024, 7, 1), date(2025, 6, 30))
OPENS, MID_24, MID_25, CLOSES = (
  date(2024, 12, 31),
  date(2024, 6, 30),
  date(2025, 6, 30),
  date(2025, 12, 31),
)


def metric(name, expression, *, instant=False, fallbacks=None, **operands):
  qname = f"rs-filer-metric:{name}"
  return Metric(qname, expression, {name: qname, **operands}, fallbacks or {}, instant)


MARGIN = metric(
  "NetProfitMargin",
  "$NetProfitMargin = ($NetIncomeLoss / $Revenues)",
  NetIncomeLoss=INCOME,
  Revenues=REVENUE,
)
RETURN = metric(
  "ReturnOnEquity",
  "$ReturnOnEquity = ($NetIncomeLoss / avg($StockholdersEquity))",
  NetIncomeLoss=INCOME,
  StockholdersEquity=EQUITY,
)
CURRENT = metric(
  "CurrentRatio",
  "$CurrentRatio = ($AssetsCurrent / $LiabilitiesCurrent)",
  instant=True,
  AssetsCurrent=ASSETS,
  LiabilitiesCurrent=DEBTS,
)
WORKING = metric(
  "WorkingCapital",
  "$WorkingCapital = ($AssetsCurrent - $LiabilitiesCurrent)",
  instant=True,
  AssetsCurrent=ASSETS,
  LiabilitiesCurrent=DEBTS,
)
TURNOVER = metric(
  "WorkingCapitalTurnover",
  "$WorkingCapitalTurnover = ($Revenues / avg($WorkingCapital))",
  Revenues=REVENUE,
  WorkingCapital=WORKING.qname,
)


def held(**values):
  return {row: Held(value, f"fact:{row}@{at}") for at, (row, value) in values.items()}


def flows():
  return {
    YEAR: {REVENUE: Held(1000.0, "rev-fy"), INCOME: Held(100.0, "ni-fy")},
    TRAILING: {REVENUE: Held(900.0, "rev-ttm"), INCOME: Held(90.0, "ni-ttm")},
  }


def stocks():
  def sheet(at, equity, assets, debts):
    return {
      EQUITY: Held(equity, f"eq-{at}"),
      ASSETS: Held(assets, f"ca-{at}"),
      DEBTS: Held(debts, f"cl-{at}"),
    }

  return {
    MID_24: sheet("mid24", 300.0, 200.0, 100.0),
    OPENS: sheet("opens", 400.0, 260.0, 130.0),
    MID_25: sheet("mid25", 500.0, 300.0, 100.0),
    CLOSES: sheet("closes", 600.0, 450.0, 150.0),
  }


def one(found, qname, end, start=None):
  (value,) = [v for v in found if (v.qname, v.start, v.end) == (qname, start, end)]
  return value


def test_a_flow_over_a_flow_is_computed_for_each_span():
  found = compute(read([MARGIN]), flows(), stocks(), [YEAR, TRAILING])
  assert one(found, MARGIN.qname, YEAR[1], YEAR[0]).value == 0.1
  trailing = one(found, MARGIN.qname, TRAILING[1], TRAILING[0])
  assert (trailing.value, trailing.made_from) == (
    0.1,
    (("ni-ttm", 1.0), ("rev-ttm", 1.0)),
  )


def test_an_average_is_the_balance_before_the_span_and_at_its_end():
  found = compute(read([RETURN]), flows(), stocks(), [YEAR, TRAILING])
  year = one(found, RETURN.qname, YEAR[1], YEAR[0])
  assert year.value == 100.0 / 500.0
  assert year.made_from == (("ni-fy", 1.0), ("eq-opens", 0.5), ("eq-closes", 0.5))
  # Twelve trailing months average the balance now and a year ago.
  trailing = one(found, RETURN.qname, TRAILING[1], TRAILING[0])
  assert trailing.value == 90.0 / 400.0
  assert trailing.made_from[1:] == (("eq-mid24", 0.5), ("eq-mid25", 0.5))


def test_no_balance_before_the_span_leaves_the_metric_out():
  later = {day: sheet for day, sheet in stocks().items() if day != OPENS}
  found = compute(read([RETURN]), flows(), later, [YEAR])
  assert found == []


def test_a_ratio_of_balances_is_a_figure_at_every_balance_date():
  found = compute(read([CURRENT]), flows(), stocks(), [YEAR])
  assert {(v.start, v.end): v.value for v in found} == {
    (None, MID_24): 2.0,
    (None, OPENS): 2.0,
    (None, MID_25): 3.0,
    (None, CLOSES): 3.0,
  }


def test_a_metric_made_of_another_is_computed_after_it_and_names_its_fact():
  names = {OPENS: "wc-opens", CLOSES: "wc-closes"}
  found = compute(
    read([TURNOVER, WORKING]),
    flows(),
    stocks(),
    [YEAR],
    fact_of=lambda qname, start, end: names.get(end, qname),
  )
  turnover = one(found, TURNOVER.qname, YEAR[1], YEAR[0])
  assert turnover.value == 1000.0 / ((130.0 + 300.0) / 2)
  assert turnover.made_from == (
    ("rev-fy", 1.0),
    ("wc-opens", 0.5),
    ("wc-closes", 0.5),
  )


def test_an_operand_with_a_fallback_takes_it_where_the_filer_has_none():
  quick = metric(
    "QuickRatio",
    "$QuickRatio = (($Cash + $Invested) / $LiabilitiesCurrent)",
    instant=True,
    fallbacks={"Invested": 0.0},
    Cash=CASH,
    Invested=INVESTED,
    LiabilitiesCurrent=DEBTS,
  )
  sheets = {CLOSES: {CASH: Held(75.0, "cash"), DEBTS: Held(150.0, "cl")}}
  (value,) = compute(read([quick]), {}, sheets, [])
  assert (value.value, value.made_from) == (0.5, (("cash", 1.0), ("cl", 1.0)))


def test_a_value_is_not_made_of_fallbacks_alone():
  idle = metric(
    "Idle",
    "$Idle = ($Cash + $Invested)",
    instant=True,
    fallbacks={"Cash": 0.0, "Invested": 0.0},
    Cash=CASH,
    Invested=INVESTED,
  )
  assert compute(read([idle]), {}, {CLOSES: {DEBTS: Held(1.0, "cl")}}, []) == []


def test_a_division_by_nothing_leaves_the_metric_out():
  none = dict(flows())
  none[YEAR] = {REVENUE: Held(0.0, "rev-fy"), INCOME: Held(100.0, "ni-fy")}
  assert compute(read([MARGIN]), none, stocks(), [YEAR]) == []


def test_a_rule_that_computes_another_metric_is_refused():
  wrong = Metric(
    "rs-filer-metric:Margin",
    "$Other = ($NetIncomeLoss / $Revenues)",
    {"Other": "rs-filer-metric:Other", "NetIncomeLoss": INCOME, "Revenues": REVENUE},
    {},
    False,
  )
  with pytest.raises(InvalidRuleExpression, match="left side"):
    read([wrong])


def test_metrics_that_depend_on_each_other_are_refused():
  a = metric("A", "$A = ($B + $Revenues)", B="rs-filer-metric:B", Revenues=REVENUE)
  b = metric("B", "$B = ($A + $Revenues)", A="rs-filer-metric:A", Revenues=REVENUE)
  with pytest.raises(InvalidRuleExpression, match="depend on each other"):
    read([a, b])


def test_an_operand_known_in_part_leaves_the_metric_out_and_takes_no_fallback():
  part = metric(
    "Costs",
    "$Costs = ($NetIncomeLoss + $Revenues)",
    fallbacks={"Revenues": 0.0},
    NetIncomeLoss=INCOME,
    Revenues=REVENUE,
  )
  flows = {TRAILING: {INCOME: Held(20.0, "i"), REVENUE: Held(100.0, "r", partial=True)}}
  assert compute(read([MARGIN, part]), flows, {}, flows) == []


def test_operands_in_two_currencies_leave_the_metric_out():
  def sheets(owed: str):
    return {CLOSES: {ASSETS: Held(4.0, "a", "usd"), DEBTS: Held(2.0, "l", owed)}}

  assert [v.value for v in compute(read([CURRENT]), {}, sheets("usd"), [])] == [2.0]
  assert compute(read([CURRENT]), {}, sheets("cad"), []) == []
  # An average is of two dates, and the currency may change between them.
  equity = {
    OPENS: {EQUITY: Held(10.0, "before", "cad")},
    CLOSES: {EQUITY: Held(10.0, "after", "usd")},
  }
  flows = {YEAR: {INCOME: Held(5.0, "i", "usd")}}
  assert compute(read([RETURN]), flows, equity, flows) == []


QUICK = next(m for m in read_metrics() if m.qname == "rs-metric:QuickRatio")


@pytest.mark.parametrize(
  ("rows", "expected"),
  [
    ({}, 0.5),
    ({"rs-gaap:AccountsReceivableNetCurrent": 50.0}, 1.0),
    ({"rs-gaap:ReceivablesNetCurrent": 50.0}, 1.0),
    ({"rs-gaap:AccountsAndOtherReceivablesNetCurrent": 50.0}, 1.0),
    ({"rs-gaap:AvailableForSaleSecuritiesDebtSecuritiesCurrent": 50.0}, 1.0),
    (
      {
        INVESTED: 25.0,
        "rs-gaap:AvailableForSaleSecuritiesDebtSecuritiesCurrent": 25.0,
      },
      1.0,
    ),
  ],
)
def test_the_quick_ratio_reads_every_row_that_holds_receivables_or_securities(
  rows, expected
):
  sheet = {CASH: 50.0, DEBTS: 100.0, **rows}
  held = {CLOSES: {row: Held(value, row) for row, value in sheet.items()}}
  (value,) = compute(read([QUICK]), {}, held, [])
  assert value.value == expected
  assert {fact for fact, _ in value.made_from} == set(sheet)


def test_the_rows_beside_an_operand_are_addends_of_the_corporate_balance_sheet():
  """They add up because the style adds each of them on its own."""
  style = load_style("CorporateFiler")
  added = {row for row, _ in style.totals["balance"]["rs-gaap:AssetsCurrent"]}
  for named, beside in QUICK.beside.items():
    assert {named, *beside} <= added
