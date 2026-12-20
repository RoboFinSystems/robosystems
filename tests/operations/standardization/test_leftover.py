"""The lines left on an other row: what is asked about them, and what an answer
may move."""

import pytest

from robosystems.operations.standardization import ReportLine
from robosystems.operations.standardization.leftover import (
  leftovers,
  rows_beneath,
  settled,
)
from robosystems.operations.standardization.place import place
from robosystems.operations.standardization.rollup import HOLDS, rollup
from robosystems.operations.standardization.styles import load_style
from robosystems.operations.standardization.types import Answer

pytestmark = pytest.mark.unit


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


CURRENT = "us-gaap:AssetsCurrent"
DEPOTS = "exf:PartsHeldAtDepots"


def current_assets() -> list[ReportLine]:
  return [
    line(CURRENT, 30.7),
    line("us-gaap:InventoryNet", 10.3, CURRENT),
    line(DEPOTS, 20.4, CURRENT),
  ]


@pytest.fixture(scope="module")
def style():
  return load_style("CorporateFiler")


def test_the_question_is_about_the_rows_under_the_lines_own_total(style):
  lines = current_assets()
  (left,) = leftovers(lines, place(lines, style), style)
  offered = {row.id for row in left.target.lines}
  assert left.total == "rs-gaap:AssetsCurrent" and left.indices == (2,)
  assert "rs-gaap:InventoryNet" in offered
  # No total, no row for what is left, and nothing from under another total.
  assert not offered & {
    "rs-gaap:AssetsCurrent",
    "rs-gaap:OtherAssetsCurrent",
    "rs-gaap:Goodwill",
  }


def test_a_statement_with_nothing_left_asks_nothing(style):
  lines = [line(CURRENT, 10.3), line("us-gaap:InventoryNet", 10.3, CURRENT)]
  assert leftovers(lines, place(lines, style), style) == []
  assert leftovers([], {}, style) == []


def test_rows_beneath_a_total_reach_through_the_totals_under_it(style):
  rows = rows_beneath(style, "balance", "rs-gaap:Assets")
  assert {"rs-gaap:InventoryNet", "rs-gaap:Goodwill"} <= set(rows)
  assert "rs-gaap:AssetsCurrent" not in rows


def test_only_an_answer_firm_on_both_questions_is_settled():
  answers = {
    "firm": Answer(choice="rs-gaap:InventoryNet", probability=0.9, fits=0.8),
    "no row holds it": Answer(choice="rs-gaap:InventoryNet", probability=0.9, fits=0.6),
    "torn between rows": Answer(
      choice="rs-gaap:InventoryNet", probability=0.5, fits=0.9
    ),
  }
  assert settled(answers) == {"firm": "rs-gaap:InventoryNet"}


def test_a_settled_answer_moves_the_line_and_the_total_still_holds(style):
  lines = current_assets()
  out = place(lines, style, {DEPOTS: "rs-gaap:InventoryNet"})
  assert (out[DEPOTS].row, out[DEPOTS].how) == ("rs-gaap:InventoryNet", "answered")
  rolled = rollup(lines, out, style)
  assert rolled.values["rs-gaap:InventoryNet"] == pytest.approx(30.7)
  assert [check.status for check in rolled.checks] == [HOLDS]


@pytest.mark.parametrize(
  "row",
  [
    "rs-gaap:Goodwill",  # under another total
    "rs-gaap:AssetsCurrent",  # a total
    "rs-gaap:OtherAssetsCurrent",  # the row it is already on
    "rs-gaap:NoSuchRow",
  ],
)
def test_an_answer_naming_a_row_outside_the_total_is_ignored(style, row):
  lines = current_assets()
  out = place(lines, style, {DEPOTS: row})
  assert (out[DEPOTS].row, out[DEPOTS].how) == ("rs-gaap:OtherAssetsCurrent", "other")


def test_an_answer_is_read_only_for_a_line_left_on_an_other_row(style):
  lines = current_assets()
  out = place(lines, style, {"us-gaap:InventoryNet": "rs-gaap:PrepaidExpenseCurrent"})
  assert out["us-gaap:InventoryNet"].how == "name"


def test_a_cost_the_filer_subtracts_keeps_its_sign_on_the_row_it_moves_to(style):
  operating = "us-gaap:OperatingIncomeLoss"
  closure = "exf:PlantClosureCosts"
  lines = [
    line(operating, 60.3, statement="income"),
    line("us-gaap:Revenues", 100.6, operating, "income"),
    line(closure, 40.3, operating, "income", -1.0),
  ]
  out = place(lines, style, {closure: "rs-gaap:RestructuringCharges"})
  assert out[closure].how == "answered"
  rolled = rollup(lines, out, style)
  assert rolled.values["rs-gaap:RestructuringCharges"] == pytest.approx(40.3)
  assert [check.status for check in rolled.checks] == [HOLDS]


def test_an_answer_that_would_change_a_total_the_filer_states_is_ignored(style):
  """A gain the filer adds after operating income is not moved to a row the
  style counts inside operating income: the filer's operating income would
  stop adding up."""
  net, operating, gain = (
    "us-gaap:NetIncomeLoss",
    "us-gaap:OperatingIncomeLoss",
    "exf:GainOnSaleOfUnit",
  )
  lines = [
    line(net, 80.5, statement="income"),
    line(operating, 60.3, net, "income"),
    line("us-gaap:Revenues", 60.3, operating, "income"),
    line(gain, 20.2, net, "income"),
  ]
  before = place(lines, style)
  assert before[gain].how == "other"
  inside = next(
    row
    for row in rows_beneath(style, "income", "rs-gaap:OperatingIncomeLoss")
    if "GainLoss" in row
  )
  after = place(lines, style, {gain: inside})
  assert after[gain] == before[gain]
