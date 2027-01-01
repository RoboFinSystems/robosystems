"""Runs read together, and the mapping the decisions make."""

import pytest

from robosystems.operations.standardization import ReportLine, resolve
from robosystems.operations.standardization.agreement import Pick, agree
from robosystems.operations.standardization.mapping import NOTHING_PLACED, draft

pytestmark = pytest.mark.unit

ADDITIVE = frozenset({"income", "balance"})


def line(
  name: str,
  parent: str | None = None,
  weight: float = 1.0,
  subtotal: bool = False,
  statement: str = "income",
  value: float = 100.0,
  **more,
) -> ReportLine:
  return ReportLine(
    name=name,
    label=name,
    statement=statement,
    value=value,
    calc_parent=parent,
    calc_weight=weight,
    is_subtotal=subtotal,
    **more,
  )


def decided(rows, picks, statement="income"):
  agreed = agree(rows, [picks, picks, picks])
  return (
    {statement: resolve(rows, agreed.answers, additive=statement in ADDITIVE)},
    {statement: agreed.totals},
    {statement: agreed.split},
  )


class TestAgree:
  def test_a_line_settles_only_where_every_run_agrees(self):
    rows = [line("Sales"), line("Fees")]
    agreed = agree(
      rows,
      [
        {"Sales": Pick("line", "Revenue"), "Fees": Pick("line", "Revenue")},
        {"Sales": Pick("line", "Revenue"), "Fees": Pick("none")},
        {"Sales": Pick("line", "Revenue"), "Fees": Pick("line", "Revenue")},
      ],
    )
    assert agreed.answers["Sales"].fits == 1.0
    assert agreed.answers["Fees"].fits == 0.5
    assert agreed.answers["Fees"].choice == "Revenue"
    assert agreed.answers["Fees"].probability == pytest.approx(2 / 3)
    assert list(agreed.split) == ["Fees"]
    decisions = resolve(rows, agreed.answers, additive=True)
    assert decisions["Sales"].target_line == "Revenue"
    assert decisions["Fees"].how == "unsettled"

  def test_more_than_half_settles_a_line_when_asked_and_names_it_outvoted(self):
    rows = [line("Sales"), line("Fees"), line("Other")]
    runs = [
      {"Sales": Pick("line", "Revenue"), "Fees": Pick("line", "Revenue")},
      {"Sales": Pick("line", "Revenue"), "Fees": Pick("none")},
      {"Sales": Pick("line", "Revenue"), "Fees": Pick("line", "Revenue")},
    ]
    agreed = agree(rows, runs, needed=2)
    assert agreed.answers["Fees"].fits == 1.0
    assert agreed.answers["Fees"].choice == "Revenue"
    assert list(agreed.outvoted) == ["Fees"]
    assert agreed.outvoted["Fees"][1] == Pick("none")
    # one answer of three is not more than half, and no answer is never a pick
    assert agreed.answers["Other"].fits == 0.5
    assert list(agreed.split) == ["Other"]
    assert "Sales" not in agreed.outvoted

  def test_two_runs_saying_none_outvote_one_that_places_the_line(self):
    rows = [line("Fees")]
    runs = [
      {"Fees": Pick("none")},
      {"Fees": Pick("line", "Revenue")},
      {"Fees": Pick("none")},
    ]
    agreed = agree(rows, runs, needed=2)
    assert agreed.answers["Fees"].fits == 0.0
    assert not agreed.split

  def test_less_than_more_than_half_is_refused(self):
    rows = [line("Sales")]
    runs = [{"Sales": Pick("line", "Revenue")}] * 4
    for needed in (0, 2, 5):
      with pytest.raises(ValueError, match="more than half"):
        agree(rows, runs, needed=needed)
    assert agree(rows, runs, needed=3).answers["Sales"].fits == 1.0

  def test_a_run_that_did_not_answer_counts_against_agreement(self):
    rows = [line("Sales")]
    agreed = agree(rows, [{"Sales": Pick("line", "Revenue")}, {}])
    assert agreed.answers["Sales"].fits == 0.5
    assert agreed.split["Sales"] == (Pick("line", "Revenue"), None)

  def test_an_agreed_total_is_kept_and_placed_nowhere(self):
    rows = [line("GrossProfit", subtotal=True)]
    same = {"GrossProfit": Pick("total", "GrossProfitTotal")}
    agreed = agree(rows, [same, same])
    assert agreed.totals == {"GrossProfit": "GrossProfitTotal"}
    assert agreed.answers["GrossProfit"].fits == 0.0

  def test_no_runs_is_an_error(self):
    with pytest.raises(ValueError):
      agree([line("Sales")], [])


TARGET_LINES = {
  "Revenue": "income",
  "Costs": "income",
  "OtherNet": "income",
  "Tax": "income",
}
TOTALS = {
  "income": {
    "Operating": [("Revenue", 1.0), ("Costs", -1.0), ("OtherNet", 1.0)],
    "Net": [("Operating", 1.0), ("Tax", -1.0)],
  }
}


class TestDraft:
  def test_a_sign_is_the_product_of_the_two_trees(self):
    rows = [
      line("Sales", "OperatingIncome"),
      line("Selling", "OperatingIncome", -1.0),
      line("Impairment", "OperatingIncome", -1.0),
      line("OperatingIncome", subtotal=True),
    ]
    picks = {
      "Sales": Pick("line", "Revenue"),
      "Selling": Pick("line", "Costs"),
      "Impairment": Pick("line", "OtherNet"),
      "OperatingIncome": Pick("total", "Operating"),
    }
    out = draft(rows, *_unpack(decided(rows, picks)))
    terms = {rule.target: rule.terms for rule in out.rules}
    assert terms["Revenue"] == (("Sales", 1.0),)
    # A cost the report subtracts, on a line the framework subtracts: as stated.
    assert terms["Costs"] == (("Selling", 1.0),)
    # The same on a line the framework adds: negated.
    assert terms["OtherNet"] == (("Impairment", -1.0),)
    assert [(t.target, t.reported) for t in out.ties] == [
      ("Operating", (("OperatingIncome", 1.0),))
    ]

  def test_a_line_with_nothing_placed_says_so(self):
    rows = [line("Sales")]
    out = draft(rows, *_unpack(decided(rows, {"Sales": Pick("line", "Revenue")})))
    tax = next(rule for rule in out.rules if rule.target == "Tax")
    assert tax.absent == "none" and tax.note == NOTHING_PLACED
    assert [rule.target for rule in out.rules] == list(TARGET_LINES)

  def test_an_unsettled_line_is_left_and_noted_on_the_line_it_leaned_to(self):
    rows = [line("Sales"), line("Fees")]
    agreed = agree(
      rows,
      [
        {"Sales": Pick("line", "Revenue"), "Fees": Pick("line", "Revenue")},
        {"Sales": Pick("line", "Revenue"), "Fees": Pick("none")},
      ],
    )
    decisions = {"income": resolve(rows, agreed.answers, additive=True)}
    out = draft(
      rows,
      decisions,
      TARGET_LINES,
      TOTALS,
      ADDITIVE,
      {"income": agreed.totals},
      {"income": agreed.split},
    )
    assert [u.line for u in out.unsettled] == ["Fees"]
    assert out.unsettled[0].picks == ("line Revenue", "none")
    revenue = next(rule for rule in out.rules if rule.target == "Revenue")
    assert revenue.terms == (("Sales", 1.0),)
    assert "Unsettled" in (revenue.note or "")

  @pytest.mark.parametrize(
    ("value", "weight", "wanted"),
    [
      # A filing: the payment stated positive, subtracted in the tree.
      (500.0, -1.0, 1.0),
      # A page: the payment printed negative, every line adding.
      (-500.0, 1.0, -1.0),
    ],
  )
  def test_an_outflow_line_comes_out_positive_however_the_report_states_it(
    self, value, weight, wanted
  ):
    rows = [
      line("Capex", "Investing", weight, statement="cashflow", value=value),
      line("Receipts", "Investing", statement="cashflow"),
      line("Investing", subtotal=True, statement="cashflow"),
    ]
    picks = {
      "Capex": Pick("line", "CapitalSpend"),
      "Receipts": Pick("line", "OtherFlows"),
      "Investing": Pick("none"),
    }
    agreed = agree(rows, [picks])
    out = draft(
      rows,
      {"cashflow": resolve(rows, agreed.answers, additive=False)},
      {"CapitalSpend": "cashflow", "OtherFlows": "cashflow"},
      {},
      ADDITIVE,
      outflows=frozenset({"CapitalSpend"}),
    )
    terms = {rule.target: rule.terms for rule in out.rules}
    assert terms["CapitalSpend"] == (("Capex", wanted),)
    assert value * wanted == 500.0
    # A line of the same statement on a line that is no outflow keeps its sign.
    assert terms["OtherFlows"] == (("Receipts", 1.0),)

  def test_a_line_in_no_total_enters_as_stated(self):
    rows = [
      line("InterestPaid", statement="cashflow"),
      line("Minority", statement="income"),
    ]
    out = draft(
      rows,
      {
        "cashflow": {"InterestPaid": _decision("InterestPaid", "Interest")},
        "income": {"Minority": _decision("Minority", "Costs")},
      },
      {"Interest": "cashflow", "Costs": "income"},
      TOTALS,
      ADDITIVE,
      outflows=frozenset({"Interest"}),
    )
    terms = {rule.target: rule.terms for rule in out.rules}
    assert terms["Interest"] == (("InterestPaid", 1.0),)
    # "Costs" is subtracted in the framework, but nothing in the report says
    # how the line adds, so it is not turned round.
    assert terms["Costs"] == (("Minority", 1.0),)

  def test_one_element_feeds_one_line_across_statements(self):
    rows = [
      line("NetIncome", statement="income"),
      line("NetIncome", statement="cashflow"),
    ]
    out = draft(
      rows,
      {
        "income": {"NetIncome": _decision("NetIncome", "Revenue")},
        "cashflow": {"NetIncome": _decision("NetIncome", "Flow")},
      },
      {"Revenue": "income", "Flow": "cashflow"},
      {},
      ADDITIVE,
    )
    assert [u.line for u in out.unsettled] == ["NetIncome"]
    assert "already counted" in out.unsettled[0].reason


class TestTies:
  ROWS = [
    line("Common", "Equity", statement="balance"),
    line("Retained", "Equity", statement="balance"),
    line("Equity", "TotalEquity", subtotal=True, statement="balance"),
    line("Minority", "TotalEquity", statement="balance"),
    line("TotalEquity", "LiabilitiesAndEquity", subtotal=True, statement="balance"),
    line("Redeemable", "LiabilitiesAndEquity", statement="balance", value=6.0),
    line("LiabilitiesAndEquity", subtotal=True, statement="balance"),
  ]
  LINES = {"ToParent": "balance", "NonControlling": "balance"}
  COMPUTED = {"balance": {"AllEquity": [("ToParent", 1.0), ("NonControlling", 1.0)]}}

  def _draft(self, picks):
    agreed = agree(self.ROWS, [picks])
    return draft(
      self.ROWS,
      {"balance": resolve(self.ROWS, agreed.answers, additive=True)},
      self.LINES,
      self.COMPUTED,
      ADDITIVE,
      {"balance": agreed.totals},
    )

  def test_a_wider_framework_total_is_tied_with_the_lines_stated_outside(self):
    out = self._draft(
      {
        "Common": Pick("line", "ToParent"),
        "Retained": Pick("line", "ToParent"),
        "Equity": Pick("line", "ToParent"),
        "Minority": Pick("line", "NonControlling"),
        "Redeemable": Pick("line", "NonControlling"),
        "TotalEquity": Pick("total", "AllEquity"),
        "LiabilitiesAndEquity": Pick("none"),
      }
    )
    assert [(t.target, t.reported) for t in out.ties] == [
      ("AllEquity", (("TotalEquity", 1.0), ("Redeemable", 1.0)))
    ]
    assert len(out.widened) == 1

  def test_a_line_under_the_stated_total_left_out_keeps_the_plain_tie(self):
    """So the check fails and a person sees the line that was dropped."""
    out = self._draft(
      {
        "Common": Pick("line", "ToParent"),
        "Retained": Pick("line", "ToParent"),
        "Equity": Pick("line", "ToParent"),
        "Minority": Pick("none"),
        "Redeemable": Pick("line", "NonControlling"),
        "TotalEquity": Pick("total", "AllEquity"),
        "LiabilitiesAndEquity": Pick("none"),
      }
    )
    assert [(t.target, t.reported) for t in out.ties] == [
      ("AllEquity", (("TotalEquity", 1.0),))
    ]
    assert out.widened == []

  def test_a_stated_total_with_no_tree_under_it_is_tied_as_stated(self):
    """A report read from a page: the total is printed, its parts are not
    linked to it. Nothing says the other lines sit outside it."""
    rows = [
      line("Common", statement="balance"),
      line("Minority", statement="balance"),
      line("TotalEquity", subtotal=True, statement="balance"),
    ]
    agreed = agree(
      rows,
      [
        {
          "Common": Pick("line", "ToParent"),
          "Minority": Pick("line", "NonControlling"),
          "TotalEquity": Pick("total", "AllEquity"),
        }
      ],
    )
    out = draft(
      rows,
      {"balance": resolve(rows, agreed.answers, additive=True)},
      self.LINES,
      self.COMPUTED,
      ADDITIVE,
      {"balance": agreed.totals},
    )
    assert [(t.target, t.reported) for t in out.ties] == [
      ("AllEquity", (("TotalEquity", 1.0),))
    ]
    assert out.widened == []


class TestMemberOnlyLine:
  def test_the_stated_total_is_taken_whole(self):
    rows = [
      line("Common", "Equity", statement="balance", derived_from=("Class=A",)),
      line("Retained", "Equity", statement="balance"),
      line("Treasury", "Equity", -1.0, statement="balance"),
      line("Equity", subtotal=True, statement="balance"),
    ]
    picks = {
      "Common": Pick("line", "ToParent"),
      "Retained": Pick("line", "ToParent"),
      "Treasury": Pick("line", "ToParent"),
      "Equity": Pick("none"),
    }
    agreed = agree(rows, [picks])
    out = draft(
      rows,
      {"balance": resolve(rows, agreed.answers, additive=True)},
      {"ToParent": "balance"},
      {},
      ADDITIVE,
    )
    assert out.rules[0].terms == (("Equity", 1.0),)
    assert out.unsettled == []
    assert "taken whole" in (out.rules[0].note or "")

  def test_two_parts_by_member_under_one_total_take_it_once(self):
    rows = [
      line("ClassA", "Equity", statement="balance", derived_from=("Class=A",)),
      line("ClassB", "Equity", statement="balance", derived_from=("Class=B",)),
      line("Retained", "Equity", statement="balance"),
      line("Equity", subtotal=True, statement="balance"),
    ]
    picks = {
      "ClassA": Pick("line", "ToParent"),
      "ClassB": Pick("line", "ToParent"),
      "Retained": Pick("line", "ToParent"),
      "Equity": Pick("none"),
    }
    agreed = agree(rows, [picks])
    out = draft(
      rows,
      {"balance": resolve(rows, agreed.answers, additive=True)},
      {"ToParent": "balance"},
      {},
      ADDITIVE,
    )
    assert out.rules[0].terms == (("Equity", 1.0),)
    assert out.unsettled == []

  def test_it_is_left_where_its_siblings_went_elsewhere(self):
    rows = [
      line("Common", "Equity", statement="balance", derived_from=("Class=A",)),
      line("Retained", "Equity", statement="balance"),
      line("Equity", subtotal=True, statement="balance"),
    ]
    picks = {
      "Common": Pick("line", "ToParent"),
      "Retained": Pick("line", "Other"),
      "Equity": Pick("none"),
    }
    agreed = agree(rows, [picks])
    out = draft(
      rows,
      {"balance": resolve(rows, agreed.answers, additive=True)},
      {"ToParent": "balance", "Other": "balance"},
      {},
      ADDITIVE,
    )
    assert [u.line for u in out.unsettled] == ["Common"]


def _decision(name, target):
  from robosystems.operations.standardization import Decision

  return Decision(name, target, "mapped")


def _unpack(parts):
  decisions, totals, split = parts
  return decisions, TARGET_LINES, TOTALS, ADDITIVE, totals, split
