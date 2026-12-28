"""The standardization core: questions, the calculation-tree rule, the reader."""

import time
from datetime import date
from itertools import pairwise
from types import SimpleNamespace as NS

import pytest

from robosystems.operations.standardization import (
  QUESTION_VERSION,
  Answer,
  ReportLine,
  Target,
  TargetLine,
  Thresholds,
  build_questions,
  build_state,
  candidates,
  face_lines,
  option_name,
  read_answers,
  resolve,
  statement_of,
)
from robosystems.operations.standardization.report_lines import _faces

pytestmark = pytest.mark.unit

TARGET = Target(
  name="Example framework",
  version="1",
  lines=(
    TargetLine("Cash", "Cash", "balance", "Cash and equivalents."),
    TargetLine("OtherCurrentAssets", "Other current assets", "balance"),
    TargetLine("Debt", "Debt", "balance"),
    TargetLine("Revenue", "Revenue", "income"),
  ),
  totals={"balance": ("Total assets",)},
)


def line(name: str, parent: str | None = None, subtotal: bool = False) -> ReportLine:
  return ReportLine(
    name=name,
    label=name,
    statement="balance",
    value=1_000_000.0,
    statement_name="Balance Sheets",
    calc_parent=parent,
    is_subtotal=subtotal,
  )


def answer(choice: str, fits: float = 0.95) -> Answer:
  return Answer(choice=choice, probability=0.9, fits=fits)


class TestQuestions:
  def test_option_name_drops_the_prefix(self):
    assert option_name("tgt:OtherCurrentAssets") == "other_current_assets"

  def test_state_offers_only_the_statements_own_lines(self):
    state = build_state("Example Foods, Inc.", [line("Cash")], TARGET)
    assert set(state["framework_lines"]) == {"cash", "other_current_assets", "debt"}
    assert state["framework_lines"]["cash"] == "Cash. Cash and equivalents."
    assert state["framework_totals"] == ["Total assets"]
    assert state["statement_lines"][0]["amount"] == "1 million"

  def test_two_questions_a_line_and_a_part_of_the_statement(self):
    lines = [line("A"), line("B"), line("C")]
    assert set(build_questions(lines, TARGET)) == {
      f"{kind}_{i}" for kind in ("line", "fits") for i in range(3)
    }
    assert set(build_questions(lines, TARGET, [2])) == {"line_2", "fits_2"}

  def test_two_statements_in_one_request_are_refused(self):
    other = ReportLine(name="R", label="R", statement="income", value=1.0)
    with pytest.raises(ValueError, match="one statement"):
      build_state("Example Foods, Inc.", [line("A"), other], TARGET)

  def test_answers_come_back_as_target_ids(self):
    raw = {
      "line_0": {"choice": "debt", "probabilities": {"debt": 0.8}},
      "fits_0": {"noul": 0.6},
    }
    assert read_answers([line("Notes")], TARGET, raw) == {
      "Notes": Answer(choice="Debt", probability=0.8, fits=0.6)
    }

  def test_a_choice_the_target_lacks_is_refused(self):
    raw = {
      "line_0": {"choice": "revenue", "probabilities": {"revenue": 1.0}},
      "fits_0": {"noul": 1.0},
    }
    with pytest.raises(ValueError, match="not a line"):
      read_answers([line("Notes")], TARGET, raw)


class TestResolve:
  def test_the_companion_answer_decides_a_line_alone(self):
    lines = [line("Yes"), line("No"), line("Maybe")]
    answers = {
      "Yes": answer("Cash", 0.7),
      "No": answer("Cash", 0.3),
      "Maybe": answer("Cash", 0.5),
    }
    out = resolve(lines, answers, additive=True)
    assert (out["Yes"].target_line, out["Yes"].how) == ("Cash", "mapped")
    assert (out["No"].target_line, out["No"].how) == (None, "none")
    assert out["Maybe"].how == "unsettled" and not out["Maybe"].settled

  def test_a_part_is_counted_through_its_total(self):
    lines = [line("Total", subtotal=True), line("Part", "Total")]
    answers = {"Total": answer("Cash"), "Part": answer("Cash")}
    out = resolve(lines, answers, additive=True)
    assert out["Total"].how == "subtotal, parts agree"
    assert (out["Part"].target_line, out["Part"].how) == (None, "counted in its total")

  def test_a_subtotal_whose_parts_split_goes_nowhere(self):
    lines = [line("Total", subtotal=True), line("A", "Total"), line("B", "Total")]
    answers = {
      "Total": answer("OtherCurrentAssets"),
      "A": answer("Cash"),
      "B": answer("OtherCurrentAssets"),
    }
    out = resolve(lines, answers, additive=True)
    assert out["Total"].how == "split subtotal"
    assert out["A"].target_line == "Cash"
    assert out["B"].target_line == "OtherCurrentAssets"

  def test_a_statement_that_is_not_additive_keeps_its_subtotals_answer(self):
    lines = [line("Total", subtotal=True), line("A", "Total")]
    answers = {"Total": answer("Debt"), "A": answer("Cash")}
    out = resolve(lines, answers, additive=False)
    assert out["Total"].how == "mapped" and out["A"].how == "mapped"

  def test_a_counted_total_still_guards_the_lines_two_levels_down(self):
    lines = [line("Top", subtotal=True), line("Mid", "Top", True), line("Leaf", "Mid")]
    answers = {name: answer("Cash") for name in ("Top", "Mid", "Leaf")}
    out = resolve(lines, answers, additive=True)
    assert [out[n].target_line for n in ("Top", "Mid", "Leaf")] == ["Cash", None, None]

  def test_thresholds_are_the_callers(self):
    out = resolve(
      [line("A")], {"A": answer("Cash", 0.5)}, True, Thresholds(yes=0.5, no=0.2)
    )
    assert out["A"].target_line == "Cash"

  def test_a_cycle_in_the_reports_tree_does_not_hang(self):
    lines = [line("A", "B"), line("B", "A")]
    out = resolve(lines, {"A": answer("Cash"), "B": answer("Debt")}, additive=True)
    assert set(out) == {"A", "B"}

  def test_candidates_keep_the_raw_answer(self):
    lines = [line("Maybe")]
    answers = {"Maybe": answer("Cash", 0.5)}
    (row,) = candidates(
      "Example Foods, Inc.", lines, answers, resolve(lines, answers, True), TARGET
    )
    assert row.as_row() == {
      "issuer": "Example Foods, Inc.",
      "line": "Maybe",
      "statement": "balance",
      "target_line": None,
      "probability": 0.9,
      "source": "decision_model",
      "target_version": "1",
      "question_version": QUESTION_VERSION,
      "evidence": {"choice": "Cash", "fits": 0.5, "how": "unsettled"},
    }


class TestStatementOf:
  @pytest.mark.parametrize(
    ("title", "expected"),
    [
      ("Consolidated Balance Sheets", "balance"),
      ("Consolidated Statements of Financial Condition", "balance"),
      ("Consolidated Balance Sheets (Parenthetical)", None),
      ("Consolidated Statements of Cash Flows", "cashflow"),
      ("Consolidated Statements of Income", "income"),
      ("Consolidated Statements of Operations", "income"),
      ("Consolidated Statements of Comprehensive Income", "comprehensive"),
      ("Statements of Operations and Comprehensive Loss", "income"),
      ("CONSOLIDATED STATEMENTS OF OPERATION", "income"),
      ("Consolidated Statements of Loss", "income"),
      ("Consolidated Statements of Net Loss and Comprehensive Loss", "income"),
      ("Consolidated Statements of Comprehensive Loss", "comprehensive"),
      ("Consolidated Statements of Comprehensive Earnings", "comprehensive"),
      ("Consolidated Statements of Comprehensive (Loss) Income", "comprehensive"),
      ("Consolidated Statements of Comprehensive (Loss)/Income", "comprehensive"),
      (
        "Condensed Consolidated Statements of Comprehensive Operations",
        "comprehensive",
      ),
      ("Consolidated Statements of Earnings and Comprehensive Earnings", "income"),
      ("Statements of Earnings and Total Comprehensive Earnings", "income"),
      ("Consolidated Statements of Operations & Comprehensive Income (Loss)", "income"),
      ("Consolidated Statements of Income and of Comprehensive Income", "income"),
      ("Statements of Earnings, Comprehensive Income and Retained Earnings", "income"),
      ("Consolidated Statements of Profit and Other Comprehensive Income", "income"),
      ("Income Statements and Statements of Comprehensive Income", "income"),
      (
        "Statements of Changes in Retained Earnings, Accumulated Other "
        "Comprehensive Loss",
        "comprehensive",
      ),
      (
        "Consolidated Statements of Operations and Comprehensive (Loss) Income",
        "income",
      ),
      ("Consolidated Statements of Stockholders' Equity (Deficit)", None),
      ("Consolidated Statements of Allowance for Loan Losses", None),
      ("Statement of Changes in Loss Reserves", None),
      ("Consolidated Statements of Credit Losses", None),
      ("Consolidated Statements of Stockholders' Equity", None),
    ],
  )
  def test_titles(self, title, expected):
    assert statement_of(f"0000002 - Statement - {title}") == expected

  def test_a_disclosure_is_not_a_statement(self):
    assert statement_of("0000030 - Disclosure - Income Taxes") is None


class TestWhichStatementIsRead:
  @staticmethod
  def _net(definition: str):
    return NS(kind="presentation", definition=definition)

  def test_a_comprehensive_statement_filed_first_is_not_the_income_statement(self):
    comprehensive = self._net(
      "100030 - Statement - Consolidated Statements of Comprehensive (Loss) Income"
    )
    operations = self._net("100040 - Statement - Consolidated Statements of Operations")
    taken = _faces(NS(networks=[comprehensive, operations]))
    assert taken["income"] is operations
    assert taken["comprehensive"] is comprehensive

  def test_with_no_income_statement_the_comprehensive_one_is_read_as_it(self):
    only = self._net(
      "100030 - Statement - Consolidated Statements of Comprehensive Earnings"
    )
    assert _faces(NS(networks=[only]))["income"] is only


def _model():
  def concept(name, abstract=False, item_type="monetaryItemType"):
    return NS(
      name=name,
      pref_label=name,
      is_abstract=abstract,
      item_type=item_type,
      labels=[NS(role="http://www.xbrl.org/2003/role/label", value=name)],
    )

  def arc(up, down, order):
    return NS(from_qname=up, to_qname=down, order=order, preferred_label=None)

  def fact(qname, period_id, value, decimals="-3", dims=None):
    return NS(
      concept_qname=qname,
      period_id=period_id,
      numeric_value=value,
      decimals=decimals,
      dims=dims or [],
      is_nil=False,
    )

  def dim(axis, member):
    return NS(axis_qname=axis, member_qname=member)

  role = "http://example.com/role/BalanceSheets"
  return NS(
    concepts={
      "x:Abstract": concept("Assets", abstract=True),
      "x:Cash": concept("Cash"),
      "x:Inventory": concept("Inventory"),
      "x:Assets": concept("Total assets"),
      "x:Shares": concept("Shares outstanding", item_type="sharesItemType"),
    },
    periods=[
      NS(id="now", period_type="instant", start=None, end=date(2024, 12, 31)),
      NS(id="then", period_type="instant", start=None, end=date(2023, 12, 31)),
    ],
    facts=[
      fact("x:Cash", "now", 5_000_000.0),
      fact("x:Cash", "now", 5_100_000.0, decimals="-5"),
      fact("x:Cash", "then", 4_000_000.0),
      fact("x:Inventory", "now", 2_000_000.0, dims=[dim("x:SiteAxis", "x:North")]),
      fact("x:Inventory", "now", 1_000_000.0, dims=[dim("x:SiteAxis", "x:South")]),
      fact("x:Cash", "now", 9.0, dims=[dim("x:SiteAxis", "x:North")]),
      fact("x:Assets", "now", 9_000_000.0),
      fact("x:Shares", "now", 100.0),
    ],
    networks=[
      NS(
        kind="presentation",
        definition="0000002 - Statement - Consolidated Balance Sheets",
        role_uri=role,
        arcs=[
          arc("x:Abstract", "x:Assets", 3),
          arc("x:Abstract", "x:Cash", 1),
          arc("x:Abstract", "x:Inventory", 2),
          arc("x:Abstract", "x:Shares", 4),
        ],
      ),
      NS(
        kind="calculation",
        definition="0000002 - Statement - Consolidated Balance Sheets",
        role_uri=role,
        arcs=[NS(from_qname="x:Assets", to_qname="x:Cash")],
      ),
    ],
  )


def _layered_model(levels: int):
  """A balance sheet whose every line is listed under both lines above it."""
  model = _model()
  names = [(f"x:Level{i}A", f"x:Level{i}B") for i in range(levels)]
  arcs = [
    NS(from_qname="x:Abstract", to_qname=q, order=i, preferred_label=None)
    for i, q in enumerate(names[0])
  ]
  for ups, downs in pairwise(names):
    for up in ups:
      arcs += [
        NS(from_qname=up, to_qname=down, order=i, preferred_label=None)
        for i, down in enumerate(downs)
      ]
  template = model.concepts["x:Cash"]
  for pair in names:
    for q in pair:
      model.concepts[q] = NS(**{**vars(template), "name": q, "pref_label": q})
      model.facts.append(NS(**{**vars(model.facts[0]), "concept_qname": q}))
  model.networks[0].arcs = arcs
  return model, [q for pair in names for q in pair]


class TestFaceLines:
  def test_a_line_listed_under_many_headings_is_read_once(self):
    # Twenty-two levels, each line under both lines above: four million paths.
    model, names = _layered_model(22)
    began = time.thread_time()
    lines = face_lines(model, date(2024, 12, 31))
    assert time.thread_time() - began < 1.0
    # Down the first of each pair, then the second of each on the way back up.
    assert [ln.name for ln in lines] == [*names[0::2], *reversed(names[1::2])]

  def test_reads_the_period_in_presentation_order(self):
    lines = face_lines(_model(), date(2024, 12, 31))
    assert [(ln.name, ln.value) for ln in lines] == [
      ("x:Cash", 5_000_000.0),
      ("x:Inventory", 3_000_000.0),
      ("x:Assets", 9_000_000.0),
    ]

  def test_a_line_stated_only_by_member_is_the_sum_over_its_members(self):
    lines = {ln.name: ln.value for ln in face_lines(_model(), date(2024, 12, 31))}
    assert lines["x:Inventory"] == 3_000_000.0
    # A line with a value of its own keeps it; its breakdown is not added.
    assert lines["x:Cash"] == 5_000_000.0

  def test_a_line_carries_its_heading_its_total_and_its_statement(self):
    cash, _, assets = face_lines(_model(), date(2024, 12, 31))
    assert cash.section == "Assets" and cash.calc_parent == "x:Assets"
    assert assets.is_subtotal and not cash.is_subtotal
    assert cash.statement == "balance"
    assert cash.statement_name == "Consolidated Balance Sheets"

  def test_a_line_names_the_facts_its_value_is_read_from(self):
    model = _model()
    for n, fact in enumerate(model.facts):
      fact.id = f"fact-{n}"
    by_value = {
      (f.concept_qname, f.numeric_value): f.id for f in model.facts if f.dims
    } | {
      (f.concept_qname, f.numeric_value, "plain"): f.id
      for f in model.facts
      if not f.dims
    }
    lines = {ln.name: ln for ln in face_lines(model, date(2024, 12, 31))}
    # The fact that states the figure taken, not the rounder one beside it.
    assert lines["x:Cash"].facts == (by_value[("x:Cash", 5_000_000.0, "plain")],)
    # A line made from its members names each member's fact.
    assert set(lines["x:Inventory"].facts) == {
      by_value[("x:Inventory", 2_000_000.0)],
      by_value[("x:Inventory", 1_000_000.0)],
    }

  def test_of_two_facts_stating_one_figure_the_more_precise_is_named(self):
    for order in (1, -1):
      model = _model()
      for n, fact in enumerate(model.facts):
        fact.id = f"fact-{n}"
      exact = NS(**{**vars(model.facts[0]), "decimals": "0", "id": "exact"})
      model.facts = [*model.facts, exact][::order]
      lines = {ln.name: ln for ln in face_lines(model, date(2024, 12, 31))}
      assert lines["x:Cash"].facts == ("exact",)

  def test_a_report_whose_facts_carry_no_identifier_names_none(self):
    assert all(ln.facts == () for ln in face_lines(_model(), date(2024, 12, 31)))

  def test_another_period_reads_its_own_values(self):
    (cash,) = face_lines(_model(), date(2023, 12, 31))
    assert cash.value == 4_000_000.0

  def test_given_values_replace_the_reports_facts(self):
    lines = face_lines(_model(), date(2024, 12, 31), values={"x:Inventory": 7.0})
    assert [(ln.name, ln.value) for ln in lines] == [("x:Inventory", 7.0)]

  def test_a_member_that_is_the_sum_of_others_is_not_added_again(self):
    from robosystems.operations.standardization.report_lines import _leaves

    group = {"all": 10e6, "a": 4e6, "b": 6e6, "c": 2.5e6}
    assert _leaves(group) == {"a": 4e6, "b": 6e6, "c": 2.5e6}
    assert _leaves({"a": 5e6, "b": 7e6}) == {"a": 5e6, "b": 7e6}
