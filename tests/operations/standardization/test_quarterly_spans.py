"""A quarterly report states a statement for more than one span: which spans
the reader finds, and that each can be read on its own."""

from datetime import date
from types import SimpleNamespace as NS

import pytest

from robosystems.operations.standardization import face_lines, face_spans

pytestmark = pytest.mark.unit

END = date(2025, 9, 30)
QUARTER, YEAR_TO_DATE = date(2025, 7, 1), date(2025, 1, 1)
INCOME = ("x:Revenues", "x:Costs", "x:NetIncome")
CASHFLOW = ("x:NetIncome", "x:Depreciation", "x:Receivables", "x:CashFromOperations")


def _model(spans, cashflow_quarter=("x:NetIncome",)):
  """An income statement stated for each of ``spans`` and a cash flow
  statement for the year to date, with the lines in ``cashflow_quarter``
  stated for the three months too."""
  periods = {
    "quarter": NS(id="quarter", period_type="duration", start=QUARTER, end=END),
    "ytd": NS(id="ytd", period_type="duration", start=YEAR_TO_DATE, end=END),
    "before": NS(
      id="before",
      period_type="duration",
      start=date(2024, 7, 1),
      end=date(2024, 9, 30),
    ),
  }

  def fact(qname, period, value):
    return NS(
      concept_qname=qname,
      period_id=period,
      numeric_value=value,
      decimals="-3",
      dims=[],
      is_nil=False,
    )

  def network(kind, title, role, pairs):
    return NS(
      kind=kind,
      definition=f"000000{role} - Statement - {title}",
      role_uri=f"http://example.com/role/{role}",
      arcs=[
        NS(from_qname=up, to_qname=down, order=n, preferred_label=None, weight=weight)
        for n, (up, down, weight) in enumerate(pairs)
      ],
    )

  scale = {"quarter": 1.0, "ytd": 3.0}
  figures = {"x:Revenues": 500_300.0, "x:Costs": 300_100.0, "x:NetIncome": 200_200.0}
  facts = [
    fact(qname, span, value * scale[span])
    for span in spans
    for qname, value in figures.items()
  ]
  facts += [fact(qname, "before", value) for qname, value in figures.items()]
  flows = {
    "x:Depreciation": 40_100.0,
    "x:Receivables": -10_200.0,
    "x:CashFromOperations": 630_500.0,
  }
  facts += [fact(qname, "ytd", value) for qname, value in flows.items()]
  if "ytd" not in spans:
    facts.append(fact("x:NetIncome", "ytd", 600_600.0))
  facts += [
    fact(qname, "quarter", 1_100.0)
    for qname in cashflow_quarter
    if qname != "x:NetIncome" or "quarter" not in spans
  ]
  names = {*INCOME, *CASHFLOW, "x:Abstract"}
  return NS(
    concepts={
      name: NS(
        name=name,
        pref_label=name,
        is_abstract=name == "x:Abstract",
        item_type="monetaryItemType",
        labels=[],
      )
      for name in names
    },
    periods=list(periods.values()),
    facts=facts,
    networks=[
      network(
        "presentation",
        "Consolidated Statements of Operations",
        2,
        [("x:Abstract", name, None) for name in INCOME],
      ),
      network(
        "calculation",
        "Consolidated Statements of Operations",
        2,
        [("x:NetIncome", "x:Revenues", 1.0), ("x:NetIncome", "x:Costs", -1.0)],
      ),
      network(
        "presentation",
        "Consolidated Statements of Cash Flows",
        4,
        [("x:Abstract", name, None) for name in CASHFLOW],
      ),
    ],
  )


def test_a_quarterly_income_statement_has_both_spans_the_year_to_date_first():
  spans = face_spans(_model(("quarter", "ytd")), END)
  assert spans["income"] == (YEAR_TO_DATE, QUARTER)


def test_the_first_span_is_the_one_the_reader_takes_when_given_none():
  model = _model(("quarter", "ytd"))
  first = face_spans(model, END)["income"][0]
  assert face_lines(model, END) == face_lines(model, END, first)


def test_each_span_reads_its_own_figures():
  model = _model(("quarter", "ytd"))
  read = {
    start: {
      line.name: line.value for line in face_lines(model, END, start, None, ("income",))
    }
    for start in face_spans(model, END)["income"]
  }
  assert read[QUARTER]["x:Revenues"] == 500_300.0
  assert read[YEAR_TO_DATE]["x:Revenues"] == 1_500_900.0


def test_reading_named_statements_leaves_the_others_out():
  lines = face_lines(_model(("quarter", "ytd")), END, None, None, ("income",))
  assert {line.statement for line in lines} == {"income"}


def test_a_first_quarter_has_one_span():
  assert face_spans(_model(("quarter",)), END)["income"] == (QUARTER,)


def test_lines_shared_with_the_income_statement_are_not_a_second_cash_flow_span():
  # Net income for the three months is on the cash flow statement's element
  # too, and that makes no three-month cash flow statement.
  spans = face_spans(_model(("quarter", "ytd")), END)
  assert spans["cashflow"] == (YEAR_TO_DATE,)


def test_a_cash_flow_statement_stated_for_the_quarter_too_has_both():
  model = _model(("quarter", "ytd"), cashflow_quarter=CASHFLOW)
  assert face_spans(model, END)["cashflow"] == (YEAR_TO_DATE, QUARTER)


def test_another_periods_figures_are_not_a_span_and_a_balance_sheet_has_none():
  spans = face_spans(_model(("quarter", "ytd")), END)
  assert set(spans) == {"income", "cashflow"}
  assert date(2024, 7, 1) not in spans["income"]
