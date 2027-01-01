"""Figures a report states outside the face of its statements. The company is made up."""

from datetime import date
from types import SimpleNamespace as NS

import pytest

from robosystems.operations.standardization.note_lines import NOTES, note_lines

pytestmark = pytest.mark.unit

START, END = date(2030, 1, 1), date(2030, 12, 31)
LABEL = "http://www.xbrl.org/2003/role/label"
TERSE = "http://www.xbrl.org/2003/role/terseLabel"


def concept(name: str, said: str, terse: str | None = None, period: str = "duration"):
  labels = [NS(role=LABEL, value=said)]
  if terse:
    labels.append(NS(role=TERSE, value=terse))
  return NS(
    name=name,
    pref_label=said,
    labels=labels,
    is_abstract=False,
    item_type="monetaryItemType",
    period_type=period,
  )


def fact(qname: str, value: float, period: str = "year", n: int = 0):
  return NS(
    id=f"f{qname}{n}",
    concept_qname=qname,
    is_nil=False,
    numeric_value=value,
    period_id=period,
    dims=[],
    decimals="-6",
    unit="USD",
  )


def model(*facts):
  return NS(
    concepts={
      "x:NetCashFromOperations": concept(
        "NetCashFromOperations", "Net cash from operations"
      ),
      "x:InterestPaidNet": concept(
        "InterestPaidNet",
        "Interest Paid, Excluding Capitalized Interest",
        "Cash interest payments",
      ),
      "x:InterestPaidCapitalized": concept(
        "InterestPaidCapitalized", "Interest paid and capitalized"
      ),
      "x:InterestExpense": concept("InterestExpense", "Interest expense"),
      "x:AccruedInterestPaid": concept(
        "AccruedInterestPaid", "Interest paid, accrued", period="instant"
      ),
    },
    networks=[
      NS(
        kind="presentation",
        definition="0004 - Statement - Consolidated Statements of Cash Flows",
        role_uri="r/cashflow",
        arcs=[NS(from_qname="x:Abstract", to_qname="x:NetCashFromOperations")],
      )
    ],
    periods=[
      NS(id="year", period_type="duration", start=START, end=END),
      NS(
        id="before",
        period_type="duration",
        start=date(2029, 1, 1),
        end=date(2029, 12, 31),
      ),
      NS(id="now", period_type="instant", start=None, end=END),
    ],
    facts=[fact("x:NetCashFromOperations", 900e6), *facts],
  )


WANTED = {"tgt:InterestPaid": "Interest paid"}


def found(report, wanted=WANTED, statement="cashflow"):
  return note_lines(report, statement, END, START, wanted)


def test_a_figure_outside_the_statements_is_found_by_any_of_its_wordings():
  lines = found(model(fact("x:InterestPaidNet", 57e6), fact("x:InterestExpense", 61e6)))
  assert [(x.name, x.label, x.value) for x in lines] == [
    ("x:InterestPaidNet", "Cash interest payments", 57e6)
  ]
  assert lines[0].statement == "cashflow"
  assert lines[0].section == NOTES
  assert lines[0].calc_parent is None
  assert lines[0].facts == ("fx:InterestPaidNet0",)


def test_a_figure_the_face_states_is_never_offered_again():
  report = model(fact("x:InterestPaidNet", 57e6))
  report.networks[0].arcs.append(
    NS(from_qname="x:Abstract", to_qname="x:InterestPaidNet")
  )
  assert found(report) == []


def test_only_the_period_asked_for_and_never_a_figure_of_nothing():
  assert found(model(fact("x:InterestPaidNet", 50e6, "before"))) == []
  assert found(model(fact("x:InterestPaidNet", 0.0))) == []


def test_a_balance_is_not_offered_to_a_flow_line_nor_a_flow_to_a_balance():
  report = model(
    fact("x:AccruedInterestPaid", 4e6, "now"), fact("x:InterestPaidNet", 57e6)
  )
  assert [x.name for x in found(report)] == ["x:InterestPaidNet"]
  assert [x.name for x in found(report, statement="balance")] == [
    "x:AccruedInterestPaid"
  ]


def test_the_plainest_wording_comes_first_and_nothing_is_offered_for_no_line():
  report = model(
    fact("x:InterestPaidCapitalized", 3e6), fact("x:InterestPaidNet", 57e6)
  )
  assert [x.name for x in found(report)] == [
    "x:InterestPaidNet",
    "x:InterestPaidCapitalized",
  ]
  assert found(report, wanted={}) == []
  assert found(report, wanted={"tgt:Goodwill": "Goodwill"}) == []
