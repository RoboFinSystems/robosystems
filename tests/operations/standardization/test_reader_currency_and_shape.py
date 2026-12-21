"""A statement read in one currency whatever order its facts arrive in, and a
report's shape read from standard names and what the report is made of."""

from datetime import date
from itertools import permutations
from types import SimpleNamespace as NS

import pytest

from robosystems.operations.standardization import ReportLine, face_lines
from robosystems.operations.standardization.shape import shape_of

pytestmark = pytest.mark.unit

START, END = date(2025, 1, 1), date(2025, 12, 31)
LINES = {"x:Revenues": 7_000.0, "x:Costs": 4_000.0, "x:NetIncome": 3_000.0}


def _model(facts):
  def network(kind, pairs):
    return NS(
      kind=kind,
      definition="0000002 - Statement - Consolidated Statements of Operations",
      role_uri="http://example.com/role/2",
      arcs=[
        NS(from_qname=up, to_qname=down, order=n, preferred_label=None, weight=weight)
        for n, (up, down, weight) in enumerate(pairs)
      ],
    )

  return NS(
    concepts={
      name: NS(
        name=name,
        pref_label=name,
        is_abstract=name == "x:Abstract",
        item_type="monetaryItemType",
        labels=[],
      )
      for name in (*LINES, "x:Abstract")
    },
    periods=[NS(id="year", period_type="duration", start=START, end=END)],
    facts=facts,
    networks=[
      network("presentation", [("x:Abstract", name, None) for name in LINES]),
      network(
        "calculation",
        [("x:NetIncome", "x:Revenues", 1.0), ("x:NetIncome", "x:Costs", -1.0)],
      ),
    ],
  )


def _fact(qname, value, unit, decimals="-3", identifier=None):
  return NS(
    concept_qname=qname,
    period_id="year",
    numeric_value=value,
    decimals=decimals,
    dims=[],
    is_nil=False,
    unit=unit,
    id=identifier or f"{qname}-{unit}",
  )


def _values(facts):
  return {line.name: line.value for line in face_lines(_model(facts), END)}


def test_a_statement_stated_again_in_another_currency_is_read_in_its_own():
  # Every line in yuan, and all but one again in dollars at seven to one;
  # the dollar figures the more precise, which used to decide it.
  yuan = [_fact(name, value, "CNY") for name, value in LINES.items()]
  dollars = [
    _fact(name, value / 7, "USD", decimals="0")
    for name, value in LINES.items()
    if name != "x:Costs"
  ]
  for facts in permutations([*yuan, *dollars]):
    assert _values(list(facts)) == LINES


def test_of_two_facts_as_precise_the_choice_does_not_rest_on_their_order():
  twice = [
    _fact("x:Revenues", 7_000.0, "USD", identifier="b"),
    _fact("x:Revenues", 7_500.0, "USD", identifier="a"),
    _fact("x:Costs", 4_000.0, "USD"),
    _fact("x:NetIncome", 3_000.0, "USD"),
  ]
  read = {_values(list(facts))["x:Revenues"] for facts in permutations(twice)}

  assert len(read) == 1


def _face(**values: float) -> list[ReportLine]:
  return [
    ReportLine(
      name=name if ":" in name else f"us-gaap:{name}",
      label=name,
      statement="balance",
      value=value,
    )
    for name, value in (
      (key.replace("__", ":"), value) for key, value in values.items()
    )
  ]


def test_a_filers_own_element_of_a_markers_name_says_nothing_of_its_shape():
  assert shape_of(_face(AssetsCurrent=50.0, acme__Deposits=10.0)) == "corporate"
  assert shape_of(_face(Assets=90.0, acme__Deposits=10.0)) == "unclassified"
  assert shape_of(_face(Assets=90.0, Deposits=70.0)) == "bank"


def test_a_report_that_states_current_assets_is_no_bank_insurer_or_trust():
  # A hotel owner, a payments company and a warranty seller.
  assert (
    shape_of(_face(AssetsCurrent=50.0, RealEstateInvestmentPropertyNet=400.0))
    == "corporate"
  )
  assert shape_of(_face(AssetsCurrent=50.0, Deposits=30.0)) == "corporate"
  assert shape_of(_face(AssetsCurrent=50.0, PremiumsEarnedNet=5.0)) == "corporate"
  assert shape_of(_face(Assets=500.0, RealEstateInvestmentPropertyNet=400.0)) == "reit"


def test_a_trust_account_makes_a_blank_check_company_only_where_it_is_most_of_it():
  spac = _face(AssetsCurrent=1.0, AssetsHeldInTrustNoncurrent=230.0, Assets=231.0)
  pension = _face(AssetsCurrent=400.0, AssetsHeldInTrustNoncurrent=12.0, Assets=900.0)

  assert shape_of(spac) == "blank_check"
  assert shape_of(pension) == "corporate"


def test_the_fact_a_line_names_does_not_rest_on_the_order_either():
  # The same figure tagged twice, as precisely: one fact is named for it.
  twice = [
    _fact("x:Revenues", 7_000.0, "USD", identifier="b"),
    _fact("x:Revenues", 7_000.0, "USD", identifier="a"),
    _fact("x:Costs", 4_000.0, "USD"),
    _fact("x:NetIncome", 3_000.0, "USD"),
  ]
  named = {
    next(
      line.facts
      for line in face_lines(_model(list(facts)), END)
      if line.name == "x:Revenues"
    )
    for facts in permutations(twice)
  }

  assert named == {("a",)}


def test_a_trust_account_stated_with_its_current_part_is_counted_once():
  # 300 of 1,000 in trust, stated whole and again as the part that is current.
  face = _face(
    AssetsCurrent=400.0,
    AssetsHeldInTrust=300.0,
    AssetsHeldInTrustCurrent=300.0,
    Assets=1_000.0,
  )

  assert shape_of(face) == "corporate"
