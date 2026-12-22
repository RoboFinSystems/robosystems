"""A plain concept on a shared repository: standardized rows, then filed tags."""

import json
from unittest.mock import AsyncMock, patch

import pytest

from robosystems.operations.roboledger.views.concept_values import (
  UnknownConceptError,
  filed_tags,
  source_note,
)
from robosystems.operations.roboledger.views.fact_query import (
  elements_not_found,
  fiscal_year_note,
  query_fact_grid,
)

pytestmark = pytest.mark.unit

MODULE = "robosystems.operations.roboledger.views.fact_query"
YEAR = ("2025-01-01", "2025-12-31", "annual")


def _row(qname, value, span=YEAR, ticker="AAA", **over):
  start, end, kind = span
  return {
    "element_id": qname,
    "element_name": qname.split(":")[1],
    "period_start": start,
    "period_end": end,
    "duration_type": None if kind == "instant" else kind,
    "period_type": "instant" if kind == "instant" else "duration",
    "value": value,
    "raw_value": str(value),
    "decimals": "-6",
    "unit": "USD",
    "entity_ticker": ticker,
    "entity_name": ticker,
    "entity_identifier": ticker,
    "fact_id": f"{ticker}-{qname}-{end}-{kind}",
    **over,
  }


def _std(row, value, span=YEAR, statement="income", **over):
  provenance = json.dumps({"statement": statement, "scope": "entity"})
  extra = {"provenance": provenance, "basis": "stated", "check_status": "holds", **over}
  return _row(f"rs-gaap:{row}", value, span, **extra)


async def _ask(standardized, filed, concepts, lineage=(), **over):
  """The grid over a repository that answers each read by what it asks for."""
  asked = []

  async def execute(query, parameters):
    asked.append((query, parameters))
    if "FACT_DERIVED_FROM_FACT" in query:
      return list(lineage)
    if "ENTITY_HAS_REPORT" in query:
      return []
    rows = standardized if "FactSet" in query else filed
    return [dict(r) for r in rows if r["element_id"] in parameters["elements"]]

  repository = AsyncMock()
  repository.execute_query = AsyncMock(side_effect=execute)
  with (
    patch(f"{MODULE}.get_universal_repository", return_value=repository),
    patch(f"{MODULE}._with_renamed_filers", AsyncMock(side_effect=lambda g, e: e)),
  ):
    facts, _ = await query_fact_grid(
      "sec",
      canonical_concepts=concepts,
      **{"entities": ["AAA", "BBB"], "period_type": "annual", **over},
    )
  return facts, asked


@pytest.mark.asyncio
async def test_the_standardized_row_answers_and_the_tag_fills_in():
  facts, asked = await _ask(
    [_std("Revenues", 10.0)],
    [
      _row("us-gaap:Revenues", 10.0),
      _row("us-gaap:Revenues", 7.0, ticker="BBB"),
    ],
    ["revenue"],
  )
  assert {(f["entity_ticker"], f["element_id"], f["source"]) for f in facts} == {
    ("AAA", "rs-gaap:Revenues", "standardized"),
    ("BBB", "us-gaap:Revenues", "filed"),
  }
  assert {f["concept"] for f in facts} == {"revenue"}
  assert source_note(facts)
  assert elements_not_found(["revenue"], facts, truncated=False) == []
  # The stamped property is not read.
  assert not any("canonical_concept" in query for query, _ in asked)


@pytest.mark.asyncio
async def test_an_older_year_is_filled_and_trailing_months_are_not():
  def ending(day, start):
    return (start, day, "annual")

  facts, _ = await _ask(
    [
      _std("NetIncomeLoss", 3.0),
      _std("NetIncomeLoss", 2.0, ending("2024-12-31", "2024-01-01")),
    ],
    [
      _row("us-gaap:NetIncomeLoss", 2.5, ending("2025-06-30", "2024-07-01")),
      _row("us-gaap:NetIncomeLoss", 1.0, ending("2023-12-31", "2023-01-01")),
    ],
    ["net_income"],
    entities=["AAA"],
  )
  assert [(f["period_end"], f["source"]) for f in facts] == [
    ("2025-12-31", "standardized"),
    ("2024-12-31", "standardized"),
    ("2023-12-31", "filed"),
  ]


@pytest.mark.asyncio
async def test_a_year_with_one_standardized_quarter_keeps_the_rest_of_it():
  q1 = ("2025-01-01", "2025-03-31", "quarterly")
  q2 = ("2025-04-01", "2025-06-30", "quarterly")
  prior = ("2024-01-01", "2024-12-31", "annual")
  facts, _ = await _ask(
    [_std("NetIncomeLoss", 1.0, q1, fiscal_period="Q1")],
    [
      _row("us-gaap:NetIncomeLoss", value, span)
      for value, span in ((1.0, q1), (2.0, q2), (8.0, YEAR), (7.0, prior))
    ],
    ["net_income"],
    entities=["AAA"],
    fiscal_year=2025,
    period_type=None,
  )
  assert {(f["value"], f["source"]) for f in facts} == {
    (1.0, "standardized"),
    (2.0, "filed"),
    (8.0, "filed"),
  }


@pytest.mark.asyncio
async def test_a_filer_that_names_its_year_differently_gets_one_year():
  """Its own fiscal 2025 ends in January 2026; the label's ends in 2025."""
  facts, _ = await _ask(
    [_std("Revenues", 5.0, ("2024-02-01", "2025-01-31", "annual"), fiscal_period="FY")],
    [_row("us-gaap:Revenues", 6.0, ("2025-02-01", "2026-01-31", "annual"))],
    ["revenue"],
    entities=["AAA"],
    fiscal_year=2025,
    period_type=None,
  )
  assert [f["value"] for f in facts] == [5.0]


@pytest.mark.asyncio
async def test_a_complete_answer_does_not_read_the_tags():
  _, asked = await _ask(
    [_std("Revenues", 1.0), _std("Revenues", 2.0, ticker="BBB")],
    [],
    ["revenue"],
    fiscal_year=2025,
    fiscal_period="FY",
  )
  assert not any("REPORT_HAS_FACT" in query for query, _ in asked)


@pytest.mark.asyncio
async def test_separate_lines_are_added_and_named():
  facts, _ = await _ask(
    [_std("InterestExpense", 2.0), _std("InterestExpenseNonoperating", 3.0)],
    [],
    ["interest_expense"],
  )
  (fact,) = facts
  rows = ["rs-gaap:InterestExpense", "rs-gaap:InterestExpenseNonoperating"]
  assert (fact["value"], fact["rows_added"]) == (5.0, rows)
  assert fact["element_id"] == " + ".join(rows)
  internal = {"fact_id", "fact_ids", "statement", "reading_rank", "fiscal_period"}
  assert not internal & fact.keys()


@pytest.mark.asyncio
async def test_the_first_choice_stands_alone():
  facts, _ = await _ask(
    [
      _std("PaymentsToAcquirePropertyPlantAndEquipment", 4.0, statement="cashflow"),
      _std("PaymentsToAcquireProductiveAssets", 1.0, statement="cashflow"),
    ],
    [],
    ["capital_expenditures"],
  )
  assert [f["value"] for f in facts] == [4.0]


@pytest.mark.asyncio
async def test_a_row_is_read_from_its_own_statement():
  facts, _ = await _ask(
    [_std("NetIncomeLoss", 20.0, statement="cashflow")],
    [_row("us-gaap:NetIncomeLoss", 19.0)],
    ["net_income"],
  )
  assert [(f["value"], f["source"]) for f in facts] == [(19.0, "filed")]


@pytest.mark.asyncio
async def test_a_value_carries_the_filers_own_tags():
  value = _std("ShortTermInvestments", 9.0, (*YEAR[:2], "instant"), "balance")
  facts, _ = await _ask(
    [value],
    [],
    ["short_term_investments"],
    period_type="instant",
    lineage=[
      {"fact_id": value["fact_id"], "source_id": "f1", "qname": value["element_id"]},
      {"fact_id": "f1", "source_id": "g", "qname": "abc:TreasuryBillsHeld"},
    ],
  )
  assert facts[0]["filed_as"] == ["abc:TreasuryBillsHeld"]
  assert (facts[0]["basis"], facts[0]["check_status"]) == ("stated", "holds")


def test_a_walk_that_stops_says_where():
  sources = {"a": [("b", "rs-gaap:CostOfRevenue"), ("c", "us-gaap:Revenues")]}
  assert filed_tags(["a"], sources) == (["us-gaap:Revenues"], {"rs-gaap:CostOfRevenue"})


@pytest.mark.asyncio
async def test_tags_that_were_only_partly_traced_are_left_out():
  value = _std("GrossProfit", 9.0)
  facts, asked = await _ask(
    [value],
    [],
    ["gross_profit"],
    lineage=[
      {"fact_id": value["fact_id"], "source_id": "b", "qname": "rs-gaap:CostOfRevenue"},
      {"fact_id": value["fact_id"], "source_id": "c", "qname": "us-gaap:Revenues"},
    ],
  )
  assert facts[0]["filed_as"] is None
  assert sum("FACT_DERIVED_FROM_FACT" in query for query, _ in asked) == 2


@pytest.mark.asyncio
async def test_an_unknown_concept_is_refused_with_the_list():
  with pytest.raises(UnknownConceptError, match=r"Unknown.*turnover.*net_income"):
    await _ask([], [], ["revenue", "turnover"])


def test_the_year_note_covers_concepts_read_from_rows():
  def note(concept):
    return fiscal_year_note(
      "sec", None, concepts=[concept], form=None, fiscal_year=2025
    )

  assert note("revenue")
  assert note("eps_diluted") is None
