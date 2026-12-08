"""Tests for the graph-backed financial-statement query.

Verifies Cypher construction for:
- report_id fast path vs ticker fallback path
- period_type filters (annual/quarterly/instant + balance-sheet default)
- dedup keeps first occurrence per full period identity (qname, start, end, type, bucket)
- input validation (at least one of report_id / ticker)
"""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from robosystems.operations.roboledger.views.financial_statement_query import (
  build_financial_statement_query,
  deduplicate_facts,
  query_financial_statement,
)
from robosystems.operations.roboledger.views.information_blocks import (
  ReportNotFoundError,
)

MOCK_GRAPH = "kg_test"
LEDGER_HOLDS = (
  "robosystems.operations.roboledger.views.financial_statement_query."
  "_ledger_holds_report"
)
REPO = (
  "robosystems.operations.roboledger.views.financial_statement_query"
  ".get_universal_repository"
)


def _statement_empty_report_held(query, _parameters):
  """No statement rows; the report itself is in the graph."""
  return [{"identifier": "rpt"}] if "RETURN r.identifier" in query else []


@pytest.fixture
def mock_repository():
  repo = AsyncMock()
  repo.execute_query = AsyncMock(side_effect=_statement_empty_report_held)
  return repo


class TestQueryFinancialStatement:
  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_requires_report_id_or_ticker(self):
    with pytest.raises(ValueError):
      await query_financial_statement(
        MOCK_GRAPH,
        statement_type="income_statement",
      )

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_report_id_fast_path(self, mock_repository):
    with patch(
      "robosystems.operations.roboledger.views.financial_statement_query.get_universal_repository",
      return_value=mock_repository,
    ):
      await query_financial_statement(
        MOCK_GRAPH,
        statement_type="income_statement",
        report_id="rpt_abc",
      )

    query, params = mock_repository.execute_query.call_args_list[0].args
    assert "r:Report" in query
    assert "report_id" in params and params["report_id"] == "rpt_abc"
    # ticker path shouldn't be present
    assert "ent.ticker" not in query or "$ticker" not in query

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_routes_to_read_endpoint(self, mock_repository):
    """This is a read-only analytical query: it must acquire the repository
    with operation_type="read". On shared repos that routes to the replica ALB;
    the default "write" path resolves the shared master (DynamoDB discovery +
    retry) and times out the MCP tool. Regression guard for that bug."""
    with patch(
      "robosystems.operations.roboledger.views.financial_statement_query.get_universal_repository",
      return_value=mock_repository,
    ) as mock_get_repo:
      await query_financial_statement(
        MOCK_GRAPH,
        statement_type="income_statement",
        report_id="rpt_abc",
      )

    assert mock_get_repo.call_args.kwargs.get("operation_type") == "read"

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_ticker_path(self, mock_repository):
    with patch(
      "robosystems.operations.roboledger.views.financial_statement_query.get_universal_repository",
      return_value=mock_repository,
    ):
      await query_financial_statement(
        MOCK_GRAPH,
        statement_type="income_statement",
        ticker="NVDA",
      )

    query, params = mock_repository.execute_query.call_args_list[0].args
    assert "ent.ticker" in query or "$ticker" in query
    assert params["ticker"] == "NVDA"

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_balance_sheet_defaults_to_instant_period(self, mock_repository):
    with patch(
      "robosystems.operations.roboledger.views.financial_statement_query.get_universal_repository",
      return_value=mock_repository,
    ):
      await query_financial_statement(
        MOCK_GRAPH,
        statement_type="balance_sheet",
        report_id="rpt_bs",
      )
    query, _ = mock_repository.execute_query.call_args_list[0].args
    assert "period_type: 'instant'" in query

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_projects_the_full_period_identity(self, mock_repository):
    """start_date must be projected or the dedup key cannot see it."""
    with patch(
      "robosystems.operations.roboledger.views.financial_statement_query.get_universal_repository",
      return_value=mock_repository,
    ):
      await query_financial_statement(
        MOCK_GRAPH, statement_type="income_statement", ticker="NVDA"
      )
    query, _ = mock_repository.execute_query.call_args_list[0].args
    for col in (
      "p.start_date AS start_date",
      "p.end_date AS end_date",
      "p.duration_type AS duration_type",
    ):
      assert col in query

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_annual_period_filter(self, mock_repository):
    with patch(
      "robosystems.operations.roboledger.views.financial_statement_query.get_universal_repository",
      return_value=mock_repository,
    ):
      await query_financial_statement(
        MOCK_GRAPH,
        statement_type="income_statement",
        report_id="rpt_inc",
        period_type="annual",
      )
    query, _ = mock_repository.execute_query.call_args_list[0].args
    assert "duration_type: 'annual'" in query

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_fetch_limit_triple_up_to_1000(self, mock_repository):
    with patch(
      "robosystems.operations.roboledger.views.financial_statement_query.get_universal_repository",
      return_value=mock_repository,
    ):
      await query_financial_statement(
        MOCK_GRAPH,
        statement_type="income_statement",
        report_id="rpt_x",
        limit=400,
      )
    _, params = mock_repository.execute_query.call_args_list[0].args
    # 400 * 3 = 1200, clamped to 1000
    assert params["limit"] == 1000

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_empty_income_statement_reads_the_combined_statement(
    self, mock_repository
  ):
    """A combined operations-and-comprehensive-income statement is the income
    statement for a filing that presents no other."""
    row = {"qname": "us-gaap:NetIncomeLoss", "value": -1.0}
    mock_repository.execute_query.side_effect = [[], [row]]
    with patch(
      "robosystems.operations.roboledger.views.financial_statement_query.get_universal_repository",
      return_value=mock_repository,
    ):
      rows = await query_financial_statement(
        MOCK_GRAPH, statement_type="income_statement", report_id="rpt_x"
      )

    assert rows == [row]
    first, second = mock_repository.execute_query.call_args_list
    assert first.args[1]["statement_type"] == "income_statement"
    assert second.args[1]["statement_type"] == "comprehensive_income"

  @pytest.mark.asyncio
  @pytest.mark.unit
  @pytest.mark.parametrize(
    ("statement_type", "first_result"),
    [("income_statement", [{"qname": "us-gaap:Revenues"}]), ("balance_sheet", [])],
  )
  async def test_no_fallback_when_found_or_not_an_income_statement(
    self, mock_repository, statement_type, first_result
  ):
    def answer(query, parameters):
      if "RETURN r.identifier" in query:
        return [{"identifier": "rpt_x"}]
      return first_result

    mock_repository.execute_query.side_effect = answer
    with patch(
      "robosystems.operations.roboledger.views.financial_statement_query.get_universal_repository",
      return_value=mock_repository,
    ):
      await query_financial_statement(
        MOCK_GRAPH, statement_type=statement_type, report_id="rpt_x"
      )

    statement_types = [
      call.args[1].get("statement_type")
      for call in mock_repository.execute_query.call_args_list
    ]
    assert "comprehensive_income" not in statement_types

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_report_the_graph_does_not_hold_is_not_found(self, mock_repository):
    """An unknown report_id answered as an empty statement, as if the report
    simply had none."""
    mock_repository.execute_query.side_effect = None
    mock_repository.execute_query.return_value = []
    with (
      patch(REPO, return_value=mock_repository),
      patch(LEDGER_HOLDS, return_value=False),
    ):
      with pytest.raises(ReportNotFoundError, match="rpt_nope"):
        await query_financial_statement(
          MOCK_GRAPH, statement_type="balance_sheet", report_id="rpt_nope"
        )

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_ledger_report_not_yet_materialized_reads_empty(
    self, mock_repository
  ):
    """The ledger holds the report; the graph has not been materialized
    since. That is an empty statement, not a report that does not exist."""
    mock_repository.execute_query.side_effect = None
    mock_repository.execute_query.return_value = []
    with (
      patch(REPO, return_value=mock_repository),
      patch(LEDGER_HOLDS, return_value=True) as holds,
    ):
      rows = await query_financial_statement(
        MOCK_GRAPH, statement_type="balance_sheet", report_id="rpt_new"
      )

    assert rows == []
    holds.assert_called_once_with(MOCK_GRAPH, "rpt_new")

  @pytest.mark.unit
  def test_a_shared_repository_has_no_ledger_to_ask(self):
    from robosystems.operations.roboledger.views import financial_statement_query

    with patch("robosystems.db.extensions.extensions_session") as session:
      assert not financial_statement_query._ledger_holds_report("sec", "rpt_1")
    session.assert_not_called()

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_held_report_with_no_such_statement_reads_empty(
    self, mock_repository
  ):
    with patch(REPO, return_value=mock_repository):
      rows = await query_financial_statement(
        MOCK_GRAPH, statement_type="balance_sheet", report_id="rpt_held"
      )

    assert rows == []


class TestDeduplicateFacts:
  @pytest.mark.unit
  def test_keeps_first_per_qname_end_date(self):
    rows = [
      {"qname": "us-gaap:Assets", "end_date": "2025-12-31", "value": 100},
      {"qname": "us-gaap:Assets", "end_date": "2025-12-31", "value": 999},  # dup
      {"qname": "us-gaap:Assets", "end_date": "2024-12-31", "value": 80},
      {"qname": "us-gaap:Revenue", "end_date": "2025-12-31", "value": 50},
    ]
    deduped = deduplicate_facts(rows)
    assert len(deduped) == 3
    # First occurrence wins (value 100, not 999).
    assets_2025 = next(
      r
      for r in deduped
      if r["qname"] == "us-gaap:Assets" and r["end_date"] == "2025-12-31"
    )
    assert assets_2025["value"] == 100

  @pytest.mark.unit
  def test_q4_and_fy_sharing_an_end_date_both_survive(self):
    """The 2026-08-14 case: same qname and end_date, different duration_type."""
    rows = [
      {
        "qname": "us-gaap:Revenues",
        "start_date": "2024-02-01",
        "end_date": "2025-01-31",
        "period_type": "duration",
        "duration_type": "annual",
        "value": 400,
      },
      {
        "qname": "us-gaap:Revenues",
        "start_date": "2024-11-01",
        "end_date": "2025-01-31",
        "period_type": "duration",
        "duration_type": "quarterly",
        "value": 100,
      },
    ]
    assert [r["value"] for r in deduplicate_facts(rows)] == [400, 100]

  @pytest.mark.unit
  def test_distinct_periods_within_one_duration_bucket_both_survive(self):
    """duration_type is a coarse bucket. Two periods that share qname,
    end_date, period_type AND bucket but start on different days are still
    two facts — a two-month and a five-month stub both classified ``other``,
    or a 52- and a 53-week year with one fiscal year end. Only start_date
    tells them apart, so it has to be in the key."""
    rows = [
      {
        "qname": "us-gaap:Revenues",
        "start_date": "2024-11-01",
        "end_date": "2024-12-31",
        "period_type": "duration",
        "duration_type": "other",
        "value": 20,
      },
      {
        "qname": "us-gaap:Revenues",
        "start_date": "2024-08-01",
        "end_date": "2024-12-31",
        "period_type": "duration",
        "duration_type": "other",
        "value": 50,
      },
      {
        "qname": "us-gaap:Revenues",
        "start_date": "2024-01-01",
        "end_date": "2024-12-31",
        "period_type": "duration",
        "duration_type": "annual",
        "value": 120,
      },
      {
        "qname": "us-gaap:Revenues",
        "start_date": "2023-12-31",
        "end_date": "2024-12-31",
        "period_type": "duration",
        "duration_type": "annual",
        "value": 121,
      },
    ]
    assert [r["value"] for r in deduplicate_facts(rows)] == [20, 50, 120, 121]

  @pytest.mark.unit
  def test_same_period_from_two_filings_still_collapses(self):
    """The dedup's actual job: one period reported twice keeps the first row."""
    rows = [
      {
        "qname": "us-gaap:Assets",
        "start_date": None,
        "end_date": "2024-12-31",
        "period_type": "instant",
        "duration_type": None,
        "value": 100,
      },
      {
        "qname": "us-gaap:Assets",
        "start_date": None,
        "end_date": "2024-12-31",
        "period_type": "instant",
        "duration_type": None,
        "value": 101,
      },
    ]
    assert [r["value"] for r in deduplicate_facts(rows)] == [100]

  @pytest.mark.unit
  def test_empty_input(self):
    assert deduplicate_facts([]) == []

  @pytest.mark.unit
  def test_missing_keys_treated_as_empty_string(self):
    rows = [{"value": 1}, {"value": 2}]
    deduped = deduplicate_facts(rows)
    # Both map to (""", "") — first wins.
    assert len(deduped) == 1

  @pytest.mark.unit
  def test_same_period_reported_at_two_precisions_keeps_the_precise_one(self):
    """3M FY2024 R&D: 1,085 (decimals -6) on the income statement and 1,100
    (decimals -8) in the narrative share the element, period and context.
    The statement figure must win in either row order; before 2026-09-03
    the first row the engine returned won, and the tool answered 1,100."""
    statement = {
      "qname": "us-gaap:ResearchAndDevelopmentExpense",
      "start_date": "2024-01-01",
      "end_date": "2024-12-31",
      "period_type": "duration",
      "duration_type": "annual",
      "value": 1_085_000_000,
      "decimals": "-6",
    }
    narrative = {**statement, "value": 1_100_000_000, "decimals": "-8"}
    assert [r["value"] for r in deduplicate_facts([statement, narrative])] == [
      1_085_000_000
    ]
    assert [r["value"] for r in deduplicate_facts([narrative, statement])] == [
      1_085_000_000
    ]

  @pytest.mark.unit
  def test_one_line_in_two_units_is_two_facts(self):
    """Alibaba's FY2026 20-F tags each income-statement line in CNY and in
    USD at the same precision. Keeping one per line mixed the two currencies
    down the statement."""
    cny = {
      "qname": "us-gaap:CostOfRevenue",
      "start_date": "2025-04-01",
      "end_date": "2026-03-31",
      "period_type": "duration",
      "duration_type": "annual",
      "value": 616_136_000_000,
      "decimals": "-6",
      "unit": "CNY",
    }
    usd = {**cny, "value": 89_321_000_000, "unit": "USD"}
    assert {r["unit"] for r in deduplicate_facts([cny, usd])} == {"CNY", "USD"}
    assert {r["unit"] for r in deduplicate_facts([usd, cny])} == {"CNY", "USD"}


class TestProjectsUnit:
  @pytest.mark.asyncio
  @pytest.mark.unit
  @pytest.mark.parametrize("selector", [{"ticker": "BABA"}, {"report_id": "rpt_abc"}])
  async def test_unit_is_projected(self, mock_repository, selector):
    """A value without its unit cannot be told from its translation."""
    with patch(
      "robosystems.operations.roboledger.views.financial_statement_query.get_universal_repository",
      return_value=mock_repository,
    ):
      await query_financial_statement(
        MOCK_GRAPH, statement_type="income_statement", **selector
      )
    query, _ = mock_repository.execute_query.call_args_list[0].args
    assert "(f)-[:FACT_HAS_UNIT]->(u:Unit)" in query
    assert "u.value AS unit" in query


class TestProjectsDecimals:
  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_decimals_is_projected_for_the_dedup(self, mock_repository):
    """The dedup ranks survivors by decimals, so the query must project it."""
    with patch(
      "robosystems.operations.roboledger.views.financial_statement_query.get_universal_repository",
      return_value=mock_repository,
    ):
      await query_financial_statement(
        MOCK_GRAPH, statement_type="income_statement", ticker="MMM"
      )
    query, _ = mock_repository.execute_query.call_args_list[0].args
    assert "f.decimals AS decimals" in query


class TestBuildFinancialStatementQuery:
  """The builder is the one text; the query path and the replica warmup both
  run it."""

  @pytest.mark.unit
  def test_requires_report_id_or_ticker(self):
    with pytest.raises(ValueError):
      build_financial_statement_query(statement_type="income_statement")

  @pytest.mark.unit
  def test_balance_sheet_by_ticker_defaults_to_instant(self):
    query, params = build_financial_statement_query(
      statement_type="balance_sheet", ticker="NVDA"
    )
    assert "(ent:Entity {ticker: $ticker})" in query
    assert "period_type: 'instant'" in query
    assert params == {"statement_type": "balance_sheet", "ticker": "NVDA", "limit": 150}

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_query_path_executes_the_builders_text(self, mock_repository):
    with patch(
      "robosystems.operations.roboledger.views.financial_statement_query.get_universal_repository",
      return_value=mock_repository,
    ):
      await query_financial_statement(
        MOCK_GRAPH,
        statement_type="cash_flow_statement",
        ticker="AAPL",
        period_type="annual",
      )
    executed_query, executed_params = mock_repository.execute_query.call_args_list[0][0]
    built_query, built_params = build_financial_statement_query(
      statement_type="cash_flow_statement", ticker="AAPL", period_type="annual"
    )
    assert executed_query == built_query
    assert executed_params == built_params


class TestStatementValuesFromText:
  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_the_value_is_read_from_the_fact_text(self, mock_repository):
    """LadybugDB 0.22 can project numeric_value as 0.0 under a filtered scan;
    the statement reads the number from the fact's text instead."""
    mock_repository.execute_query = AsyncMock(
      return_value=[
        {"qname": "us-gaap:Assets", "value": 0.0, "raw_value": "72795612000"},
        {"qname": "us-gaap:Goodwill", "value": 4932199000.0, "raw_value": None},
      ]
    )
    with patch(
      "robosystems.operations.roboledger.views.financial_statement_query.get_universal_repository",
      return_value=mock_repository,
    ):
      rows = await query_financial_statement(
        MOCK_GRAPH, statement_type="balance_sheet", report_id="rpt_abc"
      )

    query, _ = mock_repository.execute_query.call_args_list[0].args
    assert "f.value AS raw_value" in query
    assert [row["value"] for row in rows] == [72795612000.0, 4932199000.0]
    assert all("raw_value" not in row for row in rows)
