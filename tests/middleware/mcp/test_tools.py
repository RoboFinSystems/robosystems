"""Tests for standalone MCP tools (BuildFactGridTool).

Graph lifecycle tools (`create-subgraph`, `delete-subgraph`,
`list-subgraphs`, `create-backup`, `materialize`,
`get-graph-sync-status`) have dedicated coverage in
`tests/middleware/mcp/tools/test_graph_tools.py`.

The Cypher construction + dedup live in the ops layer
(`operations/roboledger/views/fact_query.py`) and have their own
coverage in `tests/operations/roboledger/views/test_fact_query.py`.
These tests focus on the MCP tool's argument parsing, validation, and
response shape.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from robosystems.middleware.mcp.tools.fact_grid_tool import BuildFactGridTool


@pytest.fixture
def mock_graph_client():
  """Mock GraphMCPClient for tool initialization."""
  client = MagicMock()
  client.graph_id = "kg1234567890abcdef"
  client.user = MagicMock()
  client.user.id = "user123"
  return client


class TestBuildFactGridTool:
  """Tests for BuildFactGridTool — thin wrapper around ops-layer query."""

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_build_fact_grid_success(self, mock_graph_client):
    """Happy path: delegates to query_fact_grid + FactGridBuilder."""
    tool = BuildFactGridTool(mock_graph_client)

    facts = [
      {
        "element_id": "us-gaap:Assets",
        "element_name": "Assets",
        "period_end": "2023-12-31",
        "value": 1000.0,
        "unit": "USD",
      }
    ]

    with patch(
      "robosystems.middleware.mcp.tools.fact_grid_tool.query_fact_grid",
      new_callable=AsyncMock,
      return_value=(facts, False),
    ):
      result = await tool.execute(
        {"elements": ["us-gaap:Assets"], "periods": ["2023-12-31"]}
      )

    assert result["success"] is True
    assert result["fact_count"] == 1
    assert result["dimension_count"] == 2
    assert result["data"] == facts
    assert result["truncated"] is False
    assert "elements_not_found" not in result

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_an_element_with_no_facts_is_named(self, mock_graph_client):
    tool = BuildFactGridTool(mock_graph_client)
    with patch(
      "robosystems.middleware.mcp.tools.fact_grid_tool.query_fact_grid",
      new_callable=AsyncMock,
      return_value=([], False),
    ):
      result = await tool.execute(
        {"elements": ["us-gaap:Assets"], "periods": ["2023-12-31"]}
      )
    assert result["elements_not_found"] == ["us-gaap:Assets"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_query_too_broad_for_one_result_is_refused(self, mock_graph_client):
    from robosystems.operations.roboledger.views import FactGridTooBroadError

    tool = BuildFactGridTool(mock_graph_client)
    with patch(
      "robosystems.middleware.mcp.tools.fact_grid_tool.query_fact_grid",
      new_callable=AsyncMock,
      side_effect=FactGridTooBroadError(),
    ):
      result = await tool.execute(
        {"elements": ["us-gaap:Assets"], "periods": ["2023-12-31"]}
      )

    assert result["error"] == "query_too_broad"
    assert "Narrow it" in result["message"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_figure_in_two_units_is_named(self, mock_graph_client):
    """Both rows come back, and the note says which units share a line."""
    tool = BuildFactGridTool(mock_graph_client)
    cny = {
      "element_id": "us-gaap:Revenues",
      "element_name": "Revenues",
      "period_start": "2025-04-01",
      "period_end": "2026-03-31",
      "value": 1_023_670_000_000.0,
      "unit": "CNY",
      "entity_ticker": "BABA",
    }
    usd = {**cny, "value": 148_401_000_000.0, "unit": "USD"}

    with patch(
      "robosystems.middleware.mcp.tools.fact_grid_tool.query_fact_grid",
      new_callable=AsyncMock,
      return_value=([cny, usd], False),
    ):
      result = await tool.execute(
        {"elements": ["us-gaap:Revenues"], "period_type": "annual"}
      )

    assert len(result["data"]) == 2
    assert "CNY, USD" in result["units_note"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_ledger_refuses_selectors_only_a_shared_repository_has(
    self, mock_graph_client
  ):
    """They would match nothing on a ledger's graph, and nothing reads as
    "no data"; the query is refused before it runs."""
    tool = BuildFactGridTool(mock_graph_client)

    with patch(
      "robosystems.middleware.mcp.tools.fact_grid_tool.query_fact_grid",
      new_callable=AsyncMock,
    ) as query:
      result = await tool.execute(
        {"canonical_concepts": ["revenue"], "fiscal_year": 2025}
      )

    assert result["error"] == "shared_repository_selector"
    assert "canonical_concepts, fiscal_year" in result["message"]
    query.assert_not_awaited()

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_shared_repo_requires_entity(self, mock_graph_client):
    """SEC hosts thousands of filers; an unscoped query returns an arbitrary
    slice of arbitrary companies."""
    mock_graph_client.graph_id = "sec"
    tool = BuildFactGridTool(mock_graph_client)

    result = await tool.execute(
      {"elements": ["us-gaap:Assets"], "periods": ["2023-12-31"]}
    )

    assert result["error"] == "missing_entity_filter"

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_shared_repo_with_entity_proceeds(self, mock_graph_client):
    mock_graph_client.graph_id = "sec"
    tool = BuildFactGridTool(mock_graph_client)

    with patch(
      "robosystems.middleware.mcp.tools.fact_grid_tool.query_fact_grid",
      new_callable=AsyncMock,
      return_value=([], False),
    ):
      result = await tool.execute(
        {
          "elements": ["us-gaap:Assets"],
          "periods": ["2023-12-31"],
          "entity": "NVDA",
        }
      )

    assert result["success"] is True

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_tenant_graph_does_not_require_entity(self, mock_graph_client):
    tool = BuildFactGridTool(mock_graph_client)

    with patch(
      "robosystems.middleware.mcp.tools.fact_grid_tool.query_fact_grid",
      new_callable=AsyncMock,
      return_value=([], False),
    ):
      result = await tool.execute(
        {"elements": ["us-gaap:Assets"], "periods": ["2023-12-31"]}
      )

    assert result["success"] is True

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_limit_out_of_range_rejected(self, mock_graph_client):
    tool = BuildFactGridTool(mock_graph_client)

    result = await tool.execute(
      {
        "elements": ["us-gaap:Assets"],
        "periods": ["2023-12-31"],
        "limit": 999999,
      }
    )

    assert result["error"] == "invalid_limit"

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_truncation_is_surfaced_in_message(self, mock_graph_client):
    tool = BuildFactGridTool(mock_graph_client)
    facts = [
      {
        "element_id": "us-gaap:Assets",
        "element_name": "Assets",
        "period_end": "2023-12-31",
        "value": 1000.0,
        "unit": "USD",
      }
    ]

    with patch(
      "robosystems.middleware.mcp.tools.fact_grid_tool.query_fact_grid",
      new_callable=AsyncMock,
      return_value=(facts, True),
    ):
      result = await tool.execute(
        {"elements": ["us-gaap:Assets"], "periods": ["2023-12-31"], "limit": 1}
      )

    assert result["truncated"] is True
    assert "truncated" in result["message"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_another_name_for_a_concept_is_read_as_it_and_said(
    self, mock_graph_client
  ):
    mock_graph_client.graph_id = "sec"
    tool = BuildFactGridTool(mock_graph_client)

    with patch(
      "robosystems.middleware.mcp.tools.fact_grid_tool.query_fact_grid",
      new_callable=AsyncMock,
      return_value=([], False),
    ) as query:
      result = await tool.execute(
        {"canonical_concepts": ["Net Sales"], "entity": "NVDA", "fiscal_year": 2025}
      )

    assert query.await_args.kwargs["canonical_concepts"] == ["revenue"]
    assert result["concept_matches"] == [
      {"asked": "Net Sales", "concept": "revenue", "match": "alias"}
    ]
    assert result["elements_not_found"] == ["revenue"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_more_concept_names_than_a_call_takes_are_refused(
    self, mock_graph_client
  ):
    mock_graph_client.graph_id = "sec"
    tool = BuildFactGridTool(mock_graph_client)

    with patch(
      "robosystems.middleware.mcp.tools.fact_grid_tool.query_fact_grid",
      new_callable=AsyncMock,
    ) as query:
      result = await tool.execute(
        {
          "canonical_concepts": [f"measure {i}" for i in range(500)],
          "entity": "NVDA",
          "fiscal_year": 2025,
        }
      )

    assert result["error"] == "invalid_concepts"
    query.assert_not_awaited()

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_build_fact_grid_missing_elements(self, mock_graph_client):
    """Fails validation without elements or canonical_concepts."""
    tool = BuildFactGridTool(mock_graph_client)
    result = await tool.execute({"periods": ["2023-12-31"]})
    assert result["error"] == "missing_elements"

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_build_fact_grid_missing_period_filter(self, mock_graph_client):
    """Fails validation without any period scoping."""
    tool = BuildFactGridTool(mock_graph_client)
    result = await tool.execute({"elements": ["us-gaap:Assets"]})
    assert result["error"] == "missing_period_filter"

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_build_fact_grid_query_errors_bubble(self, mock_graph_client):
    """Unexpected ops-layer errors propagate; we don't swallow them."""
    tool = BuildFactGridTool(mock_graph_client)

    with patch(
      "robosystems.middleware.mcp.tools.fact_grid_tool.query_fact_grid",
      new_callable=AsyncMock,
      side_effect=RuntimeError("Query failed"),
    ):
      with pytest.raises(RuntimeError, match="Query failed"):
        await tool.execute({"elements": ["us-gaap:Assets"], "periods": ["2023-12-31"]})

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_invalid_rows_config(self, mock_graph_client):
    """Non-list rows input is rejected."""
    tool = BuildFactGridTool(mock_graph_client)
    result = await tool.execute(
      {
        "elements": ["us-gaap:Assets"],
        "periods": ["2023-12-31"],
        "rows": "not-a-list",
      }
    )
    assert result["error"] == "invalid_rows"

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_invalid_row_element(self, mock_graph_client):
    """Non-dict row entries are rejected."""
    tool = BuildFactGridTool(mock_graph_client)
    result = await tool.execute(
      {
        "elements": ["us-gaap:Assets"],
        "periods": ["2023-12-31"],
        "rows": ["not-a-dict"],
      }
    )
    assert result["error"] == "invalid_row_config"

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_include_summary_adds_aggregates(self, mock_graph_client):
    """include_summary=true emits per-element stats."""
    tool = BuildFactGridTool(mock_graph_client)

    facts = [
      {
        "element_id": "us-gaap:Revenues",
        "element_name": "Revenues",
        "period_start": "2024-01-01",
        "period_end": "2024-12-31",
        "value": 1000.0,
        "unit": "USD",
      },
      {
        "element_id": "us-gaap:Revenues",
        "element_name": "Revenues",
        "period_start": "2023-01-01",
        "period_end": "2023-12-31",
        "value": 2000.0,
        "unit": "USD",
      },
      {
        "element_id": "us-gaap:CostOfRevenue",
        "element_name": "CostOfRevenue",
        "period_start": "2024-01-01",
        "period_end": "2024-12-31",
        "value": 500.0,
        "unit": "USD",
      },
    ]

    with patch(
      "robosystems.middleware.mcp.tools.fact_grid_tool.query_fact_grid",
      new_callable=AsyncMock,
      return_value=(facts, False),
    ):
      result = await tool.execute(
        {
          "elements": ["us-gaap:Assets"],
          "periods": ["2023-12-31"],
          "include_summary": True,
        }
      )

    assert "summary" in result
    assert result["summary"]["us-gaap:Revenues"]["count"] == 2
    assert result["summary"]["us-gaap:Revenues"]["total"] == 3000.0
    assert result["summary"]["us-gaap:CostOfRevenue"]["total"] == 500.0

  async def test_include_summary_omits_total_for_instants(self, mock_graph_client):
    """A balance summed across periods is not a balance, and a model reading
    `total` quotes it. Instants (no period_start) carry count/min/max only;
    the tool description says so."""
    tool = BuildFactGridTool(mock_graph_client)

    facts = [
      {
        "element_id": "us-gaap:Assets",
        "element_name": "Assets",
        "period_start": None,
        "period_end": "2024-12-31",
        "value": 1000.0,
        "unit": "USD",
      },
      {
        "element_id": "us-gaap:Assets",
        "element_name": "Assets",
        "period_start": None,
        "period_end": "2023-12-31",
        "value": 900.0,
        "unit": "USD",
      },
    ]

    with patch(
      "robosystems.middleware.mcp.tools.fact_grid_tool.query_fact_grid",
      new_callable=AsyncMock,
      return_value=(facts, False),
    ):
      result = await tool.execute(
        {
          "elements": ["us-gaap:Assets"],
          "periods": ["2024-12-31", "2023-12-31"],
          "include_summary": True,
        }
      )

    assert result["summary"]["us-gaap:Assets"] == {
      "count": 2,
      "min": 900.0,
      "max": 1000.0,
    }
    description = tool.get_tool_definition()["description"]
    assert "duration elements only" in description
