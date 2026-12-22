"""A deployment that runs no OpenSearch.

A shared repository's filing text is in OpenSearch and nowhere else, so it
offers no corpus search there and its instructions stop routing to one. A user
graph searches its documents in PostgreSQL, so it keeps both tools.
"""

from unittest.mock import MagicMock, patch

import pytest

from robosystems.middleware.mcp.tools.manager import GraphMCPTools
from robosystems.routers.graphs.mcp.handlers import (
  _served_routes_only,
  instructions_for,
)

SEARCH_TOOLS = {"search-documents", "get-document-section"}


def _names(graph_id: str, *, opensearch: bool) -> set[str]:
  client = MagicMock()
  client.graph_id = graph_id
  with patch("robosystems.middleware.mcp.tools.manager.env") as env:
    env.SEMANTIC_SEARCH_ENABLED = True
    env.OPENSEARCH_ENABLED = opensearch
    env.SEMANTIC_MEMORY_ENABLED = False
    env.MCP_WORKSPACE_ENABLED = False
    env.MCP_SUBGRAPH_OPS_ENABLED = False
    env.EXTENSIONS_GRAPHQL_ENABLED = False
    tools = GraphMCPTools(client, schema_extensions=["roboledger"])
    return {tool["name"] for tool in tools.get_tool_definitions_as_dict()}


@pytest.mark.unit
class TestTools:
  def test_a_shared_repository_offers_no_corpus_search(self):
    assert not SEARCH_TOOLS & _names("sec", opensearch=False)

  def test_a_shared_repository_offers_it_with_opensearch(self):
    assert _names("sec", opensearch=True) >= SEARCH_TOOLS

  @pytest.mark.parametrize("opensearch", [True, False])
  def test_a_user_graph_searches_its_documents_either_way(self, opensearch):
    assert _names("kg1a2b3c4d5e6f7a8b", opensearch=opensearch) >= SEARCH_TOOLS

  async def test_the_refusal_names_what_is_missing(self):
    client = MagicMock()
    client.graph_id = "sec"
    with patch("robosystems.middleware.mcp.tools.manager.env") as env:
      env.SEMANTIC_SEARCH_ENABLED = True
      env.OPENSEARCH_ENABLED = False
      env.SEMANTIC_MEMORY_ENABLED = False
      env.MCP_WORKSPACE_ENABLED = False
      env.MCP_SUBGRAPH_OPS_ENABLED = False
      env.EXTENSIONS_GRAPHQL_ENABLED = False
      tools = GraphMCPTools(client, schema_extensions=["roboledger"])
      route = tools._tool_routes()["search-documents"]

    assert route.tool is None
    assert "OpenSearch" in route.why
    assert route.flag == ""


@pytest.mark.unit
class TestInstructions:
  def test_a_task_line_goes_with_its_tool(self):
    text = (
      "COMMON TASKS\n"
      "- Statements → `financial-statement-analysis` (by ticker).\n"
      "- Which filings discuss something → `search-documents`.\n"
      "- Raw graph traversal → `read-graph-cypher`.\n"
      "\n"
      "NOTES\n"
      "- This is shared public data."
    )

    kept = _served_routes_only(
      text, {"financial-statement-analysis", "read-graph-cypher"}
    )

    assert "search-documents" not in kept
    assert "- Statements → `financial-statement-analysis` (by ticker).\n" in kept
    assert kept.endswith("NOTES\n- This is shared public data.")

  def test_nothing_changes_when_every_tool_is_served(self):
    text = "- Search → `search-documents`.\n- Note without a route."

    assert _served_routes_only(text, {"search-documents"}) == text

  def test_the_sec_repository_stops_routing_to_corpus_search(self):
    from robosystems.adapters.sec.manifest import SEC_MANIFEST

    every_tool = {
      name
      for line in (SEC_MANIFEST.agent_instructions or "").split("\n")
      for name in [line.partition("→ `")[2].partition("`")[0]]
      if name
    }
    assert "search-documents" in every_tool

    with_search = instructions_for("sec", every_tool, True, None)
    without = instructions_for("sec", every_tool - SEARCH_TOOLS, True, None)

    assert with_search is not None and "→ `search-documents`" in with_search
    assert without is not None and "→ `search-documents`" not in without
    assert "→ `search-text`" in without


@pytest.mark.unit
class TestToolText:
  """What a shared repository's tools say, where corpus search is not there."""

  @staticmethod
  def _text(monkeypatch, *, opensearch: bool) -> str:
    import json

    from robosystems.config.env import EnvConfig
    from robosystems.routers.graphs.mcp.handlers import served_tool_definitions

    for flag, value in (
      ("SEMANTIC_SEARCH_ENABLED", True),
      ("FACT_GRID_ENABLED", True),
      ("OPENSEARCH_ENABLED", opensearch),
    ):
      monkeypatch.setattr(EnvConfig, flag, value)
    client = MagicMock()
    client.graph_id = "sec"
    tools = GraphMCPTools(client, schema_extensions=["roboledger"], read_only=True)
    return json.dumps(served_tool_definitions(tools, "sec"))

  def test_no_tool_names_a_search_tool_that_is_not_served(self, monkeypatch):
    text = self._text(monkeypatch, opensearch=False)

    assert "search-text" in text
    for name in SEARCH_TOOLS:
      assert name not in text

  def test_the_tools_point_at_corpus_search_where_it_runs(self, monkeypatch):
    text = self._text(monkeypatch, opensearch=True)

    for name in SEARCH_TOOLS:
      assert name in text

  def test_the_manifest_keeps_corpus_search_in_its_own_lines(self):
    from robosystems.config.shared_repositories import get_manifest

    manifest = get_manifest("sec")
    assert "search-documents" not in (manifest.guarded_string_guidance or "")
    assert "search-documents" in (manifest.guarded_string_corpus_guidance or "")
    assert "search-documents" not in (manifest.cypher_query_guidance or "")
    assert "search-documents" in (manifest.cypher_query_corpus_guidance or "")
