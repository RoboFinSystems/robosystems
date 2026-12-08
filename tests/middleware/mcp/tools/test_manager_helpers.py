"""MCP tools manager helper and error handling tests."""

import json
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest

from robosystems.middleware.mcp.tools.manager import (
  GraphMCPTools,
  resolve_schema_extensions,
)
from robosystems.models.api.views import GraphFreshness


@pytest.fixture
def mock_client():
  client = AsyncMock()
  client.graph_id = "kg0123456789abcdef"
  client.close = AsyncMock()
  return client


@pytest.fixture
def tools(mock_client):
  """Create GraphMCPTools with all feature flags disabled."""
  with (
    patch.object(GraphMCPTools, "_should_include_semantic_tools", return_value=False),
    patch("robosystems.middleware.mcp.tools.manager.env") as mock_env,
  ):
    mock_env.MCP_WORKSPACE_ENABLED = False
    mock_env.MCP_SUBGRAPH_OPS_ENABLED = False
    mock_env.FACT_GRID_ENABLED = False
    return GraphMCPTools(mock_client, schema_extensions=[])


@pytest.fixture
def tools_with_roboledger(mock_client):
  """Create GraphMCPTools with roboledger extension."""
  with (
    patch.object(GraphMCPTools, "_should_include_semantic_tools", return_value=False),
    patch("robosystems.middleware.mcp.tools.manager.env") as mock_env,
  ):
    mock_env.MCP_WORKSPACE_ENABLED = False
    mock_env.MCP_SUBGRAPH_OPS_ENABLED = False
    mock_env.FACT_GRID_ENABLED = False
    return GraphMCPTools(mock_client, schema_extensions=["roboledger"])


class TestHasExtension:
  def test_has_extension_true(self, tools_with_roboledger):
    assert tools_with_roboledger._has_extension("roboledger") is True

  def test_has_extension_false(self, tools):
    assert tools._has_extension("roboledger") is False

  def test_has_extension_empty(self, tools):
    assert tools._has_extension("anything") is False


class TestGetToolDefinitionsAsDict:
  def test_core_tools_always_present(self, tools):
    defs = tools.get_tool_definitions_as_dict()
    assert len(defs) >= 2  # cypher, schema

  def test_roboledger_adds_tools(self, tools_with_roboledger):
    defs = tools_with_roboledger.get_tool_definitions_as_dict()
    assert len(defs) > 2  # Core + extension tools


class TestGetToolDefinitionHelpers:
  def test_navigation_tools_empty_when_disabled(self, tools):
    assert tools._get_navigation_tool_definitions() == []

  def test_subgraph_write_tools_empty_when_disabled(self, tools):
    assert tools._get_subgraph_write_tool_definitions() == []

  def test_fact_grid_tools_empty_when_disabled(self, tools):
    assert tools._get_fact_grid_tool_definitions() == []

  def test_curated_tools_empty_without_roboledger(self, tools):
    assert tools._get_curated_tool_definitions() == []

  def test_semantic_tools_empty_when_not_initialized(self, tools):
    assert tools._get_semantic_tool_definitions() == []

  def test_curated_tools_present_with_roboledger(self, tools_with_roboledger):
    defs = tools_with_roboledger._get_curated_tool_definitions()
    names = {d["name"] for d in defs}
    # Roboledger + non-shared, read-write graphs get both statement tools,
    # and the map / block pair over the materialized graph.
    assert "financial-statement-analysis" in names
    assert "live-financial-statement" in names
    assert "disclosures" in names
    assert "information-block" in names
    # A ledger files no document: the filing-text tools are SEC-only.
    assert {"describe-filing", "search-text", "read-text"}.isdisjoint(names)

  def test_live_statement_tool_absent_on_shared_repo(self, mock_client):
    """Shared-repo graphs (SEC) must NOT get the OLTP live-statement tool
    because they have no OLTP tenant schema."""
    mock_client.graph_id = "sec"
    with (
      patch.object(GraphMCPTools, "_should_include_semantic_tools", return_value=False),
      patch.object(GraphMCPTools, "_is_shared_repository", return_value=True),
      patch("robosystems.middleware.mcp.tools.manager.env") as mock_env,
    ):
      mock_env.MCP_WORKSPACE_ENABLED = False
      mock_env.MCP_SUBGRAPH_OPS_ENABLED = False
      mock_env.FACT_GRID_ENABLED = False
      tools = GraphMCPTools(mock_client, schema_extensions=["roboledger"])

    assert tools.financial_statement_analysis_tool is not None
    assert tools.live_financial_statement_tool is None
    names = {d["name"] for d in tools._get_curated_tool_definitions()}
    assert "financial-statement-analysis" in names
    assert "live-financial-statement" not in names
    # The pair reads the published filing on a shared repo, so it serves SEC too.
    assert {"disclosures", "information-block"} <= names
    assert {"describe-filing", "search-text", "read-text"} <= names

  def test_graphql_tools_absent_on_shared_repo(self, mock_client):
    """The GraphQL escape hatch reads the extensions OLTP schema, which a
    shared repo like SEC does not have: introspection answers but every real
    query errors. Neither tool is advertised there."""
    mock_client.graph_id = "sec"
    with (
      patch.object(GraphMCPTools, "_should_include_semantic_tools", return_value=False),
      patch.object(GraphMCPTools, "_is_shared_repository", return_value=True),
      patch("robosystems.middleware.mcp.tools.manager.env") as mock_env,
    ):
      mock_env.EXTENSIONS_GRAPHQL_ENABLED = True
      mock_env.MCP_GRAPHQL_ENABLED = True
      mock_env.MCP_WORKSPACE_ENABLED = False
      mock_env.MCP_SUBGRAPH_OPS_ENABLED = False
      mock_env.FACT_GRID_ENABLED = False
      tools = GraphMCPTools(mock_client, schema_extensions=["roboledger"])
      names = {d["name"] for d in tools.get_tool_definitions_as_dict()}

    assert tools.graphql_schema_tool is None
    assert tools.graphql_query_tool is None
    assert not names & {"get-graphql-schema", "query-graphql"}

  def test_graphql_tools_present_on_tenant_graph(self, mock_client):
    with (
      patch.object(GraphMCPTools, "_should_include_semantic_tools", return_value=False),
      patch.object(GraphMCPTools, "_is_shared_repository", return_value=False),
      patch("robosystems.middleware.mcp.tools.manager.env") as mock_env,
    ):
      mock_env.EXTENSIONS_GRAPHQL_ENABLED = True
      mock_env.MCP_GRAPHQL_ENABLED = True
      mock_env.MCP_WORKSPACE_ENABLED = False
      mock_env.MCP_SUBGRAPH_OPS_ENABLED = False
      mock_env.FACT_GRID_ENABLED = False
      tools = GraphMCPTools(mock_client, schema_extensions=["roboledger"])
      names = {d["name"] for d in tools.get_tool_definitions_as_dict()}

    assert tools.graphql_schema_tool is not None
    assert tools.graphql_query_tool is not None
    assert {"get-graphql-schema", "query-graphql"} <= names

  def test_read_only_tenant_keeps_the_read_half_of_each_pair(self, mock_client):
    """Pure reads that were historically bundled with their write siblings —
    live statement, sync status, the period workflow, the mapping reads —
    stay available on a read-only surface (graph viewers, read-only
    operators); only the writes require a writable graph."""
    with (
      patch.object(GraphMCPTools, "_should_include_semantic_tools", return_value=False),
      patch("robosystems.middleware.mcp.tools.manager.env") as mock_env,
    ):
      mock_env.MCP_WORKSPACE_ENABLED = False
      mock_env.MCP_SUBGRAPH_OPS_ENABLED = False
      mock_env.FACT_GRID_ENABLED = False
      mock_env.ROBOLEDGER_ENABLED = True
      tools = GraphMCPTools(
        mock_client, schema_extensions=["roboledger"], read_only=True
      )

    assert tools.financial_statement_analysis_tool is not None
    assert tools.live_financial_statement_tool is not None
    assert tools.get_graph_sync_status_tool is not None
    assert tools.get_fiscal_calendar_tool is not None
    assert tools.get_period_close_status_tool is not None
    assert tools.list_period_drafts_tool is not None
    assert tools.list_mapping_structures_tool is not None
    assert tools.get_unmapped_elements_tool is not None
    assert tools.get_mapping_summary_tool is not None
    assert tools.suggest_mapping_tool is not None

    # The write siblings stay off.
    assert tools.materialize_tool is None
    assert tools.close_period_tool is None
    assert tools.reopen_period_tool is None
    assert tools.backfill_plan_history_tool is None
    assert tools.set_write_policy_tool is None
    assert tools.sync_connection_tool is None
    assert tools.bind_text_block_tool is None

  def test_a_fund_graph_without_a_ledger_reads_the_reports_it_receives(
    self, mock_client
  ):
    with (
      patch.object(GraphMCPTools, "_should_include_semantic_tools", return_value=False),
      patch("robosystems.middleware.mcp.tools.manager.env") as mock_env,
    ):
      mock_env.MCP_WORKSPACE_ENABLED = False
      mock_env.MCP_SUBGRAPH_OPS_ENABLED = False
      mock_env.FACT_GRID_ENABLED = False
      mock_env.SEMANTIC_SEARCH_ENABLED = False
      mock_env.SEMANTIC_MEMORY_ENABLED = False
      mock_env.EXTENSIONS_GRAPHQL_ENABLED = False
      mock_env.ROBOINVESTOR_ENABLED = True
      tools = GraphMCPTools(mock_client, schema_extensions=["roboinvestor"])
      read_only = GraphMCPTools(
        mock_client, schema_extensions=["roboinvestor"], read_only=True
      )
      names = {t["name"] for t in tools.get_tool_definitions_as_dict()}
      read_only_names = {t["name"] for t in read_only.get_tool_definitions_as_dict()}

    reads = {
      "search-library-elements",
      "list-reports",
      "disclosures",
      "information-block",
      "get-report-bundle",
    }
    assert reads <= names
    assert {"ingest-report", "create-issuer", "delete-report"} <= names
    # The ledger's own reads and writes are not a fund's.
    assert not names & {"get-trial-balance", "list-accounts", "create-report"}
    assert reads <= read_only_names
    assert not read_only_names & {"ingest-report", "delete-report"}

  def test_split_oltp_reads_stay_off_shared_repos(self, mock_client):
    """The unbundled reads are extensions-OLTP-backed, and the OLTP DB has no
    per-graph schema for a shared repo — the new gates must exclude SEC even
    though read_only no longer does."""
    mock_client.graph_id = "sec"
    with (
      patch.object(GraphMCPTools, "_should_include_semantic_tools", return_value=False),
      patch.object(GraphMCPTools, "_is_shared_repository", return_value=True),
      patch("robosystems.middleware.mcp.tools.manager.env") as mock_env,
    ):
      mock_env.MCP_WORKSPACE_ENABLED = False
      mock_env.MCP_SUBGRAPH_OPS_ENABLED = False
      mock_env.FACT_GRID_ENABLED = False
      mock_env.ROBOLEDGER_ENABLED = True
      tools = GraphMCPTools(
        mock_client, schema_extensions=["roboledger"], read_only=True
      )

    assert tools.live_financial_statement_tool is None
    assert tools.get_graph_sync_status_tool is None
    assert tools.get_fiscal_calendar_tool is None
    assert tools.get_period_close_status_tool is None
    assert tools.list_period_drafts_tool is None
    assert tools.list_mapping_structures_tool is None
    assert tools.get_unmapped_elements_tool is None
    assert tools.get_mapping_summary_tool is None
    assert tools.suggest_mapping_tool is None

  def test_oltp_read_tools_absent_on_shared_repo(self, mock_client):
    """Roboledger OLTP read tools (information blocks, agents, event handlers,
    event blocks, close playbook) read the extensions OLTP DB, which has no
    schema for a shared repo. They must NOT be advertised on SEC — they error
    with "Invalid graph_id for schema name: sec" if called."""
    mock_client.graph_id = "sec"
    with (
      patch.object(GraphMCPTools, "_should_include_semantic_tools", return_value=False),
      patch.object(GraphMCPTools, "_is_shared_repository", return_value=True),
      patch("robosystems.middleware.mcp.tools.manager.env") as mock_env,
    ):
      mock_env.MCP_WORKSPACE_ENABLED = False
      mock_env.MCP_SUBGRAPH_OPS_ENABLED = False
      mock_env.FACT_GRID_ENABLED = False
      tools = GraphMCPTools(mock_client, schema_extensions=["roboledger"])

    # OLTP-backed read tools are not constructed on shared repos.
    assert tools.get_information_block_tool is None
    assert tools.list_information_blocks_tool is None
    assert tools.get_agent_tool is None
    assert tools.list_agents_tool is None
    assert tools.agent_activity_tool is None
    assert tools.aged_balances_tool is None
    assert tools.get_event_handler_tool is None
    assert tools.list_event_handlers_tool is None
    assert tools.get_event_block_tool is None
    assert tools.list_event_blocks_tool is None
    assert tools.get_close_playbook_tool is None

    names = {d["name"] for d in tools._get_curated_tool_definitions()}
    leaked = names & {
      "list-information-blocks",
      "get-information-block",
      "list-agents",
      "get-agent",
      "agent-activity",
      "aged-balances",
      "list-event-handlers",
      "get-event-handler",
      "list-event-blocks",
      "get-event-block",
      "get-close-playbook",
    }
    assert not leaked, f"OLTP tenant tools leaked onto shared repo: {leaked}"
    # Graph-backed analytical reads still belong on the shared repo.
    assert "financial-statement-analysis" in names
    assert {"disclosures", "information-block"} <= names


class TestCallToolErrors:
  @pytest.mark.asyncio
  async def test_unknown_tool_raises(self, tools):
    result = await tools.call_tool("nonexistent-tool", {})
    assert "Error" in result or "Unknown tool" in result

  @pytest.mark.asyncio
  async def test_disabled_example_queries_raises(self, tools):
    result = await tools.call_tool("get-example-queries", {})
    assert "not available" in result or "Error" in result

  @pytest.mark.asyncio
  async def test_disabled_workspace_raises(self, tools):
    result = await tools.call_tool("create-subgraph", {})
    assert "not available" in result or "Error" in result

  @pytest.mark.asyncio
  async def test_disabled_memory_raises(self, tools):
    result = await tools.call_tool("write-graph-cypher", {})
    assert "not available" in result or "Error" in result

  @pytest.mark.asyncio
  async def test_disabled_fact_grid_raises(self, tools):
    result = await tools.call_tool("build-fact-grid", {})
    assert "not available" in result or "Error" in result

  @pytest.mark.asyncio
  async def test_disabled_resolve_element_raises(self, tools):
    result = await tools.call_tool("resolve-element", {})
    assert "not available" in result or "Error" in result

  @pytest.mark.asyncio
  async def test_disabled_financial_statement_analysis_raises(self, tools):
    result = await tools.call_tool("financial-statement-analysis", {})
    assert "not available" in result or "Error" in result

  @pytest.mark.asyncio
  @pytest.mark.parametrize(
    "name",
    ["disclosures", "information-block", "describe-filing", "search-text", "read-text"],
  )
  async def test_disabled_block_views_raise(self, tools, name):
    result = await tools.call_tool(name, {})
    assert "not available" in result or "Error" in result

  @pytest.mark.asyncio
  async def test_disabled_live_financial_statement_raises(self, tools):
    result = await tools.call_tool("live-financial-statement", {})
    assert "not available" in result or "Error" in result

  @pytest.mark.asyncio
  async def test_disabled_delete_workspace_raises(self, tools):
    result = await tools.call_tool("delete-subgraph", {})
    assert "not available" in result or "Error" in result

  @pytest.mark.asyncio
  async def test_disabled_list_workspaces_raises(self, tools):
    result = await tools.call_tool("list-subgraphs", {})
    assert "not available" in result or "Error" in result

  @pytest.mark.asyncio
  @pytest.mark.parametrize(
    "name",
    [
      "create-subgraph-node-table",
      "create-subgraph-relationship-table",
      "alter-subgraph-table",
      "drop-subgraph-table",
    ],
  )
  async def test_disabled_subgraph_schema_tool_raises(self, tools, name):
    result = await tools.call_tool(name, {})
    assert "not available" in result or "Error" in result

  @pytest.mark.asyncio
  async def test_unknown_tool_raw_raises(self, tools):
    with pytest.raises(Exception):
      await tools.call_tool("nonexistent-tool", {}, return_raw=True)


class TestCallToolSuccess:
  @pytest.mark.asyncio
  async def test_cypher_tool(self, tools):
    tools.cypher_tool.execute = AsyncMock(return_value=[{"n": "test"}])
    result = await tools.call_tool("read-graph-cypher", {"query": "MATCH (n) RETURN n"})
    assert isinstance(result, str)

  @pytest.mark.asyncio
  async def test_cypher_tool_raw(self, tools):
    tools.cypher_tool.execute = AsyncMock(return_value=[{"n": "test"}])
    result = await tools.call_tool(
      "read-graph-cypher", {"query": "MATCH (n) RETURN n"}, return_raw=True
    )
    assert result == [{"n": "test"}]

  @pytest.mark.asyncio
  async def test_schema_tool(self, tools):
    tools.schema_tool.execute = AsyncMock(return_value=[{"label": "Entity"}])
    tools.schema_tool.get_cache_stats = MagicMock(
      return_value={
        "cache_hits": 1,
        "cache_misses": 0,
        "is_cached": True,
        "cache_age_seconds": 10,
        "hit_rate_percent": 100.0,
      }
    )
    result = await tools.call_tool("get-graph-schema", {})
    assert isinstance(result, str)
    assert "cache" in result.lower()


class TestBuildErrorContext:
  def test_basic_context(self, tools):
    ctx = tools._build_error_context("read-graph-cypher", {}, ValueError("test"))
    assert ctx["tool_name"] == "read-graph-cypher"
    assert ctx["exception_type"] == "ValueError"
    assert ctx["graph_id"] == "kg0123456789abcdef"

  def test_with_query_argument(self, tools):
    args = {"query": "MATCH (n) WHERE n.name = 'test' RETURN n LIMIT 10"}
    ctx = tools._build_error_context("read-graph-cypher", args, ValueError("err"))
    assert ctx["arguments"]["query"]["length"] > 0
    assert ctx["arguments"]["query"]["has_limit"] is True
    assert ctx["arguments"]["query"]["has_where"] is True

  def test_with_parameters_argument(self, tools):
    args = {"parameters": {"cik": "123", "name": "test"}}
    ctx = tools._build_error_context("read-graph-cypher", args, ValueError("err"))
    assert ctx["arguments"]["parameters"]["param_count"] == 2

  def test_with_error_code(self, tools):
    exc = MagicMock()
    exc.error_code = "QUERY_TIMEOUT"
    exc.details = {"timeout_ms": 30000}
    ctx = tools._build_error_context("read-graph-cypher", {}, exc)
    assert ctx["error_code"] == "QUERY_TIMEOUT"
    assert ctx["exception_details"]["timeout_ms"] == 30000

  def test_empty_arguments(self, tools):
    ctx = tools._build_error_context("tool", {}, ValueError("err"))
    assert "arguments" not in ctx


class TestEnhanceErrorMessage:
  def test_parser_exception_adds_help(self, tools):
    msg = tools._enhance_error_message(
      "Parser exception: syntax error", "read-graph-cypher", {}
    )
    assert "Syntax Help" in msg

  def test_property_not_found_adds_help(self, tools):
    msg = tools._enhance_error_message(
      "property 'foo' not found", "read-graph-cypher", {}
    )
    assert "Property Help" in msg

  def test_connection_error_adds_help(self, tools):
    msg = tools._enhance_error_message("connection refused", "read-graph-cypher", {})
    assert "Connection Help" in msg

  def test_schema_timeout(self, tools):
    msg = tools._enhance_error_message(
      "timeout during schema fetch", "get-graph-schema", {}
    )
    assert "read-graph-cypher" in msg

  def test_unauthorized_adds_auth_help(self, tools):
    msg = tools._enhance_error_message("unauthorized access", "any-tool", {})
    assert "permissions" in msg.lower()

  def test_rate_limit_adds_wait_help(self, tools):
    msg = tools._enhance_error_message("rate limit exceeded", "any-tool", {})
    assert "Wait" in msg or "wait" in msg

  def test_no_enhancement_for_generic_error(self, tools):
    msg = tools._enhance_error_message("generic error", "some-tool", {})
    assert msg == "generic error"


class TestSanitizeErrorMessage:
  def test_removes_file_paths(self, tools):
    msg = tools._sanitize_error_message("Error at /data/graph.db location")
    assert "/data/graph.db" not in msg

  def test_removes_passwords(self, tools):
    msg = tools._sanitize_error_message("Failed: password=secret123")
    assert "secret123" not in msg

  def test_removes_tokens(self, tools):
    msg = tools._sanitize_error_message("Auth: token=abc123xyz")
    assert "abc123xyz" not in msg

  def test_maps_connection_error(self, tools):
    msg = tools._sanitize_error_message("TCP connection refused to host")
    assert msg == "Database connection failed"

  def test_maps_timeout_error(self, tools):
    msg = tools._sanitize_error_message("Query timeout after 30s")
    assert msg == "Query execution timed out"

  def test_maps_syntax_error(self, tools):
    msg = tools._sanitize_error_message("Cypher syntax error at line 1")
    assert msg == "Query syntax error"

  def test_maps_permission_error(self, tools):
    msg = tools._sanitize_error_message("Insufficient permission for operation")
    assert msg == "Insufficient permissions"

  def test_passthrough_generic_error(self, tools):
    msg = tools._sanitize_error_message("Something went wrong")
    assert msg == "Something went wrong"


class TestCacheAndClose:
  def test_get_cache_stats(self, tools):
    tools.schema_tool.get_cache_stats = MagicMock(
      return_value={"cache_hits": 5, "cache_misses": 2, "hit_rate_percent": 71.4}
    )
    stats = tools.get_cache_stats()
    assert stats["cache_hits"] == 5

  def test_clear_schema_cache(self, tools):
    tools.schema_tool.clear_schema_cache = MagicMock()
    tools.clear_schema_cache()
    tools.schema_tool.clear_schema_cache.assert_called_once()

  @pytest.mark.asyncio
  async def test_close(self, tools):
    tools.schema_tool.get_cache_stats = MagicMock(
      return_value={"cache_hits": 0, "cache_misses": 0, "hit_rate_percent": 0}
    )
    await tools.close()


class TestResolveSchemaExtensions:
  def test_shared_repo_resolves_from_manifest(self):
    with (
      patch(
        "robosystems.config.shared_repositories.is_shared_repository_or_subgraph",
        return_value=True,
      ),
      patch(
        "robosystems.config.shared_repositories.resolve_shared_repository_parent",
        return_value="sec",
      ),
      patch(
        "robosystems.config.shared_repositories.get_manifest",
      ) as mock_manifest,
    ):
      manifest = MagicMock()
      manifest.schema_extensions = ["roboledger"]
      mock_manifest.return_value = manifest
      result = resolve_schema_extensions("sec")
      assert result == ["roboledger"]

  def test_unknown_graph_returns_empty(self):
    result = resolve_schema_extensions("nonexistent_graph_xyz")
    assert result == []

  def test_shared_repo_no_manifest(self):
    with (
      patch(
        "robosystems.config.shared_repositories.is_shared_repository_or_subgraph",
        return_value=True,
      ),
      patch(
        "robosystems.config.shared_repositories.resolve_shared_repository_parent",
        return_value="sec",
      ),
      patch(
        "robosystems.config.shared_repositories.get_manifest",
        return_value=None,
      ),
    ):
      result = resolve_schema_extensions("sec")
      assert result == []


# ── Taxonomy Tool Registration Tests ─────────────────────────────────────


class TestTaxonomyToolRegistration:
  """Test that taxonomy tools are registered and dispatchable."""

  @pytest.fixture
  def tools_with_taxonomy(self, mock_client):
    """GraphMCPTools with roboledger + ROBOLEDGER_ENABLED."""
    with (
      patch.object(GraphMCPTools, "_should_include_semantic_tools", return_value=False),
      patch("robosystems.middleware.mcp.tools.manager.env") as mock_env,
    ):
      mock_env.MCP_WORKSPACE_ENABLED = False
      mock_env.MCP_SUBGRAPH_OPS_ENABLED = False
      mock_env.FACT_GRID_ENABLED = False
      mock_env.ROBOLEDGER_ENABLED = True
      mock_env.EXTENSIONS_ENABLED = True
      mock_env.SEMANTIC_SEARCH_ENABLED = False
      mock_env.MCP_SEMANTIC_MEMORY_ENABLED = False
      return GraphMCPTools(
        mock_client, schema_extensions=["roboledger"], read_only=False
      )

  def test_taxonomy_tools_in_definitions(self, tools_with_taxonomy):
    """All 3 taxonomy read tools + the registrar-generated
    `create-mapping-association` should appear in tool definitions."""
    definitions = tools_with_taxonomy.get_tool_definitions_as_dict()
    tool_names = {d["name"] for d in definitions}
    assert "get-unmapped-elements" in tool_names
    assert "suggest-mapping" in tool_names
    assert "create-mapping-association" in tool_names
    assert "get-mapping-summary" in tool_names

  def test_taxonomy_reads_advertised_on_readonly_but_writes_are_not(self, mock_client):
    """The mapping READS stay available on read-only graphs; the registrar
    write tools require a writable surface."""
    with (
      patch.object(GraphMCPTools, "_should_include_semantic_tools", return_value=False),
      patch("robosystems.middleware.mcp.tools.manager.env") as mock_env,
    ):
      mock_env.MCP_WORKSPACE_ENABLED = False
      mock_env.MCP_SUBGRAPH_OPS_ENABLED = False
      mock_env.FACT_GRID_ENABLED = False
      mock_env.ROBOLEDGER_ENABLED = True
      mock_env.EXTENSIONS_ENABLED = True
      mock_env.SEMANTIC_SEARCH_ENABLED = False
      mock_env.MCP_SEMANTIC_MEMORY_ENABLED = False
      tools = GraphMCPTools(
        mock_client, schema_extensions=["roboledger"], read_only=True
      )

    definitions = tools.get_tool_definitions_as_dict()
    tool_names = {d["name"] for d in definitions}
    assert "get-unmapped-elements" in tool_names
    assert "suggest-mapping" in tool_names
    assert "get-mapping-summary" in tool_names
    assert "create-mapping-association" not in tool_names

  def test_taxonomy_tools_not_without_extension(self, mock_client):
    """Taxonomy tools should NOT appear without roboledger extension."""
    with (
      patch.object(GraphMCPTools, "_should_include_semantic_tools", return_value=False),
      patch("robosystems.middleware.mcp.tools.manager.env") as mock_env,
    ):
      mock_env.MCP_WORKSPACE_ENABLED = False
      mock_env.MCP_SUBGRAPH_OPS_ENABLED = False
      mock_env.FACT_GRID_ENABLED = False
      mock_env.ROBOLEDGER_ENABLED = True
      mock_env.EXTENSIONS_ENABLED = True
      mock_env.SEMANTIC_SEARCH_ENABLED = False
      mock_env.MCP_SEMANTIC_MEMORY_ENABLED = False
      tools = GraphMCPTools(mock_client, schema_extensions=[])

    definitions = tools.get_tool_definitions_as_dict()
    tool_names = {d["name"] for d in definitions}
    assert "get-unmapped-elements" not in tool_names

  @pytest.mark.asyncio
  async def test_call_tool_dispatches_taxonomy_tools(self, tools_with_taxonomy):
    """call_tool should dispatch to taxonomy tools by name.

    After the ops-layer refactor the tool returns a structured success
    response with empty counts when no CoA elements exist (rather than
    raising). The dispatcher contract we care about is just that the
    call routed to the right tool — verified by the presence of the
    tool's wire-shape keys.
    """
    result = await tools_with_taxonomy.call_tool(
      "get-unmapped-elements", {}, return_raw=True
    )
    # Either a successful empty response or an error dict counts as
    # "dispatch routing worked." What we DON'T want is a tool-not-found
    # error from the manager.
    assert "error" in result or "unmapped_count" in result
    if "unmapped_count" in result:
      assert result["unmapped_count"] == 0
      assert result["elements"] == []

  @pytest.mark.asyncio
  async def test_call_tool_returns_error_for_unavailable_taxonomy_tools(
    self, mock_client
  ):
    """call_tool should return error for taxonomy tools when not available."""
    with (
      patch.object(GraphMCPTools, "_should_include_semantic_tools", return_value=False),
      patch("robosystems.middleware.mcp.tools.manager.env") as mock_env,
    ):
      mock_env.MCP_WORKSPACE_ENABLED = False
      mock_env.MCP_SUBGRAPH_OPS_ENABLED = False
      mock_env.FACT_GRID_ENABLED = False
      mock_env.ROBOLEDGER_ENABLED = False
      mock_env.EXTENSIONS_ENABLED = False
      mock_env.SEMANTIC_SEARCH_ENABLED = False
      mock_env.MCP_SEMANTIC_MEMORY_ENABLED = False
      tools = GraphMCPTools(mock_client, schema_extensions=[])

    # create-mapping-association is registrar-generated so, when
    # roboledger isn't enabled for this graph, the registrar simply
    # doesn't emit the tool. Dispatch returns "Unknown tool" — that's
    # the expected MCP error for a missing registration and is
    # behaviorally equivalent to "not available" from the agent's POV.
    for tool_name in [
      "get-unmapped-elements",
      "suggest-mapping",
      "get-mapping-summary",
    ]:
      result = await tools.call_tool(tool_name, {"element_id": "x", "mapping_id": "x"})
      assert "not available" in result

    registrar_result = await tools.call_tool(
      "create-mapping-association", {"mapping_id": "x"}
    )
    assert "Unknown tool" in registrar_result


@pytest.mark.unit
class TestSubgraphToolGating:
  """A subgraph connector must not offer the pipeline or memory surfaces.

  MCP dispatch bypasses FastAPI DI, so the REST gate in
  `routers/graphs/operations` does not cover it — without this mirror the
  connector handed out by `create-subgraph` is a way around it.
  """

  @staticmethod
  def _tools(graph_id: str, *, roboledger_enabled: bool = True):
    client = AsyncMock()
    client.graph_id = graph_id
    client.close = AsyncMock()
    with (
      patch.object(GraphMCPTools, "_should_include_semantic_tools", return_value=False),
      patch("robosystems.middleware.mcp.tools.manager.env") as mock_env,
    ):
      mock_env.MCP_WORKSPACE_ENABLED = False
      mock_env.MCP_SUBGRAPH_OPS_ENABLED = False
      mock_env.FACT_GRID_ENABLED = False
      mock_env.ROBOLEDGER_ENABLED = roboledger_enabled
      mock_env.EXTENSIONS_ENABLED = True
      mock_env.SEMANTIC_SEARCH_ENABLED = False
      mock_env.SEMANTIC_MEMORY_ENABLED = True
      mock_env.MCP_SEMANTIC_MEMORY_ENABLED = True
      return GraphMCPTools(client, schema_extensions=["roboledger"], read_only=False)

  def test_materialize_withheld_from_subgraph(self):
    assert self._tools("kg0123456789abcdef_dev").materialize_tool is None

  def test_materialize_offered_on_parent(self):
    assert self._tools("kg0123456789abcdef").materialize_tool is not None

  def test_memory_withheld_from_subgraph(self):
    """A subgraph has no memory store: none of the four tools is built."""
    tools = self._tools("kg0123456789abcdef_dev")
    assert tools.semantic_remember_tool is None
    assert tools.semantic_update_memory_tool is None
    assert tools.semantic_recall_tool is None
    assert tools.semantic_forget_tool is None

  def test_memory_absent_from_subgraph_profile(self):
    from robosystems.middleware.mcp.tools.manager import SUBGRAPH_TOOL_PROFILE

    assert not {"remember", "recall", "update-memory", "forget"} & (
      SUBGRAPH_TOOL_PROFILE
    )

  @pytest.mark.asyncio
  async def test_memory_call_on_subgraph_is_refused_as_not_applicable(self):
    """A stale client calling remember gets the subgraph answer, not a
    feature-flag hint that would send it to the wrong fix."""
    tools = self._tools("kg0123456789abcdef_dev")
    result = await tools.call_tool("remember", {"content": "x"}, return_raw=True)
    assert result["error"] == "not_applicable_on_subgraph"

  def test_memory_offered_on_parent(self):
    tools = self._tools("kg0123456789abcdef")
    assert tools.semantic_remember_tool is not None
    assert tools.semantic_update_memory_tool is not None
    assert tools.semantic_recall_tool is not None
    assert tools.semantic_forget_tool is not None

  def test_sync_connection_withheld_from_subgraph(self):
    """Connections belong to the parent, and a sync feeds the staging
    pipeline the subgraph doesn't have — withheld with its read half."""
    assert self._tools("kg0123456789abcdef_dev").sync_connection_tool is None

  def test_sync_connection_offered_on_parent(self):
    assert self._tools("kg0123456789abcdef").sync_connection_tool is not None

  def test_connection_tools_follow_the_roboledger_flag(self):
    """With RoboLedger off, the ledger's other tools are gone; the two that
    act on its connections go with them."""
    tools = self._tools("kg0123456789abcdef", roboledger_enabled=False)
    assert tools.sync_connection_tool is None
    assert tools.set_write_policy_tool is None


class TestValueErrorClassification:
  """A ValueError is the caller's unless it is a decode or response-model
  failure, which is ours and must surface at ERROR."""

  @pytest.mark.asyncio
  async def test_a_plain_value_error_is_the_callers(self, tools):
    from robosystems.middleware.mcp.exceptions import GraphValidationError

    tools.cypher_tool.execute = AsyncMock(side_effect=ValueError("bad argument"))
    with (
      patch("robosystems.middleware.mcp.tools.manager.logger") as log,
      pytest.raises(GraphValidationError),
    ):
      await tools.call_tool(
        "read-graph-cypher", {"query": "MATCH (n) RETURN n"}, return_raw=True
      )
    log.error.assert_not_called()

  @pytest.mark.asyncio
  async def test_a_decode_failure_is_ours(self, tools):
    import json

    from robosystems.middleware.mcp.exceptions import (
      GraphAPIError,
      GraphValidationError,
    )

    tools.cypher_tool.execute = AsyncMock(
      side_effect=json.JSONDecodeError("Expecting value", "", 0)
    )
    with (
      patch("robosystems.middleware.mcp.tools.manager.logger") as log,
      pytest.raises(GraphAPIError) as raised,
    ):
      await tools.call_tool(
        "read-graph-cypher", {"query": "MATCH (n) RETURN n"}, return_raw=True
      )
    assert not isinstance(raised.value, GraphValidationError)
    log.error.assert_called_once()


class TestGraphFreshnessOnGraphBackedReads:
  """A graph-backed read on a stale ledger graph says the graph is behind."""

  STALE = GraphFreshness(
    stale=True,
    stale_since="2026-10-01T09:00:00+00:00",
    stale_reason="period_closed",
    last_materialized_at="2026-09-30T12:00:00+00:00",
  )

  def _ledger_tools(self, tools, result):
    tools.build_fact_grid_tool = Mock(execute=AsyncMock(return_value=result))
    tools.get_graph_sync_status_tool = Mock()
    return tools

  @pytest.mark.asyncio
  async def test_stale_graph_answer_carries_freshness(self, tools):
    tools = self._ledger_tools(tools, {"facts": []})
    with patch(
      "robosystems.middleware.mcp.tools.manager.graph_freshness",
      return_value=self.STALE,
    ):
      result = await tools.call_tool("build-fact-grid", {}, return_raw=True)

    assert result["graph_freshness"]["stale"] is True
    assert result["graph_freshness"]["stale_since"] == "2026-10-01T09:00:00+00:00"

  @pytest.mark.asyncio
  async def test_current_graph_answer_is_unchanged(self, tools):
    tools = self._ledger_tools(tools, {"facts": []})
    with patch(
      "robosystems.middleware.mcp.tools.manager.graph_freshness",
      return_value=GraphFreshness(stale=False),
    ):
      result = await tools.call_tool("build-fact-grid", {})

    assert json.loads(result) == {"facts": []}

  @pytest.mark.asyncio
  async def test_graph_without_ledger_staleness_is_not_checked(self, tools):
    tools.build_fact_grid_tool = Mock(execute=AsyncMock(return_value={"facts": []}))
    tools.get_graph_sync_status_tool = None
    with patch("robosystems.middleware.mcp.tools.manager.graph_freshness") as check:
      result = await tools.call_tool("build-fact-grid", {}, return_raw=True)

    check.assert_not_called()
    assert "graph_freshness" not in result

  @pytest.mark.asyncio
  async def test_refusal_is_not_annotated(self, tools):
    tools = self._ledger_tools(tools, {"error": "too_broad"})
    with patch(
      "robosystems.middleware.mcp.tools.manager.graph_freshness",
      return_value=self.STALE,
    ):
      result = await tools.call_tool("build-fact-grid", {}, return_raw=True)

    assert "graph_freshness" not in result
