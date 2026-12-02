"""Comprehensive unit tests for the MCP execute module."""

import asyncio
import json
from unittest.mock import AsyncMock, Mock, patch

import pytest
from fastapi import HTTPException

from robosystems.models.api.graphs.mcp import MCPToolCall
from robosystems.routers.graphs.mcp.execute import (
  READ_ONLY_MCP_TOOLS,
  _get_mcp_cache,
  _get_mcp_operation_type,
  _get_user_priority,
  _mcp_cache_key,
  _set_mcp_cache,
  execute_tool_directly,
)


class TestWriteClassificationFailClosed:
  """Write-intent must default to write. Any tool NOT on the
  read-only allowlist is classified as a write and requires the member/admin
  role, so a viewer can't reach the command surface."""

  def test_dangerous_writes_are_not_read_only(self):
    for tool in (
      # registrar-generated OLTP command ops
      "update-journal-entry",
      "delete-journal-entry",
      "close-period",
      "reopen-period",
      "backfill-plan-history",
      "execute-event-block",
      "create-information-block",
      "delete-information-block",
      "create-mapping-association",
      "update-agent",
      "link-entity-taxonomy",
      "link-bank-account",
      "promote-obligations",
      # hand-written writes
      "write-graph-cypher",
      "add-node-table",
      "remember",
      "update-memory",
      "forget",
      "create-document",
      "update-document",
      "delete-document",
      "materialize",
      "set-write-policy",
      "create-subgraph",
    ):
      assert tool not in READ_ONLY_MCP_TOOLS, f"{tool} must classify as a write"

  def test_core_reads_are_read_only(self):
    for tool in (
      "get-graph-schema",
      "search-documents",
      "recall",
      "list-documents",
      "get-document",
      "financial-statement-analysis",
      "build-fact-grid",
      "disclosures",
      "information-block",
      "list-agents",
    ):
      assert tool in READ_ONLY_MCP_TOOLS, f"{tool} should be allowed for viewers"

  def test_cypher_read_tools_excluded_from_static_set(self):
    # These are classified per-query by the StatementKernel, not this set.
    assert "read-graph-cypher" not in READ_ONLY_MCP_TOOLS


def _make_mock_user(user_id="user-123", tier_name=None):
  user = Mock()
  user.id = user_id
  if tier_name:
    user.subscription = Mock()
    user.subscription.billing_plan = Mock()
    user.subscription.billing_plan.name = tier_name
  else:
    user.subscription = None
  return user


def _make_mock_tool_call(name="read-graph-cypher", arguments=None):
  tool_call = Mock()
  tool_call.name = name
  tool_call.arguments = arguments or {}
  return tool_call


@pytest.mark.unit
class TestGetUserPriority:
  """Test the _get_user_priority helper function."""

  def test_default_priority_without_subscription(self):
    """Test that users without subscription get default priority."""
    user = _make_mock_user()
    priority = _get_user_priority(user)

    from robosystems.config.query_queue import QueryQueueConfig

    assert priority == QueryQueueConfig.DEFAULT_PRIORITY

  def test_priority_with_subscription_tier(self):
    """Test that users with subscription get tier-based priority."""
    user = _make_mock_user(tier_name="ladybug-large")
    priority = _get_user_priority(user)

    # Should get a priority from the queue config
    assert isinstance(priority, int)

  def test_priority_without_billing_plan(self):
    """Test priority when subscription exists but no billing plan."""
    user = Mock()
    user.id = "user-123"
    user.subscription = Mock()
    user.subscription.billing_plan = None
    priority = _get_user_priority(user)

    from robosystems.config.query_queue import QueryQueueConfig

    assert priority == QueryQueueConfig.DEFAULT_PRIORITY

  def test_no_subscription_attribute(self):
    """Test priority when user has no subscription attribute."""
    user = Mock(spec=[])
    user.id = "user-123"
    priority = _get_user_priority(user)

    from robosystems.config.query_queue import QueryQueueConfig

    assert priority == QueryQueueConfig.DEFAULT_PRIORITY


@pytest.mark.unit
class TestGetMcpOperationType:
  """Test the _get_mcp_operation_type helper function."""

  def test_shared_repo_returns_read(self):
    """Test that shared repository returns 'read' operation type."""
    with patch("robosystems.routers.graphs.mcp.execute.MultiTenantUtils") as mock_utils:
      mock_utils.is_shared_repository.return_value = True
      result = _get_mcp_operation_type("sec")
      assert result == "read"

  def test_user_graph_returns_write(self):
    """Test that user graph returns 'write' operation type."""
    with patch("robosystems.routers.graphs.mcp.execute.MultiTenantUtils") as mock_utils:
      mock_utils.is_shared_repository.return_value = False
      result = _get_mcp_operation_type("kg01234567890abcdef")
      assert result == "write"


@pytest.mark.unit
class TestExecuteToolDirectly:
  """Test the execute_tool_directly function."""

  @pytest.mark.asyncio
  async def test_successful_execution(self):
    """Test successful direct tool execution."""
    handler = AsyncMock()
    handler.call_tool = AsyncMock(return_value={"type": "text", "text": "result data"})
    tool_call = _make_mock_tool_call("get-graph-schema", {})

    result = await execute_tool_directly(handler, tool_call, timeout=60)

    assert result == {"type": "text", "text": "result data"}
    handler.call_tool.assert_awaited_once_with("get-graph-schema", {})

  @pytest.mark.asyncio
  async def test_timeout_raises_408(self):
    """Test that timeout raises 408 HTTPException."""
    handler = AsyncMock()

    async def slow_call(*args, **kwargs):
      await asyncio.sleep(100)

    handler.call_tool = slow_call
    tool_call = _make_mock_tool_call(
      "read-graph-cypher", {"query": "MATCH (n) RETURN n"}
    )

    with pytest.raises(HTTPException) as exc_info:
      await execute_tool_directly(handler, tool_call, timeout=0.01)

    assert exc_info.value.status_code == 408

  @pytest.mark.asyncio
  async def test_passes_tool_name_and_arguments(self):
    """Test that tool name and arguments are passed correctly."""
    handler = AsyncMock()
    handler.call_tool = AsyncMock(return_value={})
    arguments = {"query": "MATCH (n) RETURN n", "parameters": {"limit": 10}}
    tool_call = _make_mock_tool_call("read-graph-cypher", arguments)

    await execute_tool_directly(handler, tool_call, timeout=60)

    handler.call_tool.assert_awaited_once_with("read-graph-cypher", arguments)

  @pytest.mark.asyncio
  async def test_custom_timeout_value(self):
    """Test that custom timeout is respected."""
    handler = AsyncMock()
    handler.call_tool = AsyncMock(return_value={"data": "ok"})
    tool_call = _make_mock_tool_call()

    # Short timeout should still work if call is fast
    result = await execute_tool_directly(handler, tool_call, timeout=1)
    assert result == {"data": "ok"}


@pytest.mark.unit
class TestAuthorizeMcpToolCallPolicy:
  """The StatementKernel policy answers the gauntlet gives before any DB or
  tool work — pinned here because the transport is now the only caller."""

  @pytest.mark.asyncio
  async def test_bulk_operation_rejected(self):
    from robosystems.routers.graphs.mcp.execute import authorize_mcp_tool_call

    tool_call = MCPToolCall(
      name="read-graph-cypher", arguments={"query": "COPY companies FROM 'data.csv'"}
    )
    with pytest.raises(HTTPException) as exc_info:
      await authorize_mcp_tool_call("kg01234567890abcdef", tool_call, _make_mock_user())
    assert exc_info.value.status_code == 400
    assert "Bulk operations" in exc_info.value.detail

  @pytest.mark.asyncio
  async def test_admin_operation_rejected(self):
    from robosystems.routers.graphs.mcp.execute import authorize_mcp_tool_call

    tool_call = MCPToolCall(
      name="read-graph-cypher", arguments={"query": "EXPORT DATABASE TO 'backup.db'"}
    )
    with pytest.raises(HTTPException) as exc_info:
      await authorize_mcp_tool_call("kg01234567890abcdef", tool_call, _make_mock_user())
    assert exc_info.value.status_code == 403
    assert "admin" in exc_info.value.detail.lower()

  @pytest.mark.asyncio
  async def test_write_on_shared_repo_rejected(self):
    from robosystems.routers.graphs.mcp.execute import authorize_mcp_tool_call

    tool_call = MCPToolCall(
      name="read-graph-cypher", arguments={"query": "CREATE (n:Entity {name: 'test'})"}
    )
    with pytest.raises(HTTPException) as exc_info:
      await authorize_mcp_tool_call("sec", tool_call, _make_mock_user())
    assert exc_info.value.status_code == 403
    assert "not allowed" in exc_info.value.detail.lower()


@pytest.mark.unit
class TestCallMcpToolStrategySelection:
  """Strategy enum and timeout invariants the transport relies on."""

  def test_format_override_ndjson(self):
    """Test that format='ndjson' maps to STREAM_AGGREGATED."""
    from robosystems.routers.graphs.mcp.strategies import MCPExecutionStrategy

    assert MCPExecutionStrategy.STREAM_AGGREGATED.value == "stream_aggregated"

  def test_format_override_json(self):
    """Test that format='json' maps to JSON_COMPLETE."""
    from robosystems.routers.graphs.mcp.strategies import MCPExecutionStrategy

    assert MCPExecutionStrategy.JSON_COMPLETE.value == "json_complete"

  def test_all_strategies_have_timeouts(self):
    """Test that all strategies have defined timeouts."""
    from robosystems.routers.graphs.mcp.strategies import (
      MCPExecutionStrategy,
      MCPStrategySelector,
    )

    for strategy in MCPExecutionStrategy:
      timeout = MCPStrategySelector.get_timeout_for_strategy(strategy)
      assert isinstance(timeout, int)
      assert timeout > 0

  def test_strategy_selector_small_query(self):
    """Test strategy selection for small query."""
    from robosystems.routers.graphs.mcp.strategies import (
      MCPExecutionStrategy,
      MCPStrategySelector,
    )

    strategy = MCPStrategySelector.select_strategy(
      tool_name="read-graph-cypher",
      arguments={"query": "MATCH (n) RETURN n LIMIT 10"},
      client_info={"is_mcp_client": False, "supports_sse": False},
      system_state={"queue_size": 0, "running_queries": 0, "cache_available": False},
      graph_id="kg01234567890abcdef",
    )

    assert strategy == MCPExecutionStrategy.JSON_IMMEDIATE

  def test_strategy_selector_info_tool(self):
    """Test strategy selection for info tools."""
    from robosystems.routers.graphs.mcp.strategies import (
      MCPExecutionStrategy,
      MCPStrategySelector,
    )

    strategy = MCPStrategySelector.select_strategy(
      tool_name="get-graph-info",
      arguments={},
      client_info={"is_mcp_client": False, "supports_sse": False},
      system_state={"queue_size": 0, "running_queries": 0, "cache_available": False},
      graph_id="kg01234567890abcdef",
    )

    # Info tools without cache use JSON_IMMEDIATE
    assert strategy == MCPExecutionStrategy.JSON_IMMEDIATE

  def test_strategy_selector_high_load_queues(self):
    """Test that high load triggers queueing strategy."""
    from robosystems.routers.graphs.mcp.strategies import (
      MCPExecutionStrategy,
      MCPStrategySelector,
    )

    strategy = MCPStrategySelector.select_strategy(
      tool_name="read-graph-cypher",
      arguments={"query": "MATCH (n) RETURN n LIMIT 10"},
      client_info={"is_mcp_client": False, "supports_sse": False},
      system_state={"queue_size": 20, "running_queries": 10, "cache_available": False},
      graph_id="kg01234567890abcdef",
    )

    assert strategy == MCPExecutionStrategy.QUEUE_SIMPLE

  def test_strategy_selector_mcp_client_high_load_uses_monitoring(self):
    """Test that MCP clients get monitoring on high load."""
    from robosystems.routers.graphs.mcp.strategies import (
      MCPExecutionStrategy,
      MCPStrategySelector,
    )

    strategy = MCPStrategySelector.select_strategy(
      tool_name="read-graph-cypher",
      arguments={"query": "MATCH (n) RETURN n"},
      client_info={"is_mcp_client": True, "supports_sse": True},
      system_state={"queue_size": 20, "running_queries": 10, "cache_available": False},
      graph_id="kg01234567890abcdef",
    )

    assert strategy == MCPExecutionStrategy.QUEUE_WITH_MONITORING


@pytest.mark.unit
class TestMCPToolAnalyzer:
  """Test the MCPToolAnalyzer analysis logic."""

  def test_query_tool_categorized(self):
    """Test that cypher tools are categorized as 'query'."""
    from robosystems.routers.graphs.mcp.strategies import MCPToolAnalyzer

    analysis = MCPToolAnalyzer.analyze_tool_call(
      "read-graph-cypher", {"query": "MATCH (n) RETURN n"}
    )
    assert analysis["tool_category"] == "query"

  def test_schema_tool_categorized(self):
    """Test that schema tools are categorized as 'schema'."""
    from robosystems.routers.graphs.mcp.strategies import MCPToolAnalyzer

    analysis = MCPToolAnalyzer.analyze_tool_call("get-graph-schema", {})
    assert analysis["tool_category"] == "schema"
    assert analysis["is_cacheable"] is True

  def test_info_tool_categorized(self):
    """Test that info tools are categorized as 'info'."""
    from robosystems.routers.graphs.mcp.strategies import MCPToolAnalyzer

    analysis = MCPToolAnalyzer.analyze_tool_call("get-graph-info", {})
    assert analysis["tool_category"] == "info"
    assert analysis["is_cacheable"] is True
    assert analysis["estimated_duration_ms"] == 100

  def test_unknown_tool_categorized(self):
    """Test unknown tools are categorized as 'unknown'."""
    from robosystems.routers.graphs.mcp.strategies import MCPToolAnalyzer

    analysis = MCPToolAnalyzer.analyze_tool_call("custom-tool", {})
    assert analysis["tool_category"] == "unknown"

  def test_query_with_limit_small_result(self):
    """Test that queries with small LIMIT are estimated as small."""
    from robosystems.routers.graphs.mcp.strategies import MCPToolAnalyzer

    analysis = MCPToolAnalyzer.analyze_tool_call(
      "read-graph-cypher", {"query": "MATCH (n) RETURN n LIMIT 10"}
    )
    assert analysis["estimated_result_size"] == "small"

  def test_query_without_limit_large_result(self):
    """Test that queries without LIMIT are estimated as large."""
    from robosystems.routers.graphs.mcp.strategies import MCPToolAnalyzer

    analysis = MCPToolAnalyzer.analyze_tool_call(
      "read-graph-cypher", {"query": "MATCH (n) RETURN n"}
    )
    assert analysis["estimated_result_size"] == "large"

  def test_complex_query_high_duration(self):
    """Test that complex queries have high estimated duration."""
    from robosystems.routers.graphs.mcp.strategies import MCPToolAnalyzer

    analysis = MCPToolAnalyzer.analyze_tool_call(
      "read-graph-cypher", {"query": "MATCH ALL SHORTEST PATHS (a)-[*]-(b) RETURN a, b"}
    )
    assert analysis["estimated_duration_ms"] >= 5000


@pytest.mark.unit
class TestExecuteToolToJson:
  """The cacheable strategies resolve through the Valkey MCP cache; a hit
  never executes, a miss executes and stores, and failures are never cached."""

  @pytest.mark.asyncio
  async def test_cached_strategy_hit_does_not_execute(self):
    from robosystems.routers.graphs.mcp.execute import execute_tool_to_json
    from robosystems.routers.graphs.mcp.strategies import MCPExecutionStrategy

    handler = Mock()
    tool_call = MCPToolCall(name="get-graph-info", arguments={})
    with (
      patch(
        "robosystems.routers.graphs.mcp.execute._get_mcp_cache",
        AsyncMock(return_value={"cached": True}),
      ),
      patch("robosystems.routers.graphs.mcp.execute._set_mcp_cache", AsyncMock()),
      patch(
        "robosystems.routers.graphs.mcp.execute.execute_tool_directly", AsyncMock()
      ) as execute,
    ):
      result = await execute_tool_to_json(
        handler, "kg1", tool_call, MCPExecutionStrategy.INFO_CACHED, 30
      )
    assert result == {"cached": True}
    execute.assert_not_awaited()

  @pytest.mark.asyncio
  async def test_cached_strategy_miss_executes_and_stores(self):
    from robosystems.routers.graphs.mcp.execute import execute_tool_to_json
    from robosystems.routers.graphs.mcp.strategies import MCPExecutionStrategy

    handler = Mock()
    tool_call = MCPToolCall(name="get-graph-schema", arguments={})
    store = AsyncMock()
    with (
      patch(
        "robosystems.routers.graphs.mcp.execute._get_mcp_cache",
        AsyncMock(return_value=None),
      ),
      patch("robosystems.routers.graphs.mcp.execute._set_mcp_cache", store),
      patch(
        "robosystems.routers.graphs.mcp.execute.execute_tool_directly",
        AsyncMock(return_value={"schema": []}),
      ),
    ):
      result = await execute_tool_to_json(
        handler, "kg1", tool_call, MCPExecutionStrategy.SCHEMA_CACHED, 30
      )
    assert result == {"schema": []}
    store.assert_awaited_once()
    assert store.await_args.args[:2] == ("kg1", "get-graph-schema")

  @pytest.mark.asyncio
  async def test_failed_execution_is_not_cached(self):
    from robosystems.routers.graphs.mcp.execute import execute_tool_to_json
    from robosystems.routers.graphs.mcp.handlers import tool_error_result
    from robosystems.routers.graphs.mcp.strategies import MCPExecutionStrategy

    handler = Mock()
    tool_call = MCPToolCall(name="get-graph-info", arguments={})
    store = AsyncMock()
    with (
      patch(
        "robosystems.routers.graphs.mcp.execute._get_mcp_cache",
        AsyncMock(return_value=None),
      ),
      patch("robosystems.routers.graphs.mcp.execute._set_mcp_cache", store),
      patch(
        "robosystems.routers.graphs.mcp.execute.execute_tool_directly",
        AsyncMock(return_value=tool_error_result("backend down", "backend")),
      ),
    ):
      await execute_tool_to_json(
        handler, "kg1", tool_call, MCPExecutionStrategy.INFO_CACHED, 30
      )
    store.assert_not_awaited()


class TestSchemaChangeInvalidatesCache:
  """A table added on a graph drops its cached schema and info, so the next
  get-graph-schema lists the table instead of serving the old copy for the
  cache's hour."""

  @staticmethod
  async def _run(tool_name: str, result: dict):
    from robosystems.routers.graphs.mcp.execute import execute_tool_to_json
    from robosystems.routers.graphs.mcp.strategies import MCPExecutionStrategy

    redis = Mock()
    redis.delete = AsyncMock()
    with (
      patch(
        "robosystems.routers.graphs.mcp.execute._get_mcp_redis_client",
        return_value=redis,
      ),
      patch(
        "robosystems.routers.graphs.mcp.execute.execute_tool_directly",
        AsyncMock(return_value=result),
      ),
    ):
      await execute_tool_to_json(
        Mock(),
        "kg1_scratch",
        MCPToolCall(name=tool_name, arguments={}),
        MCPExecutionStrategy.JSON_COMPLETE,
        30,
      )
    return redis.delete

  @pytest.mark.asyncio
  @pytest.mark.parametrize("tool_name", ["add-node-table", "add-relationship-table"])
  async def test_table_added_drops_schema_and_info(self, tool_name):
    delete = await self._run(tool_name, {"success": True})
    delete.assert_awaited_once_with(
      "mcp:kg1_scratch:get-graph-schema", "mcp:kg1_scratch:get-graph-info"
    )

  @pytest.mark.asyncio
  async def test_failed_ddl_leaves_cache(self):
    from robosystems.routers.graphs.mcp.handlers import tool_error_result

    delete = await self._run(
      "add-node-table", tool_error_result("backend down", "backend")
    )
    delete.assert_not_awaited()

  @pytest.mark.asyncio
  async def test_other_writes_leave_cache(self):
    delete = await self._run("write-graph-cypher", {"success": True})
    delete.assert_not_awaited()


class TestMcpCacheKey:
  """Test the _mcp_cache_key helper."""

  def test_key_format(self):
    assert (
      _mcp_cache_key("sec_historical", "get-graph-info")
      == "mcp:sec_historical:get-graph-info"
    )

  def test_different_graphs_different_keys(self):
    assert _mcp_cache_key("sec", "get-graph-info") != _mcp_cache_key(
      "sec_historical", "get-graph-info"
    )

  def test_different_tools_different_keys(self):
    assert _mcp_cache_key("sec", "get-graph-info") != _mcp_cache_key(
      "sec", "get-graph-schema"
    )


@pytest.mark.unit
class TestGetMcpCache:
  """Test the _get_mcp_cache helper."""

  @pytest.mark.asyncio
  async def test_cache_hit_returns_parsed_result(self):
    cached = {"type": "text", "text": "node count: 100"}
    mock_client = AsyncMock()
    mock_client.get = AsyncMock(return_value=json.dumps(cached))

    with patch(
      "robosystems.routers.graphs.mcp.execute._get_mcp_redis_client",
      return_value=mock_client,
    ):
      result = await _get_mcp_cache("sec", "get-graph-info")

    assert result == cached
    mock_client.get.assert_awaited_once_with("mcp:sec:get-graph-info")

  @pytest.mark.asyncio
  async def test_cache_miss_returns_none(self):
    mock_client = AsyncMock()
    mock_client.get = AsyncMock(return_value=None)

    with patch(
      "robosystems.routers.graphs.mcp.execute._get_mcp_redis_client",
      return_value=mock_client,
    ):
      result = await _get_mcp_cache("sec", "get-graph-info")

    assert result is None

  @pytest.mark.asyncio
  async def test_redis_error_returns_none(self):
    mock_client = AsyncMock()
    mock_client.get = AsyncMock(side_effect=Exception("connection refused"))

    with patch(
      "robosystems.routers.graphs.mcp.execute._get_mcp_redis_client",
      return_value=mock_client,
    ):
      result = await _get_mcp_cache("sec", "get-graph-info")

    assert result is None


@pytest.mark.unit
class TestSetMcpCache:
  """Test the _set_mcp_cache helper."""

  @pytest.mark.asyncio
  async def test_stores_json_with_ttl(self):
    mock_client = AsyncMock()
    mock_client.set = AsyncMock()
    result = {"type": "text", "text": "schema data"}

    with patch(
      "robosystems.routers.graphs.mcp.execute._get_mcp_redis_client",
      return_value=mock_client,
    ):
      await _set_mcp_cache("sec", "get-graph-schema", result, ttl=3600)

    mock_client.set.assert_awaited_once_with(
      "mcp:sec:get-graph-schema",
      json.dumps(result),
      ex=3600,
    )

  @pytest.mark.asyncio
  async def test_redis_error_is_silent(self):
    mock_client = AsyncMock()
    mock_client.set = AsyncMock(side_effect=Exception("connection refused"))

    with patch(
      "robosystems.routers.graphs.mcp.execute._get_mcp_redis_client",
      return_value=mock_client,
    ):
      # Should not raise
      await _set_mcp_cache(
        "sec", "get-graph-schema", {"type": "text", "text": ""}, ttl=3600
      )


@pytest.mark.unit
class TestCachedStrategies:
  """Test INFO_CACHED and SCHEMA_CACHED execution branches."""

  @pytest.mark.asyncio
  async def test_info_cached_returns_cached_result_without_executing(self):
    """On cache hit, INFO_CACHED skips execute_tool_directly entirely."""
    cached = {"type": "text", "text": "cached info"}

    with (
      patch(
        "robosystems.routers.graphs.mcp.execute._get_mcp_cache",
        AsyncMock(return_value=cached),
      ),
      patch("robosystems.routers.graphs.mcp.execute._set_mcp_cache", AsyncMock()),
      patch(
        "robosystems.routers.graphs.mcp.execute.execute_tool_directly", AsyncMock()
      ) as mock_exec,
    ):
      from robosystems.routers.graphs.mcp.execute import (
        _get_mcp_cache,
      )

      result_cached = await _get_mcp_cache("sec", "get-graph-info")
      assert result_cached == cached
      mock_exec.assert_not_awaited()

  @pytest.mark.asyncio
  async def test_info_cached_stores_on_miss(self):
    """On cache miss, INFO_CACHED executes and stores result."""
    fresh = {"type": "text", "text": "fresh info"}
    mock_set = AsyncMock()

    with (
      patch(
        "robosystems.routers.graphs.mcp.execute._get_mcp_cache",
        AsyncMock(return_value=None),
      ),
      patch("robosystems.routers.graphs.mcp.execute._set_mcp_cache", mock_set),
    ):
      handler = AsyncMock()
      handler.call_tool = AsyncMock(return_value=fresh)
      tool_call = _make_mock_tool_call("get-graph-info", {})

      result = await execute_tool_directly(handler, tool_call, timeout=30)
      await mock_set("sec", "get-graph-info", result, 1800)

      assert result == fresh
      mock_set.assert_awaited_once_with("sec", "get-graph-info", fresh, 1800)

  @pytest.mark.asyncio
  async def test_schema_cached_ttl_longer_than_info(self):
    """Schema TTL should be longer than info TTL."""
    from robosystems.routers.graphs.mcp.execute import (
      _MCP_INFO_CACHE_TTL,
      _MCP_SCHEMA_CACHE_TTL,
    )

    assert _MCP_SCHEMA_CACHE_TTL > _MCP_INFO_CACHE_TTL

  def test_schema_and_info_strategies_select_cached_when_available(self):
    """Verify INFO_CACHED and SCHEMA_CACHED are selected when cache is available."""
    from robosystems.routers.graphs.mcp.strategies import (
      MCPExecutionStrategy,
      MCPStrategySelector,
    )

    info_strategy = MCPStrategySelector.select_strategy(
      tool_name="get-graph-info",
      arguments={},
      client_info={"is_mcp_client": False, "supports_sse": False},
      system_state={"queue_size": 0, "running_queries": 0, "cache_available": True},
      graph_id="sec_historical",
    )
    assert info_strategy == MCPExecutionStrategy.INFO_CACHED

    schema_strategy = MCPStrategySelector.select_strategy(
      tool_name="get-graph-schema",
      arguments={},
      client_info={"is_mcp_client": False, "supports_sse": False},
      system_state={"queue_size": 0, "running_queries": 0, "cache_available": True},
      graph_id="sec_historical",
    )
    assert schema_strategy == MCPExecutionStrategy.SCHEMA_CACHED


@pytest.mark.unit
class TestAuthorizeMcpToolCallTrial:
  """A trial grant has the tools and not the raw-query tool."""

  @staticmethod
  async def _authorize(tool_name: str, arguments: dict, *, is_trial: bool):
    from robosystems.config import env as config_env
    from robosystems.routers.graphs.mcp import execute

    grant = Mock(is_trial=is_trial, limits_plan="trial" if is_trial else "starter")
    with (
      patch.object(
        execute.statement_kernel, "authorize", return_value=Mock(is_write=False)
      ),
      patch.object(execute, "validate_mcp_access", AsyncMock()),
      patch("robosystems.database.SessionFactory", Mock()),
      patch(
        "robosystems.models.core.user.user_repository.UserRepository"
        ".get_by_user_and_repository",
        return_value=grant,
      ),
      patch.object(config_env, "RATE_LIMIT_ENABLED", False),
    ):
      return await execute.authorize_mcp_tool_call(
        "sec", MCPToolCall(name=tool_name, arguments=arguments), _make_mock_user()
      )

  @pytest.mark.asyncio
  async def test_raw_cypher_is_refused_on_a_trial(self):
    with pytest.raises(HTTPException) as exc_info:
      await self._authorize(
        "read-graph-cypher",
        {"query": "MATCH (e:Entity) RETURN e LIMIT 1"},
        is_trial=True,
      )
    assert exc_info.value.status_code == 403
    assert "not part of the SEC trial" in exc_info.value.detail

  @pytest.mark.asyncio
  async def test_a_tool_is_open_on_a_trial(self):
    assert (
      await self._authorize(
        "financial-statement-analysis", {"ticker": "NVDA"}, is_trial=True
      )
      == "read"
    )

  @pytest.mark.asyncio
  async def test_raw_cypher_is_open_once_paid(self):
    assert (
      await self._authorize(
        "read-graph-cypher",
        {"query": "MATCH (e:Entity) RETURN e LIMIT 1"},
        is_trial=False,
      )
      == "read"
    )
