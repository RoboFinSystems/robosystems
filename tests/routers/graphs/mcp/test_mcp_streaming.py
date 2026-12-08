"""Comprehensive unit tests for the MCP streaming module."""

import json
from unittest.mock import AsyncMock

import pytest

from robosystems.middleware.mcp.client import ResultBudget
from robosystems.routers.graphs.mcp.streaming import (
  aggregate_streamed_results,
  stream_cypher_query,
  stream_mcp_tool_execution,
  stream_schema_retrieval,
)


async def _collect_events(async_gen):
  """Helper to collect all events from an async generator."""
  events = []
  async for event in async_gen:
    events.append(event)
  return events


@pytest.mark.unit
class TestStreamMcpToolExecution:
  """Test the stream_mcp_tool_execution router."""

  @pytest.mark.asyncio
  async def test_cypher_tool_routes_to_stream_cypher_query(self):
    """Test that cypher tools route to stream_cypher_query."""
    handler = AsyncMock()
    handler.call_tool = AsyncMock(return_value={"type": "text", "text": "[]"})

    # Use a non-streaming handler (no execute_query_streaming)
    del handler.execute_query_streaming

    events = await _collect_events(
      stream_mcp_tool_execution(
        handler, "read-graph-cypher", {"query": "MATCH (n) RETURN n"}, "json_immediate"
      )
    )

    event_types = [e["event"] for e in events]
    assert "start" in event_types
    assert "complete" in event_types

  @pytest.mark.asyncio
  async def test_schema_tool_routes_to_stream_schema(self):
    """Test that schema tools route to stream_schema_retrieval."""
    handler = AsyncMock()
    handler.call_tool = AsyncMock(return_value={"type": "text", "text": "[]"})

    events = await _collect_events(
      stream_mcp_tool_execution(handler, "get-graph-schema", {}, "json_complete")
    )

    event_types = [e["event"] for e in events]
    assert "start" in event_types
    assert "progress" in event_types
    assert "complete" in event_types

  @pytest.mark.asyncio
  async def test_generic_tool_executes_directly(self):
    """Test that unknown tools execute directly with progress."""
    handler = AsyncMock()
    handler.call_tool = AsyncMock(return_value={"type": "text", "text": "info"})

    events = await _collect_events(
      stream_mcp_tool_execution(handler, "get-graph-info", {}, "json_immediate")
    )

    event_types = [e["event"] for e in events]
    assert "start" in event_types
    assert "progress" in event_types
    assert "result" in event_types
    assert "complete" in event_types

  @pytest.mark.asyncio
  async def test_start_event_has_tool_and_strategy(self):
    """Test that start event contains tool name and strategy."""
    handler = AsyncMock()
    handler.call_tool = AsyncMock(return_value={"data": "test"})

    events = await _collect_events(
      stream_mcp_tool_execution(handler, "get-graph-info", {}, "json_immediate")
    )

    start_event = next(e for e in events if e["event"] == "start")
    assert start_event["data"]["tool"] == "get-graph-info"
    assert start_event["data"]["strategy"] == "json_immediate"

  @pytest.mark.asyncio
  async def test_complete_event_has_execution_time(self):
    """Test that completion event includes execution time."""
    handler = AsyncMock()
    handler.call_tool = AsyncMock(return_value={"data": "test"})

    events = await _collect_events(
      stream_mcp_tool_execution(handler, "get-graph-info", {}, "json_immediate")
    )

    complete_event = next(e for e in events if e["event"] == "complete")
    assert "execution_time_seconds" in complete_event["data"]
    assert complete_event["data"]["tool"] == "get-graph-info"

  @pytest.mark.asyncio
  async def test_timeout_error_yields_error_event(self):
    """Test that TimeoutError produces error event."""
    handler = AsyncMock()
    handler.call_tool = AsyncMock(side_effect=TimeoutError("timed out"))

    events = await _collect_events(
      stream_mcp_tool_execution(handler, "get-graph-info", {}, "json_immediate")
    )

    error_event = next(e for e in events if e["event"] == "error")
    assert "timeout" in error_event["data"]["error"].lower()

  @pytest.mark.asyncio
  async def test_general_exception_yields_error_event(self):
    """Test that general exceptions produce error event."""
    handler = AsyncMock()
    handler.call_tool = AsyncMock(side_effect=RuntimeError("connection lost"))

    events = await _collect_events(
      stream_mcp_tool_execution(handler, "get-graph-info", {}, "json_immediate")
    )

    error_event = next(e for e in events if e["event"] == "error")
    assert error_event["data"]["error"] == "connection lost"
    assert error_event["data"]["error_type"] == "RuntimeError"


@pytest.mark.unit
class TestStreamCypherQuery:
  """Test the stream_cypher_query function."""

  @pytest.mark.asyncio
  async def test_non_streaming_handler_uses_call_tool(self):
    """Test fallback to call_tool when no streaming support."""
    handler = AsyncMock()
    handler.call_tool = AsyncMock(return_value={"text": '[{"id": 1}, {"id": 2}]'})
    del handler.execute_query_streaming

    events = await _collect_events(
      stream_cypher_query(handler, {"query": "MATCH (n) RETURN n"})
    )

    event_types = [e["event"] for e in events]
    assert "progress" in event_types
    assert "query_result" in event_types

  @pytest.mark.asyncio
  async def test_non_streaming_parses_json_result(self):
    """Test that JSON results are parsed from text format."""
    handler = AsyncMock()
    handler.call_tool = AsyncMock(
      return_value={"text": '[{"name": "Alice"}, {"name": "Bob"}]'}
    )
    del handler.execute_query_streaming

    events = await _collect_events(
      stream_cypher_query(handler, {"query": "MATCH (n) RETURN n"})
    )

    result_event = next(e for e in events if e["event"] == "query_result")
    assert result_event["data"]["row_count"] == 2

  @pytest.mark.asyncio
  async def test_non_streaming_handles_json_decode_error(self):
    """Test graceful handling of non-JSON text result."""
    handler = AsyncMock()
    handler.call_tool = AsyncMock(return_value={"text": "Not valid JSON"})
    del handler.execute_query_streaming

    events = await _collect_events(
      stream_cypher_query(handler, {"query": "MATCH (n) RETURN n"})
    )

    result_event = next(e for e in events if e["event"] == "query_result")
    assert result_event["data"]["row_count"] == 0
    assert result_event["data"]["result"] == "Not valid JSON"

  @pytest.mark.asyncio
  async def test_non_streaming_handles_non_dict_result(self):
    """Test handling when result is not a dict with 'text' key."""
    handler = AsyncMock()
    handler.call_tool = AsyncMock(return_value="raw string")
    del handler.execute_query_streaming

    events = await _collect_events(
      stream_cypher_query(handler, {"query": "MATCH (n) RETURN n"})
    )

    result_event = next(e for e in events if e["event"] == "query_result")
    assert result_event["data"]["row_count"] == 0

  @pytest.mark.asyncio
  async def test_streaming_handler_yields_chunks(self):
    """Test streaming handler produces query_chunk events."""
    handler = AsyncMock()

    async def streaming_gen(query, parameters, chunk_size=1000):
      yield {"data": [{"id": 1}, {"id": 2}], "columns": ["id"]}
      yield {"data": [{"id": 3}], "columns": ["id"]}

    handler.execute_query_streaming = streaming_gen

    events = await _collect_events(
      stream_cypher_query(handler, {"query": "MATCH (n) RETURN n"})
    )

    chunk_events = [e for e in events if e["event"] == "query_chunk"]
    assert len(chunk_events) == 2
    assert chunk_events[0]["data"]["rows_in_chunk"] == 2
    assert chunk_events[1]["data"]["rows_in_chunk"] == 1

  @pytest.mark.asyncio
  async def test_streaming_sends_query_complete_summary(self):
    """Test streaming sends final summary event."""
    handler = AsyncMock()

    async def streaming_gen(query, parameters, chunk_size=1000):
      yield {"data": [{"id": 1}], "columns": ["id"]}

    handler.execute_query_streaming = streaming_gen

    events = await _collect_events(
      stream_cypher_query(handler, {"query": "MATCH (n) RETURN n"})
    )

    complete_event = next(e for e in events if e["event"] == "query_complete")
    assert complete_event["data"]["total_rows"] == 1
    assert complete_event["data"]["total_chunks"] == 1
    assert complete_event["data"]["columns"] == ["id"]


@pytest.mark.unit
class TestStreamSchemaRetrieval:
  """Test the stream_schema_retrieval function."""

  @pytest.mark.asyncio
  async def test_list_schema_splits_nodes_and_relationships(self):
    """Test that list-format schema is split into node and relationship events."""
    handler = AsyncMock()
    schema_data = [
      {"label": "Entity", "category": "Node Tables"},
      {"label": "Report", "category": "Node Tables"},
      {"label": "FILED", "category": "Relationship Tables"},
    ]
    handler.call_tool = AsyncMock(return_value={"text": json.dumps(schema_data)})

    events = await _collect_events(
      stream_schema_retrieval(handler, "get-graph-schema", {})
    )

    event_types = [e["event"] for e in events]
    assert "schema_nodes" in event_types
    assert "schema_relationships" in event_types

    nodes_event = next(e for e in events if e["event"] == "schema_nodes")
    assert nodes_event["data"]["node_count"] == 2

    rels_event = next(e for e in events if e["event"] == "schema_relationships")
    assert rels_event["data"]["relationship_count"] == 1

  @pytest.mark.asyncio
  async def test_dict_schema_yields_schema_complete(self):
    """Test that dict-format schema yields schema_complete event."""
    handler = AsyncMock()
    handler.call_tool = AsyncMock(
      return_value={"text": json.dumps({"nodes": ["Entity"], "rels": ["FILED"]})}
    )

    events = await _collect_events(
      stream_schema_retrieval(handler, "get-graph-schema", {})
    )

    event_types = [e["event"] for e in events]
    assert "schema_complete" in event_types

  @pytest.mark.asyncio
  async def test_invalid_json_schema_yields_raw(self):
    """Test that non-JSON schema text yields raw schema."""
    handler = AsyncMock()
    handler.call_tool = AsyncMock(return_value={"text": "not valid json"})

    events = await _collect_events(
      stream_schema_retrieval(handler, "get-graph-schema", {})
    )

    event_types = [e["event"] for e in events]
    assert "schema_complete" in event_types

  @pytest.mark.asyncio
  async def test_non_dict_result_uses_schema_directly(self):
    """Test that non-dict result is used directly."""
    handler = AsyncMock()
    handler.call_tool = AsyncMock(return_value=[{"label": "Test"}])

    events = await _collect_events(
      stream_schema_retrieval(handler, "get-graph-schema", {})
    )

    # Should yield schema_complete since it's not a dict with "text" key
    # but it IS a list, so schema_nodes path
    event_types = [e["event"] for e in events]
    assert "progress" in event_types

  @pytest.mark.asyncio
  async def test_progress_events_emitted(self):
    """Test progress events are emitted during schema retrieval."""
    handler = AsyncMock()
    handler.call_tool = AsyncMock(return_value={"text": "[]"})

    events = await _collect_events(
      stream_schema_retrieval(handler, "get-graph-schema", {})
    )

    progress_events = [e for e in events if e["event"] == "progress"]
    assert len(progress_events) >= 2  # Start and end progress


@pytest.mark.unit
class TestAggregateStreamedResults:
  """Test the aggregate_streamed_results function."""

  def test_aggregates_query_chunks(self):
    """Test aggregation of query_chunk events."""
    events = [
      {"event": "start", "data": {"tool": "read-graph-cypher"}},
      {
        "event": "query_chunk",
        "data": {
          "columns": ["id", "name"],
          "data": [{"id": 1, "name": "Alice"}],
          "chunk_number": 1,
          "rows_in_chunk": 1,
          "total_rows_so_far": 1,
        },
      },
      {
        "event": "query_chunk",
        "data": {
          "data": [{"id": 2, "name": "Bob"}],
          "chunk_number": 2,
          "rows_in_chunk": 1,
          "total_rows_so_far": 2,
        },
      },
      {"event": "complete", "data": {"tool": "read-graph-cypher"}},
    ]

    result = aggregate_streamed_results(events)

    # The direct path's shape: the rows as a JSON array, nothing around them.
    assert result == {
      "type": "text",
      "text": json.dumps(
        [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}], indent=2
      ),
    }

  def test_carries_the_closing_notices_beside_the_rows(self):
    truncation = {"truncated": True, "row_cap": 1, "row_count": 1, "message": "m"}
    freshness = {"stale": True}
    events = [
      {"event": "start", "data": {"tool": "read-graph-cypher"}},
      {"event": "query_chunk", "data": {"data": [{"id": 1}]}},
      {
        "event": "query_complete",
        "data": {
          "total_rows": 1,
          "truncation": truncation,
          "graph_freshness": freshness,
        },
      },
    ]

    result = aggregate_streamed_results(events)

    assert json.loads(result["text"]) == [{"id": 1}]
    assert result["truncation"] == truncation
    assert result["graph_freshness"] == freshness

  def test_fallback_query_result_returns_the_handler_result(self):
    tool_result = {"type": "text", "text": "[]"}
    events = [
      {"event": "start", "data": {"tool": "read-graph-cypher"}},
      {
        "event": "query_result",
        "data": {"result": [], "row_count": 0, "tool_result": tool_result},
      },
    ]

    assert aggregate_streamed_results(events) == tool_result

  def test_aggregates_schema_parts(self):
    """Test aggregation of schema_nodes and schema_relationships events."""
    events = [
      {"event": "start", "data": {"tool": "get-graph-schema"}},
      {
        "event": "schema_nodes",
        "data": {"node_count": 2, "node_tables": [{"label": "A"}, {"label": "B"}]},
      },
      {
        "event": "schema_relationships",
        "data": {"relationship_count": 1, "relationship_tables": [{"label": "REL"}]},
      },
      {"event": "complete", "data": {"tool": "get-graph-schema"}},
    ]

    result = aggregate_streamed_results(events)

    assert result["success"] is True
    assert result["tool"] == "get-graph-schema"
    assert len(result["result"]["node_tables"]) == 2
    assert len(result["result"]["relationship_tables"]) == 1

  def test_returns_error_on_error_event(self):
    """Test that error events produce error result."""
    events = [
      {"event": "start", "data": {"tool": "read-graph-cypher"}},
      {
        "event": "error",
        "data": {"error": "Execution failed", "tool": "read-graph-cypher"},
      },
    ]

    result = aggregate_streamed_results(events)

    assert result["success"] is False
    assert result["error"] == "Execution failed"

  def test_aggregates_simple_result_event(self):
    """Test aggregation of simple result event (generic tools)."""
    events = [
      {"event": "start", "data": {"tool": "get-graph-info"}},
      {"event": "result", "data": {"result": {"graph_id": "kg123", "nodes": 100}}},
      {"event": "complete", "data": {"tool": "get-graph-info"}},
    ]

    result = aggregate_streamed_results(events)

    assert result["success"] is True
    assert result["tool"] == "get-graph-info"
    assert result["result"]["graph_id"] == "kg123"

  def test_no_recognizable_pattern_returns_failure(self):
    """Test that unrecognizable event patterns return failure."""
    events = [
      {"event": "start", "data": {"tool": "unknown-tool"}},
      {"event": "progress", "data": {"message": "doing stuff"}},
      {"event": "complete", "data": {"tool": "unknown-tool"}},
    ]

    result = aggregate_streamed_results(events)

    assert result["success"] is False
    assert "Unable to aggregate" in result["error"]

  def test_empty_events_returns_failure(self):
    """Test that empty events list returns failure."""
    result = aggregate_streamed_results([])

    assert result["success"] is False
    assert result["tool"] is None

  def test_tool_name_extracted_from_start_event(self):
    """Test that tool name is correctly extracted from start event."""
    events = [
      {"event": "start", "data": {"tool": "my-custom-tool"}},
      {"event": "result", "data": {"result": "data"}},
    ]

    result = aggregate_streamed_results(events)

    assert result["tool"] == "my-custom-tool"


@pytest.mark.unit
class TestMarkedErrorPropagation:
  """Handler-marked execution failures must surface as error events, so the
  aggregated result is a failure — never a success wrapping error prose."""

  @pytest.mark.asyncio
  async def test_generic_tool_marked_error_yields_error_event(self):
    handler = AsyncMock()
    handler.call_tool = AsyncMock(
      return_value={
        "type": "text",
        "text": "Error: operation failed.",
        "is_error": True,
        "error_kind": "backend",
      }
    )

    events = await _collect_events(
      stream_mcp_tool_execution(handler, "get-graph-info", {}, "json_immediate")
    )

    event_types = [e["event"] for e in events]
    assert "error" in event_types
    assert "result" not in event_types
    assert "complete" not in event_types
    error_event = next(e for e in events if e["event"] == "error")
    assert error_event["data"]["error_kind"] == "backend"

  @pytest.mark.asyncio
  async def test_cypher_fallback_marked_error_yields_error_event(self):
    handler = AsyncMock()
    handler.call_tool = AsyncMock(
      return_value={
        "type": "text",
        "text": "Error: tool 'read-graph-cypher' timed out after 60 seconds",
        "is_error": True,
        "error_kind": "timeout",
      }
    )
    del handler.execute_query_streaming

    events = await _collect_events(
      stream_mcp_tool_execution(
        handler, "read-graph-cypher", {"query": "MATCH (n) RETURN n"}, "json_immediate"
      )
    )

    event_types = [e["event"] for e in events]
    assert "error" in event_types
    assert "query_result" not in event_types

  @pytest.mark.asyncio
  async def test_schema_marked_error_yields_error_event(self):
    handler = AsyncMock()
    handler.call_tool = AsyncMock(
      return_value={
        "type": "text",
        "text": "backend down",
        "is_error": True,
        "error_kind": "backend",
      }
    )

    events = await _collect_events(
      stream_mcp_tool_execution(handler, "get-graph-schema", {}, "json_complete")
    )

    event_types = [e["event"] for e in events]
    assert "error" in event_types
    assert "schema_nodes" not in event_types

  def test_aggregation_preserves_error_kind(self):
    events = [
      {"event": "start", "data": {"tool": "get-graph-info"}},
      {
        "event": "error",
        "data": {"tool": "get-graph-info", "error": "boom", "error_kind": "timeout"},
      },
    ]

    result = aggregate_streamed_results(events)

    assert result["success"] is False
    assert result["error"] == "boom"
    assert result["error_kind"] == "timeout"


@pytest.mark.unit
class TestStreamingErrorChunks:
  """A failed backend query arrives as an error chunk from the streaming
  wrapper — it must become an error event, never a successful empty result."""

  def _handler_with_error_chunk(self, error_type):
    async def failing_stream(query, parameters, chunk_size=1000):
      yield {
        "error": "connection lost",
        "error_type": error_type,
        "chunk_index": 0,
        "is_last_chunk": True,
        "row_count": 0,
      }

    handler = AsyncMock()
    handler.execute_query_streaming = failing_stream
    return handler

  @pytest.mark.asyncio
  async def test_error_chunk_yields_error_event_not_completion(self):
    handler = self._handler_with_error_chunk("GraphAPIError")

    events = await _collect_events(
      stream_cypher_query(handler, {"query": "MATCH (n) RETURN n"}, 100)
    )

    event_types = [e["event"] for e in events]
    assert "error" in event_types
    assert "query_complete" not in event_types
    assert "query_chunk" not in event_types
    error_event = next(e for e in events if e["event"] == "error")
    assert error_event["data"]["error"] == "connection lost"
    assert error_event["data"]["error_kind"] == "backend"

  @pytest.mark.asyncio
  async def test_timeout_error_type_maps_to_timeout_kind(self):
    handler = self._handler_with_error_chunk("GraphQueryTimeoutError")

    events = await _collect_events(
      stream_cypher_query(handler, {"query": "MATCH (n) RETURN n"}, 100)
    )

    error_event = next(e for e in events if e["event"] == "error")
    assert error_event["data"]["error_kind"] == "timeout"

  @pytest.mark.asyncio
  async def test_error_chunk_aggregates_to_failure_end_to_end(self):
    handler = self._handler_with_error_chunk("GraphAPIError")

    events = await _collect_events(
      stream_mcp_tool_execution(
        handler, "read-graph-cypher", {"query": "MATCH (n) RETURN n"}, "sse_streaming"
      )
    )

    result = aggregate_streamed_results(events)
    assert result["success"] is False
    assert result["error"] == "connection lost"
    assert result["error_kind"] == "backend"

  @pytest.mark.asyncio
  async def test_rows_before_error_chunk_still_fail(self):
    async def partial_then_error(query, parameters, chunk_size=1000):
      yield {"chunk_index": 0, "data": [{"n": 1}], "columns": ["n"]}
      yield {"error": "engine died mid-stream", "error_type": "GraphAPIError"}

    handler = AsyncMock()
    handler.execute_query_streaming = partial_then_error

    events = await _collect_events(
      stream_mcp_tool_execution(
        handler, "read-graph-cypher", {"query": "MATCH (n) RETURN n"}, "sse_streaming"
      )
    )

    result = aggregate_streamed_results(events)
    assert result["success"] is False
    assert result["error"] == "engine died mid-stream"


@pytest.mark.unit
class TestStreamingReadGuard:
  """The streaming strategy runs the same read-only guard as the direct path."""

  def _handler(self):
    from types import SimpleNamespace

    from robosystems.routers.graphs.mcp.handlers import MCPHandler

    async def _noop():
      return None

    async def _stream(query, params, chunk_size=1000):
      yield {"data": [], "columns": []}

    repository = SimpleNamespace(execute_query_streaming=_stream)
    graph_client = SimpleNamespace(
      prepare_read_query=lambda q: q + " LIMIT 1000",
      result_budget=lambda original, prepared: ResultBudget(
        max_rows=1000, max_size_mb=10, cap_rewrote_query=original != prepared
      ),
    )
    fake = SimpleNamespace(
      _ensure_not_closed=lambda: None,
      _ensure_initialized=_noop,
      graph_id="kg123_dev",
      graph_client=graph_client,
      repository=repository,
      mcp_tools=None,
    )
    fake._query_chunks = MCPHandler._query_chunks.__get__(fake)
    fake.execute_query_streaming = MCPHandler.execute_query_streaming.__get__(fake)
    return fake

  @pytest.mark.asyncio
  async def test_write_statement_is_refused_as_constraint(self):
    events = await _collect_events(
      stream_cypher_query(self._handler(), {"query": "MATCH (n) SET n.x = 1 RETURN n"})
    )
    assert events[-1]["event"] == "error"
    assert events[-1]["data"]["error_kind"] == "constraint"

  @pytest.mark.asyncio
  async def test_read_statement_streams(self):
    events = await _collect_events(
      stream_cypher_query(self._handler(), {"query": "MATCH (n) RETURN n"})
    )
    assert all(e["event"] != "error" for e in events)


@pytest.mark.asyncio
async def test_streamed_cypher_rows_mask_tax_ids_on_a_tenant_graph():
  from unittest.mock import Mock

  async def _rows(*_args, **_kwargs):
    yield {"columns": ["e.tax_id"], "data": [{"e.tax_id": "123-45-6789"}]}

  handler = Mock()
  handler.graph_id = "kg1"
  handler.execute_query_streaming = _rows

  events = [
    e
    async for e in stream_cypher_query(handler, {"query": "MATCH (e) RETURN e.tax_id"})
  ]
  chunk = next(e for e in events if e["event"] == "query_chunk")
  assert chunk["data"]["data"] == [{"e.tax_id": "***6789"}]


def _cypher_handler(available: int):
  """An MCPHandler over a real GraphMCPClient and CypherTool, reading a graph
  that holds ``available`` rows and honours the statement's literal LIMIT, the
  same way on the direct path and the streaming one."""
  import asyncio
  import re
  from types import SimpleNamespace
  from unittest.mock import patch

  from robosystems.middleware.mcp.client import GraphMCPClient
  from robosystems.middleware.mcp.tools.cypher_tool import CypherTool
  from robosystems.routers.graphs.mcp.handlers import MCPHandler

  def rows_for(cypher: str) -> list[dict[str, int]]:
    limit = re.search(r"LIMIT\s+(\d+)\s*$", cypher)
    count = min(available, int(limit.group(1))) if limit else available
    return [{"id": i} for i in range(count)]

  with patch("robosystems.middleware.mcp.client.httpx.AsyncClient"):
    client = GraphMCPClient(api_base_url="http://test:8001", graph_id="kg1")
  client.max_result_rows = 1000
  client.auto_limit_enabled = True
  client.graph_client = AsyncMock()
  client.graph_client.query.side_effect = lambda cypher, graph_id, parameters: {
    "data": rows_for(cypher)
  }

  class _Tools:
    def __init__(self):
      self.cypher = CypherTool(client)

    async def call_tool(self, name, arguments, return_raw=False):
      return await self.cypher.execute(arguments)

    async def stale_graph_notice(self, name):
      return None

  async def _stream(cypher, parameters, chunk_size=1000):
    rows = rows_for(cypher)
    for start in range(0, max(len(rows), 1), chunk_size):
      yield {"data": rows[start : start + chunk_size], "columns": ["id"]}

  handler = MCPHandler.__new__(MCPHandler)
  handler.graph_id = "kg1"
  handler.user = None
  handler._closed = False
  handler._init_lock = asyncio.Lock()
  handler._init_task = None
  handler.graph_client = client
  handler.mcp_tools = _Tools()
  handler.repository = SimpleNamespace(execute_query_streaming=_stream)
  return handler


async def _mcp_result(handler, query, strategy, parameters=None):
  """What an MCP client receives for a read-graph-cypher call on ``strategy``."""
  from robosystems.models.api.graphs.mcp import MCPToolCall
  from robosystems.routers.graphs.mcp.execute import execute_tool_to_json
  from robosystems.routers.graphs.mcp.remote import _to_tool_result

  arguments = {"query": query}
  if parameters:
    arguments["parameters"] = parameters
  call = MCPToolCall(name="read-graph-cypher", arguments=arguments)
  return _to_tool_result(await execute_tool_to_json(handler, "kg1", call, strategy, 30))


def _strategy_for(query):
  from robosystems.routers.graphs.mcp.strategies import MCPStrategySelector

  return MCPStrategySelector.select_strategy(
    "read-graph-cypher", {"query": query}, {"is_mcp_client": True}, {}, "kg1"
  )


@pytest.mark.unit
@pytest.mark.asyncio
class TestCypherResultShape:
  """read-graph-cypher answers in one shape on every path: a query's LIMIT
  picks the execution strategy, and must not change what the caller parses."""

  async def test_no_limit_and_limit_5_return_the_same_shape(self):
    from robosystems.routers.graphs.mcp.strategies import MCPExecutionStrategy

    handler = _cypher_handler(available=3)
    unbounded = "MATCH (n) RETURN n.id AS id"
    bounded = "MATCH (n) RETURN n.id AS id LIMIT 5"
    # Both strategies are exercised, not one path twice.
    assert _strategy_for(unbounded) == MCPExecutionStrategy.STREAM_AGGREGATED
    assert _strategy_for(bounded) == MCPExecutionStrategy.JSON_IMMEDIATE

    streamed = await _mcp_result(handler, unbounded, _strategy_for(unbounded))
    direct = await _mcp_result(handler, bounded, _strategy_for(bounded))

    rows = [{"id": 0}, {"id": 1}, {"id": 2}]
    expected = {
      "content": [{"type": "text", "text": json.dumps(rows, indent=2)}],
      "isError": False,
    }
    assert streamed == expected
    assert direct == expected

  async def test_capped_stream_reports_truncation_beside_the_rows(self):
    from robosystems.routers.graphs.mcp.strategies import MCPExecutionStrategy

    handler = _cypher_handler(available=1500)

    result = await _mcp_result(
      handler, "MATCH (n) RETURN n.id AS id", MCPExecutionStrategy.STREAM_AGGREGATED
    )

    # The notice comes first, so a client that clips joined blocks keeps it.
    notice = json.loads(result["content"][0]["text"])["truncation"]
    rows = json.loads(result["content"][1]["text"])
    assert rows == [{"id": i} for i in range(1000)]
    assert notice["truncated"] is True
    assert notice["row_cap"] == 1000
    assert notice["row_count"] == 1000
    assert len(result["content"]) == 2

  async def test_direct_and_streamed_truncation_are_identical(self):
    from robosystems.routers.graphs.mcp.strategies import MCPExecutionStrategy

    handler = _cypher_handler(available=1500)
    query = "MATCH (n) RETURN n.id AS id"

    direct = await _mcp_result(handler, query, MCPExecutionStrategy.JSON_COMPLETE)
    streamed = await _mcp_result(handler, query, MCPExecutionStrategy.STREAM_AGGREGATED)

    assert direct == streamed
    rows = json.loads(direct["content"][1]["text"])
    assert len(rows) == 1000
    assert all(set(row) == {"id"} for row in rows)

  async def test_a_parameter_limit_past_the_cap_is_cut_on_the_stream(self):
    """The text cap cannot read ``LIMIT $n``; the streamed rows stop at the
    cap anyway, and say so, as the direct path's do."""
    from robosystems.routers.graphs.mcp.strategies import MCPExecutionStrategy

    handler = _cypher_handler(available=1500)
    query = "MATCH (n) RETURN n.id AS id LIMIT $n"

    streamed = await _mcp_result(
      handler, query, MCPExecutionStrategy.STREAM_AGGREGATED, {"n": 5000}
    )
    direct = await _mcp_result(
      handler, query, MCPExecutionStrategy.JSON_COMPLETE, {"n": 5000}
    )

    assert streamed == direct
    notice = json.loads(streamed["content"][0]["text"])["truncation"]
    assert notice["truncated"] is True
    assert len(json.loads(streamed["content"][1]["text"])) == 1000

  async def test_the_callers_own_limit_at_the_cap_is_not_truncation(self):
    from robosystems.routers.graphs.mcp.strategies import MCPExecutionStrategy

    handler = _cypher_handler(available=1500)
    query = "MATCH (n) RETURN n.id AS id LIMIT 1000"

    for strategy in (
      MCPExecutionStrategy.JSON_COMPLETE,
      MCPExecutionStrategy.STREAM_AGGREGATED,
    ):
      result = await _mcp_result(handler, query, strategy)
      assert len(result["content"]) == 1
      assert len(json.loads(result["content"][0]["text"])) == 1000


@pytest.mark.unit
@pytest.mark.asyncio
class TestStreamingTruncationSignals:
  """Every cut the streamed rows suffered reaches the closing notice."""

  def _handler(self, *, stream=None, tools=None, auto_limit=True):
    from types import SimpleNamespace

    from robosystems.routers.graphs.mcp.handlers import MCPHandler

    async def _noop():
      return None

    graph_client = SimpleNamespace(
      prepare_read_query=lambda q: q,
      result_budget=lambda original, prepared: ResultBudget(
        max_rows=1000 if auto_limit else None,
        max_size_mb=10,
        cap_rewrote_query=original != prepared,
      ),
    )
    fake = SimpleNamespace(
      _ensure_not_closed=lambda: None,
      _ensure_initialized=_noop,
      graph_id="kg1",
      graph_client=graph_client,
      repository=SimpleNamespace(execute_query_streaming=stream)
      if stream
      else SimpleNamespace(),
      mcp_tools=tools,
    )
    fake._query_chunks = MCPHandler._query_chunks.__get__(fake)
    fake.execute_query_streaming = MCPHandler.execute_query_streaming.__get__(fake)
    return fake

  async def test_the_engines_streaming_cut_is_reported(self):
    async def _stream(query, params, chunk_size=1000):
      yield {"data": [{"i": 1}], "columns": ["i"]}
      yield {
        "data": [{"i": 2}],
        "columns": [],
        "is_last_chunk": True,
        "truncated": True,
        "total_rows_sent": 2,
      }

    handler = self._handler(stream=_stream, auto_limit=False)
    events = await _collect_events(
      stream_cypher_query(handler, {"query": "MATCH (n) RETURN n.i AS i"})
    )

    result = aggregate_streamed_results(events)
    assert json.loads(result["text"]) == [{"i": 1}, {"i": 2}]
    assert result["truncation"]["engine_row_limit"] == 2

  async def test_the_fallback_carries_the_tools_own_truncation(self):
    from robosystems.middleware.mcp.client import QueryRows

    rows = QueryRows([{"i": 1}])
    rows.truncation = {
      "truncated": True,
      "size_limit_mb": 5,
      "row_count": 1,
      "message": "m",
    }
    tools = AsyncMock()
    tools.call_tool = AsyncMock(return_value=rows)
    tools.stale_graph_notice = AsyncMock(return_value=None)

    handler = self._handler(tools=tools)
    events = await _collect_events(
      stream_cypher_query(handler, {"query": "MATCH (n) RETURN n.i AS i"})
    )

    result = aggregate_streamed_results(events)
    assert json.loads(result["text"]) == [{"i": 1}]
    assert result["truncation"]["size_limit_mb"] == 5
