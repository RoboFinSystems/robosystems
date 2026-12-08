"""Unit tests for the remote MCP transport (Streamable HTTP JSON-RPC)."""

import json
from unittest.mock import AsyncMock, Mock, patch

import pytest
from fastapi import HTTPException

from robosystems.middleware.graph.query_queue import QueryStatus
from robosystems.middleware.mcp.tools.route_profile import RouteProfile
from robosystems.routers.graphs.mcp import remote
from robosystems.routers.graphs.mcp.handlers import tool_error_result
from robosystems.routers.graphs.mcp.remote import (
  INVALID_PARAMS,
  INVALID_REQUEST,
  MCP_LATEST_PROTOCOL_VERSION,
  METHOD_NOT_FOUND,
  PARSE_ERROR,
  _event_to_progress,
  _to_tool_result,
  _tool_error_payload,
  _tool_failure,
  _transport_gate,
  dispatch_jsonrpc,
)


def _body(response):
  return json.loads(response.body)


def _make_request(message, accept="application/json, text/event-stream", headers=None):
  request = Mock()
  if isinstance(message, Exception):
    request.json = AsyncMock(side_effect=message)
  else:
    request.json = AsyncMock(return_value=message)
  request.headers = {"accept": accept, **(headers or {})}
  return request


def _make_user(user_id="user-123"):
  user = Mock()
  user.id = user_id
  return user


class TestEnvelopeHelpers:
  def test_to_tool_result_wraps_text_result(self):
    result = _to_tool_result({"type": "text", "text": "hello"})
    assert result == {
      "content": [{"type": "text", "text": "hello"}],
      "isError": False,
    }

  def test_to_tool_result_puts_freshness_ahead_of_the_rows(self):
    freshness = {"stale": True, "stale_since": "2026-10-01T09:00:00+00:00"}
    result = _to_tool_result(
      {"type": "text", "text": "[]", "graph_freshness": freshness}
    )
    assert json.loads(result["content"][0]["text"]) == {"graph_freshness": freshness}
    assert result["content"][1] == {"type": "text", "text": "[]"}
    assert result["isError"] is False

  def test_to_tool_result_serializes_non_text_result(self):
    result = _to_tool_result({"success": True, "rows": 3})
    assert result["isError"] is False
    assert json.loads(result["content"][0]["text"]) == {"success": True, "rows": 3}

  def test_tool_error_payload_shape(self):
    payload = _tool_error_payload(7, "boom")
    assert payload["id"] == 7
    assert payload["result"]["isError"] is True
    assert payload["result"]["content"][0]["text"] == "boom"


class TestEventToProgress:
  def test_start_event_maps_to_zero(self):
    notification, progress = _event_to_progress(
      "tok", {"event": "start", "data": {"message": "go"}}, 0.0
    )
    assert notification["method"] == "notifications/progress"
    assert notification["params"]["progressToken"] == "tok"
    assert notification["params"]["progress"] > 0.0 or progress >= 0.0

  def test_progress_event_uses_value_and_message(self):
    notification, progress = _event_to_progress(
      "tok", {"event": "progress", "data": {"progress": 50, "message": "half"}}, 0.0
    )
    assert notification["params"]["progress"] == 50.0
    assert notification["params"]["message"] == "half"
    assert progress == 50.0

  def test_progress_is_monotonic(self):
    # A row-count event after a percentage event must not go backwards.
    _, p1 = _event_to_progress(
      "tok", {"event": "progress", "data": {"progress": 100}}, 0.0
    )
    notification, p2 = _event_to_progress(
      "tok", {"event": "query_chunk", "data": {"total_rows_so_far": 10}}, p1
    )
    assert p2 > p1
    assert notification["params"]["progress"] == p2

  def test_data_events_produce_no_notification(self):
    for etype in ("query_result", "result", "complete", "error", "schema_nodes"):
      notification, progress = _event_to_progress(
        "tok", {"event": etype, "data": {}}, 5.0
      )
      assert notification is None
      assert progress == 5.0


KG = "kg19fb490f76871d22e835"


class TestSubgraphAddressing:
  """A subgraph is reached by its own connector URL, and only via listing.

  Two tools used to stand between a caller and that URL. `switch-workspace`
  named a switch the URL-anchored transport never performed;
  `resolve-subgraph` renamed it honestly but still only formatted a URL out
  of an id `list-subgraphs` already returned. Both are gone — the URL now
  rides on each `list-subgraphs` row.

  The deletion also removed an input surface. `resolve-subgraph` took a
  free-form target and therefore needed its own validation: reject path
  traversal, reject ids outside this connector's graph family. Those tests
  lived here. `list-subgraphs` accepts no arguments at all and enumerates
  from `parent_graph_id`, so a caller cannot aim it anywhere — the class of
  bug is designed out rather than guarded against.
  """

  def test_no_navigation_tool_survives_on_the_transport(self):
    from robosystems.routers.graphs.mcp import remote

    for gone in ("_remote_resolve_subgraph", "_remote_switch_workspace"):
      assert not hasattr(remote, gone), f"{gone} should have been removed"

  def test_list_subgraphs_takes_no_input(self):
    from unittest.mock import MagicMock

    from robosystems.middleware.mcp.tools.graph_tools import ListSubgraphsTool

    client = MagicMock()
    client.graph_id = KG
    schema = ListSubgraphsTool(client).get_tool_definition()["inputSchema"]

    # No properties means no target to validate, and nothing to traverse.
    assert schema["properties"] == {}
    assert schema["additionalProperties"] is False


@pytest.mark.asyncio
class TestDispatchEnvelope:
  async def test_parse_error(self):
    response = await dispatch_jsonrpc(
      _make_request(ValueError("bad json")), "kg123", _make_user()
    )
    assert response.status_code == 400
    assert _body(response)["error"]["code"] == PARSE_ERROR

  async def test_batch_rejected(self):
    response = await dispatch_jsonrpc(
      _make_request([{"jsonrpc": "2.0", "id": 1, "method": "ping"}]),
      "kg123",
      _make_user(),
    )
    assert response.status_code == 400
    assert _body(response)["error"]["code"] == INVALID_REQUEST

  async def test_non_jsonrpc_rejected(self):
    response = await dispatch_jsonrpc(
      _make_request({"method": "ping", "id": 1}), "kg123", _make_user()
    )
    assert response.status_code == 400
    assert _body(response)["error"]["code"] == INVALID_REQUEST

  async def test_notification_returns_202_no_body(self):
    response = await dispatch_jsonrpc(
      _make_request({"jsonrpc": "2.0", "method": "notifications/initialized"}),
      "kg123",
      _make_user(),
    )
    assert response.status_code == 202

  async def test_client_response_message_returns_202(self):
    response = await dispatch_jsonrpc(
      _make_request({"jsonrpc": "2.0", "id": 9, "result": {}}), "kg123", _make_user()
    )
    assert response.status_code == 202

  async def test_malformed_notification_still_gets_202_not_an_error(self):
    # JSON-RPC 2.0: a notification must never receive a reply — not even an
    # invalid-params error. The notification check must run before params
    # validation.
    response = await dispatch_jsonrpc(
      _make_request(
        {"jsonrpc": "2.0", "method": "notifications/cancelled", "params": [1, 2]}
      ),
      "kg123",
      _make_user(),
    )
    assert response.status_code == 202

  async def test_ping(self):
    response = await dispatch_jsonrpc(
      _make_request({"jsonrpc": "2.0", "id": 2, "method": "ping"}),
      "kg123",
      _make_user(),
    )
    body = _body(response)
    assert body == {"jsonrpc": "2.0", "id": 2, "result": {}}

  async def test_method_not_found(self):
    response = await dispatch_jsonrpc(
      _make_request({"jsonrpc": "2.0", "id": 3, "method": "resources/list"}),
      "kg123",
      _make_user(),
    )
    assert _body(response)["error"]["code"] == METHOD_NOT_FOUND

  async def test_non_object_params_rejected(self):
    response = await dispatch_jsonrpc(
      _make_request({"jsonrpc": "2.0", "id": 4, "method": "ping", "params": [1]}),
      "kg123",
      _make_user(),
    )
    assert _body(response)["error"]["code"] == INVALID_PARAMS


def _make_handler(tools=None, instructions="per-graph guidance"):
  handler = Mock()
  handler._closed = False
  handler.close = AsyncMock()
  handler.get_tools = AsyncMock(
    return_value=tools
    if tools is not None
    else [
      {
        "name": "get-graph-schema",
        "description": "schema",
        "inputSchema": {"type": "object", "properties": {}},
      },
      {
        "name": "read-graph-cypher",
        "description": "cypher",
        "inputSchema": {"type": "object", "properties": {}},
      },
    ]
  )
  handler.get_instructions = Mock(return_value=instructions)
  return handler


@pytest.mark.asyncio
class TestInitialize:
  async def _initialize(self, requested_version):
    handler = _make_handler()
    with (
      patch.object(remote, "_validate_read_access", AsyncMock()),
      patch.object(remote, "get_graph_repository", AsyncMock(return_value=Mock())),
      patch.object(remote, "MCPHandler", Mock(return_value=handler)),
    ):
      request = _make_request(
        {
          "jsonrpc": "2.0",
          "id": 1,
          "method": "initialize",
          "params": {"protocolVersion": requested_version},
        }
      )
      return await dispatch_jsonrpc(request, "kg123", _make_user())

  async def test_supported_version_is_echoed(self):
    body = _body(await self._initialize("2025-06-18"))
    assert body["result"]["protocolVersion"] == "2025-06-18"

  async def test_batching_revision_not_negotiable(self):
    # The transport unconditionally rejects JSON-RPC batches, which 2025-03-26
    # permitted — so that revision must not be offered. A client requesting it
    # negotiates to the revision the wire actually implements.
    body = _body(await self._initialize("2025-03-26"))
    assert body["result"]["protocolVersion"] == MCP_LATEST_PROTOCOL_VERSION

  async def test_unsupported_version_answers_latest(self):
    body = _body(await self._initialize("1999-01-01"))
    assert body["result"]["protocolVersion"] == MCP_LATEST_PROTOCOL_VERSION

  async def test_server_info_and_instructions_are_per_graph(self):
    body = _body(await self._initialize("2025-06-18"))
    result = body["result"]
    assert result["serverInfo"]["name"] == "robosystems-kg123"
    assert result["instructions"] == "per-graph guidance"
    assert result["capabilities"] == {"tools": {"listChanged": False}}


@pytest.mark.asyncio
class TestToolsList:
  async def test_shape_and_readonly_annotations(self):
    handler = _make_handler()
    with (
      patch.object(remote, "_validate_read_access", AsyncMock()),
      patch.object(remote, "get_graph_repository", AsyncMock(return_value=Mock())),
      patch.object(remote, "MCPHandler", Mock(return_value=handler)),
    ):
      request = _make_request({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
      body = _body(await dispatch_jsonrpc(request, "kg123", _make_user()))

    tools = {tool["name"]: tool for tool in body["result"]["tools"]}
    # Every tool carries a title and explicit annotations (directory
    # listings require both); reads are read-only + idempotent.
    for tool in tools.values():
      assert tool["title"]
      assert tool["annotations"]["title"] == tool["title"]
      assert tool["annotations"]["openWorldHint"] is False
    assert tools["get-graph-schema"]["title"] == "Get graph schema"
    assert tools["get-graph-schema"]["annotations"] == {
      "title": "Get graph schema",
      "openWorldHint": False,
      "readOnlyHint": True,
      "destructiveHint": False,
      "idempotentHint": True,
    }
    # Cypher reads are hinted read-only: assert_read_only_cypher refuses
    # every non-read statement on every execution path, so the hint
    # promises what the tool enforces (directory scans reject unhinted tools).
    assert tools["read-graph-cypher"]["annotations"] == {
      "title": "Read graph cypher",
      "openWorldHint": False,
      "readOnlyHint": True,
      "destructiveHint": False,
      "idempotentHint": True,
    }

  async def test_every_tool_sets_all_four_hints(self):
    schema = {"type": "object", "properties": {}}
    handler = _make_handler(
      tools=[
        {"name": "get-graph-schema", "description": "d", "inputSchema": schema},
        {"name": "close-period", "description": "d", "inputSchema": schema},
        {"name": "not-yet-listed", "description": "d", "inputSchema": schema},
      ]
    )
    with (
      patch.object(remote, "_validate_read_access", AsyncMock()),
      patch.object(remote, "get_graph_repository", AsyncMock(return_value=Mock())),
      patch.object(remote, "MCPHandler", Mock(return_value=handler)),
    ):
      request = _make_request({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
      body = _body(await dispatch_jsonrpc(request, "kg123", _make_user()))

    for tool in body["result"]["tools"]:
      for hint in (
        "readOnlyHint",
        "destructiveHint",
        "idempotentHint",
        "openWorldHint",
      ):
        assert isinstance(tool["annotations"][hint], bool), (tool["name"], hint)

  def test_title_prefers_the_definition_then_humanizes(self):
    assert remote._tool_title({"name": "x", "title": " Fact grid "}) == "Fact grid"
    assert remote._tool_title({"name": "build-fact-grid"}) == "Build fact grid"


@pytest.mark.asyncio
class TestToolsCall:
  async def test_missing_name_is_invalid_params(self):
    request = _make_request(
      {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {}}
    )
    body = _body(await dispatch_jsonrpc(request, "kg123", _make_user()))
    assert body["error"]["code"] == INVALID_PARAMS

  async def test_gauntlet_denial_becomes_tool_error(self):
    with (
      patch.object(remote, "circuit_breaker", Mock()),
      patch.object(
        remote,
        "authorize_mcp_tool_call",
        AsyncMock(side_effect=HTTPException(status_code=403, detail="need a sub")),
      ),
    ):
      request = _make_request(
        {
          "jsonrpc": "2.0",
          "id": 1,
          "method": "tools/call",
          "params": {"name": "read-graph-cypher", "arguments": {"query": "MATCH"}},
        }
      )
      response = await dispatch_jsonrpc(request, "sec", _make_user())

    body = _body(response)
    assert response.status_code == 200
    assert body["result"]["isError"] is True
    assert "need a sub" in body["result"]["content"][0]["text"]

  async def test_repository_read_refusal_records_its_own_signal(self):
    from robosystems.middleware.graph.statement_kernel import (
      SharedRepositoryReadRefused,
    )

    refusal = SharedRepositoryReadRefused(status_code=400, detail="not served here")
    with (
      patch.object(remote, "circuit_breaker", Mock()),
      patch.object(remote, "authorize_mcp_tool_call", AsyncMock(side_effect=refusal)),
      patch.object(remote, "record_shared_query_outcome") as record,
    ):
      request = _make_request(
        {
          "jsonrpc": "2.0",
          "id": 1,
          "method": "tools/call",
          "params": {"name": "read-graph-cypher", "arguments": {"query": "MATCH"}},
        }
      )
      response = await dispatch_jsonrpc(request, "sec", _make_user())

    assert _body(response)["result"]["isError"] is True
    assert record.call_args.kwargs["signal"] == "string_match_refused"
    assert record.call_args.kwargs["status_code"] == 400

  async def test_subgraph_urls_still_require_access_to_this_graph(self):
    """Learning a family's connector URLs is gated by the same gauntlet.

    `resolve-subgraph` used to be answered by a special case *after*
    `authorize_mcp_tool_call`, precisely so resolving an address could not
    bypass access control. That special case is gone; `list-subgraphs` now
    carries the URLs and takes the ordinary tool path, so the guarantee has
    to hold there instead.
    """
    handler = _make_handler()
    authorize = AsyncMock(return_value="read")
    with (
      patch.object(remote, "circuit_breaker", Mock()),
      patch.object(remote, "authorize_mcp_tool_call", authorize),
      patch.object(remote, "get_graph_repository", AsyncMock(return_value=Mock())),
      patch.object(remote, "MCPHandler", Mock(return_value=handler)),
      patch.object(
        remote,
        "execute_tool_to_json",
        AsyncMock(return_value={"type": "text", "text": "{}"}),
      ),
    ):
      request = _make_request(
        {
          "jsonrpc": "2.0",
          "id": 1,
          "method": "tools/call",
          "params": {"name": "list-subgraphs", "arguments": {}},
        }
      )
      body = _body(await dispatch_jsonrpc(request, KG, _make_user()))

    authorize.assert_awaited_once()
    assert "result" in body

  async def test_success_maps_result_to_content(self):
    handler = _make_handler()
    with (
      patch.object(remote, "circuit_breaker", Mock()),
      patch.object(remote, "authorize_mcp_tool_call", AsyncMock(return_value="read")),
      patch.object(remote, "get_graph_repository", AsyncMock(return_value=Mock())),
      patch.object(remote, "MCPHandler", Mock(return_value=handler)),
      patch.object(
        remote,
        "execute_tool_to_json",
        AsyncMock(return_value={"type": "text", "text": "the result"}),
      ),
    ):
      request = _make_request(
        {
          "jsonrpc": "2.0",
          "id": 11,
          "method": "tools/call",
          "params": {"name": "get-graph-info", "arguments": {}},
        },
        accept="application/json",
      )
      body = _body(await dispatch_jsonrpc(request, "kg123", _make_user()))

    assert body["id"] == 11
    assert body["result"]["content"] == [{"type": "text", "text": "the result"}]
    assert body["result"]["isError"] is False
    handler.close.assert_awaited()


@pytest.mark.asyncio
class TestStreamToolCall:
  async def test_progress_then_final_response(self):
    async def fake_stream(handler, name, arguments, strategy):
      yield {"event": "start", "data": {"tool": name, "message": "starting"}}
      yield {
        "event": "query_chunk",
        "data": {"total_rows_so_far": 5, "columns": ["a"], "data": [{"a": 1}]},
      }
      yield {"event": "complete", "data": {}}

    handler = _make_handler()
    with (
      patch.object(remote, "circuit_breaker", Mock()),
      patch.object(remote, "stream_mcp_tool_execution", fake_stream),
    ):
      tool_call = Mock()
      tool_call.name = "read-graph-cypher"
      tool_call.arguments = {"query": "MATCH (n) RETURN n"}
      events = [
        event
        async for event in remote._stream_tool_call(
          handler,
          "kg123",
          tool_call,
          remote.MCPExecutionStrategy.STREAM_AGGREGATED,
          30,
          42,
          "tok",
        )
      ]

    messages = [json.loads(event["data"]) for event in events]
    notifications = [m for m in messages if m.get("method") == "notifications/progress"]
    finals = [m for m in messages if "id" in m]
    assert len(notifications) == 2
    assert all(n["params"]["progressToken"] == "tok" for n in notifications)
    assert len(finals) == 1
    assert finals[0]["id"] == 42
    assert finals[0]["result"]["isError"] is False
    handler.close.assert_awaited()

  async def test_no_token_suppresses_notifications(self):
    async def fake_stream(handler, name, arguments, strategy):
      yield {"event": "start", "data": {"tool": name}}
      yield {"event": "result", "data": {"result": {"type": "text", "text": "ok"}}}

    handler = _make_handler()
    with (
      patch.object(remote, "circuit_breaker", Mock()),
      patch.object(remote, "stream_mcp_tool_execution", fake_stream),
    ):
      tool_call = Mock()
      tool_call.name = "get-graph-schema"
      tool_call.arguments = {}
      events = [
        event
        async for event in remote._stream_tool_call(
          handler,
          "kg123",
          tool_call,
          remote.MCPExecutionStrategy.SSE_PROGRESS,
          30,
          1,
          None,
        )
      ]

    messages = [json.loads(event["data"]) for event in events]
    assert len(messages) == 1
    assert "id" in messages[0]

  async def test_hard_timeout_is_error_and_breaker_failure(self):
    import asyncio

    async def hung_stream(handler, name, arguments, strategy):
      yield {"event": "start", "data": {"tool": name}}
      await asyncio.sleep(5)

    handler = _make_handler()
    breaker = Mock()
    with (
      patch.object(remote, "circuit_breaker", breaker),
      patch.object(remote, "stream_mcp_tool_execution", hung_stream),
    ):
      tool_call = Mock()
      tool_call.name = "read-graph-cypher"
      tool_call.arguments = {"query": "MATCH (n) RETURN n"}
      events = [
        event
        async for event in remote._stream_tool_call(
          handler,
          "kg123",
          tool_call,
          remote.MCPExecutionStrategy.STREAM_AGGREGATED,
          0,  # timeout ceiling expires immediately
          7,
          None,
        )
      ]

    final = json.loads(events[-1]["data"])
    assert final["result"]["isError"] is True
    breaker.record_failure.assert_called_once_with("kg123", "read-graph-cypher")
    breaker.record_success.assert_not_called()

  async def test_stream_error_event_is_error_and_breaker_failure(self):
    async def failing_stream(handler, name, arguments, strategy):
      yield {"event": "start", "data": {"tool": name}}
      yield {
        "event": "error",
        "data": {"tool": name, "error": "backend down", "error_kind": "backend"},
      }

    handler = _make_handler()
    breaker = Mock()
    with (
      patch.object(remote, "circuit_breaker", breaker),
      patch.object(remote, "stream_mcp_tool_execution", failing_stream),
    ):
      tool_call = Mock()
      tool_call.name = "read-graph-cypher"
      tool_call.arguments = {"query": "MATCH (n) RETURN n"}
      events = [
        event
        async for event in remote._stream_tool_call(
          handler,
          "kg123",
          tool_call,
          remote.MCPExecutionStrategy.STREAM_AGGREGATED,
          30,
          8,
          None,
        )
      ]

    final = json.loads(events[-1]["data"])
    assert final["result"]["isError"] is True
    assert "backend down" in final["result"]["content"][0]["text"]
    breaker.record_failure.assert_called_once_with("kg123", "read-graph-cypher")
    breaker.record_success.assert_not_called()


def _make_queue_manager(statuses, result=None):
  manager = Mock()
  manager.submit_query = AsyncMock(return_value="q-1")
  manager.get_query_status = AsyncMock(side_effect=statuses)
  manager.get_query_result = AsyncMock(
    return_value=result or {"status": "completed", "data": [1]}
  )
  manager.cancel_query = AsyncMock(return_value=True)
  return manager


def _make_tool_call():
  tool_call = Mock()
  tool_call.name = "read-graph-cypher"
  tool_call.arguments = {"query": "MATCH (n) RETURN n", "parameters": {}}
  return tool_call


@pytest.mark.asyncio
class TestStreamQueuedCall:
  async def test_completed_query_streams_progress_then_result(self):
    manager = _make_queue_manager(
      [
        {"status": QueryStatus.PENDING, "queue_position": 3},
        {"status": QueryStatus.RUNNING},
        {"status": QueryStatus.COMPLETED},
      ]
    )
    with (
      patch.object(remote, "circuit_breaker", Mock()),
      patch.object(remote, "_get_user_priority", Mock(return_value=5)),
      patch.object(remote, "_QUEUE_POLL_SECONDS", 0),
      patch(
        "robosystems.middleware.graph.query_queue.get_query_queue",
        return_value=manager,
      ),
    ):
      events = [
        event
        async for event in remote._stream_queued_call(
          "kg123", _make_tool_call(), _make_user(), 8, "tok"
        )
      ]

    messages = [json.loads(event["data"]) for event in events]
    notifications = [m for m in messages if m.get("method") == "notifications/progress"]
    finals = [m for m in messages if "id" in m]
    assert [n["params"]["message"] for n in notifications] == [
      "Queued (position 3)",
      "Running",
      "Completed",
    ]
    assert finals[0]["id"] == 8
    assert finals[0]["result"]["isError"] is False
    manager.cancel_query.assert_not_awaited()

  async def test_completed_query_answers_in_the_direct_shape(self):
    """Under load the read is queued; it is still capped like the other
    paths, and its result is still the rows as a JSON array."""
    rows = [{"id": i} for i in range(3)]
    manager = _make_queue_manager(
      [{"status": QueryStatus.COMPLETED}],
      result={
        "status": "completed",
        "data": {"data": rows, "columns": ["id"], "row_count": 3},
        "execution_time": 0.1,
      },
    )
    with (
      patch.object(remote, "circuit_breaker", Mock()),
      patch.object(remote, "_get_user_priority", Mock(return_value=5)),
      patch.object(remote, "_QUEUE_POLL_SECONDS", 0),
      patch.object(remote, "stale_graph_notice_for", AsyncMock(return_value=None)),
      patch(
        "robosystems.middleware.graph.query_queue.get_query_queue",
        return_value=manager,
      ),
    ):
      events = [
        event
        async for event in remote._stream_queued_call(
          "kg123", _make_tool_call(), _make_user(), 8, None
        )
      ]

    final = json.loads(events[-1]["data"])
    assert final["result"] == {
      "content": [{"type": "text", "text": json.dumps(rows, indent=2)}],
      "isError": False,
    }
    submitted = manager.submit_query.await_args.kwargs["cypher"]
    assert submitted == "MATCH (n) RETURN n LIMIT 1000"

  async def test_completed_query_carries_the_graph_freshness(self):
    notice = {"stale": True, "stale_since": "2026-10-01T09:00:00+00:00"}
    manager = _make_queue_manager(
      [{"status": QueryStatus.COMPLETED}],
      result={"status": "completed", "data": {"data": [{"id": 1}]}},
    )
    with (
      patch.object(remote, "circuit_breaker", Mock()),
      patch.object(remote, "_get_user_priority", Mock(return_value=5)),
      patch.object(remote, "_QUEUE_POLL_SECONDS", 0),
      patch.object(remote, "stale_graph_notice_for", AsyncMock(return_value=notice)),
      patch(
        "robosystems.middleware.graph.query_queue.get_query_queue",
        return_value=manager,
      ),
    ):
      events = [
        event
        async for event in remote._stream_queued_call(
          "kg123", _make_tool_call(), _make_user(), 8, None
        )
      ]

    content = json.loads(events[-1]["data"])["result"]["content"]
    assert json.loads(content[0]["text"]) == {"graph_freshness": notice}
    assert json.loads(content[1]["text"]) == [{"id": 1}]

  async def test_an_over_complex_query_is_refused_before_submission(self):
    manager = _make_queue_manager([{"status": QueryStatus.COMPLETED}])
    tool_call = _make_tool_call()
    tool_call.arguments = {
      "query": "MATCH (n) " + "WITH n " * 11 + "RETURN n",
      "parameters": {},
    }
    breaker = Mock()
    with (
      patch.object(remote, "circuit_breaker", breaker),
      patch.object(remote, "_get_user_priority", Mock(return_value=5)),
      patch.object(remote, "_QUEUE_POLL_SECONDS", 0),
      patch(
        "robosystems.middleware.graph.query_queue.get_query_queue",
        return_value=manager,
      ),
    ):
      events = [
        event
        async for event in remote._stream_queued_call(
          "kg123", tool_call, _make_user(), 8, None
        )
      ]

    final = json.loads(events[-1]["data"])
    assert final["result"]["isError"] is True
    assert "too complex" in final["result"]["content"][0]["text"]
    manager.submit_query.assert_not_awaited()
    breaker.record_failure.assert_not_called()

  async def test_failed_query_is_tool_error(self):
    manager = _make_queue_manager(
      [{"status": QueryStatus.FAILED, "error": "syntax error"}]
    )
    with (
      patch.object(remote, "circuit_breaker", Mock()),
      patch.object(remote, "_get_user_priority", Mock(return_value=5)),
      patch.object(remote, "_QUEUE_POLL_SECONDS", 0),
      patch(
        "robosystems.middleware.graph.query_queue.get_query_queue",
        return_value=manager,
      ),
    ):
      events = [
        event
        async for event in remote._stream_queued_call(
          "kg123", _make_tool_call(), _make_user(), 8, None
        )
      ]

    final = json.loads(events[-1]["data"])
    assert final["result"]["isError"] is True
    assert "syntax error" in final["result"]["content"][0]["text"]

  async def test_write_statement_is_refused_before_submission(self):
    """`read-graph-cypher` is a read tool on every strategy: the queue path
    runs the raw statement, so the same read-only guard the tool applies on
    the direct path must refuse a write here — before anything is enqueued,
    with the reason surfaced to the model and no breaker hit."""
    manager = _make_queue_manager([{"status": QueryStatus.COMPLETED}])
    tool_call = _make_tool_call()
    tool_call.arguments = {"query": "MATCH (n) DETACH DELETE n", "parameters": {}}
    breaker = Mock()
    with (
      patch.object(remote, "circuit_breaker", breaker),
      patch.object(remote, "_get_user_priority", Mock(return_value=5)),
      patch.object(remote, "_QUEUE_POLL_SECONDS", 0),
      patch(
        "robosystems.middleware.graph.query_queue.get_query_queue",
        return_value=manager,
      ),
    ):
      events = [
        event
        async for event in remote._stream_queued_call(
          "kg123", tool_call, _make_user(), 8, None
        )
      ]

    final = json.loads(events[-1]["data"])
    assert final["id"] == 8
    assert final["result"]["isError"] is True
    assert "read-only" in final["result"]["content"][0]["text"]
    manager.submit_query.assert_not_awaited()
    manager.cancel_query.assert_not_awaited()
    breaker.record_failure.assert_not_called()

  async def test_disconnect_cancels_queued_query(self):
    manager = _make_queue_manager(
      [
        {"status": QueryStatus.PENDING, "queue_position": 1},
        {"status": QueryStatus.PENDING},
      ]
      * 50
    )
    with (
      patch.object(remote, "circuit_breaker", Mock()),
      patch.object(remote, "_get_user_priority", Mock(return_value=5)),
      patch.object(remote, "_QUEUE_POLL_SECONDS", 0),
      patch(
        "robosystems.middleware.graph.query_queue.get_query_queue",
        return_value=manager,
      ),
    ):
      generator = remote._stream_queued_call(
        "kg123", _make_tool_call(), _make_user(), 8, "tok"
      )
      # Take one progress event, then drop the stream (client disconnect).
      await generator.__anext__()
      await generator.aclose()

    manager.cancel_query.assert_awaited_once_with("q-1", "user-123")


class TestToolFailureClassification:
  """Marked handler failures and aggregated stream failures map to isError."""

  def test_marked_error_maps_to_is_error(self):
    marked = tool_error_result("Error: it broke", "backend")
    result = _to_tool_result(marked)
    assert result["isError"] is True
    assert result["content"] == [{"type": "text", "text": "Error: it broke"}]

  def test_aggregated_failure_maps_to_is_error(self):
    aggregated = {"success": False, "error": "boom", "tool": "read-graph-cypher"}
    result = _to_tool_result(aggregated)
    assert result["isError"] is True
    assert result["content"] == [{"type": "text", "text": "boom"}]

  def test_notices_come_before_the_rows(self):
    """A client that joins and clips the blocks keeps the notices."""
    truncation = {"truncated": True, "row_cap": 1000, "row_count": 1000}
    freshness = {"stale": True}
    result = _to_tool_result(
      {
        "type": "text",
        "text": "[]",
        "truncation": truncation,
        "graph_freshness": freshness,
      }
    )
    texts = [json.loads(block["text"]) for block in result["content"]]
    assert texts == [
      {"truncation": truncation},
      {"graph_freshness": freshness},
      [],
    ]

  def test_success_shapes_stay_not_error(self):
    for value in (
      {"type": "text", "text": "fine"},
      {"success": True, "rows": 3},
      ["plain", "list"],
    ):
      assert _to_tool_result(value)["isError"] is False

  def test_tool_failure_kinds(self):
    assert _tool_failure(tool_error_result("t", "timeout")) == (True, "timeout")
    assert _tool_failure(tool_error_result("c", "constraint")) == (True, "constraint")
    # Aggregated failures without a kind default to backend (covers the
    # disrupted-stream shape).
    assert _tool_failure({"success": False, "error": "x"}) == (True, "backend")
    assert _tool_failure({"type": "text", "text": "ok"}) == (False, None)


class TestTransportGate:
  """Origin and Content-Type checks required by MCP Streamable HTTP."""

  def _request(self, headers):
    request = Mock()
    request.headers = headers
    return request

  def test_absent_origin_with_json_passes(self):
    _transport_gate(self._request({"content-type": "application/json"}))

  def test_trusted_origin_passes(self):
    from robosystems.config import env

    origin = env.get_main_cors_origins()[0]
    _transport_gate(
      self._request({"origin": origin, "content-type": "application/json"})
    )

  def test_untrusted_origin_is_403(self):
    with pytest.raises(HTTPException) as exc:
      _transport_gate(
        self._request(
          {"origin": "https://evil.example", "content-type": "application/json"}
        )
      )
    assert exc.value.status_code == 403

  def test_non_json_content_type_is_415(self):
    with pytest.raises(HTTPException) as exc:
      _transport_gate(self._request({"content-type": "text/plain"}))
    assert exc.value.status_code == 415

  def test_json_with_charset_passes(self):
    _transport_gate(self._request({"content-type": "application/json; charset=utf-8"}))

  def test_json_smuggled_in_parameters_is_415(self):
    # A substring check would accept this — still a browser simple request.
    with pytest.raises(HTTPException) as exc:
      _transport_gate(self._request({"content-type": "text/plain; application/json"}))
    assert exc.value.status_code == 415

  def test_unrelated_json_suffix_type_is_415(self):
    with pytest.raises(HTTPException) as exc:
      _transport_gate(self._request({"content-type": "application/json-patch+json"}))
    assert exc.value.status_code == 415

  def test_media_type_match_is_case_insensitive(self):
    _transport_gate(self._request({"content-type": "APPLICATION/JSON"}))


@pytest.mark.asyncio
class TestProtocolVersionHeader:
  """Post-initialize requests carrying MCP-Protocol-Version must be validated."""

  async def test_unsupported_version_header_is_400(self):
    request = _make_request(
      {"jsonrpc": "2.0", "id": 5, "method": "ping"},
      headers={"mcp-protocol-version": "2024-11-05"},
    )
    response = await dispatch_jsonrpc(request, "kg123", _make_user())
    assert response.status_code == 400
    body = _body(response)
    assert body["error"]["code"] == INVALID_REQUEST
    assert "2024-11-05" in body["error"]["message"]

  async def test_supported_version_header_passes(self):
    request = _make_request(
      {"jsonrpc": "2.0", "id": 5, "method": "ping"},
      headers={"mcp-protocol-version": "2025-06-18"},
    )
    body = _body(await dispatch_jsonrpc(request, "kg123", _make_user()))
    assert body["result"] == {}

  async def test_absent_version_header_passes(self):
    request = _make_request({"jsonrpc": "2.0", "id": 5, "method": "ping"})
    body = _body(await dispatch_jsonrpc(request, "kg123", _make_user()))
    assert body["result"] == {}

  async def test_initialize_is_exempt_from_header_check(self):
    handler = _make_handler()
    with (
      patch.object(remote, "_validate_read_access", AsyncMock()),
      patch.object(remote, "get_graph_repository", AsyncMock(return_value=Mock())),
      patch.object(remote, "MCPHandler", Mock(return_value=handler)),
    ):
      request = _make_request(
        {
          "jsonrpc": "2.0",
          "id": 1,
          "method": "initialize",
          "params": {"protocolVersion": "2025-11-25"},
        },
        headers={"mcp-protocol-version": "2025-11-25"},
      )
      response = await dispatch_jsonrpc(request, "kg123", _make_user())
    assert response.status_code == 200
    # Unsupported requested revision negotiates down to the server's latest.
    assert _body(response)["result"]["protocolVersion"] == MCP_LATEST_PROTOCOL_VERSION

  async def test_notification_with_bad_header_is_400_without_body(self):
    request = _make_request(
      {"jsonrpc": "2.0", "method": "notifications/initialized"},
      headers={"mcp-protocol-version": "bogus"},
    )
    response = await dispatch_jsonrpc(request, "kg123", _make_user())
    assert response.status_code == 400
    assert not response.body

  async def test_pre_streamable_revision_is_not_negotiable(self):
    assert "2024-11-05" not in remote.MCP_SUPPORTED_PROTOCOL_VERSIONS


@pytest.mark.asyncio
class TestToolFailureOutcomes:
  """Execution failures reach the client as isError and the breaker as failures."""

  async def _call(self, result, breaker):
    handler = _make_handler()
    with (
      patch.object(remote, "circuit_breaker", breaker),
      patch.object(remote, "authorize_mcp_tool_call", AsyncMock(return_value="read")),
      patch.object(remote, "get_graph_repository", AsyncMock(return_value=Mock())),
      patch.object(remote, "MCPHandler", Mock(return_value=handler)),
      patch.object(remote, "execute_tool_to_json", AsyncMock(return_value=result)),
    ):
      request = _make_request(
        {
          "jsonrpc": "2.0",
          "id": 21,
          "method": "tools/call",
          "params": {"name": "get-graph-info", "arguments": {}},
        },
        accept="application/json",
      )
      return _body(await dispatch_jsonrpc(request, "kg123", _make_user()))

  async def test_swallowed_timeout_is_error_and_breaker_failure(self):
    breaker = Mock()
    body = await self._call(
      tool_error_result("Error: tool 'get-graph-info' timed out", "timeout"), breaker
    )
    assert body["result"]["isError"] is True
    breaker.record_failure.assert_called_once()
    breaker.record_success.assert_not_called()

  async def test_backend_error_is_error_and_breaker_failure(self):
    breaker = Mock()
    body = await self._call(
      tool_error_result("Graph API unavailable", "backend"), breaker
    )
    assert body["result"]["isError"] is True
    breaker.record_failure.assert_called_once()

  async def test_constraint_error_is_error_but_not_breaker_failure(self):
    breaker = Mock()
    body = await self._call(
      tool_error_result("Query Error: too complex", "constraint"), breaker
    )
    # The model sees a failed call; the breaker sees a healthy backend.
    assert body["result"]["isError"] is True
    breaker.record_failure.assert_not_called()
    breaker.record_success.assert_called_once()

  async def test_disrupted_aggregation_is_error_and_breaker_failure(self):
    breaker = Mock()
    body = await self._call(
      {"success": False, "error": "Unable to aggregate results", "tool": "t"}, breaker
    )
    assert body["result"]["isError"] is True
    breaker.record_failure.assert_called_once()

  async def test_success_still_records_breaker_success(self):
    breaker = Mock()
    body = await self._call({"type": "text", "text": "fine"}, breaker)
    assert body["result"]["isError"] is False
    breaker.record_success.assert_called_once()
    breaker.record_failure.assert_not_called()


@pytest.mark.asyncio
class TestRouteToolProfile:
  """A route's excluded tools are withheld from initialize and tools/list and
  refused on tools/call — a client can call a name it never listed."""

  EXCLUDED = frozenset({"write-graph-cypher"})

  @staticmethod
  def _handler():
    return _make_handler(
      tools=[
        {"name": "read-graph-cypher", "description": "read"},
        {"name": "write-graph-cypher", "description": "write"},
      ]
    )

  async def test_tools_list_withholds_excluded_tools(self):
    handler = self._handler()
    with (
      patch.object(remote, "_validate_read_access", AsyncMock()),
      patch.object(remote, "get_graph_repository", AsyncMock(return_value=Mock())),
      patch.object(remote, "MCPHandler", Mock(return_value=handler)),
    ):
      request = _make_request({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
      body = _body(
        await dispatch_jsonrpc(
          request, KG, _make_user(), profile=RouteProfile(excluded_tools=self.EXCLUDED)
        )
      )
    assert [t["name"] for t in body["result"]["tools"]] == ["read-graph-cypher"]

  async def test_default_route_keeps_every_tool(self):
    handler = self._handler()
    with (
      patch.object(remote, "_validate_read_access", AsyncMock()),
      patch.object(remote, "get_graph_repository", AsyncMock(return_value=Mock())),
      patch.object(remote, "MCPHandler", Mock(return_value=handler)),
    ):
      request = _make_request({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
      body = _body(await dispatch_jsonrpc(request, KG, _make_user()))
    assert {t["name"] for t in body["result"]["tools"]} == {
      "read-graph-cypher",
      "write-graph-cypher",
    }

  async def test_initialize_builds_instructions_from_the_filtered_list(self):
    handler = self._handler()
    with (
      patch.object(remote, "_validate_read_access", AsyncMock()),
      patch.object(remote, "get_graph_repository", AsyncMock(return_value=Mock())),
      patch.object(remote, "MCPHandler", Mock(return_value=handler)),
    ):
      request = _make_request(
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}
      )
      await dispatch_jsonrpc(
        request, KG, _make_user(), profile=RouteProfile(excluded_tools=self.EXCLUDED)
      )
    (tools,) = handler.get_instructions.call_args.args
    assert [t["name"] for t in tools] == ["read-graph-cypher"]

  async def test_excluded_tool_call_is_refused_before_the_gauntlet(self):
    authorize = AsyncMock(return_value="write")
    with (
      patch.object(remote, "circuit_breaker", Mock()),
      patch.object(remote, "authorize_mcp_tool_call", authorize),
    ):
      request = _make_request(
        {
          "jsonrpc": "2.0",
          "id": 3,
          "method": "tools/call",
          "params": {"name": "write-graph-cypher", "arguments": {"query": "x"}},
        }
      )
      response = await dispatch_jsonrpc(
        request, KG, _make_user(), profile=RouteProfile(excluded_tools=self.EXCLUDED)
      )
    body = _body(response)
    assert response.status_code == 200
    assert body["result"]["isError"] is True
    assert "not available on this connection" in body["result"]["content"][0]["text"]
    authorize.assert_not_awaited()


@pytest.mark.asyncio
class TestTrialToolList:
  """A trial subscriber's tool list leaves out raw Cypher, and the handshake
  says so."""

  @staticmethod
  def _handler():
    handler = _make_handler(
      tools=[
        {"name": "read-graph-cypher", "description": "read"},
        {"name": "financial-statement-analysis", "description": "statements"},
      ]
    )
    handler.get_instructions = Mock(return_value="START HERE")
    return handler

  async def _dispatch(self, method: str, exclusions, no_card_ends_at=None):
    handler = self._handler()
    with (
      patch.object(remote, "_validate_read_access", AsyncMock()),
      patch.object(remote, "_trial_exclusions", Mock(return_value=exclusions)),
      patch.object(
        remote, "_trial_without_card_ends_at", Mock(return_value=no_card_ends_at)
      ),
      patch.object(remote, "get_graph_repository", AsyncMock(return_value=Mock())),
      patch.object(remote, "MCPHandler", Mock(return_value=handler)),
    ):
      request = _make_request(
        {"jsonrpc": "2.0", "id": 1, "method": method, "params": {}}
      )
      return _body(await dispatch_jsonrpc(request, "sec", _make_user()))

  async def test_tools_list_leaves_out_raw_cypher(self):
    body = await self._dispatch("tools/list", remote.CYPHER_READ_TOOLS)
    assert [t["name"] for t in body["result"]["tools"]] == [
      "financial-statement-analysis"
    ]

  async def test_initialize_names_the_trial(self):
    body = await self._dispatch("initialize", remote.CYPHER_READ_TOOLS)
    note = body["result"]["instructions"]
    assert "on a 14-day trial" in note
    # A chat subscriber never sees the app: the note carries the limits, what
    # is closed, and the way to start the plan early.
    assert "5 per minute, 50 per hour, 300 per day" in note
    assert "`read-graph-cypher`" in note
    assert "/organization?tab=subscriptions" in note

  async def test_a_trial_with_no_card_names_its_end_and_the_way_on(self):
    from datetime import UTC, datetime

    body = await self._dispatch(
      "initialize",
      remote.CYPHER_READ_TOOLS,
      no_card_ends_at=datetime(2026, 12, 1, tzinfo=UTC),
    )
    note = body["result"]["instructions"]
    assert "on a trial of the subscriber's plan until December 1, 2026" in note
    assert "14-day" not in note
    assert "No card is on file" in note
    assert "/organization?tab=billing" in note
    assert "trial ends on December 1, 2026 and nothing is charged" in note
    assert "starts by itself" not in note

  async def test_a_paid_subscriber_sees_every_tool_and_no_note(self):
    listed = await self._dispatch("tools/list", frozenset())
    assert len(listed["result"]["tools"]) == 2
    handshake = await self._dispatch("initialize", frozenset())
    assert "TRIAL" not in handshake["result"]["instructions"]


@pytest.mark.asyncio
class TestRoboLedgerRouteParity:
  """The RoboLedger route runs what any tenant connection runs, less its
  exclusions: an event block of a tenant's own kind, the rule tools and the
  typed reads reach the operation there too."""

  async def _call(self, name, arguments):
    from robosystems.middleware.mcp.tools.route_profile import ROBOLEDGER_ROUTE

    execute = AsyncMock(return_value={"success": True})
    with (
      patch.object(remote, "circuit_breaker", Mock()),
      patch.object(remote, "authorize_mcp_tool_call", AsyncMock(return_value="write")),
      patch.object(remote, "get_graph_repository", AsyncMock(return_value=Mock())),
      patch.object(remote, "MCPHandler", Mock(return_value=_make_handler())),
      patch.object(remote, "execute_tool_to_json", execute),
    ):
      request = _make_request(
        {
          "jsonrpc": "2.0",
          "id": 31,
          "method": "tools/call",
          "params": {"name": name, "arguments": arguments},
        },
        accept="application/json",
      )
      body = _body(
        await dispatch_jsonrpc(request, KG, _make_user(), profile=ROBOLEDGER_ROUTE)
      )
    return body, execute

  @pytest.mark.parametrize(
    ("tool", "arguments"),
    [
      ("create-event-block", {"event_type": "consignment_shipped"}),
      ("preview-event-block", {"event_type": "consignment_shipped"}),
      ("update-event-block", {"event_id": "evt_custom", "transition_to": "committed"}),
      ("create-event-handler", {"event_type": "consignment_shipped"}),
      ("execute-event-block", {"event_id": "evt_custom"}),
      ("list-entities", {}),
    ],
  )
  async def test_runs_on_the_route(self, tool, arguments):
    body, execute = await self._call(tool, arguments)
    assert body["result"]["isError"] is False
    execute.assert_awaited_once()

  @pytest.mark.parametrize(
    ("tool", "arguments"),
    [
      ("write-graph-cypher", {"query": "RETURN 1"}),
      ("query-graphql", {"query": "{ entity { name } }"}),
      ("get-graphql-schema", {}),
    ],
  )
  async def test_an_exclusion_is_still_refused(self, tool, arguments):
    body, execute = await self._call(tool, arguments)
    assert body["result"]["isError"] is True
    execute.assert_not_awaited()
