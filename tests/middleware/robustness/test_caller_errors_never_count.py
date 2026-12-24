"""A statement the engine refuses is the caller's error on every path a
tenant's query takes: it keeps the engine's words, and no circuit breaker
counts it."""

import ast
import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from robosystems.graph_api.client import GraphClient
from robosystems.graph_api.client import exceptions as client_exceptions
from robosystems.graph_api.client.config import GraphClientConfig
from robosystems.graph_api.client.exceptions import (
  GraphClientError,
  GraphServerError,
  GraphSyntaxError,
  GraphTimeoutError,
  GraphTransientError,
)
from robosystems.graph_api.routers.databases.tables import query as staging_route
from robosystems.middleware.graph.query_queue import (
  QueryQueueManager,
  QueryStatus,
  QueuedQuery,
)
from robosystems.middleware.mcp.client import GraphMCPClient
from robosystems.middleware.mcp.exceptions import GraphAPIError as McpGraphAPIError
from robosystems.middleware.mcp.exceptions import GraphValidationError
from robosystems.middleware.mcp.tools.subgraph_write_tools import WriteCypherTool
from robosystems.middleware.robustness import CircuitBreakerManager
from robosystems.routers.graphs.mcp import remote
from robosystems.routers.graphs.mcp.streaming import stream_cypher_query
from robosystems.routers.graphs.query import streaming as query_streaming

pytestmark = pytest.mark.unit

TOO_LARGE = (
  "The result is larger than 25 MB. Return fewer or narrower columns, or page "
  "through it with a LIMIT."
)
# What a stream's closing chunk names when the engine refused the statement.
REFUSAL_KINDS = (
  "BinderException",
  "CatalogException",
  "GraphClientError",
  "GraphSyntaxError",
  "ParserException",
  "ReadOnlyTransaction",
  "ResultTooLarge",
  "StatementValueError",
)
PACKAGE = Path(__file__).resolve().parents[3] / "robosystems"


def _refusal() -> GraphClientError:
  return GraphClientError(TOO_LARGE, 400, {"detail": TOO_LARGE})


def _files_recording_failures() -> list[Path]:
  return sorted(
    path
    for path in PACKAGE.rglob("*.py")
    if ".record_failure(" in path.read_text(encoding="utf-8")
  )


@pytest.mark.parametrize(
  "path", _files_recording_failures(), ids=lambda path: str(path.relative_to(PACKAGE))
)
def test_a_handler_that_holds_the_exception_gives_it_to_the_breaker(path):
  """The breaker decides what counts, so it has to be shown the error."""
  unshown = []
  tree = ast.parse(path.read_text(encoding="utf-8"))
  for handler in ast.walk(tree):
    if not isinstance(handler, ast.ExceptHandler) or handler.name is None:
      continue
    for node in ast.walk(handler):
      if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "record_failure"
        and not any(keyword.arg == "error" for keyword in node.keywords)
      ):
        unshown.append(node.lineno)
  assert not unshown, f"record_failure without error= at lines {unshown}"


@pytest.mark.parametrize(
  "error,counts",
  [
    (_refusal(), False),
    (GraphSyntaxError("Parser exception: x", 422), False),
    (GraphClientError("This statement writes", 403), False),
    (HTTPException(status_code=400, detail=TOO_LARGE), False),
    (HTTPException(status_code=404, detail="Graph not found"), False),
    (GraphServerError("engine fault", 500), True),
    (GraphTransientError("unavailable", 503), True),
    (HTTPException(status_code=500, detail="fault"), True),
    (TimeoutError(), True),
    (None, True),
  ],
)
def test_the_breaker_counts_faults_and_not_refusals(error, counts):
  breaker = CircuitBreakerManager()
  for _ in range(20):
    breaker.record_failure("kgbreaker0000000001", "any_operation", error=error)
  assert (
    breaker.get_circuit_status("kgbreaker0000000001", "any_operation")["is_open"]
    is counts
  )


@pytest.mark.parametrize(
  "error,status",
  [
    (_refusal(), 400),
    (GraphSyntaxError("Binder exception: x", 500), 400),
    (GraphClientError("Parser exception: x", 422), 400),
    (GraphClientError("This statement writes", 403), 403),
    (GraphClientError("Database not found", 404), None),
    (GraphClientError("Invalid API key", 401), None),
    (GraphServerError("fault", 500), None),
    (GraphTimeoutError("slow"), None),
    (ValueError("x"), None),
  ],
)
def test_only_a_refused_statement_is_the_callers_error(error, status):
  assert client_exceptions.caller_error_status(error) == status


def test_the_refusal_kinds_are_the_ones_the_paths_share():
  assert sorted(client_exceptions.CALLER_STREAM_ERROR_TYPES) == sorted(REFUSAL_KINDS)


class TestPublicStream:
  @pytest.mark.parametrize("kind", REFUSAL_KINDS)
  def test_a_refusal_in_a_stream_is_a_client_error(self, kind):
    error = query_streaming.stream_error({"error": TOO_LARGE, "error_type": kind})

    assert isinstance(error, GraphClientError)
    assert client_exceptions.caller_error_status(error) == 400
    assert str(error) == TOO_LARGE

  @pytest.mark.asyncio
  async def test_the_stream_ends_with_the_refusal_and_the_breaker_stays_closed(self):
    async def refused(query, parameters, chunk_size=1000):
      yield {"error": TOO_LARGE, "error_type": "ResultTooLarge", "is_last_chunk": True}

    repository = SimpleNamespace(execute_query_streaming=refused)
    breaker = CircuitBreakerManager()
    request = SimpleNamespace(query="MATCH (n) RETURN n", parameters=None, timeout=30)
    with patch.object(query_streaming, "circuit_breaker", breaker):
      for _ in range(8):
        response = await query_streaming.stream_ndjson_response(
          repository,
          request,
          "kgstream00000000001",
          SimpleNamespace(id="usr_stream"),
          start_time=datetime.now(UTC),
        )
        chunks = [json.loads(line) async for line in response.body_iterator]
        assert chunks[-1]["error"] == TOO_LARGE
        assert chunks[-1]["error_type"] == "GraphClientError"

    assert not breaker.get_circuit_status("kgstream00000000001", "cypher_query")[
      "is_open"
    ]


class TestMcp:
  @pytest.mark.asyncio
  async def test_a_direct_read_keeps_the_refusal_as_a_constraint(self):
    with (
      patch("robosystems.middleware.mcp.client.GraphClient"),
      patch("robosystems.middleware.mcp.client.httpx.AsyncClient"),
    ):
      client = GraphMCPClient(api_base_url="http://engine:8001", graph_id="kgmcp")
    client.graph_client = AsyncMock()
    client.graph_client.query.side_effect = _refusal()

    with pytest.raises(GraphValidationError) as refused:
      await client.execute_query("MATCH (n) RETURN n.text LIMIT 5")

    assert TOO_LARGE in str(refused.value)

  @pytest.mark.asyncio
  async def test_an_engine_fault_on_a_direct_read_is_still_a_fault(self):
    with (
      patch("robosystems.middleware.mcp.client.GraphClient"),
      patch("robosystems.middleware.mcp.client.httpx.AsyncClient"),
    ):
      client = GraphMCPClient(api_base_url="http://engine:8001", graph_id="kgmcp")
    client.graph_client = AsyncMock()
    client.graph_client.query.side_effect = GraphServerError("engine fault", 500)

    with pytest.raises(McpGraphAPIError) as failed:
      await client.execute_query("MATCH (n) RETURN n.text LIMIT 5")

    assert not isinstance(failed.value, GraphValidationError)

  @pytest.mark.asyncio
  async def test_a_write_keeps_the_refusal_as_a_constraint(self):
    client = MagicMock()
    client.graph_id = "kg1234567890abcdef_scratch"
    client.execute_query = AsyncMock(side_effect=GraphValidationError(TOO_LARGE))

    with pytest.raises(GraphValidationError) as refused:
      await WriteCypherTool(client).execute(
        {"query": "MATCH (n:Concept) SET n.seen = true RETURN n"}
      )

    assert TOO_LARGE in str(refused.value)

  @pytest.mark.asyncio
  async def test_a_write_the_engine_applied_is_reported_as_applied(self):
    applied = (
      "The statement was applied, but the result is larger than 25 MB and was "
      "not returned. Do not run it again: read what it wrote with fewer or "
      "narrower columns, or page through it with a LIMIT."
    )
    client = MagicMock()
    client.graph_id = "kg1234567890abcdef_scratch"
    client.execute_query = AsyncMock(side_effect=GraphValidationError(applied))

    result = await WriteCypherTool(client).execute(
      {"query": "MATCH (n:Concept) SET n.seen = true RETURN n"}
    )

    assert result == {
      "success": True,
      "result": None,
      "result_returned": False,
      "message": applied,
    }

  @pytest.mark.asyncio
  @pytest.mark.parametrize("kind", REFUSAL_KINDS)
  async def test_a_refusal_in_a_streamed_read_is_a_constraint(self, kind):
    async def refused(query, parameters, chunk_size=1000):
      yield {"error": TOO_LARGE, "error_type": kind, "is_last_chunk": True}

    handler = AsyncMock()
    handler.execute_query_streaming = refused

    events = [
      event
      async for event in stream_cypher_query(
        handler, {"query": "MATCH (n) RETURN n"}, 100
      )
    ]

    assert events[-1]["event"] == "error"
    assert events[-1]["data"]["error"] == TOO_LARGE
    assert events[-1]["data"]["error_kind"] == "constraint"

  @pytest.mark.asyncio
  async def test_a_queued_read_the_engine_refused_is_not_a_failure_of_the_graph(self):
    manager = Mock()
    manager.submit_query = AsyncMock(return_value="q-1")
    manager.get_query_status = AsyncMock(
      return_value={"status": QueryStatus.FAILED, "error": TOO_LARGE, "refused": True}
    )
    manager.cancel_query = AsyncMock(return_value=True)
    tool_call = Mock()
    tool_call.name = "read-graph-cypher"
    tool_call.arguments = {"query": "MATCH (n) RETURN n", "parameters": {}}
    user = Mock()
    user.id = "usr_queued"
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
        async for event in remote._stream_queued_call("kg123", tool_call, user, 8, None)
      ]

    final = json.loads(events[-1]["data"])
    assert final["result"]["isError"] is True
    assert TOO_LARGE in final["result"]["content"][0]["text"]
    breaker.record_failure.assert_not_called()


class TestQueue:
  @pytest.mark.asyncio
  @pytest.mark.parametrize(
    "error,refused",
    [(_refusal(), True), (GraphServerError("engine fault", 500), False)],
  )
  async def test_a_failed_query_says_whether_the_engine_refused_it(
    self, error, refused
  ):
    queue = QueryQueueManager(query_timeout=60)

    async def executor(cypher, parameters, graph_id):
      raise error

    queue._query_executor = executor
    query = QueuedQuery(
      id="q-refused",
      cypher="MATCH (n) RETURN n",
      parameters=None,
      graph_id="kgqueue",
      user_id="usr_queue",
      credits_reserved=0.0,
    )
    query.started_at = datetime.now(UTC)
    with patch("robosystems.middleware.graph.query_queue.record_query_queue_metrics"):
      await queue._execute_query(query)

    status = await queue.get_query_status("q-refused")
    assert status["status"] == QueryStatus.FAILED
    assert status["refused"] is refused
    assert (TOO_LARGE in status["error"]) is refused


class TestGraphClient:
  @pytest.mark.asyncio
  async def test_requests_the_engine_refused_do_not_open_the_clients_breaker(self):
    client = GraphClient(
      config=GraphClientConfig(
        base_url="http://engine:8001", circuit_breaker_threshold=3, max_retries=0
      )
    )

    async def refused():
      raise _refusal()

    try:
      for _ in range(10):
        with pytest.raises(GraphClientError):
          await client._execute_with_retry(refused)
      assert client._circuit_breaker_open is False
    finally:
      await client.close()

  @pytest.mark.asyncio
  async def test_engine_faults_still_open_the_clients_breaker(self):
    client = GraphClient(
      config=GraphClientConfig(
        base_url="http://engine:8001", circuit_breaker_threshold=3, max_retries=0
      )
    )

    async def failed():
      raise GraphServerError("engine fault", 500)

    try:
      for _ in range(3):
        with pytest.raises(GraphServerError):
          await client._execute_with_retry(failed)
      assert client._circuit_breaker_open is True
    finally:
      await client.close()


class TestStagingRoute:
  @pytest.fixture
  def post(self, monkeypatch):
    app = FastAPI()
    app.include_router(staging_route.router)
    manager = SimpleNamespace(query_table=None)
    monkeypatch.setattr(staging_route, "table_manager", manager)
    client = TestClient(app)

    def _post(error):
      def raise_error(request):
        raise error

      manager.query_table = raise_error
      return client.post(
        "/databases/kgstaging/tables/query",
        json={"graph_id": "kgstaging", "sql": "SELECT * FROM Entity"},
      )

    return _post

  def test_a_refusal_reaches_the_caller_in_its_own_words(self, post):
    response = post(HTTPException(status_code=400, detail=TOO_LARGE))

    assert response.status_code == 400
    assert response.json()["detail"] == TOO_LARGE

  def test_a_fault_reaches_the_caller_as_a_fault(self, post):
    answered = post(HTTPException(status_code=500, detail="Query failed: IO Error"))
    unexpected = post(RuntimeError("unexpected"))

    assert answered.status_code == 500
    assert answered.json()["detail"] == "Query failed: IO Error"
    assert unexpected.status_code == 500
