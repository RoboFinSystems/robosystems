"""Every way a query result leaves the API says whether the row cap cut it."""

import json
from unittest.mock import AsyncMock, Mock, patch

import pytest

from robosystems.config.constants import MAX_ROWS_PER_QUERY
from robosystems.middleware.graph.query_queue import QueryStatus
from robosystems.middleware.graph.repository import UniversalRepository
from robosystems.middleware.graph.streaming_wrapper import StreamingRepositoryWrapper
from robosystems.models.api.graphs.query import CypherStatementRequest
from robosystems.routers.graphs.query import setup as setup_mod
from robosystems.routers.graphs.query import streaming as streaming_mod

_AT_AND_UNDER_THE_CAP = [(MAX_ROWS_PER_QUERY, True), (MAX_ROWS_PER_QUERY - 1, False)]
_REQUEST = CypherStatementRequest(query="MATCH (n) RETURN n")


def _rows(count):
  return [{"n": i} for i in range(count)]


class _Buffered:
  """A repository with no stream of its own."""

  def __init__(self, count):
    self.count = count

  async def execute_query(self, cypher, params=None):
    return _rows(self.count)


class _Engine:
  """The engine's stream: it flags its own cap on the last chunk."""

  def __init__(self, truncated):
    self.truncated = truncated

  async def execute_query_streaming(self, cypher, params=None, chunk_size=1000):
    yield {"columns": ["n"], "data": _rows(2), "is_last_chunk": False}
    yield {"columns": [], "data": [], "truncated": self.truncated}


async def _ndjson_end(repository):
  response = await streaming_mod.stream_ndjson_response(
    repository, _REQUEST, "kg1", Mock(id="u1")
  )
  return [json.loads(line) async for line in response.body_iterator][-1]


async def _sse_end(repository):
  response = await streaming_mod.stream_sse_response(
    repository, _REQUEST, "kg1", Mock(id="u1")
  )
  last = [event async for event in response.body_iterator][-1]
  assert last["event"] == "complete"
  return json.loads(last["data"])


@pytest.mark.unit
@pytest.mark.parametrize(("count", "truncated"), _AT_AND_UNDER_THE_CAP)
async def test_a_queued_result(count, truncated):
  installed = {}
  queue = Mock(set_query_executor=lambda executor: installed.update(run=executor))
  router = Mock(get_repository=AsyncMock(return_value=_Buffered(count)))
  with (
    patch.object(setup_mod, "get_query_queue", return_value=queue),
    patch.object(setup_mod, "GraphRouter", return_value=router),
    patch.object(setup_mod, "get_query_operation_type", return_value="read"),
  ):
    setup_mod.setup_query_executor()
    result = await installed["run"]("MATCH (n) RETURN n", None, "kg1")

  assert result["row_count"] == count
  assert result["truncated"] is truncated


@pytest.mark.unit
@pytest.mark.parametrize("read_end", [_ndjson_end, _sse_end])
@pytest.mark.parametrize("truncated", [True, False])
async def test_a_stream_the_engine_cut(read_end, truncated):
  assert (await read_end(_Engine(truncated)))["truncated"] is truncated


@pytest.mark.unit
@pytest.mark.parametrize("read_end", [_ndjson_end, _sse_end])
@pytest.mark.parametrize("wrap", [lambda r: r, UniversalRepository])
@pytest.mark.parametrize(("count", "truncated"), _AT_AND_UNDER_THE_CAP)
async def test_a_buffered_result_sent_as_a_stream(read_end, wrap, count, truncated):
  assert (await read_end(wrap(_Buffered(count))))["truncated"] is truncated


@pytest.mark.unit
@pytest.mark.parametrize(("count", "truncated"), _AT_AND_UNDER_THE_CAP)
async def test_a_client_result_split_into_chunks(count, truncated):
  wrapper = StreamingRepositoryWrapper(_Buffered(count))
  chunks = [c async for c in wrapper.execute_query_streaming("MATCH (n) RETURN n")]
  assert chunks[-1]["truncated"] is truncated


@pytest.mark.unit
@pytest.mark.parametrize("truncated", [True, False])
async def test_a_queued_result_sent_as_a_stream(truncated):
  payload = {"data": _rows(1), "columns": ["n"], "truncated": truncated}
  manager = Mock(
    submit_query=AsyncMock(return_value="q1"),
    get_query_status=AsyncMock(
      side_effect=[
        {"status": QueryStatus.PENDING, "queue_position": 0},
        {"status": QueryStatus.COMPLETED},
      ]
    ),
    get_query_result=AsyncMock(return_value={"data": payload}),
  )
  with (
    patch.object(streaming_mod, "get_query_queue", return_value=manager),
    patch.object(streaming_mod.asyncio, "sleep", AsyncMock()),
  ):
    response = await streaming_mod.stream_sse_with_queue(_REQUEST, "kg1", Mock(id="u1"))
    last = [event async for event in response.body_iterator][-1]

  assert json.loads(last["data"])["truncated"] is truncated
