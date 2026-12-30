"""Every chunk of a streamed query carries its rows, whichever producer cut it."""

import json
from unittest.mock import Mock, patch

import pytest

from robosystems.middleware.graph.repository import UniversalRepository
from robosystems.middleware.graph.streaming_wrapper import StreamingRepositoryWrapper
from robosystems.models.api.graphs.query import CypherStatementRequest
from robosystems.routers.graphs.query import streaming as streaming_mod

_ROWS = [{"n": i} for i in range(23)]
_SIZE = 2


def _parts():
  return [_ROWS[i : i + _SIZE] for i in range(0, len(_ROWS), _SIZE)]


class _Chunks:
  def __init__(self, shape):
    self.chunks = [shape(index, rows) for index, rows in enumerate(_parts())]

  async def execute_query_streaming(self, cypher, params=None, chunk_size=1000):
    for chunk in self.chunks:
      yield chunk


def _engine_chunk(index, rows):
  """As the graph engine sends them: the columns come once, and the last chunk
  carries the run's own figures beside its rows."""
  last = index == len(_parts()) - 1
  chunk = {
    "chunk_index": index,
    "data": rows,
    "columns": ["n"] if index == 0 else [],
    "is_last_chunk": last,
    "row_count": len(rows),
    "total_rows_sent": min((index + 1) * _SIZE, len(_ROWS)),
  }
  if last:
    chunk |= {"execution_time_ms": 1.0, "database": "kg1", "truncated": False}
  return chunk


class _Buffered:
  async def execute_query(self, cypher, params=None):
    return _ROWS


_PRODUCERS = {
  "engine": lambda: _Chunks(_engine_chunk),
  "engine through the repository": lambda: UniversalRepository(_Chunks(_engine_chunk)),
  "rows key": lambda: _Chunks(lambda index, rows: {"columns": ["n"], "rows": rows}),
  "bare lists": lambda: _Chunks(lambda index, rows: rows),
  "repository chunking": lambda: UniversalRepository(_Buffered()),
  "client chunking": lambda: StreamingRepositoryWrapper(_Buffered()),
  "whole result": _Buffered,
}
_REQUEST = CypherStatementRequest(query="MATCH (n) RETURN n")


@pytest.fixture(params=_PRODUCERS.values(), ids=_PRODUCERS.keys())
def repository(request):
  with patch.object(streaming_mod, "circuit_breaker"):
    yield request.param()


@pytest.mark.unit
async def test_sse(repository):
  response = await streaming_mod.stream_sse_response(
    repository, _REQUEST, "kg1", Mock(id="u1"), chunk_size=_SIZE
  )
  events = [
    (event["event"], json.loads(event["data"]))
    async for event in response.body_iterator
  ]
  chunks = [data for name, data in events if name == "chunk"]

  assert [data for name, data in events if name == "schema"] == [{"columns": ["n"]}]
  assert [chunk["rows"] for chunk in chunks] == _parts()
  assert [chunk["rows_in_chunk"] for chunk in chunks] == [len(p) for p in _parts()]
  assert chunks[-1]["total_rows"] == len(_ROWS)
  assert events[-1][0] == "complete"
  assert events[-1][1]["total_rows"] == len(_ROWS)
  assert events[-1][1]["total_chunks"] == len(_parts())
  progress = [data for name, data in events if name == "progress"]
  assert [p.get("rows_processed", p.get("rows_sent")) for p in progress] == [20]


@pytest.mark.unit
async def test_ndjson(repository):
  response = await streaming_mod.stream_ndjson_response(
    repository, _REQUEST, "kg1", Mock(id="u1"), chunk_size=_SIZE
  )
  *chunks, end = [json.loads(line) async for line in response.body_iterator]

  assert chunks[0]["columns"] == ["n"]
  assert [chunk["rows"] for chunk in chunks] == _parts()
  assert chunks[-1]["total_rows_sent"] == len(_ROWS)
  assert end["total_rows"] == len(_ROWS)
