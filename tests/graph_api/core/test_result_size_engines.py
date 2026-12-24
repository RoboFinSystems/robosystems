"""The result size limit on graph queries, against the real engine.

A result under the limit comes back exactly as a plain read of the engine
returns it; a row past the limit is refused, in a stream too; and a statement
that wrote is told its write stands.
"""

from types import SimpleNamespace
from unittest.mock import patch

import ladybug
import pytest
from fastapi import HTTPException

from robosystems.graph_api.client.base import BaseGraphClient
from robosystems.graph_api.core.ladybug import LadybugService
from robosystems.graph_api.core.ladybug.results import integral_decimals_as_int
from robosystems.graph_api.models.database import QueryRequest
from robosystems.middleware.graph.types import NodeType, RepositoryType
from robosystems.middleware.mcp.client import GraphMCPClient
from robosystems.middleware.mcp.exceptions import GraphValidationError
from robosystems.middleware.mcp.tools.subgraph_write_tools import WriteCypherTool

pytestmark = pytest.mark.unit

GRAPH = "kgsize"
MANY_VALUES_IN_ONE_ROW = "RETURN range(1, 400000) AS r"


def _query(cypher: str) -> QueryRequest:
  return QueryRequest(database=GRAPH, cypher=cypher)


@pytest.fixture(scope="module")
def service(tmp_path_factory):
  base = tmp_path_factory.mktemp("graphs")
  database = ladybug.Database(str(base / f"{GRAPH}.lbdb"), buffer_pool_size=256 << 20)
  connection = ladybug.Connection(database)
  for statement in (
    "CREATE NODE TABLE Person(id INT64, name STRING, born DATE, seen TIMESTAMP, "
    "score DOUBLE, balance DECIMAL(18, 4), tags STRING[], active BOOLEAN, "
    "token UUID, PRIMARY KEY(id))",
    "CREATE REL TABLE Knows(FROM Person TO Person, since INT32, note STRING)",
    "CREATE NODE TABLE Item(id INT64, PRIMARY KEY(id))",
    "CREATE (:Person {id: 1, name: 'Ada', born: date('1990-03-04'), "
    "seen: timestamp('2024-05-06 07:08:09'), score: 1.5, balance: 12.3400, "
    "tags: ['a', 'b'], active: true, "
    "token: UUID('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')})",
    "CREATE (:Person {id: 2, name: 'Grace', score: 2.25, tags: []})",
    "CREATE (:Person {id: 3, name: 'Edsger'})",
    "MATCH (a:Person {id: 1}), (b:Person {id: 2}) "
    "CREATE (a)-[:Knows {since: 2001, note: 'met'}]->(b)",
    "MATCH (a:Person {id: 2}), (b:Person {id: 3}) "
    "CREATE (a)-[:Knows {since: 2002}]->(b)",
  ):
    connection.execute(statement)
  connection.close()
  database.close()

  writer = LadybugService(
    base_path=str(base),
    node_type=NodeType.WRITER,
    repository_type=RepositoryType.ENTITY,
  )
  yield writer
  writer.db_manager.close_all_connections()


def plain_read(service, cypher):
  """The same statement read straight off the engine."""
  with service.db_manager.get_connection(GRAPH) as connection:
    result = connection.execute(cypher)
    rows = []
    while result.has_next():
      rows.append(integral_decimals_as_int(list(result.get_next())))
    return rows


def count_items(service) -> int:
  return service.execute_query(_query("MATCH (i:Item) RETURN count(i) AS n")).data[0][
    "n"
  ]


class TestReads:
  @pytest.mark.parametrize(
    "cypher",
    [
      "MATCH (p:Person) RETURN p ORDER BY p.id",
      "MATCH (a:Person)-[k:Knows]->(b:Person) RETURN a.name, k, b ORDER BY a.id",
      "MATCH path = (a:Person {id: 1})-[:Knows*1..2]->(b:Person) "
      "RETURN path ORDER BY b.id",
      "MATCH (p:Person) RETURN p.id AS id, p.born, p.seen, p.balance, p.tags, "
      "p.active, p.token ORDER BY id",
      "RETURN [1, 2, 3] AS numbers, ['x', NULL] AS words, [[1], [2, 3]] AS nested",
      "RETURN map(['a', 'b'], [1, 2]) AS lookup, {x: 1, y: 'two', z: [3]} AS record",
      "RETURN union_value(n := 7) AS either, interval('3 days') AS span, "
      "NULL AS nothing, BLOB('\\\\xAA\\\\xBB') AS raw",
      "MATCH (p:Person) RETURN sum(p.id) AS total, count(*) AS people, "
      "collect(p.name) AS names, avg(p.score) AS mean",
      "MATCH (p:Person) WHERE p.id < 0 RETURN p.id",
      "RETURN range(1, 180000) AS r",
      "UNWIND range(1, 8) AS i RETURN i, range(1, 150000) AS r",
      "UNWIND range(1, 10000) AS i RETURN i, repeat('x', 2400) AS text",
    ],
  )
  def test_a_result_under_the_limit_is_what_a_plain_read_returns(self, service, cypher):
    expected = plain_read(service, cypher)

    response = service.execute_query(_query(cypher))
    streamed = [
      row
      for chunk in service.execute_query_streaming(_query(cypher))
      for row in chunk["data"]
    ]

    assert _same([list(row.values()) for row in response.data], expected)
    assert _same(response.data, streamed)

  def test_a_row_past_the_limit_is_refused(self, service):
    with pytest.raises(HTTPException) as refused:
      service.execute_query(_query(MANY_VALUES_IN_ONE_ROW))

    assert refused.value.status_code == 400
    assert refused.value.detail.startswith("The result is larger than 25 MB.")

  def test_a_stream_ends_at_a_row_past_the_limit_with_a_typed_error(self, service):
    chunks = list(service.execute_query_streaming(_query(MANY_VALUES_IN_ONE_ROW)))

    assert len(chunks) == 1
    assert chunks[0]["error_type"] == "ResultTooLarge"
    assert chunks[0]["error"].startswith("The result is larger than 25 MB.")
    assert chunks[0]["is_last_chunk"] and chunks[0]["row_count"] == 0

  @pytest.mark.parametrize(
    "cypher,parameters,engine_words",
    [
      ("RETURN 1 / 0 AS x", None, "Divide by zero"),
      ("RETURN 1 % 0 AS x", None, "Modulo by zero"),
      ("RETURN CAST('abc' AS INT64) AS x", None, "Conversion exception"),
      ("RETURN 9223372036854775807 + 1 AS x", None, "Overflow exception"),
      ("RETURN [1, 2, 3][7] AS x", None, "out of range"),
      ("RETURN list_element(['a'], 0) AS x", None, "1-based position"),
      ("CREATE (:Person {id: 1, name: 'again'})", None, "duplicated primary key"),
      ("MATCH (p:Person) RETURN p.id LIMIT -1", None, "skip/limit"),
      ("MATCH (p:Person) RETURN p.id SKIP -1", None, "skip/limit"),
      ("MATCH (p:Person) RETURN p.id LIMIT 1.5", None, "skip/limit"),
      ("MATCH (p:Person) RETURN p.id LIMIT $n", {"n": "ten"}, "skip/limit"),
      ("MATCH (p:Person) RETURN p.id LIMIT $n", None, "Cannot evaluate $"),
      ("RETURN range(1, 5, 0) AS x", None, "Step of range"),
      ("RETURN list_reduce([], (a, b) -> a + b) AS x", None, "empty list"),
      ("RETURN map_extract(map([1], [2]), 'x') AS x", None, "Unmatched map key"),
      ("RETURN regexp_extract('abc', '(a)', 4) AS x", None, "group index"),
      ("RETURN decode(BLOB('\\xFF\\xFE')) AS x", None, "Failure in decode"),
      ("RETURN repeat('x', 5000000000) AS x", None, "repeat():"),
      ("RETURN lpad('x', 5000000000, 'y') AS x", None, "lpad()/rpad():"),
      ("MATCH (p:Person {id: 1}) DELETE p", None, "DETACH DELETE"),
      (
        "RETURN CAST('Runtime exception: Unable to open database' AS INT64) AS x",
        None,
        "Conversion exception",
      ),
    ],
  )
  def test_a_value_the_statement_cannot_compute_is_the_callers_error(
    self, service, cypher, parameters, engine_words
  ):
    request = QueryRequest(database=GRAPH, cypher=cypher, parameters=parameters)
    with pytest.raises(HTTPException) as refused:
      service.execute_query(request)
    chunks = list(service.execute_query_streaming(request))

    assert refused.value.status_code == 400
    assert engine_words in refused.value.detail
    assert chunks[-1]["error_type"] == "StatementValueError"
    assert engine_words in chunks[-1]["error"]

  @pytest.mark.parametrize(
    "cypher",
    [
      "RETURN error('Conversion exception: not one') AS x",
      "RETURN error('a list_extract(list, index): message') AS x",
    ],
  )
  def test_a_message_is_sorted_by_how_it_starts(self, service, cypher):
    """What a statement puts in an error's text does not sort it."""
    with pytest.raises(HTTPException) as failed:
      service.execute_query(_query(cypher))
    chunks = list(service.execute_query_streaming(_query(cypher)))

    assert failed.value.status_code == 500
    assert chunks[-1]["error_type"] == "RuntimeError"


class TestWrites:
  def test_a_write_returns_what_it_returned_before(self, service):
    before = count_items(service)

    response = service.execute_query(
      _query(
        "UNWIND range(1000001, 1200000) AS i CREATE (t:Item {id: i}) "
        "RETURN collect(t.id) AS ids"
      )
    )

    assert response.row_count == 1
    assert len(response.data[0]["ids"]) == 200_000
    assert count_items(service) == before + 200_000

  def test_a_write_whose_result_is_refused_is_told_the_write_stands(self, service):
    before = count_items(service)

    with pytest.raises(HTTPException) as refused:
      service.execute_query(
        _query(
          "UNWIND range(2000001, 2009500) AS i CREATE (t:Item {id: i}) "
          "RETURN t.id AS id, repeat('x', 3000) AS text"
        )
      )

    assert refused.value.status_code == 400
    assert refused.value.detail.startswith("The statement was applied")
    assert "25 MB" in refused.value.detail
    assert count_items(service) == before + 9_500

  @pytest.mark.asyncio
  async def test_the_write_tool_reports_an_applied_write_as_applied(self, service):
    before = count_items(service)
    mapper = BaseGraphClient.__new__(BaseGraphClient)

    async def run_on_the_engine(cypher, graph_id, parameters=None):
      try:
        return service.execute_query(_query(cypher)).model_dump()
      except HTTPException as answered:
        raise mapper._handle_response_error(
          answered.status_code, {"detail": answered.detail}
        ) from answered

    with (
      patch("robosystems.middleware.mcp.client.GraphClient"),
      patch("robosystems.middleware.mcp.client.httpx.AsyncClient"),
    ):
      client = GraphMCPClient(
        api_base_url="http://engine:8001", graph_id="kg1234567890abcdef_scratch"
      )
    client.graph_client = SimpleNamespace(query=run_on_the_engine)

    result = await WriteCypherTool(client).execute(
      {
        "query": "UNWIND range(3000001, 3009500) AS i CREATE (t:Item {id: i}) "
        "RETURN collect(repeat('x', 3000)) AS texts"
      }
    )

    assert result["success"] is True
    assert result["result_returned"] is False
    assert result["message"].startswith("The statement was applied")
    assert count_items(service) == before + 9_500


class TestWritesThatFail:
  APPLIED = (
    "The statement was applied, but the result is larger than 25 MB and was not "
    "returned."
  )

  @pytest.mark.asyncio
  @pytest.mark.parametrize(
    "query,parameters",
    [
      ("CREATE (t:Item {id: CAST($v AS INT64)}) RETURN t.id", {"v": APPLIED}),
      (f"CREATE (t:Item {{id: CAST('{APPLIED}' AS INT64)}}) RETURN t.id", {}),
    ],
  )
  async def test_a_failed_write_that_carries_the_sentence_is_still_a_failure(
    self, service, query, parameters
  ):
    before = count_items(service)
    mapper = BaseGraphClient.__new__(BaseGraphClient)

    async def run_on_the_engine(cypher, graph_id, parameters=None):
      try:
        return service.execute_query(
          QueryRequest(database=GRAPH, cypher=cypher, parameters=parameters)
        ).model_dump()
      except HTTPException as answered:
        raise mapper._handle_response_error(
          answered.status_code, {"detail": answered.detail}
        ) from answered

    with (
      patch("robosystems.middleware.mcp.client.GraphClient"),
      patch("robosystems.middleware.mcp.client.httpx.AsyncClient"),
    ):
      client = GraphMCPClient(
        api_base_url="http://engine:8001", graph_id="kg1234567890abcdef_scratch"
      )
    client.graph_client = SimpleNamespace(query=run_on_the_engine)

    with pytest.raises(GraphValidationError) as failed:
      await WriteCypherTool(client).execute({"query": query, "parameters": parameters})

    assert str(failed.value).startswith("Write query failed")
    assert count_items(service) == before


class TestReplica:
  def test_a_write_to_a_database_held_read_only_is_a_403(self, tmp_path, monkeypatch):
    database = ladybug.Database(str(tmp_path / f"{GRAPH}.lbdb"))
    connection = ladybug.Connection(database)
    connection.execute("CREATE NODE TABLE Item(id INT64, PRIMARY KEY(id))")
    connection.close()
    database.close()
    monkeypatch.setenv("LBUG_ROLE", "replica")
    replica = LadybugService(
      base_path=str(tmp_path),
      read_only=True,
      node_type=NodeType.SHARED_REPLICA,
      repository_type=RepositoryType.SHARED,
    )
    try:
      with pytest.raises(HTTPException) as refused:
        replica.execute_query(_query("CREATE (:Item {id: 1})"))
      chunks = list(replica.execute_query_streaming(_query("CREATE (:Item {id: 2})")))
      items = replica.execute_query(_query("MATCH (i:Item) RETURN count(i) AS n"))
    finally:
      replica.db_manager.close_all_connections()

    assert refused.value.status_code == 403
    assert chunks[-1]["error_type"] == "ReadOnlyTransaction"
    assert items.data == [{"n": 0}]


def _same(left, right) -> bool:
  """Equal in value and in type, at every level; NaN equals NaN."""
  if type(left) is not type(right):
    return False
  if isinstance(left, float):
    return left == right or (left != left and right != right)
  if isinstance(left, list | tuple):
    return len(left) == len(right) and all(map(_same, left, right, strict=True))
  if isinstance(left, dict):
    return list(left) == list(right) and all(
      _same(left[key], right[key]) for key in left
    )
  return left == right
