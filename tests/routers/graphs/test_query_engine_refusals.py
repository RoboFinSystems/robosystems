"""Whose error it is on the public Cypher route, with the engine's real answers.

A statement the engine refuses is the caller's: a 4xx in the engine's words,
counted by no breaker. A graph the engine cannot open is a fault: a 500 with a
generic detail, and it counts.

Each error is produced by the Graph API's own service on a real database and
mapped by the client's own code, then raised where the client would raise it.
"""

import asyncio
from unittest.mock import AsyncMock, patch

import ladybug
import pytest
from fastapi import HTTPException
from httpx import AsyncClient

from robosystems.graph_api.client.base import BaseGraphClient
from robosystems.graph_api.client.exceptions import GraphClientError
from robosystems.graph_api.core.ladybug import LadybugService
from robosystems.graph_api.models.database import QueryRequest
from robosystems.middleware.auth.jwt import create_jwt_token
from robosystems.middleware.graph.types import NodeType, RepositoryType
from robosystems.models.core import User
from robosystems.routers.graphs.query import execute as execute_module

READABLE = "kgreadable"
UNREADABLE = "kgunreadable"


@pytest.fixture(scope="module")
def engine_answer(tmp_path_factory):
  """``engine_answer(cypher, database)``: what the Graph API's client raises
  for the statement, or None when the engine answers it."""
  base = tmp_path_factory.mktemp("graphs")
  for name in (READABLE, UNREADABLE):
    database = ladybug.Database(str(base / f"{name}.lbdb"), buffer_pool_size=64 << 20)
    connection = ladybug.Connection(database)
    connection.execute(
      "CREATE NODE TABLE Person(id INT64, name STRING, PRIMARY KEY(id))"
    )
    connection.execute("CREATE (:Person {id: 1, name: 'Ada'})")
    connection.close()
    database.close()
  unreadable = base / f"{UNREADABLE}.lbdb"
  unreadable.write_bytes(b"\x00" * unreadable.stat().st_size)

  service = LadybugService(
    base_path=str(base),
    node_type=NodeType.WRITER,
    repository_type=RepositoryType.ENTITY,
  )
  mapper = BaseGraphClient.__new__(BaseGraphClient)

  def answer(cypher: str, database: str = READABLE):
    try:
      service.execute_query(QueryRequest(database=database, cypher=cypher))
    except HTTPException as answered:
      return mapper._handle_response_error(
        answered.status_code, {"detail": answered.detail}
      )
    return None

  yield answer
  service.db_manager.close_all_connections()


async def _post(async_client, test_user, graph, outcome, headers=None):
  repository = AsyncMock()
  if isinstance(outcome, Exception):
    repository.execute_query = AsyncMock(side_effect=outcome)
  else:
    repository.execute_query = AsyncMock(return_value=outcome)
  repository.execute_query_streaming = None
  with patch(
    "robosystems.routers.graphs.query.execute.get_universal_repository",
    return_value=repository,
  ):
    return await async_client.post(
      f"/v1/graphs/{graph['user_graph'].graph_id}/query/cypher?mode=sync",
      json={"query": "MATCH (p:Person) RETURN p.name AS name"},
      headers={
        "Authorization": f"Bearer {create_jwt_token(test_user.id)}",
        **(headers or {}),
      },
    )


@pytest.fixture(autouse=True)
def _a_closed_breaker():
  execute_module.circuit_breaker.circuits.clear()
  yield
  execute_module.circuit_breaker.circuits.clear()


@pytest.mark.asyncio
@pytest.mark.parametrize(
  "cypher,engine_words",
  [
    ("RETURN range(1, 400000) AS r", "The result is larger than 25 MB."),
    ("MATCH (n:Nothing) RETURN n", "Binder exception"),
    ("MATCH (p:Person) RETURN p.name AS", "Parser exception"),
    ("RETURN 1 / 0 AS x", "Divide by zero"),
    ("MATCH (p:Person) RETURN CAST(p.name AS INT64) AS x", "Conversion exception"),
    ("RETURN 9223372036854775807 + 1 AS x", "Overflow exception"),
    ("CREATE (:Person {id: 1, name: 'again'})", "duplicated primary key"),
    ("MATCH (p:Person) RETURN p.name LIMIT -1", "skip/limit"),
    ("RETURN range(1, 5, 0) AS r", "Step of range"),
    ("RETURN list_reduce([], (a, b) -> a + b) AS r", "empty list"),
  ],
)
async def test_a_statement_the_engine_refuses_is_a_400_and_never_counts(
  async_client: AsyncClient,
  test_user: User,
  test_graph_with_credits: dict,
  engine_answer,
  cypher,
  engine_words,
):
  refusal = engine_answer(cypher)
  assert isinstance(refusal, GraphClientError), refusal

  for _ in range(6):
    response = await _post(async_client, test_user, test_graph_with_credits, refusal)
    assert response.status_code == 400, response.text
    assert engine_words in response.json()["detail"]

  answered = await _post(
    async_client, test_user, test_graph_with_credits, [{"name": "Ada"}]
  )
  assert answered.status_code == 200, answered.text


@pytest.mark.asyncio
async def test_a_write_sent_as_a_read_is_a_403(
  async_client: AsyncClient, test_user: User, test_graph_with_credits: dict
):
  detail = "This statement writes and was submitted as a read."
  response = await _post(
    async_client,
    test_user,
    test_graph_with_credits,
    GraphClientError(detail, 403, {"detail": detail}),
  )

  assert response.status_code == 403, response.text
  assert response.json()["detail"] == detail


@pytest.mark.asyncio
async def test_the_answer_is_the_same_for_an_interactive_caller(
  async_client: AsyncClient,
  test_user: User,
  test_graph_with_credits: dict,
  engine_answer,
):
  response = await _post(
    async_client,
    test_user,
    test_graph_with_credits,
    engine_answer("RETURN 1 / 0 AS x"),
    headers={"User-Agent": "Mozilla/5.0", "Accept": "text/html,application/json"},
  )

  assert response.status_code == 400, response.text
  assert "Divide by zero" in response.text


@pytest.mark.asyncio
async def test_a_graph_the_engine_cannot_open_is_a_fault_and_counts(
  async_client: AsyncClient,
  test_user: User,
  test_graph_with_credits: dict,
  engine_answer,
):
  fault = engine_answer("MATCH (p:Person) RETURN p.name AS name", UNREADABLE)
  assert fault is not None and not isinstance(fault, GraphClientError), fault

  statuses, details = [], set()
  for _ in range(7):
    response = await _post(async_client, test_user, test_graph_with_credits, fault)
    statuses.append(response.status_code)
    details.add(response.json()["detail"])

  assert statuses[:5] == [500] * 5
  assert statuses[5:] == [503] * 2
  assert not any("Lbug" in detail or "database file" in detail for detail in details)


@pytest.mark.asyncio
async def test_a_refused_statement_closes_a_circuit_it_was_the_probe_for(
  async_client: AsyncClient,
  test_user: User,
  test_graph_with_credits: dict,
  engine_answer,
):
  fault = engine_answer("MATCH (p:Person) RETURN p.name AS name", UNREADABLE)
  for _ in range(5):
    await _post(async_client, test_user, test_graph_with_credits, fault)

  with patch.object(execute_module.circuit_breaker, "recovery_timeout", 1):
    await asyncio.sleep(1.1)
    refused = await _post(
      async_client, test_user, test_graph_with_credits, engine_answer("RETURN 1 / 0")
    )
    answered = await _post(
      async_client, test_user, test_graph_with_credits, [{"name": "Ada"}]
    )

  assert refused.status_code == 400, refused.text
  assert answered.status_code == 200, answered.text


@pytest.mark.asyncio
async def test_a_database_the_engine_cannot_find_is_still_a_fault(
  async_client: AsyncClient, test_user: User, test_graph_with_credits: dict
):
  response = await _post(
    async_client,
    test_user,
    test_graph_with_credits,
    GraphClientError("Database 'kg' not found", 404, {"detail": "not found"}),
  )

  assert response.status_code == 500, response.text
  assert "not found" not in response.text
