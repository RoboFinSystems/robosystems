"""Whose error it is on the SQL route, with the staging engine's real answers.

A statement the engine refuses is the caller's: a 400 in the engine's words,
counted by no breaker. A staging database the engine cannot read is a fault: a
5xx with a generic detail, and it counts.

The real table manager answers through the Graph API's own route, and its
response is mapped by the client's own code, before the public route sees it.
"""

import asyncio
import socket
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import duckdb
import pytest
import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from robosystems.graph_api.client import GraphClient
from robosystems.graph_api.client.base import BaseGraphClient
from robosystems.graph_api.core.duckdb import manager as manager_module
from robosystems.graph_api.core.duckdb.manager import DuckDBTableManager
from robosystems.graph_api.core.duckdb.pool import DuckDBConnectionPool
from robosystems.graph_api.routers.databases.tables import query as staging_route
from robosystems.models.api.graphs.tables import SqlStatementRequest
from robosystems.routers.graphs.query import sql as sql_module

GRAPH_ID = "kgsqlrefusal00000a"


@pytest.fixture
def staging(tmp_path, monkeypatch):
  """A staging database behind the Graph API's route and the client's mapping.
  Returns ``run(sql)``, the public route's answer, and the database file."""
  pool = DuckDBConnectionPool(base_path=str(tmp_path))
  with patch.object(pool, "_configure_connection"):
    with pool.get_connection(GRAPH_ID) as conn:
      conn.execute(
        "CREATE TABLE Entity AS SELECT range AS id, 'name ' || range AS name, "
        "[]::BIGINT[] AS tags FROM range(20000)"
      )
  pool.close_database_connections(GRAPH_ID)

  app = FastAPI()
  app.include_router(staging_route.router)
  monkeypatch.setattr(staging_route, "table_manager", DuckDBTableManager())
  graph_api = TestClient(app)
  mapper = BaseGraphClient.__new__(BaseGraphClient)

  async def query_table(graph_id, sql, parameters=None, timeout=None):
    response = graph_api.post(
      f"/databases/{graph_id}/tables/query", json={"graph_id": graph_id, "sql": sql}
    )
    if response.status_code >= 400:
      raise mapper._handle_response_error(response.status_code, response.json())
    return response.json()

  client = MagicMock()
  client.query_table = query_table

  async def run(sql: str):
    return await sql_module.execute_sql(
      full_request=MagicMock(),
      graph_id=GRAPH_ID,
      request=SqlStatementRequest(sql=sql),
      current_user=MagicMock(id="usr_sqlrefusal"),
      _rate_limit=None,
      db=MagicMock(),
    )

  sql_module.circuit_breaker.circuits.clear()
  with (
    patch(
      "robosystems.graph_api.core.duckdb.manager.get_duckdb_pool", return_value=pool
    ),
    patch("robosystems.middleware.billing.enforcement.require_graph_access"),
    patch(
      "robosystems.routers.graphs.query.sql.get_universal_repository",
      new=AsyncMock(return_value=MagicMock()),
    ),
    patch(
      "robosystems.graph_api.client.factory.get_graph_client",
      new=AsyncMock(return_value=client),
    ),
  ):
    yield run, next(Path(tmp_path).rglob("*.duckdb"))
  sql_module.circuit_breaker.circuits.clear()


@pytest.mark.parametrize(
  "sql,engine_words",
  [
    ("SELECT * FORM Entity", "Parser Error"),
    ("SELECT * FROM Nothing", "Catalog Error"),
    ("SELECT nothing FROM Entity", "Binder Error"),
    ("SELECT CAST(name AS INTEGER) FROM Entity", "Conversion Error"),
    (
      "SELECT repeat('x', 4000) AS wide FROM Entity",
      "The result is larger than 25 MB.",
    ),
    ("DROP TABLE Entity", "Only read-only SELECT/WITH queries"),
    ("SELECT * FROM postgres_scan('a', 'b', 'c')", "postgres_scanner"),
    ("SELECT list_reduce(tags, (a, b) -> a + b) FROM Entity", "empty input list"),
    ("SELECT INTERVAL 9000000 YEAR AS span", "too large"),
    ("SELECT currval('nothing')", "does not exist"),
    (
      "SELECT 'IO Error: Corrupt database file' || CAST(name AS INTEGER) FROM Entity",
      "Conversion Error",
    ),
    ("SELECT error('INTERNAL Error: unreachable')", "INTERNAL Error: unreachable"),
  ],
)
async def test_a_statement_the_engine_refuses_is_the_callers_and_never_counts(
  staging, sql, engine_words
):
  run, _ = staging
  for _ in range(8):
    with pytest.raises(HTTPException) as refused:
      await run(sql)
    assert refused.value.status_code == 400
    assert engine_words in refused.value.detail

  assert (await run("SELECT count(*) AS n FROM Entity")).rows == [[20000]]


async def test_a_database_the_engine_cannot_read_is_a_fault_and_counts(staging):
  run, database_file = staging
  database_file.write_bytes(b"\x00" * 8192)

  statuses, details = [], set()
  for _ in range(8):
    with pytest.raises(HTTPException) as failed:
      await run("SELECT * FROM Entity")
    statuses.append(failed.value.status_code)
    details.add(failed.value.detail)

  assert statuses[:5] == [500] * 5
  assert statuses[5:] == [503] * 3
  assert details == {
    "Query failed",
    f"Circuit breaker open for table_query on {GRAPH_ID}",
  }


async def _eight(run, sql):
  statuses, details = [], set()
  for _ in range(8):
    with pytest.raises(HTTPException) as failed:
      await run(sql)
    statuses.append(failed.value.status_code)
    details.add(failed.value.detail)
  return statuses, details


FAULT_THEN_CLOSED = [500] * 5 + [503] * 3


async def test_a_database_damaged_behind_its_header_is_a_fault_and_counts(staging):
  run, database_file = staging
  size = database_file.stat().st_size
  with open(database_file, "r+b") as damaged:
    damaged.seek(size // 2)
    damaged.write(bytes(range(256)) * (size // 1024))

  statuses, details = await _eight(run, "SELECT sum(id), max(name) FROM Entity")

  assert statuses == FAULT_THEN_CLOSED
  assert "Query failed" in details


async def test_a_database_another_handle_holds_is_a_fault_and_counts(staging):
  run, database_file = staging
  other = duckdb.connect(str(database_file))
  try:
    statuses, _ = await _eight(run, "SELECT count(*) FROM Entity")
  finally:
    other.close()

  assert statuses == FAULT_THEN_CLOSED


async def test_an_internal_error_of_the_engine_is_a_fault_and_counts(staging):
  run, _ = staging

  statuses, details = await _eight(run, "SELECT * FROM repeat_row(1, num_rows=-1)")

  assert statuses == FAULT_THEN_CLOSED
  assert not any("INTERNAL" in detail for detail in details)


async def test_a_read_interrupted_from_outside_is_a_fault_and_counts(staging):
  run, _ = staging
  pool = manager_module.get_duckdb_pool()
  open_connection = pool.get_readonly_connection

  @contextmanager
  def interrupted(graph_id):
    with open_connection(graph_id) as conn:
      timer = threading.Timer(0.2, conn.interrupt)
      timer.start()
      try:
        yield conn
      finally:
        timer.cancel()

  with patch.object(pool, "get_readonly_connection", interrupted):
    statuses, _ = await _eight(
      run, "SELECT sum(a.range % 7) FROM range(100000000000) a"
    )

  assert statuses == FAULT_THEN_CLOSED


async def test_a_refused_statement_closes_a_circuit_it_was_the_probe_for(staging):
  run, database_file = staging
  healthy = database_file.read_bytes()
  database_file.write_bytes(b"\x00" * 8192)
  await _eight(run, "SELECT * FROM Entity")
  database_file.write_bytes(healthy)

  with patch.object(sql_module.circuit_breaker, "recovery_timeout", 1):
    await asyncio.sleep(1.1)
    with pytest.raises(HTTPException) as refused:
      await run("SELECT * FORM Entity")
    assert refused.value.status_code == 400

    assert (await run("SELECT count(*) AS n FROM Entity")).rows == [[20000]]


async def test_a_statement_past_the_time_limit_is_a_408_and_runs_once(
  staging, monkeypatch
):
  """Through the Graph API served over HTTP and the real client, with the
  limit and the client's wait shortened together."""
  run, _ = staging
  monkeypatch.setattr(manager_module, "QUERY_TIMEOUT_SECONDS", 1)
  monkeypatch.setattr(sql_module, "STAGING_QUERY_TIMEOUT_SECONDS", 1)
  monkeypatch.setattr(sql_module, "STAGING_QUERY_ANSWER_MARGIN_SECONDS", 3)

  answered = []
  app = FastAPI()

  @app.middleware("http")
  async def record(request, call_next):
    response = await call_next(request)
    answered.append(response.status_code)
    return response

  app.include_router(staging_route.router)
  listener = socket.socket()
  listener.bind(("127.0.0.1", 0))
  server = uvicorn.Server(uvicorn.Config(app, log_level="warning"))
  thread = threading.Thread(target=lambda: server.run(sockets=[listener]), daemon=True)
  thread.start()
  client = GraphClient(
    base_url=f"http://127.0.0.1:{listener.getsockname()[1]}", api_key="k"
  )
  try:
    for _ in range(50):
      if server.started:
        break
      await asyncio.sleep(0.1)
    with patch(
      "robosystems.graph_api.client.factory.get_graph_client",
      new=AsyncMock(return_value=client),
    ):
      started = time.monotonic()
      with pytest.raises(HTTPException) as timed_out:
        await run("SELECT sum(a.range % 7) FROM range(100000000000) a")
      waited = time.monotonic() - started
  finally:
    await client.close()
    server.should_exit = True
    thread.join(timeout=5)

  assert timed_out.value.status_code == 408
  assert timed_out.value.detail == "The statement ran past the time limit."
  assert answered == [408]
  assert waited < 3


async def test_a_graph_that_is_not_found_does_not_close_the_route(staging):
  run, _ = staging
  with patch(
    "robosystems.routers.graphs.query.sql.get_universal_repository",
    new=AsyncMock(return_value=None),
  ):
    for _ in range(8):
      with pytest.raises(HTTPException) as missing:
        await run("SELECT 1")
      assert missing.value.status_code == 404
