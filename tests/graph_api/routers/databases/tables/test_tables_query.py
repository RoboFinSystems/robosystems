"""Tests for graph API DuckDB query endpoint."""

import json
from types import SimpleNamespace

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from robosystems.graph_api.core.duckdb.manager import TableQueryResponse
from robosystems.graph_api.routers.databases.tables import query


@pytest.fixture
def client(monkeypatch):
  app = FastAPI()
  app.include_router(query.router)

  fake_manager = SimpleNamespace(
    query_table=None,
    query_table_streaming=None,
    execute_write=None,
  )
  monkeypatch.setattr(query, "table_manager", fake_manager)

  test_client = TestClient(app)
  test_client.fake_manager = fake_manager
  return test_client


def test_query_tables_json_response(client):
  client.fake_manager.query_table = lambda req: TableQueryResponse(
    columns=["id"],
    rows=[[1]],
    execution_time_ms=10.0,
    row_count=1,
  )

  response = client.post(
    "/databases/graph-123/tables/query",
    json={"graph_id": "graph-ignored", "sql": "SELECT 1 AS id"},
  )

  assert response.status_code == 200
  payload = response.json()
  assert payload["row_count"] == 1
  assert payload["columns"] == ["id"]


def test_execute_table_write_json_response(client):
  # /tables/execute runs on the read-write connection — DDL/writes are allowed,
  # unlike the read-only /tables/query surface — so internal materialization
  # and ingestion can run CREATE TABLE AS / INSERT / DELETE.
  captured = {}

  def _execute_write(req):
    captured["sql"] = req.sql
    return TableQueryResponse(
      columns=["Count"],
      rows=[[3]],
      execution_time_ms=12.0,
      row_count=1,
    )

  client.fake_manager.execute_write = _execute_write

  response = client.post(
    "/databases/graph-123/tables/execute",
    json={
      "graph_id": "graph-ignored",
      "sql": 'CREATE OR REPLACE TABLE "Event" AS SELECT 1 AS id',
    },
  )

  assert response.status_code == 200
  assert captured["sql"].startswith("CREATE OR REPLACE TABLE")
  assert response.json()["row_count"] == 1


def test_execute_table_write_error(client):
  def _raise(req):
    raise RuntimeError("boom")

  client.fake_manager.execute_write = _raise

  response = client.post(
    "/databases/graph-123/tables/execute",
    json={"graph_id": "graph-ignored", "sql": "INSERT INTO t VALUES (1)"},
  )

  assert response.status_code == 400


def test_query_tables_streaming_ndjson(client):
  chunks = [
    {
      "chunk_index": 0,
      "rows": [[1]],
      "row_count": 1,
      "total_rows_sent": 1,
      "is_last_chunk": False,
      "execution_time_ms": 5,
    },
    {
      "chunk_index": 1,
      "rows": [[2]],
      "row_count": 1,
      "total_rows_sent": 2,
      "is_last_chunk": True,
      "execution_time_ms": 9,
    },
  ]

  client.fake_manager.query_table_streaming = lambda req, chunk_size: iter(chunks)

  response = client.post(
    "/databases/graph-123/tables/query",
    json={"graph_id": "graph-ignored", "sql": "SELECT id FROM Entity"},
    headers={"accept": "application/x-ndjson"},
  )

  assert response.status_code == 200
  assert response.headers["X-Streaming"] == "true"

  lines = [line for line in response.text.strip().split("\n") if line]
  assert len(lines) == 2
  payload0 = json.loads(lines[0])
  assert payload0["rows"] == [[1]]


def test_query_tables_error(client):
  def _raise(req):
    raise HTTPException(status_code=400, detail="Query failed: Catalog Error")

  client.fake_manager.query_table = _raise

  response = client.post(
    "/databases/graph-123/tables/query",
    json={"graph_id": "graph-ignored", "sql": "SELECT * FROM Missing"},
  )

  assert response.status_code == 400
  assert response.json()["detail"] == "Query failed: Catalog Error"


def test_query_tables_fault(client):
  def _raise(req):
    raise RuntimeError("unexpected")

  client.fake_manager.query_table = _raise

  response = client.post(
    "/databases/graph-123/tables/query",
    json={"graph_id": "graph-ignored", "sql": "SELECT * FROM Missing"},
  )

  assert response.status_code == 500
  assert "failed" in response.json()["detail"].lower()


def _sse_events(text: str) -> list[tuple[str, dict]]:
  events = []
  for block in text.replace("\r\n", "\n").strip().split("\n\n"):
    fields = dict(line.split(": ", 1) for line in block.split("\n") if ": " in line)
    if "event" in fields:
      events.append((fields["event"], json.loads(fields["data"])))
  return events


def test_query_tables_sse_progress_without_known_total(client):
  chunks = [
    {
      "chunk_index": 0,
      "rows": [[1]] * 10,
      "row_count": 10,
      "total_rows_sent": 10,
      "is_last_chunk": False,
      "execution_time_ms": 5,
    },
    {
      "chunk_index": 1,
      "rows": [[2]] * 5,
      "row_count": 5,
      "total_rows_sent": 15,
      "is_last_chunk": True,
      "execution_time_ms": 9,
    },
  ]
  client.fake_manager.query_table_streaming = lambda req, chunk_size: iter(chunks)

  response = client.post(
    "/databases/graph-123/tables/query",
    json={"graph_id": "graph-ignored", "sql": "SELECT id FROM Entity"},
    headers={"accept": "text/event-stream"},
  )

  events = _sse_events(response.text)
  progress = [data for name, data in events if name == "progress"]
  assert [p["progress_percent"] for p in progress] == [None, 100]
  [completed] = [data for name, data in events if name == "completed"]
  assert completed["total_rows"] == 15
