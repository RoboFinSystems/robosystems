"""The Graph API's read-only memory export: what the sync to Postgres reads."""

import uuid

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from robosystems.graph_api.core.lance import LanceMemoryStore
from robosystems.graph_api.routers import migration

GRAPH = "kgtestgraph000001"


def _row(text: str) -> dict:
  vector = [0.0] * 384
  vector[0] = 1.0
  return {
    "id": f"mem_{uuid.uuid4().hex}",
    "vector": vector,
    "text": text,
    "created_at_ms": 1_700_000_000_000,
    "updated_at_ms": 1_700_000_000_000,
    "created_by": "user_1",
    "source": "api",
    "memory_type": "note",
    "tags": ["t1"],
    "source_ref": None,
    "provenance": None,
  }


@pytest.fixture
def store(tmp_path, monkeypatch):
  store = LanceMemoryStore(base_path=str(tmp_path / "lance"))
  monkeypatch.setattr(migration, "_memory_store", lambda: store)
  return store


@pytest.fixture
def client(store):
  app = FastAPI()
  app.include_router(migration.router)
  return TestClient(app)


@pytest.mark.unit
class TestMemoryExportRoutes:
  def test_an_instance_with_no_memory_lists_nothing(self, client):
    assert client.get("/migration/memory").json() == {"graphs": []}

  def test_lists_graphs_with_counts(self, client, store):
    store.add_rows(GRAPH, [_row("a"), _row("b")])

    assert client.get("/migration/memory").json() == {
      "graphs": [{"graph_id": GRAPH, "rows": 2}]
    }

  def test_rows_come_with_their_vectors_in_id_order(self, client, store):
    rows = [_row("a"), _row("b"), _row("c")]
    store.add_rows(GRAPH, rows)

    body = client.get(f"/migration/memory/{GRAPH}?limit=2").json()

    assert body["graph_id"] == GRAPH
    assert body["total"] == 3
    ids = sorted(r["id"] for r in rows)
    assert [r["id"] for r in body["rows"]] == ids[:2]
    assert len(body["rows"][0]["vector"]) == 384

    rest = client.get(f"/migration/memory/{GRAPH}?limit=2&after={ids[1]}").json()
    assert [r["id"] for r in rest["rows"]] == ids[2:]

  def test_a_malformed_cursor_is_refused(self, client, store):
    store.add_rows(GRAPH, [_row("a")])
    assert client.get(f"/migration/memory/{GRAPH}?after=nope").status_code == 400

  def test_a_graph_without_memory_exports_nothing(self, client):
    body = client.get(f"/migration/memory/{GRAPH}").json()
    assert body["rows"] == []
    assert body["total"] == 0

  def test_the_export_leaves_the_store_as_it_was(self, client, store):
    store.add_rows(GRAPH, [_row("a")])
    client.get(f"/migration/memory/{GRAPH}")
    assert store.count(GRAPH) == 1

  def test_a_graph_id_that_escapes_the_base_is_refused(self, client):
    assert client.get("/migration/memory/..%2Fother").status_code in (400, 404)

  def test_the_page_size_is_bounded(self, client):
    assert client.get(f"/migration/memory/{GRAPH}?limit=5000").status_code == 422
