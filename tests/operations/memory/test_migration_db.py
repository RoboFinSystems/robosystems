"""The sync that copies a graph's LanceDB memory rows into Postgres."""

import uuid
from datetime import UTC, datetime

import pytest
from sqlalchemy import select

from robosystems.models.core import SemanticMemory
from robosystems.operations.memory.migration import (
  DIFFERS,
  IN_SYNC,
  MISMATCH,
  NO_GRAPH,
  SYNCED,
  compare_graph_memories,
  postgres_counts,
  sync_graph_memories,
)


def _vector(*leading: float) -> list[float]:
  vector = [0.0] * 384
  for i, x in enumerate(leading):
    vector[i] = float(x)
  return vector


def _row(text: str, vector: list[float] | None = None, **overrides) -> dict:
  return {
    "id": f"mem_{uuid.uuid4().hex}",
    "vector": vector or _vector(1.0),
    "text": text,
    "created_at_ms": 1_700_000_000_000,
    "updated_at_ms": 1_700_000_500_000,
    "created_by": "user_1",
    "source": "mcp",
    "memory_type": "policy",
    "tags": ["close", "mapping"],
    "source_ref": "doc_1",
    "provenance": '{"run": "r1"}',
    **overrides,
  }


def _stored(session, graph_id: str) -> list[SemanticMemory]:
  session.expire_all()
  return list(
    session.execute(
      select(SemanticMemory)
      .where(SemanticMemory.graph_id == graph_id)
      .order_by(SemanticMemory.id)
    ).scalars()
  )


@pytest.mark.integration
class TestSyncGraphMemories:
  def test_copies_every_column(self, test_db, sample_graph):
    row = _row("Map bank fees to 6100", _vector(0.25, 0.5))

    result = sync_graph_memories(test_db, sample_graph.graph_id, [row])

    assert result.status == SYNCED
    assert (result.lancedb_rows, result.postgres_rows) == (1, 1)
    assert (result.copied, result.deleted) == (1, 0)
    [memory] = _stored(test_db, sample_graph.graph_id)
    assert memory.id == row["id"]
    assert memory.text == "Map bank fees to 6100"
    assert list(memory.embedding) == row["vector"]
    assert memory.created_at == datetime.fromtimestamp(1_700_000_000, tz=UTC)
    assert memory.updated_at == datetime.fromtimestamp(1_700_000_500, tz=UTC)
    assert memory.created_by == "user_1"
    assert memory.source == "mcp"
    assert memory.memory_type == "policy"
    assert memory.tags == ["close", "mapping"]
    assert memory.source_ref == "doc_1"
    assert memory.provenance == {"run": "r1"}

  def test_the_stored_vector_ranks_recall_as_it_did(self, test_db, sample_graph):
    near, far = _row("near", _vector(1.0, 0.1)), _row("far", _vector(0.0, 1.0))
    sync_graph_memories(test_db, sample_graph.graph_id, [far, near])

    ranked = test_db.execute(
      select(SemanticMemory.text)
      .where(SemanticMemory.graph_id == sample_graph.graph_id)
      .order_by(SemanticMemory.embedding.cosine_distance(_vector(1.0)))
    ).scalars()

    assert list(ranked) == ["near", "far"]

  def test_a_second_sync_changes_nothing(self, test_db, sample_graph):
    rows = [_row("a"), _row("b")]
    sync_graph_memories(test_db, sample_graph.graph_id, rows)

    again = sync_graph_memories(test_db, sample_graph.graph_id, rows)

    assert again.status == SYNCED
    assert (again.postgres_rows, again.copied, again.deleted) == (2, 2, 0)

  def test_an_edited_memory_is_updated_in_place(self, test_db, sample_graph):
    row = _row("first wording")
    sync_graph_memories(test_db, sample_graph.graph_id, [row])

    edited = {**row, "text": "second wording", "vector": _vector(0.0, 1.0)}
    sync_graph_memories(test_db, sample_graph.graph_id, [edited])

    [memory] = _stored(test_db, sample_graph.graph_id)
    assert memory.text == "second wording"
    assert list(memory.embedding) == _vector(0.0, 1.0)

  def test_a_forgotten_memory_is_deleted(self, test_db, sample_graph):
    kept, forgotten = _row("kept"), _row("forgotten")
    sync_graph_memories(test_db, sample_graph.graph_id, [kept, forgotten])

    result = sync_graph_memories(test_db, sample_graph.graph_id, [kept])

    assert (result.status, result.deleted, result.postgres_rows) == (SYNCED, 1, 1)
    assert [m.id for m in _stored(test_db, sample_graph.graph_id)] == [kept["id"]]

  def test_a_graph_with_every_memory_forgotten_ends_empty(self, test_db, sample_graph):
    sync_graph_memories(test_db, sample_graph.graph_id, [_row("a")])

    result = sync_graph_memories(test_db, sample_graph.graph_id, [])

    assert (result.status, result.deleted, result.postgres_rows) == (SYNCED, 1, 0)

  def test_another_graphs_memories_are_not_touched(
    self, test_db, sample_graph, test_org
  ):
    from robosystems.config.graph_tier import GraphTier
    from robosystems.models.core import Graph

    other = Graph.create(
      graph_id=f"kg{uuid.uuid4().hex[:16]}",
      graph_name="Other",
      graph_type="entity",
      org_id=test_org.id,
      session=test_db,
      base_schema="base",
      graph_tier=GraphTier.LADYBUG_STANDARD,
    )
    theirs = _row("theirs")
    sync_graph_memories(test_db, other.graph_id, [theirs])

    sync_graph_memories(test_db, sample_graph.graph_id, [])
    clash = sync_graph_memories(test_db, sample_graph.graph_id, [theirs])

    assert [m.id for m in _stored(test_db, other.graph_id)] == [theirs["id"]]
    assert clash.status == MISMATCH
    assert clash.detail == "an id is held by another graph"

  def test_a_graph_with_no_row_is_left_alone(self, test_db):
    result = sync_graph_memories(test_db, "kgdoesnotexist0000", [_row("orphan")])

    assert result.status == NO_GRAPH
    assert (result.lancedb_rows, result.postgres_rows, result.copied) == (1, 0, 0)

  def test_duplicate_ids_are_a_mismatch(self, test_db, sample_graph):
    row = _row("twice")

    result = sync_graph_memories(test_db, sample_graph.graph_id, [row, dict(row)])

    assert result.status == MISMATCH
    assert result.detail == "1 duplicate id(s) in LanceDB"

  @pytest.mark.parametrize(
    "bad",
    [{"id": "mem_nothex"}, {"vector": [0.0] * 3}, {"vector": None}],
  )
  def test_a_malformed_row_stops_the_sync(self, test_db, sample_graph, bad):
    with pytest.raises(ValueError):
      sync_graph_memories(test_db, sample_graph.graph_id, [{**_row("x"), **bad}])
    test_db.rollback()

  def test_memories_go_with_their_graph(self, test_db, sample_graph):
    graph_id = sample_graph.graph_id
    sync_graph_memories(test_db, graph_id, [_row("a")])

    test_db.delete(sample_graph)
    test_db.commit()

    assert _stored(test_db, graph_id) == []


@pytest.mark.integration
class TestCompare:
  def test_counts_without_writing(self, test_db, sample_graph):
    graph_id = sample_graph.graph_id

    before = compare_graph_memories(test_db, graph_id, lancedb_rows=2)
    sync_graph_memories(test_db, graph_id, [_row("a"), _row("b")])
    after = compare_graph_memories(test_db, graph_id, lancedb_rows=2)

    assert (before.status, before.postgres_rows) == (DIFFERS, 0)
    assert (after.status, after.postgres_rows) == (IN_SYNC, 2)
    assert postgres_counts(test_db)[graph_id] == 2
