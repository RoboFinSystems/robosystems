"""The MemoryService kernel over its Postgres store.

Runs against the test database with a stub embedding service (no model load):
remember, recall ranking and filters, the governance reads, update and forget,
and that one graph never sees another's memories.
"""

import uuid

import pytest
from pydantic import ValidationError

from robosystems.models.api.graphs.operations import RememberOp, UpdateMemoryOp
from robosystems.models.api.memory import (
  MAX_MEMORY_PROVENANCE_CHARS,
  MAX_MEMORY_TAG_CHARS,
  MAX_MEMORY_TAGS,
  MemoryCreateRequest,
  MemoryRecallRequest,
  MemoryUpdateRequest,
)
from robosystems.operations.memory.service import MemoryService, get_memory_service
from robosystems.operations.memory.store import PostgresMemoryStore

DIM = 384
_AXES = {"bank": 0, "payroll": 1, "revenue": 2}


class _StubEmbedder:
  """One axis per known word, so nearness is decided by the word a text holds."""

  def __init__(self):
    self.calls: list[str] = []

  def embed_single(self, text: str) -> list[float]:
    self.calls.append(text)
    vector = [0.0] * DIM
    for word, axis in _AXES.items():
      if word in text.lower():
        vector[axis] = 1.0
    if not any(vector):
      vector[DIM - 1] = 1.0
    return vector


@pytest.fixture
def service(test_db):
  svc = MemoryService(PostgresMemoryStore(session_factory=lambda: test_db))
  svc._embedding_service = _StubEmbedder()  # type: ignore[assignment]
  return svc


@pytest.fixture
def graph_id(sample_graph):
  return sample_graph.graph_id


@pytest.fixture
def other_graph_id(test_db, test_org):
  from robosystems.config.graph_tier import GraphTier
  from robosystems.models.core import Graph

  return Graph.create(
    graph_id=f"kg{uuid.uuid4().hex[:16]}",
    graph_name="Other",
    graph_type="entity",
    org_id=test_org.id,
    session=test_db,
    base_schema="base",
    graph_tier=GraphTier.LADYBUG_STANDARD,
  ).graph_id


def _create(text: str, **fields) -> MemoryCreateRequest:
  return MemoryCreateRequest(text=text, **fields)


_REMEMBER = {"text": "t"}
_UPDATE = {"memory_id": "mem_" + "0" * 32}


@pytest.mark.parametrize(
  ("model", "base"),
  [
    (MemoryCreateRequest, _REMEMBER),
    (RememberOp, _REMEMBER),
    (MemoryUpdateRequest, {}),
    (UpdateMemoryOp, _UPDATE),
  ],
)
class TestFieldLimits:
  def test_ordinary_values_pass(self, model, base):
    request = model(**base, tags=["bank", "fees"], provenance={"run": {"id": 1}})
    assert request.tags == ["bank", "fees"]
    assert request.provenance == {"run": {"id": 1}}
    assert model(**base, tags=None, provenance=None).provenance is None

  @pytest.mark.parametrize(
    "fields",
    [
      {"tags": ["t"] * (MAX_MEMORY_TAGS + 1)},
      {"tags": ["t" * (MAX_MEMORY_TAG_CHARS + 1)]},
      {"provenance": {"note": "x" * MAX_MEMORY_PROVENANCE_CHARS}},
      {"provenance": {"items": [{}] * MAX_MEMORY_PROVENANCE_CHARS}},
    ],
  )
  def test_oversized_values_are_refused(self, model, base, fields):
    with pytest.raises(ValidationError):
      model(**base, **fields)


@pytest.mark.integration
class TestRemember:
  async def test_stores_the_memory_with_its_fields(self, service, graph_id):
    record = await service.remember(
      graph_id,
      _create(
        "Bank fees map to 6100",
        memory_type="policy",
        tags=["mapping"],
        source_ref="doc_1",
        provenance={"run": "r1"},
      ),
      created_by="user_1",
    )

    assert record.id.startswith("mem_") and len(record.id) == 36
    stored = await service.get_memory(graph_id, record.id)
    assert stored == record
    assert stored.text == "Bank fees map to 6100"
    assert stored.memory_type == "policy"
    assert stored.source == "api"
    assert stored.tags == ["mapping"]
    assert stored.source_ref == "doc_1"
    assert stored.provenance == {"run": "r1"}
    assert stored.created_by == "user_1"
    assert stored.created_at == stored.updated_at
    assert stored.created_at.tzinfo is not None
    assert service.embedding_service.calls == ["Bank fees map to 6100"]


@pytest.mark.integration
class TestRecall:
  async def test_ranks_by_nearness_and_scores_one_minus_distance(
    self, service, graph_id
  ):
    bank = await service.remember(graph_id, _create("Bank fees map to 6100"))
    await service.remember(graph_id, _create("Accrue payroll at month end"))

    result = await service.recall(graph_id, MemoryRecallRequest(query="bank charges"))

    assert result.graph_id == graph_id
    assert result.total == 2
    assert result.hits[0].document_id == bank.id
    assert result.hits[0].score == pytest.approx(1.0)
    assert result.hits[0].source_type == "memory"
    assert result.hits[0].snippet == "Bank fees map to 6100"
    assert result.hits[1].score == pytest.approx(0.0)

  async def test_k_bounds_the_hits(self, service, graph_id):
    for text in ("bank one", "bank two", "bank three"):
      await service.remember(graph_id, _create(text))

    result = await service.recall(graph_id, MemoryRecallRequest(query="bank", k=2))

    assert result.total == 2

  async def test_filters_by_type_and_source(self, service, graph_id):
    policy = await service.remember(
      graph_id, _create("bank policy", memory_type="policy", source="mcp")
    )
    await service.remember(graph_id, _create("bank note", memory_type="note"))

    by_type = await service.recall(
      graph_id, MemoryRecallRequest(query="bank", memory_type="policy")
    )
    by_source = await service.recall(
      graph_id, MemoryRecallRequest(query="bank", source="mcp")
    )

    assert [h.document_id for h in by_type.hits] == [policy.id]
    assert [h.document_id for h in by_source.hits] == [policy.id]

  async def test_a_filter_value_is_data_not_sql(self, service, graph_id):
    await service.remember(graph_id, _create("bank note"))

    result = await service.recall(
      graph_id, MemoryRecallRequest(query="bank", memory_type="note' OR '1'='1")
    )

    assert result.hits == []

  async def test_an_empty_graph_recalls_nothing(self, service, graph_id):
    result = await service.recall(graph_id, MemoryRecallRequest(query="anything"))
    assert (result.total, result.hits) == (0, [])


@pytest.mark.integration
class TestGovernance:
  async def test_get_missing_returns_none(self, service, graph_id):
    assert await service.get_memory(graph_id, "mem_" + "0" * 32) is None

  async def test_get_refuses_a_malformed_id(self, service, graph_id):
    with pytest.raises(ValueError):
      await service.get_memory(graph_id, "mem_nothex")

  async def test_list_pages_and_counts_the_filter(self, service, graph_id):
    for i in range(3):
      await service.remember(graph_id, _create(f"note {i}", memory_type="note"))
    await service.remember(graph_id, _create("a policy", memory_type="policy"))

    page = await service.list_memories(graph_id, memory_type="note", limit=2, offset=0)
    rest = await service.list_memories(graph_id, memory_type="note", limit=2, offset=2)

    assert page.total == rest.total == 3
    assert len(page.memories) == 2
    assert len(rest.memories) == 1
    assert {m.memory_type for m in page.memories + rest.memories} == {"note"}

  async def test_forget_deletes_once(self, service, graph_id):
    record = await service.remember(graph_id, _create("bank note"))

    first = await service.forget(graph_id, record.id)
    second = await service.forget(graph_id, record.id)

    assert (first.id, first.deleted) == (record.id, True)
    assert second.deleted is False
    assert await service.get_memory(graph_id, record.id) is None


@pytest.mark.integration
class TestUpdate:
  async def test_a_new_text_is_re_embedded(self, service, graph_id):
    record = await service.remember(
      graph_id, _create("bank note", memory_type="policy", tags=["a"])
    )

    updated = await service.update_memory(
      graph_id, record.id, MemoryUpdateRequest(text="payroll note")
    )

    assert updated.text == "payroll note"
    assert updated.memory_type == "policy"
    assert updated.tags == ["a"]
    assert updated.created_at == record.created_at
    assert updated.updated_at > record.updated_at
    result = await service.recall(graph_id, MemoryRecallRequest(query="payroll"))
    assert result.hits[0].score == pytest.approx(1.0)

  async def test_only_the_fields_set_change(self, service, graph_id):
    record = await service.remember(
      graph_id, _create("bank note", tags=["a"], source_ref="doc_1")
    )
    embedded_before = len(service.embedding_service.calls)

    updated = await service.update_memory(
      graph_id, record.id, MemoryUpdateRequest(tags=None, memory_type="policy")
    )

    assert updated.text == "bank note"
    assert updated.tags is None
    assert updated.memory_type == "policy"
    assert updated.source_ref == "doc_1"
    assert len(service.embedding_service.calls) == embedded_before

  async def test_a_null_text_keeps_the_stored_text(self, service, graph_id):
    record = await service.remember(graph_id, _create("bank note"))

    updated = await service.update_memory(
      graph_id, record.id, MemoryUpdateRequest(text=None, tags=["b"])
    )

    assert updated.text == "bank note"
    assert updated.tags == ["b"]

  async def test_a_missing_memory_is_not_created(self, service, graph_id):
    missing = "mem_" + "0" * 32

    updated = await service.update_memory(
      graph_id, missing, MemoryUpdateRequest(text="bank note")
    )

    assert updated is None
    assert await service.get_memory(graph_id, missing) is None


@pytest.mark.integration
class TestTenancy:
  async def test_one_graph_never_sees_anothers_memories(
    self, service, graph_id, other_graph_id
  ):
    theirs = await service.remember(other_graph_id, _create("bank note"))

    recalled = await service.recall(graph_id, MemoryRecallRequest(query="bank"))
    listed = await service.list_memories(graph_id)
    updated = await service.update_memory(
      graph_id, theirs.id, MemoryUpdateRequest(text="payroll note")
    )
    forgotten = await service.forget(graph_id, theirs.id)

    assert recalled.hits == []
    assert listed.total == 0
    assert await service.get_memory(graph_id, theirs.id) is None
    assert updated is None
    assert forgotten.deleted is False
    kept = await service.get_memory(other_graph_id, theirs.id)
    assert kept is not None and kept.text == "bank note"

  async def test_export_holds_the_graphs_memories_without_vectors(
    self, service, graph_id, other_graph_id
  ):
    mine = await service.remember(
      graph_id, _create("bank note", tags=["a"], provenance={"run": "r1"})
    )
    await service.remember(other_graph_id, _create("payroll note"))

    exported = service.store.export(graph_id)

    assert [m["id"] for m in exported] == [mine.id]
    assert exported[0]["text"] == "bank note"
    assert exported[0]["tags"] == ["a"]
    assert exported[0]["provenance"] == {"run": "r1"}
    assert exported[0]["created_at"] == mine.created_at.isoformat()
    assert "embedding" not in exported[0]


class TestGate:
  def test_returns_none_when_disabled(self, monkeypatch):
    monkeypatch.setattr(
      "robosystems.operations.memory.service.env.SEMANTIC_MEMORY_ENABLED", False
    )
    assert get_memory_service() is None

  def test_returns_a_service_when_enabled(self, monkeypatch):
    monkeypatch.setattr(
      "robosystems.operations.memory.service.env.SEMANTIC_MEMORY_ENABLED", True
    )
    assert isinstance(get_memory_service(), MemoryService)
