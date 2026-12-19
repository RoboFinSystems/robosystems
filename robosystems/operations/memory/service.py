"""Per-graph semantic memory kernel (rows in the platform database).

Embeds locally and persists through ``PostgresMemoryStore``. Recall filters are
typed fields the store turns into bound parameters; callers never pass a
predicate.
"""

from __future__ import annotations

import asyncio
import re
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from robosystems.config import env
from robosystems.logger import logger
from robosystems.models.api.memory import (
  MemoryCreateRequest,
  MemoryDeleteResponse,
  MemoryListResponse,
  MemoryRecallRequest,
  MemoryRecord,
  MemoryUpdateRequest,
)
from robosystems.models.api.search import SearchHit, SearchResponse
from robosystems.operations.memory.store import PostgresMemoryStore

if TYPE_CHECKING:
  from robosystems.models.core.memory import SemanticMemory
  from robosystems.operations.search.embeddings import EmbeddingService


MEMORY_ID_PATTERN = r"^mem_[0-9a-f]{32}$"
_MEMORY_ID_RE = re.compile(MEMORY_ID_PATTERN)


def require_memory_id(memory_id: str) -> str:
  """A memory id names one row of this graph's store and nothing else.

  Checked on every surface before it reaches the store.
  """
  if not isinstance(memory_id, str) or not _MEMORY_ID_RE.fullmatch(memory_id):
    raise ValueError("memory_id must look like mem_<32 hex characters>")
  return memory_id


class MemoryService:
  """Per-graph semantic memory: remember / recall / forget + governance reads."""

  def __init__(self, store: PostgresMemoryStore | None = None) -> None:
    self.store = store or PostgresMemoryStore()
    self._embedding_service: EmbeddingService | None = None

  @property
  def embedding_service(self) -> EmbeddingService:
    """Shared with search; loaded lazily."""
    if self._embedding_service is None:
      from robosystems.operations.search.embeddings import get_embedding_service

      self._embedding_service = get_embedding_service()
      logger.info("Loaded EmbeddingService for memory")
    return self._embedding_service

  # ---------------------------------------------------------------------------
  # Writes
  # ---------------------------------------------------------------------------

  async def remember(
    self, graph_id: str, request: MemoryCreateRequest, *, created_by: str | None = None
  ) -> MemoryRecord:
    vector = await self._embed(request.text)
    now = datetime.now(UTC)
    values: dict[str, Any] = {
      "id": f"mem_{uuid4().hex}",
      "embedding": vector,
      "text": request.text,
      "created_at": now,
      "updated_at": now,
      "created_by": created_by,
      "source": request.source,
      "memory_type": request.memory_type,
      "tags": request.tags,
      "source_ref": request.source_ref,
      "provenance": request.provenance,
    }
    memory = await asyncio.to_thread(self.store.add, graph_id, values)
    return _to_record(memory)

  async def update_memory(
    self, graph_id: str, memory_id: str, request: MemoryUpdateRequest
  ) -> MemoryRecord | None:
    """Only the fields the request sets change. A new text is re-embedded, so
    the vector tracks the text."""
    memory_id = require_memory_id(memory_id)
    fields = request.model_fields_set
    values: dict[str, Any] = {"updated_at": datetime.now(UTC)}
    if request.text is not None:
      values["text"] = request.text
      values["embedding"] = await self._embed(request.text)
    for field in ("memory_type", "tags", "source_ref", "provenance"):
      if field in fields:
        values[field] = getattr(request, field)

    memory = await asyncio.to_thread(self.store.update, graph_id, memory_id, values)
    return _to_record(memory) if memory is not None else None

  async def forget(self, graph_id: str, memory_id: str) -> MemoryDeleteResponse:
    memory_id = require_memory_id(memory_id)
    deleted = await asyncio.to_thread(self.store.delete, graph_id, memory_id)
    return MemoryDeleteResponse(id=memory_id, deleted=deleted)

  # ---------------------------------------------------------------------------
  # Reads
  # ---------------------------------------------------------------------------

  async def recall(self, graph_id: str, request: MemoryRecallRequest) -> SearchResponse:
    vector = await self._embed(request.query)
    found = await asyncio.to_thread(
      lambda: self.store.search(
        graph_id,
        vector,
        limit=request.k,
        memory_type=request.memory_type,
        source=request.source,
      )
    )
    hits = [_to_hit(memory, distance) for memory, distance in found]
    return SearchResponse(
      total=len(hits), hits=hits, query=request.query, graph_id=graph_id
    )

  async def get_memory(self, graph_id: str, memory_id: str) -> MemoryRecord | None:
    memory_id = require_memory_id(memory_id)
    memory = await asyncio.to_thread(self.store.get, graph_id, memory_id)
    return _to_record(memory) if memory is not None else None

  async def list_memories(
    self,
    graph_id: str,
    *,
    memory_type: str | None = None,
    source: str | None = None,
    limit: int = 100,
    offset: int = 0,
  ) -> MemoryListResponse:
    memories, total = await asyncio.to_thread(
      lambda: self.store.list(
        graph_id,
        memory_type=memory_type,
        source=source,
        limit=limit,
        offset=offset,
      )
    )
    return MemoryListResponse(
      total=total, memories=[_to_record(m) for m in memories], graph_id=graph_id
    )

  # ---------------------------------------------------------------------------
  # Helpers
  # ---------------------------------------------------------------------------

  async def _embed(self, text: str) -> list[float]:
    # fastembed is synchronous CPU work — keep it off the event loop.
    return await asyncio.to_thread(self.embedding_service.embed_single, text)


def get_memory_service() -> MemoryService | None:
  """Return a MemoryService, or None when the feature is disabled."""
  if not env.SEMANTIC_MEMORY_ENABLED:
    return None
  return MemoryService()


def _to_record(memory: SemanticMemory) -> MemoryRecord:
  return MemoryRecord(
    id=memory.id,
    text=memory.text,
    source=memory.source,
    memory_type=memory.memory_type,
    tags=memory.tags,
    source_ref=memory.source_ref,
    provenance=memory.provenance,
    created_by=memory.created_by,
    created_at=memory.created_at,
    updated_at=memory.updated_at,
  )


def _to_hit(memory: SemanticMemory, distance: float) -> SearchHit:
  return SearchHit(
    document_id=memory.id,
    score=1.0 - distance,
    source_type="memory",
    snippet=memory.text,
    tags=memory.tags,
  )
