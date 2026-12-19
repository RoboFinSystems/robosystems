"""Semantic memory rows in the platform database (``semantic_memories``).

Every statement filters on ``graph_id``: tenancy is the mandatory filter, as it
is for documents. Recall is an exact cosine scan over one graph's rows, so its
ranking has no index to drift from. Each call opens and closes its own session;
the service runs them off the event loop.
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import contextmanager
from datetime import datetime
from typing import Any

from sqlalchemy import delete, func, select, update
from sqlalchemy.orm import Session

from robosystems.db.results import rowcount
from robosystems.models.core.memory import SemanticMemory


class PostgresMemoryStore:
  """CRUD and cosine recall over one graph's memories."""

  def __init__(self, session_factory: Callable[[], Session] | None = None) -> None:
    if session_factory is None:
      from robosystems.database import SessionFactory

      session_factory = SessionFactory
    self._session_factory = session_factory

  @contextmanager
  def _session(self):
    session = self._session_factory()
    try:
      yield session
    finally:
      session.close()

  def add(self, graph_id: str, values: dict[str, Any]) -> SemanticMemory:
    with self._session() as session:
      memory = SemanticMemory(graph_id=graph_id, **values)
      session.add(memory)
      session.commit()
      session.refresh(memory)
      session.expunge(memory)
      return memory

  def get(self, graph_id: str, memory_id: str) -> SemanticMemory | None:
    with self._session() as session:
      memory = session.execute(
        select(SemanticMemory).where(
          SemanticMemory.graph_id == graph_id, SemanticMemory.id == memory_id
        )
      ).scalar_one_or_none()
      if memory is not None:
        session.expunge(memory)
      return memory

  def update(
    self, graph_id: str, memory_id: str, values: dict[str, Any]
  ) -> SemanticMemory | None:
    """Update a memory in place; never inserts, so a memory forgotten between
    the caller's read and this write is not brought back."""
    with self._session() as session:
      memory = session.execute(
        update(SemanticMemory)
        .where(SemanticMemory.graph_id == graph_id, SemanticMemory.id == memory_id)
        .values(**values)
        .returning(SemanticMemory)
      ).scalar_one_or_none()
      session.commit()
      if memory is not None:
        session.refresh(memory)
        session.expunge(memory)
      return memory

  def delete(self, graph_id: str, memory_id: str) -> bool:
    with self._session() as session:
      deleted = rowcount(
        session.execute(
          delete(SemanticMemory).where(
            SemanticMemory.graph_id == graph_id, SemanticMemory.id == memory_id
          )
        )
      )
      session.commit()
      return bool(deleted)

  def search(
    self,
    graph_id: str,
    embedding: list[float],
    *,
    limit: int = 10,
    memory_type: str | None = None,
    source: str | None = None,
  ) -> list[tuple[SemanticMemory, float]]:
    """The nearest memories by cosine distance, nearest first."""
    distance = SemanticMemory.embedding.cosine_distance(embedding)
    statement = _filtered(
      select(SemanticMemory, distance), graph_id, memory_type, source
    )
    with self._session() as session:
      rows = session.execute(statement.order_by(distance).limit(limit)).all()
      session.expunge_all()
      return [(memory, float(d)) for memory, d in rows]

  def list(
    self,
    graph_id: str,
    *,
    memory_type: str | None = None,
    source: str | None = None,
    limit: int = 100,
    offset: int = 0,
  ) -> tuple[list[SemanticMemory], int]:
    """A page of memories, oldest first, and the count the filter matches."""
    with self._session() as session:
      total = (
        session.execute(
          _filtered(
            select(func.count()).select_from(SemanticMemory),
            graph_id,
            memory_type,
            source,
          )
        ).scalar()
        or 0
      )
      memories = list(
        session.execute(
          _filtered(select(SemanticMemory), graph_id, memory_type, source)
          .order_by(SemanticMemory.created_at, SemanticMemory.id)
          .limit(limit)
          .offset(offset)
        ).scalars()
      )
      session.expunge_all()
      return memories, total

  def export(self, graph_id: str) -> list[dict[str, Any]]:
    """Every memory of a graph as plain values, without the embedding: what a
    backup archive carries."""
    with self._session() as session:
      memories = session.execute(
        select(SemanticMemory)
        .where(SemanticMemory.graph_id == graph_id)
        .order_by(SemanticMemory.created_at, SemanticMemory.id)
      ).scalars()
      return [
        {
          "id": m.id,
          "text": m.text,
          "memory_type": m.memory_type,
          "source": m.source,
          "tags": m.tags,
          "source_ref": m.source_ref,
          "provenance": m.provenance,
          "created_by": m.created_by,
          "created_at": _iso(m.created_at),
          "updated_at": _iso(m.updated_at),
        }
        for m in memories
      ]

  def delete_graph(self, graph_id: str, session: Session) -> int:
    """Delete every memory of a graph inside the caller's transaction."""
    return (
      rowcount(
        session.execute(
          delete(SemanticMemory).where(SemanticMemory.graph_id == graph_id)
        )
      )
      or 0
    )


def _filtered(statement, graph_id: str, memory_type: str | None, source: str | None):
  statement = statement.where(SemanticMemory.graph_id == graph_id)
  if memory_type:
    statement = statement.where(SemanticMemory.memory_type == memory_type)
  if source:
    statement = statement.where(SemanticMemory.source == source)
  return statement


def _iso(value: datetime | None) -> str | None:
  return value.isoformat() if value is not None else None
