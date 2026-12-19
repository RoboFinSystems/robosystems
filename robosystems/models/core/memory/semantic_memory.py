"""Semantic memory rows: one per remembered text, keyed by graph.

One table for every graph, with tenancy as a mandatory filter (the documents
pattern). Written and read by ``operations/memory``.
"""

from datetime import datetime
from typing import Any

from pgvector.sqlalchemy import Vector
from sqlalchemy import DateTime, ForeignKey, Index, String, Text
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.database import Model

EMBEDDING_DIM = 384


class SemanticMemory(Model):
  """One memory of a graph, with the embedding recall ranks by."""

  __tablename__ = "semantic_memories"
  __table_args__ = (Index("idx_semantic_memories_graph", "graph_id"),)

  # mem_<32 hex>, minted by the memory service.
  id: Mapped[str] = mapped_column(String, primary_key=True)
  graph_id: Mapped[str] = mapped_column(
    String, ForeignKey("graphs.graph_id", ondelete="CASCADE"), nullable=False
  )
  # No vector index: recall filters by graph_id and orders one graph's rows by
  # cosine distance, an exact scan.
  embedding: Mapped[list[float]] = mapped_column(Vector(EMBEDDING_DIM), nullable=False)
  text: Mapped[str] = mapped_column(Text, nullable=False)
  created_at: Mapped[datetime | None] = mapped_column(
    DateTime(timezone=True), nullable=True
  )
  updated_at: Mapped[datetime | None] = mapped_column(
    DateTime(timezone=True), nullable=True
  )
  created_by: Mapped[str | None] = mapped_column(String, nullable=True)
  source: Mapped[str | None] = mapped_column(String, nullable=True)
  memory_type: Mapped[str | None] = mapped_column(String, nullable=True)
  tags: Mapped[list[str] | None] = mapped_column(ARRAY(String), nullable=True)
  source_ref: Mapped[str | None] = mapped_column(String, nullable=True)
  provenance: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)

  def __repr__(self) -> str:
    return f"<SemanticMemory {self.id} graph={self.graph_id}>"
