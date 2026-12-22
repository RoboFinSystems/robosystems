"""Document model for user graph document management.

Documents represent user-uploaded or connection-synced text content stored
in PostgreSQL as the source of truth. Search reads the sections derived from
it (``section.py``).

A document can instead be a stored file (a bank statement PDF): the bytes
live in the user-data bucket under the graph's prefix, the row carries what
identifies them, and nothing is indexed. A stored file never changes.
"""

from collections.abc import Sequence
from datetime import UTC, datetime
from types import EllipsisType
from typing import Any

from sqlalchemy import (
  BigInteger,
  DateTime,
  ForeignKey,
  Index,
  Integer,
  String,
  Text,
  UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Mapped, Session, mapped_column

from robosystems.database import Model
from robosystems.utils.ulid import generate_prefixed_ulid

FILE_SOURCE_TYPE = "uploaded_file"
FILE_STORED = "stored"


class Document(Model):
  """User graph document: raw markdown content, or a stored file."""

  __tablename__ = "documents"
  __table_args__ = (
    Index("idx_documents_graph", "graph_id"),
    Index("idx_documents_user", "user_id"),
    Index("idx_documents_graph_source", "graph_id", "source_type"),
    UniqueConstraint(
      "graph_id",
      "external_id",
      name="uq_documents_graph_external_id",
    ),
  )

  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("doc")
  )
  graph_id: Mapped[str] = mapped_column(
    String, ForeignKey("graphs.graph_id", ondelete="CASCADE"), nullable=False
  )
  user_id: Mapped[str] = mapped_column(String, ForeignKey("users.id"), nullable=False)
  title: Mapped[str] = mapped_column(String(500), nullable=False)
  content: Mapped[str] = mapped_column(Text, nullable=False)
  tags: Mapped[Any | None] = mapped_column(JSONB, nullable=True)
  folder: Mapped[str | None] = mapped_column(String, nullable=True)
  external_id: Mapped[str | None] = mapped_column(String, nullable=True)
  source_type: Mapped[str] = mapped_column(
    String, nullable=False, default="uploaded_doc"
  )
  source_provider: Mapped[str | None] = mapped_column(String, nullable=True)
  sections_indexed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
  # A stored file; all null on a text document.
  file_s3_key: Mapped[str | None] = mapped_column(String, nullable=True)
  file_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
  file_content_type: Mapped[str | None] = mapped_column(String(100), nullable=True)
  file_size_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
  # Hex SHA-256 of the bytes, taken from the stored object, not the client.
  file_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
  # `stored` for every file today; room for a state a later step adds.
  file_status: Mapped[str | None] = mapped_column(String(20), nullable=True)
  created_at: Mapped[datetime] = mapped_column(
    DateTime, default=lambda: datetime.now(UTC), nullable=False
  )
  updated_at: Mapped[datetime] = mapped_column(
    DateTime,
    default=lambda: datetime.now(UTC),
    nullable=False,
  )

  def __repr__(self) -> str:
    return f"<Document {self.id} title={self.title!r} graph={self.graph_id}>"

  @property
  def is_file(self) -> bool:
    return self.source_type == FILE_SOURCE_TYPE

  @classmethod
  def create(
    cls,
    graph_id: str,
    user_id: str,
    title: str,
    content: str,
    session: Session,
    tags: list[str] | None = None,
    folder: str | None = None,
    external_id: str | None = None,
    source_type: str = "uploaded_doc",
    source_provider: str | None = None,
    sections_indexed: int = 0,
  ) -> Document:
    """Create a new document."""
    doc = cls(
      graph_id=graph_id,
      user_id=user_id,
      title=title,
      content=content,
      tags=tags,
      folder=folder,
      external_id=external_id,
      source_type=source_type,
      source_provider=source_provider,
      sections_indexed=sections_indexed,
    )
    session.add(doc)
    try:
      session.commit()
      session.refresh(doc)
    except SQLAlchemyError:
      session.rollback()
      raise
    return doc

  @classmethod
  def get_by_id_and_graph(
    cls, document_id: str, graph_id: str, session: Session
  ) -> Document | None:
    """Get document by ID with graph_id verification."""
    return (
      session.query(cls).filter(cls.id == document_id, cls.graph_id == graph_id).first()
    )

  @classmethod
  def get_by_external_id(
    cls, graph_id: str, external_id: str, session: Session
  ) -> Document | None:
    """Get document by external ID within a graph."""
    return (
      session.query(cls)
      .filter(cls.graph_id == graph_id, cls.external_id == external_id)
      .first()
    )

  @classmethod
  def get_by_graph(
    cls,
    graph_id: str,
    session: Session,
    source_type: str | None = None,
    folder: str | None = None,
  ) -> Sequence[Document]:
    """Get all documents for a graph, optionally filtered by source type
    and/or folder."""
    query = session.query(cls).filter(cls.graph_id == graph_id)
    if source_type:
      query = query.filter(cls.source_type == source_type)
    if folder:
      query = query.filter(cls.folder == folder)
    return query.order_by(cls.updated_at.desc()).all()

  @classmethod
  def ids_by_graph(
    cls, graph_id: str, session: Session, *, without_sections: bool = False
  ) -> list[str]:
    """The ids of a graph's documents, in a stable order: what a job walks
    so that it never holds every document's content at once.

    ``without_sections`` keeps only the text documents search cannot find:
    those with no section rows. A stored file never has any, so it is left
    out.
    """
    query = session.query(cls.id).filter(cls.graph_id == graph_id)
    if without_sections:
      from .section import DocumentSectionRow

      query = query.filter(
        cls.source_type != FILE_SOURCE_TYPE,
        ~session.query(DocumentSectionRow.id)
        .filter(DocumentSectionRow.document_id == cls.id)
        .exists(),
      )
    return [row[0] for row in query.order_by(cls.id).all()]

  @classmethod
  def graph_ids(cls, session: Session) -> list[str]:
    """Every graph that has at least one document, in a stable order."""
    rows = session.query(cls.graph_id).distinct().order_by(cls.graph_id).all()
    return [row[0] for row in rows]

  @classmethod
  def count_by_graph(
    cls,
    graph_id: str,
    session: Session,
    source_type: str | None = None,
    folder: str | None = None,
  ) -> int:
    """Count documents for a graph, optionally filtered by source type
    and/or folder."""
    query = session.query(cls).filter(cls.graph_id == graph_id)
    if source_type:
      query = query.filter(cls.source_type == source_type)
    if folder:
      query = query.filter(cls.folder == folder)
    return query.count()

  def update(
    self,
    session: Session,
    title: str | None = None,
    content: str | None = None,
    tags: list[str] | EllipsisType | None = ...,
    folder: str | EllipsisType | None = ...,
    sections_indexed: int | None = None,
  ) -> None:
    """Update document fields. Use sentinel (...) to distinguish None from unset."""
    if title is not None:
      self.title = title
    if content is not None:
      self.content = content
    if tags is not ...:
      self.tags = tags
    if folder is not ...:
      self.folder = folder
    if sections_indexed is not None:
      self.sections_indexed = sections_indexed
    self.updated_at = datetime.now(UTC)
    try:
      session.commit()
      session.refresh(self)
    except SQLAlchemyError:
      session.rollback()
      raise

  def delete(self, session: Session) -> None:
    """Delete the document."""
    try:
      session.delete(self)
      session.commit()
    except SQLAlchemyError:
      session.rollback()
      raise
