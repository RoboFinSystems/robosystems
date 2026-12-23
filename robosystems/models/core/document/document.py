"""Document model for user graph document management.

Documents represent user-uploaded or connection-synced text content stored
in PostgreSQL as the source of truth. Search reads the sections derived from
it (``section.py``).

A document can instead be a stored file (a bank statement PDF): the bytes
live in the user-data bucket under the graph's prefix and the row carries what
identifies them. Nothing is indexed unless its uploader asks for search, which
writes one section per page and counts the file toward the document limit. A
stored file never changes.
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
  and_,
  or_,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Mapped, Session, mapped_column

from robosystems.database import Model
from robosystems.utils.ulid import generate_prefixed_ulid

FILE_SOURCE_TYPE = "uploaded_file"
# A stored file's `file_status`. `stored` is the default lane: kept, not
# searched, outside the document limit. Every other state is a file whose
# uploader asked for search.
FILE_STORED = "stored"
FILE_INDEXING = "indexing"
FILE_INDEXED = "indexed"
# Indexed up to the page cap; later pages are read, not searched.
FILE_INDEXED_PARTIAL = "indexed_partial"
# A scan or a photo: no text layer, so no rows.
FILE_NO_TEXT = "no_text"
FILE_INDEX_FAILED = "failed"
# Search was asked for with the graph at its document limit: stored, not read.
FILE_LIMIT_REACHED = "limit_reached"
# The states that hold a place in the tier's document limit: the file has
# searchable pages, or is about to.
FILE_COUNTED_STATES = (FILE_INDEXING, FILE_INDEXED, FILE_INDEXED_PARTIAL)
# The states a file can be read for search from: asked for and not yet read,
# read before (a rebuild), or a read that failed (a retry).
FILE_INDEXABLE_STATES = (*FILE_COUNTED_STATES, FILE_INDEX_FAILED)
TEXT_SOURCE_TYPE = "uploaded_doc"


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
  # `stored`, or where a file indexed for search stands (the FILE_* states).
  file_status: Mapped[str | None] = mapped_column(String(20), nullable=True)
  # Pages in the PDF, known once it has been read for search.
  file_page_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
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
    those with no section rows. A stored file is left out: one that is not
    indexed for search has none by design.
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

  @classmethod
  def count_toward_limit(cls, graph_id: str, session: Session) -> int:
    """The documents a graph's tier limit counts: its text documents, and
    the stored files indexed for search."""
    return (
      session.query(cls)
      .filter(
        cls.graph_id == graph_id,
        or_(
          cls.source_type == TEXT_SOURCE_TYPE,
          and_(
            cls.source_type == FILE_SOURCE_TYPE,
            cls.file_status.in_(FILE_COUNTED_STATES),
          ),
        ),
      )
      .count()
    )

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
