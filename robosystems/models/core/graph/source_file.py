"""Raw archival files in the data lake, and how far each has been processed.

``SourceFile`` tracks the original artifact (an SEC XBRL filing, a stock price
extract) and can be reprocessed any number of ways over its life. ``GraphFile``
is the other half: it tracks what a processing run produced on its way through
staging and ingestion.
"""

from collections.abc import Sequence
from datetime import UTC, datetime

from sqlalchemy import (
  BigInteger,
  DateTime,
  ForeignKey,
  Index,
  Integer,
  String,
  Text,
)
from sqlalchemy.orm import Mapped, Session, backref, mapped_column, relationship

from robosystems.database import Base
from robosystems.utils.ulid import generate_prefixed_ulid


class SourceFile(Base):
  """One archival file in the raw data lake, keyed by its S3 ``storage_key``."""

  __tablename__ = "source_files"
  __table_args__ = (
    Index("idx_source_files_graph_id", "graph_id"),
    Index("idx_source_files_status", "status"),
    Index("idx_source_files_file_type", "file_type"),
    Index("idx_source_files_partition_key", "partition_key"),
    # Composite index for retry queries
    Index("idx_source_files_status_attempts", "status", "attempts"),
  )

  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("sf")
  )
  graph_id: Mapped[str] = mapped_column(
    String,
    ForeignKey("graphs.graph_id", ondelete="CASCADE"),
    nullable=False,
    # Index defined in __table_args__ as idx_source_files_graph_id
  )

  # S3 location (unique per file)
  storage_key: Mapped[str] = mapped_column(String, nullable=False, unique=True)

  # File metadata
  file_type: Mapped[str] = mapped_column(
    String, nullable=False
  )  # xbrl_filing, stock_price, etc.
  file_size_bytes: Mapped[int | None] = mapped_column(BigInteger, nullable=True)

  # Source identification (flexible for different source types)
  source_id: Mapped[str | None] = mapped_column(
    String, nullable=True
  )  # accession_number, ticker, etc.

  status: Mapped[str] = mapped_column(
    String, nullable=False, default="pending"
  )  # pending, processing, success, error

  error_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
  attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)

  # Dagster partition alignment (e.g., 2025_0001373715_0001373715-25-000309)
  partition_key: Mapped[str | None] = mapped_column(String, nullable=True)
  discovered_at: Mapped[datetime] = mapped_column(
    DateTime(timezone=True),
    default=lambda: datetime.now(UTC),
    nullable=False,
  )
  processed_at: Mapped[datetime | None] = mapped_column(
    DateTime(timezone=True), nullable=True
  )
  last_attempt_at: Mapped[datetime | None] = mapped_column(
    DateTime(timezone=True), nullable=True
  )
  # The FK cascades in the database; without passive_deletes the ORM would
  # null graph_id (NOT NULL) on a Graph delete before the cascade ran.
  graph = relationship("Graph", backref=backref("source_files", passive_deletes="all"))

  def __repr__(self) -> str:
    return (
      f"<SourceFile {self.id} graph_id={self.graph_id} "
      f"key={self.storage_key} status={self.status}>"
    )

  @classmethod
  def create(
    cls,
    graph_id: str,
    storage_key: str,
    file_type: str,
    session: Session,
    file_size_bytes: int | None = None,
    source_id: str | None = None,
    partition_key: str | None = None,
    status: str = "pending",
    commit: bool = True,
  ) -> SourceFile:
    """Create a new source file record."""
    source_file = cls(
      graph_id=graph_id,
      storage_key=storage_key,
      file_type=file_type,
      file_size_bytes=file_size_bytes,
      source_id=source_id,
      partition_key=partition_key,
      status=status,
    )

    session.add(source_file)
    if commit:
      session.commit()
    else:
      session.flush()
    session.refresh(source_file)
    return source_file

  @classmethod
  def get_by_storage_key(cls, storage_key: str, session: Session) -> SourceFile | None:
    """Get source file by S3 storage key."""
    return session.query(cls).filter(cls.storage_key == storage_key).first()

  @classmethod
  def get_or_create(
    cls,
    graph_id: str,
    storage_key: str,
    file_type: str,
    session: Session,
    file_size_bytes: int | None = None,
    source_id: str | None = None,
    partition_key: str | None = None,
    commit: bool = True,
  ) -> tuple[SourceFile, bool]:
    """Look up by ``storage_key`` or insert; returns ``(row, created)``."""
    existing = cls.get_by_storage_key(storage_key, session)
    if existing:
      return existing, False

    source_file = cls.create(
      graph_id=graph_id,
      storage_key=storage_key,
      file_type=file_type,
      session=session,
      file_size_bytes=file_size_bytes,
      source_id=source_id,
      partition_key=partition_key,
      commit=commit,
    )
    return source_file, True

  @classmethod
  def get_by_graph_id(
    cls, graph_id: str, session: Session, status: str | None = None
  ) -> Sequence[SourceFile]:
    """Get all source files for a graph, optionally filtered by status."""
    query = session.query(cls).filter(cls.graph_id == graph_id)
    if status:
      query = query.filter(cls.status == status)
    return query.order_by(cls.discovered_at.desc()).all()

  @classmethod
  def get_pending(
    cls,
    graph_id: str,
    session: Session,
    limit: int | None = None,
    max_attempts: int | None = None,
  ) -> Sequence[SourceFile]:
    """Pending files, oldest first. ``max_attempts`` caps retry churn by
    skipping files that have already been tried that many times."""
    query = (
      session.query(cls)
      .filter(cls.graph_id == graph_id, cls.status == "pending")
      .order_by(cls.discovered_at.asc())
    )
    if max_attempts:
      query = query.filter(cls.attempts < max_attempts)
    if limit:
      query = query.limit(limit)
    return query.all()

  @classmethod
  def get_failed(
    cls,
    graph_id: str,
    session: Session,
    max_attempts: int | None = None,
    limit: int | None = None,
  ) -> Sequence[SourceFile]:
    """Errored files eligible for retry, least-recently-attempted first."""
    query = session.query(cls).filter(cls.graph_id == graph_id, cls.status == "error")
    if max_attempts:
      query = query.filter(cls.attempts < max_attempts)
    query = query.order_by(cls.last_attempt_at.asc())
    if limit:
      query = query.limit(limit)
    return query.all()

  def mark_processing(self, session: Session) -> None:
    """Mark file as currently being processed."""
    self.status = "processing"
    self.attempts += 1
    self.last_attempt_at = datetime.now(UTC)
    session.commit()
    session.refresh(self)

  def mark_success(self, session: Session) -> None:
    """Mark file as successfully processed."""
    self.status = "success"
    self.processed_at = datetime.now(UTC)
    self.error_reason = None
    session.commit()
    session.refresh(self)

  def mark_error(self, session: Session, error_reason: str) -> None:
    """Mark file as failed with error reason."""
    self.status = "error"
    self.error_reason = error_reason
    session.commit()
    session.refresh(self)

  def reset_for_retry(self, session: Session) -> None:
    """Reset file status to pending for retry."""
    self.status = "pending"
    self.error_reason = None
    session.commit()
    session.refresh(self)
