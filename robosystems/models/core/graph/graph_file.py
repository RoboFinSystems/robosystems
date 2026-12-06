import logging
from collections.abc import Sequence
from datetime import UTC, datetime

from sqlalchemy import (
  BigInteger,
  DateTime,
  ForeignKey,
  Index,
  Integer,
  String,
)
from sqlalchemy.orm import Mapped, Session, backref, mapped_column, relationship

from robosystems.database import Base
from robosystems.utils.ulid import generate_prefixed_ulid

logger = logging.getLogger(__name__)


class GraphFile(Base):
  __tablename__ = "graph_files"
  __table_args__ = (
    Index("idx_graph_files_graph_id", "graph_id"),
    Index("idx_graph_files_table_id", "table_id"),
    Index("idx_graph_files_status", "upload_status"),
    Index("idx_graph_files_duckdb_status", "duckdb_status"),
    Index("idx_graph_files_graph_status", "graph_status"),
  )

  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("gf")
  )
  graph_id: Mapped[str] = mapped_column(
    String,
    ForeignKey("graphs.graph_id", ondelete="CASCADE"),
    nullable=False,
    index=True,
  )
  table_id: Mapped[str] = mapped_column(
    String,
    ForeignKey("graph_tables.id", ondelete="CASCADE"),
    nullable=False,
    index=True,
  )

  file_name: Mapped[str] = mapped_column(String, nullable=False)
  s3_key: Mapped[str] = mapped_column(String, nullable=False)
  file_format: Mapped[str] = mapped_column(String, nullable=False)

  file_size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
  row_count: Mapped[int | None] = mapped_column(Integer, nullable=True)

  upload_status: Mapped[str] = mapped_column(String, nullable=False, default="pending")
  upload_method: Mapped[str] = mapped_column(String, nullable=False)

  # Incremental ingestion: Multi-layer status tracking
  duckdb_status: Mapped[str] = mapped_column(String, nullable=False, default="pending")
  duckdb_row_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
  duckdb_staged_at: Mapped[datetime | None] = mapped_column(
    DateTime(timezone=True), nullable=True
  )

  graph_status: Mapped[str] = mapped_column(String, nullable=False, default="pending")
  graph_ingested_at: Mapped[datetime | None] = mapped_column(
    DateTime(timezone=True), nullable=True
  )

  # Dagster operation ID for tracking async processing (SSE streaming)
  operation_id: Mapped[str | None] = mapped_column(String, nullable=True)

  created_at: Mapped[datetime] = mapped_column(
    DateTime(timezone=True),
    default=lambda: datetime.now(UTC),
    nullable=False,
  )
  uploaded_at: Mapped[datetime | None] = mapped_column(
    DateTime(timezone=True), nullable=True
  )

  # The FK cascades in the database; without passive_deletes the ORM would
  # null graph_id (NOT NULL) on a Graph delete before the cascade ran.
  graph = relationship("Graph", backref=backref("files", passive_deletes="all"))
  table = relationship("GraphTable", back_populates="files")

  def __repr__(self) -> str:
    return f"<GraphFile {self.id} graph_id={self.graph_id} table_id={self.table_id} name={self.file_name}>"

  @classmethod
  def create(
    cls,
    graph_id: str,
    table_id: str,
    file_name: str,
    s3_key: str,
    file_format: str,
    file_size_bytes: int,
    upload_method: str,
    session: Session,
    row_count: int | None = None,
    upload_status: str = "pending",
    commit: bool = True,
  ) -> GraphFile:
    file = cls(
      graph_id=graph_id,
      table_id=table_id,
      file_name=file_name,
      s3_key=s3_key,
      file_format=file_format,
      file_size_bytes=file_size_bytes,
      upload_method=upload_method,
      row_count=row_count,
      upload_status=upload_status,
    )

    session.add(file)
    if commit:
      session.commit()
    else:
      session.flush()
    session.refresh(file)
    return file

  @classmethod
  def get_by_id(cls, file_id: str, session: Session) -> GraphFile | None:
    return session.query(cls).filter(cls.id == file_id).first()

  @classmethod
  def get_all_for_table(cls, table_id: str, session: Session) -> Sequence[GraphFile]:
    return session.query(cls).filter(cls.table_id == table_id).all()

  @classmethod
  def get_by_graph_id(cls, graph_id: str, session: Session) -> Sequence[GraphFile]:
    return session.query(cls).filter(cls.graph_id == graph_id).all()

  def mark_uploaded(self, session: Session) -> None:
    self.upload_status = "uploaded"
    self.uploaded_at = datetime.now(UTC)
    session.commit()
    session.refresh(self)

  def mark_failed(self, session: Session) -> None:
    self.upload_status = "failed"
    session.commit()
    session.refresh(self)

  def mark_duckdb_staged(self, session: Session, row_count: int | None = None) -> None:
    """Mark file as successfully staged in DuckDB."""
    self.duckdb_status = "staged"
    self.duckdb_staged_at = datetime.now(UTC)
    if row_count is not None:
      self.duckdb_row_count = row_count
    session.commit()
    session.refresh(self)

  def mark_duckdb_failed(self, session: Session) -> None:
    """Mark DuckDB staging as failed."""
    self.duckdb_status = "failed"
    session.commit()
    session.refresh(self)

  def mark_graph_ingested(self, session: Session) -> None:
    """Mark file as successfully ingested to graph database."""
    self.graph_status = "ingested"
    self.graph_ingested_at = datetime.now(UTC)
    session.commit()
    session.refresh(self)

  @classmethod
  def staged_file_ids(cls, graph_id: str, session: Session) -> list[str]:
    """Ids of the graph's files staged in DuckDB — what a full
    materialization will copy."""
    rows = (
      session.query(cls.id)
      .filter(cls.graph_id == graph_id, cls.duckdb_status == "staged")
      .all()
    )
    return [row[0] for row in rows]

  @classmethod
  def mark_many_graph_ingested(cls, file_ids: Sequence[str], session: Session) -> None:
    """Mark the files a full materialization copied as in the graph, so a
    later non-rebuild run is refused rather than copying them again."""
    if not file_ids:
      return
    session.query(cls).filter(cls.id.in_(file_ids)).update(
      {cls.graph_status: "ingested", cls.graph_ingested_at: datetime.now(UTC)},
      synchronize_session=False,
    )
    session.commit()

  def mark_graph_failed(self, session: Session) -> None:
    """Mark graph ingestion as failed."""
    self.graph_status = "failed"
    session.commit()
    session.refresh(self)

  @classmethod
  def recover_stale_files(
    cls,
    graph_id: str,
    session: Session,
    stale_hours: int = 1,
  ) -> list[str]:
    """Find files stranded mid-staging and return their IDs to re-stage.

    An API crash between upload and staging leaves a file at
    ``upload_status='uploaded'`` / ``duckdb_status='pending'`` with nothing
    left to advance it; anything in that state older than ``stale_hours``
    is treated as stranded.
    """
    from datetime import timedelta

    stale_cutoff = datetime.now(UTC) - timedelta(hours=stale_hours)

    stale_files = (
      session.query(cls)
      .filter(
        cls.graph_id == graph_id,
        cls.upload_status == "uploaded",
        cls.duckdb_status == "pending",
        cls.created_at < stale_cutoff,
      )
      .all()
    )

    if not stale_files:
      return []

    recovered_ids = []
    for f in stale_files:
      logger.warning(
        f"Stale file detected: {f.id} ({f.file_name}) "
        f"created at {f.created_at}, resetting for re-staging"
      )
      recovered_ids.append(f.id)

    if recovered_ids:
      logger.warning(
        f"Found {len(recovered_ids)} stale files for graph {graph_id} "
        f"(older than {stale_hours}h). Files will be re-staged during materialization."
      )

    return recovered_ids
