from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import (
  BigInteger,
  DateTime,
  ForeignKey,
  Index,
  Integer,
  String,
  UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, Session, backref, mapped_column, relationship

from robosystems.database import Base
from robosystems.utils.ulid import generate_prefixed_ulid


class GraphTable(Base):
  __tablename__ = "graph_tables"
  __table_args__ = (
    Index("idx_graph_tables_graph_id", "graph_id"),
    Index("idx_graph_tables_type", "table_type"),
    UniqueConstraint("graph_id", "table_name", name="unique_graph_table"),
  )

  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("gt")
  )
  graph_id: Mapped[str] = mapped_column(
    String,
    ForeignKey("graphs.graph_id", ondelete="CASCADE"),
    nullable=False,
    index=True,
  )

  table_name: Mapped[str] = mapped_column(String, nullable=False)
  table_type: Mapped[str] = mapped_column(String, nullable=False)

  schema_json: Mapped[Any] = mapped_column(JSONB, nullable=False)
  target_node_type: Mapped[str | None] = mapped_column(String, nullable=True)

  row_count: Mapped[int | None] = mapped_column(Integer, default=0)
  file_count: Mapped[int | None] = mapped_column(Integer, default=0)
  total_size_bytes: Mapped[int | None] = mapped_column(BigInteger, default=0)

  created_at: Mapped[datetime] = mapped_column(
    DateTime(timezone=True),
    default=lambda: datetime.now(UTC),
    nullable=False,
  )
  updated_at: Mapped[datetime | None] = mapped_column(
    DateTime(timezone=True),
    default=lambda: datetime.now(UTC),
    onupdate=lambda: datetime.now(UTC),
  )

  # The FK cascades in the database; without passive_deletes the ORM would
  # null graph_id (NOT NULL) on a Graph delete before the cascade ran.
  graph = relationship("Graph", backref=backref("tables", passive_deletes="all"))
  files = relationship(
    "GraphFile", back_populates="table", cascade="all, delete-orphan"
  )

  def __repr__(self) -> str:
    return f"<GraphTable {self.id} graph_id={self.graph_id} name={self.table_name} type={self.table_type}>"

  @classmethod
  def create(
    cls,
    graph_id: str,
    table_name: str,
    table_type: str,
    schema_json: dict[str, Any],
    session: Session,
    target_node_type: str | None = None,
    commit: bool = True,
  ) -> GraphTable:
    table = cls(
      graph_id=graph_id,
      table_name=table_name,
      table_type=table_type,
      schema_json=schema_json,
      target_node_type=target_node_type,
    )

    session.add(table)
    if commit:
      session.commit()
      session.refresh(table)
    return table

  @classmethod
  def get_by_name(
    cls, graph_id: str, table_name: str, session: Session
  ) -> GraphTable | None:
    return (
      session.query(cls)
      .filter(cls.graph_id == graph_id, cls.table_name == table_name)
      .first()
    )

  @classmethod
  def get_all_for_graph(cls, graph_id: str, session: Session) -> Sequence[GraphTable]:
    return (
      session.query(cls)
      .filter(cls.graph_id == graph_id)
      .order_by(cls.table_type, cls.table_name)
      .all()
    )

  @classmethod
  def get_by_id(cls, table_id: str, session: Session) -> GraphTable | None:
    return session.query(cls).filter(cls.id == table_id).first()

  def update_stats(
    self,
    session: Session,
    row_count: int | None = None,
    file_count: int | None = None,
    total_size_bytes: int | None = None,
  ) -> None:
    if row_count is not None:
      self.row_count = row_count
    if file_count is not None:
      self.file_count = file_count
    if total_size_bytes is not None:
      self.total_size_bytes = total_size_bytes

    self.updated_at = datetime.now(UTC)
    session.commit()
    session.refresh(self)
