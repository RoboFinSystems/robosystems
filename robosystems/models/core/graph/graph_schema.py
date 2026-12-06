from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import (
  Boolean,
  DateTime,
  ForeignKey,
  Index,
  Integer,
  String,
  Text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, Session, backref, mapped_column, relationship

from robosystems.database import Base
from robosystems.utils.ulid import generate_prefixed_ulid


class GraphSchema(Base):
  __tablename__ = "graph_schemas"
  __table_args__ = (
    Index("idx_graph_schemas_graph_id", "graph_id"),
    Index("idx_graph_schemas_active", "is_active"),
    Index("idx_graph_schemas_type", "schema_type"),
  )

  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("gs")
  )
  graph_id: Mapped[str] = mapped_column(
    String,
    ForeignKey("graphs.graph_id", ondelete="CASCADE"),
    nullable=False,
    index=True,
  )

  schema_type: Mapped[str] = mapped_column(String, nullable=False)
  schema_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)

  schema_ddl: Mapped[str] = mapped_column(Text, nullable=False)
  schema_json: Mapped[Any | None] = mapped_column(JSONB, nullable=True)

  custom_schema_name: Mapped[str | None] = mapped_column(String, nullable=True)
  custom_schema_version: Mapped[str | None] = mapped_column(String, nullable=True)

  created_at: Mapped[datetime] = mapped_column(
    DateTime(timezone=True),
    default=lambda: datetime.now(UTC),
    nullable=False,
  )
  is_active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)

  # The FK cascades in the database; without passive_deletes the ORM would
  # null graph_id (NOT NULL) on a Graph delete before the cascade ran.
  graph = relationship("Graph", backref=backref("schemas", passive_deletes="all"))

  def __repr__(self) -> str:
    return f"<GraphSchema {self.id} graph_id={self.graph_id} type={self.schema_type} version={self.schema_version}>"

  @classmethod
  def create(
    cls,
    graph_id: str,
    schema_type: str,
    schema_ddl: str,
    session: Session,
    schema_json: dict[str, Any] | None = None,
    schema_version: int = 1,
    custom_schema_name: str | None = None,
    custom_schema_version: str | None = None,
    is_active: bool = True,
    commit: bool = True,
  ) -> GraphSchema:
    schema = cls(
      graph_id=graph_id,
      schema_type=schema_type,
      schema_ddl=schema_ddl,
      schema_json=schema_json,
      schema_version=schema_version,
      custom_schema_name=custom_schema_name,
      custom_schema_version=custom_schema_version,
      is_active=is_active,
    )

    session.add(schema)
    if commit:
      session.commit()
      session.refresh(schema)
    return schema

  @classmethod
  def get_active_schema(cls, graph_id: str, session: Session) -> GraphSchema | None:
    return (
      session.query(cls)
      .filter(cls.graph_id == graph_id, cls.is_active.is_(True))
      .order_by(cls.schema_version.desc())
      .first()
    )

  @classmethod
  def get_all_versions(cls, graph_id: str, session: Session) -> Sequence[GraphSchema]:
    return (
      session.query(cls)
      .filter(cls.graph_id == graph_id)
      .order_by(cls.schema_version.desc())
      .all()
    )
