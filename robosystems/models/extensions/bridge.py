"""Bridge — cross-namespace equivalence taxonomy.

A Bridge is an ordinary taxonomy (mostly ``equivalence`` arcs) relating
qnames across namespaces; this public-schema row is a metadata overlay so
tools can list a framework's bridges without scanning taxonomies.
"""

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import (
  Boolean,
  DateTime,
  Index,
  String,
  UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase


class Bridge(ExtensionsBase):
  """Cross-namespace equivalence taxonomy."""

  __tablename__ = "bridges"
  __table_args__ = (
    UniqueConstraint("bridge", "version", name="uq_bridges_bridge_version"),
    Index("idx_bridges_active", "is_active"),
    Index("idx_bridges_namespaces", "source_namespace", "target_namespace"),
    {"schema": "public"},
  )

  # UUID5(bridge, version).
  id: Mapped[str] = mapped_column(String, primary_key=True)

  bridge: Mapped[str] = mapped_column(String, nullable=False)
  version: Mapped[str] = mapped_column(String, nullable=False)

  title: Mapped[str | None] = mapped_column(String, nullable=True)
  description: Mapped[str | None] = mapped_column(String, nullable=True)

  source_namespace: Mapped[str] = mapped_column(String, nullable=False)
  target_namespace: Mapped[str] = mapped_column(String, nullable=False)

  is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)

  metadata_: Mapped[Any] = mapped_column(
    "metadata", JSONB, nullable=False, default=dict
  )

  created_at: Mapped[datetime] = mapped_column(
    DateTime, nullable=False, default=lambda: datetime.now(UTC)
  )
  updated_at: Mapped[datetime] = mapped_column(
    DateTime,
    nullable=False,
    default=lambda: datetime.now(UTC),
    onupdate=lambda: datetime.now(UTC),
  )
  created_by: Mapped[str] = mapped_column(
    String, nullable=False, default="library-seeder"
  )

  def __repr__(self) -> str:
    return (
      f"<Bridge {self.bridge}@{self.version} "
      f"({self.source_namespace} → {self.target_namespace})>"
    )
