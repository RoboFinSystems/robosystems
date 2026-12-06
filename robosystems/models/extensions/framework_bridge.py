"""FrameworkBridge — junction pinning a bridge into a framework.

Mirrors :class:`FrameworkPackage` but for bridges. A Framework declares
which cross-namespace bridges it includes (and at which version) via
FrameworkBridge rows.

Public-schema only.
"""

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import (
  Boolean,
  DateTime,
  ForeignKey,
  Index,
  Integer,
  String,
  UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase


class FrameworkBridge(ExtensionsBase):
  """One row per (framework, bridge) pin."""

  __tablename__ = "framework_bridges"
  __table_args__ = (
    UniqueConstraint(
      "framework_id",
      "bridge_id",
      name="uq_framework_bridges_framework_bridge",
    ),
    Index("idx_framework_bridges_framework", "framework_id"),
    Index("idx_framework_bridges_bridge", "bridge_id"),
    {"schema": "public"},
  )

  # Identity — UUID5(framework_id, bridge_id).
  id: Mapped[str] = mapped_column(String, primary_key=True)

  framework_id: Mapped[str] = mapped_column(
    String, ForeignKey("public.frameworks.id"), nullable=False
  )
  bridge_id: Mapped[str] = mapped_column(
    String, ForeignKey("public.bridges.id"), nullable=False
  )

  ordinal: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
  is_required: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)

  metadata_: Mapped[Any] = mapped_column(
    "metadata", JSONB, nullable=False, default=dict
  )

  created_at: Mapped[datetime] = mapped_column(
    DateTime, nullable=False, default=lambda: datetime.now(UTC)
  )
  created_by: Mapped[str] = mapped_column(
    String, nullable=False, default="library-seeder"
  )

  def __repr__(self) -> str:
    return (
      f"<FrameworkBridge {self.framework_id}: bridge={self.bridge_id} "
      f"ord={self.ordinal} required={self.is_required}>"
    )
