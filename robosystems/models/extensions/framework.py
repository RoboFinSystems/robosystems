"""Framework: a versioned bundle pinning ``(package, version)`` and
``(bridge, version)`` tuples in load order.

Public schema only. Tenants reference one through
``Graph.taxonomy_pin = {"framework": "rs-gaap@v1"}``, which the resolver
expands into a flat ``{standard: version}`` pin.
"""

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import (
  Boolean,
  CheckConstraint,
  DateTime,
  Index,
  String,
  UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase


class Framework(ExtensionsBase):
  """Named composition that pins a specific set of packages + bridges."""

  __tablename__ = "frameworks"
  __table_args__ = (
    UniqueConstraint("framework", "version", name="uq_frameworks_framework_version"),
    Index("idx_frameworks_active", "is_active"),
    CheckConstraint(
      "framework_type IN ('reporting', 'extension', 'custom')",
      name="check_framework_type",
    ),
    {"schema": "public"},
  )

  # UUID5 of (framework, version), so a manifest always yields the same id.
  id: Mapped[str] = mapped_column(String, primary_key=True)

  framework: Mapped[str] = mapped_column(String, nullable=False)
  version: Mapped[str] = mapped_column(String, nullable=False)

  title: Mapped[str | None] = mapped_column(String, nullable=True)
  description: Mapped[str | None] = mapped_column(String, nullable=True)

  framework_type: Mapped[str] = mapped_column(
    String, nullable=False, default="reporting"
  )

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
    return f"<Framework {self.framework}@{self.version}>"
