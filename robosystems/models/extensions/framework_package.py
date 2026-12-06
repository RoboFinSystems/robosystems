"""FrameworkPackage — junction pinning a package version into a framework.

``ordinal`` is load order; ``is_required=False`` lets a manifest name a
package not yet authored. Public schema only. No FK to ``taxonomies``
because packages and frameworks load in either order; resolution is by
``(standard, version)`` at provision time.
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


class FrameworkPackage(ExtensionsBase):
  """One row per (framework, package, version) pin."""

  __tablename__ = "framework_packages"
  __table_args__ = (
    UniqueConstraint(
      "framework_id",
      "package_standard",
      "package_version",
      name="uq_framework_packages_framework_pkg",
    ),
    Index("idx_framework_packages_framework", "framework_id"),
    Index("idx_framework_packages_pkg", "package_standard", "package_version"),
    {"schema": "public"},
  )

  # Identity — UUID5(framework_id, package_standard, package_version).
  id: Mapped[str] = mapped_column(String, primary_key=True)

  framework_id: Mapped[str] = mapped_column(
    String, ForeignKey("public.frameworks.id"), nullable=False
  )
  package_standard: Mapped[str] = mapped_column(String, nullable=False)
  package_version: Mapped[str] = mapped_column(String, nullable=False)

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
      f"<FrameworkPackage {self.framework_id}: "
      f"{self.package_standard}@{self.package_version} "
      f"ord={self.ordinal} required={self.is_required}>"
    )
