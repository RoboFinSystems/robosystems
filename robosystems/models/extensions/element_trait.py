"""ElementTrait — junction between elements and traits.

An element carries traits across many categories; ``is_primary`` picks the
representative row per category.
"""

from datetime import UTC, datetime

from sqlalchemy import (
  Boolean,
  DateTime,
  Float,
  ForeignKey,
  Index,
  String,
)
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase


class ElementTrait(ExtensionsBase):
  __tablename__ = "element_traits"
  __table_args__ = (
    Index("idx_element_traits_trait", "trait_id"),
    Index(
      "idx_element_traits_primary",
      "element_id",
      "is_primary",
      postgresql_where="is_primary = true",
    ),
  )

  element_id: Mapped[str] = mapped_column(
    String, ForeignKey("elements.id"), primary_key=True, nullable=False
  )
  trait_id: Mapped[str] = mapped_column(
    String, ForeignKey("traits.id"), primary_key=True, nullable=False
  )

  # Primary flag: the canonical trait per (element, category).
  is_primary: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)

  # Confidence (for AI-suggested rows) and provenance.
  confidence: Mapped[float | None] = mapped_column(Float, nullable=True)
  source: Mapped[str | None] = mapped_column(String, nullable=True)
  created_at: Mapped[datetime] = mapped_column(
    DateTime, nullable=False, default=lambda: datetime.now(UTC)
  )
  updated_at: Mapped[datetime] = mapped_column(
    DateTime,
    nullable=False,
    default=lambda: datetime.now(UTC),
    onupdate=lambda: datetime.now(UTC),
  )
  created_by: Mapped[str] = mapped_column(String, nullable=False, default="system")

  def __repr__(self) -> str:
    return (
      f"<ElementTrait element={self.element_id} "
      f"trait={self.trait_id} primary={self.is_primary}>"
    )
