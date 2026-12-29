"""Dimension: a tag axis member (segment, geography, department, class,
project, scenario) for facts and ledger rows. The ledger junction tables live
in `roboledger/dimension_junctions.py`."""

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import (
  Boolean,
  DateTime,
  Index,
  String,
  UniqueConstraint,
  text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase
from robosystems.utils.ulid import generate_prefixed_ulid


class Dimension(ExtensionsBase):
  __tablename__ = "dimensions"
  __table_args__ = (
    UniqueConstraint("dimension_type", "value", name="uq_dimension_type_value"),
    Index("idx_dimensions_type", "dimension_type"),
    # A report breakdown keeps the elements its axis and member are in its
    # metadata. Removing a received concept asks whether any breakdown still
    # names it, by these.
    Index("idx_dimensions_axis_element", text("(metadata->>'axis_element_id')")),
    Index("idx_dimensions_member_element", text("(metadata->>'member_element_id')")),
  )
  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("dim")
  )
  dimension_type: Mapped[str] = mapped_column(String, nullable=False)
  name: Mapped[str] = mapped_column(String, nullable=False)
  value: Mapped[str] = mapped_column(String, nullable=False)
  metadata_: Mapped[Any] = mapped_column(
    "metadata", JSONB, nullable=False, default=dict
  )
  is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
  created_at: Mapped[datetime] = mapped_column(
    DateTime, nullable=False, default=lambda: datetime.now(UTC)
  )
  updated_at: Mapped[datetime] = mapped_column(
    DateTime,
    nullable=False,
    default=lambda: datetime.now(UTC),
    onupdate=lambda: datetime.now(UTC),
  )

  def __repr__(self) -> str:
    return f"<Dimension {self.dimension_type}={self.value}>"
