"""Security model — ownership instruments issued by entities.

A Security represents a type of ownership in a private company: common stock,
preferred stock, warrants, convertible notes, LLC units, LP interests, etc.
One Entity can issue many Securities. The terms JSONB carries instrument-specific
details (liquidation preference, strike price, vesting schedule) for future
waterfall distribution modeling.
"""

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import (
  BigInteger,
  Boolean,
  DateTime,
  ForeignKey,
  Index,
  Integer,
  String,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase
from robosystems.utils.ulid import generate_prefixed_ulid


class Security(ExtensionsBase):
  __tablename__ = "securities"
  __table_args__ = (
    Index("idx_securities_entity", "entity_id"),
    Index("idx_securities_source_graph", "source_graph_id"),
    Index("idx_securities_type", "security_type"),
    Index(
      "idx_securities_active",
      "is_active",
      postgresql_where="is_active = true",
    ),
  )
  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("sec")
  )
  entity_id: Mapped[str | None] = mapped_column(
    String, ForeignKey("entities.id"), nullable=True
  )
  source_graph_id: Mapped[str | None] = mapped_column(
    String, nullable=True
  )  # Pre-association to a company graph
  name: Mapped[str] = mapped_column(
    String, nullable=False
  )  # "Common Stock Class A", "Preferred Series A"
  security_type: Mapped[str] = mapped_column(
    String, nullable=False
  )  # common_stock, preferred_stock, warrant, etc.
  security_subtype: Mapped[str | None] = mapped_column(
    String, nullable=True
  )  # class_a, series_a, series_seed

  # Terms (structured for future waterfall modeling)
  terms: Mapped[Any] = mapped_column(JSONB, nullable=False, default=dict)
  is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
  authorized_shares: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
  outstanding_shares: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
  metadata_: Mapped[Any] = mapped_column(
    "metadata", JSONB, nullable=False, default=dict
  )
  version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
  created_at: Mapped[datetime] = mapped_column(
    DateTime, nullable=False, default=lambda: datetime.now(UTC)
  )
  updated_at: Mapped[datetime] = mapped_column(
    DateTime,
    nullable=False,
    default=lambda: datetime.now(UTC),
    onupdate=lambda: datetime.now(UTC),
  )
  created_by: Mapped[str] = mapped_column(String, nullable=False)

  def __repr__(self) -> str:
    return f"<Security {self.name} ({self.security_type})>"
