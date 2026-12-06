"""Portfolio model — investment portfolio for tracking private company holdings.

Portfolios organize positions across securities issued by entities.
Each portfolio belongs to a single graph tenant.
"""

from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy import (
  CheckConstraint,
  Date,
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


class Portfolio(ExtensionsBase):
  __tablename__ = "portfolios"
  __table_args__ = (
    Index("idx_portfolios_strategy", "strategy"),
    Index(
      "idx_portfolios_entity",
      "entity_id",
      postgresql_where="entity_id IS NOT NULL",
    ),
    CheckConstraint(
      "ownership_type IS NULL OR ownership_type IN ('direct', 'managed', 'advised')",
      name="check_portfolio_ownership_type",
    ),
  )
  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("port")
  )
  name: Mapped[str] = mapped_column(String, nullable=False)
  description: Mapped[str | None] = mapped_column(String, nullable=True)

  # The investing entity (ENTITY_HAS_PORTFOLIO); may be unknown at first.
  # RESTRICT so deleting an entity never silently removes portfolios.
  entity_id: Mapped[str | None] = mapped_column(
    String, ForeignKey("entities.id", ondelete="RESTRICT"), nullable=True
  )
  ownership_type: Mapped[str | None] = mapped_column(
    String, nullable=True
  )  # direct | managed | advised

  # Strategy (informational)
  strategy: Mapped[str | None] = mapped_column(
    String, nullable=True
  )  # growth, income, balanced, pe_fund, venture, family_office
  inception_date: Mapped[date | None] = mapped_column(Date, nullable=True)
  base_currency: Mapped[str] = mapped_column(String, nullable=False, default="USD")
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
    return f"<Portfolio {self.name} ({self.strategy})>"
