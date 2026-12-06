"""Position model — a holding of a Security within a Portfolio.

Positions track quantity, cost basis, and current valuation for each
security held in a portfolio. The unique partial index on
(portfolio_id, security_id) WHERE status = 'active' prevents duplicate
active positions for the same security in the same portfolio.
"""

from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy import (
  BigInteger,
  Date,
  DateTime,
  Float,
  ForeignKey,
  Index,
  Integer,
  String,
  text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase
from robosystems.utils.ulid import generate_prefixed_ulid


class Position(ExtensionsBase):
  __tablename__ = "positions"
  __table_args__ = (
    Index("idx_positions_portfolio", "portfolio_id"),
    Index("idx_positions_security", "security_id"),
    Index("idx_positions_status", "status"),
    Index(
      "uq_positions_portfolio_security_active",
      "portfolio_id",
      "security_id",
      unique=True,
      postgresql_where=text("status = 'active'"),
    ),
  )
  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("pos")
  )
  portfolio_id: Mapped[str] = mapped_column(
    String, ForeignKey("portfolios.id"), nullable=False
  )
  security_id: Mapped[str] = mapped_column(
    String, ForeignKey("securities.id"), nullable=False
  )

  # Holding
  quantity: Mapped[float] = mapped_column(
    Float, nullable=False
  )  # shares, units, or percentage
  quantity_type: Mapped[str] = mapped_column(
    String, nullable=False, default="shares"
  )  # shares, units, percentage
  cost_basis: Mapped[int] = mapped_column(
    BigInteger, nullable=False, default=0
  )  # total cost in cents
  currency: Mapped[str] = mapped_column(String, nullable=False, default="USD")

  # Valuation
  current_value: Mapped[int | None] = mapped_column(
    BigInteger, nullable=True
  )  # current value in cents
  valuation_date: Mapped[date | None] = mapped_column(Date, nullable=True)
  valuation_source: Mapped[str | None] = mapped_column(
    String, nullable=True
  )  # manual, report_derived, market, formula
  acquisition_date: Mapped[date | None] = mapped_column(Date, nullable=True)
  disposition_date: Mapped[date | None] = mapped_column(Date, nullable=True)
  status: Mapped[str] = mapped_column(
    String, nullable=False, default="active"
  )  # active, disposed
  metadata_: Mapped[Any] = mapped_column(
    "metadata", JSONB, nullable=False, default=dict
  )
  notes: Mapped[str | None] = mapped_column(String, nullable=True)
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
    return f"<Position {self.portfolio_id} → {self.security_id} ({self.quantity} {self.quantity_type})>"
