"""Fiscal periods, one set per entity, backing the closed-period posting
controls. Isolation comes from the tenant schema; `graph_id` is a defensive
discriminator."""

from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy import (
  CheckConstraint,
  Date,
  DateTime,
  Index,
  String,
  UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase
from robosystems.utils.ulid import generate_prefixed_ulid


class FiscalPeriod(ExtensionsBase):
  __tablename__ = "fiscal_periods"
  __table_args__ = (
    UniqueConstraint(
      "graph_id", "entity_id", "name", name="uq_fiscal_period_graph_entity_name"
    ),
    Index("idx_fiscal_periods_graph", "graph_id"),
    Index("idx_fiscal_periods_dates", "graph_id", "start_date", "end_date"),
    CheckConstraint(
      "status IN ('open', 'closing', 'closed')",
      name="check_fiscal_period_status",
    ),
    CheckConstraint(
      "start_date < end_date",
      name="check_fiscal_period_dates",
    ),
  )
  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("fp")
  )
  graph_id: Mapped[str] = mapped_column(String, nullable=False)
  entity_id: Mapped[str] = mapped_column(String, nullable=False)
  name: Mapped[str] = mapped_column(String, nullable=False)

  # Period
  start_date: Mapped[date] = mapped_column(Date, nullable=False)
  end_date: Mapped[date] = mapped_column(Date, nullable=False)
  period_type: Mapped[str] = mapped_column(String, nullable=False)
  status: Mapped[str] = mapped_column(String, nullable=False, default="open")
  closed_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
  closed_by: Mapped[str | None] = mapped_column(String, nullable=True)

  # Close receipt, written in the same transaction as the status flip so a
  # successful close survives a lost HTTP response. NULL for periods closed
  # without one (e.g. seeded closed by initialize_ledger).
  close_receipt: Mapped[Any | None] = mapped_column(JSONB, nullable=True)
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
    return f"<FiscalPeriod {self.graph_id} {self.entity_id} {self.name} {self.status}>"
