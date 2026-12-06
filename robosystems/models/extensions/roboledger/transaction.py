"""Transactions: source documents such as invoices, payments, and deposits."""

from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy import (
  BigInteger,
  CheckConstraint,
  Date,
  DateTime,
  Index,
  Integer,
  String,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase
from robosystems.utils.ulid import generate_prefixed_ulid


class Transaction(ExtensionsBase):
  __tablename__ = "transactions"
  __table_args__ = (
    Index("idx_transactions_date", "date"),
    Index("idx_transactions_entity", "entity_id"),
    Index("idx_transactions_type", "type"),
    Index("idx_transactions_status", "status"),
    Index("idx_transactions_source", "source"),
    Index("idx_transactions_merchant", "merchant_name"),
    Index("idx_transactions_created", "created_at"),
    Index(
      "idx_transactions_triggered_by_event",
      "triggered_by_event_id",
      postgresql_where="triggered_by_event_id IS NOT NULL",
    ),
    CheckConstraint(
      "status IN ('pending', 'posted', 'void')",
      name="check_transaction_status",
    ),
    CheckConstraint("amount >= 0", name="check_transaction_amount"),
  )
  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("txn")
  )
  number: Mapped[str | None] = mapped_column(String, nullable=True)
  idempotency_key: Mapped[str | None] = mapped_column(
    String, unique=True, nullable=True
  )
  entity_id: Mapped[str] = mapped_column(String, nullable=False)
  type: Mapped[str] = mapped_column(String, nullable=False)
  category: Mapped[str | None] = mapped_column(String, nullable=True)

  amount: Mapped[int] = mapped_column(BigInteger, nullable=False)  # cents
  currency: Mapped[str] = mapped_column(String, nullable=False, default="USD")
  date: Mapped[date] = mapped_column(Date, nullable=False)
  due_date: Mapped[date | None] = mapped_column(Date, nullable=True)

  merchant_name: Mapped[str | None] = mapped_column(String, nullable=True)
  reference_number: Mapped[str | None] = mapped_column(String, nullable=True)
  description: Mapped[str | None] = mapped_column(String, nullable=True)

  source: Mapped[str] = mapped_column(String, nullable=False, default="native")
  source_id: Mapped[str | None] = mapped_column(String, nullable=True)
  connection_id: Mapped[str | None] = mapped_column(String, nullable=True)

  # The business event that caused this transaction, if any.
  triggered_by_event_id: Mapped[str | None] = mapped_column(String, nullable=True)
  status: Mapped[str] = mapped_column(String, nullable=False, default="pending")
  posted_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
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
    return f"<Transaction {self.id} {self.type} {self.amount}>"
