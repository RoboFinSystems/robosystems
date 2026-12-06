"""Billing invoice models - consolidated invoicing for all resources."""

from datetime import UTC, datetime, timedelta
from enum import Enum
from typing import Any

from sqlalchemy import JSON, DateTime, ForeignKey, Index, Integer, String
from sqlalchemy.orm import Mapped, Session, mapped_column, relationship

from robosystems.database import Base
from robosystems.logger import get_logger
from robosystems.utils.ulid import generate_prefixed_ulid

logger = get_logger(__name__)


class InvoiceStatus(str, Enum):
  """Invoice status states."""

  DRAFT = "draft"
  OPEN = "open"
  PAID = "paid"
  VOID = "void"
  UNCOLLECTIBLE = "uncollectible"


class BillingInvoice(Base):
  """Consolidated invoice for a billing customer.

  One invoice per customer per billing period.
  Contains line items for all billable resources (graphs, repositories, etc).
  """

  __tablename__ = "billing_invoices"

  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("binv")
  )

  org_id: Mapped[str] = mapped_column(String, ForeignKey("orgs.id"), nullable=False)

  invoice_number: Mapped[str] = mapped_column(String, unique=True, nullable=False)

  period_start: Mapped[datetime] = mapped_column(DateTime, nullable=False)
  period_end: Mapped[datetime] = mapped_column(DateTime, nullable=False)

  subtotal_cents: Mapped[int] = mapped_column(Integer, nullable=False)
  tax_cents: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
  discount_cents: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
  total_cents: Mapped[int] = mapped_column(Integer, nullable=False)

  status: Mapped[str] = mapped_column(String, default="draft", nullable=False)

  stripe_invoice_id: Mapped[str | None] = mapped_column(
    String, unique=True, nullable=True
  )

  invoice_pdf: Mapped[str | None] = mapped_column(String, nullable=True)
  hosted_invoice_url: Mapped[str | None] = mapped_column(String, nullable=True)
  currency: Mapped[str] = mapped_column(String, default="usd", nullable=False)

  sent_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
  due_date: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
  paid_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
  payment_method: Mapped[str | None] = mapped_column(String, nullable=True)
  payment_reference: Mapped[str | None] = mapped_column(String, nullable=True)

  notes: Mapped[str | None] = mapped_column(String, nullable=True)

  created_at: Mapped[datetime] = mapped_column(
    DateTime, default=lambda: datetime.now(UTC), nullable=False
  )
  updated_at: Mapped[datetime] = mapped_column(
    DateTime,
    default=lambda: datetime.now(UTC),
    onupdate=lambda: datetime.now(UTC),
    nullable=False,
  )

  line_items = relationship(
    "BillingInvoiceLineItem", back_populates="invoice", cascade="all, delete-orphan"
  )

  __table_args__ = (
    Index("idx_billing_invoice_org", "org_id"),
    Index("idx_billing_invoice_status", "status"),
    Index("idx_billing_invoice_period", "period_start", "period_end"),
    Index("idx_billing_invoice_due_date", "due_date"),
  )

  def __repr__(self) -> str:
    return f"<BillingInvoice {self.invoice_number} total=${self.total_cents / 100:.2f}>"

  @classmethod
  def create_invoice(
    cls,
    org_id: str,
    period_start: datetime,
    period_end: datetime,
    session: Session,
    payment_terms: str = "net_30",
    commit: bool = True,
  ) -> BillingInvoice:
    """Create a new invoice for a billing period.

    ``commit=False`` only flushes, so the caller's transaction stays whole.
    """
    now = datetime.now(UTC)

    invoice_number = cls._generate_invoice_number(session)

    terms_days = {
      "net_15": 15,
      "net_30": 30,
      "net_60": 60,
      "net_90": 90,
    }.get(payment_terms, 30)

    due_date = now + timedelta(days=terms_days)

    invoice = cls(
      org_id=org_id,
      invoice_number=invoice_number,
      period_start=period_start,
      period_end=period_end,
      subtotal_cents=0,
      total_cents=0,
      due_date=due_date,
      status=InvoiceStatus.DRAFT.value,
      created_at=now,
    )

    session.add(invoice)
    if commit:
      session.commit()
      session.refresh(invoice)
    else:
      session.flush()

    logger.info(f"Created invoice {invoice_number} for org {org_id}")

    return invoice

  @classmethod
  def _generate_invoice_number(cls, session: Session) -> str:
    """Generate unique invoice number."""
    now = datetime.now(UTC)
    year = now.year
    month = now.month

    count = (
      session.query(cls)
      .filter(cls.invoice_number.like(f"INV-{year}-{month:02d}-%"))
      .count()
      + 1
    )

    return f"INV-{year}-{month:02d}-{count:04d}"

  def add_line_item(
    self,
    subscription_id: str,
    resource_type: str,
    resource_id: str,
    description: str,
    amount_cents: int,
    session: Session,
    quantity: int = 1,
    line_metadata: dict | None = None,
    commit: bool = True,
  ) -> BillingInvoiceLineItem:
    """Add a line item to the invoice."""
    line_item = BillingInvoiceLineItem(
      invoice_id=self.id,
      subscription_id=subscription_id,
      resource_type=resource_type,
      resource_id=resource_id,
      description=description,
      quantity=quantity,
      unit_price_cents=amount_cents,
      amount_cents=amount_cents * quantity,
      period_start=self.period_start,
      period_end=self.period_end,
      line_metadata=line_metadata,
    )

    session.add(line_item)
    if commit:
      session.commit()

    self._recalculate_totals(session, commit=commit)

    logger.info(f"Added line item to invoice {self.invoice_number}: {description}")

    return line_item

  def _recalculate_totals(self, session: Session, commit: bool = True) -> None:
    """Recalculate invoice totals from line items.

    Reloads the lines first: one added or changed through the session rather
    than the collection is otherwise missing from a loaded ``line_items``.
    """
    session.flush()
    session.refresh(self, ["line_items"])
    total = sum(item.amount_cents for item in self.line_items)
    self.subtotal_cents = total
    self.total_cents = total + (self.tax_cents or 0) - (self.discount_cents or 0)
    self.updated_at = datetime.now(UTC)
    if commit:
      session.commit()
    else:
      session.flush()

  def finalize(self, session: Session, commit: bool = True) -> None:
    """Finalize the invoice and mark as open."""
    self.status = InvoiceStatus.OPEN.value
    self.sent_at = datetime.now(UTC)
    self.updated_at = datetime.now(UTC)

    if commit:
      session.commit()
      session.refresh(self)
    else:
      session.flush()

    logger.info(f"Finalized invoice {self.invoice_number}")

  def mark_paid(
    self, session: Session, payment_method: str, payment_reference: str | None = None
  ) -> None:
    """Mark invoice as paid."""
    self.status = InvoiceStatus.PAID.value
    self.paid_at = datetime.now(UTC)
    self.payment_method = payment_method
    self.payment_reference = payment_reference
    self.updated_at = datetime.now(UTC)

    session.commit()
    session.refresh(self)

    logger.info(f"Marked invoice {self.invoice_number} as paid")

  @classmethod
  def get_by_org_id(cls, org_id: str, session: Session) -> list[BillingInvoice]:
    """Get all invoices for an organization."""
    return session.query(cls).filter(cls.org_id == org_id).all()

  @classmethod
  def get_by_user_id(cls, user_id: str, session: Session) -> list[BillingInvoice]:
    """Get all invoices for a user (looks up user's org first)."""
    from robosystems.models.core.org import OrgUser

    membership = session.query(OrgUser).filter(OrgUser.user_id == user_id).first()

    if not membership:
      return []

    return cls.get_by_org_id(membership.org_id, session)

  @classmethod
  def get_invoice_for_period(
    cls,
    org_id: str,
    period_start: datetime,
    period_end: datetime,
    session: Session,
  ) -> BillingInvoice | None:
    """Get invoice for a specific billing period for an organization."""
    return (
      session.query(cls)
      .filter(
        cls.org_id == org_id,
        cls.period_start == period_start,
        cls.period_end == period_end,
      )
      .first()
    )

  @classmethod
  def get_by_stripe_invoice_id(
    cls, stripe_invoice_id: str, session: Session
  ) -> BillingInvoice | None:
    """Get invoice by Stripe invoice ID."""
    return session.query(cls).filter(cls.stripe_invoice_id == stripe_invoice_id).first()


class BillingInvoiceLineItem(Base):
  """Line item for a billing invoice."""

  __tablename__ = "billing_invoice_line_items"

  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("bli")
  )

  invoice_id: Mapped[str] = mapped_column(
    String, ForeignKey("billing_invoices.id"), nullable=False
  )

  subscription_id: Mapped[str | None] = mapped_column(
    String, ForeignKey("billing_subscriptions.id"), nullable=True
  )

  resource_type: Mapped[str] = mapped_column(String, nullable=False)
  resource_id: Mapped[str] = mapped_column(String, nullable=False)
  description: Mapped[str] = mapped_column(String, nullable=False)

  quantity: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
  unit_price_cents: Mapped[int] = mapped_column(Integer, nullable=False)
  amount_cents: Mapped[int] = mapped_column(Integer, nullable=False)

  period_start: Mapped[datetime] = mapped_column(DateTime, nullable=False)
  period_end: Mapped[datetime] = mapped_column(DateTime, nullable=False)

  line_metadata: Mapped[Any | None] = mapped_column(JSON, nullable=True)

  created_at: Mapped[datetime] = mapped_column(
    DateTime, default=lambda: datetime.now(UTC), nullable=False
  )

  invoice = relationship("BillingInvoice", back_populates="line_items")

  __table_args__ = (
    Index("idx_billing_line_item_invoice", "invoice_id"),
    Index("idx_billing_line_item_subscription", "subscription_id"),
    Index("idx_billing_line_item_resource", "resource_type", "resource_id"),
  )

  def __repr__(self) -> str:
    return f"<BillingInvoiceLineItem {self.description} ${self.amount_cents / 100:.2f}>"
