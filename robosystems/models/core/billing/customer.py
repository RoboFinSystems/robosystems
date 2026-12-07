"""Billing customer model - stores payment information for organizations."""

from datetime import UTC, datetime

from sqlalchemy import Boolean, DateTime, ForeignKey, String
from sqlalchemy.orm import Mapped, Session, mapped_column

from robosystems.database import Base
from robosystems.logger import get_logger

logger = get_logger(__name__)


class BillingCustomer(Base):
  """An org's billing identity: provider customer, payment terms, method.

  Keyed on ``org_id`` — one billing customer per organization.
  """

  __tablename__ = "billing_customers"

  org_id: Mapped[str] = mapped_column(String, ForeignKey("orgs.id"), primary_key=True)

  stripe_customer_id: Mapped[str | None] = mapped_column(
    String, unique=True, nullable=True
  )
  has_payment_method: Mapped[bool] = mapped_column(
    Boolean, default=False, nullable=False
  )
  default_payment_method_id: Mapped[str | None] = mapped_column(String, nullable=True)

  invoice_billing_enabled: Mapped[bool] = mapped_column(
    Boolean, default=False, nullable=False
  )
  billing_email: Mapped[str | None] = mapped_column(String, nullable=True)
  billing_contact_name: Mapped[str | None] = mapped_column(String, nullable=True)
  payment_terms: Mapped[str] = mapped_column(String, default="net_30", nullable=False)

  created_at: Mapped[datetime] = mapped_column(
    DateTime, default=lambda: datetime.now(UTC), nullable=False
  )
  updated_at: Mapped[datetime] = mapped_column(
    DateTime,
    default=lambda: datetime.now(UTC),
    onupdate=lambda: datetime.now(UTC),
    nullable=False,
  )

  def __repr__(self) -> str:
    return f"<BillingCustomer org_id={self.org_id} invoice_enabled={self.invoice_billing_enabled}>"

  @classmethod
  def get_or_create(cls, org_id: str, session: Session) -> BillingCustomer:
    """Get or create billing customer for an organization."""
    customer = session.query(cls).filter(cls.org_id == org_id).first()

    if not customer:
      customer = cls(org_id=org_id)
      session.add(customer)
      session.commit()
      session.refresh(customer)
      logger.info(f"Created billing customer for org {org_id}")

    return customer

  @classmethod
  def get_by_org_id(cls, org_id: str, session: Session) -> BillingCustomer | None:
    """Get billing customer by organization ID."""
    return session.query(cls).filter(cls.org_id == org_id).first()

  @classmethod
  def get_by_user_id(cls, user_id: str, session: Session) -> BillingCustomer | None:
    """Get billing customer by user ID (looks up user's org first)."""
    from robosystems.models.core.org import OrgUser

    org_user = session.query(OrgUser).filter(OrgUser.user_id == user_id).first()

    if not org_user:
      return None

    return cls.get_by_org_id(org_user.org_id, session)

  @classmethod
  def get_by_stripe_customer_id(
    cls, stripe_customer_id: str, session: Session
  ) -> BillingCustomer | None:
    """Get billing customer by Stripe customer ID."""
    return (
      session.query(cls).filter(cls.stripe_customer_id == stripe_customer_id).first()
    )

  @property
  def bills_through_provider(self) -> bool:
    """Whether a new subscription is created with the payment provider: a
    card on file, unless the org is invoice-billed, whose contract wins."""
    return bool(
      self.has_payment_method
      and self.stripe_customer_id
      and not self.invoice_billing_enabled
    )

  def can_provision_resources(
    self, environment: str, billing_enabled: bool
  ) -> tuple[bool, str | None]:
    """Whether the customer may provision resources, with a refusal reason.

    With ``billing_enabled`` false everything is permitted; otherwise the org
    needs invoice billing turned on or a payment method on file.
    """
    if not billing_enabled:
      return (True, None)

    if self.invoice_billing_enabled:
      return (True, None)

    if self.has_payment_method:
      return (True, None)

    return (
      False,
      "Payment method required. Please add a credit card or contact support for invoice billing options.",
    )

  def update_payment_method(
    self, stripe_payment_method_id: str, session: Session
  ) -> None:
    """Update default payment method."""
    self.default_payment_method_id = stripe_payment_method_id
    self.has_payment_method = True
    self.updated_at = datetime.now(UTC)
    session.commit()
    session.refresh(self)
    logger.info(f"Updated payment method for billing customer {self.org_id}")

  def enable_invoice_billing(
    self,
    billing_email: str,
    billing_contact_name: str,
    payment_terms: str,
    session: Session,
  ) -> None:
    """Enable invoice billing for enterprise customers."""
    self.invoice_billing_enabled = True
    self.billing_email = billing_email
    self.billing_contact_name = billing_contact_name
    self.payment_terms = payment_terms
    self.updated_at = datetime.now(UTC)
    session.commit()
    session.refresh(self)
    logger.info(f"Enabled invoice billing for customer {self.org_id}")
