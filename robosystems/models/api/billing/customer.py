"""Customer and payment method API models."""

from pydantic import BaseModel, Field


class PaymentMethod(BaseModel):
  """Payment method information."""

  id: str = Field(..., description="Payment method ID")
  type: str = Field(..., description="Payment method type (card, bank_account, etc.)")
  brand: str | None = Field(
    default=None, description="Card brand (visa, mastercard, etc.)"
  )
  last4: str | None = Field(
    default=None, description="Last 4 digits of the card or account number"
  )
  exp_month: int | None = Field(
    default=None, description="Expiration month of the card"
  )
  exp_year: int | None = Field(default=None, description="Expiration year of the card")
  is_default: bool = Field(
    ..., description="Whether this is the default payment method"
  )


class BillingCustomer(BaseModel):
  """Billing customer information for an organization."""

  org_id: str = Field(..., description="Organization ID")
  has_payment_method: bool = Field(
    ..., description="Whether organization has a payment method on file"
  )
  invoice_billing_enabled: bool = Field(
    ..., description="Whether invoice billing is enabled (enterprise customers)"
  )
  payment_methods: list[PaymentMethod] = Field(
    ..., description="List of payment methods on file"
  )
  stripe_customer_id: str | None = Field(
    default=None, description="Stripe customer ID if applicable"
  )
  created_at: str = Field(..., description="Customer creation timestamp (ISO format)")


class PortalSessionResponse(BaseModel):
  """Response for customer portal session creation."""

  portal_url: str | None = Field(
    default=None,
    description="Stripe Customer Portal URL where user can manage payment methods",
  )
  billing_disabled: bool = Field(
    default=False,
    description="True when billing is disabled on this deployment (no portal exists)",
  )
