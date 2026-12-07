"""Moving a provider-billed subscription onto the invoice-billed lane.

A subscription is invoice-billed when it carries no provider subscription and
its org has invoice billing enabled. The move detaches the row from the
provider, then cancels the provider subscription without proration: the
provider has been paid through the current period, the row keeps that period,
and the renewal sensor issues the first local invoice when it ends. No period
is billed twice and none is skipped.

The row is detached before the provider is told, so the provider's own
"subscription deleted" event finds a row that is already invoice-billed and is
ignored (`moved_subscription_for`). If the provider call fails the row is
re-attached; if the process dies between the two, the row remembers the
provider subscription it left and a second call finishes the cancel.
"""

from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy.orm import Session

from robosystems.logger import get_logger
from robosystems.models.core.billing import (
  BillingAuditLog,
  BillingCustomer,
  BillingSubscription,
  SubscriptionStatus,
)
from robosystems.models.core.billing.audit_log import BillingEventType

logger = get_logger(__name__)

MOVED_FROM_PROVIDER = "moved_from_provider_subscription_id"

_DETACHED_FIELDS = (
  "stripe_subscription_id",
  "stripe_product_id",
  "stripe_price_id",
  "provider_subscription_id",
  "provider_customer_id",
)


class InvoiceLaneMoveError(ValueError):
  """The subscription cannot be moved to invoice billing as it stands."""


class ProviderCancelError(InvoiceLaneMoveError):
  """The provider did not cancel its subscription; the move can be retried."""


@dataclass(frozen=True)
class InvoiceLaneMove:
  """One subscription's move, planned or applied.

  ``resumed`` marks a move whose row was already detached by an earlier call
  that did not reach the provider.
  """

  subscription_id: str
  org_id: str
  resource_type: str
  resource_id: str | None
  plan_name: str
  base_price_cents: int
  provider_subscription_id: str
  paid_through: datetime
  resumed: bool


def _as_utc(value: datetime) -> datetime:
  return value.replace(tzinfo=UTC) if value.tzinfo is None else value


def moved_subscription_for(
  provider_subscription_id: str, session: Session
) -> BillingSubscription | None:
  """The subscription that left this provider subscription for invoice
  billing, or None."""
  return (
    session.query(BillingSubscription)
    .filter(
      BillingSubscription.subscription_metadata[MOVED_FROM_PROVIDER].astext
      == provider_subscription_id
    )
    .first()
  )


def plan_move_to_invoice(
  subscription: BillingSubscription, session: Session
) -> InvoiceLaneMove:
  """What moving the subscription would do. Changes nothing.

  Raises InvoiceLaneMoveError when the move would bill a period twice, skip
  one, or leave the row on a lane nothing renews. A move already detached is
  never refused: finishing it is what stops the provider billing.
  """
  metadata = subscription.subscription_metadata or {}
  if subscription.stripe_subscription_id is None:
    left = metadata.get(MOVED_FROM_PROVIDER)
    if not left:
      raise InvoiceLaneMoveError(
        f"Subscription {subscription.id} is already invoice-billed"
      )
    # Already detached by a move that never reached the provider, which may
    # still be billing. Nothing is left to refuse: only the cancel remains.
    return _move(subscription, left, resumed=True)

  customer = BillingCustomer.get_by_org_id(subscription.org_id, session)
  if customer is None or not customer.invoice_billing_enabled:
    raise InvoiceLaneMoveError(
      f"Org {subscription.org_id} does not have invoice billing enabled; "
      "enable it first"
    )

  if subscription.status != SubscriptionStatus.ACTIVE.value:
    raise InvoiceLaneMoveError(
      f"Subscription {subscription.id} is {subscription.status}; only an active "
      "subscription can move"
    )

  now = datetime.now(UTC)
  if subscription.trial_ends_at and _as_utc(subscription.trial_ends_at) > now:
    raise InvoiceLaneMoveError(
      f"Subscription {subscription.id} is in a trial; nothing has been paid yet"
    )

  period_end = subscription.current_period_end
  if period_end is None or _as_utc(period_end) <= now:
    raise InvoiceLaneMoveError(
      f"Subscription {subscription.id} has no current period still running; "
      "wait for the provider's renewal to land"
    )

  return _move(subscription, subscription.stripe_subscription_id, resumed=False)


def _move(
  subscription: BillingSubscription, provider_subscription_id: str, *, resumed: bool
) -> InvoiceLaneMove:
  period_end = subscription.current_period_end
  return InvoiceLaneMove(
    subscription_id=subscription.id,
    org_id=subscription.org_id,
    resource_type=subscription.resource_type,
    resource_id=subscription.resource_id,
    plan_name=subscription.plan_name,
    base_price_cents=subscription.base_price_cents,
    provider_subscription_id=provider_subscription_id,
    paid_through=_as_utc(period_end) if period_end else datetime.now(UTC),
    resumed=resumed,
  )


def apply_move_to_invoice(
  subscription: BillingSubscription,
  session: Session,
  *,
  actor_type: str = "admin",
  actor_detail: dict | None = None,
) -> InvoiceLaneMove:
  """Move the subscription to invoice billing and stop the provider billing it.

  Raises InvoiceLaneMoveError if the move is refused and ProviderCancelError
  if the provider cancel fails; on a failed cancel the row is left
  provider-billed, as it was.
  """
  from robosystems.operations.providers.payment_provider import get_payment_provider

  move = plan_move_to_invoice(subscription, session)

  attached = {field: getattr(subscription, field) for field in _DETACHED_FIELDS}
  previous_provider = subscription.payment_provider
  if not move.resumed:
    for field in _DETACHED_FIELDS:
      setattr(subscription, field, None)
    subscription.payment_provider = "invoice"
    subscription.subscription_metadata = {
      **(subscription.subscription_metadata or {}),
      MOVED_FROM_PROVIDER: move.provider_subscription_id,
    }
    subscription.updated_at = datetime.now(UTC)
    session.commit()

  try:
    # No proration and no final invoice: the period already paid stays paid.
    get_payment_provider("stripe").cancel_subscription(move.provider_subscription_id)
  except Exception as exc:
    if not move.resumed:
      for field, value in attached.items():
        setattr(subscription, field, value)
      subscription.payment_provider = previous_provider
      subscription.subscription_metadata = {
        key: value
        for key, value in (subscription.subscription_metadata or {}).items()
        if key != MOVED_FROM_PROVIDER
      }
      subscription.updated_at = datetime.now(UTC)
      session.commit()
      raise ProviderCancelError(
        f"Could not cancel the provider subscription for {subscription.id}; "
        "it is still provider-billed"
      ) from exc
    raise ProviderCancelError(
      f"Could not cancel the provider subscription for {subscription.id}; "
      "it is detached but the provider may still be billing: run the move again"
    ) from exc

  BillingAuditLog.log_event(
    session=session,
    event_type=BillingEventType.SUBSCRIPTION_MOVED_TO_INVOICE,
    org_id=subscription.org_id,
    subscription_id=subscription.id,
    description=(
      f"Subscription {subscription.id} moved to invoice billing; "
      f"first invoice at {move.paid_through.isoformat()}"
    ),
    actor_type=actor_type,
    event_data={
      **(actor_detail or {}),
      "provider_subscription_id": move.provider_subscription_id,
      "paid_through": move.paid_through.isoformat(),
      "resumed": move.resumed,
    },
  )

  logger.info(
    f"Moved subscription {subscription.id} to invoice billing",
    extra={
      "subscription_id": subscription.id,
      "org_id": subscription.org_id,
      "paid_through": move.paid_through.isoformat(),
      "resumed": move.resumed,
    },
  )
  return move
