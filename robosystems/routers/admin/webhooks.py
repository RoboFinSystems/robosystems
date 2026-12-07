"""Admin webhook handlers for payment providers."""

from contextlib import contextmanager

from fastapi import APIRouter, Depends, HTTPException, Request, status
from sqlalchemy import text
from sqlalchemy.orm import Session

from ...config import env
from ...database import SessionFactory, engine, get_db_session
from ...logger import get_logger
from ...middleware.rate_limits import webhook_rate_limit_dependency
from ...models.core.billing import BillingAuditLog
from ...operations.providers.payment_provider import get_payment_provider
from ...security.audit_logger import SecurityAuditLogger, SecurityEventType

logger = get_logger(__name__)

router = APIRouter(prefix="/admin/v1/webhooks", tags=["admin"])


class _WebhookLogContext:
  """Stand-in for Dagster's OpExecutionContext: routes the billing handlers'
  context.log calls to the standard logger."""

  def __init__(self) -> None:
    self.log = logger


async def _process_webhook_event(
  event_id: str,
  event_type: str,
  event_data: dict,
) -> None:
  """Process a Stripe webhook event directly (no Dagster).

  Runs in the request so the HTTP status reflects the outcome: Stripe only
  redelivers on non-2xx. Uses its own session so handler transactions are
  independent of the request's. Any raise (including SubscriptionNotFoundError
  when invoice events race checkout completion) leaves the event unmarked so
  redelivery can succeed.
  """
  from robosystems.dagster.jobs.billing import (
    SubscriptionNotFoundError,
    _handle_charge_refunded,
    _handle_checkout_completed,
    _handle_invoice_created,
    _handle_invoice_updated,
    _handle_invoice_voided,
    _handle_payment_failed,
    _handle_payment_succeeded,
    _handle_setup_intent_succeeded,
    _handle_subscription_deleted,
    _handle_subscription_updated,
  )

  ctx = _WebhookLogContext()
  db = SessionFactory()

  try:
    if event_type == "checkout.session.completed":
      await _handle_checkout_completed(event_data, db, ctx)

    elif event_type == "invoice.created":
      await _handle_invoice_created(event_data, db, ctx)

    elif event_type in ("invoice.payment_succeeded", "invoice.paid"):
      await _handle_payment_succeeded(event_data, db, ctx)

    elif event_type == "invoice.payment_failed":
      await _handle_payment_failed(event_data, db, ctx)

    elif event_type == "invoice.updated":
      await _handle_invoice_updated(event_data, db, ctx)

    elif event_type == "invoice.voided":
      await _handle_invoice_voided(event_data, db, ctx)

    elif event_type == "charge.refunded":
      await _handle_charge_refunded(event_data, db, ctx)

    elif event_type == "setup_intent.succeeded":
      await _handle_setup_intent_succeeded(event_data, db, ctx)

    elif event_type == "customer.subscription.updated":
      await _handle_subscription_updated(event_data, db, ctx)

    elif event_type == "customer.subscription.deleted":
      await _handle_subscription_deleted(event_data, db, ctx)

    else:
      logger.info(
        f"Unhandled webhook event type: {event_type}",
        extra={"event_id": event_id, "event_type": event_type},
      )
      # Still mark as processed to avoid reprocessing
      BillingAuditLog.mark_webhook_processed(
        event_id, "stripe", event_type, event_data, db
      )
      return

    BillingAuditLog.mark_webhook_processed(
      event_id, "stripe", event_type, event_data, db
    )

    logger.info(
      f"Webhook processed: {event_type}",
      extra={"event_id": event_id, "event_type": event_type},
    )

  except SubscriptionNotFoundError as e:
    # Not marked as processed; the raise turns into a non-2xx response so
    # Stripe redelivers (covers invoice events racing checkout completion).
    logger.warning(
      f"Webhook {event_type} deferred for Stripe redelivery: {e}",
      extra={"event_id": event_id, "event_type": event_type},
    )
    raise
  except Exception as e:
    logger.error(
      f"Failed to process webhook {event_type}: {e}",
      exc_info=True,
      extra={"event_id": event_id, "event_type": event_type},
    )
    raise
  finally:
    db.close()


@router.post(
  "/stripe",
  status_code=status.HTTP_200_OK,
  summary="Stripe Webhook Handler",
  description="""Handle Stripe webhook events.

This endpoint receives and processes webhook events from Stripe including:
- charge.refunded - Refund processed, add negative line item to invoice
- checkout.session.completed - Payment method collected, trigger provisioning
- customer.subscription.deleted - Subscription canceled in Stripe
- customer.subscription.updated - Subscription changes from Stripe
- invoice.created - Sync Stripe invoice to database
- invoice.paid / invoice.payment_succeeded - Payment successful, mark invoice paid
- invoice.payment_failed - Payment failed, mark subscription
- invoice.updated - Invoice fields changed, sync to database
- invoice.voided - Invoice voided in Stripe
- setup_intent.succeeded - Payment method added via customer portal

**SECURITY**: This endpoint does NOT use @require_admin authentication because
Stripe webhooks cannot provide admin API keys. Instead, security is enforced
through Stripe's webhook signature verification (verify_webhook).

**Processing**: Webhooks are processed before the response is sent so the
HTTP status reflects the outcome — Stripe redelivers on any non-2xx, which is
the retry mechanism for events that arrive before their subscription exists.
Heavy operations (graph provisioning) are handled by the direct provisioning
system which manages its own async execution.

Webhooks are verified using Stripe signature before processing.""",
  operation_id="handleStripeWebhook",
)
async def handle_stripe_webhook(
  request: Request,
  db: Session = Depends(get_db_session),
  _rate_limit: None = Depends(webhook_rate_limit_dependency),
):
  """Handle Stripe webhook events."""
  # A deployment without Stripe billing receives no legitimate Stripe events;
  # the route is absent there, whatever secret is configured.
  if not env.BILLING_ENABLED:
    raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Not found")
  try:
    payload = await request.body()
    signature = request.headers.get("stripe-signature")
    client_ip = request.client.host if request.client else "unknown"

    if not signature:
      SecurityAuditLogger.log_security_event(
        event_type=SecurityEventType.AUTHORIZATION_DENIED,
        user_id=None,
        ip_address=client_ip,
        endpoint="/admin/v1/webhooks/stripe",
        details={
          "reason": "missing_webhook_signature",
          "payload_size_bytes": len(payload),
        },
        risk_level="high",
      )

      raise HTTPException(status_code=400, detail="Missing stripe-signature header")

    provider = get_payment_provider("stripe")

    try:
      event = provider.verify_webhook(payload, signature)
    except ValueError as e:
      logger.error(f"Invalid webhook signature: {e}")

      SecurityAuditLogger.log_security_event(
        event_type=SecurityEventType.AUTHORIZATION_DENIED,
        user_id=None,
        ip_address=client_ip,
        endpoint="/admin/v1/webhooks/stripe",
        details={
          "reason": "invalid_webhook_signature",
          "error": str(e),
          "signature_present": bool(signature),
          "payload_size_bytes": len(payload),
        },
        risk_level="high",
      )

      raise HTTPException(status_code=400, detail="Invalid webhook signature")

    event_type = event.get("type") or ""
    event_data = event.get("data", {}).get("object", {})
    event_id = event.get("id") or ""

    with _event_claim(event_id):
      return await _handle_claimed_event(event_id, event_type, event_data, db)

  except HTTPException:
    raise
  except Exception as e:
    logger.error(f"Failed to handle webhook: {e}", exc_info=True)
    raise HTTPException(status_code=500, detail="Failed to process webhook")


@contextmanager
def _event_claim(event_id: str):
  """Hold a per-event advisory lock for the whole processing of one delivery.

  On its own connection: handlers (provisioning among them) share and commit
  the request's session, which would release a transaction-scoped lock
  midway. Non-blocking, since the DB call is sync and a wait would stall the
  event loop the first delivery runs on; a concurrent redelivery gets a
  non-2xx and Stripe retries it once the processed check can turn it away.
  """
  params = {"key": f"stripe-webhook:{event_id}"}
  conn = engine.connect()
  acquired = False
  try:
    acquired = bool(
      conn.execute(text("SELECT pg_try_advisory_lock(hashtext(:key))"), params).scalar()
    )
    conn.commit()
    if not acquired:
      raise HTTPException(
        status_code=409, detail="Event is already being processed; retry"
      )
    yield
  finally:
    if acquired:
      try:
        conn.execute(text("SELECT pg_advisory_unlock(hashtext(:key))"), params)
        conn.commit()
      except Exception:
        # A session-level lock outlives a pooled connection's reset; only
        # discarding the connection guarantees it is released.
        conn.invalidate()
    conn.close()


async def _handle_claimed_event(
  event_id: str, event_type: str, event_data: dict, db: Session
) -> dict:
  if BillingAuditLog.is_webhook_processed(event_id, "stripe", db):
    logger.info(
      f"Webhook event already processed: {event_id}",
      extra={"event_id": event_id, "event_type": event_type},
    )
    return {"status": "success", "message": "Event already processed"}

  logger.info(
    f"Processing Stripe webhook: {event_type}",
    extra={"event_type": event_type, "event_id": event_id},
  )

  from robosystems.dagster.jobs.billing import SubscriptionNotFoundError

  try:
    await _process_webhook_event(
      event_id=event_id,
      event_type=event_type,
      event_data=event_data,
    )
  except SubscriptionNotFoundError:
    # Non-2xx so Stripe redelivers; the event was not marked as processed.
    raise HTTPException(
      status_code=409,
      detail="Event references a subscription not yet recorded; retry",
    )

  return {"status": "success", "message": "Webhook processed"}
