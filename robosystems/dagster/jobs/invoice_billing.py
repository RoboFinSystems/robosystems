"""Dagster job for invoice billing subscription renewals.

Handles period rotation and invoice generation for subscriptions
that use invoice billing (no Stripe subscription).
"""

import logging
from datetime import UTC, datetime

from dagster import Config, OpExecutionContext, job, op
from sqlalchemy.orm import Session

from robosystems.dagster.resources import DatabaseResource

logger = logging.getLogger(__name__)


class RenewInvoiceSubscriptionsConfig(Config):
  """Configuration for renewing invoice-billed subscriptions."""

  subscription_ids: list[str]


def _renew_subscriptions(
  subscription_ids: list[str],
  session: Session,
  log: logging.Logger,
) -> dict:
  """Core renewal logic, testable without Dagster infrastructure.

  For each subscription ID:
  1. Load the subscription and its billing customer
  2. Re-verify eligibility (active, no stripe sub, invoice billing enabled)
  3. Rotate the billing period
  4. Generate a renewal invoice
  5. Log an audit event
  """
  from robosystems.models.core.billing import (
    BillingAuditLog,
    BillingCustomer,
    BillingSubscription,
  )
  from robosystems.models.core.billing.audit_log import BillingEventType
  from robosystems.operations.graph.subscription_service import (
    generate_subscription_invoice,
  )

  renewed_count = 0
  skipped_count = 0
  errors: list[str] = []

  for sub_id in subscription_ids:
    try:
      # Locked, so a duplicate run queued behind this one waits here and then
      # sees the rotated period below instead of renewing it again.
      subscription = (
        session.query(BillingSubscription)
        .filter(BillingSubscription.id == sub_id)
        .with_for_update()
        .first()
      )

      if not subscription:
        log.warning(f"Subscription {sub_id} not found, skipping")
        skipped_count += 1
        continue

      customer = BillingCustomer.get_by_org_id(subscription.org_id, session)
      if not customer:
        log.warning(
          f"No billing customer for org {subscription.org_id}, skipping {sub_id}"
        )
        skipped_count += 1
        continue

      # Re-verify eligibility (may have changed since sensor ran)
      if not subscription.is_active():
        log.info(f"Subscription {sub_id} no longer active, skipping")
        skipped_count += 1
        continue

      if subscription.stripe_subscription_id is not None:
        log.info(f"Subscription {sub_id} has Stripe subscription, skipping")
        skipped_count += 1
        continue

      if not customer.invoice_billing_enabled:
        log.info(
          f"Invoice billing not enabled for org {subscription.org_id}, skipping {sub_id}"
        )
        skipped_count += 1
        continue

      if not subscription.current_period_end:
        log.warning(f"Subscription {sub_id} has no period end, skipping")
        skipped_count += 1
        continue

      period_end = subscription.current_period_end
      if period_end.tzinfo is None:
        period_end = period_end.replace(tzinfo=UTC)
      if period_end > datetime.now(UTC):
        log.info(f"Subscription {sub_id} period has not ended, skipping")
        skipped_count += 1
        continue

      # Rotation, invoice and audit commit together or not at all; on failure
      # the subscription reappears, unrotated, on the next sensor tick.
      try:
        old_period_end = subscription.current_period_end
        subscription.renew_period(session)

        invoice = generate_subscription_invoice(
          subscription=subscription,
          customer=customer,
          description=_renewal_description(subscription),
          session=session,
          commit=False,
        )

        BillingAuditLog.log_event(
          session=session,
          event_type=BillingEventType.SUBSCRIPTION_RENEWED,
          org_id=subscription.org_id,
          subscription_id=subscription.id,
          invoice_id=invoice.id,
          description=f"Subscription {subscription.id} renewed: period {old_period_end} -> {subscription.current_period_end}",
          actor_type="dagster",
          event_data={
            "old_period_end": old_period_end.isoformat() if old_period_end else None,
            "new_period_start": (
              subscription.current_period_start.isoformat()
              if subscription.current_period_start
              else None
            ),
            "new_period_end": subscription.current_period_end.isoformat(),
            "invoice_id": invoice.id,
            "plan_name": subscription.plan_name,
            "amount_cents": subscription.base_price_cents,
          },
          commit=False,
        )

        session.commit()
        renewed_count += 1
        log.info(
          f"Renewed subscription {sub_id}: "
          f"period {subscription.current_period_start} -> {subscription.current_period_end}, "
          f"invoice {invoice.id}"
        )
      except Exception:
        session.rollback()
        raise

    except Exception as e:
      error_msg = f"Failed to renew subscription {sub_id}: {e}"
      errors.append(error_msg)
      log.error(error_msg)

  log.info(
    f"Invoice billing renewal complete: "
    f"{renewed_count} renewed, {skipped_count} skipped, {len(errors)} errors"
  )

  return {
    "renewed_count": renewed_count,
    "skipped_count": skipped_count,
    "errors": errors,
  }


def _renewal_description(subscription) -> str:
  """The renewal invoice's line: what is renewed, and on which plan."""
  from robosystems.config.billing import BillingConfig

  if subscription.resource_type == "repository":
    plan_config = BillingConfig.get_repository_plan(
      subscription.resource_id or "", subscription.plan_name
    )
    kind = "Repository"
  else:
    plan_config = BillingConfig.get_subscription_plan(subscription.plan_name)
    kind = "Graph"
  label = plan_config["display_name"] if plan_config else subscription.plan_name
  return f"{kind} subscription renewal - {label}"


@op
def renew_invoice_subscriptions(
  context: OpExecutionContext,
  db: DatabaseResource,
  config: RenewInvoiceSubscriptionsConfig,
) -> dict:
  """Renew invoice-billed subscriptions by rotating periods and generating invoices."""
  with db.get_session() as session:
    return _renew_subscriptions(config.subscription_ids, session, context.log)


@job(
  tags={
    "dagster/priority": "1",
  }
)
def invoice_subscription_renewal_job():
  """Renew invoice-billed subscriptions with period rotation and invoice generation."""
  renew_invoice_subscriptions()
