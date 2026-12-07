"""Billing subscriptions endpoints for managing user subscriptions."""

from fastapi import APIRouter, Body, Depends, HTTPException
from sqlalchemy.orm import Session

from ...database import get_db_session
from ...logger import get_logger
from ...middleware.auth.dependencies import get_current_user
from ...middleware.rate_limits import billing_rate_limit_dependency
from ...models.api.billing.subscription import (
  CancelSubscriptionRequest,
  GraphSubscriptionResponse,
)
from ...models.api.common import RESOURCE_ERROR_RESPONSES
from ...models.core import User
from ...models.core.billing import (
  BillingAuditLog,
  BillingEventType,
  BillingSubscription,
)
from ...models.core.billing.subscription import TERMINAL_SUBSCRIPTION_STATUSES
from ...operations.providers.payment_provider import get_payment_provider

logger = get_logger(__name__)

router = APIRouter(prefix="/billing/subscriptions", tags=["Billing"])


def _get_plan_display_name(plan_name: str, resource_type: str, resource_id: str) -> str:
  """Backwards-compat thin wrapper — prefer BillingConfig.get_plan_display_name."""
  from ...config.billing import BillingConfig

  return BillingConfig.get_plan_display_name(plan_name, resource_type, resource_id)


@router.get(
  "/{org_id}",
  response_model=list[GraphSubscriptionResponse],
  summary="List Organization Subscriptions",
  operation_id="listOrgSubscriptions",
  responses={**RESOURCE_ERROR_RESPONSES},
)
async def list_subscriptions(
  org_id: str,
  current_user: User = Depends(get_current_user),
  db: Session = Depends(get_db_session),
  _rate_limit: None = Depends(billing_rate_limit_dependency),
):
  try:
    from ...models.core import OrgUser

    membership = OrgUser.get_by_org_and_user(org_id, current_user.id, db)
    if not membership:
      raise HTTPException(
        status_code=403,
        detail="You are not a member of this organization",
      )

    filters = [
      BillingSubscription.org_id == org_id,
      # Exclude orphaned subscriptions that never completed provisioning
      ~(
        BillingSubscription.status.in_(["canceled", "failed"])
        & BillingSubscription.resource_id.is_(None)
      ),
    ]

    # Billing is org-scoped but repository access is per-user: owners/admins
    # see the whole org; others see only rows attributed to them. Graph
    # subscriptions have NULL user_id (org-level), so members don't see the
    # org's graph inventory either.
    if not membership.can_manage_billing():
      filters.append(BillingSubscription.user_id == current_user.id)

    subscriptions = (
      db.query(BillingSubscription)
      .filter(*filters)
      .order_by(BillingSubscription.created_at.desc())
      .all()
    )

    result = []
    for sub in subscriptions:
      result.append(
        GraphSubscriptionResponse(
          id=str(sub.id),
          resource_type=sub.resource_type,
          resource_id=sub.resource_id or "",
          user_id=sub.user_id,
          plan_name=sub.plan_name,
          plan_display_name=_get_plan_display_name(
            sub.plan_name, sub.resource_type, sub.resource_id or ""
          ),
          billing_interval=sub.billing_interval,
          status=sub.status,
          base_price_cents=sub.base_price_cents,
          current_period_start=(
            sub.current_period_start.isoformat() if sub.current_period_start else None
          ),
          current_period_end=(
            sub.current_period_end.isoformat() if sub.current_period_end else None
          ),
          started_at=sub.started_at.isoformat() if sub.started_at else None,
          canceled_at=(sub.canceled_at.isoformat() if sub.canceled_at else None),
          trial_ends_at=(sub.trial_ends_at.isoformat() if sub.trial_ends_at else None),
          ends_at=sub.ends_at.isoformat() if sub.ends_at else None,
          created_at=sub.created_at.isoformat(),
        )
      )

    logger.info(
      f"Listed {len(result)} subscriptions for user {current_user.id}",
      extra={"user_id": current_user.id, "count": len(result)},
    )

    return result

  except HTTPException:
    raise
  except Exception as e:
    logger.error(f"Failed to list subscriptions: {e}", exc_info=True)
    raise HTTPException(status_code=500, detail="Failed to retrieve subscriptions")


@router.get(
  "/{org_id}/subscription/{subscription_id}",
  response_model=GraphSubscriptionResponse,
  summary="Get Organization Subscription Details",
  operation_id="getOrgSubscription",
  responses={**RESOURCE_ERROR_RESPONSES},
)
async def get_subscription(
  org_id: str,
  subscription_id: str,
  current_user: User = Depends(get_current_user),
  db: Session = Depends(get_db_session),
  _rate_limit: None = Depends(billing_rate_limit_dependency),
):
  try:
    from ...models.core import OrgUser

    membership = OrgUser.get_by_org_and_user(org_id, current_user.id, db)
    if not membership:
      raise HTTPException(
        status_code=403,
        detail="You are not a member of this organization",
      )

    filters = [
      BillingSubscription.id == subscription_id,
      BillingSubscription.org_id == org_id,
    ]

    # Same narrowing as the listing, so fetch-by-id can't bypass it.
    if not membership.can_manage_billing():
      filters.append(BillingSubscription.user_id == current_user.id)

    subscription = db.query(BillingSubscription).filter(*filters).first()

    if not subscription:
      raise HTTPException(status_code=404, detail="Subscription not found")

    return GraphSubscriptionResponse(
      id=str(subscription.id),
      resource_type=subscription.resource_type,
      resource_id=subscription.resource_id or "",
      user_id=subscription.user_id,
      plan_name=subscription.plan_name,
      plan_display_name=_get_plan_display_name(
        subscription.plan_name,
        subscription.resource_type,
        subscription.resource_id or "",
      ),
      billing_interval=subscription.billing_interval,
      status=subscription.status,
      base_price_cents=subscription.base_price_cents,
      current_period_start=(
        subscription.current_period_start.isoformat()
        if subscription.current_period_start
        else None
      ),
      current_period_end=(
        subscription.current_period_end.isoformat()
        if subscription.current_period_end
        else None
      ),
      started_at=(
        subscription.started_at.isoformat() if subscription.started_at else None
      ),
      canceled_at=(
        subscription.canceled_at.isoformat() if subscription.canceled_at else None
      ),
      trial_ends_at=(
        subscription.trial_ends_at.isoformat() if subscription.trial_ends_at else None
      ),
      ends_at=subscription.ends_at.isoformat() if subscription.ends_at else None,
      created_at=subscription.created_at.isoformat(),
    )

  except HTTPException:
    raise
  except Exception as e:
    logger.error(f"Failed to get subscription: {e}", exc_info=True)
    raise HTTPException(status_code=500, detail="Failed to retrieve subscription")


@router.post(
  "/{org_id}/subscription/{subscription_id}/cancel",
  response_model=GraphSubscriptionResponse,
  summary="Cancel Organization Subscription",
  description=(
    "Cancels a subscription. Default behavior cancels at period end "
    "(subscription stays active through the current cycle). Pass "
    "`immediate=true` with `confirm=<resource_id>` to terminate now and "
    "trigger fast-path deprovisioning of the underlying resource. Requires "
    "org owner role."
  ),
  operation_id="cancelOrgSubscription",
  responses={**RESOURCE_ERROR_RESPONSES},
)
async def cancel_subscription(
  org_id: str,
  subscription_id: str,
  body: CancelSubscriptionRequest = Body(default_factory=CancelSubscriptionRequest),
  current_user: User = Depends(get_current_user),
  db: Session = Depends(get_db_session),
  _rate_limit: None = Depends(billing_rate_limit_dependency),
):
  try:
    from ...models.core import OrgRole, OrgUser

    membership = OrgUser.get_by_org_and_user(org_id, current_user.id, db)
    if not membership:
      raise HTTPException(
        status_code=403,
        detail="You are not a member of this organization",
      )

    if membership.role != OrgRole.OWNER:
      raise HTTPException(
        status_code=403,
        detail="Only organization owners can cancel subscriptions",
      )

    subscription = (
      db.query(BillingSubscription)
      .filter(
        BillingSubscription.id == subscription_id,
        BillingSubscription.org_id == org_id,
      )
      .first()
    )

    if not subscription:
      raise HTTPException(status_code=404, detail="Subscription not found")

    if subscription.status in ["canceled", "canceling"]:
      raise HTTPException(status_code=400, detail="Subscription is already canceled")

    if subscription.status == "upgrading":
      raise HTTPException(
        status_code=400,
        detail="Cannot cancel during tier upgrade. Please wait for upgrade to complete.",
      )

    # Resource-scoped cancellation lives with the resource (graphs:
    # delete-graph; repositories: /v1/graphs/{repo_id}/subscription/cancel),
    # one canonical path per type. This endpoint is for future
    # non-resource-scoped subscriptions.
    if subscription.resource_type == "graph":
      raise HTTPException(
        status_code=400,
        detail=(
          "Cancellation of a graph subscription must go through "
          f"POST /v1/graphs/{subscription.resource_id}/operations/delete-graph "
          "(supports both immediate and `at_period_end=true` modes)."
        ),
      )

    if subscription.resource_type == "repository":
      raise HTTPException(
        status_code=400,
        detail=(
          "Cancellation of a repository subscription must go through "
          f"POST /v1/graphs/{subscription.resource_id}/subscriptions/cancel "
          "(supports both period-end and `immediate=true` modes)."
        ),
      )

    if body.immediate:
      if not body.confirm or body.confirm != (subscription.resource_id or ""):
        raise HTTPException(
          status_code=400,
          detail=(
            "Immediate cancellation requires `confirm` to match the "
            "subscription's resource_id."
          ),
        )

    # Stripe's cancel does not prorate or refund; credit-on-account is
    # handled separately.
    if subscription.stripe_subscription_id:
      try:
        provider = get_payment_provider("stripe")
        if body.immediate:
          provider.cancel_subscription(subscription.stripe_subscription_id)
          logger.info(
            f"Immediately canceled Stripe subscription "
            f"{subscription.stripe_subscription_id}",
            extra={"subscription_id": subscription_id},
          )
        else:
          provider.stripe.Subscription.modify(
            subscription.stripe_subscription_id,
            cancel_at_period_end=True,
          )
          logger.info(
            f"Canceled Stripe subscription "
            f"{subscription.stripe_subscription_id} at period end",
            extra={"subscription_id": subscription_id},
          )
      except Exception as e:
        logger.error(
          f"Failed to cancel Stripe subscription: {e}",
          extra={"subscription_id": subscription_id},
          exc_info=True,
        )

    subscription.cancel(db, immediate=body.immediate)

    BillingAuditLog.log_event(
      session=db,
      event_type=BillingEventType.SUBSCRIPTION_CANCELED,
      description=(
        f"Subscription {subscription_id} canceled "
        f"({'immediate' if body.immediate else 'period_end'})"
      ),
      actor_type="user",
      actor_user_id=current_user.id,
      org_id=org_id,
      subscription_id=subscription_id,
      event_data={
        "immediate": body.immediate,
        "resource_type": subscription.resource_type,
        "resource_id": subscription.resource_id,
      },
    )

    logger.info(
      f"Canceled subscription {subscription_id} for org {org_id} "
      f"(immediate={body.immediate})",
      extra={
        "org_id": org_id,
        "user_id": current_user.id,
        "subscription_id": subscription_id,
        "immediate": body.immediate,
      },
    )

    return GraphSubscriptionResponse(
      id=str(subscription.id),
      resource_type=subscription.resource_type,
      resource_id=subscription.resource_id or "",
      user_id=subscription.user_id,
      plan_name=subscription.plan_name,
      plan_display_name=_get_plan_display_name(
        subscription.plan_name,
        subscription.resource_type,
        subscription.resource_id or "",
      ),
      billing_interval=subscription.billing_interval,
      status=subscription.status,
      base_price_cents=subscription.base_price_cents,
      current_period_start=(
        subscription.current_period_start.isoformat()
        if subscription.current_period_start
        else None
      ),
      current_period_end=(
        subscription.current_period_end.isoformat()
        if subscription.current_period_end
        else None
      ),
      started_at=(
        subscription.started_at.isoformat() if subscription.started_at else None
      ),
      canceled_at=(
        subscription.canceled_at.isoformat() if subscription.canceled_at else None
      ),
      trial_ends_at=(
        subscription.trial_ends_at.isoformat() if subscription.trial_ends_at else None
      ),
      ends_at=subscription.ends_at.isoformat() if subscription.ends_at else None,
      created_at=subscription.created_at.isoformat(),
    )

  except HTTPException:
    raise
  except Exception as e:
    logger.error(f"Failed to cancel subscription: {e}", exc_info=True)
    raise HTTPException(status_code=500, detail="Failed to cancel subscription")


@router.post(
  "/{org_id}/subscription/{subscription_id}/resume",
  response_model=GraphSubscriptionResponse,
  summary="Keep Subscription",
  description=(
    "Takes back a cancellation scheduled for the end of the billing period, "
    "before that period ends: the subscription renews as before and nothing "
    "is torn down. A graph's subscription can be kept by an org owner; a "
    "repository seat by the member who holds it or an org owner or admin. "
    "An immediate cancellation cannot be taken back."
  ),
  operation_id="resumeOrgSubscription",
  responses={**RESOURCE_ERROR_RESPONSES},
)
async def resume_subscription(
  org_id: str,
  subscription_id: str,
  current_user: User = Depends(get_current_user),
  db: Session = Depends(get_db_session),
  _rate_limit: None = Depends(billing_rate_limit_dependency),
) -> GraphSubscriptionResponse:
  from ...models.core import OrgRole, OrgUser
  from ...operations.billing.repository_subscriptions import (
    reconcile_repository_grant,
  )
  from ..graphs.subscriptions import subscription_to_response

  membership = OrgUser.get_by_org_and_user(org_id, current_user.id, db)
  if not membership:
    raise HTTPException(
      status_code=403, detail="You are not a member of this organization"
    )

  subscription = (
    db.query(BillingSubscription)
    .filter(
      BillingSubscription.id == subscription_id,
      BillingSubscription.org_id == org_id,
    )
    .first()
  )
  if not subscription:
    raise HTTPException(status_code=404, detail="Subscription not found")

  # The same authority that cancels: a graph is the owner's, a seat is its
  # holder's or an owner's or admin's.
  if subscription.resource_type == "repository":
    allowed = subscription.user_id == current_user.id or membership.role in (
      OrgRole.OWNER,
      OrgRole.ADMIN,
    )
  else:
    allowed = membership.role == OrgRole.OWNER
  if not allowed:
    raise HTTPException(
      status_code=403,
      detail="You do not have permission to keep this subscription",
    )

  if not subscription.is_resumable:
    raise HTTPException(
      status_code=409,
      detail=(
        "Only a cancellation scheduled for the end of the billing period can "
        "be taken back, and only before the period ends."
      ),
    )

  # A seat bought again while this one ran out its period is the live one;
  # keeping both would renew both.
  if (
    subscription.resource_type == "repository"
    and subscription.user_id
    and subscription.resource_id
  ):
    replacement = BillingSubscription.get_by_resource_and_user(
      resource_type="repository",
      resource_id=subscription.resource_id,
      user_id=subscription.user_id,
      session=db,
      exclude_statuses=TERMINAL_SUBSCRIPTION_STATUSES,
    )
    if replacement is not None and replacement.id != subscription.id:
      raise HTTPException(
        status_code=409,
        detail=(
          "A newer subscription to this repository is already in force, so "
          "this one cannot be kept as well."
        ),
      )

  # Provider first: if Stripe still holds the cancel, nothing local changes.
  if subscription.stripe_subscription_id:
    try:
      get_payment_provider("stripe").stripe.Subscription.modify(
        subscription.stripe_subscription_id, cancel_at_period_end=False
      )
    except Exception as e:
      logger.error(
        f"Failed to resume Stripe subscription: {e}",
        extra={"subscription_id": subscription_id},
        exc_info=True,
      )
      raise HTTPException(
        status_code=502,
        detail=(
          "The payment provider could not keep this subscription. "
          "No changes were made; please try again."
        ),
      )

  subscription.resume(db)
  if subscription.resource_type == "repository":
    reconcile_repository_grant(subscription, db)

  BillingAuditLog.log_event(
    session=db,
    event_type=BillingEventType.SUBSCRIPTION_RESUMED,
    description=f"Subscription {subscription_id} kept: scheduled cancellation taken back",
    actor_type="user",
    actor_user_id=current_user.id,
    org_id=org_id,
    subscription_id=subscription_id,
    event_data={
      "resource_type": subscription.resource_type,
      "resource_id": subscription.resource_id,
    },
  )

  return subscription_to_response(subscription)
