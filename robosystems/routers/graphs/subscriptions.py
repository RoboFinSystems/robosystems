"""Unified subscription management endpoints for graphs and repositories."""

from datetime import UTC, datetime

from fastapi import APIRouter, Body, Depends, HTTPException, Path, status
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from ...config import BillingConfig, env
from ...config.shared_repositories import (
  is_shared_repository_or_subgraph as _is_shared_repo_or_sub,
)
from ...config.shared_repositories import (
  resolve_shared_repository_parent,
)
from ...database import get_db_session
from ...logger import get_logger
from ...middleware.auth.dependencies import get_current_user
from ...middleware.graph.types import GRAPH_OR_SUBGRAPH_ID_PATTERN
from ...middleware.rate_limits import subscription_aware_rate_limit_dependency
from ...models.api.billing.subscription import (
  CancelSubscriptionRequest,
  CreateRepositorySubscriptionRequest,
  GraphSubscriptionResponse,
  UpgradeSubscriptionRequest,
)
from ...models.api.common import RESOURCE_ERROR_RESPONSES
from ...models.core import User, UserRepository
from ...models.core.billing import BillingAuditLog, BillingCustomer, BillingSubscription
from ...models.core.billing.audit_log import BillingEventType
from ...models.core.billing.subscription import (
  TERMINAL_SUBSCRIPTION_STATUSES,
  SubscriptionStatus,
)

logger = get_logger(__name__)

router = APIRouter(
  tags=["Subscriptions"],
  dependencies=[Depends(get_current_user)],
)


def is_shared_repository(graph_id: str) -> bool:
  return _is_shared_repo_or_sub(graph_id)


def _get_plan_display_name(plan_name: str, resource_type: str, resource_id: str) -> str:
  """Backwards-compat thin wrapper — prefer BillingConfig.get_plan_display_name."""
  return BillingConfig.get_plan_display_name(plan_name, resource_type, resource_id)


def _resolve_subscription_target(
  current_user: User,
  target_user_id: str | None,
  db: Session,
) -> tuple[str, str]:
  """Resolve whose subscription is being managed, and authorize it.

  Members manage their own; org owners and admins manage any member's (the org
  is paying). Returns (target_user_id, org_id).
  """
  from ...models.core import OrgUser

  user_orgs = OrgUser.get_user_orgs(current_user.id, db)
  if not user_orgs:
    raise HTTPException(
      status_code=403, detail="You are not a member of any organization"
    )
  membership = user_orgs[0]

  if not target_user_id or target_user_id == current_user.id:
    return current_user.id, membership.org_id

  if not membership.can_manage_billing():
    raise HTTPException(
      status_code=403,
      detail="Only organization owners and admins can manage another member's subscription",
    )

  if not OrgUser.get_by_org_and_user(membership.org_id, target_user_id, db):
    raise HTTPException(
      status_code=404,
      detail="User is not a member of this organization",
    )

  return target_user_id, membership.org_id


def subscription_to_response(
  subscription: BillingSubscription,
  operation_id: str | None = None,
) -> GraphSubscriptionResponse:
  """Convert subscription model to API response."""
  return GraphSubscriptionResponse(
    id=subscription.id,
    resource_type=subscription.resource_type,
    resource_id=subscription.resource_id or "",
    user_id=subscription.user_id,
    plan_name=subscription.plan_name,
    plan_display_name=_get_plan_display_name(
      subscription.plan_name, subscription.resource_type, subscription.resource_id or ""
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
    started_at=subscription.started_at.isoformat() if subscription.started_at else None,
    canceled_at=(
      subscription.canceled_at.isoformat() if subscription.canceled_at else None
    ),
    trial_ends_at=(
      subscription.trial_ends_at.isoformat() if subscription.trial_ends_at else None
    ),
    ends_at=subscription.ends_at.isoformat() if subscription.ends_at else None,
    created_at=subscription.created_at.isoformat(),
    operation_id=operation_id,
  )


@router.get(
  "",
  response_model=GraphSubscriptionResponse,
  summary="Get Graph Subscription",
  description="Detects resource type automatically: user graphs (kg*) return the graph's subscription; shared repositories return the user's personal subscription to that repo.",
  operation_id="getGraphSubscription",
  responses={**RESOURCE_ERROR_RESPONSES},
)
async def get_subscription(
  graph_id: str = Path(
    ..., description="Graph ID or repository name", pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN
  ),
  current_user: User = Depends(get_current_user),
  db: Session = Depends(get_db_session),
  _rate_limit: None = Depends(subscription_aware_rate_limit_dependency),
) -> GraphSubscriptionResponse:
  try:
    from ...models.core import GraphUser

    customer = BillingCustomer.get_by_user_id(current_user.id, db)
    if not customer:
      raise HTTPException(
        status_code=404,
        detail="No billing customer found for user",
      )

    if is_shared_repository(graph_id):
      # Subscriptions live on the parent repo, not subgraphs.
      parent_repo_id = resolve_shared_repository_parent(graph_id)
      subscription = BillingSubscription.get_by_resource_and_user(
        resource_type="repository",
        resource_id=parent_repo_id,
        user_id=current_user.id,
        session=db,
      )
    else:
      subscription = BillingSubscription.get_by_resource(
        resource_type="graph", resource_id=graph_id, session=db
      )

      # Org membership alone grants no graph access, so a member can't read the
      # tier and billing period of a graph they can't otherwise reach.
      if subscription and not GraphUser.user_has_access(current_user.id, graph_id, db):
        raise HTTPException(
          status_code=403,
          detail="You do not have access to this graph subscription",
        )

    if not subscription:
      raise HTTPException(
        status_code=404,
        detail=f"No subscription found for {graph_id}",
      )

    return subscription_to_response(subscription)

  except HTTPException:
    raise
  except Exception as e:
    logger.error(f"Failed to get subscription for {graph_id}: {e}")
    raise HTTPException(status_code=500, detail="Failed to retrieve subscription")


@router.post(
  "",
  response_model=GraphSubscriptionResponse,
  status_code=status.HTTP_201_CREATED,
  summary="Create Repository Subscription",
  description=(
    "For shared repositories only (sec, industry, etc.). User graph "
    "subscriptions are created automatically during provisioning. Subscribes "
    "the caller by default; org owners and admins may subscribe another member "
    "of their organization by passing `user_id`. Billing is charged to the "
    "organization either way — repository access is per-user, so the "
    "subscriber determines who receives access."
  ),
  operation_id="createRepositorySubscription",
  responses={
    **RESOURCE_ERROR_RESPONSES,
    402: {"description": "Payment required — add a payment method first"},
    409: {"description": "Already subscribed to this repository"},
  },
)
async def create_repository_subscription(
  graph_id: str = Path(
    ...,
    description="Repository name (e.g., 'sec', 'industry')",
    pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN,
  ),
  request: CreateRepositorySubscriptionRequest = Body(...),
  current_user: User = Depends(get_current_user),
  db: Session = Depends(get_db_session),
  _rate_limit: None = Depends(subscription_aware_rate_limit_dependency),
) -> GraphSubscriptionResponse:
  try:
    if not is_shared_repository(graph_id):
      raise HTTPException(
        status_code=400,
        detail=(
          "Cannot manually create subscription for user graphs. "
          "Graph subscriptions are created automatically when the graph is provisioned."
        ),
      )

    # Access is per-user while billing is org-level, so the subscriber (not
    # the caller) gets access. Same rule as plan changes and cancellation.
    target_user_id, org_id = _resolve_subscription_target(
      current_user, request.user_id, db
    )
    subscribing_for_other = target_user_id != current_user.id

    parent_repo_id = resolve_shared_repository_parent(graph_id)
    if BillingSubscription.get_seat_in_setup(parent_repo_id, target_user_id, db):
      raise HTTPException(
        status_code=409,
        detail=(
          f"A subscription to the {graph_id} repository is still being set up. "
          "Check your organization's subscriptions in a few minutes."
        ),
      )
    # Only the subscriber's own in-force subscription conflicts: a colleague's
    # is an upsell, and canceled/failed rows are history (else a past failure
    # would block every retry).
    existing = BillingSubscription.get_by_resource_and_user(
      resource_type="repository",
      resource_id=parent_repo_id,
      user_id=target_user_id,
      session=db,
      exclude_statuses=TERMINAL_SUBSCRIPTION_STATUSES,
    )

    if existing:
      raise HTTPException(
        status_code=409,
        detail=(
          f"That user already has an active subscription to the {graph_id} repository"
          if subscribing_for_other
          else f"You already have an active subscription to the {graph_id} repository"
        ),
      )

    plan_config = BillingConfig.get_repository_plan(parent_repo_id, request.plan_name)
    if not plan_config:
      raise HTTPException(
        status_code=400,
        detail=f"Invalid plan '{request.plan_name}' for repository '{graph_id}'",
      )

    # _resolve_subscription_target already verified org membership.
    customer = BillingCustomer.get_or_create(org_id, db)

    can_provision, error_message = customer.can_provision_resources(
      environment=env.ENVIRONMENT, billing_enabled=env.BILLING_ENABLED
    )

    if not can_provision:
      raise HTTPException(
        status_code=402,
        detail=error_message
        or "Valid payment method required to subscribe to repositories.",
      )

    # The canonical plan key, not the request's raw string: rate limits,
    # credits and price lookups all key on it.
    plan_name = plan_config["name"]

    # Read before this subscription's own row exists. Only a provider
    # subscription can carry a trial: nothing else would convert it.
    trial_days = 0
    if env.BILLING_ENABLED and customer.bills_through_provider:
      from ...operations.billing.repository_subscriptions import (
        repository_trial_days,
      )

      trial_days = repository_trial_days(parent_repo_id, target_user_id, org_id, db)

    try:
      subscription = BillingSubscription.create_subscription(
        org_id=org_id,
        resource_type="repository",
        resource_id=parent_repo_id,
        plan_name=plan_name,
        base_price_cents=plan_config["price_cents"],
        session=db,
        billing_interval="monthly",
        user_id=target_user_id,
      )
    except IntegrityError:
      # Lost a race with a concurrent subscribe; the partial unique index is
      # the guarantee, and it fires before any provider call.
      db.rollback()
      raise HTTPException(
        status_code=409,
        detail=(
          f"That user already has an active subscription to the {graph_id} repository"
          if subscribing_for_other
          else f"You already have an active subscription to the {graph_id} repository"
        ),
      )

    BillingAuditLog.log_event(
      session=db,
      event_type=BillingEventType.SUBSCRIPTION_CREATED,
      org_id=org_id,
      subscription_id=subscription.id,
      description=f"Created {plan_name} subscription for {graph_id} repository",
      actor_type="user",
      # Actor (who authorized the charge) differs from subscriber when an
      # owner/admin provisions for a member.
      actor_user_id=current_user.id,
      event_data={
        "resource_type": "repository",
        "resource_id": parent_repo_id,
        "plan_name": plan_name,
        "base_price_cents": plan_config["price_cents"],
        "subscriber_user_id": target_user_id,
      },
    )

    if env.BILLING_ENABLED and customer.bills_through_provider:
      try:
        from ...operations.providers.payment_provider import get_payment_provider

        provider = get_payment_provider("stripe")
        # Keyed on the parent repository and canonical plan name.
        stripe_price_id = provider.get_or_create_price(
          plan_name=plan_name,
          resource_type="repository",
          repository_id=parent_repo_id,
        )

        if not customer.stripe_customer_id:
          raise ValueError("The billing customer has no provider customer id")
        stripe_subscription_id = provider.create_subscription(
          customer_id=customer.stripe_customer_id,
          price_id=stripe_price_id,
          metadata={
            "subscription_id": str(subscription.id),
            "user_id": target_user_id,
            "resource_type": "repository",
            "resource_id": parent_repo_id,
          },
          trial_days=trial_days,
        )

        if trial_days:
          subscription.subscription_metadata = {
            **(subscription.subscription_metadata or {}),
            "trial_days": trial_days,
          }
        subscription.stripe_subscription_id = stripe_subscription_id
        subscription.provider_subscription_id = stripe_subscription_id
        subscription.provider_customer_id = customer.stripe_customer_id
        subscription.payment_provider = "stripe"

        logger.info(
          f"Created Stripe subscription for repository {graph_id}",
          extra={
            "user_id": target_user_id,
            "actor_user_id": current_user.id,
            "subscription_id": subscription.id,
            "stripe_subscription_id": stripe_subscription_id,
          },
        )

      except Exception as e:
        logger.error(
          f"Failed to create Stripe subscription for repository {graph_id}: {e}",
          extra={
            "user_id": target_user_id,
            "actor_user_id": current_user.id,
            "subscription_id": subscription.id,
            "plan_name": plan_name,
          },
          exc_info=True,
        )
        subscription.status = SubscriptionStatus.FAILED.value
        # Terminal rows need ends_at: the lifecycle machinery keys on it.
        subscription.ends_at = datetime.now(UTC)
        db.commit()
        raise HTTPException(
          status_code=402,
          detail="Failed to create payment subscription. Please verify your payment method.",
        )

    # Capture ids before commit detaches the objects. Provisioning keys on the
    # subscriber.
    subscription_id = subscription.id
    user_id = target_user_id

    db.commit()

    # Provisioning grants access, allocates credits, activates the
    # subscription, invoices, and reports to Dagster.
    from robosystems.operations.graph.provisioning_service import (
      run_user_repository_provisioning,
    )

    try:
      # Keyed on the parent repository; a subgraph id would fail the enum lookup.
      result = await run_user_repository_provisioning(
        operation_id=None,  # No SSE tracking for sync API calls
        subscription_id=subscription_id,
        user_id=user_id,
        repository_name=parent_repo_id,
      )
      logger.info(
        f"Repository provisioning completed for user {user_id} to {parent_repo_id}",
        extra={
          "user_id": user_id,
          "repository": parent_repo_id,
          "plan_name": plan_name,
          "subscription_id": subscription_id,
          "credits_allocated": result.get("credits_allocated", 0),
        },
      )
    except Exception as e:
      logger.error(f"Repository provisioning failed: {e}", exc_info=True)
      failed_sub = db.query(BillingSubscription).filter_by(id=subscription_id).first()
      if failed_sub:
        failed_sub.status = SubscriptionStatus.FAILED.value
        failed_sub.ends_at = datetime.now(UTC)
        if failed_sub.stripe_subscription_id:
          try:
            from ...operations.providers.payment_provider import get_payment_provider

            provider = get_payment_provider("stripe")
            provider.cancel_subscription(failed_sub.stripe_subscription_id)
          except Exception as cancel_error:
            logger.error(
              f"Failed to cancel Stripe subscription {failed_sub.stripe_subscription_id}: "
              f"{cancel_error}"
            )
        db.commit()
      raise HTTPException(
        status_code=500,
        detail="Repository provisioning failed.",
      )

    updated_subscription = (
      db.query(BillingSubscription).filter_by(id=subscription_id).first()
    )
    if not updated_subscription:
      raise HTTPException(
        status_code=500,
        detail="Subscription not found after provisioning",
      )
    return subscription_to_response(updated_subscription)

  except HTTPException:
    raise
  except Exception as e:
    logger.error(f"Failed to create repository subscription: {e}")
    raise HTTPException(
      status_code=500, detail="Failed to create repository subscription"
    )


@router.patch(
  "",
  response_model=GraphSubscriptionResponse,
  summary="Change Subscription Plan",
  description="For repositories: synchronous tier change. For user graphs: use `POST /v1/graphs/{graph_id}/operations/change-tier` instead — this endpoint rejects graph tier changes. Members change their own seat; org owners and admins can change any member's by passing `user_id`.",
  operation_id="changeSubscriptionPlan",
  responses={**RESOURCE_ERROR_RESPONSES},
)
async def change_plan(
  graph_id: str = Path(
    ...,
    description="Graph ID or repository name",
    pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN,
  ),
  request: UpgradeSubscriptionRequest = Body(...),
  current_user: User = Depends(get_current_user),
  db: Session = Depends(get_db_session),
  _rate_limit: None = Depends(subscription_aware_rate_limit_dependency),
) -> GraphSubscriptionResponse:
  try:
    if is_shared_repository(graph_id):
      return await _change_repository_plan(graph_id, request, current_user, db)
    raise HTTPException(
      status_code=400,
      detail="Graph tier changes use POST /v1/graphs/{graph_id}/operations/change-tier. "
      "This endpoint is for shared repository plan changes only.",
    )
  except HTTPException:
    raise
  except Exception as e:
    logger.error(f"Failed to change subscription plan: {e}")
    raise HTTPException(status_code=500, detail="Failed to change subscription plan")


async def _change_repository_plan(
  graph_id: str,
  request: UpgradeSubscriptionRequest,
  current_user: User,
  db: Session,
) -> GraphSubscriptionResponse:
  from ...operations.providers.payment_provider import get_payment_provider

  target_user_id, org_id = _resolve_subscription_target(
    current_user, request.user_id, db
  )

  parent_repo_id = resolve_shared_repository_parent(graph_id)
  subscription = BillingSubscription.get_by_resource_and_user(
    resource_type="repository",
    resource_id=parent_repo_id,
    user_id=target_user_id,
    session=db,
  )
  if not subscription:
    raise HTTPException(
      status_code=404,
      detail=f"No subscription found for {graph_id}",
    )

  if subscription.status != "active":
    raise HTTPException(
      status_code=400,
      detail=f"Cannot change plan on a {subscription.status} subscription",
    )

  new_plan_name = request.new_plan_name

  plan_config = BillingConfig.get_repository_plan(parent_repo_id, new_plan_name)
  if not plan_config:
    raise HTTPException(
      status_code=400,
      detail=f"Invalid plan '{new_plan_name}' for repository '{graph_id}'",
    )

  new_plan_tier = plan_config["name"]
  if new_plan_tier == subscription.plan_name:
    raise HTTPException(status_code=400, detail="Already on this plan")

  new_price_cents = plan_config["price_cents"]
  new_credits = plan_config.get("monthly_credits", 0)
  old_plan = subscription.plan_name
  is_upgrade = new_price_cents > subscription.base_price_cents

  # Fetch before any write: if missing after `update_plan` commits, the plan
  # would change with credits and rate limits untouched.
  user_repo = UserRepository.get_by_user_and_repository(
    target_user_id, parent_repo_id, db
  )
  if not user_repo:
    logger.error(
      f"No UserRepository record for user {target_user_id} on {parent_repo_id} "
      f"during plan change — no changes were made",
      extra={"user_id": target_user_id, "repository_id": parent_repo_id},
    )
    raise HTTPException(
      status_code=500,
      detail="Repository access record not found. Please contact support.",
    )

  # Stripe first, DB second, so retries converge: a Stripe failure changes
  # nothing locally, and a DB failure after Stripe leaves the retry open
  # (re-applying the same price is a no-op). The reverse order stranded
  # retries on "Already on this plan" while Stripe billed the old price.
  stripe_sub_id = subscription.stripe_subscription_id
  if stripe_sub_id:
    provider = get_payment_provider("stripe")
    try:
      new_stripe_price_id = provider.get_or_create_price(
        plan_name=new_plan_tier,
        resource_type="repository",
        repository_id=parent_repo_id,
      )
      provider.change_subscription_price(
        subscription_id=stripe_sub_id,
        new_price_id=new_stripe_price_id,
      )
    except Exception as e:
      logger.error(
        f"Failed to change Stripe price for {graph_id} plan change: {e}",
        extra={"subscription_id": subscription.id},
        exc_info=True,
      )
      raise HTTPException(
        status_code=502,
        detail=(
          "The payment provider could not apply the plan change. "
          "No changes were made — please try again."
        ),
      )

  subscription.update_plan(new_plan_tier, new_price_cents, db)

  user_repo.upgrade_tier(
    new_plan=new_plan_tier,
    session=db,
    new_price_cents=new_price_cents,
    # A trial holds no credits; the new plan's arrive with its first charge.
    new_credits=None if user_repo.is_trial else new_credits,
  )

  BillingAuditLog.log_event(
    session=db,
    event_type=(
      BillingEventType.PLAN_UPGRADED if is_upgrade else BillingEventType.PLAN_DOWNGRADED
    ),
    org_id=org_id,
    subscription_id=subscription.id,
    description=(
      f"Changed {graph_id} plan from {old_plan} to {new_plan_tier} "
      f"(${subscription.base_price_cents / 100:.0f}/mo)"
    ),
    actor_type="user",
    actor_user_id=current_user.id,
    event_data={
      "resource_type": "repository",
      "resource_id": parent_repo_id,
      "subscriber_user_id": target_user_id,
      "old_plan": old_plan,
      "new_plan": new_plan_tier,
      "old_price_cents": subscription.base_price_cents,
      "new_price_cents": new_price_cents,
      "new_credits": new_credits,
    },
  )

  logger.info(
    f"Changed repository {graph_id} plan: {old_plan} -> {new_plan_tier}",
    extra={
      "user_id": target_user_id,
      "actor_user_id": current_user.id,
      "repository_id": graph_id,
      "old_plan": old_plan,
      "new_plan": new_plan_tier,
    },
  )

  return subscription_to_response(subscription)


@router.post(
  "/end-trial",
  response_model=GraphSubscriptionResponse,
  summary="End Repository Trial",
  description=(
    "End your free trial of a shared repository now and start the paid plan. "
    "The first period is charged to the payment method on file; raw queries, "
    "the AI analyst and the plan's credits open once the payment clears, "
    "usually within a minute. Returns 400 when the subscription is not on a "
    "trial, or when no payment method is on file yet."
  ),
  operation_id="endRepositorySubscriptionTrial",
  responses={**RESOURCE_ERROR_RESPONSES},
)
async def end_repository_trial(
  graph_id: str = Path(
    ...,
    description="Repository name (e.g., 'sec')",
    pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN,
  ),
  current_user: User = Depends(get_current_user),
  db: Session = Depends(get_db_session),
  _rate_limit: None = Depends(subscription_aware_rate_limit_dependency),
) -> GraphSubscriptionResponse:
  if not is_shared_repository(graph_id):
    raise HTTPException(status_code=400, detail="User graphs have no trial")

  parent_repo_id = resolve_shared_repository_parent(graph_id)
  subscription = BillingSubscription.get_by_resource_and_user(
    resource_type="repository",
    resource_id=parent_repo_id,
    user_id=current_user.id,
    session=db,
    exclude_statuses=TERMINAL_SUBSCRIPTION_STATUSES,
  )
  grant = UserRepository.get_by_user_and_repository(current_user.id, parent_repo_id, db)
  if (
    not subscription
    or not subscription.stripe_subscription_id
    or not grant
    or not grant.is_trial
  ):
    raise HTTPException(status_code=400, detail=f"No trial is running for {graph_id}")

  from ...middleware.rate_limits.repository_rate_limits import add_card_url
  from ...operations.billing.repository_subscriptions import org_has_payment_method
  from ...operations.providers.payment_provider import get_payment_provider

  if not org_has_payment_method(subscription.org_id, db):
    raise HTTPException(
      status_code=400,
      detail=(
        f"Add a card first: the plan's first period is charged when it starts. "
        f"Add one at {add_card_url()}"
      ),
    )

  try:
    get_payment_provider("stripe").end_trial(subscription.stripe_subscription_id)
  except Exception as e:
    logger.error(
      f"Failed to end trial for {graph_id}: {e}",
      extra={"subscription_id": subscription.id},
      exc_info=True,
    )
    raise HTTPException(
      status_code=502,
      detail=(
        "The payment provider could not end the trial. "
        "No changes were made — please try again."
      ),
    )

  # The grant stays on the trial until the payment webhook lands.
  subscription.trial_ends_at = datetime.now(UTC)
  db.commit()

  BillingAuditLog.log_event(
    session=db,
    event_type=BillingEventType.TRIAL_ENDED_EARLY,
    org_id=subscription.org_id,
    subscription_id=subscription.id,
    description=f"Trial ended early for {parent_repo_id} repository",
    actor_type="user",
    actor_user_id=current_user.id,
    event_data={"resource_type": "repository", "resource_id": parent_repo_id},
  )

  return subscription_to_response(subscription)


@router.post(
  "/cancel",
  response_model=GraphSubscriptionResponse,
  summary="Cancel Repository Subscription",
  description=(
    "Cancel a shared repository subscription. Two modes via the `immediate` "
    "flag: omit it (default `false`) to cancel at period end (access stays "
    "until the period closes); pass `true` with `confirm=<repo_id>` to stop "
    "access right away. Members cancel their own subscription; org owners and "
    "admins can cancel any member's by passing `user_id`. For user graphs, use "
    "`POST /v1/graphs/{graph_id}/operations/delete-graph` — this endpoint "
    "rejects user graphs."
  ),
  operation_id="cancelRepositorySubscription",
  responses={**RESOURCE_ERROR_RESPONSES},
)
async def cancel_repository_subscription(
  graph_id: str = Path(
    ...,
    description="Repository name (e.g., 'sec', 'industry')",
    pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN,
  ),
  body: CancelSubscriptionRequest = Body(default_factory=CancelSubscriptionRequest),
  current_user: User = Depends(get_current_user),
  db: Session = Depends(get_db_session),
  _rate_limit: None = Depends(subscription_aware_rate_limit_dependency),
) -> GraphSubscriptionResponse:
  from ...operations.billing import (
    ProviderCancellationError,
  )
  from ...operations.billing import (
    cancel_repository_subscription as cancel_subscription_op,
  )

  if not is_shared_repository(graph_id):
    raise HTTPException(
      status_code=400,
      detail=(
        "Cancellation of a user graph subscription must go through "
        f"POST /v1/graphs/{graph_id}/operations/delete-graph "
        "(supports both immediate and `at_period_end=true` modes)."
      ),
    )

  parent_repo_id = resolve_shared_repository_parent(graph_id)

  target_user_id, _org_id = _resolve_subscription_target(current_user, body.user_id, db)

  subscription = BillingSubscription.get_by_resource_and_user(
    resource_type="repository",
    resource_id=parent_repo_id,
    user_id=target_user_id,
    session=db,
  )
  if not subscription:
    raise HTTPException(
      status_code=404,
      detail=f"No subscription found for {graph_id}",
    )

  if subscription.status in ("canceled", "canceling"):
    raise HTTPException(status_code=400, detail="Subscription is already canceled")

  if subscription.status == "upgrading":
    raise HTTPException(
      status_code=400,
      detail="Cannot cancel during plan change. Please wait for it to complete.",
    )

  if body.immediate:
    if not body.confirm or body.confirm != parent_repo_id:
      raise HTTPException(
        status_code=400,
        detail=(
          "Immediate cancellation requires `confirm` to match the "
          "repository name in the URL."
        ),
      )

  # Provider first: on provider failure the customer is still billed, so
  # nothing local may change. Cancellation does not prorate or refund.
  try:
    cancel_subscription_op(
      subscription,
      session=db,
      actor_user_id=current_user.id,
      immediate=body.immediate,
      reason="user_request"
      if target_user_id == current_user.id
      else "org_admin_request",
    )
  except ProviderCancellationError:
    raise HTTPException(
      status_code=502,
      detail=(
        "The payment provider could not cancel the subscription. "
        "No changes were made — please try again."
      ),
    )

  return subscription_to_response(subscription)
