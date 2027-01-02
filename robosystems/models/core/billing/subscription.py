"""Billing subscription model - polymorphic subscriptions for any resource type."""

import calendar
from datetime import UTC, datetime, timedelta
from enum import Enum
from typing import Any, Self

from sqlalchemy import DateTime, ForeignKey, Index, Integer, String, case
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, Session, mapped_column

from robosystems.database import Base
from robosystems.logger import get_logger
from robosystems.utils.ulid import generate_prefixed_ulid

logger = get_logger(__name__)


def _as_utc(value: datetime) -> datetime:
  """Timestamp columns load naive; compare them as the UTC they were stored."""
  return value if value.tzinfo else value.replace(tzinfo=UTC)


class SubscriptionStatus(str, Enum):
  """Subscription status states."""

  PENDING = "pending"
  PENDING_PAYMENT = "pending_payment"
  PROVISIONING = "provisioning"
  ACTIVE = "active"
  UPGRADING = "upgrading"
  PAUSED = "paused"
  CANCELED = "canceled"
  FAILED = "failed"
  PAST_DUE = "past_due"
  UNPAID = "unpaid"


# Statuses that no longer represent a subscription in force. Rows in these
# states must not block a new subscription to the same resource — a canceled
# or payment-failed subscription is history, not a conflict.
TERMINAL_SUBSCRIPTION_STATUSES = (
  SubscriptionStatus.CANCELED.value,
  SubscriptionStatus.FAILED.value,
)

# Statuses whose graph is on the teardown clock: the terminal ones, plus
# ``unpaid`` — Stripe has stopped retrying the card, so the graph is suspended
# at ``ends_at`` and deprovisioned after retention unless a payment revives it.
# Not terminal: an unpaid row still blocks a second subscription to the graph.
LAPSED_SUBSCRIPTION_STATUSES = (
  *TERMINAL_SUBSCRIPTION_STATUSES,
  SubscriptionStatus.UNPAID.value,
)

# How long a subscription may sit in ``provisioning`` before another trigger
# may re-claim it, and before the reaper writes it off as stalled. Provisioning
# is a seconds-to-minutes operation; anything still holding the claim past this
# is not running any more, it just never said so.
STALE_PROVISIONING_MINUTES = 30


class BillingInterval(str, Enum):
  """Billing interval options."""

  MONTHLY = "monthly"
  ANNUAL = "annual"
  USAGE_BASED = "usage_based"


class CancellationType(str, Enum):
  """How a subscription was canceled."""

  PERIOD_END = "period_end"
  IMMEDIATE = "immediate"
  # Ended by the payment provider (non-payment, or a cancel that began at
  # Stripe): access ends now, but teardown waits out the standard retention.
  LAPSED = "lapsed"


class BillingSubscription(Base):
  """A subscription to any billable resource.

  Polymorphic on ``(resource_type, resource_id)`` — graphs, repositories,
  add-ons — so billing concerns live here rather than on each resource model.
  """

  __tablename__ = "billing_subscriptions"

  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("bsub")
  )

  org_id: Mapped[str] = mapped_column(String, ForeignKey("orgs.id"), nullable=False)

  # The member the subscription belongs to. Billing is always the org's, but
  # repository access and credits are per-user, so the subscriber has to be a
  # column rather than a value recoverable only from provider metadata.
  # Nullable because org-level rows (graphs) have no single subscriber.
  user_id: Mapped[str | None] = mapped_column(
    String, ForeignKey("users.id"), nullable=True
  )

  resource_type: Mapped[str] = mapped_column(String, nullable=False)
  resource_id: Mapped[str | None] = mapped_column(String, nullable=True)

  plan_name: Mapped[str] = mapped_column(String, nullable=False)
  billing_interval: Mapped[str] = mapped_column(
    String, default="monthly", nullable=False
  )

  base_price_cents: Mapped[int] = mapped_column(Integer, nullable=False)

  stripe_subscription_id: Mapped[str | None] = mapped_column(
    String, unique=True, nullable=True
  )
  stripe_product_id: Mapped[str | None] = mapped_column(String, nullable=True)
  stripe_price_id: Mapped[str | None] = mapped_column(String, nullable=True)

  payment_provider: Mapped[str] = mapped_column(
    String, default="invoice", nullable=False
  )
  provider_subscription_id: Mapped[str | None] = mapped_column(
    String, unique=True, nullable=True
  )
  provider_customer_id: Mapped[str | None] = mapped_column(String, nullable=True)

  subscription_metadata: Mapped[Any] = mapped_column(
    JSONB, default=dict, nullable=False, server_default="{}"
  )

  status: Mapped[str] = mapped_column(String, default="pending", nullable=False)
  cancellation_type: Mapped[str | None] = mapped_column(String, nullable=True)

  started_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
  current_period_start: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
  current_period_end: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
  canceled_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
  ends_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)
  # Set when the subscription opened with a free trial, and kept afterwards:
  # it is also the record that this subscriber has had one.
  trial_ends_at: Mapped[datetime | None] = mapped_column(DateTime, nullable=True)

  created_at: Mapped[datetime] = mapped_column(
    DateTime, default=lambda: datetime.now(UTC), nullable=False
  )
  updated_at: Mapped[datetime] = mapped_column(
    DateTime,
    default=lambda: datetime.now(UTC),
    onupdate=lambda: datetime.now(UTC),
    nullable=False,
  )

  __table_args__ = (
    Index("idx_billing_sub_org", "org_id"),
    Index("idx_billing_sub_user", "user_id"),
    Index("idx_billing_sub_resource", "resource_type", "resource_id"),
    Index("idx_billing_sub_status", "status"),
    Index("idx_billing_sub_stripe", "stripe_subscription_id"),
    Index("idx_billing_sub_provider", "provider_subscription_id"),
    Index("idx_billing_sub_cancellation_type", "cancellation_type"),
    # One live subscription per (resource, subscriber); the router's pre-check
    # is advisory, this is the guarantee. Graph rows (no user_id) and checkout
    # rows (no resource_id yet) are unconstrained.
    Index(
      "uq_billing_sub_live_user_resource",
      "resource_type",
      "resource_id",
      "user_id",
      unique=True,
      postgresql_where=(
        "status NOT IN ('canceled', 'failed') "
        "AND resource_id IS NOT NULL AND user_id IS NOT NULL"
      ),
    ),
  )

  def __repr__(self) -> str:
    return f"<BillingSubscription {self.resource_type}:{self.resource_id} plan={self.plan_name}>"

  @classmethod
  def create_subscription(
    cls,
    org_id: str,
    resource_type: str,
    resource_id: str | None,
    plan_name: str,
    base_price_cents: int,
    session: Session,
    billing_interval: str = "monthly",
    stripe_subscription_id: str | None = None,
    user_id: str | None = None,
  ) -> BillingSubscription:
    """Create a pending subscription.

    Pass `user_id` for per-user resources (repositories). `resource_id` is
    None for checkout rows, which bind the resource after payment.
    """
    now = datetime.now(UTC)

    subscription = cls(
      org_id=org_id,
      user_id=user_id,
      resource_type=resource_type,
      resource_id=resource_id,
      plan_name=plan_name,
      base_price_cents=base_price_cents,
      billing_interval=billing_interval,
      stripe_subscription_id=stripe_subscription_id,
      status=SubscriptionStatus.PENDING.value,
      created_at=now,
    )

    session.add(subscription)
    session.commit()
    session.refresh(subscription)

    logger.info(
      f"Created billing subscription {subscription.id} for {resource_type}:{resource_id}"
    )

    return subscription

  @classmethod
  def get_by_resource(
    cls, resource_type: str, resource_id: str, session: Session
  ) -> BillingSubscription | None:
    """Get subscription for a specific resource."""
    return (
      session.query(cls)
      .filter(cls.resource_type == resource_type, cls.resource_id == resource_id)
      .first()
    )

  @classmethod
  def get_by_resource_and_org(
    cls,
    resource_type: str,
    resource_id: str,
    org_id: str,
    session: Session,
    exclude_statuses: tuple[str, ...] = (),
  ) -> BillingSubscription | None:
    """Get the org's subscription to a resource.

    Pass `exclude_statuses=TERMINAL_SUBSCRIPTION_STATUSES` when checking for a
    conflict: terminal rows are never deleted. Among several rows the one
    still in force wins, then recency.
    """
    query = session.query(cls).filter(
      cls.resource_type == resource_type,
      cls.resource_id == resource_id,
      cls.org_id == org_id,
    )
    if exclude_statuses:
      query = query.filter(cls.status.notin_(exclude_statuses))
    return query.order_by(
      case((cls.status.in_(TERMINAL_SUBSCRIPTION_STATUSES), 1), else_=0),
      cls.created_at.desc(),
    ).first()

  @classmethod
  def get_by_resource_and_user(
    cls,
    resource_type: str,
    resource_id: str,
    user_id: str,
    session: Session,
    exclude_statuses: tuple[str, ...] = (),
  ) -> BillingSubscription | None:
    """Get a user's own subscription to a resource (access and credits are
    per user). Ordering matches `get_by_resource_and_org`."""
    query = session.query(cls).filter(
      cls.resource_type == resource_type,
      cls.resource_id == resource_id,
      cls.user_id == user_id,
    )
    if exclude_statuses:
      query = query.filter(cls.status.notin_(exclude_statuses))
    return query.order_by(
      case((cls.status.in_(TERMINAL_SUBSCRIPTION_STATUSES), 1), else_=0),
      cls.created_at.desc(),
    ).first()

  @classmethod
  def get_seat_in_setup(
    cls, repository_id: str, user_id: str, session: Session
  ) -> BillingSubscription | None:
    """A paid checkout for the user's seat that is still provisioning.

    `resource_id` is null until provisioning finishes, so neither
    `get_by_resource_and_user` nor the unique index sees this row.
    """
    rows = (
      session.query(cls)
      .filter(
        cls.resource_type == "repository",
        cls.resource_id.is_(None),
        cls.user_id == user_id,
        cls.status == SubscriptionStatus.PROVISIONING.value,
      )
      .all()
    )
    for row in rows:
      config = (row.subscription_metadata or {}).get("resource_config") or {}
      # Compared as text: a stored name may be a repository since retired.
      name = config.get("repository_name") or ""
      if name == repository_id or name.startswith(f"{repository_id}_"):
        return row
    return None

  @classmethod
  def get_active_subscriptions_for_org(
    cls, org_id: str, session: Session
  ) -> list[Self]:
    """Get all active subscriptions for an organization."""
    return (
      session.query(cls)
      .filter(
        cls.org_id == org_id,
        cls.status == SubscriptionStatus.ACTIVE.value,
      )
      .all()
    )

  @classmethod
  def get_live_subscriptions_for_user(
    cls, user_id: str, session: Session, resource_type: str | None = None
  ) -> list[Self]:
    """Get a user's subscriptions in any non-terminal status (pending and
    past-due rows included)."""
    query = session.query(cls).filter(
      cls.user_id == user_id,
      cls.status.notin_(TERMINAL_SUBSCRIPTION_STATUSES),
    )
    if resource_type:
      query = query.filter(cls.resource_type == resource_type)
    return query.order_by(cls.created_at.asc()).all()

  @classmethod
  def get_by_provider_subscription_id(
    cls, provider_subscription_id: str, session: Session
  ) -> BillingSubscription | None:
    """Get subscription by payment provider subscription ID (e.g., Stripe subscription ID)."""
    return (
      session.query(cls)
      .filter(cls.provider_subscription_id == provider_subscription_id)
      .first()
    )

  @classmethod
  def get_by_stripe_subscription_id(
    cls, stripe_subscription_id: str, session: Session
  ) -> BillingSubscription | None:
    """Get subscription by the Stripe-specific column.

    ``get_by_provider_subscription_id`` is the provider-agnostic equivalent.
    """
    return (
      session.query(cls)
      .filter(cls.stripe_subscription_id == stripe_subscription_id)
      .first()
    )

  def _invalidate_access_cache(self) -> None:
    """Drop the cached graph-access check so a status change applies at once."""
    if self.resource_type == "graph" and self.resource_id:
      try:
        from robosystems.middleware.billing.enforcement import (
          invalidate_subscription_cache,
        )

        invalidate_subscription_cache(self.resource_id)
      except Exception as e:
        logger.warning(f"Cache invalidation failed for graph {self.resource_id}: {e}")

  def claim_for_provisioning(
    self, session: Session, stale_after_minutes: int = STALE_PROVISIONING_MINUTES
  ) -> bool:
    """Atomically claim this subscription for a provisioning run.

    Returns True to exactly one caller. Provisioning has several triggers, so
    the guard lives here at the sink. The decision is one conditional UPDATE:
    a row with a resource is never re-provisioned; ``pending`` rows are the
    first entry; a ``provisioning`` row is re-claimable only once stale, so a
    dead attempt can retry while concurrent callers still resolve to one
    winner. ``updated_at`` is stamped by the claim and doubles as the
    heartbeat for the staleness window.
    """
    from sqlalchemy import and_, or_

    now = datetime.now(UTC)
    stale_cutoff = now - timedelta(minutes=stale_after_minutes)

    # For logging only; the UPDATE predicate decides the claim.
    prior_status = self.status

    claimed = (
      session.query(BillingSubscription)
      .filter(
        BillingSubscription.id == self.id,
        BillingSubscription.resource_id.is_(None),
        or_(
          BillingSubscription.status.in_(
            (
              SubscriptionStatus.PENDING.value,
              SubscriptionStatus.PENDING_PAYMENT.value,
            )
          ),
          and_(
            BillingSubscription.status == SubscriptionStatus.PROVISIONING.value,
            BillingSubscription.updated_at < stale_cutoff,
          ),
        ),
      )
      .update(
        {
          BillingSubscription.status: SubscriptionStatus.PROVISIONING.value,
          BillingSubscription.updated_at: now,
        },
        synchronize_session=False,
      )
    )

    session.commit()
    session.refresh(self)

    if claimed:
      if prior_status == SubscriptionStatus.PROVISIONING.value:
        logger.warning(
          f"Re-claimed a stale provisioning attempt for subscription {self.id} — "
          f"the prior run held the claim past {stale_after_minutes} minutes "
          "without finishing. If this recurs, compare real provisioning "
          "durations against STALE_PROVISIONING_MINUTES before trusting the "
          "window."
        )
      else:
        logger.info(f"Claimed subscription {self.id} for provisioning")
    else:
      logger.info(
        f"Provisioning claim refused for subscription {self.id} "
        f"(status={self.status}, resource_id={self.resource_id}) — "
        "another trigger already holds it or the resource exists"
      )

    return bool(claimed)

  def write_off_stalled_provisioning(
    self, session: Session, stale_after_minutes: int = STALE_PROVISIONING_MINUTES
  ) -> bool:
    """Terminally fail a provisioning attempt that is stale *right now*.

    The predicate re-checks staleness at write time: a redelivery may have
    re-claimed the row since the reaper read it, leaving status
    ``provisioning`` with a fresh heartbeat, and a status check alone would
    write off a live run. ``ends_at`` starts the retention clock the lifecycle
    sensors use to reclaim any infrastructure the attempt created. Merging
    metadata from ``self`` is safe: any interleaved write bumps ``updated_at``
    and defeats the predicate.
    """
    now = datetime.now(UTC)
    stale_cutoff = now - timedelta(minutes=stale_after_minutes)

    wrote_off = (
      session.query(BillingSubscription)
      .filter(
        BillingSubscription.id == self.id,
        BillingSubscription.status == SubscriptionStatus.PROVISIONING.value,
        BillingSubscription.updated_at < stale_cutoff,
      )
      .update(
        {
          BillingSubscription.status: SubscriptionStatus.FAILED.value,
          BillingSubscription.subscription_metadata: {
            **(self.subscription_metadata or {}),
            "error": "Provisioning stalled and was written off",
            "failed_at": now.isoformat(),
          },
          BillingSubscription.ends_at: self.ends_at or now,
        },
        synchronize_session=False,
      )
    )

    session.commit()
    session.refresh(self)

    if wrote_off:
      self._invalidate_access_cache()
      logger.warning(
        f"Wrote off stalled provisioning for subscription {self.id} "
        f"(org={self.org_id}, resource_type={self.resource_type})"
      )
    else:
      logger.info(
        f"Stalled write-off refused for subscription {self.id} "
        f"(status={self.status}) — completed or re-claimed since it was read"
      )

    return bool(wrote_off)

  def restore_suspended_graph(self, session: Session) -> bool:
    """Lift the suspension a lapsed subscription put on its graph.

    Commits through `transition_status`. True when a graph was restored.
    """
    if self.resource_type != "graph" or not self.resource_id:
      return False
    from robosystems.models.core.graph import Graph, GraphStatus

    graph = Graph.get_by_id(self.resource_id, session, include_deprovisioned=True)
    if graph is None or graph.status != GraphStatus.SUSPENDED.value:
      return False
    graph.transition_status(GraphStatus.ACTIVE, session)
    return True

  def enter_unpaid(self, session: Session) -> None:
    """Stripe stopped retrying the card: start the teardown clock.

    The lifecycle sensors suspend the graph once ``ends_at`` passes and
    deprovision it after retention; a payment before then clears the clock
    (the ``subscription.updated`` handler).
    """
    now = datetime.now(UTC)
    self.status = SubscriptionStatus.UNPAID.value
    if self.ends_at is None:
      self.ends_at = now
    self.cancellation_type = None
    self.updated_at = now
    session.commit()
    self._invalidate_access_cache()

  def activate(self, session: Session) -> None:
    """Activate the subscription."""
    now = datetime.now(UTC)
    self.status = SubscriptionStatus.ACTIVE.value
    self.started_at = now
    self.current_period_start = now
    self.current_period_end = self._period_end_after(now)
    self.updated_at = now

    session.commit()
    session.refresh(self)
    self._invalidate_access_cache()

    logger.info(f"Activated subscription {self.id}")

  def pause(self, session: Session) -> None:
    """Pause the subscription."""
    self.status = SubscriptionStatus.PAUSED.value
    self.updated_at = datetime.now(UTC)

    session.commit()
    session.refresh(self)
    self._invalidate_access_cache()

    logger.info(f"Paused subscription {self.id}")

  def cancel(
    self, session: Session, immediate: bool = False, lapsed: bool = False
  ) -> None:
    """Cancel the subscription, recording ``cancellation_type`` for sensors.

    ``lapsed`` is a cancel the payment provider made: access ends now (or
    stays ended, if an unpaid lapse already started the clock) but teardown
    waits out retention, unlike ``immediate``.

    Raises ValueError for a period-end cancel with no ``current_period_end``:
    without ``ends_at`` the deprovision sensor would skip the row forever.
    """
    now = datetime.now(UTC)

    if lapsed:
      self.status = SubscriptionStatus.CANCELED.value
      self.canceled_at = now
      if self.ends_at is None or _as_utc(self.ends_at) > now:
        self.ends_at = now
      self.cancellation_type = CancellationType.LAPSED.value
      self.updated_at = now
      session.commit()
      session.refresh(self)
      self._invalidate_access_cache()
      logger.info(f"Subscription {self.id} lapsed (ends={self.ends_at})")
      return

    if not immediate and self.current_period_end is None:
      raise ValueError(
        f"Cannot cancel subscription {self.id} at period end: "
        "current_period_end is None (subscription was never activated). "
        "Use immediate=True instead."
      )

    self.status = SubscriptionStatus.CANCELED.value
    self.canceled_at = now

    if immediate:
      self.ends_at = now
      self.cancellation_type = CancellationType.IMMEDIATE.value
    else:
      self.ends_at = self.current_period_end
      self.cancellation_type = CancellationType.PERIOD_END.value

    self.updated_at = now

    session.commit()
    session.refresh(self)
    self._invalidate_access_cache()

    logger.info(
      f"Canceled subscription {self.id} "
      f"(type={self.cancellation_type}, ends={self.ends_at})"
    )

  @property
  def is_resumable(self) -> bool:
    """A period-end cancel whose period has not ended yet can be taken back."""
    if self.ends_at is None:
      return False
    return (
      self.status == SubscriptionStatus.CANCELED.value
      and self.cancellation_type == CancellationType.PERIOD_END.value
      and _as_utc(self.ends_at) > datetime.now(UTC)
    )

  def resume(self, session: Session) -> None:
    """Take back a period-end cancel: the subscription renews as before."""
    self.status = SubscriptionStatus.ACTIVE.value
    # setattr: a None assigned in the class body widens the column's type
    # for every query that compares it.
    for field in ("canceled_at", "ends_at", "cancellation_type"):
      setattr(self, field, None)
    self.updated_at = datetime.now(UTC)
    session.commit()
    session.refresh(self)
    self._invalidate_access_cache()
    logger.info(f"Resumed subscription {self.id}")

  def update_plan(
    self, new_plan_name: str, new_price_cents: int, session: Session
  ) -> None:
    """Update subscription plan (upgrade or downgrade)."""
    old_plan = self.plan_name
    self.plan_name = new_plan_name
    self.base_price_cents = new_price_cents
    self.updated_at = datetime.now(UTC)

    session.commit()
    session.refresh(self)
    self._invalidate_access_cache()

    logger.info(f"Updated subscription {self.id} plan: {old_plan} -> {new_plan_name}")

  def update_stripe_subscription(
    self,
    stripe_subscription_id: str,
    stripe_product_id: str,
    stripe_price_id: str,
    session: Session,
  ) -> None:
    """Update Stripe subscription IDs."""
    self.stripe_subscription_id = stripe_subscription_id
    self.stripe_product_id = stripe_product_id
    self.stripe_price_id = stripe_price_id
    self.updated_at = datetime.now(UTC)

    session.commit()
    session.refresh(self)

    logger.info(f"Updated Stripe subscription for {self.id}")

  def _period_end_after(self, start: datetime) -> datetime:
    """One billing period after ``start``: a calendar month (or year).

    Anchored to the day the subscription started, clamped to the month's
    last day, so a period begun on the 31st renews on the 30th, 28th/29th and
    31st as the months allow instead of drifting earlier each month.
    """
    anchor = (self.started_at or start).day
    # A period that does not already end on its anchor was set by the old
    # 30-day arithmetic; renew from its own day rather than jump to the anchor
    # and bill a short period.
    if start.day != min(anchor, calendar.monthrange(start.year, start.month)[1]):
      anchor = start.day
    months = 12 if self.billing_interval == BillingInterval.ANNUAL.value else 1
    # Both "monthly" and "usage_based" bill on a monthly cadence.
    month_index = start.month - 1 + months
    year, month = start.year + month_index // 12, month_index % 12 + 1
    day = min(anchor, calendar.monthrange(year, month)[1])
    return start.replace(year=year, month=month, day=day)

  def renew_period(self, session: Session) -> None:
    """Advance to the next billing period. Flushes, does not commit."""
    now = datetime.now(UTC)
    period_end = self.current_period_end
    if period_end is None:
      raise ValueError(f"Subscription {self.id} has no period to renew from")
    self.current_period_start = period_end
    self.current_period_end = self._period_end_after(period_end)
    self.updated_at = now

    session.flush()

    logger.info(f"Renewed subscription {self.id} period to {self.current_period_end}")

  def is_active(self) -> bool:
    """Check if subscription is currently active."""
    return self.status == SubscriptionStatus.ACTIVE.value
