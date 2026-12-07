"""Moving a provider-billed subscription to invoice billing.

Real Postgres: the move is a detach, a provider call and an audit row, and
what the provider's own cancellation event then finds is a query result.
"""

import logging
import uuid
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest

from robosystems.dagster.jobs.billing import (
  _handle_subscription_deleted,
  _handle_subscription_updated,
)
from robosystems.dagster.jobs.invoice_billing import (
  _renew_subscriptions,
  _renewal_description,
)
from robosystems.models.core import Org, OrgType
from robosystems.models.core.billing import (
  BillingAuditLog,
  BillingCustomer,
  BillingInvoice,
  BillingSubscription,
)
from robosystems.models.core.billing.audit_log import BillingEventType
from robosystems.operations.billing.invoice_lane import (
  MOVED_FROM_PROVIDER,
  InvoiceLaneMoveError,
  ProviderCancelError,
  apply_move_to_invoice,
  moved_subscription_for,
  plan_move_to_invoice,
)

PROVIDER = "robosystems.operations.providers.payment_provider.get_payment_provider"
LOG = logging.getLogger("test")


def _provider_billed(
  session,
  *,
  invoice_billing: bool = True,
  status: str = "active",
  period_end: datetime | None = None,
  trial_ends_at: datetime | None = None,
):
  uid = uuid.uuid4().hex[:8]
  org = Org(id=f"lane_org_{uid}", name=f"Lane {uid}", org_type=OrgType.PERSONAL)
  session.add(org)
  session.flush()
  session.add(
    BillingCustomer(
      org_id=org.id,
      invoice_billing_enabled=invoice_billing,
      has_payment_method=True,
      stripe_customer_id=f"cus_{uid}",
    )
  )
  end = period_end or datetime.now(UTC) + timedelta(days=12)
  sub = BillingSubscription(
    org_id=org.id,
    resource_type="graph",
    resource_id=f"kg{uid}00000000lane",
    plan_name="ladybug-standard",
    base_price_cents=9900,
    status=status,
    started_at=end - timedelta(days=30),
    current_period_start=end - timedelta(days=30),
    current_period_end=end,
    trial_ends_at=trial_ends_at,
    payment_provider="stripe",
    stripe_subscription_id=f"sub_{uid}",
    provider_subscription_id=f"sub_{uid}",
    provider_customer_id=f"cus_{uid}",
    stripe_price_id=f"price_{uid}",
    subscription_metadata={"operation_id": "op_kept"},
  )
  session.add(sub)
  session.commit()
  return org, sub


def _row(session, sub) -> BillingSubscription:
  session.expire_all()
  return session.get(BillingSubscription, sub.id)


def _deleted_event(stripe_id: str, sub) -> dict:
  return {
    "id": stripe_id,
    "status": "canceled",
    "metadata": {"subscription_id": sub.id},
  }


@pytest.mark.unit
class TestPlan:
  def test_a_dry_run_changes_nothing(self, test_db):
    _, sub = _provider_billed(test_db)
    stripe_id = sub.stripe_subscription_id

    move = plan_move_to_invoice(sub, test_db)

    assert move.provider_subscription_id == stripe_id
    assert move.resumed is False
    assert _row(test_db, sub).stripe_subscription_id == stripe_id

  def test_an_org_without_invoice_billing_is_refused(self, test_db):
    _, sub = _provider_billed(test_db, invoice_billing=False)
    with pytest.raises(InvoiceLaneMoveError, match="invoice billing"):
      plan_move_to_invoice(sub, test_db)

  def test_a_subscription_that_is_not_active_is_refused(self, test_db):
    _, sub = _provider_billed(test_db, status="past_due")
    with pytest.raises(InvoiceLaneMoveError, match="past_due"):
      plan_move_to_invoice(sub, test_db)

  def test_a_trial_is_refused(self, test_db):
    _, sub = _provider_billed(
      test_db, trial_ends_at=datetime.now(UTC) + timedelta(days=3)
    )
    with pytest.raises(InvoiceLaneMoveError, match="trial"):
      plan_move_to_invoice(sub, test_db)

  def test_an_ended_period_is_refused(self, test_db):
    _, sub = _provider_billed(
      test_db, period_end=datetime.now(UTC) - timedelta(minutes=1)
    )
    with pytest.raises(InvoiceLaneMoveError, match="period"):
      plan_move_to_invoice(sub, test_db)

  def test_an_invoice_billed_subscription_is_refused(self, test_db):
    _, sub = _provider_billed(test_db)
    sub.stripe_subscription_id = None
    test_db.commit()
    with pytest.raises(InvoiceLaneMoveError, match="already invoice-billed"):
      plan_move_to_invoice(sub, test_db)


@pytest.mark.unit
class TestApply:
  def test_the_row_leaves_the_provider_and_keeps_its_period(self, test_db):
    org, sub = _provider_billed(test_db)
    stripe_id, period_end = sub.stripe_subscription_id, sub.current_period_end
    provider = MagicMock()

    with patch(PROVIDER, return_value=provider):
      move = apply_move_to_invoice(sub, test_db, actor_detail={"admin_name": "T"})

    provider.cancel_subscription.assert_called_once_with(stripe_id)
    row = _row(test_db, sub)
    assert row.status == "active"
    assert row.payment_provider == "invoice"
    assert row.stripe_subscription_id is None
    assert row.provider_subscription_id is None
    assert row.stripe_price_id is None
    assert row.current_period_end == period_end
    assert row.subscription_metadata == {
      "operation_id": "op_kept",
      MOVED_FROM_PROVIDER: stripe_id,
    }
    assert move.paid_through.replace(tzinfo=None) == period_end.replace(tzinfo=None)
    audit = (
      test_db.query(BillingAuditLog)
      .filter(
        BillingAuditLog.subscription_id == sub.id,
        BillingAuditLog.event_type
        == BillingEventType.SUBSCRIPTION_MOVED_TO_INVOICE.value,
      )
      .one()
    )
    assert audit.event_data["provider_subscription_id"] == stripe_id
    assert audit.event_data["admin_name"] == "T"
    assert (
      test_db.query(BillingInvoice).filter(BillingInvoice.org_id == org.id).count() == 0
    )

  def test_a_failed_provider_cancel_leaves_the_row_provider_billed(self, test_db):
    _, sub = _provider_billed(test_db)
    stripe_id = sub.stripe_subscription_id
    provider = MagicMock()
    provider.cancel_subscription.side_effect = RuntimeError("provider down")

    with patch(PROVIDER, return_value=provider):
      with pytest.raises(ProviderCancelError, match="still provider-billed"):
        apply_move_to_invoice(sub, test_db)

    row = _row(test_db, sub)
    assert row.stripe_subscription_id == stripe_id
    assert row.provider_subscription_id == stripe_id
    assert row.payment_provider == "stripe"
    assert row.subscription_metadata == {"operation_id": "op_kept"}
    assert moved_subscription_for(stripe_id, test_db) is None

  def test_a_second_call_finishes_a_move_that_never_reached_the_provider(self, test_db):
    _, sub = _provider_billed(test_db)
    stripe_id = sub.stripe_subscription_id
    sub.stripe_subscription_id = None
    sub.provider_subscription_id = None
    sub.payment_provider = "invoice"
    sub.subscription_metadata = {MOVED_FROM_PROVIDER: stripe_id}
    test_db.commit()
    provider = MagicMock()

    with patch(PROVIDER, return_value=provider):
      move = apply_move_to_invoice(sub, test_db)

    assert move.resumed is True
    provider.cancel_subscription.assert_called_once_with(stripe_id)
    assert _row(test_db, sub).stripe_subscription_id is None

  def test_a_detached_move_is_finished_even_after_its_period_ended(self, test_db):
    _, sub = _provider_billed(
      test_db, period_end=datetime.now(UTC) - timedelta(hours=1)
    )
    stripe_id = sub.stripe_subscription_id
    sub.stripe_subscription_id = None
    sub.provider_subscription_id = None
    sub.payment_provider = "invoice"
    sub.subscription_metadata = {MOVED_FROM_PROVIDER: stripe_id}
    test_db.commit()
    provider = MagicMock()

    with patch(PROVIDER, return_value=provider):
      move = apply_move_to_invoice(sub, test_db)

    assert move.resumed is True
    provider.cancel_subscription.assert_called_once_with(stripe_id)

  def test_a_failed_cancel_on_a_detached_move_stays_detached(self, test_db):
    _, sub = _provider_billed(test_db)
    stripe_id = sub.stripe_subscription_id
    sub.stripe_subscription_id = None
    sub.provider_subscription_id = None
    sub.payment_provider = "invoice"
    sub.subscription_metadata = {MOVED_FROM_PROVIDER: stripe_id}
    test_db.commit()
    provider = MagicMock()
    provider.cancel_subscription.side_effect = RuntimeError("provider down")

    with patch(PROVIDER, return_value=provider):
      with pytest.raises(ProviderCancelError, match="run the move again"):
        apply_move_to_invoice(sub, test_db)

    row = _row(test_db, sub)
    assert row.stripe_subscription_id is None
    assert row.subscription_metadata == {MOVED_FROM_PROVIDER: stripe_id}


@pytest.mark.unit
class TestTheProviderEventsThatFollow:
  @pytest.mark.asyncio
  async def test_the_deleted_event_does_not_cancel_a_moved_subscription(self, test_db):
    _, sub = _provider_billed(test_db)
    stripe_id = sub.stripe_subscription_id
    with patch(PROVIDER, return_value=MagicMock()):
      apply_move_to_invoice(sub, test_db)

    await _handle_subscription_deleted(
      _deleted_event(stripe_id, sub), test_db, MagicMock()
    )

    row = _row(test_db, sub)
    assert row.status == "active"
    assert row.ends_at is None
    assert row.canceled_at is None

  @pytest.mark.asyncio
  async def test_an_updated_event_does_not_reattach_the_period(self, test_db):
    _, sub = _provider_billed(test_db)
    stripe_id, period_end = sub.stripe_subscription_id, sub.current_period_end
    with patch(PROVIDER, return_value=MagicMock()):
      apply_move_to_invoice(sub, test_db)

    await _handle_subscription_updated(
      {
        "id": stripe_id,
        "status": "canceled",
        "current_period_end": int(datetime.now(UTC).timestamp()),
        "metadata": {"subscription_id": sub.id},
      },
      test_db,
      MagicMock(),
    )

    row = _row(test_db, sub)
    assert row.status == "active"
    assert row.current_period_end == period_end

  @pytest.mark.asyncio
  async def test_a_provider_billed_subscription_is_still_canceled(self, test_db):
    _, sub = _provider_billed(test_db)

    await _handle_subscription_deleted(
      _deleted_event(sub.stripe_subscription_id, sub), test_db, MagicMock()
    )

    assert _row(test_db, sub).status == "canceled"


@pytest.mark.unit
class TestRenewalAfterTheMove:
  def test_the_first_invoice_comes_when_the_paid_period_ends(self, test_db):
    org, sub = _provider_billed(test_db)
    with patch(PROVIDER, return_value=MagicMock()):
      apply_move_to_invoice(sub, test_db)

    assert _renew_subscriptions([sub.id], test_db, LOG)["renewed_count"] == 0

    paid_through = datetime.now(UTC) - timedelta(minutes=5)
    row = _row(test_db, sub)
    row.current_period_end = paid_through
    test_db.commit()

    assert _renew_subscriptions([sub.id], test_db, LOG)["renewed_count"] == 1
    row = _row(test_db, sub)
    assert row.current_period_start.replace(tzinfo=None) == paid_through.replace(
      tzinfo=None
    )
    assert (
      test_db.query(BillingInvoice).filter(BillingInvoice.org_id == org.id).count() == 1
    )

  def test_a_graph_renewal_names_the_tier(self):
    sub = MagicMock(resource_type="graph", plan_name="ladybug-standard")
    assert _renewal_description(sub) == "Graph subscription renewal - Standard"

  def test_a_repository_renewal_is_not_called_a_graph(self):
    sub = MagicMock(
      resource_type="repository", resource_id="sec", plan_name="sec-starter"
    )
    description = _renewal_description(sub)
    assert description.startswith("Repository subscription renewal - ")
    assert "Graph" not in description

  def test_an_unknown_plan_falls_back_to_its_name(self):
    sub = MagicMock(resource_type="repository", resource_id="nope", plan_name="odd")
    assert _renewal_description(sub) == "Repository subscription renewal - odd"


@pytest.mark.unit
class TestInvoiceBillingWinsOverACard:
  def test_a_card_bills_through_the_provider(self):
    customer = BillingCustomer(
      org_id="o", has_payment_method=True, stripe_customer_id="cus_1"
    )
    assert customer.bills_through_provider is True

  def test_an_invoice_billed_org_with_a_card_does_not(self):
    customer = BillingCustomer(
      org_id="o",
      has_payment_method=True,
      stripe_customer_id="cus_1",
      invoice_billing_enabled=True,
    )
    assert customer.bills_through_provider is False

  def test_no_card_does_not(self):
    customer = BillingCustomer(org_id="o", has_payment_method=False)
    assert customer.bills_through_provider is False
