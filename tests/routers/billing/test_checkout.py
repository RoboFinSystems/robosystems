"""Tests for billing checkout endpoints."""

from unittest.mock import AsyncMock, Mock, patch

import pytest
from fastapi import HTTPException

from robosystems.models.api.billing.checkout import CreateCheckoutRequest
from robosystems.models.core import User
from robosystems.models.core.billing import BillingCustomer, BillingSubscription
from robosystems.routers.billing.checkout import (
  create_checkout_session,
  get_checkout_status,
)


@pytest.fixture(autouse=True)
def _no_seat_held():
  """A repository checkout asks whether the user already holds the seat; these
  tests run on a mock session, which would answer yes to anything. The refusal
  is tested against the database in test_checkout_held_seat_db.py."""
  with patch(
    "robosystems.routers.billing.checkout.BillingSubscription.get_by_resource_and_user",
    return_value=None,
  ):
    yield


class TestCreateCheckoutSession:
  """Tests for create_checkout_session endpoint."""

  @pytest.fixture
  def mock_user(self):
    user = Mock(spec=User)
    user.id = "user_123"
    user.email = "test@example.com"
    return user

  @pytest.fixture
  def mock_db(self):
    db = Mock()
    # Default: no stale pending_payment subscriptions to clean up
    db.query.return_value.filter.return_value.all.return_value = []
    return db

  @pytest.fixture
  def checkout_request(self):
    return CreateCheckoutRequest(
      resource_type="graph",
      plan_name="standard",
      resource_config={"tier": "standard"},
    )

  @pytest.fixture(autouse=True)
  def _allow_graph_limit(self):
    """A graph checkout now gates on the org graph limit before payment. Default
    to allow so the existing flow tests exercise the path below it; the refusal
    case has its own test."""
    with patch(
      "robosystems.models.core.OrgLimits.get_or_create_for_org"
    ) as mock_limits:
      mock_limits.return_value.can_create_graph.return_value = (True, "")
      yield mock_limits

  @pytest.fixture(autouse=True)
  def _tier_has_capacity(self):
    """A graph checkout also gates on writer capacity for the tier before
    payment. Default to a free slot; the refusal case has its own test."""
    with patch(
      "robosystems.routers.billing.checkout._tier_capacity_status",
      new=AsyncMock(return_value="ready"),
    ) as mock_capacity:
      yield mock_capacity

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_user_orgs")
  @patch("robosystems.routers.billing.checkout.BillingCustomer.get_or_create")
  @patch("robosystems.routers.billing.checkout.BillingConfig.get_subscription_plan")
  @patch("robosystems.routers.billing.checkout.BillingSubscription.create_subscription")
  @patch("robosystems.routers.billing.checkout.get_payment_provider")
  async def test_create_checkout_session_success(
    self,
    mock_get_provider,
    mock_create_sub,
    mock_get_plan,
    mock_get_customer,
    mock_get_user_orgs,
    mock_user,
    mock_db,
    checkout_request,
  ):
    """Test successful checkout session creation."""
    from robosystems.models.core import OrgRole

    mock_org_user = Mock()
    mock_org_user.org_id = "org_123"
    mock_org_user.role = OrgRole.OWNER
    mock_get_user_orgs.return_value = [mock_org_user]

    mock_customer = Mock(spec=BillingCustomer)
    mock_customer.invoice_billing_enabled = False
    mock_customer.has_payment_method = False
    mock_customer.stripe_customer_id = "cus_123"
    mock_get_customer.return_value = mock_customer

    mock_get_plan.return_value = {"base_price_cents": 2999}

    mock_subscription = Mock(spec=BillingSubscription)
    mock_subscription.id = "sub_456"
    mock_subscription.subscription_metadata = {}
    mock_create_sub.return_value = mock_subscription

    mock_provider = Mock()
    mock_provider.get_or_create_price.return_value = "price_789"
    mock_provider.create_checkout_session.return_value = {
      "checkout_url": "https://checkout.stripe.com/test",
      "session_id": "cs_test",
    }
    mock_get_provider.return_value = mock_provider

    result = await create_checkout_session(checkout_request, mock_user, mock_db, None)

    assert result.checkout_url == "https://checkout.stripe.com/test"
    assert result.session_id == "cs_test"
    assert result.subscription_id == "sub_456"
    assert result.requires_checkout is True

    mock_provider.create_checkout_session.assert_called_once()
    # A graph runs real infrastructure: no trial, so the card is always taken.
    assert mock_provider.create_checkout_session.call_args.kwargs["trial_days"] == 0
    assert mock_subscription.status == "pending_payment"
    assert mock_subscription.payment_provider == "stripe"

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_user_orgs")
  @patch("robosystems.routers.billing.checkout.BillingCustomer.get_or_create")
  async def test_create_checkout_session_enterprise_customer_rejected(
    self, mock_get_customer, mock_get_user_orgs, mock_user, mock_db, checkout_request
  ):
    """Test that enterprise customers cannot use checkout."""
    from robosystems.models.core import OrgRole

    mock_org_user = Mock()
    mock_org_user.org_id = "org_123"
    mock_org_user.role = OrgRole.OWNER
    mock_get_user_orgs.return_value = [mock_org_user]

    mock_customer = Mock(spec=BillingCustomer)
    mock_customer.invoice_billing_enabled = True
    mock_get_customer.return_value = mock_customer

    with pytest.raises(HTTPException) as exc:
      await create_checkout_session(checkout_request, mock_user, mock_db, None)

    assert exc.value.status_code == 400
    assert "enterprise customers" in exc.value.detail.lower()

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_user_orgs")
  @patch("robosystems.routers.billing.checkout.BillingCustomer.get_or_create")
  async def test_create_checkout_session_payment_method_already_exists(
    self, mock_get_customer, mock_get_user_orgs, mock_user, mock_db, checkout_request
  ):
    """Test that customers with payment method shouldn't use checkout."""
    from robosystems.models.core import OrgRole

    mock_org_user = Mock()
    mock_org_user.org_id = "org_123"
    mock_org_user.role = OrgRole.OWNER
    mock_get_user_orgs.return_value = [mock_org_user]

    mock_customer = Mock(spec=BillingCustomer)
    mock_customer.invoice_billing_enabled = False
    mock_customer.has_payment_method = True
    mock_get_customer.return_value = mock_customer

    with pytest.raises(HTTPException) as exc:
      await create_checkout_session(checkout_request, mock_user, mock_db, None)

    assert exc.value.status_code == 400
    assert "already on file" in exc.value.detail.lower()

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_user_orgs")
  async def test_create_checkout_session_requires_membership(
    self, mock_get_user_orgs, mock_user, mock_db, checkout_request
  ):
    """Users without an org should receive 403."""
    mock_get_user_orgs.return_value = []

    with pytest.raises(HTTPException) as exc:
      await create_checkout_session(checkout_request, mock_user, mock_db, None)

    assert exc.value.status_code == 403
    assert exc.value.detail == "You are not a member of any organization"

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_user_orgs")
  async def test_create_checkout_session_requires_owner_role(
    self, mock_get_user_orgs, mock_user, mock_db, checkout_request
  ):
    """Non-owner members should be rejected."""
    from robosystems.models.core import OrgRole

    membership = Mock()
    membership.role = OrgRole.MEMBER
    membership.org_id = "org_123"
    mock_get_user_orgs.return_value = [membership]

    with pytest.raises(HTTPException) as exc:
      await create_checkout_session(checkout_request, mock_user, mock_db, None)

    assert exc.value.status_code == 403
    assert exc.value.detail == "Only organization owners can manage billing"

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_user_orgs")
  @patch("robosystems.routers.billing.checkout.BillingCustomer.get_or_create")
  @patch("robosystems.routers.billing.checkout.BillingConfig.get_subscription_plan")
  async def test_create_checkout_session_invalid_plan(
    self,
    mock_get_plan,
    mock_get_customer,
    mock_get_user_orgs,
    mock_user,
    mock_db,
    checkout_request,
  ):
    """Test handling of invalid plan name."""
    from robosystems.models.core import OrgRole

    mock_org_user = Mock()
    mock_org_user.org_id = "org_123"
    mock_org_user.role = OrgRole.OWNER
    mock_get_user_orgs.return_value = [mock_org_user]

    mock_customer = Mock(spec=BillingCustomer)
    mock_customer.invoice_billing_enabled = False
    mock_customer.has_payment_method = False
    mock_get_customer.return_value = mock_customer

    mock_get_plan.return_value = None

    with pytest.raises(HTTPException) as exc:
      await create_checkout_session(checkout_request, mock_user, mock_db, None)

    assert exc.value.status_code == 400
    assert "Invalid plan" in exc.value.detail

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_user_orgs")
  @patch("robosystems.routers.billing.checkout.BillingCustomer.get_or_create")
  @patch("robosystems.routers.billing.checkout.BillingConfig.get_subscription_plan")
  @patch("robosystems.routers.billing.checkout.get_payment_provider")
  async def test_an_invalid_custom_schema_is_refused_before_payment(
    self,
    mock_get_provider,
    mock_get_plan,
    mock_get_customer,
    mock_get_user_orgs,
    mock_user,
    mock_db,
  ):
    from robosystems.models.core import OrgRole

    mock_org_user = Mock(org_id="org_123", role=OrgRole.OWNER)
    mock_get_user_orgs.return_value = [mock_org_user]
    mock_get_customer.return_value = Mock(
      spec=BillingCustomer, invoice_billing_enabled=False, has_payment_method=False
    )
    mock_get_plan.return_value = {"name": "standard"}
    request = CreateCheckoutRequest(
      resource_type="graph",
      plan_name="standard",
      resource_config={"graph_type": "generic", "custom_schema": {"nodes": "x"}},
    )

    with pytest.raises(HTTPException) as exc:
      await create_checkout_session(request, mock_user, mock_db, None)

    assert exc.value.status_code == 422
    mock_get_provider.return_value.create_checkout_session.assert_not_called()

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_user_orgs")
  @patch("robosystems.routers.billing.checkout.BillingCustomer.get_or_create")
  @patch("robosystems.routers.billing.checkout.BillingConfig.get_subscription_plan")
  @patch("robosystems.routers.billing.checkout.BillingSubscription.create_subscription")
  @patch("robosystems.routers.billing.checkout.get_payment_provider")
  async def test_create_checkout_session_creates_stripe_customer(
    self,
    mock_get_provider,
    mock_create_sub,
    mock_get_plan,
    mock_get_customer,
    mock_get_user_orgs,
    mock_user,
    mock_db,
    checkout_request,
  ):
    """Test that Stripe customer is created if not exists."""
    from robosystems.models.core import OrgRole

    mock_org_user = Mock()
    mock_org_user.org_id = "org_123"
    mock_org_user.role = OrgRole.OWNER
    mock_get_user_orgs.return_value = [mock_org_user]

    mock_customer = Mock(spec=BillingCustomer)
    mock_customer.invoice_billing_enabled = False
    mock_customer.has_payment_method = False
    mock_customer.stripe_customer_id = None
    mock_get_customer.return_value = mock_customer

    mock_get_plan.return_value = {"base_price_cents": 2999}

    mock_subscription = Mock(spec=BillingSubscription)
    mock_subscription.id = "sub_456"
    mock_subscription.subscription_metadata = {}
    mock_create_sub.return_value = mock_subscription

    mock_provider = Mock()
    mock_provider.create_customer.return_value = "cus_new_123"
    mock_provider.get_or_create_price.return_value = "price_789"
    mock_provider.create_checkout_session.return_value = {
      "checkout_url": "https://checkout.stripe.com/test",
      "session_id": "cs_test",
    }
    mock_get_provider.return_value = mock_provider

    await create_checkout_session(checkout_request, mock_user, mock_db, None)

    mock_provider.create_customer.assert_called_once_with(mock_user.id, mock_user.email)
    assert mock_customer.stripe_customer_id == "cus_new_123"

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_user_orgs")
  @patch("robosystems.routers.billing.checkout.BillingCustomer.get_or_create")
  @patch("robosystems.routers.billing.checkout.BillingConfig.get_subscription_plan")
  @patch("robosystems.routers.billing.checkout.BillingSubscription.create_subscription")
  @patch("robosystems.routers.billing.checkout.get_payment_provider")
  async def test_create_checkout_session_price_error(
    self,
    mock_get_provider,
    mock_create_sub,
    mock_get_plan,
    mock_get_customer,
    mock_get_user_orgs,
    mock_user,
    mock_db,
    checkout_request,
  ):
    """Test handling of price creation errors."""
    from robosystems.models.core import OrgRole

    mock_org_user = Mock()
    mock_org_user.org_id = "org_123"
    mock_org_user.role = OrgRole.OWNER
    mock_get_user_orgs.return_value = [mock_org_user]

    mock_customer = Mock(spec=BillingCustomer)
    mock_customer.invoice_billing_enabled = False
    mock_customer.has_payment_method = False
    mock_customer.stripe_customer_id = "cus_123"
    mock_get_customer.return_value = mock_customer

    mock_get_plan.return_value = {"base_price_cents": 2999}

    mock_subscription = Mock(spec=BillingSubscription)
    mock_subscription.id = "sub_456"
    mock_subscription.subscription_metadata = {}
    mock_create_sub.return_value = mock_subscription

    mock_provider = Mock()
    mock_provider.get_or_create_price.side_effect = ValueError("Price not found")
    mock_get_provider.return_value = mock_provider

    with pytest.raises(HTTPException) as exc:
      await create_checkout_session(checkout_request, mock_user, mock_db, None)

    assert exc.value.status_code == 500
    assert "Payment configuration error" in exc.value.detail

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_user_orgs")
  @patch("robosystems.routers.billing.checkout.BillingCustomer.get_or_create")
  @patch("robosystems.routers.billing.checkout.BillingConfig.get_repository_plan")
  @patch("robosystems.routers.billing.checkout.BillingSubscription.create_subscription")
  @patch("robosystems.routers.billing.checkout.get_payment_provider")
  async def test_create_checkout_session_repository_type(
    self,
    mock_get_provider,
    mock_create_sub,
    mock_get_plan,
    mock_get_customer,
    mock_get_user_orgs,
    mock_user,
    mock_db,
  ):
    """Test checkout session for repository subscriptions."""
    from robosystems.models.core import OrgRole

    mock_org_user = Mock()
    mock_org_user.org_id = "org_123"
    mock_org_user.role = OrgRole.OWNER
    mock_get_user_orgs.return_value = [mock_org_user]

    repo_request = CreateCheckoutRequest(
      resource_type="repository",
      plan_name="starter",
      resource_config={"repository_name": "sec"},
    )

    mock_customer = Mock(spec=BillingCustomer)
    mock_customer.invoice_billing_enabled = False
    mock_customer.has_payment_method = False
    mock_customer.stripe_customer_id = "cus_123"
    mock_get_customer.return_value = mock_customer

    mock_get_plan.return_value = {"price_cents": 999}

    mock_subscription = Mock(spec=BillingSubscription)
    mock_subscription.id = "sub_456"
    mock_subscription.subscription_metadata = {}
    mock_create_sub.return_value = mock_subscription

    mock_provider = Mock()
    mock_provider.get_or_create_price.return_value = "price_789"
    mock_provider.create_checkout_session.return_value = {
      "checkout_url": "https://checkout.stripe.com/test",
      "session_id": "cs_test",
    }
    mock_get_provider.return_value = mock_provider

    result = await create_checkout_session(repo_request, mock_user, mock_db, None)

    assert result.checkout_url == "https://checkout.stripe.com/test"
    mock_get_plan.assert_called_once_with("sec", "starter")

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_user_orgs")
  @patch("robosystems.routers.billing.checkout.BillingCustomer.get_or_create")
  @patch("robosystems.routers.billing.checkout.BillingConfig.get_repository_plan")
  @patch("robosystems.routers.billing.checkout.BillingSubscription.create_subscription")
  @patch("robosystems.routers.billing.checkout.get_payment_provider")
  @pytest.mark.parametrize("trial_days", [14, 0])
  async def test_a_trial_needs_a_verified_email(
    self,
    mock_get_provider,
    mock_create_sub,
    mock_get_plan,
    mock_get_customer,
    mock_get_user_orgs,
    trial_days,
    mock_user,
    mock_db,
  ):
    """A trial asks for no card, so an unverified address cannot start one; a
    checkout that takes a card is not held up by it."""
    from robosystems.models.core import OrgRole
    from robosystems.routers.billing import checkout

    mock_user.email_verified = False
    mock_get_user_orgs.return_value = [Mock(org_id="org_123", role=OrgRole.OWNER)]
    mock_customer = Mock(spec=BillingCustomer)
    mock_customer.invoice_billing_enabled = False
    mock_customer.has_payment_method = False
    mock_customer.stripe_customer_id = "cus_123"
    mock_get_customer.return_value = mock_customer
    mock_get_plan.return_value = {"price_cents": 2900}
    mock_create_sub.return_value = Mock(spec=BillingSubscription, id="sub_456")
    mock_provider = Mock()
    mock_provider.get_or_create_price.return_value = "price_789"
    mock_provider.create_checkout_session.return_value = {
      "checkout_url": "https://checkout.stripe.com/test",
      "session_id": "cs_test",
    }
    mock_get_provider.return_value = mock_provider
    request = CreateCheckoutRequest(
      resource_type="repository",
      plan_name="starter",
      resource_config={"repository_name": "sec"},
    )

    with (
      patch.object(checkout.env, "EMAIL_VERIFICATION_ENABLED", True),
      patch(
        "robosystems.operations.billing.repository_subscriptions.repository_trial_days",
        return_value=trial_days,
      ),
    ):
      if trial_days:
        with pytest.raises(HTTPException) as exc:
          await create_checkout_session(request, mock_user, mock_db, None)
        assert exc.value.status_code == 403
        assert "Verify your email to start the free trial" in exc.value.detail
        assert "test@example.com" in exc.value.detail
        assert f"{checkout.env.ROBOSYSTEMS_URL}/settings" in exc.value.detail
        mock_create_sub.assert_not_called()
        mock_provider.create_checkout_session.assert_not_called()
      else:
        result = await create_checkout_session(request, mock_user, mock_db, None)
        assert result.checkout_url == "https://checkout.stripe.com/test"

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_user_orgs")
  @patch("robosystems.routers.billing.checkout.BillingCustomer.get_or_create")
  @patch("robosystems.routers.billing.checkout.BillingConfig.get_repository_plan")
  @patch("robosystems.routers.billing.checkout.BillingSubscription.create_subscription")
  @patch("robosystems.routers.billing.checkout.get_payment_provider")
  @pytest.mark.parametrize("trial_days", [14, 0])
  async def test_a_repository_checkout_carries_the_trial_it_is_owed(
    self,
    mock_get_provider,
    mock_create_sub,
    mock_get_plan,
    mock_get_customer,
    mock_get_user_orgs,
    trial_days,
    mock_user,
    mock_db,
  ):
    """The trial length reaches both the provider and the row provisioning reads."""
    from robosystems.models.core import OrgRole

    mock_get_user_orgs.return_value = [Mock(org_id="org_123", role=OrgRole.OWNER)]
    mock_customer = Mock(spec=BillingCustomer)
    mock_customer.invoice_billing_enabled = False
    mock_customer.has_payment_method = False
    mock_customer.stripe_customer_id = "cus_123"
    mock_get_customer.return_value = mock_customer
    mock_get_plan.return_value = {"price_cents": 2900}
    mock_subscription = Mock(spec=BillingSubscription)
    mock_subscription.id = "sub_456"
    mock_create_sub.return_value = mock_subscription
    mock_provider = Mock()
    mock_provider.get_or_create_price.return_value = "price_789"
    mock_provider.create_checkout_session.return_value = {
      "checkout_url": "https://checkout.stripe.com/test",
      "session_id": "cs_test",
    }
    mock_get_provider.return_value = mock_provider

    with patch(
      "robosystems.operations.billing.repository_subscriptions.repository_trial_days",
      return_value=trial_days,
    ) as eligibility:
      await create_checkout_session(
        CreateCheckoutRequest(
          resource_type="repository",
          plan_name="starter",
          resource_config={"repository_name": "sec"},
        ),
        mock_user,
        mock_db,
        None,
      )

    eligibility.assert_called_once_with("sec", mock_user.id, "org_123", mock_db)
    assert (
      mock_provider.create_checkout_session.call_args.kwargs["trial_days"] == trial_days
    )
    assert mock_subscription.subscription_metadata.get("trial_days") == (
      trial_days or None
    )

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_user_orgs")
  @patch("robosystems.routers.billing.checkout.BillingCustomer.get_or_create")
  async def test_create_checkout_session_refuses_over_graph_limit(
    self, mock_get_customer, mock_get_user_orgs, mock_user, mock_db, checkout_request
  ):
    """A graph checkout is refused before payment when the org is at its limit.

    The refusal must land before any Stripe customer/session is created — the
    whole point of §9.1 is not taking money for a graph we will then refuse.
    """
    from robosystems.models.core import OrgRole

    mock_org_user = Mock()
    mock_org_user.org_id = "org_123"
    mock_org_user.role = OrgRole.OWNER
    mock_get_user_orgs.return_value = [mock_org_user]

    with patch(
      "robosystems.models.core.OrgLimits.get_or_create_for_org"
    ) as mock_limits:
      mock_limits.return_value.can_create_graph.return_value = (
        False,
        "Graph limit reached (0 of 0 graphs used)",
      )
      with pytest.raises(HTTPException) as exc:
        await create_checkout_session(checkout_request, mock_user, mock_db, None)

    assert exc.value.status_code == 403
    assert "limit" in exc.value.detail.lower()
    # No payment plumbing should have run.
    mock_get_customer.assert_not_called()

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_user_orgs")
  @patch("robosystems.routers.billing.checkout.BillingCustomer.get_or_create")
  @patch("robosystems.routers.billing.checkout.BillingConfig.get_subscription_plan")
  @patch("robosystems.routers.billing.checkout.BillingSubscription.create_subscription")
  @patch("robosystems.routers.billing.checkout.get_payment_provider")
  async def test_create_checkout_session_refuses_when_tier_has_no_capacity(
    self,
    mock_get_provider,
    mock_create_sub,
    mock_get_plan,
    mock_get_customer,
    mock_get_user_orgs,
    mock_user,
    mock_db,
    checkout_request,
  ):
    """A graph checkout is refused before payment when no writer for the tier
    has a free slot. Provisioning runs post-payment, so a sale that completes
    against a full fleet is money taken for a graph that cannot be delivered.
    The refusal lands before any Stripe session or subscription row exists."""
    from robosystems.models.core import OrgRole

    mock_org_user = Mock()
    mock_org_user.org_id = "org_123"
    mock_org_user.role = OrgRole.OWNER
    mock_get_user_orgs.return_value = [mock_org_user]

    mock_customer = Mock(spec=BillingCustomer)
    mock_customer.invoice_billing_enabled = False
    mock_customer.has_payment_method = False
    mock_get_customer.return_value = mock_customer
    mock_get_plan.return_value = {"base_price_cents": 2999}

    with patch(
      "robosystems.routers.billing.checkout._tier_capacity_status",
      new=AsyncMock(return_value="at_capacity"),
    ):
      with pytest.raises(HTTPException) as exc:
        await create_checkout_session(checkout_request, mock_user, mock_db, None)

    assert exc.value.status_code == 409
    assert "capacity" in exc.value.detail.lower()
    mock_create_sub.assert_not_called()
    mock_get_provider.assert_not_called()


class TestCheckoutRetryRetiresThePreviousSession:
  """A retried checkout must expire the earlier hosted session before it
  retires the local row. Cancelling the row alone left a payable Stripe URL
  behind for 24 hours; paying it bound a live subscription to a `canceled`
  row that provisioning refuses and the org listing hides."""

  @pytest.fixture
  def mock_user(self):
    user = Mock(spec=User)
    user.id = "user_123"
    user.email = "test@example.com"
    return user

  @pytest.fixture
  def checkout_request(self):
    return CreateCheckoutRequest(
      resource_type="graph",
      plan_name="standard",
      resource_config={"tier": "standard"},
    )

  @pytest.fixture(autouse=True)
  def _gates_open(self):
    with (
      patch("robosystems.models.core.OrgLimits.get_or_create_for_org") as limits,
      patch(
        "robosystems.routers.billing.checkout._tier_capacity_status",
        new=AsyncMock(return_value="ready"),
      ),
    ):
      limits.return_value.can_create_graph.return_value = (True, "")
      yield

  def _stale_pending(self, session_id="cs_old"):
    stale = Mock(spec=BillingSubscription)
    stale.id = "sub_old"
    stale.status = "pending_payment"
    stale.provider_subscription_id = session_id
    return stale

  def _wire(
    self, mock_get_user_orgs, mock_get_customer, mock_get_plan, mock_create_sub
  ):
    from robosystems.models.core import OrgRole

    org_user = Mock()
    org_user.org_id = "org_123"
    org_user.role = OrgRole.OWNER
    mock_get_user_orgs.return_value = [org_user]

    customer = Mock(spec=BillingCustomer)
    customer.invoice_billing_enabled = False
    customer.has_payment_method = False
    customer.stripe_customer_id = "cus_123"
    mock_get_customer.return_value = customer

    mock_get_plan.return_value = {"base_price_cents": 2999}

    new_sub = Mock(spec=BillingSubscription)
    new_sub.id = "sub_new"
    new_sub.subscription_metadata = {}
    mock_create_sub.return_value = new_sub
    return new_sub

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_user_orgs")
  @patch("robosystems.routers.billing.checkout.BillingCustomer.get_or_create")
  @patch("robosystems.routers.billing.checkout.BillingConfig.get_subscription_plan")
  @patch("robosystems.routers.billing.checkout.BillingSubscription.create_subscription")
  @patch("robosystems.routers.billing.checkout.get_payment_provider")
  async def test_retry_expires_the_previous_session_then_cancels_the_row(
    self,
    mock_get_provider,
    mock_create_sub,
    mock_get_plan,
    mock_get_customer,
    mock_get_user_orgs,
    mock_user,
    checkout_request,
  ):
    self._wire(mock_get_user_orgs, mock_get_customer, mock_get_plan, mock_create_sub)
    stale = self._stale_pending("cs_old")
    db = Mock()
    db.query.return_value.filter.return_value.all.return_value = [stale]

    provider = Mock()
    provider.expire_checkout_session.return_value = "expired"
    provider.get_or_create_price.return_value = "price_789"
    provider.create_checkout_session.return_value = {
      "checkout_url": "https://checkout.stripe.com/new",
      "session_id": "cs_new",
    }
    mock_get_provider.return_value = provider

    result = await create_checkout_session(checkout_request, mock_user, db, None)

    provider.expire_checkout_session.assert_called_once_with("cs_old")
    assert stale.status == "canceled"
    assert stale.ends_at is not None
    assert result.session_id == "cs_new"

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_user_orgs")
  @patch("robosystems.routers.billing.checkout.BillingCustomer.get_or_create")
  @patch("robosystems.routers.billing.checkout.BillingConfig.get_subscription_plan")
  @patch("robosystems.routers.billing.checkout.BillingSubscription.create_subscription")
  @patch("robosystems.routers.billing.checkout.get_payment_provider")
  async def test_retry_is_refused_when_the_previous_session_was_already_paid(
    self,
    mock_get_provider,
    mock_create_sub,
    mock_get_plan,
    mock_get_customer,
    mock_get_user_orgs,
    mock_user,
    checkout_request,
  ):
    """The earlier checkout won: its row stays, no second session opens."""
    self._wire(mock_get_user_orgs, mock_get_customer, mock_get_plan, mock_create_sub)
    stale = self._stale_pending("cs_paid")
    db = Mock()
    db.query.return_value.filter.return_value.all.return_value = [stale]

    provider = Mock()
    provider.expire_checkout_session.return_value = "complete"
    mock_get_provider.return_value = provider

    with pytest.raises(HTTPException) as exc:
      await create_checkout_session(checkout_request, mock_user, db, None)

    assert exc.value.status_code == 409
    assert stale.status == "pending_payment"
    mock_create_sub.assert_not_called()
    provider.create_checkout_session.assert_not_called()

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_user_orgs")
  @patch("robosystems.routers.billing.checkout.BillingCustomer.get_or_create")
  @patch("robosystems.routers.billing.checkout.BillingConfig.get_subscription_plan")
  @patch("robosystems.routers.billing.checkout.BillingSubscription.create_subscription")
  @patch("robosystems.routers.billing.checkout.get_payment_provider")
  async def test_retry_is_refused_when_the_previous_row_already_holds_a_subscription(
    self,
    mock_get_provider,
    mock_create_sub,
    mock_get_plan,
    mock_get_customer,
    mock_get_user_orgs,
    mock_user,
    checkout_request,
  ):
    """Between `checkout.session.completed` and the provisioning claim the row
    is still `pending_payment` but carries the provider's `sub_` id — it is
    paid, not stale. It must not be expired or canceled."""
    self._wire(mock_get_user_orgs, mock_get_customer, mock_get_plan, mock_create_sub)
    stale = self._stale_pending("sub_live_abc")
    db = Mock()
    db.query.return_value.filter.return_value.all.return_value = [stale]

    provider = Mock()
    mock_get_provider.return_value = provider

    with pytest.raises(HTTPException) as exc:
      await create_checkout_session(checkout_request, mock_user, db, None)

    assert exc.value.status_code == 409
    assert stale.status == "pending_payment"
    provider.expire_checkout_session.assert_not_called()
    mock_create_sub.assert_not_called()
    provider.create_checkout_session.assert_not_called()

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_user_orgs")
  @patch("robosystems.routers.billing.checkout.BillingCustomer.get_or_create")
  @patch("robosystems.routers.billing.checkout.BillingConfig.get_repository_plan")
  @patch("robosystems.routers.billing.checkout.BillingSubscription.create_subscription")
  @patch("robosystems.routers.billing.checkout.get_payment_provider")
  async def test_repository_retry_leaves_another_repositorys_checkout_alone(
    self,
    mock_get_provider,
    mock_create_sub,
    mock_get_plan,
    mock_get_customer,
    mock_get_user_orgs,
    mock_user,
  ):
    """Repository checkouts are per repository: starting one for `sec` must
    not expire — or mistake for its own payment — an in-flight checkout for a
    different repository under the same org."""
    self._wire(mock_get_user_orgs, mock_get_customer, mock_get_plan, mock_create_sub)
    mock_get_plan.return_value = {"price_cents": 2900}

    other = self._stale_pending("cs_other_repo")
    other.subscription_metadata = {"resource_config": {"repository_name": "industry"}}
    same = self._stale_pending("cs_sec_old")
    same.subscription_metadata = {"resource_config": {"repository_name": "sec"}}
    db = Mock()
    db.query.return_value.filter.return_value.all.return_value = [other, same]

    provider = Mock()
    provider.expire_checkout_session.return_value = "expired"
    provider.get_or_create_price.return_value = "price_789"
    provider.create_checkout_session.return_value = {
      "checkout_url": "https://checkout.stripe.com/new",
      "session_id": "cs_new",
    }
    mock_get_provider.return_value = provider

    request = CreateCheckoutRequest(
      resource_type="repository",
      plan_name="starter",
      resource_config={"repository_name": "sec"},
    )
    # The mocked session answers every query with the two pending rows.
    with patch.object(BillingSubscription, "get_seat_in_setup", return_value=None):
      result = await create_checkout_session(request, mock_user, db, None)

    provider.expire_checkout_session.assert_called_once_with("cs_sec_old")
    assert same.status == "canceled"
    assert other.status == "pending_payment"
    assert result.session_id == "cs_new"


class TestTierCapacityStatus:
  """The checkout gate's capacity probe fails closed and treats a scalable-but-
  empty tier as at capacity, since nothing on the create path scales."""

  @pytest.mark.asyncio
  async def test_ready_only_when_a_slot_is_free(self):
    from robosystems.routers.billing.checkout import _tier_capacity_status

    with patch(
      "robosystems.middleware.graph.allocation_manager.LadybugAllocationManager"
    ) as manager_cls:
      manager_cls.return_value.check_tier_capacity = AsyncMock(return_value="ready")
      assert await _tier_capacity_status("ladybug-standard") == "ready"
      manager_cls.return_value.check_tier_capacity = AsyncMock(return_value="scalable")
      assert await _tier_capacity_status("ladybug-standard") == "at_capacity"

  @pytest.mark.asyncio
  async def test_probe_failure_reads_as_at_capacity(self):
    from robosystems.routers.billing.checkout import _tier_capacity_status

    with patch(
      "robosystems.middleware.graph.allocation_manager.LadybugAllocationManager",
      side_effect=RuntimeError("registry unreachable"),
    ):
      assert await _tier_capacity_status("ladybug-standard") == "at_capacity"


class TestGetCheckoutStatus:
  """Tests for get_checkout_status endpoint."""

  @pytest.fixture
  def mock_user(self):
    user = Mock(spec=User)
    user.id = "user_123"
    return user

  @pytest.fixture
  def mock_db(self):
    return Mock()

  @pytest.mark.asyncio
  @patch(
    "robosystems.routers.billing.checkout.BillingSubscription.get_by_provider_subscription_id"
  )
  async def test_get_checkout_status_success(self, mock_get_sub, mock_user, mock_db):
    """Test successful checkout status retrieval."""
    mock_subscription = Mock(spec=BillingSubscription)
    mock_subscription.id = "sub_456"
    mock_subscription.org_id = "org_123"
    mock_subscription.status = "provisioning"
    mock_subscription.resource_id = "kg_789"
    mock_subscription.subscription_metadata = {"operation_id": "op_123"}
    mock_get_sub.return_value = mock_subscription

    result = await get_checkout_status("cs_test", mock_user, mock_db, None)

    assert result.status == "provisioning"
    assert result.subscription_id == "sub_456"
    assert result.resource_id == "kg_789"
    assert result.operation_id == "op_123"

  @pytest.mark.asyncio
  @patch(
    "robosystems.routers.billing.checkout.BillingSubscription.get_by_provider_subscription_id"
  )
  async def test_get_checkout_status_not_found(self, mock_get_sub, mock_user, mock_db):
    """Test checkout status when session not found."""
    mock_get_sub.return_value = None
    # Also mock the fallback metadata query returning None
    mock_db.query.return_value.filter.return_value.first.return_value = None

    with pytest.raises(HTTPException) as exc:
      await get_checkout_status("cs_invalid", mock_user, mock_db, None)

    assert exc.value.status_code == 404
    assert "not found" in exc.value.detail.lower()

  @pytest.mark.asyncio
  @patch("robosystems.models.core.OrgUser.get_by_org_and_user")
  @patch(
    "robosystems.routers.billing.checkout.BillingSubscription.get_by_provider_subscription_id"
  )
  async def test_get_checkout_status_unauthorized(
    self, mock_get_sub, mock_get_org_user, mock_user, mock_db
  ):
    """Test checkout status authorization check."""
    mock_subscription = Mock(spec=BillingSubscription)
    mock_subscription.org_id = "different_org"
    mock_get_sub.return_value = mock_subscription

    mock_get_org_user.return_value = None

    with pytest.raises(HTTPException) as exc:
      await get_checkout_status("cs_test", mock_user, mock_db, None)

    assert exc.value.status_code == 403
    assert "not authorized" in exc.value.detail.lower()

  @pytest.mark.asyncio
  @patch(
    "robosystems.routers.billing.checkout.BillingSubscription.get_by_provider_subscription_id"
  )
  async def test_get_checkout_status_with_error(self, mock_get_sub, mock_user, mock_db):
    """Test checkout status when subscription has error."""
    mock_subscription = Mock(spec=BillingSubscription)
    mock_subscription.id = "sub_456"
    mock_subscription.org_id = "org_123"
    mock_subscription.status = "failed"
    mock_subscription.resource_id = None
    mock_subscription.subscription_metadata = {
      "error": "Provisioning failed: insufficient resources"
    }
    mock_get_sub.return_value = mock_subscription

    result = await get_checkout_status("cs_test", mock_user, mock_db, None)

    assert result.status == "failed"
    assert result.error == "Provisioning failed: insufficient resources"
    assert result.resource_id is None

  @pytest.mark.asyncio
  @patch(
    "robosystems.routers.billing.checkout.BillingSubscription.get_by_provider_subscription_id"
  )
  async def test_get_checkout_status_pending_payment(
    self, mock_get_sub, mock_user, mock_db
  ):
    """Test checkout status for pending payment."""
    mock_subscription = Mock(spec=BillingSubscription)
    mock_subscription.id = "sub_456"
    mock_subscription.org_id = "org_123"
    mock_subscription.status = "pending_payment"
    mock_subscription.resource_id = None
    mock_subscription.subscription_metadata = {}
    mock_get_sub.return_value = mock_subscription

    result = await get_checkout_status("cs_test", mock_user, mock_db, None)

    assert result.status == "pending_payment"
    assert result.resource_id is None
    assert result.error is None
