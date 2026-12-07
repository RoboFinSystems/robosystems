"""Comprehensive tests for admin subscription router."""

import uuid
from unittest.mock import Mock, patch

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from main import app
from robosystems.config.graph_tier import GraphTier
from robosystems.models.core import Graph, Org, OrgType, OrgUser, User
from robosystems.models.core.billing import (
  BillingAuditLog,
  BillingCustomer,
  BillingSubscription,
  SubscriptionStatus,
)


@pytest.fixture
def admin_mock_request():
  """Create a mock request with admin authentication."""
  mock_request = Mock()
  mock_request.state.admin = {
    "key_id": "admin",
    "name": "Test Admin",
    "permissions": ["*"],
  }
  mock_request.state.admin_key_id = "admin"
  return mock_request


@pytest.fixture
def mock_admin_auth(monkeypatch):
  """Mock admin authentication to bypass AWS Secrets Manager."""

  def mock_verify_admin_key(self, api_key):
    """Mock verify_admin_key to always return valid admin metadata."""
    return {
      "key_id": "admin",
      "name": "Test Admin",
      "permissions": ["*"],
      "created_by": "system",
    }

  monkeypatch.setattr(
    "robosystems.middleware.auth.admin.AdminAuthMiddleware.verify_admin_key",
    mock_verify_admin_key,
  )
  yield


@pytest.fixture
def test_user(db_session: Session):
  """Create a test user."""
  unique_id = str(uuid.uuid4())[:8]
  user = User(
    id=f"test_user_{unique_id}",
    email=f"test+{unique_id}@example.com",
    name="Test User",
    password_hash="test_hash",
  )
  db_session.add(user)
  db_session.commit()
  db_session.refresh(user)
  return user


@pytest.fixture
def test_org(db_session: Session, test_user):
  """Create a test organization."""
  org = Org.create(
    name="Test Organization",
    org_type=OrgType.PERSONAL,
    session=db_session,
  )
  OrgUser.create(
    org_id=org.id,
    user_id=test_user.id,
    role="OWNER",
    session=db_session,
  )
  return org


@pytest.fixture
def test_graph(db_session: Session, test_org):
  """Create a test graph."""
  unique_id = str(uuid.uuid4())[:8]
  graph = Graph.create(
    graph_id=f"kg_{unique_id}",
    graph_name="Test Graph",
    graph_type="entity",
    org_id=test_org.id,
    session=db_session,
    graph_tier=GraphTier.LADYBUG_STANDARD,
  )
  return graph


@pytest.fixture
def test_customer(db_session: Session, test_org):
  """Create a test billing customer."""
  customer = BillingCustomer.get_or_create(org_id=test_org.id, session=db_session)
  return customer


@pytest.fixture
def test_subscription(db_session: Session, test_org, test_graph):
  """Create a test subscription."""
  subscription = BillingSubscription.create_subscription(
    org_id=test_org.id,
    resource_type="graph",
    resource_id=test_graph.graph_id,
    plan_name="ladybug-standard",
    base_price_cents=4999,
    session=db_session,
  )
  db_session.refresh(subscription)
  return subscription


@pytest.fixture
def client():
  """Create a test client."""
  return TestClient(app)


class TestListSubscriptions:
  """Tests for listing subscriptions endpoint."""

  def test_list_subscriptions_success(
    self, client, db_session, test_subscription, mock_admin_auth
  ):
    """Test successfully listing subscriptions."""
    response = client.get(
      "/admin/v1/subscriptions",
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    assert isinstance(data, list)
    assert len(data) >= 1

    subscription_ids = [sub["id"] for sub in data]
    assert test_subscription.id in subscription_ids

  def test_list_subscriptions_with_null_resource_id(
    self, client, db_session, test_org, test_subscription, mock_admin_auth
  ):
    """A pre-provisioning row (resource_id=None, as checkout creates) must not
    break the list endpoint."""
    pending = BillingSubscription.create_subscription(
      org_id=test_org.id,
      resource_type="repository",
      resource_id=None,
      plan_name="starter",
      base_price_cents=2900,
      session=db_session,
    )
    pending.status = SubscriptionStatus.PENDING_PAYMENT.value
    db_session.commit()

    response = client.get(
      "/admin/v1/subscriptions",
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    by_id = {sub["id"]: sub for sub in data}
    assert by_id[pending.id]["resource_id"] is None
    assert by_id[test_subscription.id]["resource_id"] is not None

  def test_list_subscriptions_with_resource_type_filter(
    self, client, db_session, test_subscription, mock_admin_auth
  ):
    """Test listing subscriptions filtered by resource type."""
    response = client.get(
      "/admin/v1/subscriptions?resource_type=graph",
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    assert all(sub["resource_type"] == "graph" for sub in data)

  def test_list_subscriptions_with_status_filter(
    self, client, db_session, test_subscription, mock_admin_auth
  ):
    """Test listing subscriptions filtered by status."""
    test_subscription.activate(db_session)

    response = client.get(
      "/admin/v1/subscriptions?status_filter=active",
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    subscription_ids = [sub["id"] for sub in data]
    assert test_subscription.id in subscription_ids

  def test_list_subscriptions_with_email_filter(self, client, mock_admin_auth):
    """Test that email filter parameter works without errors."""
    response = client.get(
      "/admin/v1/subscriptions?user_email=test",
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    assert isinstance(data, list)

  def test_list_subscriptions_exclude_canceled(
    self, client, db_session, test_subscription, mock_admin_auth
  ):
    """Test that canceled subscriptions are excluded by default."""
    test_subscription.activate(db_session)
    test_subscription.cancel(db_session, immediate=True)

    response = client.get(
      "/admin/v1/subscriptions?include_canceled=false",
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    subscription_ids = [sub["id"] for sub in data]
    assert test_subscription.id not in subscription_ids

  def test_list_subscriptions_include_canceled(
    self, client, db_session, test_subscription, mock_admin_auth
  ):
    """Test including canceled subscriptions."""
    test_subscription.activate(db_session)
    test_subscription.cancel(db_session, immediate=True)

    response = client.get(
      "/admin/v1/subscriptions?include_canceled=true",
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    subscription_ids = [sub["id"] for sub in data]
    assert test_subscription.id in subscription_ids

  def test_list_subscriptions_pagination(
    self, client, db_session, test_user, test_org, mock_admin_auth
  ):
    """Test pagination parameters."""
    for i in range(5):
      unique_id = str(uuid.uuid4())[:8]
      graph = Graph.create(
        graph_id=f"kg_{unique_id}",
        graph_name=f"Test Graph {i}",
        graph_type="entity",
        org_id=test_org.id,
        session=db_session,
        graph_tier=GraphTier.LADYBUG_STANDARD,
      )

      BillingSubscription.create_subscription(
        org_id=test_org.id,
        resource_type="graph",
        resource_id=graph.graph_id,
        plan_name="ladybug-standard",
        base_price_cents=2999,
        session=db_session,
      )

    response = client.get(
      "/admin/v1/subscriptions?limit=2&offset=0",
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    assert len(data) == 2

  def test_list_subscriptions_unauthorized(self, client):
    """Test listing subscriptions without authentication."""
    response = client.get("/admin/v1/subscriptions")
    assert response.status_code == 401


class TestGetSubscription:
  """Tests for getting a specific subscription endpoint."""

  def test_get_subscription_success(self, client, test_subscription, mock_admin_auth):
    """Test successfully getting a subscription."""
    response = client.get(
      f"/admin/v1/subscriptions/{test_subscription.id}",
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    assert data["id"] == test_subscription.id
    assert data["resource_type"] == test_subscription.resource_type
    assert data["resource_id"] == test_subscription.resource_id
    assert data["plan_name"] == test_subscription.plan_name

  def test_get_subscription_not_found(self, client, mock_admin_auth):
    """Test getting a non-existent subscription."""
    response = client.get(
      "/admin/v1/subscriptions/bsub_nonexistent",
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 404
    assert "not found" in response.json()["detail"].lower()

  def test_get_subscription_unauthorized(self, client, test_subscription):
    """Test getting subscription without authentication."""
    response = client.get(f"/admin/v1/subscriptions/{test_subscription.id}")
    assert response.status_code == 401


class TestCreateSubscription:
  """Tests for creating subscriptions endpoint."""

  def test_create_subscription_success(
    self, client, db_session, test_user, test_org, test_graph, mock_admin_auth
  ):
    """Test successfully creating a subscription."""
    unique_graph_id = f"kg_{str(uuid.uuid4())[:8]}"
    graph = Graph(
      graph_id=unique_graph_id,
      graph_name="New Graph",
      graph_type="entity",
    )
    db_session.add(graph)
    db_session.commit()

    payload = {
      "resource_type": "graph",
      "resource_id": unique_graph_id,
      "org_id": test_org.id,
      "plan_name": "ladybug-standard",
      "billing_interval": "monthly",
    }

    response = client.post(
      "/admin/v1/subscriptions",
      json=payload,
      headers={"Authorization": "Bearer test-admin-key"},
    )

    if response.status_code != 201:
      print(f"Error response: {response.json()}")

    assert response.status_code == 201
    data = response.json()
    assert data["id"].startswith("bsub_")
    assert data["resource_type"] == "graph"
    assert data["resource_id"] == unique_graph_id
    assert data["plan_name"] == "ladybug-standard"
    assert data["status"] == SubscriptionStatus.ACTIVE.value

  def test_create_subscription_org_not_found(self, client, test_graph, mock_admin_auth):
    """Test creating subscription for non-existent organization."""
    payload = {
      "resource_type": "graph",
      "resource_id": test_graph.graph_id,
      "org_id": "org_nonexistent",
      "plan_name": "ladybug-standard",
    }

    response = client.post(
      "/admin/v1/subscriptions",
      json=payload,
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 404
    assert "Organization" in response.json()["detail"]

  def test_create_subscription_graph_not_found(self, client, test_org, mock_admin_auth):
    """Test creating subscription for non-existent graph."""
    payload = {
      "resource_type": "graph",
      "resource_id": "kg_nonexistent",
      "org_id": test_org.id,
      "plan_name": "ladybug-standard",
    }

    response = client.post(
      "/admin/v1/subscriptions",
      json=payload,
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 404
    assert "Graph" in response.json()["detail"]

  def test_create_subscription_already_exists(
    self, client, test_subscription, test_org, test_graph, mock_admin_auth
  ):
    """Test creating subscription when one already exists."""
    payload = {
      "resource_type": "graph",
      "resource_id": test_graph.graph_id,
      "org_id": test_org.id,
      "plan_name": "ladybug-standard",
    }

    response = client.post(
      "/admin/v1/subscriptions",
      json=payload,
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 400
    assert "already exists" in response.json()["detail"].lower()

  def test_create_subscription_invalid_plan(
    self, client, db_session, test_org, mock_admin_auth
  ):
    """Test creating subscription with invalid plan name."""
    unique_graph_id = f"kg_{str(uuid.uuid4())[:8]}"
    graph = Graph(
      graph_id=unique_graph_id,
      graph_name="New Graph",
      graph_type="entity",
    )
    db_session.add(graph)
    db_session.commit()

    payload = {
      "resource_type": "graph",
      "resource_id": unique_graph_id,
      "org_id": test_org.id,
      "plan_name": "invalid_plan",
    }

    response = client.post(
      "/admin/v1/subscriptions",
      json=payload,
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 400
    assert "Invalid plan name" in response.json()["detail"]

  def test_create_subscription_creates_audit_log(
    self, client, db_session, test_user, test_org, mock_admin_auth
  ):
    """Test that creating subscription creates an audit log entry."""
    unique_graph_id = f"kg_{str(uuid.uuid4())[:8]}"
    Graph.create(
      graph_id=unique_graph_id,
      graph_name="New Graph",
      graph_type="entity",
      org_id=test_org.id,
      session=db_session,
      graph_tier=GraphTier.LADYBUG_STANDARD,
    )

    payload = {
      "resource_type": "graph",
      "resource_id": unique_graph_id,
      "org_id": test_org.id,
      "plan_name": "ladybug-standard",
    }

    response = client.post(
      "/admin/v1/subscriptions",
      json=payload,
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 201
    subscription_id = response.json()["id"]

    audit_logs = (
      db_session.query(BillingAuditLog)
      .filter(BillingAuditLog.subscription_id == subscription_id)
      .all()
    )

    assert len(audit_logs) > 0
    assert any(log.event_type == "subscription.created" for log in audit_logs)

  def test_create_subscription_unauthorized(self, client, test_org, test_graph):
    """Test creating subscription without authentication."""
    payload = {
      "resource_type": "graph",
      "resource_id": test_graph.graph_id,
      "org_id": test_org.id,
      "plan_name": "ladybug-standard",
    }

    response = client.post("/admin/v1/subscriptions", json=payload)
    assert response.status_code == 401


class TestUpdateSubscription:
  """Tests for updating subscriptions endpoint."""

  def test_update_subscription_status_to_active(
    self, client, db_session, test_subscription, mock_admin_auth
  ):
    """Test updating subscription status to active."""
    payload = {"status": "active"}

    response = client.patch(
      f"/admin/v1/subscriptions/{test_subscription.id}",
      json=payload,
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    assert data["status"] == SubscriptionStatus.ACTIVE.value

  def test_reactivation_lifts_the_graph_suspension(
    self, client, db_session, test_subscription, test_graph, mock_admin_auth
  ):
    from robosystems.models.core.graph import GraphStatus

    test_subscription.cancel(db_session, immediate=True)
    test_graph.transition_status(GraphStatus.SUSPENDED, db_session)

    response = client.patch(
      f"/admin/v1/subscriptions/{test_subscription.id}",
      json={"status": "active"},
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    db_session.expire_all()
    assert db_session.get(Graph, test_graph.graph_id).status == GraphStatus.ACTIVE.value

  def test_update_subscription_status_to_paused(
    self, client, db_session, test_subscription, mock_admin_auth
  ):
    """Test updating subscription status to paused."""
    test_subscription.activate(db_session)

    payload = {"status": "paused"}

    response = client.patch(
      f"/admin/v1/subscriptions/{test_subscription.id}",
      json=payload,
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    assert data["status"] == SubscriptionStatus.PAUSED.value

  def test_update_subscription_status_to_canceled(
    self, client, db_session, test_subscription, mock_admin_auth
  ):
    """Test updating subscription status to canceled."""
    test_subscription.activate(db_session)

    payload = {"status": "canceled"}

    response = client.patch(
      f"/admin/v1/subscriptions/{test_subscription.id}",
      json=payload,
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    assert data["status"] == SubscriptionStatus.CANCELED.value

  def test_update_subscription_plan_name(
    self, client, db_session, test_subscription, mock_admin_auth
  ):
    """Test updating subscription plan name."""
    payload = {"plan_name": "ladybug-large"}

    response = client.patch(
      f"/admin/v1/subscriptions/{test_subscription.id}",
      json=payload,
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    assert data["plan_name"] == "ladybug-large"

  def test_update_subscription_base_price(
    self, client, db_session, test_subscription, mock_admin_auth
  ):
    """Test updating subscription base price."""
    payload = {"base_price_cents": 4999}

    response = client.patch(
      f"/admin/v1/subscriptions/{test_subscription.id}",
      json=payload,
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    assert data["base_price_cents"] == 4999

  def test_update_subscription_invalid_plan(
    self, client, test_subscription, mock_admin_auth
  ):
    """Test updating subscription with invalid plan name."""
    payload = {"plan_name": "invalid_plan"}

    response = client.patch(
      f"/admin/v1/subscriptions/{test_subscription.id}",
      json=payload,
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 400
    assert "Invalid plan name" in response.json()["detail"]

  def test_update_subscription_not_found(self, client, mock_admin_auth):
    """Test updating non-existent subscription."""
    payload = {"plan_name": "ladybug-large"}

    response = client.patch(
      "/admin/v1/subscriptions/bsub_nonexistent",
      json=payload,
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 404

  def test_update_subscription_creates_audit_log(
    self, client, db_session, test_subscription, mock_admin_auth
  ):
    """Test that updating subscription creates audit log."""
    payload = {"plan_name": "ladybug-large"}

    response = client.patch(
      f"/admin/v1/subscriptions/{test_subscription.id}",
      json=payload,
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200

    audit_logs = (
      db_session.query(BillingAuditLog)
      .filter(
        BillingAuditLog.subscription_id == test_subscription.id,
        BillingAuditLog.event_type == "subscription.updated",
      )
      .all()
    )

    assert len(audit_logs) > 0

  def test_update_subscription_unauthorized(self, client, test_subscription):
    """Test updating subscription without authentication."""
    payload = {"plan_name": "ladybug-large"}

    response = client.patch(
      f"/admin/v1/subscriptions/{test_subscription.id}", json=payload
    )
    assert response.status_code == 401


class TestGetSubscriptionAuditLog:
  """Tests for getting subscription audit log endpoint."""

  def test_get_audit_log_success(
    self, client, db_session, test_subscription, test_org, mock_admin_auth
  ):
    """Test successfully getting audit log."""
    BillingAuditLog.log_event(
      session=db_session,
      event_type="subscription.created",
      org_id=test_org.id,
      subscription_id=test_subscription.id,
      description="Test audit log",
    )

    response = client.get(
      f"/admin/v1/subscriptions/{test_subscription.id}/audit",
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    assert isinstance(data, list)
    assert len(data) > 0
    assert data[0]["event_type"] == "subscription.created"

  def test_get_audit_log_with_event_type_filter(
    self, client, db_session, test_subscription, test_org, mock_admin_auth
  ):
    """Test getting audit log filtered by event type."""
    BillingAuditLog.log_event(
      session=db_session,
      event_type="subscription.created",
      org_id=test_org.id,
      subscription_id=test_subscription.id,
      description="Created",
    )
    BillingAuditLog.log_event(
      session=db_session,
      event_type="subscription.updated",
      org_id=test_org.id,
      subscription_id=test_subscription.id,
      description="Updated",
    )

    response = client.get(
      f"/admin/v1/subscriptions/{test_subscription.id}/audit?event_type=subscription.created",
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    assert all(log["event_type"] == "subscription.created" for log in data)

  def test_get_audit_log_subscription_not_found(self, client, mock_admin_auth):
    """Test getting audit log for non-existent subscription."""
    response = client.get(
      "/admin/v1/subscriptions/bsub_nonexistent/audit",
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 404

  def test_get_audit_log_unauthorized(self, client, test_subscription):
    """Test getting audit log without authentication."""
    response = client.get(f"/admin/v1/subscriptions/{test_subscription.id}/audit")
    assert response.status_code == 401


class TestListOrgs:
  """Tests for listing organizations endpoint."""

  def test_list_orgs_success(
    self, client, db_session, test_customer, test_org, mock_admin_auth
  ):
    """Test successfully listing organizations."""
    response = client.get(
      "/admin/v1/orgs",
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    assert isinstance(data, list)
    assert len(data) >= 1

    org_ids = [org["org_id"] for org in data]
    assert test_org.id in org_ids

  def test_list_orgs_pagination(self, client, db_session, mock_admin_auth):
    """Test org list pagination."""
    for i in range(5):
      unique_id = str(uuid.uuid4())[:8]
      user = User(
        id=f"user_{unique_id}",
        email=f"user{i}+{unique_id}@example.com",
        name=f"User {i}",
        password_hash="test_hash",
      )
      db_session.add(user)
      db_session.commit()

      org = Org.create(
        name=f"Test Org {i}",
        org_type=OrgType.PERSONAL,
        session=db_session,
      )
      OrgUser.create(
        org_id=org.id,
        user_id=user.id,
        role="OWNER",
        session=db_session,
      )
      BillingCustomer.get_or_create(org_id=org.id, session=db_session)

    response = client.get(
      "/admin/v1/orgs?limit=2&offset=0",
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    assert len(data) == 2

  def test_list_orgs_unauthorized(self, client):
    """Test listing orgs without authentication."""
    response = client.get("/admin/v1/orgs")
    assert response.status_code == 401


class TestUpdateOrg:
  """Tests for updating organization billing endpoint."""

  def test_update_org_enable_invoice_billing(
    self, client, db_session, test_customer, test_org, mock_admin_auth
  ):
    """Test enabling invoice billing for organization."""
    payload = {
      "invoice_billing_enabled": True,
      "billing_email": "billing@enterprise.com",
      "billing_contact_name": "Finance Team",
      "payment_terms": "net_60",
    }

    response = client.patch(
      f"/admin/v1/orgs/{test_org.id}",
      json=payload,
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    assert data["invoice_billing_enabled"] is True
    assert data["billing_email"] == "billing@enterprise.com"
    assert data["payment_terms"] == "net_60"

  def test_update_org_change_payment_terms(
    self, client, db_session, test_customer, test_org, mock_admin_auth
  ):
    """Test changing organization payment terms."""
    payload = {"payment_terms": "net_90"}

    response = client.patch(
      f"/admin/v1/orgs/{test_org.id}",
      json=payload,
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    assert data["payment_terms"] == "net_90"

  def test_update_org_creates_customer_if_not_exists(
    self, client, db_session, test_org, mock_admin_auth
  ):
    """Test that updating creates billing customer if doesn't exist."""
    db_session.query(BillingCustomer).filter(
      BillingCustomer.org_id == test_org.id
    ).delete()
    db_session.commit()

    payload = {"payment_terms": "net_30"}

    response = client.patch(
      f"/admin/v1/orgs/{test_org.id}",
      json=payload,
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200
    data = response.json()
    assert data["org_id"] == test_org.id
    assert data["payment_terms"] == "net_30"

  def test_update_org_creates_audit_log(
    self, client, db_session, test_customer, test_org, mock_admin_auth
  ):
    """Test that updating organization creates audit log."""
    payload = {"payment_terms": "net_60"}

    response = client.patch(
      f"/admin/v1/orgs/{test_org.id}",
      json=payload,
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 200

    audit_logs = (
      db_session.query(BillingAuditLog)
      .filter(
        BillingAuditLog.org_id == test_customer.org_id,
        BillingAuditLog.event_type == "customer.updated",
      )
      .all()
    )

    assert len(audit_logs) > 0

  def test_update_org_unauthorized(self, client, test_org):
    """Test updating org without authentication."""
    payload = {"payment_terms": "net_60"}

    response = client.patch(
      f"/admin/v1/orgs/{test_org.id}",
      json=payload,
    )
    assert response.status_code == 401


class TestMoveSubscriptionToInvoice:
  """Tests for moving a provider-billed subscription to invoice billing."""

  PROVIDER = "robosystems.operations.providers.payment_provider.get_payment_provider"

  @pytest.fixture
  def provider_billed(self, db_session, test_customer, test_subscription):
    from datetime import UTC, datetime, timedelta

    test_customer.invoice_billing_enabled = True
    stripe_id = f"sub_{uuid.uuid4().hex[:10]}"
    test_subscription.status = SubscriptionStatus.ACTIVE.value
    test_subscription.payment_provider = "stripe"
    test_subscription.stripe_subscription_id = stripe_id
    test_subscription.provider_subscription_id = stripe_id
    test_subscription.current_period_start = datetime.now(UTC) - timedelta(days=10)
    test_subscription.current_period_end = datetime.now(UTC) + timedelta(days=20)
    db_session.commit()
    return test_subscription, stripe_id

  def test_dry_run_is_the_default_and_changes_nothing(
    self, client, db_session, provider_billed, mock_admin_auth
  ):
    subscription, stripe_id = provider_billed
    with patch(self.PROVIDER) as get_provider:
      response = client.post(
        f"/admin/v1/subscriptions/{subscription.id}/move-to-invoice",
        headers={"Authorization": "Bearer test-admin-key"},
      )

    assert response.status_code == 200
    body = response.json()
    assert body["applied"] is False
    assert body["provider_subscription_id"] == stripe_id
    get_provider.assert_not_called()
    db_session.expire_all()
    assert subscription.stripe_subscription_id == stripe_id

  def test_apply_moves_the_subscription(
    self, client, db_session, provider_billed, mock_admin_auth
  ):
    subscription, stripe_id = provider_billed
    with patch(self.PROVIDER) as get_provider:
      response = client.post(
        f"/admin/v1/subscriptions/{subscription.id}/move-to-invoice",
        params={"dry_run": "false"},
        headers={"Authorization": "Bearer test-admin-key"},
      )

    assert response.status_code == 200
    assert response.json()["applied"] is True
    get_provider.return_value.cancel_subscription.assert_called_once_with(stripe_id)
    db_session.expire_all()
    assert subscription.stripe_subscription_id is None
    assert subscription.payment_provider == "invoice"
    assert subscription.status == SubscriptionStatus.ACTIVE.value

  def test_a_refused_move_answers_409(
    self, client, db_session, test_customer, provider_billed, mock_admin_auth
  ):
    subscription, _ = provider_billed
    test_customer.invoice_billing_enabled = False
    db_session.commit()

    response = client.post(
      f"/admin/v1/subscriptions/{subscription.id}/move-to-invoice",
      params={"dry_run": "false"},
      headers={"Authorization": "Bearer test-admin-key"},
    )

    assert response.status_code == 409
    assert "invoice billing" in response.json()["detail"]

  def test_a_failed_provider_cancel_answers_502(
    self, client, db_session, provider_billed, mock_admin_auth
  ):
    subscription, stripe_id = provider_billed
    with patch(self.PROVIDER) as get_provider:
      get_provider.return_value.cancel_subscription.side_effect = RuntimeError("down")
      response = client.post(
        f"/admin/v1/subscriptions/{subscription.id}/move-to-invoice",
        params={"dry_run": "false"},
        headers={"Authorization": "Bearer test-admin-key"},
      )

    assert response.status_code == 502
    db_session.expire_all()
    assert subscription.stripe_subscription_id == stripe_id

  def test_an_unknown_subscription_answers_404(self, client, mock_admin_auth):
    response = client.post(
      "/admin/v1/subscriptions/bsub_missing/move-to-invoice",
      headers={"Authorization": "Bearer test-admin-key"},
    )
    assert response.status_code == 404
