"""A removed member who created an org graph can still be deleted.

The org keeps the graph; its credit pool, connections and documents, which name
the creator, pass to the org's owner. Runs against the real platform test database.
"""

import uuid
from decimal import Decimal

import pytest

from robosystems.models.core import (
  Connection,
  Document,
  GraphCredits,
  GraphStatus,
  OrgUser,
  User,
)
from robosystems.operations.admin.user_deletion import (
  UserDeletionBlocked,
  execute_user_deletion,
  plan_user_deletion,
)

pytestmark = pytest.mark.integration


def _departed_creator(test_db, sample_graph) -> tuple[User, GraphCredits]:
  """A former member, no longer in any org, still named on the org graph's pool."""
  user = User(
    id=f"departed-{uuid.uuid4().hex[:8]}",
    email=f"departed+{uuid.uuid4().hex[:8]}@example.com",
    name="Departed Admin",
  )
  test_db.add(user)
  test_db.flush()
  pool = GraphCredits.create_for_graph(
    graph_id=sample_graph.graph_id,
    user_id=user.id,
    billing_admin_id=user.id,
    monthly_allocation=Decimal("100"),
    session=test_db,
  )
  test_db.commit()
  return user, pool


def test_the_pool_passes_to_the_org_owner(test_db, sample_graph, test_user):
  departed, pool = _departed_creator(test_db, sample_graph)

  plan = plan_user_deletion(departed.id, test_db)
  assert plan.can_delete, [b.code for b in plan.blockers]

  execute_user_deletion(departed.id, test_db)
  test_db.refresh(pool)
  assert pool.user_id == test_user.id
  assert pool.billing_admin_id == test_user.id


def _left_on_the_graph(test_db, graph) -> tuple[User, Connection, Document]:
  """A former member whose connection and document are still on the org's graph."""
  user = User(
    id=f"departed-{uuid.uuid4().hex[:8]}",
    email=f"departed+{uuid.uuid4().hex[:8]}@example.com",
    name="Departed Member",
  )
  test_db.add(user)
  test_db.flush()
  connection = Connection(
    graph_id=graph.graph_id, user_id=user.id, provider="quickbooks"
  )
  document = Document(
    graph_id=graph.graph_id, user_id=user.id, title="Lease", content="Terms"
  )
  test_db.add_all([connection, document])
  test_db.commit()
  return user, connection, document


def test_a_live_graph_keeps_its_connections_and_documents(
  test_db, sample_graph, test_user
):
  departed, connection, document = _left_on_the_graph(test_db, sample_graph)

  plan = plan_user_deletion(departed.id, test_db)
  assert plan.can_delete, [b.code for b in plan.blockers]
  assert plan.removals["connections"] == 0
  assert plan.removals["documents"] == 0

  execute_user_deletion(departed.id, test_db)
  test_db.expire_all()
  assert test_db.get(User, departed.id) is None
  assert connection.user_id == test_user.id
  assert document.user_id == test_user.id


def test_a_live_graph_with_no_owner_blocks_the_deletion(
  test_db, sample_graph, test_user
):
  departed, connection, _ = _left_on_the_graph(test_db, sample_graph)
  test_db.query(OrgUser).filter_by(user_id=test_user.id).delete()
  test_db.commit()

  with pytest.raises(UserDeletionBlocked) as blocked:
    execute_user_deletion(departed.id, test_db)

  assert [b.code for b in blocked.value.blockers] == ["live_graph_records"]
  test_db.expire_all()
  assert connection.user_id == departed.id


def test_what_is_left_on_a_torn_down_graph_goes_with_the_account(test_db, sample_graph):
  departed, connection, document = _left_on_the_graph(test_db, sample_graph)
  connection_id, document_id = connection.id, document.id
  sample_graph.status = GraphStatus.DEPROVISIONED.value
  test_db.commit()

  plan = execute_user_deletion(departed.id, test_db)

  assert plan.removals["connections"] == 1
  assert plan.removals["documents"] == 1
  test_db.expunge_all()
  assert test_db.get(Connection, connection_id) is None
  assert test_db.get(Document, document_id) is None
