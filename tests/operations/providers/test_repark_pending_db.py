"""A second connect request for a sign-in that was started and left.

Runs the real create path's rewrite against the platform test database: what
the sign-in completes is read back off the row and its sealed credentials.
"""

from __future__ import annotations

from datetime import date
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from cryptography.fernet import Fernet
from fastapi import HTTPException
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import sessionmaker

from robosystems.models.api.graphs.connections import (
  MercuryConnectionConfig,
  NetSuiteConnectionConfig,
  PlaidConnectionConfig,
)
from robosystems.models.core import Connection, ConnectionCredentials
from robosystems.operations.providers.mercury_provider import (
  _sync_config as mercury_config,
)
from robosystems.operations.providers.mercury_provider import (
  repark_mercury_connection,
)
from robosystems.operations.providers.netsuite_provider import (
  complete_netsuite_sign_in,
  repark_netsuite_connection,
)
from robosystems.operations.providers.plaid_provider import _sync_config as plaid_config
from robosystems.operations.providers.plaid_provider import (
  complete_plaid_link,
  repark_plaid_connection,
)

pytestmark = pytest.mark.integration

PARENT = "ent_parent"
FEEDS = pytest.mark.parametrize(
  ("provider", "config", "parked", "repark"),
  [
    ("plaid", PlaidConnectionConfig, plaid_config, repark_plaid_connection),
    ("mercury", MercuryConnectionConfig, mercury_config, repark_mercury_connection),
  ],
  ids=["plaid", "mercury"],
)


@pytest.fixture(autouse=True)
def _outside():
  """The tenant ledger and the token cache are not under test."""
  key = Fernet.generate_key()
  with (
    patch.object(
      ConnectionCredentials, "_get_encryption_key", staticmethod(lambda: key)
    ),
    patch(
      "robosystems.operations.connection_service.group_parent_reader",
      return_value=lambda: PARENT,
    ),
    patch(
      "robosystems.operations.providers.plaid_provider.forget_link_token"
    ) as forget,
  ):
    yield forget


def _pending(
  test_db, graph, user, provider, credentials, *, entity_id=PARENT, status=None
):
  row = Connection.create(
    graph_id=graph.graph_id,
    user_id=user.id,
    provider=provider,
    session=test_db,
    status=status or "pending_oauth",
    entity_id=entity_id,
  )
  ConnectionCredentials.create(
    connection_id=row.id,
    provider=provider,
    user_id=user.id,
    credentials=credentials,
    session=test_db,
  )
  return row


def _stored(test_db, connection_id):
  test_db.expire_all()
  row = Connection.get_by_id(connection_id, test_db)
  cred = ConnectionCredentials.get_by_connection_id(connection_id, test_db)
  return row, cred.get_credentials()


@FEEDS
def test_the_newer_company_and_window_replace_the_parked_ones(
  test_db, sample_graph, test_user, provider, config, parked, repark
):
  first = config(since_date=date(2025, 1, 1), entity_id="ent_a")
  row = _pending(
    test_db,
    sample_graph,
    test_user,
    provider,
    {"sync_config": parked(first)},
    entity_id="ent_a",
  )

  answered = repark(
    row.id, config(since_date=date(2026, 6, 1), entity_id="ent_b"), test_db
  )

  row, stored = _stored(test_db, row.id)
  assert answered["entity_id"] == row.entity_id == "ent_b"
  assert stored["sync_config"]["entity_id"] == "ent_b"
  assert stored["sync_config"]["since_date"] == "2026-06-01"


@FEEDS
def test_choosing_the_group_parent_leaves_the_subsidiary(
  test_db, sample_graph, test_user, provider, config, parked, repark
):
  first = config(entity_id="ent_a")
  row = _pending(
    test_db,
    sample_graph,
    test_user,
    provider,
    {"sync_config": parked(first)},
    entity_id="ent_a",
  )

  repark(row.id, config(entity_id=None), test_db)

  row, stored = _stored(test_db, row.id)
  assert row.entity_id == PARENT
  assert stored["sync_config"]["entity_id"] is None


@FEEDS
def test_what_the_request_leaves_out_stays(
  test_db, sample_graph, test_user, provider, config, parked, repark
):
  first = config(since_date=date(2025, 1, 1), entity_id="ent_a")
  row = _pending(
    test_db,
    sample_graph,
    test_user,
    provider,
    {"sync_config": parked(first)},
    entity_id="ent_a",
  )

  repark(row.id, config(since_date=date(2026, 6, 1)), test_db)
  assert repark(row.id, config(), test_db) is None
  assert repark(row.id, None, test_db) is None

  row, stored = _stored(test_db, row.id)
  assert row.entity_id == "ent_a"
  assert stored["sync_config"]["entity_id"] == "ent_a"
  assert stored["sync_config"]["since_date"] == "2026-06-01"


@FEEDS
@pytest.mark.parametrize(
  ("status", "grant"),
  [("connected", {}), ("pending_oauth", {"access_token": "granted"})],
  ids=["connected", "grant-stored"],
)
def test_a_sign_in_that_completed_meanwhile_is_left_alone(
  test_db, sample_graph, test_user, provider, config, parked, repark, status, grant
):
  first = config(entity_id="ent_a")
  bundle = {"sync_config": parked(first), **grant}
  row = _pending(
    test_db,
    sample_graph,
    test_user,
    provider,
    bundle,
    entity_id="ent_a",
    status=status,
  )

  assert repark(row.id, config(entity_id="ent_b"), test_db) is None

  row, stored = _stored(test_db, row.id)
  assert row.entity_id == "ent_a"
  assert stored == bundle


def test_a_new_window_drops_the_link_token_minted_for_the_old_one(
  test_db, sample_graph, test_user, _outside
):
  first = PlaidConnectionConfig(since_date=date(2025, 1, 1))
  row = _pending(
    test_db, sample_graph, test_user, "plaid", {"sync_config": plaid_config(first)}
  )
  repark_plaid_connection(row.id, first, test_db)
  _outside.assert_not_called()
  repark_plaid_connection(
    row.id, PlaidConnectionConfig(since_date=date(2026, 6, 1)), test_db
  )
  _outside.assert_called_once_with(row.id)


def test_a_corrected_netsuite_form_replaces_the_whole_request(
  test_db, sample_graph, test_user
):
  row = _pending(
    test_db,
    sample_graph,
    test_user,
    "netsuite",
    {
      "credential_source": "oauth",
      "client_id": "mistyped",
      "sync_config": {"subsidiary_id": "2", "accounting_book_id": "7"},
    },
  )
  row.realm_id = "111"
  test_db.commit()

  repark_netsuite_connection(
    row.id,
    NetSuiteConnectionConfig(client_id="corrected", subsidiary_id="3"),
    test_db,
  )

  row, stored = _stored(test_db, row.id)
  assert stored["client_id"] == "corrected"
  assert stored["sync_config"]["subsidiary_id"] == "3"
  assert stored["sync_config"]["accounting_book_id"] == ""
  assert row.realm_id is None
  assert row.entity_id == PARENT


@pytest.mark.asyncio
async def test_a_company_corrected_while_plaid_answers_is_the_one_stored(
  test_db, sample_graph, test_user
):
  """The callback reads the bundle, asks Plaid, then stores: the feed books to
  the bundle's company, which must be the one the connection names."""
  first = PlaidConnectionConfig(entity_id="ent_a")
  row = _pending(
    test_db,
    sample_graph,
    test_user,
    "plaid",
    {"auth_mode": "link", "sync_config": plaid_config(first)},
    entity_id="ent_a",
  )
  connection_id = row.id
  client = MagicMock()

  def exchange(_token):
    with sessionmaker(bind=test_db.get_bind())() as other:
      repark_plaid_connection(
        connection_id, PlaidConnectionConfig(entity_id="ent_b"), other
      )
    return {"access_token": "granted", "item_id": "item"}

  client.exchange_public_token.side_effect = exchange
  client.get_accounts.return_value = {
    "item": {"item_id": "item", "institution_name": "Bank"},
    "accounts": [],
  }
  module = "robosystems.operations.providers.plaid_provider"
  with (
    patch(f"{module}.plaid_client", return_value=client),
    patch(f"{module}.record_bank_feed_consent"),
    patch(f"{module}.dispatch_first_sync", AsyncMock(return_value="task")),
  ):
    await complete_plaid_link(
      graph_id=sample_graph.graph_id,
      connection={"metadata": {}},
      connection_id=connection_id,
      public_token="public",
      user_id=test_user.id,
      db=test_db,
    )

  row, stored = _stored(test_db, connection_id)
  assert row.status == "connected"
  assert stored["access_token"] == "granted"
  assert row.entity_id == stored["sync_config"]["entity_id"] == "ent_b"


def test_a_grant_cannot_land_inside_the_rewrite(test_db, sample_graph, test_user):
  """While the rewrite is under way the credentials are held, so a callback
  waits and merges into what the rewrite left."""
  row = _pending(
    test_db,
    sample_graph,
    test_user,
    "mercury",
    {"sync_config": mercury_config(MercuryConnectionConfig(entity_id="ent_a"))},
    entity_id="ent_a",
  )
  connection_id = row.id
  held = []

  def reader(_graph_id):
    with sessionmaker(bind=test_db.get_bind())() as other:
      other.execute(text("SET LOCAL lock_timeout = '200ms'"))
      with pytest.raises(OperationalError):
        ConnectionCredentials.get_by_connection_id(connection_id, other, lock=True)
      other.rollback()
      held.append(True)
    return lambda: PARENT

  with patch("robosystems.operations.connection_service.group_parent_reader", reader):
    repark_mercury_connection(
      connection_id, MercuryConnectionConfig(entity_id="ent_b"), test_db
    )
  assert held


@pytest.mark.asyncio
@pytest.mark.parametrize("named_first", ["111", None])
async def test_a_grant_for_an_account_since_corrected_is_not_stored(
  test_db, sample_graph, test_user, named_first
):
  """Stored anyway, one account's grant would sit beside the other's
  subsidiary."""
  row = _pending(
    test_db,
    sample_graph,
    test_user,
    "netsuite",
    {"credential_source": "oauth", "client_id": "client", "sync_config": {}},
  )
  row.realm_id = named_first
  test_db.commit()
  connection_id = row.id

  def exchange(*_args, **_kwargs):
    with sessionmaker(bind=test_db.get_bind())() as other:
      repark_netsuite_connection(
        connection_id,
        NetSuiteConnectionConfig(
          account_id="222", subsidiary_id="9", client_id="client"
        ),
        other,
      )
    return MagicMock()

  module = "robosystems.operations.providers.netsuite_provider"
  with (
    patch(f"{module}.exchange_code", side_effect=exchange),
    patch(f"{module}.probe_grant", return_value="Example"),
    patch(f"{module}.revoke_grant") as revoke,
    patch("robosystems.operations.connection_service.assert_same_company"),
    pytest.raises(HTTPException) as caught,
  ):
    await complete_netsuite_sign_in(
      graph_id=sample_graph.graph_id,
      connection={
        "status": "pending_oauth",
        "credentials": {"credential_source": "oauth", "client_id": "client"},
        "metadata": {"realm_id": named_first},
      },
      connection_id=connection_id,
      code="code",
      redirect_uri="https://app/callback",
      code_verifier="verifier",
      company="111",
      user_id=test_user.id,
      db=test_db,
    )

  assert caught.value.status_code == 409
  revoke.assert_called_once()
  row, stored = _stored(test_db, connection_id)
  assert (row.status, row.realm_id) == ("pending_oauth", "222")
  assert stored["sync_config"]["subsidiary_id"] == "9"
