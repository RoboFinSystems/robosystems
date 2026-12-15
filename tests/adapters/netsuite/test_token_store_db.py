"""A signed-in connection's grant on its credentials row, against Postgres:
rotated refresh tokens are saved, a run that waited for the row lock uses
the token another run just minted instead of spending the dead one, and a
grant only a new sign-in can fix marks the connection."""

from __future__ import annotations

import os
import threading
import time
import uuid
from collections.abc import Iterator
from unittest.mock import patch

import pytest
from cryptography.fernet import Fernet
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from robosystems.adapters.netsuite.client import NetSuiteAuthError
from robosystems.adapters.netsuite.client.authcode import (
  AuthCodeCredentials,
  AuthCodeGrant,
)
from robosystems.adapters.netsuite.credentials import (
  credential_source_for,
  grant_fields,
)
from robosystems.adapters.netsuite.token_store import ConnectionTokenStore
from robosystems.models.core import ConnectionCredentials
from tests.adapters.netsuite.conftest import ACCOUNT_ID
from tests.adapters.netsuite.fake_netsuite import FakeNetSuite, PublicClient

pytestmark = pytest.mark.unit

CLIENT_ID = "public-client-fake"
REDIRECT = "https://app.example.test/cb"
REAUTH = (
  "robosystems.operations.connection_service.ConnectionService."
  "mark_connection_needs_reauth_sync"
)


@pytest.fixture()
def factory(monkeypatch: pytest.MonkeyPatch) -> Iterator[sessionmaker]:
  url = os.environ.get("TEST_DATABASE_URL")
  if not url:
    pytest.skip("TEST_DATABASE_URL not configured")
  # The suite's key is not a Fernet key; these rows are really encrypted.
  monkeypatch.setattr(
    "robosystems.models.core.connection.connection_credentials.env."
    "CONNECTION_CREDENTIALS_KEY",
    Fernet.generate_key().decode(),
  )
  engine = create_engine(url)
  factory = sessionmaker(bind=engine)
  with patch("robosystems.database.SessionFactory", factory):
    yield factory
  engine.dispose()


@pytest.fixture()
def fake() -> FakeNetSuite:
  return FakeNetSuite(ACCOUNT_ID, public_client=PublicClient(CLIENT_ID, REDIRECT))


def _grant(fake: FakeNetSuite, *, expires_at: float) -> AuthCodeGrant:
  """A grant the fake has issued, as if the user had just signed in."""
  response = fake._issue_pair()
  body = response.json()
  return AuthCodeGrant(
    CLIENT_ID, body["access_token"], body["refresh_token"], expires_at
  )


@pytest.fixture()
def connection_id(factory: sessionmaker, fake: FakeNetSuite) -> Iterator[str]:
  connection_id = f"conn_ns_{uuid.uuid4().hex[:10]}"
  grant = _grant(fake, expires_at=time.time() + 3600)
  with factory() as session:
    ConnectionCredentials.create(
      connection_id=connection_id,
      provider="netsuite",
      user_id="user_1",
      credentials={"sync_config": {"subsidiary_id": "2"}, **grant_fields(grant)},
      session=session,
    )
  yield connection_id
  with factory() as session:
    session.query(ConnectionCredentials).filter(
      ConnectionCredentials.connection_id == connection_id
    ).delete()
    session.commit()


def _stored(factory: sessionmaker, connection_id: str) -> dict:
  with factory() as session:
    cred = ConnectionCredentials.get_by_connection_id(connection_id, session)
    assert cred is not None
    return cred.get_credentials()


def _refresher(fake: FakeNetSuite):
  from robosystems.adapters.netsuite.client.authcode import refresh_grant

  def refresh(grant: AuthCodeGrant) -> AuthCodeGrant:
    return refresh_grant(ACCOUNT_ID, grant, http=fake.client())

  return refresh


class TestConnectionTokenStore:
  def test_load_reads_the_grant(self, factory, connection_id, fake):
    grant = ConnectionTokenStore(connection_id).load()
    assert grant.client_id == CLIENT_ID
    assert grant.refresh_token in fake.live_refresh_tokens

  def test_rotation_is_saved_with_the_rest_of_the_bundle(
    self, factory, connection_id, fake
  ):
    store = ConnectionTokenStore(connection_id)
    before = store.load()
    fresh = store.rotate(before.access_token, _refresher(fake))
    stored = _stored(factory, connection_id)
    assert stored["refresh_token"] == fresh.refresh_token != before.refresh_token
    assert stored["access_token"] == fresh.access_token
    assert stored["sync_config"] == {"subsidiary_id": "2"}
    assert stored["credential_source"] == "oauth"

  def test_a_stale_holder_adopts_the_token_another_run_minted(
    self, factory, connection_id, fake
  ):
    first, second = (
      ConnectionTokenStore(connection_id),
      ConnectionTokenStore(connection_id),
    )
    held = first.load()
    minted = second.rotate(held.access_token, _refresher(fake))
    calls = len(fake.calls("/services/rest/auth/oauth2/v1/token"))

    adopted = first.rotate(held.access_token, _refresher(fake))

    assert adopted.access_token == minted.access_token
    assert len(fake.calls("/services/rest/auth/oauth2/v1/token")) == calls

  def test_concurrent_refreshes_spend_the_refresh_token_once(
    self, factory, connection_id, fake
  ):
    held = ConnectionTokenStore(connection_id).load()
    inside = threading.Event()
    release = threading.Event()
    refresh = _refresher(fake)

    def slow_refresh(grant: AuthCodeGrant) -> AuthCodeGrant:
      inside.set()
      assert release.wait(10)
      return refresh(grant)

    results: dict[str, AuthCodeGrant] = {}
    errors: list[BaseException] = []

    def run(name, refresher):
      try:
        results[name] = ConnectionTokenStore(connection_id).rotate(
          held.access_token, refresher
        )
      except BaseException as exc:  # surfaced below
        errors.append(exc)

    first = threading.Thread(target=run, args=("first", slow_refresh))
    first.start()
    assert inside.wait(10)
    # The second run blocks on the row lock while the first is refreshing.
    second = threading.Thread(target=run, args=("second", refresh))
    second.start()
    time.sleep(0.3)
    assert second.is_alive()
    release.set()
    first.join(10)
    second.join(10)

    assert errors == []
    assert results["first"].access_token == results["second"].access_token
    refreshes = [
      r
      for r in fake.calls("/services/rest/auth/oauth2/v1/token")
      if b"refresh_token" in r.content
    ]
    assert len(refreshes) == 1
    assert _stored(factory, connection_id)["refresh_token"] in fake.live_refresh_tokens

  def test_a_dead_refresh_token_marks_the_connection(
    self, factory, connection_id, fake
  ):
    fake.expire_refresh_tokens()
    store = ConnectionTokenStore(connection_id)
    with patch(REAUTH) as mark:
      with pytest.raises(NetSuiteAuthError) as caught:
        store.rotate(store.load().access_token, _refresher(fake))
    assert caught.value.recoverable is False
    mark.assert_called_once_with(connection_id)

  def test_a_transient_failure_does_not(self, factory, connection_id, fake):
    import httpx

    fake.fail_next(
      "/services/rest/auth/oauth2/v1/token", raise_exc=httpx.ConnectError("down")
    )
    store = ConnectionTokenStore(connection_id)
    held = store.load()
    with patch(REAUTH) as mark:
      with pytest.raises(NetSuiteAuthError):
        store.rotate(held.access_token, _refresher(fake))
    mark.assert_not_called()
    assert _stored(factory, connection_id)["refresh_token"] == held.refresh_token

  def test_no_credentials_row_is_a_reconnect(self, factory):
    with pytest.raises(NetSuiteAuthError) as caught:
      ConnectionTokenStore("conn_missing").load()
    assert caught.value.recoverable is False

  def test_a_signed_in_connection_gets_the_row_backed_source(
    self, factory, connection_id
  ):
    stored = _stored(factory, connection_id)
    source = credential_source_for(ACCOUNT_ID, stored, connection_id=connection_id)
    assert isinstance(source, AuthCodeCredentials)
