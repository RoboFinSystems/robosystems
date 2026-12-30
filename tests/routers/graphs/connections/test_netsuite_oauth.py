"""NetSuite through the connection OAuth endpoints: a user signs
in with PKCE, the callback stores the grant, and the connection takes the
books. NetSuite itself is the fake account."""

from __future__ import annotations

import functools
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import parse_qsl, urlsplit

import httpx
import pytest
from fastapi import HTTPException

from robosystems.adapters.netsuite.client import NetSuiteClient, authcode
from robosystems.adapters.netsuite.client.authcode import (
  AuthCodeCredentials,
  MemoryTokenStore,
)
from robosystems.models.api.oauth import OAuthCallbackRequest, OAuthInitRequest
from robosystems.routers.graphs.connections.oauth import init_oauth, oauth_callback
from tests.adapters.netsuite.fake_netsuite import (
  FakeNetSuite,
  PublicClient,
  invalid_login,
)

OAUTH_MODULE = "robosystems.routers.graphs.connections.oauth"
PROVIDER_MODULE = "robosystems.operations.providers.netsuite_provider"
STATE_CLASS = "robosystems.operations.providers.oauth_handler.OAuthState"
HANDLER_CLASS = "robosystems.operations.providers.oauth_handler.OAuthHandler"

GRAPH_ID = "kg01234567890abcdef"
USER_ID = "usr_test123"
CONNECTION_ID = "conn_netsuite1"
ACCOUNT_ID = "1234567_SB1"
CLIENT_ID = "public-client-fake"
REDIRECT = "https://app.example.test/connections/netsuite-callback"
SUITEQL = "/services/rest/query/v1/suiteql"


def _user():
  user = MagicMock()
  user.id = USER_ID
  return user


def _stored(**extra) -> dict:
  return {
    "credential_source": "oauth",
    "client_id": CLIENT_ID,
    "sync_config": {"subsidiary_id": "", "accounting_book_id": ""},
    **extra,
  }


def _connection(
  status="pending_oauth", last_sync=None, stored=None, account=ACCOUNT_ID
) -> dict:
  return {
    "connection_id": CONNECTION_ID,
    "provider": "netsuite",
    "entity_id": GRAPH_ID,
    "status": status,
    "created_at": datetime.now(UTC),
    "updated_at": datetime.now(UTC),
    "metadata": {"realm_id": account, "last_sync": last_sync},
    "credentials": _stored() if stored is None else stored,
  }


@pytest.fixture
def fake() -> FakeNetSuite:
  fake = FakeNetSuite(ACCOUNT_ID, public_client=PublicClient(CLIENT_ID, REDIRECT))
  fake.suiteql_results["SELECT 1 AS ok FROM dual"] = [{"ok": 1}]
  return fake


@pytest.fixture(autouse=True)
def _gates_and_netsuite(fake: FakeNetSuite):
  """Bypass the graph gates; point every NetSuite call at the fake."""
  http = fake.client()

  def grant_client(account_id, store: MemoryTokenStore):
    credentials = AuthCodeCredentials(account_id, store=store, http=http)
    return NetSuiteClient(credentials, http=http, sleep=lambda _s: None)

  with (
    patch(f"{OAUTH_MODULE}.require_graph_write_role"),
    patch(f"{OAUTH_MODULE}.assert_provider_compatible"),
    patch(f"{HANDLER_CLASS}._validate_redirect_uri"),
    patch(
      f"{PROVIDER_MODULE}.exchange_code",
      functools.partial(authcode.exchange_code, http=http),
    ),
    patch(
      f"{PROVIDER_MODULE}.revoke_grant",
      functools.partial(authcode.revoke_grant, http=http),
    ),
    patch(f"{PROVIDER_MODULE}._open_grant_client", side_effect=grant_client),
  ):
    yield


class _StateStore:
  """OAuthState in memory: what init records, the callback gets back."""

  def __init__(self) -> None:
    self.saved: dict[str, dict] = {}

  def create(self, connection_id, user_id, redirect_uri, ttl_seconds=600, extra=None):
    state = f"state-{len(self.saved):040d}"
    self.saved[state] = {
      **(extra or {}),
      "connection_id": connection_id,
      "user_id": user_id,
      "redirect_uri": redirect_uri,
    }
    return state

  def validate(self, state):
    return self.saved.pop(state, None)


@pytest.fixture
def states():
  store = _StateStore()
  with (
    patch(f"{STATE_CLASS}.create", side_effect=store.create),
    patch(f"{STATE_CLASS}.validate", side_effect=store.validate),
  ):
    yield store


async def _init(connection: dict, redirect_uri: str | None = REDIRECT):
  with patch(
    f"{OAUTH_MODULE}.ConnectionService.get_connection",
    new_callable=AsyncMock,
    return_value=connection,
  ):
    return await init_oauth(
      graph_id=GRAPH_ID,
      request=OAuthInitRequest(connection_id=CONNECTION_ID, redirect_uri=redirect_uri),
      current_user=_user(),
      db=MagicMock(),
      _rate_limit=None,
    )


class _Callback:
  """The callback with the platform database mocked; records what it saved."""

  def __init__(self, connection: dict) -> None:
    self.connection = connection
    self.credentials = MagicMock()
    self.credentials.get_credentials.return_value = connection["credentials"]
    self.keeper = MagicMock()
    self.keeper.entity_id = None
    self.update = AsyncMock()
    self.sync = AsyncMock(return_value="run_1")

  async def __call__(self, code: str, state: str, company: str | None = ACCOUNT_ID):
    # The account the row names once NetSuite has answered: unchanged here.
    db = MagicMock()
    db.execute.return_value.scalar.return_value = self.connection["metadata"].get(
      "realm_id"
    )
    with (
      patch(
        f"{OAUTH_MODULE}.ConnectionService.get_connection",
        new_callable=AsyncMock,
        return_value=self.connection,
      ),
      patch(f"{PROVIDER_MODULE}.ConnectionService.update", self.update),
      patch(
        "robosystems.models.core.ConnectionCredentials.get_by_connection_id",
        return_value=self.credentials,
      ),
      patch(
        "robosystems.models.core.connection.connection.Connection.get_by_id",
        return_value=self.keeper,
      ),
      patch("robosystems.operations.connection_service.dispatch_first_sync", self.sync),
    ):
      return await oauth_callback(
        provider="netsuite",
        graph_id=GRAPH_ID,
        request=OAuthCallbackRequest(code=code, state=state, realm_id=company),
        current_user=_user(),
        db=db,
        _rate_limit=None,
      )

  @property
  def saved(self) -> dict:
    return self.credentials.update_credentials.call_args.args[0]


@pytest.mark.unit
class TestInit:
  @pytest.mark.asyncio
  async def test_sends_the_user_to_the_account_with_a_pkce_challenge(self, states):
    result = await _init(_connection())
    assert result.auth_url is not None
    parts = urlsplit(result.auth_url)
    assert parts.hostname == "1234567-sb1.app.netsuite.com"
    params = dict(parse_qsl(parts.query))
    assert params["client_id"] == CLIENT_ID
    assert params["redirect_uri"] == REDIRECT
    assert params["state"] == result.state
    assert params["code_challenge_method"] == "S256"
    # The verifier stays on the server, beside the state.
    verifier = states.saved[result.state]["code_verifier"]
    assert verifier and verifier not in result.auth_url

  @pytest.mark.asyncio
  async def test_netsuite_redirects_only_to_https(self, states):
    with pytest.raises(HTTPException) as caught:
      await _init(_connection(), redirect_uri="http://localhost:3000/cb")
    assert caught.value.status_code == 400
    assert "https" in str(caught.value.detail)
    assert states.saved == {}

  @pytest.mark.asyncio
  async def test_a_connection_on_the_deployments_credentials_has_no_sign_in(
    self, states
  ):
    connection = _connection(
      status="connected", stored={"credential_source": "env", "sync_config": {}}
    )
    with pytest.raises(HTTPException) as caught:
      await _init(connection)
    assert caught.value.status_code == 400
    assert states.saved == {}


@pytest.mark.unit
class TestCallback:
  @pytest.mark.asyncio
  async def test_sign_in_stores_the_grant_takes_the_books_and_syncs(self, fake, states):
    started = await _init(_connection())
    assert started.auth_url is not None
    code = fake.sign_in(started.auth_url)
    callback = _Callback(_connection())

    result = await callback(code, started.state)

    assert result["success"] is True
    assert result["auto_sync_task_id"] == "run_1"
    saved = callback.saved
    assert saved["credential_source"] == "oauth"
    assert saved["client_id"] == CLIENT_ID
    assert saved["refresh_token"] in fake.live_refresh_tokens
    assert saved["access_token"] in fake.issued_tokens
    assert saved["sync_config"] == {"subsidiary_id": "", "accounting_book_id": ""}
    callback.credentials.update_expiry.assert_called_once()
    kwargs = callback.update.call_args.kwargs
    assert kwargs["status"] == "connected"
    assert kwargs["metadata"]["status"] == "connected"
    assert kwargs["metadata"]["realm_id"] == ACCOUNT_ID
    callback.keeper.become_keeper.assert_called_once()
    assert callback.keeper.entity_id == f"entity_{GRAPH_ID}"
    assert callback.sync.call_args.kwargs["full_rebuild"] is True

  @pytest.mark.asyncio
  async def test_a_sync_that_cannot_start_still_completes_the_sign_in(
    self, fake, states
  ):
    started = await _init(_connection())
    assert started.auth_url is not None
    callback = _Callback(_connection())
    callback.sync.side_effect = RuntimeError("No jobs with the name `ns_sync` exist")
    result = await callback(fake.sign_in(started.auth_url), started.state)
    assert result["success"] is True
    assert result["auto_sync_task_id"] is None
    assert "sync endpoint" in result["message"]
    callback.credentials.update_credentials.assert_called_once()
    callback.keeper.become_keeper.assert_called_once()

  @pytest.mark.asyncio
  async def test_a_reconnect_keeps_the_incremental_window(self, fake, states):
    connection = _connection(
      status="needs_reauth",
      last_sync="2026-12-01T00:00:00",
      stored=_stored(access_token="old", refresh_token="dead"),
    )
    started = await _init(connection)
    assert started.auth_url is not None
    callback = _Callback(connection)
    await callback(fake.sign_in(started.auth_url), started.state)
    assert callback.saved["refresh_token"] != "dead"
    assert callback.sync.call_args.kwargs["full_rebuild"] is False

  @pytest.mark.asyncio
  async def test_another_account_is_refused_before_any_token(self, fake, states):
    started = await _init(_connection())
    assert started.auth_url is not None
    callback = _Callback(_connection())
    with pytest.raises(HTTPException) as caught:
      await callback(fake.sign_in(started.auth_url), started.state, "7654321")
    assert caught.value.status_code == 409
    assert fake.calls("/services/rest/auth/oauth2") == []
    callback.credentials.update_credentials.assert_not_called()

  @pytest.mark.asyncio
  async def test_the_company_may_come_back_in_any_spelling(self, fake, states):
    started = await _init(_connection())
    assert started.auth_url is not None
    callback = _Callback(_connection())
    result = await callback(
      fake.sign_in(started.auth_url), started.state, "1234567-sb1"
    )
    assert result["success"] is True

  @pytest.mark.asyncio
  async def test_a_role_that_cannot_query_is_refused_and_its_grant_revoked(
    self, fake, states
  ):
    started = await _init(_connection())
    assert started.auth_url is not None
    code = fake.sign_in(started.auth_url)
    fake.fail_next(SUITEQL, invalid_login(), times=2)
    callback = _Callback(_connection())
    with pytest.raises(HTTPException) as caught:
      await callback(code, started.state)
    assert caught.value.status_code == 400
    # The probe's 401 spent the first refresh token; the one revoked is live.
    (revoked,) = fake.revoked
    assert revoked.startswith("refresh-") and revoked != "refresh-1"
    callback.credentials.update_credentials.assert_not_called()
    callback.update.assert_not_awaited()

  @pytest.mark.asyncio
  async def test_a_refused_code_is_a_400(self, fake, states):
    started = await _init(_connection())
    callback = _Callback(_connection())
    with pytest.raises(HTTPException) as caught:
      await callback("code-never-issued", started.state)
    assert caught.value.status_code == 400
    callback.credentials.update_credentials.assert_not_called()

  @pytest.mark.asyncio
  async def test_a_state_without_a_verifier_is_refused(self, fake, states):
    states.saved["state-x" + "0" * 30] = {
      "connection_id": CONNECTION_ID,
      "user_id": USER_ID,
      "redirect_uri": REDIRECT,
    }
    callback = _Callback(_connection())
    with pytest.raises(HTTPException) as caught:
      await callback("code", "state-x" + "0" * 30)
    assert caught.value.status_code == 400
    assert fake.calls("/services/rest/auth/oauth2") == []

  @pytest.mark.asyncio
  async def test_an_unreachable_token_endpoint_is_a_400_to_retry(self, fake, states):
    started = await _init(_connection())
    assert started.auth_url is not None
    code = fake.sign_in(started.auth_url)
    fake.fail_next(
      "/services/rest/auth/oauth2/v1/token", raise_exc=httpx.ConnectError("down")
    )
    callback = _Callback(_connection())
    with pytest.raises(HTTPException) as caught:
      await callback(code, started.state)
    assert caught.value.status_code == 400


@pytest.mark.unit
class TestSharedLogin:
  """A connection created without an account id: the user signs in at
  NetSuite's shared login and the callback's `company` names the account,
  as a QuickBooks company does."""

  @pytest.mark.asyncio
  async def test_sends_the_user_to_netsuites_shared_login(self, states):
    result = await _init(_connection(account=None))
    assert result.auth_url is not None
    parts = urlsplit(result.auth_url)
    assert parts.hostname == "system.netsuite.com"
    assert parts.path == "/app/login/oauth2/authorize.nl"
    assert dict(parse_qsl(parts.query))["code_challenge_method"] == "S256"

  @pytest.mark.asyncio
  async def test_the_callback_names_the_account(self, fake, states):
    started = await _init(_connection(account=None))
    assert started.auth_url is not None
    callback = _Callback(_connection(account=None))
    with patch("robosystems.operations.connection_service.assert_same_company"):
      result = await callback(
        fake.sign_in(started.auth_url), started.state, "1234567_sb1"
      )
    assert result["success"] is True
    kwargs = callback.update.call_args.kwargs
    assert kwargs["metadata"]["realm_id"] == ACCOUNT_ID
    callback.keeper.become_keeper.assert_called_once()

  @pytest.mark.asyncio
  async def test_a_callback_without_a_company_is_refused(self, fake, states):
    started = await _init(_connection(account=None))
    assert started.auth_url is not None
    callback = _Callback(_connection(account=None))
    with pytest.raises(HTTPException) as caught:
      await callback(fake.sign_in(started.auth_url), started.state, None)
    assert caught.value.status_code == 400
    assert fake.calls("/services/rest/auth/oauth2") == []
    callback.credentials.update_credentials.assert_not_called()

  @pytest.mark.asyncio
  async def test_another_account_than_built_the_books_is_refused(self, fake, states):
    from robosystems.operations.connection_service import ProviderConflictError

    started = await _init(_connection(account=None))
    assert started.auth_url is not None
    callback = _Callback(_connection(account=None))
    conflict = ProviderConflictError("OTHER_COMPANY_BOOKS", "built by another")
    with (
      patch(
        "robosystems.operations.connection_service.assert_same_company",
        side_effect=conflict,
      ) as same,
      patch(
        "robosystems.operations.connection_service.withdraw_pending_connection"
      ) as withdraw,
    ):
      with pytest.raises(HTTPException) as caught:
        await callback(fake.sign_in(started.auth_url), started.state, ACCOUNT_ID)
    assert caught.value.status_code == 409
    assert same.call_args.args[1:3] == ("netsuite", ACCOUNT_ID)
    withdraw.assert_called_once()
    assert fake.calls("/services/rest/auth/oauth2") == []
    callback.credentials.update_credentials.assert_not_called()
