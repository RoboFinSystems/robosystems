"""The authorization code grant as a public client with PKCE, against the
fake account: the authorize URL, the code exchange, single-use refresh
tokens and the credential source that spends them."""

from __future__ import annotations

import base64
import hashlib
from urllib.parse import parse_qsl, urlsplit

import httpx
import pytest

from robosystems.adapters.netsuite.client import (
  NetSuiteAuthError,
  NetSuiteClient,
)
from robosystems.adapters.netsuite.client.authcode import (
  AuthCodeCredentials,
  AuthCodeGrant,
  MemoryTokenStore,
  authorize_url,
  exchange_code,
  pkce_pair,
  refresh_grant,
  revoke_grant,
)
from tests.adapters.netsuite.conftest import ACCOUNT_ID, Clock
from tests.adapters.netsuite.fake_netsuite import FakeNetSuite, PublicClient

CLIENT_ID = "public-client-fake"
REDIRECT = "https://app.example.test/oauth/callback/netsuite"
STATE = "s" * 43


@pytest.fixture
def fake() -> FakeNetSuite:
  fake = FakeNetSuite(ACCOUNT_ID, public_client=PublicClient(CLIENT_ID, REDIRECT))
  fake.suiteql_results["SELECT 1 AS ok FROM dual"] = [{"ok": 1}]
  return fake


@pytest.fixture
def clock() -> Clock:
  return Clock()


def _signed_in(fake: FakeNetSuite, clock: Clock) -> AuthCodeGrant:
  verifier, challenge = pkce_pair()
  url = authorize_url(
    ACCOUNT_ID,
    client_id=CLIENT_ID,
    redirect_uri=REDIRECT,
    state=STATE,
    code_challenge=challenge,
  )
  code = fake.sign_in(url)
  return exchange_code(
    ACCOUNT_ID,
    client_id=CLIENT_ID,
    code=code,
    redirect_uri=REDIRECT,
    code_verifier=verifier,
    http=fake.client(),
    clock=clock,
  )


@pytest.mark.unit
class TestAuthorizeUrl:
  def test_pkce_challenge_is_s256_of_the_verifier(self):
    verifier, challenge = pkce_pair()
    assert 43 <= len(verifier) <= 128
    digest = hashlib.sha256(verifier.encode()).digest()
    assert challenge == base64.urlsafe_b64encode(digest).rstrip(b"=").decode()
    assert pkce_pair()[0] != verifier

  def test_account_host_and_parameters(self):
    url = authorize_url(
      "1234567_sb1",
      client_id=CLIENT_ID,
      redirect_uri=REDIRECT,
      state=STATE,
      code_challenge="challenge",
    )
    parts = urlsplit(url)
    assert parts.hostname == "1234567-sb1.app.netsuite.com"
    assert parts.path == "/app/login/oauth2/authorize.nl"
    assert dict(parse_qsl(parts.query)) == {
      "response_type": "code",
      "client_id": CLIENT_ID,
      "redirect_uri": REDIRECT,
      "scope": "rest_webservices",
      "state": STATE,
      "code_challenge": "challenge",
      "code_challenge_method": "S256",
    }

  @pytest.mark.parametrize(
    "kwargs",
    [
      {"client_id": ""},
      {"state": "too-short"},
      {"scopes": ("email",)},
      {"scopes": ()},
    ],
  )
  def test_refuses_what_netsuite_would(self, kwargs):
    args = {
      "client_id": CLIENT_ID,
      "redirect_uri": REDIRECT,
      "state": STATE,
      "code_challenge": "c",
      **kwargs,
    }
    with pytest.raises(ValueError):
      authorize_url(ACCOUNT_ID, **args)


@pytest.mark.unit
class TestExchange:
  def test_code_and_verifier_become_a_grant(self, fake, clock):
    grant = _signed_in(fake, clock)
    assert grant.client_id == CLIENT_ID
    assert grant.access_token in fake.issued_tokens
    assert grant.refresh_token in fake.live_refresh_tokens
    assert grant.expires_at == clock.now + 3600
    (request,) = fake.calls("/services/rest/auth/oauth2/v1/token")
    assert "Authorization" not in request.headers
    form = dict(parse_qsl(request.content.decode()))
    assert form["client_id"] == CLIENT_ID
    assert form["grant_type"] == "authorization_code"
    assert "client_secret" not in form

  def test_wrong_verifier_is_refused_for_good(self, fake, clock):
    _, challenge = pkce_pair()
    code = fake.sign_in(
      authorize_url(
        ACCOUNT_ID,
        client_id=CLIENT_ID,
        redirect_uri=REDIRECT,
        state=STATE,
        code_challenge=challenge,
      )
    )
    with pytest.raises(NetSuiteAuthError) as caught:
      exchange_code(
        ACCOUNT_ID,
        client_id=CLIENT_ID,
        code=code,
        redirect_uri=REDIRECT,
        code_verifier="not-the-verifier",
        http=fake.client(),
      )
    assert caught.value.recoverable is False
    assert caught.value.code == "invalid_grant"

  def test_a_code_is_single_use(self, fake, clock):
    verifier, challenge = pkce_pair()
    code = fake.sign_in(
      authorize_url(
        ACCOUNT_ID,
        client_id=CLIENT_ID,
        redirect_uri=REDIRECT,
        state=STATE,
        code_challenge=challenge,
      )
    )
    kwargs = {
      "client_id": CLIENT_ID,
      "code": code,
      "redirect_uri": REDIRECT,
      "code_verifier": verifier,
      "http": fake.client(),
    }
    exchange_code(ACCOUNT_ID, **kwargs)
    with pytest.raises(NetSuiteAuthError):
      exchange_code(ACCOUNT_ID, **kwargs)

  def test_unreachable_token_endpoint_is_recoverable(self, fake):
    fake.fail_next(
      "/services/rest/auth/oauth2/v1/token", raise_exc=httpx.ConnectError("down")
    )
    with pytest.raises(NetSuiteAuthError) as caught:
      exchange_code(
        ACCOUNT_ID,
        client_id=CLIENT_ID,
        code="c",
        redirect_uri=REDIRECT,
        code_verifier="v",
        http=fake.client(),
      )
    assert caught.value.recoverable is True


@pytest.mark.unit
class TestRefresh:
  def test_refresh_token_rotates_and_the_old_one_dies(self, fake, clock):
    grant = _signed_in(fake, clock)
    clock.now += 3000
    fresh = refresh_grant(ACCOUNT_ID, grant, http=fake.client(), clock=clock)
    assert fresh.refresh_token != grant.refresh_token
    assert fresh.access_token != grant.access_token
    assert fresh.expires_at == clock.now + 3600
    with pytest.raises(NetSuiteAuthError) as caught:
      refresh_grant(ACCOUNT_ID, grant, http=fake.client(), clock=clock)
    assert caught.value.recoverable is False

  def test_a_refresh_token_that_does_not_rotate_is_kept(self, fake, clock):
    assert fake.public_client is not None
    fake.public_client.rotate = False
    grant = _signed_in(fake, clock)
    fresh = refresh_grant(ACCOUNT_ID, grant, http=fake.client(), clock=clock)
    assert fresh.refresh_token == grant.refresh_token

  def test_no_refresh_token_needs_a_sign_in(self):
    grant = AuthCodeGrant(CLIENT_ID, "a", "", 0.0)
    with pytest.raises(NetSuiteAuthError) as caught:
      refresh_grant(ACCOUNT_ID, grant)
    assert caught.value.recoverable is False

  def test_server_error_is_recoverable(self, fake, clock):
    grant = _signed_in(fake, clock)
    fake.fail_next(
      "/services/rest/auth/oauth2/v1/token",
      httpx.Response(503, json={"error": "server_error"}),
    )
    with pytest.raises(NetSuiteAuthError) as caught:
      refresh_grant(ACCOUNT_ID, grant, http=fake.client(), clock=clock)
    assert caught.value.recoverable is True
    # The refresh token was not spent.
    assert grant.refresh_token in fake.live_refresh_tokens

  def test_revoke_kills_the_refresh_token(self, fake, clock):
    grant = _signed_in(fake, clock)
    assert revoke_grant(ACCOUNT_ID, grant, http=fake.client()) is True
    assert fake.revoked == [grant.refresh_token]
    assert grant.refresh_token not in fake.live_refresh_tokens

  def test_revoke_failure_is_reported_not_raised(self, fake, clock):
    grant = _signed_in(fake, clock)
    fake.fail_next(
      "/services/rest/auth/oauth2/v1/revoke", raise_exc=httpx.ConnectError("down")
    )
    assert revoke_grant(ACCOUNT_ID, grant, http=fake.client()) is False


@pytest.mark.unit
class TestAuthCodeCredentials:
  def _client(self, fake, store, clock) -> NetSuiteClient:
    http = fake.client()
    credentials = AuthCodeCredentials(ACCOUNT_ID, store=store, http=http, clock=clock)
    return NetSuiteClient(credentials, http=http, sleep=lambda _s: None)

  def test_fresh_token_is_used_without_refreshing(self, fake, clock):
    store = MemoryTokenStore(_signed_in(fake, clock), clock=clock)
    with self._client(fake, store, clock) as client:
      assert client.suiteql("SELECT 1 AS ok FROM dual") == [{"ok": 1}]
    assert len(fake.calls("/services/rest/auth/oauth2/v1/token")) == 1

  def test_expiring_token_refreshes_and_the_store_keeps_the_new_one(self, fake, clock):
    first = _signed_in(fake, clock)
    store = MemoryTokenStore(first, clock=clock)
    clock.now += 3600 - 60
    with self._client(fake, store, clock) as client:
      client.suiteql("SELECT 1 AS ok FROM dual")
    assert store.grant.refresh_token != first.refresh_token
    assert store.grant.refresh_token in fake.live_refresh_tokens
    assert first.refresh_token not in fake.live_refresh_tokens

  def test_401_refreshes_once_and_retries(self, fake, clock):
    first = _signed_in(fake, clock)
    store = MemoryTokenStore(first, clock=clock)
    fake.revoke_tokens()  # NetSuite no longer honours the access token
    with self._client(fake, store, clock) as client:
      assert client.suiteql("SELECT 1 AS ok FROM dual") == [{"ok": 1}]
    assert store.grant.access_token != first.access_token

  def test_a_grant_another_run_already_refreshed_is_adopted(self, fake, clock):
    first = _signed_in(fake, clock)
    store = MemoryTokenStore(first, clock=clock)
    held = AuthCodeCredentials(ACCOUNT_ID, store=store, http=fake.client(), clock=clock)
    held.authorization("GET", "u", [])
    # Another run rotates first.
    store.grant = refresh_grant(ACCOUNT_ID, first, http=fake.client(), clock=clock)
    held.invalidate()
    assert held.authorization("GET", "u", []) == f"Bearer {store.grant.access_token}"
    # Its spent refresh token was never sent again.
    assert len(fake.calls("/services/rest/auth/oauth2/v1/token")) == 2

  def test_expired_refresh_token_marks_the_store_for_a_sign_in(self, fake, clock):
    store = MemoryTokenStore(_signed_in(fake, clock), clock=clock)
    fake.expire_refresh_tokens()
    clock.now += 7200
    credentials = AuthCodeCredentials(
      ACCOUNT_ID, store=store, http=fake.client(), clock=clock
    )
    with pytest.raises(NetSuiteAuthError) as caught:
      credentials.authorization("GET", "u", [])
    assert caught.value.recoverable is False
    assert store.needs_reauth is True

  def test_repr_carries_no_token(self, fake, clock):
    grant = _signed_in(fake, clock)
    assert grant.access_token not in repr(grant)
    assert grant.refresh_token not in repr(grant)
