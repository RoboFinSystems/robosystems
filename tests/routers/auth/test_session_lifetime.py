"""A session is one sign-in and every token refreshed from it.

Real tokens throughout: the point is what the claims carry from one token to
the next, which a mocked verifier cannot show.
"""

import time
import uuid
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock, patch

import jwt
import pytest
from fastapi import HTTPException

from robosystems.config import env
from robosystems.config.constants import (
  JWT_REVOCATION_KEY_PREFIX,
  SESSION_MAX_AGE_HOURS,
  SESSION_REVOCATION_KEY_PREFIX,
)
from robosystems.middleware.auth.jwt import (
  JWTConfig,
  create_jwt_token,
  create_sso_token,
  is_jwt_token_revoked,
  read_session_context,
  refresh_replay_of,
  revoke_session,
  session_max_age_reached,
  verify_jwt_claims,
)
from robosystems.models.core import User
from robosystems.routers.auth.logout import logout
from robosystems.routers.auth.session import refresh_session
from robosystems.security import SecurityEventType

pytestmark = pytest.mark.unit

HOUR = 3600


class _Pipeline:
  def __init__(self, store):
    self.store = store
    self.writes = []

  def hset(self, key, mapping):
    self.writes.append(("hset", key, dict(mapping)))

  def expire(self, key, ttl):
    self.writes.append(("expire", key, ttl))

  def execute(self):
    for kind, key, value in self.writes:
      if kind == "hset":
        self.store.hashes[key] = value
      else:
        self.store.ttls[key] = value


class RevocationStore:
  """The two calls the revocation code makes, over a dict."""

  def __init__(self):
    self.hashes: dict[str, dict] = {}
    self.ttls: dict[str, int] = {}

  def hgetall(self, key):
    return dict(self.hashes.get(key, {}))

  def pipeline(self):
    return _Pipeline(self)


@pytest.fixture(autouse=True)
def store():
  revocations = RevocationStore()
  with (
    patch("robosystems.middleware.auth.jwt.get_redis_client", return_value=revocations),
    patch("robosystems.middleware.auth.jwt._get_user_session_version", return_value=0),
  ):
    yield revocations


@pytest.fixture
def user():
  account = Mock(spec=User)
  account.id = "user_123"
  account.name = "Test User"
  account.email = "test@example.com"
  account.email_verified = True
  account.is_active = True
  account.session_version = 0
  return account


def _request(token: str) -> Mock:
  request = Mock()
  request.client.host = "127.0.0.1"
  request.headers = {"authorization": f"Bearer {token}", "user-agent": "test-agent"}
  return request


def _claims(token: str) -> dict:
  return jwt.decode(
    token,
    JWTConfig.get_jwt_secret(),
    algorithms=["HS256"],
    audience=env.JWT_AUDIENCE,
    options={"verify_exp": False},
  )


async def _refresh(token: str, user) -> str:
  with patch("robosystems.routers.auth.session.User.get_by_id", return_value=user):
    response = await refresh_session(
      fastapi_request=_request(token), session=Mock(), _rate_limit=None
    )
  assert response.token
  return response.token


def _retire_long_ago(store: RevocationStore, token: str) -> None:
  """Age a token's refresh revocation past the in-flight grace."""
  key = f"{JWT_REVOCATION_KEY_PREFIX}{_claims(token)['jti']}"
  store.hashes[key]["revoked_at"] = (
    datetime.now(UTC) - timedelta(minutes=2)
  ).isoformat()


class TestTheClaims:
  def test_a_sign_in_starts_a_session(self):
    before = int(time.time())
    claims = _claims(create_jwt_token("user_123"))
    assert uuid.UUID(claims["sid"])
    assert before <= claims["auth_time"] <= int(time.time())

  def test_two_sign_ins_are_two_sessions(self):
    first = _claims(create_jwt_token("user_123"))
    second = _claims(create_jwt_token("user_123"))
    assert first["sid"] != second["sid"]

  def test_a_continued_session_keeps_its_id_and_age(self):
    claims = _claims(
      create_jwt_token("user_123", session_id="sid_1", auth_time=1_700_000_000)
    )
    assert (claims["sid"], claims["auth_time"]) == ("sid_1", 1_700_000_000)

  def test_the_handoff_token_carries_the_session(self):
    token, _ = create_sso_token("user_123", session_id="sid_1", auth_time=1_700_000_000)
    claims = _claims(token)
    assert (claims["sid"], claims["auth_time"]) == ("sid_1", 1_700_000_000)

  def test_the_context_is_read_from_an_expired_token(self):
    token = jwt.encode(
      {
        "user_id": "user_123",
        "jti": "jti_1",
        "sid": "sid_1",
        "auth_time": 1_700_000_000,
        "type": "access",
        "iat": datetime.now(UTC) - timedelta(hours=2),
        "exp": datetime.now(UTC) - timedelta(hours=1),
        "iss": env.JWT_ISSUER,
        "aud": env.JWT_AUDIENCE,
      },
      JWTConfig.get_jwt_secret(),
      algorithm="HS256",
    )
    context = read_session_context(token)
    assert context is not None
    assert (context.session_id, context.auth_time, context.jti) == (
      "sid_1",
      1_700_000_000,
      "jti_1",
    )

  def test_a_token_from_before_sessions_counts_from_its_own_mint(self):
    minted = datetime.now(UTC) - timedelta(minutes=10)
    token = jwt.encode(
      {
        "user_id": "user_123",
        "jti": "jti_1",
        "type": "access",
        "iat": minted,
        "exp": minted + timedelta(minutes=30),
        "iss": env.JWT_ISSUER,
        "aud": env.JWT_AUDIENCE,
      },
      JWTConfig.get_jwt_secret(),
      algorithm="HS256",
    )
    context = read_session_context(token)
    assert context is not None
    assert context.session_id is None
    assert context.auth_time == int(minted.timestamp())

  def test_a_session_id_without_a_sign_in_time_counts_from_the_mint(self):
    minted = datetime.now(UTC) - timedelta(minutes=10)
    token = jwt.encode(
      {
        "user_id": "user_123",
        "jti": "jti_1",
        "sid": "sid_1",
        "type": "access",
        "iat": minted,
        "exp": minted + timedelta(minutes=30),
        "iss": env.JWT_ISSUER,
        "aud": env.JWT_AUDIENCE,
      },
      JWTConfig.get_jwt_secret(),
      algorithm="HS256",
    )
    context = read_session_context(token)
    assert context is not None
    assert (context.session_id, context.auth_time) == ("sid_1", int(minted.timestamp()))

  def test_a_token_that_is_not_ours_has_no_context(self):
    assert read_session_context("not.a.token") is None
    forged = jwt.encode(
      {"user_id": "user_123", "iat": datetime.now(UTC)}, "x" * 40, algorithm="HS256"
    )
    assert read_session_context(forged) is None


class TestMaximumAge:
  def test_the_limit(self):
    now = int(time.time())
    assert not session_max_age_reached(now - (SESSION_MAX_AGE_HOURS * HOUR - 60))
    assert session_max_age_reached(now - (SESSION_MAX_AGE_HOURS * HOUR + 60))

  async def test_a_refresh_keeps_the_session_and_its_age(self, user):
    signed_in = int(time.time()) - 5 * HOUR
    old = create_jwt_token("user_123", session_id="sid_1", auth_time=signed_in)

    new = _claims(await _refresh(old, user))

    assert (new["sid"], new["auth_time"]) == ("sid_1", signed_in)
    assert new["jti"] != _claims(old)["jti"]

  async def test_a_session_past_the_limit_cannot_be_refreshed(self, user, store):
    signed_in = int(time.time()) - (SESSION_MAX_AGE_HOURS + 1) * HOUR
    old = create_jwt_token("user_123", session_id="sid_1", auth_time=signed_in)

    with pytest.raises(HTTPException) as refusal:
      await _refresh(old, user)

    assert refusal.value.status_code == 401
    assert "maximum age" in refusal.value.detail
    # Refused before anything is retired or minted.
    assert store.hashes == {}

  async def test_refreshing_never_moves_the_sign_in_time(self, user, store):
    signed_in = int(time.time()) - 5 * HOUR
    token = create_jwt_token("user_123", session_id="sid_1", auth_time=signed_in)
    for _ in range(3):
      token = await _refresh(token, user)
    assert _claims(token)["auth_time"] == signed_in

  async def test_a_token_from_before_sessions_joins_one_on_refresh(self, user):
    minted = datetime.now(UTC) - timedelta(minutes=10)
    old = jwt.encode(
      {
        "user_id": "user_123",
        "jti": "jti_old",
        "type": "access",
        "session_version": 0,
        "iat": minted,
        "exp": minted + timedelta(minutes=30),
        "iss": env.JWT_ISSUER,
        "aud": env.JWT_AUDIENCE,
      },
      JWTConfig.get_jwt_secret(),
      algorithm="HS256",
    )

    new = _claims(await _refresh(old, user))

    assert uuid.UUID(new["sid"])
    assert new["auth_time"] == int(minted.timestamp())


class TestEndingASession:
  def test_every_token_of_an_ended_session_is_revoked(self, store):
    signed_in = int(time.time())
    one = create_jwt_token("user_123", session_id="sid_1", auth_time=signed_in)
    two = create_jwt_token("user_123", session_id="sid_1", auth_time=signed_in)
    other = create_jwt_token("user_123")

    assert revoke_session("sid_1", signed_in, user_id="user_123")

    assert is_jwt_token_revoked(one)
    assert is_jwt_token_revoked(two)
    assert verify_jwt_claims(one) is None
    assert not is_jwt_token_revoked(other)

  def test_the_record_outlives_the_last_token_the_session_could_hold(self, store):
    signed_in = int(time.time())
    revoke_session("sid_1", signed_in)
    ttl = store.ttls[f"{SESSION_REVOCATION_KEY_PREFIX}sid_1"]
    assert ttl > SESSION_MAX_AGE_HOURS * HOUR

  def test_a_session_already_past_every_token_needs_no_record(self, store):
    long_ago = int(time.time()) - (SESSION_MAX_AGE_HOURS + 2) * HOUR
    assert revoke_session("sid_1", long_ago)
    assert store.hashes == {}

  def test_an_unreachable_store_reads_as_revoked(self):
    token = create_jwt_token("user_123")
    broken = Mock()
    broken.hgetall.side_effect = RuntimeError("store down")
    with patch("robosystems.middleware.auth.jwt.get_redis_client", return_value=broken):
      assert is_jwt_token_revoked(token)

  async def test_logout_ends_a_copy_refreshed_elsewhere(self, user):
    original = create_jwt_token("user_123")
    refreshed_elsewhere = await _refresh(original, user)
    assert not is_jwt_token_revoked(refreshed_elsewhere)

    await logout(request=_request(original), response=Mock(), _rate_limit=None)

    assert is_jwt_token_revoked(refreshed_elsewhere)

  async def test_logout_says_so_when_the_session_could_not_be_ended(self):
    token = create_jwt_token("user_123")
    with (
      patch("robosystems.routers.auth.logout.revoke_session", return_value=False),
      patch("robosystems.routers.auth.logout.logger") as log,
    ):
      result = await logout(request=_request(token), response=Mock(), _rate_limit=None)

    assert result == {"message": "Logout successful"}
    assert any("end the session" in str(call) for call in log.warning.call_args_list)

  async def test_logout_leaves_another_sign_in_alone(self):
    here = create_jwt_token("user_123")
    another_device = create_jwt_token("user_123")

    await logout(request=_request(here), response=Mock(), _rate_limit=None)

    assert is_jwt_token_revoked(here)
    assert not is_jwt_token_revoked(another_device)


class TestRefreshReplay:
  async def test_a_token_still_in_flight_is_not_a_replay(self, user):
    old = create_jwt_token("user_123")
    await _refresh(old, user)
    assert refresh_replay_of(old) is None

  async def test_a_retired_token_presented_later_is_a_replay(self, user, store):
    old = create_jwt_token("user_123")
    await _refresh(old, user)
    _retire_long_ago(store, old)

    replayed = refresh_replay_of(old)

    assert replayed is not None
    assert replayed.session_id == _claims(old)["sid"]

  async def test_a_logged_out_token_is_not_a_replay(self):
    token = create_jwt_token("user_123")
    await logout(request=_request(token), response=Mock(), _rate_limit=None)
    assert refresh_replay_of(token) is None

  def test_a_live_token_is_not_a_replay(self):
    assert refresh_replay_of(create_jwt_token("user_123")) is None

  async def test_a_replay_is_recorded_and_refused(self, user, store):
    old = create_jwt_token("user_123")
    current = await _refresh(old, user)
    _retire_long_ago(store, old)

    with (
      patch("robosystems.security.SecurityAuditLogger.log_security_event") as recorded,
      pytest.raises(HTTPException) as refusal,
    ):
      await _refresh(old, user)

    assert refusal.value.status_code == 401
    events = [call.kwargs["event_type"] for call in recorded.call_args_list]
    assert SecurityEventType.SESSION_REFRESH_REPLAY in events
    # Recording only: the session's current token keeps working.
    assert not is_jwt_token_revoked(current)

  async def test_a_replay_ends_the_session_once_that_is_switched_on(self, user, store):
    old = create_jwt_token("user_123")
    current = await _refresh(old, user)
    _retire_long_ago(store, old)

    with (
      patch(
        "robosystems.routers.auth.session.SESSION_REFRESH_REPLAY_ENDS_SESSION", True
      ),
      pytest.raises(HTTPException),
    ):
      await _refresh(old, user)

    assert is_jwt_token_revoked(current)
