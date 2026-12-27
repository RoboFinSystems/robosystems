"""
Tests for SSO completion endpoint.
"""

import hashlib
import json
from unittest.mock import AsyncMock, Mock, patch

import pytest
from fastapi import HTTPException, status

from robosystems.models.api.auth import SSOCompleteRequest
from robosystems.models.core import User
from robosystems.routers.auth.sso import sso_complete
from robosystems.routers.auth.utils import dump_sso_session

SESSION_ID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
BROWSER_NONCE = "c" * 32

SESSION_DATA = {
  "user_id": "user_123",
  "token_id": "token_id_123",
  "target_app": "roboledger",
  "return_url": "/reports/x",
  "browser_nonce_hash": hashlib.sha256(BROWSER_NONCE.encode()).hexdigest(),
  "session_version": 0,
  "created_at": "2026-08-11T00:00:00+00:00",
}


def _stored(data: dict, session_id: str = SESSION_ID) -> str:
  """A handoff session as the platform stores it."""
  return dump_sso_session(session_id, data)


class _AsyncCM:
  async def __aenter__(self):
    return None

  async def __aexit__(self, *args):
    return False


@pytest.fixture
def mock_user():
  user = Mock(spec=User)
  user.id = "user_123"
  user.name = "Test User"
  user.email = "test@example.com"
  user.email_verified = True
  user.is_active = True
  user.session_version = 0
  return user


def _call_args():
  mock_request = Mock()
  mock_request.headers = {}
  return {
    "request": mock_request,
    "body": SSOCompleteRequest(session_id=SESSION_ID, browser_nonce=BROWSER_NONCE),
    "response": Mock(),
    "session": Mock(),
    "_rate_limit": None,
  }


class TestSSOComplete:
  """Test the /sso-complete endpoint."""

  @patch("robosystems.routers.auth.sso.create_jwt_token")
  @patch("robosystems.routers.auth.sso.extract_device_fingerprint")
  @patch("robosystems.routers.auth.sso.User.get_by_id")
  @patch("robosystems.routers.auth.sso.get_async_redis_client")
  @patch("robosystems.routers.auth.sso.get_sso_lock_manager")
  async def test_complete_success_locked(
    self,
    mock_lock_manager,
    mock_redis_client,
    mock_get_by_id,
    mock_fingerprint,
    mock_create_jwt,
    mock_user,
  ):
    lock = Mock()
    lock.lock_sso_session.return_value = _AsyncCM()
    mock_lock_manager.return_value = lock

    redis_instance = AsyncMock()
    redis_instance.get.return_value = _stored(SESSION_DATA)
    mock_redis_client.return_value = redis_instance
    mock_get_by_id.return_value = mock_user
    mock_fingerprint.return_value = "fp"
    mock_create_jwt.return_value = "new_jwt_token"

    result = await sso_complete(**_call_args())

    assert result.token == "new_jwt_token"
    assert result.user["id"] == "user_123"

    deleted_keys = {call.args[0] for call in redis_instance.delete.call_args_list}
    assert deleted_keys == {
      f"sso_session:{SESSION_ID}",
      "sso_token:token_id_123",
      "sso_token_exchange:token_id_123",
    }

  @patch("robosystems.routers.auth.sso.create_jwt_token")
  @patch("robosystems.routers.auth.sso.extract_device_fingerprint")
  @patch("robosystems.routers.auth.sso.User.get_by_id")
  @patch("robosystems.routers.auth.sso.get_async_redis_client")
  @patch("robosystems.routers.auth.sso.get_sso_lock_manager")
  async def test_complete_success_fallback_str_payload(
    self,
    mock_lock_manager,
    mock_redis_client,
    mock_get_by_id,
    mock_fingerprint,
    mock_create_jwt,
    mock_user,
  ):
    """Regression: the client decodes responses, so the fallback path receives
    str payloads and must not call .decode() on them."""
    mock_lock_manager.return_value = None

    redis_instance = AsyncMock()
    redis_instance.get.return_value = _stored(SESSION_DATA)
    mock_redis_client.return_value = redis_instance
    mock_get_by_id.return_value = mock_user
    mock_fingerprint.return_value = "fp"
    mock_create_jwt.return_value = "new_jwt_token"

    result = await sso_complete(**_call_args())

    assert result.token == "new_jwt_token"
    assert result.message == "SSO authentication completed successfully"

  @patch("robosystems.routers.auth.sso.User.get_by_id")
  @patch("robosystems.routers.auth.sso.get_async_redis_client")
  @patch("robosystems.routers.auth.sso.get_sso_lock_manager")
  async def test_complete_session_version_mismatch(
    self,
    mock_lock_manager,
    mock_redis_client,
    mock_get_by_id,
    mock_user,
  ):
    """A handoff whose session was invalidated between exchange and
    completion must not mint a JWT."""
    mock_lock_manager.return_value = None

    redis_instance = AsyncMock()
    redis_instance.get.return_value = _stored(SESSION_DATA)
    mock_redis_client.return_value = redis_instance
    mock_user.session_version = 1
    mock_get_by_id.return_value = mock_user

    with pytest.raises(HTTPException) as exc_info:
      await sso_complete(**_call_args())

    assert exc_info.value.status_code == status.HTTP_401_UNAUTHORIZED
    assert exc_info.value.detail == "Session has been invalidated"

  @patch("robosystems.routers.auth.sso.User.get_by_id")
  @patch("robosystems.routers.auth.sso.get_async_redis_client")
  @patch("robosystems.routers.auth.sso.get_sso_lock_manager")
  async def test_complete_unparseable_session_version_fails_closed(
    self,
    mock_lock_manager,
    mock_redis_client,
    mock_get_by_id,
    mock_user,
  ):
    """A session_version that cannot be parsed must reject, not pass."""
    mock_lock_manager.return_value = None

    redis_instance = AsyncMock()
    redis_instance.get.return_value = _stored(
      {**SESSION_DATA, "session_version": "garbage"}
    )
    mock_redis_client.return_value = redis_instance
    mock_get_by_id.return_value = mock_user

    with pytest.raises(HTTPException) as exc_info:
      await sso_complete(**_call_args())

    assert exc_info.value.status_code == status.HTTP_401_UNAUTHORIZED
    assert exc_info.value.detail == "Invalid session data"

  @patch("robosystems.routers.auth.sso.get_async_redis_client")
  @patch("robosystems.routers.auth.sso.get_sso_lock_manager")
  async def test_complete_missing_session(
    self,
    mock_lock_manager,
    mock_redis_client,
  ):
    mock_lock_manager.return_value = None

    redis_instance = AsyncMock()
    redis_instance.get.return_value = None
    mock_redis_client.return_value = redis_instance

    with pytest.raises(HTTPException) as exc_info:
      await sso_complete(**_call_args())

    assert exc_info.value.status_code == status.HTTP_401_UNAUTHORIZED
    assert exc_info.value.detail == "Session expired or invalid"

  @patch("robosystems.routers.auth.sso.get_async_redis_client")
  @patch("robosystems.routers.auth.sso.get_sso_lock_manager")
  async def test_complete_invalid_session_data(
    self,
    mock_lock_manager,
    mock_redis_client,
  ):
    mock_lock_manager.return_value = None

    redis_instance = AsyncMock()
    redis_instance.get.return_value = _stored({"target_app": "roboledger"})
    mock_redis_client.return_value = redis_instance

    with pytest.raises(HTTPException) as exc_info:
      await sso_complete(**_call_args())

    assert exc_info.value.status_code == status.HTTP_401_UNAUTHORIZED
    assert exc_info.value.detail == "Invalid session data"

  @patch("robosystems.routers.auth.sso.User.get_by_id")
  @patch("robosystems.routers.auth.sso.get_async_redis_client")
  @patch("robosystems.routers.auth.sso.get_sso_lock_manager")
  async def test_complete_inactive_user(
    self,
    mock_lock_manager,
    mock_redis_client,
    mock_get_by_id,
    mock_user,
  ):
    mock_lock_manager.return_value = None

    redis_instance = AsyncMock()
    redis_instance.get.return_value = _stored(SESSION_DATA)
    mock_redis_client.return_value = redis_instance
    mock_user.is_active = False
    mock_get_by_id.return_value = mock_user

    with pytest.raises(HTTPException) as exc_info:
      await sso_complete(**_call_args())

    assert exc_info.value.status_code == status.HTTP_401_UNAUTHORIZED
    assert exc_info.value.detail == "User not found or inactive"


class TestSSOCompleteSeal:
  """Only a handoff the platform stored, for this session id, completes."""

  @pytest.mark.parametrize(
    "stored",
    [
      json.dumps(SESSION_DATA),
      _stored(SESSION_DATA, session_id="ffffffff-bbbb-cccc-dddd-eeeeeeeeeeee"),
      json.dumps({**json.loads(_stored(SESSION_DATA)), "user_id": "user_999"}),
    ],
    ids=["unsealed", "sealed_for_another_session", "altered_after_sealing"],
  )
  @pytest.mark.parametrize("locked", [True, False], ids=["locked", "fallback"])
  async def test_refused_and_consumes_nothing(self, stored, locked):
    lock = Mock()
    lock.lock_sso_session.return_value = _AsyncCM()
    redis_instance = AsyncMock()
    redis_instance.get.return_value = stored
    with (
      patch(
        "robosystems.routers.auth.sso.get_sso_lock_manager",
        return_value=lock if locked else None,
      ),
      patch(
        "robosystems.routers.auth.sso.get_async_redis_client",
        return_value=redis_instance,
      ),
      patch("robosystems.routers.auth.sso.create_jwt_token") as mint,
      pytest.raises(HTTPException) as exc,
    ):
      await sso_complete(**_call_args())
    assert exc.value.status_code == status.HTTP_401_UNAUTHORIZED
    assert exc.value.detail == "Session expired or invalid"
    redis_instance.delete.assert_not_called()
    mint.assert_not_called()


class TestSSOCompleteRedeemingApp:
  """A handoff minted for one app is redeemed only by that app's origin."""

  def _args(self, origin):
    args = _call_args()
    args["request"].headers = {"origin": origin} if origin else {}
    return args

  async def _complete(self, origin):
    redis_instance = AsyncMock()
    redis_instance.get.return_value = _stored(SESSION_DATA)
    user = Mock(spec=User)
    user.id, user.name, user.email = "user_123", "Test", "t@example.com"
    user.email_verified, user.is_active, user.session_version = True, True, 0
    with (
      patch("robosystems.routers.auth.sso.get_sso_lock_manager", return_value=None),
      patch(
        "robosystems.routers.auth.sso.get_async_redis_client",
        return_value=redis_instance,
      ),
      patch("robosystems.routers.auth.sso.User.get_by_id", return_value=user),
      patch("robosystems.routers.auth.sso.extract_device_fingerprint"),
      patch("robosystems.routers.auth.sso.create_jwt_token", return_value="jwt"),
      patch(
        "robosystems.routers.auth.sso.Config.get_app_urls",
        return_value={
          "roboledger": "https://roboledger.ai",
          "roboinvestor": "https://roboinvestor.ai",
        },
      ),
    ):
      return await sso_complete(**self._args(origin)), redis_instance

  @pytest.mark.parametrize(
    "origin", ["https://roboledger.ai", "https://RoboLedger.ai/", None]
  )
  async def test_the_minting_app_redeems(self, origin):
    result, _ = await self._complete(origin)
    assert result.token == "jwt"

  async def test_another_origin_is_refused_and_consumes_nothing(self):
    redis_instance = AsyncMock()
    redis_instance.get.return_value = _stored(SESSION_DATA)
    with (
      patch("robosystems.routers.auth.sso.get_sso_lock_manager", return_value=None),
      patch(
        "robosystems.routers.auth.sso.get_async_redis_client",
        return_value=redis_instance,
      ),
      patch(
        "robosystems.routers.auth.sso.Config.get_app_urls",
        return_value={"roboledger": "https://roboledger.ai"},
      ),
      pytest.raises(HTTPException) as exc,
    ):
      await sso_complete(**self._args("https://roboinvestor.ai"))
    assert exc.value.status_code == status.HTTP_401_UNAUTHORIZED
    redis_instance.delete.assert_not_called()


class TestHandoffContinuesTheSession:
  """What `sso-complete` mints depends on the session the handoff came from."""

  async def _complete(self, data: dict, mock_user, *, revoked: bool = False):
    redis_instance = AsyncMock()
    redis_instance.get.return_value = _stored(data)
    with (
      patch("robosystems.routers.auth.sso.get_sso_lock_manager", return_value=None),
      patch(
        "robosystems.routers.auth.sso.get_async_redis_client",
        return_value=redis_instance,
      ),
      patch("robosystems.routers.auth.sso.User.get_by_id", return_value=mock_user),
      patch(
        "robosystems.routers.auth.sso.extract_device_fingerprint", return_value="fp"
      ),
      patch("robosystems.routers.auth.sso.is_session_revoked", return_value=revoked),
      patch(
        "robosystems.routers.auth.sso.create_jwt_token", return_value="new_jwt_token"
      ) as mint,
    ):
      result = await sso_complete(**_call_args())
    return result, mint

  async def test_a_handoff_from_a_session_continues_it(self, mock_user):
    import time

    signed_in = int(time.time()) - 3600
    _, mint = await self._complete(
      {**SESSION_DATA, "sid": "sid_1", "auth_time": signed_in}, mock_user
    )
    assert mint.call_args.kwargs["session_id"] == "sid_1"
    assert mint.call_args.kwargs["auth_time"] == signed_in

  async def test_a_handoff_with_no_session_behind_it_starts_one(self, mock_user):
    _, mint = await self._complete(dict(SESSION_DATA), mock_user)
    assert mint.call_args.kwargs["session_id"] is None
    assert mint.call_args.kwargs["auth_time"] is None

  async def test_a_handoff_keeps_the_sign_in_time_without_a_session_id(self, mock_user):
    import time

    signed_in = int(time.time()) - 3600
    _, mint = await self._complete({**SESSION_DATA, "auth_time": signed_in}, mock_user)
    assert mint.call_args.kwargs["session_id"] is None
    assert mint.call_args.kwargs["auth_time"] == signed_in

  async def test_a_session_id_without_a_sign_in_time_is_refused(self, mock_user):
    with pytest.raises(HTTPException) as refusal:
      await self._complete({**SESSION_DATA, "sid": "sid_1"}, mock_user)
    assert refusal.value.status_code == 401

  async def test_a_handoff_from_an_ended_session_is_refused(self, mock_user):
    import time

    with pytest.raises(HTTPException) as refusal:
      await self._complete(
        {**SESSION_DATA, "sid": "sid_1", "auth_time": int(time.time())},
        mock_user,
        revoked=True,
      )
    assert refusal.value.status_code == 401

  async def test_a_handoff_cannot_outlive_the_maximum_age(self, mock_user):
    import time

    from robosystems.config.constants import SESSION_MAX_AGE_HOURS

    too_old = int(time.time()) - (SESSION_MAX_AGE_HOURS + 1) * 3600
    with pytest.raises(HTTPException) as refusal:
      await self._complete(
        {**SESSION_DATA, "sid": "sid_1", "auth_time": too_old}, mock_user
      )
    assert refusal.value.status_code == 401
