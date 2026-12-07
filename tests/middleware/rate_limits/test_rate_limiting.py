"""Unit tests for rate limiting module."""

from datetime import UTC
from unittest.mock import MagicMock, patch

import pytest
from fastapi import HTTPException

from robosystems.middleware.rate_limits.rate_limiting import (
  _verify_jwt_for_rate_limiting,
  create_custom_rate_limit_dependency,
  get_rate_limit_config,
  get_user_from_request,
  get_user_identifier,
  rate_limit_dependency,
)

MODULE = "robosystems.middleware.rate_limits.rate_limiting"


def _make_request(headers=None, cookies=None, host="127.0.0.1", path="/test"):
  """Create a mock FastAPI Request with real dicts for headers/cookies."""
  mock_request = MagicMock()
  mock_request.headers = headers or {}
  mock_request.cookies = cookies or {}
  mock_request.client = MagicMock()
  mock_request.client.host = host
  mock_request.url = MagicMock()
  mock_request.url.path = path
  mock_request.state = MagicMock()
  mock_request.state.current_time = None
  return mock_request


@pytest.mark.unit
class TestGetUserIdentifier:
  """Tests for get_user_identifier."""

  def test_api_key_returns_hashed(self):
    request = _make_request(headers={"X-API-Key": "test-key"})
    with patch(f"{MODULE}._api_key_is_cached_valid", return_value=True):
      result = get_user_identifier(request)
    assert result.startswith("apikey:")

  def test_an_unverified_api_key_falls_through_to_ip(self):
    """A header the auth cache has never validated is not an identity —
    otherwise every junk key would be a fresh, un-limited caller."""
    request = _make_request(headers={"X-API-Key": "junk"})
    with patch(f"{MODULE}._api_key_is_cached_valid", return_value=False):
      result = get_user_identifier(request)
    assert result.startswith("ip:")

  def test_jwt_bearer_returns_user_id(self):
    request = _make_request(headers={"Authorization": "Bearer valid_token"})
    with patch(f"{MODULE}._verify_jwt_for_rate_limiting", return_value="usr_123"):
      result = get_user_identifier(request)
    assert result == "jwt:usr_123"

  def test_cookie_auth_returns_user_id(self):
    request = _make_request(cookies={"auth-token": "valid_token"})
    with patch(f"{MODULE}._verify_jwt_for_rate_limiting", return_value="usr_456"):
      result = get_user_identifier(request)
    assert result == "jwt:usr_456"

  def test_fallback_to_ip(self):
    request = _make_request(host="1.2.3.4")
    result = get_user_identifier(request)
    assert result == "ip:1.2.3.4"


@pytest.mark.unit
class TestVerifyJwtForRateLimiting:
  """Real-decode tests for _verify_jwt_for_rate_limiting (no mocks).

  Regression: app tokens are minted with `aud`/`iss` claims (middleware/auth/
  jwt.py). Decoding without passing audience/issuer must NOT raise — otherwise
  every authenticated request silently drops to the anonymous "base" rate-limit
  tier.
  """

  SECRET = "rate-limit-test-secret"

  def _mint(self, claims):
    import jwt as pyjwt

    return pyjwt.encode(claims, self.SECRET, algorithm="HS256")

  def _exp(self):
    from datetime import datetime, timedelta

    return datetime.now(UTC) + timedelta(hours=1)

  def test_token_with_aud_iss_resolves_user(self):
    from robosystems.config import env

    token = self._mint(
      {
        "user_id": "usr_aud_iss",
        "aud": "robosystems-aud",
        "iss": "robosystems-iss",
        "exp": self._exp(),
      }
    )
    with patch.object(env, "JWT_SECRET_KEY", self.SECRET):
      assert _verify_jwt_for_rate_limiting(token) == "usr_aud_iss"

  def test_token_without_aud_iss_resolves_user(self):
    from robosystems.config import env

    token = self._mint({"user_id": "usr_plain", "exp": self._exp()})
    with patch.object(env, "JWT_SECRET_KEY", self.SECRET):
      assert _verify_jwt_for_rate_limiting(token) == "usr_plain"

  def test_bad_signature_returns_none(self):
    from robosystems.config import env

    token = self._mint(
      {"user_id": "usr_x", "aud": "robosystems-aud", "exp": self._exp()}
    )
    with patch.object(env, "JWT_SECRET_KEY", "a-different-secret"):
      assert _verify_jwt_for_rate_limiting(token) is None


@pytest.mark.unit
class TestGetRateLimitConfig:
  """Tests for get_rate_limit_config."""

  def test_api_key_limits(self):
    limit, window = get_rate_limit_config("apikey:abc123")
    assert limit == 1000
    assert window == 60

  def test_jwt_limits(self):
    limit, window = get_rate_limit_config("jwt:usr_123")
    assert limit == 500
    assert window == 60

  def test_anonymous_limits(self):
    limit, window = get_rate_limit_config("ip:1.2.3.4")
    assert limit == 10
    assert window == 60


@pytest.mark.unit
class TestGetUserFromRequest:
  """Tests for get_user_from_request."""

  def test_jwt_from_bearer(self):
    request = _make_request(headers={"Authorization": "Bearer valid_token"})
    with patch(f"{MODULE}._verify_jwt_for_rate_limiting", return_value="usr_123"):
      result = get_user_from_request(request)
    assert result == "usr_123"

  def test_jwt_from_cookie(self):
    request = _make_request(cookies={"auth-token": "valid_token"})
    with patch(f"{MODULE}._verify_jwt_for_rate_limiting", return_value="usr_456"):
      result = get_user_from_request(request)
    assert result == "usr_456"

  def test_api_key_returns_hashed(self):
    request = _make_request(headers={"X-API-Key": "test-key"})
    with patch(f"{MODULE}._api_key_is_cached_valid", return_value=True):
      result = get_user_from_request(request)
    assert result is not None
    assert result.startswith("apikey_")

  def test_an_unverified_api_key_is_anonymous(self):
    request = _make_request(headers={"X-API-Key": "junk"})
    with patch(f"{MODULE}._api_key_is_cached_valid", return_value=False):
      assert get_user_from_request(request) is None


@pytest.mark.unit
class TestRateLimitDependency:
  """Tests for rate_limit_dependency."""

  def test_allowed_sets_state(self):
    request = _make_request(headers={"X-API-Key": "test-key"})
    with patch(f"{MODULE}.rate_limit_cache") as mock_cache:
      mock_cache.check_rate_limit.return_value = (True, 99)
      rate_limit_dependency(request)
    assert request.state.rate_limit_remaining == 99

  def test_exceeded_raises_429(self):
    request = _make_request(headers={"X-API-Key": "test-key"})
    with (
      patch(f"{MODULE}.rate_limit_cache") as mock_cache,
      patch(f"{MODULE}.SecurityAuditLogger"),
    ):
      mock_cache.check_rate_limit.return_value = (False, 0)
      with pytest.raises(HTTPException) as exc_info:
        rate_limit_dependency(request)
      assert exc_info.value.status_code == 429

  @pytest.mark.parametrize(
    ("identifier", "expected_user_id"),
    [
      ("jwt:usr_1", "usr_1"),
      ("apikey:user:usr_2", "usr_2"),
      ("apikey:abc123", None),
      ("ip:10.0.0.1", None),
    ],
  )
  def test_exceeded_audits_the_user_id(self, identifier, expected_user_id):
    request = _make_request()
    with (
      patch(f"{MODULE}.get_user_identifier", return_value=identifier),
      patch(f"{MODULE}.rate_limit_cache") as mock_cache,
      patch(f"{MODULE}.SecurityAuditLogger") as audit,
    ):
      mock_cache.check_rate_limit.return_value = (False, 0)
      with pytest.raises(HTTPException):
        rate_limit_dependency(request)
    assert audit.log_rate_limit_exceeded.call_args.kwargs["user_id"] == (
      expected_user_id
    )


@pytest.mark.unit
class TestCreateCustomRateLimitDependency:
  """Tests for create_custom_rate_limit_dependency."""

  def test_authenticated_gets_full_limit(self):
    dep = create_custom_rate_limit_dependency(
      limit_per_hour=100, window_seconds=3600, limit_name="custom"
    )
    request = _make_request(headers={"Authorization": "Bearer valid_token"})
    with (
      patch(f"{MODULE}._verify_jwt_for_rate_limiting", return_value="usr_123"),
      patch(f"{MODULE}.rate_limit_cache") as mock_cache,
    ):
      mock_cache.check_rate_limit.return_value = (True, 99)
      dep(request)
      call_args = mock_cache.check_rate_limit.call_args
      # Second positional arg is the limit
      assert call_args[0][1] == 100

  def test_anonymous_gets_reduced_limit(self):
    dep = create_custom_rate_limit_dependency(
      limit_per_hour=100, window_seconds=3600, limit_name="custom"
    )
    request = _make_request(host="10.0.0.1")
    with patch(f"{MODULE}.rate_limit_cache") as mock_cache:
      mock_cache.check_rate_limit.return_value = (True, 9)
      dep(request)
      call_args = mock_cache.check_rate_limit.call_args
      # Anonymous gets 1/10th: 100 // 10 = 10
      assert call_args[0][1] == 10

  def test_exceeded_raises_429(self):
    dep = create_custom_rate_limit_dependency(
      limit_per_hour=100, window_seconds=60, limit_name="test_limit"
    )
    request = _make_request(headers={"X-API-Key": "test-key"})
    with patch(f"{MODULE}.rate_limit_cache") as mock_cache:
      mock_cache.check_rate_limit.return_value = (False, 0)
      with pytest.raises(HTTPException) as exc_info:
        dep(request)
      assert exc_info.value.status_code == 429
      assert "test_limit" in exc_info.value.detail


@pytest.mark.unit
class TestAuthRateLimitDependency:
  """Tests for auth_rate_limit_dependency."""

  def test_login_allowed(self):
    from robosystems.middleware.rate_limits.rate_limiting import (
      auth_rate_limit_dependency,
    )

    request = _make_request(path="/v1/auth/login")
    with patch(f"{MODULE}.rate_limit_cache") as mock_cache:
      mock_cache.check_rate_limit.return_value = (True, 4)
      auth_rate_limit_dependency(request)
      assert request.state.auth_rate_limit_remaining == 4

  def test_login_exceeded_raises_429(self):
    from robosystems.middleware.rate_limits.rate_limiting import (
      auth_rate_limit_dependency,
    )

    request = _make_request(path="/v1/auth/login")
    with (
      patch(f"{MODULE}.rate_limit_cache") as mock_cache,
      patch(f"{MODULE}.SecurityAuditLogger"),
    ):
      mock_cache.check_rate_limit.return_value = (False, 0)
      with pytest.raises(HTTPException) as exc_info:
        auth_rate_limit_dependency(request)
      assert exc_info.value.status_code == 429
      assert "authentication" in exc_info.value.detail.lower()

  def test_register_path(self):
    from robosystems.middleware.rate_limits.rate_limiting import (
      auth_rate_limit_dependency,
    )

    request = _make_request(path="/v1/auth/register")
    with patch(f"{MODULE}.rate_limit_cache") as mock_cache:
      mock_cache.check_rate_limit.return_value = (True, 2)
      auth_rate_limit_dependency(request)

  def test_default_auth_path(self):
    from robosystems.middleware.rate_limits.rate_limiting import (
      auth_rate_limit_dependency,
    )

    request = _make_request(path="/v1/auth/verify-email")
    with patch(f"{MODULE}.rate_limit_cache") as mock_cache:
      mock_cache.check_rate_limit.return_value = (True, 8)
      auth_rate_limit_dependency(request)

  def test_password_check_has_a_typing_sized_budget(self):
    from robosystems.config.rate_limits import BURST_LIMITS
    from robosystems.middleware.rate_limits.rate_limiting import (
      auth_rate_limit_dependency,
    )

    with patch(f"{MODULE}.rate_limit_cache") as mock_cache:
      mock_cache.check_rate_limit.return_value = (True, 1)
      auth_rate_limit_dependency(_make_request(path="/v1/auth/password/check"))
      _, limit, window = mock_cache.check_rate_limit.call_args.args[:3]
    assert limit == BURST_LIMITS["password_check_attempts"]
    assert window == BURST_LIMITS["password_check_window"]
    assert limit > BURST_LIMITS["auth_attempts"]

  @pytest.mark.parametrize(
    "path,suspicious",
    [("/v1/auth/password/check", False), ("/v1/auth/register", True)],
  )
  def test_only_credential_routes_audit_a_refusal_as_suspicious(self, path, suspicious):
    from robosystems.middleware.rate_limits.rate_limiting import (
      auth_rate_limit_dependency,
    )

    with (
      patch(f"{MODULE}.rate_limit_cache") as mock_cache,
      patch(f"{MODULE}.SecurityAuditLogger") as audit,
    ):
      mock_cache.check_rate_limit.return_value = (False, 0)
      with pytest.raises(HTTPException) as exc_info:
        auth_rate_limit_dependency(_make_request(path=path))
    assert exc_info.value.status_code == 429
    assert audit.log_rate_limit_exceeded.called
    assert audit.log_security_event.called is suspicious

  def test_password_checks_do_not_spend_the_register_budget(self):
    """The sign-up page checks the password as it is typed, then registers."""
    from robosystems.middleware.rate_limits.rate_limiting import (
      auth_rate_limit_dependency,
    )

    counts: dict[str, int] = {}

    def check_rate_limit(identifier, limit, window, fail_closed=False):
      counts[identifier] = counts.get(identifier, 0) + 1
      used = counts[identifier]
      return used <= limit, max(limit - used, 0)

    with patch(f"{MODULE}.rate_limit_cache") as mock_cache:
      mock_cache.check_rate_limit.side_effect = check_rate_limit
      for _ in range(6):
        auth_rate_limit_dependency(_make_request(path="/v1/auth/password/check"))
      auth_rate_limit_dependency(_make_request(path="/v1/auth/register"))

    assert len(counts) == 2
    assert all(key.startswith("auth_ip:") for key in counts)

  @pytest.mark.parametrize(
    "path,bucket",
    [
      ("/v1/auth/login", "login"),
      ("/v1/auth/register", "register"),
      ("/v1/auth/password/check", "password_check"),
      ("/v1/auth/password/reset", "auth"),
    ],
  )
  def test_each_bucket_has_its_own_counter(self, path, bucket):
    from robosystems.middleware.rate_limits.rate_limiting import (
      auth_rate_limit_dependency,
    )

    with patch(f"{MODULE}.rate_limit_cache") as mock_cache:
      mock_cache.check_rate_limit.return_value = (True, 1)
      auth_rate_limit_dependency(_make_request(path=path))
      identifier = mock_cache.check_rate_limit.call_args.args[0]
    assert identifier.startswith(f"auth_ip:{bucket}:")


@pytest.mark.unit
class TestBillingRateLimitDependency:
  """Tests for billing_rate_limit_dependency."""

  def test_billing_allowed(self):
    from robosystems.middleware.rate_limits.rate_limiting import (
      billing_rate_limit_dependency,
    )

    request = _make_request(
      headers={"X-API-Key": "test-key"}, path="/v1/billing/checkout"
    )
    with patch(f"{MODULE}.rate_limit_cache") as mock_cache:
      mock_cache.check_rate_limit.return_value = (True, 55)
      billing_rate_limit_dependency(request)
      assert request.state.billing_rate_limit_remaining == 55

  def test_billing_exceeded_raises_429(self):
    from robosystems.middleware.rate_limits.rate_limiting import (
      billing_rate_limit_dependency,
    )

    request = _make_request(path="/v1/billing/checkout")
    with patch(f"{MODULE}.rate_limit_cache") as mock_cache:
      mock_cache.check_rate_limit.return_value = (False, 0)
      with pytest.raises(HTTPException) as exc_info:
        billing_rate_limit_dependency(request)
      assert exc_info.value.status_code == 429


@pytest.mark.unit
class TestScimRateLimitDependency:
  """The SCIM bucket must key off the bearer token, not the caller IP.

  Regression: the opaque SCIM token isn't recognized by get_user_identifier,
  so without token-keying it fell to the anonymous IP path (1/10th the limit)
  and every tenant behind one egress IP shared a bucket.
  """

  @patch(f"{MODULE}.rate_limit_cache")
  def test_bearer_gets_full_limit_not_anonymous_tenth(self, mock_cache):
    from robosystems.middleware.rate_limits.rate_limiting import (
      scim_rate_limit_dependency,
    )

    mock_cache.check_rate_limit.return_value = (True, 119)
    request = _make_request(
      headers={"Authorization": "Bearer rfssdeadbeef"}, host="10.0.0.9"
    )
    scim_rate_limit_dependency(request)

    call_args = mock_cache.check_rate_limit.call_args
    # Full 120, not the anonymous 12.
    assert call_args[0][1] == 120
    # Keyed off the token hash, not the IP.
    assert call_args[0][0].startswith("apikey:scim:")

  @patch(f"{MODULE}.rate_limit_cache")
  def test_two_tokens_same_ip_get_separate_buckets(self, mock_cache):
    from robosystems.middleware.rate_limits.rate_limiting import (
      scim_rate_limit_dependency,
    )

    mock_cache.check_rate_limit.return_value = (True, 119)
    keys = []
    for token in ("rfssaaa", "rfssbbb"):
      request = _make_request(
        headers={"Authorization": f"Bearer {token}"}, host="10.0.0.9"
      )
      scim_rate_limit_dependency(request)
      keys.append(mock_cache.check_rate_limit.call_args[0][0])

    assert keys[0] != keys[1]


@pytest.mark.unit
class TestNamedRateLimitDependencies:
  """Tests for named rate limit dependency functions."""

  @patch(f"{MODULE}.rate_limit_cache")
  def test_user_management(self, mock_cache):
    from robosystems.middleware.rate_limits.rate_limiting import (
      user_management_rate_limit_dependency,
    )

    mock_cache.check_rate_limit.return_value = (True, 599)
    request = _make_request(headers={"X-API-Key": "key"})
    user_management_rate_limit_dependency(request)

  @patch(f"{MODULE}.rate_limit_cache")
  def test_sync_operations(self, mock_cache):
    from robosystems.middleware.rate_limits.rate_limiting import (
      sync_operations_rate_limit_dependency,
    )

    mock_cache.check_rate_limit.return_value = (True, 49)
    request = _make_request(headers={"X-API-Key": "key"})
    sync_operations_rate_limit_dependency(request)

  @patch(f"{MODULE}.rate_limit_cache")
  def test_connection_management(self, mock_cache):
    from robosystems.middleware.rate_limits.rate_limiting import (
      connection_management_rate_limit_dependency,
    )

    mock_cache.check_rate_limit.return_value = (True, 29)
    request = _make_request(headers={"X-API-Key": "key"})
    connection_management_rate_limit_dependency(request)

  @patch(f"{MODULE}.rate_limit_cache")
  def test_analytics(self, mock_cache):
    from robosystems.middleware.rate_limits.rate_limiting import (
      analytics_rate_limit_dependency,
    )

    mock_cache.check_rate_limit.return_value = (True, 99)
    request = _make_request(headers={"X-API-Key": "key"})
    analytics_rate_limit_dependency(request)

  @patch(f"{MODULE}.rate_limit_cache")
  def test_backup_operations(self, mock_cache):
    from robosystems.middleware.rate_limits.rate_limiting import (
      backup_operations_rate_limit_dependency,
    )

    mock_cache.check_rate_limit.return_value = (True, 9)
    request = _make_request(headers={"X-API-Key": "key"})
    backup_operations_rate_limit_dependency(request)

  @patch(f"{MODULE}.rate_limit_cache")
  def test_sensitive_auth(self, mock_cache):
    from robosystems.middleware.rate_limits.rate_limiting import (
      sensitive_auth_rate_limit_dependency,
    )

    mock_cache.check_rate_limit.return_value = (True, 59)
    request = _make_request(headers={"X-API-Key": "key"})
    sensitive_auth_rate_limit_dependency(request)

  @patch(f"{MODULE}.rate_limit_cache")
  def test_logout(self, mock_cache):
    from robosystems.middleware.rate_limits.rate_limiting import (
      logout_rate_limit_dependency,
    )

    mock_cache.check_rate_limit.return_value = (True, 299)
    request = _make_request(headers={"X-API-Key": "key"})
    logout_rate_limit_dependency(request)

  @patch(f"{MODULE}.rate_limit_cache")
  def test_tasks_management(self, mock_cache):
    from robosystems.middleware.rate_limits.rate_limiting import (
      tasks_management_rate_limit_dependency,
    )

    mock_cache.check_rate_limit.return_value = (True, 199)
    request = _make_request(headers={"X-API-Key": "key"})
    tasks_management_rate_limit_dependency(request)

  @patch(f"{MODULE}.rate_limit_cache")
  def test_auth_status(self, mock_cache):
    from robosystems.middleware.rate_limits.rate_limiting import (
      auth_status_rate_limit_dependency,
    )

    mock_cache.check_rate_limit.return_value = (True, 599)
    request = _make_request(headers={"X-API-Key": "key"})
    auth_status_rate_limit_dependency(request)

  @patch(f"{MODULE}.rate_limit_cache")
  def test_sso(self, mock_cache):
    from robosystems.middleware.rate_limits.rate_limiting import (
      sso_rate_limit_dependency,
    )

    mock_cache.check_rate_limit.return_value = (True, 99)
    request = _make_request(headers={"X-API-Key": "key"})
    sso_rate_limit_dependency(request)

  @patch(f"{MODULE}.rate_limit_cache")
  def test_general_api(self, mock_cache):
    from robosystems.middleware.rate_limits.rate_limiting import (
      general_api_rate_limit_dependency,
    )

    mock_cache.check_rate_limit.return_value = (True, 199)
    request = _make_request(headers={"X-API-Key": "key"})
    general_api_rate_limit_dependency(request)

  @patch(f"{MODULE}.rate_limit_cache")
  def test_public_api(self, mock_cache):
    from robosystems.middleware.rate_limits.rate_limiting import (
      public_api_rate_limit_dependency,
    )

    mock_cache.check_rate_limit.return_value = (True, 599)
    request = _make_request(headers={"X-API-Key": "key"})
    public_api_rate_limit_dependency(request)

  @patch(f"{MODULE}.rate_limit_cache")
  def test_jwt_refresh(self, mock_cache):
    from robosystems.middleware.rate_limits.rate_limiting import (
      jwt_refresh_rate_limit_dependency,
    )

    mock_cache.check_rate_limit.return_value = (True, 9)
    request = _make_request(headers={"X-API-Key": "key"})
    jwt_refresh_rate_limit_dependency(request)


@pytest.mark.unit
class TestPublishedPrincipalIdentity:
  """The auth layer publishes request.state.auth_user_id for credentials the
  limiter cannot reparse (the MCP connector's URL token; opaque OAuth tokens
  later). Without it those requests bucket as anonymous-by-IP, and every
  client behind one egress IP shares a 5/min budget."""

  class _State:
    def __init__(self, auth_user_id=None):
      if auth_user_id is not None:
        self.auth_user_id = auth_user_id

  def test_get_user_identifier_uses_published_principal(self):
    request = _make_request()
    request.state = self._State("user-42")
    assert get_user_identifier(request) == "apikey:user:user-42"

  def test_get_user_from_request_uses_published_principal(self):
    request = _make_request()
    request.state = self._State("user-42")
    assert get_user_from_request(request) == "user-42"

  def test_header_credentials_still_take_precedence(self):
    """A validated header key names the caller more precisely (per key,
    not per user) than the published principal, so it wins."""
    request = _make_request(headers={"X-API-Key": "rfs" + "a" * 64})
    request.state = self._State("user-42")
    with patch(f"{MODULE}._api_key_is_cached_valid", return_value=True):
      assert get_user_identifier(request).startswith("apikey:")
      assert "user-42" not in get_user_identifier(request)

  def test_an_unvalidated_header_yields_to_the_published_principal(self):
    """The published principal is set only after successful validation, so
    it is the better evidence when the header itself is not cached-valid
    (a URL-carried key the auth dependency validated by another path)."""
    request = _make_request(headers={"X-API-Key": "rfs" + "a" * 64})
    request.state = self._State("user-42")
    with patch(f"{MODULE}._api_key_is_cached_valid", return_value=False):
      assert get_user_identifier(request) == "apikey:user:user-42"
      assert get_user_from_request(request) == "user-42"

  def test_absent_principal_falls_back_to_ip(self):
    request = _make_request(host="10.0.0.9")
    request.state = self._State()
    assert get_user_identifier(request) == "ip:10.0.0.9"
    assert get_user_from_request(request) is None

  def test_non_string_principal_is_ignored(self):
    request = _make_request(host="10.0.0.9")
    request.state = self._State(auth_user_id=12345)
    assert get_user_identifier(request) == "ip:10.0.0.9"
    assert get_user_from_request(request) is None

  def test_published_principal_gets_api_key_tier_limits(self):
    request = _make_request()
    request.state = self._State("user-42")
    identifier = get_user_identifier(request)
    limit, window = get_rate_limit_config(identifier)
    anon_limit, _ = get_rate_limit_config("ip:10.0.0.9")
    assert limit > anon_limit


class TestScimIpRateLimitDependency:
  """Pre-auth IP backstop: rotating bogus bearers must share one IP bucket.

  The per-token SCIM bucket keys off the presented bearer, so each invented
  bearer would otherwise mint a fresh full-size bucket; this bucket caps that
  churn per source IP before authentication.
  """

  @patch(f"{MODULE}.rate_limit_cache")
  def test_rotating_bearers_share_the_ip_bucket(self, mock_cache):
    from robosystems.middleware.rate_limits.rate_limiting import (
      scim_ip_rate_limit_dependency,
    )

    mock_cache.check_rate_limit.return_value = (True, 299)
    keys = []
    for token in ("rfssaaa", "rfssbbb", "rfssccc"):
      request = _make_request(
        headers={"Authorization": f"Bearer {token}"}, host="10.0.0.9"
      )
      scim_ip_rate_limit_dependency(request)
      keys.append(mock_cache.check_rate_limit.call_args[0][0])

    assert len(set(keys)) == 1
    assert keys[0].startswith("apikey:scim-ip:10.0.0.9")

  @patch(f"{MODULE}.rate_limit_cache")
  def test_ip_bucket_gets_the_full_limit(self, mock_cache):
    from robosystems.middleware.rate_limits.rate_limiting import (
      scim_ip_rate_limit_dependency,
    )

    mock_cache.check_rate_limit.return_value = (True, 299)
    request = _make_request(headers={}, host="10.0.0.9")
    scim_ip_rate_limit_dependency(request)
    # Full 300, not the anonymous 30 — the bucket is deliberately IP-keyed.
    assert mock_cache.check_rate_limit.call_args[0][1] == 300


class TestScimBucketsFailClosed:
  """A limiter-backend outage must not silently disable SCIM's throttles."""

  @patch(f"{MODULE}.rate_limit_cache")
  def test_both_scim_buckets_pass_fail_closed(self, mock_cache):
    from robosystems.middleware.rate_limits.rate_limiting import (
      scim_ip_rate_limit_dependency,
      scim_rate_limit_dependency,
    )

    mock_cache.check_rate_limit.return_value = (True, 1)
    request = _make_request(
      headers={"Authorization": "Bearer rfssaaa"}, host="10.0.0.9"
    )

    scim_rate_limit_dependency(request)
    assert mock_cache.check_rate_limit.call_args.kwargs["fail_closed"] is True

    scim_ip_rate_limit_dependency(request)
    assert mock_cache.check_rate_limit.call_args.kwargs["fail_closed"] is True


class TestOAuthBucketsFailClosed:
  """The OAuth endpoints that trigger an outbound fetch or mint a credential
  must refuse, not run unmetered, when the limiter's store is down. The
  consent endpoints sit behind a JWT session and stay fail-open like the
  rest of the authenticated API."""

  @pytest.mark.parametrize(
    "dependency, bucket, closed",
    [
      ("oauth_authorize_rate_limit_dependency", "oauth_authorize", True),
      ("oauth_token_rate_limit_dependency", "oauth_token", True),
      ("oauth_register_rate_limit_dependency", "oauth_register", True),
      ("oauth_consent_rate_limit_dependency", "oauth_consent", False),
    ],
  )
  def test_bucket_posture(self, dependency, bucket, closed):
    from robosystems.middleware.rate_limits import rate_limiting

    with patch.object(rate_limiting, "create_custom_rate_limit_dependency") as factory:
      factory.return_value = lambda request: None
      getattr(rate_limiting, dependency)(MagicMock())

    assert factory.call_args.args[2] == bucket
    assert bool(factory.call_args.kwargs.get("fail_closed")) is closed


class TestOAuthBearerIdentity:
  """An opaque OAuth bearer carries nothing the limiter can reparse, and on
  the graph routes the limiter runs before the auth dependency publishes a
  principal (#1945), so the published-principal fallback never sees it. The
  validation cache the auth path writes is the evidence: a token it holds
  live is an identity, as a cached API key is. Without this, every OAuth
  MCP client behind one egress IP shared the anonymous 5/min budget."""

  class _State:
    pass

  OAUTH_HEADER = {"Authorization": "Bearer rfso" + "a" * 48}
  IDENTITY = "robosystems.middleware.auth.oauth.cached_oauth_identity"

  def test_cached_oauth_bearer_identifies_the_user(self):
    request = _make_request(headers=dict(self.OAUTH_HEADER))
    request.state = self._State()
    with patch(self.IDENTITY, return_value=("user-42", "kg1a2b3c")):
      assert get_user_from_request(request) == "user-42"

  def test_cached_oauth_bearer_takes_the_api_key_burst_budget(self):
    request = _make_request(headers=dict(self.OAUTH_HEADER))
    request.state = self._State()
    with patch(self.IDENTITY, return_value=("user-42", "kg1a2b3c")):
      assert get_user_identifier(request) == "apikey:user:user-42"

  def test_an_uncached_oauth_bearer_stays_anonymous(self):
    """A token's first use is validated by the auth dependency, which caches
    it; until then it is one anonymous hit, as a fresh API key is."""
    request = _make_request(headers=dict(self.OAUTH_HEADER))
    request.state = self._State()
    with patch(self.IDENTITY, return_value=None):
      assert get_user_from_request(request) is None
      assert get_user_identifier(request) == "ip:127.0.0.1"

  def test_the_cache_is_read_once_per_request(self):
    request = _make_request(headers=dict(self.OAUTH_HEADER))
    request.state = self._State()
    with patch(self.IDENTITY, return_value=("user-42", "kg1a2b3c")) as lookup:
      get_user_from_request(request)
      get_user_identifier(request)
      get_user_from_request(request)
    assert lookup.call_count == 1

  def test_a_cache_failure_is_anonymous_not_an_error(self):
    request = _make_request(headers=dict(self.OAUTH_HEADER))
    request.state = self._State()
    with patch(self.IDENTITY, side_effect=RuntimeError("valkey down")):
      assert get_user_from_request(request) is None

  def test_a_jwt_bearer_never_consults_the_oauth_cache(self):
    request = _make_request(headers={"Authorization": "Bearer eyJ.not.oauth"})
    request.state = self._State()
    with (
      patch(f"{MODULE}._verify_jwt_for_rate_limiting", return_value="user-7"),
      patch(self.IDENTITY) as lookup,
    ):
      assert get_user_from_request(request) == "user-7"
    lookup.assert_not_called()
