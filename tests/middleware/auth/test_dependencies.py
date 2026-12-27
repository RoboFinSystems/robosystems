"""
Comprehensive tests for authentication dependencies.

These tests cover all authentication dependency functions used by FastAPI routes,
including JWT token verification, user authentication, graph access validation,
and repository access controls.
"""

from unittest.mock import Mock, patch

import jwt
import pytest
from fastapi import HTTPException, Request, status

from robosystems.middleware.auth.dependencies import (
  API_KEY_HEADER,
  _create_user_from_cache,
  _require_agnostic_oauth_principal,
  _resolve_user_with_graph,
  _validate_cached_user_data,
  get_account_api_key_user,
  get_current_user,
  get_current_user_sse,
  get_current_user_with_graph,
  get_current_user_with_repository_access,
  get_optional_user,
  get_repository_user_dependency,
  require_graph_write_role,
  verify_jwt_claims,
)
from robosystems.models.core import User


class TestCachedUserDataValidation:
  """Test cached user data validation functions."""

  def test_validate_cached_user_data_valid(self):
    """Test validation with valid cached user data."""
    valid_data = {
      "id": 123,
      "email": "test@example.com",
      "name": "Test User",
      "email_verified": True,
      "is_active": True,
    }

    assert _validate_cached_user_data(valid_data) is True

  def test_validate_cached_user_data_minimal_valid(self):
    """Test validation with minimal valid data (only required fields)."""
    minimal_data = {
      "id": "user123",
      "email": "user@test.com",
      "email_verified": False,
    }

    assert _validate_cached_user_data(minimal_data) is True

  def test_validate_cached_user_data_missing_email_verified(self):
    """A payload predating `email_verified` is stale, not merely incomplete.

    Accepting it would rebuild a User whose `email_verified` is None — which
    fails `UserResponse` validation as a 500 — or, if defaulted, would report
    False for a verified user. Rejecting sends the caller to the database.
    """
    data = {
      "id": "user123",
      "email": "user@test.com",
      "name": "Test User",
      "is_active": True,
    }

    assert _validate_cached_user_data(data) is False

  def test_validate_cached_user_data_invalid_type(self):
    """Test validation fails with non-dict input."""
    assert _validate_cached_user_data("not a dict") is False
    assert _validate_cached_user_data(None) is False
    assert _validate_cached_user_data(123) is False

  def test_validate_cached_user_data_missing_id(self):
    """Test validation fails without user ID."""
    data = {"email": "test@example.com"}
    assert _validate_cached_user_data(data) is False

  def test_validate_cached_user_data_invalid_id_type(self):
    """Test validation fails with invalid ID type."""
    data = {"id": None, "email": "test@example.com"}
    assert _validate_cached_user_data(data) is False

    data = {"id": [], "email": "test@example.com"}
    assert _validate_cached_user_data(data) is False

  def test_validate_cached_user_data_missing_email(self):
    """Test validation fails without email."""
    data = {"id": 123}
    assert _validate_cached_user_data(data) is False

  def test_validate_cached_user_data_invalid_email(self):
    """Test validation fails with invalid email format."""
    data = {"id": 123, "email": "invalid-email"}
    assert _validate_cached_user_data(data) is False

    data = {"id": 123, "email": None}
    assert _validate_cached_user_data(data) is False

    data = {"id": 123, "email": 123}
    assert _validate_cached_user_data(data) is False

  def test_validate_cached_user_data_invalid_optional_fields(self):
    """Test validation fails with invalid optional field types."""
    # Invalid name type
    data = {"id": 123, "email": "test@example.com", "name": 123}
    assert _validate_cached_user_data(data) is False

    # Invalid is_active type
    data = {"id": 123, "email": "test@example.com", "is_active": "true"}
    assert _validate_cached_user_data(data) is False

  def test_create_user_from_cache_valid(self):
    """Test creating user from valid cached data."""
    user_data = {
      "id": 123,
      "email": "test@example.com",
      "name": "Test User",
      "email_verified": True,
      "is_active": True,
    }

    user = _create_user_from_cache(user_data)

    assert user is not None
    assert user.id == 123
    assert user.email == "test@example.com"
    assert user.name == "Test User"
    assert user.email_verified is True
    assert user.is_active is True

  def test_create_user_from_cache_minimal_data(self):
    """Test creating user with minimal valid cached data."""
    user_data = {
      "id": "user456",
      "email": "minimal@example.com",
      "email_verified": False,
    }

    user = _create_user_from_cache(user_data)

    assert user is not None
    assert user.id == "user456"
    assert user.email == "minimal@example.com"
    assert user.name is None
    assert user.email_verified is False
    assert user.is_active is True  # Default value

  def test_create_user_from_cache_never_leaves_email_verified_none(self):
    """`email_verified` must be a bool, never None, on the cache path.

    `User.email_verified` is `nullable=False` with a column default, but column
    defaults apply on insert and a cache-built User is never flushed — so an
    omitted field arrives as None and only fails downstream, in `UserResponse`,
    as a 500 on the warm-cache path alone. This pins the invariant at the source.
    """
    user_data = {
      "id": "user789",
      "email": "verified@example.com",
      "email_verified": True,
    }

    user = _create_user_from_cache(user_data)

    assert user is not None
    assert isinstance(user.email_verified, bool)

  def test_create_user_from_cache_invalid_data(self):
    """Test creating user fails with invalid cached data."""
    invalid_data = {"id": None, "email": "test@example.com"}

    with patch("robosystems.middleware.auth.dependencies.logger") as mock_logger:
      user = _create_user_from_cache(invalid_data)

      assert user is None
      mock_logger.warning.assert_called_once_with(
        "Invalid cached user data detected, falling back to database"
      )

  def test_create_user_from_cache_construction_error(self):
    """Test handling of User construction errors."""
    # Valid data structure but causes User constructor error
    user_data = {
      "id": 123,
      "email": "test@example.com",
      "name": "Test User",
      "email_verified": True,
      "is_active": True,
    }

    with patch("robosystems.middleware.auth.dependencies.User") as mock_user_class:
      mock_user_class.side_effect = TypeError("Construction error")

      with patch("robosystems.middleware.auth.dependencies.logger") as mock_logger:
        user = _create_user_from_cache(user_data)

        assert user is None
        mock_logger.error.assert_called_once()
        assert (
          "Invalid data type in cached user data" in mock_logger.error.call_args[0][0]
        )

  def test_create_user_from_cache_unexpected_error(self):
    """Test handling of unexpected errors during user creation."""
    user_data = {
      "id": 123,
      "email": "test@example.com",
      "email_verified": False,
    }

    with patch("robosystems.middleware.auth.dependencies.User") as mock_user_class:
      mock_user_class.side_effect = RuntimeError("Unexpected error")

      with patch("robosystems.middleware.auth.dependencies.logger") as mock_logger:
        user = _create_user_from_cache(user_data)

        assert user is None
        mock_logger.error.assert_called_once()
        assert (
          "Unexpected error creating User from cached data"
          in mock_logger.error.call_args[0][0]
        )


class TestJWTTokenVerification:
  """Test JWT token verification functionality."""

  @patch("robosystems.middleware.auth.jwt.is_jwt_token_revoked")
  def test_verify_jwt_claims_blacklisted(self, mock_is_revoked):
    """Test JWT verification fails for revoked/blacklisted token."""
    token = "blacklisted.jwt.token"
    mock_is_revoked.return_value = True

    result = verify_jwt_claims(token)

    assert result is None
    mock_is_revoked.assert_called_once_with(token)

  @patch("robosystems.middleware.auth.jwt.is_jwt_token_revoked")
  @patch("robosystems.middleware.auth.jwt.jwt.decode")
  def test_verify_jwt_claims_valid_decode(self, mock_jwt_decode, mock_is_revoked):
    """Strict verification returns (user_id, session_version) when all claim
    checks pass. Session_version is NOT compared to the User row here — that
    is the caller's responsibility."""
    token = "valid.jwt.token"
    user_id = "user456"

    mock_is_revoked.return_value = False
    mock_jwt_decode.return_value = {
      "user_id": user_id,
      "jti": "test-jti",
      "type": "access",
      "session_version": 3,
    }

    result = verify_jwt_claims(token)

    assert result == (user_id, 3)
    mock_jwt_decode.assert_called_once()

  @patch("robosystems.middleware.auth.jwt.is_jwt_token_revoked")
  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.jwt.jwt.decode")
  def test_verify_jwt_claims_invalid_issuer_rejected(
    self, mock_jwt_decode, mock_cache, mock_is_revoked
  ):
    """Test JWT verification rejects tokens without proper issuer/audience claims."""
    token = "legacy.jwt.token"

    # Setup mocks
    mock_is_revoked.return_value = False
    mock_cache.get_cached_jwt_user_data.return_value = None  # Cache miss

    # Decode raises InvalidIssuerError for missing issuer
    mock_jwt_decode.side_effect = jwt.InvalidIssuerError("No issuer")

    result = verify_jwt_claims(token)

    # Should return None for invalid issuer
    assert result is None
    # Should only be called once - no fallback
    assert mock_jwt_decode.call_count == 1

  @patch("robosystems.middleware.auth.jwt.is_jwt_token_revoked")
  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.jwt.jwt.decode")
  def test_verify_jwt_claims_invalid_audience_rejected(
    self, mock_jwt_decode, mock_cache, mock_is_revoked
  ):
    """Test JWT verification rejects tokens with invalid audience."""
    token = "bad-audience.jwt.token"

    # Setup mocks
    mock_is_revoked.return_value = False
    mock_cache.get_cached_jwt_user_data.return_value = None  # Cache miss

    # Decode raises InvalidAudienceError for wrong audience
    mock_jwt_decode.side_effect = jwt.InvalidAudienceError("Wrong audience")

    result = verify_jwt_claims(token)

    # Should return None for invalid audience
    assert result is None
    # Should only be called once - no fallback
    assert mock_jwt_decode.call_count == 1

  # Test for no secret key removed - Config class already handles missing JWT secrets properly

  @patch("robosystems.middleware.auth.jwt.is_jwt_token_revoked")
  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.jwt.jwt.decode")
  def test_verify_jwt_claims_expired(
    self, mock_jwt_decode, mock_cache, mock_is_revoked
  ):
    """Test JWT verification handles expired tokens."""
    token = "expired.jwt.token"

    mock_is_revoked.return_value = False
    mock_cache.get_cached_jwt_user_data.return_value = None
    mock_jwt_decode.side_effect = jwt.ExpiredSignatureError("Token expired")

    result = verify_jwt_claims(token)

    assert result is None

  @patch("robosystems.middleware.auth.jwt.is_jwt_token_revoked")
  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.jwt.jwt.decode")
  def test_verify_jwt_claims_invalid(
    self, mock_jwt_decode, mock_cache, mock_is_revoked
  ):
    """Test JWT verification handles invalid tokens."""
    token = "invalid.jwt.token"

    mock_is_revoked.return_value = False
    mock_cache.get_cached_jwt_user_data.return_value = None
    mock_jwt_decode.side_effect = jwt.InvalidTokenError("Invalid token")

    result = verify_jwt_claims(token)

    assert result is None

  # Note: session_version mismatch and missing-user rejection moved to the
  # caller. See TestGetUserForVerifiedJWT below.


class TestGetUserForVerifiedJWT:
  """Tests for _get_user_for_verified_jwt — the user-data cache + DB fallback
  + session_version comparison. Strict JWT verify is assumed to have already
  passed by the time this is called."""

  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  def test_cache_hit_returns_user_without_db(self, mock_cache):
    """When the cached entry's session_version matches the token claim, the
    user is reconstructed from cache and no DB lookup happens."""
    from robosystems.middleware.auth.dependencies import _get_user_for_verified_jwt

    mock_cache.get_cached_jwt_user_data.return_value = {
      "user_data": {
        "id": "user_cache",
        "email": "cache@example.com",
        "name": "Cache User",
        "email_verified": True,
        "is_active": True,
        "session_version": 5,
      }
    }

    with patch(
      "robosystems.middleware.auth.dependencies._db_get_user_by_id"
    ) as mock_db:
      user = _get_user_for_verified_jwt("user_cache", 5)
      mock_db.assert_not_called()

    assert user is not None
    assert user.id == "user_cache"
    assert user.email == "cache@example.com"

  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.dependencies._db_get_user_by_id")
  def test_cache_miss_falls_back_to_db_and_caches(self, mock_db, mock_cache):
    """Cache miss → DB lookup → session_version compared → cache populated."""
    from robosystems.middleware.auth.dependencies import _get_user_for_verified_jwt

    mock_cache.get_cached_jwt_user_data.return_value = None
    db_user = Mock(spec=User)
    db_user.id = "user_db"
    db_user.email = "db@example.com"
    db_user.name = "DB User"
    db_user.is_active = True
    db_user.session_version = 7
    mock_db.return_value = db_user

    user = _get_user_for_verified_jwt("user_db", 7)

    assert user is db_user
    mock_db.assert_called_once_with("user_db")
    mock_cache.cache_jwt_user_data.assert_called_once()

  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.dependencies._db_get_user_by_id")
  def test_session_version_mismatch_rejects(self, mock_db, mock_cache):
    """Cache miss + DB session_version != token claim returns None and skips
    populating the cache."""
    from robosystems.middleware.auth.dependencies import _get_user_for_verified_jwt

    mock_cache.get_cached_jwt_user_data.return_value = None
    db_user = Mock(spec=User)
    db_user.id = "user_stale"
    db_user.email = "stale@example.com"
    db_user.name = "Stale User"
    db_user.is_active = True
    db_user.session_version = 9  # bumped since the token was issued
    mock_db.return_value = db_user

    user = _get_user_for_verified_jwt("user_stale", 8)

    assert user is None
    mock_cache.cache_jwt_user_data.assert_not_called()

  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.dependencies._db_get_user_by_id")
  def test_inactive_user_rejected(self, mock_db, mock_cache):
    """A user marked is_active=False is rejected even if session_version matches."""
    from robosystems.middleware.auth.dependencies import _get_user_for_verified_jwt

    mock_cache.get_cached_jwt_user_data.return_value = None
    db_user = Mock(spec=User)
    db_user.id = "user_inactive"
    db_user.is_active = False
    db_user.session_version = 0
    mock_db.return_value = db_user

    user = _get_user_for_verified_jwt("user_inactive", 0)

    assert user is None
    mock_cache.cache_jwt_user_data.assert_not_called()

  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.dependencies._db_get_user_by_id")
  def test_missing_user_rejected(self, mock_db, mock_cache):
    """Cache miss + DB returns None → rejected, no cache write."""
    from robosystems.middleware.auth.dependencies import _get_user_for_verified_jwt

    mock_cache.get_cached_jwt_user_data.return_value = None
    mock_db.return_value = None

    user = _get_user_for_verified_jwt("user_gone", 0)

    assert user is None
    mock_cache.cache_jwt_user_data.assert_not_called()

  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.dependencies._db_get_user_by_id")
  def test_cache_version_mismatch_falls_through_to_db(self, mock_db, mock_cache):
    """When the user-id cache holds an entry with a different session_version
    than the token claim, ``get_cached_jwt_user_data`` returns None (it
    enforces version match internally). The dependency must fall through to
    the DB and re-validate against the User row.

    This covers the race window after ``_invalidate_auth_cache`` failed (or
    has not yet completed) and an old token is still being presented: the
    cache must NOT be a fast-path for a stale claim.
    """
    from robosystems.middleware.auth.dependencies import _get_user_for_verified_jwt

    # Simulate a cache miss: get_cached_jwt_user_data is documented to return
    # None when ``cached_version != requested_version``, regardless of
    # whether an entry exists. The contract here is "cache hit only when
    # versions match" — if the underlying cache stores version=2 but the
    # token claim is version=1, this returns None.
    mock_cache.get_cached_jwt_user_data.return_value = None

    db_user = Mock(spec=User)
    db_user.id = "user_race"
    db_user.email = "race@example.com"
    db_user.name = "Race User"
    db_user.is_active = True
    db_user.session_version = 2  # bumped, but cache may still have old entry
    mock_db.return_value = db_user

    # Old token claim: version=1. Should be rejected via DB comparison.
    user = _get_user_for_verified_jwt("user_race", 1)

    assert user is None
    # Must have actually consulted both the cache and the DB.
    mock_cache.get_cached_jwt_user_data.assert_called_once_with("user_race", 1)
    mock_db.assert_called_once_with("user_race")
    # Stale-version DB result must NOT repopulate the cache.
    mock_cache.cache_jwt_user_data.assert_not_called()


class TestGetOptionalUser:
  """Test optional user authentication dependency."""

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.verify_jwt_claims")
  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.dependencies._create_user_from_cache")
  async def test_get_optional_user_jwt_token_cached(
    self, mock_create_user, mock_cache, mock_verify_jwt
  ):
    """Test optional user authentication with valid JWT token from cache."""
    auth_token = "valid.jwt.token"
    user_id = "user123"
    cached_data = {"user_data": {"id": user_id, "email": "test@example.com"}}

    mock_verify_jwt.return_value = (user_id, 0)
    mock_cache.get_cached_jwt_user_data.return_value = cached_data

    mock_user = Mock(spec=User)
    mock_create_user.return_value = mock_user

    # Create mock request with authorization header
    mock_request = Mock()
    mock_request.headers = {"authorization": f"Bearer {auth_token}"}

    result = await get_optional_user(request=mock_request, api_key=None)

    assert result == mock_user
    assert mock_verify_jwt.call_count == 1
    assert mock_verify_jwt.call_args.args[0] == auth_token
    mock_create_user.assert_called_once_with(cached_data["user_data"])

  @pytest.mark.asyncio
  @patch("robosystems.database.SessionFactory")
  @patch("robosystems.middleware.auth.dependencies.verify_jwt_claims")
  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.dependencies.User")
  async def test_get_optional_user_jwt_token_database_fallback(
    self, mock_user_class, mock_cache, mock_verify_jwt, mock_session_factory
  ):
    """Test optional user authentication with JWT token database fallback."""
    auth_token = "valid.jwt.token"
    user_id = "user123"

    mock_sess = Mock()
    mock_session_factory.return_value = mock_sess

    mock_verify_jwt.return_value = (user_id, 0)
    mock_cache.get_cached_jwt_user_data.return_value = None  # No cache

    mock_user = Mock(spec=User)
    mock_user.id = user_id
    mock_user.name = "Test User"
    mock_user.email = "test@example.com"
    mock_user.is_active = True
    mock_user_class.get_by_id.return_value = mock_user

    # Create mock request with authorization header
    mock_request = Mock()
    mock_request.headers = {"authorization": f"Bearer {auth_token}"}

    result = await get_optional_user(request=mock_request, api_key=None)

    # _db_get_user_by_id returns a detached User, so check attributes
    assert result is not None
    assert result.id == user_id
    mock_user_class.get_by_id.assert_called_once()
    mock_sess.close.assert_called_once()

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.verify_jwt_claims")
  @patch("robosystems.middleware.auth.dependencies.validate_api_key")
  async def test_get_optional_user_api_key_fallback(
    self, mock_validate_api_key, mock_verify_jwt
  ):
    """Test optional user authentication falls back to API key."""
    auth_token = "invalid.jwt.token"
    api_key = "valid-api-key"

    # Create mock request
    mock_request = Mock()
    mock_request.headers = {"authorization": f"Bearer {auth_token}"}

    mock_verify_jwt.return_value = None  # JWT validation fails

    mock_user = Mock(spec=User)
    mock_validate_api_key.return_value = mock_user

    result = await get_optional_user(request=mock_request, api_key=api_key)

    assert result == mock_user
    mock_validate_api_key.assert_called_once_with(api_key)

  @pytest.mark.asyncio
  async def test_get_optional_user_no_authentication(self):
    """Test optional user authentication returns None when no auth provided."""
    # Create mock request with no auth
    mock_request = Mock()
    mock_request.headers = {}

    result = await get_optional_user(request=mock_request, api_key=None)

    assert result is None

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.verify_jwt_claims")
  @patch("robosystems.middleware.auth.dependencies.validate_api_key")
  async def test_get_optional_user_both_invalid(
    self, mock_validate_api_key, mock_verify_jwt
  ):
    """Test optional user authentication returns None when both auth methods fail."""
    auth_token = "invalid.jwt.token"
    api_key = "invalid-api-key"

    # Create mock request
    mock_request = Mock()
    mock_request.headers = {"authorization": f"Bearer {auth_token}"}

    mock_verify_jwt.return_value = None
    mock_validate_api_key.return_value = None

    result = await get_optional_user(request=mock_request, api_key=api_key)

    assert result is None


class TestGetCurrentUser:
  """Test required user authentication dependency."""

  def setup_method(self):
    """Setup test fixtures."""
    self.mock_request = Mock(spec=Request)
    self.mock_request.client.host = "192.168.1.100"
    self.mock_request.headers = {"user-agent": "TestClient/1.0"}
    self.mock_request.url.path = "/test/endpoint"

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.verify_jwt_claims")
  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.dependencies._create_user_from_cache")
  @patch("robosystems.middleware.auth.dependencies.SecurityAuditLogger")
  async def test_get_current_user_jwt_cookie_success(
    self, mock_audit_logger, mock_create_user, mock_cache, mock_verify_jwt
  ):
    """Test current user authentication with JWT from cookie."""
    auth_token = "valid.jwt.token"
    user_id = "user123"
    cached_data = {"user_data": {"id": user_id, "email": "test@example.com"}}

    mock_verify_jwt.return_value = (user_id, 0)
    mock_cache.get_cached_jwt_user_data.return_value = cached_data

    mock_user = Mock(spec=User)
    mock_create_user.return_value = mock_user

    # Set authorization header on request
    self.mock_request.headers = {"authorization": f"Bearer {auth_token}"}

    result = await get_current_user(self.mock_request, api_key=None)

    assert result == mock_user
    mock_audit_logger.log_auth_success.assert_called_once()

  @pytest.mark.asyncio
  @patch("robosystems.database.SessionFactory")
  @patch("robosystems.middleware.auth.dependencies.verify_jwt_claims")
  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.dependencies.User")
  @patch("robosystems.middleware.auth.dependencies.SecurityAuditLogger")
  async def test_get_current_user_jwt_authorization_header(
    self, mock_audit_logger, mock_user_class, mock_cache, mock_verify_jwt, mock_sf
  ):
    """Test current user authentication with JWT from Authorization header."""
    authorization = "Bearer valid.jwt.token"
    user_id = "user123"

    mock_sf.return_value = Mock()

    mock_verify_jwt.return_value = (user_id, 0)
    mock_cache.get_cached_jwt_user_data.return_value = None

    mock_user = Mock(spec=User)
    mock_user.id = user_id
    mock_user.name = "Test"
    mock_user.email = "test@test.com"
    mock_user.is_active = True
    mock_user_class.get_by_id.return_value = mock_user

    # Set authorization header on request
    self.mock_request.headers = {"authorization": authorization}

    result = await get_current_user(self.mock_request, api_key=None)

    assert result is not None
    assert result.id == user_id
    assert mock_verify_jwt.call_count == 1
    assert mock_verify_jwt.call_args.args[0] == "valid.jwt.token"
    mock_audit_logger.log_auth_success.assert_called_once()
    # A JWT success publishes the principal like the API-key path does, so
    # the access log and the audit trail can name the caller.
    assert self.mock_request.state.user_id == user_id
    assert self.mock_request.state.auth_method == "jwt_token"
    from robosystems.security.request_context import current_principal

    principal = current_principal()
    assert principal is not None
    assert principal.user_id == user_id
    assert principal.api_key_prefix is None

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.verify_jwt_claims")
  @patch("robosystems.middleware.auth.dependencies.SecurityAuditLogger")
  async def test_get_current_user_invalid_jwt_token(
    self, mock_audit_logger, mock_verify_jwt
  ):
    """Test current user authentication fails with invalid JWT token."""
    auth_token = "invalid.jwt.token"
    mock_verify_jwt.return_value = None

    # Set authorization header on request
    self.mock_request.headers = {"authorization": f"Bearer {auth_token}"}

    with pytest.raises(HTTPException) as exc_info:
      await get_current_user(self.mock_request, api_key=None)

    assert exc_info.value.status_code == status.HTTP_401_UNAUTHORIZED
    assert "Invalid or expired token" in str(exc_info.value.detail)
    mock_audit_logger.log_security_event.assert_called_once()

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.validate_api_key")
  @patch("robosystems.middleware.auth.dependencies.SecurityAuditLogger")
  async def test_get_current_user_api_key_success(
    self, mock_audit_logger, mock_validate_api_key
  ):
    """Test current user authentication with valid API key."""
    api_key = "valid-api-key"

    mock_user = Mock(spec=User)
    mock_user.id = "user123"
    mock_validate_api_key.return_value = mock_user

    # Set authorization header on request
    self.mock_request.headers = {"authorization": None}

    result = await get_current_user(self.mock_request, api_key=api_key)

    assert result == mock_user
    mock_audit_logger.log_auth_success.assert_called_once()

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.validate_api_key")
  @patch("robosystems.middleware.auth.dependencies.SecurityAuditLogger")
  async def test_get_current_user_invalid_api_key(
    self, mock_audit_logger, mock_validate_api_key
  ):
    """Test current user authentication fails with invalid API key."""
    api_key = "invalid-api-key"
    mock_validate_api_key.return_value = None

    # Set empty authorization header on request
    self.mock_request.headers = {}

    with pytest.raises(HTTPException) as exc_info:
      await get_current_user(self.mock_request, api_key=api_key)

    assert exc_info.value.status_code == status.HTTP_401_UNAUTHORIZED
    assert "Invalid API key" in str(exc_info.value.detail)
    mock_audit_logger.log_security_event.assert_called_once()

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.SecurityAuditLogger")
  async def test_get_current_user_no_authentication(self, mock_audit_logger):
    """Test current user authentication fails with no authentication provided."""
    # Set empty authorization header on request
    self.mock_request.headers = {}

    with pytest.raises(HTTPException) as exc_info:
      await get_current_user(self.mock_request, api_key=None)

    assert exc_info.value.status_code == status.HTTP_401_UNAUTHORIZED
    assert "Authentication required" in str(exc_info.value.detail)
    mock_audit_logger.log_auth_failure.assert_called_once()
    assert (
      mock_audit_logger.log_auth_failure.call_args.kwargs["credential_presented"]
      is False
    )

  @pytest.mark.asyncio
  @patch("robosystems.database.SessionFactory")
  @patch("robosystems.middleware.auth.dependencies.verify_jwt_claims")
  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.dependencies.User")
  @patch("robosystems.middleware.auth.dependencies.SecurityAuditLogger")
  async def test_get_current_user_jwt_query_param_success(
    self, mock_audit_logger, mock_user_class, mock_cache, mock_verify_jwt, mock_sf
  ):
    """Test current user authentication with JWT from query parameter (for SSE)."""
    token_value = "valid.jwt.token"
    user_id = "user123"

    mock_sf.return_value = Mock()

    mock_verify_jwt.return_value = (user_id, 0)
    mock_cache.get_cached_jwt_user_data.return_value = None

    mock_user = Mock(spec=User)
    mock_user.id = user_id
    mock_user.name = "Test"
    mock_user.email = "test@test.com"
    mock_user.is_active = True
    mock_user_class.get_by_id.return_value = mock_user

    result = await get_current_user_sse(
      self.mock_request, api_key=None, authorization=None, token=token_value
    )

    assert result is not None
    assert result.id == user_id
    assert mock_verify_jwt.call_count == 1
    assert mock_verify_jwt.call_args.args[0] == token_value
    mock_audit_logger.log_auth_success.assert_called_once()
    assert (
      mock_audit_logger.log_auth_success.call_args.kwargs["auth_method"]
      == "jwt_query_param"
    )

  @pytest.mark.asyncio
  @patch("robosystems.database.SessionFactory")
  @patch("robosystems.middleware.auth.dependencies.verify_jwt_claims")
  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.dependencies.User")
  @patch("robosystems.middleware.auth.dependencies.SecurityAuditLogger")
  async def test_get_current_user_sse_bearer_is_audited_apart_from_query_param(
    self, mock_audit_logger, mock_user_class, mock_cache, mock_verify_jwt, mock_sf
  ):
    """A header wins over `token`, and the audit event says which door was used."""
    user_id = "user123"
    mock_sf.return_value = Mock()
    mock_verify_jwt.return_value = (user_id, 0)
    mock_cache.get_cached_jwt_user_data.return_value = None

    mock_user = Mock(spec=User)
    mock_user.id = user_id
    mock_user.name = "Test"
    mock_user.email = "test@test.com"
    mock_user.is_active = True
    mock_user_class.get_by_id.return_value = mock_user

    await get_current_user_sse(
      self.mock_request,
      api_key=None,
      authorization="Bearer header.jwt.token",
      token="query.jwt.token",
    )

    assert mock_verify_jwt.call_args.args[0] == "header.jwt.token"
    assert (
      mock_audit_logger.log_auth_success.call_args.kwargs["auth_method"] == "jwt_token"
    )


class TestGetCurrentUserWithGraph:
  """Test user authentication with graph access validation."""

  def setup_method(self):
    """Setup test fixtures."""
    self.mock_request = Mock(spec=Request)
    self.mock_request.client.host = "192.168.1.100"
    self.mock_request.headers = {"user-agent": "TestClient/1.0"}
    self.mock_request.url.path = "/test/endpoint"
    self.graph_id = "graph123"

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.verify_jwt_claims")
  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.dependencies.User")
  @patch("robosystems.middleware.auth.dependencies.SecurityAuditLogger")
  async def test_get_current_user_with_graph_jwt_success(
    self, mock_audit_logger, mock_user_class, mock_cache, mock_verify_jwt
  ):
    """Test user authentication with graph access via JWT token."""
    auth_token = "valid.jwt.token"
    user_id = "user123"
    cached_data = {
      "user_data": {
        "id": user_id,
        "email": "test@example.com",
        "email_verified": True,
        "is_active": True,
      }
    }

    mock_verify_jwt.return_value = (user_id, 0)
    mock_cache.get_cached_jwt_user_data.return_value = cached_data
    mock_cache.get_cached_jwt_graph_access.return_value = True  # Has graph access

    # Create user mock
    mock_user = Mock(spec=User)
    mock_user.is_active = True
    mock_user_class.return_value = mock_user

    # Set authorization header on request
    self.mock_request.headers = {"authorization": f"Bearer {auth_token}"}

    result = await get_current_user_with_graph(
      self.mock_request,
      self.graph_id,
      api_key=None,
    )

    assert result == mock_user
    mock_audit_logger.log_auth_success.assert_called_once()

  @pytest.mark.asyncio
  @patch("robosystems.database.SessionFactory")
  @patch("robosystems.middleware.auth.dependencies.verify_jwt_claims")
  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.dependencies.User")
  @patch("robosystems.middleware.auth.dependencies.SecurityAuditLogger")
  async def test_get_current_user_with_graph_database_fallback(
    self, mock_audit_logger, mock_user_class, mock_cache, mock_verify_jwt, mock_sf
  ):
    """Test graph access validation with database fallback."""
    auth_token = "valid.jwt.token"
    user_id = "user123"

    mock_sf.return_value = Mock()

    mock_verify_jwt.return_value = (user_id, 0)
    mock_cache.get_cached_jwt_user_data.return_value = None  # No JWT cache
    mock_cache.get_cached_jwt_graph_access.return_value = None  # No graph cache

    mock_user = Mock(spec=User)
    mock_user.id = user_id
    mock_user.name = "Test"
    mock_user.email = "test@test.com"
    mock_user.is_active = True
    mock_user_class.get_by_id.return_value = mock_user

    # Set authorization header on request
    self.mock_request.headers = {"authorization": f"Bearer {auth_token}"}

    # Mock GraphUser access check (patched at the models level since
    # _db_check_graph_access imports it internally)
    with patch("robosystems.models.core.GraphUser") as mock_user_graph:
      mock_user_graph.user_has_access.return_value = True

      result = await get_current_user_with_graph(
        self.mock_request,
        self.graph_id,
        api_key=None,
      )

      assert result is not None
      assert result.id == user_id
      mock_user_graph.user_has_access.assert_called_once()
      mock_cache.cache_jwt_graph_access.assert_called_once()

  @pytest.mark.asyncio
  @patch("robosystems.database.SessionFactory")
  @patch("robosystems.middleware.auth.dependencies.verify_jwt_claims")
  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.dependencies.User")
  @patch("robosystems.middleware.auth.dependencies.SecurityAuditLogger")
  async def test_get_current_user_with_graph_access_denied(
    self, mock_audit_logger, mock_user_class, mock_cache, mock_verify_jwt, mock_sf
  ):
    """Test graph access validation fails when access is denied."""
    auth_token = "valid.jwt.token"
    user_id = "user123"

    mock_verify_jwt.return_value = (user_id, 0)
    mock_cache.get_cached_jwt_user_data.return_value = None
    mock_cache.get_cached_jwt_graph_access.return_value = False  # Access denied

    mock_user = Mock(spec=User)
    mock_user.is_active = True
    mock_user_class.get_by_id.return_value = mock_user

    # Set authorization header on request
    self.mock_request.headers = {"authorization": f"Bearer {auth_token}"}

    with pytest.raises(HTTPException) as exc_info:
      await get_current_user_with_graph(
        self.mock_request,
        self.graph_id,
        api_key=None,
      )

    assert exc_info.value.status_code == status.HTTP_403_FORBIDDEN
    assert "Access denied to graph" in str(exc_info.value.detail)
    mock_audit_logger.log_authorization_denied.assert_called_once()

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.validate_api_key_with_graph")
  @patch("robosystems.middleware.auth.dependencies.SecurityAuditLogger")
  async def test_get_current_user_with_graph_api_key_success(
    self, mock_audit_logger, mock_validate_api_key_with_graph
  ):
    """Test graph access validation with API key."""
    api_key = "valid-api-key"

    mock_user = Mock(spec=User)
    mock_user.id = "user123"
    mock_validate_api_key_with_graph.return_value = mock_user

    # Set empty authorization header on request
    self.mock_request.headers = {}

    result = await get_current_user_with_graph(
      self.mock_request, self.graph_id, api_key=api_key
    )

    assert result == mock_user
    mock_validate_api_key_with_graph.assert_called_once_with(
      api_key, self.graph_id, allow_deprovisioned=False
    )
    mock_audit_logger.log_auth_success.assert_called_once()

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.validate_api_key_with_graph")
  @patch("robosystems.middleware.auth.dependencies.SecurityAuditLogger")
  async def test_get_current_user_with_graph_api_key_invalid(
    self, mock_audit_logger, mock_validate_api_key_with_graph
  ):
    """Test graph access validation fails with invalid API key."""
    api_key = "invalid-api-key"
    mock_validate_api_key_with_graph.return_value = None

    # Set empty authorization header on request
    self.mock_request.headers = {}

    with pytest.raises(HTTPException) as exc_info:
      await get_current_user_with_graph(
        self.mock_request,
        self.graph_id,
        api_key=api_key,
      )

    assert exc_info.value.status_code == status.HTTP_403_FORBIDDEN
    assert "Invalid API key or access denied to graph" in str(exc_info.value.detail)
    mock_audit_logger.log_security_event.assert_called_once()

  @pytest.mark.asyncio
  @patch("robosystems.database.SessionFactory")
  @patch("robosystems.middleware.auth.dependencies.verify_jwt_claims")
  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  @patch("robosystems.middleware.auth.dependencies.User")
  @patch("robosystems.middleware.auth.dependencies.SecurityAuditLogger")
  async def test_get_current_user_with_shared_repository_jwt_success(
    self, mock_audit_logger, mock_user_class, mock_cache, mock_verify_jwt, mock_sf
  ):
    """Test JWT user can access shared repositories (e.g., 'sec')."""
    auth_token = "valid.jwt.token"
    user_id = "user123"
    shared_repo_id = "sec"

    mock_sf.return_value = Mock()

    mock_verify_jwt.return_value = (user_id, 0)
    mock_cache.get_cached_jwt_user_data.return_value = None
    mock_cache.get_cached_jwt_graph_access.return_value = None

    mock_user = Mock(spec=User)
    mock_user.id = user_id
    mock_user.name = "Test User"
    mock_user.email = "test@example.com"
    mock_user.is_active = True
    mock_user_class.get_by_id.return_value = mock_user

    self.mock_request.headers = {"authorization": f"Bearer {auth_token}"}

    # Mock shared repository detection and access validation
    with (
      patch(
        "robosystems.config.shared_repositories.is_shared_repository_or_subgraph"
      ) as mock_is_shared,
      patch(
        "robosystems.middleware.graph.utils.MultiTenantUtils.validate_repository_access"
      ) as mock_validate_repo,
    ):
      mock_is_shared.return_value = True
      mock_validate_repo.return_value = True

      result = await get_current_user_with_graph(
        self.mock_request,
        shared_repo_id,
        api_key=None,
      )

      assert result.id == user_id
      mock_is_shared.assert_called_once_with(shared_repo_id)
      mock_validate_repo.assert_called_once_with(shared_repo_id, user_id, "read")
      mock_cache.cache_jwt_graph_access.assert_called_once_with(
        str(user_id), shared_repo_id, True
      )
      mock_audit_logger.log_auth_success.assert_called_once()


class TestRepositoryAccess:
  """Test repository access validation functionality."""

  def setup_method(self):
    """Setup test fixtures."""
    self.mock_request = Mock(spec=Request)
    self.mock_request.client.host = "192.168.1.100"
    self.mock_request.headers = {"user-agent": "TestClient/1.0"}
    self.mock_request.url.path = "/test/endpoint"

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.get_current_user")
  @patch("robosystems.middleware.auth.dependencies.validate_repository_access")
  async def test_get_current_user_with_repository_access_success(
    self, mock_validate_repo_access, mock_get_current_user
  ):
    """Test repository access validation succeeds."""
    repository_id = "sec"
    operation_type = "read"

    mock_user = Mock(spec=User)
    mock_get_current_user.return_value = mock_user
    mock_validate_repo_access.return_value = True

    result = await get_current_user_with_repository_access(
      self.mock_request,
      repository_id,
      operation_type,
      api_key="test-key",
    )

    assert result == mock_user
    mock_validate_repo_access.assert_called_once_with(
      mock_user, repository_id, operation_type
    )

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.get_current_user")
  @patch("robosystems.middleware.auth.dependencies.validate_repository_access")
  async def test_get_current_user_with_repository_access_denied(
    self, mock_validate_repo_access, mock_get_current_user
  ):
    """Test repository access validation fails."""
    repository_id = "premium_data"
    operation_type = "write"

    mock_user = Mock(spec=User)
    mock_get_current_user.return_value = mock_user
    mock_validate_repo_access.return_value = False

    with pytest.raises(HTTPException) as exc_info:
      await get_current_user_with_repository_access(
        self.mock_request,
        repository_id,
        operation_type,
        api_key="test-key",
      )

    assert exc_info.value.status_code == status.HTTP_403_FORBIDDEN
    assert f"{repository_id.upper()} repository {operation_type} access denied" in str(
      exc_info.value.detail
    )

  def test_get_repository_user_dependency_factory(self):
    """Test repository user dependency factory function."""
    repository_id = "test_repo"
    operation_type = "admin"

    dependency_func = get_repository_user_dependency(repository_id, operation_type)

    assert callable(dependency_func)
    assert dependency_func.__name__ == "_get_repository_user"


class TestAPIKeyHeader:
  """Test API key header configuration."""

  def test_api_key_header_configuration(self):
    """Test API key header is properly configured."""
    assert API_KEY_HEADER.model.name == "X-API-Key"
    assert API_KEY_HEADER.auto_error is False


class TestSecurityScenarios:
  """Test security-focused edge cases and attack scenarios."""

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.verify_jwt_claims")
  async def test_jwt_injection_attempt(self, mock_verify_jwt):
    """Test handling of JWT injection attempts."""
    # Malicious JWT token with injection attempt
    malicious_token = "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9.eyJ1c2VyX2lkIjoiYWRtaW47RFJPUCBUQUJMRSB1c2VyczsifQ.malicious"

    # Create mock request
    mock_request = Mock()
    mock_request.headers = {"authorization": f"Bearer {malicious_token}"}

    mock_verify_jwt.return_value = None  # Token validation should fail

    result = await get_optional_user(request=mock_request, api_key=None)

    assert result is None
    # verify_jwt_claims should be called with just the token (Bearer prefix is stripped)

  def test_cached_user_data_xss_protection(self):
    """Test that cached user data is protected against XSS."""
    # Create mock request
    mock_request = Mock()
    mock_request.headers = {}

    # Attempt XSS through name field
    xss_data = {
      "id": 123,
      "email": "test@example.com",
      "email_verified": True,
      "name": "<script>alert('xss')</script>",
      "is_active": True,
    }

    # Validation should pass (XSS filtering is done at presentation layer)
    assert _validate_cached_user_data(xss_data) is True

    # User creation should succeed
    user = _create_user_from_cache(xss_data)
    assert user is not None
    assert user.name == "<script>alert('xss')</script>"

  def test_cached_user_data_sql_injection_protection(self):
    """Test that cached user data protects against SQL injection."""
    sql_injection_data = {
      "id": "1'; DROP TABLE users; --",
      "email": "test@example.com",
      "email_verified": True,
      "is_active": True,
    }

    # Data should validate (SQL injection protection is at database layer)
    assert _validate_cached_user_data(sql_injection_data) is True

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.verify_jwt_claims")
  @patch("robosystems.middleware.auth.dependencies.SecurityAuditLogger")
  async def test_brute_force_token_attack_logging(
    self, mock_audit_logger, mock_verify_jwt
  ):
    """Test that brute force token attacks are properly logged."""
    mock_request = Mock(spec=Request)
    mock_request.client.host = "192.168.1.100"
    mock_request.headers = {"user-agent": "AttackBot/1.0"}
    mock_request.url.path = "/secure/endpoint"

    # Simulate multiple failed attempts
    failed_tokens = ["token1", "token2", "token3"]
    mock_verify_jwt.return_value = None

    for token in failed_tokens:
      # Set authorization header for each attempt
      mock_request.headers = {
        "authorization": f"Bearer {token}",
        "user-agent": "AttackBot/1.0",
      }
      with pytest.raises(HTTPException):
        await get_current_user(mock_request, api_key=None)

    # Should log security events for each failed attempt
    assert mock_audit_logger.log_security_event.call_count == len(failed_tokens)

  def test_memory_exhaustion_protection(self):
    """Test protection against memory exhaustion attacks."""
    # Create extremely large user data
    large_name = "A" * 1000000  # 1MB string
    large_data = {
      "id": 123,
      "email": "test@example.com",
      "email_verified": True,
      "name": large_name,
      "is_active": True,
    }

    # Should still validate (size limits handled elsewhere)
    assert _validate_cached_user_data(large_data) is True

  @pytest.mark.asyncio
  async def test_concurrent_authentication_requests(self):
    """Test handling of concurrent authentication requests."""
    import asyncio

    # Create mock request with no auth
    mock_request = Mock()
    mock_request.headers = {}

    # Simulate concurrent requests
    tasks = []
    for i in range(10):
      task = get_optional_user(request=mock_request, api_key=None)
      tasks.append(task)

    results = await asyncio.gather(*tasks, return_exceptions=True)

    # All should return None (no authentication)
    assert all(result is None for result in results)

  def test_edge_case_email_validation(self):
    """Test edge cases in email validation.

    Note: The current implementation only checks for @ presence,
    not full RFC-compliant email validation.
    """
    edge_case_emails = [
      ("test@", True),  # Has @ so passes basic check
      ("@example.com", True),  # Has @ so passes basic check
      ("test@@example.com", True),  # Has @ so passes basic check
      ("test@example@com", True),  # Has @ so passes basic check
      ("", False),  # Empty - fails
      ("test", False),  # No @ - fails
      ("a@b", True),  # Minimal valid
    ]

    for email, expected_valid in edge_case_emails:
      # email_verified present so the email rule is the only thing varying.
      data = {"id": 123, "email": email, "email_verified": False}
      is_valid = _validate_cached_user_data(data)
      assert is_valid == expected_valid, f"Email '{email}' validation mismatch"


class TestPerformanceAndCaching:
  """Test performance-related functionality and caching behavior."""

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.verify_jwt_claims")
  @patch("robosystems.middleware.auth.dependencies.api_key_cache")
  async def test_cache_hit_performance(self, mock_cache, mock_verify_jwt):
    """Test that cache hits avoid expensive operations."""
    auth_token = "cached.jwt.token"
    user_id = "user123"

    # Create mock request
    mock_request = Mock()
    mock_request.headers = {"authorization": f"Bearer {auth_token}"}

    # Setup cache hit
    cached_data = {"user_data": {"id": user_id, "email": "test@example.com"}}
    mock_verify_jwt.return_value = (user_id, 0)
    mock_cache.get_cached_jwt_user_data.return_value = cached_data

    with patch(
      "robosystems.middleware.auth.dependencies._create_user_from_cache"
    ) as mock_create_user:
      mock_user = Mock(spec=User)
      mock_create_user.return_value = mock_user

      result = await get_optional_user(request=mock_request, api_key=None)

      assert result == mock_user
      # Should use cache, not database
      mock_create_user.assert_called_once()

  @pytest.mark.asyncio
  @patch("robosystems.database.SessionFactory")
  @patch("robosystems.middleware.auth.dependencies.verify_jwt_claims")
  async def test_multiple_auth_method_precedence(self, mock_verify_jwt, mock_sf):
    """Test that JWT token takes precedence over API key."""
    auth_token = "valid.jwt.token"
    api_key = "valid-api-key"
    user_id = "user123"

    mock_sf.return_value = Mock()

    # Create mock request
    mock_request = Mock()
    mock_request.headers = {"authorization": f"Bearer {auth_token}"}

    mock_verify_jwt.return_value = (user_id, 0)

    with patch("robosystems.middleware.auth.dependencies.api_key_cache") as mock_cache:
      mock_cache.get_cached_jwt_user_data.return_value = None

      with patch("robosystems.middleware.auth.dependencies.User") as mock_user_class:
        mock_user = Mock(spec=User)
        mock_user.id = user_id
        mock_user.name = "Test User"
        mock_user.email = "test@example.com"
        mock_user.is_active = True
        mock_user_class.get_by_id.return_value = mock_user

        with patch(
          "robosystems.middleware.auth.dependencies.validate_api_key"
        ) as mock_validate_api_key:
          result = await get_optional_user(request=mock_request, api_key=api_key)

          assert result.id == user_id
          # API key validation should not be called
          mock_validate_api_key.assert_not_called()


class TestRequireGraphWriteRole:
  """The shared write-role gate used by the command surfaces."""

  def test_viewer_denied(self):
    with (
      patch("robosystems.database.SessionFactory", return_value=Mock()),
      patch(
        "robosystems.models.core.GraphUser.user_has_write_access",
        return_value=False,
      ),
    ):
      with pytest.raises(HTTPException) as exc:
        require_graph_write_role("user_1", "kg0123456789abcdef")
      assert exc.value.status_code == status.HTTP_403_FORBIDDEN
      assert "read-only" in exc.value.detail

  def test_viewer_denial_is_audited(self):
    """The shared gate emits an authorization-denied audit event."""
    with (
      patch("robosystems.database.SessionFactory", return_value=Mock()),
      patch(
        "robosystems.models.core.GraphUser.user_has_write_access",
        return_value=False,
      ),
      patch(
        "robosystems.security.SecurityAuditLogger.log_authorization_denied"
      ) as mock_audit,
    ):
      with pytest.raises(HTTPException):
        require_graph_write_role("user_1", "kg0123456789abcdef")
      mock_audit.assert_called_once_with(
        user_id="user_1", resource="kg0123456789abcdef", action="write"
      )

  def test_write_role_allowed(self):
    with (
      patch("robosystems.database.SessionFactory", return_value=Mock()),
      patch(
        "robosystems.models.core.GraphUser.user_has_write_access",
        return_value=True,
      ),
      patch(
        "robosystems.middleware.billing.enforcement.require_graph_access"
      ) as mock_access,
    ):
      # member/admin on a writable graph -> no raise
      require_graph_write_role("user_1", "kg0123456789abcdef")
    # The lifecycle half of the gate runs as a *write* check on the same
    # short-lived session the role check used.
    mock_access.assert_called_once()
    args, kwargs = mock_access.call_args
    assert args[0] == "kg0123456789abcdef"
    assert kwargs.get("require_write") is True

  def test_write_role_blocked_by_graph_lifecycle(self):
    """A write role is not enough: a graph that is not writable (suspended,
    mid-teardown, canceled grace period, tier upgrade) refuses the write from
    the same gate, so no command surface has to remember the second check."""
    with (
      patch("robosystems.database.SessionFactory", return_value=Mock()),
      patch(
        "robosystems.models.core.GraphUser.user_has_write_access",
        return_value=True,
      ),
      patch(
        "robosystems.middleware.billing.enforcement.require_graph_access",
        side_effect=HTTPException(
          status_code=status.HTTP_403_FORBIDDEN,
          detail="Subscription canceled. Write operations disabled.",
        ),
      ),
    ):
      with pytest.raises(HTTPException) as exc:
        require_graph_write_role("user_1", "kg0123456789abcdef")
      assert exc.value.status_code == status.HTTP_403_FORBIDDEN
      assert "Write operations disabled" in exc.value.detail

  def test_role_is_checked_before_lifecycle(self):
    """A viewer is refused on role alone; the lifecycle lookup never runs, so
    the denial is attributed (audited) to the role and not the graph state."""
    with (
      patch("robosystems.database.SessionFactory", return_value=Mock()),
      patch(
        "robosystems.models.core.GraphUser.user_has_write_access",
        return_value=False,
      ),
      patch(
        "robosystems.middleware.billing.enforcement.require_graph_access"
      ) as mock_access,
    ):
      with pytest.raises(HTTPException):
        require_graph_write_role("user_1", "kg0123456789abcdef")
      mock_access.assert_not_called()


class TestApiKeyIdentityStash:
  """API-key auth records the key's identification prefix on request.state."""

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.validate_api_key")
  async def test_get_optional_user_stashes_prefix(self, mock_validate_api_key):
    api_key = "rfs" + "a" * 64
    mock_request = Mock()
    mock_request.headers = {}
    mock_validate_api_key.return_value = Mock(spec=User)

    result = await get_optional_user(request=mock_request, api_key=api_key)

    assert result is not None
    assert mock_request.state.api_key_prefix == api_key[:8]

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.validate_api_key")
  async def test_invalid_key_stashes_nothing(self, mock_validate_api_key):
    api_key = "rfs" + "b" * 64
    mock_request = Mock()
    mock_request.headers = {}

    class _State:
      pass

    mock_request.state = _State()
    mock_validate_api_key.return_value = None

    result = await get_optional_user(request=mock_request, api_key=api_key)

    assert result is None
    assert not hasattr(mock_request.state, "api_key_prefix")

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.SecurityAuditLogger")
  @patch("robosystems.middleware.auth.dependencies.validate_api_key")
  async def test_get_current_user_stashes_prefix(self, mock_validate_api_key, _audit):
    api_key = "rfs" + "c" * 64
    mock_request = Mock()
    mock_request.headers = {}
    mock_request.client.host = "203.0.113.9"
    mock_request.url.path = "/v1/graphs/sec/query/cypher"
    mock_user = Mock(spec=User)
    mock_user.id = "user_1"
    mock_validate_api_key.return_value = mock_user

    result = await get_current_user(request=mock_request, api_key=api_key)

    assert result == mock_user
    assert mock_request.state.api_key_prefix == api_key[:8]
    assert mock_request.state.auth_user_id == "user_1"
    assert mock_request.state.auth_method == "api_key"


class TestGetCurrentUserWithGraphOrOauth:
  """The per-graph MCP carriage rule: bearer or header, nothing from the URL."""

  def _request(self, headers=None, query_params=None):
    mock_request = Mock(spec=Request)
    mock_request.headers = headers or {}
    mock_request.query_params = query_params or {}
    mock_request.client = Mock()
    mock_request.client.host = "127.0.0.1"
    mock_request.url = Mock()
    mock_request.url.path = "/v1/graphs/kg123/mcp"
    mock_request.state = Mock()
    return mock_request

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.get_current_user_with_graph")
  async def test_header_auth_delegates(self, mock_delegate):
    from robosystems.middleware.auth.dependencies import (
      get_current_user_with_graph_or_oauth,
    )

    mock_user = Mock(spec=User)
    mock_delegate.return_value = mock_user
    request = self._request()

    result = await get_current_user_with_graph_or_oauth(
      request, "kg123", api_key="rfs" + "a" * 64
    )

    assert result == mock_user
    mock_delegate.assert_awaited_once()

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.get_current_user_with_graph")
  async def test_no_credentials_is_401_with_discovery_challenge(self, mock_delegate):
    from robosystems.config import env
    from robosystems.middleware.auth.dependencies import (
      get_current_user_with_graph_or_oauth,
    )

    mock_delegate.side_effect = HTTPException(
      status_code=status.HTTP_401_UNAUTHORIZED, detail="Authentication required"
    )
    request = self._request()

    with (
      patch.object(env, "MCP_OAUTH_ENABLED", True),
      pytest.raises(HTTPException) as exc_info,
    ):
      await get_current_user_with_graph_or_oauth(request, "kg123", api_key=None)

    assert exc_info.value.status_code == status.HTTP_401_UNAUTHORIZED
    assert "resource_metadata=" in exc_info.value.headers["WWW-Authenticate"]
    mock_delegate.assert_awaited_once()

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.validate_api_key_with_graph")
  @patch("robosystems.middleware.auth.dependencies.get_current_user_with_graph")
  async def test_url_token_is_not_a_credential(self, mock_delegate, mock_validate):
    """The retired ``?token=`` door: a key in the URL is ignored, and the
    request is answered as unauthenticated — with the OAuth challenge, so a
    client holding an old connector URL is steered onto the flow."""
    from robosystems.config import env
    from robosystems.middleware.auth.dependencies import (
      get_current_user_with_graph_or_oauth,
    )

    mock_delegate.side_effect = HTTPException(
      status_code=status.HTTP_401_UNAUTHORIZED, detail="Authentication required"
    )
    request = self._request(query_params={"token": "rfsc" + "b" * 64})

    with (
      patch.object(env, "MCP_OAUTH_ENABLED", True),
      pytest.raises(HTTPException) as exc_info,
    ):
      await get_current_user_with_graph_or_oauth(request, "kg123", api_key=None)

    assert exc_info.value.status_code == status.HTTP_401_UNAUTHORIZED
    assert "resource_metadata=" in exc_info.value.headers["WWW-Authenticate"]
    mock_validate.assert_not_called()

  @pytest.mark.asyncio
  @patch("robosystems.middleware.auth.dependencies.get_current_user_with_graph")
  async def test_jwt_header_delegates(self, mock_delegate):
    from robosystems.middleware.auth.dependencies import (
      get_current_user_with_graph_or_oauth,
    )

    mock_user = Mock(spec=User)
    mock_delegate.return_value = mock_user
    request = self._request(headers={"authorization": "Bearer eyJ.jwt.token"})

    result = await get_current_user_with_graph_or_oauth(request, "kg123", api_key=None)

    assert result == mock_user
    mock_delegate.assert_awaited_once()


class TestNoCredentialFailuresAreNotCounted:
  """Every path that refuses a request carrying no credential at all audits it
  with ``credential_presented=False``, so it stays out of the AuthFailure
  alarm."""

  @staticmethod
  def _bare_request():
    request = Mock(spec=Request)
    request.client.host = "192.168.1.100"
    request.headers = {"user-agent": "TestClient/1.0"}
    request.url.path = "/test/endpoint"
    return request

  @pytest.mark.asyncio
  @pytest.mark.parametrize(
    "call",
    [
      pytest.param(lambda r: get_current_user(r, api_key=None), id="current_user"),
      pytest.param(
        lambda r: _resolve_user_with_graph(r, "kg_test", ""), id="graph_scoped"
      ),
      pytest.param(
        lambda r: get_account_api_key_user(r, api_key=""), id="account_api_key"
      ),
      pytest.param(
        lambda r: get_current_user_sse(r, api_key="", authorization=None, token=None),
        id="sse",
      ),
    ],
  )
  @patch("robosystems.middleware.auth.dependencies.SecurityAuditLogger")
  async def test_async_paths(self, mock_audit_logger, call):
    with pytest.raises(HTTPException) as exc_info:
      await call(self._bare_request())

    assert exc_info.value.status_code == status.HTTP_401_UNAUTHORIZED
    mock_audit_logger.log_auth_failure.assert_called_once()
    kwargs = mock_audit_logger.log_auth_failure.call_args.kwargs
    assert kwargs["credential_presented"] is False

  @patch("robosystems.middleware.auth.dependencies.SecurityAuditLogger")
  def test_agnostic_oauth_route(self, mock_audit_logger):
    from robosystems.config import env

    with (
      patch.object(env, "MCP_OAUTH_ENABLED", True),
      pytest.raises(HTTPException) as exc_info,
    ):
      _require_agnostic_oauth_principal(
        self._bare_request(), api_key=None, token=None, product=None
      )

    assert exc_info.value.status_code == status.HTTP_401_UNAUTHORIZED
    kwargs = mock_audit_logger.log_auth_failure.call_args.kwargs
    assert kwargs["credential_presented"] is False
