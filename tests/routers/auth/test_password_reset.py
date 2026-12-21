"""Tests for password reset endpoints."""

from unittest.mock import AsyncMock, Mock, patch

import pytest

from robosystems.models.core import (
  OrgInvitation,
  OrgRole,
  User,
  UserAPIKey,
  UserMfaRecoveryCode,
  UserPasskey,
  UserToken,
)


class TestPasswordResetEndpoints:
  """Tests for password reset functionality."""

  @pytest.mark.asyncio
  @patch("robosystems.routers.auth.password_reset.deliver_email")
  @patch.object(UserToken, "create_token")
  @patch.object(User, "get_by_email")
  async def test_forgot_password_success(
    self,
    mock_get_user,
    mock_create_token,
    mock_deliver_email,
    client,
    test_db,
  ):
    """Test successful password reset request."""
    # Mock user retrieval
    mock_user = Mock(spec=User)
    mock_user.id = "user_forgot_123"
    mock_user.email = "forgot@example.com"
    mock_user.name = "Forgot User"
    mock_user.is_active = True
    mock_user.email_verified = True
    mock_get_user.return_value = mock_user

    # Mock token creation
    mock_create_token.return_value = "reset_token_123"

    # Request password reset
    response = client.post(
      "/v1/auth/password/forgot",
      json={"email": "forgot@example.com"},
    )

    assert response.status_code == 200
    data = response.json()
    # Message should be generic to prevent email enumeration
    assert (
      data["message"]
      == "If an account exists with this email, a password reset link has been sent."
    )

    # Verify user was looked up
    mock_get_user.assert_called_once_with("forgot@example.com", test_db)

    # Verify token was created
    mock_create_token.assert_called_once()
    token_args = mock_create_token.call_args
    assert token_args.kwargs["user_id"] == "user_forgot_123"
    assert token_args.kwargs["token_type"] == "password_reset"
    assert token_args.kwargs["hours"] == 1  # Default expiry

    # Verify email job config was built
    mock_deliver_email.assert_called_once()
    config_args = mock_deliver_email.call_args
    assert config_args.kwargs["email_type"] == "password_reset"
    assert config_args.kwargs["to_email"] == "forgot@example.com"
    assert config_args.kwargs["user_name"] == "Forgot User"
    assert config_args.kwargs["token"] == "reset_token_123"

  @pytest.mark.asyncio
  @patch.object(User, "get_by_email")
  async def test_forgot_password_nonexistent_user(self, mock_get_user, client, test_db):
    """Test password reset for non-existent email (should still return success)."""
    mock_get_user.return_value = None

    response = client.post(
      "/v1/auth/password/forgot",
      json={"email": "nonexistent@example.com"},
    )

    assert response.status_code == 200
    data = response.json()
    # Same message for security (prevent email enumeration)
    assert (
      data["message"]
      == "If an account exists with this email, a password reset link has been sent."
    )

  @pytest.mark.asyncio
  @patch.object(User, "get_by_email")
  async def test_forgot_password_inactive_user(self, mock_get_user, client, test_db):
    """Test password reset for inactive user (should not send email)."""
    mock_user = Mock(spec=User)
    mock_user.is_active = False
    mock_get_user.return_value = mock_user

    response = client.post(
      "/v1/auth/password/forgot",
      json={"email": "inactive@example.com"},
    )

    assert response.status_code == 200
    data = response.json()
    # Same message for security
    assert (
      data["message"]
      == "If an account exists with this email, a password reset link has been sent."
    )

  @pytest.mark.asyncio
  async def test_forgot_password_invalid_email(self, client):
    """Test password reset with invalid email format."""
    response = client.post(
      "/v1/auth/password/forgot",
      json={"email": "not-an-email"},
    )

    assert response.status_code == 422  # Validation error

  @pytest.mark.asyncio
  @patch.object(UserToken, "validate_token")
  @patch.object(User, "get_by_id")
  async def test_validate_reset_token_success(
    self, mock_get_user, mock_validate_token, client, test_db
  ):
    """Test successful reset token validation."""
    mock_validate_token.return_value = "user_validate_123"

    mock_user = Mock(spec=User)
    mock_user.email = "validate@example.com"
    mock_get_user.return_value = mock_user

    response = client.get(
      "/v1/auth/password/reset/validate",
      params={"token": "valid_reset_token"},
    )

    assert response.status_code == 200
    data = response.json()
    assert data["valid"] is True
    assert data["email"] == "va***@example.com"  # Masked email

  @pytest.mark.asyncio
  @patch.object(UserToken, "validate_token")
  async def test_validate_reset_token_invalid(
    self, mock_validate_token, client, test_db
  ):
    """Test validation of invalid reset token."""
    mock_validate_token.return_value = None

    response = client.get(
      "/v1/auth/password/reset/validate",
      params={"token": "invalid_reset_token"},
    )

    assert response.status_code == 200
    data = response.json()
    assert data["valid"] is False
    assert data["email"] is None

  @pytest.mark.asyncio
  @patch.object(UserToken, "validate_token")
  @patch.object(User, "get_by_id")
  async def test_validate_reset_token_email_masking(
    self, mock_get_user, mock_validate_token, client, test_db
  ):
    """Test that email is properly masked in validation response."""
    mock_validate_token.return_value = "user_mask"

    # Test various email formats
    test_cases = [
      ("longusername@example.com", "lo***@example.com"),
      ("ab@example.com", "***@example.com"),  # Only 2 chars, so masked completely
      ("a@example.com", "***@example.com"),
      ("test.user@sub.example.com", "te***@sub.example.com"),
    ]

    for email, expected_mask in test_cases:
      mock_user = Mock(spec=User)
      mock_user.email = email
      mock_get_user.return_value = mock_user

      response = client.get(
        "/v1/auth/password/reset/validate",
        params={"token": "token_for_masking"},
      )

      assert response.status_code == 200
      data = response.json()
      assert data["email"] == expected_mask

  @pytest.mark.asyncio
  @patch.object(UserToken, "verify_token")
  @patch.object(User, "get_by_id")
  @patch(
    "robosystems.routers.auth.password_reset.hash_password_async",
    new_callable=AsyncMock,
  )
  async def test_reset_password_success(
    self, mock_hash_password, mock_get_user, mock_verify_token, client, test_db
  ):
    """Test successful password reset."""
    mock_verify_token.return_value = ("user_reset_123", 0)

    mock_user = Mock(spec=User)
    mock_user.id = "user_reset_123"
    mock_user.email = "reset@example.com"
    mock_user.name = "Reset User"
    mock_user.is_active = True
    mock_user.email_verified = True
    mock_user.update = Mock()  # Mock the update method on the instance
    mock_get_user.return_value = mock_user

    mock_hash_password.return_value = "hashed_new_password"

    response = client.post(
      "/v1/auth/password/reset",
      json={
        "token": "valid_reset_token",
        "new_password": "NewS3cur3P@ssw0rd!",
      },
    )

    assert response.status_code == 200
    data = response.json()
    assert data["message"] == "Password reset successfully. You are now logged in."
    assert "token" in data  # JWT for auto-login
    assert data["user"]["id"] == "user_reset_123"
    assert data["user"]["email"] == "reset@example.com"

    # Verify token was verified
    mock_verify_token.assert_called_once_with(
      raw_token="valid_reset_token",
      token_type="password_reset",
      session=test_db,
      auto_commit=False,
    )

    # Verify password was hashed
    mock_hash_password.assert_called_once_with("NewS3cur3P@ssw0rd!")

    # Verify user was updated with new password
    mock_user.update.assert_called_once_with(
      test_db, auto_commit=False, password_hash="hashed_new_password"
    )

  @pytest.mark.asyncio
  @patch.object(UserToken, "verify_token")
  async def test_reset_password_invalid_token(self, mock_verify_token, client, test_db):
    """Test password reset with invalid token."""
    mock_verify_token.return_value = None

    response = client.post(
      "/v1/auth/password/reset",
      json={
        "token": "invalid_token",
        "new_password": "NewP@ssw0rd123",
      },
    )

    assert response.status_code == 400
    data = response.json()
    assert data["detail"] == "Invalid or expired reset token"

  @pytest.mark.asyncio
  @patch.object(UserToken, "verify_token")
  @patch.object(User, "get_by_id")
  async def test_reset_password_user_not_found(
    self, mock_get_user, mock_verify_token, client, test_db
  ):
    """Test password reset when user no longer exists."""
    mock_verify_token.return_value = ("deleted_user", 0)
    mock_get_user.return_value = None

    response = client.post(
      "/v1/auth/password/reset",
      json={
        "token": "orphaned_token",
        "new_password": "NewP@ssw0rd123",
      },
    )

    assert response.status_code == 400
    data = response.json()
    assert data["detail"] == "User not found"

  @pytest.mark.asyncio
  @patch.object(UserToken, "verify_token")
  @patch.object(User, "get_by_id")
  @patch(
    "robosystems.routers.auth.password_reset.hash_password_async",
    new_callable=AsyncMock,
  )
  async def test_reset_fails_whole_when_sessions_cannot_be_invalidated(
    self, mock_hash_password, mock_get_user, mock_verify_token, client, test_db
  ):
    """A reset that cannot invalidate the old sessions does not land at all."""
    mock_verify_token.return_value = "user_reset_500"

    mock_user = Mock(spec=User)
    mock_user.id = "user_reset_500"
    mock_user.email = "reset500@example.com"
    mock_user.name = "Reset User"
    mock_user.password_hash = "old_hash"
    mock_user.update = Mock()
    mock_user.invalidate_sessions = Mock(side_effect=RuntimeError("commit failed"))
    mock_get_user.return_value = mock_user
    mock_hash_password.return_value = "hashed_new_password"

    response = client.post(
      "/v1/auth/password/reset",
      json={"token": "valid_reset_token", "new_password": "NewS3cur3P@ssw0rd!"},
    )

    assert response.status_code == 500
    assert "token" not in response.json()

  @pytest.mark.asyncio
  async def test_reset_password_weak_password(self, client):
    """Test that weak passwords are rejected during reset."""
    response = client.post(
      "/v1/auth/password/reset",
      json={
        "token": "some_token",
        "new_password": "weak",  # Too short and simple
      },
    )

    assert response.status_code == 422  # Validation error

  @pytest.mark.asyncio
  @patch("robosystems.routers.auth.password_reset.deliver_email")
  @patch("robosystems.routers.auth.password_reset.detect_app_source")
  @patch.object(UserToken, "create_token")
  @patch.object(User, "get_by_email")
  async def test_forgot_password_app_detection(
    self,
    mock_get_user,
    mock_create_token,
    mock_detect_app,
    mock_deliver_email,
    client,
    test_db,
  ):
    """Test that app source is detected and passed to email service."""
    mock_user = Mock(spec=User)
    mock_user.id = "user_app"
    mock_user.email = "app@example.com"
    mock_user.name = "App User"
    mock_user.is_active = True
    mock_user.email_verified = True
    mock_get_user.return_value = mock_user

    mock_create_token.return_value = "token_app"
    mock_detect_app.return_value = "robosystems"

    response = client.post(
      "/v1/auth/password/forgot",
      json={"email": "app@example.com"},
      headers={"X-App-Source": "robosystems"},
    )

    assert response.status_code == 200

    # Verify app detection
    mock_detect_app.assert_called_once()

    # Verify correct app was passed to email job config
    config_args = mock_deliver_email.call_args
    assert config_args.kwargs["app"] == "robosystems"

  @pytest.mark.asyncio
  @patch("robosystems.routers.auth.password_reset.deliver_email")
  @patch("robosystems.routers.auth.password_reset.SecurityAuditLogger")
  @patch.object(UserToken, "create_token")
  @patch.object(User, "get_by_email")
  async def test_forgot_password_security_logging(
    self,
    mock_get_user,
    mock_create_token,
    mock_audit_logger,
    mock_deliver_email,
    client,
    test_db,
  ):
    """Test that password reset requests are logged for security."""
    # Test with existing user
    mock_user = Mock(spec=User)
    mock_user.id = "user_audit"
    mock_user.email = "audit@example.com"
    mock_user.name = "Audit User"
    mock_user.is_active = True
    mock_user.email_verified = True
    mock_get_user.return_value = mock_user

    mock_create_token.return_value = "token_audit"

    response = client.post(
      "/v1/auth/password/forgot",
      json={"email": "audit@example.com"},
      headers={"User-Agent": "Security Test"},
    )

    assert response.status_code == 200

    # Verify security event was logged
    mock_audit_logger.log_security_event.assert_called()
    log_args = mock_audit_logger.log_security_event.call_args
    assert log_args.kwargs["event_type"].value == "password_reset_requested"
    assert log_args.kwargs["risk_level"] == "medium"

  @pytest.mark.asyncio
  @patch("robosystems.routers.auth.password_reset.SecurityAuditLogger")
  @patch.object(UserToken, "verify_token")
  @patch.object(User, "get_by_id")
  async def test_reset_password_security_logging(
    self, mock_get_user, mock_verify_token, mock_audit_logger, client, test_db
  ):
    """Test that successful password resets are logged."""
    mock_verify_token.return_value = ("user_complete", 0)

    mock_user = Mock(spec=User)
    mock_user.id = "user_complete"
    mock_user.email = "complete@example.com"
    mock_user.name = "Complete User"
    mock_user.is_active = True
    mock_user.email_verified = True
    mock_user.update = Mock()  # Mock the update method on the instance
    mock_get_user.return_value = mock_user

    response = client.post(
      "/v1/auth/password/reset",
      json={
        "token": "complete_token",
        "new_password": "CompletedP@ssw0rd!",
      },
    )

    assert response.status_code == 200

    # Verify high-risk security event was logged
    mock_audit_logger.log_security_event.assert_called()
    log_args = mock_audit_logger.log_security_event.call_args
    assert log_args.kwargs["event_type"].value == "password_reset_completed"
    assert log_args.kwargs["user_id"] == "user_complete"
    assert log_args.kwargs["risk_level"] == "high"


class TestPasswordlessAccountGuard:
  """A NULL password_hash marks an IdP-governed account (SCIM-provisioned).

  The reset flow must never bootstrap a password onto one: the forgot step
  refuses to issue a token (behind the generic no-enumeration response), and
  the reset step refuses even a token that somehow exists, indistinguishably
  from an invalid token.
  """

  @pytest.mark.asyncio
  @patch.object(UserToken, "create_token")
  @patch.object(User, "get_by_email")
  async def test_forgot_password_passwordless_user_gets_no_token(
    self, mock_get_user, mock_create_token, client, test_db
  ):
    mock_user = Mock(spec=User)
    mock_user.id = "user_idp_123"
    mock_user.email = "staff@customer.example"
    mock_user.name = "IdP Staffer"
    mock_user.is_active = True
    mock_user.password_hash = None
    mock_get_user.return_value = mock_user

    response = client.post(
      "/v1/auth/password/forgot",
      json={"email": "staff@customer.example"},
    )

    assert response.status_code == 200
    # Same generic message as every other outcome (no enumeration).
    assert (
      response.json()["message"]
      == "If an account exists with this email, a password reset link has been sent."
    )
    mock_create_token.assert_not_called()

  @pytest.mark.asyncio
  @patch.object(UserToken, "verify_token")
  @patch.object(User, "get_by_id")
  async def test_reset_password_refused_for_passwordless_user(
    self, mock_get_user, mock_verify_token, client, test_db
  ):
    mock_verify_token.return_value = "user_idp_123"

    mock_user = Mock(spec=User)
    mock_user.id = "user_idp_123"
    mock_user.email = "staff@customer.example"
    mock_user.name = "IdP Staffer"
    mock_user.is_active = True
    mock_user.password_hash = None
    mock_user.update = Mock()
    mock_user.invalidate_sessions = Mock()
    mock_get_user.return_value = mock_user

    response = client.post(
      "/v1/auth/password/reset",
      json={
        "token": "somehow_minted_token",
        "new_password": "NewS3cur3P@ssw0rd!",
      },
    )

    # Indistinguishable from an invalid token.
    assert response.status_code == 400
    assert response.json()["detail"] == "Invalid or expired reset token"
    mock_user.update.assert_not_called()
    mock_user.invalidate_sessions.assert_not_called()


class TestResetSessionIssuance:
  """A reset mints a session only where login would not demand a passkey step."""

  @pytest.mark.asyncio
  @patch(
    "robosystems.routers.auth.password_reset.may_issue_session_without_login",
    return_value=False,
  )
  @patch.object(UserToken, "verify_token")
  @patch.object(User, "get_by_id")
  @patch(
    "robosystems.routers.auth.password_reset.hash_password_async",
    new_callable=AsyncMock,
  )
  async def test_reset_for_mfa_user_returns_no_session(
    self, mock_hash_password, mock_get_user, mock_verify_token, _gate, client
  ):
    mock_verify_token.return_value = ("user_mfa", 0)
    mock_user = Mock(spec=User)
    mock_user.id = "user_mfa"
    mock_user.email = "mfa@example.com"
    mock_user.name = "MFA User"
    mock_user.is_active = True
    mock_user.email_verified = True
    mock_user.update = Mock()
    mock_get_user.return_value = mock_user
    mock_hash_password.return_value = "hashed"

    response = client.post(
      "/v1/auth/password/reset",
      json={"token": "valid_reset_token", "new_password": "NewS3cur3P@ssw0rd!"},
    )

    assert response.status_code == 200
    data = response.json()
    assert data.get("token") is None
    assert data["message"] == "Password reset successfully. Sign in to continue."
    mock_user.update.assert_called_once()


class TestMayIssueSessionWithoutLogin:
  def _user(self, active=True):
    user = Mock(spec=User)
    user.id = "user_x"
    user.is_active = active
    return user

  def test_inactive_user_never_gets_a_session(self):
    from robosystems.routers.auth.utils import may_issue_session_without_login

    assert may_issue_session_without_login(Mock(), self._user(active=False)) is False

  def test_passkeys_disabled_allows_session(self):
    from robosystems.routers.auth.utils import may_issue_session_without_login

    with patch("robosystems.routers.auth.utils.env") as env:
      env.PASSKEYS_ENABLED = False
      assert may_issue_session_without_login(Mock(), self._user()) is True

  def test_enrolled_passkey_blocks_session(self):
    from robosystems.routers.auth.utils import may_issue_session_without_login

    with (
      patch("robosystems.routers.auth.utils.env") as env,
      patch("robosystems.models.core.UserPasskey.count_for_user", return_value=1),
    ):
      env.PASSKEYS_ENABLED = True
      assert may_issue_session_without_login(Mock(), self._user()) is False

  def test_forced_enrollment_blocks_session(self):
    from robosystems.routers.auth.utils import may_issue_session_without_login

    with (
      patch("robosystems.routers.auth.utils.env") as env,
      patch("robosystems.models.core.UserPasskey.count_for_user", return_value=0),
      patch(
        "robosystems.operations.passkeys.user_requires_mfa_enrollment",
        return_value=True,
      ),
    ):
      env.PASSKEYS_ENABLED = True
      assert may_issue_session_without_login(Mock(), self._user()) is False

  def test_no_second_factor_allows_session(self):
    from robosystems.routers.auth.utils import may_issue_session_without_login

    with (
      patch("robosystems.routers.auth.utils.env") as env,
      patch("robosystems.models.core.UserPasskey.count_for_user", return_value=0),
      patch(
        "robosystems.operations.passkeys.user_requires_mfa_enrollment",
        return_value=False,
      ),
    ):
      env.PASSKEYS_ENABLED = True
      assert may_issue_session_without_login(Mock(), self._user()) is True


class TestResetDropsUnprovenCredentials:
  """Which credentials survive a reset, against real rows."""

  def _reset(self, client, test_db, test_user, test_org, *, verified: bool):
    test_user.email_verified = verified
    test_user.password_hash = "old-hash"
    key, _ = UserAPIKey.create(test_user.id, "early key", session=test_db)
    UserPasskey.create(test_user.id, f"cred-{test_user.id}", b"pk", test_db)
    UserMfaRecoveryCode.create_set(test_user.id, test_db)
    invitation, _ = OrgInvitation.create_invitation(
      org_id=test_org.id,
      email=f"second-{test_user.id}@example.com".lower(),
      role=OrgRole.ADMIN,
      invited_by=test_user.id,
      session=test_db,
    )
    token = UserToken.create_token(
      user_id=test_user.id, token_type="password_reset", hours=1, session=test_db
    )
    with patch(
      "robosystems.routers.auth.password_reset.hash_password_async",
      AsyncMock(return_value="new-hash"),
    ):
      response = client.post(
        "/v1/auth/password/reset",
        json={"token": token, "new_password": "N3w!Str0ng#Passw0rd"},
      )
    assert response.status_code == 200, response.text
    test_db.expire_all()
    assert test_user.password_hash == "new-hash"
    return (
      key.is_active,
      UserPasskey.count_for_user(test_user.id, test_db),
      UserMfaRecoveryCode.remaining_count(test_user.id, test_db),
      invitation.status,
    )

  def test_unverified_account_keeps_only_the_new_password(
    self, client, test_db, test_user, test_org
  ):
    state = self._reset(client, test_db, test_user, test_org, verified=False)
    assert state == (False, 0, 0, "revoked")

  def test_verified_account_keeps_its_credentials(
    self, client, test_db, test_user, test_org
  ):
    state = self._reset(client, test_db, test_user, test_org, verified=True)
    assert state == (True, 1, 10, "pending")
