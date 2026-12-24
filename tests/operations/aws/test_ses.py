"""Tests for SES email service adapter."""

import smtplib
from unittest.mock import MagicMock, Mock, patch

import pytest
from botocore.exceptions import ClientError

from robosystems.config import env
from robosystems.operations.aws.ses import _FONTS_URL, SESEmailService, SMTPTransport


@pytest.fixture
def mock_ses_client():
  """Create a mock SES client."""
  return Mock()


@pytest.fixture
def ses_service(mock_ses_client):
  """Create SES email service with mocked client."""
  with patch("robosystems.operations.aws.ses.boto3") as mock_boto3:
    mock_boto3.client.return_value = mock_ses_client

    with patch("robosystems.operations.aws.ses.env") as mock_env:
      mock_env.AWS_REGION = "us-east-1"
      mock_env.EMAIL_FROM_ADDRESS = "noreply@example.com"
      mock_env.EMAIL_FROM_NAME = "Test"
      mock_env.ENVIRONMENT = "test"
      mock_env.ROBOLEDGER_URL = "https://roboledger.ai"
      mock_env.ROBOINVESTOR_URL = "https://roboinvestor.ai"
      mock_env.ROBOSYSTEMS_URL = "https://robosystems.ai"
      mock_env.SMTP_HOST = ""
      mock_env.EMAIL_TOKEN_EXPIRY_HOURS = 48
      mock_env.PASSWORD_RESET_TOKEN_EXPIRY_HOURS = 2

      service = SESEmailService()
      service.ses_client = mock_ses_client
      service.from_address = "noreply@example.com"
      return service


class TestSESEmailService:
  """Tests for SES email service functionality."""

  @pytest.mark.asyncio
  async def test_send_verification_email_success(self, ses_service, mock_ses_client):
    """Test sending verification email successfully."""
    mock_ses_client.send_email.return_value = {"MessageId": "msg-123"}

    result = await ses_service.send_verification_email(
      user_email="test@example.com",
      user_name="Test User",
      token="verification_token_123",
      app="roboledger",
    )

    assert result is True

    # Check SES send_email was called correctly
    mock_ses_client.send_email.assert_called_once()
    call_args = mock_ses_client.send_email.call_args

    # Verify source
    assert "noreply@example.com" in call_args.kwargs["Source"]

    # Verify destination
    assert call_args.kwargs["Destination"]["ToAddresses"] == ["test@example.com"]

    # Verify message content
    message = call_args.kwargs["Message"]
    assert "Verify your RoboLedger email" in message["Subject"]["Data"]
    assert "Test User" in message["Body"]["Html"]["Data"]
    assert "verification_token_123" in message["Body"]["Html"]["Data"]

    # Verify tags
    tags = call_args.kwargs["Tags"]
    assert any(
      tag["Name"] == "EmailType" and tag["Value"] == "email_verification"
      for tag in tags
    )

  @pytest.mark.asyncio
  async def test_send_password_reset_email_success(self, ses_service, mock_ses_client):
    """Test sending password reset email successfully."""
    mock_ses_client.send_email.return_value = {"MessageId": "msg-456"}

    result = await ses_service.send_password_reset_email(
      user_email="reset@example.com",
      user_name="Reset User",
      token="reset_token_456",
      app="roboinvestor",
    )

    assert result is True

    # Check SES send_email was called
    mock_ses_client.send_email.assert_called_once()
    call_args = mock_ses_client.send_email.call_args

    # Verify message content
    message = call_args.kwargs["Message"]
    assert "RoboInvestor password reset" in message["Subject"]["Data"]
    assert "Reset User" in message["Body"]["Html"]["Data"]
    assert "reset_token_456" in message["Body"]["Html"]["Data"]

  @pytest.mark.asyncio
  async def test_send_welcome_email_success(self, ses_service, mock_ses_client):
    """Test sending welcome email successfully."""
    mock_ses_client.send_email.return_value = {"MessageId": "msg-789"}

    result = await ses_service.send_welcome_email(
      user_email="welcome@example.com",
      user_name="Welcome User",
      app="robosystems",
    )

    assert result is True

    # Check message content
    call_args = mock_ses_client.send_email.call_args
    message = call_args.kwargs["Message"]
    assert "Welcome to RoboSystems" in message["Subject"]["Data"]
    assert "Welcome User" in message["Body"]["Html"]["Data"]
    assert "home" in message["Body"]["Html"]["Data"]

  @pytest.mark.asyncio
  async def test_send_email_changed_notice_goes_to_previous_address(
    self, ses_service, mock_ses_client
  ):
    """The change notice is a security email sent to the OLD address; it names
    the masked new address and warns the reader if they didn't do it."""
    mock_ses_client.send_email.return_value = {"MessageId": "msg-chg"}

    result = await ses_service.send_email_changed_notice(
      user_email="old@example.com",
      user_name="Old Owner",
      new_email="n***@example.com",
      app="robosystems",
    )

    assert result is True
    call_args = mock_ses_client.send_email.call_args
    assert call_args.kwargs["Destination"]["ToAddresses"] == ["old@example.com"]
    html = call_args.kwargs["Message"]["Body"]["Html"]["Data"]
    assert "n***@example.com" in html
    assert "changed" in call_args.kwargs["Message"]["Subject"]["Data"].lower()
    assert "didn't" in html or "contact support" in html.lower()

  @pytest.mark.asyncio
  async def test_email_change_confirmation_links_the_verify_page(
    self, ses_service, mock_ses_client
  ):
    """The confirmation goes to the new address and opens the verify page."""
    mock_ses_client.send_email.return_value = {"MessageId": "msg-cfm"}

    with patch.object(env, "LOGIN_HOME_APP", "robosystems"):
      result = await ses_service.send_email_change_confirmation(
        user_email="new@example.com",
        user_name="<b>Owner</b>",
        token="tok-change",
        app="roboledger",
      )

    assert result is True
    call_args = mock_ses_client.send_email.call_args
    assert call_args.kwargs["Destination"]["ToAddresses"] == ["new@example.com"]
    html = call_args.kwargs["Message"]["Body"]["Html"]["Data"]
    assert "https://robosystems.ai/auth/verify-email?token=tok-change" in html
    assert "return_to=roboledger" in html
    assert "<b>Owner</b>" not in html
    assert "confirm" in call_args.kwargs["Message"]["Subject"]["Data"].lower()

  @pytest.mark.asyncio
  async def test_email_change_requested_notice_goes_to_the_current_address(
    self, ses_service, mock_ses_client
  ):
    """The notice names the masked new address and says nothing has changed."""
    mock_ses_client.send_email.return_value = {"MessageId": "msg-req"}

    result = await ses_service.send_email_change_requested_notice(
      user_email="current@example.com",
      user_name="<b>Owner</b>",
      new_email="n***@example.com",
      app="robosystems",
    )

    assert result is True
    call_args = mock_ses_client.send_email.call_args
    assert call_args.kwargs["Destination"]["ToAddresses"] == ["current@example.com"]
    html = call_args.kwargs["Message"]["Body"]["Html"]["Data"]
    assert "n***@example.com" in html
    assert "keeps this address" in html
    assert "<b>Owner</b>" not in html
    assert "requested" in call_args.kwargs["Message"]["Subject"]["Data"].lower()

  @pytest.mark.asyncio
  async def test_send_email_changed_notice_escapes_user_name(
    self, ses_service, mock_ses_client
  ):
    """user_name is attacker-controllable on a takeover — it must be escaped
    so the very address change that triggered the email can't inject markup."""
    mock_ses_client.send_email.return_value = {"MessageId": "msg-chg2"}

    await ses_service.send_email_changed_notice(
      user_email="old@example.com",
      user_name="<script>alert(1)</script>",
      new_email="n***@example.com",
    )

    html = mock_ses_client.send_email.call_args.kwargs["Message"]["Body"]["Html"][
      "Data"
    ]
    assert "<script>" not in html
    assert "&lt;script&gt;" in html

  @pytest.mark.asyncio
  async def test_org_invitation_escapes_org_name(self, ses_service, mock_ses_client):
    mock_ses_client.send_email.return_value = {"MessageId": "msg-inv"}

    await ses_service.send_org_invitation_email(
      user_email="invitee@example.com",
      inviter_name="Pat",
      org_name='<a href="https://evil.example">Verify</a>',
      token="tok",
    )

    html = mock_ses_client.send_email.call_args.kwargs["Message"]["Body"]["Html"][
      "Data"
    ]
    assert 'evil.example">' not in html
    assert "&lt;a href=" in html

  @pytest.mark.asyncio
  async def test_send_email_with_client_error(self, ses_service, mock_ses_client):
    """Test handling of AWS client errors."""
    mock_ses_client.send_email.side_effect = ClientError(
      {"Error": {"Code": "MessageRejected", "Message": "Email address not verified"}},
      "SendEmail",
    )

    result = await ses_service.send_email(
      email_type="email_verification",
      to_email="error@example.com",
      template_data={"user_name": "Error User"},
    )

    assert result is False

  @pytest.mark.asyncio
  async def test_send_email_with_generic_exception(self, ses_service, mock_ses_client):
    """Test handling of generic exceptions."""
    mock_ses_client.send_email.side_effect = Exception("Unexpected error")

    result = await ses_service.send_email(
      email_type="password_reset",
      to_email="exception@example.com",
      template_data={"user_name": "Exception User"},
    )

    assert result is False

  @pytest.mark.asyncio
  async def test_no_from_address_configured(self):
    """Test behavior when from address is not configured."""
    with patch("robosystems.operations.aws.ses.env") as mock_env:
      mock_env.EMAIL_FROM_ADDRESS = ""
      mock_env.EMAIL_FROM_NAME = "Test"
      mock_env.ENVIRONMENT = "test"
      mock_env.AWS_REGION = "us-east-1"
      mock_env.ROBOLEDGER_URL = "https://roboledger.ai"
      mock_env.ROBOINVESTOR_URL = "https://roboinvestor.ai"
      mock_env.ROBOSYSTEMS_URL = "https://robosystems.ai"
      mock_env.SMTP_HOST = ""

      # Mock boto3 client
      with patch("robosystems.operations.aws.ses.boto3") as mock_boto3:
        mock_client = Mock()
        mock_boto3.client.return_value = mock_client

        service = SESEmailService()
        service.from_address = ""  # Simulate no address configured

        result = await service.send_verification_email(
          user_email="test@example.com",
          user_name="Test User",
          token="token123",
        )

        assert result is False
        # Should not try to send when no from address
        mock_client.send_email.assert_not_called()

  @pytest.mark.asyncio
  async def test_app_url_selection(self, ses_service, mock_ses_client):
    """Test that correct app URLs are used for different apps."""
    mock_ses_client.send_email.return_value = {"MessageId": "msg-app"}

    # Test roboledger
    await ses_service.send_verification_email(
      user_email="test@example.com",
      user_name="Test",
      token="token1",
      app="roboledger",
    )

    call_args = mock_ses_client.send_email.call_args
    message = call_args.kwargs["Message"]
    assert "roboledger" in message["Body"]["Html"]["Data"].lower()

    # Reset mock
    mock_ses_client.reset_mock()
    mock_ses_client.send_email.return_value = {"MessageId": "msg-app2"}

    # Test roboinvestor
    await ses_service.send_verification_email(
      user_email="test@example.com",
      user_name="Test",
      token="token2",
      app="roboinvestor",
    )

    call_args = mock_ses_client.send_email.call_args
    message = call_args.kwargs["Message"]
    assert "roboinvestor" in message["Body"]["Html"]["Data"].lower()

  @pytest.mark.asyncio
  async def test_default_app_fallback(self, ses_service, mock_ses_client):
    """Test that unknown app names fall back to roboledger."""
    mock_ses_client.send_email.return_value = {"MessageId": "msg-default"}

    await ses_service.send_verification_email(
      user_email="test@example.com",
      user_name="Test",
      token="token_default",
      app="unknown_app",
    )

    call_args = mock_ses_client.send_email.call_args
    message = call_args.kwargs["Message"]
    # Should fall back to robosystems (default app)
    assert "robosystems" in message["Body"]["Html"]["Data"].lower()

  @pytest.mark.asyncio
  async def test_email_environment_included(self, mock_ses_client):
    """Test that environment is included in SES tags."""
    with patch("robosystems.operations.aws.ses.env") as mock_env:
      mock_env.ENVIRONMENT = "staging"
      mock_env.EMAIL_TOKEN_EXPIRY_HOURS = 48
      mock_env.PASSWORD_RESET_TOKEN_EXPIRY_HOURS = 2
      mock_env.AWS_REGION = "us-east-1"
      mock_env.EMAIL_FROM_ADDRESS = "noreply@example.com"
      mock_env.EMAIL_FROM_NAME = "Test"
      mock_env.ROBOLEDGER_URL = "https://roboledger.ai"
      mock_env.ROBOINVESTOR_URL = "https://roboinvestor.ai"
      mock_env.ROBOSYSTEMS_URL = "https://robosystems.ai"
      mock_env.SMTP_HOST = ""

      mock_ses_client.send_email.return_value = {"MessageId": "msg-env"}

      # Mock boto3 to avoid real AWS calls
      with patch("robosystems.operations.aws.ses.boto3") as mock_boto3:
        mock_boto3.client.return_value = mock_ses_client

        # Re-initialize to pick up new env
        service = SESEmailService()
        service.ses_client = mock_ses_client
        service.from_address = "noreply@example.com"

        await service.send_email(
          email_type="email_verification",
          to_email="env@example.com",
          template_data={"user_name": "Env User"},
        )

        call_args = mock_ses_client.send_email.call_args
        tags = call_args.kwargs["Tags"]

        # Check environment tag
        assert any(
          tag["Name"] == "Environment" and tag["Value"] == "staging" for tag in tags
        )

  @patch("robosystems.operations.aws.ses.logger")
  @pytest.mark.asyncio
  async def test_logging_on_success(self, mock_logger, ses_service, mock_ses_client):
    """Test that successful sends are logged."""
    mock_ses_client.send_email.return_value = {"MessageId": "msg-log-success"}

    await ses_service.send_verification_email(
      user_email="log@example.com",
      user_name="Log User",
      token="token_log",
    )

    # Check info log was called
    mock_logger.info.assert_called()
    log_call = mock_logger.info.call_args[0][0]
    assert "email_verification" in log_call
    assert "log@example.com" in log_call
    assert "msg-log-success" in log_call

  @patch("robosystems.operations.aws.ses.logger")
  @pytest.mark.asyncio
  async def test_logging_on_failure(self, mock_logger, ses_service, mock_ses_client):
    """Test that failures are logged."""
    mock_ses_client.send_email.side_effect = ClientError(
      {"Error": {"Code": "MessageRejected", "Message": "Bad request"}},
      "SendEmail",
    )

    await ses_service.send_email(
      email_type="password_reset",
      to_email="fail@example.com",
      template_data={"user_name": "Fail User"},
    )

    # Check error log was called
    mock_logger.error.assert_called()
    log_call = mock_logger.error.call_args[0][0]
    assert "password_reset" in log_call or "SES rejected" in log_call
    assert "fail@example.com" in log_call


class TestCapacityWarningEmail:
  """Tests for capacity warning email template."""

  @pytest.mark.asyncio
  async def test_approaching_template(self, ses_service, mock_ses_client):
    """Test approaching capacity email renders correctly."""
    mock_ses_client.send_email.return_value = {"MessageId": "msg-cap"}

    result = await ses_service.send_capacity_warning_email(
      user_email="user@example.com",
      user_name="Test User",
      graph_id="kg_test123",
      tier="ladybug-standard",
      usage_percentage=85.0,
      used_gb=17.0,
      limit_gb=20.0,
      instance_status="approaching",
      databases=[
        {"graph_id": "kg_test123", "is_parent": True, "size_mb": 15000.0},
        {"graph_id": "kg_test123_dev", "is_parent": False, "size_mb": 2000.0},
      ],
    )

    assert result is True

    call_args = mock_ses_client.send_email.call_args
    message = call_args.kwargs["Message"]

    # Check subject
    assert "85%" in message["Subject"]["Data"]
    assert "storage capacity" in message["Subject"]["Data"]

    # Check HTML body
    html = message["Body"]["Html"]["Data"]
    assert "kg_test123" in html
    assert "17.0 GB" in html
    assert "20 GB" in html
    assert "Approaching Limit" in html
    assert "kg_test123_dev" in html

    # Check plain text
    text = message["Body"]["Text"]["Data"]
    assert "85%" in text
    assert "kg_test123" in text

  @pytest.mark.asyncio
  async def test_over_limit_template(self, ses_service, mock_ses_client):
    """Test over limit email includes performance warning."""
    mock_ses_client.send_email.return_value = {"MessageId": "msg-over"}

    result = await ses_service.send_capacity_warning_email(
      user_email="user@example.com",
      user_name="Test User",
      graph_id="kg_over",
      tier="ladybug-standard",
      usage_percentage=110.0,
      used_gb=22.0,
      limit_gb=20.0,
      instance_status="over_limit",
      databases=[
        {"graph_id": "kg_over", "is_parent": True, "size_mb": 22000.0},
      ],
    )

    assert result is True

    call_args = mock_ses_client.send_email.call_args
    message = call_args.kwargs["Message"]
    html = message["Body"]["Html"]["Data"]

    assert "Over Limit" in html
    assert "performance may degrade" in html
    assert "110%" in message["Subject"]["Data"]

    text = message["Body"]["Text"]["Data"]
    assert "WARNING" in text

  @pytest.mark.asyncio
  async def test_capacity_email_tags(self, ses_service, mock_ses_client):
    """Test that capacity warning emails have correct SES tags."""
    mock_ses_client.send_email.return_value = {"MessageId": "msg-tags"}

    await ses_service.send_capacity_warning_email(
      user_email="user@example.com",
      user_name="Test User",
      graph_id="kg_tags",
      tier="ladybug-standard",
      usage_percentage=85.0,
      used_gb=17.0,
      limit_gb=20.0,
      instance_status="approaching",
      databases=[],
    )

    call_args = mock_ses_client.send_email.call_args
    tags = call_args.kwargs["Tags"]
    assert any(
      tag["Name"] == "EmailType" and tag["Value"] == "capacity_warning" for tag in tags
    )


class TestAuthLinkTargets:
  """Auth action links always target the login home."""

  def _html(self, mock_ses_client):
    return mock_ses_client.send_email.call_args.kwargs["Message"]["Body"]["Html"][
      "Data"
    ]

  @pytest.mark.asyncio
  async def test_auth_links_target_login_home(self, ses_service, mock_ses_client):
    mock_ses_client.send_email.return_value = {"MessageId": "msg-2"}

    with patch.object(env, "LOGIN_HOME_APP", "robosystems"):
      await ses_service.send_verification_email(
        user_email="test@example.com",
        user_name="Test",
        token="tok2",
        app="roboledger",
      )
      html = self._html(mock_ses_client)
      assert "https://robosystems.ai/auth/verify-email?token=tok2" in html
      assert "return_to=roboledger" in html
      # Branding stays per-app
      assert "RoboLedger" in html

      mock_ses_client.reset_mock()
      mock_ses_client.send_email.return_value = {"MessageId": "msg-3"}
      await ses_service.send_password_reset_email(
        user_email="test@example.com",
        user_name="Test",
        token="tok3",
        app="roboinvestor",
      )
      html = self._html(mock_ses_client)
      assert "https://robosystems.ai/auth/reset-password?token=tok3" in html
      assert "return_to=roboinvestor" in html

      mock_ses_client.reset_mock()
      mock_ses_client.send_email.return_value = {"MessageId": "msg-4"}
      await ses_service.send_org_invitation_email(
        user_email="new@example.com",
        inviter_name="Inviter",
        org_name="Test Org",
        token="tok4",
        app="roboledger",
      )
      html = self._html(mock_ses_client)
      assert "https://robosystems.ai/register?invite=tok4" in html
      assert "return_to=roboledger" in html

  @pytest.mark.asyncio
  async def test_login_home_link_carries_no_return_to(
    self, ses_service, mock_ses_client
  ):
    """A single-app deployment is its own login home — no bridge hop to add."""
    mock_ses_client.send_email.return_value = {"MessageId": "msg-1"}

    with patch.object(env, "LOGIN_HOME_APP", "robosystems"):
      await ses_service.send_verification_email(
        user_email="test@example.com",
        user_name="Test",
        token="tok1",
        app="robosystems",
      )

    html = self._html(mock_ses_client)
    assert "https://robosystems.ai/auth/verify-email?token=tok1" in html
    assert "return_to" not in html

  @pytest.mark.asyncio
  async def test_welcome_link_targets_the_originating_app(
    self, ses_service, mock_ses_client
  ):
    """Welcome is not an auth action — it lands in the app the user signed up for."""
    mock_ses_client.send_email.return_value = {"MessageId": "msg-5"}

    await ses_service.send_welcome_email(
      user_email="test@example.com",
      user_name="Test",
      app="roboledger",
    )

    html = self._html(mock_ses_client)
    assert "https://roboledger.ai/home" in html
    assert "return_to" not in html


class TestPasskeyEnrolledEmail:
  """The enrollment security notification must not render attacker HTML."""

  def _html(self, mock_ses_client):
    return mock_ses_client.send_email.call_args.kwargs["Message"]["Body"]["Html"][
      "Data"
    ]

  @pytest.mark.asyncio
  async def test_sends_with_passkey_name(self, ses_service, mock_ses_client):
    mock_ses_client.send_email.return_value = {"MessageId": "msg-1"}

    result = await ses_service.send_passkey_enrolled_email(
      user_email="test@example.com",
      user_name="Test",
      passkey_name="MacBook Touch ID",
      app="robosystems",
    )

    assert result is True
    html_body = self._html(mock_ses_client)
    assert "MacBook Touch ID" in html_body
    assert "didn&#x27;t add this passkey" in html_body or "didn't add" in html_body

  @pytest.mark.asyncio
  async def test_user_controlled_fields_are_escaped(self, ses_service, mock_ses_client):
    """passkey_name and user_name are attacker-choosable in the exact
    scenario this email defends against — HTML must arrive inert."""
    mock_ses_client.send_email.return_value = {"MessageId": "msg-1"}

    await ses_service.send_passkey_enrolled_email(
      user_email="victim@example.com",
      user_name='<img src=x onerror="x">',
      passkey_name='</p><a href="https://evil.example">no action needed</a>',
      app="robosystems",
    )

    html_body = self._html(mock_ses_client)
    assert "https://evil.example" not in html_body or "&lt;a href" in html_body
    assert '<a href="https://evil.example">' not in html_body
    assert '<img src=x onerror="x">' not in html_body
    assert "&lt;/p&gt;&lt;a href=" in html_body


def _smtp_service(**smtp: object) -> SESEmailService:
  """A service built with SMTP settings in the environment; boto3 is patched
  so a stray SES client would be visible, not silently created."""
  with patch("robosystems.operations.aws.ses.boto3") as mock_boto3:
    with patch("robosystems.operations.aws.ses.env") as mock_env:
      mock_env.AWS_REGION = "us-east-1"
      mock_env.EMAIL_FROM_ADDRESS = "noreply@example.com"
      mock_env.EMAIL_FROM_NAME = "Test"
      mock_env.ENVIRONMENT = "dev"
      mock_env.ROBOLEDGER_URL = "https://roboledger.ai"
      mock_env.ROBOINVESTOR_URL = "https://roboinvestor.ai"
      mock_env.ROBOSYSTEMS_URL = "https://robosystems.ai"
      mock_env.LOGIN_HOME_APP = "robosystems"
      mock_env.EMAIL_TOKEN_EXPIRY_HOURS = 48
      mock_env.PASSWORD_RESET_TOKEN_EXPIRY_HOURS = 2
      mock_env.SMTP_HOST = smtp.get("host", "mailpit")
      mock_env.SMTP_PORT = smtp.get("port", 1025)
      mock_env.SMTP_USERNAME = smtp.get("username", "")
      mock_env.SMTP_PASSWORD = smtp.get("password", "")
      mock_env.SMTP_STARTTLS = smtp.get("starttls", False)
      service = SESEmailService()
    assert not mock_boto3.client.called
  return service


@pytest.mark.unit
class TestSMTPDelivery:
  """`SMTP_HOST` selects SMTP; the SES client is never built or called."""

  @pytest.mark.asyncio
  async def test_sends_the_rendered_message_over_smtp(self):
    service = _smtp_service()
    assert service.ses_client is None

    with patch("robosystems.operations.aws.ses.smtplib") as mock_smtplib:
      connection = MagicMock()
      mock_smtplib.SMTP.return_value.__enter__.return_value = connection
      result = await service.send_verification_email(
        user_email="user@example.com",
        user_name="Test User",
        token="token123",
      )

    assert result is True
    mock_smtplib.SMTP.assert_called_once_with("mailpit", 1025, timeout=10.0)
    assert not mock_smtplib.SMTP_SSL.called
    assert not connection.starttls.called
    assert not connection.login.called
    message = connection.send_message.call_args[0][0]
    assert message["To"] == "user@example.com"
    assert message["From"] == "Test <noreply@example.com>"
    assert "verify" in message["Subject"].lower()
    assert message["Message-ID"].endswith("@example.com>")
    parts = {part.get_content_type() for part in message.iter_parts()}
    assert parts == {"text/plain", "text/html"}
    assert "token123" in message.get_body(("html",)).get_content()

  @pytest.mark.asyncio
  async def test_smtp_failure_is_reported_not_raised(self):
    service = _smtp_service()
    with patch("robosystems.operations.aws.ses.smtplib") as mock_smtplib:
      mock_smtplib.SMTP.return_value.__enter__.return_value.send_message.side_effect = (
        smtplib.SMTPRecipientsRefused({"user@example.com": (550, b"no such user")})
      )
      result = await service.send_welcome_email(
        user_email="user@example.com", user_name="Test User"
      )
    assert result is False


@pytest.mark.unit
class TestSMTPTransport:
  """The connection shape follows the port and the settings."""

  def _send(self, transport: SMTPTransport, mock_smtplib: MagicMock) -> MagicMock:
    connection = MagicMock()
    mock_smtplib.SMTP.return_value.__enter__.return_value = connection
    mock_smtplib.SMTP_SSL.return_value.__enter__.return_value = connection
    transport.send(
      from_name="Test",
      from_address="noreply@example.com",
      to_email="user@example.com",
      subject="Hello",
      text="hello",
      html="<p>hello</p>",
    )
    return connection

  def test_starttls_and_login_on_a_submission_port(self):
    transport = SMTPTransport("relay.example.com", 587, "robot", "secret", True)
    with patch("robosystems.operations.aws.ses.smtplib") as mock_smtplib:
      connection = self._send(transport, mock_smtplib)
    mock_smtplib.SMTP.assert_called_once_with("relay.example.com", 587, timeout=10.0)
    connection.starttls.assert_called_once()
    connection.login.assert_called_once_with("robot", "secret")
    connection.send_message.assert_called_once()

  def test_port_465_is_implicit_tls_with_no_starttls(self):
    transport = SMTPTransport("relay.example.com", 465, "robot", "secret", True)
    with patch("robosystems.operations.aws.ses.smtplib") as mock_smtplib:
      connection = self._send(transport, mock_smtplib)
    assert mock_smtplib.SMTP_SSL.call_args[0] == ("relay.example.com", 465)
    assert not mock_smtplib.SMTP.called
    assert not connection.starttls.called
    connection.login.assert_called_once_with("robot", "secret")

  def test_starttls_off_sends_in_the_clear(self):
    transport = SMTPTransport("mailpit", 1025, "", "", False)
    with patch("robosystems.operations.aws.ses.smtplib") as mock_smtplib:
      connection = self._send(transport, mock_smtplib)
    assert not connection.starttls.called
    assert not connection.login.called
    connection.send_message.assert_called_once()


class TestEmailLayout:
  """The shared layout: dark in every client, branded per app, names escaped."""

  async def _html(self, ses_service, mock_ses_client, **kwargs) -> str:
    mock_ses_client.send_email.return_value = {"MessageId": "layout"}
    await ses_service.send_verification_email(
      **{"user_email": "u@example.com", "user_name": "U", "token": "t", **kwargs}
    )
    return mock_ses_client.send_email.call_args.kwargs["Message"]["Body"]["Html"][
      "Data"
    ]

  @pytest.mark.asyncio
  async def test_declares_a_dark_color_scheme(self, ses_service, mock_ses_client):
    html = await self._html(ses_service, mock_ses_client, app="robosystems")

    assert '<meta name="color-scheme" content="dark">' in html
    assert f'<link href="{_FONTS_URL}" rel="stylesheet">' in html

  @pytest.mark.asyncio
  async def test_logo_and_accent_follow_the_app(self, ses_service, mock_ses_client):
    ledger = await self._html(ses_service, mock_ses_client, app="roboledger")
    investor = await self._html(ses_service, mock_ses_client, app="roboinvestor")

    assert f"{ses_service.app_urls['roboledger']}/images/logos/roboledger.png" in ledger
    assert "#7C3AED" in ledger
    assert (
      f"{ses_service.app_urls['roboinvestor']}/images/logos/roboinvestor.png"
      in investor
    )
    assert "#047857" in investor

  @pytest.mark.asyncio
  async def test_unknown_app_gets_the_default_brand(self, ses_service, mock_ses_client):
    html = await self._html(ses_service, mock_ses_client, app="nope")

    assert "/images/logos/robosystems.png" in html
    assert "RoboSystems" in html

  @pytest.mark.asyncio
  async def test_verification_escapes_the_user_name(self, ses_service, mock_ses_client):
    html = await self._html(
      ses_service, mock_ses_client, user_name="<script>x</script>", app="robosystems"
    )

    assert "<script>x" not in html
    assert "&lt;script&gt;" in html
