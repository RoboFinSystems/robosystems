"""Tests for environment variable validation."""

from unittest.mock import patch

import pytest

from robosystems.config.validation import (
  ConfigValidationError,
  EnvValidator,
)


class MockEnvConfig:
  """Mock environment configuration for testing."""

  def __init__(self):
    self.ENVIRONMENT = "dev"
    self.DATABASE_URL = "postgresql://localhost/test"
    self.JWT_SECRET_KEY = "test-secret-key-that-is-long-enough-for-security"
    self.AWS_REGION = "us-east-1"
    self.CONNECTION_CREDENTIALS_KEY = "test-encryption-key"
    self.AWS_S3_ACCESS_KEY_ID = None
    self.AWS_S3_SECRET_ACCESS_KEY = None
    self.AWS_ACCESS_KEY_ID = "test-access-key"
    self.AWS_SECRET_ACCESS_KEY = "test-secret-key"
    self.INTUIT_CLIENT_ID = None
    self.INTUIT_CLIENT_SECRET = None
    self.LBUG_DATABASE_PATH = "/tmp/lbug-dbs"
    self.GRAPH_API_URL = "http://localhost:8001"
    self.GRAPH_API_KEY = None
    self.JWT_ACCESS_TOKEN_EXPIRE_MINUTES = 30
    self.VALKEY_URL = "redis://localhost:6379"
    self.LOG_FILE_PATH = "stdout"
    self.DEBUG = False
    self.LBUG_ACCESS_PATTERN = "multi-tenant"
    self.RATE_LIMIT_ENABLED = True
    self.SECURITY_AUDIT_ENABLED = True
    self.EMAIL_VERIFICATION_ENABLED = True
    self.CAPTCHA_ENABLED = False
    self.BILLING_ENABLED = False
    # SSM reachability signals, healthy by default; the deployed-env assertion
    # in validation.py reads these.
    self.PARAMETER_STORE_AVAILABLE = True
    self.FEATURE_FLAGS_PRELOADED = True
    # A healthy boot preloaded every safety-critical flag by name. The
    # per-flag canary asserts membership, not value.
    self.PRELOADED_FEATURE_FLAG_NAMES = frozenset(
      EnvValidator.SAFETY_CRITICAL_FEATURE_FLAGS
    )


class TestParameterStoreReachability:
  """A deployed boot that could not read SSM would serve its whole life on code
  defaults — registration open, no rate limiting. It must refuse to start."""

  def _prod(self):
    cfg = MockEnvConfig()
    cfg.ENVIRONMENT = "prod"
    cfg.GRAPH_API_KEY = "k"
    return cfg

  def test_healthy_prod_passes(self):
    with patch("os.getenv", return_value=None):
      EnvValidator.validate_required_vars(self._prod())  # does not raise

  def test_param_store_unavailable_refuses_boot(self):
    cfg = self._prod()
    cfg.PARAMETER_STORE_AVAILABLE = False
    with patch("os.getenv", return_value=None):
      with pytest.raises(ConfigValidationError):
        EnvValidator.validate_required_vars(cfg)

  def test_no_flags_preloaded_refuses_boot(self):
    cfg = self._prod()
    cfg.FEATURE_FLAGS_PRELOADED = False
    with patch("os.getenv", return_value=None):
      with pytest.raises(ConfigValidationError):
        EnvValidator.validate_required_vars(cfg)

  def test_rate_limit_off_in_prod_refuses_boot(self):
    cfg = self._prod()
    cfg.RATE_LIMIT_ENABLED = False
    with patch("os.getenv", return_value=None):
      with pytest.raises(ConfigValidationError):
        EnvValidator.validate_required_vars(cfg)

  def test_one_safety_flag_absent_from_ssm_refuses_boot(self):
    """The batched SSM read returns only the parameters that exist, so a single
    safety-critical flag missing (here BILLING_ENABLED) passes the per-store
    checks and resolves silently to its permissive code default. The per-flag
    canary must catch it."""
    cfg = self._prod()
    cfg.PRELOADED_FEATURE_FLAG_NAMES = frozenset(
      f for f in EnvValidator.SAFETY_CRITICAL_FEATURE_FLAGS if f != "BILLING_ENABLED"
    )
    with patch("os.getenv", return_value=None):
      with pytest.raises(ConfigValidationError):
        EnvValidator.validate_required_vars(cfg)

  def test_a_safety_flag_present_but_false_is_accepted(self):
    """Presence is asserted, not value: `false` is a legitimate setting (e.g.
    USER_REGISTRATION_ENABLED off on staging). Membership is all that matters."""
    cfg = self._prod()
    # Every flag present; the canary must not fire on the values.
    cfg.PRELOADED_FEATURE_FLAG_NAMES = frozenset(
      EnvValidator.SAFETY_CRITICAL_FEATURE_FLAGS
    )
    with patch("os.getenv", return_value=None):
      EnvValidator.validate_required_vars(cfg)  # does not raise

  def test_dev_is_never_subject_to_the_reachability_assertion(self):
    cfg = MockEnvConfig()  # ENVIRONMENT="dev"
    cfg.PARAMETER_STORE_AVAILABLE = False
    cfg.FEATURE_FLAGS_PRELOADED = False
    cfg.PRELOADED_FEATURE_FLAG_NAMES = frozenset()
    cfg.RATE_LIMIT_ENABLED = False
    with patch("os.getenv", return_value=None):
      EnvValidator.validate_required_vars(cfg)  # does not raise


class TestSelfhost:
  """selfhost has no SSM, so the reachability assertion is not its; it is held
  to the deployed posture's required secrets."""

  def _selfhost(self):
    cfg = MockEnvConfig()
    cfg.ENVIRONMENT = "selfhost"
    cfg.PARAMETER_STORE_AVAILABLE = False
    cfg.FEATURE_FLAGS_PRELOADED = False
    cfg.PRELOADED_FEATURE_FLAG_NAMES = frozenset()
    cfg.RATE_LIMIT_ENABLED = False
    return cfg

  def test_boots_without_ssm(self):
    with patch("os.getenv", return_value=None):
      EnvValidator.validate_required_vars(self._selfhost())  # does not raise

  def test_requires_the_credentials_key(self):
    cfg = self._selfhost()
    cfg.CONNECTION_CREDENTIALS_KEY = ""
    with pytest.raises(ConfigValidationError):
      EnvValidator.validate_required_vars(cfg)

  def test_refuses_the_example_jwt_placeholder(self):
    cfg = self._selfhost()
    cfg.JWT_SECRET_KEY = "your-random-32-byte-jwt-secret-key-here"
    with pytest.raises(ConfigValidationError):
      EnvValidator.validate_required_vars(cfg)

  @staticmethod
  def _env(admin_key):
    return lambda name, default=None: admin_key if name == "ADMIN_API_KEY" else default

  @pytest.mark.parametrize("admin_key", ["dev-admin-key-for-testing-only", "short"])
  def test_refuses_a_placeholder_or_weak_admin_key(self, admin_key, caplog):
    with patch("os.getenv", side_effect=self._env(admin_key)):
      with pytest.raises(ConfigValidationError):
        EnvValidator.validate_required_vars(self._selfhost())
    assert "ADMIN_API_KEY" in caplog.text

  @pytest.mark.parametrize("admin_key", [None, "", "a" * 64])
  def test_accepts_a_generated_admin_key_or_none(self, admin_key):
    with patch("os.getenv", side_effect=self._env(admin_key)):
      EnvValidator.validate_required_vars(self._selfhost())  # does not raise

  def test_development_keeps_the_example_admin_key(self):
    with patch("os.getenv", side_effect=self._env("dev-admin-key-for-testing-only")):
      EnvValidator.validate_required_vars(MockEnvConfig())  # does not raise

  def test_an_unknown_environment_still_fails_closed(self):
    cfg = self._selfhost()
    cfg.ENVIRONMENT = "prodd"
    with pytest.raises(ConfigValidationError):
      EnvValidator.validate_required_vars(cfg)


class TestConfigValidationError:
  """Test suite for ConfigValidationError exception."""

  def test_exception_creation(self):
    """Test creating ConfigValidationError."""
    error = ConfigValidationError("Test error message")
    assert str(error) == "Test error message"

  def test_exception_inheritance(self):
    """Test that ConfigValidationError inherits from Exception."""
    error = ConfigValidationError("Test")
    assert isinstance(error, Exception)


class TestEnvValidator:
  """Test suite for EnvValidator class."""

  def test_validate_required_vars_dev_environment(self):
    """Test validation passes in dev environment with minimal config."""
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "dev"

    with patch("robosystems.config.validation.logger") as mock_logger:
      # Should not raise exception in dev
      EnvValidator.validate_required_vars(env_config)

      # Check for warnings about missing features
      warning_calls = [call[0][0] for call in mock_logger.warning.call_args_list]
      assert any("INTUIT_CLIENT_ID" in msg for msg in warning_calls)

  def test_validate_required_vars_prod_environment_success(self):
    """Test successful validation in production environment."""
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.GRAPH_API_KEY = "test-api-key"

    with patch("os.getenv", return_value=None):  # No explicit GRAPH_API_URL set
      with patch("robosystems.config.validation.logger") as mock_logger:
        EnvValidator.validate_required_vars(env_config)

        mock_logger.info.assert_called_with("Configuration validation passed")

  def test_validate_required_vars_prod_missing_database_url(self):
    """Test validation fails when DATABASE_URL is missing in production."""
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.DATABASE_URL = None

    with patch("os.getenv", return_value=None):  # No explicit GRAPH_API_URL set
      with pytest.raises(ConfigValidationError) as exc_info:
        EnvValidator.validate_required_vars(env_config)

      # The error message might contain multiple errors
      error_msg = str(exc_info.value)
      # Either the error message is about DATABASE_URL or multiple errors
      assert "errors" in error_msg or "DATABASE_URL" in error_msg

  def test_validate_required_vars_prod_invalid_jwt_secret(self):
    """Test validation fails with development JWT secret in production."""
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.JWT_SECRET_KEY = "dev-jwt-secret"

    with patch("os.getenv", return_value=None):  # No explicit GRAPH_API_URL set
      with pytest.raises(ConfigValidationError):
        EnvValidator.validate_required_vars(env_config)

  def test_validate_required_vars_prod_short_jwt_secret(self):
    """Test validation fails with short JWT secret in production."""
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.JWT_SECRET_KEY = "short"

    with patch("os.getenv", return_value=None):  # No explicit GRAPH_API_URL set
      with pytest.raises(ConfigValidationError):
        EnvValidator.validate_required_vars(env_config)

  def test_scoped_process_is_held_to_what_it_uses(self, monkeypatch):
    """The Graph API runs without the application's secrets and still boots."""
    monkeypatch.setenv("SECRETS_SCOPE", "graph-api,valkey")
    monkeypatch.delenv("GRAPH_API_URL", raising=False)
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.GRAPH_API_KEY = "test-api-key"
    env_config.DATABASE_URL = ""
    env_config.JWT_SECRET_KEY = ""
    env_config.CONNECTION_CREDENTIALS_KEY = ""

    EnvValidator.validate_required_vars(env_config)

  def test_scoped_process_boots_with_every_application_feature_on(self, monkeypatch):
    """Production shape: the features are on and their secrets are not here.

    A graph instance reads the same feature flags as the API. None of them may
    refuse its boot over a secret the scope keeps from it.
    """
    monkeypatch.setenv("SECRETS_SCOPE", "graph-api,valkey")
    monkeypatch.delenv("GRAPH_API_URL", raising=False)
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.GRAPH_API_KEY = "test-api-key"
    for secret in (
      "DATABASE_URL",
      "JWT_SECRET_KEY",
      "CONNECTION_CREDENTIALS_KEY",
      "STRIPE_SECRET_KEY",
      "STRIPE_WEBHOOK_SECRET",
      "SSO_OIDC_ISSUER",
      "SSO_OIDC_CLIENT_ID",
      "SSO_OIDC_CLIENT_SECRET",
    ):
      setattr(env_config, secret, "")
    for flag in (
      "BILLING_ENABLED",
      "SSO_OIDC_ENABLED",
      "SCIM_ENABLED",
      "PASSKEYS_ENABLED",
      "MFA_ENFORCEMENT_ENABLED",
      "CONNECTION_PLAID_ENABLED",
      "CONNECTION_MERCURY_ENABLED",
    ):
      setattr(env_config, flag, True)
    # Even a failed flag preload is the API's concern, not a reason to take a
    # customer's database offline.
    env_config.PARAMETER_STORE_AVAILABLE = False
    env_config.FEATURE_FLAGS_PRELOADED = False
    env_config.RATE_LIMIT_ENABLED = False

    EnvValidator.validate_required_vars(env_config)

  def test_unscoped_process_with_billing_on_still_needs_stripe(self, monkeypatch):
    monkeypatch.delenv("SECRETS_SCOPE", raising=False)
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.GRAPH_API_KEY = "test-api-key"
    env_config.BILLING_ENABLED = True
    env_config.STRIPE_SECRET_KEY = ""
    env_config.STRIPE_WEBHOOK_SECRET = ""

    with patch("os.getenv", return_value=None):
      with pytest.raises(ConfigValidationError):
        EnvValidator.validate_required_vars(env_config)

  def test_scoped_process_still_needs_its_own_key(self, monkeypatch):
    monkeypatch.setenv("SECRETS_SCOPE", "graph-api,valkey")
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.GRAPH_API_KEY = None

    with pytest.raises(ConfigValidationError):
      EnvValidator.validate_required_vars(env_config)

  def test_unscoped_process_still_needs_the_signing_key(self, monkeypatch):
    monkeypatch.delenv("SECRETS_SCOPE", raising=False)
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.GRAPH_API_KEY = "test-api-key"
    env_config.JWT_SECRET_KEY = ""

    with pytest.raises(ConfigValidationError):
      EnvValidator.validate_required_vars(env_config)

  def test_oidc_enabled_without_connection_fails(self):
    """An enabled OIDC surface with a missing connection must fail at boot."""
    env_config = MockEnvConfig()
    env_config.SSO_OIDC_ENABLED = True
    env_config.SSO_OIDC_ISSUER = ""
    env_config.SSO_OIDC_CLIENT_ID = ""
    env_config.SSO_OIDC_CLIENT_SECRET = ""

    with pytest.raises(ConfigValidationError):
      EnvValidator.validate_required_vars(env_config)

  def test_oidc_enabled_with_full_connection_passes(self):
    env_config = MockEnvConfig()
    env_config.SSO_OIDC_ENABLED = True
    env_config.SSO_OIDC_ISSUER = "https://org.okta.example"
    env_config.SSO_OIDC_CLIENT_ID = "client-id"
    env_config.SSO_OIDC_CLIENT_SECRET = "client-secret"

    with patch("robosystems.config.validation.logger"):
      EnvValidator.validate_required_vars(env_config)

  def test_password_auth_off_without_oidc_fails(self):
    """A deployment with no login method at all is a boot-time config error."""
    env_config = MockEnvConfig()
    env_config.PASSWORD_AUTH_ENABLED = False
    env_config.SSO_OIDC_ENABLED = False

    with pytest.raises(ConfigValidationError):
      EnvValidator.validate_required_vars(env_config)

  # The ConfigValidationError message is deliberately generic (details go to
  # logs), so each rejection test below is paired with a passing twin that
  # differs only in the value under test — that's what pins causality.

  def _prod_oidc_config(self, issuer: str) -> MockEnvConfig:
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.GRAPH_API_URL = None  # prod rejects an explicit URL
    env_config.SSO_OIDC_ENABLED = True
    env_config.SSO_OIDC_ISSUER = issuer
    env_config.SSO_OIDC_CLIENT_ID = "client-id"
    env_config.SSO_OIDC_CLIENT_SECRET = "client-secret"
    return env_config

  def test_oidc_deployed_requires_https_issuer(self):
    """Outside local development the issuer must be https."""
    env_config = self._prod_oidc_config("http://org.okta.example")

    with patch("os.getenv", return_value=None):
      with pytest.raises(ConfigValidationError):
        EnvValidator.validate_required_vars(env_config)

  def test_oidc_deployed_https_issuer_passes(self):
    env_config = self._prod_oidc_config("https://org.okta.example")

    with (
      patch("os.getenv", return_value=None),
      patch("robosystems.config.validation.logger"),
    ):
      EnvValidator.validate_required_vars(env_config)

  def test_oidc_dev_allows_http_issuer(self):
    env_config = MockEnvConfig()  # ENVIRONMENT=dev
    env_config.SSO_OIDC_ENABLED = True
    env_config.SSO_OIDC_ISSUER = "http://localhost:9999"
    env_config.SSO_OIDC_CLIENT_ID = "client-id"
    env_config.SSO_OIDC_CLIENT_SECRET = "client-secret"

    with patch("robosystems.config.validation.logger"):
      EnvValidator.validate_required_vars(env_config)

  def test_oidc_issuer_with_query_rejected_everywhere(self):
    # Passing twin: test_oidc_enabled_with_full_connection_passes (clean
    # issuer, same dev environment).
    env_config = MockEnvConfig()
    env_config.SSO_OIDC_ENABLED = True
    env_config.SSO_OIDC_ISSUER = "https://org.okta.example?next=x"
    env_config.SSO_OIDC_CLIENT_ID = "client-id"
    env_config.SSO_OIDC_CLIENT_SECRET = "client-secret"

    with pytest.raises(ConfigValidationError):
      EnvValidator.validate_required_vars(env_config)

  def test_scim_default_role_owner_rejected(self):
    """IdP-provisioned users must never default to a privileged role."""
    env_config = MockEnvConfig()
    env_config.SCIM_ENABLED = True
    env_config.SSO_DEFAULT_ROLE = "owner"

    with pytest.raises(ConfigValidationError):
      EnvValidator.validate_required_vars(env_config)

  def test_scim_default_role_admin_allowed(self):
    env_config = MockEnvConfig()
    env_config.SCIM_ENABLED = True
    env_config.SSO_DEFAULT_ROLE = "admin"

    with patch("robosystems.config.validation.logger"):
      EnvValidator.validate_required_vars(env_config)

  def test_scim_deployed_requires_rate_limiting(self):
    """The OIDC/SCIM buckets are no-ops with rate limiting globally off."""
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.GRAPH_API_URL = None
    env_config.SCIM_ENABLED = True
    env_config.RATE_LIMIT_ENABLED = False

    with patch("os.getenv", return_value=None):
      with pytest.raises(ConfigValidationError):
        EnvValidator.validate_required_vars(env_config)

  def test_scim_deployed_with_rate_limiting_passes(self):
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.GRAPH_API_URL = None
    env_config.SCIM_ENABLED = True
    env_config.RATE_LIMIT_ENABLED = True

    with (
      patch("os.getenv", return_value=None),
      patch("robosystems.config.validation.logger"),
    ):
      EnvValidator.validate_required_vars(env_config)

  def test_dev_scim_without_rate_limiting_ok(self):
    env_config = MockEnvConfig()  # ENVIRONMENT=dev
    env_config.SCIM_ENABLED = True
    env_config.RATE_LIMIT_ENABLED = False

    with patch("robosystems.config.validation.logger"):
      EnvValidator.validate_required_vars(env_config)

  def test_scim_deployed_without_enterprise_org_id_warns(self):
    """Unpinned deployment: a warning (never an error — the org id only
    exists after the first bootstrap run, so boot must succeed unpinned)."""
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.GRAPH_API_URL = None
    env_config.SCIM_ENABLED = True
    env_config.RATE_LIMIT_ENABLED = True
    env_config.ENTERPRISE_ORG_ID = ""

    with (
      patch("os.getenv", return_value=None),
      patch("robosystems.config.validation.logger") as mock_logger,
    ):
      EnvValidator.validate_required_vars(env_config)
      warning_calls = [call[0][0] for call in mock_logger.warning.call_args_list]
      assert any("ENTERPRISE_ORG_ID" in msg for msg in warning_calls)

  def test_scim_deployed_with_enterprise_org_id_no_warning(self):
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.GRAPH_API_URL = None
    env_config.SCIM_ENABLED = True
    env_config.RATE_LIMIT_ENABLED = True
    env_config.ENTERPRISE_ORG_ID = "org_pinned123"

    with (
      patch("os.getenv", return_value=None),
      patch("robosystems.config.validation.logger") as mock_logger,
    ):
      EnvValidator.validate_required_vars(env_config)
      warning_calls = [call[0][0] for call in mock_logger.warning.call_args_list]
      assert not any("ENTERPRISE_ORG_ID" in msg for msg in warning_calls)

  def test_password_off_with_passkeys_on_passes(self):
    """Passwordless passkey login is a valid sole entrance (no-login twin)."""
    env_config = MockEnvConfig()
    env_config.PASSWORD_AUTH_ENABLED = False
    env_config.SSO_OIDC_ENABLED = False
    env_config.PASSKEYS_ENABLED = True

    with patch("robosystems.config.validation.logger"):
      EnvValidator.validate_required_vars(env_config)

  def test_mfa_enforcement_without_passkeys_rejected(self):
    env_config = MockEnvConfig()
    env_config.MFA_ENFORCEMENT_ENABLED = True
    env_config.PASSKEYS_ENABLED = False

    with pytest.raises(ConfigValidationError):
      EnvValidator.validate_required_vars(env_config)

  def test_mfa_enforcement_with_passkeys_passes(self):
    env_config = MockEnvConfig()
    env_config.MFA_ENFORCEMENT_ENABLED = True
    env_config.PASSKEYS_ENABLED = True

    with patch("robosystems.config.validation.logger"):
      EnvValidator.validate_required_vars(env_config)

  def _prod_passkeys_config(self) -> MockEnvConfig:
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.GRAPH_API_URL = None
    env_config.PASSKEYS_ENABLED = True
    env_config.get_passkey_rp_id = lambda: "robosystems.ai"
    env_config.get_passkey_origin = lambda: "https://robosystems.ai"
    return env_config

  def test_passkeys_deployed_without_rate_limiting_rejected(self):
    env_config = self._prod_passkeys_config()
    env_config.RATE_LIMIT_ENABLED = False

    with patch("os.getenv", return_value=None):
      with pytest.raises(ConfigValidationError):
        EnvValidator.validate_required_vars(env_config)

  def test_passkeys_deployed_without_rp_id_rejected(self):
    env_config = self._prod_passkeys_config()
    env_config.get_passkey_rp_id = lambda: ""

    with patch("os.getenv", return_value=None):
      with pytest.raises(ConfigValidationError):
        EnvValidator.validate_required_vars(env_config)

  def test_passkeys_deployed_without_origin_rejected(self):
    """RP ID and origin derive together; an explicit PASSKEY_RP_ID without a
    usable origin must fail at boot, not at first ceremony."""
    env_config = self._prod_passkeys_config()
    env_config.get_passkey_origin = lambda: ""

    with patch("os.getenv", return_value=None):
      with pytest.raises(ConfigValidationError):
        EnvValidator.validate_required_vars(env_config)

  def test_passkeys_deployed_with_rp_id_and_rate_limiting_passes(self):
    env_config = self._prod_passkeys_config()

    with (
      patch("os.getenv", return_value=None),
      patch("robosystems.config.validation.logger"),
    ):
      EnvValidator.validate_required_vars(env_config)

  def test_validate_required_vars_prod_no_s3_credentials_ok(self):
    """Test validation passes when S3 credentials are missing in production (uses IAM roles)."""
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.AWS_ACCESS_KEY_ID = None
    env_config.AWS_SECRET_ACCESS_KEY = None

    with patch("os.getenv", return_value=None):  # No explicit GRAPH_API_URL set
      # Should not raise - production uses IAM roles, no access keys needed
      EnvValidator.validate_required_vars(env_config)

  def test_validate_required_vars_s3_specific_credentials(self):
    """Test validation passes with S3-specific credentials."""
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.AWS_ACCESS_KEY_ID = None
    env_config.AWS_SECRET_ACCESS_KEY = None
    env_config.AWS_S3_ACCESS_KEY_ID = "s3-key"
    env_config.AWS_S3_SECRET_ACCESS_KEY = "s3-secret"

    with patch("os.getenv", return_value=None):  # No explicit GRAPH_API_URL set
      EnvValidator.validate_required_vars(env_config)

  def test_validate_required_vars_graph_api_key_warning(self):
    """Test warning for missing GRAPH_API_KEY in non-dev environment."""
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "staging"
    env_config.GRAPH_API_KEY = None

    with patch("robosystems.config.validation.logger") as mock_logger:
      EnvValidator.validate_required_vars(env_config)

      warning_calls = [call[0][0] for call in mock_logger.warning.call_args_list]
      assert any("GRAPH_API_KEY" in msg for msg in warning_calls)

  def test_validate_required_vars_staging_environment_success(self):
    """Staging enforces the same critical vars as prod and passes when all set."""
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "staging"
    env_config.GRAPH_API_KEY = "test-api-key"

    with patch("os.getenv", return_value=None):
      with patch("robosystems.config.validation.logger") as mock_logger:
        EnvValidator.validate_required_vars(env_config)
        mock_logger.info.assert_called_with("Configuration validation passed")

  def test_validate_required_vars_staging_missing_credentials_key(self):
    """Staging now fails when CONNECTION_CREDENTIALS_KEY is missing (was prod-only)."""
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "staging"
    env_config.GRAPH_API_KEY = "test-api-key"
    env_config.CONNECTION_CREDENTIALS_KEY = None

    with patch("os.getenv", return_value=None):
      with pytest.raises(ConfigValidationError) as exc_info:
        EnvValidator.validate_required_vars(env_config)

    error_msg = str(exc_info.value)
    assert "CONNECTION_CREDENTIALS_KEY" in error_msg or "errors" in error_msg

  def test_validate_urls_valid(self):
    """Test validation passes for valid URLs."""
    env_config = MockEnvConfig()
    errors = []

    EnvValidator._validate_urls(env_config, errors)

    assert len(errors) == 0

  def test_validate_urls_invalid_database_url(self):
    """Test validation fails for invalid DATABASE_URL."""
    env_config = MockEnvConfig()
    env_config.DATABASE_URL = "not-a-valid-url"
    errors = []

    EnvValidator._validate_urls(env_config, errors)

    assert len(errors) == 1
    assert "DATABASE_URL" in errors[0]
    assert "Invalid URL format" in errors[0]

  @patch("os.getenv")
  def test_validate_urls_graph_api_url_prod_error(self, mock_getenv):
    """Test that GRAPH_API_URL should not be set in production."""
    mock_getenv.return_value = "http://explicit-url.com"

    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.GRAPH_API_URL = "http://localhost:8001"
    errors = []

    EnvValidator._validate_urls(env_config, errors)

    assert len(errors) == 1
    assert "GRAPH_API_URL" in errors[0]
    assert "Should not be explicitly set in production" in errors[0]

  @patch("os.getenv")
  def test_validate_urls_graph_api_url_prod_default_ok(self, mock_getenv):
    """Test that default GRAPH_API_URL is fine in production."""
    mock_getenv.return_value = None  # Not explicitly set

    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.GRAPH_API_URL = "http://default-value"
    errors = []

    EnvValidator._validate_urls(env_config, errors)

    assert len(errors) == 0

  @patch("os.getenv")
  def test_validate_paths_existing(self, mock_path):
    """Test validation for existing paths."""
    mock_path.exists.return_value = True
    env_config = MockEnvConfig()
    warnings = []

    EnvValidator._validate_paths(env_config, warnings)

    assert len(warnings) == 0

  @patch("os.getenv")
  def test_validate_paths_missing_parent(self, mock_path):
    """Test validation warns when parent directory is missing."""
    mock_path.exists.return_value = False
    mock_path.dirname.return_value = "/missing/parent"

    env_config = MockEnvConfig()
    env_config.LBUG_DATABASE_PATH = "/missing/parent/lbug"
    warnings = []

    EnvValidator._validate_paths(env_config, warnings)

    assert len(warnings) == 1
    assert "LBUG_DATABASE_PATH" in warnings[0]
    assert "parent directory is missing" in warnings[0]

  @patch("os.getenv")
  def test_validate_paths_stdout_stderr_ignored(self, mock_path):
    """Test that stdout/stderr paths are not validated."""
    env_config = MockEnvConfig()
    env_config.LOG_FILE_PATH = "stdout"
    warnings = []

    EnvValidator._validate_paths(env_config, warnings)

    assert len(warnings) == 0
    mock_path.exists.assert_not_called()

  def test_validate_startup_success(self):
    """Test successful startup validation."""
    env_config = MockEnvConfig()

    result = EnvValidator.validate_startup(env_config)

    assert result is True

  def test_validate_startup_failure(self):
    """Test failed startup validation."""
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.DATABASE_URL = None

    with patch("robosystems.config.validation.logger") as mock_logger:
      result = EnvValidator.validate_startup(env_config)

      assert result is False
      mock_logger.error.assert_called()

  def test_get_config_summary(self):
    """Test getting configuration summary."""
    env_config = MockEnvConfig()
    env_config.INTUIT_CLIENT_ID = "intuit-id"
    env_config.GRAPH_API_KEY = "lbug-key"

    summary = EnvValidator.get_config_summary(env_config)

    assert summary["environment"] == "dev"
    assert summary["debug"] is False
    assert summary["features"]["quickbooks"] is True
    assert summary["features"]["sec"] is True
    assert summary["database"]["type"] == "postgresql"
    assert summary["database"]["configured"] is True
    assert summary["ladybug"]["access_pattern"] == "multi-tenant"
    assert summary["ladybug"]["api_key_configured"] is True
    assert summary["security"]["rate_limiting"] is True
    assert summary["security"]["audit_logging"] is True
    # Billing plan config is validated at startup rather than only on first
    # checkout, so a malformed plan surfaces before a customer finds it.
    assert summary["billing"]["config_valid"] is True
    assert summary["billing"]["issues"] == []
    assert summary["billing"]["billing_plans"] > 0


class TestIntegrationScenarios:
  """Test integration scenarios for validation."""

  def test_complete_prod_validation_success(self):
    """Test complete validation success in production."""
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.GRAPH_API_KEY = "prod-key"
    env_config.INTUIT_CLIENT_ID = "intuit-prod"
    env_config.INTUIT_CLIENT_SECRET = "intuit-secret"

    with patch("os.getenv", return_value=None):  # No explicit GRAPH_API_URL set
      with patch("robosystems.config.validation.logger") as mock_logger:
        EnvValidator.validate_required_vars(env_config)

        # Should pass with only warnings for optional features
        mock_logger.info.assert_called_with("Configuration validation passed")

  def test_multiple_validation_errors(self):
    """Test multiple validation errors are collected."""
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "prod"
    env_config.DATABASE_URL = None
    env_config.JWT_SECRET_KEY = "short"
    env_config.VALKEY_URL = None
    env_config.AWS_ACCESS_KEY_ID = None
    env_config.AWS_SECRET_ACCESS_KEY = None

    with patch("robosystems.config.validation.logger") as mock_logger:
      with pytest.raises(ConfigValidationError) as exc_info:
        EnvValidator.validate_required_vars(env_config)

      # Check multiple errors were logged
      error_calls = mock_logger.error.call_args_list
      assert len(error_calls) > 1

      # Check error message mentions number of errors
      assert "errors" in str(exc_info.value)

  def test_graph_api_url_handling(self):
    """Test GRAPH_API_URL validation in different environments."""
    # Development - should pass
    env_config = MockEnvConfig()
    env_config.ENVIRONMENT = "dev"
    env_config.GRAPH_API_URL = "http://localhost:8001"

    EnvValidator.validate_required_vars(env_config)

    # Local - should check for GRAPH_API_URL
    env_config.ENVIRONMENT = "local"
    with patch("robosystems.config.validation.logger") as mock_logger:
      EnvValidator.validate_required_vars(env_config)

      # No errors expected
      mock_logger.error.assert_not_called()
