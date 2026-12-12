"""Tests for security audit metric emission.

Covers the CloudWatch metric side of ``SecurityAuditLogger`` — the detective-
control signal that powers the alarms in ``cloudformation/api.yaml`` — and the
admin auth-failure path that feeds the ``FailedAdminAuth`` metric.
"""

from unittest.mock import Mock, patch

import pytest
from fastapi import HTTPException

import robosystems.security.audit_logger as audit_mod
from robosystems.security.audit_logger import (
  SecurityAuditLogger,
  SecurityEventType,
  _publish_security_metrics,
)


class _InlineExecutor:
  """Runs submitted callables synchronously so tests can assert on the effect."""

  def submit(self, fn, *args, **kwargs):
    fn(*args, **kwargs)
    return None


class TestSecurityMetricMapping:
  """``log_security_event`` maps the compliance subset to CloudWatch metrics."""

  @patch("robosystems.security.audit_logger._publish_security_metrics")
  def test_injection_attempt_emits_metric(self, mock_publish):
    SecurityAuditLogger.log_security_event(
      event_type=SecurityEventType.INJECTION_ATTEMPT,
    )
    mock_publish.assert_called_once_with(["InjectionAttempt"])

  @patch("robosystems.security.audit_logger._publish_security_metrics")
  def test_path_traversal_maps_to_injection(self, mock_publish):
    SecurityAuditLogger.log_security_event(
      event_type=SecurityEventType.PATH_TRAVERSAL_ATTEMPT,
    )
    mock_publish.assert_called_once_with(["InjectionAttempt"])

  @patch("robosystems.security.audit_logger._publish_security_metrics")
  def test_authorization_denied_emits_metric(self, mock_publish):
    SecurityAuditLogger.log_security_event(
      event_type=SecurityEventType.AUTHORIZATION_DENIED,
    )
    mock_publish.assert_called_once_with(["AuthorizationDenied"])

  @patch("robosystems.security.audit_logger._publish_security_metrics")
  def test_privilege_escalation_emits_metric(self, mock_publish):
    SecurityAuditLogger.log_security_event(
      event_type=SecurityEventType.PRIVILEGE_ESCALATION_ATTEMPT,
    )
    mock_publish.assert_called_once_with(["PrivilegeEscalationAttempt"])

  @patch("robosystems.security.audit_logger._publish_security_metrics")
  def test_auth_failure_variants_map_to_auth_failure(self, mock_publish):
    for event_type in (
      SecurityEventType.AUTH_FAILURE,
      SecurityEventType.API_KEY_INVALID,
      SecurityEventType.API_KEY_EXPIRED,
      SecurityEventType.AUTH_TOKEN_EXPIRED,
      SecurityEventType.AUTH_TOKEN_INVALID,
    ):
      mock_publish.reset_mock()
      SecurityAuditLogger.log_security_event(event_type=event_type)
      mock_publish.assert_called_once_with(["AuthFailure"])

  @patch("robosystems.security.audit_logger._publish_security_metrics")
  def test_operational_events_emit_no_metric(self, mock_publish):
    for event_type in (
      SecurityEventType.EMAIL_SENT,
      SecurityEventType.AUTH_SUCCESS,
      SecurityEventType.OPERATION_TIMEOUT,
      SecurityEventType.RATE_LIMIT_EXCEEDED,
    ):
      mock_publish.reset_mock()
      SecurityAuditLogger.log_security_event(event_type=event_type)
      mock_publish.assert_called_once_with([])

  @patch("robosystems.security.audit_logger._publish_security_metrics")
  def test_database_lifecycle_events_emit_no_metric(self, mock_publish):
    for event_type in (
      SecurityEventType.DATABASE_ALLOCATED,
      SecurityEventType.DATABASE_DEALLOCATED,
    ):
      mock_publish.reset_mock()
      SecurityAuditLogger.log_security_event(event_type=event_type)
      mock_publish.assert_called_once_with([])

  @patch("robosystems.security.audit_logger._publish_security_metrics")
  def test_admin_flag_adds_failed_admin_metric(self, mock_publish):
    SecurityAuditLogger.log_admin_auth_failure(
      reason="invalid_admin_key",
      ip_address="203.0.113.7",
      endpoint="/admin/v1/graphs",
    )
    mock_publish.assert_called_once_with(["AuthFailure", "FailedAdminAuth"])

  @patch("robosystems.security.audit_logger._publish_security_metrics")
  def test_non_admin_auth_failure_omits_admin_metric(self, mock_publish):
    SecurityAuditLogger.log_security_event(
      event_type=SecurityEventType.AUTH_FAILURE,
      details={"failure_reason": "bad password"},
    )
    mock_publish.assert_called_once_with(["AuthFailure"])

  @patch("robosystems.security.audit_logger._publish_security_metrics")
  def test_auth_failure_with_credential_counts(self, mock_publish):
    SecurityAuditLogger.log_auth_failure(reason="Invalid API key")
    mock_publish.assert_called_once_with(["AuthFailure"])

  @patch("robosystems.security.audit_logger._publish_security_metrics")
  def test_auth_failure_without_credential_is_audited_not_counted(self, mock_publish):
    with patch.object(audit_mod.logger, "warning") as mock_warning:
      SecurityAuditLogger.log_auth_failure(
        reason="No authentication provided",
        endpoint="/v1/mcp",
        credential_presented=False,
      )
    mock_publish.assert_called_once_with([])
    audit_line = mock_warning.call_args.args[0]
    assert '"event_type": "auth_failure"' in audit_line
    assert '"credential_presented": false' in audit_line

  @patch("robosystems.security.audit_logger._publish_security_metrics")
  def test_publish_metric_false_suppresses_admin_metric_too(self, mock_publish):
    SecurityAuditLogger.log_security_event(
      event_type=SecurityEventType.AUTH_FAILURE,
      details={"admin": True},
      publish_metric=False,
    )
    mock_publish.assert_called_once_with([])

  @patch("robosystems.security.audit_logger._publish_security_metrics")
  def test_admin_flag_ignored_for_non_auth_events(self, mock_publish):
    # A stray admin flag on an unrelated event must not synthesize FailedAdminAuth.
    SecurityAuditLogger.log_security_event(
      event_type=SecurityEventType.INJECTION_ATTEMPT,
      details={"admin": True},
    )
    mock_publish.assert_called_once_with(["InjectionAttempt"])


class TestPublishSecurityMetrics:
  """``_publish_security_metrics`` is prod/staging-only, off-thread, best-effort."""

  @pytest.fixture(autouse=True)
  def _reset_inflight(self):
    audit_mod._metric_inflight = 0
    yield
    audit_mod._metric_inflight = 0

  @patch("robosystems.security.audit_logger.env")
  def test_skipped_when_not_prod_or_staging(self, mock_env):
    mock_env.is_production.return_value = False
    mock_env.is_staging.return_value = False
    with patch("robosystems.security.audit_logger._get_metric_executor") as mock_exec:
      _publish_security_metrics(["AuthFailure"])
      mock_exec.assert_not_called()

  @patch("robosystems.security.audit_logger.env")
  def test_empty_metric_list_is_noop(self, mock_env):
    mock_env.is_production.return_value = True
    mock_env.is_staging.return_value = False
    with patch("robosystems.security.audit_logger._get_metric_executor") as mock_exec:
      _publish_security_metrics([])
      mock_exec.assert_not_called()

  @patch("robosystems.security.audit_logger._get_metric_executor")
  @patch("robosystems.security.audit_logger.env")
  def test_offloads_to_executor_not_inline(self, mock_env, mock_exec):
    # The publish must be handed to the thread pool, never run on the caller.
    mock_env.is_production.return_value = True
    mock_env.is_staging.return_value = False
    mock_env.ENVIRONMENT = "prod"
    executor = Mock()
    mock_exec.return_value = executor
    with patch(
      "robosystems.security.audit_logger._get_cloudwatch_client"
    ) as mock_client:
      _publish_security_metrics(["AuthFailure"])
      # Submitted to the pool; the blocking CloudWatch call did NOT run inline.
      executor.submit.assert_called_once()
      assert executor.submit.call_args.args[0] is audit_mod._put_metric_data
      mock_client.assert_not_called()

  @patch("robosystems.security.audit_logger._get_metric_executor")
  @patch("robosystems.security.audit_logger.env")
  def test_publishes_to_security_namespace_in_production(self, mock_env, mock_exec):
    mock_env.is_production.return_value = True
    mock_env.is_staging.return_value = False
    mock_env.ENVIRONMENT = "prod"
    mock_exec.return_value = _InlineExecutor()
    cw = Mock()
    with patch(
      "robosystems.security.audit_logger._get_cloudwatch_client", return_value=cw
    ):
      _publish_security_metrics(["AuthFailure", "FailedAdminAuth"])
    cw.put_metric_data.assert_called_once()
    kwargs = cw.put_metric_data.call_args.kwargs
    assert kwargs["Namespace"] == "RoboSystems/Security/prod"
    names = {m["MetricName"] for m in kwargs["MetricData"]}
    assert names == {"AuthFailure", "FailedAdminAuth"}
    assert all(m["Value"] == 1 and m["Unit"] == "Count" for m in kwargs["MetricData"])

  @patch("robosystems.security.audit_logger._get_metric_executor")
  @patch("robosystems.security.audit_logger.env")
  def test_publishes_in_staging(self, mock_env, mock_exec):
    mock_env.is_production.return_value = False
    mock_env.is_staging.return_value = True
    mock_env.ENVIRONMENT = "staging"
    mock_exec.return_value = _InlineExecutor()
    cw = Mock()
    with patch(
      "robosystems.security.audit_logger._get_cloudwatch_client", return_value=cw
    ):
      _publish_security_metrics(["InjectionAttempt"])
    assert cw.put_metric_data.call_args.kwargs["Namespace"] == (
      "RoboSystems/Security/staging"
    )

  @patch("robosystems.security.audit_logger._get_metric_executor")
  @patch("robosystems.security.audit_logger.env")
  def test_publish_failure_is_swallowed(self, mock_env, mock_exec):
    mock_env.is_production.return_value = True
    mock_env.is_staging.return_value = False
    mock_env.ENVIRONMENT = "prod"
    mock_exec.return_value = _InlineExecutor()
    cw = Mock()
    cw.put_metric_data.side_effect = RuntimeError("cloudwatch unavailable")
    with patch(
      "robosystems.security.audit_logger._get_cloudwatch_client", return_value=cw
    ):
      # Must not raise — metrics are best-effort and never break the caller.
      _publish_security_metrics(["AuthFailure"])
    # In-flight slot is released even when the publish raises.
    assert audit_mod._metric_inflight == 0

  @patch("robosystems.security.audit_logger._get_metric_executor")
  @patch("robosystems.security.audit_logger.env")
  def test_sheds_load_past_inflight_cap(self, mock_env, mock_exec):
    mock_env.is_production.return_value = True
    mock_env.is_staging.return_value = False
    mock_env.ENVIRONMENT = "prod"
    with patch.object(audit_mod, "_METRIC_MAX_INFLIGHT", 0):
      _publish_security_metrics(["AuthFailure"])
      mock_exec.assert_not_called()


class TestAdminAuthFailurePath:
  """``AdminAuthMiddleware`` records + metricizes invalid admin key attempts."""

  async def test_invalid_admin_key_logs_and_raises(self):
    from robosystems.middleware.auth.admin import AdminAuthMiddleware

    mw = AdminAuthMiddleware()
    request = Mock()
    request.headers = {"Authorization": "Bearer wrong-key", "User-Agent": "pytest"}
    request.client.host = "203.0.113.7"
    request.url.path = "/admin/v1/graphs"

    with (
      patch.object(mw, "verify_admin_key", return_value=None),
      patch(
        "robosystems.middleware.auth.admin.SecurityAuditLogger.log_admin_auth_failure"
      ) as mock_log,
    ):
      with pytest.raises(HTTPException) as exc_info:
        await mw(request)

    assert exc_info.value.status_code == 401
    mock_log.assert_called_once()
    kwargs = mock_log.call_args.kwargs
    assert kwargs["reason"] == "invalid_admin_key"
    assert kwargs["ip_address"] == "203.0.113.7"
    assert kwargs["endpoint"] == "/admin/v1/graphs"

  async def test_valid_admin_key_does_not_log_failure(self):
    from robosystems.middleware.auth.admin import AdminAuthMiddleware

    mw = AdminAuthMiddleware()
    request = Mock()
    request.headers = {"Authorization": "Bearer good-key", "User-Agent": "pytest"}
    request.client.host = "203.0.113.7"
    request.url.path = "/admin/v1/graphs"

    with (
      patch.object(
        mw,
        "verify_admin_key",
        return_value={"key_id": "admin", "name": "Admin API Key", "permissions": ["*"]},
      ),
      patch(
        "robosystems.middleware.auth.admin.SecurityAuditLogger.log_admin_auth_failure"
      ) as mock_log,
    ):
      await mw(request)

    mock_log.assert_not_called()


class TestQueryAbuseSignalMetrics:
  """The shared-query telemetry events publish their own alarm metrics."""

  @patch("robosystems.security.audit_logger._publish_security_metrics")
  def test_query_abuse_signal_emits_metric(self, mock_publish):
    SecurityAuditLogger.log_security_event(
      event_type=SecurityEventType.QUERY_ABUSE_SIGNAL,
    )
    mock_publish.assert_called_once_with(["QueryAbuseSignal"])

  @patch("robosystems.security.audit_logger._publish_security_metrics")
  def test_query_engine_disruption_emits_metric(self, mock_publish):
    SecurityAuditLogger.log_security_event(
      event_type=SecurityEventType.QUERY_ENGINE_DISRUPTION,
    )
    mock_publish.assert_called_once_with(["QueryEngineDisruption"])

  @patch("robosystems.security.audit_logger._publish_security_metrics")
  def test_log_query_abuse_signal_routes_by_disruption_flag(self, mock_publish):
    SecurityAuditLogger.log_query_abuse_signal(
      user_id="user_1",
      graph_id="sec",
      signal="timeout",
      api_key_prefix="rfs12345",
    )
    mock_publish.assert_called_once_with(["QueryAbuseSignal"])
    mock_publish.reset_mock()

    SecurityAuditLogger.log_query_abuse_signal(
      user_id="user_1",
      graph_id="sec",
      signal="stream_disrupted",
      disruption=True,
    )
    mock_publish.assert_called_once_with(["QueryEngineDisruption"])

  @patch("robosystems.security.audit_logger._publish_security_metrics")
  def test_log_query_abuse_signal_detail_payload(self, mock_publish):
    with patch(
      "robosystems.security.audit_logger.SecurityAuditLogger.log_security_event"
    ) as mock_event:
      SecurityAuditLogger.log_query_abuse_signal(
        user_id="user_1",
        graph_id="sec",
        signal="rate_limited",
        api_key_prefix="rfs12345",
        endpoint="/v1/graphs/{graph_id}/query/cypher",
        metadata={"status_code": 429, "source": "query_cypher"},
      )
    kwargs = mock_event.call_args.kwargs
    assert kwargs["event_type"] == SecurityEventType.QUERY_ABUSE_SIGNAL
    assert kwargs["user_id"] == "user_1"
    assert kwargs["risk_level"] == "medium"
    details = kwargs["details"]
    assert details["graph_id"] == "sec"
    assert details["signal"] == "rate_limited"
    assert details["api_key_prefix"] == "rfs12345"
    assert details["status_code"] == 429
