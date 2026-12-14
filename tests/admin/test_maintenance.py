"""Tests for the admin CLI's maintenance commands.

The commands are tested with MaintenanceHelper mocked; the helper is tested
with its AWS clients mocked. Nothing here reaches AWS.
"""

import io
import json
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import click
import pytest
from botocore.exceptions import ClientError
from click.testing import CliRunner

import robosystems.admin.commands.maintenance as maintenance_module
from robosystems.admin.cli import AdminAPIClient, cli
from robosystems.admin.commands.maintenance import MaintenanceHelper

STATE_MACHINE_ARN = (
  "arn:aws:states:us-east-1:000000000000:stateMachine:robosystems-secrets-rotation-prod"
)
EXECUTION_ARN = (
  "arn:aws:states:us-east-1:000000000000:execution:"
  "robosystems-secrets-rotation-prod:manual-20260101T000000Z"
)


@pytest.fixture
def runner():
  return CliRunner()


@pytest.fixture(autouse=True)
def wide_console():
  from rich.console import Console

  original = maintenance_module.console
  maintenance_module.console = Console(width=200, highlight=False, force_terminal=False)
  yield
  maintenance_module.console = original


@pytest.fixture(autouse=True)
def mock_admin_key():
  with patch.object(AdminAPIClient, "_get_admin_key", return_value="test-key"):
    yield


@pytest.fixture
def helper():
  with patch("robosystems.admin.commands.maintenance.MaintenanceHelper") as MockHelper:
    instance = MagicMock()
    instance.rotation_state_machine_arn.return_value = STATE_MACHINE_ARN
    instance.list_rotations.return_value = []
    instance.start_rotation.return_value = EXECUTION_ARN
    MockHelper.return_value = instance
    instance.constructed_with = MockHelper
    yield instance


def _execution(status="SUCCEEDED", minutes=12, name="run-1"):
  started = datetime(2026, 1, 2, 6, 0, tzinfo=UTC)
  execution = {
    "executionArn": EXECUTION_ARN,
    "name": name,
    "status": status,
    "startDate": started,
  }
  if status != "RUNNING":
    execution["stopDate"] = started + timedelta(minutes=minutes, seconds=5)
  return execution


class TestRotateSecrets:
  def test_requires_remote_environment(self, runner, helper):
    result = runner.invoke(cli, ["-e", "dev", "maintenance", "rotate-secrets", "-y"])
    assert result.exit_code != 0
    assert "staging or prod" in result.output
    helper.start_rotation.assert_not_called()

  def test_starts_a_full_rotation(self, runner, helper):
    result = runner.invoke(cli, ["-e", "prod", "maintenance", "rotate-secrets", "-y"])
    assert result.exit_code == 0, result.output
    helper.constructed_with.assert_called_once_with("prod", "robosystems-sso")
    helper.start_rotation.assert_called_once_with(
      STATE_MACHINE_ARN, {"trigger": "manual"}
    )
    assert "valkey, graph-api, admin, postgres" in result.output
    assert EXECUTION_ARN in result.output

  def test_passes_the_chosen_profile(self, runner, helper):
    result = runner.invoke(
      cli,
      ["-e", "prod", "--aws-profile", "other", "maintenance", "rotate-secrets", "-y"],
    )
    assert result.exit_code == 0, result.output
    helper.constructed_with.assert_called_once_with("prod", "other")

  def test_passes_selected_secrets_and_flags(self, runner, helper):
    result = runner.invoke(
      cli,
      [
        "-e",
        "staging",
        "maintenance",
        "rotate-secrets",
        "--secret",
        "admin",
        "--secret",
        "valkey",
        "--skip-refresh",
        "--ignore-busy",
        "-y",
      ],
    )
    assert result.exit_code == 0, result.output
    helper.start_rotation.assert_called_once_with(
      STATE_MACHINE_ARN,
      {
        "trigger": "manual",
        "secrets": ["admin", "valkey"],
        "skip_refresh": True,
        "ignore_busy": True,
      },
    )

  def test_rejects_an_unknown_secret(self, runner, helper):
    result = runner.invoke(
      cli, ["-e", "prod", "maintenance", "rotate-secrets", "--secret", "stripe", "-y"]
    )
    assert result.exit_code != 0
    helper.start_rotation.assert_not_called()

  def test_skip_refresh_says_postgres_is_left_out(self, runner, helper):
    result = runner.invoke(
      cli, ["-e", "prod", "maintenance", "rotate-secrets", "--skip-refresh", "-y"]
    )
    assert result.exit_code == 0, result.output
    assert "Secrets: valkey, graph-api, admin\n" in result.output
    assert "postgres is left out" in result.output

  def test_postgres_alone_without_the_restart_is_refused(self, runner, helper):
    result = runner.invoke(
      cli,
      [
        "-e",
        "prod",
        "maintenance",
        "rotate-secrets",
        "--secret",
        "postgres",
        "--skip-refresh",
        "-y",
      ],
    )
    assert result.exit_code != 0
    assert "Nothing to rotate" in result.output
    helper.start_rotation.assert_not_called()

  def test_refuses_while_a_rotation_is_running(self, runner, helper):
    helper.list_rotations.return_value = [_execution("RUNNING", name="in-flight")]
    result = runner.invoke(cli, ["-e", "prod", "maintenance", "rotate-secrets", "-y"])
    assert result.exit_code != 0
    assert "already running (in-flight)" in result.output
    helper.list_rotations.assert_called_once_with(
      STATE_MACHINE_ARN, limit=5, status="RUNNING"
    )
    helper.start_rotation.assert_not_called()

  def test_declining_the_prompt_starts_nothing(self, runner, helper):
    result = runner.invoke(
      cli, ["-e", "prod", "maintenance", "rotate-secrets"], input="n\n"
    )
    assert result.exit_code != 0
    helper.start_rotation.assert_not_called()

  def test_accepting_the_prompt_starts_it(self, runner, helper):
    result = runner.invoke(
      cli, ["-e", "prod", "maintenance", "rotate-secrets"], input="y\n"
    )
    assert result.exit_code == 0, result.output
    helper.start_rotation.assert_called_once()


class TestRotationStatus:
  def test_lists_runs(self, runner, helper):
    helper.list_rotations.return_value = [
      _execution("RUNNING", name="manual-now"),
      _execution("SUCCEEDED", minutes=12, name="scheduled-1"),
      _execution("FAILED", minutes=3, name="scheduled-0"),
    ]
    result = runner.invoke(
      cli, ["-e", "prod", "maintenance", "rotation-status", "--limit", "3"]
    )
    assert result.exit_code == 0, result.output
    helper.list_rotations.assert_called_once_with(STATE_MACHINE_ARN, limit=3)
    for expected in ("manual-now", "RUNNING", "12m 05s", "FAILED", "2026-01-02 06:00"):
      assert expected in result.output

  def test_no_runs(self, runner, helper):
    result = runner.invoke(cli, ["-e", "prod", "maintenance", "rotation-status"])
    assert result.exit_code == 0
    assert "No rotation runs yet" in result.output

  def test_requires_remote_environment(self, runner, helper):
    result = runner.invoke(cli, ["-e", "dev", "maintenance", "rotation-status"])
    assert result.exit_code != 0


class TestUpdateAmi:
  def test_reports_a_new_pin(self, runner, helper):
    helper.invoke_maintenance.return_value = {
      "action": "update-ami",
      "changed": True,
      "ami_id": "ami-new",
      "previous_ami_id": "ami-old",
    }
    result = runner.invoke(cli, ["-e", "prod", "maintenance", "update-ami", "-y"])
    assert result.exit_code == 0, result.output
    helper.invoke_maintenance.assert_called_once_with("update-ami")
    assert "ami-old -> ami-new" in result.output
    assert "Nothing has been rolled" in result.output

  def test_reports_no_change(self, runner, helper):
    helper.invoke_maintenance.return_value = {
      "action": "update-ami",
      "changed": False,
      "ami_id": "ami-same",
    }
    result = runner.invoke(cli, ["-e", "prod", "maintenance", "update-ami", "-y"])
    assert result.exit_code == 0, result.output
    assert "Already up to date: ami-same" in result.output

  def test_declining_the_prompt_invokes_nothing(self, runner, helper):
    result = runner.invoke(
      cli, ["-e", "prod", "maintenance", "update-ami"], input="n\n"
    )
    assert result.exit_code != 0
    helper.invoke_maintenance.assert_not_called()

  def test_requires_remote_environment(self, runner, helper):
    result = runner.invoke(cli, ["-e", "dev", "maintenance", "update-ami", "-y"])
    assert result.exit_code != 0
    helper.invoke_maintenance.assert_not_called()


class TestDockerCleanup:
  def test_reports_the_command(self, runner, helper):
    helper.invoke_maintenance.return_value = {
      "action": "docker-cleanup",
      "command_id": "cmd-123",
    }
    result = runner.invoke(
      cli, ["-e", "staging", "maintenance", "docker-cleanup", "-y"]
    )
    assert result.exit_code == 0, result.output
    helper.invoke_maintenance.assert_called_once_with("docker-cleanup")
    assert "SSM command cmd-123" in result.output

  def test_declining_the_prompt_invokes_nothing(self, runner, helper):
    result = runner.invoke(
      cli, ["-e", "prod", "maintenance", "docker-cleanup"], input="n\n"
    )
    assert result.exit_code != 0
    helper.invoke_maintenance.assert_not_called()


def _bare_helper(environment="prod"):
  with patch.object(MaintenanceHelper, "__init__", return_value=None):
    helper = MaintenanceHelper.__new__(MaintenanceHelper)
  helper.environment = environment
  helper.aws_profile = "robosystems-sso"
  helper.cloudformation = MagicMock()
  helper.stepfunctions = MagicMock()
  helper.lambda_client = MagicMock()
  return helper


def _client_error(code, message="nope"):
  return ClientError({"Error": {"Code": code, "Message": message}}, "Operation")


class TestMaintenanceHelper:
  def test_reads_the_state_machine_from_the_rotation_stack(self):
    helper = _bare_helper("staging")
    helper.cloudformation.describe_stacks.return_value = {
      "Stacks": [
        {
          "Outputs": [
            {"OutputKey": "RotationFunctionName", "OutputValue": "fn"},
            {"OutputKey": "RotationStateMachineArn", "OutputValue": STATE_MACHINE_ARN},
          ]
        }
      ]
    }
    assert helper.rotation_state_machine_arn() == STATE_MACHINE_ARN
    helper.cloudformation.describe_stacks.assert_called_once_with(
      StackName="RoboSystemsSecretsRotationStaging"
    )

  def test_reads_the_function_from_the_graph_infra_stack(self):
    helper = _bare_helper("prod")
    helper.cloudformation.describe_stacks.return_value = {
      "Stacks": [
        {
          "Outputs": [
            {"OutputKey": "GraphMaintenanceFunctionName", "OutputValue": "fn"}
          ]
        }
      ]
    }
    assert helper.maintenance_function_name() == "fn"
    helper.cloudformation.describe_stacks.assert_called_once_with(
      StackName="RoboSystemsGraphInfraProd"
    )

  def test_a_missing_output_is_named(self):
    helper = _bare_helper()
    helper.cloudformation.describe_stacks.return_value = {"Stacks": [{"Outputs": []}]}
    with pytest.raises(click.ClickException) as raised:
      helper.rotation_state_machine_arn()
    assert "RotationStateMachineArn" in raised.value.message

  def test_access_denied_points_at_the_profile(self):
    helper = _bare_helper()
    helper.stepfunctions.start_execution.side_effect = _client_error(
      "AccessDeniedException"
    )
    with pytest.raises(click.ClickException) as raised:
      helper.start_rotation(STATE_MACHINE_ARN, {"trigger": "manual"})
    assert "--aws-profile" in raised.value.message
    assert "robosystems-sso" in raised.value.message

  def test_other_aws_errors_carry_their_message(self):
    helper = _bare_helper()
    helper.cloudformation.describe_stacks.side_effect = _client_error(
      "ValidationError", "Stack does not exist"
    )
    with pytest.raises(click.ClickException) as raised:
      helper.rotation_state_machine_arn()
    assert "Stack does not exist" in raised.value.message
    assert "--aws-profile" not in raised.value.message

  def test_start_rotation_sends_the_request(self):
    helper = _bare_helper()
    helper.stepfunctions.start_execution.return_value = {"executionArn": EXECUTION_ARN}
    request = {"trigger": "manual", "secrets": ["admin"]}
    assert helper.start_rotation(STATE_MACHINE_ARN, request) == EXECUTION_ARN
    kwargs = helper.stepfunctions.start_execution.call_args.kwargs
    assert kwargs["stateMachineArn"] == STATE_MACHINE_ARN
    assert kwargs["name"].startswith("manual-")
    assert json.loads(kwargs["input"]) == request

  def test_list_rotations_filters_by_status_only_when_asked(self):
    helper = _bare_helper()
    helper.stepfunctions.list_executions.return_value = {"executions": []}
    helper.list_rotations(STATE_MACHINE_ARN, limit=5)
    helper.stepfunctions.list_executions.assert_called_with(
      stateMachineArn=STATE_MACHINE_ARN, maxResults=5
    )
    helper.list_rotations(STATE_MACHINE_ARN, limit=5, status="RUNNING")
    helper.stepfunctions.list_executions.assert_called_with(
      stateMachineArn=STATE_MACHINE_ARN, maxResults=5, statusFilter="RUNNING"
    )

  def _with_function(self, helper, payload, function_error=None):
    helper.cloudformation.describe_stacks.return_value = {
      "Stacks": [
        {
          "Outputs": [
            {"OutputKey": "GraphMaintenanceFunctionName", "OutputValue": "fn"}
          ]
        }
      ]
    }
    response = {"Payload": io.BytesIO(json.dumps(payload).encode())}
    if function_error:
      response["FunctionError"] = function_error
    helper.lambda_client.invoke.return_value = response

  def test_invoke_maintenance_marks_the_run_manual(self):
    helper = _bare_helper()
    self._with_function(helper, {"action": "update-ami", "changed": False})
    assert helper.invoke_maintenance("update-ami") == {
      "action": "update-ami",
      "changed": False,
    }
    kwargs = helper.lambda_client.invoke.call_args.kwargs
    assert kwargs["FunctionName"] == "fn"
    assert kwargs["InvocationType"] == "RequestResponse"
    assert json.loads(kwargs["Payload"]) == {
      "action": "update-ami",
      "trigger": "manual",
    }

  def test_a_function_error_is_raised_with_its_message(self):
    helper = _bare_helper()
    self._with_function(
      helper, {"errorMessage": "No AMI at /aws/service/x"}, function_error="Unhandled"
    )
    with pytest.raises(click.ClickException) as raised:
      helper.invoke_maintenance("update-ami")
    assert "No AMI at /aws/service/x" in raised.value.message
