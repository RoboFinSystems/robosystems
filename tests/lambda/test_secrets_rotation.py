"""Tests for the scheduled secrets rotation worker.

The state machine only sequences and waits; every decision is in this module.
The ones that would do damage if they broke:

**A run does not rotate under a busy Dagster.** It waits, and past its budget it
stops without rotating rather than rotating anyway.

**A half-applied credential is never stripped.** An unfinished Postgres or
Valkey rotation ends the item as `stuck`; only the API keys clear a leftover
pending label and go again.

**The restart never follows a Postgres rotation that did not finish.** It may
still be applying the new password, and a restart would inject the old one.

**A bad run fails the execution.** `report` returns `failed` for any failed
item, and for a run that stopped in preflight, because the alarm watches the
execution's status.
"""

from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

pytestmark = pytest.mark.unit


def _client_error(code: str) -> ClientError:
  return ClientError({"Error": {"Code": code, "Message": code}}, "op")


@pytest.fixture
def rot(secrot, monkeypatch):
  """The module with every AWS client replaced; an idle, enabled environment."""
  for name in ("secretsmanager", "ecs", "ssm", "sns", "sfn", "lambda_client"):
    monkeypatch.setattr(secrot, name, MagicMock())
  secrot.ssm.get_parameter.return_value = {"Parameter": {"Value": "true"}}
  secrot.sfn.list_executions.return_value = {"executions": []}
  _set_runs(secrot, [])
  return secrot


def _set_runs(mod, jobs: list[str]) -> None:
  """Dagster run tasks in flight, beside a service task that is never a run."""
  arns = [f"arn:task/{i}" for i in range(len(jobs) + 1)]
  mod.ecs.get_paginator.return_value.paginate.return_value = [{"taskArns": arns}]
  mod.ecs.describe_tasks.return_value = {
    "tasks": [{"tags": [{"key": "Service", "value": "RoboSystems"}]}]
    + [
      {
        "tags": [
          {"key": "dagster/run_id", "value": f"run-{i}"},
          {"key": "dagster/job_name", "value": job},
        ]
      }
      for i, job in enumerate(jobs)
    ]
  }


def _preflight(mod, started_ago: int = 0, **request):
  started = datetime.now(UTC) - timedelta(seconds=started_ago)
  return mod.preflight(
    {
      "input": request,
      "execution_arn": "arn:exec/this",
      "state_machine_arn": "arn:machine",
      "execution_started": started.isoformat().replace("+00:00", "Z"),
    }
  )


def _secret(mod, versions: dict[str, list[str]], enabled: bool = True) -> None:
  mod.secretsmanager.describe_secret.return_value = {
    "RotationEnabled": enabled,
    "RotationLambdaARN": "arn:lambda:rotation",
    "VersionIdsToStages": versions,
  }


class TestPreflight:
  def test_idle_run_proceeds_with_every_secret(self, rot):
    result = _preflight(rot, trigger="schedule")
    assert result["decision"] == "proceed"
    assert [i["name"] for i in result["key_items"]] == ["valkey", "graph-api", "admin"]
    assert [i["name"] for i in result["postgres_items"]] == ["postgres"]

  def test_scheduled_run_stops_when_the_switch_is_off(self, rot):
    rot.ssm.get_parameter.return_value = {"Parameter": {"Value": "false"}}
    assert _preflight(rot, trigger="schedule")["decision"] == "disabled"

  def test_a_missing_switch_is_off(self, rot):
    rot.ssm.get_parameter.side_effect = _client_error("ParameterNotFound")
    assert _preflight(rot, trigger="schedule")["decision"] == "disabled"

  def test_a_run_started_by_hand_ignores_the_switch(self, rot):
    rot.ssm.get_parameter.return_value = {"Parameter": {"Value": "false"}}
    assert _preflight(rot, trigger="manual")["decision"] == "proceed"

  def test_waits_while_dagster_runs_are_in_flight(self, rot):
    _set_runs(rot, ["sec_catalog"])
    result = _preflight(rot, trigger="schedule")
    assert result["decision"] == "wait"
    assert "sec_catalog" in result["message"]

  def test_stops_without_rotating_once_the_wait_is_spent(self, rot):
    _set_runs(rot, ["sec_catalog"])
    result = _preflight(rot, started_ago=rot.BUSY_WAIT_SECONDS + 5, trigger="schedule")
    assert result["decision"] == "busy_timeout"
    assert result["message"].startswith("Not rotated")

  def test_ignore_busy_proceeds_under_a_running_job(self, rot):
    _set_runs(rot, ["sec_catalog"])
    assert _preflight(rot, ignore_busy=True)["decision"] == "proceed"

  def test_a_second_run_does_nothing(self, rot):
    rot.sfn.list_executions.return_value = {
      "executions": [
        {"executionArn": "arn:exec/this"},
        {"executionArn": "arn:exec/other"},
      ]
    }
    assert _preflight(rot)["decision"] == "duplicate"

  def test_postgres_is_left_out_when_no_restart_follows(self, rot):
    result = _preflight(rot, skip_refresh=True)
    assert result["postgres_items"] == []
    assert len(result["key_items"]) == 3

  def test_only_the_requested_secrets_rotate(self, rot):
    result = _preflight(rot, secrets=["admin"])
    assert [i["name"] for i in result["key_items"]] == ["admin"]
    assert result["postgres_items"] == []

  def test_an_unknown_secret_is_refused(self, rot):
    with pytest.raises(ValueError, match="Unknown secret"):
      _preflight(rot, secrets=["postgress"])


class TestRotate:
  def _start(self, mod, name: str):
    return mod.start({"item": {"kind": "rotate", "name": name}})

  def test_a_missing_secret_is_skipped(self, rot):
    rot.secretsmanager.describe_secret.side_effect = _client_error(
      "ResourceNotFoundException"
    )
    assert self._start(rot, "valkey")["status"] == "skipped"

  def test_a_secret_without_rotation_is_skipped(self, rot):
    _secret(rot, {"v1": ["AWSCURRENT"]}, enabled=False)
    assert self._start(rot, "admin")["status"] == "skipped"
    rot.secretsmanager.rotate_secret.assert_not_called()

  def test_starts_and_stays_pending(self, rot):
    _secret(rot, {"v1": ["AWSCURRENT"], "v0": ["AWSPREVIOUS"]})
    item = self._start(rot, "postgres")
    assert item["status"] == "pending"
    assert item["initial_current"] == "v1"
    rot.secretsmanager.rotate_secret.assert_called_once_with(
      SecretId="robosystems/test/postgres", RotationLambdaARN="arn:lambda:rotation"
    )

  @pytest.mark.parametrize("name", ["postgres", "valkey"])
  def test_an_unfinished_rotation_is_never_stripped(self, rot, name):
    _secret(rot, {"v1": ["AWSCURRENT"], "v2": ["AWSPENDING"]})
    assert self._start(rot, name)["status"] == "stuck"
    rot.secretsmanager.update_secret_version_stage.assert_not_called()
    rot.secretsmanager.rotate_secret.assert_not_called()

  @pytest.mark.parametrize("name", ["graph-api", "admin"])
  def test_an_api_key_clears_a_leftover_label_and_goes_again(self, rot, name):
    _secret(rot, {"v1": ["AWSCURRENT"], "v2": ["AWSPENDING"]})
    assert self._start(rot, name)["status"] == "pending"
    rot.secretsmanager.update_secret_version_stage.assert_called_once_with(
      SecretId=f"robosystems/test/{name}",
      VersionStage="AWSPENDING",
      RemoveFromVersionId="v2",
    )

  def test_a_refused_rotation_is_a_failed_item_not_an_error(self, rot):
    _secret(rot, {"v1": ["AWSCURRENT"]})
    rot.secretsmanager.rotate_secret.side_effect = _client_error(
      "InvalidRequestException"
    )
    assert self._start(rot, "admin")["status"] == "failed"

  def _pending(self, mod, age: int = 30):
    return {
      "kind": "rotate",
      "name": "postgres",
      "status": "pending",
      "secret_id": "robosystems/test/postgres",
      "initial_current": "v1",
      "started_at": mod._now() - age,
    }

  def test_done_when_the_pending_label_is_gone(self, rot):
    _secret(rot, {"v2": ["AWSCURRENT"], "v1": ["AWSPREVIOUS"]})
    assert rot.check({"item": self._pending(rot)})["status"] == "success"

  def test_still_pending_inside_the_timeout(self, rot):
    _secret(rot, {"v1": ["AWSCURRENT"], "v2": ["AWSPENDING"]})
    assert rot.check({"item": self._pending(rot)})["status"] == "pending"

  def test_times_out_when_the_current_version_never_moved(self, rot):
    _secret(rot, {"v1": ["AWSCURRENT"], "v2": ["AWSPENDING"]})
    item = self._pending(rot, age=rot.DEFAULT_ROTATION_TIMEOUT_SECONDS + 1)
    assert rot.check({"item": item})["status"] == "timeout"
    rot.secretsmanager.update_secret_version_stage.assert_not_called()

  def test_valkey_is_given_longer_to_apply_its_token(self, rot):
    _secret(rot, {"v1": ["AWSCURRENT"], "v2": ["AWSPENDING"]})
    item = {**self._pending(rot, age=1200), "name": "valkey"}
    assert rot.check({"item": item})["status"] == "pending"
    item["started_at"] = rot._now() - rot.ROTATION_TIMEOUT_SECONDS["valkey"] - 1
    assert rot.check({"item": item})["status"] == "timeout"

  def test_a_moved_current_version_is_a_success_with_the_label_cleaned(self, rot):
    _secret(rot, {"v2": ["AWSCURRENT", "AWSPENDING"], "v1": ["AWSPREVIOUS"]})
    item = self._pending(rot, age=rot.DEFAULT_ROTATION_TIMEOUT_SECONDS + 1)
    assert rot.check({"item": item})["status"] == "success"
    rot.secretsmanager.update_secret_version_stage.assert_called_once()

  def test_a_finished_item_is_not_polled_again(self, rot):
    done = {"kind": "rotate", "name": "admin", "status": "success", "message": "x"}
    assert rot.check({"item": done}) == done
    rot.secretsmanager.describe_secret.assert_not_called()


class TestPlanRefresh:
  def _plan(self, mod, postgres: str | None, keys: str = "success", **extra):
    return mod.plan_refresh(
      {
        "keys": [{"name": n, "status": keys} for n in mod.KEY_SECRETS],
        "postgres": [{"name": "postgres", "status": postgres}] if postgres else [],
        **extra,
      }
    )

  def test_restarts_everything_after_a_clean_rotation(self, rot):
    plan = self._plan(rot, "success")
    assert plan["refresh"] is True
    assert [i["name"] for i in plan["items"]] == [*rot.ECS_SERVICES, "graph-writers"]

  @pytest.mark.parametrize("status", ["failed", "stuck", "timeout"])
  def test_no_restart_after_an_unfinished_postgres_rotation(self, rot, status):
    plan = self._plan(rot, status)
    assert plan["refresh"] is False
    assert "PostgreSQL" in plan["message"]

  def test_restarts_when_postgres_was_not_part_of_the_run(self, rot):
    assert self._plan(rot, None)["refresh"] is True

  def test_no_restart_when_nothing_rotated(self, rot):
    assert self._plan(rot, "skipped", keys="skipped")["refresh"] is False

  def test_no_restart_on_request(self, rot):
    assert self._plan(rot, None, skip_refresh=True)["refresh"] is False


class TestEcsRestart:
  def _service(self, mod, **primary):
    deployment = {"status": "PRIMARY", "desiredCount": 2, "runningCount": 2, **primary}
    mod.ecs.describe_services.return_value = {
      "services": [{"status": "ACTIVE", "deployments": [deployment]}]
    }

  def _pending(self, mod, age: int = 20):
    return {
      "kind": "ecs",
      "name": "api",
      "status": "pending",
      "started_at": mod._now() - age,
    }

  def test_a_service_that_does_not_exist_is_skipped(self, rot):
    rot.ecs.describe_services.return_value = {"services": []}
    assert rot.start({"item": {"kind": "ecs", "name": "worker"}})["status"] == "skipped"
    rot.ecs.update_service.assert_not_called()

  def test_forces_a_new_deployment(self, rot):
    self._service(rot)
    assert rot.start({"item": {"kind": "ecs", "name": "api"}})["status"] == "pending"
    rot.ecs.update_service.assert_called_once_with(
      cluster="robosystems-api-test-cluster",
      service="robosystems-api-test-service",
      forceNewDeployment=True,
    )

  def test_stable_once_one_completed_deployment_is_at_strength(self, rot):
    self._service(rot, rolloutState="COMPLETED")
    assert rot.check({"item": self._pending(rot)})["status"] == "success"

  def test_pending_while_the_rollout_is_in_progress(self, rot):
    self._service(rot, rolloutState="IN_PROGRESS", runningCount=1)
    assert rot.check({"item": self._pending(rot)})["status"] == "pending"

  def test_a_failed_rollout_fails_the_item(self, rot):
    self._service(rot, rolloutState="FAILED", rolloutStateReason="circuit breaker")
    item = rot.check({"item": self._pending(rot)})
    assert (item["status"], item["message"]) == ("failed", "circuit breaker")

  def test_a_service_that_never_settles_times_out(self, rot):
    self._service(rot, rolloutState="IN_PROGRESS", runningCount=1)
    item = rot.check({"item": self._pending(rot, age=rot.ECS_SERVICES["api"][2] + 1)})
    assert item["status"] == "timeout"


class TestGraphWalk:
  def _respond(self, mod, **walk):
    body = {"statusCode": 200, "log": ["a line"], "queue": [], "outcomes": [], **walk}
    payload = MagicMock()
    payload.read.return_value = __import__("json").dumps(body).encode()
    mod.lambda_client.invoke.return_value = {"Payload": payload}

  def _item(self, mod, age: int = 10):
    return {
      "kind": "graph",
      "name": "graph-writers",
      "status": "pending",
      "started_at": mod._now() - age,
      "walk": {"phase": "running", "queue": ["i-2"]},
    }

  def test_start_forces_a_restart_of_the_writers(self, rot):
    self._respond(rot, phase="running", queue=["i-2"])
    item = rot.start({"item": {"kind": "graph", "name": "graph-writers"}})
    assert item["status"] == "pending"
    assert "log" not in item["walk"]
    sent = __import__("json").loads(
      rot.lambda_client.invoke.call_args.kwargs["Payload"]
    )
    assert (sent["action"], sent["node_types"], sent["force_restart"]) == (
      "start",
      "writer",
      True,
    )

  def test_a_complete_walk_succeeds(self, rot):
    self._respond(rot, phase="complete", outcomes=[{"result": "refreshed"}])
    assert rot.check({"item": self._item(rot)})["status"] == "success"

  def test_an_empty_fleet_is_a_skip_not_a_success(self, rot):
    self._respond(rot, phase="complete")
    item = rot.start({"item": {"kind": "graph", "name": "graph-writers"}})
    assert (item["status"], item["message"]) == ("skipped", "No writers running")

  def test_a_failed_walk_names_the_instance(self, rot):
    self._respond(
      rot,
      phase="failed",
      queue=["i-3"],
      failure={"instance_id": "i-2", "status": "Failed", "command_id": "c-1"},
    )
    item = rot.check({"item": self._item(rot)})
    assert item["status"] == "failed"
    assert "i-2" in item["message"] and "1 not attempted" in item["message"]

  def test_writers_left_busy_fail_the_item(self, rot):
    self._respond(rot, phase="deferred", queue=["i-2"])
    item = rot.check({"item": self._item(rot)})
    assert item["status"] == "failed"
    assert "i-2" in item["message"]

  def test_a_walk_past_its_budget_times_out(self, rot):
    self._respond(rot, phase="running", queue=["i-2"], current={"instance_id": "i-1"})
    item = rot.check({"item": self._item(rot, age=rot.GRAPH_BUDGET_SECONDS + 1)})
    assert item["status"] == "timeout"

  def test_a_refused_step_raises_for_the_state_machine_to_retry(self, rot):
    payload = MagicMock()
    payload.read.return_value = b'{"statusCode": 400, "error": "state is required"}'
    rot.lambda_client.invoke.return_value = {"Payload": payload}
    with pytest.raises(RuntimeError, match="state is required"):
      rot.check({"item": self._item(rot)})


class TestReport:
  def _report(self, mod, **run):
    run.setdefault("preflight", {"decision": "proceed", "trigger": "schedule"})
    outcome = mod.report({"run": run, "execution_arn": "arn:exec/this"})["outcome"]
    return outcome, mod.sns.publish.call_args.kwargs

  def _items(self, **statuses):
    return [{"name": n, "status": s, "message": "m"} for n, s in statuses.items()]

  def test_a_clean_run_is_a_success(self, rot):
    outcome, sent = self._report(
      rot,
      keys=self._items(valkey="success", admin="success"),
      postgres=self._items(postgres="success"),
      refresh=self._items(api="success"),
    )
    assert outcome == "success"
    assert sent["Subject"] == "Secrets Rotation Completed - test"
    assert "Graph API Key: not_requested" in sent["Message"]

  @pytest.mark.parametrize("status", ["failed", "stuck", "timeout"])
  def test_any_bad_rotation_fails_the_run(self, rot, status):
    outcome, sent = self._report(rot, keys=self._items(valkey="success", admin=status))
    assert outcome == "failed"
    assert sent["Subject"].startswith("[ALERT]")

  def test_a_bad_restart_fails_the_run(self, rot):
    outcome, _ = self._report(
      rot, keys=self._items(admin="success"), refresh=self._items(api="timeout")
    )
    assert outcome == "failed"

  def test_a_run_that_never_rotated_for_a_busy_dagster_fails(self, rot):
    outcome, sent = self._report(
      rot, preflight={"decision": "busy_timeout", "message": "Not rotated. Busy."}
    )
    assert outcome == "failed"
    assert "Not rotated. Busy." in sent["Message"]

  def test_an_error_in_the_run_fails_it(self, rot):
    outcome, _ = self._report(rot, error={"Error": "States.TaskFailed"})
    assert outcome == "failed"

  def test_the_email_links_to_the_run_in_the_console(self, rot):
    arn = "arn:aws:states:us-east-1:123456789012:execution:robosystems-secrets-rotation-test:abc"
    rot.report({"run": {"keys": self._items(admin="success")}, "execution_arn": arn})
    assert (
      "Run: https://us-east-1.console.aws.amazon.com/states/home"
      f"?region=us-east-1#/v2/executions/details/{arn}"
    ) in rot.sns.publish.call_args.kwargs["Message"]

  def test_nothing_rotated_is_a_skip(self, rot):
    outcome, sent = self._report(rot, keys=self._items(admin="skipped"))
    assert outcome == "skipped"
    assert sent["Subject"] == "Secrets Rotation Skipped - test"


class TestVerify:
  def _rotated(self, mod, when: datetime | None, enabled: bool = True):
    info = {"RotationEnabled": enabled}
    if when:
      info["LastRotatedDate"] = when
    mod.secretsmanager.describe_secret.return_value = info

  def test_quiet_when_every_secret_rotated_this_month(self, rot):
    self._rotated(rot, datetime.now(UTC))
    assert rot.verify({})["stale"] == []
    rot.sns.publish.assert_not_called()

  def test_alerts_on_a_secret_not_rotated_this_month(self, rot):
    self._rotated(rot, datetime.now(UTC) - timedelta(days=40))
    assert len(rot.verify({})["stale"]) == 4
    assert rot.sns.publish.call_args.kwargs["Subject"].startswith("[ALERT]")

  def test_a_secret_that_never_rotated_is_stale(self, rot):
    self._rotated(rot, None)
    assert "never" in rot.verify({})["stale"][0]

  def test_secrets_without_rotation_are_not_expected_to_rotate(self, rot):
    self._rotated(rot, None, enabled=False)
    assert rot.verify({})["stale"] == []

  def test_does_not_check_while_the_schedule_is_off(self, rot):
    rot.ssm.get_parameter.return_value = {"Parameter": {"Value": "false"}}
    assert rot.verify({}) == {"checked": False, "stale": []}
    rot.secretsmanager.describe_secret.assert_not_called()


def test_an_unknown_action_raises(rot):
  with pytest.raises(ValueError, match="Unknown action"):
    rot.lambda_handler({"action": "rotate-everything"}, None)
