"""
Monthly secrets rotation, one step at a time.

The worker behind the rotation state machine (secrets-rotation.yaml). The state
machine owns the order and the waiting; every decision is made here, so each
step is a short call and the state travels in the execution, never in the
Lambda.

A run is: preflight, the three keys in parallel, Postgres, a restart of every
service that holds a rotated credential, a report. Each unit of work is an
*item* (`{"kind", "name", "status", ...}`): `start` begins it, `check` polls it
until its status leaves `pending`. An item never raises for an operational
outcome; it ends in a status, so one failed rotation does not stop the others
and the report can name each one.

- Postgres rotates last and only when the restart follows it: running tasks
  hold the old password until they are replaced.
- An unfinished Postgres or Valkey rotation is finished by hand, never stripped:
  its pending value may already be live, and a new rotation would replace it.
- The restart is skipped when Postgres started and did not finish cleanly: it
  may still be applying the new password, and a restart would inject the old one.
- Runs wait for Dagster to go idle, and alert instead of rotating if it never
  does.
"""

import json
import logging
import os
import time
from datetime import UTC, datetime
from typing import Any

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

secretsmanager = boto3.client("secretsmanager")
ecs = boto3.client("ecs")
ssm = boto3.client("ssm")
sns = boto3.client("sns")
sfn = boto3.client("stepfunctions")
lambda_client = boto3.client("lambda")

ENVIRONMENT = os.environ["ENVIRONMENT"]
ALERT_TOPIC_ARN = os.environ["ALERT_TOPIC_ARN"]
GRAPH_REFRESH_FUNCTION = os.environ["GRAPH_REFRESH_FUNCTION"]

# Scheduled runs rotate only while this is "true"; a run started by hand always
# runs. Read at run time, so the switch needs no deploy.
ENABLED_PARAMETER = f"/robosystems/{ENVIRONMENT}/features/SECRETS_ROTATION_ENABLED"

# Keys rotate first, in parallel; Postgres follows them.
KEY_SECRETS = ("valkey", "graph-api", "admin")
POSTGRES = "postgres"
ALL_SECRETS = (*KEY_SECRETS, POSTGRES)

# A pending version on these is a half-applied credential, never stripped.
MANUAL_FINISH_SECRETS = (POSTGRES, "valkey")

SECRET_LABELS = {
  "postgres": "PostgreSQL Password",
  "valkey": "Valkey Auth Token",
  "graph-api": "Graph API Key",
  "admin": "Admin API Key",
}

# How long a rotation may hold its pending version. Valkey applies the new
# token to the cluster before it finishes, which can take most of half an hour.
ROTATION_TIMEOUT_SECONDS = {"valkey": 1800}
DEFAULT_ROTATION_TIMEOUT_SECONDS = 300

# How long a run waits for Dagster to go idle before it alerts and stops.
BUSY_WAIT_SECONDS = 7200

DAGSTER_CLUSTER = f"robosystems-dagster-{ENVIRONMENT}-cluster"
# The run launcher tags every run task with its run id; service tasks carry none.
DAGSTER_RUN_TAG = "dagster/run_id"

# (cluster, service, seconds to stabilise). The daemon runs migrations on boot.
ECS_SERVICES: dict[str, tuple[str, str, int]] = {
  "api": (
    f"robosystems-api-{ENVIRONMENT}-cluster",
    f"robosystems-api-{ENVIRONMENT}-service",
    600,
  ),
  "worker": (DAGSTER_CLUSTER, f"robosystems-worker-{ENVIRONMENT}", 900),
  "dagster-daemon": (
    DAGSTER_CLUSTER,
    f"robosystems-dagster-daemon-{ENVIRONMENT}",
    900,
  ),
  "dagster-webserver": (
    DAGSTER_CLUSTER,
    f"robosystems-dagster-webserver-{ENVIRONMENT}",
    600,
  ),
}

# Writers only: replicas re-read the Graph API key without a restart, and a
# restarted replica is replaced, since its warmup outlasts the health check.
GRAPH_NODE_TYPES = "writer"
GRAPH_MAX_WAIT_MINUTES = 30
# The walk's own deadline bounds waiting on busy writers; this also covers the
# refreshes themselves.
GRAPH_BUDGET_SECONDS = (GRAPH_MAX_WAIT_MINUTES + 50) * 60

PENDING = "pending"
FAILURE_STATUSES = ("failed", "stuck", "timeout")


def _now() -> int:
  return int(time.time())


def _done(item: dict[str, Any], status: str, message: str) -> dict[str, Any]:
  return {**item, "status": status, "message": message}


def _stages(versions: dict[str, list[str]], stage: str) -> list[str]:
  return [vid for vid, stages in versions.items() if stage in stages]


# ----------------------------------------------------------------------------
# Preflight
# ----------------------------------------------------------------------------


def _schedule_enabled() -> bool:
  try:
    value = ssm.get_parameter(Name=ENABLED_PARAMETER)["Parameter"]["Value"]
  except ClientError as e:
    if e.response["Error"]["Code"] == "ParameterNotFound":
      return False
    raise
  return value.strip().lower() == "true"


def _dagster_runs() -> list[str]:
  """Job names of the Dagster runs in flight, read from their ECS tasks."""
  jobs: list[str] = []
  try:
    pages = ecs.get_paginator("list_tasks").paginate(
      cluster=DAGSTER_CLUSTER, desiredStatus="RUNNING"
    )
    arns = [arn for page in pages for arn in page["taskArns"]]
  except ClientError as e:
    if e.response["Error"]["Code"] == "ClusterNotFoundException":
      return jobs
    raise
  for i in range(0, len(arns), 100):
    described = ecs.describe_tasks(
      cluster=DAGSTER_CLUSTER, tasks=arns[i : i + 100], include=["TAGS"]
    )
    for task in described["tasks"]:
      tags = {t["key"]: t["value"] for t in task.get("tags", [])}
      if DAGSTER_RUN_TAG in tags:
        jobs.append(tags.get("dagster/job_name", "unknown"))
  return jobs


def _other_executions(event: dict[str, Any]) -> int:
  machine, execution = event.get("state_machine_arn"), event.get("execution_arn")
  if not machine:
    return 0
  running = sfn.list_executions(stateMachineArn=machine, statusFilter="RUNNING")
  return sum(1 for e in running["executions"] if e["executionArn"] != execution)


def _requested_secrets(value: Any) -> list[str]:
  if not value:
    return list(ALL_SECRETS)
  if isinstance(value, str):
    value = value.replace(",", " ").split()
  unknown = [s for s in value if s not in ALL_SECRETS]
  if unknown:
    raise ValueError(
      f"Unknown secret(s): {', '.join(unknown)}. Known: {', '.join(ALL_SECRETS)}"
    )
  return list(value)


def preflight(event: dict[str, Any]) -> dict[str, Any]:
  """Decide whether the run rotates now, waits, or stops.

  `decision` is `proceed`, `wait` (Dagster busy; call again), `disabled`
  (scheduled run with the switch off), `duplicate` or `busy_timeout`.
  """
  request = event.get("input") or {}
  trigger = request.get("trigger", "manual")
  secrets = _requested_secrets(request.get("secrets"))
  skip_refresh = bool(request.get("skip_refresh", False))
  ignore_busy = bool(request.get("ignore_busy", False))
  started_at = int(
    datetime.fromisoformat(
      event.get("execution_started", datetime.now(UTC).isoformat())
    ).timestamp()
  )

  result: dict[str, Any] = {
    "trigger": trigger,
    "skip_refresh": skip_refresh,
    "key_items": [
      {"kind": "rotate", "name": name} for name in KEY_SECRETS if name in secrets
    ],
    # Never without the restart that follows it.
    "postgres_items": [{"kind": "rotate", "name": POSTGRES}]
    if POSTGRES in secrets and not skip_refresh
    else [],
    "message": "",
  }

  if trigger == "schedule" and not _schedule_enabled():
    return {
      **result,
      "decision": "disabled",
      "message": f"Scheduled rotation is off ({ENABLED_PARAMETER} is not true)",
    }
  if _other_executions(event):
    return {
      **result,
      "decision": "duplicate",
      "message": "Another rotation is already running; this one did nothing",
    }
  if not ignore_busy:
    runs = _dagster_runs()
    if runs:
      waited = _now() - started_at
      summary = f"{len(runs)} Dagster run(s) in flight: {', '.join(sorted(set(runs)))}"
      if waited >= BUSY_WAIT_SECONDS:
        return {
          **result,
          "decision": "busy_timeout",
          "message": f"Not rotated. Still busy after {waited // 60} minutes. {summary}",
        }
      logger.info("Waiting for Dagster: %s", summary)
      return {**result, "decision": "wait", "message": summary}
  return {**result, "decision": "proceed"}


# ----------------------------------------------------------------------------
# Rotation items
# ----------------------------------------------------------------------------


def _rotate_start(item: dict[str, Any]) -> dict[str, Any]:
  name = item["name"]
  secret_id = f"robosystems/{ENVIRONMENT}/{name}"
  try:
    info = secretsmanager.describe_secret(SecretId=secret_id)
  except ClientError as e:
    if e.response["Error"]["Code"] == "ResourceNotFoundException":
      return _done(item, "skipped", "Secret not found")
    raise
  if not info.get("RotationEnabled"):
    return _done(item, "skipped", "Rotation not enabled")

  versions = info.get("VersionIdsToStages", {})
  current = next(iter(_stages(versions, "AWSCURRENT")), None)
  pending = [vid for vid in _stages(versions, "AWSPENDING") if vid != current]
  if pending:
    if name in MANUAL_FINISH_SECRETS:
      logger.error("Unfinished %s rotation on version %s", name, pending[0])
      return _done(item, "stuck", "Unfinished rotation needs a manual finish")
    for version_id in pending:
      secretsmanager.update_secret_version_stage(
        SecretId=secret_id, VersionStage="AWSPENDING", RemoveFromVersionId=version_id
      )

  try:
    secretsmanager.rotate_secret(
      SecretId=secret_id, RotationLambdaARN=info["RotationLambdaARN"]
    )
  except ClientError as e:
    logger.error("Could not start the %s rotation: %s", name, e)
    return _done(item, "failed", "Failed to trigger rotation")
  return {
    **item,
    "status": PENDING,
    "message": "Rotation in progress",
    "secret_id": secret_id,
    "initial_current": current,
    "started_at": _now(),
  }


def _rotate_check(item: dict[str, Any]) -> dict[str, Any]:
  secret_id = item["secret_id"]
  versions = secretsmanager.describe_secret(SecretId=secret_id).get(
    "VersionIdsToStages", {}
  )
  pending = _stages(versions, "AWSPENDING")
  if not pending:
    return _done(item, "success", "Rotated successfully")
  timeout = ROTATION_TIMEOUT_SECONDS.get(item["name"], DEFAULT_ROTATION_TIMEOUT_SECONDS)
  if _now() - item["started_at"] < timeout:
    return item

  current = next(iter(_stages(versions, "AWSCURRENT")), None)
  if current == item.get("initial_current"):
    return _done(item, "timeout", f"Rotation timed out after {timeout}s")
  # The new value is live; only the label was left behind.
  for version_id in pending:
    try:
      secretsmanager.update_secret_version_stage(
        SecretId=secret_id, VersionStage="AWSPENDING", RemoveFromVersionId=version_id
      )
    except ClientError as e:
      logger.warning(
        "Could not remove AWSPENDING after the %s rotation: %s", item["name"], e
      )
  return _done(item, "success", "Rotated (leftover AWSPENDING label removed)")


# ----------------------------------------------------------------------------
# ECS restart items
# ----------------------------------------------------------------------------


def _describe_service(cluster: str, service: str) -> dict[str, Any] | None:
  try:
    services = ecs.describe_services(cluster=cluster, services=[service])["services"]
  except ClientError as e:
    if e.response["Error"]["Code"] == "ClusterNotFoundException":
      return None
    raise
  active = [s for s in services if s.get("status") == "ACTIVE"]
  return active[0] if active else None


def _ecs_start(item: dict[str, Any]) -> dict[str, Any]:
  cluster, service, _ = ECS_SERVICES[item["name"]]
  if _describe_service(cluster, service) is None:
    return _done(item, "skipped", "Service not found")
  # The image is unchanged, so force the restart: credentials are cached
  # in-process and a rotated secret only takes effect in a new process.
  ecs.update_service(cluster=cluster, service=service, forceNewDeployment=True)
  return {
    **item,
    "status": PENDING,
    "message": "Restart in progress",
    "started_at": _now(),
  }


def _ecs_check(item: dict[str, Any]) -> dict[str, Any]:
  cluster, service, budget = ECS_SERVICES[item["name"]]
  described = _describe_service(cluster, service)
  if described is None:
    return _done(item, "failed", "Service disappeared during the restart")
  deployments = described.get("deployments", [])
  primary = next((d for d in deployments if d.get("status") == "PRIMARY"), {})
  if primary.get("rolloutState") == "FAILED":
    return _done(
      item, "failed", primary.get("rolloutStateReason") or "Deployment failed"
    )
  if (
    len(deployments) == 1
    and primary.get("rolloutState", "COMPLETED") == "COMPLETED"
    and primary.get("runningCount") == primary.get("desiredCount")
  ):
    return _done(item, "success", "Restarted on the new credentials")
  if _now() - item["started_at"] >= budget:
    return _done(
      item,
      "timeout",
      f"Not stable after {budget}s "
      f"({primary.get('runningCount')}/{primary.get('desiredCount')} running)",
    )
  return item


# ----------------------------------------------------------------------------
# Graph writer restart item
# ----------------------------------------------------------------------------


def _invoke_refresh(payload: dict[str, Any]) -> dict[str, Any]:
  response = lambda_client.invoke(
    FunctionName=GRAPH_REFRESH_FUNCTION, Payload=json.dumps(payload).encode()
  )
  body = json.loads(response["Payload"].read())
  if response.get("FunctionError") or body.get("statusCode") != 200:
    raise RuntimeError(
      f"Graph refresh {payload['action']} failed: "
      f"{body.get('error') or body.get('errorMessage') or 'unknown'}"
    )
  # The per-step log lives in the refresh function's own log group.
  return {k: v for k, v in body.items() if k not in ("statusCode", "log")}


def _graph_settle(item: dict[str, Any], walk: dict[str, Any]) -> dict[str, Any]:
  item = {**item, "walk": walk}
  phase = walk["phase"]
  if phase == "complete":
    outcomes = walk.get("outcomes", [])
    if not outcomes:
      return _done(item, "skipped", "No writers running")
    skipped = sum(
      1 for o in outcomes if str(o.get("result", "")).startswith("skipped-")
    )
    message = f"{len(outcomes)} writer(s) walked"
    if skipped:
      message += f", {skipped} skipped (not yet on the refresh script)"
    return _done(item, "success", message)
  if phase == "failed":
    failure = walk.get("failure") or {}
    return _done(
      item,
      "failed",
      f"Failed on {failure.get('instance_id')} "
      f"({failure.get('status')} {failure.get('status_details')}, "
      f"command {failure.get('command_id')}); "
      f"{len(walk.get('queue', []))} not attempted",
    )
  if phase == "deferred":
    return _done(
      item,
      "failed",
      f"Still busy after {GRAPH_MAX_WAIT_MINUTES} minutes, left on the old "
      f"credentials: {', '.join(walk.get('queue', []))}",
    )
  if _now() - item["started_at"] >= GRAPH_BUDGET_SECONDS:
    current = (walk.get("current") or {}).get("instance_id", "none")
    return _done(
      item,
      "timeout",
      f"Did not finish within the budget. In flight: {current}; "
      f"not attempted: {', '.join(walk.get('queue', [])) or 'none'}",
    )
  return item


def _graph_start(item: dict[str, Any]) -> dict[str, Any]:
  walk = _invoke_refresh(
    {
      "action": "start",
      "environment": ENVIRONMENT,
      "node_types": GRAPH_NODE_TYPES,
      "max_wait_minutes": GRAPH_MAX_WAIT_MINUTES,
      "force_restart": True,
    }
  )
  item = {
    **item,
    "status": PENDING,
    "message": "Walking the writers",
    "started_at": _now(),
  }
  return _graph_settle(item, walk)


def _graph_check(item: dict[str, Any]) -> dict[str, Any]:
  return _graph_settle(item, _invoke_refresh({"action": "step", "state": item["walk"]}))


ITEM_STEPS = {
  "rotate": (_rotate_start, _rotate_check),
  "ecs": (_ecs_start, _ecs_check),
  "graph": (_graph_start, _graph_check),
}


def start(event: dict[str, Any]) -> dict[str, Any]:
  item = event["item"]
  return ITEM_STEPS[item["kind"]][0](item)


def check(event: dict[str, Any]) -> dict[str, Any]:
  item = event["item"]
  if item.get("status") != PENDING:
    return item
  return ITEM_STEPS[item["kind"]][1](item)


# ----------------------------------------------------------------------------
# Plan, report, verify
# ----------------------------------------------------------------------------


def plan_refresh(event: dict[str, Any]) -> dict[str, Any]:
  """Decide whether the restart follows the rotations that just ran."""
  rotations = [*(event.get("keys") or []), *(event.get("postgres") or [])]
  status = {r["name"]: r["status"] for r in rotations}
  if event.get("skip_refresh"):
    return {"refresh": False, "items": [], "message": "Skipped by request"}
  if status.get(POSTGRES, "skipped") not in ("success", "skipped"):
    return {
      "refresh": False,
      "items": [],
      "message": "Not restarted: the PostgreSQL rotation did not finish cleanly",
    }
  if "success" not in status.values():
    return {"refresh": False, "items": [], "message": "Nothing rotated"}
  return {
    "refresh": True,
    "items": [{"kind": "ecs", "name": name} for name in ECS_SERVICES]
    + [{"kind": "graph", "name": "graph-writers"}],
    "message": "",
  }


def _execution_link(execution_arn: str) -> str:
  """The execution's console page, or the ARN itself if it is not one."""
  parts = execution_arn.split(":")
  if len(parts) < 7 or parts[2] != "states":
    return execution_arn
  region = parts[3]
  return (
    f"https://{region}.console.aws.amazon.com/states/home"
    f"?region={region}#/v2/executions/details/{execution_arn}"
  )


def report(event: dict[str, Any]) -> dict[str, Any]:
  """Email the run's result. `outcome` is `success`, `failed` or `skipped`.

  `run` is the execution's whole state; a stage the run never reached is absent.
  """
  run = event.get("run") or {}
  preflight_result = run.get("preflight") or {}
  rotations = [*(run.get("keys") or []), *(run.get("postgres") or [])]
  refresh = run.get("refresh") or []
  plan = run.get("plan") or {}
  error = run.get("error")

  by_name = {r["name"]: r for r in rotations}
  items = [*rotations, *refresh]
  stopped = preflight_result.get("decision") in ("busy_timeout", "duplicate")
  failed = bool(error) or stopped or any(i["status"] in FAILURE_STATUSES for i in items)
  rotated = any(r["status"] == "success" for r in rotations)

  if failed:
    outcome, subject = "failed", f"[ALERT] Secrets Rotation Failed - {ENVIRONMENT}"
  elif rotated:
    outcome, subject = "success", f"Secrets Rotation Completed - {ENVIRONMENT}"
  else:
    outcome, subject = "skipped", f"Secrets Rotation Skipped - {ENVIRONMENT}"

  lines = [
    "RoboSystems Secrets Rotation Report",
    "=====================================",
    "",
    f"Environment: {ENVIRONMENT}",
    f"Trigger: {preflight_result.get('trigger', 'unknown')}",
    f"Timestamp: {datetime.now(UTC).strftime('%Y-%m-%dT%H:%M:%SZ')}",
    f"Run: {_execution_link(event.get('execution_arn', 'unknown'))}",
    "",
  ]
  if preflight_result.get("message"):
    lines += [preflight_result["message"], ""]
  if error:
    lines += [f"The run stopped on an error: {json.dumps(error)[:1500]}", ""]
  lines += ["Rotation Results:", "-----------------"]
  for name in (POSTGRES, *KEY_SECRETS):
    result = by_name.get(name)
    lines.append(
      f"{SECRET_LABELS[name]}: {result['status']} - {result['message']}"
      if result
      else f"{SECRET_LABELS[name]}: not_requested"
    )
  lines += ["", "Service Restart:", "----------------"]
  if refresh:
    lines += [f"{i['name']}: {i['status']} - {i['message']}" for i in refresh]
  else:
    lines.append(plan.get("message") or "Not reached")
  lines += ["", "---", "Sent by the secrets rotation state machine."]

  sns.publish(TopicArn=ALERT_TOPIC_ARN, Subject=subject, Message="\n".join(lines))
  return {"outcome": outcome}


def verify(event: dict[str, Any]) -> dict[str, Any]:
  """Alert when a secret has not rotated this month, whatever the reason.

  Runs after the rotation days. It reads the secrets themselves, so it catches
  a run that never started as well as one that failed.
  """
  if not _schedule_enabled():
    return {"checked": False, "stale": []}
  month_start = datetime.now(UTC).replace(
    day=1, hour=0, minute=0, second=0, microsecond=0
  )
  stale: list[str] = []
  for name in ALL_SECRETS:
    try:
      info = secretsmanager.describe_secret(
        SecretId=f"robosystems/{ENVIRONMENT}/{name}"
      )
    except ClientError as e:
      if e.response["Error"]["Code"] == "ResourceNotFoundException":
        continue
      raise
    if not info.get("RotationEnabled"):
      continue
    rotated = info.get("LastRotatedDate")
    if rotated is None or rotated < month_start:
      stale.append(
        f"{SECRET_LABELS[name]}: last rotated "
        f"{rotated.strftime('%Y-%m-%d') if rotated else 'never'}"
      )
  if stale:
    sns.publish(
      TopicArn=ALERT_TOPIC_ARN,
      Subject=f"[ALERT] Secrets Not Rotated This Month - {ENVIRONMENT}",
      Message="\n".join(
        [
          f"Scheduled rotation is on for {ENVIRONMENT}, but these secrets have "
          "not rotated this month:",
          "",
          *stale,
          "",
          "Check the rotation state machine's executions, then start a run by hand.",
        ]
      ),
    )
  return {"checked": True, "stale": stale}


ACTIONS = {
  "preflight": preflight,
  "start": start,
  "check": check,
  "plan_refresh": plan_refresh,
  "report": report,
  "verify": verify,
}


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
  """Dispatch on `event["action"]`. Failures propagate to the state machine."""
  action = event.get("action")
  if action not in ACTIONS:
    raise ValueError(f"Unknown action: {action}")
  return ACTIONS[action](event)


def lambda_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
  """AWS Lambda entry point"""
  return handler(event, context)
