"""Maintenance commands: secrets rotation and graph fleet maintenance.

Both jobs run on schedules inside AWS: the rotation state machine
(secrets-rotation.yaml) and the graph maintenance Lambda (graph-infra.yaml).
These commands start one by hand and show how recent rotations went. They talk
to AWS directly, not to the admin API, so they need no tunnel, and the profile
must be allowed to start an execution and invoke the function.
"""

import json
import os
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

import click
from rich.console import Console
from rich.table import Table

console = Console()

REGION = "us-east-1"

# Mirrors ALL_SECRETS in bin/lambda/secrets_rotation.py, which validates again.
ROTATABLE_SECRETS = ("valkey", "graph-api", "admin", "postgres")
POSTGRES = "postgres"

# The function's own timeout is 60s. A retried invoke would run the action twice.
_INVOKE_READ_TIMEOUT_S = 90


@contextmanager
def _aws_errors(action: str, aws_profile: str):
  from botocore.exceptions import BotoCoreError, ClientError

  try:
    yield
  except ClientError as e:
    error = e.response.get("Error", {})
    message = f"Could not {action}: {error.get('Message', str(e))}"
    if "AccessDenied" in error.get("Code", ""):
      message += (
        f"\n\nThe '{aws_profile}' profile is not allowed to do this. "
        "Pass a profile that is with --aws-profile."
      )
    raise click.ClickException(message)
  except BotoCoreError as e:
    raise click.ClickException(f"Could not {action}: {e}")


def _execution_link(execution_arn: str) -> str:
  return (
    f"https://{REGION}.console.aws.amazon.com/states/home"
    f"?region={REGION}#/v2/executions/details/{execution_arn}"
  )


class MaintenanceHelper:
  """AWS calls behind the maintenance commands."""

  def __init__(self, environment: str, aws_profile: str):
    self.environment = environment
    self.aws_profile = aws_profile

    import boto3
    from botocore.config import Config

    # The dev stack's endpoint overrides must not reach a deployed account.
    for name in [n for n in os.environ if n.startswith("AWS_ENDPOINT_URL")]:
      os.environ.pop(name, None)

    session = boto3.Session(profile_name=aws_profile, region_name=REGION)
    self.cloudformation = session.client("cloudformation")
    self.stepfunctions = session.client("stepfunctions")
    self.lambda_client = session.client(
      "lambda",
      config=Config(
        read_timeout=_INVOKE_READ_TIMEOUT_S, retries={"total_max_attempts": 1}
      ),
    )

  def _stack_output(self, stack_name: str, key: str) -> str:
    with _aws_errors(f"read the {stack_name} stack", self.aws_profile):
      stacks = self.cloudformation.describe_stacks(StackName=stack_name)["Stacks"]
    for output in stacks[0].get("Outputs", []) if stacks else []:
      if output["OutputKey"] == key:
        return output["OutputValue"]
    raise click.ClickException(
      f"Stack {stack_name} has no {key} output. Has it been deployed since "
      "maintenance moved into AWS?"
    )

  def rotation_state_machine_arn(self) -> str:
    return self._stack_output(
      f"RoboSystemsSecretsRotation{self.environment.capitalize()}",
      "RotationStateMachineArn",
    )

  def maintenance_function_name(self) -> str:
    return self._stack_output(
      f"RoboSystemsGraphInfra{self.environment.capitalize()}",
      "GraphMaintenanceFunctionName",
    )

  def list_rotations(
    self, state_machine_arn: str, limit: int, status: str | None = None
  ) -> list[dict[str, Any]]:
    kwargs: dict[str, Any] = {
      "stateMachineArn": state_machine_arn,
      "maxResults": limit,
    }
    if status:
      kwargs["statusFilter"] = status
    with _aws_errors("list rotation runs", self.aws_profile):
      return self.stepfunctions.list_executions(**kwargs)["executions"]

  def start_rotation(self, state_machine_arn: str, request: dict[str, Any]) -> str:
    name = f"manual-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}"
    with _aws_errors("start the rotation", self.aws_profile):
      return self.stepfunctions.start_execution(
        stateMachineArn=state_machine_arn,
        name=name,
        input=json.dumps(request),
      )["executionArn"]

  def invoke_maintenance(self, action: str) -> dict[str, Any]:
    function_name = self.maintenance_function_name()
    with _aws_errors(f"run {action}", self.aws_profile):
      response = self.lambda_client.invoke(
        FunctionName=function_name,
        InvocationType="RequestResponse",
        Payload=json.dumps({"action": action, "trigger": "manual"}).encode(),
      )
    result = json.loads(response["Payload"].read() or b"{}")
    if response.get("FunctionError"):
      raise click.ClickException(
        f"{action} failed: {result.get('errorMessage', result)}"
      )
    return result


def _require_remote_env(environment: str) -> None:
  if environment == "dev":
    raise click.ClickException(
      "The 'maintenance' commands require staging or prod environment.\n"
      "Local development has no rotation state machine or graph fleet."
    )


def _duration(execution: dict[str, Any]) -> str:
  stopped = execution.get("stopDate")
  if not stopped:
    return "-"
  minutes, seconds = divmod(int((stopped - execution["startDate"]).total_seconds()), 60)
  return f"{minutes}m {seconds:02d}s"


@click.group()
def maintenance():
  """Start scheduled maintenance by hand: secrets rotation, graph AMI, Docker prune."""
  pass


@maintenance.command("rotate-secrets")
@click.option(
  "--secret",
  "secrets",
  multiple=True,
  type=click.Choice(ROTATABLE_SECRETS),
  help="Rotate only this secret (repeat for several). Default: all of them",
)
@click.option(
  "--skip-refresh",
  is_flag=True,
  help="Do not restart services afterwards. Postgres is never rotated without it",
)
@click.option(
  "--ignore-busy",
  is_flag=True,
  help="Rotate even while Dagster runs are in flight (they can fail)",
)
@click.option("--yes", "-y", is_flag=True, help="Skip confirmation prompt")
@click.pass_obj
def rotate_secrets(client, secrets, skip_refresh, ignore_busy, yes):
  """Start a secrets rotation run.

  Rotates the keys, then Postgres, then restarts every service that holds a
  rotated credential. The run emails a report when it ends.
  """
  _require_remote_env(client.environment)
  requested = list(secrets) or list(ROTATABLE_SECRETS)
  rotating = [s for s in requested if not (skip_refresh and s == POSTGRES)]
  if not rotating:
    raise click.ClickException(
      "Nothing to rotate: Postgres is never rotated without the restart that "
      "follows it. Drop --skip-refresh."
    )

  helper = MaintenanceHelper(client.environment, client.aws_profile)
  state_machine_arn = helper.rotation_state_machine_arn()

  running = helper.list_rotations(state_machine_arn, limit=5, status="RUNNING")
  if running:
    raise click.ClickException(
      f"A rotation is already running ({running[0]['name']}). A second run "
      "would stop without rotating and raise an alert.\n"
      f"  {_execution_link(running[0]['executionArn'])}"
    )

  console.print(f"\n[bold]Secrets rotation[/bold] ({client.environment})")
  console.print(f"  Secrets: {', '.join(rotating)}")
  if skip_refresh and POSTGRES in requested:
    console.print("  [yellow]postgres is left out: it needs the restart[/yellow]")
  console.print(
    "  Restart: "
    + (
      "[yellow]skipped[/yellow]"
      if skip_refresh
      else "every service that holds a rotated credential"
    )
  )
  console.print(
    "  Dagster: "
    + (
      "[yellow]not waited for; in-flight runs can fail[/yellow]"
      if ignore_busy
      else "waits up to two hours for in-flight runs, then alerts without rotating"
    )
  )

  if not yes:
    click.confirm("\nStart the rotation?", abort=True)

  request: dict[str, Any] = {"trigger": "manual"}
  if secrets:
    request["secrets"] = requested
  if skip_refresh:
    request["skip_refresh"] = True
  if ignore_busy:
    request["ignore_busy"] = True

  execution_arn = helper.start_rotation(state_machine_arn, request)
  console.print("\n[green]Rotation started[/green]")
  console.print(f"  {_execution_link(execution_arn)}")
  console.print(
    f"\n[dim]Follow it with: just admin {client.environment} "
    "maintenance rotation-status[/dim]"
  )


@maintenance.command("rotation-status")
@click.option("--limit", default=10, show_default=True, help="Runs to show")
@click.pass_obj
def rotation_status(client, limit):
  """Show recent secrets rotation runs, newest first."""
  _require_remote_env(client.environment)
  helper = MaintenanceHelper(client.environment, client.aws_profile)
  executions = helper.list_rotations(helper.rotation_state_machine_arn(), limit=limit)

  if not executions:
    console.print("\n[yellow]No rotation runs yet.[/yellow]")
    return

  table = Table(title=f"Secrets rotation runs ({client.environment})")
  table.add_column("Started (UTC)")
  table.add_column("Status")
  table.add_column("Duration")
  table.add_column("Run")
  colors = {"SUCCEEDED": "green", "RUNNING": "cyan"}
  for execution in executions:
    status = execution["status"]
    color = colors.get(status, "red")
    table.add_row(
      execution["startDate"].astimezone(UTC).strftime("%Y-%m-%d %H:%M"),
      f"[{color}]{status}[/{color}]",
      _duration(execution),
      execution["name"],
    )
  console.print()
  console.print(table)
  console.print(
    "\n[dim]SUCCEEDED also covers a run that found nothing to rotate; "
    "the emailed report names each secret.[/dim]"
  )
  console.print(f"[dim]Latest: {_execution_link(executions[0]['executionArn'])}[/dim]")


@maintenance.command("update-ami")
@click.option("--yes", "-y", is_flag=True, help="Skip confirmation prompt")
@click.pass_obj
def update_ami(client, yes):
  """Pin the latest Amazon Linux AMI for the graph fleet.

  Only the pin moves. Writers take the new AMI at the next deploy that cycles
  them.
  """
  _require_remote_env(client.environment)
  helper = MaintenanceHelper(client.environment, client.aws_profile)

  if not yes:
    click.confirm(
      f"\nPin the latest AMI for the {client.environment} graph fleet?", abort=True
    )

  result = helper.invoke_maintenance("update-ami")
  if not result.get("changed"):
    console.print(
      f"\n[green]Already up to date[/green]: {result.get('ami_id', 'unknown')}"
    )
    return

  console.print(
    f"\n[green]AMI pinned[/green]: {result.get('previous_ami_id') or 'not set'} "
    f"-> [bold]{result.get('ami_id')}[/bold]"
  )
  console.print(
    "[dim]Nothing has been rolled. The writers move onto it at the next deploy "
    "with cycle_writers.[/dim]"
  )


@maintenance.command("docker-cleanup")
@click.option("--yes", "-y", is_flag=True, help="Skip confirmation prompt")
@click.pass_obj
def docker_cleanup(client, yes):
  """Prune Docker on every graph writer."""
  _require_remote_env(client.environment)
  helper = MaintenanceHelper(client.environment, client.aws_profile)

  if not yes:
    click.confirm(
      f"\nPrune Docker on the {client.environment} graph writers?", abort=True
    )

  result = helper.invoke_maintenance("docker-cleanup")
  command_id = result.get("command_id", "unknown")
  console.print(f"\n[green]Cleanup dispatched[/green]: SSM command {command_id}")
  console.print(
    "[dim]Each writer reports on its own: aws ssm list-command-invocations "
    f"--command-id {command_id}[/dim]"
  )
