"""
Scheduled graph fleet maintenance: pin the latest AMI, prune Docker.

Two actions, each one short call started by an EventBridge schedule or by hand.

- `update-ami` pins the latest Amazon Linux 2023 ARM64 AMI in SSM
  (`/robosystems/{env}/graph/ami-id`). It does not roll the fleet: only a deploy
  writes the new ImageId into the launch template, so the email says one is due.
- `docker-cleanup` dispatches the stack's cleanup document across the writers
  and returns. Each instance's result is its own SSM invocation; a failed or
  timed-out one pages through the stack's cleanup failure rule.
"""

import logging
import os
from datetime import UTC, datetime
from typing import Any

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

ssm = boto3.client("ssm")
ec2 = boto3.client("ec2")
sns = boto3.client("sns")

ENVIRONMENT = os.environ["ENVIRONMENT"]
ALERT_TOPIC_ARN = os.environ["ALERT_TOPIC_ARN"]
CLEANUP_DOCUMENT = os.environ["CLEANUP_DOCUMENT_NAME"]

LATEST_AMI_PARAMETER = (
  "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64"
)
PINNED_AMI_PARAMETER = f"/robosystems/{ENVIRONMENT}/graph/ami-id"

# Scheduled AMI updates run only while this is "true"; a run started by hand
# always runs.
AMI_ENABLED_PARAMETER = f"/robosystems/{ENVIRONMENT}/features/GRAPH_AMI_AUTO_UPDATE"

# Every writer tier carries LadybugRole=writer; the tier is on WriterTier.
WRITER_TARGETS = [
  {"Key": "tag:Environment", "Values": [ENVIRONMENT]},
  {"Key": "tag:LadybugRole", "Values": ["writer"]},
]


def _parameter(name: str) -> str | None:
  try:
    return ssm.get_parameter(Name=name)["Parameter"]["Value"]
  except ClientError as e:
    if e.response["Error"]["Code"] == "ParameterNotFound":
      return None
    raise


def update_ami(event: dict[str, Any]) -> dict[str, Any]:
  if event.get("trigger") == "schedule" and (
    (_parameter(AMI_ENABLED_PARAMETER) or "").strip().lower() != "true"
  ):
    logger.info("Scheduled AMI update is off (%s)", AMI_ENABLED_PARAMETER)
    return {"action": "update-ami", "changed": False, "enabled": False}

  latest = _parameter(LATEST_AMI_PARAMETER)
  if not latest:
    raise RuntimeError(f"No AMI at {LATEST_AMI_PARAMETER}")
  current = _parameter(PINNED_AMI_PARAMETER)
  if latest == current:
    logger.info("AMI already up to date: %s", latest)
    return {"action": "update-ami", "changed": False, "ami_id": latest}

  images = ec2.describe_images(ImageIds=[latest]).get("Images", [])
  ami_name = images[0].get("Name", "") if images else ""
  ssm.put_parameter(
    Name=PINNED_AMI_PARAMETER,
    Value=latest,
    Type="String",
    Description=f"Graph AMI: {ami_name} (updated by graph maintenance)",
    Overwrite=True,
  )
  logger.info("Pinned %s (was %s)", latest, current)

  sns.publish(
    TopicArn=ALERT_TOPIC_ARN,
    Subject=f"Graph AMI Updated - {ENVIRONMENT}",
    Message="\n".join(
      [
        "RoboSystems Graph AMI Maintenance Report",
        "==========================================",
        "",
        f"Environment: {ENVIRONMENT}",
        f"Trigger: {event.get('trigger', 'manual')}",
        f"Timestamp: {datetime.now(UTC).strftime('%Y-%m-%dT%H:%M:%SZ')}",
        "",
        f"Previous AMI: {current or 'not set'}",
        f"Latest AMI:   {latest}",
        f"AMI Name:     {ami_name}",
        "",
        f"{PINNED_AMI_PARAMETER} now holds the new AMI. The fleet moves onto it "
        "at the next deploy; nothing has been rolled.",
      ]
    ),
  )
  return {
    "action": "update-ami",
    "changed": True,
    "ami_id": latest,
    "previous_ami_id": current,
  }


def docker_cleanup(event: dict[str, Any]) -> dict[str, Any]:
  command = ssm.send_command(
    DocumentName=CLEANUP_DOCUMENT,
    Comment=f"graph docker cleanup ({ENVIRONMENT})",
    Targets=WRITER_TARGETS,
    MaxConcurrency="20%",
    MaxErrors="50%",
  )["Command"]
  logger.info("Dispatched docker cleanup: command %s", command["CommandId"])
  return {"action": "docker-cleanup", "command_id": command["CommandId"]}


ACTIONS = {"update-ami": update_ami, "docker-cleanup": docker_cleanup}


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
  """Dispatch on `event["action"]`. Failures propagate to the Errors alarm."""
  action = event.get("action")
  if action not in ACTIONS:
    raise ValueError(f"Unknown action: {action}")
  return ACTIONS[action](event)


def lambda_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
  """AWS Lambda entry point"""
  return handler(event, context)
