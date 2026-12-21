"""
Manage the lifecycle of EBS data volumes for LadybugDB graph instances.

Two DynamoDB tables back this: the *volume registry* maps a volume to the
databases it carries and its claim state, and the *graph registry* maps a graph
to the instance and IP serving it. Both must be kept in step with EC2 reality —
a volume that moves without a graph-registry update leaves queries routed to a
dead instance.

Volumes are pooled rather than owned. A launching instance scans the pool for a
volume already holding one of its databases, takes an atomic claim on it
(`available` -> `claiming`), attaches, then marks it `attached`. Claims are a
lease: any handled failure releases its own claim, and `reclaim_stale_claims`
sweeps volumes whose holder died mid-flight, since a volume stuck in `claiming`
is invisible to every future scan.

Dispatch is by `action` on the event; see `handler`.
"""

import json
import logging
import os
import re
import time
from datetime import UTC, datetime, timedelta
from typing import Any

import boto3
from botocore.exceptions import ClientError

# Configure logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# Initialize AWS clients
ec2 = boto3.client("ec2")
dynamodb: Any = boto3.resource("dynamodb")
sns = boto3.client("sns")
cloudwatch = boto3.client("cloudwatch")

# Environment variables
ENVIRONMENT = os.environ["ENVIRONMENT"]
TABLE_NAME = os.environ["VOLUME_REGISTRY_TABLE"]
GRAPH_REGISTRY_TABLE = os.environ.get(
  "GRAPH_REGISTRY_TABLE", f"robosystems-graph-{ENVIRONMENT}-graph-registry"
)
ALERT_TOPIC = os.environ["ALERT_TOPIC_ARN"]
# Retention for pre-detach volume snapshots (tagged AutoDelete: true). This is
# the ONLY reaper (no DLM, no AWS Backup; graph backups live in S3). It governs
# deletion regardless of the snapshot's descriptive RetentionDays tag.
RETENTION_DAYS = int(os.environ.get("SNAPSHOT_RETENTION_DAYS", "7"))

# How long a volume may sit in `claiming` (the Lambda died mid-attach) before
# another launch may take it. Must exceed attach_and_register_volume's worst case
# so a slow-but-live attach is never stolen.
STALE_CLAIM_SECONDS = int(os.environ.get("STALE_CLAIM_SECONDS", "900"))

# Volume defaults (used as fallback when tier not found in TIER_VOLUME_SPEC)
DEFAULT_SIZE = 50  # GB
DEFAULT_TYPE = "gp3"
DEFAULT_IOPS = 3000
DEFAULT_THROUGHPUT = 125  # MB/s

# Per-tier volume spec.
#
# `size` is the INITIAL size, not a cap: the volume monitor expands at 80% usage
# and EBS can grow but never shrink, so start small. The product cap is
# instance_storage_limit_gb in .github/configs/graph.yml.
#
# `iops` / `throughput` are the gp3 performance FLOOR, re-asserted on every
# attach by reconcile_volume_performance (volumes outlive instances); it only
# ever raises a volume. The shared tier's nightly SEC rebuild is bound by small
# random reads, hence 12000 IOPS / 500 MB/s there.
#
# `idle_iops` / `idle_throughput` are what park_volume_performance lowers a
# volume to on detach. gp3 bills provisioned performance whether or not the
# volume is attached, and the shared master is attached a few hours a night.
TIER_VOLUME_SPEC: dict[str, dict[str, int]] = {
  "ladybug-standard": {"size": 20, "iops": 3000, "throughput": 125},
  "ladybug-large": {"size": 50, "iops": 3000, "throughput": 125},
  "ladybug-xlarge": {"size": 50, "iops": 3000, "throughput": 125},
  "ladybug-shared": {
    "size": 200,
    "iops": 12000,
    "throughput": 500,
    "idle_iops": DEFAULT_IOPS,
    "idle_throughput": DEFAULT_THROUGHPUT,
  },
}


def volume_spec_for_tier(tier: str) -> dict[str, int]:
  return TIER_VOLUME_SPEC.get(
    tier,
    {"size": DEFAULT_SIZE, "iops": DEFAULT_IOPS, "throughput": DEFAULT_THROUGHPUT},
  )


# DynamoDB tables
table = dynamodb.Table(TABLE_NAME)  # Volume registry
graph_table = dynamodb.Table(GRAPH_REGISTRY_TABLE)  # Graph registry


# VolumeType tag of a graph data volume: as this function creates it, then as the
# writer's userdata retags it at boot.
DATA_VOLUME_TYPES = {"GraphData", "LadybugData"}

DATABASE_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")


def _tags(resource: dict[str, Any]) -> dict[str, str]:
  return {tag["Key"]: tag["Value"] for tag in resource.get("Tags", [])}


def refusal_reason(event: dict[str, Any]) -> str | None:
  """Why this event must not run, or None.

  Every action works on this environment's graph writers and their data volumes;
  an event naming anything else is refused before it reaches one.
  """
  databases = event.get("databases") or []
  if not isinstance(databases, list) or not all(
    isinstance(db, str) and DATABASE_ID.fullmatch(db) for db in databases
  ):
    return "databases must be a list of database ids"

  if instance_id := event.get("instance_id"):
    reservations = ec2.describe_instances(InstanceIds=[instance_id])["Reservations"]
    tags = _tags(reservations[0]["Instances"][0]) if reservations else {}
    if tags.get("Environment") != ENVIRONMENT or tags.get("LadybugRole") != "writer":
      return f"Instance {instance_id} is not a {ENVIRONMENT} graph writer"

  if volume_id := event.get("volume_id"):
    volumes = ec2.describe_volumes(VolumeIds=[volume_id])["Volumes"]
    tags = _tags(volumes[0]) if volumes else {}
    if (
      tags.get("Environment") != ENVIRONMENT
      or tags.get("VolumeType") not in DATA_VOLUME_TYPES
    ):
      return f"Volume {volume_id} is not a {ENVIRONMENT} graph data volume"

  return None


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
  """Dispatch on `event["action"]` to the matching volume operation."""
  action = event.get("action")

  try:
    if reason := refusal_reason(event):
      logger.error(f"Refused {action}: {reason}")
      send_alert("Volume Manager Refused", f"Action: {action}\nReason: {reason}")
      return {"statusCode": 403, "error": reason}

    if action == "instance_launch":
      return handle_instance_launch(event)
    elif action == "get_or_create_volume":
      return get_or_create_volume(event)
    elif action == "attach_volume":
      return attach_volume(event)
    elif action == "detach_volume":
      return detach_volume(event)
    elif action == "park_volume":
      return park_volume(event)
    elif action == "expand_volume":
      return expand_volume(event)
    elif action == "cleanup_orphaned":
      return cleanup_orphaned_volumes()
    elif action == "cleanup_snapshots":
      return cleanup_old_snapshots(event)
    elif action == "restore_from_snapshot":
      return restore_from_snapshot(event)
    elif action == "register_volume":
      return register_volume(event)
    elif action == "snapshot_for_upgrade":
      return snapshot_for_upgrade(event)
    elif action == "sync_registry":
      return sync_registry_with_ec2(event)
    else:
      return {"statusCode": 400, "error": f"Unknown action: {action}"}
  except Exception as e:
    logger.error(f"Error in {action}: {e!s}", exc_info=True)
    send_alert("Volume Manager Error", f"Action: {action}\nError: {e!s}")
    return {"statusCode": 500, "error": "Internal server error"}


def handle_instance_launch(event: dict[str, Any]) -> dict[str, Any]:
  """Reattach the instance's existing data volume, or create one if none exists.

  Preferring an existing volume is what makes graph data survive instance
  replacement; creating a fresh one is the fallback for a genuinely new graph.
  """
  # Validate required fields (except availability_zone which we'll look up)
  required_fields = ["instance_id", "node_type"]
  for field in required_fields:
    if field not in event or not event[field]:
      error_msg = f"Missing or empty required field: {field}"
      logger.error(error_msg)
      return {"statusCode": 400, "error": error_msg}

  instance_id = event["instance_id"]
  node_type = event["node_type"]  # writer, shared_master, shared_replica
  tier = event.get("tier", "ladybug-standard")
  databases = event.get("databases", [])  # List of databases this instance should have

  # Always fetch the actual AZ from the instance - don't trust what's provided
  try:
    instance_info = ec2.describe_instances(InstanceIds=[instance_id])
    if (
      not instance_info["Reservations"]
      or not instance_info["Reservations"][0]["Instances"]
    ):
      error_msg = f"Instance {instance_id} not found"
      logger.error(error_msg)
      return {"statusCode": 404, "error": error_msg}

    az = instance_info["Reservations"][0]["Instances"][0]["Placement"][
      "AvailabilityZone"
    ]
    logger.info(f"Fetched AZ for instance {instance_id}: {az}")

  except Exception as e:
    error_msg = f"Failed to get AZ for instance {instance_id}: {e}"
    logger.error(error_msg)
    return {"statusCode": 500, "error": error_msg}

  logger.info(
    f"Handling instance launch for {instance_id}, node_type={node_type}, tier={tier}, az={az}, databases={databases}"
  )

  # For shared repositories, always look for existing SEC volume first
  # Even if databases list is empty on instance launch, we want to reattach SEC data
  if node_type == "shared_master" or (
    node_type == "writer" and tier == "ladybug-shared"
  ):
    # Same claim discipline as the writer path below: reclaim strays first so
    # a stranded `claiming` SEC volume is visible, then claim atomically before
    # attaching — two concurrent master launches must not both attach the same
    # volume and burn the VolumeInUse retry loop.
    reclaim_stale_claims(az, tier)
    candidates = find_volumes_with_database("sec", az, tier)
    if not candidates:
      # The registry row is the only thing this path consults, but the EBS
      # volume's tags carry the same facts durably. When the row is gone and
      # the volume is not, re-register it — minting an empty replacement while
      # the real one sits available in the same AZ is the worse failure.
      candidates = recover_unregistered_shared_volumes("sec", az, tier)
    for existing_volume in candidates:
      volume_id = existing_volume["volume_id"]
      if not claim_volume(volume_id, instance_id):
        continue
      logger.info(f"Claimed existing SEC volume {volume_id} for shared repository")
      try:
        # Preserve the SEC database in the volume's database list
        return attach_and_register_volume(volume_id, instance_id, ["sec"], tier=tier)
      except Exception:
        release_claim(volume_id, instance_id)
        raise

    # No existing SEC volume (or every candidate was claimed by a concurrent
    # launch) — fall through, ensuring SEC stays in the database list.
    if not databases:
      databases = ["sec"]
    elif "sec" not in databases:
      databases.append("sec")

  # Return anything stranded mid-claim to the pool before scanning, or a volume
  # whose claimant died would stay invisible to the `available` filter forever.
  reclaim_stale_claims(az, tier)

  # Check for any available volumes in the same AZ and tier
  # CRITICAL: Must match availability zone exactly to avoid attachment failures
  all_items = []
  last_evaluated_key = None

  # Handle pagination for large number of volumes
  while True:
    scan_params = {
      "FilterExpression": "availability_zone = :az AND tier = :tier AND #status = :status",
      "ExpressionAttributeNames": {"#status": "status"},
      "ExpressionAttributeValues": {":az": az, ":tier": tier, ":status": "available"},
    }

    if last_evaluated_key:
      scan_params["ExclusiveStartKey"] = last_evaluated_key

    response = table.scan(**scan_params)
    all_items.extend(response.get("Items", []))

    last_evaluated_key = response.get("LastEvaluatedKey")
    if not last_evaluated_key:
      break

  logger.info(f"Found {len(all_items)} available volumes in AZ {az} with tier {tier}")

  if all_items:
    # Double-check AZ matches (defensive programming)
    valid_volumes = [v for v in all_items if v.get("availability_zone") == az]

    if valid_volumes:
      # Try candidates in preference order, claiming each atomically before
      # attaching. A lost claim means a concurrent launch took that volume, so
      # move on rather than fail — the attach retry loop cannot help there,
      # since it waits on a volume that is now legitimately held.
      for volume, volume_databases in ordered_volume_candidates(
        valid_volumes, databases
      ):
        volume_id = volume["volume_id"]

        if not claim_volume(volume_id, instance_id):
          continue

        logger.info(
          f"Claimed volume {volume_id} with databases: {volume.get('databases')} in AZ {az}"
        )
        try:
          return attach_and_register_volume(
            volume_id, instance_id, volume_databases, tier=tier
          )
        except Exception:
          # Put it back so the next launch can use it; the instance still fails,
          # which is the pre-existing behaviour for a genuine attach failure.
          release_claim(volume_id, instance_id)
          raise

      logger.info(
        f"All {len(valid_volumes)} candidate volumes in AZ {az} were claimed by "
        "other instances; creating a new volume"
      )
    else:
      logger.warning(
        f"Found {len(all_items)} volumes but none in AZ {az}, creating new volume"
      )

  # No existing volume found, create new one
  logger.info("No existing volume found, creating new volume")
  if node_type == "shared_master":
    report_shared_master_volume_created(instance_id, az, tier)
  return create_and_attach_volume(instance_id, tier, az, databases, node_type)


def find_volumes_with_database(database: str, az: str, tier: str) -> list[dict]:
  """Find available volumes carrying a specific database, oldest first.

  Ordered (rather than ``Items[0]`` of an unsorted scan) so that if a stray
  duplicate ever exists — e.g. an empty volume minted by a launch that raced
  the previous master's detach — every caller deterministically prefers the
  long-lived original over the accident.
  """
  response = table.scan(
    FilterExpression="contains(databases, :db) AND availability_zone = :az AND tier = :tier AND #status = :status",
    ExpressionAttributeNames={"#status": "status"},
    ExpressionAttributeValues={
      ":db": database,
      ":az": az,
      ":tier": tier,
      ":status": "available",
    },
  )

  return sorted(
    response.get("Items", []),
    key=lambda item: (item.get("created_at") or "", item.get("volume_id") or ""),
  )


def recover_unregistered_shared_volumes(
  database: str, az: str, tier: str
) -> list[dict]:
  """Re-register EC2 volumes tagged for ``database`` that the registry has lost.

  The volume's EC2 tags are the durable record: rebuild the row from them so a
  launch claims the real volume instead of minting an empty replacement.
  Returns the rebuilt rows, oldest first, in the shape
  ``find_volumes_with_database`` returns.
  """
  response = ec2.describe_volumes(
    Filters=[
      {"Name": "availability-zone", "Values": [az]},
      {"Name": "status", "Values": ["available"]},
      {"Name": "tag:Environment", "Values": [ENVIRONMENT]},
      {"Name": "tag:ManagedBy", "Values": ["GraphVolumeManager"]},
      {"Name": "tag:Tier", "Values": [tier]},
      {"Name": "tag:DatabaseId", "Values": [database]},
    ]
  )

  recovered = []
  for volume in sorted(response.get("Volumes", []), key=lambda v: v["CreateTime"]):
    volume_id = volume["VolumeId"]
    if table.get_item(Key={"volume_id": volume_id}).get("Item"):
      continue
    tags = {tag["Key"]: tag["Value"] for tag in volume.get("Tags", [])}
    item = {
      "volume_id": volume_id,
      "instance_id": "unattached",
      "availability_zone": az,
      "tier": tier,
      "status": "available",
      "databases": [database],
      "node_type": tags.get("NodeType", "shared_master"),
      "created_at": volume["CreateTime"].isoformat(),
      "size": volume["Size"],
      "iops": volume.get("Iops", DEFAULT_IOPS),
      "throughput": volume.get("Throughput", DEFAULT_THROUGHPUT),
      "recovered_at": datetime.now(UTC).isoformat(),
    }
    table.put_item(Item=item)
    recovered.append(item)
    logger.warning(
      f"Volume {volume_id} is tagged for {database} but had no registry row; "
      "re-registered it from its EC2 tags instead of minting a replacement"
    )

  if recovered:
    send_alert(
      f"Re-registered {len(recovered)} unregistered {database} volume(s)",
      f"Volumes {[v['volume_id'] for v in recovered]} in {az} ({tier}) are "
      f"tagged for {database} but were missing from {TABLE_NAME}. They were "
      "re-registered from EC2 tags and offered to the launching instance. "
      "Find out what dropped the rows.",
    )
  return recovered


def report_shared_master_volume_created(instance_id: str, az: str, tier: str) -> None:
  """Page when a shared master mints a data volume.

  That is a once-per-lifetime event for a shared repository; every later
  occurrence means neither the registry nor the EC2 tags surfaced the real
  volume, and the master is about to boot empty — which fails the nightly
  chain and, unnoticed, leaves the original volume with no row to protect it.
  """
  logger.warning(
    f"Creating a NEW shared-master data volume for {instance_id} in {az} "
    f"({tier}): no registered or tagged shared volume was available"
  )
  try:
    cloudwatch.put_metric_data(
      Namespace=f"RoboSystems/Graph/{ENVIRONMENT}",
      MetricData=[
        {"MetricName": "SharedMasterVolumeCreated", "Value": 1, "Unit": "Count"}
      ],
    )
  except Exception as e:
    logger.error(f"Failed to publish SharedMasterVolumeCreated metric: {e}")
  send_alert(
    "New shared-master data volume created",
    f"Instance {instance_id} ({tier}, {az}) found no shared data volume to "
    "claim and is creating an empty one. If a shared volume exists, its "
    "registry row was lost — see the incident-triage runbook.",
  )


def _clear_migration_flags(graph_id: str) -> None:
  """Drop the migration flags the old instance's termination hook set; this
  re-point is that migration done. A tier upgrade sets the same flags with
  status migrating and clears them itself, so its row is left alone — the
  condition checks that in the same write, not from an earlier read."""
  try:
    graph_table.update_item(
      Key={"graph_id": graph_id},
      UpdateExpression="REMOVE migration_required, migration_source",
      ConditionExpression="attribute_exists(migration_required) AND #s <> :migrating",
      ExpressionAttributeNames={"#s": "status"},
      ExpressionAttributeValues={":migrating": "migrating"},
    )
  except ClientError as e:
    if e.response["Error"]["Code"] != "ConditionalCheckFailedException":
      logger.warning(f"Could not clear migration flags on {graph_id}: {e}")


def update_graph_registry_for_instance(
  instance_id: str, databases: list[str], private_ip: str | None = None
) -> dict[str, int]:
  """Repoint graph-registry entries at the instance now serving those databases.

  This is the routing half of a volume move: until it runs, queries for those
  graphs still resolve to the previous instance's IP. `private_ip` is looked up
  from EC2 when omitted. Returns counts of updated, skipped, and failed entries.
  """
  if not databases:
    logger.info("No databases to update in graph registry")
    return {"updated": 0, "skipped": 0, "failed": 0}

  # Get private IP if not provided
  if not private_ip:
    try:
      response = ec2.describe_instances(InstanceIds=[instance_id])
      if response["Reservations"] and response["Reservations"][0]["Instances"]:
        private_ip = response["Reservations"][0]["Instances"][0].get("PrivateIpAddress")
        if not private_ip:
          logger.warning(f"Instance {instance_id} does not have a private IP yet")
          # Don't fail - the instance might still be initializing
    except Exception as e:
      logger.error(f"Failed to get private IP for instance {instance_id}: {e}")

  results = {"updated": 0, "skipped": 0, "failed": 0}

  for db_id in databases:
    try:
      # Skip subgraph IDs (format: kg123_workspacename) - they're not in graph registry
      # Subgraphs share their parent's instance, parent registry entry handles routing
      if "_" in db_id and db_id.startswith("kg"):
        logger.debug(f"Skipping subgraph {db_id} - not stored in graph registry")
        results["skipped"] += 1
        continue

      # Check if database exists in graph registry
      response = graph_table.get_item(Key={"graph_id": db_id})
      if "Item" not in response:
        logger.warning(
          f"Database {db_id} not found in graph registry - may be new or deleted"
        )
        results["skipped"] += 1
        continue

      # Update the graph registry entry with new instance info
      update_expr = "SET instance_id = :iid, last_updated = :timestamp"
      expr_values: dict[str, Any] = {
        ":iid": instance_id,
        ":timestamp": datetime.now(UTC).isoformat(),
      }

      # Only update private_ip if we have it
      if private_ip:
        update_expr += ", private_ip = :ip"
        expr_values[":ip"] = private_ip

      graph_table.update_item(
        Key={"graph_id": db_id},
        UpdateExpression=update_expr,
        ExpressionAttributeValues=expr_values,
      )
      _clear_migration_flags(db_id)

      logger.info(
        f"Updated graph registry for {db_id}: instance={instance_id}, ip={private_ip}"
      )
      results["updated"] += 1

    except Exception as e:
      logger.error(f"Failed to update graph registry for {db_id}: {e}")
      results["failed"] += 1

  # Log summary
  logger.info(
    f"Graph registry update complete: {results['updated']} updated, "
    f"{results['skipped']} skipped, {results['failed']} failed"
  )

  # Alert if any failures
  if results["failed"] > 0:
    send_alert(
      "Graph Registry Update Failures",
      f"Failed to update {results['failed']} graph registry entries for instance {instance_id}. "
      f"Databases: {databases}. This may cause routing issues!",
    )

  return results


def claim_volume(volume_id: str, instance_id: str) -> bool:
  """Atomically take a volume out of the `available` pool.

  Returns True when this caller won the volume, False when another instance
  claimed it first. Concurrent launches in one AZ and tier sort candidates
  identically, so without this conditional write both would attach the same one.
  """
  try:
    table.update_item(
      Key={"volume_id": volume_id},
      UpdateExpression=(
        "SET #status = :claiming, instance_id = :instance_id, claimed_at = :timestamp"
      ),
      ConditionExpression="#status = :available",
      ExpressionAttributeNames={"#status": "status"},
      ExpressionAttributeValues={
        ":claiming": "claiming",
        ":available": "available",
        ":instance_id": instance_id,
        ":timestamp": datetime.now(UTC).isoformat(),
      },
    )
    return True
  except ClientError as e:
    if e.response["Error"]["Code"] != "ConditionalCheckFailedException":
      raise
    logger.info(
      f"Volume {volume_id} was claimed by another instance before {instance_id} "
      "could take it; trying the next candidate"
    )
    # Emitted so the contention rate is observable before concurrency is raised.
    # At MaxBatchSize 1 this should stay at zero outside of scale-out overlap; a
    # non-zero baseline means the race is already live at the current fleet size.
    try:
      cloudwatch.put_metric_data(
        Namespace=f"RoboSystems/Graph/{ENVIRONMENT}",
        MetricData=[
          {"MetricName": "VolumeClaimContention", "Value": 1, "Unit": "Count"}
        ],
      )
    except Exception as metric_error:
      logger.warning(f"Failed to publish claim contention metric: {metric_error}")
    return False


def release_claim(volume_id: str, instance_id: str) -> None:
  """Return a claimed-but-unattached volume to the pool.

  Guarded on this instance still holding the claim so a release can never undo
  a later claim by someone else.
  """
  try:
    table.update_item(
      Key={"volume_id": volume_id},
      UpdateExpression="SET #status = :available REMOVE claimed_at",
      ConditionExpression="#status = :claiming AND instance_id = :instance_id",
      ExpressionAttributeNames={"#status": "status"},
      ExpressionAttributeValues={
        ":available": "available",
        ":claiming": "claiming",
        ":instance_id": instance_id,
      },
    )
    logger.info(f"Released claim on volume {volume_id} held by {instance_id}")
  except ClientError as e:
    if e.response["Error"]["Code"] != "ConditionalCheckFailedException":
      raise
    logger.warning(
      f"Claim on {volume_id} was no longer held by {instance_id}; nothing released"
    )


def reclaim_stale_claims(az: str, tier: str) -> int:
  """Return volumes stranded in `claiming` to the pool.

  A claim is only stranded when the Lambda died between claiming and attaching,
  since every handled failure releases its own claim. Without this sweep such a
  volume is invisible to future scans forever, because they filter on
  `available` — the graph it holds would be stranded with it.
  """
  cutoff = (datetime.now(UTC) - timedelta(seconds=STALE_CLAIM_SECONDS)).isoformat()
  reclaimed = 0

  last_evaluated_key = None
  while True:
    scan_params: dict[str, Any] = {
      "FilterExpression": (
        "availability_zone = :az AND tier = :tier AND #status = :claiming "
        "AND claimed_at < :cutoff"
      ),
      "ExpressionAttributeNames": {"#status": "status"},
      "ExpressionAttributeValues": {
        ":az": az,
        ":tier": tier,
        ":claiming": "claiming",
        ":cutoff": cutoff,
      },
    }
    if last_evaluated_key:
      scan_params["ExclusiveStartKey"] = last_evaluated_key

    response = table.scan(**scan_params)
    for item in response.get("Items", []):
      volume_id = item["volume_id"]
      try:
        table.update_item(
          Key={"volume_id": volume_id},
          UpdateExpression="SET #status = :available REMOVE claimed_at",
          # Re-check staleness at write time: a concurrent launch may have
          # legitimately re-claimed it between the scan and here.
          ConditionExpression="#status = :claiming AND claimed_at < :cutoff",
          ExpressionAttributeNames={"#status": "status"},
          ExpressionAttributeValues={
            ":available": "available",
            ":claiming": "claiming",
            ":cutoff": cutoff,
          },
        )
        reclaimed += 1
        logger.warning(
          f"Reclaimed volume {volume_id} stranded in `claiming` since "
          f"{item.get('claimed_at')}"
        )
      except ClientError as e:
        if e.response["Error"]["Code"] != "ConditionalCheckFailedException":
          raise

    last_evaluated_key = response.get("LastEvaluatedKey")
    if not last_evaluated_key:
      break

  return reclaimed


def ordered_volume_candidates(
  valid_volumes: list[dict], databases: Any
) -> list[tuple[dict, Any]]:
  """Volumes to try in preference order, each paired with the databases to register.

  Preference runs: a volume already holding one of this instance's databases,
  then any volume carrying data, then an empty one. Every candidate is returned
  rather than only the best, so a caller that loses a claim race falls through
  to the next instead of failing.
  """
  matching: list[tuple[dict, Any]] = []
  with_data: list[tuple[dict, Any]] = []
  empty: list[tuple[dict, Any]] = []

  for volume in valid_volumes:
    volume_dbs = volume.get("databases") or []
    if databases and any(db in volume_dbs for db in databases):
      matching.append((volume, volume_dbs))
    elif volume_dbs:
      with_data.append((volume, volume_dbs))
    else:
      empty.append((volume, databases))

  return matching + with_data + empty


def reconcile_volume_performance(volume_id: str, tier: str) -> dict[str, Any]:
  """Raise an existing gp3 volume to its tier's IOPS/throughput floor.

  A modify_volume on gp3 is online (the volume stays usable while EBS
  optimizes it), so this runs on the attach path without blocking anything.
  It only ever raises: a volume already at or above spec is left alone, and a
  hand-raised volume is never clamped back down. Every failure is logged and
  swallowed - the attach must never fail because a performance tweak could
  not be applied; the next launch simply retries.
  """
  spec = volume_spec_for_tier(tier)
  try:
    volume = ec2.describe_volumes(VolumeIds=[volume_id])["Volumes"][0]
  except (ClientError, IndexError, KeyError) as e:
    logger.warning(f"Could not describe {volume_id} for performance reconcile: {e}")
    return {"reconciled": False, "reason": "describe_failed"}

  if volume.get("VolumeType") != DEFAULT_TYPE:
    # Only gp3 provisions IOPS/throughput independently of size.
    return {"reconciled": False, "reason": f"volume_type_{volume.get('VolumeType')}"}

  current_iops = int(volume.get("Iops") or 0)
  current_throughput = int(volume.get("Throughput") or 0)
  target: dict[str, int] = {}
  if current_iops < spec["iops"]:
    target["Iops"] = spec["iops"]
  if current_throughput < spec["throughput"]:
    target["Throughput"] = spec["throughput"]
  if not target:
    return {"reconciled": False, "reason": "at_or_above_spec"}

  try:
    response = ec2.modify_volume(VolumeId=volume_id, **target)
  except ClientError as e:
    code = e.response.get("Error", {}).get("Code", "")
    # IncorrectModificationState: another modification has not completed yet
    # (a size expansion from the volume monitor, or the last detach's park), or
    # the volume has used its four modifications in a rolling 24 hours.
    # Nothing to do but try again next launch.
    logger.warning(
      f"Performance reconcile for {volume_id} ({tier}) deferred: {code or e}"
    )
    return {"reconciled": False, "reason": code or "modify_failed"}

  state = response.get("VolumeModification", {}).get("ModificationState")
  logger.info(
    f"Raised {volume_id} ({tier}) to spec {target} from "
    f"iops={current_iops} throughput={current_throughput} (state={state})"
  )
  _record_volume_performance(
    volume_id,
    target.get("Iops", current_iops),
    target.get("Throughput", current_throughput),
    "last_performance_reconcile",
  )

  return {"reconciled": True, "modification_state": state, **target}


def park_volume_performance(volume_id: str, tier: str) -> dict[str, Any]:
  """Lower a detached volume to its tier's idle IOPS/throughput.

  The counterpart of reconcile_volume_performance, for tiers that declare an
  idle spec; the next attach raises the volume again. EBS modifies only an
  `available` or `in-use` volume, so a volume still detaching gets a short
  wait. Like the raise, every failure is logged and swallowed: a refused park
  leaves the volume at full speed, which costs money but never breaks the next
  run.
  """
  spec = volume_spec_for_tier(tier)
  if "idle_iops" not in spec:
    return {"parked": False, "reason": "no_idle_spec"}

  try:
    ec2.get_waiter("volume_available").wait(
      VolumeIds=[volume_id], WaiterConfig={"Delay": 5, "MaxAttempts": 12}
    )
    volume = ec2.describe_volumes(VolumeIds=[volume_id])["Volumes"][0]
  except Exception as e:
    logger.warning(f"Could not park {volume_id} ({tier}): {e}")
    return {"parked": False, "reason": "not_available"}

  if volume.get("VolumeType") != DEFAULT_TYPE:
    return {"parked": False, "reason": f"volume_type_{volume.get('VolumeType')}"}

  current_iops = int(volume.get("Iops") or 0)
  current_throughput = int(volume.get("Throughput") or 0)
  target: dict[str, int] = {}
  if current_iops > spec["idle_iops"]:
    target["Iops"] = spec["idle_iops"]
  if current_throughput > spec["idle_throughput"]:
    target["Throughput"] = spec["idle_throughput"]
  if not target:
    return {"parked": False, "reason": "at_or_below_idle"}

  try:
    response = ec2.modify_volume(VolumeId=volume_id, **target)
  except ClientError as e:
    # Most often the attach's raise is still optimizing (it took ~50 minutes on
    # the 300 GiB SEC volume), or the volume is out of modifications for the day.
    code = e.response.get("Error", {}).get("Code", "")
    logger.warning(f"Park of {volume_id} ({tier}) deferred: {code or e}")
    return {"parked": False, "reason": code or "modify_failed"}

  state = response.get("VolumeModification", {}).get("ModificationState")
  logger.info(
    f"Parked {volume_id} ({tier}) at {target} from "
    f"iops={current_iops} throughput={current_throughput} (state={state})"
  )
  _record_volume_performance(
    volume_id,
    target.get("Iops", current_iops),
    target.get("Throughput", current_throughput),
    "last_performance_park",
  )

  return {"parked": True, "modification_state": state, **target}


def _record_volume_performance(
  volume_id: str, iops: int, throughput: int, timestamp_field: str
) -> None:
  try:
    table.update_item(
      Key={"volume_id": volume_id},
      UpdateExpression=(
        f"SET iops = :iops, #throughput = :throughput, {timestamp_field} = :timestamp"
      ),
      # `throughput` is a DynamoDB reserved word.
      ExpressionAttributeNames={"#throughput": "throughput"},
      ExpressionAttributeValues={
        ":iops": iops,
        ":throughput": throughput,
        ":timestamp": datetime.now(UTC).isoformat(),
      },
    )
  except ClientError as e:
    logger.warning(f"Could not record performance change for {volume_id}: {e}")


def attach_and_register_volume(
  volume_id: str, instance_id: str, databases: Any, tier: str | None = None
) -> dict[str, Any]:
  """Attach a volume to an instance and update registry.

  When ``tier`` is given the volume is first raised to that tier's performance
  floor (see reconcile_volume_performance) - this is the hook that lets an
  existing, long-lived volume pick up a spec change without being recreated.
  """
  device = "/dev/xvdf"

  # Wait for instance to be running
  logger.info(f"Waiting for instance {instance_id} to be in running state...")
  waiter = ec2.get_waiter("instance_running")
  try:
    waiter.wait(InstanceIds=[instance_id], WaiterConfig={"Delay": 5, "MaxAttempts": 60})
  except Exception as e:
    logger.error(f"Instance {instance_id} did not reach running state: {e}")
    # Raise, not return: callers release their volume claim in their except path.
    raise RuntimeError(f"Instance not ready: {e!s}") from e

  # EBS detach is async, so wait for `available` before attaching; on timeout,
  # proceed and let the retry loop handle VolumeInUse.
  vol_waiter = ec2.get_waiter("volume_available")
  try:
    vol_waiter.wait(VolumeIds=[volume_id], WaiterConfig={"Delay": 5, "MaxAttempts": 24})
  except Exception as e:
    logger.warning(
      f"Volume {volume_id} did not reach available in 2 min: {e}; will attempt attach"
    )

  if tier:
    reconcile_volume_performance(volume_id, tier)

  # Attach the volume with retry logic.
  # Retry both IncorrectState (instance not ready) and VolumeInUse (volume still
  # detaching from prior instance). Use a longer sleep for VolumeInUse since
  # actual detach completion takes 15-30s in observed AWS host-failure recoveries.
  max_retries = 3
  retryable_tokens = ("IncorrectState", "VolumeInUse")
  response = None
  for attempt in range(max_retries):
    try:
      logger.info(
        f"Attempting to attach volume {volume_id} to instance {instance_id} (attempt {attempt + 1}/{max_retries})"
      )
      response = ec2.attach_volume(
        VolumeId=volume_id, InstanceId=instance_id, Device=device
      )
      break
    except Exception as e:
      err_str = str(e)
      if (
        any(token in err_str for token in retryable_tokens)
        and attempt < max_retries - 1
      ):
        sleep_s = 30 if "VolumeInUse" in err_str else 10
        logger.warning(
          f"Volume not ready ({e}); sleeping {sleep_s}s before retry {attempt + 2}/{max_retries}"
        )
        time.sleep(sleep_s)
        continue
      logger.error(f"Failed to attach volume after {attempt + 1} attempts: {e}")
      raise

  if response is None:
    raise RuntimeError("Failed to attach volume: no response received")

  # Wait for attachment
  waiter = ec2.get_waiter("volume_in_use")
  waiter.wait(VolumeIds=[volume_id], WaiterConfig={"Delay": 5, "MaxAttempts": 60})

  # Preserve the registry's databases list (maintained by allocation_manager.py):
  # writer userdata passes [] on every launch, and overwriting would orphan the
  # graphs the volume still carries.
  current = table.get_item(Key={"volume_id": volume_id}).get("Item", {})
  existing_dbs = current.get("databases") or []
  caller_dbs = databases if isinstance(databases, list) else [databases]
  final_dbs = existing_dbs if existing_dbs else caller_dbs

  # Update registry
  table.update_item(
    Key={"volume_id": volume_id},
    UpdateExpression="SET instance_id = :instance_id, #status = :status, last_attached = :timestamp, databases = :databases",
    ExpressionAttributeNames={"#status": "status"},
    ExpressionAttributeValues={
      ":instance_id": instance_id,
      ":status": "attached",
      ":timestamp": datetime.now(UTC).isoformat(),
      ":databases": final_dbs,
    },
  )

  logger.info(f"Successfully attached volume {volume_id} to instance {instance_id}")

  # CRITICAL: Update graph registry with new instance info for routing.
  # Use final_dbs (preserved list) so a replacement instance reroutes ALL graphs
  # the volume actually holds, not just the (often empty) list userdata passed.
  graph_update_result = update_graph_registry_for_instance(instance_id, final_dbs)
  logger.info(f"Graph registry update result: {graph_update_result}")

  return {
    "statusCode": 200,
    "volume_id": volume_id,
    "attachment_state": response["State"],
    "databases": final_dbs,
  }


def create_and_attach_volume(
  instance_id: str, tier: str, az: str, databases: list[str], node_type: str
) -> dict[str, Any]:
  """Create a new volume to the tier's spec and attach it to the instance"""
  config = volume_spec_for_tier(tier)

  # Determine volume name based on node type
  if node_type in ["shared_master", "shared_replica"]:
    volume_name = f"robosystems-graph-shared-{ENVIRONMENT}-data"
  else:
    volume_name = f"robosystems-graph-writer-{ENVIRONMENT}-data"

  # Create volume
  volume_response = ec2.create_volume(
    AvailabilityZone=az,
    Size=config["size"],
    VolumeType=DEFAULT_TYPE,
    Iops=config["iops"],
    Throughput=config["throughput"],
    Encrypted=True,
    TagSpecifications=[
      {
        "ResourceType": "volume",
        "Tags": [
          {"Key": "Name", "Value": volume_name},
          {"Key": "Environment", "Value": ENVIRONMENT},
          {"Key": "Tier", "Value": tier},
          {"Key": "NodeType", "Value": node_type},
          {"Key": "Service", "Value": "RoboSystems"},
          {"Key": "Component", "Value": "GraphWriter"},
          {"Key": "VolumeType", "Value": "GraphData"},
          {"Key": "ManagedBy", "Value": "GraphVolumeManager"},
          {"Key": "CreatedAt", "Value": datetime.now(UTC).isoformat()},
          {"Key": "DatabaseId", "Value": databases[0] if databases else "unassigned"},
          {"Key": "InstanceId", "Value": instance_id},
        ],
      }
    ],
  )

  volume_id = volume_response["VolumeId"]
  logger.info(f"Created new volume: {volume_id}")

  # Register in DynamoDB
  table.put_item(
    Item={
      "volume_id": volume_id,
      "instance_id": instance_id,
      "availability_zone": az,
      "tier": tier,
      "status": "attaching",
      "databases": databases,
      "created_at": datetime.now(UTC).isoformat(),
      "node_type": node_type,
      "iops": config["iops"],
      "throughput": config["throughput"],
    }
  )

  # Wait for volume to be available
  waiter = ec2.get_waiter("volume_available")
  waiter.wait(VolumeIds=[volume_id])

  # Attach the volume
  return attach_and_register_volume(volume_id, instance_id, databases)


def get_or_create_volume(event: dict[str, Any]) -> dict[str, Any]:
  """Compatibility alias for `handle_instance_launch`."""
  logger.warning("get_or_create_volume called - redirecting to handle_instance_launch")
  return handle_instance_launch(event)


def attach_volume(event: dict[str, Any]) -> dict[str, Any]:
  """Attach a volume to an instance"""
  volume_id = event["volume_id"]
  instance_id = event["instance_id"]
  device = event.get("device", "/dev/xvdf")

  # Attach the volume
  response = ec2.attach_volume(
    VolumeId=volume_id, InstanceId=instance_id, Device=device
  )

  # Update registry
  table.update_item(
    Key={"volume_id": volume_id},
    UpdateExpression="SET instance_id = :instance_id, #status = :status, last_attached = :timestamp",
    ExpressionAttributeNames={"#status": "status"},
    ExpressionAttributeValues={
      ":instance_id": instance_id,
      ":status": "attached",
      ":timestamp": datetime.now(UTC).isoformat(),
    },
  )

  return {"statusCode": 200, "attachment_state": response["State"]}


def detach_volume(event: dict[str, Any]) -> dict[str, Any]:
  """Safely detach a volume.

  Before detaching, take a defensive 3-day-retention snapshot of any volume
  that holds unique data (writers + shared_master). This captures the
  volume's last-known-good state at the moment of instance replacement,
  giving us fast recovery when rebuild-from-source is slow or broken.
  Replicas (and empty pool volumes) are skipped.
  """
  volume_id = event["volume_id"]
  force = event.get("force", False)

  # Load registry metadata so we can decide whether to snapshot.
  item = table.get_item(Key={"volume_id": volume_id}).get("Item", {})
  databases = item.get("databases") or []
  node_type = item.get("node_type", "")
  tier = item.get("tier", "")

  _maybe_snapshot_pre_detach(volume_id, node_type, tier, databases)

  # Detach the volume
  try:
    ec2.detach_volume(VolumeId=volume_id, Force=force)
  except Exception as e:
    logger.error(f"Failed to detach volume: {e}")
    if not force:
      raise

  # Update registry - PRESERVE databases list!
  table.update_item(
    Key={"volume_id": volume_id},
    UpdateExpression="SET instance_id = :instance_id, #status = :status, last_detached = :timestamp, databases = :databases",
    ExpressionAttributeNames={"#status": "status"},
    ExpressionAttributeValues={
      ":instance_id": "unattached",
      ":status": "available",
      ":timestamp": datetime.now(UTC).isoformat(),
      ":databases": databases,  # Preserve the databases list
    },
  )

  logger.info(f"Volume {volume_id} detached, preserving databases: {databases}")

  return {"statusCode": 200, "volume_id": volume_id, "databases": databases}


def park_volume(event: dict[str, Any]) -> dict[str, Any]:
  """Lower a detached volume to its tier's idle performance.

  Its own action, invoked asynchronously by the detachment Lambda once the
  volume is `available`: detach_volume is called synchronously under a 60s
  client timeout, too tight to also wait out the detach.
  """
  volume_id = event["volume_id"]
  item = table.get_item(Key={"volume_id": volume_id}).get("Item", {})
  result = park_volume_performance(volume_id, item.get("tier", ""))
  return {"statusCode": 200, "volume_id": volume_id, **result}


def _maybe_snapshot_pre_detach(
  volume_id: str, node_type: str, tier: str, databases: list[str]
) -> None:
  """Defensively snapshot a volume before detach.

  Skipped for shared_replica (rebuilt from S3 on boot, no unique state) and
  for empty pool volumes (no data to preserve). CreateSnapshot is async —
  AWS copies blocks from the volume in the background even after detach,
  so we don't wait. Failure logs + alerts but does NOT block the detach.

  For shared_master the snapshot is a *rolling single*: prior pre-detach
  snapshots are pruned only after the new one is created (it detaches every park
  cycle and is rebuilt nightly, so a history would be expensive; its real backup
  is S3). Writer snapshots are kept for ``RETENTION_DAYS``. Neither is backup
  coverage: graphs are protected by the nightly S3 backups.
  """
  if node_type == "shared_replica":
    logger.info(f"Skipping pre-detach snapshot for {volume_id}: shared_replica")
    return
  if not databases:
    logger.info(f"Skipping pre-detach snapshot for {volume_id}: no databases")
    return

  # AWS snapshot Description is capped at 255 chars; keep it concise.
  # The full graph list lives in the Databases tag (JSON-encoded) below — the
  # description just needs to be human-identifiable at a glance.
  description = (
    f"Pre-detach {volume_id} node_type={node_type} tier={tier} dbs={len(databases)}"
  )[:255]

  try:
    snapshot = ec2.create_snapshot(
      VolumeId=volume_id,
      Description=description,
      TagSpecifications=[
        {
          "ResourceType": "snapshot",
          "Tags": [
            {"Key": "Name", "Value": f"pre-detach-{volume_id}"},
            {"Key": "Environment", "Value": ENVIRONMENT},
            {"Key": "Type", "Value": "pre_detach"},
            {"Key": "AutoDelete", "Value": "true"},
            {"Key": "RetentionDays", "Value": "3"},
            {"Key": "VolumeId", "Value": volume_id},
            {"Key": "NodeType", "Value": node_type},
            {"Key": "Tier", "Value": tier},
            {"Key": "Databases", "Value": json.dumps(databases)},
          ],
        }
      ],
    )
  except Exception as e:
    # Don't block detach on snapshot failure — alert and continue.
    logger.error(f"Failed to create pre-detach snapshot for {volume_id}: {e}")
    send_alert(
      "Pre-detach Snapshot Failed",
      f"Failed to snapshot {volume_id} (node_type={node_type}, "
      f"databases={databases}) before detach: {e}",
    )
    return

  snapshot_id = snapshot["SnapshotId"]
  logger.info(
    f"Created pre-detach snapshot {snapshot_id} for {volume_id} "
    f"(node_type={node_type}, databases={databases})"
  )

  # Rolling single: keep only the just-created snapshot for the shared master.
  if node_type == "shared_master":
    _prune_prior_pre_detach_snapshots(volume_id, keep_snapshot_id=snapshot_id)


def _prune_prior_pre_detach_snapshots(volume_id: str, keep_snapshot_id: str) -> None:
  """Delete every pre-detach snapshot of ``volume_id`` except ``keep_snapshot_id``.

  Enforces the shared master's rolling-single policy. Best effort and never
  raises: a snapshot mid-use (e.g. a volume being created from it) cannot be
  deleted and is left for the retention cleanup to reap. Pruning must never
  block the detach.
  """
  try:
    response = ec2.describe_snapshots(
      OwnerIds=["self"],
      Filters=[
        {"Name": "volume-id", "Values": [volume_id]},
        {"Name": "tag:Type", "Values": ["pre_detach"]},
        {"Name": "tag:Environment", "Values": [ENVIRONMENT]},
      ],
    )
  except Exception as e:
    logger.error(f"Failed to list prior pre-detach snapshots for {volume_id}: {e}")
    return

  for snap in response.get("Snapshots", []):
    snap_id = snap["SnapshotId"]
    if snap_id == keep_snapshot_id:
      continue
    try:
      ec2.delete_snapshot(SnapshotId=snap_id)
      logger.info(f"Pruned prior pre-detach snapshot {snap_id} for {volume_id}")
    except Exception as e:
      logger.warning(
        f"Could not prune pre-detach snapshot {snap_id} for {volume_id}: {e}"
      )


def expand_volume(event: dict[str, Any]) -> dict[str, Any]:
  """Expand a volume size"""
  volume_id = event["volume_id"]
  new_size = event["new_size"]

  # Modify volume (ensure size is an integer)
  response = ec2.modify_volume(VolumeId=volume_id, Size=int(new_size))

  # Update registry
  table.update_item(
    Key={"volume_id": volume_id},
    UpdateExpression="SET size = :size, last_modified = :timestamp",
    ExpressionAttributeValues={
      ":size": new_size,
      ":timestamp": datetime.now(UTC).isoformat(),
    },
  )

  return {
    "statusCode": 200,
    "modification_state": response["VolumeModification"]["ModificationState"],
  }


def snapshot_for_upgrade(event: dict[str, Any]) -> dict[str, Any]:
  """Create an EBS snapshot before a tier upgrade and wait for completion.

  Blocks until the snapshot completes so a failed volume migration always has a
  restorable point behind it.
  """
  volume_id = event["volume_id"]
  graph_id = event["graph_id"]
  old_tier = event["old_tier"]
  new_tier = event["new_tier"]

  logger.info(
    f"Creating upgrade snapshot for volume {volume_id} "
    f"(graph={graph_id}, {old_tier} -> {new_tier})"
  )

  snapshot = ec2.create_snapshot(
    VolumeId=volume_id,
    Description=f"Tier upgrade: {old_tier} -> {new_tier} for {graph_id}",
    TagSpecifications=[
      {
        "ResourceType": "snapshot",
        "Tags": [
          {
            "Key": "Name",
            "Value": f"upgrade-{graph_id}-{old_tier}-to-{new_tier}",
          },
          {"Key": "Environment", "Value": ENVIRONMENT},
          {"Key": "Type", "Value": "tier_upgrade"},
          {"Key": "GraphId", "Value": graph_id},
          {"Key": "UpgradeFrom", "Value": old_tier},
          {"Key": "UpgradeTo", "Value": new_tier},
          {"Key": "AutoDelete", "Value": "true"},
        ],
      }
    ],
  )

  snapshot_id = snapshot["SnapshotId"]
  logger.info(f"Snapshot {snapshot_id} created, waiting for completion...")

  waiter = ec2.get_waiter("snapshot_completed")
  waiter.wait(
    SnapshotIds=[snapshot_id],
    WaiterConfig={"Delay": 15, "MaxAttempts": 40},  # 10 min max
  )

  logger.info(f"Snapshot {snapshot_id} completed for upgrade {old_tier} -> {new_tier}")

  return {
    "statusCode": 200,
    "snapshot_id": snapshot_id,
    "volume_id": volume_id,
  }


def cleanup_orphaned_volumes() -> dict[str, Any]:
  """Clean up orphaned volumes"""
  # Find volumes that have been detached for more than 24 hours
  cutoff_time = datetime.now(UTC) - timedelta(hours=24)

  response = table.scan(
    FilterExpression="#status = :status AND last_detached < :cutoff",
    ExpressionAttributeNames={"#status": "status"},
    ExpressionAttributeValues={
      ":status": "available",
      ":cutoff": cutoff_time.isoformat(),
    },
  )

  orphaned = []
  for item in response["Items"]:
    # Don't delete volumes with databases!
    if item.get("databases"):
      logger.warning(
        f"Volume {item['volume_id']} has databases {item['databases']} - NOT deleting"
      )
      continue

    volume_id = item["volume_id"]
    node_type = item.get("node_type", "")
    try:
      # Skip snapshots for shared volumes - they're backed up to S3
      if node_type not in ("shared_master", "shared_replica"):
        ec2.create_snapshot(
          VolumeId=volume_id,
          Description=f"Orphaned volume cleanup - {volume_id}",
          TagSpecifications=[
            {
              "ResourceType": "snapshot",
              "Tags": [
                {"Key": "Name", "Value": f"orphaned-{volume_id}"},
                {"Key": "Environment", "Value": ENVIRONMENT},
                {"Key": "AutoDelete", "Value": "true"},
              ],
            }
          ],
        )
      else:
        logger.info(
          f"Skipping snapshot for shared volume {volume_id} (backed up to S3)"
        )

      # Delete volume
      ec2.delete_volume(VolumeId=volume_id)

      # Remove from registry
      table.delete_item(Key={"volume_id": volume_id})

      orphaned.append(volume_id)
      logger.info(f"Cleaned up orphaned volume: {volume_id}")
    except Exception as e:
      logger.error(f"Failed to cleanup {volume_id}: {e}")

  # Publish metric
  cloudwatch.put_metric_data(
    Namespace=f"RoboSystems/Graph/{ENVIRONMENT}",
    MetricData=[
      {
        "MetricName": "OrphanedVolumes",
        "Value": len(orphaned),
        "Unit": "Count",
      }
    ],
  )

  return {"statusCode": 200, "orphaned_volumes": orphaned}


def cleanup_old_snapshots(event: dict[str, Any]) -> dict[str, Any]:
  """Clean up snapshots older than their retention period.

  Per-snapshot retention via the `RetentionDays` tag takes precedence over the
  global RETENTION_DAYS env var. This lets pre-detach snapshots use 3-day
  retention without affecting orphan-cleanup snapshots (default 7 days).
  """
  now = datetime.now(UTC)

  # describe_snapshots pages at 1000; paginate so none leak past retention.
  all_snapshots = []
  next_token = None
  while True:
    kwargs: dict[str, Any] = {
      "OwnerIds": ["self"],
      "Filters": [
        {"Name": "tag:Environment", "Values": [ENVIRONMENT]},
        {"Name": "tag:AutoDelete", "Values": ["true"]},
      ],
    }
    if next_token:
      kwargs["NextToken"] = next_token
    response = ec2.describe_snapshots(**kwargs)
    all_snapshots.extend(response.get("Snapshots", []))
    next_token = response.get("NextToken")
    if not next_token:
      break

  deleted = []
  for snapshot in all_snapshots:
    tags = {tag["Key"]: tag["Value"] for tag in snapshot.get("Tags", [])}
    try:
      retention_days = int(tags.get("RetentionDays", RETENTION_DAYS))
    except ValueError:
      logger.warning(
        f"Snapshot {snapshot['SnapshotId']} has malformed RetentionDays tag "
        f"{tags.get('RetentionDays')!r}; using default {RETENTION_DAYS}"
      )
      retention_days = RETENTION_DAYS

    cutoff = now - timedelta(days=retention_days)
    if snapshot["StartTime"].replace(tzinfo=UTC) < cutoff:
      try:
        ec2.delete_snapshot(SnapshotId=snapshot["SnapshotId"])
        deleted.append(snapshot["SnapshotId"])
        logger.info(
          f"Deleted snapshot {snapshot['SnapshotId']} "
          f"(retention={retention_days}d, age={(now - snapshot['StartTime'].replace(tzinfo=UTC)).days}d)"
        )
      except Exception as e:
        logger.error(f"Failed to delete snapshot {snapshot['SnapshotId']}: {e}")

  return {"statusCode": 200, "deleted_snapshots": deleted}


def restore_from_snapshot(event: dict[str, Any]) -> dict[str, Any]:
  """Restore a volume from a snapshot"""
  snapshot_id = event["snapshot_id"]
  az = event["availability_zone"]

  # Get snapshot info
  snapshot_response = ec2.describe_snapshots(SnapshotIds=[snapshot_id])
  snapshot = snapshot_response["Snapshots"][0]

  # Extract databases from tags
  databases = []
  for tag in snapshot.get("Tags", []):
    if tag["Key"] == "Databases":
      databases = json.loads(tag["Value"])
      break

  # Create volume from snapshot
  volume_response = ec2.create_volume(
    AvailabilityZone=az,
    SnapshotId=snapshot_id,
    VolumeType=DEFAULT_TYPE,
    Iops=DEFAULT_IOPS,
    Throughput=DEFAULT_THROUGHPUT,
    TagSpecifications=[
      {
        "ResourceType": "volume",
        "Tags": [
          {"Key": "Name", "Value": f"restored-from-{snapshot_id}"},
          {"Key": "Environment", "Value": ENVIRONMENT},
          {"Key": "VolumeType", "Value": "GraphData"},
          {"Key": "RestoredFrom", "Value": snapshot_id},
          {"Key": "Databases", "Value": json.dumps(databases)},
        ],
      }
    ],
  )

  volume_id = volume_response["VolumeId"]

  # Register in DynamoDB
  table.put_item(
    Item={
      "volume_id": volume_id,
      "instance_id": "unattached",
      "availability_zone": az,
      "tier": "ladybug-standard",  # Default tier
      "status": "available",
      "databases": databases,
      "created_at": datetime.now(UTC).isoformat(),
      "restored_from": snapshot_id,
    }
  )

  return {"statusCode": 200, "volume_id": volume_id, "databases": databases}


def register_volume(event: dict[str, Any]) -> dict[str, Any]:
  """Register an existing volume in the registry"""
  volume_id = event["volume_id"]
  databases = event.get("databases", [])
  tier = event.get("tier", "ladybug-standard")

  # Get volume info from EC2
  response = ec2.describe_volumes(VolumeIds=[volume_id])
  volume = response["Volumes"][0]

  # Register in DynamoDB
  table.put_item(
    Item={
      "volume_id": volume_id,
      "instance_id": volume["Attachments"][0]["InstanceId"]
      if volume["Attachments"]
      else "unattached",
      "availability_zone": volume["AvailabilityZone"],
      "tier": tier,
      "status": "attached" if volume["Attachments"] else "available",
      "databases": databases,
      "created_at": datetime.now(UTC).isoformat(),
      "size": volume["Size"],
    }
  )

  return {"statusCode": 200, "volume_id": volume_id, "registered": True}


def sync_registry_with_ec2(event: dict[str, Any]) -> dict[str, Any]:
  """Synchronize DynamoDB registry with actual EC2 volumes"""
  logger.info("Starting registry synchronization with EC2")

  # Get all volumes from DynamoDB registry
  registry_volumes = {}
  last_evaluated_key = None

  while True:
    scan_params = {}
    if last_evaluated_key:
      scan_params["ExclusiveStartKey"] = last_evaluated_key

    response = table.scan(**scan_params)
    for item in response.get("Items", []):
      registry_volumes[item["volume_id"]] = item

    last_evaluated_key = response.get("LastEvaluatedKey")
    if not last_evaluated_key:
      break

  logger.info(f"Found {len(registry_volumes)} volumes in registry")

  # Get all actual volumes from EC2 with our tags
  ec2_volumes = {}
  try:
    response = ec2.describe_volumes(
      Filters=[
        {"Name": "tag:Environment", "Values": [ENVIRONMENT]},
        {"Name": "tag:ManagedBy", "Values": ["GraphVolumeManager"]},
      ]
    )

    for volume in response["Volumes"]:
      volume_id = volume["VolumeId"]
      ec2_volumes[volume_id] = volume
  except Exception as e:
    logger.error(f"Failed to describe EC2 volumes: {e}")
    return {"statusCode": 500, "error": "Failed to query EC2 volumes"}

  logger.info(f"Found {len(ec2_volumes)} managed volumes in EC2")

  # Find discrepancies
  volumes_to_remove = []  # In registry but not in EC2
  volumes_to_add = []  # In EC2 but not in registry
  volumes_to_update = []  # Status mismatch

  # Check for volumes in registry but not in EC2
  for volume_id in registry_volumes:
    if volume_id not in ec2_volumes:
      logger.warning(f"Volume {volume_id} in registry but not in EC2")
      volumes_to_remove.append(volume_id)
    else:
      # Check if status matches
      ec2_volume = ec2_volumes[volume_id]
      registry_item = registry_volumes[volume_id]

      # Determine actual status
      actual_status = "attached" if ec2_volume["Attachments"] else "available"
      registry_status = registry_item.get("status")

      # In-flight states aren't mismatches: EC2's attached/available view can't
      # judge them, and the stale-claim sweep and the monitor own them.
      if registry_status in ("claiming", "expanding", "attaching", "detaching"):
        logger.info(
          f"Volume {volume_id} is {registry_status} (in-flight); skipping sync"
        )
        continue

      if actual_status != registry_status:
        logger.warning(
          f"Volume {volume_id} status mismatch: registry={registry_status}, actual={actual_status}"
        )
        volumes_to_update.append(
          {
            "volume_id": volume_id,
            "actual_status": actual_status,
            "instance_id": ec2_volume["Attachments"][0]["InstanceId"]
            if ec2_volume["Attachments"]
            else "unattached",
          }
        )

  # Check for volumes in EC2 but not in registry
  for volume_id in ec2_volumes:
    if volume_id not in registry_volumes:
      logger.warning(f"Volume {volume_id} in EC2 but not in registry")
      volumes_to_add.append(volume_id)

  # Apply corrections
  corrections_applied = {"removed": [], "added": [], "updated": []}

  # Remove stale entries
  for volume_id in volumes_to_remove:
    try:
      table.delete_item(Key={"volume_id": volume_id})
      corrections_applied["removed"].append(volume_id)
      logger.info(f"Removed stale entry for {volume_id}")
    except Exception as e:
      logger.error(f"Failed to remove {volume_id}: {e}")

  # Add missing entries
  for volume_id in volumes_to_add:
    try:
      volume = ec2_volumes[volume_id]

      # Extract info from tags
      tags = {tag["Key"]: tag["Value"] for tag in volume.get("Tags", [])}
      databases = json.loads(tags.get("Databases", "[]"))
      if not databases and tags.get("DatabaseId") not in (None, "", "unassigned"):
        # Volumes carry their primary database as DatabaseId (see
        # create_and_attach_volume); the Databases list is a snapshot tag.
        databases = [tags["DatabaseId"]]
      tier = tags.get("Tier", "ladybug-standard")
      node_type = tags.get("NodeType", "writer")

      table.put_item(
        Item={
          "volume_id": volume_id,
          "instance_id": volume["Attachments"][0]["InstanceId"]
          if volume["Attachments"]
          else "unattached",
          "availability_zone": volume["AvailabilityZone"],
          "tier": tier,
          "status": "attached" if volume["Attachments"] else "available",
          "databases": databases,
          "created_at": volume["CreateTime"].isoformat()
          if hasattr(volume["CreateTime"], "isoformat")
          else str(volume["CreateTime"]),
          "size": volume["Size"],
          "node_type": node_type,
        }
      )
      corrections_applied["added"].append(volume_id)
      logger.info(f"Added missing entry for {volume_id}")
    except Exception as e:
      logger.error(f"Failed to add {volume_id}: {e}")

  # Update mismatched entries
  for update in volumes_to_update:
    try:
      table.update_item(
        Key={"volume_id": update["volume_id"]},
        UpdateExpression="SET #status = :status, instance_id = :instance_id, last_synced = :timestamp",
        ExpressionAttributeNames={"#status": "status"},
        ExpressionAttributeValues={
          ":status": update["actual_status"],
          ":instance_id": update["instance_id"],
          ":timestamp": datetime.now(UTC).isoformat(),
        },
      )
      corrections_applied["updated"].append(update["volume_id"])
      logger.info(f"Updated status for {update['volume_id']}")
    except Exception as e:
      logger.error(f"Failed to update {update['volume_id']}: {e}")

  # Send alert if corrections were made
  total_corrections = (
    len(corrections_applied["removed"])
    + len(corrections_applied["added"])
    + len(corrections_applied["updated"])
  )
  if total_corrections > 0:
    message = f"""Registry synchronization completed with {total_corrections} corrections:

Removed {len(corrections_applied["removed"])} stale entries: {corrections_applied["removed"]}
Added {len(corrections_applied["added"])} missing entries: {corrections_applied["added"]}
Updated {len(corrections_applied["updated"])} mismatched entries: {corrections_applied["updated"]}
"""
    send_alert("Registry Synchronization", message)

  # Publish metrics
  cloudwatch.put_metric_data(
    Namespace=f"RoboSystems/Graph/{ENVIRONMENT}",
    MetricData=[
      {
        "MetricName": "RegistryStaleEntries",
        "Value": len(corrections_applied["removed"]),
        "Unit": "Count",
      },
      {
        "MetricName": "RegistryMissingEntries",
        "Value": len(corrections_applied["added"]),
        "Unit": "Count",
      },
      {
        "MetricName": "RegistryMismatchedEntries",
        "Value": len(corrections_applied["updated"]),
        "Unit": "Count",
      },
    ],
  )

  return {
    "statusCode": 200,
    "registry_volumes": len(registry_volumes),
    "ec2_volumes": len(ec2_volumes),
    "corrections": corrections_applied,
    "summary": f"Applied {total_corrections} corrections to registry",
  }


def send_alert(subject: str, message: str) -> None:
  """Send an alert via SNS"""
  try:
    sns.publish(
      TopicArn=ALERT_TOPIC,
      Subject=f"[Graph Volume Manager] {subject}",
      Message=message,
    )
  except Exception as e:
    logger.error(f"Failed to send alert: {e}")


def lambda_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
  """AWS Lambda entry point"""
  return handler(event, context)
