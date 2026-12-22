"""Dagster infrastructure jobs: auth cleanup, credit health checks, graph instance monitoring."""

from datetime import UTC, datetime, timedelta
from typing import Any

from dagster import (
  DefaultScheduleStatus,
  OpExecutionContext,
  ScheduleDefinition,
  job,
  op,
)
from sqlalchemy import and_, or_

from robosystems.config import env
from robosystems.dagster.resources import DatabaseResource
from robosystems.models.core import OAuthClient, OAuthToken, UserAPIKey

# Instance schedules need real AWS resources, so they are stopped in dev.
INSTANCE_SCHEDULE_STATUS = (
  DefaultScheduleStatus.RUNNING
  if env.STACK_ENVIRONMENT != "dev"
  else DefaultScheduleStatus.STOPPED
)


# ============================================================================
# Auth Cleanup Job
# ============================================================================

# Revoked rows are kept long enough to trace an accidental revocation and to
# outlive the validation cache entry they invalidate.
REVOKED_KEY_RETENTION_DAYS = 30


@op
def cleanup_stale_api_keys(context: OpExecutionContext, db: DatabaseResource) -> dict:
  """Delete API keys that are past their expiry or long revoked.

  A date-lapsed key's validation-cache entry is cleared first: once the row is
  gone the entry can't be targeted and would authenticate until its TTL. If the
  clear fails, the key is left for the next run.
  """
  with db.get_session() as session:
    now = datetime.now(UTC)
    revoked_cutoff = now - timedelta(days=REVOKED_KEY_RETENTION_DAYS)

    stale_keys = (
      session.query(UserAPIKey)
      .filter(
        or_(
          and_(
            UserAPIKey.expires_at.isnot(None),
            UserAPIKey.expires_at < now,
          ),
          and_(
            UserAPIKey.is_active.is_(False),
            UserAPIKey.updated_at < revoked_cutoff,
          ),
        )
      )
      .all()
    )

    deleted_count = 0
    deferred_count = 0

    for key in stale_keys:
      # Only a still-active key can hold a live cache entry (the cache lives
      # minutes, retention is days), so skip the costly scan for revoked ones.
      if key.is_active and not key.invalidate_cache():
        deferred_count += 1
        continue
      session.delete(key)
      deleted_count += 1

    context.log.info(
      f"API key cleanup: {deleted_count} deleted, "
      f"{deferred_count} deferred (cache entry still live)"
    )

    return {
      "deleted_count": deleted_count,
      "deferred_count": deferred_count,
      "timestamp": now.isoformat(),
    }


@op
def cleanup_stale_oauth_artifacts(
  context: OpExecutionContext, db: DatabaseResource
) -> dict:
  """Drop OAuth rows that can no longer authenticate anything.

  Tokens: expired or revoked past the retention window (recent ones are kept so
  a late refresh replay is still detectable). Clients: dynamic registrations
  that never consented. Neither can hold a live validation-cache entry, so no
  cache scan is needed.
  """
  with db.get_session() as session:
    tokens_deleted = OAuthToken.cleanup_expired(
      session, older_than_days=REVOKED_KEY_RETENTION_DAYS
    )
    clients_deleted = OAuthClient.cleanup_expired_registrations(session)

    context.log.info(
      f"OAuth cleanup: {tokens_deleted} tokens, "
      f"{clients_deleted} unused registrations deleted"
    )

    return {
      "tokens_deleted": tokens_deleted,
      "clients_deleted": clients_deleted,
      "timestamp": datetime.now(UTC).isoformat(),
    }


@job(tags={"dagster/priority": "1", "dagster/max_retries": 3})
def hourly_auth_cleanup_job():
  """Hourly auth cleanup job."""
  cleanup_stale_api_keys()
  cleanup_stale_oauth_artifacts()


# ============================================================================
# Health Checks
# ============================================================================


@op
def check_shared_credit_allocation_health(
  context: OpExecutionContext, db: DatabaseResource
) -> dict:
  """Check health of shared credit allocation system."""
  from robosystems.models.core import UserRepositoryCredits

  issues = []

  with db.get_session() as session:
    repos_without_credits = (
      session.query(UserRepositoryCredits)
      .filter(UserRepositoryCredits.current_balance.is_(None))
      .count()
    )

    if repos_without_credits > 0:
      issues.append(f"{repos_without_credits} repository subscriptions without credits")

    # Shouldn't happen for shared repos.
    negative_balances = (
      session.query(UserRepositoryCredits)
      .filter(UserRepositoryCredits.current_balance < 0)
      .count()
    )

    if negative_balances > 0:
      issues.append(
        f"{negative_balances} repository subscriptions with negative balances"
      )

  health_status = "healthy" if len(issues) == 0 else "unhealthy"
  context.log.info(f"Shared credit allocation health: {health_status}")

  if issues:
    for issue in issues:
      context.log.warning(f"Health issue: {issue}")

  return {
    "status": health_status,
    "issues": issues,
    "timestamp": datetime.now(UTC).isoformat(),
  }


@op
def check_graph_credit_health(
  context: OpExecutionContext, db: DatabaseResource
) -> dict:
  """Check health of graph credit system."""
  from robosystems.models.core import GraphCredits

  issues = []

  with db.get_session() as session:
    no_allocation = (
      session.query(GraphCredits).filter(GraphCredits.monthly_allocation == 0).count()
    )

    if no_allocation > 0:
      issues.append(f"{no_allocation} graphs without monthly allocation")

    # Overages: logged, not an issue.
    negative_count = (
      session.query(GraphCredits).filter(GraphCredits.current_balance < 0).count()
    )

    if negative_count > 0:
      context.log.info(f"{negative_count} graphs have negative balances (overages)")

  health_status = "healthy" if len(issues) == 0 else "warning"
  context.log.info(f"Graph credit health: {health_status}")

  return {
    "status": health_status,
    "issues": issues,
    "negative_balance_count": negative_count if "negative_count" in dir() else 0,
    "timestamp": datetime.now(UTC).isoformat(),
  }


@op
def aggregate_health_results(
  context: OpExecutionContext,
  shared_health: dict,
  graph_health: dict,
) -> dict:
  """Aggregate health check results."""
  all_healthy = (
    shared_health["status"] == "healthy" and graph_health["status"] == "healthy"
  )

  overall_status = "healthy" if all_healthy else "warning"

  context.log.info(f"Overall credit system health: {overall_status}")

  return {
    "overall_status": overall_status,
    "shared_credits": shared_health,
    "graph_credits": graph_health,
    "timestamp": datetime.now(UTC).isoformat(),
  }


@job(tags={"dagster/priority": "1", "dagster/max_retries": 3})
def weekly_health_check_job():
  """Weekly health check job for credit systems."""
  shared = check_shared_credit_allocation_health()
  graph = check_graph_credit_health()
  aggregate_health_results(shared, graph)


# ============================================================================
# Schedules
# ============================================================================

hourly_auth_cleanup_schedule = ScheduleDefinition(
  job=hourly_auth_cleanup_job,
  cron_schedule="0 * * * *",  # Every hour at :00
  default_status=DefaultScheduleStatus.RUNNING,
)

weekly_health_check_schedule = ScheduleDefinition(
  job=weekly_health_check_job,
  cron_schedule="0 3 * * 1",  # Mondays at 3 AM UTC
  default_status=DefaultScheduleStatus.RUNNING,
)


# ============================================================================
# Instance Monitoring Jobs
# ============================================================================


@op
def check_instance_health(context: OpExecutionContext) -> dict[str, Any]:
  """Reconcile the DynamoDB instance registry with EC2 state; drop terminated instances."""
  from robosystems.operations.graph.infrastructure import InstanceMonitor

  monitor = InstanceMonitor()
  result = monitor.check_instance_health()

  context.log.info(
    f"Instance health check: {result.healthy} healthy, "
    f"{result.unhealthy} unhealthy, {result.removed} removed"
  )

  return {
    "timestamp": result.timestamp,
    "total_instances": result.total_instances,
    "healthy": result.healthy,
    "unhealthy": result.unhealthy,
    "terminated": result.terminated,
    "removed": result.removed,
    "errors": result.errors,
  }


@job(tags={"dagster/priority": "1", "dagster/max_retries": 3})
def instance_health_check_job():
  """Hourly health check for Graph EC2 instances."""
  check_instance_health()


@op
def collect_instance_metrics(context: OpExecutionContext) -> dict[str, Any]:
  """Publish cluster capacity, utilization and health metrics to CloudWatch."""
  from robosystems.operations.graph.infrastructure import InstanceMonitor

  monitor = InstanceMonitor()
  result = monitor.collect_metrics()

  context.log.info(f"Published {result.metrics_published} metrics to CloudWatch")

  return {
    "timestamp": result.timestamp,
    "metrics_published": result.metrics_published,
    "errors": result.errors,
  }


@job(tags={"dagster/priority": "1", "dagster/max_retries": 3})
def instance_metrics_collection_job():
  """Collect cluster metrics every 5 minutes for auto-scaling."""
  collect_instance_metrics()


@op
def cleanup_stale_registry_entries(context: OpExecutionContext) -> dict[str, Any]:
  """Sweep the graph registry.

  Removes entries marked deleted over 7 days ago. Entries pointing at a missing
  instance are counted (``OrphanedGraphRegistrations``), never removed: the row
  is a live graph's routing and the instance registry drifts on ASG cycling.
  Shared repositories are exempt (ALB-routed, on no instance of their own).
  """
  from robosystems.operations.graph.infrastructure import InstanceMonitor

  monitor = InstanceMonitor()
  result = monitor.cleanup_stale_graphs()

  context.log.info(
    f"Instance registry cleanup: {result.removed_count} entries removed, "
    f"{result.orphaned_count} graphs pointing at missing instances"
  )

  return {
    "timestamp": result.timestamp,
    "removed_count": result.removed_count,
    "orphaned_count": result.orphaned_count,
    "errors": result.errors,
  }


@job(tags={"dagster/priority": "1", "dagster/max_retries": 3})
def instance_registry_cleanup_job():
  """Daily cleanup of stale instance registry entries."""
  cleanup_stale_registry_entries()


@op
def cleanup_stale_volume_entries(context: OpExecutionContext) -> dict[str, Any]:
  """Clean up stale volume registry entries.

  Rows carrying databases are never dropped; empty volumes go after 30 days
  unattached.
  """
  from robosystems.operations.graph.infrastructure import InstanceMonitor

  monitor = InstanceMonitor()
  result = monitor.cleanup_stale_volumes()

  context.log.info(
    f"Volume registry cleanup: {result.updated_count} updated, "
    f"{result.removed_count} removed"
  )

  return {
    "timestamp": result.timestamp,
    "updated_count": result.updated_count,
    "removed_count": result.removed_count,
    "errors": result.errors,
  }


@job(tags={"dagster/priority": "1", "dagster/max_retries": 3})
def volume_registry_cleanup_job():
  """Daily cleanup of stale volume registry entries."""
  cleanup_stale_volume_entries()


@op
def run_full_instance_maintenance(context: OpExecutionContext) -> dict[str, Any]:
  """Run health check, metrics, and instance/volume registry cleanup in sequence."""
  from robosystems.operations.graph.infrastructure import InstanceMonitor

  monitor = InstanceMonitor()

  results = {
    "health_check": {},
    "metrics": {},
    "instance_cleanup": {},
    "volume_cleanup": {},
  }

  health_result = monitor.check_instance_health()
  results["health_check"] = {
    "healthy": health_result.healthy,
    "unhealthy": health_result.unhealthy,
    "removed": health_result.removed,
  }
  context.log.info(f"Health check: {health_result.healthy} healthy instances")

  metrics_result = monitor.collect_metrics()
  results["metrics"] = {
    "metrics_published": metrics_result.metrics_published,
  }
  context.log.info(f"Metrics: {metrics_result.metrics_published} published")

  instance_cleanup_result = monitor.cleanup_stale_graphs()
  results["instance_cleanup"] = {
    "removed_count": instance_cleanup_result.removed_count,
    "orphaned_count": instance_cleanup_result.orphaned_count,
  }
  context.log.info(
    f"Instance cleanup: {instance_cleanup_result.removed_count} removed, "
    f"{instance_cleanup_result.orphaned_count} orphaned"
  )

  volume_cleanup_result = monitor.cleanup_stale_volumes()
  results["volume_cleanup"] = {
    "updated_count": volume_cleanup_result.updated_count,
    "removed_count": volume_cleanup_result.removed_count,
  }
  context.log.info(
    f"Volume cleanup: {volume_cleanup_result.updated_count} updated, "
    f"{volume_cleanup_result.removed_count} removed"
  )

  return {
    "timestamp": datetime.now(UTC).isoformat(),
    "results": results,
  }


@job(tags={"dagster/priority": "1", "dagster/max_retries": 3})
def full_instance_maintenance_job():
  """Run all instance maintenance tasks (weekly)."""
  run_full_instance_maintenance()


# ============================================================================
# Instance Infrastructure Schedules
# ============================================================================

instance_health_check_schedule = ScheduleDefinition(
  job=instance_health_check_job,
  cron_schedule="0 * * * *",  # Every hour at :00
  default_status=INSTANCE_SCHEDULE_STATUS,
)

# Drives graph-tier autoscaling, so the 5-minute cadence is load-bearing.
instance_metrics_collection_schedule = ScheduleDefinition(
  job=instance_metrics_collection_job,
  cron_schedule="*/5 * * * *",  # Every 5 minutes
  default_status=INSTANCE_SCHEDULE_STATUS,
)

instance_registry_cleanup_schedule = ScheduleDefinition(
  job=instance_registry_cleanup_job,
  cron_schedule="0 3 * * *",  # 3 AM UTC daily
  default_status=INSTANCE_SCHEDULE_STATUS,
)

volume_registry_cleanup_schedule = ScheduleDefinition(
  job=volume_registry_cleanup_job,
  cron_schedule="0 4 * * *",  # 4 AM UTC daily
  default_status=INSTANCE_SCHEDULE_STATUS,
)

full_instance_maintenance_schedule = ScheduleDefinition(
  job=full_instance_maintenance_job,
  cron_schedule="0 2 * * 0",  # Sundays at 2 AM UTC
  default_status=INSTANCE_SCHEDULE_STATUS,
)
