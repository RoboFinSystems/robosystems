"""Dagster definitions entry point: platform jobs plus adapter pipelines.

Each adapter exposes ``get_dagster_components()`` from its pipeline package,
loaded here behind its feature flag. Run with ``dagster dev -m robosystems.dagster``.
"""

from dagster import Definitions

from robosystems.config import env
from robosystems.dagster.assets.graphs import (
  user_graph_backup_source,
  user_graph_creation_source,
  user_graph_extensions_materialized_source,
  user_graph_file_staging_source,
  user_graph_materialized_source,
  user_repository_provisioning_source,
  user_subgraph_creation_source,
)
from robosystems.dagster.assets.notifications import transactional_email_sent_source
from robosystems.dagster.assets.shared_repositories import (
  build_shared_replicas_refreshed,
)
from robosystems.dagster.jobs.audit_retention import (
  daily_audit_retention_job,
  daily_audit_retention_schedule,
)
from robosystems.dagster.jobs.backup_cleanup import (
  daily_backup_cleanup_job,
  daily_backup_cleanup_schedule,
)
from robosystems.dagster.jobs.backup_schedule import (
  nightly_graph_backup_schedule,
)
from robosystems.dagster.jobs.billing import (
  monthly_credit_allocation_job,
  monthly_credit_allocation_schedule,
  monthly_usage_report_job,
  monthly_usage_report_schedule,
)
from robosystems.dagster.jobs.connection_sync import (
  scheduled_connection_sync_job,
  scheduled_connection_sync_schedule,
)
from robosystems.dagster.jobs.documents import rebuild_documents_job
from robosystems.dagster.jobs.graph import (
  backup_graph_job,
  materialize_file_job,
  materialize_graph_job,
  restage_table_job,
  restore_graph_job,
  stage_file_job,
)
from robosystems.dagster.jobs.graph_lifecycle import (
  deprovision_suspended_graphs_job,
  reap_stalled_provisioning_job,
  suspend_expired_graphs_job,
)
from robosystems.dagster.jobs.infrastructure import (
  full_instance_maintenance_job,
  full_instance_maintenance_schedule,
  hourly_auth_cleanup_job,
  hourly_auth_cleanup_schedule,
  instance_health_check_job,
  instance_health_check_schedule,
  instance_metrics_collection_job,
  instance_metrics_collection_schedule,
  instance_registry_cleanup_job,
  instance_registry_cleanup_schedule,
  volume_registry_cleanup_job,
  volume_registry_cleanup_schedule,
  weekly_health_check_job,
  weekly_health_check_schedule,
)
from robosystems.dagster.jobs.invoice_billing import (
  invoice_subscription_renewal_job,
)
from robosystems.dagster.jobs.migration import (
  ladybug_migration_cleanup_job,
  ladybug_migration_export_job,
  ladybug_migration_import_job,
)
from robosystems.dagster.jobs.notifications import (
  send_email_job,
)
from robosystems.dagster.jobs.shared_repository import (
  shared_replicas_refresh_job,
  shared_repository_refresh_replicas_job,
)
from robosystems.dagster.jobs.storage_reclaim import (
  daily_storage_reclaim_job,
  daily_storage_reclaim_schedule,
)
from robosystems.dagster.resources import (
  DatabaseResource,
  GraphResource,
  S3Resource,
)
from robosystems.dagster.sensors.graph_lifecycle import (
  expired_graph_subscription_sensor,
  stalled_provisioning_sensor,
  suspended_graph_deprovisioning_sensor,
)
from robosystems.dagster.sensors.invoice_billing import (
  invoice_subscription_renewal_sensor,
)
from robosystems.dagster.sensors.materialization import (
  stale_graph_materialization_sensor,
)
from robosystems.dagster.sensors.run_failure import run_failure_metric_sensor
from robosystems.dagster.sensors.usage_monitor import (
  graph_usage_monitor_sensor,
)
from robosystems.dagster.sensors.worker_reaper import (
  worker_inflight_reaper_sensor,
)

# FORK: add your adapter pipelines here, following the pattern below.

_empty_pipeline: dict = {"assets": [], "jobs": [], "schedules": [], "sensors": []}

if env.SEC_PIPELINE_ENABLED:
  from robosystems.adapters.sec.pipeline import (
    get_dagster_components as sec_pipeline,
  )

  sec = sec_pipeline()
else:
  sec = _empty_pipeline

if env.ESEF_PIPELINE_ENABLED:
  from robosystems.adapters.esef.pipeline import (
    get_dagster_components as esef_pipeline,
  )

  esef = esef_pipeline()
else:
  esef = _empty_pipeline

if env.CONNECTION_QUICKBOOKS_ENABLED:
  from robosystems.adapters.quickbooks.pipeline import (
    get_dagster_components as qb_pipeline,
  )

  qb = qb_pipeline()
else:
  qb = _empty_pipeline

if env.CONNECTION_MERCURY_ENABLED:
  from robosystems.adapters.mercury.pipeline import (
    get_dagster_components as mercury_pipeline,
  )

  mercury = mercury_pipeline()
else:
  mercury = _empty_pipeline

if env.CONNECTION_PLAID_ENABLED:
  from robosystems.adapters.plaid.pipeline import (
    get_dagster_components as plaid_pipeline,
  )

  plaid = plaid_pipeline()
else:
  plaid = _empty_pipeline

if env.CONNECTION_NETSUITE_ENABLED:
  from robosystems.adapters.netsuite.pipeline import (
    get_dagster_components as ns_pipeline,
  )

  netsuite = ns_pipeline()
else:
  netsuite = _empty_pipeline

if env.EXTENSIONS_ENABLED:
  from robosystems.dagster.jobs.extensions import (
    extensions_materialize_job as _ext_mat_job,
  )
  from robosystems.dagster.jobs.extensions import (
    extensions_promote_obligations_job as _ext_promote_job,
  )
  from robosystems.dagster.sensors.scheduled_obligation_promoter import (
    scheduled_obligation_promotion_sensor as _ext_promote_sensor,
  )

  _extensions_jobs: list = [_ext_mat_job, _ext_promote_job]
  _extensions_sensors: list = [_ext_promote_sensor]
else:
  _extensions_jobs = []
  _extensions_sensors = []

_shared_replica_deps: list[str] = [
  *sec.get("shared_replica_deps", []),
]
shared_replicas_refreshed = build_shared_replicas_refreshed(deps=_shared_replica_deps)

# Resources read their configuration from env.* (Secrets Manager in prod/staging).
resources = {
  "db": DatabaseResource(),  # Falls back to env.DATABASE_URL
  "s3": S3Resource(),  # Falls back to env.USER_DATA_BUCKET, env.AWS_REGION
  "graph": GraphResource(),  # Falls back to env.GRAPH_API_URL
}

all_assets = [
  # Platform: User graph operations
  user_graph_file_staging_source,
  user_graph_materialized_source,
  user_graph_extensions_materialized_source,
  user_graph_creation_source,
  user_subgraph_creation_source,
  user_repository_provisioning_source,
  user_graph_backup_source,
  # Platform: Notifications
  transactional_email_sent_source,
  # Platform: Shared repository infrastructure
  shared_replicas_refreshed,
  # Adapter: SEC pipeline
  *sec["assets"],
  *esef["assets"],
  # Adapter: QuickBooks pipeline
  *qb["assets"],
  *mercury["assets"],
  *netsuite["assets"],
  *plaid["assets"],
]

all_jobs = [
  # Platform: Billing
  monthly_credit_allocation_job,
  monthly_usage_report_job,
  invoice_subscription_renewal_job,
  # Platform: Connections (unattended sync of every provider's connections)
  scheduled_connection_sync_job,
  # Platform: Infrastructure
  daily_audit_retention_job,
  daily_backup_cleanup_job,
  daily_storage_reclaim_job,
  hourly_auth_cleanup_job,
  weekly_health_check_job,
  instance_health_check_job,
  instance_metrics_collection_job,
  instance_registry_cleanup_job,
  volume_registry_cleanup_job,
  full_instance_maintenance_job,
  # Platform: Graph operations
  backup_graph_job,
  restore_graph_job,
  stage_file_job,
  restage_table_job,
  materialize_file_job,
  materialize_graph_job,
  # Platform: Graph lifecycle
  suspend_expired_graphs_job,
  deprovision_suspended_graphs_job,
  reap_stalled_provisioning_job,
  # Platform: Shared repository
  shared_replicas_refresh_job,
  shared_repository_refresh_replicas_job,
  # Platform: Version migration (manually triggered)
  ladybug_migration_export_job,
  ladybug_migration_import_job,
  ladybug_migration_cleanup_job,
  # Platform: Notifications
  send_email_job,
  # Platform: Search (manually triggered)
  rebuild_documents_job,
  # Adapter: SEC pipeline
  *sec["jobs"],
  *esef["jobs"],
  # Adapter: QuickBooks pipeline
  *qb["jobs"],
  *mercury["jobs"],
  *netsuite["jobs"],
  *plaid["jobs"],
  # Platform: Extensions materialization (OLTP → graph)
  *_extensions_jobs,
]

all_schedules = [
  # Platform: Billing
  monthly_credit_allocation_schedule,
  monthly_usage_report_schedule,
  # Platform: Connections
  scheduled_connection_sync_schedule,
  # Platform: Infrastructure
  daily_audit_retention_schedule,
  daily_backup_cleanup_schedule,
  nightly_graph_backup_schedule,
  daily_storage_reclaim_schedule,
  hourly_auth_cleanup_schedule,
  weekly_health_check_schedule,
  instance_health_check_schedule,
  instance_metrics_collection_schedule,
  instance_registry_cleanup_schedule,
  volume_registry_cleanup_schedule,
  full_instance_maintenance_schedule,
  # Adapter: SEC pipeline
  *sec["schedules"],
  *esef["schedules"],
  # Adapter: QuickBooks, Mercury and Plaid pipelines
  *qb["schedules"],
  *mercury["schedules"],
  *netsuite["schedules"],
  *plaid["schedules"],
]

all_sensors = [
  # Platform: Billing
  invoice_subscription_renewal_sensor,
  # Platform: Graph lifecycle
  expired_graph_subscription_sensor,
  suspended_graph_deprovisioning_sensor,
  stalled_provisioning_sensor,
  # Platform: Materialization (auto-rematerialize stale graphs)
  stale_graph_materialization_sensor,
  # Platform: Usage monitoring
  graph_usage_monitor_sensor,
  # Platform: Worker reliability
  worker_inflight_reaper_sensor,
  # Platform: Run failure detection (every job, including the adapters')
  run_failure_metric_sensor,
  # Extensions: period-boundary obligation promoter
  *_extensions_sensors,
  # Adapter: SEC pipeline
  *sec["sensors"],
  *esef["sensors"],
  # Adapter: QuickBooks, Mercury and Plaid pipelines
  *qb["sensors"],
  *mercury["sensors"],
  *netsuite["sensors"],
  *plaid["sensors"],
]

defs = Definitions(
  assets=all_assets,
  jobs=all_jobs,
  schedules=all_schedules,
  sensors=all_sensors,
  resources=resources,
)
