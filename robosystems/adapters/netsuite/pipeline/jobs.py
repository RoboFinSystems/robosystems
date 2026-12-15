"""NetSuite Dagster job definitions."""

from dagster import AssetSelection, define_asset_job

from .extract import ns_extract
from .load import ns_load
from .transform import ns_transform

# NetSuiteSyncConfig is supplied via run_config. Retried like qb_sync: a run
# whose worker died runs again from extract (the load is an upsert gated on
# NetSuite's last-modified stamp, so a repeat is safe); a run that failed in
# a stage is not, since that stage already recorded the failure.
ns_sync_job = define_asset_job(
  name="ns_sync",
  description="NetSuite sync pipeline: extract → transform → load to graph",
  selection=AssetSelection.assets(ns_extract, ns_transform, ns_load),
  tags={
    "pipeline": "netsuite",
    "dagster/max_retries": "3",
    "dagster/retry_on_asset_or_op_failure": "false",
  },
)
