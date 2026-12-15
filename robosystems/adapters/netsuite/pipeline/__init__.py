"""NetSuite Dagster pipeline: ns_extract (SuiteQL → parquet) → ns_transform
(dbt-duckdb) → ns_load (DuckDB → extensions PostgreSQL)."""

from robosystems.adapters.netsuite.pipeline.extract import ns_extract
from robosystems.adapters.netsuite.pipeline.jobs import ns_sync_job
from robosystems.adapters.netsuite.pipeline.load import ns_load
from robosystems.adapters.netsuite.pipeline.transform import ns_transform


def get_dagster_components():
  return {
    "assets": [
      ns_extract,
      ns_transform,
      ns_load,
    ],
    "jobs": [
      ns_sync_job,
    ],
    "sensors": [],
    "schedules": [],
  }


__all__ = [
  "get_dagster_components",
  "ns_extract",
  "ns_load",
  "ns_sync_job",
  "ns_transform",
]
