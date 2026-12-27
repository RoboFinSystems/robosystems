"""Dagster orchestration for the ESEF adapter: assets and jobs."""

from .configs import (
  ESEF_QUARTERS,
  ESEFDownloadConfig,
  ESEFIndexConfig,
  ESEFProcessConfig,
  esef_quarter_partitions,
)
from .download import esef_raw_filings
from .index import esef_filing_index
from .jobs import esef_download_job, esef_index_job, esef_process_job
from .process import esef_processed_filings


def get_dagster_components():
  """assets, jobs, sensors and schedules, for dagster/definitions.py."""
  return {
    "assets": [esef_filing_index, esef_raw_filings, esef_processed_filings],
    "jobs": [esef_index_job, esef_download_job, esef_process_job],
    "sensors": [],
    "schedules": [],
  }


__all__ = [
  "ESEF_QUARTERS",
  "ESEFDownloadConfig",
  "ESEFIndexConfig",
  "ESEFProcessConfig",
  "esef_download_job",
  "esef_filing_index",
  "esef_index_job",
  "esef_process_job",
  "esef_processed_filings",
  "esef_quarter_partitions",
  "esef_raw_filings",
  "get_dagster_components",
]
