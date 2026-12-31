"""Dagster orchestration for the ESEF adapter: assets and jobs."""

from .build import esef_graph_built, esef_staging_built
from .configs import (
  ESEF_QUARTERS,
  ESEFDownloadConfig,
  ESEFIndexConfig,
  ESEFProcessConfig,
  esef_quarter_partitions,
)
from .download import esef_raw_filings
from .index import esef_filing_index
from .jobs import (
  esef_download_job,
  esef_graph_build_job,
  esef_index_job,
  esef_lbug_hf_publish_job,
  esef_lbug_r2_publish_job,
  esef_process_job,
)
from .process import esef_processed_filings
from .publish import esef_lbug_hf_published, esef_lbug_r2_published


def get_dagster_components():
  """assets, jobs, sensors and schedules, for dagster/definitions.py."""
  return {
    "assets": [
      esef_filing_index,
      esef_raw_filings,
      esef_processed_filings,
      esef_staging_built,
      esef_graph_built,
      esef_lbug_r2_published,
      esef_lbug_hf_published,
    ],
    "jobs": [
      esef_index_job,
      esef_download_job,
      esef_process_job,
      esef_graph_build_job,
      esef_lbug_r2_publish_job,
      esef_lbug_hf_publish_job,
    ],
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
  "esef_graph_build_job",
  "esef_graph_built",
  "esef_index_job",
  "esef_lbug_hf_publish_job",
  "esef_lbug_hf_published",
  "esef_lbug_r2_publish_job",
  "esef_lbug_r2_published",
  "esef_process_job",
  "esef_processed_filings",
  "esef_quarter_partitions",
  "esef_raw_filings",
  "esef_staging_built",
  "get_dagster_components",
]
