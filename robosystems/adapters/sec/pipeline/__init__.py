"""Dagster assets, jobs, sensors and schedules for the SEC pipeline.

Stages: download → process → graph build (DuckDB staging, then the LadybugDB
file, published to S3), plus the R2 and Hugging Face snapshots, text indexing,
knowledge artifacts, the public filer catalog, and the filed documents the XBRL
path does not bring (8-K earnings releases, pre-inline primary documents). See
README.md in this directory; ``get_dagster_components()`` is what
dagster/definitions.py collects.
"""

from robosystems.adapters.sec.pipeline.artifact import (
  SECArtifactConfig,
  sec_knowledge_artifacts,
)
from robosystems.adapters.sec.pipeline.catalog import sec_filing_catalog
from robosystems.adapters.sec.pipeline.configs import (
  SEC_FORM_TYPE_BATCHES,
  SEC_HISTORICAL_FORM_TYPES,
  SEC_PRIMARY_START_YEAR,
  SEC_QUARTERS,
  SEC_START_YEAR,
  SECCurrentReportsConfig,
  SECDownloadConfig,
  SECFilingCatalogConfig,
  SECFilingDocumentsConfig,
  SECGraphBuildConfig,
  SECHFPublishConfig,
  SECProcessConfig,
  SECStagingBuildConfig,
  sec_quarter_partitions,
)
from robosystems.adapters.sec.pipeline.documents import (
  sec_current_reports,
  sec_filing_documents,
)
from robosystems.adapters.sec.pipeline.download import sec_raw_filings
from robosystems.adapters.sec.pipeline.graph_build import sec_graph_built
from robosystems.adapters.sec.pipeline.hf_publish import sec_lbug_hf_published
from robosystems.adapters.sec.pipeline.jobs import (
  sec_artifact_generation_job,
  sec_current_reports_job,
  sec_download_job,
  sec_filing_catalog_job,
  sec_filing_documents_job,
  sec_graph_build_job,
  sec_ixbrl_index_job,
  sec_lbug_hf_publish_job,
  sec_lbug_r2_publish_job,
  sec_narratives_index_job,
  sec_process_job,
)
from robosystems.adapters.sec.pipeline.process import sec_processed_filings
from robosystems.adapters.sec.pipeline.r2_publish import sec_lbug_r2_published
from robosystems.adapters.sec.pipeline.sensors import (
  sec_current_reports_intraday_schedule,
  sec_current_reports_sensor,
  sec_graph_refresh_sensor,
  sec_incremental_download_schedule,
  sec_incremental_pipeline_sensor,
  sec_intraday_download_schedule,
  sec_processing_sensor,
)
from robosystems.adapters.sec.pipeline.staging_build import sec_staging_built
from robosystems.adapters.sec.pipeline.text_index import (
  sec_ixbrl_disclosures_indexed,
  sec_narratives_indexed,
)


def get_dagster_components():
  """assets, jobs, sensors, schedules and shared_replica_deps, for
  dagster/definitions.py."""
  return {
    "shared_replica_deps": ["sec_graph_built"],
    "assets": [
      sec_raw_filings,
      sec_processed_filings,
      sec_staging_built,
      sec_graph_built,
      sec_lbug_r2_published,
      sec_lbug_hf_published,
      sec_knowledge_artifacts,
      sec_narratives_indexed,
      sec_ixbrl_disclosures_indexed,
      sec_filing_catalog,
      sec_current_reports,
      sec_filing_documents,
    ],
    "jobs": [
      sec_download_job,
      sec_process_job,
      sec_graph_build_job,
      sec_lbug_r2_publish_job,
      sec_lbug_hf_publish_job,
      sec_artifact_generation_job,
      sec_narratives_index_job,
      sec_ixbrl_index_job,
      sec_filing_catalog_job,
      sec_current_reports_job,
      sec_filing_documents_job,
    ],
    "sensors": [
      sec_processing_sensor,
      sec_incremental_pipeline_sensor,
      sec_graph_refresh_sensor,
      sec_current_reports_sensor,
    ],
    "schedules": [
      sec_incremental_download_schedule,
      sec_intraday_download_schedule,
      sec_current_reports_intraday_schedule,
    ],
  }


__all__ = [
  "SEC_FORM_TYPE_BATCHES",
  "SEC_HISTORICAL_FORM_TYPES",
  "SEC_PRIMARY_START_YEAR",
  "SEC_QUARTERS",
  "SEC_START_YEAR",
  "SECArtifactConfig",
  "SECCurrentReportsConfig",
  "SECDownloadConfig",
  "SECFilingCatalogConfig",
  "SECFilingDocumentsConfig",
  "SECGraphBuildConfig",
  "SECHFPublishConfig",
  "SECProcessConfig",
  "SECStagingBuildConfig",
  "get_dagster_components",
  "sec_artifact_generation_job",
  "sec_current_reports",
  "sec_current_reports_intraday_schedule",
  "sec_current_reports_job",
  "sec_current_reports_sensor",
  "sec_download_job",
  "sec_filing_catalog",
  "sec_filing_catalog_job",
  "sec_filing_documents",
  "sec_filing_documents_job",
  "sec_graph_build_job",
  "sec_graph_built",
  "sec_graph_refresh_sensor",
  "sec_incremental_download_schedule",
  "sec_incremental_pipeline_sensor",
  "sec_intraday_download_schedule",
  "sec_ixbrl_disclosures_indexed",
  "sec_ixbrl_index_job",
  "sec_knowledge_artifacts",
  "sec_lbug_hf_publish_job",
  "sec_lbug_hf_published",
  "sec_lbug_r2_publish_job",
  "sec_lbug_r2_published",
  "sec_narratives_index_job",
  "sec_narratives_indexed",
  "sec_process_job",
  "sec_processed_filings",
  "sec_processing_sensor",
  "sec_quarter_partitions",
  "sec_raw_filings",
  "sec_staging_built",
]
