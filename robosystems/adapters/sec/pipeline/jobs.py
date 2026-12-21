"""Dagster SEC pipeline jobs.

Phases: download (EFTS, quarter-partitioned) → process (one batch of filings
to parquet per run, re-triggered by the sensor) → stage to DuckDB →
materialize to LadybugDB → publish. Staging and materialization are separate
jobs so a failed materialize re-runs without re-staging. Local recipes:
``just sec-download``, ``just sec-materialize``, ``just sec-load``.
"""

from typing import Any

from dagster import (
  AssetSelection,
  define_asset_job,
  job,
)

from robosystems.config import env

from .artifact import sec_knowledge_artifacts
from .catalog import sec_filing_catalog
from .configs import sec_quarter_partitions
from .disk_test import measure_build_disks
from .documents import sec_current_reports, sec_filing_documents
from .download import sec_raw_filings
from .duckdb_s3_publish import (
  sec_duckdb_s3_published,
  sec_historical_duckdb_s3_published,
)
from .graph_build import sec_graph_built
from .hf_publish import sec_lbug_hf_published
from .materialize import (
  sec_graph_materialized,
  sec_historical_materialized,
)
from .process import sec_processed_filings
from .r2_publish import sec_lbug_r2_published
from .s3_publish import sec_historical_lbug_s3_published, sec_lbug_s3_published
from .stage import (
  sec_duckdb_incremental_staged,
  sec_duckdb_staged,
  sec_historical_duckdb_staged,
)
from .staging_build import sec_staging_built, sec_staging_restored
from .text_index import (
  sec_ixbrl_disclosures_indexed,
  sec_narratives_indexed,
)

# Stage/materialize/publish jobs run on a light on-demand task: the work
# happens on the LadybugDB instance via the Graph API, and a long
# orchestration run should not be Spot-interrupted.

# The daily chain (nightly and intraday download, process, 8-K capture) runs on
# on-demand Fargate: its runs are short, and a Spot refusal or kill made it
# late or skipped a pass. Spot is kept for the long loads, which the backfill
# sensor asks for per run (sec_processing_sensor).
ON_DEMAND_RUN_TASK_KWARGS = {
  "capacityProviderStrategy": [
    {"capacityProvider": "FARGATE", "weight": 1, "base": 1},
  ],
}
SPOT_RUN_TASK_KWARGS = {
  "capacityProviderStrategy": [
    {"capacityProvider": "FARGATE_SPOT", "weight": 9, "base": 0},
    {"capacityProvider": "FARGATE", "weight": 1, "base": 0},
  ],
}

# Every job that pulls from EDGAR carries this tag; the run queue admits one
# at a time (tag_concurrency_limits in dagster.yaml / dagster_prod.yaml), so
# two pulls never add their request rates against EDGAR's fair-access limit.
EDGAR_PULL_TAGS = {"edgar": "pull"}

sec_download_job = define_asset_job(
  name="sec_download",
  description="Download SEC XBRL filings from EFTS to S3.",
  selection=AssetSelection.assets(
    sec_raw_filings,
  ),
  tags={
    "pipeline": "sec",
    "phase": "download",
    **EDGAR_PULL_TAGS,
    # Like sec_process: a run that never starts or loses its worker would end
    # the chain. A retry skips the ZIPs already stored (`skip_existing`).
    "dagster/max_retries": "3",
    "dagster/retry_on_asset_or_op_failure": "false",
    "ecs/run_task_kwargs": ON_DEMAND_RUN_TASK_KWARGS,
  },
  partitions_def=sec_quarter_partitions,
)

# A range of quarters runs as one run, a quarter at a time.
sec_current_reports_job = define_asset_job(
  name="sec_current_reports_capture",
  description="Fetch and publish 8-K earnings releases (items 2.02 / 7.01).",
  selection=AssetSelection.assets(sec_current_reports),
  tags={
    "pipeline": "sec",
    "phase": "current_reports",
    **EDGAR_PULL_TAGS,
    "ecs/run_task_kwargs": ON_DEMAND_RUN_TASK_KWARGS,
  },
  partitions_def=sec_quarter_partitions,
)

sec_filing_documents_job = define_asset_job(
  name="sec_filing_documents_fetch",
  description="Fetch the primary documents of filings processed before inline XBRL.",
  selection=AssetSelection.assets(sec_filing_documents),
  tags={"pipeline": "sec", "phase": "filing_documents", **EDGAR_PULL_TAGS},
  partitions_def=sec_quarter_partitions,
)


# One batch per run; the chain sensor re-triggers while pending files remain.
# 4 vCPU / 16 GB for embedding enrichment. On-demand by default for the daily
# chain; the backfill sensor's runs override it with Spot, which is safe there:
# completed filings are restored from the S3 cache on the next run.
sec_process_job = define_asset_job(
  name="sec_process",
  description="Process SEC filings into parquet files.",
  selection=AssetSelection.assets(
    sec_processed_filings,
  ),
  partitions_def=sec_quarter_partitions,
  tags={
    "pipeline": "sec",
    "phase": "process",
    # Retried when the run never starts (no capacity) or its worker dies (a
    # Spot kill): the chain sensor advances only on success, so nothing else
    # picks the chain back up. A step failure is not retried. The retry keeps
    # the `quarter` tag, whose concurrency limit queues any second run.
    "dagster/max_retries": "3",
    "dagster/retry_on_asset_or_op_failure": "false",
    "ecs/cpu": "4096",
    "ecs/memory": "16384",
    "ecs/ephemeral_storage": "50",
    "ecs/run_task_kwargs": ON_DEMAND_RUN_TASK_KWARGS,
  },
)


# Full staging takes 2+ hours; a failed materialize re-runs from the
# preserved staging.
sec_stage_job = define_asset_job(
  name="sec_stage",
  description="Stage SEC parquet files to DuckDB (full rebuild).",
  selection=AssetSelection.assets(sec_duckdb_staged),
  tags={
    # One run a staging file (tag_concurrency_limits): a restore that
    # switches the file under this run would cut its reads short unseen.
    "staging_db": "sec",
    "pipeline": "sec",
    "phase": "stage",
    "ecs/cpu": "512",
    "ecs/memory": "2048",
    "ecs/ephemeral_storage": "21",
    "ecs/run_task_kwargs": {
      "capacityProviderStrategy": [
        {"capacityProvider": "FARGATE", "weight": 1, "base": 1},
      ],
    },
  },
)

sec_materialize_job = define_asset_job(
  name="sec_materialize",
  description="Materialize SEC graph from DuckDB to LadybugDB.",
  selection=AssetSelection.assets(sec_graph_materialized),
  tags={
    # One run a staging file (tag_concurrency_limits): a restore that
    # switches the file under this run would cut its reads short unseen.
    "staging_db": "sec",
    "pipeline": "sec",
    "phase": "materialize",
    # One writer per database (tag_concurrency_limits in dagster_prod.yaml):
    # concurrent COPYs silently duplicate rel-table edges, which have no
    # primary key. Job-level so manual launches carry it too.
    "materialize_db": "sec",
    "ecs/cpu": "512",
    "ecs/memory": "2048",
    "ecs/ephemeral_storage": "21",
    "ecs/run_task_kwargs": {
      "capacityProviderStrategy": [
        {"capacityProvider": "FARGATE", "weight": 1, "base": 1},
      ],
    },
  },
)

sec_staged_materialize_job = define_asset_job(
  name="sec_staged_materialize",
  description="Stage and materialize SEC graph (DuckDB + LadybugDB).",
  selection=AssetSelection.assets(sec_duckdb_staged, sec_graph_materialized),
  tags={
    # One run a staging file (tag_concurrency_limits): a restore that
    # switches the file under this run would cut its reads short unseen.
    "staging_db": "sec",
    "pipeline": "sec",
    "phase": "full",
    # One materialization per target database (dagster.yaml), whichever job
    # selects the asset.
    "materialize_db": "sec",
    "ecs/cpu": "512",
    "ecs/memory": "2048",
    "ecs/ephemeral_storage": "21",
    "ecs/run_task_kwargs": {
      "capacityProviderStrategy": [
        {"capacityProvider": "FARGATE", "weight": 1, "base": 1},
      ],
    },
  },
)


# Nightly: net-new rows only. The follow-on materialize is a full LadybugDB
# rebuild, feasible because the sec graph is 2024+ only.
sec_incremental_stage_job = define_asset_job(
  name="sec_incremental_stage",
  description="Stage current quarter to SEC DuckDB (incremental).",
  selection=AssetSelection.assets(sec_duckdb_incremental_staged),
  tags={
    # One run a staging file (tag_concurrency_limits): a restore that
    # switches the file under this run would cut its reads short unseen.
    "staging_db": "sec",
    "pipeline": "sec",
    "mode": "incremental",
    "ecs/cpu": "512",
    "ecs/memory": "2048",
    "ecs/ephemeral_storage": "21",
    "ecs/run_task_kwargs": {
      "capacityProviderStrategy": [
        {"capacityProvider": "FARGATE", "weight": 1, "base": 1},
      ],
    },
  },
)


# The staging database built in the run's own task instead of on the shared
# master, so the master can stay asleep until the file is ready. Unlike the
# stage jobs above this one does the work itself: the task holds the whole
# file on its disk (Fargate's ceiling is 200 GB) and DuckDB's working memory.
# On-demand: a Spot kill loses a build that cannot be resumed.
sec_staging_build_job = define_asset_job(
  name="sec_staging_build",
  description="Build the SEC staging database on the orchestrator and publish it.",
  selection=AssetSelection.assets(sec_staging_built),
  tags={
    "pipeline": "sec",
    "mode": "off-instance",
    # One build a staging file at a time (tag_concurrency_limits): each run
    # fetches the published file and writes it back whole, so two at once
    # would lose one run's rows without an error.
    "staging_db": "sec",
    "ecs/cpu": "8192",
    "ecs/memory": "61440",
    "ecs/ephemeral_storage": "200",
    "ecs/run_task_kwargs": ON_DEMAND_RUN_TASK_KWARGS,
  },
)

# Light: the shared master does the download and the switch.
sec_staging_restore_job = define_asset_job(
  name="sec_staging_restore",
  description="Put the published SEC staging database on the shared master.",
  selection=AssetSelection.assets(sec_staging_restored),
  tags={
    "pipeline": "sec",
    "mode": "off-instance",
    # Queued behind a build of the same file, never beside it.
    "staging_db": "sec",
    "ecs/cpu": "512",
    "ecs/memory": "2048",
    "ecs/ephemeral_storage": "21",
    "ecs/run_task_kwargs": ON_DEMAND_RUN_TASK_KWARGS,
  },
)


def build_disk_tags(
  task_definition: str, volume_role: str, volume_gb: int
) -> dict[str, Any]:
  """The tags that give a build its disk: an EBS volume, made when the task
  starts and deleted when it stops.

  A task's own disk stops at 200 GB, and a load of the whole graph spent most
  of its time waiting on it; how fast it is cannot be asked for. Where the stack
  offers no volume, that disk is still what is used.
  """
  if not (task_definition and volume_role):
    return {
      "ecs/ephemeral_storage": "200",
      "ecs/run_task_kwargs": ON_DEMAND_RUN_TASK_KWARGS,
    }
  return {
    "ecs/ephemeral_storage": "21",
    "ecs/run_task_kwargs": {
      **ON_DEMAND_RUN_TASK_KWARGS,
      "taskDefinition": task_definition,
      "volumeConfigurations": [
        {
          "name": "build",
          "managedEBSVolume": {
            "roleArn": volume_role,
            "volumeType": "gp3",
            "sizeInGiB": volume_gb,
            # What an 8 vCPU task can sustain; the throughput is above its
            # 250 MiB/s, which it may exceed for a while.
            "iops": 10000,
            "throughput": 500,
            "encrypted": True,
            "filesystemType": "ext4",
            "terminationPolicy": {"deleteOnTermination": True},
            "tagSpecifications": [
              {"resourceType": "volume", "propagateTags": "TASK_DEFINITION"}
            ],
          },
        }
      ],
    },
  }


# The graph file built in the run's own task, from the staging file on S3. Both
# files are on the task's disk at once. Nothing the shared master holds is read
# or written, so it needs no place in the master's queues, only one of its own.
sec_graph_build_job = define_asset_job(
  name="sec_graph_build",
  description="Build the SEC graph file on the orchestrator and publish it.",
  selection=AssetSelection.assets(sec_graph_built),
  tags={
    "pipeline": "sec",
    "mode": "off-instance",
    "graph_build": "sec",
    "ecs/cpu": "8192",
    "ecs/memory": "61440",
    **build_disk_tags(
      env.DAGSTER_ECS_BUILD_TASK_DEFINITION,
      env.DAGSTER_ECS_BUILD_VOLUME_ROLE,
      env.GRAPH_BUILD_VOLUME_GB,
    ),
  },
)


# The graph build's own task, to measure its disk in: what a disk sustains goes
# by the size of the task as well.
@job(
  name="sec_graph_build_disk_test",
  description="Measure the disk a graph build would run on (a few minutes).",
  tags={
    key: value
    for key, value in (sec_graph_build_job.tags or {}).items()
    if key.startswith("ecs/")
  }
  | {"pipeline": "sec", "phase": "disk_test"},
)
def sec_graph_build_disk_test_job():
  measure_build_disks()


sec_historical_stage_job = define_asset_job(
  name="sec_historical_stage",
  description="Stage SEC historical parquet files to DuckDB (full rebuild).",
  selection=AssetSelection.assets(sec_historical_duckdb_staged),
  tags={
    "pipeline": "sec",
    "phase": "historical_stage",
    "ecs/cpu": "512",
    "ecs/memory": "2048",
    "ecs/ephemeral_storage": "21",
    "ecs/run_task_kwargs": {
      "capacityProviderStrategy": [
        {"capacityProvider": "FARGATE", "weight": 1, "base": 1},
      ],
    },
  },
)

sec_historical_materialize_job = define_asset_job(
  name="sec_historical_materialize",
  description="Materialize SEC historical graph from DuckDB to LadybugDB.",
  selection=AssetSelection.assets(sec_historical_materialized),
  tags={
    "pipeline": "sec",
    "phase": "historical_materialize",
    "materialize_db": "sec_historical",
    "ecs/cpu": "512",
    "ecs/memory": "2048",
    "ecs/ephemeral_storage": "21",
    "ecs/run_task_kwargs": {
      "capacityProviderStrategy": [
        {"capacityProvider": "FARGATE", "weight": 1, "base": 1},
      ],
    },
  },
)

sec_historical_staged_materialize_job = define_asset_job(
  name="sec_historical_staged_materialize",
  description="Stage and materialize SEC historical graph (DuckDB + LadybugDB).",
  selection=AssetSelection.assets(
    sec_historical_duckdb_staged, sec_historical_materialized
  ),
  tags={
    "pipeline": "sec",
    "phase": "historical_full",
    "materialize_db": "sec_historical",
    "ecs/cpu": "512",
    "ecs/memory": "2048",
    "ecs/ephemeral_storage": "21",
    "ecs/run_task_kwargs": {
      "capacityProviderStrategy": [
        {"capacityProvider": "FARGATE", "weight": 1, "base": 1},
      ],
    },
  },
)


# Publishes run sequentially after materialize (lbug, then duckdb) so the
# instance is not overloaded; sec_post_materialize_publish_sensor chains them.
sec_lbug_s3_publish_job = define_asset_job(
  name="sec_lbug_s3_publish",
  description="Publish SEC LadybugDB database to S3 for replica cluster.",
  selection=AssetSelection.assets(sec_lbug_s3_published),
  tags={
    "pipeline": "sec",
    "phase": "lbug_s3_publish",
    "ecs/cpu": "512",
    "ecs/memory": "2048",
    "ecs/ephemeral_storage": "21",
    "ecs/run_task_kwargs": {
      "capacityProviderStrategy": [
        {"capacityProvider": "FARGATE", "weight": 1, "base": 1},
      ],
    },
  },
)

sec_duckdb_s3_publish_job = define_asset_job(
  name="sec_duckdb_s3_publish",
  description="Publish SEC DuckDB staging to S3 (raw .duckdb).",
  selection=AssetSelection.assets(sec_duckdb_s3_published),
  tags={
    # One run a staging file (tag_concurrency_limits): a restore that
    # switches the file under this run would cut its reads short unseen.
    "staging_db": "sec",
    "pipeline": "sec",
    "phase": "duckdb_s3_publish",
    "ecs/cpu": "512",
    "ecs/memory": "2048",
    "ecs/ephemeral_storage": "21",
    "ecs/run_task_kwargs": {
      "capacityProviderStrategy": [
        {"capacityProvider": "FARGATE", "weight": 1, "base": 1},
      ],
    },
  },
)

sec_historical_duckdb_s3_publish_job = define_asset_job(
  name="sec_historical_duckdb_s3_publish",
  description="Publish SEC historical DuckDB staging to S3 (raw .duckdb).",
  selection=AssetSelection.assets(sec_historical_duckdb_s3_published),
  tags={
    "pipeline": "sec",
    "phase": "duckdb_s3_publish",
    "ecs/cpu": "512",
    "ecs/memory": "2048",
    "ecs/ephemeral_storage": "21",
    "ecs/run_task_kwargs": {
      "capacityProviderStrategy": [
        {"capacityProvider": "FARGATE", "weight": 1, "base": 1},
      ],
    },
  },
)


# Run ad hoc after a historical graph rebuild.
sec_historical_lbug_s3_publish_job = define_asset_job(
  name="sec_historical_lbug_s3_publish",
  description="Publish SEC historical database to S3 for replica cluster.",
  selection=AssetSelection.assets(sec_historical_lbug_s3_published),
  tags={
    "pipeline": "sec",
    "phase": "s3_publish",
    "ecs/cpu": "512",
    "ecs/memory": "2048",
    "ecs/ephemeral_storage": "21",
    "ecs/run_task_kwargs": {
      "capacityProviderStrategy": [
        {"capacityProvider": "FARGATE", "weight": 1, "base": 1},
      ],
    },
  },
)


# R2 has zero egress fees; the GraphBackup record puts the file in the
# subscriber download list.
sec_lbug_r2_publish_job = define_asset_job(
  name="sec_lbug_r2_publish",
  description="Publish SEC database to R2 for zero-egress subscriber downloads.",
  selection=AssetSelection.assets(sec_lbug_r2_published),
  tags={
    "pipeline": "sec",
    "phase": "r2_publish",
    "ecs/cpu": "512",
    "ecs/memory": "2048",
    "ecs/ephemeral_storage": "21",
    "ecs/run_task_kwargs": {
      "capacityProviderStrategy": [
        {"capacityProvider": "FARGATE", "weight": 1, "base": 1},
      ],
    },
  },
)


# Manual only. A Hub-side Job copies from R2, so the bytes never leave AWS
# a second time.
sec_lbug_hf_publish_job = define_asset_job(
  name="sec_lbug_hf_publish",
  description="Copy the SEC R2 snapshot to the public Hugging Face dataset. Manual only.",
  selection=AssetSelection.assets(sec_lbug_hf_published),
  tags={
    "pipeline": "sec",
    "phase": "hf_publish",
    # The HF Job moves the bytes; this task only presigns and polls.
    "ecs/cpu": "512",
    "ecs/memory": "2048",
    "ecs/ephemeral_storage": "21",
    "ecs/run_task_kwargs": {
      "capacityProviderStrategy": [
        {"capacityProvider": "FARGATE", "weight": 1, "base": 1},
      ],
    },
  },
)


SEC_INDEX_ECS_TAGS = {
  # Spot-safe: the incremental skip means a retry indexes only what remains.
  "dagster/max_retries": 5,
  # Sized for embeddings; override to 1 vCPU / 4 GB for text-only runs.
  "ecs/cpu": "4096",
  "ecs/memory": "16384",
  "ecs/ephemeral_storage": "21",
  "ecs/run_task_kwargs": {
    "capacityProviderStrategy": [
      {"capacityProvider": "FARGATE_SPOT", "weight": 9, "base": 0},
      {"capacityProvider": "FARGATE", "weight": 1, "base": 0},
    ],
  },
}

# The filer catalog: a fold over three small processed tables plus one
# manifest read per filing of a touched filer. On-demand: at this size Spot
# refuses and interrupts runs often enough to exhaust the retries, and the run
# is too cheap for Spot to save anything.
SEC_CATALOG_ECS_TAGS = {
  "dagster/max_retries": 3,
  "ecs/cpu": "1024",
  "ecs/memory": "4096",
  "ecs/run_task_kwargs": {
    "capacityProviderStrategy": [
      {"capacityProvider": "FARGATE", "weight": 1, "base": 1},
    ],
  },
}

# Named apart from its asset: Dagster requires job and op names to be unique
# within a repository, and an asset's op carries the asset's name.
sec_filing_catalog_job = define_asset_job(
  name="sec_catalog",
  description="Regenerate the per-filer catalog and corpus index on the public CDN (partitioned by quarter).",
  selection=AssetSelection.assets(sec_filing_catalog),
  partitions_def=sec_quarter_partitions,
  tags={
    "pipeline": "sec",
    "phase": "catalog",
    **SEC_CATALOG_ECS_TAGS,
  },
)


sec_narratives_index_job = define_asset_job(
  name="sec_narratives_index",
  description="Extract and index narrative sections from SEC filings into OpenSearch (partitioned by quarter).",
  selection=AssetSelection.assets(sec_narratives_indexed),
  partitions_def=sec_quarter_partitions,
  tags={
    "pipeline": "sec",
    "phase": "text_index",
    **SEC_INDEX_ECS_TAGS,
  },
)


sec_ixbrl_index_job = define_asset_job(
  name="sec_ixbrl_index",
  description="Extract iXBRL disclosure sections with XBRL element metadata into OpenSearch (partitioned by quarter).",
  selection=AssetSelection.assets(sec_ixbrl_disclosures_indexed),
  partitions_def=sec_quarter_partitions,
  tags={
    "pipeline": "sec",
    "phase": "text_index",
    **SEC_INDEX_ECS_TAGS,
  },
)


sec_artifact_generation_job = define_asset_job(
  name="sec_artifact_generation",
  description="Generate element + structure knowledge artifacts.",
  selection=AssetSelection.assets(sec_knowledge_artifacts),
  tags={
    "pipeline": "sec",
    "phase": "artifact",
    # Peak is the DuckDB budget (16 GB, see SECArtifactConfig; un-spillable
    # block pins OOM'd at 8 GB) plus the Python result on top, so 24 GB leaves
    # ~8 GB headroom. 4 vCPU unlocks the >16 GB Fargate tier. 200 GB ephemeral
    # holds the DuckDB file, spill, and artifacts.
    "ecs/cpu": "4096",
    "ecs/memory": "24576",
    "ecs/ephemeral_storage": "200",
    "ecs/run_task_kwargs": {
      "capacityProviderStrategy": [
        {"capacityProvider": "FARGATE", "weight": 1, "base": 1},
      ],
    },
  },
)
