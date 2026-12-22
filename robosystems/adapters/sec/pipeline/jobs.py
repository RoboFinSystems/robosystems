"""Dagster SEC pipeline jobs.

Phases: download (EFTS, quarter-partitioned) → process (one batch of filings
to parquet per run, re-triggered by the sensor) → graph build (DuckDB staging,
then the LadybugDB file, both made in the run's own task and published to S3).
Local recipes: ``just sec-download``, ``just sec-materialize``, ``just sec-load``.
"""

from typing import Any

from dagster import (
  AssetSelection,
  define_asset_job,
)

from robosystems.config import env

from .artifact import sec_knowledge_artifacts
from .catalog import sec_filing_catalog
from .configs import sec_quarter_partitions
from .documents import sec_current_reports, sec_filing_documents
from .download import sec_raw_filings
from .graph_build import sec_graph_built
from .hf_publish import sec_lbug_hf_published
from .process import sec_processed_filings
from .r2_publish import sec_lbug_r2_published
from .staging_build import sec_staging_built
from .text_index import (
  sec_ixbrl_disclosures_indexed,
  sec_narratives_indexed,
)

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


def published_build_config() -> dict[str, Any]:
  """The run config of the nightly build: the sec graph's own years, over the
  published staging and graph files.

  The job's default, so the launchpad opens on it. To build another graph,
  give both steps a ``graph_id`` (``sec_banks``) and the first one its years;
  to try a build, give both a ``trial`` in place of ``replace_published``.
  """
  return {
    "ops": {
      "sec_staging_built": {
        "config": {
          "graph_id": "sec",
          "duckdb_memory_limit": "48GB",
          "replace_published": True,
        }
      },
      "sec_graph_built": {"config": {"graph_id": "sec", "replace_published": True}},
    }
  }


# Two steps in one task, which does the work itself: the staging file, then the
# graph file. The first publishes before the second starts, so a graph step
# that failed is re-executed alone. Both files are on the task's disk at once.
sec_graph_build_job = define_asset_job(
  name="sec_graph_build",
  description="Build the SEC staging and graph files on the orchestrator and publish them.",
  selection=AssetSelection.assets(sec_staging_built, sec_graph_built),
  config=published_build_config(),
  tags={
    "pipeline": "sec",
    "phase": "graph_build",
    # One build at a time (tag_concurrency_limits), whichever graph it is of:
    # two of the same one would each write over the other's files.
    "graph_build": "sec",
    # Retried when the run never starts or its worker dies: nothing else picks
    # the night back up. A step failure is not retried.
    "dagster/max_retries": "1",
    "dagster/retry_on_asset_or_op_failure": "false",
    "ecs/cpu": "8192",
    "ecs/memory": "61440",
    **build_disk_tags(
      env.DAGSTER_ECS_BUILD_TASK_DEFINITION,
      env.DAGSTER_ECS_BUILD_VOLUME_ROLE,
      env.GRAPH_BUILD_VOLUME_GB,
    ),
  },
)


# R2 has zero egress fees; the GraphBackup record puts the file in the
# subscriber download list. The published file and its compressed copy are both
# on the task's disk, so it gets a build's; it compresses on every CPU it has.
sec_lbug_r2_publish_job = define_asset_job(
  name="sec_lbug_r2_publish",
  description="Publish SEC database to R2 for zero-egress subscriber downloads.",
  selection=AssetSelection.assets(sec_lbug_r2_published),
  tags={
    "pipeline": "sec",
    "phase": "r2_publish",
    # Its place in the build's queue: a build publishes over the file this reads.
    "graph_build": "sec",
    "ecs/cpu": "8192",
    "ecs/memory": "32768",
    **build_disk_tags(
      env.DAGSTER_ECS_BUILD_TASK_DEFINITION,
      env.DAGSTER_ECS_BUILD_VOLUME_ROLE,
      env.GRAPH_BUILD_VOLUME_GB,
    ),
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
