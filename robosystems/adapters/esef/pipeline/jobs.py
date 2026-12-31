"""Dagster ESEF pipeline jobs.

The index snapshot (one walk of filings.xbrl.org's listing), the download (one
quarter's packages, read from the snapshot), the process (one batch of a
quarter's packages to parquet) and the graph build (the staging file, then the
graph file). The published graph file then goes to R2 and from there to Hugging
Face, each its own job. All are started by hand; nothing schedules them.
"""

from dagster import AssetSelection, PartitionedConfig, define_asset_job

from robosystems.adapters.sec.pipeline.jobs import (
  ON_DEMAND_RUN_TASK_KWARGS,
  build_disk_tags,
)
from robosystems.config import env

from .build import ESEF_BUILD_JOB, esef_graph_built, esef_staging_built
from .configs import esef_quarter_partitions
from .download import esef_raw_filings
from .index import esef_filing_index
from .process import esef_processed_filings
from .publish import ESEF_R2_JOB, esef_lbug_hf_published, esef_lbug_r2_published

# The index is one slow host: the run queue admits one job that reads it at a
# time when this tag is given a limit (tag_concurrency_limits).
INDEX_PULL_TAGS = {"filings_index": "pull"}

esef_index_job = define_asset_job(
  name="esef_index",
  description="Snapshot the filings.xbrl.org index to S3.",
  selection=AssetSelection.assets(esef_filing_index),
  tags={"pipeline": "esef", "phase": "index", **INDEX_PULL_TAGS},
)

esef_download_job = define_asset_job(
  name="esef_download",
  description="Download one quarter's ESEF report packages to S3.",
  selection=AssetSelection.assets(esef_raw_filings),
  partitions_def=esef_quarter_partitions,
  tags={"pipeline": "esef", "phase": "download", **INDEX_PULL_TAGS},
)

# Reads nothing from the index: packages come from the raw bucket. One batch
# per run; run it again while the result reports filings still pending,
# and an hour later while it reports failed ones to retry. The run queue admits
# one per quarter (the `esef_process` tag), because a second run of the quarter
# would take the first's in-flight filing for one a dead run left behind. Runs
# of different quarters share no filings and go side by side. A run launched
# without the partition's own tags keeps the value "run", so those go one at a
# time.
# The SEC process job's task: the largest packages peak above 6 GB.
esef_process_job = define_asset_job(
  name="esef_process",
  description="Process one batch of a quarter's ESEF report packages to parquet.",
  selection=AssetSelection.assets(esef_processed_filings),
  partitions_def=esef_quarter_partitions,
  config=PartitionedConfig(
    partitions_def=esef_quarter_partitions,
    run_config_for_partition_key_fn=lambda quarter: {},
    tags_for_partition_key_fn=lambda quarter: {"esef_process": quarter},
  ),
  tags={
    "pipeline": "esef",
    "phase": "process",
    "esef_process": "run",
    "ecs/cpu": "4096",
    "ecs/memory": "16384",
    "ecs/ephemeral_storage": "50",
    "ecs/run_task_kwargs": ON_DEMAND_RUN_TASK_KWARGS,
  },
)


def published_build_config() -> dict:
  """The run config of a whole build over the published files: the job's
  default, so the launchpad opens on it. To try a build, give both steps a
  ``trial`` in place of ``replace_published``."""
  return {
    "ops": {
      "esef_staging_built": {
        "config": {
          "graph_id": "esef",
          "duckdb_memory_limit": "16GB",
          "replace_published": True,
        }
      },
      "esef_graph_built": {"config": {"graph_id": "esef", "replace_published": True}},
    }
  }


# Two steps in one task, as the SEC build is: the staging file, then the graph
# file, both on the task's disk. The corpus is a fraction of the SEC's, so the
# task is smaller.
esef_graph_build_job = define_asset_job(
  name=ESEF_BUILD_JOB,
  description="Build the ESEF staging and graph files and publish them.",
  selection=AssetSelection.assets(esef_staging_built, esef_graph_built),
  config=published_build_config(),
  tags={
    "pipeline": "esef",
    "phase": "graph_build",
    # One build of this graph at a time (tag_concurrency_limits, per value):
    # it may run beside a build of the sec graph, each on its own disk.
    "graph_build": "esef",
    "dagster/max_retries": "1",
    "dagster/retry_on_asset_or_op_failure": "false",
    "ecs/cpu": "4096",
    "ecs/memory": "30720",
    **build_disk_tags(
      env.DAGSTER_ECS_BUILD_TASK_DEFINITION,
      env.DAGSTER_ECS_BUILD_VOLUME_ROLE,
      env.GRAPH_BUILD_VOLUME_GB,
    ),
  },
)


# The published file and its compressed copy are both on the task's disk, so it
# gets a build's. It ships the published file: a trial build does not change it.
esef_lbug_r2_publish_job = define_asset_job(
  name=ESEF_R2_JOB,
  description="Publish the ESEF graph file to R2. Manual only.",
  selection=AssetSelection.assets(esef_lbug_r2_published),
  tags={
    "pipeline": "esef",
    "phase": "r2_publish",
    # Its place in the build's queue: a build publishes over the file this reads.
    "graph_build": "esef",
    "ecs/cpu": "4096",
    "ecs/memory": "16384",
    **build_disk_tags(
      env.DAGSTER_ECS_BUILD_TASK_DEFINITION,
      env.DAGSTER_ECS_BUILD_VOLUME_ROLE,
      env.GRAPH_BUILD_VOLUME_GB,
    ),
  },
)


# The Hub-side Job moves the bytes, so this task only waits on it.
esef_lbug_hf_publish_job = define_asset_job(
  name="esef_lbug_hf_publish",
  description="Copy the ESEF R2 snapshot to its Hugging Face dataset. Manual only.",
  selection=AssetSelection.assets(esef_lbug_hf_published),
  tags={
    "pipeline": "esef",
    "phase": "hf_publish",
    "ecs/cpu": "512",
    "ecs/memory": "2048",
    "ecs/ephemeral_storage": "21",
    "ecs/run_task_kwargs": ON_DEMAND_RUN_TASK_KWARGS,
  },
)
