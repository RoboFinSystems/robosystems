"""esef_lbug_r2_published and esef_lbug_hf_published: the graph file on R2, then
on Hugging Face.

Both are the SEC lane's steps with this corpus's counts and card. Nothing
schedules them: a public snapshot is a deliberate act.
"""

from dagster import AssetExecutionContext, MaterializeResult, asset

from robosystems.adapters.esef import ESEF_GRAPH_ID
from robosystems.adapters.sec.pipeline.configs import SECHFPublishConfig
from robosystems.adapters.sec.pipeline.r2_publish import publish_snapshot
from robosystems.config import env
from robosystems.dagster.assets.shared_repositories.huggingface import (
  publish_to_huggingface,
)
from robosystems.dagster.resources import DatabaseResource

from .dataset_card import capture_snapshot_stats, render_dataset_card

ESEF_R2_JOB = "esef_lbug_r2_publish"
# Fixed path so the download URL on the dataset card never changes.
ESEF_HF_PATH_IN_REPO = "esef.lbdb.zst"


@asset(
  group_name="esef_pipeline",
  description="Publish the ESEF graph file to R2 (manual)",
  kinds={"r2", "ladybug"},
  deps=["esef_graph_built"],
  metadata={
    "pipeline": "esef",
    "graph_id": ESEF_GRAPH_ID,
    "stage": "r2_publish",
    "manual_only": True,
  },
)
def esef_lbug_r2_published(
  context: AssetExecutionContext,
  db: DatabaseResource,
) -> MaterializeResult:
  """Publish the graph file in use to R2, compressed, with its counts. Reads the
  published file, never a trial."""
  return publish_snapshot(
    context,
    db,
    graph_id=ESEF_GRAPH_ID,
    job=ESEF_R2_JOB,
    capture=capture_snapshot_stats,
  )


@asset(
  group_name="esef_pipeline",
  description="Copy the ESEF R2 snapshot to its Hugging Face dataset (manual)",
  kinds={"huggingface", "ladybug"},
  deps=["esef_lbug_r2_published"],
  metadata={
    "pipeline": "esef",
    "graph_id": ESEF_GRAPH_ID,
    "stage": "hf_publish",
    "manual_only": True,
  },
)
def esef_lbug_hf_published(
  context: AssetExecutionContext,
  config: SECHFPublishConfig,
) -> MaterializeResult:
  """Copy the R2 snapshot to Hugging Face via a Hub-side Job. The dataset's
  visibility is left as it is."""
  return publish_to_huggingface(
    context,
    graph_id=ESEF_GRAPH_ID,
    repo_id=env.HF_ESEF_DATASET_REPO,
    path_in_repo=ESEF_HF_PATH_IN_REPO,
    job_flavor=config.job_flavor,
    job_timeout=config.job_timeout,
    prune_previous=config.prune_previous,
    render_card=render_dataset_card,
  )
