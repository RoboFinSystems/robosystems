"""esef_staging_built and esef_graph_built: the ESEF staging file, then the graph.

Both are the SEC lane's builds, pointed at this corpus's Parquet: the same
checks before a file is published, the same trial and replace rules, the same
one-build-at-a-time queue.
"""

from dagster import AssetExecutionContext, MaterializeResult, asset

from robosystems.adapters.esef import ESEF_GRAPH_ID
from robosystems.adapters.sec.pipeline.graph_build import build_graph
from robosystems.adapters.sec.pipeline.staging_build import build_staging

from .configs import ESEF_START_YEAR, ESEFGraphBuildConfig, ESEFStagingBuildConfig

ESEF_BUILD_JOB = "esef_graph_build"
ESEF_BUILD_STEPS = ("esef_staging_built", "esef_graph_built")


def _processor_class():
  from robosystems.adapters.esef.ingestion import ESEFDuckDBGraphProcessor

  return ESEFDuckDBGraphProcessor


@asset(
  group_name="esef_pipeline",
  description="Build the ESEF staging database and publish it",
  kinds={"duckdb"},
  deps=["esef_processed_filings"],
  metadata={"pipeline": "esef", "graph_id": ESEF_GRAPH_ID, "stage": "stage"},
)
def esef_staging_built(
  context: AssetExecutionContext,
  config: ESEFStagingBuildConfig,
) -> MaterializeResult:
  """Stage the processed Parquet into a new ESEF staging file."""
  return build_staging(
    context,
    config,
    processor_class=_processor_class(),
    job=ESEF_BUILD_JOB,
    steps=ESEF_BUILD_STEPS,
    default_graph=ESEF_GRAPH_ID,
    first_year=ESEF_START_YEAR,
  )


@asset(
  group_name="esef_pipeline",
  description="Build the ESEF graph file and publish it",
  kinds={"ladybug"},
  deps=["esef_staging_built"],
  metadata={"pipeline": "esef", "graph_id": ESEF_GRAPH_ID, "stage": "materialize"},
)
def esef_graph_built(
  context: AssetExecutionContext,
  config: ESEFGraphBuildConfig,
) -> MaterializeResult:
  """Materialize the staging file into a new ESEF graph file, as filed."""
  return build_graph(
    context,
    config,
    processor_class=_processor_class(),
    job=ESEF_BUILD_JOB,
    steps=ESEF_BUILD_STEPS,
    default_graph=ESEF_GRAPH_ID,
  )
