"""sec_lbug_r2_published: the raw .lbdb on Cloudflare R2 for zero-egress
subscriber downloads.

The snapshot is a copy of the graph file the build published to S3, the one the
replicas boot from. The run fetches it, compresses it, counts it and uploads it,
all on its own disk.
"""

from collections.abc import Callable
from pathlib import Path
from typing import Any

from dagster import AssetExecutionContext, Failure, MaterializeResult, asset

from robosystems.adapters.sec.pipeline.dataset_card import Query, capture_snapshot_stats
from robosystems.config import env
from robosystems.config.storage.graph import graph_db_filename
from robosystems.dagster.assets.shared_repositories.publish import (
  _build_r2_destination,
  _build_s3_destination,
  compress_for_download,
  publish_to_r2,
)
from robosystems.dagster.resources import DatabaseResource

from .staging_build import (
  Usage,
  _s3_client,
  fetch_published_file,
  refuse_outside_its_job,
  shares_the_staging_folder,
)

GRAPH_ID = "sec"
# To count rows; the file is opened by nothing else.
COUNTING_BUFFER_POOL = 8 * 1024**3


def _capture_stats(
  context: AssetExecutionContext,
  path: Path,
  capture: Callable[[Query], dict[str, Any]],
) -> dict[str, Any] | None:
  """Count the graph the snapshot was made from.

  A failure here does not block the subscriber download: the snapshot still
  publishes without a stats file, and the Hugging Face publish refuses to run
  until a snapshot carries one.
  """
  import ladybug as lbug

  try:
    db = lbug.Database(str(path), buffer_pool_size=COUNTING_BUFFER_POOL, read_only=True)
    try:
      con = lbug.Connection(db)
      try:

        def query(cypher: str) -> list[dict[str, Any]]:
          result: Any = con.execute(cypher)
          columns = result.get_column_names()
          rows = []
          while result.has_next():
            rows.append(dict(zip(columns, result.get_next(), strict=True)))
          return rows

        return capture(query)
      finally:
        con.close()
    finally:
      db.close()
  except Exception as e:
    context.log.warning(f"Snapshot stats not captured; publishing without them: {e}")
    return None


def publish_snapshot(
  context: AssetExecutionContext,
  db: DatabaseResource,
  *,
  graph_id: str,
  job: str,
  capture: Callable[[Query], dict[str, Any]],
) -> MaterializeResult:
  """Publish a repository's graph file in use to R2, compressed, with a stats
  file that ``capture`` counted from the same bytes."""
  if shares_the_staging_folder():
    context.log.info("Skipping R2 publish in dev environment")
    return MaterializeResult(
      metadata={
        "status": "skipped",
        "reason": "dev_environment",
        "graph_id": graph_id,
      }
    )
  refuse_outside_its_job(context, graph_id, job=job)
  # Before the hour of work: a run with nowhere to upload to fails here.
  _build_r2_destination(graph_id)
  if not env.get_r2_config():
    raise RuntimeError("R2 not configured: set R2_ENDPOINT_URL and R2 credentials")

  source = _build_s3_destination(graph_id)
  path = Path(env.LBUG_DATABASE_PATH).resolve() / graph_db_filename(graph_id)
  with Usage(folder=path.parent) as usage:
    size = fetch_published_file(_s3_client(), source["bucket"], source["s3_key"], path)
    if size is None:
      raise Failure(
        description=f"No graph file at {source['s3_uri']}",
        metadata={"graph_id": graph_id},
      )
    context.log.info(f"Fetched {source['s3_uri']} ({size / (1024**3):.2f} GB)")
    # Compressed before anything opens it, so what ships is what was published.
    archive = compress_for_download(path)
    context.log.info(
      f"Compressed to {archive.stat().st_size / (1024**3):.2f} GB "
      f"({archive.stat().st_size / size:.1%})"
    )
    stats = _capture_stats(context, path, capture)
  context.log.info(f"Used: {usage.summary()}")
  return publish_to_r2(
    context,
    graph_id=graph_id,
    archive=archive,
    original_size=size,
    db_resource=db,
    stats=stats,
  )


@asset(
  group_name="sec_pipeline",
  description="Publish SEC database to R2 for zero-egress subscriber downloads",
  kinds={"r2", "ladybug"},
  deps=["sec_graph_built"],
  metadata={
    "pipeline": "sec",
    "stage": "r2_publish",
    "download_source": True,
  },
)
def sec_lbug_r2_published(
  context: AssetExecutionContext,
  db: DatabaseResource,
) -> MaterializeResult:
  """Publish the graph file in use to R2, compressed, with a stats file counted
  from the same bytes."""
  return publish_snapshot(
    context,
    db,
    graph_id=GRAPH_ID,
    job="sec_lbug_r2_publish",
    capture=capture_snapshot_stats,
  )
