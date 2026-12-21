"""Build the SEC staging database on the orchestrator, off the graph instance.

The staging database is a DuckDB file. Built here, it needs no graph instance
awake: the run fetches the published file, stages into it in its own process
and publishes it back, and the instance takes it whole afterwards
(``sec_staging_restored``) before it materializes.

In development the orchestrator and the Graph API share the staging folder, so
the file is built in place and nothing is fetched, published or restored.
"""

import asyncio
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from dagster import AssetExecutionContext, Failure, MaterializeResult, asset

from robosystems.config import env

from .configs import SECStagingBuildConfig, SECStagingRestoreConfig

S3_MULTIPART_CHUNKSIZE = 100 * 1024 * 1024  # 100 MB
S3_MAX_CONCURRENCY = 8

# The tables a restored file must hold for the instance to take it: without
# them a materialization would build an empty graph.
REQUIRED_TABLES = ["Entity", "Report", "Fact", "Element"]


def shares_the_staging_folder() -> bool:
  """Whether the Graph API reads the folder this process stages into."""
  return env.STACK_ENVIRONMENT == "dev"


def _transfer_config():
  from boto3.s3.transfer import TransferConfig

  return TransferConfig(
    multipart_chunksize=S3_MULTIPART_CHUNKSIZE,
    max_concurrency=S3_MAX_CONCURRENCY,
  )


def fetch_staging_file(s3: Any, bucket: str, key: str, path: Path) -> int | None:
  """Download the published staging file to ``path``; its size, or None when
  none has been published yet."""
  from botocore.exceptions import ClientError

  try:
    size = int(s3.head_object(Bucket=bucket, Key=key)["ContentLength"])
  except ClientError as e:
    if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
      return None
    raise
  path.parent.mkdir(parents=True, exist_ok=True)
  # A file and log left by an earlier run on this disk are not the published
  # state; the download replaces both.
  path.unlink(missing_ok=True)
  path.with_suffix(".duckdb.wal").unlink(missing_ok=True)
  s3.download_file(bucket, key, str(path), Config=_transfer_config())
  downloaded = path.stat().st_size
  if downloaded != size:
    raise OSError(f"Downloaded {downloaded} bytes of {size} from s3://{bucket}/{key}")
  return size


def publish_staging_file(
  s3: Any, bucket: str, key: str, path: Path, mode: str
) -> dict[str, Any]:
  """Upload a checkpointed staging file and return what was published."""
  size = path.stat().st_size
  s3.upload_file(
    str(path),
    bucket,
    key,
    Config=_transfer_config(),
    ExtraArgs={
      "Metadata": {
        "backup_type": "duckdb_staging",
        "built_by": "orchestrator",
        "build_mode": mode,
        "created_at": datetime.now(UTC).isoformat(),
        "original_size": str(size),
      },
    },
  )
  head = s3.head_object(Bucket=bucket, Key=key)
  if int(head["ContentLength"]) != size:
    raise OSError(
      f"s3://{bucket}/{key} holds {head['ContentLength']} bytes of {size} uploaded"
    )
  return {
    "s3_uri": f"s3://{bucket}/{key}",
    "s3_bucket": bucket,
    "s3_key": key,
    "file_size_bytes": size,
    "file_size_gb": round(size / (1024**3), 2),
    "etag": str(head.get("ETag", "")).strip('"'),
  }


TRIAL_PREFIX = "shared-repositories/staging-builds/"


def _destination(graph_id: str, trial: str | None = None) -> dict[str, str]:
  """Where a graph's staging file is published, or a trial build of it.

  A trial sits under a prefix of its own, away from the files the instance
  and the replicas read.
  """
  from robosystems.dagster.assets.shared_repositories.publish import (
    _build_duckdb_s3_destination,
  )

  destination = _build_duckdb_s3_destination(graph_id)
  if trial:
    key = f"{TRIAL_PREFIX}{graph_id}-{trial}.duckdb"
    destination = {
      "bucket": destination["bucket"],
      "s3_key": key,
      "s3_uri": f"s3://{destination['bucket']}/{key}",
    }
  return destination


def _s3_client() -> Any:
  import boto3

  return boto3.client("s3", region_name=env.AWS_REGION)


def _limit_mb(limit: str | None) -> int | None:
  """A DuckDB memory limit such as ``48GB`` in megabytes, for chunk sizing.

  The config accepts ``MB`` and ``GB`` only, so nothing else reaches here.
  """
  if not limit:
    return None
  text = limit.strip()
  size = float(text[:-2])
  return int(size * 1024) if text.endswith("GB") else int(size)


def _free_gb(path: Path) -> float:
  import shutil

  folder = path.parent
  folder.mkdir(parents=True, exist_ok=True)
  return round(shutil.disk_usage(folder).free / (1024**3), 1)


@asset(
  group_name="sec_pipeline",
  description="Build the SEC staging database on the orchestrator and publish it",
  kinds={"duckdb"},
  metadata={
    "pipeline": "sec",
    "graph_id": "sec",
    "stage": "stage",
    "mode": "off-instance",
  },
)
def sec_staging_built(
  context: AssetExecutionContext,
  config: SECStagingBuildConfig,
) -> MaterializeResult:
  """Stage processed Parquet into the SEC staging file, in this process.

  ``incremental`` adds one quarter's net-new rows to the published file;
  ``full`` rebuilds the file from every processed quarter. Either way the
  result replaces the published file only after staging succeeded whole: an
  error or a partial result fails the run and publishes nothing.
  """
  from robosystems.adapters.sec import XBRLDuckDBGraphProcessor
  from robosystems.graph_api.client.local_staging import LocalStagingClient
  from robosystems.graph_api.core.duckdb.pool import set_duckdb_memory_override

  graph_id = config.graph_id
  in_place = shares_the_staging_folder()
  local = LocalStagingClient()
  path = local.database_path(graph_id)
  context.log.info(
    f"Building {graph_id} staging at {path} "
    f"(mode={config.mode}, {'in place' if in_place else 'fetch and publish'})"
  )

  if not config.duckdb_memory_limit and not in_place:
    context.log.warning(
      "No duckdb_memory_limit given: DuckDB runs at DUCKDB_MEMORY_LIMIT "
      f"({env.DUCKDB_MEMORY_LIMIT}), whatever this task's memory is"
    )
  memory_mb = _limit_mb(config.duckdb_memory_limit)
  free_gb = {"start": _free_gb(path)}
  context.log.info(f"Free disk at start: {free_gb['start']} GB")

  destination: dict[str, str] = {}
  s3: Any = None
  if in_place:
    # One writing process a file: the Graph API lets go of it first. Its
    # release call never raises, so the answer is read.
    from robosystems.graph_api.client.factory import release_graph_memory

    released = asyncio.run(release_graph_memory(graph_id, target="duckdb"))
    if not released.get("duckdb_released"):
      raise Failure(
        description=(
          "The Graph API did not release the staging file, so it cannot be "
          f"written here: {released.get('message', 'no answer')}"
        ),
        metadata={"graph_id": graph_id, "mode": config.mode},
      )
    context.log.info(f"Graph API released staging: {released.get('message', 'done')}")
  else:
    destination = _destination(graph_id, config.trial)
    s3 = _s3_client()
    if config.mode == "incremental":
      # A trial too starts from the published file; only its result goes
      # elsewhere.
      source = _destination(graph_id)
      size = fetch_staging_file(s3, source["bucket"], source["s3_key"], path)
      if size is None:
        raise Failure(
          description=(
            f"No staging file is published at {source['s3_uri']}; "
            "run a full build first"
          ),
          metadata={"graph_id": graph_id, "mode": config.mode},
        )
      free_gb["after_fetch"] = _free_gb(path)
      context.log.info(
        f"Fetched {source['s3_uri']} ({size / (1024**3):.2f} GB); "
        f"free disk {free_gb['after_fetch']} GB"
      )

  # Set before any connection opens: the override reaches only connections
  # opened after it. What was in force is put back when the build ends.
  previous_limit: str | None = None
  if config.duckdb_memory_limit:
    previous_limit = set_duckdb_memory_override(config.duckdb_memory_limit, graph_id)

  processor = XBRLDuckDBGraphProcessor(graph_id=graph_id, staging_client=local)

  async def build():
    try:
      if config.mode == "full":
        result = await processor.stage_to_duckdb(
          year=config.year,
          start_year=config.start_year,
          end_year=config.end_year,
          reset_staging=True,
          duckdb_memory_mb=memory_mb,
          progress_callback=context.log.info,
        )
      else:
        result = await processor.stage_incremental_to_duckdb(
          year=config.year,
          quarter=config.quarter,
          progress_callback=context.log.info,
        )
      free_gb["after_staging"] = _free_gb(path)
      if result.status == "success":
        await local.checkpoint(graph_id)
        free_gb["after_checkpoint"] = _free_gb(path)
      return result
    finally:
      await local.close()

  try:
    result = asyncio.run(build())
  finally:
    if config.duckdb_memory_limit:
      set_duckdb_memory_override(previous_limit, graph_id)
    context.log.info(f"Free disk (GB): {free_gb}")

  if result.status != "success":
    raise Failure(
      description=(
        f"Staging build {result.status}: {result.error or 'not every table staged'}"
      ),
      metadata={
        "graph_id": graph_id,
        "mode": config.mode,
        "status": result.status,
        "tables_staged": len(result.table_names),
        "error": result.error or "",
        "duration_ms": result.duration_ms,
      },
    )

  metadata: dict[str, Any] = {
    "graph_id": graph_id,
    "mode": config.mode,
    "status": result.status,
    "tables_staged": len(result.table_names),
    "total_rows": result.total_rows,
    "duckdb_path": str(path),
    "duration_ms": result.duration_ms,
    "published": not in_place,
    "trial": config.trial or "",
    "free_disk_gb": free_gb,
  }
  if not in_place:
    published = publish_staging_file(
      s3, destination["bucket"], destination["s3_key"], path, config.mode
    )
    context.log.info(
      f"Published {published['s3_uri']} ({published['file_size_gb']} GB)"
    )
    metadata.update(published)

  return MaterializeResult(metadata=metadata)


@asset(
  group_name="sec_pipeline",
  description="Put the published SEC staging database on the graph instance",
  kinds={"duckdb"},
  deps=["sec_staging_built"],
  metadata={
    "pipeline": "sec",
    "graph_id": "sec",
    "stage": "stage",
    "mode": "restore",
  },
)
def sec_staging_restored(
  context: AssetExecutionContext,
  config: SECStagingRestoreConfig,
) -> MaterializeResult:
  """Have the shared master replace its staging file with the published one.

  The instance downloads the file beside its own, checks it and switches it
  in; a file it refuses leaves the one in place untouched and fails the run.
  """
  graph_id = config.graph_id
  if shares_the_staging_folder():
    context.log.info("The Graph API shares the staging folder; nothing to restore")
    return MaterializeResult(
      metadata={"graph_id": graph_id, "status": "skipped", "reason": "shared_folder"}
    )

  from robosystems.graph_api.client.factory import get_graph_client_for_sec_ingestion

  destination = _destination(graph_id, config.trial)
  context.log.info(f"Restoring {graph_id} staging from {destination['s3_uri']}")

  async def restore() -> dict[str, Any]:
    client = await get_graph_client_for_sec_ingestion()
    try:
      return await client.restore_staging_with_sse(
        graph_id=graph_id,
        s3_source={"bucket": destination["bucket"], "key": destination["s3_key"]},
        required_tables=REQUIRED_TABLES,
        timeout=config.timeout_seconds,
      )
    finally:
      await client.close()

  outcome = asyncio.run(restore())
  if outcome.get("status") != "completed":
    raise Failure(
      description=f"Staging restore failed: {outcome.get('error', 'unknown error')}",
      metadata={"graph_id": graph_id, "s3_uri": destination["s3_uri"]},
    )

  result = outcome.get("result") or {}
  return MaterializeResult(
    metadata={
      "graph_id": graph_id,
      "status": "restored",
      "s3_uri": destination["s3_uri"],
      "size_bytes": result.get("size_bytes", 0),
      "table_count": result.get("table_count", 0),
      "source_etag": result.get("source_etag", ""),
      "duration_seconds": result.get("duration_seconds", 0),
    }
  )
