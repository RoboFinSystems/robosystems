"""Build the SEC staging database on the orchestrator, off the graph instance.

The staging database is a DuckDB file. Built here, it needs no graph instance
awake: the run fetches the published file, stages into it in its own process
and publishes it back, and the instance takes it whole afterwards
(``sec_staging_restored``) before it materializes.

In development the orchestrator and the Graph API share the staging folder, so
the file is built in place and nothing is fetched, published or restored.
"""

import asyncio
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from dagster import AssetExecutionContext, Failure, MaterializeResult, asset

from robosystems.config import env
from robosystems.logger import logger

from .configs import SECStagingBuildConfig, SECStagingRestoreConfig

S3_MULTIPART_CHUNKSIZE = 100 * 1024 * 1024  # 100 MB
# The file is fetched and published whole on every build, so the transfer is
# a fixed cost of each run. Parts in flight are bounded by this, not by the
# task's CPUs: eight took just under four minutes for 64 GB.
S3_MAX_CONCURRENCY = 32

# The tables a restored file must hold for the instance to take it: without
# them a materialization would build an empty graph.
REQUIRED_TABLES = ["Entity", "Report", "Fact", "Element"]


# Tables with no processed files of their own, so staging reports each as
# passed over and none is a table lost. The industry tables are built by the
# stager itself, from the framework's files, once the rest is staged. The
# other two hold only what the corpus's standardization derives, and have no
# files until it has written some.
MAY_BE_EMPTY = frozenset(
  {
    "Industry",
    "ENTITY_HAS_INDUSTRY",
    "ENTITY_HAS_FACT_SET",
    "FACT_DERIVED_FROM_FACT",
  }
)


class Usage:
  """What a build used of its task, sampled while it runs: the cluster keeps
  no per-task series for a run, so the run says it itself."""

  def __init__(self, seconds: float = 15.0, folder: Path | None = None):
    import threading

    self.seconds = seconds
    # The least free disk seen on the volume of this folder.
    self.folder = folder
    self.least_free_disk_gb: float | None = None
    self.peak_memory_gb = 0.0
    self.peak_cpu_percent = 0.0
    self._cpu: list[float] = []
    self._stop = threading.Event()
    self._thread = threading.Thread(target=self._watch, daemon=True)

  def _watch(self) -> None:
    import psutil

    psutil.cpu_percent(interval=None)
    while not self._stop.wait(self.seconds):
      self._sample()

  def _sample(self) -> None:
    import psutil

    try:
      memory = psutil.virtual_memory()
      used = (memory.total - memory.available) / (1024**3)
      self.peak_memory_gb = max(self.peak_memory_gb, used)
      cpu = psutil.cpu_percent(interval=None)
      self._cpu.append(cpu)
      self.peak_cpu_percent = max(self.peak_cpu_percent, cpu)
      if self.folder is not None:
        free = psutil.disk_usage(str(self.folder)).free / (1024**3)
        least = self.least_free_disk_gb
        self.least_free_disk_gb = free if least is None else min(least, free)
    except Exception as e:
      logger.warning(f"Usage not sampled: {e}")

  def __enter__(self) -> Usage:
    self._thread.start()
    return self

  def __exit__(self, *_: object) -> None:
    self._stop.set()
    self._thread.join(timeout=5)
    # Once more at the end: a run shorter than the interval has no sample yet.
    self._sample()

  def summary(self) -> dict[str, float]:
    mean = sum(self._cpu) / len(self._cpu) if self._cpu else 0.0
    summary = {
      "cpus": float(os.cpu_count() or 0),
      "peak_memory_gb": round(self.peak_memory_gb, 1),
      "peak_cpu_percent": round(self.peak_cpu_percent, 1),
      "mean_cpu_percent": round(mean, 1),
    }
    if self.least_free_disk_gb is not None:
      summary["least_free_disk_gb"] = round(self.least_free_disk_gb, 1)
    return summary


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
  s3: Any,
  bucket: str,
  key: str,
  path: Path,
  mode: str,
  kind: str = "duckdb_staging",
) -> dict[str, Any]:
  """Upload a finished database file and return what was published."""
  size = path.stat().st_size
  s3.upload_file(
    str(path),
    bucket,
    key,
    Config=_transfer_config(),
    ExtraArgs={
      "Metadata": {
        "backup_type": kind,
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
    # As text: a file this size is past what an integer metadata entry holds,
    # and the run recorded nothing for it.
    "file_size_bytes": str(size),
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


def _run_tags(context: AssetExecutionContext) -> Any:
  return context.run.tags


def _refuse_outside_its_job(context: AssetExecutionContext, graph_id: str) -> None:
  """Fail a run that was not launched through the asset's own job.

  The job carries the task size and the one-at-a-time tag. A run started from
  the asset graph has neither: a default task with a 21 GB disk, beside any
  other run on the same file.
  """
  if shares_the_staging_folder():
    return
  if _run_tags(context).get("staging_db") != graph_id:
    raise Failure(
      description=(
        "Launch this through its job (sec_staging_build or sec_staging_restore): "
        f"the run has no staging_db={graph_id} tag, so it has neither the "
        "job's task size nor its place in the queue"
      ),
      metadata={"graph_id": graph_id},
    )


def _refuse_an_unsafe_build(config: SECStagingBuildConfig) -> None:
  """Fail a build whose config would publish something not asked for."""
  problem = ""
  if not config.duckdb_memory_limit:
    problem = (
      "duckdb_memory_limit is required (such as 48GB): without it DuckDB runs "
      f"at DUCKDB_MEMORY_LIMIT ({env.DUCKDB_MEMORY_LIMIT}), whatever this "
      "task's memory is"
    )
  elif not config.trial and not config.replace_published:
    problem = (
      "Name where the file goes: a trial, or replace_published to write over "
      "the published staging file"
    )
  elif not config.trial and config.mode == "full" and config.year:
    problem = (
      f"A full build of {config.year} alone would replace the published "
      "staging file with one year; give it a trial name or drop year"
    )
  if problem:
    raise Failure(
      description=problem,
      metadata={"graph_id": config.graph_id, "mode": config.mode},
    )


def _check_built(path: Path, result: Any, mode: str) -> None:
  """Fail a file that is not fit to publish, though staging reported success.

  A table with no files is passed over as optional. In a full build the file
  starts empty, so a table passed over is a table missing.
  """
  from robosystems.graph_api.core.staging_restore import staging_tables

  skipped = sorted(
    name
    for name, info in result.tables.items()
    if info.skipped and name not in MAY_BE_EMPTY
  )
  if mode == "full" and skipped:
    raise Failure(
      description=(
        f"The full build found no files for {', '.join(skipped)} and left "
        "them out; nothing is published"
      ),
      metadata={"mode": mode, "tables_skipped": len(skipped)},
    )
  try:
    tables = staging_tables(path)
  except ValueError as e:
    raise Failure(description=f"The built file cannot be read back: {e}") from e
  missing = sorted(set(REQUIRED_TABLES) - set(tables))
  if missing:
    raise Failure(
      description=(
        f"The built file has no table {', '.join(missing)}; nothing is published"
      ),
      metadata={"mode": mode, "table_count": len(tables)},
    )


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
  from robosystems.graph_api.core.duckdb.pool import (
    set_duckdb_memory_override,
    set_duckdb_threads_override,
  )

  graph_id = config.graph_id
  in_place = shares_the_staging_folder()
  _refuse_outside_its_job(context, graph_id)
  if not in_place:
    _refuse_an_unsafe_build(config)
  local = LocalStagingClient()
  path = local.database_path(graph_id)
  context.log.info(
    f"Building {graph_id} staging at {path} "
    f"(mode={config.mode}, {'in place' if in_place else 'fetch and publish'})"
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
  # The Graph API shares the folder in development and sets its own count.
  previous_threads: int | None = None
  threads = None if in_place else config.duckdb_threads or os.cpu_count()
  if threads:
    previous_threads = set_duckdb_threads_override(threads)

  processor = XBRLDuckDBGraphProcessor(graph_id=graph_id, staging_client=local)

  async def settings() -> str:
    """What DuckDB runs at here. Its S3 and memory setup fails soft, so a
    connection can open without the limit asked for; the log says so."""
    try:
      # Asked on the connection the build writes through, which carries them.
      answer = await local.execute_write(
        graph_id,
        "SELECT current_setting('memory_limit') AS memory_limit, "
        "current_setting('threads') AS threads",
      )
      return str(answer.get("rows"))
    except Exception as e:
      return f"not read ({e})"

  async def build():
    try:
      context.log.info(f"DuckDB settings in force: {await settings()}")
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

  usage = Usage()
  try:
    with usage:
      result = asyncio.run(build())
  finally:
    if config.duckdb_memory_limit:
      set_duckdb_memory_override(previous_limit, graph_id)
    if threads:
      set_duckdb_threads_override(previous_threads)
    context.log.info(f"Free disk (GB): {free_gb}")
    context.log.info(f"Used while staging: {usage.summary()}")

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
    "usage": usage.summary(),
  }
  if not in_place:
    _check_built(path, result, config.mode)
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
  _refuse_outside_its_job(context, graph_id)
  if config.trial and not config.promote_trial:
    raise Failure(
      description=(
        f"Restoring trial '{config.trial}' makes it the instance's staging "
        "file, which the next materialization and export use; set "
        "promote_trial if that is meant"
      ),
      metadata={"graph_id": graph_id, "trial": config.trial},
    )

  from robosystems.graph_api.client.factory import get_graph_client_for_sec_ingestion
  from robosystems.middleware.graph.instance_busy import (
    OP_KIND_STAGING_RESTORE,
    begin_destructive_op,
    end_destructive_op,
    resolve_instance_id_for_graph,
  )

  destination = _destination(graph_id, config.trial)
  context.log.info(f"Restoring {graph_id} staging from {destination['s3_uri']}")

  async def restore() -> dict[str, Any]:
    # The busy lease makes a deploy wait before it cycles the instance: a
    # container restarted mid-download fails the run and leaves the part.
    instance_id = await resolve_instance_id_for_graph(graph_id)
    lease = await begin_destructive_op(instance_id, OP_KIND_STAGING_RESTORE)
    try:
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
    finally:
      await end_destructive_op(instance_id, lease)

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
