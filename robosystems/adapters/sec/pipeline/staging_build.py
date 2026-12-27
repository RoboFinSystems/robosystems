"""Build the SEC staging database on the orchestrator.

The staging database is a DuckDB file. The run stages every processed quarter
into a new one in its own process and publishes it to S3, where the graph build
(``sec_graph_built``) reads it.

In development the orchestrator and the Graph API share the staging folder, so
the file is built in place and nothing is published.
"""

import asyncio
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from dagster import AssetExecutionContext, Failure, MaterializeResult, asset

from robosystems.config import env
from robosystems.logger import logger

from .configs import SEC_PRIMARY_START_YEAR, SECStagingBuildConfig

S3_MULTIPART_CHUNKSIZE = 100 * 1024 * 1024  # 100 MB
# The files are moved whole on every build, so the transfer is a fixed cost of
# each run. Parts in flight are bounded by this, not by the
# task's CPUs: eight took just under four minutes for 64 GB.
S3_MAX_CONCURRENCY = 32

# The tables a published file must hold: without them a build would make an
# empty graph.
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


def fetch_published_file(s3: Any, bucket: str, key: str, path: Path) -> int | None:
  """Download a published database file to ``path``; its size, or None when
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
  path.with_name(f"{path.name}.wal").unlink(missing_ok=True)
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

  A trial sits under a prefix of its own, away from the files the replicas
  and the nightly build read.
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


def _given_config(context: AssetExecutionContext) -> dict[str, dict[str, Any]]:
  """step -> the config this run was launched with, for a run of both steps."""
  if context.run.asset_selection and len(context.run.asset_selection) < 2:
    return {}
  config: Any = context.run.run_config or {}
  ops = config.get("ops") or {}
  return {name: (op or {}).get("config") or {} for name, op in ops.items()}


# The two steps of a build job, and the graph each builds when its config
# names none.
SEC_BUILD_STEPS = ("sec_staging_built", "sec_graph_built")


def _two_builds_in_one(
  given: dict[str, dict[str, Any]],
  steps: tuple[str, str] = SEC_BUILD_STEPS,
  default_graph: str = "sec",
) -> str:
  """What is wrong with a run whose steps would build two different things.

  The job's default config fills in a step the launch leaves out, so a run that
  names only its staging step would go on to rebuild the published graph.
  """
  if not given:
    return ""
  staging, graph = given.get(steps[0]), given.get(steps[1])
  if staging is None or graph is None:
    return (
      "Give both steps their config or neither: one left out builds the "
      f"{default_graph} graph"
    )
  if staging.get("graph_id", default_graph) != graph.get("graph_id", default_graph):
    return "The two steps name different graphs"
  if staging.get("trial") != graph.get("staging_trial"):
    return "The graph step's staging_trial is not the trial its staging step builds"
  return ""


def refuse_outside_its_job(
  context: AssetExecutionContext,
  graph_id: str,
  job: str = "sec_graph_build",
  steps: tuple[str, str] = SEC_BUILD_STEPS,
  default_graph: str = "sec",
) -> None:
  """Fail a run that was not launched through its job, or a build whose two
  steps do not build the same graph.

  The job carries the task size and the one-at-a-time tag. A run started from
  the asset graph has neither: a default task with a 21 GB disk, beside any
  other build.
  """
  if shares_the_staging_folder():
    return
  if not _run_tags(context).get("graph_build"):
    raise Failure(
      description=(
        f"Launch this through its job ({job}): the run has no "
        "graph_build tag, so it has neither the job's task size nor its place "
        "in the queue"
      ),
      metadata={"graph_id": graph_id},
    )
  if problem := _two_builds_in_one(_given_config(context), steps, default_graph):
    raise Failure(description=problem, metadata={"graph_id": graph_id})


def _refuse_an_unsafe_build(
  config: Any,
  default_graph: str = "sec",
  first_year: int = SEC_PRIMARY_START_YEAR,
) -> None:
  """Fail a build whose config would publish something not asked for.

  ``default_graph`` is the repository's own graph and ``first_year`` the year
  its published file starts at: that file is only ever replaced whole.
  """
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
  elif config.trial and config.replace_published:
    problem = "A build is a trial or it replaces the published file, not both"
  elif (
    config.graph_id == default_graph
    and config.replace_published
    and (config.start_year != first_year or config.end_year is not None)
  ):
    problem = (
      f"The {default_graph} graph holds {first_year} on, and this build covers "
      f"{config.start_year} to {config.end_year or 'now'}; give it a trial name "
      "or a graph_id of its own"
    )
  if problem:
    raise Failure(description=problem, metadata={"graph_id": config.graph_id})


def staged_counts(path: Path) -> dict[str, int]:
  """table -> its rows, for every table of a staging file."""
  import duckdb

  con = duckdb.connect(str(path), read_only=True)
  try:
    tables = con.execute(
      "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
    ).fetchall()
    counts = {}
    for (table,) in tables:
      row = con.execute(f'SELECT count(*) FROM "{table}"').fetchone()
      counts[table] = int(row[0]) if row else 0
    return counts
  finally:
    con.close()


def _check_built(path: Path, result: Any) -> None:
  """Fail a file that is not fit to publish, though staging reported success.

  Staging passes over a table with no files as optional. The file started
  empty, so here a table passed over is a table missing.
  """
  import duckdb

  skipped = sorted(
    name
    for name, info in result.tables.items()
    if info.skipped and name not in MAY_BE_EMPTY
  )
  if skipped:
    raise Failure(
      description=(
        f"The build found no files for {', '.join(skipped)} and left them out; "
        "nothing is published"
      ),
      metadata={"tables_skipped": len(skipped)},
    )
  try:
    counts = staged_counts(path)
  except duckdb.Error as e:
    raise Failure(description=f"The built file cannot be read back: {e}") from e
  missing = [table for table in REQUIRED_TABLES if not counts.get(table)]
  if missing:
    raise Failure(
      description=(
        f"The built file has no rows in {', '.join(missing)}; nothing is published"
      ),
      metadata={"table_count": len(counts)},
    )


def _free_gb(path: Path) -> float:
  import shutil

  folder = path.parent
  folder.mkdir(parents=True, exist_ok=True)
  return round(shutil.disk_usage(folder).free / (1024**3), 1)


def cpu_model(cpuinfo: Path = Path("/proc/cpuinfo")) -> str:
  """The processors this task was given, to tell one build's host from another's.

  Fargate does not fix a CPU model, so two runs of one build can differ by the
  host alone. x86 names its model; ARM gives an implementer and a part number.
  """
  try:
    lines = cpuinfo.read_text().splitlines()
  except OSError:
    return "unknown"
  fields: dict[str, list[str]] = {}
  for line in lines:
    key, found, value = line.partition(":")
    if found:
      fields.setdefault(key.strip(), []).append(value.strip())
  names = fields.get("model name")
  if not names:
    parts = fields.get("CPU part", [])
    implementers = fields.get("CPU implementer", [])
    names = [
      f"ARM implementer {implementer} part {part}"
      for implementer, part in zip(implementers, parts, strict=False)
    ]
  if not names:
    return "unknown"
  return ", ".join(f"{names.count(name)} x {name}" for name in dict.fromkeys(names))


@asset(
  group_name="sec_pipeline",
  description="Build the SEC staging database on the orchestrator and publish it",
  kinds={"duckdb"},
  deps=["sec_processed_filings"],
  metadata={
    "pipeline": "sec",
    "graph_id": "sec",
    "stage": "stage",
  },
)
def sec_staging_built(
  context: AssetExecutionContext,
  config: SECStagingBuildConfig,
) -> MaterializeResult:
  """Stage processed Parquet into a new SEC staging file, in this process.

  The file is published only after staging succeeded whole: an error or a
  partial result fails the run and leaves the published file as it is.
  """
  return build_staging(context, config)


def build_staging(
  context: AssetExecutionContext,
  config: Any,
  *,
  processor_class: Any = None,
  job: str = "sec_graph_build",
  steps: tuple[str, str] = SEC_BUILD_STEPS,
  default_graph: str = "sec",
  first_year: int = SEC_PRIMARY_START_YEAR,
) -> MaterializeResult:
  """Stage a shared repository's processed Parquet into a new staging file.

  The SEC asset calls it as it is. Another repository names its own
  ``processor_class`` (where its Parquet is, and what the stager adds), its
  job and that job's two steps, and the year its published file starts at.
  """
  from robosystems.graph_api.client.local_staging import LocalStagingClient

  if processor_class is None:
    from robosystems.adapters.sec import XBRLDuckDBGraphProcessor

    processor_class = XBRLDuckDBGraphProcessor
  from robosystems.graph_api.core.duckdb.pool import (
    set_duckdb_memory_override,
    set_duckdb_threads_override,
  )

  graph_id = config.graph_id
  in_place = shares_the_staging_folder()
  refuse_outside_its_job(context, graph_id, job, steps, default_graph)
  if not in_place:
    _refuse_an_unsafe_build(config, default_graph, first_year)
  local = LocalStagingClient()
  path = local.database_path(graph_id)
  context.log.info(
    f"Building {graph_id} staging at {path} "
    f"({config.start_year} to {config.end_year or 'now'}, "
    f"{'in place' if in_place else 'to publish'})"
  )

  memory_mb = _limit_mb(config.duckdb_memory_limit)
  free_gb = {"start": _free_gb(path)}
  context.log.info(f"Free disk at start: {free_gb['start']} GB")
  context.log.info(f"CPU: {cpu_model()}")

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
        metadata={"graph_id": graph_id},
      )
    context.log.info(f"Graph API released staging: {released.get('message', 'done')}")
  else:
    destination = _destination(graph_id, config.trial)
    s3 = _s3_client()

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

  processor = processor_class(graph_id=graph_id, staging_client=local)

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
      result = await processor.stage_to_duckdb(
        start_year=config.start_year,
        end_year=config.end_year,
        reset_staging=True,
        duckdb_memory_mb=memory_mb,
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
        "status": result.status,
        "tables_staged": len(result.table_names),
        "error": result.error or "",
        "duration_ms": result.duration_ms,
      },
    )

  metadata: dict[str, Any] = {
    "graph_id": graph_id,
    "years": f"{config.start_year}-{config.end_year or 'now'}",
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
    _check_built(path, result)
    published = publish_staging_file(
      s3, destination["bucket"], destination["s3_key"], path
    )
    context.log.info(
      f"Published {published['s3_uri']} ({published['file_size_gb']} GB)"
    )
    metadata.update(published)

  return MaterializeResult(metadata=metadata)
