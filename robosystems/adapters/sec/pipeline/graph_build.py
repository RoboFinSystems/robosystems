"""Build the SEC graph file on the orchestrator, with no graph instance awake.

The replicas boot from a graph file on S3 and do not care what wrote it. This
fetches the staging file, adds the standardized statements to that copy,
starts a Graph API beside the run, materializes on it as the shared master
would, checks what came out and publishes the file.

The graph stays small enough for one task's disk only while the corpus does:
the staging file and the graph file are both on it for the whole load.
"""

import asyncio
from pathlib import Path
from typing import Any

from dagster import AssetExecutionContext, Failure, MaterializeResult, asset

from robosystems.config import env

from .configs import SECGraphBuildConfig
from .staging_build import (
  Usage,
  _destination,
  _free_gb,
  _run_tags,
  _s3_client,
  fetch_staging_file,
  publish_staging_file,
  shares_the_staging_folder,
)

GRAPH_TRIAL_PREFIX = "shared-repositories/graph-builds/"
# To fold a log in and count rows, once the server and its pool are gone.
COUNTING_BUFFER_POOL = 4 * 1024**3


def _graph_destination(graph_id: str, trial: str | None = None) -> dict[str, str]:
  """Where the graph file is published, or a trial build of it."""
  from robosystems.config.storage.graph import GRAPH_DB_SUFFIX
  from robosystems.dagster.assets.shared_repositories.publish import (
    _build_s3_destination,
  )

  destination = _build_s3_destination(graph_id)
  if trial:
    key = f"{GRAPH_TRIAL_PREFIX}{graph_id}-{trial}{GRAPH_DB_SUFFIX}"
    destination = {
      "bucket": destination["bucket"],
      "s3_key": key,
      "s3_uri": f"s3://{destination['bucket']}/{key}",
    }
  return destination


# DuckDB's share of the task while it standardizes. The engine that loads the
# graph is not up yet, and the workers that read the filings need the rest.
STANDARDIZE_MEMORY = "24GB"


def fetch_fixes(s3: Any, bucket: str, prefix: str, folder: Path) -> dict[str, str]:
  """Download the fix batches; each one's name and the tag of its contents, so
  a run says which fixes it was built with."""
  found: dict[str, str] = {}
  for page in s3.get_paginator("list_objects_v2").paginate(
    Bucket=bucket, Prefix=prefix
  ):
    for item in page.get("Contents", []):
      name = item["Key"].removeprefix(prefix)
      if not name.endswith(".parquet"):
        continue
      path = folder / name
      path.parent.mkdir(parents=True, exist_ok=True)
      s3.download_file(bucket, item["Key"], str(path))
      found[name] = str(item["ETag"]).strip('"')
  return found


def standardize(
  context: AssetExecutionContext, s3: Any, staged_file: Path
) -> dict[str, Any]:
  """Add the standardized statements to the fetched staging file, in place."""
  from robosystems.adapters.sec.processors.ingestion.standardization import (
    standardize_staging,
  )
  from robosystems.config.storage.shared import get_standardization_fixes_prefix

  bucket, prefix = env.SHARED_PROCESSED_BUCKET, get_standardization_fixes_prefix()
  fixes = staged_file.parent / "standardization-fixes"
  batches = fetch_fixes(s3, bucket, prefix, fixes)
  if not batches:
    raise Failure(
      description=(
        f"No fix batches at s3://{bucket}/{prefix}: the statements would be "
        "standardized without them, and nothing in the graph would say so"
      )
    )
  context.log.info(f"Standardizing with {len(batches)} fix batches")
  outcome = standardize_staging(
    staged_file,
    staged_file.parent / "standardizing",
    fixes,
    memory_limit=STANDARDIZE_MEMORY,
    log=context.log.info,
  )
  context.log.info(f"Standardized: {outcome.counts}")
  return {
    "filings": outcome.filings,
    "totals": outcome.checks,
    "rows_added": {name: str(rows) for name, rows in outcome.rows.items()},
    "counts": outcome.counts,
    "seconds": outcome.seconds,
    "fix_batches": batches,
  }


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


def close_and_count(path: Path) -> dict[str, int]:
  """table -> its rows, for a graph file no process has open any more.

  Opens it read-write once: a server that was stopped leaves its last writes
  in the log beside the file, and only the file is published.
  """
  import ladybug as lbug

  db = lbug.Database(str(path), buffer_pool_size=COUNTING_BUFFER_POOL)
  con = lbug.Connection(db)
  try:
    con.execute("CHECKPOINT")
    shown: Any = con.execute("CALL SHOW_TABLES() RETURN name, type")
    tables = []
    while shown.has_next():
      tables.append(shown.get_next())
    counts = {}
    for name, kind in tables:
      if kind not in ("NODE", "REL"):
        continue
      match = f"(n:{name})" if kind == "NODE" else f"()-[n:{name}]->()"
      found: Any = con.execute(f"MATCH {match} RETURN count(n)")
      counts[name] = int(found.get_next()[0])
    return counts
  finally:
    con.close()
    db.close()


def differences(staged: dict[str, int], built: dict[str, int]) -> dict[str, list[int]]:
  """table -> [staged, built] where the graph does not hold what was staged."""
  return {
    table: [staged.get(table, 0), built.get(table, 0)]
    for table in sorted(staged.keys() | built.keys())
    if staged.get(table, 0) != built.get(table, 0)
  }


def _refuse(context: AssetExecutionContext, config: SECGraphBuildConfig) -> None:
  problem = ""
  if _run_tags(context).get("graph_build") != config.graph_id:
    problem = (
      "Launch this through its job (sec_graph_build): the run has no "
      f"graph_build={config.graph_id} tag, so it has neither the job's task "
      "size nor its place in the queue"
    )
  elif not config.trial and not config.replace_published:
    problem = (
      "Name where the graph goes: a trial, or replace_published to write over "
      "the file the replicas boot from"
    )
  elif config.trial and config.replace_published:
    problem = "A build is a trial or it replaces the published graph, not both"
  elif config.staging_trial and not config.trial:
    problem = (
      f"The staging file is trial '{config.staging_trial}', so the graph built "
      "from it is a trial too; name one"
    )
  if problem:
    raise Failure(description=problem, metadata={"graph_id": config.graph_id})


@asset(
  group_name="sec_pipeline",
  description="Build the SEC graph file on the orchestrator and publish it",
  kinds={"ladybug"},
  deps=["sec_staging_built"],
  metadata={
    "pipeline": "sec",
    "graph_id": "sec",
    "stage": "materialize",
    "mode": "off-instance",
  },
)
def sec_graph_built(
  context: AssetExecutionContext,
  config: SECGraphBuildConfig,
) -> MaterializeResult:
  """Materialize a staging file into a new graph file, in this task.

  The graph is always built whole, on an empty folder. A table that fails to
  load publishes nothing. A graph whose row counts differ from what was staged
  is published as a trial, to be looked at, and never over the file in use.
  """
  from robosystems.adapters.sec import XBRLDuckDBGraphProcessor
  from robosystems.graph_api.client.local_server import LocalGraphServer

  graph_id = config.graph_id
  if shares_the_staging_folder():
    context.log.info("In development the local Graph API holds the graph; skipping")
    return MaterializeResult(
      metadata={"graph_id": graph_id, "status": "skipped", "reason": "shared_folder"}
    )
  _refuse(context, config)

  staging = Path(env.DUCKDB_STAGING_PATH).resolve()
  graphs = Path(env.LBUG_DATABASE_PATH).resolve()
  staged_file = staging / f"{graph_id}.duckdb"
  server = LocalGraphServer(
    graphs=graphs, staging=staging, ladybug_memory_mb=config.ladybug_memory_mb
  )
  path = server.database_path(graph_id)
  if path.exists():
    raise Failure(
      description=f"A graph is already at {path}; a build starts on an empty folder",
      metadata={"graph_id": graph_id},
    )
  source = _destination(graph_id, config.staging_trial)
  s3 = _s3_client()
  free_gb = {"start": _free_gb(staged_file)}
  size = fetch_staging_file(s3, source["bucket"], source["s3_key"], staged_file)
  if size is None:
    raise Failure(
      description=f"No staging file at {source['s3_uri']}",
      metadata={"graph_id": graph_id},
    )
  free_gb["after_fetch"] = _free_gb(staged_file)
  context.log.info(
    f"Fetched {source['s3_uri']} ({size / (1024**3):.2f} GB); "
    f"free disk {free_gb['after_fetch']} GB"
  )
  standardized: dict[str, Any] = {}
  if config.standardize:
    with Usage(folder=staging) as reading:
      standardized = standardize(context, s3, staged_file)
    free_gb["after_standardizing"] = _free_gb(staged_file)
    context.log.info(
      f"Used while standardizing: {reading.summary()}; "
      f"free disk {free_gb['after_standardizing']} GB"
    )
  staged = staged_counts(staged_file)
  context.log.info(f"Staged: {len(staged)} tables, {sum(staged.values()):,} rows")

  processor = XBRLDuckDBGraphProcessor(graph_id=graph_id)
  stopped = False

  async def build():
    client = await server.start()
    try:
      return await processor.materialize_from_duckdb(
        progress_callback=context.log.info, graph_client=client
      )
    finally:
      await client.close()

  usage = Usage(folder=staging)
  try:
    with usage:
      result = asyncio.run(build())
  finally:
    stopped = server.stop()
    context.log.info(f"Used while loading: {usage.summary()}")
  if result.status != "success":
    failed = [table.get("table_name") for table in result.failed_tables or []]
    raise Failure(
      description=(
        f"Graph build {result.status}: {result.error or f'failed tables {failed}'}"
        f"\n{server.log_tail()}"
      ),
      metadata={"graph_id": graph_id, "status": result.status, "failed": str(failed)},
    )

  if not stopped:
    raise Failure(
      description=(
        "The graph server did not stop when asked, so the file is not known to "
        f"be whole; nothing is published\n{server.log_tail()}"
      ),
      metadata={"graph_id": graph_id},
    )
  built = close_and_count(path)
  if server.wal_path(graph_id).exists():
    raise Failure(
      description="The graph's log was not folded into the file; nothing is published",
      metadata={"graph_id": graph_id},
    )
  differ = differences(staged, built)
  free_gb["after_build"] = _free_gb(staged_file)
  context.log.info(
    f"Built {path.name}: {path.stat().st_size / (1024**3):.2f} GB, "
    f"{sum(built.values()):,} rows; tables that differ from staging: {differ or 'none'}"
  )
  if differ and not config.trial:
    raise Failure(
      description=f"The graph does not hold what was staged: {differ}",
      metadata={"graph_id": graph_id, "differences": differ},
    )

  destination = _graph_destination(graph_id, config.trial)
  published = publish_staging_file(
    s3,
    destination["bucket"],
    destination["s3_key"],
    path,
    "full",
    kind="replica",
  )
  context.log.info(f"Published {published['s3_uri']} ({published['file_size_gb']} GB)")
  return MaterializeResult(
    metadata={
      "graph_id": graph_id,
      "status": "success",
      "staging_source": source["s3_uri"],
      "trial": config.trial or "",
      "total_rows": str(sum(built.values())),
      "tables": len(built),
      "differences": differ,
      "standardized": standardized,
      "load_seconds": round(result.duration_ms / 1000),
      "free_disk_gb": free_gb,
      "usage": usage.summary(),
      **published,
    }
  )
