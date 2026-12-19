"""Dagster jobs for LadybugDB version migration across the writer fleet.

Export (pre-deploy), import (post-deploy), cleanup (post-verify). Instances run
in parallel, each on its own local databases; shared replicas re-attach from S3
and are skipped.

Also the semantic-memory sync, which reads every writer's LanceDB memory
tables and copies them into the platform database.
"""

import asyncio
import time
from typing import Any

from dagster import Config, OpExecutionContext, job, op

from robosystems.config import env

DEFAULT_TASK_TIMEOUT = 7200


class MigrationExportConfig(Config):
  """Configuration for migration export job."""

  source_version: str
  target_version: str
  skip_instances: list[str] = []
  include_shared_master: bool = False


class MigrationImportConfig(Config):
  """Configuration for migration import job."""

  skip_instances: list[str] = []
  include_shared_master: bool = False
  cleanup: bool = False


class MigrationCleanupConfig(Config):
  """Configuration for migration cleanup job."""

  skip_instances: list[str] = []
  include_shared_master: bool = False


class SemanticMemorySyncConfig(Config):
  """Configuration for the semantic-memory sync job."""

  skip_instances: list[str] = []
  graph_ids: list[str] = []
  dry_run: bool = False


def _get_writer_instances(
  context: OpExecutionContext, include_shared_master: bool = False
) -> list[dict]:
  """Discover writer instances for migration.

  Shared masters are excluded by default: rebuilding from DuckDB staging is
  faster than export/import.
  """
  if env.is_single_node():
    # The client builds http://{private_ip}:8001 from inside the worker
    # container, where "localhost" is the worker; use GRAPH_API_URL's host.
    from urllib.parse import urlparse

    graph_api_host = urlparse(env.GRAPH_API_URL).hostname or "localhost"
    context.log.info(f"Dev mode: using graph_api host '{graph_api_host}'")
    return [
      {
        "instance_id": "local",
        "private_ip": graph_api_host,
        "node_type": "dev",
      }
    ]

  from robosystems.middleware.graph.allocation_manager import LadybugAllocationManager

  manager = LadybugAllocationManager(environment=env.STACK_ENVIRONMENT)

  # All instances, not just healthy: every instance holding data must migrate.
  all_items = []
  scan_params = {}
  while True:
    response = manager.instance_table.scan(**scan_params)
    all_items.extend(response.get("Items", []))
    last_key = response.get("LastEvaluatedKey")
    if not last_key:
      break
    scan_params["ExclusiveStartKey"] = last_key

  excluded_types = {"shared_replica"}
  if not include_shared_master:
    excluded_types.add("shared_master")

  writers = [inst for inst in all_items if inst.get("node_type") not in excluded_types]

  healthy = sum(1 for w in writers if w.get("status") == "healthy")
  unhealthy = len(writers) - healthy
  filtered = len(all_items) - len(writers)
  context.log.info(
    f"Discovered {len(writers)} instances for migration "
    f"({healthy} healthy, {unhealthy} unhealthy, "
    f"filtered {filtered} replicas/shared, "
    f"include_shared_master={include_shared_master})"
  )

  if unhealthy > 0:
    context.log.warning(
      f"{unhealthy} instance(s) are not healthy — migration will still be attempted"
    )

  return writers


async def _get_client(ip: str):
  """Get a graph client for a specific instance."""
  from robosystems.graph_api.client.factory import get_graph_client_for_instance

  return await get_graph_client_for_instance(ip)


async def _poll_task(
  client, task_id: str, poll_interval: int = 5, max_wait: int = DEFAULT_TASK_TIMEOUT
) -> dict:
  """Poll a task until completion or failure."""
  start = time.time()

  while True:
    task = await client.get_task_status(task_id)
    status = task.get("status")

    if status == "completed":
      return task
    elif status == "failed":
      raise RuntimeError(f"Task {task_id} failed: {task.get('error', 'unknown error')}")

    if time.time() - start > max_wait:
      raise RuntimeError(
        f"Task {task_id} timed out after {max_wait}s (status: {status})"
      )

    await asyncio.sleep(poll_interval)


async def _export_instance(
  instance_id: str,
  ip: str,
  source_version: str,
  target_version: str,
) -> dict[str, Any]:
  """Export a single instance. Returns result dict."""
  start = time.time()
  client = await _get_client(ip)

  export_response = await client.migration_export(
    source_version, target_version, env.USER_DATA_BUCKET
  )
  task_id = export_response["task_id"]

  task_result = await _poll_task(client, task_id)
  duration = time.time() - start
  result_data = task_result.get("result", {})

  return {
    "instance_id": instance_id,
    "status": "success",
    "duration_seconds": round(duration, 1),
    **result_data,
  }


async def _import_instance(
  instance_id: str, ip: str, cleanup: bool = False
) -> dict[str, Any]:
  """Import a single instance. Returns result dict."""
  client = await _get_client(ip)

  status = await client.migration_status()
  if not status.get("migration_pending"):
    # Still honor cleanup so a rerun removes leftover .pre-migration backups;
    # the endpoint no-ops when there is nothing to clean.
    result: dict[str, Any] = {
      "instance_id": instance_id,
      "status": "no_migration_pending",
    }
    if cleanup:
      result["cleanup"] = await client.migration_cleanup()
    return result

  start = time.time()
  import_response = await client.migration_import()
  task_id = import_response["task_id"]

  task_result = await _poll_task(client, task_id)
  duration = time.time() - start
  result_data = task_result.get("result", {})

  if cleanup:
    cleanup_result = await client.migration_cleanup()
    result_data["cleanup"] = cleanup_result

  return {
    "instance_id": instance_id,
    "status": "success",
    "duration_seconds": round(duration, 1),
    **result_data,
  }


async def _cleanup_instance(instance_id: str, ip: str) -> dict[str, Any]:
  """Delete .pre-migration backups on one instance.

  Idempotent: the endpoint refuses while a migration is in progress or
  migration.json exists, and no-ops when there is nothing to remove.
  """
  start = time.time()
  client = await _get_client(ip)

  cleanup_result = await client.migration_cleanup()
  duration = time.time() - start

  return {
    "instance_id": instance_id,
    "status": "success",
    "duration_seconds": round(duration, 1),
    "cleanup": cleanup_result,
  }


async def _run_parallel(coros: list, instance_ids: list[str]) -> list[dict[str, Any]]:
  """Run coroutines in parallel, collecting results and errors."""
  raw_results = await asyncio.gather(*coros, return_exceptions=True)

  results = []
  for instance_id, result in zip(instance_ids, raw_results, strict=True):
    if isinstance(result, Exception):
      results.append(
        {"instance_id": instance_id, "status": "failed", "error": str(result)}
      )
    else:
      results.append(result)

  return results


@op
def export_all_instances(
  context: OpExecutionContext, config: MigrationExportConfig
) -> dict:
  """Export every writer's databases to local Parquet (plus an S3 system backup)
  and a migration.json manifest, in parallel."""
  instances = _get_writer_instances(context, config.include_shared_master)

  active = []
  results = []
  for inst in instances:
    instance_id = inst.get("instance_id", "unknown")
    if instance_id in config.skip_instances:
      context.log.info(f"Skipping instance {instance_id}")
      results.append({"instance_id": instance_id, "status": "skipped"})
    else:
      active.append(inst)

  if active:
    context.log.info(
      f"Exporting {len(active)} instances in parallel "
      f"({config.source_version} -> {config.target_version})"
    )

    coros = [
      _export_instance(
        inst.get("instance_id", "unknown"),
        inst.get("private_ip", "localhost"),
        config.source_version,
        config.target_version,
      )
      for inst in active
    ]
    instance_ids = [inst.get("instance_id", "unknown") for inst in active]

    parallel_results = asyncio.run(_run_parallel(coros, instance_ids))
    results.extend(parallel_results)

  for r in results:
    if r["status"] == "success":
      context.log.info(
        f"  {r['instance_id']}: exported "
        f"{r.get('databases_exported', '?')} databases in {r.get('duration_seconds', '?')}s"
      )
    elif r["status"] == "failed":
      context.log.error(f"  {r['instance_id']}: {r.get('error', 'unknown error')}")

  succeeded = sum(1 for r in results if r["status"] == "success")
  failed = sum(1 for r in results if r["status"] == "failed")
  skipped = sum(1 for r in results if r["status"] == "skipped")

  context.log.info(
    f"Export complete: {succeeded} succeeded, {failed} failed, {skipped} skipped"
  )

  if failed > 0:
    errors = [r["error"] for r in results if r["status"] == "failed"]
    raise RuntimeError(f"Export failed on {failed} instance(s): {'; '.join(errors)}")

  return {
    "source_version": config.source_version,
    "target_version": config.target_version,
    "instances": results,
    "summary": {"succeeded": succeeded, "failed": failed, "skipped": skipped},
  }


@op
def import_all_instances(
  context: OpExecutionContext, config: MigrationImportConfig
) -> dict:
  """Import each writer's Parquet exports into fresh databases, in parallel.

  Instances verify node counts against the manifest; those with no pending
  migration are skipped.
  """
  instances = _get_writer_instances(context, config.include_shared_master)

  active = []
  results = []
  for inst in instances:
    instance_id = inst.get("instance_id", "unknown")
    if instance_id in config.skip_instances:
      context.log.info(f"Skipping instance {instance_id}")
      results.append({"instance_id": instance_id, "status": "skipped"})
    else:
      active.append(inst)

  if active:
    context.log.info(f"Importing {len(active)} instances in parallel")

    coros = [
      _import_instance(
        inst.get("instance_id", "unknown"),
        inst.get("private_ip", "localhost"),
        cleanup=config.cleanup,
      )
      for inst in active
    ]
    instance_ids = [inst.get("instance_id", "unknown") for inst in active]

    parallel_results = asyncio.run(_run_parallel(coros, instance_ids))
    results.extend(parallel_results)

  for r in results:
    if r["status"] == "success":
      context.log.info(
        f"  {r['instance_id']}: imported "
        f"{r.get('databases_imported', '?')} databases in {r.get('duration_seconds', '?')}s"
      )
    elif r["status"] == "failed":
      context.log.error(f"  {r['instance_id']}: {r.get('error', 'unknown error')}")
    elif r["status"] == "no_migration_pending":
      context.log.info(f"  {r['instance_id']}: no migration pending")

  succeeded = sum(1 for r in results if r["status"] == "success")
  failed = sum(1 for r in results if r["status"] == "failed")
  skipped = sum(
    1 for r in results if r["status"] in ("skipped", "no_migration_pending")
  )

  context.log.info(
    f"Import complete: {succeeded} succeeded, {failed} failed, {skipped} skipped"
  )

  if failed > 0:
    errors = [r["error"] for r in results if r["status"] == "failed"]
    raise RuntimeError(f"Import failed on {failed} instance(s): {'; '.join(errors)}")

  return {
    "instances": results,
    "summary": {"succeeded": succeeded, "failed": failed, "skipped": skipped},
  }


@op
def cleanup_all_instances(
  context: OpExecutionContext, config: MigrationCleanupConfig
) -> dict:
  """Delete .pre-migration rollback backups fleet-wide, after a verified migration.

  A shared master (include_shared_master=true) must be awake for its volume to
  be attached.
  """
  instances = _get_writer_instances(context, config.include_shared_master)

  active = []
  results = []
  for inst in instances:
    instance_id = inst.get("instance_id", "unknown")
    if instance_id in config.skip_instances:
      context.log.info(f"Skipping instance {instance_id}")
      results.append({"instance_id": instance_id, "status": "skipped"})
    else:
      active.append(inst)

  if active:
    context.log.info(f"Cleaning up {len(active)} instances in parallel")

    coros = [
      _cleanup_instance(
        inst.get("instance_id", "unknown"),
        inst.get("private_ip", "localhost"),
      )
      for inst in active
    ]
    instance_ids = [inst.get("instance_id", "unknown") for inst in active]

    parallel_results = asyncio.run(_run_parallel(coros, instance_ids))
    results.extend(parallel_results)

  for r in results:
    if r["status"] == "success":
      context.log.info(
        f"  {r['instance_id']}: cleanup {r.get('cleanup', {})} "
        f"in {r.get('duration_seconds', '?')}s"
      )
    elif r["status"] == "failed":
      context.log.error(f"  {r['instance_id']}: {r.get('error', 'unknown error')}")

  succeeded = sum(1 for r in results if r["status"] == "success")
  failed = sum(1 for r in results if r["status"] == "failed")
  skipped = sum(1 for r in results if r["status"] == "skipped")

  context.log.info(
    f"Cleanup complete: {succeeded} succeeded, {failed} failed, {skipped} skipped"
  )

  if failed > 0:
    errors = [r["error"] for r in results if r["status"] == "failed"]
    raise RuntimeError(f"Cleanup failed on {failed} instance(s): {'; '.join(errors)}")

  return {
    "instances": results,
    "summary": {"succeeded": succeeded, "failed": failed, "skipped": skipped},
  }


@job(tags={"dagster/priority": "1"})
def ladybug_migration_export_job():
  """Export all databases on writer instances for version migration.

  Run BEFORE deploying the new LadybugDB version.
  """
  export_all_instances()


@job(tags={"dagster/priority": "1"})
def ladybug_migration_import_job():
  """Import exported databases on writer instances after version upgrade.

  Run AFTER deploying the new LadybugDB version.
  """
  import_all_instances()


@job(tags={"dagster/priority": "1"})
def ladybug_migration_cleanup_job():
  """Delete .pre-migration rollback backups on writer instances.

  Run after a migration is verified good. Idempotent. The import job's cleanup
  only reaches instances that still had a pending migration.
  """
  cleanup_all_instances()


MEMORY_EXPORT_PAGE = 500


async def _read_instance_memory(
  instance_id: str, ip: str, graph_ids: list[str], counts_only: bool
) -> dict[str, Any]:
  """List one instance's graphs with memory; unless counts_only, read every
  row of each (vectors included)."""
  client = await _get_client(ip)
  graphs = []
  for listed in await client.migration_memory_graphs():
    graph_id = listed["graph_id"]
    if graph_ids and graph_id not in graph_ids:
      continue
    graph: dict[str, Any] = {"graph_id": graph_id, "lancedb_rows": listed["rows"]}
    if not counts_only:
      # Paged by id: the store is live, and a memory forgotten or added
      # between two pages must not make the read skip a row that is still
      # there, since the sync deletes from Postgres whatever it was not given.
      rows: list[dict[str, Any]] = []
      after: str | None = None
      while True:
        page = await client.migration_memory_rows(
          graph_id, after=after, limit=MEMORY_EXPORT_PAGE
        )
        rows.extend(page["rows"])
        if len(page["rows"]) < MEMORY_EXPORT_PAGE:
          break
        after = page["rows"][-1]["id"]
      graph["rows"] = rows
    graphs.append(graph)
  return {"instance_id": instance_id, "status": "success", "graphs": graphs}


@op
def sync_semantic_memory(
  context: OpExecutionContext, config: SemanticMemorySyncConfig
) -> dict:
  """Copy every writer's LanceDB memory rows into ``semantic_memories``.

  A full sync per graph: upsert on id, delete what LanceDB no longer has,
  compare counts. Idempotent. LanceDB is only read. Fails when an instance
  cannot be read or a graph's counts differ afterwards; a dry run reports
  counts and writes nothing.
  """
  from robosystems.database import session as db_session_factory
  from robosystems.operations.memory.migration import (
    DIFFERS,
    MISMATCH,
    GraphMemorySync,
    compare_graph_memories,
    postgres_counts,
    remove_departed_graph_memories,
    sync_graph_memories,
  )

  instances = _get_writer_instances(context)
  active = [
    inst
    for inst in instances
    if inst.get("instance_id", "unknown") not in config.skip_instances
  ]
  skipped = len(instances) - len(active)
  instance_ids = [inst.get("instance_id", "unknown") for inst in active]
  coros = [
    _read_instance_memory(
      inst.get("instance_id", "unknown"),
      inst.get("private_ip", "localhost"),
      config.graph_ids,
      config.dry_run,
    )
    for inst in active
  ]
  reads = asyncio.run(_run_parallel(coros, instance_ids)) if coros else []
  failed_instances = [r for r in reads if r["status"] == "failed"]
  for r in failed_instances:
    context.log.error(f"  {r['instance_id']}: {r.get('error', 'unknown error')}")

  graphs: list[GraphMemorySync] = []
  db = db_session_factory()
  try:
    for read in reads:
      for graph in read.get("graphs", []):
        if config.dry_run:
          result = compare_graph_memories(db, graph["graph_id"], graph["lancedb_rows"])
        else:
          result = sync_graph_memories(db, graph["graph_id"], graph["rows"])
        graphs.append(result)

    # Rows in Postgres for a graph no writer lists: only a whole-fleet read
    # can say so.
    if not config.graph_ids and not skipped and not failed_instances:
      seen = {g.graph_id for g in graphs}
      for graph_id, count in sorted(postgres_counts(db).items()):
        if graph_id not in seen:
          # A deprovisioned graph's rows are removed; a live graph with rows
          # and no memory table anywhere is a difference to report.
          departed = remove_departed_graph_memories(
            db, graph_id, dry_run=config.dry_run
          )
          graphs.append(
            departed
            or GraphMemorySync(
              graph_id=graph_id,
              lancedb_rows=0,
              postgres_rows=count,
              status=DIFFERS if config.dry_run else MISMATCH,
              detail="rows in Postgres, no memory table on any writer",
            )
          )
  finally:
    db_session_factory.remove()

  label = "semantic-memory dry run" if config.dry_run else "semantic-memory sync"
  for g in graphs:
    context.log.info(
      f"{label}: {g.graph_id} lancedb={g.lancedb_rows} postgres={g.postgres_rows} "
      f"copied={g.copied} deleted={g.deleted} {g.status}"
      + (f" ({g.detail})" if g.detail else "")
    )
  mismatched = [g.graph_id for g in graphs if g.status == MISMATCH]
  context.log.info(
    f"{label}: {len(graphs)} graph(s), "
    f"{sum(g.lancedb_rows for g in graphs)} row(s) in LanceDB, "
    f"{len(mismatched)} mismatched, {len(failed_instances)} instance(s) unread, "
    f"{skipped} skipped"
  )

  if failed_instances:
    errors = [r.get("error", "unknown error") for r in failed_instances]
    raise RuntimeError(
      f"Memory read failed on {len(failed_instances)} instance(s): {'; '.join(errors)}"
    )
  if mismatched:
    raise RuntimeError(f"Counts differ after the sync for: {', '.join(mismatched)}")

  return {
    "dry_run": config.dry_run,
    "graphs": [g.as_dict() for g in graphs],
    "summary": {
      "graphs": len(graphs),
      "instances_read": len(reads),
      "instances_skipped": skipped,
    },
  }


@job(tags={"dagster/priority": "1"})
def semantic_memory_migration_job():
  """Sync semantic memory from each writer's LanceDB into the platform database.

  LanceDB stays the live store; run as often as wanted. The last run before
  the release that reads Postgres is made with memory paused.
  """
  sync_semantic_memory()
