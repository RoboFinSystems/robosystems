"""Append-only bulk import into a subgraph's own tables.

A subgraph is written to directly (schema DDL plus Cypher), so the file
staging pipeline is refused on it: that pipeline rebuilds the database and
swaps it into place, which would discard those writes. This import adds rows
without a rebuild. Each uploaded Parquet file is staged, copied into the table
of the same name in incremental mode (only rows whose key is not there yet),
and the staging table is dropped.

A run holds the graph's materialization lock, so two imports never share a
staging table, and each file meets the limits the file pipeline enforces: the
per-file size and row caps and the instance's storage cap.
"""

import asyncio
import re
import time
import uuid
from typing import Any

from robosystems.config import env
from robosystems.config.constants import (
  MAX_COLUMNS_PER_FILE,
  MAX_FILE_SIZE_MB,
  MAX_FOOTER_MB,
  MAX_ROWS_PER_FILE,
  PRESIGNED_URL_EXPIRY_SECONDS,
)
from robosystems.logger import logger

PARQUET_CONTENT_TYPE = "application/x-parquet"
MAX_IMPORT_TABLES = 500
# One call starts no new table after this budget, then hands back what is
# left. The tool's timeout (timeout_coordinator) leaves room past it for the
# table in flight.
DEFAULT_BUDGET_SECONDS = 20.0
# The run's materialization lock. Released at the end of a run; a call cut
# off by its timeout leaves it to lapse, since the Graph API may still be
# copying, and a crashed process holds it no longer than this.
IMPORT_LOCK_TTL_SECONDS = 300

_TABLE_NAME = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,63}$")


class SubgraphImportError(ValueError):
  """The import request cannot be carried out as given."""


class SubgraphImportRefused(Exception):
  """The import cannot run now: writes paused, another import running, or
  storage that cannot be verified."""

  def __init__(self, code: str, message: str, retry_after_seconds: int | None = None):
    super().__init__(message)
    self.code = code
    self.retry_after_seconds = retry_after_seconds


def _check_table_names(tables: list[str]) -> list[str]:
  if not tables:
    raise SubgraphImportError("Name at least one table.")
  if len(tables) > MAX_IMPORT_TABLES:
    raise SubgraphImportError(
      f"At most {MAX_IMPORT_TABLES} tables in one import; split it into several."
    )
  seen: set[str] = set()
  for name in tables:
    if not isinstance(name, str) or not _TABLE_NAME.match(name):
      raise SubgraphImportError(
        f"Invalid table name {name!r}: letters, digits and underscores, "
        "starting with a letter."
      )
    if name in seen:
      raise SubgraphImportError(f"Table {name!r} is named twice.")
    seen.add(name)
  return tables


def _check_import_id(import_id: str) -> str:
  try:
    return str(uuid.UUID(str(import_id)))
  except ValueError:
    raise SubgraphImportError("import_id is not one this server issued.")


def import_key(user_id: str, graph_id: str, import_id: str, table_name: str) -> str:
  """Where one table's file sits in the user-data bucket."""
  return f"user-staging/{user_id}/{graph_id}/_imports/{import_id}/{table_name}.parquet"


def begin_import(
  *, graph_id: str, user_id: str, tables: list[str], existing_tables: set[str]
) -> dict[str, Any]:
  """Issue an import id and one presigned Parquet upload per table.
  ``existing_tables`` is the graph's table names; a name outside it is
  refused here, before anything is uploaded for it."""
  from robosystems.operations.uploads import presign_upload

  names = _check_table_names(tables)
  unknown = [name for name in names if name not in existing_tables]
  if unknown:
    raise SubgraphImportError(
      f"No table named {', '.join(unknown)} in this graph. Create it first "
      "with create-subgraph-node-table or create-subgraph-relationship-table."
    )
  import_id = str(uuid.uuid4())
  uploads = [
    {
      "table_name": name,
      "upload_url": presign_upload(
        import_key(user_id, graph_id, import_id, name),
        content_type=PARQUET_CONTENT_TYPE,
        size_bytes=None,
        expires_in=PRESIGNED_URL_EXPIRY_SECONDS,
      ),
    }
    for name in names
  ]
  return {
    "import_id": import_id,
    "content_type": PARQUET_CONTENT_TYPE,
    "expires_in": PRESIGNED_URL_EXPIRY_SECONDS,
    "max_file_mb": MAX_FILE_SIZE_MB,
    "max_columns_per_file": MAX_COLUMNS_PER_FILE,
    "max_footer_mb": MAX_FOOTER_MB,
    "uploads": uploads,
  }


async def start_import(
  *, graph_id: str, user_id: str, tables: list[str]
) -> dict[str, Any]:
  """begin_import against the graph's own table list, read from the graph."""
  from robosystems.graph_api.client.factory import GraphClientFactory

  _check_table_names(tables)
  client = await GraphClientFactory.create_client(
    graph_id=graph_id, operation_type="read"
  )
  # Unbound, get_schema reads `sec`; see _run_locked.
  client.graph_id = graph_id
  try:
    schema = await client.get_schema()
  finally:
    await client.close()
  return begin_import(
    graph_id=graph_id,
    user_id=user_id,
    tables=tables,
    existing_tables={str(table.get("name")) for table in schema},
  )


def _order_nodes_first(
  tables: list[str], schema: list[dict[str, Any]]
) -> tuple[list[str], list[str]]:
  """Requested tables with node tables ahead of relationship tables (a
  relationship row needs both its nodes), and the names the graph lacks."""
  kinds = {
    str(table.get("name")): str(table.get("type") or "").upper() for table in schema
  }
  missing = [name for name in tables if name not in kinds]
  known = [name for name in tables if name in kinds]
  return (
    [n for n in known if kinds[n] == "NODE"] + [n for n in known if kinds[n] != "NODE"]
  ), missing


def _refused(exc: Any, code: str, message: str) -> SubgraphImportRefused:
  retry = (getattr(exc, "headers", None) or {}).get("Retry-After")
  return SubgraphImportRefused(code, message, int(retry) if retry else None)


async def _open_import(graph_id: str) -> tuple[Any, int, str]:
  """Refuse during a write pause, take the graph's materialization lock, and
  measure the storage left under the instance's cap, in bytes. Returns the
  lock, that headroom and the graph's tier.

  The lock is taken before storage is measured, so two imports cannot both
  spend the same headroom. The caller releases it.
  """
  from fastapi import HTTPException

  from robosystems.db.platform import platform_session
  from robosystems.middleware.graph.ingestion_limits import IngestionLimitChecker
  from robosystems.middleware.graph.write_pause import refuse_while_writes_paused
  from robosystems.models.core.graph import Graph
  from robosystems.operations.graph.commands.materialize import (
    acquire_materialize_lock,
  )

  try:
    await refuse_while_writes_paused()
  except HTTPException as exc:
    raise _refused(
      exc, "writes_paused", "Graph writes are paused for maintenance; try later."
    ) from exc
  try:
    lock = await acquire_materialize_lock(graph_id, IMPORT_LOCK_TTL_SECONDS)
  except HTTPException as exc:
    if exc.status_code == 409:
      refusal = _refused(
        exc,
        "import_in_progress",
        "Another import or write into this graph is running, or a call cut "
        "off mid-copy still holds it; try again shortly.",
      )
      refusal.retry_after_seconds = refusal.retry_after_seconds or 60
      raise refusal from exc
    raise _refused(
      exc, "lock_unavailable", "The import cannot start now; retry shortly."
    ) from exc

  try:
    with platform_session() as db:
      graph = Graph.get_by_id(graph_id, db)
      if graph is None:
        raise SubgraphImportError(f"Graph {graph_id} not found.")
      scope = str(graph.parent_graph_id) if graph.parent_graph_id else graph_id
      tier = str(graph.graph_tier) or "ladybug-standard"
      storage = await IngestionLimitChecker.check_instance_storage(db, scope, tier)
    if storage.get("retryable"):
      raise SubgraphImportRefused(
        "storage_unverified",
        "Storage usage could not be verified; retry shortly.",
        30,
      )
    limit = storage["limit_gb"] * 1024**3
    used = (storage["enforced_storage_gb"] or 0) * 1024**3
    headroom = int(limit - used) if storage["allowed"] else 0
    return lock, max(headroom, 0), tier
  except BaseException:
    await _close_lock(lock)
    raise


async def _close_lock(lock: Any) -> None:
  try:
    await lock.release()
  finally:
    await lock.aclose()


def _file_facts(
  s3: Any, bucket: str, key: str, row_cap: int
) -> tuple[int, int | None, str | None]:
  """``(size_bytes, row_count, refusal)`` of an uploaded Parquet file, from
  its HEAD and footer; sync, run through `run_table_footer_read`. A file the
  count refuses (bytes that are not Parquet, a column name staging cannot
  take, a footer past what a table file may carry) comes back as a refusal
  for that table, not an error for the run. A file over the size limit is not
  read at all. Raises `DocumentReadBusyError` when the file could not be read
  just now."""
  from robosystems.operations.document_service import DocumentReadBusyError
  from robosystems.operations.graph.commands.ingest_file import (
    _InvalidColumnName,
    _measure_row_count,
    _NotParquet,
    _object_size,
    _OutsideLimits,
    _PayloadTooLarge,
    _ReadBusy,
  )

  size = _object_size(s3, bucket, key)
  if size <= 0:
    return size, 0, None
  if size > MAX_FILE_SIZE_MB * 1024 * 1024:
    return size, None, None
  try:
    rows = _measure_row_count(s3, bucket, key, size)
  except _OutsideLimits as exc:
    return size, None, str(exc)
  except _NotParquet as exc:
    return size, None, f"The file is not a Parquet file that can be read: {exc}."
  except _ReadBusy as exc:
    raise DocumentReadBusyError(str(exc)) from exc
  except _InvalidColumnName as exc:
    return (
      size,
      None,
      f"Column {exc.name!r} cannot be a table column: letters, digits and "
      "underscores, starting with a letter or underscore.",
    )
  except _PayloadTooLarge:
    return size, None, f"The file is larger than {MAX_FILE_SIZE_MB} MB."
  return size, rows, None


def _limit_refusal(
  size: int, rows: int | None, row_cap: int, headroom: int
) -> str | None:
  max_bytes = MAX_FILE_SIZE_MB * 1024 * 1024
  if size <= 0:
    return "The uploaded file is empty."
  if size > max_bytes:
    return (
      f"The file is {size / 1024**2:.1f} MB; one table's file is at most "
      f"{MAX_FILE_SIZE_MB} MB. Split it into several imports."
    )
  if rows is not None and rows > row_cap:
    return (
      f"The file has {rows:,} rows; one table's file is at most {row_cap:,}. "
      "Split it into several imports."
    )
  if size > headroom:
    return "Importing this file would take the graph's instance past its storage limit."
  return None


async def _drop_staging(client: Any, graph_id: str, table_name: str) -> None:
  """The staging table is scratch: left behind, the next import of this table
  would copy this file's rows again."""
  try:
    await client.delete_table(graph_id, table_name)
  except Exception as exc:
    logger.warning(f"Could not drop staging table {graph_id}.{table_name}: {exc}")


async def run_import(
  *,
  graph_id: str,
  user_id: str,
  import_id: str,
  tables: list[str],
  budget_seconds: float = DEFAULT_BUDGET_SECONDS,
) -> dict[str, Any]:
  """Copy each uploaded file into its table, node tables first.

  Returns one result per table handled and, under ``remaining``, the tables
  the time budget did not reach. The budget is checked between tables, so a
  table once started is finished: one large file can outrun it. Calling again with ``remaining`` continues;
  repeating a table is safe, since the copy skips rows already present.
  """
  from robosystems.config.graph_tier import GraphTierConfig
  from robosystems.graph_api.client.factory import GraphClientFactory
  from robosystems.middleware.operations import run_off_loop
  from robosystems.operations.aws.s3 import S3Client

  names = _check_table_names(tables)
  import_id = _check_import_id(import_id)
  bucket = env.USER_DATA_BUCKET
  s3 = S3Client()
  started = time.monotonic()

  lock, headroom, tier = await _open_import(graph_id)
  limits = GraphTierConfig.get_graph_limits(tier)
  # One file is one COPY here, so the per-copy cap binds as well as the
  # per-table one.
  row_cap = min(
    MAX_ROWS_PER_FILE,
    int(limits.get("max_single_table_rows", 2_500_000)),
    int(limits.get("max_rows_per_copy", 1_000_000)),
  )
  cut_off = False
  try:
    payload, cut_off = await _run_locked(
      graph_id=graph_id,
      user_id=user_id,
      import_id=import_id,
      names=names,
      bucket=bucket,
      s3=s3,
      started=started,
      budget_seconds=budget_seconds,
      headroom=headroom,
      row_cap=row_cap,
      client_factory=GraphClientFactory,
      run_off_loop=run_off_loop,
    )
    return payload
  except asyncio.CancelledError:
    cut_off = True
    raise
  finally:
    if cut_off:
      # Cancelled, or a copy got no answer: the Graph API may still be
      # copying, so let the lock lapse on its TTL rather than hand the table
      # to the next writer mid-copy.
      await lock.aclose()
    else:
      await _close_lock(lock)


async def _run_locked(
  *,
  graph_id: str,
  user_id: str,
  import_id: str,
  names: list[str],
  bucket: str,
  s3: Any,
  started: float,
  budget_seconds: float,
  headroom: int,
  row_cap: int,
  client_factory: Any,
  run_off_loop: Any,
) -> tuple[dict[str, Any], bool]:
  """The run under the lock. Also says whether a copy was left unsettled,
  in which case the lock must lapse rather than be released."""
  from robosystems.operations.document_service import (
    DocumentReadBusyError,
    run_table_footer_read,
  )

  unsettled = False
  client = await client_factory.create_client(graph_id=graph_id, operation_type="write")
  # The factory routes to the graph's writer but leaves the client unbound,
  # and get_schema reads the bound graph (falling back to `sec`).
  client.graph_id = graph_id
  results: list[dict[str, Any]] = []
  try:
    ordered, missing = _order_nodes_first(names, await client.get_schema())
    for name in missing:
      results.append(
        {
          "table_name": name,
          "status": "no_such_table",
          "message": "Create it first with create-subgraph-node-table or "
          "create-subgraph-relationship-table.",
        }
      )

    remaining: list[str] = []
    unread: list[str] = []
    for index, name in enumerate(ordered):
      if index and time.monotonic() - started > budget_seconds:
        remaining = ordered[index:]
        break

      key = import_key(user_id, graph_id, import_id, name)
      if not await run_off_loop(s3.object_exists, bucket, key):
        results.append(
          {
            "table_name": name,
            "status": "not_uploaded",
            "message": "No file was uploaded for this table.",
          }
        )
        continue

      try:
        size, rows, refusal = await run_table_footer_read(
          _file_facts, s3.s3_client, bucket, key, row_cap
        )
      except DocumentReadBusyError:
        # Nothing was found wrong with the file; it is left for the next call.
        unread.append(name)
        continue
      refusal = refusal or _limit_refusal(size, rows, row_cap, headroom)
      if refusal:
        results.append(
          {
            "table_name": name,
            "status": "failed",
            "stage": "limits",
            "message": refusal,
          }
        )
        continue

      staged = await client.create_table(
        graph_id=graph_id, table_name=name, s3_pattern=[f"s3://{bucket}/{key}"]
      )
      if staged.get("status") == "failed":
        logger.warning(f"Import staging failed for {graph_id}.{name}: {staged}")
        results.append(
          {
            "table_name": name,
            "status": "failed",
            "stage": "staging",
            "message": str(staged.get("error") or "The file could not be read."),
          }
        )
        await _drop_staging(client, graph_id, name)
        continue

      drop_staging = True
      try:
        copied = await client.materialize_table(
          graph_id=graph_id, table_name=name, incremental=True
        )
        headroom -= size
        imported: dict[str, Any] = {
          "table_name": name,
          "status": "imported",
          "rows_ingested": int(copied.get("rows_ingested", 0)),
        }
        nulled = copied.get("values_nulled") or {}
        if nulled:
          imported["values_nulled"] = nulled
          imported["warning"] = (
            f"{sum(nulled.values()):,} value(s) in {', '.join(sorted(nulled))} "
            "could not be read as the column's type and were stored as empty. "
            "Fix them in the file and set them with write-graph-cypher; "
            "importing the file again skips rows already present."
          )
        results.append(imported)
      except Exception as exc:
        if _copy_may_still_run(exc):
          # No answer: the copy may still be reading the staging table, so
          # it stays, the run stops here, and the lock is left to lapse.
          logger.warning(f"Import copy unsettled for {graph_id}.{name}: {exc}")
          drop_staging = False
          unsettled = True
          remaining = ordered[index:]
          results.append(
            {
              "table_name": name,
              "status": "failed",
              "stage": "copy",
              "message": (
                "The copy did not answer and may still be running. Call again "
                "with `remaining` after retry_after_seconds; rows already "
                "added are skipped."
              ),
            }
          )
          break
        logger.warning(f"Import copy failed for {graph_id}.{name}: {exc}")
        results.append(
          {
            "table_name": name,
            "status": "failed",
            "stage": "copy",
            "message": str(getattr(exc, "detail", None) or exc),
          }
        )
      finally:
        if drop_staging:
          await _drop_staging(client, graph_id, name)
  finally:
    await client.close()

  remaining = [name for name in ordered if name in unread or name in remaining]
  payload: dict[str, Any] = {
    "import_id": import_id,
    "tables": results,
    "rows_ingested": sum(r.get("rows_ingested", 0) for r in results),
    "remaining": remaining,
    "done": not remaining,
  }
  if unsettled:
    payload["retry_after_seconds"] = IMPORT_LOCK_TTL_SECONDS
  return payload, unsettled


def _copy_may_still_run(exc: BaseException) -> bool:
  """A copy that got no answer (a timeout, a dropped connection) may still be
  running on the Graph API; one it answered, even with an error, is over."""
  from robosystems.graph_api.client.exceptions import (
    GraphTimeoutError,
    GraphTransientError,
  )

  if isinstance(exc, GraphTimeoutError | asyncio.TimeoutError):
    return True
  return isinstance(exc, GraphTransientError) and exc.cause is not None
