"""Mark an uploaded file as present and stage it into DuckDB.

Backs the ``ingest-file`` content operation. Small files stage inline; larger
ones are dispatched and the result carries an ``operation_id`` to follow.
"""

from __future__ import annotations

import io
import re
import uuid
from typing import Any

from fastapi import BackgroundTasks, HTTPException, status
from sqlalchemy.orm import Session

from robosystems.config import env
from robosystems.config.constants import (
  MAX_COLUMNS_PER_FILE,
  MAX_FILE_SIZE_MB,
  MAX_FOOTER_ENTRIES,
  MAX_FOOTER_MB,
  MAX_ROWS_PER_FILE,
  SMALL_FILE_STAGING_THRESHOLD_MB,
  SUPPORTED_UPLOAD_FORMATS,
)
from robosystems.config.graph_tier import GraphTierConfig
from robosystems.logger import logger
from robosystems.middleware.operations import run_off_loop
from robosystems.models.api.graphs.tables import FileUploadStatus
from robosystems.models.core import Graph, GraphFile, GraphTable, User
from robosystems.operations.aws.s3 import S3Client
from robosystems.operations.document_service import (
  DocumentFileError,
  DocumentReadBusyError,
  DocumentReadLimitError,
  read_table_footer,
  run_table_footer_read,
)
from robosystems.operations.graph.commands.materialize import acquire_materialize_lock

__all__ = ["ingest_file_cmd"]

# Parquet ends with a 4-byte footer length and the "PAR1" magic. Like pyarrow,
# read the last 64 KiB first and go back only for a bigger footer.
_PARQUET_TRAILER_BYTES = 8
_PARQUET_TAIL_READ_BYTES = 64 * 1024
# A footer is about 150 bytes for each column of each row group; a file under
# the size cap and within the column limit carries far less than this.
_PARQUET_MAX_FOOTER_BYTES = MAX_FOOTER_MB * 1024 * 1024
_STREAM_BUFFER_BYTES = 1024 * 1024


class _PayloadTooLarge(Exception):
  """The object yielded more bytes than the size gate admitted."""


class _OutsideLimits(Exception):
  """The file's footer declares more than a table file may carry, or could
  not be read within the bounds a read is held to. The message is for the
  caller."""


class _NotParquet(ValueError):
  """The object cannot be read as a Parquet file, the one format staging
  reads."""


class _ReadBusy(Exception):
  """The file could not be read just now, for no fault of its own; the
  caller may retry."""


# Column names become staging SQL identifiers. The graph API enforces the same
# class; checking here gives the tenant a 400 instead of a logged warning.
_COLUMN_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")


class _InvalidColumnName(Exception):
  """The file declares a column whose name cannot be a staging identifier."""

  def __init__(self, name: object):
    self.name = name
    super().__init__(repr(name)[:80])


def _validate_column_names(names: list[str]) -> None:
  for name in names:
    if not isinstance(name, str) or not _COLUMN_NAME.match(name):
      raise _InvalidColumnName(name)


class _BoundedS3Body(io.RawIOBase):
  """Raw stream over an S3 body that stops once ``limit`` bytes have been read.

  The size gate ran against HEAD; the presigned PUT stays valid for an hour, so
  the object can be replaced by a larger one between HEAD and GET. Bounding the
  read here — rather than trusting ContentLength — is what keeps a swap from
  turning the count into an unbounded read.
  """

  def __init__(self, body: Any, limit: int) -> None:
    super().__init__()
    self._body = body
    self._limit = limit
    self._consumed = 0

  def readable(self) -> bool:
    return True

  def readinto(self, buffer: Any) -> int:
    chunk = self._body.read(len(buffer))
    self._consumed += len(chunk)
    if self._consumed > self._limit:
      raise _PayloadTooLarge(f"object exceeded {self._limit:,} bytes while being read")
    buffer[: len(chunk)] = chunk
    return len(chunk)


def _object_size(s3: Any, bucket: str, key: str) -> int:
  return int(s3.head_object(Bucket=bucket, Key=key)["ContentLength"])


def _read_range(s3: Any, bucket: str, key: str, start: int, end: int) -> bytes:
  response = s3.get_object(Bucket=bucket, Key=key, Range=f"bytes={start}-{end}")
  return response["Body"].read()


def _parquet_row_count(
  s3: Any, bucket: str, key: str, file_size: int, byte_limit: int
) -> int:
  """Row count from the parquet footer alone — no row group is ever decoded.

  Reading the whole object and decoding it (``pq.read_table``) is what made a
  100 MB snappy file a multi-GB allocation; the footer carries ``num_rows``
  and is all a count needs. Only the footer's bytes are fetched here. They
  are parsed by the stored-file reader in its own process, within its bounds
  and the footer limits. Sync: its callers run it through
  `run_table_footer_read`.

  Raises `_NotParquet` for an object with no readable footer and
  `_OutsideLimits` for a footer past a limit, before or instead of parsing it.
  """
  from botocore.exceptions import FlexibleChecksumError

  try:
    tail_len = min(file_size, _PARQUET_TAIL_READ_BYTES)
    tail = _read_range(s3, bucket, key, file_size - tail_len, file_size - 1)
  except FlexibleChecksumError:
    # An S3 stand-in may return the whole object's checksum on a ranged GET,
    # which botocore rejects. Fall back to one bounded full read.
    tail = io.BufferedReader(
      _BoundedS3Body(s3.get_object(Bucket=bucket, Key=key)["Body"], byte_limit),
      _STREAM_BUFFER_BYTES,
    ).read()
    file_size = len(tail)
  if len(tail) < _PARQUET_TRAILER_BYTES or tail[-4:] != b"PAR1":
    raise _NotParquet("it does not end as a Parquet file does")
  footer_len = int.from_bytes(tail[-8:-4], "little")
  footer_span = footer_len + _PARQUET_TRAILER_BYTES
  if footer_span > file_size:
    raise _NotParquet("its footer is longer than the file")
  if footer_len > _PARQUET_MAX_FOOTER_BYTES:
    raise _OutsideLimits(
      f"The file's footer is {footer_len / 1024**2:.1f} MB; a table file's "
      f"footer is at most {MAX_FOOTER_MB} MB. Write the file with fewer columns "
      "or larger row groups."
    )
  if footer_span > len(tail):
    tail = _read_range(s3, bucket, key, file_size - footer_span, file_size - 1)
  try:
    footer = read_table_footer(
      tail[-footer_span:],
      max_columns=MAX_COLUMNS_PER_FILE,
      max_entries=MAX_FOOTER_ENTRIES,
    )
  except DocumentReadLimitError as exc:
    raise _OutsideLimits(str(exc)) from exc
  except DocumentReadBusyError as exc:
    raise _ReadBusy(str(exc)) from exc
  except DocumentFileError as exc:
    raise _NotParquet("its footer cannot be read") from exc
  _validate_column_names(footer.columns)
  return footer.rows


def _measure_row_count(s3: Any, bucket: str, key: str, file_size: int) -> int:
  """The object's row count, read from its footer; sync, run through
  `run_table_footer_read`.

  A file is counted or it is refused: `_NotParquet` for bytes that are not a
  Parquet file, `_OutsideLimits` for a footer past a limit, `_InvalidColumnName`
  for a column staging cannot take, `_PayloadTooLarge` for a body that outgrew
  the size gate mid-read. `_ReadBusy` means the read could not be made, by the
  reader or by storage, and says nothing of the file.
  """
  byte_limit = MAX_FILE_SIZE_MB * 1024 * 1024
  try:
    return _parquet_row_count(s3, bucket, key, file_size, byte_limit)
  except _PayloadTooLarge, _InvalidColumnName, _OutsideLimits, _NotParquet, _ReadBusy:
    raise
  except Exception as e:
    logger.warning(f"Could not read {key} to count its rows: {e}")
    raise _ReadBusy("The file could not be read from storage just now.") from e


async def _launch_graph_write(
  job_name: str, run_config: dict, graph_id: str, current_user: User, lock: Any
) -> str:
  """Run a Dagster job that writes into the graph, under the graph's lock.

  The worker frees the lock only once Dagster reports the run stopped, and
  the ``materialize_db`` tag queues the run behind any other graph writer.
  """
  from robosystems.worker.client import enqueue_task

  response = await enqueue_task(
    task_type="dagster_job_monitor",
    graph_id=graph_id,
    user_id=str(current_user.id),
    params={
      "job_name": job_name,
      "run_config": run_config,
      "tags": {"materialize_db": graph_id},
      "materialization_lock_token": lock.token,
    },
  )
  return response["operation_id"]


async def ingest_file_cmd(
  graph_id: str,
  file_id: str,
  ingest_to_graph: bool,
  current_user: User,
  db: Session,
  background_tasks: BackgroundTasks,
) -> dict:
  """Mark the file uploaded and trigger DuckDB staging (direct or Dagster)."""
  if ingest_to_graph:
    from robosystems.middleware.graph.write_pause import refuse_while_writes_paused

    await refuse_while_writes_paused()

  graph_file = GraphFile.get_by_id(file_id, db)
  if not graph_file or graph_file.graph_id != graph_id:
    raise HTTPException(
      status_code=status.HTTP_404_NOT_FOUND, detail=f"File {file_id} not found"
    )

  # Rows created before the accepted formats narrowed can still be pending.
  if graph_file.file_format not in SUPPORTED_UPLOAD_FORMATS:
    raise HTTPException(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail=(
        f"Unsupported file format: {graph_file.file_format}. "
        f"Allowed: {', '.join(SUPPORTED_UPLOAD_FORMATS)}"
      ),
    )

  # boto3 clients are safe to share across threads; the S3 calls below run in
  # worker threads (the size through ``run_off_loop``, the footer read in the
  # footer reads' own pool), so a slow read never stalls the single-worker
  # API loop for every other tenant.
  s3_client = S3Client()
  bucket = env.USER_DATA_BUCKET

  try:
    actual_file_size = await run_off_loop(
      _object_size, s3_client.s3_client, bucket, graph_file.s3_key
    )
  except Exception as e:
    logger.error(f"Failed to get file size from S3: {e}")
    raise HTTPException(
      status_code=status.HTTP_404_NOT_FOUND,
      detail=f"File not found in S3: {graph_file.s3_key}",
    )

  if actual_file_size <= 0:
    raise HTTPException(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail="File is empty",
    )

  max_file_size_bytes = MAX_FILE_SIZE_MB * 1024 * 1024
  if actual_file_size > max_file_size_bytes:
    raise HTTPException(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail=f"File size {actual_file_size / (1024 * 1024):.2f} MB exceeds maximum of {MAX_FILE_SIZE_MB} MB",
    )

  graph = Graph.get_by_id(graph_id, db)
  if graph is None:
    # Fail closed: an unresolvable graph must not skip the storage cap.
    raise HTTPException(
      status_code=status.HTTP_404_NOT_FOUND,
      detail=f"Graph {graph_id} not found",
    )

  # Gate on the measured instance footprint (a subgraph shares its parent's),
  # not the staging-row sum, which runs far under the bytes on disk.
  from robosystems.middleware.graph.ingestion_limits import IngestionLimitChecker

  scope_graph_id = str(graph.parent_graph_id) if graph.parent_graph_id else graph_id
  graph_tier = str(graph.graph_tier) or "ladybug-standard"
  storage_check = await IngestionLimitChecker.check_instance_storage(
    db, scope_graph_id, graph_tier
  )

  if storage_check.get("retryable"):
    raise HTTPException(
      status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
      detail="Storage usage could not be verified; retry shortly",
      headers={"Retry-After": "30"},
    )

  storage_limit_bytes = storage_check["limit_gb"] * 1024**3
  # The enforced figure excludes blue-green `-wip`/`-prev` artifacts, so an
  # in-flight rebuild doesn't reject uploads.
  current_storage_bytes = (storage_check["enforced_storage_gb"] or 0) * 1024**3
  if (
    not storage_check["allowed"]
    or current_storage_bytes + actual_file_size > storage_limit_bytes
  ):
    raise HTTPException(
      status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
      detail=f"Storage limit exceeded. Current: {current_storage_bytes / (1024**3):.2f} GB, "
      f"Limit: {storage_check['limit_gb']} GB, "
      f"Attempted upload: {actual_file_size / (1024**3):.2f} GB",
    )

  # A file above the tier's per-table cap could never materialize, so refuse
  # it now. The fallback is ladybug-standard's cap, as in IngestionLimitChecker.
  tier_row_cap = GraphTierConfig.get_graph_limits(graph_tier).get(
    "max_single_table_rows", 2_500_000
  )
  row_cap = min(MAX_ROWS_PER_FILE, int(tier_row_cap))
  try:
    actual_row_count = await run_table_footer_read(
      _measure_row_count,
      s3_client.s3_client,
      bucket,
      graph_file.s3_key,
      actual_file_size,
    )
  except _PayloadTooLarge:
    raise HTTPException(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail=f"File exceeds maximum of {MAX_FILE_SIZE_MB} MB",
    )
  except _NotParquet as e:
    raise HTTPException(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail=f"{graph_file.file_name} is not a Parquet file that can be read: {e}.",
    )
  except _OutsideLimits as e:
    raise HTTPException(
      status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
      detail=f"{graph_file.file_name} is outside the limits for a table file. {e}",
    )
  except _ReadBusy, DocumentReadBusyError:
    raise HTTPException(
      status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
      detail="The file could not be read just now; retry shortly",
      headers={"Retry-After": "5"},
    )
  except _InvalidColumnName as e:
    raise HTTPException(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail=(
        f"Invalid column name {e} in {graph_file.file_name}. Column names must "
        "start with a letter or underscore and contain only letters, digits "
        "and underscores (max 128 characters)."
      ),
    )

  if actual_row_count > row_cap:
    raise HTTPException(
      status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
      detail=(
        f"File has {actual_row_count:,} rows, exceeding the per-file limit of "
        f"{row_cap:,} rows for tier {graph_tier}"
      ),
    )
  logger.info(f"Row count for {graph_file.file_name}: {actual_row_count}")

  # Every write into the graph database holds the graph's materialize lock,
  # taken before any state changes so a refusal leaves the upload untouched.
  lock = await acquire_materialize_lock(graph_id) if ingest_to_graph else None
  handed_off = False
  try:
    graph_file.file_size_bytes = actual_file_size
    graph_file.row_count = actual_row_count
    graph_file.upload_status = FileUploadStatus.UPLOADED.value
    db.commit()
    db.refresh(graph_file)

    table = (
      db.query(GraphTable)
      .filter(GraphTable.id == graph_file.table_id)
      .with_for_update()
      .first()
    )
    if table:
      all_files = GraphFile.get_all_for_table(table.id, db)
      uploaded_files = [
        f for f in all_files if f.upload_status == FileUploadStatus.UPLOADED.value
      ]

      new_file_count = len(uploaded_files)

      table.update_stats(
        session=db,
        file_count=new_file_count,
        total_size_bytes=sum(f.file_size_bytes for f in uploaded_files),
        row_count=sum(f.row_count for f in uploaded_files if f.row_count is not None),
      )

      if new_file_count > 0:
        # Small files stage inline; large ones go to a Dagster job.
        small_file_threshold_bytes = SMALL_FILE_STAGING_THRESHOLD_MB * 1024 * 1024

        if actual_file_size < small_file_threshold_bytes:
          from robosystems.operations.graph.engine.direct_staging import (
            stage_file_directly,
          )

          logger.info(
            f"Small file detected ({actual_file_size / (1024 * 1024):.2f} MB < {SMALL_FILE_STAGING_THRESHOLD_MB} MB). "
            f"Using direct staging for file {file_id}"
          )

          try:
            staging_result = await stage_file_directly(
              db=db,
              file_id=file_id,
              graph_id=graph_id,
              table_id=str(table.id),
              s3_key=graph_file.s3_key,
              file_size_bytes=actual_file_size,
              row_count=actual_row_count,
            )

            if staging_result.get("status") == "success":
              graph_file.duckdb_status = "staged"
              db.commit()
              db.refresh(graph_file)

              logger.info(
                f"Direct staging completed for file {file_id} in {staging_result.get('duration_ms', 0):.2f}ms"
              )

              if ingest_to_graph and lock is not None:
                from robosystems.middleware.sse import build_graph_job_config

                run_config = build_graph_job_config(
                  "materialize_file_job",
                  file_id=file_id,
                  graph_id=graph_id,
                  table_name=table.table_name,
                )
                operation_id = await _launch_graph_write(
                  "materialize_file_job", run_config, graph_id, current_user, lock
                )
                handed_off = True

                graph_file.operation_id = operation_id
                db.commit()
                db.refresh(graph_file)

                logger.info(
                  f"Direct staging done, graph ingestion job started for file {file_id}. "
                  f"Monitor at /v1/operations/{operation_id}/stream"
                )
            else:
              logger.warning(
                f"Direct staging failed for file {file_id}: {staging_result.get('message')}. "
                f"File will be staged on next upload or query attempt."
              )

          except Exception as e:
            logger.warning(
              f"Direct staging error for file {file_id}: {e}. "
              f"File will be staged on next upload or query attempt."
            )

        else:
          from robosystems.middleware.sse import (
            build_graph_job_config,
            run_and_monitor_dagster_job,
          )
          from robosystems.middleware.sse.event_storage import get_event_storage

          operation_id = str(uuid.uuid4())

          logger.info(
            f"Large file detected ({actual_file_size / (1024 * 1024):.2f} MB >= {SMALL_FILE_STAGING_THRESHOLD_MB} MB). "
            f"Using Dagster job for file {file_id}"
          )

          try:
            run_config = build_graph_job_config(
              "stage_file_job",
              file_id=file_id,
              graph_id=graph_id,
              table_id=str(table.id),
              ingest_to_graph=ingest_to_graph,
            )

            if ingest_to_graph and lock is not None:
              operation_id = await _launch_graph_write(
                "stage_file_job", run_config, graph_id, current_user, lock
              )
              handed_off = True
            else:
              event_storage = get_event_storage()
              await event_storage.create_operation(
                operation_type="duckdb_staging",
                user_id=str(current_user.id),
                graph_id=graph_id,
                operation_id=operation_id,
              )
              background_tasks.add_task(
                run_and_monitor_dagster_job,
                job_name="stage_file_job",
                operation_id=operation_id,
                run_config=run_config,
              )

            graph_file.operation_id = operation_id

            db.commit()
            db.refresh(graph_file)

            if ingest_to_graph:
              logger.info(
                f"v2 Incremental Ingestion: Dagster staging job started for file {file_id} "
                f"with auto-ingest to graph enabled. Monitor at /v1/operations/{operation_id}/stream"
              )
            else:
              logger.info(
                f"v2 Incremental Ingestion: Dagster staging job started for file {file_id}. "
                f"Monitor at /v1/operations/{operation_id}/stream"
              )

          except Exception as e:
            logger.warning(
              f"Failed to start Dagster staging job for file {file_id}: {e}. "
              f"File will be staged on next upload or query attempt."
            )

  finally:
    if lock is not None:
      if not handed_off:
        await lock.release()
      await lock.aclose()

  logger.info(
    f"File {file_id} marked as uploaded: {graph_file.file_size_bytes or 0:,} bytes, {graph_file.row_count or 0:,} rows"
  )

  response = {
    "status": "success",
    "file_id": file_id,
    "upload_status": "uploaded",
    "file_size_bytes": graph_file.file_size_bytes,
    "row_count": graph_file.row_count,
    "message": "File validated and ready for ingestion",
  }

  if graph_file.duckdb_status == "staged":
    response["duckdb_status"] = "staged"
    response["staged"] = True

    if graph_file.operation_id:
      response["operation_id"] = graph_file.operation_id
      response["monitor_url"] = f"/v1/operations/{graph_file.operation_id}/stream"
      response["message"] = (
        f"File staged to DuckDB. Graph ingestion in progress. "
        f"Monitor at {response['monitor_url']}"
      )
      response["ingest_to_graph"] = True
    else:
      response["message"] = "File validated and staged to DuckDB (fast path)"
      response["ingest_to_graph"] = False
  elif graph_file.operation_id:
    response["operation_id"] = graph_file.operation_id
    response["monitor_url"] = f"/v1/operations/{graph_file.operation_id}/stream"
    response["staged"] = False

    if ingest_to_graph:
      response["message"] = (
        f"File validated. DuckDB staging in progress, then auto-ingesting to graph. "
        f"Monitor at {response['monitor_url']}"
      )
      response["ingest_to_graph"] = True
    else:
      response["message"] = (
        f"File validated. DuckDB staging in progress. Monitor at {response['monitor_url']}"
      )
      response["ingest_to_graph"] = False

  return response
