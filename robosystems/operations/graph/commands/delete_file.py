"""Remove a file from DuckDB staging, from PostgreSQL, and from S3.

Backs the ``delete-file`` content operation. Staging is put right first: the
file's table is rebuilt from the files that remain, or dropped when none do.
Only then do the record and the stored object go, so a delete that answers
``deleted`` means staging no longer holds the file.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

from fastapi import BackgroundTasks, HTTPException, status
from sqlalchemy.orm import Session

from robosystems.config.constants import SMALL_FILE_STAGING_THRESHOLD_MB
from robosystems.logger import api_logger, logger
from robosystems.middleware.graph import get_universal_repository
from robosystems.middleware.otel.metrics import get_endpoint_metrics
from robosystems.models.api.graphs.tables import DeleteFileResponse, FileUploadStatus
from robosystems.models.core import Graph, GraphFile, GraphTable, User
from robosystems.operations.graph.engine.table_restage import (
  UNTOUCHED,
  AlreadyDeleted,
  RestageError,
  files_still_staged,
  finish_file_delete,
  restage_until_settled,
)

__all__ = ["delete_file_cmd"]

_RUNNING = frozenset({"pending", "running"})


async def _operation_running(operation_id: str | None) -> bool:
  """Whether the file's last background operation has not finished.

  An operation that is unknown or expired counts as finished, so a file whose
  job died without a word can still be deleted. For the same reason this
  answers "finished" when the operation store cannot be read: a store that is
  down must not make every such file undeletable. The cost is that a delete
  can then run beside a load that is still going; the rebuild is repeated
  when the table's staged files change under it, which covers that case.
  """
  if not operation_id:
    return False
  from robosystems.middleware.sse.event_storage import get_event_storage

  try:
    metadata = await get_event_storage().get_operation_metadata(operation_id)
  except Exception as e:
    logger.warning(f"Could not read operation {operation_id}: {e}")
    return False
  if metadata is None:
    return False
  return getattr(metadata.status, "value", metadata.status) in _RUNNING


async def delete_file_cmd(
  graph_id: str,
  file_id: str,
  cascade: bool,
  current_user: User,
  db: Session,
  background_tasks: BackgroundTasks | None = None,
) -> DeleteFileResponse:
  """Delete a file across all layers (DuckDB staging, PG, S3).

  ``cascade`` is accepted and ignored: the file's rows always leave staging.
  """
  start_time = datetime.now(UTC)

  repository = await get_universal_repository(graph_id, "write")

  if not repository:
    raise HTTPException(
      status_code=status.HTTP_404_NOT_FOUND,
      detail=f"Graph {graph_id} not found",
    )

  file = GraphFile.get_by_id(file_id, db)
  if not file or file.graph_id != graph_id:
    raise HTTPException(
      status_code=status.HTTP_404_NOT_FOUND,
      detail=f"File {file_id} not found in graph {graph_id}",
    )

  file_name = file.file_name
  file_size = file.file_size_bytes
  deleting = file.upload_status == FileUploadStatus.DELETING.value
  staging_pending = (
    file.upload_status == FileUploadStatus.UPLOADED.value
    and file.duckdb_status == "pending"
  )

  if (deleting or staging_pending) and await _operation_running(file.operation_id):
    raise HTTPException(
      status_code=status.HTTP_409_CONFLICT,
      detail=(
        f"File {file_id} is already being deleted."
        if deleting
        else f"File {file_id} is still being loaded. Delete it once the load "
        "has finished."
      ),
    )

  api_logger.info(
    "File deletion initiated",
    extra={
      "component": "files_api",
      "action": "delete_file_started",
      "user_id": str(current_user.id),
      "graph_id": graph_id,
      "file_id": file_id,
      "file_name": file_name,
      "file_size_bytes": file_size,
    },
  )

  table = GraphTable.get_by_id(file.table_id, db)
  remaining = files_still_staged(file.table_id, file_id, db) if table else []
  rebuild_bytes = sum(f.file_size_bytes or 0 for f in remaining)

  if (
    table
    and background_tasks is not None
    and rebuild_bytes >= SMALL_FILE_STAGING_THRESHOLD_MB * 1024 * 1024
  ):
    return await _delete_through_job(
      graph_id, file, table, current_user, db, background_tasks
    )

  outcome = UNTOUCHED
  if table:
    from robosystems.graph_api.client.factory import get_graph_client

    try:
      client = await get_graph_client(graph_id=graph_id, operation_type="write")
      outcome = await restage_until_settled(client, graph_id, table, file_id, db)
    except Exception as e:
      logger.error(f"Delete of file {file_id} stopped, staging not updated: {e}")
      detail = (
        "The file was not deleted: its rows could not be removed from "
        "staging. Nothing was changed; try again."
      )
      if not isinstance(e, RestageError):
        detail = "The file was not deleted: the graph could not be reached. Try again."
      raise HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE, detail=detail
      ) from e

  tables_affected = [table.table_name] if table and outcome != UNTOUCHED else []
  graph_marked_stale = False
  if tables_affected:
    graph = Graph.get_by_id(graph_id, db)
    if graph:
      graph.mark_stale(
        session=db,
        reason=f"file_deleted: {file_name} from table {tables_affected[0]}",
      )
      graph_marked_stale = True

  try:
    finish_file_delete(db, file, table)
  except AlreadyDeleted as e:
    raise HTTPException(
      status_code=status.HTTP_404_NOT_FOUND,
      detail=f"File {file_id} not found in graph {graph_id}",
    ) from e

  execution_time = (datetime.now(UTC) - start_time).total_seconds() * 1000

  get_endpoint_metrics().record_business_event(
    endpoint="/v1/graphs/{graph_id}/files/{file_id}",
    method="DELETE",
    event_type="file_deleted_successfully",
    event_data={
      "graph_id": graph_id,
      "file_id": file_id,
      "file_name": file_name,
      "file_size_bytes": file_size,
      "table_name": table.table_name if table else None,
      "staging": outcome,
      "graph_marked_stale": graph_marked_stale,
      "execution_time_ms": execution_time,
    },
    user_id=current_user.id,
  )

  api_logger.info(
    "File deleted successfully",
    extra={
      "component": "files_api",
      "action": "delete_file_completed",
      "user_id": str(current_user.id),
      "graph_id": graph_id,
      "file_id": file_id,
      "file_name": file_name,
      "staging": outcome,
      "graph_marked_stale": graph_marked_stale,
      "duration_ms": execution_time,
      "success": True,
    },
  )

  message = "File deleted."
  if tables_affected:
    message += f" Its rows were removed from the staging table {tables_affected[0]}."
  if graph_marked_stale:
    message += " The graph still holds them until it is rebuilt."

  return DeleteFileResponse(
    status="deleted",
    file_id=file_id,
    file_name=file_name,
    message=message,
    cascade_deleted=bool(tables_affected),
    tables_affected=tables_affected,
    graph_marked_stale=graph_marked_stale,
  )


async def _delete_through_job(
  graph_id: str,
  file: GraphFile,
  table: GraphTable,
  current_user: User,
  db: Session,
  background_tasks: BackgroundTasks,
) -> DeleteFileResponse:
  """Hand a large table's rebuild to a job, which finishes the delete.

  The file is marked ``deleting`` first, so no upload stages against it and
  it is no longer counted as one of the table's files.
  """
  from robosystems.middleware.sse import (
    build_graph_job_config,
    run_and_monitor_dagster_job,
  )
  from robosystems.middleware.sse.event_storage import get_event_storage

  file_id, file_name = file.id, file.file_name
  operation_id = str(uuid.uuid4())

  # Claimed in one statement, so two requests for the same file cannot both
  # start a job: the second finds the row already changed.
  claimed = (
    db.query(GraphFile)
    .filter(
      GraphFile.id == file.id,
      GraphFile.upload_status == file.upload_status,
      GraphFile.operation_id.is_not_distinct_from(file.operation_id),
    )
    .update(
      {
        GraphFile.upload_status: FileUploadStatus.DELETING.value,
        GraphFile.operation_id: operation_id,
      },
      synchronize_session=False,
    )
  )
  db.commit()
  if not claimed:
    raise HTTPException(
      status_code=status.HTTP_409_CONFLICT,
      detail=f"File {file.id} is already being deleted.",
    )

  await get_event_storage().create_operation(
    operation_type="file_delete",
    user_id=str(current_user.id),
    graph_id=graph_id,
    operation_id=operation_id,
  )

  background_tasks.add_task(
    run_and_monitor_dagster_job,
    job_name="restage_table_job",
    operation_id=operation_id,
    run_config=build_graph_job_config(
      "restage_table_job",
      file_id=file.id,
      graph_id=graph_id,
      table_id=str(table.id),
    ),
  )

  logger.info(
    f"Delete of file {file.id} handed to a job; "
    f"monitor at /v1/operations/{operation_id}/stream"
  )

  return DeleteFileResponse(
    status="deleting",
    file_id=file_id,
    file_name=file_name,
    message=(
      f"The staging table {table.table_name} is being rebuilt without this "
      "file. The file is removed, and the graph marked stale, when that "
      "finishes."
    ),
    cascade_deleted=True,
    tables_affected=[table.table_name],
    graph_marked_stale=False,
    operation_id=operation_id,
  )
