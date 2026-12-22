"""Database backup endpoint: a ZIP of the database to S3, through BackupManager.
Restore lives in ``restore.py``."""

from datetime import UTC, datetime

from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Path
from fastapi import status as http_status

from robosystems.graph_api.core.ladybug import get_ladybug_service
from robosystems.graph_api.core.task_manager import backup_task_manager
from robosystems.graph_api.models.database import BackupRequest, BackupResponse
from robosystems.logger import logger
from robosystems.operations.graph.engine.backup_manager import (
  BackupFormat,
  BackupJob,
  BackupType,
  create_backup_manager,
)

router = APIRouter(prefix="/databases", tags=["Backup"])


async def perform_backup(
  task_id: str,
  graph_id: str,
  backup_format: str,
  compression: bool,
) -> None:
  """Run the backup in the background, updating task status for monitoring."""
  try:
    await backup_task_manager.update_task(
      task_id,
      status="running",
      metadata={"started_at": datetime.now(UTC).isoformat()},
    )

    logger.info(f"[Task {task_id}] Starting backup for database '{graph_id}'")

    backup_manager = create_backup_manager()

    backup_job = BackupJob(
      graph_id=graph_id,
      backup_type=BackupType.FULL,
      backup_format=BackupFormat(backup_format),
      compression=compression,
    )

    backup_info = await backup_manager.create_backup(backup_job)

    checksum_str = backup_info.checksum
    if isinstance(checksum_str, bytes):
      checksum_str = checksum_str.hex()

    await backup_task_manager.complete_task(
      task_id,
      result={
        "s3_key": backup_info.s3_key,
        "original_size": backup_info.original_size,
        "compressed_size": backup_info.compressed_size,
        "checksum": checksum_str,
        "duration_seconds": backup_info.backup_duration_seconds,
      },
    )

    logger.info(f"[Task {task_id}] Backup completed successfully")

  except Exception as e:
    logger.error(f"[Task {task_id}] Backup failed: {e!s}")
    await backup_task_manager.fail_task(task_id, str(e))


@router.post("/{graph_id}/backup", response_model=BackupResponse)
async def create_backup(
  request: BackupRequest,
  background_tasks: BackgroundTasks,
  graph_id: str = Path(..., description="Graph database identifier"),
  ladybug_service=Depends(get_ladybug_service),
) -> BackupResponse:
  """
  Create a backup of a database.

  Initiates a background task to create a complete backup of the LadybugDB database.
  """
  if ladybug_service.read_only:
    raise HTTPException(
      status_code=http_status.HTTP_403_FORBIDDEN,
      detail="Backup operations not allowed on read-only nodes",
    )

  if graph_id not in ladybug_service.db_manager.list_databases():
    raise HTTPException(
      status_code=http_status.HTTP_404_NOT_FOUND,
      detail=f"Database {graph_id} not found",
    )

  task_id = await backup_task_manager.create_task(
    task_type="backup",
    metadata={
      "database": graph_id,
      "backup_format": request.backup_format,
      "compression": request.compression,
    },
  )

  background_tasks.add_task(
    perform_backup,
    task_id=task_id,
    graph_id=graph_id,
    backup_format=request.backup_format,
    compression=request.compression,
  )

  logger.info(f"Backup initiated for database {graph_id} with task ID: {task_id}")

  return BackupResponse(
    task_id=task_id,
    status="initiated",
    message=f"Backup task started for database {graph_id}",
    database=graph_id,
    backup_format=request.backup_format,
    monitor_url=f"/tasks/{task_id}/monitor",
    estimated_completion_time=None,
  )
