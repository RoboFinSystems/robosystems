"""Restore LadybugDB databases from S3 backups, and replace a DuckDB staging
database with one built off the instance.

Restores run as background tasks; progress is monitored through the generic
``GET /tasks/{task_id}/monitor`` SSE endpoint in
``robosystems/graph_api/routers/tasks.py``.
"""

import json
from datetime import UTC, datetime
from pathlib import Path as FilePath

from fastapi import (
  APIRouter,
  BackgroundTasks,
  Depends,
  Form,
  Header,
  HTTPException,
  Path,
  Response,
)
from fastapi import status as http_status

from robosystems.config.storage.graph import graph_db_filename
from robosystems.graph_api.core.ladybug import get_ladybug_service
from robosystems.graph_api.core.task_manager import restore_task_manager
from robosystems.graph_api.core.utils import validate_database_name
from robosystems.graph_api.models.database import (
  RestoreResponse,
  StagingRestoreRequest,
)
from robosystems.graph_api.routers.databases.lock_guard import (
  HeldLock,
  take_materialization_lock,
)
from robosystems.logger import logger
from robosystems.operations.graph.engine.backup_manager import (
  BackupFormat,
  RestoreJob,
  create_backup_manager,
)

router = APIRouter(prefix="/databases", tags=["Backup"])

# Written into every full-dump archive: what the payload holds, counted on the
# copy.
BACKUP_MANIFEST_NAME = "backup-manifest.json"


def _count_copied_database(db_path: FilePath) -> tuple[int, int]:
  """Node and relationship counts read from a copied database file.

  Opened apart from the pool so it measures the artifact, not the live
  source. Any failure (a schemaless file raises) returns ``(0, 0)``, which
  mismatches a non-empty source and fails the backup upstream, as intended.
  """
  import ladybug as lbug

  def _scalar(conn, cypher: str) -> int:
    result = conn.execute(cypher)
    return int(result.get_next()[0]) if result.has_next() else 0

  try:
    db = lbug.Database(str(db_path), read_only=True)
    try:
      conn = lbug.Connection(db)
      return (
        _scalar(conn, "MATCH (n) RETURN count(n) as count"),
        _scalar(conn, "MATCH ()-[r]->() RETURN count(r) as count"),
      )
    finally:
      db.close()
  except Exception as e:
    logger.warning(f"Could not count copied database at {db_path}: {e}")
    return 0, 0


async def perform_restore(
  task_id: str,
  graph_id: str,
  s3_bucket: str,
  s3_key: str,
  force_overwrite: bool,
  create_system_backup: bool = True,
  connection_pool=None,
) -> None:
  """Run the restore in the background, updating task status for monitoring.

  Nothing on disk is touched until the payload is downloaded and
  checksum-verified, and the importer takes the ``create_system_backup``
  snapshot just before overwriting (a failed snapshot aborts). Any abort short
  of the final copy leaves the existing database as it was. Encryption and
  compression come from the backup's own S3 metadata.
  """
  try:
    await restore_task_manager.update_task(
      task_id,
      status="running",
      metadata={"started_at": datetime.now(UTC).isoformat()},
    )

    logger.info(
      f"[Task {task_id}] Starting restore for database '{graph_id}' from {s3_bucket}/{s3_key}"
    )

    backup_manager = create_backup_manager()

    backup_metadata = await backup_manager.s3_adapter.get_backup_metadata_by_key(s3_key)

    if not backup_metadata:
      logger.error(f"[Task {task_id}] Failed to download backup metadata from S3")
      raise RuntimeError(f"Failed to download backup metadata for {s3_key}")

    logger.info(
      f"[Task {task_id}] Downloaded metadata - checksum: {backup_metadata.checksum}, "
      f"original_size: {backup_metadata.original_size}"
    )

    # Close connections only; the importer replaces the files after
    # verification and the safety snapshot. Deleting them here would leave a
    # failed download with nothing.
    if connection_pool and force_overwrite:
      connection_pool.close_database_connections(graph_id)
      logger.info(f"[Task {task_id}] Closed LadybugDB connections for {graph_id}")

    # drop_existing=False: the importer overwrites in place, after verification.
    restore_job = RestoreJob(
      graph_id=graph_id,
      backup_metadata=backup_metadata,
      backup_format=BackupFormat.FULL_DUMP,
      create_new_database=False,
      drop_existing=False,
      verify_after_restore=True,
      create_system_backup=create_system_backup,
      progress_tracker=None,
    )

    success = await backup_manager.restore_backup(restore_job)

    if not success:
      raise RuntimeError("Restore verification failed")

    await restore_task_manager.complete_task(
      task_id,
      result={
        "graph_id": graph_id,
        "s3_key": s3_key,
        "restored_at": datetime.now(UTC).isoformat(),
      },
    )

    logger.info(f"[Task {task_id}] Restore completed successfully")

  except Exception as e:
    logger.error(f"[Task {task_id}] Restore failed: {e!s}")
    await restore_task_manager.fail_task(task_id, str(e))


@router.post("/{graph_id}/restore", response_model=RestoreResponse)
async def restore_database(
  background_tasks: BackgroundTasks,
  s3_bucket: str = Form(..., description="S3 bucket containing the backup"),
  s3_key: str = Form(..., description="S3 key path to the backup"),
  graph_id: str = Path(..., description="Graph database identifier"),
  create_system_backup: bool = Form(
    True, description="Create system backup before restore"
  ),
  force_overwrite: bool = Form(False, description="Force overwrite existing database"),
  compressed: bool = Form(True, description="Whether the backup is compressed"),
  ladybug_service=Depends(get_ladybug_service),
) -> RestoreResponse:
  """
  Restore a database from S3 backup.

  This endpoint restores a complete LadybugDB database from S3:
  - Downloads the backup from S3
  - Decompresses according to the backup's stored metadata
  - Snapshots the existing database to S3 first, unless
    ``create_system_backup`` is false; a failed snapshot aborts the restore
  - Replaces the existing database, which requires ``force_overwrite``
  - Runs asynchronously with progress tracking

  The restore operation runs as a background task and can be monitored
  using the returned task_id.

  ``compressed`` is accepted for wire compatibility but inert: the backup's
  own stored metadata governs it.
  """
  # Validate graph_id to prevent path injection
  graph_id = validate_database_name(graph_id)

  if ladybug_service.read_only:
    raise HTTPException(
      status_code=http_status.HTTP_403_FORBIDDEN,
      detail="Restore operations not allowed on read-only nodes",
    )

  database_exists = graph_id in ladybug_service.db_manager.list_databases()

  if database_exists and not force_overwrite:
    raise HTTPException(
      status_code=http_status.HTTP_409_CONFLICT,
      detail=f"Database {graph_id} already exists. Use force_overwrite=true to replace it.",
    )

  task_id = await restore_task_manager.create_task(
    task_type="restore",
    metadata={
      "database": graph_id,
      "s3_bucket": s3_bucket,
      "s3_key": s3_key,
      "create_system_backup": create_system_backup and database_exists,
      "force_overwrite": force_overwrite,
      "compressed": compressed,
    },
  )

  background_tasks.add_task(
    perform_restore,
    task_id=task_id,
    graph_id=graph_id,
    s3_bucket=s3_bucket,
    s3_key=s3_key,
    force_overwrite=force_overwrite,
    create_system_backup=create_system_backup and database_exists,
    connection_pool=ladybug_service.db_manager.connection_pool,
  )

  logger.info(f"Restore initiated for database {graph_id} with task ID: {task_id}")

  return RestoreResponse(
    task_id=task_id,
    status="initiated",
    message=f"Restore task started for database {graph_id}",
    database=graph_id,
    monitor_url=f"/tasks/{task_id}/monitor",
    system_backup_created=create_system_backup and database_exists,
  )


async def perform_staging_restore(
  task_id: str,
  graph_id: str,
  s3_source: dict[str, str],
  required_tables: list[str],
  held: HeldLock,
  duckdb_pool,
) -> None:
  """Run the staging restore in the background, under the request's lock.

  The lock is released here only when the request acquired it; a caller that
  passed its own token keeps it for the materialization that follows.
  """
  from robosystems.graph_api.core.staging_restore import StagingRestoreService

  try:
    service = StagingRestoreService(
      duckdb_pool=duckdb_pool, task_manager=restore_task_manager
    )
    result = await service.execute_restore(
      task_id=task_id,
      graph_id=graph_id,
      s3_source=s3_source,
      required_tables=required_tables,
      lock=held.lock,
    )
    await restore_task_manager.complete_task(task_id, result=result)
  except Exception as e:
    logger.error(f"[Task {task_id}] Staging restore failed: {e!s}")
    await restore_task_manager.fail_task(task_id, str(e))
  finally:
    await held.done()


@router.post("/{graph_id}/staging-restore", response_model=RestoreResponse)
async def restore_staging_database(
  request: StagingRestoreRequest,
  background_tasks: BackgroundTasks,
  graph_id: str = Path(..., description="Graph database identifier"),
  x_materialization_lock_token: str | None = Header(
    default=None,
    description="Lock token from the materialization caller. "
    "If provided, it must be the current holder's token and the caller keeps "
    "the lock. If not provided, the restore acquires its own lock and "
    "releases it when it ends.",
  ),
  ladybug_service=Depends(get_ladybug_service),
) -> RestoreResponse:
  """
  Replace a graph's DuckDB staging database with a file from S3.

  The staging database is built off the instance and published to S3. This
  fetches it beside the file in place, checks that DuckDB reads it and that it
  holds ``required_tables``, then switches it in with one rename. Any failure
  before the switch leaves the file in place untouched.

  Runs as a background task under the graph's materialization lock, so a
  build cannot read the staging database while it is switched: 409 when
  another run holds the lock, 503 when the lock service is unreachable.
  """
  if ladybug_service.read_only:
    raise HTTPException(
      status_code=http_status.HTTP_403_FORBIDDEN,
      detail="Restore operations not allowed on read-only nodes",
    )

  from robosystems.graph_api.core.duckdb import get_duckdb_pool
  from robosystems.utils.path_validation import get_duckdb_staging_path

  duckdb_pool = get_duckdb_pool()
  # Validates graph_id: the path must stay inside the staging directory.
  get_duckdb_staging_path(graph_id, base_path=str(duckdb_pool.base_path))

  if not request.s3_source.key.endswith(".duckdb"):
    raise HTTPException(
      status_code=http_status.HTTP_400_BAD_REQUEST,
      detail="s3_source.key must name a .duckdb file",
    )

  held = await take_materialization_lock(
    graph_id,
    x_materialization_lock_token,
    conflict_detail="A materialization is in progress for this graph; its "
    "staging database cannot be replaced while a build may be reading it.",
  )

  try:
    task_id = await restore_task_manager.create_task(
      task_type="staging_restore",
      metadata={
        "database": graph_id,
        "s3_bucket": request.s3_source.bucket,
        "s3_key": request.s3_source.key,
      },
    )
  except Exception:
    await held.done()
    raise

  background_tasks.add_task(
    perform_staging_restore,
    task_id=task_id,
    graph_id=graph_id,
    s3_source={"bucket": request.s3_source.bucket, "key": request.s3_source.key},
    required_tables=request.required_tables,
    held=held,
    duckdb_pool=duckdb_pool,
  )

  logger.info(
    f"Staging restore initiated for {graph_id} with task ID: {task_id} "
    f"(s3://{request.s3_source.bucket}/{request.s3_source.key})"
  )

  return RestoreResponse(
    task_id=task_id,
    status="initiated",
    message=f"Staging restore task started for database {graph_id}",
    database=graph_id,
    monitor_url=f"/tasks/{task_id}/monitor",
    system_backup_created=False,
  )


@router.post("/{graph_id}/backup-download")
async def download_backup(
  graph_id: str = Path(..., description="Graph database identifier"),
  ladybug_service=Depends(get_ladybug_service),
) -> Response:
  """
  Download the current database as a backup.

  This endpoint creates a backup of the database and returns it
  as binary data for download. This is used by the main API
  to get the database backup for storage in S3.
  """
  # Validate graph_id to prevent path injection
  graph_id = validate_database_name(graph_id)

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

  try:
    import os
    import shutil
    import tempfile
    import zipfile
    from pathlib import Path

    from robosystems.middleware.graph.utils import MultiTenantUtils

    # Fold the WAL into the main file, which is all this copies; a tenant
    # graph rarely reaches the 512 MB auto-checkpoint threshold. Must follow the
    # list_databases() check above: a read-write open creates an absent
    # database.
    try:
      with ladybug_service.db_manager.get_connection(graph_id, read_only=False) as conn:
        conn.execute("CHECKPOINT")
    except Exception as e:
      # A stale copy reported as success is worse than no backup.
      logger.error(f"CHECKPOINT failed for {graph_id}, aborting backup: {e!s}")
      raise HTTPException(
        status_code=http_status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Could not checkpoint the database; backup aborted rather than "
        "producing a possibly-stale copy.",
      )

    db_path = MultiTenantUtils.get_database_path_for_graph(graph_id)

    if not os.path.exists(db_path):
      raise HTTPException(
        status_code=http_status.HTTP_404_NOT_FOUND,
        detail=f"Database files not found for {graph_id}",
      )

    with tempfile.TemporaryDirectory() as temp_dir:
      temp_path = Path(temp_dir)

      if os.path.isfile(db_path):
        copied_db = temp_path / graph_db_filename(graph_id)
        shutil.copy2(db_path, copied_db)
      else:
        copied_db = temp_path / graph_id
        shutil.copytree(db_path, copied_db)

      # Count the copy, not the live database: the caller compares these to
      # its own live stats and refuses to record `completed` on a mismatch.
      payload_nodes, payload_rels = _count_copied_database(copied_db)

      manifest = {
        "manifest_version": 1,
        "graph_id": graph_id,
        "database_form": "file" if os.path.isfile(db_path) else "directory",
        "node_count": payload_nodes,
        "relationship_count": payload_rels,
      }

      zip_file = temp_path / f"{graph_id}_backup.zip"
      with zipfile.ZipFile(zip_file, "w", zipfile.ZIP_DEFLATED) as zf:
        if os.path.isfile(db_path):
          zf.write(copied_db, graph_db_filename(graph_id))
        else:
          for root, dirs, files in os.walk(copied_db):
            for file in files:
              file_path = Path(root) / file
              arc_path = file_path.relative_to(temp_path)
              zf.write(file_path, arc_path)

        zf.writestr(BACKUP_MANIFEST_NAME, json.dumps(manifest, indent=2))

      with open(zip_file, "rb") as f:
        backup_data = f.read()

    logger.info(
      f"Created backup for database {graph_id}, size: {len(backup_data)} bytes, "
      f"payload: {payload_nodes} nodes / {payload_rels} rels"
    )

    return Response(
      content=backup_data,
      media_type="application/zip",
      headers={
        "Content-Disposition": f'attachment; filename="{graph_id}_backup.zip"',
        "X-Database": graph_id,
        "X-Backup-Format": "full_dump",
        "X-Backup-Size": str(len(backup_data)),
        "X-Backup-Node-Count": str(payload_nodes),
        "X-Backup-Relationship-Count": str(payload_rels),
      },
    )

  except HTTPException:
    raise
  except Exception as e:
    logger.error(f"Failed to create backup for database {graph_id}: {e!s}")
    raise HTTPException(
      status_code=http_status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail=f"Failed to create backup: {e!s}",
    )
