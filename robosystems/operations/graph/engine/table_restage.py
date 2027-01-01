"""Take a deleted file out of its DuckDB staging table.

Staging keeps one row per key, owned by the first file that brought it, and a
later upload skips any key the table already holds. So removing only the
deleted file's rows is wrong twice over: the rows it owned that a kept file
also carries disappear, and the table keeps column types the deleted file set.
The table is rebuilt from the files that remain, or dropped when none do.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from sqlalchemy.orm.exc import ObjectDeletedError, StaleDataError

from robosystems.config import env
from robosystems.logger import logger
from robosystems.models.api.graphs.tables import FileUploadStatus

if TYPE_CHECKING:
  from sqlalchemy.orm import Session

  from robosystems.models.core import GraphFile, GraphTable

REBUILT = "rebuilt"
DROPPED = "dropped"
UNTOUCHED = "untouched"

_COLUMNS_SQL = (
  "SELECT column_name FROM information_schema.columns "
  "WHERE table_schema = 'main' AND table_name = ?"
)


class RestageError(RuntimeError):
  """Staging could not be brought in line with the files that remain."""


class AlreadyDeleted(RuntimeError):
  """Another request removed the file's record first."""


def files_still_staged(
  table_id: str, deleted_file_id: str, db: Session
) -> list[GraphFile]:
  """The table's other files whose rows are in staging today.

  A file that was uploaded but never staged is left out: it is not in the
  table now, and one file that cannot be read must not block every delete.
  """
  from robosystems.models.core import GraphFile

  return [
    f
    for f in GraphFile.get_all_for_table(table_id, db)
    if f.id != deleted_file_id
    and f.upload_status == FileUploadStatus.UPLOADED.value
    and f.duckdb_status == "staged"
  ]


async def restage_without_file(
  client: Any, graph_id: str, table_name: str, remaining: list[GraphFile]
) -> str:
  """Rebuild ``table_name`` from ``remaining``, or drop it when none remain.

  Returns ``rebuilt``, ``dropped`` or ``untouched``. A table that is not in
  staging, or that was not built from files (no ``file_id`` column), is left
  as it is. Raises :class:`RestageError` when staging could not be changed;
  the caller must then keep the file.
  """
  try:
    staged_tables = {t["table_name"] for t in await client.list_tables(graph_id)}
    if table_name not in staged_tables:
      return UNTOUCHED

    described = await client.query_table(
      graph_id=graph_id, sql=_COLUMNS_SQL, parameters=[table_name], timeout=30.0
    )
    columns = {row[0] for row in described.get("rows", [])}
    if "file_id" not in columns:
      logger.info(
        f"Staging table {table_name} in {graph_id} was not built from files; "
        "left as it is"
      )
      return UNTOUCHED

    if not remaining:
      dropped = await client.delete_table(graph_id, table_name)
      if dropped.get("status") != "success":
        raise RestageError(f"dropping {table_name} failed: {dropped}")
      return DROPPED

    bucket = env.USER_DATA_BUCKET
    s3_files = [f"s3://{bucket}/{f.s3_key}" for f in remaining]
    rebuilt = await client.create_table(
      graph_id=graph_id,
      table_name=table_name,
      s3_pattern=s3_files,
      file_id_map={f"s3://{bucket}/{f.s3_key}": f.id for f in remaining},
    )
    if rebuilt.get("status") != "completed":
      raise RestageError(f"rebuilding {table_name} failed: {rebuilt.get('error')}")
    return REBUILT
  except RestageError:
    raise
  except Exception as e:
    raise RestageError(f"staging for {table_name} could not be updated: {e}") from e


async def restage_until_settled(
  client: Any,
  graph_id: str,
  table: GraphTable,
  deleted_file_id: str,
  db: Session,
  attempts: int = 3,
) -> str:
  """Rebuild the table, and again if its staged files changed meanwhile.

  An upload can stage into the table while it is being rebuilt. The rebuild
  is made from the files staged when it began, so such a file's rows would be
  lost with its record still saying ``staged``. The set of staged files is
  read again after each rebuild, and the rebuild repeats until it matches.
  """
  outcome = UNTOUCHED
  rebuilt_from: set[str] | None = None
  for _ in range(attempts):
    db.expire_all()
    remaining = files_still_staged(table.id, deleted_file_id, db)
    staged_now = {f.id for f in remaining}
    if staged_now == rebuilt_from:
      return outcome
    outcome = await restage_without_file(client, graph_id, table.table_name, remaining)
    if outcome == UNTOUCHED:
      return outcome
    rebuilt_from = staged_now
  raise RestageError(
    f"files kept arriving in {table.table_name} while it was being rebuilt"
  )


def finish_file_delete(db: Session, file: GraphFile, table: GraphTable | None) -> None:
  """Remove the file's record, then its stored object.

  Called only once staging no longer holds the file. The record goes first:
  a record whose object is gone cannot be staged again, while an object with
  no record is only unused storage. Raises :class:`AlreadyDeleted` when
  another request removed the record first.
  """
  from robosystems.models.core import GraphFile
  from robosystems.operations.aws.s3 import S3Client

  try:
    s3_key = file.s3_key
    if table:
      kept = [
        f
        for f in GraphFile.get_all_for_table(table.id, db)
        if f.id != file.id and f.upload_status == FileUploadStatus.UPLOADED.value
      ]
      table.update_stats(
        session=db,
        file_count=len(kept),
        total_size_bytes=sum(f.file_size_bytes or 0 for f in kept),
        row_count=sum(f.row_count for f in kept if f.row_count is not None),
      )
    db.delete(file)
    db.commit()
  except (StaleDataError, ObjectDeletedError) as e:
    db.rollback()
    raise AlreadyDeleted("the file's record is already gone") from e

  try:
    S3Client().s3_client.delete_object(Bucket=env.USER_DATA_BUCKET, Key=s3_key)
  except Exception as e:
    logger.warning(f"File record removed but its object was not ({s3_key}): {e}")
