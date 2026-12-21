"""Replace a graph's DuckDB staging database with one built off the instance.

The file is fetched from S3 beside the one in place, checked there, and
switched in with one rename. Until that rename the file in place is untouched,
so a failed download, a file DuckDB cannot read or a missing table leaves the
instance as it was.
"""

from __future__ import annotations

import asyncio
import shutil
import threading
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

import boto3
import duckdb
from boto3.s3.transfer import TransferConfig

from robosystems.config import env
from robosystems.logger import logger
from robosystems.utils.path_validation import get_duckdb_staging_path

if TYPE_CHECKING:
  from robosystems.graph_api.core.duckdb.pool import DuckDBConnectionPool
  from robosystems.graph_api.core.ladybug.materialization_lock import (
    MaterializationLock,
  )
  from robosystems.graph_api.core.task_manager import GenericTaskManager

S3_MULTIPART_CHUNKSIZE = 100 * 1024 * 1024  # 100 MB
S3_MAX_CONCURRENCY = 8
LOCK_REFRESH_SECONDS = 300
LOCK_ASK_SECONDS = 30
NOTE_SECONDS = 10
# Room kept free beyond the incoming file: DuckDB's own temporary files and
# the write-ahead log of whatever writes next.
FREE_SPACE_RESERVE = 0.05
INCOMING_SUFFIX = ".incoming"


class LockLost(RuntimeError):
  """The materialization lock lapsed or passed to another run mid-restore."""


class StagingRestoreService:
  """Fetch, check and switch in a staging database, inside the Graph API."""

  def __init__(
    self,
    duckdb_pool: DuckDBConnectionPool,
    task_manager: GenericTaskManager,
    s3_client: Any = None,
    lock_refresh_seconds: float = LOCK_REFRESH_SECONDS,
  ):
    self.duckdb_pool = duckdb_pool
    self.task_manager = task_manager
    self.s3_client = s3_client
    self.lock_refresh_seconds = lock_refresh_seconds

  async def execute_restore(
    self,
    task_id: str,
    graph_id: str,
    s3_source: dict[str, str],
    required_tables: list[str] | None = None,
    lock: MaterializationLock | None = None,
  ) -> dict[str, Any]:
    """Replace ``graph_id``'s staging file with ``s3_source`` (``bucket``, ``key``).

    ``lock`` is the materialization lock the caller holds for the run. It is
    refreshed while the file downloads, and the switch is refused once it is
    no longer ours: a build that took it since may be reading the old file.
    One restore a lock: a caller that passes its token must not start a
    second restore of the same graph under it, since both would write the
    same incoming file.
    """
    started = datetime.now(UTC)
    about = {"started_at": started.isoformat(), "graph_id": graph_id}
    await self.task_manager.update_task(
      task_id, status="running", metadata={**about, "stage": "downloading"}
    )

    loop = asyncio.get_running_loop()

    def note(stage: str) -> None:
      """Record the stage on the task, from the worker thread, and wait for
      it: a write still under way when the task completes would put the
      record back to running."""
      update = self.task_manager.update_task(
        task_id, metadata={**about, "stage": stage}
      )
      try:
        asyncio.run_coroutine_threadsafe(update, loop).result(timeout=NOTE_SECONDS)
      except Exception as e:
        logger.warning(f"[Task {task_id}] Stage '{stage}' not recorded: {e}")

    lost = threading.Event()

    def held() -> bool:
      """Whether the lock is ours this moment, asked from the worker thread.
      The refresh's own answer can be minutes old."""
      if lock is None:
        return True
      if lost.is_set():
        return False
      try:
        asked = asyncio.run_coroutine_threadsafe(lock.extend(), loop)
        return bool(asked.result(timeout=LOCK_ASK_SECONDS))
      except Exception as e:
        logger.warning(f"[Task {task_id}] Materialization lock not confirmed: {e}")
        return False

    keeper = asyncio.create_task(self._keep(lock, lost)) if lock else None
    try:
      result = await asyncio.to_thread(
        self._restore,
        task_id,
        graph_id,
        s3_source["bucket"],
        s3_source["key"],
        required_tables or [],
        lost,
        note,
        held,
      )
    finally:
      if keeper:
        keeper.cancel()
    result["duration_seconds"] = round((datetime.now(UTC) - started).total_seconds(), 1)
    logger.info(
      f"[Task {task_id}] Staging database for {graph_id} replaced from "
      f"{result['s3_uri']} in {result['duration_seconds']}s"
    )
    return result

  async def _keep(self, lock: MaterializationLock, lost: threading.Event) -> None:
    """Refresh the lock until cancelled; mark it lost when it is not ours."""
    while True:
      await asyncio.sleep(self.lock_refresh_seconds)
      try:
        if not await lock.extend():
          lost.set()
          return
      except Exception as e:
        # A blip is not a lost lock: the next refresh settles it.
        logger.warning(f"Materialization lock refresh failed: {e}")

  def _restore(
    self,
    task_id: str,
    graph_id: str,
    bucket: str,
    key: str,
    required_tables: list[str],
    lost: threading.Event,
    note: Callable[[str], None],
    held: Callable[[], bool],
  ) -> dict[str, Any]:
    final = get_duckdb_staging_path(graph_id, base_path=str(self.duckdb_pool.base_path))
    final.parent.mkdir(parents=True, exist_ok=True)
    incoming = final.with_name(final.name + INCOMING_SUFFIX)
    # A run that died mid-download left its part behind: the file itself, or
    # the transfer's own temporary beside it (the name plus a random suffix),
    # which nothing else removes and the free-space check would count.
    for part in final.parent.glob(f"{incoming.name}*"):
      part.unlink(missing_ok=True)

    s3_client = self.s3_client or self._get_s3_client()
    head = s3_client.head_object(Bucket=bucket, Key=key)
    size = int(head["ContentLength"])
    free = shutil.disk_usage(final.parent).free
    if size * (1 + FREE_SPACE_RESERVE) > free:
      raise OSError(
        f"s3://{bucket}/{key} is {size / 1024**3:.1f} GB and the staging volume "
        f"has {free / 1024**3:.1f} GB free; the file in place is kept until the "
        "new one is checked, so both must fit"
      )

    def progress(_transferred: int) -> None:
      if lost.is_set():
        raise LockLost("materialization lock lost while downloading")

    try:
      logger.info(
        f"[Task {task_id}] Downloading s3://{bucket}/{key} "
        f"({size / 1024**3:.2f} GB) to {incoming}"
      )
      s3_client.download_file(
        bucket,
        key,
        str(incoming),
        Config=TransferConfig(
          multipart_chunksize=S3_MULTIPART_CHUNKSIZE,
          max_concurrency=S3_MAX_CONCURRENCY,
        ),
        Callback=progress,
      )
      downloaded = incoming.stat().st_size
      if downloaded != size:
        raise OSError(
          f"Downloaded {downloaded} bytes of {size} from s3://{bucket}/{key}"
        )

      note("verifying")
      tables = self._tables(incoming)
      missing = sorted(set(required_tables) - set(tables))
      if missing:
        raise ValueError(f"s3://{bucket}/{key} has no table {', '.join(missing)}")
      # The last look at the lock, asked now: a caller that lent its lock
      # can let go of it at any time. A lock lost between here and the
      # rename is not seen; the gap is the rename itself.
      if not held():
        raise LockLost("materialization lock lost before the switch")

      note("switching")
      self.duckdb_pool.replace_database(graph_id, incoming)
    finally:
      incoming.unlink(missing_ok=True)

    modified = head.get("LastModified")
    return {
      "status": "success",
      "graph_id": graph_id,
      "s3_uri": f"s3://{bucket}/{key}",
      "size_bytes": size,
      "table_count": len(tables),
      "source_etag": str(head.get("ETag", "")).strip('"'),
      "source_last_modified": modified.isoformat() if modified else None,
      "restored_at": datetime.now(UTC).isoformat(),
    }

  @staticmethod
  def _tables(path: Path) -> list[str]:
    """The tables of a staging file, read apart from the pool.

    Raises when the file is not a database this DuckDB can read, or holds no
    table: an empty file switched in would materialize an empty graph.
    """
    try:
      con = duckdb.connect(str(path), read_only=True)
    except duckdb.Error as e:
      raise ValueError(f"{path.name} is not a readable DuckDB database: {e}") from e
    try:
      tables = [
        row[0]
        for row in con.execute(
          "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main'"
        ).fetchall()
      ]
    finally:
      con.close()
    if not tables:
      raise ValueError(f"{path.name} holds no tables")
    return tables

  @staticmethod
  def _get_s3_client() -> Any:
    """S3 client on the instance's own credentials."""
    s3_config = env.get_s3_config()
    kwargs = {"region_name": s3_config.get("region_name")}
    if s3_config.get("endpoint_url"):
      kwargs["endpoint_url"] = s3_config["endpoint_url"]
    if s3_config.get("aws_access_key_id"):
      kwargs["aws_access_key_id"] = s3_config["aws_access_key_id"]
      kwargs["aws_secret_access_key"] = s3_config.get("aws_secret_access_key")
    return boto3.client("s3", **kwargs)
