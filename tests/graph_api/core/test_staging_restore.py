"""The staging restore: a database built off the instance replaces the one in
place only once it has been downloaded whole and checked."""

import asyncio
import shutil
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock

import duckdb
import pytest

from robosystems.graph_api.core.duckdb.pool import DuckDBConnectionPool
from robosystems.graph_api.core.staging_restore import (
  LockLost,
  StagingRestoreService,
)


def _database(path: Path, tables: dict[str, int]) -> Path:
  con = duckdb.connect(str(path))
  for name, rows in tables.items():
    con.execute(f'CREATE TABLE "{name}" AS SELECT range AS n FROM range({rows})')
  con.close()
  return path


class FakeS3:
  """Serves one local file as an S3 object."""

  def __init__(self, source: Path, size: int | None = None, during=None):
    self.source = source
    self.size = size
    self.during = during

  def head_object(self, Bucket, Key):
    return {
      "ContentLength": self.size or self.source.stat().st_size,
      "ETag": '"abc123"',
      "LastModified": datetime(2026, 12, 20, tzinfo=UTC),
    }

  def download_file(self, Bucket, Key, Filename, Config=None, Callback=None):
    shutil.copyfile(self.source, Filename)
    if self.during:
      self.during()
    if Callback:
      Callback(self.source.stat().st_size)


@pytest.fixture
def staging(tmp_path):
  base = tmp_path / "staging"
  pool = DuckDBConnectionPool(base_path=str(base))
  yield pool
  pool.close_all_connections()


def _service(pool, s3, **kwargs):
  tasks = AsyncMock()
  return StagingRestoreService(
    duckdb_pool=pool, task_manager=tasks, s3_client=s3, **kwargs
  )


def _rows(pool, table):
  with pool.get_connection("sec") as conn:
    return conn.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0]


SOURCE = {"bucket": "b", "key": "shared/sec.duckdb"}


@pytest.mark.unit
@pytest.mark.asyncio
async def test_the_new_file_replaces_the_one_in_place(staging, tmp_path):
  _database(staging.base_path / "sec.duckdb", {"Fact": 3})
  assert _rows(staging, "Fact") == 3  # a pooled connection holds the old file
  built = _database(tmp_path / "built.duckdb", {"Fact": 7, "Standardized": 2})

  result = await _service(staging, FakeS3(built)).execute_restore(
    "t1", "sec", SOURCE, required_tables=["Fact", "Standardized"]
  )

  assert result["status"] == "success" and result["table_count"] == 2
  assert result["s3_uri"] == "s3://b/shared/sec.duckdb"
  assert result["source_etag"] == "abc123"
  assert _rows(staging, "Fact") == 7 and _rows(staging, "Standardized") == 2
  assert not (staging.base_path / "sec.duckdb.incoming").exists()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_the_task_names_the_stage_it_is_in(staging, tmp_path):
  built = _database(tmp_path / "built.duckdb", {"Fact": 7})
  service = _service(staging, FakeS3(built))

  await service.execute_restore("t1", "sec", SOURCE)
  await asyncio.sleep(0.05)  # the stage notes are sent from the worker thread

  stages = [
    call.kwargs["metadata"]["stage"]
    for call in service.task_manager.update_task.await_args_list
  ]
  assert stages == ["downloading", "verifying", "switching"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_graph_with_no_staging_file_yet_gets_one(staging, tmp_path):
  built = _database(tmp_path / "built.duckdb", {"Fact": 4})
  await _service(staging, FakeS3(built)).execute_restore("t1", "sec", SOURCE)
  assert _rows(staging, "Fact") == 4


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_file_missing_a_required_table_leaves_the_old_one(staging, tmp_path):
  _database(staging.base_path / "sec.duckdb", {"Fact": 3})
  built = _database(tmp_path / "built.duckdb", {"Fact": 7})

  with pytest.raises(ValueError, match="no table Standardized"):
    await _service(staging, FakeS3(built)).execute_restore(
      "t1", "sec", SOURCE, required_tables=["Fact", "Standardized"]
    )

  assert _rows(staging, "Fact") == 3
  assert not (staging.base_path / "sec.duckdb.incoming").exists()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_file_that_is_no_database_leaves_the_old_one(staging, tmp_path):
  _database(staging.base_path / "sec.duckdb", {"Fact": 3})
  other = tmp_path / "built.duckdb"
  other.write_text("not a database")

  with pytest.raises(ValueError, match="not a readable DuckDB database"):
    await _service(staging, FakeS3(other)).execute_restore("t1", "sec", SOURCE)

  assert _rows(staging, "Fact") == 3


@pytest.mark.unit
@pytest.mark.asyncio
async def test_an_empty_database_is_refused(staging, tmp_path):
  _database(staging.base_path / "sec.duckdb", {"Fact": 3})
  built = _database(tmp_path / "built.duckdb", {})

  with pytest.raises(ValueError, match="holds no tables"):
    await _service(staging, FakeS3(built)).execute_restore("t1", "sec", SOURCE)

  assert _rows(staging, "Fact") == 3


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_short_download_is_refused(staging, tmp_path):
  _database(staging.base_path / "sec.duckdb", {"Fact": 3})
  built = _database(tmp_path / "built.duckdb", {"Fact": 7})
  s3 = FakeS3(built, size=built.stat().st_size + 1)

  with pytest.raises(OSError, match="Downloaded"):
    await _service(staging, s3).execute_restore("t1", "sec", SOURCE)

  assert _rows(staging, "Fact") == 3


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_file_larger_than_the_free_space_is_not_downloaded(
  staging, tmp_path, monkeypatch
):
  _database(staging.base_path / "sec.duckdb", {"Fact": 3})
  built = _database(tmp_path / "built.duckdb", {"Fact": 7})
  s3 = FakeS3(built)
  s3.download_file = None  # would fail the test if it were called
  monkeypatch.setattr(
    "robosystems.graph_api.core.staging_restore.shutil.disk_usage",
    # Room for the file itself, but not for the reserve kept beside it.
    lambda _path: shutil._ntuple_diskusage(0, 0, built.stat().st_size),
  )

  with pytest.raises(OSError, match="both must fit"):
    await _service(staging, s3).execute_restore("t1", "sec", SOURCE)

  assert _rows(staging, "Fact") == 3


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_part_left_by_a_dead_run_is_overwritten(staging, tmp_path):
  staging.base_path.mkdir(parents=True, exist_ok=True)
  (staging.base_path / "sec.duckdb.incoming").write_text("half a download")
  built = _database(tmp_path / "built.duckdb", {"Fact": 5})

  await _service(staging, FakeS3(built)).execute_restore("t1", "sec", SOURCE)

  assert _rows(staging, "Fact") == 5


class FakeLock:
  def __init__(self, holds: bool):
    self.holds = holds
    self.extended = threading.Event()

  async def extend(self):
    self.extended.set()
    return self.holds


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_lost_lock_stops_the_switch(staging, tmp_path):
  _database(staging.base_path / "sec.duckdb", {"Fact": 3})
  built = _database(tmp_path / "built.duckdb", {"Fact": 7})
  lock = FakeLock(holds=False)

  def until_the_lock_is_found_gone():
    lock.extended.wait(5)
    time.sleep(0.2)

  s3 = FakeS3(built, during=until_the_lock_is_found_gone)

  service = _service(staging, s3, lock_refresh_seconds=0.01)
  with pytest.raises(LockLost):
    await service.execute_restore("t1", "sec", SOURCE, lock=lock)

  assert _rows(staging, "Fact") == 3
  assert not (staging.base_path / "sec.duckdb.incoming").exists()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_held_lock_is_refreshed_and_the_switch_goes_ahead(staging, tmp_path):
  built = _database(tmp_path / "built.duckdb", {"Fact": 7})
  lock = FakeLock(holds=True)
  s3 = FakeS3(built, during=lambda: lock.extended.wait(5))

  service = _service(staging, s3, lock_refresh_seconds=0.01)
  await service.execute_restore("t1", "sec", SOURCE, lock=lock)

  assert lock.extended.is_set() and _rows(staging, "Fact") == 7


@pytest.mark.unit
def test_replacing_a_database_removes_the_old_write_ahead_log(staging, tmp_path):
  _database(staging.base_path / "sec.duckdb", {"Fact": 3})
  wal = staging.base_path / "sec.duckdb.wal"
  wal.write_bytes(b"left by the old file")
  incoming = _database(staging.base_path / "sec.duckdb.incoming", {"Fact": 9})

  path = staging.replace_database("sec", incoming)

  assert path == staging.base_path / "sec.duckdb"
  assert not wal.exists() and not incoming.exists()
  assert _rows(staging, "Fact") == 9


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_transfer_part_left_by_a_dead_run_is_removed(staging, tmp_path):
  staging.base_path.mkdir(parents=True, exist_ok=True)
  part = staging.base_path / "sec.duckdb.incoming.A1b2C3d4"
  part.write_text("half a download")
  other = staging.base_path / "sec_historical.duckdb.incoming.A1b2C3d4"
  other.write_text("another graph's")
  built = _database(tmp_path / "built.duckdb", {"Fact": 5})

  await _service(staging, FakeS3(built)).execute_restore("t1", "sec", SOURCE)

  assert not part.exists() and other.exists()
  assert _rows(staging, "Fact") == 5


class LentLock:
  """A lock its owner lets go of once the file is down."""

  def __init__(self):
    self.released = False

  async def extend(self):
    return not self.released


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_lock_let_go_after_the_download_stops_the_switch(staging, tmp_path):
  _database(staging.base_path / "sec.duckdb", {"Fact": 3})
  built = _database(tmp_path / "built.duckdb", {"Fact": 7})
  lock = LentLock()

  def let_go():
    lock.released = True

  # The refresh is an hour off: only the look before the switch can see it.
  service = _service(staging, FakeS3(built, during=let_go), lock_refresh_seconds=3600)
  with pytest.raises(LockLost, match="before the switch"):
    await service.execute_restore("t1", "sec", SOURCE, lock=lock)

  assert _rows(staging, "Fact") == 3


@pytest.mark.unit
@pytest.mark.asyncio
async def test_each_stage_keeps_what_the_task_already_says(staging, tmp_path):
  built = _database(tmp_path / "built.duckdb", {"Fact": 5})
  service = _service(staging, FakeS3(built))

  await service.execute_restore("t1", "sec", SOURCE)

  stages = [
    call.kwargs["metadata"] for call in service.task_manager.update_task.await_args_list
  ]
  assert [m["stage"] for m in stages] == ["downloading", "verifying", "switching"]
  assert all(m["graph_id"] == "sec" and m["started_at"] for m in stages)
