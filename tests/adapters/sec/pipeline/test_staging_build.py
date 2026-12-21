"""The staging database built on the orchestrator: fetched, staged into in the
run's own process, published, and handed to the graph instance."""

import shutil
from types import SimpleNamespace
from unittest.mock import AsyncMock

import duckdb
import pytest
from botocore.exceptions import ClientError
from dagster import Failure, build_asset_context

from robosystems.adapters.sec.pipeline import staging_build
from robosystems.adapters.sec.pipeline.configs import (
  SECStagingBuildConfig,
  SECStagingRestoreConfig,
)
from robosystems.adapters.sec.pipeline.staging_build import (
  fetch_staging_file,
  publish_staging_file,
  sec_staging_built,
  sec_staging_restored,
)
from robosystems.graph_api.core.duckdb import pool as pool_module


class FakeS3:
  """A bucket as a folder."""

  def __init__(self, root):
    self.root = root
    self.uploads: list[tuple[str, dict]] = []

  def _path(self, key):
    return self.root / key.replace("/", "__")

  def head_object(self, Bucket, Key):
    path = self._path(Key)
    if not path.exists():
      raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
    return {"ContentLength": path.stat().st_size, "ETag": '"e1"'}

  def download_file(self, Bucket, Key, Filename, Config=None):
    shutil.copyfile(self._path(Key), Filename)

  def upload_file(self, Filename, Bucket, Key, Config=None, ExtraArgs=None):
    shutil.copyfile(Filename, self._path(Key))
    self.uploads.append((Key, ExtraArgs or {}))


def _database(path, rows):
  con = duckdb.connect(str(path))
  con.execute(f'CREATE TABLE "Entity" AS SELECT range AS n FROM range({rows})')
  con.close()
  return path


def _rows(path):
  con = duckdb.connect(str(path), read_only=True)
  try:
    return con.execute('SELECT count(*) FROM "Entity"').fetchone()[0]
  finally:
    con.close()


KEY = "shared-repositories/databases/sec.duckdb"
TRIAL_KEY = "shared-repositories/staging-builds/sec-fit1.duckdb"


def _fake_destination(graph_id, trial=None):
  key = (
    f"shared-repositories/staging-builds/{graph_id}-{trial}.duckdb" if trial else KEY
  )
  return {"bucket": "b", "s3_key": key, "s3_uri": f"s3://b/{key}"}


@pytest.mark.unit
def test_fetching_replaces_a_file_and_log_left_on_the_disk(tmp_path):
  s3 = FakeS3(tmp_path)
  _database(s3._path(KEY), 5)
  local = tmp_path / "staging" / "sec.duckdb"
  _database(tmp_path / "old.duckdb", 1)
  local.parent.mkdir()
  shutil.copyfile(tmp_path / "old.duckdb", local)
  local.with_suffix(".duckdb.wal").write_bytes(b"stale")

  size = fetch_staging_file(s3, "b", KEY, local)

  assert size == local.stat().st_size and _rows(local) == 5
  assert not local.with_suffix(".duckdb.wal").exists()


@pytest.mark.unit
def test_fetching_says_when_nothing_is_published(tmp_path):
  assert fetch_staging_file(FakeS3(tmp_path), "b", KEY, tmp_path / "sec.duckdb") is None


@pytest.mark.unit
def test_publishing_uploads_the_file_and_says_what_it_holds(tmp_path):
  s3 = FakeS3(tmp_path)
  local = _database(tmp_path / "sec.duckdb", 4)

  published = publish_staging_file(s3, "b", KEY, local, "incremental")

  assert published["s3_uri"] == f"s3://b/{KEY}"
  assert published["file_size_bytes"] == str(local.stat().st_size)
  key, extra = s3.uploads[0]
  assert key == KEY and extra["Metadata"]["build_mode"] == "incremental"
  assert extra["Metadata"]["built_by"] == "orchestrator"


class FakeProcessor:
  """Stands in for the stager: writes through the client it was given."""

  outcome = "success"
  calls: list[str] = []
  tables: dict = {}

  def __init__(self, graph_id, staging_client):
    self.graph_id = graph_id
    self.client = staging_client

  async def _stage(self, name, sql):
    FakeProcessor.calls.append(name)
    if FakeProcessor.outcome == "success":
      await self.client.execute_write(self.graph_id, sql)
    return SimpleNamespace(
      status=FakeProcessor.outcome,
      error=None if FakeProcessor.outcome == "success" else "Fact failed",
      table_names=["Entity"],
      tables=dict(FakeProcessor.tables),
      total_rows=2,
      duration_ms=10.0,
    )

  async def stage_incremental_to_duckdb(self, year, quarter, progress_callback):
    return await self._stage(
      "incremental", 'INSERT INTO "Entity" SELECT 100 + range FROM range(2)'
    )

  async def stage_to_duckdb(self, **kwargs):
    assert kwargs["reset_staging"] is True
    await self.client.delete_database(self.graph_id, staging_only=True)
    return await self._stage(
      "full", 'CREATE TABLE "Entity" AS SELECT range AS n FROM range(9)'
    )


@pytest.fixture
def build(tmp_path, monkeypatch):
  """The build asset on a scratch staging folder, with a folder for S3."""
  staging = tmp_path / "staging"
  monkeypatch.setattr(pool_module, "_duckdb_pool", None)
  monkeypatch.setattr(
    "robosystems.graph_api.client.local_staging.env.DUCKDB_STAGING_PATH", str(staging)
  )
  monkeypatch.setattr(
    "robosystems.adapters.sec.XBRLDuckDBGraphProcessor", FakeProcessor
  )
  FakeProcessor.outcome = "success"
  FakeProcessor.calls = []
  FakeProcessor.tables = {}
  monkeypatch.setattr(staging_build, "REQUIRED_TABLES", ["Entity"])
  tags = {"staging_db": "sec"}
  monkeypatch.setattr(staging_build, "_run_tags", lambda context: tags)
  s3 = FakeS3(tmp_path)
  monkeypatch.setattr(staging_build, "_s3_client", lambda: s3)
  monkeypatch.setattr(staging_build, "_destination", _fake_destination)
  released = AsyncMock(return_value={"message": "released", "duckdb_released": True})
  monkeypatch.setattr(
    "robosystems.graph_api.client.factory.release_graph_memory", released
  )

  def run(shared: bool, **config):
    monkeypatch.setattr(staging_build, "shares_the_staging_folder", lambda: shared)
    if not shared:
      config.setdefault("duckdb_memory_limit", "1GB")
      if "trial" not in config:
        config.setdefault("replace_published", True)
    return sec_staging_built(build_asset_context(), SECStagingBuildConfig(**config))

  return SimpleNamespace(run=run, s3=s3, staging=staging, released=released, tags=tags)


@pytest.mark.unit
def test_an_incremental_build_fetches_adds_and_publishes(build):
  _database(build.s3._path(KEY), 5)

  result = build.run(shared=False)

  assert FakeProcessor.calls == ["incremental"]
  assert _rows(build.s3._path(KEY)) == 7
  assert result.metadata["published"] is True
  assert result.metadata["s3_uri"] == f"s3://b/{KEY}"
  build.released.assert_not_awaited()


@pytest.mark.unit
def test_an_incremental_build_needs_a_published_file(build):
  with pytest.raises(Failure, match="run a full build first"):
    build.run(shared=False)

  assert FakeProcessor.calls == [] and build.s3.uploads == []


@pytest.mark.unit
def test_a_full_build_starts_fresh_and_fetches_nothing(build):
  _database(build.s3._path(KEY), 5)

  build.run(shared=False, mode="full")

  assert FakeProcessor.calls == ["full"]
  assert _rows(build.s3._path(KEY)) == 9


@pytest.mark.unit
@pytest.mark.parametrize("outcome", ["partial", "error"])
def test_a_build_that_did_not_stage_everything_publishes_nothing(build, outcome):
  _database(build.s3._path(KEY), 5)
  FakeProcessor.outcome = outcome

  with pytest.raises(Failure, match=f"Staging build {outcome}"):
    build.run(shared=False)

  assert build.s3.uploads == [] and _rows(build.s3._path(KEY)) == 5


@pytest.mark.unit
def test_a_shared_folder_is_built_in_place_after_the_graph_api_lets_go(build):
  build.staging.mkdir()
  _database(build.staging / "sec.duckdb", 5)

  result = build.run(shared=True)

  build.released.assert_awaited_once_with("sec", target="duckdb")
  assert _rows(build.staging / "sec.duckdb") == 7
  assert result.metadata["published"] is False and build.s3.uploads == []


@pytest.fixture
def restore(monkeypatch):
  client = SimpleNamespace(
    restore_staging_with_sse=AsyncMock(
      return_value={"status": "completed", "result": {"table_count": 38}}
    ),
    close=AsyncMock(),
  )
  monkeypatch.setattr(
    "robosystems.graph_api.client.factory.get_graph_client_for_sec_ingestion",
    AsyncMock(return_value=client),
  )
  monkeypatch.setattr(staging_build, "_destination", _fake_destination)
  tags = {"staging_db": "sec"}
  monkeypatch.setattr(staging_build, "_run_tags", lambda context: tags)
  busy = "robosystems.middleware.graph.instance_busy."
  begin = AsyncMock(return_value="lease-1")
  end = AsyncMock()
  monkeypatch.setattr(
    busy + "resolve_instance_id_for_graph", AsyncMock(return_value="i-1")
  )
  monkeypatch.setattr(busy + "begin_destructive_op", begin)
  monkeypatch.setattr(busy + "end_destructive_op", end)

  def run(shared: bool, **config):
    monkeypatch.setattr(staging_build, "shares_the_staging_folder", lambda: shared)
    return sec_staging_restored(
      build_asset_context(), SECStagingRestoreConfig(**config)
    )

  return SimpleNamespace(run=run, client=client, tags=tags, begin=begin, end=end)


@pytest.mark.unit
def test_the_instance_is_asked_for_the_published_file_and_its_tables(restore):
  result = restore.run(shared=False)

  restore.client.restore_staging_with_sse.assert_awaited_once_with(
    graph_id="sec",
    s3_source={"bucket": "b", "key": KEY},
    required_tables=staging_build.REQUIRED_TABLES,
    timeout=3600,
  )
  restore.client.close.assert_awaited_once()
  assert result.metadata["status"] == "restored"
  assert result.metadata["table_count"] == 38


@pytest.mark.unit
def test_a_refused_file_fails_the_run(restore):
  restore.client.restore_staging_with_sse.return_value = {
    "status": "failed",
    "error": "has no table Fact",
  }

  with pytest.raises(Failure, match="has no table Fact"):
    restore.run(shared=False)

  restore.client.close.assert_awaited_once()


@pytest.mark.unit
def test_a_shared_folder_needs_no_restore(restore):
  result = restore.run(shared=True)

  assert result.metadata["status"] == "skipped"
  restore.client.restore_staging_with_sse.assert_not_awaited()


@pytest.mark.unit
def test_a_shared_file_the_graph_api_keeps_is_not_written(build):
  build.staging.mkdir()
  _database(build.staging / "sec.duckdb", 5)
  build.released.return_value = {"duckdb_released": False, "message": "Release failed"}

  with pytest.raises(Failure, match="did not release the staging file"):
    build.run(shared=True)

  assert FakeProcessor.calls == [] and _rows(build.staging / "sec.duckdb") == 5


@pytest.mark.unit
def test_a_trial_build_leaves_the_published_file_alone(build):
  _database(build.s3._path(KEY), 5)

  result = build.run(shared=False, trial="fit1")

  assert _rows(build.s3._path(KEY)) == 5
  assert _rows(build.s3._path(TRIAL_KEY)) == 7
  assert result.metadata["s3_key"] == TRIAL_KEY and result.metadata["trial"] == "fit1"


@pytest.mark.unit
def test_the_memory_limit_in_force_before_the_build_is_put_back(build):
  from robosystems.graph_api.core.duckdb.pool import (
    get_duckdb_memory_override,
    set_duckdb_memory_override,
  )

  _database(build.s3._path(KEY), 5)
  set_duckdb_memory_override("3GB", "sec")
  try:
    build.run(shared=False, duckdb_memory_limit="48GB")
    assert get_duckdb_memory_override("sec") == "3GB"
  finally:
    set_duckdb_memory_override(None, "sec")


@pytest.mark.unit
def test_a_build_reports_the_free_disk_it_saw(build):
  _database(build.s3._path(KEY), 5)

  result = build.run(shared=False)

  assert set(result.metadata["free_disk_gb"]) == {
    "start",
    "after_fetch",
    "after_staging",
    "after_checkpoint",
  }


@pytest.mark.unit
@pytest.mark.parametrize("limit", ["48G", "lots", "2TB"])
def test_a_memory_limit_duckdb_sizing_cannot_read_is_refused(limit):
  with pytest.raises(ValueError):
    SECStagingBuildConfig(duckdb_memory_limit=limit)


@pytest.mark.unit
def test_memory_limits_are_read_in_megabytes():
  assert staging_build._limit_mb("48GB") == 48 * 1024
  assert staging_build._limit_mb("512MB") == 512
  assert staging_build._limit_mb(None) is None


@pytest.mark.unit
def test_a_trial_restore_takes_the_trial_file(restore):
  restore.run(shared=False, trial="fit1", promote_trial=True)

  _, kwargs = restore.client.restore_staging_with_sse.await_args
  assert kwargs["s3_source"] == {"bucket": "b", "key": TRIAL_KEY}


@pytest.mark.unit
def test_a_trial_sits_under_its_own_prefix(monkeypatch):
  monkeypatch.setattr(
    "robosystems.dagster.assets.shared_repositories.publish"
    "._build_duckdb_s3_destination",
    lambda graph_id: {"bucket": "b", "s3_key": KEY, "s3_uri": f"s3://b/{KEY}"},
  )

  assert staging_build._destination("sec")["s3_key"] == KEY
  assert staging_build._destination("sec", "fit1") == {
    "bucket": "b",
    "s3_key": TRIAL_KEY,
    "s3_uri": f"s3://b/{TRIAL_KEY}",
  }


@pytest.mark.unit
def test_build_and_restore_queue_on_the_same_staging_file():
  from pathlib import Path

  import yaml

  from robosystems.adapters.sec.pipeline.jobs import (
    sec_staging_build_job,
    sec_staging_restore_job,
  )

  assert sec_staging_build_job.tags["staging_db"] == "sec"
  assert sec_staging_restore_job.tags["staging_db"] == "sec"
  for name in ("dagster.yaml", "dagster_prod.yaml"):
    config = yaml.safe_load((Path("dagster_home") / name).read_text())
    limits = config["run_coordinator"]["config"]["tag_concurrency_limits"]
    assert {
      "key": "staging_db",
      "limit": 1,
      "value": {"applyLimitPerUniqueValue": True},
    } in limits


@pytest.mark.unit
def test_the_instance_jobs_that_use_the_file_queue_with_a_restore():
  from robosystems.adapters.sec.pipeline import jobs

  for job in (
    jobs.sec_stage_job,
    jobs.sec_incremental_stage_job,
    jobs.sec_materialize_job,
    jobs.sec_staged_materialize_job,
    jobs.sec_duckdb_s3_publish_job,
  ):
    assert job.tags["staging_db"] == "sec", job.name
  assert "staging_db" not in jobs.sec_historical_duckdb_s3_publish_job.tags


@pytest.mark.unit
def test_a_build_started_outside_its_job_is_refused(build):
  _database(build.s3._path(KEY), 5)
  build.tags.clear()

  with pytest.raises(Failure, match="Launch this through its job"):
    build.run(shared=False)

  assert FakeProcessor.calls == [] and build.s3.uploads == []


@pytest.mark.unit
def test_a_build_with_no_memory_limit_is_refused(build):
  _database(build.s3._path(KEY), 5)

  with pytest.raises(Failure, match="duckdb_memory_limit is required"):
    build.run(shared=False, duckdb_memory_limit=None)

  assert FakeProcessor.calls == []


@pytest.mark.unit
def test_a_build_that_names_no_destination_is_refused(build):
  _database(build.s3._path(KEY), 5)

  with pytest.raises(Failure, match="Name where the file goes"):
    build.run(shared=False, replace_published=False)

  assert FakeProcessor.calls == [] and _rows(build.s3._path(KEY)) == 5


@pytest.mark.unit
def test_one_year_cannot_replace_the_published_file(build):
  with pytest.raises(Failure, match="one year"):
    build.run(shared=False, mode="full", year=2025)

  build.run(shared=False, mode="full", year=2025, trial="y2025")
  assert _rows(build.s3._path(f"{staging_build.TRIAL_PREFIX}sec-y2025.duckdb")) == 9


@pytest.mark.unit
def test_a_full_build_that_passed_a_table_over_publishes_nothing(build):
  _database(build.s3._path(KEY), 5)
  FakeProcessor.tables = {"Label": SimpleNamespace(skipped=True)}

  with pytest.raises(Failure, match="no files for Label"):
    build.run(shared=False, mode="full")

  assert build.s3.uploads == [] and _rows(build.s3._path(KEY)) == 5


@pytest.mark.unit
def test_a_table_only_the_standardization_fills_may_be_empty(build):
  FakeProcessor.tables = {
    name: SimpleNamespace(skipped=True) for name in staging_build.MAY_BE_EMPTY
  }

  build.run(shared=False, mode="full")

  assert _rows(build.s3._path(KEY)) == 9


@pytest.mark.unit
def test_an_incremental_build_may_pass_a_table_over(build):
  _database(build.s3._path(KEY), 5)
  FakeProcessor.tables = {"Label": SimpleNamespace(skipped=True)}

  build.run(shared=False)

  assert _rows(build.s3._path(KEY)) == 7


@pytest.mark.unit
def test_a_built_file_missing_a_needed_table_publishes_nothing(build, monkeypatch):
  _database(build.s3._path(KEY), 5)
  monkeypatch.setattr(staging_build, "REQUIRED_TABLES", ["Entity", "Fact"])

  with pytest.raises(Failure, match="no table Fact"):
    build.run(shared=False)

  assert build.s3.uploads == []


@pytest.mark.unit
def test_a_restore_started_outside_its_job_is_refused(restore):
  restore.tags.clear()

  with pytest.raises(Failure, match="Launch this through its job"):
    restore.run(shared=False)

  restore.client.restore_staging_with_sse.assert_not_awaited()


@pytest.mark.unit
def test_a_trial_is_not_restored_unless_that_is_meant(restore):
  with pytest.raises(Failure, match="promote_trial"):
    restore.run(shared=False, trial="fit1")

  restore.client.restore_staging_with_sse.assert_not_awaited()


@pytest.mark.unit
def test_the_instance_is_marked_busy_for_the_restore(restore):
  restore.client.restore_staging_with_sse.side_effect = RuntimeError("cut off")

  with pytest.raises(RuntimeError):
    restore.run(shared=False)

  restore.begin.assert_awaited_once_with("i-1", "staging_restore")
  restore.end.assert_awaited_once_with("i-1", "lease-1")


@pytest.mark.unit
def test_the_tables_the_stager_builds_itself_are_not_tables_lost(build):
  # The industry tables have no processed files: the stager makes them from
  # the framework's own, after the rest is staged.
  FakeProcessor.tables = {
    "Industry": SimpleNamespace(skipped=True),
    "ENTITY_HAS_INDUSTRY": SimpleNamespace(skipped=True),
  }

  build.run(shared=False, mode="full")

  assert _rows(build.s3._path(KEY)) == 9


@pytest.mark.unit
def test_a_build_uses_every_cpu_of_its_task_unless_told_how_many(build, monkeypatch):
  from robosystems.graph_api.core.duckdb import pool

  seen: list[int | None] = []
  real = FakeProcessor._stage

  async def watching(self, name, sql):
    seen.append(pool._threads_override)
    return await real(self, name, sql)

  monkeypatch.setattr(FakeProcessor, "_stage", watching)
  monkeypatch.setattr(staging_build.os, "cpu_count", lambda: 8)
  _database(build.s3._path(KEY), 5)

  build.run(shared=False)
  build.run(shared=False, duckdb_threads=3)

  assert seen == [8, 3]
  # Put back when the build ends, as the memory limit is.
  assert pool._threads_override is None


@pytest.mark.unit
def test_a_build_says_what_it_used_of_its_task(build):
  _database(build.s3._path(KEY), 5)

  result = build.run(shared=False)

  assert set(result.metadata["usage"]) == {
    "cpus",
    "peak_memory_gb",
    "peak_cpu_percent",
    "mean_cpu_percent",
  }


@pytest.mark.unit
def test_usage_is_sampled_while_the_work_runs():
  import time

  with staging_build.Usage(seconds=0.01) as usage:
    time.sleep(0.1)

  assert usage.summary()["peak_memory_gb"] > 0
