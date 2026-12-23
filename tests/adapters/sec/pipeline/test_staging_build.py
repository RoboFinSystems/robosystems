"""The staging database built on the orchestrator: staged whole in the run's own
process, checked and published."""

import shutil
from types import SimpleNamespace
from unittest.mock import AsyncMock

import duckdb
import pytest
from botocore.exceptions import ClientError
from dagster import Failure, build_asset_context

from robosystems.adapters.sec.pipeline import staging_build
from robosystems.adapters.sec.pipeline.configs import SECStagingBuildConfig
from robosystems.adapters.sec.pipeline.staging_build import (
  fetch_published_file,
  publish_staging_file,
  sec_staging_built,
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

  size = fetch_published_file(s3, "b", KEY, local)

  assert size == local.stat().st_size and _rows(local) == 5
  assert not local.with_suffix(".duckdb.wal").exists()


@pytest.mark.unit
def test_fetching_says_when_nothing_is_published(tmp_path):
  assert (
    fetch_published_file(FakeS3(tmp_path), "b", KEY, tmp_path / "sec.duckdb") is None
  )


@pytest.mark.unit
def test_publishing_uploads_the_file_and_says_what_it_holds(tmp_path):
  s3 = FakeS3(tmp_path)
  local = _database(tmp_path / "sec.duckdb", 4)

  published = publish_staging_file(s3, "b", KEY, local)

  assert published["s3_uri"] == f"s3://b/{KEY}"
  assert published["file_size_bytes"] == str(local.stat().st_size)
  key, extra = s3.uploads[0]
  assert key == KEY and extra["Metadata"]["backup_type"] == "duckdb_staging"
  assert extra["Metadata"]["built_by"] == "orchestrator"


class FakeProcessor:
  """Stands in for the stager: writes through the client it was given."""

  outcome = "success"
  calls: list[tuple[int, int | None]] = []
  tables: dict = {}

  def __init__(self, graph_id, staging_client):
    self.graph_id = graph_id
    self.client = staging_client

  async def stage_to_duckdb(self, **kwargs):
    assert kwargs["reset_staging"] is True
    FakeProcessor.calls.append((kwargs["start_year"], kwargs["end_year"]))
    await self.client.delete_database(self.graph_id, staging_only=True)
    if FakeProcessor.outcome == "success":
      await self.client.execute_write(
        self.graph_id, 'CREATE TABLE "Entity" AS SELECT range AS n FROM range(9)'
      )
    return SimpleNamespace(
      status=FakeProcessor.outcome,
      error=None if FakeProcessor.outcome == "success" else "Fact failed",
      table_names=["Entity"],
      tables=dict(FakeProcessor.tables),
      total_rows=2,
      duration_ms=10.0,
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
  tags = {"graph_build": "sec"}
  monkeypatch.setattr(staging_build, "_run_tags", lambda context: tags)
  monkeypatch.setattr(staging_build, "_given_config", lambda context: {})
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
def test_a_build_starts_fresh_and_replaces_the_published_file(build):
  _database(build.s3._path(KEY), 5)

  result = build.run(shared=False)

  assert FakeProcessor.calls == [(2024, None)]
  assert _rows(build.s3._path(KEY)) == 9
  assert result.metadata["published"] is True
  assert result.metadata["s3_uri"] == f"s3://b/{KEY}"
  build.released.assert_not_awaited()


@pytest.mark.unit
@pytest.mark.parametrize("years", [{"start_year": 2015}, {"end_year": 2024}])
def test_the_sec_file_is_only_replaced_over_its_own_years(build, years):
  with pytest.raises(Failure, match="graph_id of its own"):
    build.run(shared=False, **years)
  assert FakeProcessor.calls == [] and build.s3.uploads == []

  build.run(shared=False, trial="years", **years)
  assert [key for key, _ in build.s3.uploads] == [
    f"{staging_build.TRIAL_PREFIX}sec-years.duckdb"
  ]


@pytest.mark.unit
def test_another_graph_is_built_over_any_years(build):
  build.run(shared=False, graph_id="sec_banks", start_year=2015, end_year=2020)

  assert FakeProcessor.calls == [(2015, 2020)] and len(build.s3.uploads) == 1


@pytest.mark.unit
@pytest.mark.parametrize("graph_id", ["kg1a2b", "sec-banks", "../sec", "sec_"])
def test_only_sec_graphs_can_be_named(graph_id):
  with pytest.raises(ValueError):
    SECStagingBuildConfig(graph_id=graph_id)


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
  assert _rows(build.staging / "sec.duckdb") == 9
  assert result.metadata["published"] is False and build.s3.uploads == []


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
  assert _rows(build.s3._path(TRIAL_KEY)) == 9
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
    "after_staging",
    "after_checkpoint",
  }


@pytest.mark.unit
@pytest.mark.parametrize(
  ("cpuinfo", "said"),
  [
    (
      "processor\t: 0\nmodel name\t: Intel(R) Xeon(R) Platinum 8375C\n\n"
      "processor\t: 1\nmodel name\t: Intel(R) Xeon(R) Platinum 8375C\n",
      "2 x Intel(R) Xeon(R) Platinum 8375C",
    ),
    (
      "processor\t: 0\nCPU implementer\t: 0x41\nCPU part\t: 0xd40\n\n"
      "processor\t: 1\nCPU implementer\t: 0x41\nCPU part\t: 0xd40\n",
      "2 x ARM implementer 0x41 part 0xd40",
    ),
    ("processor\t: 0\n", "unknown"),
  ],
)
def test_a_build_names_the_processors_it_ran_on(tmp_path, cpuinfo, said):
  path = tmp_path / "cpuinfo"
  path.write_text(cpuinfo)

  assert staging_build.cpu_model(path) == said


@pytest.mark.unit
def test_a_machine_with_no_cpuinfo_is_unknown(tmp_path):
  assert staging_build.cpu_model(tmp_path / "missing") == "unknown"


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
def test_a_build_started_outside_its_job_is_refused(build):
  _database(build.s3._path(KEY), 5)
  build.tags.clear()

  with pytest.raises(Failure, match="Launch this through its job"):
    build.run(shared=False)

  assert FakeProcessor.calls == [] and build.s3.uploads == []


@pytest.mark.unit
@pytest.mark.parametrize(
  ("given", "said"),
  [
    ({"sec_staging_built": {"trial": "t"}}, "both steps"),
    ({"sec_graph_built": {"trial": "t"}}, "both steps"),
    (
      {"sec_staging_built": {"graph_id": "sec_banks"}, "sec_graph_built": {}},
      "different graphs",
    ),
    (
      {"sec_staging_built": {"trial": "t"}, "sec_graph_built": {"trial": "t"}},
      "staging_trial",
    ),
  ],
)
def test_steps_that_would_build_two_things_are_refused(build, monkeypatch, given, said):
  monkeypatch.setattr(staging_build, "_given_config", lambda context: given)

  with pytest.raises(Failure, match=said):
    build.run(shared=False)

  assert FakeProcessor.calls == [] and build.s3.uploads == []


@pytest.mark.unit
def test_the_nightly_config_and_a_whole_trial_are_one_build():
  from robosystems.adapters.sec.pipeline.jobs import published_build_config

  nightly = {step: op["config"] for step, op in published_build_config()["ops"].items()}
  trial = {
    "sec_staging_built": {"trial": "t"},
    "sec_graph_built": {"staging_trial": "t", "trial": "t"},
  }
  for given in ({}, nightly, trial):
    assert staging_build._two_builds_in_one(given) == ""


@pytest.mark.unit
def test_the_config_a_run_was_given_is_read_off_the_run():
  ops = {"sec_staging_built": {"config": {"trial": "t"}}}
  run = SimpleNamespace(asset_selection=None, run_config={"ops": ops})
  context = SimpleNamespace(run=run)
  assert staging_build._given_config(context) == {"sec_staging_built": {"trial": "t"}}

  # One step launched alone needs no config for the other.
  run.asset_selection = {"sec_staging_built"}
  assert staging_build._given_config(context) == {}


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
def test_a_build_that_passed_a_table_over_publishes_nothing(build):
  _database(build.s3._path(KEY), 5)
  FakeProcessor.tables = {"Label": SimpleNamespace(skipped=True)}

  with pytest.raises(Failure, match="no files for Label"):
    build.run(shared=False)

  assert build.s3.uploads == [] and _rows(build.s3._path(KEY)) == 5


@pytest.mark.unit
def test_a_table_only_the_standardization_fills_may_be_empty(build):
  FakeProcessor.tables = {
    name: SimpleNamespace(skipped=True) for name in staging_build.MAY_BE_EMPTY
  }

  build.run(shared=False)

  assert _rows(build.s3._path(KEY)) == 9


@pytest.mark.unit
def test_a_built_file_missing_a_needed_table_publishes_nothing(build, monkeypatch):
  _database(build.s3._path(KEY), 5)
  monkeypatch.setattr(staging_build, "REQUIRED_TABLES", ["Entity", "Fact"])

  with pytest.raises(Failure, match="no rows in Fact"):
    build.run(shared=False)

  assert build.s3.uploads == []


@pytest.mark.unit
def test_the_tables_the_stager_builds_itself_are_not_tables_lost(build):
  # The industry tables have no processed files: the stager makes them from
  # the framework's own, after the rest is staged.
  FakeProcessor.tables = {
    "Industry": SimpleNamespace(skipped=True),
    "ENTITY_HAS_INDUSTRY": SimpleNamespace(skipped=True),
  }

  build.run(shared=False)

  assert _rows(build.s3._path(KEY)) == 9


@pytest.mark.unit
def test_a_build_uses_every_cpu_of_its_task_unless_told_how_many(build, monkeypatch):
  from robosystems.graph_api.core.duckdb import pool

  seen: list[int | None] = []
  real = FakeProcessor.stage_to_duckdb

  async def watching(self, **kwargs):
    seen.append(pool._threads_override)
    return await real(self, **kwargs)

  monkeypatch.setattr(FakeProcessor, "stage_to_duckdb", watching)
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
