"""The graph file built on the orchestrator: what it refuses, what it checks
before it publishes, and that a server of its own is all it writes to."""

import shutil
from types import SimpleNamespace
from unittest.mock import AsyncMock

import duckdb
import pytest
from dagster import Failure, build_asset_context

from robosystems.adapters.sec.pipeline import graph_build, staging_build
from robosystems.adapters.sec.pipeline.configs import SECGraphBuildConfig
from robosystems.adapters.sec.pipeline.graph_build import differences, sec_graph_built

pytestmark = pytest.mark.unit


class FakeS3:
  def __init__(self, folder):
    self.folder = folder
    self.uploads: list[tuple[str, dict]] = []

  def _path(self, key):
    return self.folder / key.replace("/", "_")

  def head_object(self, Bucket, Key):
    return {"ContentLength": self._path(Key).stat().st_size, "ETag": '"e"'}

  def download_file(self, bucket, key, path, Config=None):
    shutil.copyfile(self._path(key), path)

  def upload_file(self, path, bucket, key, Config=None, ExtraArgs=None):
    self.uploads.append((key, ExtraArgs))
    shutil.copyfile(path, self._path(key))


@pytest.fixture
def build(tmp_path, monkeypatch):
  """The asset with a stand-in server and loader; S3 is a folder."""
  s3 = FakeS3(tmp_path / "s3")
  s3.folder.mkdir()
  for name in ("published", "fit1"):
    con = duckdb.connect(str(s3._path(f"{name}.duckdb")))
    con.execute('CREATE TABLE "Entity" AS SELECT range AS identifier FROM range(3)')
    con.close()
  state = SimpleNamespace(
    s3=s3,
    standardized=[],
    tags={"graph_build": "sec"},
    built={"Entity": 3},
    result=SimpleNamespace(
      status="success",
      error=None,
      failed_tables=[],
      table_names=["Entity"],
      total_rows=3,
      duration_ms=1000.0,
    ),
    clients=[],
    stopped=0,
    clean=True,
    registered=[],
    local_loads=[],
  )
  monkeypatch.setattr(graph_build, "shares_the_staging_folder", lambda: False)
  monkeypatch.setattr(staging_build, "shares_the_staging_folder", lambda: False)
  monkeypatch.setattr(
    "robosystems.operations.graph.shared_repository_service.register_shared_repository",
    state.registered.append,
  )
  monkeypatch.setattr(graph_build, "_s3_client", lambda: s3)
  monkeypatch.setattr(staging_build, "_run_tags", lambda context: state.tags)
  monkeypatch.setattr(staging_build, "_given_config", lambda context: {})
  monkeypatch.setattr(
    graph_build,
    "_destination",
    lambda graph_id, trial=None: {
      "bucket": "b",
      "s3_key": f"{trial or 'published'}.duckdb",
      "s3_uri": f"s3://b/{trial or 'published'}.duckdb",
    },
  )
  monkeypatch.setattr(
    graph_build,
    "_graph_destination",
    lambda graph_id, trial=None: {
      "bucket": "b",
      "s3_key": f"{trial or 'published'}.lbdb",
      "s3_uri": f"s3://b/{trial or 'published'}.lbdb",
    },
  )
  monkeypatch.setattr(graph_build.env, "DUCKDB_STAGING_PATH", str(tmp_path / "staging"))
  monkeypatch.setattr(graph_build.env, "LBUG_DATABASE_PATH", str(tmp_path / "graphs"))
  monkeypatch.setattr(graph_build, "close_and_count", lambda path: state.built)

  def standardize(context, s3, staged_file):
    # Before the server is up: nothing else has the file open.
    assert state.clients == []
    state.standardized.append(staged_file)
    return {"filings": 2}

  state.standardize = graph_build.standardize
  monkeypatch.setattr(graph_build, "standardize", standardize)

  class Server:
    def __init__(self, graphs, staging, ladybug_memory_mb):
      self.graphs = graphs

    def database_path(self, graph_id):
      return self.graphs / f"{graph_id}.lbdb"

    def wal_path(self, graph_id):
      return self.graphs / f"{graph_id}.lbdb.wal"

    async def start(self):
      self.graphs.mkdir(parents=True, exist_ok=True)
      client = SimpleNamespace(close=AsyncMock())
      state.clients.append(client)
      return client

    def stop(self):
      state.stopped += 1
      return state.clean

    def log_tail(self):
      return "the server's last words"

  class Processor:
    def __init__(self, graph_id):
      self.graph_id = graph_id

    async def materialize_from_duckdb(self, progress_callback, graph_client=None):
      if graph_client is None:
        state.local_loads.append(self.graph_id)
        return state.result
      assert graph_client is state.clients[-1]
      (tmp_path / "graphs" / f"{self.graph_id}.lbdb").write_bytes(b"graph")
      return state.result

  monkeypatch.setattr(
    "robosystems.graph_api.client.local_server.LocalGraphServer", Server
  )
  monkeypatch.setattr("robosystems.adapters.sec.XBRLDuckDBGraphProcessor", Processor)
  state.run = lambda **config: sec_graph_built(
    build_asset_context(), SECGraphBuildConfig(**config)
  )
  return state


def test_a_trial_is_built_from_a_trial_and_published_beside_the_file_in_use(build):
  result = build.run(staging_trial="fit1", trial="fit1")

  ((key, extra),) = build.s3.uploads
  assert key == "fit1.lbdb" and extra["Metadata"]["backup_type"] == "replica"
  assert result.metadata["staging_source"] == "s3://b/fit1.duckdb"
  assert result.metadata["differences"] == {}
  assert build.stopped == 1
  build.clients[0].close.assert_awaited_once()


@pytest.mark.parametrize(
  ("config", "said"),
  [
    ({}, "Name where the graph goes"),
    ({"staging_trial": "fit1", "replace_published": True}, "is a trial too"),
    ({"trial": "t", "replace_published": True}, "not both"),
  ],
)
def test_a_build_that_does_not_say_what_it_replaces_is_refused(build, config, said):
  with pytest.raises(Failure, match=said):
    build.run(**config)

  assert build.clients == [] and build.s3.uploads == []


def test_the_fetched_copy_is_standardized_before_it_is_loaded(build, tmp_path):
  result = build.run(trial="t")
  assert build.standardized == [tmp_path / "staging" / "sec.duckdb"]
  assert result.metadata["standardized"] == {"filings": 2}

  # Only the graph is published: the staging file on S3 stays as filed.
  assert [key for key, _ in build.s3.uploads] == ["t.lbdb"]


def test_replacing_the_graph_in_use_records_the_repository(build):
  build.run(replace_published=True)
  assert build.registered == ["sec"]
  assert [key for key, _ in build.s3.uploads] == ["published.lbdb"]


@pytest.mark.parametrize(
  "config",
  [{"trial": "t"}, {"graph_id": "sec_banks", "replace_published": True}],
)
def test_a_trial_and_a_graph_of_its_own_record_nothing(build, config):
  build.run(**config)
  assert build.registered == [] and len(build.s3.uploads) == 1


def test_in_development_the_local_graph_api_loads_the_graph(build, monkeypatch):
  monkeypatch.setattr(graph_build, "shares_the_staging_folder", lambda: True)
  build.tags = {}

  result = build.run()

  assert build.local_loads == ["sec"] and build.registered == ["sec"]
  assert result.metadata["published"] is False
  assert build.clients == [] and build.s3.uploads == [] and build.standardized == []


def test_a_local_load_that_lost_a_table_fails(build, monkeypatch):
  monkeypatch.setattr(graph_build, "shares_the_staging_folder", lambda: True)
  build.result.status = "partial"
  build.result.failed_tables = [{"table_name": "Fact"}]
  with pytest.raises(Failure, match="Fact"):
    build.run()


def test_a_graph_can_be_built_of_what_was_filed_alone(build):
  result = build.run(trial="t", standardize=False)
  assert build.standardized == []
  assert result.metadata["standardized"] == {}


class Batches:
  """A bucket holding fix batches, listed a page at a time."""

  def __init__(self, *keys):
    self.keys = keys

  def get_paginator(self, name):
    return self

  def paginate(self, Bucket, Prefix):
    for key in self.keys:
      yield {"Contents": [{"Key": Prefix + key, "ETag": f'"tag-{key}"'}]}
    yield {}

  def download_file(self, bucket, key, path):
    with open(path, "w") as out:
      out.write(key)


def test_every_fix_batch_is_fetched_and_named(tmp_path):
  s3 = Batches("overrides/a.parquet", "adjustments/b.parquet", "notes.txt")
  found = graph_build.fetch_fixes(s3, "b", "fixes/", tmp_path)

  assert found == {
    "overrides/a.parquet": "tag-overrides/a.parquet",
    "adjustments/b.parquet": "tag-adjustments/b.parquet",
  }
  assert (tmp_path / "overrides" / "a.parquet").exists()
  assert not (tmp_path / "notes.txt").exists()


def test_a_build_with_no_fix_batches_is_stopped(build, tmp_path):
  with pytest.raises(Failure, match="No fix batches"):
    build.standardize(build_asset_context(), Batches(), tmp_path / "sec.duckdb")


def test_a_run_outside_its_job_is_refused(build):
  build.tags = {}
  with pytest.raises(Failure, match="Launch this through its job"):
    build.run(trial="t")


def test_a_table_that_did_not_load_publishes_nothing(build):
  build.result = SimpleNamespace(
    status="partial",
    error=None,
    failed_tables=[{"table_name": "Fact"}],
    duration_ms=1.0,
  )
  with pytest.raises(Failure, match="Fact"):
    build.run(trial="t")

  assert build.s3.uploads == [] and build.stopped == 1


def test_a_graph_short_of_its_rows_never_replaces_the_file_in_use(build):
  build.built = {"Entity": 2}
  with pytest.raises(Failure, match="does not hold what was staged"):
    build.run(replace_published=True)
  assert build.s3.uploads == []


def test_a_trial_short_of_its_rows_is_published_and_says_so(build):
  build.built = {"Entity": 2}
  result = build.run(trial="t")

  assert result.metadata["differences"] == {"Entity": [3, 2]}
  assert [key for key, _ in build.s3.uploads] == ["t.lbdb"]


def test_a_graph_table_with_nothing_staged_is_no_difference_when_empty():
  staged = {"Entity": 3, "Fact": 5}
  assert differences(staged, {"Entity": 3, "Fact": 5, "Industry": 0}) == {}
  assert differences(staged, {"Entity": 3, "Fact": 4}) == {"Fact": [5, 4]}
  # A table the graph lost altogether is a difference too.
  assert differences(staged, {"Entity": 3}) == {"Fact": [5, 0]}


def test_the_job_carries_the_task_size_and_its_own_place_in_the_queue():
  from pathlib import Path

  import yaml

  from robosystems.adapters.sec.pipeline.jobs import sec_graph_build_job

  tags = sec_graph_build_job.tags
  assert tags["graph_build"] == "sec" and tags["ecs/cpu"] == "8192"
  # A run that never started is retried; a step that failed is not.
  assert tags["dagster/max_retries"] == "1"
  assert tags["dagster/retry_on_asset_or_op_failure"] == "false"
  for name in ("dagster.yaml", "dagster_prod.yaml"):
    config = yaml.safe_load((Path("dagster_home") / name).read_text())
    limits = config["run_coordinator"]["config"]["tag_concurrency_limits"]
    assert any(
      limit["key"] == "graph_build" and limit["limit"] == 1 for limit in limits
    )


def test_a_file_from_a_server_that_had_to_be_killed_is_not_published(build):
  build.clean = False
  with pytest.raises(Failure, match="did not stop when asked"):
    build.run(trial="t")
  assert build.s3.uploads == []


def test_a_graph_left_on_the_disk_is_found_before_anything_is_fetched(build, tmp_path):
  (tmp_path / "graphs").mkdir()
  (tmp_path / "graphs" / "sec.lbdb").write_bytes(b"an earlier run's")
  with pytest.raises(Failure, match="already at"):
    build.run(trial="t")
  assert not (tmp_path / "staging" / "sec.duckdb").exists()


def test_the_job_opens_on_the_nightly_build_and_takes_another():
  from dagster import validate_run_config

  from robosystems.dagster.definitions import defs

  job = defs.resolve_job_def("sec_graph_build")
  ops = validate_run_config(job)["ops"]
  staging, graph = ops["sec_staging_built"]["config"], ops["sec_graph_built"]["config"]
  assert staging["replace_published"] and graph["replace_published"]
  assert staging["graph_id"] == graph["graph_id"] == "sec"
  assert staging["start_year"] == 2024 and staging["duckdb_memory_limit"] == "48GB"

  # A step given a config takes nothing from its default.
  own = {
    "sec_staging_built": {"config": {"graph_id": "sec_banks", "start_year": 2015}},
    "sec_graph_built": {"config": {"graph_id": "sec_banks"}},
  }
  ops = validate_run_config(job, {"ops": own})["ops"]
  assert ops["sec_staging_built"]["config"]["start_year"] == 2015
  assert not any(op["config"]["replace_published"] for op in ops.values())


def test_staging_comes_before_the_graph():
  from robosystems.adapters.sec.pipeline.staging_build import sec_staging_built

  assert sec_staging_built.key in sec_graph_built.asset_deps[sec_graph_built.key]
