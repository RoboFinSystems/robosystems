"""The R2 snapshot: a compressed copy of the published graph file, the stats
counted from that file, and what stops one from shipping."""

import json
import shutil
import subprocess
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from dagster import Failure, build_asset_context

from robosystems.adapters.sec.pipeline import r2_publish, staging_build
from robosystems.adapters.sec.pipeline.r2_publish import sec_lbug_r2_published
from robosystems.dagster.assets.shared_repositories import publish

pytestmark = pytest.mark.unit

GRAPH_KEY = "graph-databases/sec.lbdb"
ARCHIVE_KEY = "downloads/sec/sec.lbdb.zst"
STATS_KEY = "downloads/sec/sec.stats.json"


class FakeStore:
  """An S3-compatible bucket kept in a folder."""

  def __init__(self, folder):
    self.folder = folder
    folder.mkdir()
    self.metadata: dict[str, dict] = {}

  def path(self, key):
    return self.folder / key.replace("/", "_")

  def head_object(self, Bucket, Key):
    if not self.path(Key).exists():
      from botocore.exceptions import ClientError

      raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
    return {
      "ContentLength": self.path(Key).stat().st_size,
      "LastModified": datetime(2026, 12, 21, 4, 0, tzinfo=UTC),
    }

  def download_file(self, bucket, key, path, Config=None):
    shutil.copyfile(self.path(key), path)

  def upload_file(self, path, bucket, key, Config=None, ExtraArgs=None):
    shutil.copyfile(path, self.path(key))
    self.metadata[key] = ExtraArgs["Metadata"]

  def put_object(self, Bucket, Key, Body, ContentType):
    self.path(Key).write_text(Body)


def _graph_file(path):
  import ladybug as lbug

  db = lbug.Database(str(path), buffer_pool_size=64 * 1024**2)
  con = lbug.Connection(db)
  for statement in (
    "CREATE NODE TABLE Entity(identifier STRING PRIMARY KEY, ticker STRING)",
    "CREATE NODE TABLE Report(identifier STRING PRIMARY KEY, form STRING, "
    "filing_date DATE)",
    "CREATE NODE TABLE Fact(identifier STRING PRIMARY KEY, numeric_value DOUBLE, "
    "value_type STRING)",
    "CREATE REL TABLE ENTITY_HAS_REPORT(FROM Entity TO Report)",
    "CREATE (:Entity {identifier: 'a', ticker: 'NVDA'})",
    "CREATE (:Entity {identifier: 'b', ticker: ''})",
    "CREATE (:Report {identifier: 'r', form: '10-K', filing_date: date('2026-02-25')})",
    "CREATE (:Fact {identifier: 'f', numeric_value: 1.5, value_type: 'inline'})",
    "CREATE (:Fact {identifier: 'g', value_type: 'external'})",
    "CREATE (:Fact {identifier: 'h', numeric_value: 1.5, value_type: 'standardized'})",
    "CHECKPOINT",
  ):
    con.execute(statement)
  con.close()
  db.close()


def _compress(command, **kwargs):
  """zstd, or a copy where the machine running the tests has none."""
  if shutil.which("zstd"):
    return REAL_RUN(command, **kwargs)
  shutil.copyfile(command[-3], command[-1])
  return SimpleNamespace(returncode=0)


REAL_RUN = subprocess.run


@pytest.fixture
def snapshot(tmp_path, monkeypatch):
  s3, r2 = FakeStore(tmp_path / "s3"), FakeStore(tmp_path / "r2")
  _graph_file(s3.path(GRAPH_KEY))
  state = SimpleNamespace(s3=s3, r2=r2, tags={"graph_build": "sec"}, records=[])

  for module in (r2_publish, staging_build):
    monkeypatch.setattr(module, "shares_the_staging_folder", lambda: False)
  monkeypatch.setattr(staging_build, "_run_tags", lambda context: state.tags)
  monkeypatch.setattr(staging_build, "_given_config", lambda context: {})
  monkeypatch.setattr(r2_publish, "_s3_client", lambda: s3)
  monkeypatch.setattr(
    r2_publish,
    "_build_s3_destination",
    lambda graph_id: {
      "bucket": "b",
      "s3_key": GRAPH_KEY,
      "s3_uri": f"s3://b/{GRAPH_KEY}",
    },
  )
  monkeypatch.setattr(r2_publish.env, "LBUG_DATABASE_PATH", str(tmp_path / "graphs"))
  monkeypatch.setattr(r2_publish, "COUNTING_BUFFER_POOL", 64 * 1024**2)
  monkeypatch.setattr(publish.env, "R2_BUCKET_NAME", "downloads")
  monkeypatch.setattr(
    publish.env, "get_r2_config", lambda: {"endpoint_url": "https://r2.example"}
  )
  monkeypatch.setattr(publish.subprocess, "run", _compress)
  monkeypatch.setattr("boto3.client", lambda *args, **kwargs: r2)
  monkeypatch.setattr(
    publish, "_upsert_r2_backup_record", lambda **kwargs: state.records.append(kwargs)
  )
  state.run = lambda: sec_lbug_r2_published(build_asset_context(), MagicMock())
  return state


def test_the_archive_is_the_published_file_and_the_stats_are_counted_from_it(
  snapshot, tmp_path
):
  published = snapshot.s3.path(GRAPH_KEY).read_bytes()
  result = snapshot.run()

  archive = snapshot.r2.path(ARCHIVE_KEY)
  if shutil.which("zstd"):
    restored = tmp_path / "restored.lbdb"
    REAL_RUN(["zstd", "-d", "-q", str(archive), "-o", str(restored)], check=True)
    assert restored.read_bytes() == published
  assert snapshot.r2.metadata[ARCHIVE_KEY]["original_size"] == str(len(published))

  written = json.loads(snapshot.r2.path(STATS_KEY).read_text())
  stats = written.pop("stats")
  assert written == {
    "graph_id": "sec",
    "archive_key": ARCHIVE_KEY,
    "compressed_size_bytes": archive.stat().st_size,
    "original_size_bytes": len(published),
    "snapshot_at": "2026-12-21T04:00:00+00:00",
  }
  assert (stats["filers"], stats["filers_with_ticker"]) == (2, 1)
  assert (stats["facts"], stats["numeric_facts"]) == (3, 2)
  assert stats["standardized_facts"] == 1
  assert stats["forms"] == {"10-K": 1}
  assert stats["coverage_start"] == stats["coverage_end"] == "2026-02-25"
  assert stats["relationship_types"] == 1

  (record,) = snapshot.records
  assert record["original_size"] == len(published)
  assert record["compressed_size"] == archive.stat().st_size
  assert result.metadata["stats_key"] == STATS_KEY


def test_a_failed_count_still_publishes_the_download_without_stats(
  snapshot, monkeypatch
):
  def fail(query):
    raise TimeoutError("count timed out")

  monkeypatch.setattr(r2_publish, "capture_snapshot_stats", fail)
  result = snapshot.run()
  assert snapshot.r2.path(ARCHIVE_KEY).exists()
  assert not snapshot.r2.path(STATS_KEY).exists()
  assert result.metadata["stats_key"] == ""


def test_an_archive_that_did_not_arrive_whole_is_not_recorded(snapshot, monkeypatch):
  head = snapshot.r2.head_object
  monkeypatch.setattr(
    snapshot.r2, "head_object", lambda **k: {**head(**k), "ContentLength": 1}
  )
  with pytest.raises(RuntimeError, match="1 bytes of"):
    snapshot.run()
  assert snapshot.records == [] and not snapshot.r2.path(STATS_KEY).exists()


def test_a_failed_compression_uploads_nothing(snapshot, monkeypatch):
  def fail(command, **kwargs):
    raise subprocess.CalledProcessError(1, command, stderr="disk full")

  monkeypatch.setattr(publish.subprocess, "run", fail)
  with pytest.raises(RuntimeError, match="disk full"):
    snapshot.run()
  assert snapshot.r2.metadata == {} and snapshot.records == []


def test_nothing_published_is_a_failure(snapshot):
  snapshot.s3.path(GRAPH_KEY).unlink()
  with pytest.raises(Failure, match="No graph file"):
    snapshot.run()


def test_no_r2_configured_is_found_before_anything_is_fetched(
  snapshot, monkeypatch, tmp_path
):
  monkeypatch.setattr(publish.env, "get_r2_config", dict)
  with pytest.raises(RuntimeError, match="R2 not configured"):
    snapshot.run()
  assert not (tmp_path / "graphs").exists()


def test_a_run_outside_its_job_is_refused(snapshot):
  snapshot.tags = {}
  with pytest.raises(Failure, match="sec_lbug_r2_publish"):
    snapshot.run()


def test_dev_skips(monkeypatch):
  monkeypatch.setattr(r2_publish, "shares_the_staging_folder", lambda: True)
  result = sec_lbug_r2_published(build_asset_context(), MagicMock())
  assert result.metadata["status"] == "skipped"


def test_the_job_waits_its_turn_behind_a_build_and_has_a_builds_disk():
  from robosystems.adapters.sec.pipeline.jobs import (
    sec_graph_build_job,
    sec_lbug_r2_publish_job,
  )

  tags, build = sec_lbug_r2_publish_job.tags, sec_graph_build_job.tags
  assert tags["graph_build"] == build["graph_build"]
  assert tags["ecs/ephemeral_storage"] == build["ecs/ephemeral_storage"]
  assert tags["ecs/run_task_kwargs"] == build["ecs/run_task_kwargs"]
