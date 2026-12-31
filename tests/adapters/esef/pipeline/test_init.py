"""What the ESEF pipeline hands to dagster/definitions.py."""

import pytest

from robosystems.adapters.esef import ESEF_GRAPH_ID
from robosystems.adapters.esef.pipeline import (
  ESEF_QUARTERS,
  get_dagster_components,
)


@pytest.mark.unit
class TestGetDagsterComponents:
  def test_seven_assets_six_jobs_and_nothing_scheduled(self):
    components = get_dagster_components()
    assert [a.key.to_user_string() for a in components["assets"]] == [
      "esef_filing_index",
      "esef_raw_filings",
      "esef_processed_filings",
      "esef_staging_built",
      "esef_graph_built",
      "esef_lbug_r2_published",
      "esef_lbug_hf_published",
    ]
    assert [j.name for j in components["jobs"]] == [
      "esef_index",
      "esef_download",
      "esef_process",
      "esef_graph_build",
      "esef_lbug_r2_publish",
      "esef_lbug_hf_publish",
    ]
    assert components["sensors"] == [] and components["schedules"] == []
    # Nothing here is handed to the shared replicas yet.
    assert "shared_replica_deps" not in components

  def test_the_build_has_its_own_place_in_the_build_queue(self):
    jobs = {job.name: job for job in get_dagster_components()["jobs"]}
    build = jobs["esef_graph_build"]
    # The queue allows one build per value, so this never waits on a sec build.
    assert build.tags["graph_build"] == "esef"
    assert "filings_index" not in build.tags

  def test_only_the_jobs_that_read_the_index_share_its_pull_tag(self):
    jobs = {job.name: job for job in get_dagster_components()["jobs"]}
    for name in ("esef_index", "esef_download"):
      assert jobs[name].tags["filings_index"] == "pull"
    # The process stage reads the raw bucket, so it may run beside a download.
    assert "filings_index" not in jobs["esef_process"].tags
    assert all(job.tags["pipeline"] == "esef" for job in jobs.values())

  def test_a_quarters_process_run_is_queued_under_that_quarter(self):
    from dagster import Definitions

    from robosystems.dagster.resources import DatabaseResource, S3Resource

    components = get_dagster_components()
    # Resolved as the deployment does: Dagster refuses a bad pairing only here.
    job = Definitions(
      assets=components["assets"],
      jobs=components["jobs"],
      resources={"s3": S3Resource(), "db": DatabaseResource()},
    ).get_job_def("esef_process")
    partitions = job.partitioned_config
    assert partitions is not None
    tags = partitions.get_tags_for_partition_key("2025-Q4", job_name=job.name)
    assert tags["esef_process"] == "2025-Q4"
    # A run launched without its partition's tags still has a value to queue on.
    assert job.tags["esef_process"] == "run"

  @pytest.mark.parametrize("name", ["dagster.yaml", "dagster_prod.yaml"])
  def test_the_run_queue_admits_one_process_run_per_quarter(self, name):
    from pathlib import Path

    import yaml

    root = Path(__file__).resolve().parents[4]
    config = yaml.safe_load((root / "dagster_home" / name).read_text())
    limits = config["run_coordinator"]["config"]["tag_concurrency_limits"]
    assert {
      "key": "esef_process",
      "limit": 1,
      "value": {"applyLimitPerUniqueValue": True},
    } in limits

  def test_the_process_job_has_the_sec_process_jobs_task(self):
    from robosystems.adapters.sec.pipeline.jobs import sec_process_job

    jobs = {job.name: job for job in get_dagster_components()["jobs"]}
    ours, theirs = jobs["esef_process"].tags, sec_process_job.tags
    sized = {key for key in theirs if key.startswith("ecs/")}
    assert "ecs/memory" in sized
    assert {key: ours.get(key) for key in sized} == {key: theirs[key] for key in sized}

  def test_quarters_start_when_the_index_did(self):
    assert ESEF_QUARTERS[0] == "2021-Q1"
    assert ESEF_GRAPH_ID == "esef"
