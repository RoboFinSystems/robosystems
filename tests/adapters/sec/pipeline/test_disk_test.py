"""The disk test runs in the graph build's own task and leaves nothing behind."""

import pytest
from dagster import build_op_context

from robosystems.adapters.sec.pipeline.disk_test import (
  READERS,
  DiskTestConfig,
  measure_build_disks,
)
from robosystems.adapters.sec.pipeline.jobs import (
  sec_graph_build_disk_test_job,
  sec_graph_build_job,
)
from robosystems.config import env


@pytest.mark.unit
def test_both_disks_are_measured_and_left_as_they_were(tmp_path, monkeypatch):
  build, own = tmp_path / "build", tmp_path / "own"
  own.mkdir()
  monkeypatch.setattr(env, "DUCKDB_STAGING_PATH", str(build))
  monkeypatch.setattr(
    "robosystems.adapters.sec.pipeline.disk_test.gettempdir", lambda: str(own)
  )

  found = measure_build_disks(
    build_op_context(), DiskTestConfig(gigabytes=0.01, seconds=0.05)
  )

  assert set(found) == {"build", "own"}
  for disk in found.values():
    assert set(disk) == {
      "write_mib_per_second",
      "reads_per_second_one_reader",
      f"reads_per_second_{READERS}_readers",
    }
    assert all(value > 0 for value in disk.values())
  assert not list(build.iterdir()) and not list(own.iterdir())


@pytest.mark.unit
def test_it_runs_in_the_task_a_build_runs_in():
  """What a disk sustains goes by the size of the task it is attached to."""

  def task(job):
    return {k: v for k, v in job.tags.items() if k.startswith("ecs/")}

  assert task(sec_graph_build_disk_test_job) == task(sec_graph_build_job)
  assert task(sec_graph_build_disk_test_job)["ecs/cpu"] == "8192"
