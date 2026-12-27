"""What the ESEF pipeline hands to dagster/definitions.py."""

import pytest

from robosystems.adapters.esef import ESEF_GRAPH_ID
from robosystems.adapters.esef.pipeline import (
  ESEF_QUARTERS,
  get_dagster_components,
)


@pytest.mark.unit
class TestGetDagsterComponents:
  def test_two_assets_two_jobs_and_nothing_scheduled(self):
    components = get_dagster_components()
    assert [a.key.to_user_string() for a in components["assets"]] == [
      "esef_filing_index",
      "esef_raw_filings",
    ]
    assert [j.name for j in components["jobs"]] == ["esef_index", "esef_download"]
    assert components["sensors"] == [] and components["schedules"] == []

  def test_both_jobs_share_the_index_pull_tag(self):
    for job in get_dagster_components()["jobs"]:
      assert job.tags["filings_index"] == "pull" and job.tags["pipeline"] == "esef"

  def test_quarters_start_when_the_index_did(self):
    assert ESEF_QUARTERS[0] == "2021-Q1"
    assert ESEF_GRAPH_ID == "esef"
