"""The ESEF build reads its own Parquet and leaves the EDGAR-only stamps out."""

import asyncio

import pytest

from robosystems.adapters.esef.ingestion import (
  ESEF_SOURCE_PREFIX,
  ESEFDuckDBGraphProcessor,
)
from robosystems.adapters.esef.pipeline.build import ESEF_BUILD_JOB, ESEF_BUILD_STEPS
from robosystems.adapters.esef.pipeline.configs import (
  ESEFGraphBuildConfig,
  ESEFStagingBuildConfig,
)
from robosystems.adapters.sec.pipeline.staging_build import _two_builds_in_one
from robosystems.schemas.loader import (
  FILINGS_REPOSITORIES,
  get_contextual_schema_loader,
)


class _RefusingClient:
  def __getattr__(self, name):
    raise AssertionError(f"the stamp must not touch staging ({name})")


@pytest.mark.unit
class TestProcessor:
  def test_it_builds_the_esef_graph_from_the_esef_prefix(self):
    processor = ESEFDuckDBGraphProcessor(staging_client=object())
    assert processor.graph_id == "esef"
    assert processor.source_prefix == ESEF_SOURCE_PREFIX == "esef/processed"

  def test_a_named_graph_keeps_the_same_source(self):
    processor = ESEFDuckDBGraphProcessor(graph_id="esef_trial", staging_client=object())
    assert processor.graph_id == "esef_trial"
    assert processor.source_prefix == "esef/processed"

  def test_the_edgar_stamps_do_nothing(self):
    processor = ESEFDuckDBGraphProcessor(staging_client=object())
    client = _RefusingClient()
    assert asyncio.run(processor.stamp_entity_identity(client)) == 0
    assert asyncio.run(processor.stamp_entity_industry(client)) == (0, 0)


@pytest.mark.unit
class TestConfigs:
  def test_the_build_only_names_esef_graphs(self):
    assert ESEFStagingBuildConfig().graph_id == "esef"
    assert ESEFGraphBuildConfig(graph_id="esef_trial").graph_id == "esef_trial"
    for config in (ESEFStagingBuildConfig, ESEFGraphBuildConfig):
      with pytest.raises(ValueError):
        config(graph_id="sec")

  def test_the_graph_is_loaded_as_filed(self):
    # No standardization exists for this corpus, and the config offers none.
    assert not hasattr(ESEFGraphBuildConfig(), "standardize")


@pytest.mark.unit
class TestBuildGuards:
  def test_both_steps_must_be_given_or_neither(self):
    given = {"esef_staging_built": {"graph_id": "esef"}}
    problem = _two_builds_in_one(given, ESEF_BUILD_STEPS, "esef")
    assert "esef graph" in problem

  def test_the_two_steps_must_name_the_same_graph(self):
    given = {
      "esef_staging_built": {"graph_id": "esef_trial"},
      "esef_graph_built": {},
    }
    assert "different graphs" in _two_builds_in_one(given, ESEF_BUILD_STEPS, "esef")

  def test_a_matching_pair_is_fine(self):
    given = {
      "esef_staging_built": {"graph_id": "esef", "trial": "t1"},
      "esef_graph_built": {"graph_id": "esef", "staging_trial": "t1"},
    }
    assert _two_builds_in_one(given, ESEF_BUILD_STEPS, "esef") == ""

  def test_the_sec_guard_reads_its_own_steps_by_default(self):
    assert "sec graph" in _two_builds_in_one({"sec_staging_built": {}})
    assert ESEF_BUILD_JOB == "esef_graph_build"


@pytest.mark.unit
def test_esef_gets_the_same_reporting_schema_as_sec():
  assert {"sec", "esef"} <= FILINGS_REPOSITORIES
  sec = get_contextual_schema_loader("repository", "sec")
  esef = get_contextual_schema_loader("repository", "esef")
  assert sorted(esef.list_node_types()) == sorted(sec.list_node_types())
  assert sorted(esef.list_relationship_types()) == sorted(sec.list_relationship_types())
  # A repository of another kind does not get it.
  other = get_contextual_schema_loader("repository", "industry")
  assert sorted(other.list_node_types()) != sorted(sec.list_node_types())


class _Stop(Exception):
  """Raised by a patched guard, once it has recorded what it was called with."""


@pytest.mark.unit
class TestTheAssetsNameTheirOwnBuild:
  """Each ESEF step hands the shared build its own job, steps and graph, so a
  run outside its job is refused in ESEF's name and not the SEC's."""

  def _capture(self, monkeypatch, module):
    seen: dict = {}

    def guard(context, graph_id, job, steps, default_graph):
      seen.update(graph_id=graph_id, job=job, steps=steps, default_graph=default_graph)
      raise _Stop

    monkeypatch.setattr(module, "refuse_outside_its_job", guard)
    return seen

  def test_the_staging_step(self, monkeypatch):
    from dagster import build_asset_context

    from robosystems.adapters.esef.pipeline.build import esef_staging_built
    from robosystems.adapters.sec.pipeline import staging_build

    seen = self._capture(monkeypatch, staging_build)
    with pytest.raises(_Stop):
      esef_staging_built(build_asset_context(), ESEFStagingBuildConfig())
    assert seen == {
      "graph_id": "esef",
      "job": "esef_graph_build",
      "steps": ("esef_staging_built", "esef_graph_built"),
      "default_graph": "esef",
    }

  def test_the_graph_step(self, monkeypatch):
    from dagster import build_asset_context

    from robosystems.adapters.esef.pipeline.build import esef_graph_built
    from robosystems.adapters.sec.pipeline import graph_build

    monkeypatch.setattr(graph_build, "shares_the_staging_folder", lambda: False)
    seen = self._capture(monkeypatch, graph_build)
    with pytest.raises(_Stop):
      esef_graph_built(build_asset_context(), ESEFGraphBuildConfig())
    assert seen["job"] == "esef_graph_build" and seen["default_graph"] == "esef"


@pytest.mark.unit
class TestThePublishedFileIsReplacedWhole:
  def _problem(self, **config):
    from dagster import Failure

    from robosystems.adapters.esef.pipeline.configs import ESEF_START_YEAR
    from robosystems.adapters.sec.pipeline.staging_build import _refuse_an_unsafe_build

    built = ESEFStagingBuildConfig(duckdb_memory_limit="16GB", **config)
    try:
      _refuse_an_unsafe_build(built, "esef", ESEF_START_YEAR)
    except Failure as failure:
      return failure.description or ""
    return ""

  def test_a_partial_build_may_not_replace_the_published_esef_file(self):
    for years in ({"start_year": 2023}, {"end_year": 2024}):
      problem = self._problem(replace_published=True, **years)
      assert "The esef graph holds 2021 on" in problem

  def test_a_whole_build_may(self):
    assert self._problem(replace_published=True) == ""

  def test_a_partial_build_may_be_a_trial_or_another_graph(self):
    assert self._problem(trial="t1", start_year=2023) == ""
    assert (
      self._problem(graph_id="esef_y23", replace_published=True, start_year=2023) == ""
    )
