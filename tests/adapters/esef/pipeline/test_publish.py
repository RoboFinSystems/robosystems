"""The ESEF snapshot on R2 and Hugging Face: what is counted, what the card
says, and that an unregistered repository is not offered as a download."""

import json
import re
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from dagster import Failure, build_asset_context

from robosystems.adapters.esef.pipeline import (
  dataset_card,
  esef_graph_build_job,
  esef_lbug_hf_publish_job,
  esef_lbug_hf_published,
  esef_lbug_r2_publish_job,
  esef_lbug_r2_published,
)
from robosystems.adapters.sec.pipeline import r2_publish, staging_build
from robosystems.adapters.sec.pipeline.configs import SECHFPublishConfig
from robosystems.dagster.assets.shared_repositories import publish

pytestmark = pytest.mark.unit

LEI_A, LEI_B = "A" * 20, "B" * 20


def _write_graph(path):
  import ladybug as lbug

  reports = [
    (f"{LEI_A}-2024-12-31-ESEF-DK-0", "2024-12-31", "2025-02-11", "a"),
    (f"{LEI_A}-2024-12-31-ESEF-DK-1", "2024-12-31", "2025-03-18", "a"),
    (f"{LEI_B}-4172-12-31-ESEF-GR-0", "4172-12-31", "2023-05-02", "b"),
  ]
  db = lbug.Database(str(path), buffer_pool_size=64 * 1024**2)
  con = lbug.Connection(db)
  for statement in (
    "CREATE NODE TABLE Entity(identifier STRING PRIMARY KEY)",
    "CREATE NODE TABLE Report(identifier STRING PRIMARY KEY, "
    "accession_number STRING, report_date STRING, filing_date STRING)",
    "CREATE NODE TABLE Fact(identifier STRING PRIMARY KEY)",
    "CREATE NODE TABLE Element(identifier STRING PRIMARY KEY, qname STRING)",
    "CREATE REL TABLE ENTITY_HAS_REPORT(FROM Entity TO Report)",
    "CREATE REL TABLE REPORT_HAS_FACT(FROM Report TO Fact)",
    "CREATE REL TABLE FACT_HAS_ELEMENT(FROM Fact TO Element)",
    "CREATE (:Entity {identifier: 'a'})",
    "CREATE (:Entity {identifier: 'b'})",
    "CREATE (:Element {identifier: 'x', qname: 'ifrs-full:Assets'})",
    "CREATE (:Element {identifier: 'y', qname: 'OwnConcept'})",
    *(
      f"MATCH (e:Entity {{identifier: '{entity}'}}) CREATE (e)-[:ENTITY_HAS_REPORT]->"
      f"(:Report {{identifier: '{fxo}', accession_number: '{fxo}', "
      f"report_date: '{period}', filing_date: '{listed}'}})"
      for fxo, period, listed, entity in reports
    ),
    *(
      f"MATCH (r:Report {{identifier: '{reports[r][0]}'}}), "
      f"(e:Element {{identifier: '{element}'}}) CREATE (r)-[:REPORT_HAS_FACT]->"
      f"(:Fact {{identifier: '{fact}'}})-[:FACT_HAS_ELEMENT]->(e)"
      for fact, r, element in (
        ("1", 0, "x"),
        ("2", 0, "y"),
        ("3", 0, "y"),
        ("4", 1, "x"),
      )
    ),
    "CHECKPOINT",
  ):
    con.execute(statement)
  con.close()
  db.close()


@pytest.fixture
def stats(tmp_path, monkeypatch):
  monkeypatch.setattr(r2_publish, "COUNTING_BUFFER_POOL", 64 * 1024**2)
  _write_graph(tmp_path / "esef.lbdb")
  counted = r2_publish._capture_stats(
    build_asset_context(), tmp_path / "esef.lbdb", dataset_card.capture_snapshot_stats
  )
  assert counted is not None
  # As the Hugging Face step reads them back.
  return json.loads(json.dumps(counted))


def _card(stats):
  return dataset_card.render_dataset_card(
    {
      "snapshot_at": datetime(2026, 12, 31, 20, 0, tzinfo=UTC),
      "compressed_size_bytes": 3_263_027_491,
      "original_size_bytes": 7_615_311_872,
      "engine_version": "0.22.1",
      "storage_version": 43,
      "stats": stats,
    }
  )


def test_the_graph_is_counted_by_country_period_and_repeat(stats):
  assert (stats["companies"], stats["reports"], stats["facts"]) == (2, 3, 4)
  assert stats["countries"] == {"DK": 2, "GR": 1}
  assert stats["period_years"] == {"2024": 2, "4172": 1}
  assert (stats["company_periods"], stats["company_periods_repeated"]) == (2, 1)
  assert stats["unprefixed_reports"] == 1
  assert stats["listed_through"] == "2025-03-18"
  assert (stats["node_types"], stats["relationship_types"]) == (4, 3)


def test_the_card_states_uneven_coverage_and_leaves_no_hole(stats):
  card = _card(stats)
  assert not re.search(r"\{\{|\}\}", card)
  assert "| Denmark | 2 |\n| Greece | 1 |" in card
  absent = next(line for line in card.splitlines() if "no report here" in line)
  assert "Germany" in absent and "Ireland" in absent and "Denmark" not in absent
  assert "2024: 2 · other years: 1." in card
  assert "reports listed through 2025-03-18" in card
  assert "7,615,311,872 bytes" in card


def test_a_country_we_have_no_name_for_keeps_its_code():
  assert "| XX | 3 |" in dataset_card._country_table({"XX": 3})


def test_esef_is_publishable_and_still_unregistered():
  from robosystems.middleware.graph.utils import MultiTenantUtils

  publish._validate_shared_graph_id("esef")
  with pytest.raises(ValueError, match="not a shared repository"):
    publish._validate_shared_graph_id("kg1234567890abcdef")
  # Registering a repository means taking it off this list, so that its
  # snapshot is offered to subscribers.
  assert not any(
    MultiTenantUtils.is_shared_repository(graph_id)
    for graph_id in publish.UNREGISTERED_REPOSITORIES
  )


@pytest.mark.parametrize(("graph_id", "records"), [("esef", 0), ("sec", 1)])
def test_only_a_registered_repository_is_recorded_as_a_download(
  graph_id, records, tmp_path, monkeypatch
):
  archive = tmp_path / "graph.zst"
  archive.write_bytes(b"archive")
  r2 = MagicMock()
  r2.head_object.return_value = {
    "ContentLength": 7,
    "LastModified": datetime(2026, 12, 31, tzinfo=UTC),
  }
  monkeypatch.setattr("boto3.client", lambda *args, **kwargs: r2)
  monkeypatch.setattr(publish.env, "R2_BUCKET_NAME", "downloads")
  monkeypatch.setattr(publish.env, "get_r2_config", lambda: {"endpoint_url": "x"})
  upsert = MagicMock()
  monkeypatch.setattr(publish, "_upsert_r2_backup_record", upsert)
  publish.publish_to_r2(
    build_asset_context(), graph_id, archive, 20, MagicMock(), stats={"reports": 1}
  )
  assert upsert.call_count == records
  assert r2.upload_file.call_args.args[2] == f"downloads/{graph_id}/{graph_id}.lbdb.zst"
  assert (
    r2.put_object.call_args.kwargs["Key"]
    == f"downloads/{graph_id}/{graph_id}.stats.json"
  )


def test_the_r2_step_refuses_a_run_outside_its_job(monkeypatch):
  for module in (r2_publish, staging_build):
    monkeypatch.setattr(module, "shares_the_staging_folder", lambda: False)
  monkeypatch.setattr(staging_build, "_run_tags", lambda context: {})
  with pytest.raises(Failure, match="esef_lbug_r2_publish"):
    esef_lbug_r2_published(build_asset_context(), MagicMock())


def test_the_hugging_face_step_goes_to_the_esef_dataset():
  with patch(
    "robosystems.adapters.esef.pipeline.publish.publish_to_huggingface"
  ) as copy:
    copy.return_value = SimpleNamespace(metadata={})
    esef_lbug_hf_published(build_asset_context(), SECHFPublishConfig())
  sent = copy.call_args.kwargs
  assert sent["graph_id"] == "esef"
  assert sent["repo_id"].endswith("/esef-xbrl-knowledge-graphs")
  assert sent["path_in_repo"] == "esef.lbdb.zst"
  assert sent["render_card"] is dataset_card.render_dataset_card


def test_the_r2_job_waits_behind_an_esef_build_and_has_its_disk():
  tags, build = esef_lbug_r2_publish_job.tags, esef_graph_build_job.tags
  for key in ("graph_build", "ecs/ephemeral_storage", "ecs/run_task_kwargs"):
    assert tags[key] == build[key]
  assert esef_lbug_hf_publish_job.tags["pipeline"] == "esef"
  # It copies from R2, so it need not wait for a build.
  assert "graph_build" not in esef_lbug_hf_publish_job.tags
