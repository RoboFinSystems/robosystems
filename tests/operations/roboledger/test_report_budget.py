"""A received report's budget: the work is rehearsed in a process of its own,
and a report that costs more than one report may is refused."""

from __future__ import annotations

import json
import subprocess
import sys
from datetime import date
from types import SimpleNamespace

import psutil
import pytest
from xbrlkit.model import (
  Arc,
  Concept,
  EntityIdentity,
  FilingMeta,
  Network,
  Period,
  Unit,
  XbrlFact,
  XbrlModel,
)
from xbrlkit.serialize import to_holon, to_tavi

from robosystems.models.api.extensions.investor import (
  MAX_REPORT_CONCEPTS,
  MAX_REPORT_FACTS,
  MAX_REPORT_RELATIONSHIPS,
)
from robosystems.operations.roboledger import report_budget, report_work
from robosystems.operations.roboledger.commands import report_import
from robosystems.operations.roboledger.report_budget import rehearse
from robosystems.operations.roboledger.report_work import ReportImportRefusedError

LIMITS = {
  "facts": MAX_REPORT_FACTS,
  "concepts": MAX_REPORT_CONCEPTS,
  "relationships": MAX_REPORT_RELATIONSHIPS,
}


@pytest.fixture(autouse=True)
def rehearse_reports_in_process():
  """These tests start the real process."""


def _concept(qname: str, *, abstract: bool = False) -> Concept:
  return Concept(
    qname=qname,
    namespace="http://example.test/k",
    name=qname.split(":")[1],
    period_type="instant",
    is_numeric=not abstract,
    is_abstract=abstract,
    item_type=None if abstract else "monetaryItemType",
  )


def _model(values: int, sections: int, *, presented: str = "k:Value") -> XbrlModel:
  """``values`` values of one concept, and ``sections`` one-line sections
  that each present ``presented``."""
  return XbrlModel(
    filing=FilingMeta(accession="0000000000-25-000001", cik="0000000001"),
    entity=EntityIdentity(cik="0000000001", name="Fictional Holdings"),
    concepts={
      "k:Head": _concept("k:Head", abstract=True),
      "k:Value": _concept("k:Value"),
      "k:Other": _concept("k:Other"),
    },
    periods=[
      Period(id=f"p{i}", period_type="instant", end=date.fromordinal(700000 + i))
      for i in range(values)
    ],
    units=[Unit(id="u", measure="iso4217:USD")],
    facts=[
      XbrlFact(
        id=f"f{i}",
        concept_qname="k:Value",
        period_id=f"p{i}",
        unit_id="u",
        entity_cik="0000000001",
        value_str="1",
        numeric_value=1.0,
      )
      for i in range(values)
    ],
    networks=[
      Network(
        role_uri=f"http://example.test/role/{s}",
        definition=f"{s:04d} - Statement - Section {s}",
        kind="presentation",
        arcs=[Arc(from_qname="k:Head", to_qname=presented, order=1)],
      )
      for s in range(sections)
    ],
  )


def _crossed_holon(values: int, sections: int) -> str:
  """A holon whose sections each present every value."""
  text = to_holon(_model(values, sections, presented="k:Other"))
  return text.replace('"to": "k:Other"', '"to": "k:Value"')


def _refusal(**job) -> dict:
  with pytest.raises(ReportImportRefusedError) as refused:
    rehearse(**job)
  return refused.value.problems[0]


def test_the_rehearsal_loads_nothing_of_the_platform():
  """It starts in a fraction of a second because it is xbrlkit alone."""
  probe = (
    "import runpy, sys; runpy.run_path(sys.argv[1], run_name='probe'); "
    "print(sorted({m.split('.')[0] for m in sys.modules} "
    "& {'robosystems', 'sqlalchemy', 'fastapi', 'boto3'}))"
  )
  out = subprocess.run(
    [sys.executable, "-I", "-c", probe, report_work.__file__],
    capture_output=True,
    text=True,
    check=True,
    env={},
  )
  assert out.stdout.strip() == "[]"


def test_a_report_inside_the_budget_comes_back_to_be_loaded():
  holon = to_holon(_model(40, 3))
  rehearsal = rehearse(holon=holon, check={})
  assert rehearsal.holon_text == holon
  assert rehearsal.built_facts is None


def test_a_tavi_model_is_built_into_the_holon_to_load():
  rehearsal = rehearse(tavi=to_tavi(_model(40, 3)), limits=LIMITS, check={})
  assert rehearsal.built_facts == 40
  assert len(report_import._read(rehearsal.holon_text).facts) == 40


def test_a_tavi_model_past_the_memory_budget_is_refused(monkeypatch):
  monkeypatch.setattr(report_budget, "MAX_REHEARSAL_BYTES", 150 * 1024 * 1024)
  tavi = to_tavi(_model(MAX_REPORT_FACTS, 60))
  before = psutil.Process().memory_info().rss
  problem = _refusal(tavi=tavi, limits=LIMITS, check={})
  assert problem["code"] == "too_large"
  assert "memory" in problem["message"]
  assert psutil.Process().memory_info().rss - before < 100 * 1024 * 1024


def test_a_holon_past_the_memory_budget_is_refused(monkeypatch):
  # A lower ceiling, so a smaller file shows the same refusal.
  monkeypatch.setattr(report_budget, "MAX_REHEARSAL_BYTES", 100 * 1024 * 1024)
  holon = _crossed_holon(2000, 2000)
  assert len(holon) < report_work.MAX_HOLON_BYTES
  before = psutil.Process().memory_info().rss
  problem = _refusal(holon=holon, check={})
  assert problem["code"] == "too_large"
  assert "memory" in problem["message"]
  assert psutil.Process().memory_info().rss - before < 100 * 1024 * 1024


def test_a_report_that_would_write_too_many_rows_is_refused():
  """It reads within the memory a report may take, and is refused for what
  it would write."""
  problem = _refusal(holon=_crossed_holon(600, 200), check={})
  assert problem["code"] == "too_large"
  assert "rows" in problem["message"]


def test_a_tavi_model_is_held_to_the_budget_while_it_is_read():
  document = json.loads(to_tavi(_model(2, 2)))
  model = document["xbrlModel"]
  model["domainNetworks"] = [
    {
      "name": "rpt:domain",
      "root": "k:Domain",
      "relationships": [{"source": "k:Domain", "target": "k:Member"}] * 50_000,
    }
  ]
  model["cubes"].append(
    {
      "name": "rpt:cube-wide",
      "cubeDimensions": [{"dimension": "xbrl:concept"}]
      + [
        {"dimension": f"k:Axis{i}", "domainNetwork": "rpt:domain"} for i in range(2000)
      ],
    }
  )
  model["groupContents"].append(
    {"groupName": model["groups"][0]["name"], "forObject": "rpt:cube-wide"}
  )
  tavi = json.dumps(document)
  assert len(tavi) < 3 * 1024 * 1024
  assert _refusal(tavi=tavi, limits=LIMITS, check={})["code"] == "too_large"


def test_a_report_that_takes_too_long_is_refused(monkeypatch):
  monkeypatch.setattr(report_budget, "MAX_REHEARSAL_SECONDS", 0.0)
  problem = _refusal(holon=to_holon(_model(40, 3)), check={})
  assert problem["code"] == "too_large"
  assert "seconds" in problem["message"]


def test_a_file_past_the_size_limit_never_starts_a_rehearsal(monkeypatch):
  monkeypatch.setattr(report_budget, "_run", lambda job: pytest.fail("started"))
  problem = _refusal(holon="x" * (report_work.MAX_HOLON_BYTES + 1))
  assert problem["code"] == "too_large"


def test_one_rehearsal_runs_at_a_time(monkeypatch):
  monkeypatch.setattr(report_budget, "SLOT_WAIT_SECONDS", 0.01)
  assert report_budget._slot.acquire(timeout=1)
  try:
    assert _refusal(holon=to_holon(_model(4, 1)))["code"] == "busy"
  finally:
    report_budget._slot.release()
  assert rehearse(holon=to_holon(_model(4, 1))).holon_text


def test_only_so_many_reports_load_at_once(monkeypatch):
  monkeypatch.setattr(report_budget, "SLOT_WAIT_SECONDS", 0.01)
  with report_budget.loading(), report_budget.loading():
    with pytest.raises(ReportImportRefusedError) as refused, report_budget.loading():
      pytest.fail("a third report loaded")
    assert refused.value.problems[0]["code"] == "busy"
  with report_budget.loading():
    pass


def test_a_rehearsal_that_fails_is_an_error_not_a_refusal(tmp_path, monkeypatch):
  """A defect in the rehearsal must not read as the caller's report being
  too large."""
  broken = tmp_path / "broken.py"
  broken.write_text("import sys; sys.exit(1)")
  monkeypatch.setattr(report_budget, "_WORKER", broken)
  with pytest.raises(RuntimeError):
    rehearse(holon=to_holon(_model(4, 1)))


def test_running_out_of_memory_while_answering_is_too_large(monkeypatch, capsys):
  """The answer is written under the same guard as the work."""
  import io

  job = json.dumps({"holon": to_holon(_model(4, 1)), "address_space": 1 << 40})
  monkeypatch.setattr("sys.stdin", SimpleNamespace(buffer=io.BytesIO(job.encode())))

  def fail(_text):
    raise MemoryError

  monkeypatch.setattr("sys.stdout", SimpleNamespace(write=fail))
  monkeypatch.setattr(report_work, "_cap_address_space", lambda room: None)
  assert report_work.main() == report_work.OUT_OF_MEMORY


def test_an_unreadable_file_is_refused_with_its_reason():
  assert _refusal(holon="not a holon", check={})["code"] == "unreadable"
  assert _refusal(tavi="[1, 2]", limits=LIMITS, check={})["code"] == "unreadable"


@pytest.mark.parametrize("door", ["import", "share"])
def test_every_door_rehearses_before_it_reads(monkeypatch, door):
  """Refused by the budget, the importer never parses the file."""

  def refuse(**_job):
    raise ReportImportRefusedError([{"code": "too_large", "message": "x"}])

  monkeypatch.setattr(report_import, "rehearse", refuse)
  monkeypatch.setattr(report_import, "_read", lambda text: pytest.fail("read"))
  with pytest.raises(ReportImportRefusedError):
    if door == "import":
      report_import.import_report(
        None,  # type: ignore[arg-type]
        "kg1",
        holon_text="{}",
        entity_id="ent_1",
        created_by="usr_1",
        dry_run=True,
      )
    else:
      report_import.receive_shared_report(
        None,  # type: ignore[arg-type]
        "{}",
        report=None,  # type: ignore[arg-type]
        entity_id="ent_1",
        created_by="usr_1",
      )
