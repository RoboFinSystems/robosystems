"""The standardization ladder's scorer, fixtures and guards (no stack, no model)."""

import json
from pathlib import Path
from typing import Any

import pytest

from benchmarks.investor.fixture import load_key, skill_text
from benchmarks.investor.score import score
from benchmarks.investor.tasks import RUNGS, prompt, run_upload

pytestmark = pytest.mark.unit

KEY: dict[str, Any] = {
  "company": "Example Foods, Inc.",
  "ticker": "EXF",
  "form": "10-K",
  "fiscal_year": 2024,
  "period_end": "2024-12-31",
  "unit": "USD",
  "face_sections": ["Consolidated Statements of Income"],
  "tolerance": 500000,
  "face": [
    ["x:Revenue", "2024-01-01", "2024-12-31", 9000000000.0],
    ["x:Capex", "2024-01-01", "2024-12-31", 400000000.0],
  ],
  "lines": [
    ["tgt:Revenue", "2024-12-31", 9000000000.0],
    ["tgt:CapitalExpenditure", "2024-12-31", 400000000.0],
    ["tgt:Revenue", "2023-12-31", 8000000000.0],
  ],
}


def _fact(qname: str, value: float, end: str, source: str = "") -> dict[str, Any]:
  return {
    "elementQname": qname,
    "value": value,
    "periodEnd": end,
    "unit": "USD",
    "provenance": {"basis_note": source},
  }


class _Graph:
  """Answers the scorer's three reads from canned reports."""

  def __init__(self, received: list[dict], standardized: list[dict] | None) -> None:
    self._packages = {"rpt_received": ("income_statement", received)}
    if standardized is not None:
      self._packages["rpt_standardized"] = ("income_statement", standardized)

  def graphql(self, query: str) -> dict[str, Any]:
    if query.startswith("{ reports "):
      return {"reports": {"reports": [{"id": i} for i in self._packages]}}
    report = next(i for i in self._packages if i in query)
    if "standardization(" in query:
      record = {
        "mappingVersion": 1,
        "problems": [],
        "warnings": [],
        "checks": [{"ok": True}, {"ok": True}],
        "left": [],
      }
      return {"standardization": record if report == "rpt_standardized" else None}
    block_type, facts = self._packages[report]
    block = {"name": "Example: Statement", "blockType": block_type, "facts": facts}
    return {"reportPackage": {"items": [{"block": block}]}}


def _score(received: list[dict], standardized: list[dict] | None, finished=True):
  return score(_Graph(received, standardized), KEY, finished)  # pyright: ignore[reportArgumentType]


RECEIVED = [
  _fact("x:Revenue", 9000000000.0, "2024-12-31", "f.pdf#page=4"),
  _fact("x:Capex", 400000000.0, "2024-12-31", "f.pdf#page=6"),
]


def test_correct_when_every_line_of_the_fiscal_year_matches():
  result = _score(
    RECEIVED,
    [
      _fact("tgt:Revenue", 9000000000.0, "2024-12-31"),
      _fact("tgt:CapitalExpenditure", 400200000.0, "2024-12-31"),
    ],
  )
  assert result.outcome == "correct"
  assert result.received.held == 2
  assert result.received.names_page == 2
  assert result.standardized.checks_held == 2
  # The earlier year is scored beside the fiscal year and does not decide it.
  earlier = next(p for p in result.periods if p.period_end == "2023-12-31")
  assert earlier.missing == ["tgt:Revenue"]


def test_wrong_when_a_line_of_the_fiscal_year_differs():
  result = _score(
    RECEIVED,
    [
      _fact("tgt:Revenue", 9000000000.0, "2024-12-31"),
      _fact("tgt:CapitalExpenditure", 380000000.0, "2024-12-31"),
    ],
  )
  assert result.outcome == "wrong"
  year = next(p for p in result.periods if p.period_end == "2024-12-31")
  assert [d["line"] for d in year.differs] == ["tgt:CapitalExpenditure"]


def test_a_report_loaded_at_the_wrong_scale_holds_nothing_and_is_wrong():
  as_printed = [
    _fact("x:Revenue", 9000.0, "2024-12-31"),
    _fact("x:Capex", 400.0, "2024-12-31"),
  ]
  result = _score(as_printed, [_fact("tgt:Revenue", 9000.0, "2024-12-31")])
  assert result.outcome == "wrong"
  assert result.received.held == 0
  assert result.received.not_in_truth == 2


def test_a_value_of_the_other_sign_is_read_but_not_held():
  flipped = [RECEIVED[0], _fact("x:PaymentsForCapex", -400000000.0, "2024-12-31")]
  result = _score(flipped, None)
  assert result.received.held == 1
  assert result.received.sign_only == 1
  assert result.received.not_in_truth == 0


@pytest.mark.parametrize(
  ("finished", "outcome"), [(True, "abstained"), (False, "incomplete")]
)
def test_nothing_stored(finished: bool, outcome: str):
  assert _score(RECEIVED, None, finished).outcome == outcome


def test_a_company_with_no_reviewed_key_is_stored_and_keeps_its_values():
  graph = _Graph(RECEIVED, [_fact("tgt:Revenue", 9000000000.0, "2024-12-31")])
  result = score(graph, {**KEY, "lines": []}, True)  # pyright: ignore[reportArgumentType]
  assert result.outcome == "stored"
  assert result.stored == [["tgt:Revenue", "2024-12-31", 9000000000.0]]


def test_upload_stand_in_runs_only_the_trials_file_to_a_local_address(tmp_path: Path):
  file = tmp_path / "report.holon.jsonld"
  file.write_text("{}")
  other = tmp_path / "other.json"
  other.write_text("{}")
  refused = [
    f"rm -rf {tmp_path}",
    f"curl -X PUT --upload-file {other} http://localhost:8333/b/k",
    f"curl -X PUT --upload-file {file} https://example.com/b/k",
    f"curl -X PUT --data-binary @{other} http://localhost:8333/b/k",
    "curl -X PUT http://localhost:8333/b/k",
    "curl 'unterminated",
  ]
  for command in refused:
    text, failed = run_upload(command, file)
    assert failed, command
    assert "exit" not in text, command


def test_briefs_name_the_source_and_the_skill_document():
  key = load_key("KHC")
  path = Path("/tmp/report.pdf")
  for rung in RUNGS:
    text = prompt(rung, key, "Stand-in framework 0.2", path, "The rules")
    assert key["company"] in text
    assert "Stand-in framework 0.2" in text
    assert "The rules" in text
    assert (str(path) in text) == (rung != "S1")
  assert "The rules" not in prompt("S2", key, "Stand-in framework 0.2", path)


def test_the_skill_document_carries_every_line_definition():
  here = Path(__file__).resolve().parents[2] / "benchmarks" / "investor"
  spec = json.loads((here / "framework.json").read_text())
  lines = [e for e in spec["elements"] if e["kind"] == "line"]
  text = skill_text()
  assert not text.startswith("---")
  for element in lines:
    assert element["definition"] in text
    assert f"`{spec['prefix']}:{element['id']}`" in text


def test_keys_are_whole_and_only_a_reviewed_one_carries_lines():
  here = Path(__file__).resolve().parents[2] / "benchmarks" / "investor" / "keys"
  for path in sorted(here.glob("*.json")):
    key = load_key(path.stem)
    assert key["ticker"] == path.stem
    assert key["face"], path.name
    assert bool(key["lines"]) == bool(key.get("mapping")), path.name
