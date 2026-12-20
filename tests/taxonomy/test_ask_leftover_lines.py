"""Asking about the lines a filer style leaves on an other row."""

import json

import httpx
import pytest

from robosystems.operations.standardization import ReportLine
from robosystems.operations.standardization.leftover import settled
from robosystems.operations.standardization.styles import load_style
from robosystems.taxonomy.scripts.ask_leftover_lines import (
  answers_of,
  ask_report,
  read,
  spoken,
)

pytestmark = pytest.mark.unit

CURRENT = "us-gaap:AssetsCurrent"
DEPOTS = "exf:PartsHeldAtDepots"


def lines() -> list[ReportLine]:
  def line(name: str, value: float, parent: str | None = None) -> ReportLine:
    return ReportLine(
      name=name,
      label=name.rsplit(":", 1)[-1],
      statement="balance",
      value=value,
      calc_parent=parent,
    )

  return [
    line(CURRENT, 30.7),
    line("us-gaap:InventoryNet", 10.3, CURRENT),
    line(DEPOTS, 20.4, CURRENT),
  ]


def test_a_line_labelled_by_its_element_name_is_put_in_words():
  kept = ReportLine(name="exf:A", label="Parts at depots", statement="b", value=1.0)
  out = spoken([*lines(), kept])
  assert out[2].label == "Parts Held At Depots"
  assert out[3].label == "Parts at depots"


def test_one_request_a_total_and_every_answer_written(tmp_path):
  sent: list[dict] = []

  def answer(request: httpx.Request) -> httpx.Response:
    body = json.loads(request.content)
    sent.append(body)
    answers = {}
    for name, question in body["questions"].items():
      if question["type"] == "noul":
        answers[name] = {"noul": 0.91}
      else:
        assert "inventory_net" in question["criteria"]
        assert "goodwill" not in question["criteria"]
        answers[name] = {
          "choice": "inventory_net",
          "probabilities": {"inventory_net": 0.88},
        }
    return httpx.Response(
      200, json={"answers": answers, "model": "m-1", "usage": {"input_tokens": 12}}
    )

  with httpx.Client(transport=httpx.MockTransport(answer)) as client:
    record = ask_report(client, 7, lines(), load_style("CorporateFiler"))

  assert len(sent) == 1 and set(sent[0]["questions"]) == {"line_2", "fits_2"}
  assert record["rep"] == 7 and record["model"] == "m-1"
  assert record["input_tokens"] == 12 and record["requests"] == 1
  assert record["lines"] == [
    {
      "statement": "balance",
      "total": "rs-gaap:AssetsCurrent",
      "line": DEPOTS,
      "choice": "rs-gaap:InventoryNet",
      "probability": 0.88,
      "fits": 0.91,
    }
  ]

  path = tmp_path / "answers.jsonl"
  path.write_text(json.dumps(record) + "\n")
  (stored,) = read(path, "CorporateFiler")
  assert list(read(path, "BankFiler")) == []
  assert settled(answers_of(stored)["balance"]) == {DEPOTS: "rs-gaap:InventoryNet"}
