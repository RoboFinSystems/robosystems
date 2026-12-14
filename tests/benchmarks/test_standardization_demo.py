"""The standardization demo's committed reading and mapping (no stack, no model)."""

import json
from pathlib import Path
from typing import Any

import pytest

from benchmarks.investor.fixture import framework_block
from examples.standardization_demo.reader import _figure, _report_lines
from examples.standardization_demo.reading import (
  Line,
  PageLines,
  Period,
  Reading,
  Statement,
  footing,
  latest,
  report_id,
)

pytestmark = pytest.mark.unit

DATA = (
  Path(__file__).resolve().parents[2]
  / "examples"
  / "standardization_demo"
  / "readings"
  / "nestle_2024.json"
)


@pytest.fixture(scope="module")
def shipped() -> dict[str, Any]:
  return json.loads(DATA.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def reading(shipped: dict[str, Any]) -> Reading:
  return Reading.model_validate(shipped["reading"])


def _kinds() -> dict[str, str]:
  return {
    e["qname"]: e["metadata"]["kind"]
    for e in framework_block()["elements"]
    if e.get("metadata")
  }


def test_committed_reading_foots_exactly(reading: Reading) -> None:
  assert footing(reading) == ([], 0)


def test_committed_reading_names_each_line_once(reading: Reading) -> None:
  names = [
    line.element
    for statement in reading.statements
    for page in statement.pages
    for line in page.lines
  ]
  assert len(names) == len(set(names))
  assert all(len(line.values) == len(reading.periods) for line in _lines(reading))


def test_mapping_fills_lines_from_the_reading_and_ties_totals(
  shipped: dict[str, Any], reading: Reading
) -> None:
  kinds = _kinds()
  read = {f"{reading.prefix}:{line.element}" for line in _lines(reading)}
  mapping = shipped["mapping"]
  targets = [rule["target"] for rule in mapping["rules"]]
  assert len(targets) == len(set(targets))
  assert all(kinds[target] == "line" for target in targets)
  used = [term["element"] for rule in mapping["rules"] for term in rule["terms"]]
  assert set(used) <= read
  assert len(used) == len(set(used)), "a reported line feeds one framework line"
  assert all(rule["terms"] or rule.get("absent") for rule in mapping["rules"])
  for tie in mapping["ties"]:
    assert kinds[tie["target"]] in {"total", "line"}
    assert {term["element"] for term in tie["reported"]} <= read


def test_adjustments_are_on_framework_lines(shipped: dict[str, Any]) -> None:
  kinds = _kinds()
  for adjustment in shipped["adjustments"]:
    assert kinds[adjustment["element"]] == "line"
    assert adjustment["reason"] and adjustment["category"]


def test_footing_allows_rounding_and_names_what_is_wrong() -> None:
  def statement(total: float) -> Reading:
    return Reading(
      company="Acme Corp.",
      prefix="acme",
      currency="USD",
      scale=1_000_000,
      periods=[
        Period(end="2023-12-31", start="2023-01-01"),  # pyright: ignore[reportArgumentType]
        Period(end="2024-12-31", start="2024-01-01"),  # pyright: ignore[reportArgumentType]
      ],
      statements=[
        Statement(
          name="Income statement",
          block_type="income_statement",
          period="duration",
          pages=[
            PageLines(
              page=3,
              lines=[
                Line(element="Sales", label="Sales", values=[90, 100], parent="Profit"),
                Line(
                  element="Costs", label="Costs", values=[-60, -70], parent="Profit"
                ),
                Line(element="Profit", label="Profit", values=[30, total]),
              ],
            )
          ],
        )
      ],
    )

  assert footing(statement(30)) == ([], 0)
  assert footing(statement(31)) == ([], 1)
  wrong, rounded = footing(statement(40))
  assert rounded == 0
  assert len(wrong) == 1 and "Profit" in wrong[0] and "column 2" in wrong[0]
  # The room is half a printed unit for each number in the sum: two lines and
  # their total here, so 1.5 is rounding and anything past it is wrong.
  assert footing(statement(31.5)) == ([], 1)
  assert len(footing(statement(31.6))[0]) == 1
  assert len(footing(statement(28.4))[0]) == 1
  # The report's period is its newest column, wherever the page prints it.
  assert latest(statement(30)).year == 2024
  assert report_id(statement(30)) == "acme-2024-annual"


def _lines(reading: Reading) -> list[Line]:
  return [
    line
    for statement in reading.statements
    for page in statement.pages
    for line in page.lines
  ]


def test_figures_reach_a_model_in_full() -> None:
  # Seven and eight digits, a per-share amount, a negative: none shortened.
  assert _figure(1303263) == "1303263"
  assert _figure(21796610.0) == "21796610"
  assert _figure(-18193428) == "-18193428"
  assert _figure(4.19) == "4.19"
  big = Reading(
    company="Acme Corp.",
    prefix="acme",
    currency="JPY",
    scale=1_000_000,
    periods=[Period(end="2026-03-31", start="2025-04-01")],  # pyright: ignore[reportArgumentType]
    statements=[
      Statement(
        name="Income statement",
        block_type="income_statement",
        period="duration",
        pages=[
          PageLines(
            page=8,
            lines=[Line(element="Sales", label="Sales revenue", values=[21796610])],
          )
        ],
      )
    ],
  )
  assert "acme:Sales | Sales revenue | 21796610" in _report_lines(big)
