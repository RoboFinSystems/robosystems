"""us-gaap deprecations kept in rs-gaap say so in a field, not in the label.

FASB appends "(Deprecated 2018-01-31)" to a deprecated element's standard
label. rs-gaap keeps some of those concepts on purpose (the simple revenue
types a company with no axes needs), so the label stays plain and the
deprecation is ``rs:deprecated``, which the concept pages render as a badge.
"""

from __future__ import annotations

import json
import re

import pytest

from robosystems.taxonomy.discovery import framework_root

RS = "https://robosystems.ai/vocab/"
_SUFFIX = re.compile(r"\(Deprecated\b")


def _elements() -> list[dict]:
  path = framework_root("rs-gaap") / "packages" / "rs-gaap" / "v1" / "taxonomy.jsonld"
  graph = json.loads(path.read_text())["@graph"]
  return [node for node in graph if node.get("@type") == "rs:Element"]


def _deprecated(node: dict) -> bool:
  return any(v.get("@value") is True for v in node.get(f"{RS}deprecated", []))


@pytest.mark.unit
def test_no_label_carries_the_deprecation() -> None:
  labelled = [
    (node["@id"], label["@value"])
    for node in _elements()
    for label in node.get("rdfs:label", [])
    if _SUFFIX.search(label["@value"])
  ]
  assert labelled == []


@pytest.mark.unit
def test_the_kept_deprecations_are_flagged() -> None:
  flagged = {node["@id"] for node in _elements() if _deprecated(node)}
  assert {
    "rs-gaap:AccruedRentNoncurrent",
    "rs-gaap:CostOfGoodsSold",
    "rs-gaap:RoyaltyRevenue",
    "rs-gaap:SalesRevenueNet",
  } <= flagged


@pytest.mark.unit
def test_a_replacement_is_a_current_rs_gaap_concept() -> None:
  elements = {node["@id"]: node for node in _elements()}
  for node in elements.values():
    for target in node.get(f"{RS}replacedBy", []):
      assert _deprecated(node), node["@id"]
      assert target["@id"] in elements, (node["@id"], target["@id"])
      assert not _deprecated(elements[target["@id"]]), target["@id"]
