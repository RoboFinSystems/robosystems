"""The draft rs-acfr framework: well formed, and not yet a framework.

It is read as JSON here, not through the package loader, which does not know
the framework's prefixes until it is seeded.
"""

from __future__ import annotations

import json

import pytest

from robosystems.taxonomy.discovery import FRAMEWORKS_DIR, list_framework_manifests

ROOT = FRAMEWORKS_DIR / "rs-acfr"
LABEL = "http://www.w3.org/2000/01/rdf-schema#label"
TREES = ("/calculation/net-position", "/calculation/activities")


def _graph(relative: str) -> list[dict]:
  return json.loads((ROOT / relative / "v1" / "taxonomy.jsonld").read_text())["@graph"]


@pytest.fixture(scope="module")
def elements() -> dict[str, dict]:
  return {node["@id"]: node for node in _graph("packages/rs-acfr")}


@pytest.fixture(scope="module")
def calculations() -> list[dict]:
  return [
    n for n in _graph("packages/rs-acfr-calculations") if n["@type"] == "rs:Association"
  ]


def test_discovery_does_not_see_the_draft():
  """Its manifest is parked under draft/, so nothing seeds it."""
  assert not [
    path for path in list_framework_manifests() if path.parent.name == "rs-acfr"
  ]
  manifest = json.loads((ROOT / "draft" / "v1.json").read_text())
  for package in manifest["packages"]:
    assert (
      ROOT / "packages" / package["standard"] / package["version"] / "taxonomy.jsonld"
    ).exists()
  for bridge in manifest["bridges"]:
    assert (
      ROOT / "bridges" / bridge["bridge"] / bridge["version"] / "taxonomy.jsonld"
    ).exists()


def test_the_draft_is_not_published():
  """The vocabulary catalog publishes every package under frameworks/ unless
  the framework is listed as unpublished."""
  from robosystems.scripts.publish_vocabulary import UNPUBLISHED_FRAMEWORKS

  assert "rs-acfr" in UNPUBLISHED_FRAMEWORKS


def test_the_outline_names_every_concept(elements):
  outline = (ROOT / "outline.md").read_text()
  for qname, node in elements.items():
    if node["elementType"] in {"concept", "member"}:
      assert f"{qname.split(':')[1]}: " in outline, qname


def test_every_element_is_labelled_and_typed(elements):
  for qname, node in elements.items():
    assert node[LABEL][0]["@value"], qname
    assert node["elementType"] in {"concept", "abstract", "axis", "member"}, qname
    assert node["periodType"] in {"instant", "duration"}, qname
    assert node["abstract"] is (node["elementType"] != "concept"), qname


def test_every_arc_names_elements_of_the_framework(elements, calculations):
  arcs = calculations + [
    n for n in _graph("packages/rs-acfr-presentation") if n["@type"] == "rs:Association"
  ]
  for arc in arcs:
    assert arc["from"]["@id"] in elements, arc["@id"]
    assert arc["to"]["@id"] in elements, arc["@id"]


def test_the_roll_up_is_a_tree(elements, calculations):
  """One parent per element and no cycle, so a subtotal derives one way."""
  parent: dict[str, str] = {}
  for arc in calculations:
    if not arc["role"].endswith(TREES):
      continue
    child = arc["to"]["@id"]
    assert child not in parent, f"{child} adds into two totals"
    parent[child] = arc["from"]["@id"]
    assert arc["weight"] in (1.0, -1.0)
  for start in parent:
    seen, node = set(), start
    while node in parent:
      assert node not in seen, f"cycle through {node}"
      seen.add(node)
      node = parent[node]


def test_a_total_and_its_terms_share_a_period_type(elements, calculations):
  for arc in calculations:
    total, term = elements[arc["from"]["@id"]], elements[arc["to"]["@id"]]
    assert total["periodType"] == term["periodType"], arc["@id"]


def test_the_bridge_lands_on_one_element_per_gasb_concept(elements):
  """A GASB concept is one element or a part of one, never both and never two."""
  seen: set[str] = set()
  for node in _graph("bridges/gasb-to-rs-acfr"):
    concept = node["@id"]
    assert concept.startswith("gasb:") and concept not in seen, concept
    seen.add(concept)
    targets = node.get("equivalent", []) + node.get("skos:broadMatch", [])
    assert len(targets) == 1, concept
    assert targets[0]["@id"] in elements, concept
  assert seen
