"""A framework package describes an element, a structure and an arc the way a
holon does, and is held to the holon's own shapes for them.

A package is not a holon: it has no named graphs and no facts. It is the
taxonomy a holon's ``#projection`` and ``#boundary`` are drawn from, so the
nodes the two share must look the same in both. xbrlkit defines those nodes
(``xbrlkit/holon/shapes/``); this runs its element, structure and association
shapes over the packages, leaving out the shapes that say which named graph a
node may sit in.

The packages are checked together, because one element is described across
several of them (declared in ``rs-gaap``, labelled in ``rs-gaap-labels``).

Two gaps are open and counted, so they can only shrink:

- most elements do not state ``rs:itemType`` (the library never recorded it)
- some arcs end at an element no package describes (mostly dimension members)
"""

from __future__ import annotations

from collections import Counter
from functools import cache
from pathlib import Path

import xbrlkit
from pyshacl import validate
from rdflib import RDF, BNode, Dataset, Graph, Namespace, URIRef

from robosystems.arelle.context import RS_VOCAB

REPO_ROOT = Path(__file__).resolve().parents[2]
PACKAGES = sorted((REPO_ROOT / "frameworks").rglob("taxonomy.jsonld"))
HOLON_SHAPES = Path(xbrlkit.__file__).parent / "holon" / "shapes"

RS = Namespace(RS_VOCAB)
HS = Namespace(f"{RS_VOCAB}shapes/")
SH = Namespace("http://www.w3.org/ns/shacl#")
XLINK = Namespace("http://www.w3.org/1999/xlink#")
NODE_SHAPES = ("ElementShape", "StructureShape", "AssociationShape")

# The open gaps: (shape, path) -> how many nodes fail today. A number here may
# go down, never up; delete the entry when it reaches zero.
OPEN_GAPS: dict[tuple[str, URIRef], int] = {
  ("ElementShape", RS.itemType): 2397,
  ("AssociationShape", XLINK["from"]): 70,
  ("AssociationShape", XLINK.to): 59,
}


@cache
def _packages() -> Graph:
  union = Graph()
  for path in PACKAGES:
    dataset = Dataset()
    dataset.parse(path, format="json-ld")
    for s, p, o, _ in dataset.quads():
      union.add((s, p, o))
  return union


@cache
def _node_shapes() -> Graph:
  source = Graph()
  for name in ("common.ttl", "projection.ttl"):
    source.parse(HOLON_SHAPES / name, format="turtle")
  shapes = Graph()

  def copy(node: URIRef | BNode) -> None:
    for predicate, obj in source.predicate_objects(node):
      shapes.add((node, predicate, obj))
      if isinstance(obj, BNode):
        copy(obj)

  for name in NODE_SHAPES:
    assert (HS[name], RDF.type, SH.NodeShape) in source, f"xbrlkit has no hs:{name}"
    copy(HS[name])
  return shapes


def _owner(report: Graph, shapes: Graph, result: BNode) -> str:
  # A result names the property shape that failed; find the node shape it is in.
  source = report.value(result, SH.sourceShape)
  for name in NODE_SHAPES:
    if source == HS[name] or (HS[name], SH.property, source) in shapes:
      return name
  return str(source)


def test_every_element_and_structure_is_typed() -> None:
  graph = _packages()
  untyped_elements = [
    str(s)
    for s in set(graph.subjects(RS.elementType, None))
    if (s, RDF.type, RS.Element) not in graph
  ]
  untyped_structures = [
    str(s)
    for s in set(graph.subjects(RS.roleUri, None))
    if (s, RDF.type, RS.Structure) not in graph
  ]
  assert untyped_elements == [], "elements a package declares without rs:Element"
  assert untyped_structures == [], "structures a package declares without rs:Structure"


def test_an_element_is_identified_by_its_qname() -> None:
  graph = _packages()
  wrong = [
    str(s)
    for s in set(graph.subjects(RDF.type, RS.Element))
    if ":" not in str(graph.value(s, RS.internalId) or "")
  ]
  assert wrong == []


def test_the_packages_meet_the_holon_node_shapes() -> None:
  shapes = _node_shapes()
  _, report, _ = validate(_packages(), shacl_graph=shapes, inference="none")
  failures: Counter[tuple[str, URIRef]] = Counter()
  for result in report.subjects(RDF.type, SH.ValidationResult):
    failures[(_owner(report, shapes, result), report.value(result, SH.resultPath))] += 1

  unexpected = {key: n for key, n in failures.items() if key not in OPEN_GAPS}
  assert unexpected == {}, f"packages break a holon node shape: {unexpected}"

  grown = {
    key: (n, OPEN_GAPS[key]) for key, n in failures.items() if n > OPEN_GAPS[key]
  }
  assert grown == {}, f"an open gap grew (now, allowed): {grown}"

  closed = {
    key: (failures.get(key, 0), n)
    for key, n in OPEN_GAPS.items()
    if failures.get(key, 0) < n
  }
  assert closed == {}, (
    f"an open gap shrank; lower OPEN_GAPS to match (now, recorded): {closed}"
  )
