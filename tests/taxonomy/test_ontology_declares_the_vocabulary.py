"""``frameworks/ontology/v1/`` says what is true of the code.

Nothing loads those three files at runtime, which is how ``ontology.ttl``
came to declare 25 of the 226 terms in use. They are published as the
definition of the ``rs:`` vocabulary, so this holds them to every place the
vocabulary is actually spoken:

- the platform's JSON-LD context and xbrlkit's (the holon's)
- the lineage context the platform splices into a holon
- xbrlkit's holon shapes, and the platform's own ``shapes.ttl``
- the properties xbrlkit writes on a Tavi document
- the framework packages and chart templates themselves
- the committed sample holons, and the class names in the writers' source

A term used anywhere there and not declared fails, and so does a declared
term nothing uses. A term that only generalizes others (``rs:aspect``) is in
use when a term that narrows it is. The other two files are held the same way:
``context.jsonld`` to the context in code, and the framework packages to
``shapes.ttl``.
"""

from __future__ import annotations

import json
import re
from functools import cache
from pathlib import Path

import pytest
import xbrlkit
from pyshacl import validate
from rdflib import RDF, RDFS, Dataset, Graph, Namespace, URIRef
from xbrlkit.serialize._kernel.context import CANONICAL_CONTEXT as XBRLKIT_CONTEXT
from xbrlkit.serialize.graph import LABEL_ROLE_TERMS
from xbrlkit.serialize.tavi import (
  PROVENANCE_PROPERTIES,
  REPORT_PROPERTIES,
  SECTIONS_PROPERTY,
)

from robosystems.arelle.context import CANONICAL_CONTEXT as PLATFORM_CONTEXT
from robosystems.arelle.context import RS_VOCAB, context_document
from robosystems.operations.serialization.rdf.lineage import LINEAGE_CONTEXT

REPO_ROOT = Path(__file__).resolve().parents[2]
ONTOLOGY_DIR = REPO_ROOT / "frameworks" / "ontology" / "v1"
XBRLKIT_ROOT = Path(xbrlkit.__file__).parent
HOLON_SHAPES = sorted((XBRLKIT_ROOT / "holon" / "shapes").glob("*.ttl"))
PACKAGES = sorted(
  p
  for p in (REPO_ROOT / "frameworks").rglob("*.jsonld")
  if ONTOLOGY_DIR not in p.parents
)
SAMPLE_HOLONS = sorted(REPO_ROOT.glob("examples/*/sample_output/*.holon.jsonld"))
LINEAGE_WRITER = (
  REPO_ROOT / "robosystems" / "operations" / "serialization" / "rdf" / "lineage.py"
)

SH = Namespace("http://www.w3.org/ns/shacl#")
OWL_ONTOLOGY = URIRef("http://www.w3.org/2002/07/owl#Ontology")
# Shape names live under the vocabulary's IRI; they are not vocabulary.
SHAPE_NAMES = f"{RS_VOCAB}shapes/"
# Declared as what `rs:factSet` points at. A fact set is named by an IRI and
# no document types a node with the class. Remove the entry if a writer ever
# does: the usage check then covers it like any other term.
NAMED_ONLY = {"FactSet"}


def _term(iri: object) -> str | None:
  text = str(iri)
  if not text.startswith(RS_VOCAB) or text.startswith(SHAPE_NAMES):
    return None
  local = text[len(RS_VOCAB) :]
  return local if local and "/" not in local else None


def _context_terms(context: dict) -> set[str]:
  prefixes = {k: v for k, v in context.items() if isinstance(v, str)}
  prefixes.setdefault("rs", RS_VOCAB)
  terms: set[str] = set()
  for value in context.values():
    iri = value.get("@id") if isinstance(value, dict) else None
    if not iri:
      continue
    prefix, _, local = iri.partition(":")
    if prefix in prefixes and not iri.startswith("http"):
      iri = prefixes[prefix] + local
    if term := _term(iri):
      terms.add(term)
  return terms


def _graph_terms(graph: Graph) -> set[str]:
  terms: set[str] = set()
  for _, predicate, obj in graph:
    if term := _term(obj if predicate == RDF.type else predicate):
      terms.add(term)
  return terms


def _flat(path: Path) -> Graph:
  dataset = Dataset()
  dataset.parse(path, format="json-ld")
  graph = Graph()
  for s, p, o, _ in dataset.quads():
    graph.add((s, p, o))
  return graph


@cache
def _package_graphs() -> dict[str, Graph]:
  return {str(p.relative_to(REPO_ROOT)): _flat(p) for p in PACKAGES}


def _shape_terms(path: Path) -> set[str]:
  # A shape names the terms it constrains as objects (sh:path, sh:targetClass).
  graph = Graph().parse(path, format="turtle")
  return {t for _, _, o in graph if isinstance(o, URIRef) and (t := _term(o))}


def _source_classes() -> set[str]:
  # A class no sample happens to carry (a discharge, a roll forward) is still
  # named in the writer that can produce it.
  names = set(re.findall(r'"rs:([A-Z][A-Za-z]+)"', LINEAGE_WRITER.read_text()))
  for source in (XBRLKIT_ROOT / "serialize").rglob("*.py"):
    names |= set(re.findall(r"\bRS\.([A-Z][A-Za-z]+)\b", source.read_text()))
    names |= set(re.findall(r'"rs:([A-Z][A-Za-z]+)"', source.read_text()))
  return names


def _tavi_terms() -> set[str]:
  names = [qname for qname, *_ in REPORT_PROPERTIES]
  names += [qname for _, qname, _ in PROVENANCE_PROPERTIES]
  names.append(SECTIONS_PROPERTY)
  return {n.removeprefix("rs:") for n in names if n.startswith("rs:")}


@cache
def _in_use() -> dict[str, set[str]]:
  sources: dict[str, set[str]] = {
    "the platform context": _context_terms(PLATFORM_CONTEXT),
    "xbrlkit's holon context": _context_terms(XBRLKIT_CONTEXT),
    "the lineage context": _context_terms(LINEAGE_CONTEXT),
    "the writers' source": _source_classes(),
    "xbrlkit's Tavi properties": _tavi_terms(),
    "shapes.ttl": _shape_terms(ONTOLOGY_DIR / "shapes.ttl"),
  }
  for path in HOLON_SHAPES:
    sources.setdefault("xbrlkit's holon shapes", set()).update(_shape_terms(path))
  for graph in _package_graphs().values():
    sources.setdefault("a framework package", set()).update(_graph_terms(graph))
  for path in SAMPLE_HOLONS:
    sources.setdefault("a sample holon", set()).update(_graph_terms(_flat(path)))
  used: dict[str, set[str]] = {}
  for source, terms in sources.items():
    for term in terms:
      used.setdefault(term, set()).add(source)
  # No document states a general term; it is in use through what narrows it.
  for narrowing in (RDFS.subPropertyOf, RDFS.subClassOf):
    for child, parent in _ontology().subject_objects(narrowing):
      if (general := _term(parent)) and _term(child) in used:
        used.setdefault(general, set()).add("a term that narrows it")
  return used


@cache
def _ontology() -> Graph:
  return Graph().parse(ONTOLOGY_DIR / "ontology.ttl", format="turtle")


def _declared() -> set[str]:
  return {
    term
    for subject in set(_ontology().subjects())
    if (subject, RDF.type, OWL_ONTOLOGY) not in _ontology() and (term := _term(subject))
  }


def test_the_sources_are_where_this_expects_them() -> None:
  assert len(HOLON_SHAPES) >= 6, "xbrlkit's holon shapes have moved"
  assert len(PACKAGES) > 25, "the framework packages have moved"
  assert SAMPLE_HOLONS, "no holons under examples/*/sample_output/"
  assert any(".lineage." in p.name for p in SAMPLE_HOLONS)


def test_every_term_in_use_is_declared() -> None:
  missing = {
    term: sorted(sources)
    for term, sources in sorted(_in_use().items())
    if term not in _declared()
  }
  assert missing == {}, (
    "rs: terms in use that frameworks/ontology/v1/ontology.ttl does not declare. "
    f"Declare each with a label and a comment: {missing}"
  )


def test_nothing_is_declared_that_nothing_uses() -> None:
  unused = sorted(_declared() - set(_in_use()) - NAMED_ONLY)
  assert unused == [], (
    f"ontology.ttl declares terms no context, shape, package or holon uses: {unused}"
  )


def test_every_declaration_says_what_the_term_is() -> None:
  graph = _ontology()
  incomplete = []
  for term in sorted(_declared()):
    subject = URIRef(RS_VOCAB + term)
    kinds = set(graph.objects(subject, RDF.type)) & {RDFS.Class, RDF.Property}
    if (
      len(kinds) != 1
      or graph.value(subject, RDFS.label) is None
      or graph.value(subject, RDFS.comment) is None
    ):
      incomplete.append(term)
  assert incomplete == [], (
    f"each term is one of rdfs:Class / rdf:Property, with a label and a comment: "
    f"{incomplete}"
  )


def test_every_label_term_names_the_xbrl_role_it_stands_for() -> None:
  """A holon writes a label under the term xbrlkit derives from its role URI.

  The declaration points back at that role with ``rdfs:seeAlso``, so the
  credit to XBRL is a link a program can follow, not only prose, and says it
  is a kind of ``rdfs:label``, which is how the site groups them.
  """
  graph = _ontology()
  missing = [
    f"rs:{term} -> {role}"
    for role, term in sorted(LABEL_ROLE_TERMS.items())
    if term in _declared()
    and (URIRef(RS_VOCAB + term), RDFS.seeAlso, URIRef(role)) not in graph
  ]
  assert missing == [], f"label terms that do not name their XBRL role: {missing}"
  not_labels = [
    term
    for term in sorted(set(LABEL_ROLE_TERMS.values()) & _declared())
    if (URIRef(RS_VOCAB + term), RDFS.subPropertyOf, RDFS.label) not in graph
  ]
  assert not_labels == [], (
    f"label terms that are not a kind of rdfs:label: {not_labels}"
  )


def test_classes_are_capitalised_and_properties_are_not() -> None:
  graph = _ontology()
  wrong = [
    term
    for term in sorted(_declared())
    if ((URIRef(RS_VOCAB + term), RDF.type, RDFS.Class) in graph) != term[0].isupper()
  ]
  assert wrong == []


def test_the_published_context_is_the_one_in_code() -> None:
  published = json.loads((ONTOLOGY_DIR / "context.jsonld").read_text())
  assert published == context_document(), (
    "frameworks/ontology/v1/context.jsonld trails the context in code. Regenerate: "
    "uv run python -m robosystems.arelle.context > frameworks/ontology/v1/context.jsonld"
  )


@pytest.mark.parametrize("package", [str(p.relative_to(REPO_ROOT)) for p in PACKAGES])
def test_every_framework_package_conforms_to_the_shapes(package: str) -> None:
  shapes = Graph().parse(ONTOLOGY_DIR / "shapes.ttl", format="turtle")
  # Arcs and the retired dialects. The element and structure node shapes are
  # the holon's, in test_packages_meet_the_holon_node_shapes.
  conforms, report, _ = validate(
    _package_graphs()[package], shacl_graph=shapes, inference="none"
  )
  messages = sorted({str(m) for m in report.objects(None, SH.resultMessage)})
  assert conforms, f"{package} does not conform to shapes.ttl: {messages[:5]}"
