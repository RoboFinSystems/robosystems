#!/usr/bin/env python3
"""Build the public vocabulary catalog: what each ``robosystems.ai`` IRI names.

The ``rs:`` vocabulary and the framework packages mint IRIs under
``https://robosystems.ai/``: ``/vocab/Fact``, ``/taxonomy/rs-gaap/v1/Assets``.
This writes what the site needs to answer each one, in the shape the docs
catalog takes: an index, one small record per IRI, and the source files.

    index.json
    vocab/v1/ontology.ttl, context.jsonld, shapes.ttl     the files as kept
    vocab/{Term}.json                                      one per rs: term
    taxonomy/{...}/{Concept}.json                          one per element of ours
    packages/{standard}/v1/taxonomy.jsonld                 each package as kept
    notices/{framework}.txt                                a framework's NOTICE, as kept

A record sits at its IRI's path plus ``.json``, so the site finds it without a
lookup. Only IRIs under ``https://robosystems.ai/`` get a record: an ``fac``
concept is named on someone else's domain and is listed in its package alone.
A framework in ``UNPUBLISHED_FRAMEWORKS`` is not published: ``cm`` is seeded,
but its two posting-role concepts are read by nothing a customer sees, and
``rs-acfr`` is a draft that is not seeded yet.

``digest`` hashes the whole output, so the Publish Docs workflow's vocabulary job skips the upload when
nothing changed.

Usage:
    just vocabulary-build
    uv run --no-project --with rdflib python robosystems/scripts/publish_vocabulary.py \\
        --frameworks frameworks --out build/vocabulary
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
import sys
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import cast

from rdflib import RDF, RDFS, Dataset, Graph, Literal, Namespace, URIRef
from rdflib.namespace import DCTERMS, OWL, SKOS
from rdflib.term import Node

SCHEMA_VERSION = 1
SITE = "https://robosystems.ai/"
VOCAB = f"{SITE}vocab/"
VOCAB_VERSION = "v1"
DEFAULT_ASSET_BASE = "https://assets.robosystems.ai/vocabulary/"
UNPUBLISHED_FRAMEWORKS = frozenset({"cm", "rs-acfr"})

RS = Namespace(VOCAB)
XBRLI = Namespace("http://www.xbrl.org/2003/instance#")
XLINK = Namespace("http://www.w3.org/1999/xlink#")
LINK = Namespace("http://www.xbrl.org/2003/linkbase#")
OWL_DEPRECATED = URIRef("http://www.w3.org/2002/07/owl#deprecated")
SH = Namespace("http://www.w3.org/ns/shacl#")
# Where a term used on several classes is used. Unlike rdfs:domain it entails nothing.
DOMAIN_INCLUDES = URIRef("https://schema.org/domainIncludes")

ONTOLOGY_FILES = ("ontology.ttl", "context.jsonld", "shapes.ttl")
# `# 1. Taxonomy: ...` opens a part of ontology.ttl.
SECTION_HEADING = re.compile(r"^# (\d)\. ([A-Za-z]+)")
TERM_SUBJECT = re.compile(r"^rs:([A-Za-z0-9]+) a ")


@dataclass
class Build:
  files: dict[str, bytes] = field(default_factory=dict)
  terms: list[dict[str, object]] = field(default_factory=list)
  other_terms: list[dict[str, object]] = field(default_factory=list)
  packages: list[dict[str, object]] = field(default_factory=list)
  namespaces: list[dict[str, object]] = field(default_factory=list)
  notices: list[dict[str, object]] = field(default_factory=list)
  errors: list[str] = field(default_factory=list)

  def add(self, key: str, content: bytes) -> None:
    """Record one output file. Two things that claim the same key is an error:
    a concept named ``index`` would otherwise be overwritten by its namespace's
    listing, silently."""
    if key in self.files:
      self.errors.append(f"two outputs claim {key}")
      return
    self.files[key] = content


def _json(record: object) -> bytes:
  return (json.dumps(record, indent=2, ensure_ascii=False) + "\n").encode("utf-8")


def _text(value: object) -> str | None:
  return str(value) if value is not None else None


def _site_path(iri: str) -> str | None:
  """The path a ``robosystems.ai`` IRI is served at, or None for anyone else's."""
  if not iri.startswith(SITE):
    return None
  path = iri[len(SITE) :].strip("/")
  return path or None


# ── The rs: vocabulary ──────────────────────────────────────────────────────


def _sections(ontology_text: str) -> dict[str, str]:
  """Which part of ``ontology.ttl`` each term is declared in."""
  current = "Vocabulary"
  placed: dict[str, str] = {}
  for line in ontology_text.splitlines():
    if match := SECTION_HEADING.match(line):
      current = match.group(2)
    elif match := TERM_SUBJECT.match(line):
      placed[match.group(1)] = current
  return placed


def _compact(iri: object, prefixes: dict[str, str]) -> str | None:
  if iri is None:
    return None
  text = str(iri)
  for prefix, namespace in sorted(prefixes.items(), key=lambda p: -len(p[1])):
    if text.startswith(namespace) and text != namespace:
      return f"{prefix}:{text[len(namespace) :]}"
  return text


def _other_terms(
  shapes_text: str, build: Build
) -> tuple[dict[str, list[dict[str, object]]], list[dict[str, object]]]:
  """The terms from another vocabulary each class carries, from ``shapes.ttl``.

  A period's dates are ``xbrli:``, an arc's ends are ``xlink:``: the documents
  use the standard's own term where it has one, so ``ontology.ttl`` declares
  none of them and a class's ``rs:`` properties are not everything it carries.
  A shape says which class takes which term (``sh:targetClass`` and a
  property's ``sh:path``), and what it holds there (``sh:description``).

  Returns the terms by class name, in the order the shape lists them, and
  every term once with the classes that carry it, in the order the file
  first names them.
  """
  graph = Graph().parse(data=shapes_text, format="turtle")
  prefixes = {prefix: str(ns) for prefix, ns in graph.namespaces() if prefix}
  by_class: dict[str, list[dict[str, object]]] = {}
  used_on: dict[str, list[str]] = defaultdict(list)
  placed: dict[str, tuple[int, str]] = {}
  for shape, cls in sorted(graph.subject_objects(SH.targetClass)):
    if not str(cls).startswith(VOCAB):
      continue
    name = str(cls)[len(VOCAB) :]
    declared_at = shapes_text.find(f"{_compact(shape, prefixes)} a sh:NodeShape")
    terms: list[tuple[int, dict[str, object]]] = []
    for constraint in graph.objects(shape, SH.property):
      path = graph.value(constraint, SH.path)
      if not isinstance(path, URIRef) or str(path).startswith(VOCAB):
        continue
      qname = _compact(path, prefixes) or str(path)
      note = _text(graph.value(constraint, SH.description))
      if note is None:
        build.errors.append(
          f"shapes.ttl: {qname} on rs:{name} has no sh:description: the "
          "vocabulary page has nothing to say it holds"
        )
        continue
      at = shapes_text.find(f"sh:path {qname} ", max(declared_at, 0))
      terms.append((at, {"qname": qname, "iri": str(path), "note": note}))
      placed.setdefault(qname, (at, str(path)))
      placed[qname] = min(placed[qname], (at, str(path)))
      used_on[qname].append(name)
    if terms:
      by_class.setdefault(name, []).extend(
        term for _, term in sorted(terms, key=lambda pair: pair[0])
      )
  every = [
    {"qname": qname, "iri": iri, "used_on": sorted(set(used_on[qname]))}
    for qname, (_, iri) in sorted(placed.items(), key=lambda item: item[1])
  ]
  return by_class, every


def _shared_properties(
  graph: Graph, position: dict[str, int], build: Build
) -> tuple[dict[str, list[str]], dict[str, list[str]]]:
  """The properties several classes carry, from ``schema:domainIncludes``.

  A property on one class declares it as ``rdfs:domain``. One on several
  cannot, since a domain would call every node that carries it a member of
  each, so it names them with ``schema:domainIncludes``.

  Returns the properties by class name and the classes (as ``rs:`` names) by
  property name, both in the order ``ontology.ttl`` declares them.
  """
  classes = {
    str(c)[len(VOCAB) :]
    for c in graph.subjects(RDF.type, RDFS.Class)
    if str(c).startswith(VOCAB)
  }

  def place(name: str) -> tuple[int, str]:
    return position.get(name, len(position)), name

  by_class: dict[str, list[str]] = defaultdict(list)
  used_on: dict[str, list[str]] = {}
  for prop in sorted(set(graph.subjects(DOMAIN_INCLUDES, None)), key=str):
    name = str(prop)[len(VOCAB) :]
    named = {str(c)[len(VOCAB) :] for c in graph.objects(prop, DOMAIN_INCLUDES)}
    if (prop, RDFS.domain, None) in graph:
      build.errors.append(
        f"ontology.ttl: rs:{name} has both rdfs:domain and schema:domainIncludes"
      )
    elif unknown := sorted(named - classes):
      build.errors.append(
        f"ontology.ttl: rs:{name} is used on {unknown}, which the file does not "
        "declare as classes"
      )
    elif len(named) < 2:
      build.errors.append(
        f"ontology.ttl: rs:{name} names one class in schema:domainIncludes: "
        "a property on one class declares it as rdfs:domain"
      )
    else:
      used_on[name] = [f"rs:{c}" for c in sorted(named, key=place)]
      for cls in named:
        by_class[cls].append(name)
  return {c: sorted(props, key=place) for c, props in by_class.items()}, used_on


def build_vocabulary(ontology_dir: Path, build: Build) -> None:
  for name in ONTOLOGY_FILES:
    path = ontology_dir / name
    if not path.is_file():
      build.errors.append(f"missing {path}")
      return
    build.add(f"vocab/{VOCAB_VERSION}/{name}", path.read_bytes())

  text = (ontology_dir / "ontology.ttl").read_text(encoding="utf-8")
  graph = Graph().parse(data=text, format="turtle")
  prefixes = {prefix: str(ns) for prefix, ns in graph.namespaces() if prefix}
  sections = _sections(text)
  # The file is arranged on purpose (label roles in families, for one), so a
  # term's place in it is published and the site can list terms that way.
  position = {name: i for i, name in enumerate(sections)}
  other_by_class, build.other_terms = _other_terms(
    (ontology_dir / "shapes.ttl").read_text(encoding="utf-8"), build
  )

  used_by: dict[str, list[str]] = defaultdict(list)
  for prop in graph.subjects(RDF.type, RDF.Property):
    for cls in graph.objects(prop, RDFS.domain):
      if str(cls).startswith(VOCAB):
        used_by[str(cls)[len(VOCAB) :]].append(str(prop)[len(VOCAB) :])
  shared_by, used_on = _shared_properties(graph, position, build)

  for subject in sorted(cast("set[URIRef]", set(graph.subjects(RDF.type, None)))):
    iri = str(subject)
    if not iri.startswith(VOCAB) or iri == f"{VOCAB}{VOCAB_VERSION}":
      continue
    name = iri[len(VOCAB) :]
    kinds = set(graph.objects(subject, RDF.type))
    kind = "class" if RDFS.Class in kinds else "property"
    if name not in sections:
      build.errors.append(f"ontology.ttl: rs:{name} is in no numbered part")
      continue
    record: dict[str, object] = {
      "iri": iri,
      "name": name,
      "qname": f"rs:{name}",
      "kind": kind,
      "section": sections[name],
      "label": _text(graph.value(subject, RDFS.label)),
      "comment": _text(graph.value(subject, RDFS.comment)),
      "deprecated": (subject, OWL_DEPRECATED, None) in graph,
      "domain": _compact(graph.value(subject, RDFS.domain), prefixes),
      "range": _compact(graph.value(subject, RDFS.range), prefixes),
      "subclass_of": sorted(
        c
        for o in graph.objects(subject, RDFS.subClassOf)
        if (c := _compact(o, prefixes))
      ),
      "subproperty_of": sorted(
        c
        for o in graph.objects(subject, RDFS.subPropertyOf)
        if (c := _compact(o, prefixes))
      ),
      # Where the term comes from outside this vocabulary, as full IRIs: the
      # standard's counterpart it stands for, and the work it was derived from.
      "see_also": sorted(str(o) for o in graph.objects(subject, RDFS.seeAlso)),
      "derived_from": sorted(str(o) for o in graph.objects(subject, DCTERMS.source)),
      "order": position[name],
      "properties": (
        sorted(used_by.get(name, []), key=lambda p: (position.get(p, len(position)), p))
        if kind == "class"
        else []
      ),
      # The properties the class has in common with other classes.
      "shared_properties": shared_by.get(name, []) if kind == "class" else [],
      # On a property used on several classes, those classes; one with a
      # domain, or none declared, has an empty list.
      "used_on": used_on.get(name, []),
      # What the class carries that another vocabulary names, from shapes.ttl.
      "other_properties": other_by_class.get(name, []) if kind == "class" else [],
    }
    build.add(f"vocab/{name}.json", _json(record))
    build.terms.append(
      {
        key: record[key]
        for key in (
          "name",
          "kind",
          "section",
          "order",
          "label",
          "comment",
          "deprecated",
          "subproperty_of",
        )
      }
    )


# ── The framework packages ──────────────────────────────────────────────────


def _load(path: Path) -> Graph:
  dataset = Dataset()
  dataset.parse(path, format="json-ld")
  graph = Graph()
  for s, p, o, _ in dataset.quads():
    graph.add((s, p, o))
  return graph


def _literal(graph: Graph, subject: Node, predicate: URIRef) -> object:
  value = graph.value(subject, predicate)
  return value.toPython() if isinstance(value, Literal) else _text(value)


def _label(graph: Graph, subject: URIRef) -> str | None:
  for predicate in (RDFS.label, SKOS.prefLabel):
    if (value := graph.value(subject, predicate)) is not None:
      return str(value)
  return None


def _name(graph: Graph, node: object) -> dict[str, object]:
  """How one record points at another element: its QName, label and page.

  The page only for an element that gets a record of its own: a replacement
  or arc end no package declares is named, but has no page to link to.
  """
  iri = str(node)
  is_element = isinstance(node, URIRef) and (node, RDF.type, RS.Element) in graph
  qname = graph.value(node, RS.internalId) if isinstance(node, URIRef) else None
  return {
    "iri": iri,
    "qname": _text(qname),
    "label": _label(graph, node) if isinstance(node, URIRef) else None,
    "path": _site_path(iri) if is_element else None,
  }


def _relations(graph: Graph) -> dict[URIRef, list[dict[str, object]]]:
  by_element: dict[URIRef, list[dict[str, object]]] = defaultdict(list)
  for arc in graph.subjects(RDF.type, RS.Association):
    source = graph.value(arc, XLINK["from"])
    target = graph.value(arc, XLINK.to)
    if not isinstance(source, URIRef) or not isinstance(target, URIRef):
      continue
    shared = {
      "type": _text(graph.value(arc, RS.associationType)),
      "arcrole": _text(graph.value(arc, XLINK.arcrole)),
      "role": _text(graph.value(arc, XLINK.role)),
      "weight": _literal(graph, arc, LINK.weight),
      "order": _literal(graph, arc, LINK.order),
    }
    by_element[source].append({**shared, "end": "to", "element": _name(graph, target)})
    by_element[target].append(
      {**shared, "end": "from", "element": _name(graph, source)}
    )
  return by_element


def _sort_key(relation: dict[str, object]) -> tuple[str, ...]:
  element = relation["element"]
  assert isinstance(element, dict)
  return (
    str(relation["type"]),
    str(relation["role"]),
    str(relation["end"]),
    str(element["iri"]),
  )


# A framework's NOTICE opens with our own statement of what the framework is
# derived from; a line of dashes separates it from the upstream notice it quotes.
NOTICE_RULE = re.compile(r"^-{20,}$", re.MULTILINE)


def build_notices(frameworks_dir: Path, build: Build, asset_base: str) -> None:
  """Publish each published framework's NOTICE and list it in the index."""
  for path in sorted(frameworks_dir.glob("*/NOTICE")):
    framework = path.parent.name
    if framework in UNPUBLISHED_FRAMEWORKS:
      continue
    text = path.read_text(encoding="utf-8")
    key = f"notices/{framework}.txt"
    build.add(key, text.encode("utf-8"))
    summary = NOTICE_RULE.split(text, maxsplit=1)[0]
    build.notices.append(
      {
        "framework": framework,
        "summary": [" ".join(p.split()) for p in summary.split("\n\n") if p.strip()],
        "file": f"{asset_base}{key}",
      }
    )


def build_packages(frameworks_dir: Path, build: Build, asset_base: str) -> None:
  build_notices(frameworks_dir, build, asset_base)
  union = Graph()
  declared_in: dict[Node, str] = {}
  for path in sorted(frameworks_dir.rglob("taxonomy.jsonld")):
    if path.relative_to(frameworks_dir).parts[0] in UNPUBLISHED_FRAMEWORKS:
      continue
    document = json.loads(path.read_text(encoding="utf-8"))
    standard = str(document.get("standard") or path.parts[-3])
    version = str(document.get("version") or path.parts[-2])
    key = f"packages/{standard}/{version}/taxonomy.jsonld"
    build.add(key, path.read_bytes())
    graph = _load(path)
    framework = path.relative_to(frameworks_dir).parts[0]
    elements = set(graph.subjects(RDF.type, RS.Element))
    for element in elements:
      declared_in.setdefault(element, standard)
    build.packages.append(
      {
        "standard": standard,
        "version": version,
        "framework": framework,
        "taxonomy_type": document.get("taxonomy_type"),
        "namespace": document.get("namespace_uri"),
        "description": document.get("description"),
        "elements": len(elements),
        "associations": len(set(graph.subjects(RDF.type, RS.Association))),
        "structures": len(set(graph.subjects(RDF.type, RS.Structure))),
        "file": f"{asset_base}{key}",
      }
    )
    union += graph
  if not build.packages:
    build.errors.append(f"no taxonomy.jsonld under {frameworks_dir}")
    return

  relations = _relations(union)
  by_namespace: dict[str, list[dict[str, object]]] = defaultdict(list)
  for element in sorted(cast("set[URIRef]", set(union.subjects(RDF.type, RS.Element)))):
    path = _site_path(str(element))
    if path is None:
      continue
    namespace_path, _, local = path.rpartition("/")
    qname = _text(union.value(element, RS.internalId))
    references = [
      {
        "type": _text(union.value(node, RS.refType)),
        "citation": _text(union.value(node, RS.citation)),
      }
      for node in union.objects(element, DCTERMS.references)
    ]
    labels = [
      {
        "role": _text(union.value(node, RS.role)),
        "language": _text(union.value(node, RS.labelLanguage)),
        "text": _text(union.value(node, RDFS.label)),
      }
      for node in union.objects(element, RS.labelRole)
    ]
    record: dict[str, object] = {
      "iri": str(element),
      "qname": qname,
      "name": local,
      "namespace": f"{SITE}{namespace_path}/",
      "package": declared_in.get(element),
      "label": _label(union, element),
      "documentation": _text(union.value(element, RDFS.comment)),
      "element_type": _text(union.value(element, RS.elementType)),
      "item_type": _text(union.value(element, RS.itemType)),
      "balance": _text(union.value(element, XBRLI.balance)),
      "period_type": _text(union.value(element, XBRLI.periodType)),
      "abstract": _literal(union, element, RS.abstract),
      "monetary": _literal(union, element, RS.monetary),
      "deprecated": bool(_literal(union, element, RS.deprecated)),
      "replaced_by": [_name(union, o) for o in union.objects(element, RS.replacedBy)],
      "is_structure": (element, RDF.type, RS.Structure) in union,
      "traits": sorted(str(o) for o in union.objects(element, RS.hasTrait)),
      "labels": sorted(labels, key=lambda r: (str(r["role"]), str(r["text"]))),
      "references": sorted(references, key=lambda r: str(r["citation"])),
      "equivalent": sorted(
        (_name(union, o) for o in union.objects(element, OWL.equivalentClass)),
        key=lambda r: str(r["iri"]),
      ),
      "relations": sorted(relations.get(element, []), key=_sort_key),
    }
    build.add(f"{path}.json", _json(record))
    by_namespace[namespace_path].append(
      {
        "name": local,
        "qname": qname,
        "label": record["label"],
        "element_type": record["element_type"],
        "abstract": record["abstract"],
      }
    )

  for namespace_path, concepts in sorted(by_namespace.items()):
    listing = sorted(concepts, key=lambda c: str(c["name"]))
    build.add(
      f"{namespace_path}/index.json",
      _json({"namespace": f"{SITE}{namespace_path}/", "concepts": listing}),
    )
    build.namespaces.append(
      {
        "namespace": f"{SITE}{namespace_path}/",
        "path": namespace_path,
        "concepts": len(listing),
        "index": f"{asset_base}{namespace_path}/index.json",
      }
    )


# ── The catalog ─────────────────────────────────────────────────────────────


def catalog(build: Build, asset_base: str) -> dict[str, object]:
  index: dict[str, object] = {
    "schema_version": SCHEMA_VERSION,
    "asset_base": asset_base,
    "vocabulary": {
      "iri": f"{VOCAB}{VOCAB_VERSION}",
      "namespace": VOCAB,
      "files": {
        name: f"{asset_base}vocab/{VOCAB_VERSION}/{name}" for name in ONTOLOGY_FILES
      },
      "terms": sorted(build.terms, key=lambda t: str(t["name"])),
      "other_terms": build.other_terms,
    },
    "namespaces": build.namespaces,
    "notices": build.notices,
    "packages": sorted(build.packages, key=lambda p: (p["framework"], p["standard"])),
  }
  hasher = hashlib.sha256(json.dumps(index, sort_keys=True).encode("utf-8"))
  for key in sorted(build.files):
    hasher.update(key.encode("utf-8"))
    hasher.update(build.files[key])
  return {"digest": hasher.hexdigest(), **index}


def case_collisions(keys: Iterable[str]) -> list[list[str]]:
  """Output keys that differ only by case, such as ``vocab/Element.json``
  (the class) and ``vocab/element.json`` (the property that points at one).

  The vocabulary names a class and its property this way on purpose, as PROV-O
  does with prov:Entity and prov:entity, and the CDN keeps the two apart.
  """
  groups: dict[str, list[str]] = defaultdict(list)
  for key in keys:
    groups[key.casefold()].append(key)
  return sorted(sorted(group) for group in groups.values() if len(group) > 1)


def ignores_case(directory: Path) -> bool:
  """Whether the filesystem ``directory`` is on treats two names that differ
  only by case as one file, as macOS does by default."""
  directory.mkdir(parents=True, exist_ok=True)
  probe = directory / ".case-probe"
  probe.write_bytes(b"")
  try:
    return (directory / ".CASE-PROBE").exists()
  finally:
    probe.unlink()


def write_output(
  out_dir: Path, index: dict[str, object], files: dict[str, bytes]
) -> None:
  if out_dir.exists():
    shutil.rmtree(out_dir)
  for key, content in files.items():
    target = out_dir / key
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(content)
  (out_dir / "index.json").write_bytes(_json(index))


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
  parser = argparse.ArgumentParser(
    description="Build the public vocabulary catalog from frameworks/",
    formatter_class=argparse.RawDescriptionHelpFormatter,
  )
  parser.add_argument(
    "--frameworks", type=Path, required=True, help="the frameworks directory"
  )
  parser.add_argument(
    "--out", type=Path, required=True, help="output directory (replaced)"
  )
  parser.add_argument(
    "--asset-base",
    default=DEFAULT_ASSET_BASE,
    help=f"public URL the output is served under (default {DEFAULT_ASSET_BASE})",
  )
  return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
  args = parse_args(argv)
  asset_base = (
    args.asset_base if args.asset_base.endswith("/") else f"{args.asset_base}/"
  )
  build = Build()
  build_vocabulary(args.frameworks / "ontology" / VOCAB_VERSION, build)
  build_packages(args.frameworks, build, asset_base)
  if build.errors:
    for error in build.errors:
      print(f"error: {error}", file=sys.stderr)
    return 1

  index = catalog(build, asset_base)
  collisions = case_collisions(build.files)
  if collisions and ignores_case(args.out.parent):
    print(
      f"error: {args.out} is on a filesystem that ignores case, and "
      f"{len(collisions)} pairs of files differ only by case "
      f"({', '.join(' / '.join(pair) for pair in collisions[:3])}, ...): one of "
      "each pair would overwrite the other. Build to a case-sensitive volume. "
      "The published catalog is unaffected; the CDN keeps them apart.",
      file=sys.stderr,
    )
    return 1
  write_output(args.out, index, build.files)
  print(
    f"{len(build.terms)} terms, "
    f"{sum(int(str(n['concepts'])) for n in build.namespaces)} concepts in "
    f"{len(build.namespaces)} namespaces, {len(build.packages)} packages, "
    f"{len(build.files)} files, digest {index['digest']}"
  )
  return 0


if __name__ == "__main__":
  sys.exit(main())
