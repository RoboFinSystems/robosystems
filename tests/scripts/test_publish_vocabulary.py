"""Tests for the public vocabulary catalog builder, run over the real frameworks."""

from __future__ import annotations

import json
import re
from functools import cache
from pathlib import Path

import pytest
from rdflib import RDF, RDFS, Graph

from robosystems.scripts import publish_vocabulary as pv

REPO_ROOT = Path(__file__).resolve().parents[2]
FRAMEWORKS = REPO_ROOT / "frameworks"
ASSET_BASE = "https://assets.example.test/vocabulary/"


@cache
def _build() -> pv.Build:
  build = pv.Build()
  pv.build_vocabulary(FRAMEWORKS / "ontology" / pv.VOCAB_VERSION, build)
  pv.build_packages(FRAMEWORKS, build, ASSET_BASE)
  return build


def _record(key: str) -> dict:
  return json.loads(_build().files[key])


def test_the_real_frameworks_build_without_errors() -> None:
  assert _build().errors == []


def test_every_declared_term_has_a_record_at_its_iri() -> None:
  ontology = Graph().parse(FRAMEWORKS / "ontology" / "v1" / "ontology.ttl")
  declared = {
    str(s)[len(pv.VOCAB) :]
    for kind in (RDFS.Class, RDF.Property)
    for s in ontology.subjects(RDF.type, kind)
    if str(s).startswith(pv.VOCAB)
  }
  published = {term["name"] for term in _build().terms}
  assert published == declared
  for name in declared:
    assert _record(f"vocab/{name}.json")["iri"] == f"{pv.VOCAB}{name}"


def test_a_term_says_what_it_is_and_which_part_it_belongs_to() -> None:
  contribution = _record("vocab/Contribution.json")
  assert contribution["kind"] == "class"
  assert contribution["section"] == "Ledger"
  assert contribution["subclass_of"] == ["prov:Collection"]
  assert "substantiates" in contribution["properties"]
  assert {"roleUri", "structureName", "secType"} <= set(
    _record("vocab/Structure.json")["properties"]
  )
  assert "elementType" in _record("vocab/Element.json")["properties"]
  assert "legalName" in _record("vocab/Entity.json")["properties"]

  element = _record("vocab/element.json")
  assert (element["kind"], element["domain"], element["range"]) == (
    "property",
    "rs:Fact",
    "rs:Element",
  )
  assert element["deprecated"] is False
  assert {t["section"] for t in _build().terms} == {
    "Taxonomy",
    "Packages",
    "Report",
    "Ledger",
  }


def test_a_term_names_what_it_stands_for_outside_the_vocabulary() -> None:
  terse = _record("vocab/terseLabel.json")
  assert terse["see_also"] == ["http://www.xbrl.org/2003/role/terseLabel"]
  assert terse["subproperty_of"] == ["rdfs:label"]

  negated_total = _record("vocab/negatedTotal.json")
  assert negated_total["see_also"] == ["http://xbrl.us/us-gaap/role/label/negatedTotal"]

  replaces = _record("vocab/replaces.json")
  assert replaces["subproperty_of"] == ["dcterms:replaces"]

  assert _record("vocab/InformationBlock.json")["derived_from"] == [
    "http://xbrlsite.com/seattlemethod/objects/12.InformationObjects.pdf"
  ]
  assert _record("vocab/calendarYear.json")["see_also"] == []


def test_a_class_lists_the_properties_it_shares_with_other_classes() -> None:
  """A property on several classes has no domain, so no class's own list has
  it: the record names it as shared, and the property names its classes."""
  structure = _record("vocab/Structure.json")
  assert "blockType" in structure["shared_properties"]
  assert "blockType" not in structure["properties"]
  assert "blockType" in _record("vocab/InformationBlock.json")["shared_properties"]
  assert _record("vocab/blockType.json")["used_on"] == [
    "rs:Structure",
    "rs:InformationBlock",
  ]
  assert _record("vocab/blockType.json")["domain"] is None
  # A property with a domain is on one class and shared with none.
  assert _record("vocab/roleUri.json")["used_on"] == []
  assert _record("vocab/blockType.json")["shared_properties"] == []


def test_a_shared_property_names_two_declared_classes_and_no_domain() -> None:
  graph = Graph().parse(
    data="""
      @prefix rs: <https://robosystems.ai/vocab/> .
      @prefix rdfs: <http://www.w3.org/2000/01/rdf-schema#> .
      @prefix schema: <https://schema.org/> .
      rs:A a rdfs:Class . rs:B a rdfs:Class .
      rs:both schema:domainIncludes rs:A , rs:B ; rdfs:domain rs:A .
      rs:one schema:domainIncludes rs:A .
      rs:stray schema:domainIncludes rs:A , rs:Missing .
      rs:fine schema:domainIncludes rs:B , rs:A .
    """,
    format="turtle",
  )
  build = pv.Build()
  by_class, used_on = pv._shared_properties(graph, {"A": 0, "B": 1}, build)
  assert used_on == {"fine": ["rs:A", "rs:B"]}
  assert by_class == {"A": ["fine"], "B": ["fine"]}
  assert len(build.errors) == 3
  assert any("rs:both has both" in e for e in build.errors)
  assert any("rs:one names one class" in e for e in build.errors)
  assert any("rs:stray" in e and "Missing" in e for e in build.errors)


def test_a_class_lists_what_it_carries_from_another_vocabulary() -> None:
  """A period's dates are XBRL's own terms, so its rs: properties are not all
  it carries: the record names the rest, in the order shapes.ttl lists them."""
  period = _record("vocab/Period.json")
  assert [t["qname"] for t in period["other_properties"]] == [
    "xbrli:periodType",
    "xbrli:instant",
    "xbrli:startDate",
    "xbrli:endDate",
  ]
  instant = period["other_properties"][1]
  assert instant["iri"] == "http://www.xbrl.org/2003/instance#instant"
  assert instant["note"]
  association = _record("vocab/Association.json")
  assert [t["qname"] for t in association["other_properties"]][:2] == [
    "xlink:from",
    "xlink:to",
  ]
  # An rs: path is a property of the vocabulary and is listed as one.
  assert all(
    not t["qname"].startswith("rs:")
    for term in _build().terms
    if term["kind"] == "class"
    for t in _record(f"vocab/{term['name']}.json")["other_properties"]
  )
  assert _record("vocab/element.json")["other_properties"] == []


def test_the_index_lists_every_term_from_another_vocabulary_once() -> None:
  other = pv.catalog(_build(), ASSET_BASE)["vocabulary"]["other_terms"]
  names = [t["qname"] for t in other]
  assert len(names) == len(set(names))
  by_name = {t["qname"]: t for t in other}
  assert by_name["xbrli:periodType"]["used_on"] == ["Account", "Element", "Period"]
  assert by_name["prov:wasGeneratedBy"]["used_on"] == [
    "Entry",
    "LineItem",
    "Transaction",
  ]
  # The negative shape's path is a term no document may use.
  assert "xbrli:contextRef" not in by_name


def test_the_ontology_names_the_same_terms_from_other_vocabularies() -> None:
  """ontology.ttl closes with the list of terms it leaves to their own
  standards; shapes.ttl says which class carries each. One list, two files."""
  text = (FRAMEWORKS / "ontology" / "v1" / "ontology.ttl").read_text()
  block = text[text.index("# Terms from other vocabularies") :]
  listed = set(
    re.findall(r"\b(?:xbrli|xlink|link|owl|skos|rdfs|dcterms|prov):\w+", block)
  )
  shaped = {t["qname"] for t in _build().other_terms}
  assert listed == shaped


def test_a_term_from_another_vocabulary_must_say_what_it_holds() -> None:
  build = pv.Build()
  shapes = """
    @prefix sh: <http://www.w3.org/ns/shacl#> .
    @prefix rs: <https://robosystems.ai/vocab/> .
    @prefix xbrli: <http://www.xbrl.org/2003/instance#> .
    rs:UnitShape a sh:NodeShape ;
      sh:targetClass rs:Unit ;
      sh:property [ sh:path xbrli:measure ; sh:maxCount 1 ] .
  """
  assert pv._other_terms(shapes, build) == ({}, [])
  assert any("xbrli:measure on rs:Unit" in e for e in build.errors)


def test_terms_keep_the_order_they_are_declared_in() -> None:
  terms = {t["name"]: t for t in _build().terms}
  assert sorted(t["order"] for t in terms.values()) == list(range(len(terms)))
  labels = sorted(
    (t for t in terms.values() if "rdfs:label" in t["subproperty_of"]),
    key=lambda t: t["order"],
  )
  names = [t["name"] for t in labels]
  assert names[:3] == ["standardLabel", "terseLabel", "verboseLabel"]
  assert names[-4:] == [
    "negated",
    "negatedTotal",
    "negatedPeriodStart",
    "negatedPeriodEnd",
  ]
  assert names.index("negatedLabel") < names.index("positiveLabel")

  element = _record("vocab/Element.json")["properties"]
  assert [n for n in element if n in names] == names


def test_the_ontology_files_are_published_as_kept() -> None:
  for name in pv.ONTOLOGY_FILES:
    source = (FRAMEWORKS / "ontology" / "v1" / name).read_bytes()
    assert _build().files[f"vocab/v1/{name}"] == source


def test_a_concept_record_sits_at_its_iri_path() -> None:
  assets = _record("taxonomy/rs-gaap/v1/Assets.json")
  assert assets["iri"] == "https://robosystems.ai/taxonomy/rs-gaap/v1/Assets"
  assert assets["qname"] == "rs-gaap:Assets"
  assert assets["package"] == "rs-gaap"
  assert (assets["balance"], assets["period_type"]) == ("debit", "instant")
  assert assets["label"] == "Assets"
  assert assets["references"], "references come from the references package"
  assert any(label["role"] == "total" for label in assets["labels"])

  components = [
    r["element"]["qname"]
    for r in assets["relations"]
    if r["type"] == "calculation" and r["end"] == "to"
  ]
  assert "rs-gaap:AssetsCurrent" in components
  linked = next(
    r["element"]
    for r in assets["relations"]
    if r["element"]["qname"] == "rs-gaap:AssetsCurrent"
  )
  assert linked["path"] == "taxonomy/rs-gaap/v1/AssetsCurrent"
  assert f"{linked['path']}.json" in _build().files


def test_only_our_own_iris_get_a_record() -> None:
  records = [
    key
    for key in _build().files
    if key.endswith(".json") and not key.startswith("vocab/")
  ]
  assert records
  assert all(key.startswith("taxonomy/") for key in records)
  # fac concepts are named on another domain: in their package, no record.
  assert not any("xbrlsite" in key for key in records)
  assert "packages/fac/v1/taxonomy.jsonld" in _build().files


def test_an_unpublished_framework_leaves_no_trace() -> None:
  assert "cm" in pv.UNPUBLISHED_FRAMEWORKS
  assert not any(p["framework"] == "cm" for p in _build().packages)
  assert not any(key.startswith("packages/cm/") for key in _build().files)
  assert not any("seattlemethod" in key for key in _build().files)


def test_each_namespace_lists_its_concepts() -> None:
  namespaces = {n["path"]: n for n in _build().namespaces}
  assert "taxonomy/rs-gaap/v1" in namespaces
  listing = _record("taxonomy/rs-gaap/v1/index.json")
  assert len(listing["concepts"]) == namespaces["taxonomy/rs-gaap/v1"]["concepts"]
  for concept in listing["concepts"]:
    assert f"taxonomy/rs-gaap/v1/{concept['name']}.json" in _build().files


def test_every_published_package_is_counted() -> None:
  sources = [
    path
    for path in FRAMEWORKS.rglob("taxonomy.jsonld")
    if path.relative_to(FRAMEWORKS).parts[0] not in pv.UNPUBLISHED_FRAMEWORKS
  ]
  assert len(_build().packages) == len(sources)
  core = next(p for p in _build().packages if p["standard"] == "rs-gaap")
  assert core["elements"] > 1000
  assert core["file"] == f"{ASSET_BASE}packages/rs-gaap/v1/taxonomy.jsonld"


def test_the_digest_follows_the_content(tmp_path: Path) -> None:
  build = _build()
  index = pv.catalog(build, ASSET_BASE)
  assert index == pv.catalog(build, ASSET_BASE)

  changed = pv.Build(
    files={**build.files, "vocab/Fact.json": b"{}"},
    terms=build.terms,
    packages=build.packages,
    namespaces=build.namespaces,
  )
  assert pv.catalog(changed, ASSET_BASE)["digest"] != index["digest"]

  pv.write_output(tmp_path / "out", index, {"vocab/v1/ontology.ttl": b"x"})
  written = json.loads((tmp_path / "out" / "index.json").read_text())
  assert written["digest"] == index["digest"]
  assert written["vocabulary"]["iri"] == "https://robosystems.ai/vocab/v1"
  assert written["vocabulary"]["files"]["ontology.ttl"] == (
    f"{ASSET_BASE}vocab/v1/ontology.ttl"
  )


def test_the_cli_writes_a_catalog(
  tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
  # Whatever the disk the tests run on; the refusal is tested below.
  monkeypatch.setattr(pv, "ignores_case", lambda _directory: False)
  out = tmp_path / "vocabulary"
  code = pv.main(
    ["--frameworks", str(FRAMEWORKS), "--out", str(out), "--asset-base", ASSET_BASE]
  )
  assert code == 0
  assert json.loads((out / "index.json").read_text())["schema_version"] == 1
  assert (out / "vocab" / "v1" / "ontology.ttl").is_file()


def test_a_class_and_its_property_differ_only_by_case() -> None:
  collisions = pv.case_collisions(_build().files)
  assert ["vocab/Element.json", "vocab/element.json"] in collisions
  assert pv.case_collisions(["a/B.json", "a/c.json"]) == []


def test_the_cli_refuses_a_disk_that_would_merge_them(
  tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
  monkeypatch.setattr(pv, "ignores_case", lambda _directory: True)
  out = tmp_path / "vocabulary"
  code = pv.main(
    ["--frameworks", str(FRAMEWORKS), "--out", str(out), "--asset-base", ASSET_BASE]
  )
  assert code == 1
  assert not out.exists()
  assert "vocab/Element.json / vocab/element.json" in capsys.readouterr().err


def test_ignores_case_answers_for_the_disk_it_is_on(tmp_path: Path) -> None:
  (tmp_path / "Probe").write_bytes(b"")
  expected = (tmp_path / "PROBE").exists()
  assert pv.ignores_case(tmp_path / "out") is expected
  assert not (tmp_path / "out" / ".case-probe").exists()


def test_a_framework_notice_is_published_and_listed_in_the_index() -> None:
  build = _build()
  source = (FRAMEWORKS / "rs-gaap" / "NOTICE").read_text(encoding="utf-8")
  assert build.files["notices/rs-gaap.txt"].decode("utf-8") == source
  assert "Financial Accounting Foundation" in source
  assert "Notice: Authorized Uses" in source

  (notice,) = build.notices
  assert notice["framework"] == "rs-gaap"
  assert notice["file"] == f"{ASSET_BASE}notices/rs-gaap.txt"
  assert notice["summary"][0].startswith("The rs-gaap framework is derived from")
  assert not any("WARRANTY" in paragraph for paragraph in notice["summary"])
  assert pv.catalog(build, ASSET_BASE)["notices"] == build.notices


def test_an_unpublished_framework_publishes_no_notice() -> None:
  assert (FRAMEWORKS / "rs-acfr" / "NOTICE").exists()
  assert "rs-acfr" in pv.UNPUBLISHED_FRAMEWORKS
  build = _build()
  assert "notices/rs-acfr.txt" not in build.files
  assert not [key for key in build.files if "rs-acfr" in key]


def test_two_outputs_claiming_one_key_fail_the_build() -> None:
  build = pv.Build()
  build.add("taxonomy/x/v1/index.json", b"a concept named index")
  build.add("taxonomy/x/v1/index.json", b"the namespace listing")
  assert build.errors == ["two outputs claim taxonomy/x/v1/index.json"]
  assert build.files["taxonomy/x/v1/index.json"] == b"a concept named index"


def test_a_missing_ontology_file_fails_the_build(tmp_path: Path) -> None:
  build = pv.Build()
  pv.build_vocabulary(tmp_path, build)
  assert build.errors and "ontology.ttl" in build.errors[0]


def _named_elements(record: dict) -> list[dict]:
  named = list(record["replaced_by"]) + list(record["equivalent"])
  named += [r["element"] for r in record["relations"]]
  return named


def test_a_link_to_another_concept_names_a_page_that_exists() -> None:
  """A path is a promise that the site serves a record there: an element
  named only as the end of an arc, with no record of its own, gets none."""
  files = _build().files
  dead = sorted(
    {
      f"{key} -> {element['path']}"
      for key in files
      if key.startswith("taxonomy/") and not key.endswith("/index.json")
      for element in _named_elements(json.loads(files[key]))
      if element["path"] and f"{element['path']}.json" not in files
    }
  )
  assert dead == []


def test_an_unrecorded_replacement_is_still_named(tmp_path: Path) -> None:
  """A deprecated concept whose replacement no package declares still names
  it, with no page to link to. No shipped concept is deprecated today, so the
  case is built: one package, one concept, an undeclared replacement."""
  core = FRAMEWORKS / "rs-gaap" / "packages" / "rs-gaap" / "v1" / "taxonomy.jsonld"
  package = tmp_path / "rs-gaap" / "packages" / "rs-gaap" / "v1" / "taxonomy.jsonld"
  package.parent.mkdir(parents=True)
  vocab = "https://robosystems.ai/vocab/"
  package.write_text(
    json.dumps(
      {
        "@context": json.loads(core.read_text())["@context"],
        "standard": "rs-gaap",
        "version": "v1",
        "@graph": [
          {
            "@id": "rs-gaap:OldConcept",
            "@type": "rs:Element",
            "rdfs:label": [{"@value": "Old Concept", "@language": "en"}],
            f"{vocab}deprecated": [{"@type": "xsd:boolean", "@value": True}],
            f"{vocab}replacedBy": [{"@id": "rs-gaap:NewConcept"}],
          }
        ],
      }
    )
  )
  build = pv.Build()
  pv.build_packages(tmp_path, build, ASSET_BASE)
  record = json.loads(build.files["taxonomy/rs-gaap/v1/OldConcept.json"])
  assert record["deprecated"] is True
  (replacement,) = record["replaced_by"]
  assert replacement["iri"].endswith("/NewConcept")
  assert replacement["path"] is None
