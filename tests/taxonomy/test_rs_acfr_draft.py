"""The draft rs-acfr framework: well formed, and not yet a framework.

It is read as JSON here, not through the package loader, which does not know
the framework's prefixes until it is seeded.
"""

from __future__ import annotations

import importlib.util
import json

import pytest

from robosystems.taxonomy.discovery import FRAMEWORKS_DIR, list_framework_manifests

ROOT = FRAMEWORKS_DIR / "rs-acfr"


def _builder():
  """The draft's builder lives with the draft, outside the platform package."""
  spec = importlib.util.spec_from_file_location(
    "rs_acfr_build", ROOT / "scripts" / "build.py"
  )
  assert spec and spec.loader
  module = importlib.util.module_from_spec(spec)
  spec.loader.exec_module(module)
  return module


BUILDER = _builder()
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


def test_the_outline_names_every_concept_as_it_is_cited(elements):
  """With GASB's prefix where GASB has the element, and ours otherwise."""
  outline = (ROOT / "outline.md").read_text()
  for qname, node in elements.items():
    if node["elementType"] in {"concept", "member"}:
      name = qname.split(":")[1]
      prefix = "gasb" if name in BUILDER.GASB_NAMED else "rs-acfr"
      assert f"{prefix}:{name}: " in outline, qname
  assert {q.split(":")[1] for q in elements} >= BUILDER.GASB_NAMED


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


def test_a_term_sits_on_the_side_its_weight_says(elements, calculations):
  """XBRL's rule: a term on its total's side adds, one on the other side
  subtracts. The net position identity is the one exception, and it is spelled
  out: assets and deferred outflows less liabilities and deferred inflows is
  arithmetic across the two sides, which that rule cannot express."""
  identity = {}
  for arc in calculations:
    total, term = elements[arc["from"]["@id"]], elements[arc["to"]["@id"]]
    if arc["role"].endswith("/calculation/net-position-identity"):
      identity[arc["to"]["@id"]] = arc["weight"]
      continue
    if "balance" not in total or "balance" not in term:
      continue
    same_side = total["balance"] == term["balance"]
    assert arc["weight"] == (1.0 if same_side else -1.0), arc["@id"]
  assert identity == {
    "rs-acfr:Assets": 1.0,
    "rs-acfr:DeferredOutflowsOfResources": 1.0,
    "rs-acfr:Liabilities": -1.0,
    "rs-acfr:DeferredInflowsOfResources": -1.0,
  }
  for qname in ("rs-acfr:Assets", "rs-acfr:DeferredOutflowsOfResources"):
    assert elements[qname]["balance"] == "debit"
  for qname in ("rs-acfr:Liabilities", "rs-acfr:DeferredInflowsOfResources"):
    assert elements[qname]["balance"] == "credit"


def test_the_bridge_holds_parts_only(elements):
  """A GASB concept that is an element has the element's name and no arc; one
  in the bridge is a part of exactly one element."""
  seen: set[str] = set()
  for node in _graph("bridges/gasb-to-rs-acfr"):
    concept = node["@id"]
    assert concept.startswith("gasb:") and concept not in seen, concept
    seen.add(concept)
    assert f"rs-acfr:{concept.split(':')[1]}" not in elements, concept
    assert "equivalent" not in node, concept
    targets = node["skos:broadMatch"]
    assert len(targets) == 1, concept
    assert elements[targets[0]["@id"]]["elementType"] == "concept", concept
  assert seen


@pytest.mark.parametrize(
  ("gasb_name", "element"),
  [
    # the current portion of debt is long-term debt, not a payable
    ("BondsNotesAndLoansPayableWithinOneYear", "LongTermLiabilitiesDueInOneYear"),
    ("AccountsPayable", "PayablesAndAccruedLiabilities"),
    ("Payables", "PayablesAndAccruedLiabilities"),
    ("AccruedLiabilities", "PayablesAndAccruedLiabilities"),
    ("InterestPayable", "PayablesAndAccruedLiabilities"),
    ("Cash", "CashCashEquivalentsAndInvestments"),
    ("Investments", "CashCashEquivalentsAndInvestments"),
    ("ConstructionInProgress", "NondepreciableCapitalAssets"),
    ("NetPensionAssets", "NetPensionAndOtherPostemploymentBenefitsAssets"),
    ("NetPositionRestrictedAmountCustom", "NetPositionRestricted"),
    ("SalesTax", "SalesAndUseTax"),
    ("MotorFuelTax", "MotorFuelAndTransportationTaxes"),
    ("RealPropertyTax", "PropertyTaxes"),
    # a tax no rule names, franchise tax included, is another tax
    ("FranchiseTax", "OtherTaxes"),
    ("SomeNewTax", "OtherTaxes"),
    # the tree is net, so a gross amount or an allowance is left out on purpose
    ("BuildingsGross", ""),
    ("BuildingsAccumulatedDepreciation", ""),
    # so is a total GASB prints across two of its sections
    ("AssetsAndDeferredOutflowsOfResources", ""),
    ("LiabilitiesAndDeferredInflowsOfResourcesNetPosition", ""),
    # and a concept no rule names is reported as unmatched, not guessed
    ("DebtServiceExpenditures", None),
  ],
)
def test_a_gasb_concept_rolls_into_the_element_the_rules_name(gasb_name, element):
  """The rules are first match wins, so their order is part of the curation."""
  assert BUILDER.bridge_target(gasb_name) == element


def test_the_roll_up_settings_name_what_is_here(elements):
  """roll-up/v1.json is what a roll-up tool reads: it sits in a folder of its
  own so discovery does not take it for the manifest."""
  config = json.loads((ROOT / "roll-up" / "v1.json").read_text())
  for key in ("elements", "presentation", "calculations", "bridge"):
    assert (ROOT / config[key]).exists(), key
  assert set(config["source_named"]) == set(BUILDER.GASB_NAMED)
  named = {f"rs-acfr:{name}" for axis in config["member_elements"].values() for name in axis.values()}  # fmt: skip
  assert named <= set(elements)
  calculation_roles = {arc["role"] for arc in _graph("packages/rs-acfr-calculations") if arc["@type"] == "rs:Association"}  # fmt: skip
  assert set(config["tree_roles"]) < calculation_roles
  bridged = {node["@id"].split(":")[1] for node in _graph("bridges/gasb-to-rs-acfr")}
  left_out = set(config["left_out"])
  assert left_out and not left_out & bridged
  assert all(BUILDER.bridge_target(name) == "" for name in left_out)


def test_the_builder_writes_what_is_checked_in(tmp_path):
  """Without GASB's schema the builder writes the packages and the outline;
  what it writes is what the repository holds."""
  BUILDER.build(tmp_path, None)
  for relative in (
    "outline.md",
    "packages/rs-acfr/v1/taxonomy.jsonld",
    "packages/rs-acfr-presentation/v1/taxonomy.jsonld",
    "packages/rs-acfr-calculations/v1/taxonomy.jsonld",
  ):
    assert (tmp_path / relative).read_text() == (ROOT / relative).read_text(), relative
  # the left-out list needs GASB's schema, which a run without it cannot rebuild
  rebuilt = json.loads((tmp_path / "roll-up" / "v1.json").read_text())
  held = json.loads((ROOT / "roll-up" / "v1.json").read_text())
  assert {**rebuilt, "left_out": []} == {**held, "left_out": []}


def test_every_rule_names_an_element(elements):
  for pattern, target in BUILDER.BRIDGE:
    assert not target or f"rs-acfr:{target}" in elements, pattern
