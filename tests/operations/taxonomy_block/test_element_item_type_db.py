"""What an authored element is: its value domain and its abstract flag, kept by
every taxonomy block handler and returned on the envelope read.

Against the extensions database with a throwaway tenant provisioned from the
library, so the parent standard, the validators and the rule persistence are
the real ones.
"""

from __future__ import annotations

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.exc import OperationalError

from robosystems.config import env
from robosystems.db.extensions import extensions_session
from robosystems.models.api.taxonomy_block import (
  CreateTaxonomyBlockRequest,
  TaxonomyBlockAssociationRequest,
  TaxonomyBlockElementRequest,
  TaxonomyBlockRuleRequest,
  TaxonomyBlockStructureRequest,
  UpdateTaxonomyBlockRequest,
)
from robosystems.models.extensions import Element, Entity, Taxonomy
from robosystems.operations.taxonomy_block import (
  chart_of_accounts,
  custom_ontology,
  reporting_extension,
)
from tests.tenant_schema import claim_provisioned_schema, release_tenant_schema

pytestmark = pytest.mark.integration

GRAPH = "kgdddddddddddddddd48"
PARENT = "ent_item_type_parent"
REVENUE = "rs-gaap:RevenueFromContractWithCustomerExcludingAssessedTax"
COST = "rs-gaap:CostOfGoodsAndServicesSold"


@pytest.fixture()
def session():
  url = env.EXTENSIONS_DATABASE_URL
  if not url:
    pytest.skip("EXTENSIONS_DATABASE_URL not configured")
  engine = create_engine(url)
  try:
    with engine.connect() as probe:
      probe.execute(text("SELECT 1"))
  except OperationalError as exc:
    engine.dispose()
    pytest.skip(f"extensions database unreachable: {exc.orig}")
  try:
    claim_provisioned_schema(GRAPH)
    with extensions_session(GRAPH) as session:
      session.add(
        Entity(
          id=PARENT,
          name="Item Type Corp",
          entity_type="corporation",
          is_parent=True,
          created_by="usr_1",
        )
      )
      session.flush()
      yield session
  finally:
    with engine.begin() as conn:
      release_tenant_schema(conn, GRAPH)
    engine.dispose()


def _library_id(session) -> str:
  return str(
    session.execute(
      select(Taxonomy.id).where(Taxonomy.standard == "rs-gaap")
    ).scalar_one()
  )


def _derive(target: str) -> TaxonomyBlockRuleRequest:
  name = target.split(":", 1)[-1]
  return TaxonomyBlockRuleRequest(
    name=f"derive-{name}",
    rule_category="ReportingSystemSpecificRule",
    rule_pattern="Derive",
    expression=f"${name} = (($Revenue - $Cost) / $Revenue)",
    variables=[
      {"variable_name": name, "variable_qname": target},
      {"variable_name": "Revenue", "variable_qname": REVENUE},
      {"variable_name": "Cost", "variable_qname": COST},
    ],
    severity="info",
    target_element_qname=target,
  )


def _metric_catalog(session) -> str:
  return reporting_extension.create(
    session,
    CreateTaxonomyBlockRequest(
      name="House Metrics",
      taxonomy_type="reporting_extension",
      parent_taxonomy_id=_library_id(session),
      elements=[
        TaxonomyBlockElementRequest(
          qname="house:MetricsAbstract",
          name="House Metrics",
          element_type="abstract",
          period_type="duration",
          is_monetary=False,
        ),
        TaxonomyBlockElementRequest(
          qname="house:GrossMarginPercent",
          name="Gross Margin %",
          period_type="duration",
          is_monetary=False,
          item_type="percent",
        ),
        TaxonomyBlockElementRequest(
          qname="house:CostEfficiency",
          name="Cost Efficiency",
          period_type="duration",
          is_monetary=False,
        ),
      ],
      structures=[
        TaxonomyBlockStructureRequest(
          name="House Metrics",
          block_type="metric",
          concept_arrangement="arithmetic",
        )
      ],
      associations=[
        TaxonomyBlockAssociationRequest(
          structure_ref="House Metrics",
          from_ref="house:MetricsAbstract",
          to_ref=qname,
          association_type="presentation",
          order_value=float(i + 1),
        )
        for i, qname in enumerate(["house:GrossMarginPercent", "house:CostEfficiency"])
      ],
      rules=[_derive("house:GrossMarginPercent"), _derive("house:CostEfficiency")],
    ),
    "usr_1",
  )


def _stored(session, qnames: list[str]) -> dict[str, tuple]:
  session.expire_all()
  return {
    str(e.qname): (e.is_abstract, e.item_type)
    for e in session.execute(select(Element).where(Element.qname.in_(qnames)))
    .scalars()
    .all()
  }


def test_a_metric_catalog_keeps_its_types_and_its_abstract(session):
  taxonomy_id = _metric_catalog(session)

  assert _stored(
    session,
    ["house:MetricsAbstract", "house:GrossMarginPercent", "house:CostEfficiency"],
  ) == {
    "house:MetricsAbstract": (True, None),
    "house:GrossMarginPercent": (False, "percent"),
    # A non-monetary metric authored without a type is what compute-metrics
    # already writes it as: a pure number.
    "house:CostEfficiency": (False, "ratio"),
  }

  envelope = reporting_extension.build_envelope(session, taxonomy_id)
  assert envelope is not None
  by_qname = {e.qname: e.item_type for e in envelope.elements}
  assert by_qname["house:GrossMarginPercent"] == "percent"
  assert by_qname["house:CostEfficiency"] == "ratio"


def test_a_metric_added_later_is_typed_too(session):
  taxonomy_id = _metric_catalog(session)
  reporting_extension.update(
    session,
    UpdateTaxonomyBlockRequest(
      taxonomy_id=taxonomy_id,
      elements_to_add=[
        TaxonomyBlockElementRequest(
          qname="house:OperatingRatio",
          name="Operating Ratio",
          period_type="duration",
          is_monetary=False,
        )
      ],
      rules_to_add=[_derive("house:OperatingRatio")],
    ),
    "usr_1",
  )
  assert _stored(session, ["house:OperatingRatio"]) == {
    "house:OperatingRatio": (False, "ratio")
  }


def test_a_custom_ontology_keeps_its_types_and_its_abstract(session):
  taxonomy_id = custom_ontology.create(
    session,
    CreateTaxonomyBlockRequest(
      name="Operating KPIs",
      taxonomy_type="custom_ontology",
      elements=[
        TaxonomyBlockElementRequest(
          qname="ops:KpiAbstract",
          name="KPIs",
          element_type="abstract",
          is_monetary=False,
        ),
        TaxonomyBlockElementRequest(
          qname="ops:Headcount",
          name="Headcount",
          period_type="instant",
          is_monetary=False,
          item_type="integer",
          parent_ref="ops:KpiAbstract",
        ),
      ],
    ),
    "usr_1",
  )
  assert _stored(session, ["ops:KpiAbstract", "ops:Headcount"]) == {
    "ops:KpiAbstract": (True, None),
    "ops:Headcount": (False, "integer"),
  }
  envelope = custom_ontology.build_envelope(session, taxonomy_id)
  assert envelope is not None
  assert {e.qname: e.item_type for e in envelope.elements}["ops:Headcount"] == (
    "integer"
  )


def test_a_chart_of_accounts_keeps_its_types(session):
  taxonomy_id = chart_of_accounts.create(
    session,
    CreateTaxonomyBlockRequest(
      name="House Chart",
      taxonomy_type="chart_of_accounts",
      elements=[
        TaxonomyBlockElementRequest(
          qname="house:1000",
          code="1000",
          name="Operating Cash",
          trait="asset",
          balance_type="debit",
          item_type="monetary",
        )
      ],
    ),
    "usr_1",
    entity_id=PARENT,
  )
  assert _stored(session, ["house:1000"]) == {"house:1000": (False, "monetary")}
  envelope = chart_of_accounts.build_envelope(session, taxonomy_id)
  assert envelope is not None
  assert [e.item_type for e in envelope.elements] == ["monetary"]
