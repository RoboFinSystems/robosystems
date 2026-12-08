"""Migration 0076 brings stored elements in line with what the writers now
produce: an abstract by type is flagged abstract, and an untyped non-monetary
Derive target is a ratio. Nothing else moves."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.exc import OperationalError

import robosystems.models.extensions  # noqa: F401  (register models on ExtensionsBase)
from robosystems.config import env
from robosystems.db.extensions import extensions_session
from robosystems.models.extensions import Element, Rule, Taxonomy
from tests.tenant_schema import claim_provisioned_schema, release_tenant_schema

pytestmark = pytest.mark.integration

_VERSIONS = (
  Path(__file__).resolve().parents[2] / "migrations" / "extensions" / "versions"
)
GRAPH = "kg00760000000000a176"


def _load():
  spec = importlib.util.spec_from_file_location(
    "m0076", _VERSIONS / "0076_element_abstract_and_metric_item_type.py"
  )
  assert spec is not None and spec.loader is not None
  module = importlib.util.module_from_spec(spec)
  spec.loader.exec_module(module)
  return module


migration = _load()


@pytest.fixture()
def engine():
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
      taxonomy = Taxonomy(
        id="tax_house",
        name="House Metrics",
        taxonomy_type="reporting_extension",
        created_by="usr_1",
      )
      session.add(taxonomy)
      session.flush()

      def element(id_: str, **fields) -> Element:
        return Element(
          id=id_,
          name=id_,
          qname=f"house:{id_}",
          taxonomy_id=taxonomy.id,
          source="native",
          **fields,
        )

      session.add_all(
        [
          element("Head", element_type="abstract", is_abstract=False),
          element("Margin", is_monetary=False),
          element("Typed", is_monetary=False, item_type="percent"),
          element("Money", is_monetary=True),
          element("Label", is_monetary=False),
        ]
      )
      session.flush()
      for target in ("Margin", "Typed", "Money"):
        session.add(
          Rule(
            taxonomy_id=taxonomy.id,
            rule_category="ReportingSystemSpecificRule",
            rule_pattern="Derive",
            rule_expression=f"${target} = 1",
            target_kind="element",
            target_element_id=target,
            created_by="usr_1",
          )
        )
      session.commit()
    yield engine
  finally:
    with engine.begin() as conn:
      release_tenant_schema(conn, GRAPH)
    engine.dispose()


def test_flags_follow_the_type_and_untyped_metrics_become_ratios(engine):
  with engine.begin() as conn:
    migration._repair(conn, GRAPH)

  with extensions_session(GRAPH) as session:
    stored = {
      e.id: (e.is_abstract, e.item_type)
      for e in session.execute(
        select(Element).where(
          Element.id.in_(["Head", "Margin", "Typed", "Money", "Label"])
        )
      ).scalars()
    }
  assert stored == {
    "Head": (True, None),
    "Margin": (False, "ratio"),
    "Typed": (False, "percent"),
    "Money": (False, None),
    "Label": (False, None),
  }
