"""Every materialized fact gets its entity edge, report-owned or not.

Runs the materializer's own DuckDB SQL through ``postgres_scan`` against a
throwaway tenant schema in the real extensions database.
"""

from __future__ import annotations

from datetime import date

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError

import robosystems.models.extensions  # noqa: F401  (register models on the Base)
from robosystems.config import env
from robosystems.db.extensions import ExtensionsBase, extensions_session
from robosystems.operations.extensions.materialize import (
  _staging_sql,
  build_postgres_connstr,
)

pytestmark = pytest.mark.integration

GRAPH = "kgdddddddddddddddd06"
ENTITY = "ent_sr1"


def _tenant_tables():
  return [t for t in ExtensionsBase.metadata.sorted_tables if t.schema is None]


@pytest.fixture(scope="module")
def tenant():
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
    with engine.begin() as conn:
      conn.execute(text(f"DROP SCHEMA IF EXISTS {GRAPH} CASCADE"))
      conn.execute(text(f"CREATE SCHEMA {GRAPH}"))
      ExtensionsBase.metadata.create_all(
        bind=conn.execution_options(schema_translate_map={None: GRAPH}),
        tables=_tenant_tables(),
      )
    yield
  finally:
    with engine.begin() as conn:
      conn.execute(text(f"DROP SCHEMA IF EXISTS {GRAPH} CASCADE"))
    engine.dispose()


def _seed():
  from robosystems.models.api.fact_provenance import PivotProvenance
  from robosystems.models.extensions.entity import Entity
  from robosystems.models.extensions.roboledger.fact import Fact
  from robosystems.models.extensions.roboledger.report import Report
  from robosystems.operations.roboledger.fact_set import create_fact_set

  with extensions_session(GRAPH) as session:
    session.add(Entity(id=ENTITY, name="Driftline Test Co", created_by="usr_seed"))
    session.add(
      Report(id="rpt_sr1", name="FY", taxonomy_id="tax_sr1", created_by="usr_seed")
    )
    session.flush()
    month_end = date(2026, 7, 31)
    for fact_set_id, report_id in (("fs_close", None), ("fs_report", "rpt_sr1")):
      create_fact_set(
        session,
        id=fact_set_id,
        period_end=month_end,
        factset_type="report",
        entity_id=ENTITY,
        report_id=report_id,
        provenance=PivotProvenance(mapping_id="map_1", period="2026-07-01/2026-07-31"),
        created_by="usr_seed",
      )
      session.flush()
      session.add(
        Fact(
          id=f"fact_{fact_set_id}",
          element_id="el_cash",
          value=100.0,
          unit="USD",
          period_end=month_end,
          period_type="instant",
          entity_id=ENTITY,
          fact_set_id=fact_set_id,
        )
      )
    session.commit()


def test_close_stamped_facts_get_an_entity_edge(tenant):
  duckdb = pytest.importorskip("duckdb")
  _seed()
  sql = _staging_sql(GRAPH, ENTITY, build_postgres_connstr())["FACT_HAS_ENTITY"]
  con = duckdb.connect()
  try:
    con.execute("INSTALL postgres; LOAD postgres")
    con.execute(sql)
    edges = dict(con.execute("SELECT src, dst FROM FACT_HAS_ENTITY").fetchall())
  finally:
    con.close()

  assert edges == {"fact_fs_close": ENTITY, "fact_fs_report": ENTITY}


def _seed_shared():
  """A report shared in from a group: its facts carry the sender's
  subsidiary id. This graph holds an unkeyed linked row from before the key
  (the sender's parent) and a keyed row for the subsidiary."""
  from robosystems.models.api.fact_provenance import AssertedProvenance
  from robosystems.models.extensions.entity import Entity
  from robosystems.models.extensions.roboledger.fact import Fact
  from robosystems.models.extensions.roboledger.report import Report
  from robosystems.operations.roboledger.fact_set import create_fact_set

  with extensions_session(GRAPH) as session:
    session.add(
      Entity(
        id="ent_linked_unkeyed",
        name="Sender Holdings",
        source="linked",
        is_parent=False,
        metadata_={"source_graph_id": "kg_sender"},
        created_by="usr_seed",
      )
    )
    session.add(
      Entity(
        id="ent_linked_sub",
        name="Sender Sub LLC",
        source="linked",
        is_parent=False,
        metadata_={"source_graph_id": "kg_sender", "source_entity_id": "ent_src_sub"},
        created_by="usr_seed",
      )
    )
    session.add(
      Report(
        id="rpt_shared",
        name="Shared",
        taxonomy_id="tax_sr1",
        source_graph_id="kg_sender",
        created_by="usr_seed",
      )
    )
    session.flush()
    create_fact_set(
      session,
      id="fs_shared",
      period_end=date(2026, 7, 31),
      factset_type="report",
      entity_id="ent_src_sub",
      report_id="rpt_shared",
      provenance=AssertedProvenance(
        source_system="cross_graph_share", asserted_by="usr_seed", basis_note="t"
      ),
      created_by="usr_seed",
    )
    session.flush()
    session.add(
      Fact(
        id="fact_shared",
        element_id="el_cash",
        value=50.0,
        unit="USD",
        period_end=date(2026, 7, 31),
        period_type="instant",
        entity_id="ent_src_sub",
        fact_set_id="fs_shared",
      )
    )
    session.commit()


def test_a_shared_fact_gets_one_edge_to_the_keyed_linked_row(tenant):
  duckdb = pytest.importorskip("duckdb")
  _seed_shared()
  sql = _staging_sql(GRAPH, ENTITY, build_postgres_connstr())["FACT_HAS_ENTITY"]
  con = duckdb.connect()
  try:
    con.execute("INSTALL postgres; LOAD postgres")
    con.execute(sql)
    edges = con.execute(
      "SELECT dst FROM FACT_HAS_ENTITY WHERE src = 'fact_shared'"
    ).fetchall()
  finally:
    con.close()

  assert edges == [("ent_linked_sub",)]


SHAPE_ENTITY = "ent_shape"
JUL_1 = date(2026, 7, 1)
JUL_31 = date(2026, 7, 31)


def _seed_shapes():
  """Elements as each writer stores them, and one balance-sheet date stated
  three ways: an instant's start NULL, equal to its end, or the report
  window's start."""
  from robosystems.models.api.fact_provenance import PivotProvenance
  from robosystems.models.extensions.element import Element
  from robosystems.models.extensions.entity import Entity
  from robosystems.models.extensions.roboledger.fact import Fact
  from robosystems.operations.roboledger.fact_set import create_fact_set

  with extensions_session(GRAPH) as session:
    session.add(Entity(id=SHAPE_ENTITY, name="Cadence Co", created_by="usr_seed"))
    session.add_all(
      [
        Element(
          id="el_ext_revenue",
          name="SubscriptionRevenue",
          qname="cadence:SubscriptionRevenue",
          uri="https://example.com/taxonomy/cadence#SubscriptionRevenue",
          code=None,
          source="native",
          balance_type="credit",
        ),
        Element(
          id="el_coa_parent_4000",
          name="Revenue",
          qname="coa:4000",
          code="4000",
          source="native",
          balance_type="credit",
        ),
        Element(
          id="el_coa_sibling_4000",
          name="Revenue",
          qname="coa-north:4000",
          code="4000",
          source="native",
          balance_type="credit",
        ),
        Element(
          id="el_lib_abstract",
          name="AssetsAbstract",
          qname="rs-gaap:AssetsAbstract",
          source="rs-gaap",
          element_type="abstract",
          is_abstract=True,
          is_monetary=True,
          balance_type="debit",
        ),
        Element(
          id="el_policy_text",
          name="RevenuePolicyTextBlock",
          qname="cadence:RevenuePolicyTextBlock",
          source="native",
          item_type="text_block",
          is_monetary=False,
          balance_type="debit",
        ),
        Element(
          id="el_untyped_string",
          name="DocumentType",
          qname="cadence:DocumentType",
          source="native",
          is_monetary=False,
          balance_type="debit",
        ),
        Element(
          id="el_no_qname",
          name="Legacy Sales",
          code="4900",
          source="native",
          balance_type="credit",
        ),
        Element(
          id="el_no_qname_qb",
          name="Legacy Checking",
          code="1010",
          source="quickbooks",
          external_source="quickbooks",
        ),
        Element(
          id="el_shape_cash",
          name="Cash",
          qname="coa:1000",
          code="1000",
          source="native",
          period_type="instant",
        ),
      ]
    )
    session.flush()
    create_fact_set(
      session,
      id="fs_shapes",
      period_end=JUL_31,
      period_start=JUL_1,
      factset_type="report",
      entity_id=SHAPE_ENTITY,
      provenance=PivotProvenance(mapping_id="map_1", period="2026-07-01/2026-07-31"),
      created_by="usr_seed",
    )
    session.flush()
    for fact_id, start in (
      ("fact_start_null", None),
      ("fact_start_end", JUL_31),
      ("fact_start_window", JUL_1),
    ):
      session.add(
        Fact(
          id=fact_id,
          element_id="el_shape_cash",
          value=10.0,
          unit="USD",
          period_start=start,
          period_end=JUL_31,
          period_type="instant",
          entity_id=SHAPE_ENTITY,
          fact_set_id="fs_shapes",
        )
      )
    session.commit()


@pytest.fixture(scope="module")
def shapes(tenant):
  duckdb = pytest.importorskip("duckdb")
  _seed_shapes()
  tables = _staging_sql(GRAPH, SHAPE_ENTITY, build_postgres_connstr())
  con = duckdb.connect()
  try:
    con.execute("INSTALL postgres; LOAD postgres")
    for name in ("Element", "Period", "FACT_HAS_PERIOD"):
      con.execute(tables[name])
    yield con
  finally:
    con.close()


def _element(con, identifier: str) -> dict:
  cursor = con.execute(
    "SELECT qname, uri, is_abstract, is_numeric, balance FROM Element "
    "WHERE identifier = ?",
    [identifier],
  )
  columns = [d[0] for d in cursor.description]
  return dict(zip(columns, cursor.fetchone(), strict=True))


def test_an_extension_element_keeps_its_stored_qname_and_uri(shapes):
  element = _element(shapes, "el_ext_revenue")
  assert element["qname"] == "cadence:SubscriptionRevenue"
  assert element["uri"] == "https://example.com/taxonomy/cadence#SubscriptionRevenue"
  assert element["balance"] == "credit"


def test_chart_accounts_keep_their_per_entity_qnames(shapes):
  assert _element(shapes, "el_coa_parent_4000")["qname"] == "coa:4000"
  assert _element(shapes, "el_coa_sibling_4000")["qname"] == "coa-north:4000"


def test_a_library_abstract_is_abstract_not_numeric_and_has_no_balance(shapes):
  element = _element(shapes, "el_lib_abstract")
  assert element["qname"] == "rs-gaap:AssetsAbstract"
  assert (element["is_abstract"], element["is_numeric"], element["balance"]) == (
    True,
    False,
    None,
  )


def test_a_text_block_has_no_balance(shapes):
  element = _element(shapes, "el_policy_text")
  assert (element["is_numeric"], element["balance"]) == (False, None)


def test_one_instant_date_is_one_period_however_its_start_was_stored(shapes):
  periods = shapes.execute(
    "SELECT identifier, start_date, days_in_period FROM Period "
    "WHERE end_date = '2026-07-31' AND period_type = 'instant'"
  ).fetchall()
  assert len(periods) == 1
  [(period_id, start_date, days)] = periods
  assert (start_date, days) == (None, 0)

  edges = dict(
    shapes.execute(
      "SELECT src, dst FROM FACT_HAS_PERIOD WHERE src IN "
      "('fact_start_null', 'fact_start_end', 'fact_start_window')"
    ).fetchall()
  )
  assert set(edges.values()) == {period_id}
  assert len(edges) == 3


def test_an_untyped_non_monetary_concept_is_neither_numeric_nor_balanced(shapes):
  """NULL item_type falls back to is_monetary, as the holon export reads it."""
  element = _element(shapes, "el_untyped_string")
  assert (element["is_abstract"], element["is_numeric"], element["balance"]) == (
    False,
    False,
    None,
  )


def test_a_row_stored_without_a_qname_falls_back_to_its_prefixed_code(shapes):
  assert _element(shapes, "el_no_qname")["qname"] == "rl:4900"
  assert _element(shapes, "el_no_qname_qb")["qname"] == "qb:1010"
