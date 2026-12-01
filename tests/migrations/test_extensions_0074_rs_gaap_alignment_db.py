"""Migration 0074's two steps beyond the library seed passes: public elements
no package declares are deleted with what hangs off them, and a tenant's
account mapped to a replaced concept moves onto its replacement. Each test
runs in a transaction it rolls back."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError

import robosystems.models.extensions  # noqa: F401  (register models on ExtensionsBase)
from robosystems.config import env
from robosystems.db.extensions import extensions_session
from robosystems.models.api.extensions.chart_of_accounts import (
  InitializeChartOfAccountsRequest,
)
from robosystems.models.extensions import Entity
from robosystems.operations.roboledger.commands.chart_of_accounts import (
  initialize_chart_of_accounts,
)
from tests.tenant_schema import claim_provisioned_schema, release_tenant_schema

pytestmark = pytest.mark.unit

_VERSIONS = (
  Path(__file__).resolve().parents[2] / "migrations" / "extensions" / "versions"
)
GRAPH = "kg00740000000000a174"
PROBE = "rs-gaap:ZzAlignmentProbe"


def _load():
  spec = importlib.util.spec_from_file_location(
    "m0074", _VERSIONS / "0074_rs_gaap_alignment.py"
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
  yield engine
  engine.dispose()


@pytest.fixture()
def tenant(engine):
  try:
    claim_provisioned_schema(GRAPH)
    with extensions_session(GRAPH) as session:
      session.add(
        Entity(
          id="ent_parent",
          name="Probe LLC",
          entity_type="llc",
          is_parent=True,
          created_by="usr_1",
        )
      )
      session.flush()
      initialize_chart_of_accounts(
        session, InitializeChartOfAccountsRequest(template="services"), "usr_1"
      )
      session.commit()
    yield GRAPH
  finally:
    with engine.begin() as conn:
      release_tenant_schema(conn, GRAPH)


def test_an_undeclared_element_goes_with_its_labels(engine):
  with engine.connect() as conn:
    tx = conn.begin()
    try:
      conn.execute(
        text("""
          CREATE TEMP TABLE probe AS
          SELECT * FROM public.elements WHERE qname = 'rs-gaap:Assets';
          UPDATE probe SET id = 'probe-element', qname = :probe;
          INSERT INTO public.elements SELECT * FROM probe;
          INSERT INTO public.element_labels (id, element_id, text)
          VALUES ('probe-label', 'probe-element', 'Probe');
        """),
        {"probe": PROBE},
      )
      declared = {
        q
        for (q,) in conn.execute(
          text("SELECT qname FROM public.elements WHERE qname LIKE 'rs-gaap:%'")
        )
      } - {PROBE}

      assert migration._delete_undeclared(conn, declared) == 1
      assert not conn.execute(
        text("SELECT 1 FROM public.elements WHERE qname = :probe"), {"probe": PROBE}
      ).first()
      assert not conn.execute(
        text("SELECT 1 FROM public.element_labels WHERE id = 'probe-label'")
      ).first()
      assert conn.execute(
        text("SELECT 1 FROM public.elements WHERE qname = 'rs-gaap:Assets'")
      ).first()
    finally:
      tx.rollback()


def test_a_mapping_on_a_replaced_concept_moves_to_its_replacement(engine, tenant):
  schema = tenant
  mapped_to = f"""
    SELECT t.qname FROM "{schema}".associations a
    JOIN "{schema}".elements f ON f.id = a.from_element_id
    JOIN "{schema}".elements t ON t.id = a.to_element_id
    WHERE a.association_type = 'mapping' AND f.code = '1100'
  """
  with engine.connect() as conn:
    tx = conn.begin()
    try:
      # The state before the alignment: receivables mapped to the old row.
      conn.execute(
        text(f"""
          UPDATE "{schema}".associations a
          SET to_element_id = (
            SELECT id FROM "{schema}".elements
            WHERE qname = 'rs-gaap:ReceivablesNetCurrent'
          )
          FROM "{schema}".elements f
          WHERE a.from_element_id = f.id AND f.code = '1100'
            AND a.association_type = 'mapping'
        """)
      )
      assert [r[0] for r in conn.execute(text(mapped_to))] == [
        "rs-gaap:ReceivablesNetCurrent"
      ]

      assert migration._remap_mappings(conn, schema) == 1

      assert [r[0] for r in conn.execute(text(mapped_to))] == [
        "rs-gaap:AccountsReceivableNetCurrent"
      ]
      assert migration._lines_on_replaced(conn, schema) == 0
    finally:
      tx.rollback()


def test_every_replacement_is_a_concept_the_packages_declare():
  from robosystems.taxonomy import load_taxonomy_package
  from robosystems.taxonomy.discovery import list_framework_seed_paths

  declared = {
    e.qname
    for path in list_framework_seed_paths(migration._manifest())
    if path.exists()
    for e in load_taxonomy_package(path).elements
  }
  assert set(migration._SWAPS.values()) <= declared


def test_a_mapping_stays_when_the_tenant_lacks_the_replacement(
  engine, tenant, monkeypatch
):
  schema = tenant
  monkeypatch.setattr(
    migration,
    "_SWAPS",
    {"rs-gaap:AccountsReceivableNetCurrent": "rs-gaap:NotInThisTenant"},
  )
  mapped_to = f"""
    SELECT t.qname FROM "{schema}".associations a
    JOIN "{schema}".elements f ON f.id = a.from_element_id
    JOIN "{schema}".elements t ON t.id = a.to_element_id
    WHERE a.association_type = 'mapping' AND f.code = '1100'
  """
  with engine.connect() as conn:
    tx = conn.begin()
    try:
      assert migration._remap_mappings(conn, schema) == 0
      assert [r[0] for r in conn.execute(text(mapped_to))] == [
        "rs-gaap:AccountsReceivableNetCurrent"
      ]
    finally:
      tx.rollback()
