"""Migration 0080 against a tenant schema as 0079 left it: text facts lose the
currency they never had, numeric facts keep theirs, and from then on the table
refuses a numeric fact without a unit and a text fact with one. Runs the
migration's own per-schema functions on real Postgres."""

from __future__ import annotations

import importlib.util
import os
import uuid
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import IntegrityError

import robosystems.models.extensions  # noqa: F401  (register models on ExtensionsBase)
from robosystems.db.extensions import ExtensionsBase

pytestmark = pytest.mark.unit

_VERSIONS = (
  Path(__file__).resolve().parents[2] / "migrations" / "extensions" / "versions"
)


def _load(name: str):
  spec = importlib.util.spec_from_file_location(name, _VERSIONS / f"{name}.py")
  assert spec is not None and spec.loader is not None
  module = importlib.util.module_from_spec(spec)
  spec.loader.exec_module(module)
  return module


migration = _load("0080_fact_unit_optional")


@pytest.fixture()
def tenant():
  database_url = os.environ.get("TEST_DATABASE_URL")
  if not database_url:
    pytest.skip("TEST_DATABASE_URL not configured")
  schema = f"ext_m80_{uuid.uuid4().hex[:12]}"
  engine = create_engine(database_url)
  with engine.begin() as conn:
    conn.execute(text(f'CREATE SCHEMA "{schema}"'))
    conn.execute(text(f'SET search_path TO "{schema}"'))
    ExtensionsBase.metadata.create_all(bind=conn)
    # As 0079 left it.
    conn.execute(
      text(f'ALTER TABLE "{schema}".facts DROP CONSTRAINT ck_facts_unit_shape')
    )
    conn.execute(text(f'ALTER TABLE "{schema}".facts ALTER COLUMN unit SET NOT NULL'))
    conn.execute(
      text(
        f'INSERT INTO "{schema}".fact_sets (id, period_start, period_end, '
        "factset_type, entity_id, metadata, created_at, updated_at, created_by) "
        "VALUES ('fs_1', '2026-06-01', '2026-06-30', 'report', 'ent_1', '{}', "
        "now(), now(), 'usr_1')"
      )
    )
  try:
    yield engine, schema
  finally:
    with engine.begin() as conn:
      conn.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
    engine.dispose()


def _fact(conn, schema, fact_id, *, numeric: bool, unit: str | None):
  conn.execute(
    text(
      f'INSERT INTO "{schema}".facts (id, element_id, value, string_value, '
      "period_end, period_type, unit, entity_id, fact_set_id, fact_scope, "
      "created_at, fact_type, value_type) VALUES (:id, 'el_1', :value, :text, "
      "'2026-06-30', 'duration', :unit, 'ent_1', 'fs_1', 'in_scope', now(), "
      ":kind, 'inline')"
    ),
    {
      "id": fact_id,
      "value": 1.0 if numeric else None,
      "text": None if numeric else "a note",
      "unit": unit,
      "kind": "Numeric" if numeric else "Nonnumeric",
    },
  )


def _units(conn, schema) -> dict[str, str | None]:
  rows = conn.execute(text(f'SELECT id, unit FROM "{schema}".facts')).all()
  return {row.id: row.unit for row in rows}


def test_text_facts_lose_their_unit_and_numeric_facts_keep_theirs(tenant):
  engine, schema = tenant
  with engine.begin() as conn:
    _fact(conn, schema, "f_usd", numeric=True, unit="USD")
    _fact(conn, schema, "f_eur_per_share", numeric=True, unit="EUR/shares")
    _fact(conn, schema, "f_note", numeric=False, unit="USD")
    migration._expand(conn, schema)
    assert _units(conn, schema) == {
      "f_usd": "USD",
      "f_eur_per_share": "EUR/shares",
      "f_note": None,
    }


def test_the_table_then_holds_the_rule(tenant):
  engine, schema = tenant
  with engine.begin() as conn:
    migration._expand(conn, schema)
    _fact(conn, schema, "f_star", numeric=True, unit="rsx:Star")
    _fact(conn, schema, "f_note", numeric=False, unit=None)
  for fact_id, numeric, unit in (
    ("f_unitless_number", True, None),
    ("f_note_in_dollars", False, "USD"),
  ):
    with pytest.raises(IntegrityError, match="ck_facts_unit_shape"):
      with engine.begin() as conn:
        _fact(conn, schema, fact_id, numeric=numeric, unit=unit)


def test_the_migration_runs_twice_and_reverses(tenant):
  engine, schema = tenant
  with engine.begin() as conn:
    _fact(conn, schema, "f_note", numeric=False, unit="USD")
    migration._expand(conn, schema)
    migration._expand(conn, schema)
    migration._contract(conn, schema)
    assert _units(conn, schema) == {"f_note": "USD"}
    nullable = conn.execute(
      text(
        "SELECT is_nullable FROM information_schema.columns "
        "WHERE table_schema = :s AND table_name = 'facts' AND column_name = 'unit'"
      ),
      {"s": schema},
    ).scalar_one()
    assert nullable == "NO"
