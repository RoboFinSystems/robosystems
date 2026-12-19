"""Migration 0081 brings a re-pointed library rule back to the committed
source. The test puts ``public`` into the state a database seeded before the
change was left in (the cash roll-forward rule on its old target), runs the
migration's public refresh, and rolls back."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError

import robosystems.models.extensions  # noqa: F401  (register models on ExtensionsBase)
from robosystems.config import env
from robosystems.taxonomy.writer import SET_LIBRARY_RESYNC, _tenant_exclude_qnames

pytestmark = pytest.mark.unit

_VERSIONS = (
  Path(__file__).resolve().parents[2] / "migrations" / "extensions" / "versions"
)
OLD_TARGET = "rs-gaap:CashAndCashEquivalentsPeriodIncreaseDecrease"
TARGETS = """
  SELECT t.standard, e.qname FROM public.rules r
  JOIN public.taxonomies t ON t.id = r.taxonomy_id
  JOIN public.elements e ON e.id = r.target_element_id
  WHERE t.standard IN ('rs-gaap-rollup-rules', 'rs-driver')
  ORDER BY r.id
"""


def _load():
  spec = importlib.util.spec_from_file_location(
    "m0081", _VERSIONS / "0081_library_rule_targets.py"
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


def test_a_stale_rule_target_returns_to_the_source(engine):
  with engine.connect() as conn:
    tx = conn.begin()
    try:
      seeded = conn.execute(text(TARGETS)).all()
      old_id = conn.execute(
        text("SELECT id FROM public.elements WHERE qname = :q"), {"q": OLD_TARGET}
      ).scalar()
      if not seeded or old_id is None:
        pytest.skip("the library is not seeded in this database")
      assert OLD_TARGET in _tenant_exclude_qnames()

      conn.execute(text(SET_LIBRARY_RESYNC))
      staled = conn.execute(
        text("""
          UPDATE public.rules SET target_element_id = :old
          WHERE target_element_id = (
            SELECT id FROM public.elements WHERE qname LIKE
              'rs-gaap:CashCashEquivalents%PeriodIncreaseDecreaseIncludingExchangeRateEffect'
          )
        """),
        {"old": old_id},
      ).rowcount
      assert staled == 1
      assert conn.execute(text(TARGETS)).all() != seeded

      migration._refresh_public(conn)

      assert conn.execute(text(TARGETS)).all() == seeded
    finally:
      tx.rollback()


def test_the_pin_carries_the_elements_the_rules_point_at():
  assert set(migration._RULE_PACKAGES) <= set(migration._PINS)
  assert "rs-gaap" in migration._PINS
