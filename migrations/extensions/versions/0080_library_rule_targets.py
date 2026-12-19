"""A library rule's target follows the committed source.

A rule that was re-pointed in the framework source kept its old target in
every database seeded before the change: the library writer refreshed a
rule's expression, message, severity and variables on conflict, and never its
target. Two rules had drifted that way:

* ``rs-gaap-rollup-rules``: the cash roll-forward RollUp, re-pointed from
  ``CashAndCashEquivalentsPeriodIncreaseDecrease`` to the concept that
  includes restricted cash and the exchange-rate effect.
* ``rs-driver``: the receivables driver, re-pointed from
  ``ReceivablesNetCurrent`` to ``AccountsReceivableNetCurrent``.

The first matters beyond wording. Its old target is a concept the tenant
curation leaves out of a new graph, so the rule was copied without the
element it points at and the copy failed on the foreign key: no new graph
with a ledger could be provisioned. A database seeded after the change never
had the stale row, which is why a fresh one did not show it.

The writers now refresh a rule's target (``create_library_rules`` and the
tenant resync), and a tenant is only given a rule whose target element it
holds. This migration brings ``public`` up to the committed source for the two
packages and fans them into every tenant through
``resync_library_into_tenant`` (the 0072 pattern). ``rs-gaap`` rides the pin
so a tenant has the elements the rules now point at. The rules keep their
ids, so each updates in place.

Revision ID: 0080
Revises: 0079
Create Date: 2026-12-19
"""

from __future__ import annotations

from pathlib import Path

from alembic import op
from sqlalchemy import text

from migrations.extensions.helpers import for_each_tenant_schema

# revision identifiers, used by Alembic.
revision = "0080"
down_revision = "0079"
branch_labels = None
depends_on = None

# tenant-fanout: not-required (data only; every tenant is reached through
# resync_library_into_tenant below)

_RULE_PACKAGES = {
  "rs-gaap-rollup-rules": "v1",
  "rs-driver": "v1",
}
_PINS = {"rs-gaap": "v1", **_RULE_PACKAGES}


def _seed_path(standard: str, version: str) -> Path:
  from robosystems.taxonomy.discovery import FRAMEWORKS_DIR

  return (
    FRAMEWORKS_DIR / "rs-gaap" / "packages" / standard / version / "taxonomy.jsonld"
  )


def _refresh_public(conn) -> None:
  """Bring the two packages' rules in ``public`` up to the committed JSON-LD."""
  from sqlalchemy.orm import Session as _Session

  from robosystems.operations.taxonomy_block.library_creator import (
    create_library_rules,
  )
  from robosystems.taxonomy import load_taxonomy_package

  session = _Session(bind=conn)
  try:
    for standard, version in _RULE_PACKAGES.items():
      package = load_taxonomy_package(_seed_path(standard, version))
      counts = create_library_rules(session, package)
      session.flush()
      print(f"  [{standard}] rules={counts['rules']} skipped={counts['rules_skipped']}")
  finally:
    session.close()


def upgrade() -> None:
  from robosystems.taxonomy.writer import SET_LIBRARY_RESYNC, resync_library_into_tenant

  conn = op.get_bind()

  # The immutability triggers reject UPDATE on library-origin rows without the
  # bypass GUC; SET LOCAL covers the public refresh and the whole tenant
  # fan-out in this transaction.
  conn.execute(text(SET_LIBRARY_RESYNC))

  _refresh_public(conn)

  def _resync(conn, schema: str) -> None:
    if conn.execute(text(f"SELECT 1 FROM {schema}.elements LIMIT 1")).scalar() is None:
      print(f"  [library rule targets -> {schema}] skipped: no elements provisioned")
      return
    stats = resync_library_into_tenant(conn, schema, pin=dict(_PINS))
    print(
      f"  [library rule targets -> {schema}] elements={stats.elements} "
      f"rules={stats.rules}"
    )

  for_each_tenant_schema(conn, _resync)


def downgrade() -> None:
  """Intentionally a no-op.

  The upgrade brings library content up to the committed framework source.
  Rolling the schema back does not require rolling the taxonomy back; re-run
  the upgrade after any downgrade/upgrade cycle if content ever diverges.
  """
