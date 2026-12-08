"""Quick Ratio is the acid test, ROE has one definition; both reach every tenant.

rs-metric's ``QuickRatio`` was ``(AssetsCurrent - InventoryNet) /
LiabilitiesCurrent``: with no inventory fact it computed nothing, and with
one it counted prepaid and other current assets as quick, so a company
without inventory read its current ratio. The committed rule is now cash and
cash equivalents plus short-term investments plus accounts receivable, over
current liabilities, with short-term investments and receivables taken as
zero when a company reports none (``fallbackValue``). ``InterestCoverage``'s
variable is renamed after the concept it binds; its value is unchanged.

The library seed upserts a rule's expression, message and variables, and the
tenant resync copies them in place, so this re-runs the rs-metric rule pass
over ``public`` and resyncs every tenant's pinned library. A tenant's stored
Quick Ratio facts change only when compute-metrics runs again for the period.

``ReturnOnEquityDuPont`` is retired. It multiplied net profit margin, asset
turnover and the equity multiplier, which cancel to net income over average
equity: ``ReturnOnEquity`` by construction, so the catalog showed the same
figure twice, and the copy went empty whenever a leg could not compute (a
month with no revenue). The three legs stay. Its element, label, arc, rule
and stored facts are deleted from ``public`` first, so the resync cannot copy
it back, then from each tenant before that tenant resyncs.

Revision ID: 0077
Revises: 0076
Create Date: 2026-12-08
"""

from __future__ import annotations

from alembic import op
from sqlalchemy import text

from migrations.extensions.helpers import for_each_tenant_schema

# revision identifiers, used by Alembic.
revision = "0077"
down_revision = "0076"
branch_labels = None
depends_on = None

# tenant-fanout: not-required (data only; every tenant is reached through
# for_each_tenant_schema below)


_RETIRED_QNAMES = ["rs-metric:ReturnOnEquityDuPont"]


def _retire(conn, schema: str) -> int:
  """Delete the retired metrics' content from one schema, FK-safe. Returns the
  number of facts removed."""
  s = schema
  params = {"qnames": _RETIRED_QNAMES}
  retired = f"SELECT id FROM {s}.elements WHERE qname = ANY(:qnames)"
  facts = conn.execute(
    text(f"DELETE FROM {s}.facts WHERE element_id IN ({retired})"), params
  ).rowcount
  for stmt in (
    f"DELETE FROM {s}.verification_results WHERE rule_id IN "
    f"(SELECT id FROM {s}.rules WHERE target_element_id IN ({retired}))",
    f"DELETE FROM {s}.rules WHERE target_element_id IN ({retired})",
    f"DELETE FROM {s}.associations WHERE to_element_id IN ({retired}) "
    f"OR from_element_id IN ({retired})",
    f"DELETE FROM {s}.element_traits WHERE element_id IN ({retired})",
    f"DELETE FROM {s}.element_labels WHERE element_id IN ({retired})",
    f"DELETE FROM {s}.element_references WHERE element_id IN ({retired})",
    f"DELETE FROM {s}.elements WHERE qname = ANY(:qnames)",
  ):
    conn.execute(text(stmt), params)
  return facts or 0


def _manifest() -> dict:
  from robosystems.taxonomy.discovery import load_framework_manifest

  return load_framework_manifest("rs-gaap", "v1")


def _refresh_public_rules(conn) -> int:
  """Re-run the library rule pass over every package the rs-gaap manifest
  pins that carries rules. Returns the number of rules written."""
  from sqlalchemy.orm import Session as _Session

  from robosystems.operations.taxonomy_block.library_creator import (
    create_library_rules,
  )
  from robosystems.taxonomy import load_taxonomy_package
  from robosystems.taxonomy.discovery import list_framework_seed_paths

  written = 0
  session = _Session(bind=conn)
  try:
    for path in list_framework_seed_paths(_manifest(), skip_missing_optional=True):
      if not path.exists():
        continue
      package = load_taxonomy_package(path)
      if package.rules:
        written += create_library_rules(session, package)["rules"]
        session.flush()
  finally:
    session.close()
  return written


def upgrade() -> None:
  from robosystems.taxonomy.discovery import expand_framework_to_pin
  from robosystems.taxonomy.writer import SET_LIBRARY_RESYNC, resync_library_into_tenant

  conn = op.get_bind()
  # The immutability triggers reject UPDATE on library-origin rows without the
  # bypass GUC; SET LOCAL covers the public refresh and the tenant fan-out.
  conn.execute(text(SET_LIBRARY_RESYNC))

  print(f"  [public] rules written={_refresh_public_rules(conn)}")
  print(f"  [public] retired facts={_retire(conn, 'public')}")

  pin = expand_framework_to_pin(_manifest())

  def _resync(conn, schema: str) -> None:
    facts = _retire(conn, schema)
    stats = resync_library_into_tenant(conn, schema, pin=dict(pin))
    print(f"  [{schema}] retired facts={facts} rules={stats.rules}")

  for_each_tenant_schema(conn, _resync)


def downgrade() -> None:
  """Intentionally a no-op: library rules track the committed source."""
