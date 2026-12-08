"""An abstract element is flagged abstract; an authored metric has a type.

Two writers stored elements their readers could not trust:

* the taxonomy block handlers wrote ``element_type = 'abstract'`` without the
  ``is_abstract`` flag, and the statement, guard-rail and balance readers go
  by the flag alone;
* a non-monetary metric authored without an ``item_type`` (the target of a
  Derive rule) reads as non-numeric wherever an untyped element falls back to
  ``is_monetary``, while compute-metrics writes its facts as pure numbers.

The handlers now write both. This brings the rows already stored in line, in
``public`` and in every tenant schema: the flag from the element type, and
``ratio`` (the pure number compute-metrics writes) on an untyped non-monetary
Derive target. An element received with a shared or uploaded report keeps
the type it arrived without until the report is imported again.

Revision ID: 0076
Revises: 0075
Create Date: 2026-12-08
"""

from __future__ import annotations

from alembic import op
from sqlalchemy import text

from migrations.extensions.helpers import for_each_tenant_schema

# revision identifiers, used by Alembic.
revision = "0076"
down_revision = "0075"
branch_labels = None
depends_on = None

# tenant-fanout: not-required (data only; every tenant is reached through
# for_each_tenant_schema below)


def _repair(conn, schema: str) -> None:
  if conn.execute(text(f"SELECT to_regclass('{schema}.elements')")).scalar() is None:
    print(f"  [element flags -> {schema}] skipped: no elements table")
    return
  abstracts = conn.execute(
    text(
      f"UPDATE {schema}.elements SET is_abstract = true "
      "WHERE element_type = 'abstract' AND is_abstract = false"
    )
  ).rowcount
  metrics = conn.execute(
    text(
      f"UPDATE {schema}.elements e SET item_type = 'ratio' "
      "WHERE e.item_type IS NULL AND e.is_monetary = false "
      "AND e.element_type = 'concept' "
      f"AND e.id IN (SELECT r.target_element_id FROM {schema}.rules r "
      "WHERE r.rule_pattern = 'Derive' AND r.target_element_id IS NOT NULL)"
    )
  ).rowcount
  print(f"  [element flags -> {schema}] abstracts={abstracts} metrics={metrics}")


def upgrade() -> None:
  from robosystems.taxonomy.writer import SET_LIBRARY_RESYNC

  conn = op.get_bind()
  # A library-origin row is immutable without the bypass; the repair only
  # brings a flag in line with the row's own element type.
  conn.execute(text(SET_LIBRARY_RESYNC))
  _repair(conn, "public")
  for_each_tenant_schema(conn, _repair)


def downgrade() -> None:
  """Intentionally a no-op: which rows were wrong is not recorded, and the
  repaired values are the ones the writers now produce."""
