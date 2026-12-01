"""Drop the "(Deprecated …)" suffix from the rs-gaap standard labels.

Twenty-two rs-gaap concepts are us-gaap deprecations kept on purpose: the
pre-ASC 606 revenue and cost leaves and ``AccruedRentNoncurrent``, the only
way a company with no axes can name those lines. They carried FASB's label
convention, so the library showed "Royalty Revenue (Deprecated 2018-01-31)".
The committed ``rs-gaap`` package now holds the plain label and records the
deprecation as ``rs:deprecated`` (with ``rs:replacedBy`` where a successor is
one-for-one), which the published concept pages render as a badge.

The library seed writes an element's ``name`` and its labels once and never
updates them, so this rewrites both in ``public`` and in any tenant schema that
holds one of the concepts.

Revision ID: 0075
Revises: 0074
Create Date: 2026-12-01
"""

from __future__ import annotations

from alembic import op
from sqlalchemy import text

from migrations.extensions.helpers import for_each_tenant_schema

# revision identifiers, used by Alembic.
revision = "0075"
down_revision = "0074"
branch_labels = None
depends_on = None

# tenant-fanout: not-required (data only; tenants are reached by the loop below)

_SUFFIX = r" \(Deprecated [0-9-]+\)$"


def _strip(conn, schema: str) -> tuple[int, int]:
  names = conn.execute(
    text(f"""
      UPDATE {schema}.elements
      SET name = regexp_replace(name, :suffix, '')
      WHERE qname LIKE 'rs-gaap:%' AND name ~ :suffix
    """),
    {"suffix": _SUFFIX},
  ).rowcount
  labels = conn.execute(
    text(f"""
      UPDATE {schema}.element_labels l
      SET text = regexp_replace(l.text, :suffix, '')
      FROM {schema}.elements e
      WHERE l.element_id = e.id AND e.qname LIKE 'rs-gaap:%' AND l.text ~ :suffix
    """),
    {"suffix": _SUFFIX},
  ).rowcount
  return names, labels


def upgrade() -> None:
  from robosystems.taxonomy.writer import SET_LIBRARY_RESYNC

  conn = op.get_bind()
  # The immutability triggers reject UPDATE on library-origin rows without the
  # bypass GUC; SET LOCAL covers public and the tenant loop.
  conn.execute(text(SET_LIBRARY_RESYNC))

  names, labels = _strip(conn, "public")
  print(f"  [public] names={names} labels={labels}")

  def _tenant(conn, schema: str) -> None:
    names, labels = _strip(conn, schema)
    if names or labels:
      print(f"  [{schema}] names={names} labels={labels}")

  for_each_tenant_schema(conn, _tenant)


def downgrade() -> None:
  """Intentionally a no-op: library labels track the committed source."""
