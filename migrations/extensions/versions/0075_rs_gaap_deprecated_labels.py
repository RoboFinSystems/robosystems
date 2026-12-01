"""rs-gaap's us-gaap deprecations: drop the redundant, relabel the rest.

Twenty-two rs-gaap concepts were us-gaap deprecations carrying FASB's label
convention, so the library showed "Royalty Revenue (Deprecated 2018-01-31)".

Six have a current concept that takes their place and leave the library:
``SalesRevenueNet``, ``OtherSalesRevenueNet``, ``CostOfGoodsSold``,
``CostOfServices``, ``ContractRevenueCost`` and
``CostOfGoodsSoldExcludingDepreciationDepletionAndAmortization``. All six were
tenant-excluded; the committed packages no longer declare them, and this
deletes them from ``public`` with their labels, references, traits and arcs.
A tenant schema that holds one keeps it (posted lines are permanent) and the
log counts it.

The other sixteen stay on purpose: the specific revenue types and
``AccruedRentNoncurrent``, the only way a company with no axes can name those
lines. The committed ``rs-gaap`` package holds their plain label and records
the deprecation as ``rs:deprecated``, which the published concept pages render
as a badge. The library seed writes an element's ``name`` and its labels once
and never updates them, so this rewrites both in ``public`` and in any tenant
schema that holds one.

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

_REMOVED = (
  "rs-gaap:SalesRevenueNet",
  "rs-gaap:OtherSalesRevenueNet",
  "rs-gaap:CostOfGoodsSold",
  "rs-gaap:CostOfServices",
  "rs-gaap:ContractRevenueCost",
  "rs-gaap:CostOfGoodsSoldExcludingDepreciationDepletionAndAmortization",
)

# Everything that keys on a library element, in FK order (the 0074 list).
_DEPENDENTS = (
  """DELETE FROM public.rules r
     USING public.associations a
     WHERE r.target_association_id = a.id
       AND (a.from_element_id = ANY(:ids) OR a.to_element_id = ANY(:ids))""",
  """DELETE FROM public.association_classifications ac
     USING public.associations a
     WHERE ac.association_id = a.id
       AND (a.from_element_id = ANY(:ids) OR a.to_element_id = ANY(:ids))""",
  """DELETE FROM public.associations
     WHERE from_element_id = ANY(:ids) OR to_element_id = ANY(:ids)""",
  "DELETE FROM public.element_labels WHERE element_id = ANY(:ids)",
  "DELETE FROM public.element_references WHERE element_id = ANY(:ids)",
  "DELETE FROM public.element_traits WHERE element_id = ANY(:ids)",
  "DELETE FROM public.rules WHERE target_element_id = ANY(:ids)",
  "UPDATE public.elements SET parent_id = NULL WHERE parent_id = ANY(:ids)",
)


def _delete_removed(conn) -> int:
  ids = [
    str(r[0])
    for r in conn.execute(
      text("SELECT id FROM public.elements WHERE qname = ANY(:q)"),
      {"q": list(_REMOVED)},
    )
  ]
  if not ids:
    return 0
  for statement in _DEPENDENTS:
    conn.execute(text(statement), {"ids": ids})
  conn.execute(text("DELETE FROM public.elements WHERE id = ANY(:ids)"), {"ids": ids})
  return len(ids)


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

  print(f"  [public] removed={_delete_removed(conn)}")
  names, labels = _strip(conn, "public")
  print(f"  [public] names={names} labels={labels}")

  def _tenant(conn, schema: str) -> None:
    held = conn.execute(
      text(f"SELECT count(*) FROM {schema}.elements WHERE qname = ANY(:q)"),
      {"q": list(_REMOVED)},
    ).scalar_one()
    names, labels = _strip(conn, schema)
    if held or names or labels:
      print(f"  [{schema}] held removed={held} names={names} labels={labels}")

  for_each_tenant_schema(conn, _tenant)


def downgrade() -> None:
  """Intentionally a no-op: library labels track the committed source."""
