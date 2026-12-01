"""rs-gaap alignment: the library trimmed to what filers use, and the Styles
brought up to the concepts they use.

The committed packages now carry, against the latest 10-K of 3,844
non-financial filers:

* the library trimmed from 2,183 concepts to 1,031: what at least 0.5% of
  all or of small filers use, the concepts the Styles render and code names,
  private-company concepts filers undercount, and their ancestors. Every
  dimension member and domain is gone (rs-gaap has no axes), as are the
  oil-and-gas and utility concepts;
* three us-gaap 2026 concepts rs-gaap lacked: ``OperatingLeaseLiabilityCurrent``,
  ``InterestExpenseNonoperating``, ``NoncontrollingInterestDecreaseFromDeconsolidation``;
* new Style rows: the current operating lease liability and deferred tax
  assets on every balance sheet; four financing lines and one investing line
  on every cash flow; other receivables and the noncurrent finance lease
  liability beside the rows that replace the receivables and debt rows;
* outdated Style rows replaced (``_SWAPS``): the restricted-cash cash flow
  totals (ASU 2016-18), ``InventoryNet``, ``AccountsReceivableNetCurrent``,
  ``RestrictedCashCurrent``, ``LongTermInvestments``, ``LongTermDebtNoncurrent``,
  the contract-with-customer liabilities (ASC 606), the change in accounts
  payable, the gain on sale of property, plant and equipment, nonoperating
  interest expense and the deconsolidation movement.

This migration re-runs the library seed passes over every pinned package
(elements upsert; an arc a package no longer emits retires), deletes the
public elements no package declares any more with everything hanging off
them, resyncs every tenant, and moves each tenant's account mappings off a
replaced concept onto its replacement. No tenant holds a removed concept
(checked against prod on 2026-11-30). Filed reports keep the concepts they
were filed with; ledger lines are not touched.

Revision ID: 0074
Revises: 0073
Create Date: 2026-12-01
"""

from __future__ import annotations

from alembic import op
from sqlalchemy import text

from migrations.extensions.helpers import for_each_tenant_schema

# revision identifiers, used by Alembic.
revision = "0074"
down_revision = "0073"
branch_labels = None
depends_on = None

# tenant-fanout: not-required (data only; every tenant is reached through
# resync_library_into_tenant and the mapping remap below)

_SWAPS: dict[str, str] = {
  "rs-gaap:CashAndCashEquivalentsPeriodIncreaseDecrease": (
    "rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect"
  ),
  "rs-gaap:EffectOfExchangeRateOnCash": (
    "rs-gaap:EffectOfExchangeRateOnCashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents"
  ),
  "rs-gaap:InventoryNetOfAllowancesCustomerAdvancesAndProgressBillings": (
    "rs-gaap:InventoryNet"
  ),
  "rs-gaap:ReceivablesNetCurrent": "rs-gaap:AccountsReceivableNetCurrent",
  "rs-gaap:RestrictedCashAndInvestmentsCurrent": "rs-gaap:RestrictedCashCurrent",
  "rs-gaap:LongTermInvestmentsAndReceivablesNet": "rs-gaap:LongTermInvestments",
  "rs-gaap:LongTermDebtAndCapitalLeaseObligations": "rs-gaap:LongTermDebtNoncurrent",
  "rs-gaap:DeferredRevenueCurrent": "rs-gaap:ContractWithCustomerLiabilityCurrent",
  "rs-gaap:DeferredRevenueNoncurrent": (
    "rs-gaap:ContractWithCustomerLiabilityNoncurrent"
  ),
  "rs-gaap:IncreaseDecreaseInAccountsPayableAndAccruedLiabilities": (
    "rs-gaap:IncreaseDecreaseInAccountsPayable"
  ),
  "rs-gaap:GainLossOnDispositionOfAssets": (
    "rs-gaap:GainLossOnSaleOfPropertyPlantEquipment"
  ),
  "rs-gaap:InterestExpense": "rs-gaap:InterestExpenseNonoperating",
  "rs-gaap:MinorityInterestDecreaseFromDeconsolidation": (
    "rs-gaap:NoncontrollingInterestDecreaseFromDeconsolidation"
  ),
}

# Rows that hang off an element, deleted before it. Arcs a package no longer
# emits are already retired by the seed; these catch anything left.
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


def _manifest() -> dict:
  from robosystems.taxonomy.discovery import load_framework_manifest

  return load_framework_manifest("rs-gaap", "v1")


def _refresh_public(conn) -> set[str]:
  """Re-run the library seed passes over every package the rs-gaap manifest
  pins. Returns every qname the packages declare."""
  from sqlalchemy.orm import Session as _Session

  from robosystems.operations.taxonomy_block.library_creator import (
    create_library_arcs,
    create_library_rules,
    create_library_taxonomy_elements,
    prune_empty_default_structures,
  )
  from robosystems.taxonomy import load_taxonomy_package
  from robosystems.taxonomy.discovery import list_framework_seed_paths

  packages = [
    load_taxonomy_package(path)
    for path in list_framework_seed_paths(_manifest(), skip_missing_optional=True)
    if path.exists()
  ]
  session = _Session(bind=conn)
  try:
    for package in packages:
      create_library_taxonomy_elements(session, package)
      session.flush()
    for package in packages:
      counts = create_library_arcs(session, package)
      session.flush()
      if counts["associations_retired"]:
        print(f"  [{package.name}] arcs retired={counts['associations_retired']}")
    for package in packages:
      if package.rules:
        create_library_rules(session, package)
        session.flush()
    prune_empty_default_structures(session)
    session.flush()
  finally:
    session.close()
  return {e.qname for package in packages for e in package.elements}


def _delete_undeclared(conn, declared: set[str]) -> int:
  """Delete the public rs-gaap elements no package declares any more."""
  ids = [
    str(r[0])
    for r in conn.execute(
      text("SELECT id, qname FROM public.elements WHERE qname LIKE 'rs-gaap:%'")
    )
    if r[1] not in declared
  ]
  if not ids:
    return 0
  for statement in _DEPENDENTS:
    conn.execute(text(statement), {"ids": ids})
  conn.execute(text("DELETE FROM public.elements WHERE id = ANY(:ids)"), {"ids": ids})
  return len(ids)


def _remap_mappings(conn, schema: str) -> int:
  """Move the tenant's account mappings off each replaced concept. An account
  already mapped to the replacement keeps that arc; the old one goes."""
  moved = 0
  for old, new in _SWAPS.items():
    params = {"old": old, "new": new}
    moved += conn.execute(
      text(f"""
        UPDATE "{schema}".associations a
        SET to_element_id = n.id
        FROM "{schema}".elements o, "{schema}".elements n
        WHERE a.association_type = 'mapping'
          AND a.to_element_id = o.id AND o.qname = :old AND n.qname = :new
          AND NOT EXISTS (
            SELECT 1 FROM "{schema}".associations b
            WHERE b.association_type = 'mapping'
              AND b.from_element_id = a.from_element_id
              AND b.to_element_id = n.id
          )
      """),
      params,
    ).rowcount
    conn.execute(
      text(f"""
        DELETE FROM "{schema}".associations a
        USING "{schema}".elements o
        WHERE a.association_type = 'mapping'
          AND a.to_element_id = o.id AND o.qname = :old
          AND EXISTS (SELECT 1 FROM "{schema}".elements n WHERE n.qname = :new)
      """),
      params,
    )
    # A tenant without the replacement keeps its mapping where it was.
    held = conn.execute(
      text(f"""
        SELECT count(*) FROM "{schema}".associations a
        JOIN "{schema}".elements o ON o.id = a.to_element_id
        WHERE a.association_type = 'mapping' AND o.qname = :old
          AND NOT EXISTS (SELECT 1 FROM "{schema}".elements n WHERE n.qname = :new)
      """),
      params,
    ).scalar_one()
    if held:
      print(f"  [alignment -> {schema}] {held} mapping(s) kept on {old}: no {new}")
  return moved


def _lines_on_replaced(conn, schema: str) -> int:
  """Ledger lines posted, or tagged, straight to a replaced concept. Left as
  they are (posted lines are permanent); counted so the log shows any."""
  return conn.execute(
    text(f"""
      SELECT count(*) FROM "{schema}".line_items li
      JOIN "{schema}".elements e ON e.id IN (li.element_id, li.flow_element_id)
      WHERE e.qname = ANY(:olds)
    """),
    {"olds": list(_SWAPS)},
  ).scalar_one()


def upgrade() -> None:
  from robosystems.taxonomy.discovery import expand_framework_to_pin
  from robosystems.taxonomy.writer import SET_LIBRARY_RESYNC, resync_library_into_tenant

  conn = op.get_bind()
  # The immutability triggers reject UPDATE and DELETE on library-origin rows
  # without the bypass GUC; SET LOCAL covers the public refresh and the whole
  # tenant fan-out in this transaction.
  conn.execute(text(SET_LIBRARY_RESYNC))

  declared = _refresh_public(conn)
  print(f"  [public] removed {_delete_undeclared(conn, declared)} undeclared elements")

  pin = expand_framework_to_pin(_manifest())

  def _align(conn, schema: str) -> None:
    stats = resync_library_into_tenant(conn, schema, pin=dict(pin))
    moved = _remap_mappings(conn, schema)
    stray = _lines_on_replaced(conn, schema)
    print(
      f"  [alignment -> {schema}] elements={stats.elements} "
      f"associations={stats.associations} mappings moved={moved} "
      f"lines on a replaced concept={stray}"
    )

  for_each_tenant_schema(conn, _align)


def downgrade() -> None:
  """Intentionally a no-op.

  The upgrade brings library content to the committed framework source and
  moves tenant mappings onto the replacement concepts; reversing it would
  strand every account mapped since. Rolling the schema back does not require
  rolling the taxonomy back.
  """
