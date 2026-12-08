"""Account rollups: CoA accounts under the reporting line items they map to,
with trial balance balances (the accountant's "lead schedule")."""

from __future__ import annotations

from datetime import date

from sqlalchemy import text
from sqlalchemy.orm import Session

from robosystems.models.api.extensions import cents_to_dollars
from robosystems.models.api.extensions.account_rollups import (
  AccountRollupGroup,
  AccountRollupRow,
  AccountRollupsResponse,
)
from robosystems.models.extensions.roboledger import COA_SOURCES, Structure
from robosystems.operations.roboledger.entity_scope import find_entity_id
from robosystems.operations.roboledger.entry_status import (
  landed_entry_bindparam,
)
from robosystems.operations.roboledger.reads.accounts import (
  OWNED_ACCOUNT_SQL,
  mapping_account_scope,
)
from robosystems.operations.roboledger.reads.taxonomies import MAPPING_PARTS_CTE
from robosystems.operations.taxonomy_block.coa_mappings import (
  BOOK_FRAMEWORK,
  find_entity_mapping,
  mapping_owner_id,
)


class MappingNotFoundError(LookupError):
  """A caller-supplied mapping_id does not exist."""


def _natural_sign(net_balance: int, balance_type: str) -> int:
  """Convert net balance (debits - credits) to natural sign for display."""
  if balance_type == "credit":
    return -net_balance
  return net_balance


_CLASSIFICATION_ORDER = {
  "asset": 0,
  "liability": 1,
  "equity": 2,
  "revenue": 3,
  "expense": 4,
}


# ``part_of`` marks an account's arc to a breakdown of a concept it also maps
# to (see ``MAPPING_PARTS_CTE``).
_ROLLUP_SQL = text(
  "WITH"
  + MAPPING_PARTS_CTE
  + """
  SELECT
    target.id AS reporting_element_id,
    target.name AS reporting_name,
    target.qname AS reporting_qname,
    t.identifier AS trait,
    target.balance_type,
    source.id AS coa_element_id,
    source.name AS coa_name,
    source.code AS coa_code,
    COALESCE(bal.total_debits, 0) AS total_debits,
    COALESCE(bal.total_credits, 0) AS total_credits,
    mapping_parts.part_of
  FROM associations mapping
  JOIN elements source ON source.id = mapping.from_element_id
  JOIN elements target ON target.id = mapping.to_element_id
  LEFT JOIN mapping_parts ON mapping_parts.arc_id = mapping.id
  LEFT JOIN (
    SELECT et.element_id, tr.identifier
    FROM element_traits et
    JOIN traits tr ON tr.id = et.trait_id
    WHERE et.is_primary = TRUE
      AND tr.category = 'elementsOfFinancialStatements'
  ) t ON t.element_id = target.id
  -- Balances pre-aggregated with the posted/date predicates inside the
  -- derived table (mirroring trial_balance): predicates on a LEFT JOIN's
  -- ON clause don't filter the outer rows, so line items from draft,
  -- reversed, or out-of-window entries would still land in the sums.
  -- The join stays LEFT so mapped accounts with no activity remain
  -- visible with zero balances.
  LEFT JOIN (
    SELECT li.element_id,
           SUM(li.debit_amount) AS total_debits,
           SUM(li.credit_amount) AS total_credits
    FROM line_items li
    JOIN entries e ON e.id = li.entry_id
    WHERE e.status IN :landed_entry_statuses
      AND (:entity_id IS NULL OR e.entity_id = :entity_id)
      AND (e.posting_date >= :start_date OR :start_date IS NULL)
      AND (e.posting_date <= :end_date OR :end_date IS NULL)
    GROUP BY li.element_id
  ) bal ON bal.element_id = source.id
  WHERE mapping.structure_id = :mapping_id
    AND mapping.association_type = 'mapping'
  ORDER BY t.identifier, target.name, source.code
"""
).bindparams(landed_entry_bindparam())


_UNMAPPED_SQL = text(f"""
  SELECT COUNT(*) AS cnt
  FROM elements e
  WHERE e.source = ANY(:sources)
    AND (e.taxonomy_id IS NULL OR e.taxonomy_id IN (
      SELECT id FROM taxonomies WHERE taxonomy_type = 'chart_of_accounts'
    ))
    AND {OWNED_ACCOUNT_SQL.format(alias="e")}
    AND e.is_active = true
    AND e.is_abstract = false
    AND NOT EXISTS (
      SELECT 1 FROM associations a
      WHERE a.from_element_id = e.id
        AND a.association_type = 'mapping'
        AND a.structure_id = :mapping_id
    )
""")


def get_account_rollups(
  session: Session,
  *,
  mapping_id: str | None = None,
  start_date: date | None = None,
  end_date: date | None = None,
  entity_id: str | None = None,
) -> AccountRollupsResponse:
  """Return one entity's CoA accounts grouped by reporting element with
  balances.

  Without `mapping_id`, uses the entity's book mapping, default the group
  parent's (empty response if none). A `mapping_id` names the entity itself:
  the one whose chart it maps from. Raises `MappingNotFoundError` for an
  unknown id.
  """
  if not mapping_id:
    entity_id = find_entity_id(session, entity_id)
    mapping = find_entity_mapping(session, entity_id, BOOK_FRAMEWORK)

    if not mapping:
      return AccountRollupsResponse(
        mapping_id="",
        mapping_name="No mapping found",
        groups=[],
        total_mapped=0,
        total_unmapped=0,
      )
    mapping_id = str(mapping.id)
    mapping_name = str(mapping.name)
  else:
    mapping = session.get(Structure, mapping_id)
    if not mapping:
      raise MappingNotFoundError("Mapping not found")
    mapping_name = str(mapping.name)
    entity_id = mapping_owner_id(session, mapping_id) or find_entity_id(session)

  result = session.execute(
    _ROLLUP_SQL,
    {
      "mapping_id": mapping_id,
      "start_date": start_date,
      "end_date": end_date,
      "entity_id": entity_id,
    },
  )

  groups_dict: dict[str, AccountRollupGroup] = {}
  # Summed in cents, converted once: float dollars carry noise into a total.
  group_cents: dict[str, int] = {}
  accounts: set[str] = set()
  for row in result:
    debits = int(row.total_debits)
    credits = int(row.total_credits)
    natural = _natural_sign(debits - credits, row.balance_type or "debit")
    accounts.add(str(row.coa_element_id))

    key = row.reporting_element_id
    if key not in groups_dict:
      groups_dict[key] = AccountRollupGroup(
        reporting_element_id=row.reporting_element_id,
        reporting_name=row.reporting_name,
        reporting_qname=row.reporting_qname or "",
        trait=row.trait or "",
        balance_type=row.balance_type or "debit",
        total=0.0,
        accounts=[],
      )
      group_cents[key] = 0

    groups_dict[key].accounts.append(
      AccountRollupRow(
        element_id=row.coa_element_id,
        account_name=row.coa_name,
        account_code=row.coa_code,
        total_debits=cents_to_dollars(debits),
        total_credits=cents_to_dollars(credits),
        net_balance=cents_to_dollars(natural),
        part_of=row.part_of,
      )
    )
    group_cents[key] += natural
  for key, cents in group_cents.items():
    groups_dict[key].total = cents_to_dollars(cents)

  groups = sorted(
    groups_dict.values(),
    key=lambda g: (
      _CLASSIFICATION_ORDER.get(g.trait, 99),
      g.reporting_name,
    ),
  )

  unmapped_result = session.execute(
    _UNMAPPED_SQL,
    {
      "mapping_id": mapping_id,
      "sources": list(COA_SOURCES),
      **mapping_account_scope(session, mapping_id).params(),
    },
  )
  unmapped_row = unmapped_result.fetchone()
  total_unmapped = unmapped_row.cnt if unmapped_row else 0

  total_mapped = len(accounts)

  return AccountRollupsResponse(
    mapping_id=mapping_id,
    mapping_name=mapping_name,
    groups=groups,
    total_mapped=total_mapped,
    total_unmapped=total_unmapped,
  )
