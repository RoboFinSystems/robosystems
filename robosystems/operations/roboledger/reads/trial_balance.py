"""Trial balance read operations."""

from __future__ import annotations

from datetime import date

from sqlalchemy import text
from sqlalchemy.orm import Session

from robosystems.models.api.extensions import cents_to_dollars
from robosystems.models.api.extensions.trial_balance import (
  TrialBalanceResponse,
  TrialBalanceRow,
)
from robosystems.operations.roboledger.entity_scope import find_entity_id
from robosystems.operations.roboledger.entry_status import (
  landed_entry_bindparam,
)
from robosystems.operations.roboledger.line_dimensions import (
  LINE_SLICE_SQL,
  LineSlice,
  slice_params,
)

_TRIAL_BALANCE_SQL = text(
  """
  SELECT a.id, a.code, a.name,
         t.identifier AS trait,
         a.metadata->>'account_type' AS account_type,
         COALESCE(SUM(li.debit_amount), 0) AS total_debits,
         COALESCE(SUM(li.credit_amount), 0) AS total_credits
  FROM elements a
  JOIN line_items li ON li.element_id = a.id
  JOIN entries e ON e.id = li.entry_id
  LEFT JOIN (
    SELECT et.element_id, tr.identifier
    FROM element_traits et
    JOIN traits tr ON tr.id = et.trait_id
    WHERE et.is_primary = TRUE
      AND tr.category = 'elementsOfFinancialStatements'
  ) t ON t.element_id = a.id
  WHERE e.status IN :landed_entry_statuses
    AND (:entity_id IS NULL OR e.entity_id = :entity_id)
    AND (e.posting_date >= :start_date OR :start_date IS NULL)
    AND (e.posting_date <= :end_date OR :end_date IS NULL)
    AND """
  + LINE_SLICE_SQL
  + """
  GROUP BY a.id, a.code, a.name, t.identifier, a.metadata->>'account_type'
  ORDER BY a.code
"""
).bindparams(landed_entry_bindparam())


def get_net_balances_cents(
  session: Session,
  start_date: date | None = None,
  end_date: date | None = None,
  *,
  entity_id: str | None = None,
) -> dict[str, int]:
  """Each account's landed debits minus credits over the window, in cents,
  in one entity's books or, with no ``entity_id``, across the graph."""
  result = session.execute(
    _TRIAL_BALANCE_SQL,
    {
      "start_date": start_date,
      "end_date": end_date,
      "entity_id": entity_id,
      **slice_params(None),
    },
  )
  return {str(row.id): int(row.total_debits) - int(row.total_credits) for row in result}


def get_trial_balance(
  session: Session,
  start_date: date | None = None,
  end_date: date | None = None,
  *,
  entity_id: str | None = None,
  line_slice: LineSlice | None = None,
) -> TrialBalanceResponse:
  """Return one entity's trial balance for posted entries in the given date
  range. ``entity_id`` defaults to the group parent. ``line_slice`` sums one
  management dimension member's lines, or the axis's Unallocated; such a
  balance need not foot, since an entry's other side may be tagged
  differently or not at all."""
  result = session.execute(
    _TRIAL_BALANCE_SQL,
    {
      "start_date": start_date,
      "end_date": end_date,
      "entity_id": find_entity_id(session, entity_id),
      **slice_params(line_slice),
    },
  )

  rows: list[TrialBalanceRow] = []
  # Summed in cents and converted once: dollars added as floats drift.
  grand_debits = 0
  grand_credits = 0

  for row in result:
    debits = int(row.total_debits)
    credits = int(row.total_credits)
    grand_debits += debits
    grand_credits += credits
    rows.append(
      TrialBalanceRow(
        account_id=row.id,
        account_code=row.code,
        account_name=row.name,
        trait=row.trait,
        account_type=row.account_type,
        total_debits=cents_to_dollars(debits),
        total_credits=cents_to_dollars(credits),
        net_balance=cents_to_dollars(debits - credits),
      )
    )

  return TrialBalanceResponse(
    rows=rows,
    total_debits=cents_to_dollars(grand_debits),
    total_credits=cents_to_dollars(grand_credits),
    sliced=line_slice is not None,
  )
