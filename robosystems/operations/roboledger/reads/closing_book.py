"""Closing book structure overview: every category for the viewer's sidebar in
one call."""

from __future__ import annotations

from sqlalchemy import select, text
from sqlalchemy.orm import Session

from robosystems.models.api.extensions.closing_book import (
  ClosingBookCategory,
  ClosingBookItem,
  ClosingBookStructuresResponse,
)
from robosystems.models.extensions import Taxonomy
from robosystems.models.extensions.roboledger import Report, Structure
from robosystems.operations.roboledger.entity_scope import (
  find_entity_id,
  is_group_parent,
)
from robosystems.operations.roboledger.entry_status import (
  landed_entry_bindparam,
)
from robosystems.operations.roboledger.reads.reports import report_entity_clause
from robosystems.operations.taxonomy_block.coa_mappings import entity_charts

_STATEMENT_TYPES = {
  "income_statement",
  "balance_sheet",
  "equity_statement",
}

_STATEMENT_LABELS = {
  "income_statement": "Income Statement",
  "balance_sheet": "Balance Sheet",
  "equity_statement": "Statement of Changes in Equity",
}


def get_closing_book_structures(
  session: Session, entity_id: str | None = None
) -> ClosingBookStructuresResponse:
  """Aggregate one entity's closing-book categories for the sidebar
  navigation, default the group parent's."""
  categories: list[ClosingBookCategory] = []
  entity_id = find_entity_id(session, entity_id)
  is_parent = entity_id is not None and is_group_parent(session, entity_id)

  # Period Close first: the frontend opens on it.
  categories.append(
    ClosingBookCategory(
      label="Period Close",
      items=[
        ClosingBookItem(
          id="period_close",
          name="Current Period Status",
          item_type="period_close",
        ),
      ],
    )
  )

  # Statements, from the most recent report
  latest_report = session.execute(
    select(Report)
    .where(
      Report.generation_status.in_(["complete", "published", "generating"]),
      report_entity_clause(entity_id, is_parent),
    )
    .order_by(Report.created_at.desc())
    .limit(1)
  ).scalar_one_or_none()

  if latest_report:
    types_list = ", ".join(f"'{t}'" for t in _STATEMENT_TYPES)
    stmt_result = session.execute(
      text(f"""
        SELECT id, name, block_type FROM structures
        WHERE taxonomy_id = :taxonomy_id
          AND block_type IN ({types_list})
          AND is_active = true
        ORDER BY block_type
      """),
      {"taxonomy_id": latest_report.taxonomy_id},
    )

    statement_items = [
      ClosingBookItem(
        id=r.id,
        name=_STATEMENT_LABELS.get(r.block_type) or r.name,
        item_type="statement",
        block_type=r.block_type,
        report_id=latest_report.id,
      )
      for r in stmt_result
    ]

    if statement_items:
      categories.append(ClosingBookCategory(label="Statements", items=statement_items))

  # Account Rollups
  mappings = (
    session.execute(
      select(Structure)
      .join(Taxonomy, Structure.taxonomy_id == Taxonomy.id)
      .where(
        Structure.block_type == "coa_mapping",
        Structure.is_active.is_(True),
        entity_charts(session, entity_id, Taxonomy.source_taxonomy_id),
      )
      .order_by(Structure.name)
    )
    .scalars()
    .all()
  )

  if mappings:
    rollup_items = [
      ClosingBookItem(
        id=m.id,
        name=m.name,
        item_type="account_rollups",
      )
      for m in mappings
    ]
    categories.append(ClosingBookCategory(label="Account Rollups", items=rollup_items))

  # Schedules
  schedules = (
    session.execute(
      select(Structure)
      .where(
        Structure.block_type == "schedule",
        Structure.is_active.is_(True),
        Structure.entity_id == entity_id,
      )
      .order_by(Structure.name)
    )
    .scalars()
    .all()
  )

  if schedules:
    schedule_items = [
      ClosingBookItem(
        id=s.id,
        name=s.name,
        item_type="schedule",
        block_type="schedule",
      )
      for s in schedules
    ]
    categories.append(ClosingBookCategory(label="Schedules", items=schedule_items))

  # Reconciliations and the Trial Balance, when anything is posted
  has_posted = session.execute(
    text(
      "SELECT EXISTS(SELECT 1 FROM entries WHERE status IN :landed_entry_statuses "
      "AND (CAST(:eid AS text) IS NULL OR entity_id = :eid))"
    ).bindparams(landed_entry_bindparam()),
    {"eid": entity_id},
  ).scalar()

  if has_posted:
    # One entry for the whole worklist: the blocks are per period, and a
    # ledger that has never reconciled starts here too.
    categories.append(
      ClosingBookCategory(
        label="Reconciliations",
        items=[
          ClosingBookItem(
            id="reconciliations",
            name="Reconciliations",
            item_type="reconciliations",
          ),
        ],
      )
    )
    categories.append(
      ClosingBookCategory(
        label="Trial Balance",
        items=[
          ClosingBookItem(
            id="trial_balance",
            name="Trial Balance",
            item_type="trial_balance",
          ),
        ],
      )
    )

  return ClosingBookStructuresResponse(
    categories=categories,
    has_data=bool(has_posted),
  )
