"""What kind of books a graph keeps: the predicates behind the provider guard.
Native and synced ledgers never mix, so a bank feed needs a chart and no live
QuickBooks connection, and QuickBooks cannot take over native books.
"""

from __future__ import annotations

from sqlalchemy import exists, select
from sqlalchemy.orm import Session

from robosystems.models.extensions import Element, LineItem, Taxonomy

COA_TAXONOMY_TYPE = "chart_of_accounts"


def graph_has_chart(session: Session, entity_id: str | None = None) -> bool:
  """True when the entity (default the group parent, or any entity on a
  graph with none yet) has an active ``chart_of_accounts`` taxonomy."""
  from robosystems.operations.roboledger.entity_scope import find_entity_id
  from robosystems.operations.taxonomy_block.coa_mappings import entity_chart_id

  owner = find_entity_id(session, entity_id)
  if owner is not None:
    return entity_chart_id(session, owner) is not None
  return bool(
    session.execute(
      select(
        exists().where(
          Taxonomy.taxonomy_type == COA_TAXONOMY_TYPE,
          Taxonomy.is_active.is_(True),
        )
      )
    ).scalar()
  )


def graph_has_native_line_items(
  session: Session, *, synced_source: str, entity_id: str | None = None
) -> bool:
  """True when posted line items sit on elements ``synced_source`` did not
  create — in ``entity_id``'s books when one is named, anywhere otherwise.

  A severed tenant always has them (its elements became ``native``), which
  makes the QuickBooks → native lifecycle one-way. A subsidiary's own lines
  are not the parent's, so a synced ledger for the parent reads the
  parent's books only. A draft or shadowed entry has posted nothing, so a
  schedule drafting to an account added beside QuickBooks is not books.
  """
  from robosystems.models.extensions.roboledger import Entry
  from robosystems.operations.roboledger.entry_status import LANDED_ENTRY_STATUSES

  clauses = [
    LineItem.element_id == Element.id,
    Element.source != synced_source,
    LineItem.entry_id == Entry.id,
    Entry.status.in_(LANDED_ENTRY_STATUSES),
  ]
  if entity_id is not None:
    clauses.append(Entry.entity_id == entity_id)
  return bool(session.execute(select(exists().where(*clauses))).scalar())


def entity_has_entries_from_elsewhere(
  session: Session, entity_id: str, *, source: str
) -> bool:
  """True when ``entity_id``'s books hold a landed entry that did not come
  from ``source``. Its opening balance does not count: that is where a
  mirror of ``source`` starts, recorded here rather than sent as history."""
  from robosystems.models.extensions.roboledger import Entry, Transaction
  from robosystems.operations.roboledger.entry_status import LANDED_ENTRY_STATUSES

  return bool(
    session.execute(
      select(
        exists().where(
          Entry.entity_id == entity_id,
          Entry.status.in_(LANDED_ENTRY_STATUSES),
          Entry.transaction_id == Transaction.id,
          Transaction.source != source,
          Transaction.type != "opening_balance",
        )
      )
    ).scalar()
  )


def chart_built_elsewhere(
  session: Session, *, synced_source: str, entity_id: str | None = None
) -> bool:
  """True when the entity's chart holds accounts and ``synced_source``
  created none of them — a template or an authored chart, which the first
  sync would adopt and merge its own accounts into. A chart the provider
  built and someone added an account to is still the provider's.
  """
  from robosystems.operations.roboledger.entity_scope import find_entity_id
  from robosystems.operations.taxonomy_block.coa_mappings import entity_chart_id

  chart_id = entity_chart_id(session, find_entity_id(session, entity_id))
  if chart_id is None:
    return False
  in_chart = Element.taxonomy_id == chart_id
  holds_foreign = exists().where(in_chart, Element.source != synced_source)
  holds_synced = exists().where(in_chart, Element.source == synced_source)
  return bool(session.execute(select(holds_foreign & ~holds_synced)).scalar())


def synced_books_connection_ids(session: Session, *, synced_source: str) -> set[str]:
  """The connections whose syncs built the books: each ``synced_source``
  account's, and the group parent's when the provider last wrote it. A
  synced ledger keeps only the parent's books, so these are the parent's;
  a severed account is native and names none.
  """
  from robosystems.operations.roboledger.reads.entity import resolve_parent_entity

  built_by = {
    connection_id
    for connection_id in session.execute(
      select(Element.connection_id)
      .where(Element.source == synced_source, Element.connection_id.is_not(None))
      .distinct()
    ).scalars()
    if connection_id is not None
  }
  parent = resolve_parent_entity(session)
  if parent is not None and parent.source == synced_source and parent.connection_id:
    built_by.add(parent.connection_id)
  return built_by


def entity_has_feed_account(session: Session, entity_id: str | None) -> bool:
  """True when a bank feed books to an account in ``entity_id``'s chart
  (default the group parent's): the link on ``Element.metadata.bank_feed``."""
  from robosystems.adapters.bank_feed.accounts import BANK_FEED_KEY
  from robosystems.operations.roboledger.reads.accounts import (
    account_scope,
    entity_accounts_clause,
  )

  scope = account_scope(session, entity_id)
  return bool(
    session.execute(
      select(
        exists().where(
          entity_accounts_clause(scope), Element.metadata_.has_key(BANK_FEED_KEY)
        )
      )
    ).scalar()
  )
