"""Read operations for the ledger entity (company/organization)."""

from __future__ import annotations

import calendar
from collections.abc import Iterable
from datetime import date

from sqlalchemy import select
from sqlalchemy.orm import Session

from robosystems.models.api.extensions.entity import LedgerEntityResponse
from robosystems.models.extensions import Entity
from robosystems.models.extensions.roboledger import FiscalCalendar
from robosystems.operations.roboledger.entity_scope import (
  EntityNotInGraphError,
  NoEntityError,
  find_parent_entity,
  resolve_entity,
)


def fiscal_year_end_for(start_month: int | None) -> str | None:
  """The MM-DD a fiscal year starting in ``start_month`` ends on."""
  if start_month is None:
    return None
  end_month = 12 if start_month == 1 else start_month - 1
  # A non-leap year: a February year-end is 02-28.
  return f"{end_month:02d}-{calendar.monthrange(2001, end_month)[1]:02d}"


def fiscal_year_ends(session: Session, entity_ids: Iterable[str]) -> dict[str, str]:
  """Each entity's fiscal year-end from its fiscal calendar; an entity with
  no calendar yet is absent."""
  rows = session.execute(
    select(FiscalCalendar.entity_id, FiscalCalendar.fiscal_year_start_month).where(
      FiscalCalendar.entity_id.in_(list(entity_ids))
    )
  ).all()
  return {
    entity_id: end
    for entity_id, start in rows
    if (end := fiscal_year_end_for(start)) is not None
  }


def load_entity_response(session: Session, entity: Entity) -> LedgerEntityResponse:
  return entity_to_response(
    entity, fiscal_year_ends(session, [entity.id]).get(entity.id)
  )


def entity_to_response(
  entity: Entity, fiscal_year_end: str | None
) -> LedgerEntityResponse:
  return LedgerEntityResponse(
    id=entity.id,
    name=entity.name,
    legal_name=entity.legal_name,
    uri=entity.uri,
    cik=entity.cik,
    ticker=entity.ticker,
    exchange=entity.exchange,
    sic=entity.sic,
    sic_description=entity.sic_description,
    category=entity.category,
    state_of_incorporation=entity.state_of_incorporation,
    fiscal_year_end=fiscal_year_end,
    tax_id=entity.tax_id,
    lei=entity.lei,
    industry=entity.industry,
    entity_type=entity.entity_type,
    reporting_style_id=entity.reporting_style_id,
    phone=entity.phone,
    website=entity.website,
    status=entity.status,
    is_parent=entity.is_parent,
    parent_entity_id=entity.parent_entity_id,
    ownership_pct=(
      float(entity.ownership_pct) if entity.ownership_pct is not None else None
    ),
    consolidation_method=entity.consolidation_method,
    entity_role=entity.entity_role,
    joined_on=entity.joined_on,
    left_on=entity.left_on,
    # Membership is by month: a member through the month it leaves.
    is_former=entity.left_on is not None
    and entity.left_on < date.today().replace(day=1),
    source=entity.source,
    source_id=entity.source_id,
    source_graph_id=(entity.metadata_ or {}).get("source_graph_id"),
    connection_id=entity.connection_id,
    address_line1=entity.address_line1,
    address_city=entity.address_city,
    address_state=entity.address_state,
    address_postal_code=entity.address_postal_code,
    address_country=entity.address_country,
    created_at=entity.created_at.isoformat() if entity.created_at else None,
    updated_at=entity.updated_at.isoformat() if entity.updated_at else None,
  )


def resolve_parent_entity(session: Session) -> Entity | None:
  """The group parent (see ``entity_scope``), or None before one exists."""
  return find_parent_entity(session)


def get_parent_entity(session: Session) -> LedgerEntityResponse | None:
  """The parent (non-linked) entity, or None if there is none yet."""
  entity = resolve_parent_entity(session)
  if entity is None:
    return None
  return load_entity_response(session, entity)


def get_entity(
  session: Session, entity_id: str | None = None
) -> LedgerEntityResponse | None:
  """The named entity, any row :func:`list_entities` lists (a counterparty
  received with a shared report included), else the group parent; None on a
  graph with no entity yet. Raises `EntityNotInGraphError` for an id that is
  no entity of this graph."""
  if entity_id:
    entity = session.get(Entity, entity_id)
    if entity is None:
      raise EntityNotInGraphError(f"Entity {entity_id!r} not found in this graph.")
    return load_entity_response(session, entity)
  try:
    entity = resolve_entity(session)
  except NoEntityError:
    return None
  return load_entity_response(session, entity)


def list_entities(
  session: Session, source: str | None = None
) -> list[LedgerEntityResponse]:
  """List entities ordered by name, optionally filtered by source."""
  query = select(Entity)
  if source is not None:
    query = query.where(Entity.source == source)
  query = query.order_by(Entity.name)
  entities = session.execute(query).scalars().all()
  year_ends = fiscal_year_ends(session, [e.id for e in entities])
  return [entity_to_response(e, year_ends.get(e.id)) for e in entities]
