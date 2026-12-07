"""Event Block reads. Owns ``_load_dimension_ids`` and ``_to_envelope``, which
the write path in ``operations/event_block/commands.py`` also uses, so readers
see the same envelope creators wrote.
"""

from __future__ import annotations

from datetime import date, datetime, time, timedelta
from typing import Any, cast

from sqlalchemy import select
from sqlalchemy.orm import Session

from robosystems.models.api.event_block import EventBlockEnvelope
from robosystems.models.extensions.roboledger.dimension_junctions import (
  event_dimensions,
)
from robosystems.models.extensions.roboledger.event import Event
from robosystems.operations.roboledger.entity_scope import find_entity_id


def _load_dimension_ids(session: Session, event_id: str) -> list[str]:
  return list(
    session.execute(
      select(event_dimensions.c.dimension_id).where(
        event_dimensions.c.event_id == event_id
      )
    )
    .scalars()
    .all()
  )


def _to_envelope(event: Event, dimension_ids: list[str]) -> EventBlockEnvelope:
  return EventBlockEnvelope(
    id=event.id,
    event_type=event.event_type,
    event_category=event.event_category,
    event_class=event.event_class,
    # A str column; the model validates it against its Literal.
    event_action=cast("Any", event.event_action),
    status=event.status,
    occurred_at=event.occurred_at,
    effective_at=event.effective_at,
    due_date=event.due_date,
    source=event.source,
    external_id=event.external_id,
    external_url=event.external_url,
    amount=event.amount,
    currency=event.currency,
    description=event.description,
    metadata=dict(event.metadata_ or {}),
    # API vocabulary is "reconciling item"; the storage column keeps its
    # mechanical name (Event.payload_drift + metadata.drift_payload).
    is_reconciling_item=bool(event.payload_drift),
    dimension_ids=dimension_ids,
    agent_id=event.agent_id,
    resource_type=event.resource_type,
    resource_element_id=event.resource_element_id,
    replaced_by_event_id=event.replaced_by_event_id,
    replaces_event_id=event.replaces_event_id,
    obligated_by_event_id=event.obligated_by_event_id,
    discharges_event_id=event.discharges_event_id,
    document_id=event.document_id,
    created_at=event.created_at,
    created_by=event.created_by,
  )


def get_event_block(session: Session, event_id: str) -> EventBlockEnvelope | None:
  event = session.get(Event, event_id)
  if event is None:
    return None
  return _to_envelope(event, _load_dimension_ids(session, event.id))


def list_event_blocks(
  session: Session,
  *,
  event_type: str | None = None,
  event_category: str | None = None,
  event_class: str | None = None,
  status: str | None = None,
  agent_id: str | None = None,
  source: str | None = None,
  external_id: str | None = None,
  is_reconciling_item: bool | None = None,
  limit: int = 50,
  offset: int = 0,
  entity_id: str | None = None,
  occurred_from: date | None = None,
  occurred_to: date | None = None,
) -> list[EventBlockEnvelope]:
  """One entity's events, default the group parent's, newest first.

  ``occurred_from`` and ``occurred_to`` are whole days, both inclusive.
  """
  stmt = select(Event)
  entity_id = find_entity_id(session, entity_id)
  if entity_id is not None:
    stmt = stmt.where(Event.entity_id == entity_id)
  if event_type is not None:
    stmt = stmt.where(Event.event_type == event_type)
  if event_category is not None:
    stmt = stmt.where(Event.event_category == event_category)
  if event_class is not None:
    stmt = stmt.where(Event.event_class == event_class)
  if status is not None:
    stmt = stmt.where(Event.status == status)
  if agent_id is not None:
    stmt = stmt.where(Event.agent_id == agent_id)
  if source is not None:
    stmt = stmt.where(Event.source == source)
  if external_id is not None:
    # With `source`, the pair `idx_events_source_external` keeps unique.
    stmt = stmt.where(Event.external_id == external_id)
  if is_reconciling_item is not None:
    # True rides idx_events_payload_drift (partial index on the storage
    # column, which keeps its mechanical name).
    stmt = stmt.where(Event.payload_drift.is_(is_reconciling_item))
  if occurred_from is not None:
    stmt = stmt.where(Event.occurred_at >= datetime.combine(occurred_from, time.min))
  if occurred_to is not None:
    stmt = stmt.where(
      Event.occurred_at < datetime.combine(occurred_to + timedelta(days=1), time.min)
    )

  stmt = stmt.order_by(Event.occurred_at.desc()).limit(limit).offset(offset)
  events = session.execute(stmt).scalars().all()
  return [_to_envelope(e, _load_dimension_ids(session, e.id)) for e in events]
