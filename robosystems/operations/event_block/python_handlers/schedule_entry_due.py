"""schedule_entry_due handler: drafts or refreshes a schedule's closing entry
for a period via the idempotent `ScheduleService.create_closing_entry`.
"""

from __future__ import annotations

from datetime import date

from pydantic import BaseModel, Field
from sqlalchemy import select, update
from sqlalchemy.orm import Session

from robosystems.logger import logger
from robosystems.models.api.event_block import CreateEventBlockRequest
from robosystems.models.extensions import Structure
from robosystems.models.extensions.roboledger.entry import Entry
from robosystems.models.extensions.roboledger.event import Event
from robosystems.operations.locking import ordered_lock_column
from robosystems.operations.roboledger.entity_scope import owner_entity_id
from robosystems.operations.roboledger.schedules.service import ScheduleService

from .types import (
  EventBlockPythonHandler,
  HandlerPreview,
  HandlerResult,
)


class ScheduleEntryDueMetadata(BaseModel):
  """Metadata for a schedule_entry_due event."""

  schedule_id: str = Field(
    ..., description="The schedule structure id (struct_ prefix)."
  )
  posting_date: date = Field(..., description="Posting date for the draft entry.")
  period_start: date = Field(..., description="Period start to pull facts from.")
  period_end: date = Field(..., description="Period end.")
  memo: str | None = Field(
    default=None,
    description=(
      "Override memo. Defaults to the schedule's memo_template with "
      "{structure_name} interpolated."
    ),
  )


def _settle_pending_obligations(
  session: Session, event: Event, metadata: ScheduleEntryDueMetadata
) -> list[str]:
  """Classify the schedule's own pending obligations for the month just
  drafted, as the promotion sweep would, so a draft made by hand does not
  leave the close waiting on them.

  A row another writer holds is skipped: the sweep classifies it, and a
  template edit voids it. Waiting would deadlock, since the sweep locks
  obligations before the schedule and a draft locks the schedule first.
  """
  if not metadata.period_start <= metadata.posting_date <= metadata.period_end:
    return []
  pending = list(
    session.execute(
      select(Event)
      .where(
        Event.id != event.id,
        Event.event_type == "schedule_entry_due",
        Event.status == "pending",
        Event.metadata_["schedule_id"].astext == metadata.schedule_id,
        Event.metadata_["period_start"].astext == metadata.period_start.isoformat(),
        Event.metadata_["period_end"].astext == metadata.period_end.isoformat(),
      )
      .order_by(ordered_lock_column())
      .with_for_update(skip_locked=True)
    ).scalars()
  )
  for obligation in pending:
    obligation.status = "classified"
  return [str(obligation.id) for obligation in pending]


def dispatch(
  session: Session,
  event: Event,
  metadata: ScheduleEntryDueMetadata,
  created_by: str,
) -> HandlerResult:
  """Draft or refresh the closing entry; link it to the event."""
  # The entry is the schedule's entity's, whichever entity the event was
  # filed under (the create path defaults it to the group parent).
  schedule = session.get(Structure, metadata.schedule_id)
  if schedule is not None:
    event.entity_id = owner_entity_id(session, schedule)
  service = ScheduleService()
  result = service.create_closing_entry(
    session,
    structure_id=metadata.schedule_id,
    posting_date=metadata.posting_date,
    period_start=metadata.period_start,
    period_end=metadata.period_end,
    created_by=created_by,
    memo=metadata.memo,
    # The schedule's own obligation carries the month-end by default, so it
    # does not move a draft someone dated; an event made by hand does.
    keep_draft_date=event.obligated_by_event_id is not None,
  )

  # The auto-reversal is linked too: write-back publishes an event's linked
  # entries, and an unlinked reversal never reaches QuickBooks.
  entry_ids = [
    entry_id
    for entry_id in (
      result.entry_id,
      result.reversal.entry_id if result.reversal else None,
    )
    if entry_id
  ]
  if entry_ids:
    session.execute(
      update(Entry)
      .where(Entry.id.in_(entry_ids))
      .values(triggered_by_event_id=event.id)
    )
    settled = _settle_pending_obligations(session, event, metadata)
    if settled:
      logger.info(
        "schedule_entry_due event %s settled pending obligations %s",
        event.id,
        settled,
      )

  logger.info(
    "schedule_entry_due event %s fired: schedule=%s outcome=%s entry=%s",
    event.id,
    metadata.schedule_id,
    result.outcome,
    result.entry_id,
  )

  return HandlerResult(entry_ids=entry_ids)


def dispatch_preview(
  session: Session,
  body: CreateEventBlockRequest,
  metadata: ScheduleEntryDueMetadata,
  entity_id: str | None = None,
) -> HandlerPreview:
  """Describe the draft from the schedule's in-scope period fact.

  Re-implements the read side of `create_closing_entry`, which writes.
  """
  from sqlalchemy import text

  from robosystems.models.extensions import Structure

  structure = session.get(Structure, metadata.schedule_id)
  if structure is None or structure.block_type != "schedule":
    return HandlerPreview(
      would_succeed=False,
      planned_entries=[],
      computed_values={},
      validation_errors=[f"Schedule not found: {metadata.schedule_id}"],
    )

  template = (structure.metadata_ or {}).get("entry_template")
  if not template:
    return HandlerPreview(
      would_succeed=False,
      planned_entries=[],
      computed_values={},
      validation_errors=[f"Schedule '{metadata.schedule_id}' has no entry template"],
    )

  debit_element_id = template.get("debit_element_id")
  credit_element_id = template.get("credit_element_id")

  fact_row = session.execute(
    text(
      """
      SELECT value FROM facts
      WHERE structure_id = :structure_id
        AND element_id = :element_id
        AND period_start >= :period_start
        AND period_end <= :period_end
        AND fact_scope = 'in_scope'
      LIMIT 1
      """
    ),
    {
      "structure_id": metadata.schedule_id,
      "element_id": debit_element_id,
      "period_start": metadata.period_start,
      "period_end": metadata.period_end,
    },
  ).fetchone()

  if not fact_row:
    return HandlerPreview(
      would_succeed=True,
      planned_entries=[],
      computed_values={
        "outcome": "skipped",
        "reason": "No in-scope fact for this period — nothing to draft.",
      },
      validation_errors=[],
    )

  from robosystems.operations.roboledger.schedules.service import (
    period_index,
    planned_lines,
  )

  amount_dollars = fact_row.value
  amount_cents = round(amount_dollars * 100)
  schedule_start = (structure.metadata_ or {}).get("period_start")
  lines = planned_lines(
    template,
    (structure.metadata_ or {}).get("schedule_metadata"),
    period_index(date.fromisoformat(schedule_start), metadata.period_start)
    if schedule_start
    else 0,
    amount_cents,
  )
  if template.get("legs"):
    amount_cents = sum(debit for _e, debit, _c in lines)
    amount_dollars = round(amount_cents / 100.0, 2)
  memo_template = template.get("memo_template", "") or ""
  entry_memo = metadata.memo or memo_template.replace(
    "{structure_name}", structure.name
  )

  return HandlerPreview(
    would_succeed=True,
    planned_entries=[
      {
        "posting_date": str(metadata.posting_date),
        "memo": entry_memo,
        "entry_type": template.get("entry_type", "closing"),
        "line_items": [
          {
            "element_id": element_id,
            "debit_amount": debit,
            "credit_amount": credit,
          }
          for element_id, debit, credit in lines
        ],
      }
    ],
    computed_values={
      "amount_cents": amount_cents,
      "amount_dollars": amount_dollars,
      "debit_element_id": debit_element_id,
      "credit_element_id": credit_element_id,
    },
    validation_errors=[],
  )


SCHEDULE_ENTRY_DUE_HANDLER = EventBlockPythonHandler(
  event_type="schedule_entry_due",
  display_name="Schedule Entry Due",
  metadata_schema=ScheduleEntryDueMetadata,
  target_status="classified",
  dispatch=dispatch,
  dispatch_preview=dispatch_preview,
)
