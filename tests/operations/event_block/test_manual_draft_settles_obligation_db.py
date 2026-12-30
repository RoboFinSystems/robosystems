"""A closing entry drafted by hand settles the schedule's own obligation for
that month, against real Postgres: the close stops waiting on it, and the
sweep drafts nothing twice."""

from __future__ import annotations

from datetime import UTC, date, datetime

import pytest
from sqlalchemy import text

from robosystems.models.api.event_block import (
  CreateEventBlockRequest,
  UpdateEventBlockRequest,
)
from robosystems.models.api.extensions.schedules import (
  EntryTemplateRequest,
  UpdateScheduleRequest,
)
from robosystems.models.extensions.roboledger.entry import Entry
from robosystems.models.extensions.roboledger.event import Event
from robosystems.models.extensions.roboledger.line_item import LineItem
from robosystems.operations.event_block.commands import (
  create_event_block,
  update_event_block,
)
from robosystems.operations.event_block.promotion import (
  find_stranded_obligations,
  promote_pending_obligations,
)
from robosystems.operations.roboledger.commands.schedules import update_schedule
from tests.operations.roboledger.commands.test_ledger_write_guards_db import (  # noqa: F401
  AS_OF,
  GRAPH_ID,
  JAN_END,
  JAN_START,
  _element,
  _schedule,
  ext_session,
)

pytestmark = pytest.mark.unit


def _draft_by_hand(session, structure_id, start=JAN_START, end=JAN_END, posting=None):
  posting = posting or end
  return create_event_block(
    session,
    CreateEventBlockRequest(
      event_type="schedule_entry_due",
      event_category="recognition",
      source="schedule",
      occurred_at=datetime(posting.year, posting.month, posting.day, tzinfo=UTC),
      apply_handlers=True,
      metadata={
        "schedule_id": structure_id,
        "posting_date": posting.isoformat(),
        "period_start": start.isoformat(),
        "period_end": end.isoformat(),
        "memo": None,
      },
    ),
    "usr",
    graph_id=GRAPH_ID,
  )


def _pending_months(session, structure_id) -> list[str]:
  session.expire_all()
  return sorted(
    event.metadata_["period_start"][:7]
    for event in session.query(Event).filter(
      Event.event_type == "schedule_entry_due", Event.status == "pending"
    )
    if event.metadata_["schedule_id"] == structure_id
  )


def test_a_draft_by_hand_settles_only_its_own_month(ext_session):  # noqa: F811
  session = ext_session
  mine, _, _ = _schedule(session)
  other, _, _ = _schedule(session)
  session.commit()

  _draft_by_hand(session, mine)

  assert _pending_months(session, mine) == ["2026-02", "2026-03"]
  assert _pending_months(session, other) == ["2026-01", "2026-02", "2026-03"]
  assert find_stranded_obligations(session, as_of=AS_OF) == []

  promote_pending_obligations(session, GRAPH_ID, as_of=AS_OF, dispatch_handlers=True)
  session.commit()
  drafts = session.query(Entry).filter(Entry.source_structure_id == mine).all()
  assert [entry.posting_date for entry in drafts] == [JAN_END]


def test_drafting_again_over_an_older_draft_settles_it(ext_session):  # noqa: F811
  """Drafts made before this rule left their obligation pending; pressing
  Draft entry once more clears it."""
  session = ext_session
  structure_id, _, _ = _schedule(session)
  session.commit()
  _draft_by_hand(session, structure_id)
  session.execute(
    text("UPDATE events SET status = 'pending' WHERE metadata->>'period_start' = :d"),
    {"d": JAN_START.isoformat()},
  )
  session.commit()

  _draft_by_hand(session, structure_id)

  assert "2026-01" not in _pending_months(session, structure_id)


def test_a_month_with_nothing_drafted_keeps_its_obligation(ext_session):  # noqa: F811
  session = ext_session
  structure_id, _, _ = _schedule(session)
  session.execute(
    text("DELETE FROM facts WHERE structure_id = :s"), {"s": structure_id}
  )
  session.commit()

  _draft_by_hand(session, structure_id)

  assert "2026-01" in _pending_months(session, structure_id)


def test_a_wider_window_settles_nothing(ext_session):  # noqa: F811
  session = ext_session
  structure_id, _, _ = _schedule(session)
  session.commit()

  _draft_by_hand(session, structure_id, end=date(2026, 3, 31))

  assert _pending_months(session, structure_id) == ["2026-01", "2026-02", "2026-03"]


def test_an_obligation_another_writer_holds_is_not_waited_for(ext_session):  # noqa: F811
  session = ext_session
  structure_id, _, _ = _schedule(session)
  session.commit()
  schema = session.execute(text("select current_schema()")).scalar()
  holder = session.get_bind().connect()
  try:
    holder.execute(text(f'SET search_path TO "{schema}"'))
    holder.execute(
      text("SELECT id FROM events WHERE event_type = 'schedule_entry_due' FOR UPDATE")
    )
    session.execute(text("SET LOCAL lock_timeout = '3s'"))
    _draft_by_hand(session, structure_id)
  finally:
    holder.rollback()
    holder.close()

  assert "2026-01" in _pending_months(session, structure_id)


@pytest.mark.parametrize("dispatch", [False, True], ids=["co-pilot", "autopilot"])
def test_voiding_a_draft_made_by_hand_leaves_the_month_owing(ext_session, dispatch):  # noqa: F811
  """The close skips a retracted event's draft, so the month has no entry."""
  session = ext_session
  structure_id, _, _ = _schedule(session)
  session.commit()
  event = _draft_by_hand(session, structure_id)
  update_event_block(
    session,
    UpdateEventBlockRequest(event_id=event.id, transition_to="voided"),
    "usr",
    graph_id=GRAPH_ID,
  )

  stranded = find_stranded_obligations(session, as_of=AS_OF)
  assert [e.metadata_["period_start"] for e in stranded] == [JAN_START.isoformat()]

  promote_pending_obligations(
    session, GRAPH_ID, as_of=AS_OF, dispatch_handlers=dispatch
  )
  session.commit()
  owing = find_stranded_obligations(session, as_of=AS_OF)
  assert len(owing) == (0 if dispatch else 1)
  if dispatch:
    (entry,) = session.query(Entry).filter(Entry.source_structure_id == structure_id)
    trigger = session.get(Event, entry.triggered_by_event_id)
    assert trigger.status == "classified"


@pytest.mark.parametrize("by", ["hand", "sweep"])
def test_a_template_change_moves_the_draft_already_made(ext_session, by):  # noqa: F811
  session = ext_session
  structure_id, _, credit = _schedule(session)
  new_debit = _element(session, "Amortization Expense")
  session.commit()
  if by == "hand":
    _draft_by_hand(session, structure_id)
  else:
    promote_pending_obligations(session, GRAPH_ID, as_of=AS_OF, dispatch_handlers=True)
    session.commit()
  (before,) = session.query(Entry).filter(Entry.source_structure_id == structure_id)
  trigger = before.triggered_by_event_id

  update_schedule(
    session,
    UpdateScheduleRequest(
      structure_id=structure_id,
      entry_template=EntryTemplateRequest(
        debit_element_id=new_debit, credit_element_id=credit
      ),
    ),
    updated_by="usr",
  )

  session.expire_all()
  (entry,) = session.query(Entry).filter(Entry.source_structure_id == structure_id)
  assert entry.triggered_by_event_id == trigger
  debits = session.query(LineItem).filter(
    LineItem.entry_id == entry.id, LineItem.debit_amount > 0
  )
  assert [line.element_id for line in debits] == [new_debit]


def test_a_template_change_leaves_a_posted_entry(ext_session):  # noqa: F811
  session = ext_session
  structure_id, old_debit, credit = _schedule(session)
  new_debit = _element(session, "Amortization Expense")
  session.commit()
  _draft_by_hand(session, structure_id)
  session.query(Entry).filter(Entry.source_structure_id == structure_id).update(
    {"status": "posted"}
  )
  session.commit()
  update_schedule(
    session,
    UpdateScheduleRequest(
      structure_id=structure_id,
      entry_template=EntryTemplateRequest(
        debit_element_id=new_debit, credit_element_id=credit
      ),
    ),
    updated_by="usr",
  )
  (entry,) = session.query(Entry).filter(Entry.source_structure_id == structure_id)
  lines = session.query(LineItem).filter(LineItem.entry_id == entry.id)
  assert old_debit in {line.element_id for line in lines}
