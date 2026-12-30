"""A drafted month against the schedule as it now stands, on real Postgres:
drafting it again brings over everything the template decides, and the
schedule names the drafts an edit left behind."""

from __future__ import annotations

from datetime import UTC, date, datetime

import pytest
from sqlalchemy import text

from robosystems.models.api.event_block import CreateEventBlockRequest
from robosystems.models.api.extensions.schedules import (
  EntryTemplateRequest,
  UpdateScheduleRequest,
)
from robosystems.models.api.information_block import UpdateInformationBlockRequest
from robosystems.models.extensions.roboledger import FiscalCalendar
from robosystems.models.extensions.roboledger.entry import Entry
from robosystems.models.extensions.roboledger.line_item import LineItem
from robosystems.operations.event_block.commands import create_event_block
from robosystems.operations.event_block.promotion import promote_pending_obligations
from robosystems.operations.information_block.commands import update_information_block
from robosystems.operations.roboledger.commands._guards import ClosedPeriodError
from robosystems.operations.roboledger.commands.schedules import update_schedule
from tests.operations.roboledger.commands.test_ledger_write_guards_db import (  # noqa: F401
  AS_OF,
  GRAPH_ID,
  JAN_END,
  JAN_START,
  PARENT_ENTITY_ID,
  _element,
  _schedule,
  ext_session,
)

pytestmark = pytest.mark.unit

JAN_20 = date(2026, 1, 20)
FEB_1 = date(2026, 2, 1)


MEMO = "Monthly depreciation"


@pytest.fixture()
def drafting(ext_session):  # noqa: F811
  """A schedule with its memo spelled out: create fills a blank one in and an
  edit does not, and a memo difference alone makes a draft stale."""
  session = ext_session
  structure_id, debit, credit = _schedule(session)
  _edit(session, structure_id, debit, credit)
  return session, structure_id, debit, credit


def _draft(session, structure_id, posting=JAN_END, memo=None):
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
        "period_start": JAN_START.isoformat(),
        "period_end": JAN_END.isoformat(),
        "memo": memo,
      },
    ),
    "usr",
    graph_id=GRAPH_ID,
  )


def _edit(session, structure_id, debit, credit, **template):
  template.setdefault("memo_template", MEMO)
  update_schedule(
    session,
    UpdateScheduleRequest(
      structure_id=structure_id,
      entry_template=EntryTemplateRequest(
        debit_element_id=debit, credit_element_id=credit, **template
      ),
    ),
    updated_by="usr",
  )
  session.commit()


def _entries(session, structure_id):
  """(the closing entry, its reversal or None)."""
  session.expire_all()
  entries = session.query(Entry).filter(Entry.source_structure_id == structure_id).all()
  (primary,) = [e for e in entries if e.reversal_of is None]
  reversals = [e for e in entries if e.reversal_of is not None]
  assert len(reversals) <= 1
  return primary, (reversals[0] if reversals else None)


def _sweep(session):
  result = promote_pending_obligations(
    session, GRAPH_ID, as_of=AS_OF, dispatch_handlers=True
  )
  session.commit()
  assert result.errors == []


def _owe_january_again(session):
  session.execute(
    text(
      "UPDATE events SET status = 'pending' WHERE obligated_by_event_id IS NOT NULL "
      "AND metadata->>'period_start' = :d AND status = 'classified'"
    ),
    {"d": JAN_START.isoformat()},
  )
  session.commit()


def _mechanics(session, structure_id, **payload):
  envelope = update_information_block(
    session,
    UpdateInformationBlockRequest.model_validate(
      {"block_type": "schedule", "payload": {"structure_id": structure_id, **payload}}
    ),
    "usr",
  )
  return envelope.artifact.mechanics


def test_the_sweep_leaves_a_draft_on_the_date_a_person_gave_it(drafting):
  session, structure_id, _, _ = drafting
  _draft(session, structure_id, posting=JAN_20)
  before, _ = _entries(session, structure_id)
  entry_id = before.id
  _owe_january_again(session)

  _sweep(session)

  after, _ = _entries(session, structure_id)
  assert (after.id, after.posting_date) == (entry_id, JAN_20)


def test_the_sweep_keeps_that_date_when_it_redrafts(drafting):
  session, structure_id, debit, credit = drafting
  _draft(session, structure_id, posting=JAN_20)
  _edit(session, structure_id, debit, credit, entry_type="adjusting")
  _owe_january_again(session)

  _sweep(session)

  after, _ = _entries(session, structure_id)
  assert (after.type, after.posting_date) == ("adjusting", JAN_20)


def test_auto_reversal_turned_off_takes_the_drafted_reversal_with_it(drafting):
  session, structure_id, debit, credit = drafting
  _edit(session, structure_id, debit, credit, auto_reverse=True)
  _draft(session, structure_id)
  assert _entries(session, structure_id)[1].posting_date == FEB_1

  _edit(session, structure_id, debit, credit, auto_reverse=False)
  _draft(session, structure_id)

  assert _entries(session, structure_id)[1] is None


def test_auto_reversal_turned_on_drafts_the_reversal(drafting):
  session, structure_id, debit, credit = drafting
  _draft(session, structure_id)

  _edit(session, structure_id, debit, credit, auto_reverse=True)
  _draft(session, structure_id)

  primary, reversal = _entries(session, structure_id)
  assert (reversal.reversal_of, reversal.posting_date) == (primary.id, FEB_1)


def test_a_reversal_whose_lines_drifted_is_drafted_again(drafting):
  session, structure_id, debit, credit = drafting
  _edit(session, structure_id, debit, credit, auto_reverse=True)
  _draft(session, structure_id)
  _, reversal = _entries(session, structure_id)
  session.query(LineItem).filter(
    LineItem.entry_id == reversal.id, LineItem.debit_amount > 0
  ).update({"debit_amount": 5})
  session.commit()

  _draft(session, structure_id)

  _, reversal = _entries(session, structure_id)
  lines = session.query(LineItem).filter(LineItem.entry_id == reversal.id)
  assert {(li.element_id, li.debit_amount, li.credit_amount) for li in lines} == {
    (debit, 0, 10_000),
    (credit, 10_000, 0),
  }


def test_a_new_entry_type_reaches_the_draft(drafting):
  session, structure_id, debit, credit = drafting
  _draft(session, structure_id)

  _edit(session, structure_id, debit, credit, entry_type="adjusting")
  _draft(session, structure_id)

  assert _entries(session, structure_id)[0].type == "adjusting"


def test_drafting_with_another_date_moves_the_draft(drafting):
  session, structure_id, _, _ = drafting
  _draft(session, structure_id)

  _draft(session, structure_id, posting=JAN_20)

  assert _entries(session, structure_id)[0].posting_date == JAN_20


@pytest.mark.parametrize("entry_type", ["closing", "adjusting"])
def test_a_date_outside_the_month_does_not_carry_the_draft_out(drafting, entry_type):
  """The month would read as undrafted, and the sweep would book it again."""
  session, structure_id, debit, credit = drafting
  _draft(session, structure_id)
  _edit(session, structure_id, debit, credit, entry_type=entry_type)

  _draft(session, structure_id, posting=date(2026, 2, 10))

  primary, _ = _entries(session, structure_id)
  assert (primary.type, primary.posting_date) == (entry_type, JAN_END)


def test_a_draft_left_in_a_closed_month_is_not_rewritten_there(drafting):
  """Asked for with an open month's date, it keeps its own, which is closed."""
  session, structure_id, debit, credit = drafting
  _draft(session, structure_id)
  _edit(session, structure_id, debit, credit, entry_type="adjusting")
  session.add(
    FiscalCalendar(
      entity_id=PARENT_ENTITY_ID, graph_id=GRAPH_ID, closed_through_period="2026-01"
    )
  )
  session.commit()

  with pytest.raises(ClosedPeriodError):
    _draft(session, structure_id, posting=date(2026, 2, 10))


@pytest.mark.parametrize("auto_reverse", [False, True])
def test_a_draft_that_matches_stands(drafting, auto_reverse):
  session, structure_id, debit, credit = drafting
  _edit(session, structure_id, debit, credit, auto_reverse=auto_reverse)
  _draft(session, structure_id)
  ids = [e.id for e in _entries(session, structure_id) if e]

  _draft(session, structure_id)

  assert [e.id for e in _entries(session, structure_id) if e] == ids


@pytest.mark.parametrize("status", ["posted", "shadowed"])
def test_a_landed_entry_is_refused(drafting, status):
  session, structure_id, debit, credit = drafting
  _draft(session, structure_id)
  primary, _ = _entries(session, structure_id)
  primary.status = status
  if status == "posted":
    primary.posted_at = datetime(2026, 2, 1, tzinfo=UTC)
  session.commit()
  _edit(session, structure_id, debit, credit, entry_type="adjusting")

  with pytest.raises(ValueError, match="already been"):
    _draft(session, structure_id)


def test_an_edit_names_the_drafts_it_left_behind(drafting):
  session, structure_id, debit, credit = drafting
  template = {
    "debit_element_id": debit,
    "credit_element_id": credit,
    "memo_template": MEMO,
  }

  # Nothing drafted: nothing left behind.
  mechanics = _mechanics(
    session, structure_id, entry_template={**template, "entry_type": "adjusting"}
  )
  assert (mechanics.outdated_draft_periods, mechanics.draft_warning) == ([], None)

  _draft(session, structure_id)
  other = _element(session, "Amortization Expense")
  session.commit()
  mechanics = _mechanics(
    session,
    structure_id,
    entry_template={
      **template,
      "debit_element_id": other,
      "entry_type": "adjusting",
    },
  )
  assert mechanics.outdated_draft_periods == ["2026-01"]
  assert "2026-01" in mechanics.draft_warning
  # Named, not redrafted.
  primary, _ = _entries(session, structure_id)
  lines = session.query(LineItem).filter(LineItem.entry_id == primary.id)
  assert {line.element_id for line in lines} == {debit, credit}

  _draft(session, structure_id)
  assert _mechanics(session, structure_id).outdated_draft_periods == []


@pytest.mark.parametrize(
  "change",
  [{"auto_reverse": True}, {"entry_type": "adjusting"}, {"memo_template": "New"}],
  ids=lambda c: next(iter(c)),
)
def test_every_template_change_is_named(drafting, change):
  session, structure_id, debit, credit = drafting
  _draft(session, structure_id)

  mechanics = _mechanics(
    session,
    structure_id,
    entry_template={
      "debit_element_id": debit,
      "credit_element_id": credit,
      "memo_template": MEMO,
      **change,
    },
  )

  assert mechanics.outdated_draft_periods == ["2026-01"]


def test_what_a_person_chose_is_not_an_outdated_draft(drafting):
  """Its own memo and date, and an amount changed by hand."""
  session, structure_id, _, _ = drafting
  _draft(session, structure_id, posting=JAN_20, memo="Mine")
  primary, _ = _entries(session, structure_id)
  for line in session.query(LineItem).filter(LineItem.entry_id == primary.id):
    line.debit_amount, line.credit_amount = (
      line.debit_amount // 2,
      line.credit_amount // 2,
    )
  session.commit()

  assert _mechanics(session, structure_id).outdated_draft_periods == []
