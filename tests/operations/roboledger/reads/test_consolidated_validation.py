"""What a group statement's validation says about itself: a statement with
nothing left to check names why, and a consolidated read warns when its
consolidating entries are still drafts or its month is not over."""

from __future__ import annotations

from datetime import date, datetime
from unittest.mock import patch

import pytest

from robosystems.models.extensions import Entity
from robosystems.models.extensions.roboledger import Entry, Event, FiscalCalendar
from robosystems.operations.roboledger.reads import reports as reads
from robosystems.operations.roboledger.reads.consolidation import (
  consolidation_notices,
)
from robosystems.operations.roboledger.reports.facts import (
  FactGrid,
  FactRow,
)

pytestmark = pytest.mark.unit

JULY = (date(2026, 7, 1), date(2026, 7, 31))


def _grid(values: list[float | None]) -> FactGrid:
  return FactGrid(
    structure_id="st_is",
    structure_name="Income Statement",
    block_type="income_statement",
    periods=[],
    rows=[
      FactRow(
        element_id="el_rev",
        element_qname="rs-gaap:Revenues",
        element_name="Revenues",
        classification="Revenue",
        balance_type="credit",
        values=list(values),
      )
    ],
  )


def _live(scope: str, *, partly: set[int], before: set[int], notices=()):
  rendered = reads._Rendered(_grid([100.0, 90.0]), 0, ["ent_parent"], partly)
  with (
    patch.object(reads, "resolve_entity_id", return_value="ent_parent"),
    patch.object(reads, "load_entity_reporting_style", return_value="style"),
    patch.object(reads, "get_fiscal_year_start_month", return_value=1),
    patch.object(reads, "is_group_parent", return_value=True),
    patch.object(reads, "group_members", return_value=[]),
    patch.object(reads, "_render_live", return_value=rendered),
    patch.object(reads, "group_columns_before_the_books", return_value=before),
    patch.object(reads, "columns_before_the_books", return_value=before),
    patch(
      "robosystems.operations.roboledger.reads.consolidation.consolidation_notices",
      return_value=list(notices),
    ) as notice,
  ):
    response = reads.get_live_financial_statement(
      object(),  # pyright: ignore[reportArgumentType]
      graph_id="kg_group",
      statement_type="income_statement",
      period_start=JULY[0],
      period_end=JULY[1],
      scope=scope,
    )
  return response, notice


class TestNothingLeftToCheck:
  def test_a_window_spanning_a_membership_change_is_named_for_it(self):
    response, _ = _live("consolidated", partly={0, 1}, before=set())

    assert response.validation.status == "inconclusive"
    assert response.validation.checks == ["membership_change_in_window"]

  def test_a_current_window_crossing_a_membership_change_is_named_for_it(self):
    """The current column crosses a member's join; the comparative a year
    back predates the books. The membership change is why nothing is
    checked: the current column is the statement's."""
    response, _ = _live("consolidated", partly={0}, before={1})

    assert response.validation.status == "inconclusive"
    assert response.validation.checks == ["membership_change_in_window"]

  def test_only_a_current_column_before_the_books_names_the_books(self):
    response, _ = _live("consolidated", partly={1}, before={0})

    assert response.validation.checks == ["before_the_books"]

  def test_a_window_before_the_books_is_named_for_it(self):
    response, _ = _live("entity", partly=set(), before={0, 1})

    assert response.validation.status == "inconclusive"
    assert response.validation.checks == ["before_the_books"]


class TestConsolidatedNotices:
  def test_a_consolidated_read_carries_its_notices_as_warnings(self):
    response, notice = _live(
      "consolidated", partly=set(), before=set(), notices=["drafts pending"]
    )

    assert "drafts pending" in response.validation.warnings
    # A warning, not a failure: the figures still foot.
    assert response.validation.status == "passed"
    assert notice.call_args.kwargs["consolidated"] is True

  def test_an_entity_read_asks_for_none(self):
    _, notice = _live("entity", partly=set(), before=set(), notices=["x"])

    notice.assert_not_called()


@pytest.fixture()
def group(tenant_session):
  s = tenant_session
  parent = Entity(name="Harbor", is_parent=True, source="native", created_by="u")
  s.add(parent)
  s.flush()
  adjustments = Entity(
    name="Consolidation Adjustments",
    is_parent=False,
    source="native",
    entity_role="consolidation",
    parent_entity_id=parent.id,
    created_by="u",
  )
  s.add(adjustments)
  s.flush()
  return s, parent, adjustments


def _entry(s, entity_id: str, on: date, status: str, event_id: str | None = None):
  s.add(
    Entry(
      entity_id=entity_id,
      status=status,
      posting_date=on,
      triggered_by_event_id=event_id,
      created_by="u",
    )
  )
  s.flush()


def _event(s, entity_id: str, status: str) -> str:
  event = Event(
    entity_id=entity_id,
    event_type="consolidation",
    event_category="adjustment",
    occurred_at=datetime(2026, 7, 31),
    status=status,
    source="native",
    created_by="u",
  )
  s.add(event)
  s.flush()
  return event.id


def _closed_through(s, entity_id: str, period: str) -> None:
  s.add(
    FiscalCalendar(
      graph_id="kg_group",
      entity_id=entity_id,
      fiscal_year_start_month=1,
      closed_through_period=period,
    )
  )
  s.flush()


def _drafts_named(notices: list[str]) -> list[str]:
  return [n for n in notices if "consolidating" in n]


class TestConsolidationNoticesDb:
  def test_draft_consolidating_entries_are_named(self, group):
    s, parent, adjustments = group
    _entry(s, adjustments.id, date(2026, 7, 31), "draft")
    _entry(s, adjustments.id, date(2026, 7, 31), "draft")
    _entry(s, adjustments.id, date(2026, 7, 31), "posted")
    # A company's own draft is not a consolidating entry.
    _entry(s, parent.id, date(2026, 7, 31), "draft")

    notices = consolidation_notices(
      s, JULY[0], JULY[1], consolidated=True, today=date(2026, 12, 8)
    )

    [named] = _drafts_named(notices)
    assert "2 consolidating entries" in named

  def test_a_retracted_events_leftover_drafts_are_not_named(self, group):
    """The close does not post what a voided or superseded event left
    behind, so it is no consolidating entry waiting to post."""
    s, _, adjustments = group
    for status in ("voided", "superseded"):
      _entry(
        s, adjustments.id, date(2026, 7, 31), "draft", _event(s, adjustments.id, status)
      )
    _entry(
      s,
      adjustments.id,
      date(2026, 7, 31),
      "draft",
      _event(s, adjustments.id, "captured"),
    )

    notices = consolidation_notices(
      s, JULY[0], JULY[1], consolidated=True, today=date(2026, 12, 8)
    )

    [named] = _drafts_named(notices)
    assert named.startswith("1 consolidating entry is a draft")

  def test_drafts_outside_the_window_are_not(self, group):
    s, _, adjustments = group
    _entry(s, adjustments.id, date(2026, 8, 31), "draft")

    assert not _drafts_named(
      consolidation_notices(
        s, JULY[0], JULY[1], consolidated=True, today=date(2026, 12, 8)
      )
    )

  def test_a_combined_read_does_not_hold_the_adjustments(self, group):
    s, _, adjustments = group
    _entry(s, adjustments.id, date(2026, 7, 31), "draft")

    assert not _drafts_named(
      consolidation_notices(
        s, JULY[0], JULY[1], consolidated=False, today=date(2026, 12, 8)
      )
    )

  def test_a_month_in_progress_is_provisional(self, group):
    s, _, _ = group

    notices = consolidation_notices(
      s, JULY[0], JULY[1], consolidated=True, today=date(2026, 7, 20)
    )

    assert len(notices) == 1
    assert "provisional" in notices[0]

  def test_a_month_that_has_ended_but_is_not_closed_says_so(self, group):
    s, _, adjustments = group
    _closed_through(s, adjustments.id, "2026-06")

    [notice] = consolidation_notices(
      s, JULY[0], JULY[1], consolidated=True, today=date(2026, 12, 8)
    )

    assert "not closed" in notice and "in progress" not in notice
    assert "2026-06" in notice

  def test_a_closed_window_says_nothing(self, group):
    s, _, adjustments = group
    _closed_through(s, adjustments.id, "2026-07")

    assert (
      consolidation_notices(
        s, JULY[0], JULY[1], consolidated=True, today=date(2026, 12, 8)
      )
      == []
    )

  def test_a_window_not_yet_begun_is_not_called_in_progress(self, group):
    s, _, _ = group

    [notice] = consolidation_notices(
      s, JULY[0], JULY[1], consolidated=True, today=date(2026, 6, 15)
    )

    assert "not begun" in notice and "in progress" not in notice
