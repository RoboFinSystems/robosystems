"""Rolling close state for the fiscal calendar, one calendar per entity.

Owns the `closed_through_period` / `close_target_period` pointers, the
closeable gate, and the `fiscal_calendar_events` audit trail. Every call
takes the entity whose close it is about and defaults to the group parent.
Operates within the caller's extensions-DB transaction; close orchestration
lives in the close-period operation.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from typing import TYPE_CHECKING

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from robosystems.db.integrity import violates
from robosystems.logger import logger
from robosystems.models.extensions.roboledger.event import Event
from robosystems.models.extensions.roboledger.fiscal_calendar import (
  FiscalCalendar,
  FiscalCalendarEvent,
)
from robosystems.models.extensions.roboledger.fiscal_period import FiscalPeriod
from robosystems.operations.roboledger.entity_scope import (
  ensure_entity_id,
  find_entity_id,
)
from robosystems.operations.roboledger.entry_status import SUPERSEDED_ENTRY_STATUS

from .periods import (
  current_month_period,
  last_completed_period,
  next_period,
  parse_period,
  period_date_range,
  previous_period,
)

if TYPE_CHECKING:
  from robosystems.models.api.extensions.reconciliations import ReconciliationRow


@dataclass
class PendingObligationDetail:
  """One schedule-derived obligation blocking close, named for the caller."""

  event_id: str
  schedule_id: str | None
  schedule_name: str | None
  period: str  # YYYY-MM


@dataclass
class CloseableGateResult:
  """Outcome of the closeable gate for one period.

  `blockers` holds the reason codes below. The detail fields default to
  None / 0 / [] when their blocker isn't active.
  """

  is_closeable: bool
  blockers: list[str] = field(default_factory=list)

  pending_obligation_count: int = 0
  pending_obligation_sample: list[PendingObligationDetail] = field(default_factory=list)
  earliest_pending_period: str | None = None

  # None when not stale, or when the connection has never synced.
  sync_stale_days: int | None = None

  # Stranded and reconciling details populate even when their blocker is
  # bypassed, so the close audit trail records what was knowingly closed over.
  stranded_obligation_count: int = 0
  stranded_obligation_sample: list[PendingObligationDetail] = field(
    default_factory=list
  )

  reconciling_item_count: int = 0
  reconciling_item_sample: list[str] = field(default_factory=list)

  unposted_source_event_count: int = 0
  unposted_source_event_sample: list[str] = field(default_factory=list)

  unreconciled_account_count: int = 0
  unreconciled_account_sample: list[str] = field(default_factory=list)

  # Accounts whose ledger balance at the period end differs from what their
  # schedules say it carries.
  schedule_mismatch_count: int = 0
  schedule_mismatch_sample: list[str] = field(default_factory=list)

  # Accounts with postings through the period that the chart's mapping does
  # not reach: their balances are in no statement.
  unmapped_account_count: int = 0
  unmapped_account_sample: list[str] = field(default_factory=list)

  # Bank lines a sync held out of an earlier, closed month.
  held_bank_line_count: int = 0
  held_bank_line_sample: list[str] = field(default_factory=list)

  # Payments that settle a bill or an invoice without posting to its account.
  settlement_off_account_count: int = 0
  settlement_off_account_sample: list[str] = field(default_factory=list)

  # The group close (the consolidation entity's): named items, populated
  # whenever their blocker would be, so an override is recorded with them.
  group_open_entities: list[str] = field(default_factory=list)
  group_pending_adjustments: list[str] = field(default_factory=list)
  group_unexplained: list[str] = field(default_factory=list)
  group_not_footing: list[str] = field(default_factory=list)
  is_group_close: bool = False

  SEQUENCE = "sequence_violation"
  PERIOD_INCOMPLETE = "period_incomplete"
  SYNC_STALE = "sync_stale"
  NO_CALENDAR = "calendar_not_initialized"
  ALREADY_CLOSED = "period_already_closed"
  PENDING_OBLIGATIONS = "pending_obligations"
  STRANDED_OBLIGATIONS = "stranded_obligations"
  RECONCILING_ITEMS = "reconciling_items"
  UNPOSTED_SOURCE_EVENTS = "unposted_source_events"
  UNRECONCILED_ACCOUNTS = "unreconciled_accounts"
  SCHEDULE_MISMATCHES = "schedule_mismatches"
  UNMAPPED_ACCOUNTS = "unmapped_accounts"
  HELD_BANK_LINES = "held_bank_lines"
  SETTLEMENTS_OFF_ACCOUNT = "settlements_off_account"
  ENTITY_OPEN = "entity_open"
  ADJUSTMENTS_UNPOSTED = "adjustments_unposted"
  RESIDUAL_UNEXPLAINED = "residual_unexplained"
  CONSOLIDATED_DOES_NOT_FOOT = "consolidated_does_not_foot"


# The group gate's detail fields, named in a refusal when non-empty.
GROUP_GATE_FIELDS = (
  "group_open_entities",
  "group_pending_adjustments",
  "group_unexplained",
  "group_not_footing",
)


def _schedule_mismatch_label(row: ReconciliationRow) -> str:
  """One account the schedules disagree with: the account, both balances,
  the difference and the schedules behind it."""
  account = row.account_name
  if row.account_code:
    account = f"{row.account_code} {account}"
  schedules = ", ".join(
    component.name for component in row.components if component.kind == "schedule"
  )
  return (
    f"{account}: ledger {row.ledger_balance:,.2f}, schedules "
    f"{row.independent_balance:,.2f}, difference {row.difference:,.2f}"
    + (f" ({schedules})" if schedules else "")
  )


def _is_consolidation_entity(session: Session, entity_id: str) -> bool:
  from robosystems.models.extensions import Entity

  entity = session.query(Entity).filter(Entity.id == entity_id).first()
  return entity is not None and entity.entity_role == "consolidation"


class FiscalCalendarError(ValueError):
  """Base class for fiscal calendar validation errors."""


class CalendarAlreadyInitializedError(FiscalCalendarError):
  """Raised when initialize() is called on a graph that already has a calendar."""


class InvalidCloseTargetError(FiscalCalendarError):
  """Raised when set_close_target() receives a value that fails validation."""


class CalendarStartLockedError(FiscalCalendarError):
  """The calendar's start cannot move once any of its months has closed."""


class CalendarStartBlockedError(FiscalCalendarError):
  """Moving the start later would drop months that still hold activity."""

  def __init__(
    self,
    first_open_period: str,
    entries: int,
    unposted: int,
    *,
    message: str | None = None,
  ) -> None:
    super().__init__(
      message
      or (
        f"Cannot start the calendar at {first_open_period}: the months before "
        f"it hold {entries} journal entries and {unposted} events not yet "
        "posted (bank lines, source transactions or schedule obligations). "
        "Re-date or delete the draft entries and void the events "
        "(update-event-block) first, or keep the calendar's start where it is. "
        "A schedule's obligations can instead go with the schedule: delete it, "
        "move the start, and create it again."
      )
    )
    self.entries = entries
    self.unposted = unposted


class CalendarOpeningBlockedError(CalendarStartBlockedError):
  """Setting up a calendar would leave drafts or unposted events before its
  first open month, where no close ever posts them."""

  def __init__(
    self, first_open_period: str, entries: int, unposted: int, earliest: date
  ) -> None:
    super().__init__(
      first_open_period,
      entries,
      unposted,
      message=(
        f"Cannot open the books at {first_open_period}: {entries} draft "
        f"entries and {unposted} events not yet posted are dated before it, "
        f"the earliest {earliest}, and no close would ever post them. Open the "
        f"books at {earliest:%Y-%m} or earlier (first_open_period, or "
        "closed_through before that month), or re-date or delete the drafts "
        "and void the events (update-event-block) first."
      ),
    )
    self.earliest = earliest


class AdvanceSequenceError(FiscalCalendarError):
  """Raised when advance_closed_through() receives a non-sequential period."""


def _scope(session: Session, entity_id: str | None) -> str:
  """The entity a calendar is being set up for: the one named, else the group
  parent, which a graph created without an entity gets here."""
  return entity_id or ensure_entity_id(session)


def _fence_months(
  session: Session, graph_id: str, earliest: str | None, before: str
) -> None:
  """Hold the exclusive period fence on each month from ``earliest`` up to,
  not including, ``before``, ascending as every writer fences."""
  from robosystems.operations.locking import acquire_exclusive_period_fence_xact

  month = earliest
  while month is not None and month < before:
    acquire_exclusive_period_fence_xact(
      session,
      graph_id,
      month,
      detail=(
        f"Period {month} is being written, closed or reopened by another "
        "process. Retry in a moment."
      ),
    )
    month = next_period(month)


# A bank line a calendar's opening retired: unlike a schedule's months
# (`before_calendar`), restored as the line it was if the start moves earlier.
FEED_BEFORE_CALENDAR = "feed_before_calendar"


def _unclassified_feed_lines(entity_id: str, start: date):
  """The entity's bank lines dated before ``start`` that nobody classified and
  that wrote no rows: history a calendar opening after them never posts. An
  internal transfer arrives with both legs known, so it is not among them."""
  from robosystems.models.extensions.roboledger.entry import Entry
  from robosystems.operations.event_block.python_handlers.bank_feed import (
    BANK_EVENT_TYPES,
    INTERNAL_TRANSFER,
  )

  posting_date = func.date(func.coalesce(Event.effective_at, Event.occurred_at))
  has_rows = select(Entry.id).where(Entry.triggered_by_event_id == Event.id).exists()
  return select(Event.id).where(
    Event.entity_id == entity_id,
    Event.event_type.in_(BANK_EVENT_TYPES),
    Event.event_type != INTERNAL_TRANSFER,
    Event.status == "captured",
    posting_date < start,
    ~has_rows,
  )


def _retire_feed_history(session: Session, entity_id: str, start: date) -> int:
  """Void the bank lines :func:`_unclassified_feed_lines` names, each marked
  ``feed_before_calendar``. Returns how many."""
  from robosystems.models.extensions.roboledger.entry import Entry
  from robosystems.operations.locking import ordered_lock_column

  lines = (
    session.query(Event)
    .filter(Event.id.in_(_unclassified_feed_lines(entity_id, start)))
    .order_by(ordered_lock_column())
    .populate_existing()
    .with_for_update()
    .all()
  )
  retired = 0
  for line in lines:
    # Re-read under the lock: a classify or commit that held the row first
    # has made it a person's line.
    if (
      line.status != "captured"
      or session.query(
        select(Entry.id).where(Entry.triggered_by_event_id == line.id).exists()
      ).scalar()
    ):
      continue
    line.status = "voided"
    line.metadata_ = {
      **dict(line.metadata_ or {}),
      "void_reason": FEED_BEFORE_CALENDAR,
    }
    retired += 1
  session.flush()
  return retired


def _restore_feed_history(session: Session, entity_id: str, since: date) -> int:
  """Give back the bank lines a calendar's opening retired, once its start
  moves earlier to ``since``: each returns to ``captured``. Returns how many."""
  from robosystems.operations.locking import ordered_lock_column

  posting_date = func.date(func.coalesce(Event.effective_at, Event.occurred_at))
  lines = (
    session.query(Event)
    .filter(
      Event.entity_id == entity_id,
      Event.status == "voided",
      Event.metadata_["void_reason"].astext == FEED_BEFORE_CALENDAR,
      posting_date >= since,
    )
    .order_by(ordered_lock_column())
    .with_for_update()
    .all()
  )
  for line in lines:
    metadata = dict(line.metadata_ or {})
    metadata.pop("void_reason", None)
    line.metadata_ = metadata
    line.status = "captured"
  session.flush()
  return len(lines)


def _activity_before(
  session: Session, entity_id: str, start: date, *, at_opening: bool = False
) -> tuple[int, int, date | None]:
  """Entries and events still to post dated before ``start`` in one entity's
  books, and the earliest such date: what a calendar starting there would
  strand, since no close ever posts a row dated before its first month.

  Events still to post are ``pending``, ``captured`` and ``classified``.
  ``at_opening`` is the count made when the calendar is first set up, where
  three things differ from moving an existing start: posted entries before
  it are the books' history, not activity; a schedule's obligations still to
  post, and the drafts a sweep wrote for them, are retired as history
  (`retire_schedule_history`); and a synced ledger's mirror lines post on
  that ledger's next sync, never through a close.
  """
  from robosystems.models.extensions.roboledger.entry import Entry
  from robosystems.operations.roboledger.commands.connections import (
    SEVERABLE_SOURCES,
  )
  from robosystems.operations.roboledger.commands.schedules import (
    drafts_written_for,
    retirable_obligations,
  )

  # The opening entry sits on the eve of the first month by design and moves
  # with the start, so it strands nothing.
  entry_filters = [
    Entry.entity_id == entity_id,
    Entry.posting_date < start,
    Entry.type != "opening",
    Entry.status != SUPERSEDED_ENTRY_STATUS,
  ]
  if at_opening:
    entry_filters.append(Entry.status == "draft")
    # The same drafts `retire_schedule_history` deletes, and no others.
    entry_filters.append(
      Entry.id.notin_(drafts_written_for(retirable_obligations(entity_id, start)))
    )
  entries, earliest_entry = (
    session.query(func.count(Entry.id), func.min(Entry.posting_date))
    .filter(*entry_filters)
    .one()
  )

  posting_date = func.date(func.coalesce(Event.effective_at, Event.occurred_at))
  event_filters = [
    Event.entity_id == entity_id,
    Event.status.in_(("pending", "captured", "classified")),
    posting_date < start,
  ]
  if at_opening:
    event_filters.append(
      ~(
        (Event.event_type == "schedule_entry_due")
        & Event.status.in_(("pending", "classified"))
      )
    )
    event_filters.append(
      func.coalesce(Event.source, "").notin_(tuple(SEVERABLE_SOURCES))
    )
    # Bank lines nobody has classified are retired as history
    # (`_retire_feed_history`); a classified one is a person's choice.
    event_filters.append(Event.id.notin_(_unclassified_feed_lines(entity_id, start)))
  unposted, earliest_event = (
    session.query(func.count(Event.id), func.min(posting_date))
    .filter(*event_filters)
    .one()
  )

  dates = [d for d in (earliest_entry, earliest_event) if d is not None]
  return int(entries or 0), int(unposted or 0), min(dates) if dates else None


# The last sync is stored in UTC and the bank posts on its own day: the
# period's last day has ended everywhere a US bank posts by noon UTC after it.
SYNC_DAY_END_MARGIN = timedelta(hours=12)


def _synced_after_day_end(last_sync_at: datetime | date, period_end: date) -> bool:
  if not isinstance(last_sync_at, datetime):
    return last_sync_at > period_end
  synced = last_sync_at if last_sync_at.tzinfo else last_sync_at.replace(tzinfo=UTC)
  day_after = datetime.combine(period_end + timedelta(days=1), time(0), tzinfo=UTC)
  return synced >= day_after + SYNC_DAY_END_MARGIN


class FiscalCalendarService:
  """Fiscal calendar state for one entity of a graph. Sessions arrive
  tenant-scoped."""

  def get(
    self, session: Session, graph_id: str, *, entity_id: str | None = None
  ) -> FiscalCalendar | None:
    """The entity's calendar; None before it is initialized, or on a graph
    with no entity yet."""
    entity_id = entity_id or find_entity_id(session)
    if entity_id is None:
      return None
    return (
      session.query(FiscalCalendar)
      .filter(
        FiscalCalendar.graph_id == graph_id,
        FiscalCalendar.entity_id == entity_id,
      )
      .one_or_none()
    )

  def require(
    self, session: Session, graph_id: str, *, entity_id: str | None = None
  ) -> FiscalCalendar:
    calendar = self.get(session, graph_id, entity_id=entity_id)
    if calendar is None:
      raise FiscalCalendarError(
        f"Fiscal calendar not initialized for graph {graph_id}. "
        "Call POST /extensions/roboledger/{graph_id}/operations/initialize first."
      )
    return calendar

  def require_locked(
    self, session: Session, graph_id: str, *, entity_id: str | None = None
  ) -> FiscalCalendar:
    """`require`, with the calendar row locked for the write that follows.

    Serializes the pointer writers (set-close-target, close's advance,
    reopen's retreat); set-close-target holds no period fence, so without
    this it races a close's auto-advance. Lock order: FiscalPeriod row
    first, then this. The wait is bounded because callers are request-facing.
    """
    from robosystems.operations.locking import bounded_lock_wait

    # No entity means no calendar: the query below finds none and says so.
    entity_id = entity_id or find_entity_id(session)
    session.flush()
    with bounded_lock_wait(
      session,
      f"The fiscal calendar for graph {graph_id} is being written by another "
      "process. Retry in a moment.",
    ):
      calendar = (
        session.query(FiscalCalendar)
        .filter(
          FiscalCalendar.graph_id == graph_id,
          FiscalCalendar.entity_id == entity_id,
        )
        .populate_existing()
        .with_for_update()
        .one_or_none()
      )
    if calendar is None:
      raise FiscalCalendarError(
        f"Fiscal calendar not initialized for graph {graph_id}. "
        "Call POST /extensions/roboledger/{graph_id}/operations/initialize first."
      )
    return calendar

  def get_or_create(
    self,
    session: Session,
    graph_id: str,
    *,
    fiscal_year_start_month: int = 1,
    created_by: str | None = None,
    entity_id: str | None = None,
  ) -> FiscalCalendar:
    """Idempotent. Leaves both pointers unset; `initialize` does full setup.

    Raises `FiscalCalendarError` when a sibling entity's calendar already
    sets a different fiscal year start: the cadence is the graph's.
    """
    entity_id = _scope(session, entity_id)
    calendar = self.get(session, graph_id, entity_id=entity_id)
    if calendar is not None:
      return calendar

    self._assert_group_cadence(session, graph_id, entity_id, fiscal_year_start_month)
    calendar = FiscalCalendar(
      graph_id=graph_id,
      entity_id=entity_id,
      fiscal_year_start_month=fiscal_year_start_month,
      created_by=created_by,
      updated_by=created_by,
    )
    session.add(calendar)
    try:
      session.flush()
    except IntegrityError as exc:
      # Two initializations raced past the `get` above.
      if not violates(exc, "uq_fiscal_calendar_graph_entity"):
        raise
      raise CalendarAlreadyInitializedError(
        f"Fiscal calendar for graph {graph_id} was initialized concurrently."
      ) from exc
    logger.info(
      f"Created fiscal calendar for graph {graph_id} entity {entity_id} "
      f"(fiscal_year_start_month={fiscal_year_start_month})"
    )
    return calendar

  @staticmethod
  def group_fiscal_year_start_month(session: Session, graph_id: str) -> int | None:
    """The month every calendar on the graph starts its fiscal year in, or
    ``None`` before the first calendar exists."""
    month = (
      session.query(FiscalCalendar.fiscal_year_start_month)
      .filter(FiscalCalendar.graph_id == graph_id)
      .limit(1)
      .scalar()
    )
    return int(month) if month is not None else None

  @staticmethod
  def _assert_group_cadence(
    session: Session, graph_id: str, entity_id: str, fiscal_year_start_month: int
  ) -> None:
    """One fiscal year cadence per graph: an entity's calendar matches its
    siblings'."""
    sibling = (
      session.query(FiscalCalendar)
      .filter(
        FiscalCalendar.graph_id == graph_id,
        FiscalCalendar.entity_id != entity_id,
      )
      .first()
    )
    if sibling is None:
      return
    group_month = int(sibling.fiscal_year_start_month)
    if group_month != fiscal_year_start_month:
      raise FiscalCalendarError(
        f"This graph's fiscal year starts in month {group_month}; every "
        f"entity in it shares that cadence (got {fiscal_year_start_month})."
      )

  def initialize(
    self,
    session: Session,
    graph_id: str,
    *,
    closed_through: str | None = None,
    fiscal_year_start_month: int = 1,
    actor_id: str | None = None,
    actor_type: str = "user",
    note: str | None = None,
    entity_id: str | None = None,
  ) -> FiscalCalendar:
    """One-time initialization of an entity's calendar.

    `closed_through=None` means a fresh business that has never closed; the
    target is then left for the caller to set. Otherwise the target becomes
    the month after `closed_through`, which must be a completed month.

    Raises `CalendarAlreadyInitializedError` if already initialized,
    `InvalidCloseTargetError` if `closed_through` is malformed or future, and
    `FiscalCalendarError` if the fiscal year start differs from a sibling's.
    """
    entity_id = _scope(session, entity_id)
    existing = self.get(session, graph_id, entity_id=entity_id)
    if existing is not None and existing.initialized_at is not None:
      raise CalendarAlreadyInitializedError(
        f"Fiscal calendar for graph {graph_id} is already initialized "
        f"(initialized_at={existing.initialized_at.isoformat()})."
      )

    if closed_through is not None:
      try:
        parse_period(closed_through)
      except ValueError as e:
        raise InvalidCloseTargetError(str(e)) from e
      last_valid = last_completed_period()
      if closed_through > last_valid:
        raise InvalidCloseTargetError(
          f"closed_through={closed_through!r} is in the future. "
          f"Maximum allowed: {last_valid} (last completed calendar month)."
        )

    calendar = existing or self.get_or_create(
      session,
      graph_id,
      fiscal_year_start_month=fiscal_year_start_month,
      created_by=actor_id,
      entity_id=entity_id,
    )
    if existing is not None:
      self._assert_group_cadence(session, graph_id, entity_id, fiscal_year_start_month)
    calendar.fiscal_year_start_month = fiscal_year_start_month
    calendar.closed_through_period = closed_through
    calendar.close_target_period = (
      next_period(closed_through) if closed_through else None
    )
    calendar.initialized_at = datetime.now(UTC)
    calendar.updated_by = actor_id
    session.flush()

    self.record_event(
      session,
      calendar,
      event_type="initialized",
      to_value=closed_through,
      actor_id=actor_id,
      actor_type=actor_type,
      note=note,
    )
    logger.info(
      f"Initialized fiscal calendar for graph {graph_id} entity {entity_id} "
      f"closed_through={closed_through} target={calendar.close_target_period}"
    )
    return calendar

  def open_books_at(
    self,
    session: Session,
    graph_id: str,
    first_open_period: str,
    *,
    entity_id: str | None = None,
  ) -> int:
    """Hold a calendar being set up to the rule `change_start` keeps: nothing
    still to post may be dated before its first open month.

    Refuses with `CalendarOpeningBlockedError` when drafts or events still to
    post are dated before ``first_open_period`` (the month after
    ``closed_through``, or the first month of a fresh calendar). Otherwise
    retires the entity's schedule months before it as history, the way the
    generator treats months on or before ``closed_through``, and the bank
    lines before it nobody classified, and returns the number of schedule
    obligations it retired (bank lines are not counted). Runs in the setup's
    transaction, before it commits.
    """
    from robosystems.operations.locking import bounded_lock_wait
    from robosystems.operations.roboledger.commands.schedules import (
      retire_schedule_history,
    )
    from robosystems.operations.roboledger.schedules.service import (
      BEFORE_CALENDAR,
    )

    entity_id = _scope(session, entity_id)
    start, _ = period_date_range(first_open_period)
    entries, unposted, earliest = _activity_before(
      session, entity_id, start, at_opening=True
    )
    if earliest is not None:
      raise CalendarOpeningBlockedError(first_open_period, entries, unposted, earliest)
    calendar = self.get(session, graph_id, entity_id=entity_id)
    # Months a closed_through covers are booked; the rest of what precedes
    # the first open month is only outside the calendar, until it moves.
    booked = calendar is not None and calendar.closed_through_period
    with bounded_lock_wait(
      session,
      "A schedule's obligations or the bank feed's lines are being written by "
      "another process. Retry in a moment.",
    ):
      _retire_feed_history(session, entity_id, start)
      return retire_schedule_history(
        session,
        entity_id,
        before=start,
        void_reason="historical" if booked else BEFORE_CALENDAR,
      )

  def change_start(
    self,
    session: Session,
    graph_id: str,
    first_open_period: str,
    *,
    actor_id: str | None = None,
    actor_type: str = "user",
    note: str | None = None,
    entity_id: str | None = None,
  ) -> tuple[FiscalCalendar, int, int]:
    """Move the entity's first period, allowed only before its first close.

    Earlier seeds open months back to `first_open_period`. Later removes the
    leading months, which must hold no entries (drafts included) and no event
    still to post (a pending schedule obligation included), or they would be
    stranded outside the calendar.
    Returns the calendar and the counts of period rows created and removed.

    Raises `CalendarStartLockedError` once any month has closed or is
    closing, `CalendarStartBlockedError` when moving later would drop
    activity, and `InvalidCloseTargetError` for a malformed or future month.
    """
    try:
      parse_period(first_open_period)
    except ValueError as e:
      raise InvalidCloseTargetError(str(e)) from e
    current = current_month_period()
    if first_open_period > current:
      raise InvalidCloseTargetError(
        f"first_open_period={first_open_period!r} is in the future. "
        f"Maximum allowed: {current} (the current month)."
      )

    entity_id = _scope(session, entity_id)
    periods = session.query(FiscalPeriod).filter(
      FiscalPeriod.graph_id == graph_id, FiscalPeriod.entity_id == entity_id
    )
    # A later start removes months. The fence comes first, as for every
    # writer and close: a draft already past the guards into one of them
    # commits before the count below, and a later one waits and re-reads the
    # new start.
    seen_earliest = periods.with_entities(func.min(FiscalPeriod.name)).scalar()
    _fence_months(session, graph_id, seen_earliest, first_open_period)
    # An earlier start seeds months before the earliest, which is the month a
    # first close closes: fenced too, the move waits for a close in flight
    # and then sees it closed.
    if seen_earliest is not None and first_open_period < seen_earliest:
      _fence_months(session, graph_id, seen_earliest, next_period(seen_earliest))
    calendar = self.require_locked(session, graph_id, entity_id=entity_id)
    if (
      calendar.closed_through_period
      or periods.filter(FiscalPeriod.status != "open").first() is not None
    ):
      raise CalendarStartLockedError(
        "The calendar's start can only change before its first close; months "
        "of this calendar have closed. Reopen and backfill-plan-history cover "
        "history behind the close boundary."
      )

    earliest = periods.with_entities(func.min(FiscalPeriod.name)).scalar()
    if earliest == first_open_period:
      return calendar, 0, 0
    # Re-fenced from the locked read: a no-op unless another move changed the
    # earliest month in between.
    if (
      earliest is not None
      and earliest != seen_earliest
      and first_open_period < earliest
    ):
      _fence_months(session, graph_id, earliest, next_period(earliest))

    created = removed = restored = 0
    if earliest is None or first_open_period < earliest:
      created = self.ensure_fiscal_periods(
        session,
        graph_id,
        start_period=first_open_period,
        end_period=current,
        entity_id=entity_id,
      )
      # The schedule months the old start retired are inside the calendar now.
      from robosystems.operations.locking import bounded_lock_wait
      from robosystems.operations.roboledger.commands.schedules import (
        restore_schedule_history,
      )

      with bounded_lock_wait(
        session,
        "A schedule's obligations or the bank feed's lines are being written by "
        "another process. Retry in a moment.",
      ):
        since = period_date_range(first_open_period)[0]
        restored = restore_schedule_history(session, entity_id, since=since)
        _restore_feed_history(session, entity_id, since)
    else:
      # Re-fenced from the locked read: a no-op unless the start moved
      # earlier in between.
      _fence_months(session, graph_id, earliest, first_open_period)
      start, _ = period_date_range(first_open_period)
      entries, unposted, _ = _activity_before(session, entity_id, start)
      if entries or unposted:
        raise CalendarStartBlockedError(first_open_period, entries, unposted)
      removed = periods.filter(FiscalPeriod.name < first_open_period).delete(
        synchronize_session=False
      )
      if (
        calendar.close_target_period
        and calendar.close_target_period < first_open_period
      ):
        calendar.close_target_period = None

    calendar.updated_by = actor_id
    session.flush()
    # Local: the commands import this package, through journal_entries.
    from robosystems.operations.roboledger.commands.opening_balances import (
      move_opening_entry,
    )

    move_opening_entry(session, entity_id, actor_id or "system")
    self.record_event(
      session,
      calendar,
      event_type="start_changed",
      from_value=earliest,
      to_value=first_open_period,
      actor_id=actor_id,
      actor_type=actor_type,
      note=note,
    )
    logger.info(
      f"Moved fiscal calendar start for graph {graph_id} entity {entity_id} "
      f"from {earliest} to {first_open_period} "
      f"({created} periods created, {removed} removed, "
      f"{restored} schedule obligations restored)"
    )
    return calendar, created, removed

  def set_close_target(
    self,
    session: Session,
    graph_id: str,
    period: str,
    *,
    actor_id: str | None = None,
    actor_type: str = "user",
    note: str | None = None,
    entity_id: str | None = None,
  ) -> FiscalCalendar:
    """Set the close target: a completed month at or after `closed_through`.

    Moving it before `closed_through` is the reopen flow's job. Setting the
    current value still records a `target_changed` event.

    Raises ``InvalidCloseTargetError`` on validation failure, and
    ``FiscalCalendarError`` if the calendar has not been initialized.
    """
    try:
      parse_period(period)
    except ValueError as e:
      raise InvalidCloseTargetError(str(e)) from e

    calendar = self.require_locked(session, graph_id, entity_id=entity_id)

    last_valid = last_completed_period()
    if period > last_valid:
      raise InvalidCloseTargetError(
        f"close_target={period!r} is in the future. "
        f"Maximum allowed: {last_valid} (last completed calendar month)."
      )

    if calendar.closed_through_period and period < calendar.closed_through_period:
      raise InvalidCloseTargetError(
        f"close_target={period!r} is before closed_through="
        f"{calendar.closed_through_period!r}. "
        "Use POST /periods/{period}/reopen to undo a prior close."
      )

    previous_value = calendar.close_target_period
    calendar.close_target_period = period
    calendar.updated_by = actor_id
    session.flush()

    self.record_event(
      session,
      calendar,
      event_type="target_changed",
      from_value=previous_value,
      to_value=period,
      actor_id=actor_id,
      actor_type=actor_type,
      note=note,
    )
    logger.info(f"Fiscal calendar {graph_id} close_target {previous_value} → {period}")
    return calendar

  def _earliest_open_period(
    self, session: Session, graph_id: str, entity_id: str
  ) -> str | None:
    """The entity's earliest non-closed FiscalPeriod name (YYYY-MM), or None
    if none exist.

    The first close must be this period: closing a later one first would move
    `closed_through` past the earlier months and strand them for good.
    """
    row = (
      session.query(FiscalPeriod.name)
      .filter(
        FiscalPeriod.graph_id == graph_id,
        FiscalPeriod.entity_id == entity_id,
      )
      .filter(FiscalPeriod.status != "closed")
      .order_by(FiscalPeriod.start_date.asc())
      .first()
    )
    return row[0] if row else None

  def is_latest_sequential_close(
    self,
    session: Session,
    graph_id: str,
    calendar: FiscalCalendar,
    period: str,
  ) -> bool:
    """Whether closing `period` should advance `closed_through`.

    False routes a reopened period to `record_reclose` instead.
    """
    if calendar is None:
      return False
    if calendar.closed_through_period is not None:
      return next_period(calendar.closed_through_period) == period
    return (
      self._earliest_open_period(session, graph_id, str(calendar.entity_id)) == period
    )

  def advance_closed_through(
    self,
    session: Session,
    graph_id: str,
    period: str,
    *,
    actor_id: str | None = None,
    actor_type: str = "user",
    note: str | None = None,
    entity_id: str | None = None,
  ) -> FiscalCalendar:
    """Advance `closed_through_period` to `period` after a close.

    `period` must be `closed_through + 1`, or the earliest open FiscalPeriod
    when `closed_through` is None. Reaching the target auto-advances it to
    the next month (a `target_advanced_auto` event).

    Raises ``AdvanceSequenceError`` if `period` is out of sequence.
    """
    calendar = self.require_locked(session, graph_id, entity_id=entity_id)

    if calendar.closed_through_period:
      expected: str | None = next_period(calendar.closed_through_period)
    else:
      expected = (
        self._earliest_open_period(session, graph_id, str(calendar.entity_id)) or period
      )

    if period != expected:
      raise AdvanceSequenceError(
        f"Cannot advance closed_through from "
        f"{calendar.closed_through_period!r} to {period!r}. "
        f"Next period must be {expected!r}."
      )

    previous_closed_through = calendar.closed_through_period
    calendar.closed_through_period = period
    calendar.last_close_at = datetime.now(UTC)
    calendar.updated_by = actor_id
    session.flush()

    self.record_event(
      session,
      calendar,
      event_type="period_closed",
      period=period,
      from_value=previous_closed_through,
      to_value=period,
      actor_id=actor_id,
      actor_type=actor_type,
      note=note,
    )

    if (
      calendar.close_target_period is not None
      and period >= calendar.close_target_period
    ):
      previous_target = calendar.close_target_period
      new_target = next_period(period)
      calendar.close_target_period = new_target
      session.flush()
      self.record_event(
        session,
        calendar,
        event_type="target_advanced_auto",
        from_value=previous_target,
        to_value=new_target,
        actor_id=actor_id,
        actor_type="system",
        note="Auto-advanced after close_target reached",
      )
      logger.info(
        f"Fiscal calendar {graph_id} close_target auto-advanced "
        f"{previous_target} → {new_target}"
      )

    logger.info(
      f"Fiscal calendar {graph_id} closed_through {previous_closed_through} → {period}"
    )
    return calendar

  def record_reclose(
    self,
    session: Session,
    graph_id: str,
    period: str,
    *,
    actor_id: str | None = None,
    actor_type: str = "user",
    note: str | None = None,
    entity_id: str | None = None,
  ) -> FiscalCalendar:
    """Re-close a reopened period without moving `closed_through_period`.

    A reopen of a non-latest period never retreated the pointer, so its
    re-close must not advance it.
    """
    calendar = self.require_locked(session, graph_id, entity_id=entity_id)
    calendar.last_close_at = datetime.now(UTC)
    calendar.updated_by = actor_id
    session.flush()

    self.record_event(
      session,
      calendar,
      event_type="period_closed",
      period=period,
      from_value=calendar.closed_through_period,
      to_value=calendar.closed_through_period,
      actor_id=actor_id,
      actor_type=actor_type,
      note=note or "Re-close of previously reopened period",
    )
    logger.info(
      f"Fiscal calendar {graph_id} re-closed {period} "
      f"(closed_through unchanged at {calendar.closed_through_period})"
    )
    return calendar

  def retreat_closed_through(
    self,
    session: Session,
    graph_id: str,
    reopened_period: str,
    *,
    reason: str,
    actor_id: str | None = None,
    actor_type: str = "user",
    note: str | None = None,
    entity_id: str | None = None,
  ) -> FiscalCalendar:
    """Retreat `closed_through_period` by one if `reopened_period` is it.

    Otherwise only the event is recorded: the public reopen refuses any
    other period, and the backfill restamp reopens an interior month and
    recloses forward within one transaction. `close_target_period` is left
    alone.
    """
    if not reason:
      raise FiscalCalendarError("reopen requires a non-empty reason")

    calendar = self.require_locked(session, graph_id, entity_id=entity_id)
    previous_closed_through = calendar.closed_through_period

    if calendar.closed_through_period == reopened_period:
      calendar.closed_through_period = previous_period(reopened_period)
      calendar.updated_by = actor_id
      session.flush()

    self.record_event(
      session,
      calendar,
      event_type="period_reopened",
      period=reopened_period,
      from_value=previous_closed_through,
      to_value=calendar.closed_through_period,
      actor_id=actor_id,
      actor_type=actor_type,
      reason=reason,
      note=note,
    )
    logger.info(
      f"Fiscal calendar {graph_id} reopened {reopened_period} "
      f"(closed_through {previous_closed_through} → {calendar.closed_through_period})"
    )
    return calendar

  def closeable_gate(
    self,
    session: Session,
    graph_id: str,
    period: str,
    *,
    today: date | None = None,
    has_sync_connection: bool = False,
    last_sync_at: datetime | None = None,
    allow_stale_sync: bool = False,
    allow_stranded_obligations: bool = False,
    allow_reconciling_items: bool = False,
    allow_unposted_source_events: bool = False,
    allow_unreconciled_accounts: bool = False,
    allow_unexplained_residuals: bool = False,
    allow_held_bank_lines: bool = False,
    entity_id: str | None = None,
    allow_schedule_mismatches: bool = False,
  ) -> CloseableGateResult:
    """Check whether `period` can be closed now in one entity's books.
    Read-only; every blocker is returned, not just the first, and each counts
    that entity's rows only.

    Gates: sequence; period complete; sync current; no pending obligations;
    no stranded obligations (bypass: `allow_stranded_obligations`); no
    unresolved reconciling items (bypass: `allow_reconciling_items`); no
    source event dated in the period left uncommitted (bypass:
    `allow_unposted_source_events`); every reconciliation the close waits on
    is reconciled for the period (bypass: `allow_unreconciled_accounts`);
    every account a schedule carries a balance on holds, to the cent, what
    its schedules say at the period end (bypass: `allow_schedule_mismatches`,
    or `allow_unreconciled_accounts` with the other reconciliation gates);
    every account posted to through the period mapped to a concept (no
    bypass: an unmapped account's balances are in no statement, so the
    month cannot be stated until it is mapped); on a forward close, no bank
    line a sync held out of an earlier closed month left undecided (bypass:
    `allow_held_bank_lines`); no payment settling a bill or an invoice
    without posting to its account (no bypass: clear the settlement).
    On the consolidation entity the close is the group's: every entity the
    month consolidates closed; its consolidating entries posted or drafted;
    no residual or intercompany disagreement left (bypass:
    `allow_unexplained_residuals`); the consolidated statements passing.

    `has_sync_connection` and `last_sync_at` come from the platform DB and
    are distinct: no connection passes the sync gate, but a connection that
    has never synced (`last_sync_at=None`) blocks.
    """
    today = today or date.today()
    blockers: list[str] = []

    calendar = self.get(session, graph_id, entity_id=entity_id)
    if calendar is None:
      return CloseableGateResult(
        is_closeable=False,
        blockers=[CloseableGateResult.NO_CALENDAR],
      )
    entity_id = str(calendar.entity_id)

    # A reopened period ('closing') can sit anywhere in the closed range;
    # re-closing it fills a gap, so the sequence gates don't apply.
    fp_row = (
      session.query(FiscalPeriod)
      .filter(
        FiscalPeriod.graph_id == graph_id,
        FiscalPeriod.entity_id == entity_id,
        FiscalPeriod.name == period,
      )
      .first()
    )
    is_reclose = fp_row is not None and fp_row.status == "closing"

    if not is_reclose:
      if calendar.closed_through_period:
        expected: str | None = next_period(calendar.closed_through_period)
      else:
        expected = self._earliest_open_period(session, graph_id, entity_id)
      if expected is not None and period != expected:
        blockers.append(CloseableGateResult.SEQUENCE)

    if (
      not is_reclose
      and calendar.closed_through_period is not None
      and period <= calendar.closed_through_period
    ):
      blockers.append(CloseableGateResult.ALREADY_CLOSED)

    # Not closeable until the day after month end: transactions can still
    # post during the last day.
    period_start, period_end = period_date_range(period)
    if period_end >= today:
      blockers.append(CloseableGateResult.PERIOD_INCOMPLETE)

    # For the same reason a sync is current only once it ran after the
    # period's last day: one made that day has not seen the rest of it.
    sync_stale_days: int | None = None
    if not allow_stale_sync and has_sync_connection:
      if last_sync_at is None:
        blockers.append(CloseableGateResult.SYNC_STALE)
      else:
        last_sync_date = (
          last_sync_at.date() if hasattr(last_sync_at, "date") else last_sync_at
        )
        if last_sync_date <= period_end or not _synced_after_day_end(
          last_sync_at, period_end
        ):
          blockers.append(CloseableGateResult.SYNC_STALE)
          sync_stale_days = max(1, (period_end - last_sync_date).days)

    # Matured schedule obligations still pending: promote or void them.
    period_end_dt = datetime.combine(period_end, time(23, 59, 59), tzinfo=UTC)
    pending_count = (
      session.query(Event)
      .filter(
        Event.entity_id == entity_id,
        Event.event_type == "schedule_entry_due",
        Event.status == "pending",
        Event.occurred_at <= period_end_dt,
      )
      .count()
    )
    pending_sample: list[PendingObligationDetail] = []
    earliest_pending_period: str | None = None
    if pending_count > 0:
      blockers.append(CloseableGateResult.PENDING_OBLIGATIONS)
      pending_events = (
        session.query(Event)
        .filter(
          Event.entity_id == entity_id,
          Event.event_type == "schedule_entry_due",
          Event.status == "pending",
          Event.occurred_at <= period_end_dt,
        )
        .order_by(Event.occurred_at.asc())
        .limit(5)
        .all()
      )
      pending_sample = self._obligation_sample(session, pending_events)
      if pending_sample:
        earliest_pending_period = pending_sample[0].period

    # A promotion sweep that doesn't dispatch handlers leaves obligations
    # `classified` with no drafted entry: invisible to the pending count, and
    # an adjusting entry the close would silently omit.
    from robosystems.operations.event_block.promotion import (
      find_stranded_obligations,
    )

    stranded_events = find_stranded_obligations(
      session, as_of=period_end_dt, entity_id=entity_id
    )
    stranded_count = len(stranded_events)
    stranded_sample: list[PendingObligationDetail] = []
    if stranded_count > 0:
      if not allow_stranded_obligations:
        blockers.append(CloseableGateResult.STRANDED_OBLIGATIONS)
      stranded_sample = self._obligation_sample(session, stranded_events[:5])

    # Posted events whose source payload changed afterwards. Items dated
    # after this period don't affect it; earlier ones would land their
    # catch-up entry here.
    from robosystems.operations.roboledger.commands.reconciling_items import (
      find_unresolved_reconciling_items,
    )

    reconciling_rows = find_unresolved_reconciling_items(
      session, as_of=period_end, entity_id=entity_id
    )
    reconciling_count = len(reconciling_rows)
    reconciling_sample: list[str] = []
    if reconciling_count > 0:
      if not allow_reconciling_items:
        blockers.append(CloseableGateResult.RECONCILING_ITEMS)
      reconciling_sample = [
        str(external_id or event_id) for event_id, external_id in reconciling_rows[:5]
      ]

    # Events dated in the period that produced no ledger rows (a bank line
    # never committed, a QuickBooks bill whose auto-commit failed): once the
    # period closes, commit is fenced out of it, so they could never post. A
    # drafted entry (a manual journal entry) has rows, which close posts.
    # Obligations are counted above.
    from robosystems.models.extensions.roboledger.entry import Entry

    posting_date = func.date(func.coalesce(Event.effective_at, Event.occurred_at))
    has_rows = select(Entry.id).where(Entry.triggered_by_event_id == Event.id).exists()
    unposted_query = session.query(Event).filter(
      Event.entity_id == entity_id,
      Event.status.in_(("captured", "classified")),
      Event.event_type != "schedule_entry_due",
      posting_date >= period_start,
      posting_date <= period_end,
      ~has_rows,
    )
    unposted_count = unposted_query.count()
    unposted_sample: list[str] = []
    if unposted_count > 0:
      if not allow_unposted_source_events:
        blockers.append(CloseableGateResult.UNPOSTED_SOURCE_EVENTS)
      unposted_sample = [
        str(event.external_id or event.id)
        for event in unposted_query.order_by(posting_date.asc()).limit(5)
      ]

    # Reconciliations the close waits on. One not compared for this period
    # blocks too: nothing has checked it.
    from robosystems.operations.roboledger.reads.reconciliations import (
      unreconciled_for_close,
    )

    unreconciled = unreconciled_for_close(session, period, entity_id=entity_id)
    unreconciled_count = len(unreconciled)
    if unreconciled_count > 0 and not allow_unreconciled_accounts:
      blockers.append(CloseableGateResult.UNRECONCILED_ACCOUNTS)
    unreconciled_sample = [
      f"{rec.name}: "
      + (
        "awaiting review"
        if rec.review_required and rec.status == "reconciled"
        else "out of date, run refresh-reconciliations"
        if rec.status == "stale"
        else rec.status
      )
      for rec in unreconciled[:5]
    ]

    # Every account a schedule carries a balance on must hold what its
    # schedules say at the period end, whether or not anyone has set up a
    # reconciliation for it: a prepaid bought outside its schedule, or
    # depreciation booked twice, otherwise closes clean. Lifted by itself
    # with `allow_schedule_mismatches` (a balance that predates its
    # schedules is not a reason to close over the bank reconciliations),
    # and with the other reconciliation findings by
    # `allow_unreconciled_accounts`.
    from robosystems.operations.roboledger.reads.reconciliations import (
      schedule_mismatches_for_close,
    )

    schedule_mismatches = schedule_mismatches_for_close(
      session, period, entity_id=entity_id
    )
    if schedule_mismatches and not (
      allow_unreconciled_accounts or allow_schedule_mismatches
    ):
      blockers.append(CloseableGateResult.SCHEDULE_MISMATCHES)
    schedule_mismatch_sample = [
      _schedule_mismatch_label(row) for row in schedule_mismatches[:5]
    ]

    # Every account the month's statements read goes through its concept,
    # so an unmapped one with postings leaves its balances out of every
    # statement and every consolidating entry, silently. Nothing lifts this
    # gate: the account is mapped, through suggest-mapping and
    # create-mapping-association.
    from robosystems.operations.roboledger.reads.taxonomies import (
      unmapped_accounts_with_postings,
    )

    unmapped_accounts = unmapped_accounts_with_postings(
      session, entity_id, through=period_end
    )
    if unmapped_accounts:
      blockers.append(CloseableGateResult.UNMAPPED_ACCOUNTS)
    unmapped_sample = [
      f"{code} {name}" if code else name for code, name in unmapped_accounts[:5]
    ]

    # A reclose fills a month the held lines may belong to; the next forward
    # close is where they are decided.
    held_count, held_sample = 0, []
    if not is_reclose:
      from robosystems.operations.roboledger.fiscal_calendar.held_feed_lines import (
        undecided_held_lines,
      )

      held_count, held_sample = undecided_held_lines(session, entity_id)
      if held_count and not allow_held_bank_lines:
        blockers.append(CloseableGateResult.HELD_BANK_LINES)

    # A payment posted off the account of the bill or invoice it settles books
    # the amount twice while the document reads as paid. The save refuses it;
    # this finds what a save did not see. Nothing lifts this gate: clearing
    # the settlement always does, a closed month's payment included.
    from robosystems.operations.roboledger.reads.settlement_standing import (
      off_account_label,
      settlements_off_account_for_close,
    )

    off_account = settlements_off_account_for_close(
      session, entity_id, through=period_end
    )
    if off_account:
      blockers.append(CloseableGateResult.SETTLEMENTS_OFF_ACCOUNT)

    group = None
    already_closed = CloseableGateResult.ALREADY_CLOSED in blockers
    if not already_closed and _is_consolidation_entity(session, entity_id):
      from robosystems.operations.roboledger.reads.consolidation import (
        group_close_status,
      )

      group = group_close_status(session, graph_id, period)
      if group.open_entities:
        blockers.append(CloseableGateResult.ENTITY_OPEN)
      if group.pending_adjustments:
        blockers.append(CloseableGateResult.ADJUSTMENTS_UNPOSTED)
      if group.unexplained and not allow_unexplained_residuals:
        blockers.append(CloseableGateResult.RESIDUAL_UNEXPLAINED)
      if group.not_footing:
        blockers.append(CloseableGateResult.CONSOLIDATED_DOES_NOT_FOOT)

    return CloseableGateResult(
      is_closeable=not blockers,
      blockers=blockers,
      group_open_entities=group.open_entities if group else [],
      group_pending_adjustments=group.pending_adjustments if group else [],
      group_unexplained=group.unexplained if group else [],
      group_not_footing=group.not_footing if group else [],
      is_group_close=group is not None,
      pending_obligation_count=pending_count,
      pending_obligation_sample=pending_sample,
      earliest_pending_period=earliest_pending_period,
      sync_stale_days=sync_stale_days,
      stranded_obligation_count=stranded_count,
      stranded_obligation_sample=stranded_sample,
      reconciling_item_count=reconciling_count,
      reconciling_item_sample=reconciling_sample,
      unposted_source_event_count=unposted_count,
      unposted_source_event_sample=unposted_sample,
      unreconciled_account_count=unreconciled_count,
      unreconciled_account_sample=unreconciled_sample,
      schedule_mismatch_count=len(schedule_mismatches),
      schedule_mismatch_sample=schedule_mismatch_sample,
      unmapped_account_count=len(unmapped_accounts),
      unmapped_account_sample=unmapped_sample,
      held_bank_line_count=held_count,
      held_bank_line_sample=held_sample,
      settlement_off_account_count=len(off_account),
      settlement_off_account_sample=[off_account_label(o) for o in off_account[:5]],
    )

  @staticmethod
  def _obligation_sample(
    session: Session, events: list[Event]
  ) -> list[PendingObligationDetail]:
    from robosystems.models.extensions.roboledger import Structure

    schedule_ids = {
      evt.metadata_.get("schedule_id")
      for evt in events
      if evt.metadata_ and evt.metadata_.get("schedule_id")
    }
    schedule_names: dict[str, str] = {}
    if schedule_ids:
      for struct in (
        session.query(Structure).filter(Structure.id.in_(schedule_ids)).all()
      ):
        schedule_names[str(struct.id)] = str(struct.name)
    sample: list[PendingObligationDetail] = []
    for evt in events:
      meta = evt.metadata_ or {}
      sid = meta.get("schedule_id")
      period_end_iso = meta.get("period_end") or ""
      evt_period = period_end_iso[:7] if period_end_iso else ""
      sample.append(
        PendingObligationDetail(
          event_id=str(evt.id),
          schedule_id=str(sid) if sid else None,
          schedule_name=schedule_names.get(sid) if sid else None,
          period=evt_period,
        )
      )
    return sample

  def gap_periods(
    self,
    calendar: FiscalCalendar,
    *,
    session: Session | None = None,
    graph_id: str | None = None,
  ) -> int:
    """Number of periods still to close up to the target."""
    seq = self.catch_up_sequence(calendar, session=session, graph_id=graph_id)
    return len(seq)

  def catch_up_sequence(
    self,
    calendar: FiscalCalendar,
    *,
    session: Session | None = None,
    graph_id: str | None = None,
  ) -> list[str]:
    """Ordered periods to close up to the current target.

    With `closed_through` unset, the sequence starts at the earliest open
    FiscalPeriod; that lookup needs `session` and `graph_id`, and without
    them the result is just ``[close_target]``.
    """
    if calendar.close_target_period is None:
      return []
    if calendar.closed_through_period is not None:
      if calendar.close_target_period <= calendar.closed_through_period:
        return []
      start = next_period(calendar.closed_through_period)
    else:
      if session is not None and graph_id is not None:
        earliest = self._earliest_open_period(
          session, graph_id, str(calendar.entity_id)
        )
        start = earliest or calendar.close_target_period
      else:
        return [calendar.close_target_period]

    periods: list[str] = []
    current = start
    while current <= calendar.close_target_period:
      periods.append(current)
      current = next_period(current)
    return periods

  def ensure_fiscal_periods(
    self,
    session: Session,
    graph_id: str,
    *,
    start_period: str,
    end_period: str,
    closed_through: str | None = None,
    entity_id: str | None = None,
  ) -> int:
    """Create the entity's missing monthly FiscalPeriod rows from start to
    end, inclusive.

    Periods ≤ `closed_through` are created closed. Returns rows inserted.
    """
    entity_id = _scope(session, entity_id)
    existing_names = {
      name
      for (name,) in session.query(FiscalPeriod.name)
      .filter(
        FiscalPeriod.graph_id == graph_id,
        FiscalPeriod.entity_id == entity_id,
      )
      .all()
    }

    inserted = 0
    current = start_period
    now = datetime.now(UTC)
    while current <= end_period:
      if current not in existing_names:
        period_start, period_end = period_date_range(current)
        status = "closed" if (closed_through and current <= closed_through) else "open"
        period = FiscalPeriod(
          graph_id=graph_id,
          entity_id=entity_id,
          name=current,
          start_date=period_start,
          end_date=period_end,
          period_type="monthly",
          status=status,
          closed_at=now if status == "closed" else None,
          closed_by="initialize" if status == "closed" else None,
        )
        session.add(period)
        inserted += 1
      current = next_period(current)

    if inserted:
      session.flush()
    return inserted

  def record_event(
    self,
    session: Session,
    calendar: FiscalCalendar,
    *,
    event_type: str,
    period: str | None = None,
    from_value: str | None = None,
    to_value: str | None = None,
    actor_id: str | None = None,
    actor_type: str = "user",
    note: str | None = None,
    reason: str | None = None,
  ) -> FiscalCalendarEvent:
    event = FiscalCalendarEvent(
      fiscal_calendar_id=calendar.id,
      graph_id=calendar.graph_id,
      event_type=event_type,
      period=period,
      from_value=from_value,
      to_value=to_value,
      actor_id=actor_id,
      actor_type=actor_type,
      note=note,
      reason=reason,
    )
    session.add(event)
    session.flush()
    return event
