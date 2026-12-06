"""Where a reconciliation's independent side comes from: one resolver per method.

A resolver answers one question for a period end: what does something outside
the ledger say each account holds? The engine compares that with the ledger and
knows nothing about where it came from, so a new source is a new resolver.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from typing import Literal, Protocol

from sqlalchemy import func, select, text
from sqlalchemy.orm import Session

from robosystems.adapters.quickbooks.reports import (
  TrialBalanceReport,
  parse_trial_balance_report,
)
from robosystems.models.api.extensions.reconciliations import (
  ReconciliationComponentKind,
  ReconciliationMethod,
  StatementCycle,
)
from robosystems.models.extensions import ElementTrait, Structure, Trait
from robosystems.models.extensions.element import Element
from robosystems.models.extensions.roboledger import Event
from robosystems.operations.information_block.reconciliation import (
  RECONCILIATION_BLOCK_TYPE,
)
from robosystems.operations.roboledger.entity_scope import find_entity_id
from robosystems.operations.roboledger.fiscal_calendar.qb_writeback import (
  books_keeper,
)

from .cleared import AccountLines, account_lines
from .observations import BANK_CURRENT, first_feed_reading, statement_observations

_QUICKBOOKS = "quickbooks"
_SCHEDULES = "schedules"
_STATEMENT = "statement"

# Where a schedule carries a balance the ledger should hold: the account it
# credits, and the cost account it names. Liabilities are left out, since a
# payment settles one outside any schedule.
_CARRYING_TRAITS = frozenset({"asset", "contraAsset"})
# A disposal counts once its handler has posted the entry that takes the
# asset off the books; one still in the inbox has changed nothing.
_PROCESSED_EVENT_STATUSES = ("committed", "fulfilled")


class NoSourceLedgerError(ValueError):
  """The graph has no synced ledger to compare against."""


class SourceLedgerUnavailableError(Exception):
  """The source could not be read just now: it is rate-limiting, down, or
  timed out. Nothing is wrong with the comparison itself."""


class NothingToReconcileError(NoSourceLedgerError):
  """No check applies to this ledger."""

  def __init__(self) -> None:
    super().__init__(
      "Nothing to reconcile: this graph has no connected source ledger, no "
      "schedule carries a balance on an asset account, and no statement "
      "balance is recorded for the period."
    )


@dataclass(frozen=True)
class ReconciliationWindow:
  period: str
  period_end: date
  fiscal_year_start: date
  # Whose books the window is over; None reads every entity's.
  entity_id: str | None = None
  # A shadow close posts no draft, so the ledger side is what has landed:
  # the comparison is exactly schedule versus source ledger.
  shadow: bool = False


@dataclass(frozen=True)
class UnmatchedBalance:
  """A source account with a balance and no chart account in the ledger."""

  source_account_id: str
  name: str
  amount_cents: int


@dataclass(frozen=True)
class IndependentComponent:
  """One part of an account's independent balance, debit-positive cents."""

  name: str
  amount_cents: int
  kind: ReconciliationComponentKind | None = None
  posting_date: date | None = None
  entry_id: str | None = None
  structure_id: str | None = None
  event_id: str | None = None
  document_id: str | None = None
  note: str | None = None


@dataclass(frozen=True)
class RollForward:
  """A statement carried to the period end by the feed's own lines, in
  debit-positive cents."""

  statement_as_of: date
  through: date
  bank_lines: int
  bank_activity_cents: int
  bank_balance_cents: int
  ledger_balance_cents: int
  feed_balance_cents: int | None = None
  feed_balance_read_on: date | None = None


@dataclass(frozen=True)
class IndependentSide:
  """Balances are debit-positive cents keyed by element id.

  ``covered_element_ids`` are the accounts the source knows; one it knows
  and reports nothing for holds zero there. A ``ledger``-scope side speaks
  for every account, so one it does not cover is a finding; an ``account``
  one speaks only for the accounts it covers.
  """

  method: ReconciliationMethod
  source: str
  balances: dict[str, int]
  covered_element_ids: frozenset[str]
  scope: Literal["ledger", "account"] = "ledger"
  source_account_ids: dict[str, str] = field(default_factory=dict)
  unmatched: list[UnmatchedBalance] = field(default_factory=list)
  components: dict[str, list[IndependentComponent]] = field(default_factory=dict)
  # Accounts stated at a date other than the period's last day.
  as_of: dict[str, date] = field(default_factory=dict)
  # Who supplied an account's independent balance, when a person did.
  prepared_by: dict[str, str] = field(default_factory=dict)
  roll_forward: dict[str, RollForward] = field(default_factory=dict)
  basis: str | None = None
  connection_id: str | None = None
  last_sync_at: datetime | None = None


class Resolver(Protocol):
  def resolve(self, session: Session, window: ReconciliationWindow) -> IndependentSide:
    """The independent side at ``window.period_end``."""
    ...


class SourceLedgerResolver:
  """The synced accounting system's own trial balance: checks our copy of
  its books, which every other check on a synced ledger rests on."""

  def __init__(self, graph_id: str) -> None:
    self.graph_id = graph_id

  def resolve(self, session: Session, window: ReconciliationWindow) -> IndependentSide:
    report, connection_id, last_sync_at = self._fetch(
      window, window.entity_id or find_entity_id(session)
    )

    by_source_id: dict[str, str] = {}
    linked = session.execute(
      select(Element.id, Element.external_id, Element.connection_id)
      .where(
        Element.external_source == _QUICKBOOKS,
        Element.external_id.isnot(None),
      )
      .order_by(Element.id)
    ).all()
    for element_id, external_id, element_connection_id in linked:
      # A reconnected company can leave an earlier connection's copy of the
      # account; the live connection's element is the mirror.
      if str(external_id) not in by_source_id or (
        str(element_connection_id) == connection_id
      ):
        by_source_id[str(external_id)] = str(element_id)

    balances: dict[str, int] = {}
    unmatched: list[UnmatchedBalance] = []
    for account in report.accounts:
      element_id = by_source_id.get(account.account_id)
      if element_id is not None:
        balances[element_id] = balances.get(element_id, 0) + account.net_cents
      elif account.net_cents:
        unmatched.append(
          UnmatchedBalance(
            source_account_id=account.account_id,
            name=account.name,
            amount_cents=account.net_cents,
          )
        )

    return IndependentSide(
      method="source_ledger",
      source=_QUICKBOOKS,
      balances=balances,
      covered_element_ids=frozenset(by_source_id.values()),
      source_account_ids={eid: sid for sid, eid in by_source_id.items()},
      unmatched=unmatched,
      basis=report.basis,
      connection_id=connection_id,
      last_sync_at=last_sync_at,
    )

  def _fetch(
    self, window: ReconciliationWindow, entity_id: str | None
  ) -> tuple[TrialBalanceReport, str, datetime | None]:
    """The source's trial balance, with the connection it was read through.

    Asked from the fiscal year's first day, so income and expense accounts
    are year-to-date whichever way the source reads the start date.
    """
    from robosystems.adapters.quickbooks.client import QBClient
    from robosystems.database import SessionFactory
    from robosystems.models.core.connection.connection_credentials import (
      ConnectionCredentials,
    )

    with SessionFactory() as platform_session:
      connection = books_keeper(platform_session, self.graph_id, entity_id)
      if (
        connection is None
        or (connection.provider or "").lower() != _QUICKBOOKS
        or not connection.realm_id
      ):
        raise NoSourceLedgerError(
          "This entity has no connected QuickBooks ledger. The source_ledger "
          "check compares a synced ledger with the books it was synced from."
        )
      credentials_row = ConnectionCredentials.get_by_connection_id(
        connection.id, platform_session
      )
      if credentials_row is None:
        raise NoSourceLedgerError(
          f"Connection {connection.id} has no credentials; reconnect QuickBooks."
        )
      connection_id = str(connection.id)
      realm_id = str(connection.realm_id)
      last_sync_at = connection.last_sync
      credentials = credentials_row.get_credentials()

    client = QBClient(
      realm_id=realm_id,
      qb_credentials=credentials,
      connection_id=connection_id,
    )
    return self._read_report(client, window), connection_id, last_sync_at

  @staticmethod
  def _read_report(client, window: ReconciliationWindow) -> TrialBalanceReport:
    """The source's trial balance, with its transport failures turned into
    one error a caller can tell from a fault in the comparison."""
    import requests
    from quickbooks.exceptions import QuickbooksException

    try:
      raw = client.get_trial_balance(
        window.fiscal_year_start.isoformat(), window.period_end.isoformat()
      )
    except (QuickbooksException, requests.RequestException, TimeoutError) as exc:
      raise SourceLedgerUnavailableError(
        "QuickBooks could not be read just now "
        f"({type(exc).__name__}). Try again in a few minutes."
      ) from exc
    return parse_trial_balance_report(raw)


class ScheduleRegisterResolver:
  """What each asset account's schedules say it carries at the period end.

  A schedule carries a balance on the account it credits (a prepaid drawing
  down from cost, or depreciation accumulating) and on the cost account it
  names. A loan schedule carries its note's balance, less the current
  portion it splits out, and that portion. It speaks from its first period, or from its ``booked_on`` date
  when the cost was booked earlier. One that was disposed of, or ended early,
  carries nothing from then on: whatever is left in the account has no
  schedule behind it.
  ``also_cover`` adds accounts no schedule reaches any more, which then
  compare against zero.

  The balance is worked out from the amounts the schedule recognizes each
  period, not from its own running-balance facts: those were written as an
  accumulated amount on every account until draw-down was added, and
  schedules from before then still hold them that way.
  """

  def __init__(self, also_cover: frozenset[str] = frozenset()) -> None:
    self.also_cover = also_cover

  def resolve(self, session: Session, window: ReconciliationWindow) -> IndependentSide:
    as_of = window.period_end
    active = select(Structure).where(
      Structure.block_type == "schedule", Structure.is_active.is_(True)
    )
    if window.entity_id is not None:
      active = active.where(Structure.entity_id == window.entity_id)
    schedules = [
      schedule
      for schedule in session.execute(
        active.order_by(Structure.name.asc(), Structure.id.asc())
      ).scalars()
      if not _template(schedule).get("auto_reverse")
    ]
    recognized = _recognized_by_schedule(session, as_of)
    disposed = _disposal_dates(session, as_of)

    candidate_ids = {
      element_id
      for schedule in schedules
      for element_id in (_credit_id(schedule), _asset_id(schedule))
      if element_id
    }
    traits = _primary_traits(session, candidate_ids)
    debit_normal = {
      str(element_id)
      for element_id, balance_type in session.execute(
        select(Element.id, Element.balance_type).where(Element.id.in_(candidate_ids))
      )
      if balance_type == "debit"
    }

    balances: dict[str, int] = {}
    components: dict[str, list[IndependentComponent]] = {}

    def _add(
      element_id: str, schedule: Structure, cents: int, note: str | None
    ) -> None:
      balances[element_id] = balances.get(element_id, 0) + cents
      components.setdefault(element_id, []).append(
        IndependentComponent(
          structure_id=str(schedule.id),
          name=schedule.name,
          amount_cents=cents,
          kind="schedule",
          note=note,
        )
      )

    for schedule in schedules:
      schedule_id = str(schedule.id)
      loan = _loan_balances(schedule, as_of)
      if loan is not None:
        note = _ended_note(schedule, disposed.get(schedule_id), as_of)
        for element_id, cents in loan:
          _add(element_id, schedule, 0 if note else cents, note)
        continue
      recognition = recognized.get(schedule_id, _NOTHING_RECOGNIZED)
      if not recognition.started:
        # Not started by the period end. It still carries its cost from the
        # day that cost went on the books, when the schedule says when.
        booked_on = _schedule_metadata(schedule).get("booked_on")
        if not booked_on or booked_on > as_of.isoformat():
          continue
      recognized_cents = recognition.through
      note = _ended_note(schedule, disposed.get(schedule_id), as_of)
      credit_id = _credit_id(schedule)
      asset_id = _asset_id(schedule)

      if credit_id and traits.get(credit_id) in _CARRYING_TRAITS:
        # A debit-normal asset that is not a contra draws down from cost;
        # anything else accumulates as a credit balance. The same rule the
        # schedule's own running balance is written by.
        draws_down = credit_id in debit_normal and traits[credit_id] != "contraAsset"
        cents = (
          _cost_basis(schedule, recognition.planned) - recognized_cents
          if draws_down
          else -recognized_cents
        )
        _add(credit_id, schedule, 0 if note else cents, note)

      cost = _stated_cost(schedule)
      if (
        cost
        and asset_id
        and asset_id != credit_id
        and traits.get(asset_id) in _CARRYING_TRAITS
      ):
        _add(asset_id, schedule, 0 if note else cost, note)

    for element_id in self.also_cover:
      balances.setdefault(element_id, 0)

    return IndependentSide(
      method="schedule_register",
      source=_SCHEDULES,
      scope="account",
      balances=balances,
      covered_element_ids=frozenset(balances),
      components=components,
    )


def _template(schedule: Structure) -> dict:
  return (schedule.metadata_ or {}).get("entry_template") or {}


def _schedule_metadata(schedule: Structure) -> dict:
  return (schedule.metadata_ or {}).get("schedule_metadata") or {}


def _credit_id(schedule: Structure) -> str | None:
  return _template(schedule).get("credit_element_id")


def _asset_id(schedule: Structure) -> str | None:
  return _schedule_metadata(schedule).get("asset_element_id")


def _loan_balances(schedule: Structure, as_of: date) -> list[tuple[str, int]] | None:
  """A loan schedule's balances at ``as_of`` by account, debit-positive cents
  (a liability's are negative): the note's from its table, the principal as
  drawn before the first period ends. None for any other schedule; empty
  before the loan is drawn."""
  metadata = schedule.metadata_ or {}
  stored = _schedule_metadata(schedule)
  columns = stored.get("periodic_columns")
  terms = stored.get("loan_terms")
  if not columns or not terms or not metadata.get("period_start"):
    return None
  note_id = terms["note_element_id"]
  current_id = terms.get("current_portion_element_id")
  start = date.fromisoformat(metadata["period_start"])
  months = (as_of.year - start.year) * 12 + (as_of.month - start.month)
  # The last period ending on or before as_of.
  index = min(
    months if _month_end(as_of) == as_of else months - 1, len(columns["balance"]) - 1
  )
  if index < 0:
    if as_of.isoformat() < str(terms["start_date"]):
      return []
    balance, current = int(columns["opening"][0]), 0
  else:
    balance = int(columns["balance"][index])
    current = int(columns["current_portion"][index]) if current_id else 0
  balances = [(note_id, -(balance - current))]
  if current_id:
    balances.append((current_id, -current))
  return balances


def _month_end(day: date) -> date:
  following = date(day.year + day.month // 12, day.month % 12 + 1, 1)
  return following - timedelta(days=1)


def _ended_note(
  schedule: Structure, disposed_on: date | None, as_of: date
) -> str | None:
  """Why the schedule carries nothing at ``as_of``, or ``None`` when it does."""
  if disposed_on is not None:
    return f"Disposed of on {disposed_on.isoformat()}."
  ended = _schedule_metadata(schedule).get("end_date")
  if (
    (schedule.metadata_ or {}).get("truncations")
    and ended
    and ended <= as_of.isoformat()
  ):
    return f"Ended early on {ended}."
  return None


def _stated_cost(schedule: Structure) -> int:
  """The cost the schedule was set up with, in cents; zero when it states
  none. Ending a schedule early re-anchors ``original_amount`` to what was
  recognized, so the cost it started from is kept beside it."""
  stored = _schedule_metadata(schedule)
  return int(
    stored.get("original_amount_at_start") or stored.get("original_amount") or 0
  )


def _cost_basis(schedule: Structure, planned_cents: int) -> int:
  """What a draw-down schedule starts from, in cents: its stated cost, else
  the whole of what it was set up to recognize."""
  return _stated_cost(schedule) or planned_cents


@dataclass(frozen=True)
class _Recognition:
  through: int  # cents recognized by plan through the period end
  planned: int  # cents the schedule recognizes over its whole life
  started: bool  # whether any of its periods has ended by then


_NOTHING_RECOGNIZED = _Recognition(through=0, planned=0, started=False)


def _recognized_by_schedule(session: Session, as_of: date) -> dict[str, _Recognition]:
  """What each schedule has recognized through ``as_of`` by plan, and what it
  recognizes in all: every period's amount, whether a schedule entry or an
  earlier entry booked it. Read from the facts, which every schedule has,
  never from the stored definition, which the oldest ones lack."""
  rows = session.execute(
    text("""
      SELECT structure_id,
             SUM(cents) FILTER (WHERE period_end <= :as_of) AS through,
             SUM(cents) AS planned
      FROM (
        -- One amount per period, as the schedule's own drafting reads it.
        SELECT DISTINCT ON (f.structure_id, f.period_start, f.period_end)
               f.structure_id, f.period_end,
               ROUND((f.value * 100)::numeric) AS cents
        FROM facts f
        JOIN structures s ON s.id = f.structure_id
        WHERE s.block_type = 'schedule'
          AND f.period_type = 'duration'
        ORDER BY f.structure_id, f.period_start, f.period_end, f.id
      ) per_period
      GROUP BY structure_id
    """),
    {"as_of": as_of},
  )
  return {
    str(row.structure_id): _Recognition(
      through=int(row.through or 0),
      planned=int(row.planned),
      started=row.through is not None,
    )
    for row in rows
  }


def _disposal_dates(session: Session, as_of: date) -> dict[str, date]:
  schedule_id = Event.metadata_["schedule_id"].astext
  rows = session.execute(
    select(schedule_id, func.min(Event.occurred_at))
    .where(
      Event.event_type == "asset_disposed",
      Event.status.in_(_PROCESSED_EVENT_STATUSES),
      Event.occurred_at <= datetime.combine(as_of, time.max, tzinfo=UTC),
    )
    .group_by(schedule_id)
  )
  return {str(sid): occurred_at.date() for sid, occurred_at in rows if sid}


def _primary_traits(session: Session, element_ids: set[str]) -> dict[str, str]:
  if not element_ids:
    return {}
  rows = session.execute(
    select(ElementTrait.element_id, Trait.identifier)
    .join(Trait, Trait.id == ElementTrait.trait_id)
    .where(
      ElementTrait.element_id.in_(element_ids),
      ElementTrait.is_primary.is_(True),
      Trait.category == "elementsOfFinancialStatements",
    )
  )
  return {str(element_id): str(identifier) for element_id, identifier in rows}


_CYCLE_MONTHS: dict[str, int] = {"monthly": 1, "quarterly": 3, "annual": 12}
# How far past the period end a feed reading may be and still cross-check it.
_FEED_READING_DAYS = 10


def cycle_start(period_end: date, cycle: StatementCycle) -> date:
  """The first day of the cycle that ends with the period: a statement
  ending from this day to the period end covers it."""
  months = period_end.year * 12 + period_end.month - _CYCLE_MONTHS[cycle]
  return date(months // 12, months % 12 + 1, 1)


def statement_cycle_start(as_of: date, cycle: StatementCycle) -> date:
  """The first day a statement ending ``as_of`` covers: the day after the same
  day one cycle earlier (a card statement ending the 15th covers from the
  16th of the month before), the earlier month's last day where it is
  shorter."""
  from calendar import monthrange

  months = as_of.year * 12 + as_of.month - 1 - _CYCLE_MONTHS[cycle]
  year, month = months // 12, months % 12 + 1
  day = min(as_of.day, monthrange(year, month)[1])
  return date(year, month, day) + timedelta(days=1)


def statement_cycles(
  session: Session, element_ids: frozenset[str], entity_id: str | None
) -> dict[str, StatementCycle]:
  """Each account's statement cycle, from its block; monthly without one."""
  cycles: dict[str, StatementCycle] = dict.fromkeys(element_ids, "monthly")
  if not element_ids or entity_id is None:
    return cycles
  for mechanics in session.execute(
    select(Structure.artifact_mechanics).where(
      Structure.block_type == RECONCILIATION_BLOCK_TYPE,
      Structure.entity_id == entity_id,
      Structure.is_active.is_(True),
      Structure.artifact_mechanics["method"].astext == _STATEMENT,
      Structure.artifact_mechanics["element_id"].astext.in_(sorted(element_ids)),
    )
  ).scalars():
    if not mechanics:
      continue
    cycle = mechanics.get("statement_cycle")
    if cycle in _CYCLE_MONTHS:
      cycles[str(mechanics["element_id"])] = cycle
  return cycles


class StatementResolver:
  """The ending balance of each account's statement covering the period.

  An account is covered for a period by the latest statement recorded within
  its cycle that ends with the period: the period itself for a monthly
  statement, the last three months for a quarterly one. The statement is
  compared with the ledger at its own date.

  On a bank-fed account the statement balance is adjusted by the lines the
  bank had not cleared by that date (`cleared`), so what is left is what
  nothing explains. A statement that ends before the period's last day is
  carried to it by the feed's own lines, as a roll-forward beside the
  comparison.
  """

  def __init__(self, element_ids: frozenset[str]) -> None:
    self.element_ids = element_ids

  def resolve(self, session: Session, window: ReconciliationWindow) -> IndependentSide:
    cycles = statement_cycles(session, self.element_ids, window.entity_id)
    observations = {}
    for cycle in set(cycles.values()):
      observations.update(
        statement_observations(
          session,
          frozenset(eid for eid, c in cycles.items() if c == cycle),
          cycle_start(window.period_end, cycle),
          window.period_end,
        )
      )

    balances: dict[str, int] = {}
    components: dict[str, list[IndependentComponent]] = {}
    roll_forward: dict[str, RollForward] = {}
    for eid, obs in observations.items():
      parts = [
        IndependentComponent(
          name=f"Statement ending {obs.as_of.isoformat()}",
          amount_cents=obs.amount_cents,
          kind="statement",
          event_id=obs.event_id,
          document_id=obs.document_id,
          note=obs.note,
        )
      ]
      lines = account_lines(
        session,
        eid,
        window.period_end,
        entity_id=window.entity_id,
        landed_only=window.shadow,
      )
      # A line the bank should have cleared within a cycle and has not is no
      # explanation any more: it stays listed, counted as unexplained.
      stale_before = statement_cycle_start(obs.as_of, cycles[eid])
      parts.extend(
        IndependentComponent(
          name=line.description,
          amount_cents=line.net_cents,
          kind=(
            "stale_outstanding"
            if not line.from_feed and line.posting_date < stale_before
            else "outstanding"
          ),
          posting_date=line.posting_date,
          entry_id=line.entry_id,
          event_id=line.event_id,
        )
        for line in lines.outstanding(obs.as_of)
      )
      components[eid] = parts
      balances[eid] = sum(
        part.amount_cents for part in parts if part.kind != "stale_outstanding"
      )
      if lines.feed_start is not None and obs.as_of < window.period_end:
        roll_forward[eid] = _roll_forward(
          session, eid, obs.as_of, obs.amount_cents, lines, window
        )

    return IndependentSide(
      method="statement",
      source=_STATEMENT,
      scope="account",
      balances=balances,
      covered_element_ids=frozenset(observations),
      components=components,
      as_of={
        eid: obs.as_of
        for eid, obs in observations.items()
        if obs.as_of != window.period_end
      },
      prepared_by={eid: obs.recorded_by for eid, obs in observations.items()},
      roll_forward=roll_forward,
    )


def _roll_forward(
  session: Session,
  element_id: str,
  statement_as_of: date,
  statement_cents: int,
  lines: AccountLines,
  window: ReconciliationWindow,
) -> RollForward:
  count, activity = lines.feed_activity(statement_as_of, window.period_end)
  reading = first_feed_reading(
    session,
    element_id,
    BANK_CURRENT,
    window.period_end,
    window.period_end + timedelta(days=_FEED_READING_DAYS),
  )
  feed_balance = None
  if reading is not None:
    after = account_lines(
      session,
      element_id,
      reading.as_of,
      entity_id=window.entity_id,
      landed_only=window.shadow,
    )
    _, since = after.feed_activity(window.period_end, reading.as_of)
    feed_balance = reading.amount_cents - since
  return RollForward(
    statement_as_of=statement_as_of,
    through=window.period_end,
    bank_lines=count,
    bank_activity_cents=activity,
    bank_balance_cents=statement_cents + activity,
    ledger_balance_cents=lines.balance(window.period_end),
    feed_balance_cents=feed_balance,
    feed_balance_read_on=reading.as_of if reading is not None else None,
  )
