"""PeriodCloseService: the month-end close flow shared by REST and MCP.

Callers translate the domain exceptions here into their own error formats.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from dataclasses import field as dataclass_field
from datetime import UTC, date, datetime
from typing import TYPE_CHECKING, Any

from sqlalchemy import or_, select, text
from sqlalchemy.orm import Query, Session

from robosystems.logger import logger
from robosystems.models.extensions.roboledger.entry import Entry
from robosystems.models.extensions.roboledger.event import Event
from robosystems.models.extensions.roboledger.fiscal_calendar import FiscalCalendar
from robosystems.models.extensions.roboledger.fiscal_period import FiscalPeriod
from robosystems.models.extensions.roboledger.transaction import Transaction
from robosystems.operations.locking import bounded_lock_wait
from robosystems.operations.roboledger.entity_scope import (
  resolve_entity_id,
)
from robosystems.operations.roboledger.entry_status import SHADOWED_ENTRY_STATUS

from .periods import period_date_range
from .qb_writeback import WRITEBACK_EXCLUDED_EVENT_STATUSES
from .service import (
  CloseableGateResult,
  FiscalCalendarService,
)

if TYPE_CHECKING:
  from collections.abc import Callable

  from robosystems.operations.roboledger.reports.statement_sets import (
    StatementStampResult,
  )


class PeriodCloseError(Exception):
  """Base class for period-close failures."""


class CloseGateFailed(PeriodCloseError):
  """The closeable gate rejected the close; detail lives on ``gate``."""

  def __init__(self, gate: CloseableGateResult):
    super().__init__(f"Cannot close period: blockers={gate.blockers}")
    self.gate = gate
    self.blockers = gate.blockers
    self.no_calendar = CloseableGateResult.NO_CALENDAR in gate.blockers


# The gates a shadow close records rather than enforces: each is an opinion
# about the books, which under shadow are QuickBooks'. The structural gates
# (calendar, sequence, already closed, period incomplete) still refuse.
SHADOW_FINDING_BLOCKERS = (
  CloseableGateResult.SYNC_STALE,
  CloseableGateResult.PENDING_OBLIGATIONS,
  CloseableGateResult.STRANDED_OBLIGATIONS,
  CloseableGateResult.RECONCILING_ITEMS,
  CloseableGateResult.UNPOSTED_SOURCE_EVENTS,
  CloseableGateResult.UNRECONCILED_ACCOUNTS,
  CloseableGateResult.SCHEDULE_MISMATCHES,
  CloseableGateResult.UNMAPPED_ACCOUNTS,
  CloseableGateResult.HELD_BANK_LINES,
  CloseableGateResult.SETTLEMENTS_OFF_ACCOUNT,
)


def gate_refusal(
  gate: CloseableGateResult, *, shadow: bool
) -> CloseableGateResult | None:
  """The gate a close of this kind is refused on, or None when it may run. A
  shadow close is refused on the structural blockers alone; the rest it
  records as findings."""
  if not shadow:
    return None if gate.is_closeable else gate
  hard = [b for b in gate.blockers if b not in SHADOW_FINDING_BLOCKERS]
  return replace(gate, is_closeable=False, blockers=hard) if hard else None


def gate_finding_counts(gate: CloseableGateResult) -> dict[str, int]:
  """Each finding's size, from the gate's own detail fields."""
  counts = {
    CloseableGateResult.SYNC_STALE: gate.sync_stale_days or 0,
    CloseableGateResult.PENDING_OBLIGATIONS: gate.pending_obligation_count,
    CloseableGateResult.STRANDED_OBLIGATIONS: gate.stranded_obligation_count,
    CloseableGateResult.RECONCILING_ITEMS: gate.reconciling_item_count,
    CloseableGateResult.UNPOSTED_SOURCE_EVENTS: gate.unposted_source_event_count,
    CloseableGateResult.UNRECONCILED_ACCOUNTS: gate.unreconciled_account_count,
    CloseableGateResult.SCHEDULE_MISMATCHES: gate.schedule_mismatch_count,
    CloseableGateResult.UNMAPPED_ACCOUNTS: gate.unmapped_account_count,
    CloseableGateResult.HELD_BANK_LINES: gate.held_bank_line_count,
    CloseableGateResult.SETTLEMENTS_OFF_ACCOUNT: gate.settlement_off_account_count,
    CloseableGateResult.ENTITY_OPEN: len(gate.group_open_entities),
    CloseableGateResult.ADJUSTMENTS_UNPOSTED: len(gate.group_pending_adjustments),
    CloseableGateResult.RESIDUAL_UNEXPLAINED: len(gate.group_unexplained),
    CloseableGateResult.CONSOLIDATED_DOES_NOT_FOOT: len(gate.group_not_footing),
  }
  return {code: counts[code] for code in gate.blockers if code in counts}


class PeriodNotFoundError(PeriodCloseError):
  def __init__(self, period: str):
    super().__init__(f"Fiscal period {period!r} not found.")
    self.period = period


class PeriodAlreadyClosedError(PeriodCloseError):
  """The period was found closed at the post-publish row-lock revalidation."""

  def __init__(self, period: str):
    super().__init__(f"Fiscal period {period!r} is already closed.")
    self.period = period


class UnbalancedLedgerError(PeriodCloseError):
  """Debits != credits across the period's draft + posted entries."""

  def __init__(self, total_debit: int, total_credit: int):
    super().__init__(
      f"Balance sheet equation broken: debits={total_debit} "
      f"credits={total_credit} diff={total_debit - total_credit}"
    )
    self.total_debit = total_debit
    self.total_credit = total_credit


class WritebackFailed(PeriodCloseError):
  """One or more in-period drafts failed to publish to QuickBooks.

  Raised before any close state mutates; the markers for drafts that did
  reach QB are already committed, so a retry won't re-publish them.
  """

  def __init__(self, failed_events: list[dict]):
    super().__init__(
      f"Cannot close: {len(failed_events)} draft(s) failed to publish to "
      f"QuickBooks. Fix the offending entries and retry the close."
    )
    self.failed_events = failed_events


def drafts_close_posts(
  session: Session, period_start: date, period_end: date, *, entity_id: str | None
) -> Query[Entry]:
  """The drafts an entity's close of the window posts: all of its own but a
  retracted event's leftovers. ``entity_id=None`` is every entity's, for a
  read across the graph; a close always names one."""
  retracted_event_ids = session.query(Event.id).filter(
    Event.status.in_(WRITEBACK_EXCLUDED_EVENT_STATUSES)
  )
  in_window = [
    Entry.posting_date >= period_start,
    Entry.posting_date <= period_end,
    Entry.status == "draft",
    or_(
      Entry.triggered_by_event_id.is_(None),
      ~Entry.triggered_by_event_id.in_(retracted_event_ids),
    ),
  ]
  if entity_id is not None:
    in_window.append(Entry.entity_id == entity_id)
  return session.query(Entry).filter(*in_window)


def _post_transactions_with_no_draft(
  session: Session, transaction_ids: list[str], now: datetime
) -> None:
  """Post the transactions behind the entries close just posted, once none of
  their entries is still a draft (one in a later period keeps it open) or was
  shadowed, as the QuickBooks publish does. A voided transaction stays void."""
  if not transaction_ids:
    return
  still_draft = (
    select(Entry.id)
    .where(
      Entry.transaction_id == Transaction.id,
      Entry.status.in_(("draft", SHADOWED_ENTRY_STATUS)),
    )
    .exists()
  )
  session.query(Transaction).filter(
    Transaction.id.in_(transaction_ids),
    Transaction.status == "pending",
    ~still_draft,
  ).update(
    {Transaction.status: "posted", Transaction.posted_at: now},
    synchronize_session=False,
  )


@dataclass
class PeriodCloseResult:
  """Outcome of a successful close.

  ``entries_posted`` is the total across the QB pre-publish step and the
  local draft→posted pass; the split is on the two fields below.
  """

  period: str
  entries_posted: int
  target_auto_advanced: bool
  calendar: FiscalCalendar
  was_reclose: bool
  entries_published_to_qb: int = 0
  entries_posted_locally: int = 0
  # {"pass", "fail", "error", "skipped"} counts; None when no schedule
  # had facts in the period.
  rule_summary: dict[str, int] | None = None
  evaluated_structure_ids: tuple[str, ...] = ()
  # False with a note when the tenant hasn't set up reporting.
  statements_stamped: bool = False
  statement_stamp_note: str | None = None
  stamped_statement_sets: dict[str, str] = dataclass_field(default_factory=dict)
  statement_rule_summary: dict[str, int] | None = None
  # A shadow close: nothing published, nothing posted; the in-window drafts
  # were shadowed, and the gates it would have refused on are findings.
  shadow: bool = False
  entries_shadowed: int = 0
  gate_findings: tuple[str, ...] = ()
  gate_finding_counts: dict[str, int] = dataclass_field(default_factory=dict)


# Bump when the receipt's shape changes so a reader can tell an old receipt
# from a new one rather than inferring it from which keys are present.
# 2: the shadow fields.
CLOSE_RECEIPT_VERSION = 2


def _build_close_receipt(
  result: PeriodCloseResult,
  *,
  actor_id: str,
  actor_type: str,
  closed_at: datetime,
) -> dict:
  """Project a close result to the JSON receipt stored on the period.

  Scalars only: `calendar` is a live ORM object and would drift after close.
  """
  return {
    "version": CLOSE_RECEIPT_VERSION,
    "period": result.period,
    "closed_at": closed_at.isoformat(),
    "closed_by": actor_id,
    "actor_type": actor_type,
    "was_reclose": result.was_reclose,
    "entries_posted": result.entries_posted,
    "entries_published_to_qb": result.entries_published_to_qb,
    "entries_posted_locally": result.entries_posted_locally,
    "target_auto_advanced": result.target_auto_advanced,
    "rule_summary": result.rule_summary,
    "evaluated_structure_ids": list(result.evaluated_structure_ids),
    "statements_stamped": result.statements_stamped,
    "statement_stamp_note": result.statement_stamp_note,
    "stamped_statement_sets": dict(result.stamped_statement_sets),
    "statement_rule_summary": result.statement_rule_summary,
    "shadow": result.shadow,
    "entries_shadowed": result.entries_shadowed,
    "gate_findings": list(result.gate_findings),
    "gate_finding_counts": dict(result.gate_finding_counts),
  }


class PeriodCloseService:
  """Run one entity's period close as one transaction, which the caller
  commits. A sibling's drafts, periods and statements are not touched.

  The one exception is the QB pre-publish step, which commits its own
  qb_external_id markers: they record external writes that must survive a
  failed close. ``statement_stamper`` and ``report_freezer`` are injectable
  for tests.
  """

  def __init__(
    self,
    fcs: FiscalCalendarService | None = None,
    statement_stamper: Callable[..., StatementStampResult] | None = None,
    report_freezer: Callable[..., int] | None = None,
  ):
    self._fcs = fcs or FiscalCalendarService()
    self._statement_stamper = statement_stamper
    self._report_freezer = report_freezer

  @staticmethod
  def _refuse_a_group_that_does_not_foot(
    session: Session, graph_id: str, period: str, gate: CloseableGateResult
  ) -> None:
    """The gate read the consolidated statements without the month's
    consolidating drafts; with them posted, they must still pass, or the
    close rolls back."""
    from robosystems.operations.roboledger.reads.consolidation import (
      consolidated_statement_failures,
    )

    failures = consolidated_statement_failures(session, graph_id, period)
    if failures:
      raise CloseGateFailed(
        replace(
          gate,
          is_closeable=False,
          blockers=[CloseableGateResult.CONSOLIDATED_DOES_NOT_FOOT],
          group_not_footing=failures,
        )
      )

  def close(
    self,
    session: Session,
    graph_id: str,
    period: str,
    *,
    actor_id: str,
    actor_type: str = "user",
    has_sync_connection: bool,
    last_sync_at: datetime | None,
    allow_stale_sync: bool = False,
    allow_stranded_obligations: bool = False,
    allow_reconciling_items: bool = False,
    allow_unposted_source_events: bool = False,
    allow_unreconciled_accounts: bool = False,
    allow_unexplained_residuals: bool = False,
    allow_held_bank_lines: bool = False,
    note: str | None = None,
    entity_id: str | None = None,
    shadow: bool = False,
    allow_schedule_mismatches: bool = False,
  ) -> PeriodCloseResult:
    """``shadow`` runs the close as an observation: the structural gates
    still refuse, the rest are recorded as findings; nothing publishes and
    nothing posts, the in-window drafts are shadowed, and the statements
    stamp from what has landed, which is the source ledger's."""
    gate = self._fcs.closeable_gate(
      session,
      graph_id,
      period,
      has_sync_connection=has_sync_connection,
      last_sync_at=last_sync_at,
      allow_stale_sync=allow_stale_sync,
      allow_stranded_obligations=allow_stranded_obligations,
      allow_reconciling_items=allow_reconciling_items,
      allow_unposted_source_events=allow_unposted_source_events,
      allow_unreconciled_accounts=allow_unreconciled_accounts,
      allow_unexplained_residuals=allow_unexplained_residuals,
      allow_held_bank_lines=allow_held_bank_lines,
      entity_id=entity_id,
      allow_schedule_mismatches=allow_schedule_mismatches,
    )
    refusal = gate_refusal(gate, shadow=shadow)
    if refusal is not None:
      raise CloseGateFailed(refusal)
    findings: tuple[str, ...] = ()
    if shadow:
      findings = tuple(b for b in gate.blockers if b in SHADOW_FINDING_BLOCKERS)
    # A closeable gate found the entity's calendar, so the entity resolves.
    entity_id = entity_id or resolve_entity_id(session)

    # Only a QuickBooks sync seeds rows past the setup month, so a native or
    # bank-feed ledger reaches its next closeable period with no row for it.
    self._fcs.ensure_fiscal_periods(
      session,
      graph_id,
      start_period=period,
      end_period=period,
      entity_id=entity_id,
    )

    period_start, period_end = period_date_range(period)

    # Draft + posted together, before anything mutates.
    self._preflight_bs_check(session, period_start, period_end, entity_id)

    # Shadow writes nothing to QuickBooks, whatever the resolver would say.
    published_to_qb = (
      0
      if shadow
      else self._publish_drafts_to_qb(
        session,
        graph_id,
        period_start,
        period_end,
        actor_id=actor_id,
        entity_id=entity_id,
      )
    )

    # The caller's session-scoped period fence serializes the whole close
    # (a FOR UPDATE would not survive the publish's commit). This row lock
    # guards against anyone who skipped the fence, and the status recheck
    # stops a losing closer from stamping again.
    session.flush()
    with bounded_lock_wait(
      session,
      f"Period {period} is being closed or reopened by another process. "
      "Retry in a moment.",
    ):
      fp = (
        session.query(FiscalPeriod)
        .filter(
          FiscalPeriod.graph_id == graph_id,
          FiscalPeriod.entity_id == entity_id,
          FiscalPeriod.name == period,
        )
        .populate_existing()
        .with_for_update()
        .one_or_none()
      )
    if fp is None:
      raise PeriodNotFoundError(period)
    if fp.status == "closed":
      raise PeriodAlreadyClosedError(period)
    is_reclose = fp.status == "closing"

    # Drafts the pre-publish step published are already posted. Under
    # shadow the drafts are taken as expectations instead: shadowed, never
    # posted, so a later policy change can never post or publish them.
    now = datetime.now(UTC)
    in_window = drafts_close_posts(
      session, period_start, period_end, entity_id=entity_id
    )
    if shadow:
      shadowed = in_window.update(
        {Entry.status: SHADOWED_ENTRY_STATUS}, synchronize_session=False
      )
      posted_locally = 0
    else:
      shadowed = 0
      transaction_ids = [
        txn_id
        for (txn_id,) in in_window.with_entities(Entry.transaction_id)
        .filter(Entry.transaction_id.isnot(None))
        .distinct()
      ]
      posted_locally = in_window.update(
        {Entry.status: "posted", Entry.posted_at: now},
        synchronize_session=False,
      )
      _post_transactions_with_no_draft(session, transaction_ids, now)
    entries_posted = posted_locally + published_to_qb
    session.flush()
    if not shadow and gate.is_group_close:
      self._refuse_a_group_that_does_not_foot(session, graph_id, period, gate)

    # Must run before this period flips to closed: on a never-closed
    # calendar the sequence check resolves the expected close from the
    # earliest non-closed FiscalPeriod, which has to still be this one.
    cal_before = self._fcs.get(session, graph_id, entity_id=entity_id)
    target_before = cal_before.close_target_period if cal_before else None

    effective_note = self._audit_note(
      note,
      allow_stale_sync=allow_stale_sync and has_sync_connection,
      stranded_overridden_count=(
        gate.stranded_obligation_count if allow_stranded_obligations else 0
      ),
      reconciling_overridden_count=(
        gate.reconciling_item_count if allow_reconciling_items else 0
      ),
      unposted_overridden_count=(
        gate.unposted_source_event_count if allow_unposted_source_events else 0
      ),
      unreconciled_overridden_count=(
        gate.unreconciled_account_count if allow_unreconciled_accounts else 0
      ),
      schedule_mismatch_overridden=(
        gate.schedule_mismatch_sample
        if allow_unreconciled_accounts or allow_schedule_mismatches
        else []
      ),
      unexplained_overridden=(
        gate.group_unexplained if allow_unexplained_residuals else []
      ),
      held_overridden_count=(
        gate.held_bank_line_count if allow_held_bank_lines and not shadow else 0
      ),
      shadow_findings=findings if shadow else None,
    )
    # The decision is recorded on each line, so the next close is not held
    # by lines this one went over. A shadow close decides nothing.
    if allow_held_bank_lines and gate.held_bank_line_count and not shadow:
      from robosystems.operations.roboledger.fiscal_calendar.held_feed_lines import (
        acknowledge_held_lines,
      )

      acknowledge_held_lines(session, entity_id, period=period, actor_id=actor_id)

    if (
      is_reclose
      and cal_before is not None
      and not self._fcs.is_latest_sequential_close(
        session,
        graph_id,
        cal_before,
        period,
      )
    ):
      calendar = self._fcs.record_reclose(
        session,
        graph_id,
        period,
        actor_id=actor_id,
        actor_type=actor_type,
        note=effective_note,
        entity_id=entity_id,
      )
    else:
      calendar = self._fcs.advance_closed_through(
        session,
        graph_id,
        period,
        actor_id=actor_id,
        actor_type=actor_type,
        note=effective_note,
        entity_id=entity_id,
      )

    target_auto_advanced = (
      target_before != calendar.close_target_period
      and calendar.close_target_period is not None
    )

    fp.status = "closed"
    fp.closed_at = now
    fp.closed_by = actor_id
    session.flush()

    # Replace semantics make this idempotent across reclose and retry.
    # StatementStampError rolls back the whole close rather than leave a
    # closed month with no canonical statements. Runs after draft→posted
    # because the pivot reads posted entries only.
    stamp = self._stamp_statement_sets(
      session,
      graph_id=graph_id,
      period_start=period_start,
      period_end=period_end,
      actor_id=actor_id,
      entity_id=entity_id,
    )

    # A report whose column this month completes is brought up to the books
    # and frozen there, as closed; one that cannot be is left for its next
    # read, never a reason to refuse the close.
    reports_frozen = self._freeze_report_columns(
      session, entity_id=entity_id, actor_id=actor_id
    )

    # Rule failures never fail the close; they surface in rule_summary.
    rule_summary, evaluated_ids = self._evaluate_schedule_rules_in_period(
      session,
      period_start=period_start,
      period_end=period_end,
      actor_id=actor_id,
      entity_id=entity_id,
    )

    logger.info(
      f"Period {period} closed for graph {graph_id} entity {entity_id}: "
      f"entries_posted={entries_posted} "
      f"(published_to_qb={published_to_qb} posted_locally={posted_locally}) "
      f"shadow={shadow} shadowed={shadowed} findings={list(findings)} "
      f"reclose={is_reclose} "
      f"target_auto_advanced={target_auto_advanced} "
      f"statements_stamped={stamp.stamped} "
      f"stamp_note={stamp.note} "
      f"reports_frozen={reports_frozen} "
      f"rule_summary={rule_summary}"
    )

    result = PeriodCloseResult(
      period=period,
      entries_posted=entries_posted,
      target_auto_advanced=target_auto_advanced,
      calendar=calendar,
      was_reclose=is_reclose,
      entries_published_to_qb=published_to_qb,
      entries_posted_locally=posted_locally,
      rule_summary=rule_summary,
      evaluated_structure_ids=evaluated_ids,
      statements_stamped=stamp.stamped,
      statement_stamp_note=stamp.note,
      stamped_statement_sets=stamp.fact_set_ids,
      statement_rule_summary=stamp.rule_summary,
      shadow=shadow,
      entries_shadowed=shadowed,
      gate_findings=findings,
      gate_finding_counts=gate_finding_counts(gate) if shadow else {},
    )

    # Same transaction as the status flip, so a close and its receipt
    # commit or roll back together.
    fp.close_receipt = _build_close_receipt(
      result, actor_id=actor_id, actor_type=actor_type, closed_at=now
    )
    session.flush()

    return result

  def _stamp_statement_sets(
    self,
    session: Session,
    *,
    graph_id: str,
    period_start,
    period_end,
    actor_id: str,
    entity_id: str,
  ) -> StatementStampResult:
    stamper = self._statement_stamper
    if stamper is None:
      from robosystems.operations.roboledger.reports.statement_sets import (
        stamp_canonical_statement_sets,
      )

      stamper = stamp_canonical_statement_sets
    return stamper(
      session,
      graph_id=graph_id,
      period_start=period_start,
      period_end=period_end,
      actor_id=actor_id,
      entity_id=entity_id,
    )

  def _freeze_report_columns(
    self, session: Session, *, entity_id: str, actor_id: str
  ) -> int:
    freezer = self._report_freezer
    if freezer is None:
      from robosystems.operations.roboledger.commands.report_columns import (
        freeze_reports_for_close,
      )

      freezer = freeze_reports_for_close
    try:
      return freezer(session, entity_id=entity_id, actor_id=actor_id)
    except Exception as exc:
      logger.warning(
        f"Reports of entity {entity_id} were not frozen at the close; "
        f"their next read will: {exc}"
      )
      return 0

  def _publish_drafts_to_qb(
    self,
    session: Session,
    graph_id: str,
    period_start,
    period_end,
    *,
    actor_id: str,
    entity_id: str,
  ) -> int:
    """Publish in-period RoboLedger-originated drafts to QuickBooks.

    Only for the entity the graph's write-back QB connection books for, which
    is the group parent: a subsidiary's drafts are never sent to the parent's
    company file. Each publish also posts its draft; returns the count
    published. Every rejection is collected, then `WritebackFailed` is raised
    before the close mutates anything.

    Deliberately not atomic with the close: the `qb_external_id` markers
    (the only dedupe key) are committed here so a failed close can't roll
    them back and have the retry publish duplicates into QuickBooks.
    """
    from robosystems.database import SessionFactory as _PlatformSessionFactory
    from robosystems.models.api.event_block import ExecuteEventBlockRequest
    from robosystems.operations.event_block.commands import execute_event_block

    from .qb_writeback import (
      resolve_writeback_connection,
      select_writeback_eligible_entries,
    )

    # Shared with the outbox read (`list_period_drafts`) so its preview
    # matches this write.
    with _PlatformSessionFactory() as platform_session:
      writeback = resolve_writeback_connection(platform_session, graph_id, entity_id)
    if writeback is None:
      logger.debug(
        f"No write-back keeper for entity {entity_id} on graph {graph_id}; "
        f"skipping close-period pre-publish step"
      )
      return 0
    qb_connection_id = writeback.connection_id

    drafts_to_publish = select_writeback_eligible_entries(
      session, period_start, period_end, entity_id=entity_id
    )

    if not drafts_to_publish:
      logger.debug(
        f"Graph {graph_id}: no RL-originated drafts in period to publish "
        f"({period_start} → {period_end})"
      )
      return 0

    logger.info(
      f"Graph {graph_id}: pre-publishing {len(drafts_to_publish)} draft "
      f"event(s) to QB connection {qb_connection_id} before close"
    )

    # Each publish is a synchronous QB round-trip inside the open transaction.
    if len(drafts_to_publish) > 5:
      logger.warning(
        f"Graph {graph_id}: pre-publishing {len(drafts_to_publish)} drafts in "
        f"sequence — extensions transaction held open ~{len(drafts_to_publish) * 2}s "
        f"during the close. Consider batching the period (close in smaller "
        f"windows)."
      )

    # Collect every failure rather than failing fast. One QB client for the
    # run, so the token refreshes once rather than once per entry.
    failed_events: list[dict] = []
    qb_clients: dict[str, Any] = {}
    for entry, event in drafts_to_publish:
      try:
        # Savepoint: a database error (e.g. a lock-wait timeout) would
        # otherwise abort the transaction and take down the marker commit
        # below, leaving QB entries the ledger has no record of sending.
        with session.begin_nested():
          result = execute_event_block(
            session,
            ExecuteEventBlockRequest(
              event_id=str(event.id),
              connection_id=qb_connection_id,
            ),
            created_by=actor_id,
            graph_id=graph_id,
            acquire_period_fence=False,
            entry_ids=[str(entry.id)],
            qb_clients=qb_clients,
          )
        if result.qb_error is not None:
          failed_events.append(
            {
              "event_id": str(event.id),
              "entry_id": str(entry.id),
              "memo": entry.memo,
              "posting_date": str(entry.posting_date),
              "qb_error": result.qb_error,
            }
          )
      except Exception as e:
        failed_events.append(
          {
            "event_id": str(event.id),
            "entry_id": str(entry.id),
            "memo": entry.memo,
            "posting_date": str(entry.posting_date),
            "qb_error": {"code": type(e).__name__, "message": str(e)},
          }
        )

    # Durability boundary for the qb_external_id markers. The session stays
    # tenant-scoped across it: `extensions_session` re-binds search_path on
    # every transaction.
    session.commit()

    if failed_events:
      raise WritebackFailed(failed_events)

    return len(drafts_to_publish)

  def _preflight_bs_check(
    self,
    session: Session,
    period_start,
    period_end,
    entity_id: str,
  ) -> None:
    row = session.execute(
      text("""
        SELECT
          COALESCE(SUM(li.debit_amount), 0)  AS total_debit,
          COALESCE(SUM(li.credit_amount), 0) AS total_credit
        FROM line_items li
        JOIN entries e ON e.id = li.entry_id
        WHERE e.entity_id = :entity_id
          AND e.posting_date >= :period_start
          AND e.posting_date <= :period_end
          AND e.status IN ('draft', 'posted')
      """),
      {
        "entity_id": entity_id,
        "period_start": period_start,
        "period_end": period_end,
      },
    ).fetchone()
    total_debit = int(row.total_debit) if row else 0
    total_credit = int(row.total_credit) if row else 0
    if total_debit != total_credit:
      raise UnbalancedLedgerError(total_debit, total_credit)

  def _evaluate_schedule_rules_in_period(
    self,
    session: Session,
    *,
    period_start,
    period_end,
    actor_id: str,
    entity_id: str,
  ) -> tuple[dict[str, int] | None, tuple[str, ...]]:
    """Evaluate rules on each of the entity's schedules with facts in the
    period.

    Returns (rule_summary, evaluated_structure_ids). An engine exception is
    logged and skipped; it never fails the close.
    """
    from robosystems.operations.information_block.rules.engine import (
      evaluate_rules_for_structure,
    )

    # Unqualified table names: relies on the tenant search_path.
    structure_ids = (
      session.execute(
        text(
          """
          SELECT DISTINCT s.id
          FROM structures s
          JOIN facts f ON f.structure_id = s.id
          WHERE s.block_type = 'schedule'
            AND f.entity_id = :entity_id
            AND f.fact_scope = 'in_scope'
            AND f.period_end >= :period_start
            AND f.period_end <= :period_end
          """
        ),
        {
          "entity_id": entity_id,
          "period_start": period_start,
          "period_end": period_end,
        },
      )
      .scalars()
      .all()
    )

    if not structure_ids:
      return None, ()

    tally: dict[str, int] = {"pass": 0, "fail": 0, "error": 0, "skipped": 0}
    for sid in structure_ids:
      try:
        # Savepoint: a database error in rule writes must not abort the
        # close's transaction after the QB markers committed.
        with session.begin_nested():
          rows = evaluate_rules_for_structure(
            session,
            sid,
            period_start=period_start,
            period_end=period_end,
            created_by=actor_id,
          )
      except Exception as exc:
        logger.warning(f"Rule eval failed for structure {sid} during close: {exc}")
        continue
      for row in rows:
        tally[row.status] = tally.get(row.status, 0) + 1

    return tally, tuple(structure_ids)

  @staticmethod
  def _audit_note(
    note: str | None,
    *,
    allow_stale_sync: bool,
    stranded_overridden_count: int = 0,
    reconciling_overridden_count: int = 0,
    unposted_overridden_count: int = 0,
    unreconciled_overridden_count: int = 0,
    schedule_mismatch_overridden: list[str] | None = None,
    unexplained_overridden: list[str] | None = None,
    held_overridden_count: int = 0,
    shadow_findings: tuple[str, ...] | None = None,
  ) -> str | None:
    """Append a marker to the audit note for each overridden close gate, or
    for a shadow close, which overrides none and enforces none."""
    suffixes: list[str] = []
    if shadow_findings is not None:
      listed = ", ".join(shadow_findings) if shadow_findings else "none"
      suffixes.append(
        f"[shadow close — nothing posted or published; findings: {listed}]"
      )
    if allow_stale_sync:
      suffixes.append("[sync gate overridden — allow_stale_sync=true]")
    if stranded_overridden_count > 0:
      suffixes.append(
        "[stranded-obligation gate overridden — "
        f"{stranded_overridden_count} undrafted obligation(s) omitted]"
      )
    if reconciling_overridden_count > 0:
      suffixes.append(
        "[reconciling-item gate overridden — "
        f"{reconciling_overridden_count} unresolved item(s) left undecided]"
      )
    if unposted_overridden_count > 0:
      suffixes.append(
        "[unposted-source-event gate overridden — "
        f"{unposted_overridden_count} uncommitted event(s) left out of the period]"
      )
    if unreconciled_overridden_count > 0:
      suffixes.append(
        "[reconciliation gate overridden — "
        f"{unreconciled_overridden_count} reconciliation(s) not reconciled]"
      )
    if schedule_mismatch_overridden:
      suffixes.append(
        "[schedule gate overridden — closed with the ledger differing from "
        "its schedules: " + "; ".join(schedule_mismatch_overridden) + "]"
      )
    if held_overridden_count > 0:
      suffixes.append(
        "[held-bank-line gate overridden — "
        f"{held_overridden_count} line(s) held out of a closed month left out]"
      )
    if unexplained_overridden:
      suffixes.append(
        "[residual gate overridden — left in the consolidated statements: "
        + "; ".join(unexplained_overridden)
        + "]"
      )
    if not suffixes:
      return note
    suffix = " ".join(suffixes)
    if note:
      return f"{note} {suffix}"
    return suffix


__all__ = [
  "SHADOW_FINDING_BLOCKERS",
  "CloseGateFailed",
  "PeriodAlreadyClosedError",
  "PeriodCloseError",
  "PeriodCloseResult",
  "PeriodCloseService",
  "PeriodNotFoundError",
  "UnbalancedLedgerError",
  "WritebackFailed",
]
