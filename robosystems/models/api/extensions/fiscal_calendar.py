"""Fiscal calendar request and response models.

The fiscal calendar tracks where a graph's books stand in their close
cadence — the system-maintained `closed_through` pointer and the
user-settable `close_target` pointer. These models cover the ledger-scoped
endpoints that read and mutate that state.
"""

from __future__ import annotations

from datetime import date, datetime

from pydantic import BaseModel, ConfigDict, Field

from robosystems.models.api.common import Cents

PERIOD_PATTERN = r"^\d{4}-(0[1-9]|1[0-2])$"


# ── Requests ───────────────────────────────────────────────────────────────


class InitializeLedgerRequest(BaseModel):
  """One-time setup for a graph's fiscal calendar.

  Creates the `FiscalCalendar` row, seeds `FiscalPeriod` rows from
  `earliest_data_period` (or 24 months ago) through the current month,
  and stamps periods on or before `closed_through` as already closed.
  Subsequent calls return 409 — there's no re-initialize.

  The two pointers it sets up:

  - `closed_through` (system-maintained): the latest period whose
    books are locked. Set on init for businesses with prior close
    history; null for a fresh start.
  - `close_target` (user-controlled): the goal date the user is
    closing toward. Set independently via `set-close-target`.
  """

  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity whose books this acts on, by id. Omit for the group "
      "parent — the single-entity default."
    ),
  )
  closed_through: str | None = Field(
    default=None,
    pattern=PERIOD_PATTERN,
    description=(
      "YYYY-MM period. Periods ≤ this date are treated as historical "
      "(already closed before the user joined). Set to null for a fresh "
      "business with no prior close state."
    ),
  )
  fiscal_year_start_month: int = Field(
    default=1,
    ge=1,
    le=12,
    description="Fiscal year start month (1-12). Defaults to calendar year.",
  )
  auto_seed_schedules: bool = Field(
    default=False,
    description=(
      "If true, run the SchedulerAgent to create schedules from historical "
      "BS activity. NOT YET IMPLEMENTED — returns a warning in v1."
    ),
  )
  earliest_data_period: str | None = Field(
    default=None,
    pattern=PERIOD_PATTERN,
    description=(
      "YYYY-MM period representing the earliest month that has transaction "
      "data. Used to create FiscalPeriod rows. Defaults to 24 months before "
      "the current month."
    ),
  )
  note: str | None = Field(
    default=None, description="Free-form note attached to the audit event"
  )

  model_config = ConfigDict(
    extra="forbid",
    json_schema_extra={
      "examples": [
        {"closed_through": None, "fiscal_year_start_month": 1},
        {
          "closed_through": "2025-12",
          "fiscal_year_start_month": 1,
          "earliest_data_period": "2024-01",
          "note": "Migrating from QuickBooks; 2025 already closed there.",
        },
        {
          "closed_through": "2026-03",
          "fiscal_year_start_month": 7,
          "note": "FY runs July–June.",
        },
      ]
    },
  )


class ChangeCalendarStartRequest(BaseModel):
  """Move where an entity's calendar starts, before its first close.

  Earlier adds open months back to `first_open_period`, for history that
  predates the start (a bank feed's backfill, a cutover moved earlier).
  Later removes empty leading months. Refused once any month has closed,
  and when moving later would drop months that hold entries or unposted
  source lines.
  """

  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity whose books this acts on, by id. Omit for the group "
      "parent — the single-entity default."
    ),
  )
  first_open_period: str = Field(
    ...,
    pattern=PERIOD_PATTERN,
    description="YYYY-MM: the new first month of the calendar, open.",
  )
  note: str | None = Field(
    default=None, description="Free-form note attached to the audit event"
  )


class SetCloseTargetRequest(BaseModel):
  """Set the user-controlled goal period the books should close through.

  The close target drives the catch-up sequence (every period between
  `closed_through` and `close_target` becomes a candidate for
  closing) and is auto-advanced when reached. Independent from
  `closed_through`: setting a target doesn't close anything — call
  `close-period` for that.
  """

  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity whose books this acts on, by id. Omit for the group "
      "parent — the single-entity default."
    ),
  )
  period: str = Field(
    ...,
    pattern=PERIOD_PATTERN,
    description="Target period in YYYY-MM format. Must be > current `closed_through`.",
  )
  note: str | None = Field(
    default=None, description="Free-form note attached to the audit event"
  )

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {"period": "2026-03"},
        {
          "period": "2026-12",
          "note": "Year-end target — accelerated close required.",
        },
      ]
    }
  )


class ClosePeriodRequest(BaseModel):
  """Lock a single fiscal period — the final commit action of close.

  Closes the next period in the catch-up sequence (must be exactly
  `closed_through + 1` — sequence violations get rejected). Posts
  draft entries, runs balance-sheet equation check, advances
  `closed_through` by one, and auto-advances `close_target` if
  this close caught up to it. Operation rejects with 422 + structured
  `blockers` when gates fail (sync stale, draft entries unbalanced,
  etc).

  `period` is supplied separately on the wire — pass it as part of
  the operation's request body. The path identifies the graph; the
  body identifies the period.
  """

  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity whose books this acts on, by id. Omit for the group "
      "parent — the single-entity default."
    ),
  )
  note: str | None = Field(
    default=None, description="Free-form note attached to the close event"
  )
  allow_stale_sync: bool = Field(
    default=False,
    description=(
      "Override the sync-currency gate. Only use when you have manually "
      "verified that the source data for the period is complete."
    ),
  )
  allow_stranded_obligations: bool = Field(
    default=False,
    description=(
      "Override the stranded-obligation gate — close even though matured "
      "classified obligations have no drafted closing entry, knowingly "
      "omitting those adjusting entries from the period. Prefer running "
      "promote-obligations with dispatch_handlers=true (which drafts "
      "them) or voiding the obligations instead. The override is "
      "recorded in the close audit note."
    ),
  )
  allow_reconciling_items: bool = Field(
    default=False,
    description=(
      "Override the reconciling-item gate — close even though posted events "
      "in the period are still flagged as changed in the source system, "
      "leaving those differences undecided. The next sync will still report "
      "them, and the statements stamped by this close may disagree with the "
      "source. Prefer resolve-reconciling-item on each first. The override "
      "is recorded in the close audit note."
    ),
  )
  allow_unposted_source_events: bool = Field(
    default=False,
    description=(
      "Override the unposted-source-event gate — close even though source "
      "events dated in the period (bank-feed lines, QuickBooks transactions "
      "whose automatic posting failed) were never committed. Once the period "
      "closes they cannot post into it, so the stamped statements leave them "
      "out. Prefer classifying and committing, or voiding, each first. The "
      "override is recorded in the close audit note."
    ),
  )
  allow_unreconciled_accounts: bool = Field(
    default=False,
    description=(
      "Override the reconciliation gates — close even though a reconciliation "
      "the close waits on is not reconciled for the period, or was never "
      "compared for it, or an account's ledger balance differs from what its "
      "schedules say (schedule_mismatches). The books are then closed without "
      "that check. Prefer refresh-reconciliations and clearing what it "
      "reports first. The override, with each schedule difference, is "
      "recorded in the close audit note."
    ),
  )
  allow_schedule_mismatches: bool = Field(
    default=False,
    description=(
      "Override the schedule gate only: close even though an account's "
      "ledger balance differs from what its schedules say "
      "(schedule_mismatches), as when a balance predates its schedules. "
      "Every reconciliation the close waits on is still required, which "
      "allow_unreconciled_accounts would lift as well. Each difference is "
      "recorded in the close audit note."
    ),
  )
  allow_held_bank_lines: bool = Field(
    default=False,
    description=(
      "Override the held-bank-line gate — close even though bank lines a sync "
      "held out of an earlier, closed month (dated there, arriving after it "
      "closed) are still undecided. Each is recorded as decided by this close "
      "and stops blocking; none posts. Prefer reopening the month they are "
      "dated in, which gives them back to classify and commit. The override "
      "is recorded in the close audit note."
    ),
  )
  allow_unexplained_residuals: bool = Field(
    default=False,
    description=(
      "On the consolidation entity, the group close: close even though a "
      "residual or an intercompany disagreement is left unexplained. Its "
      "difference stays in the consolidated statements. Prefer correcting "
      "the books or posting the explaining entry with its basis. The "
      "override, and each item it closed over, is recorded in the close "
      "audit note."
    ),
  )


class ReopenPeriodRequest(BaseModel):
  """Un-lock a closed period for adjustment.

  Only the current `closed_through` can be reopened, and doing so
  decrements it by one; reaching an earlier month means reopening
  backwards one month at a time, since later closed months carry
  statements stamped from its numbers. The `reason` is required and
  captured in the audit log. Use sparingly — reopen invalidates
  downstream artifacts that trusted the closed state (reports, shared
  filings).
  """

  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity whose books this acts on, by id. Omit for the group "
      "parent — the single-entity default."
    ),
  )
  reason: str = Field(
    ...,
    min_length=1,
    description="Required reason for the reopen (captured in audit log)",
  )
  note: str | None = Field(default=None, description="Additional free-form note")


class BackfillPlanHistoryRequest(BaseModel):
  """Compile monthly statement history behind the close boundary.

  Extends the fiscal calendar backward (seeding any missing
  `FiscalPeriod` rows as baseline-closed) and restamps each closed
  month that lacks canonical statement FactSets by running the real
  reopen → reclose cycle — the same path a manual restamp takes, so
  balance validation, statement rules, and audit events all apply.
  Feeds the plan's monthly historical columns.

  Chunked: each call processes at most `max_periods` months (oldest
  first) and reports what's left in `remaining_periods` — loop until
  it comes back empty. Idempotent: months that already have canonical
  sets are never touched, so re-running is safe (`restamp=true`
  deliberately trades this away to re-derive existing sets).

  The backfill never reaches past the tenant's earliest ledger data —
  `start_period` is clamped to the first month with entries.
  """

  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity whose books this acts on, by id. Omit for the group "
      "parent — the single-entity default."
    ),
  )
  start_period: str | None = Field(
    default=None,
    pattern=PERIOD_PATTERN,
    description=(
      "YYYY-MM period to backfill from. Clamped to the earliest month "
      "with ledger data; defaults to that month when omitted. Must be "
      "on or before `closed_through`."
    ),
  )
  max_periods: int = Field(
    default=12,
    ge=1,
    le=24,
    description=(
      "Maximum months to restamp in this call. Each month runs a full "
      "reopen → reclose cycle; keep chunks modest and loop on "
      "`remaining_periods`."
    ),
  )
  allow_stale_sync: bool = Field(
    default=False,
    description=(
      "Override the sync-currency gate on each reclose. Historical "
      "months predate the last sync in the normal case, so this is "
      "rarely needed."
    ),
  )
  allow_stranded_obligations: bool = Field(
    default=False,
    description=(
      "Override the stranded-obligation gate on each reclose. Only "
      "needed when a matured classified obligation without a drafted "
      "entry exists inside the backfill window and you have decided "
      "not to draft or void it first."
    ),
  )
  allow_reconciling_items: bool = Field(
    default=False,
    description=(
      "Override the reconciling-item gate on each reclose. Only needed "
      "when an event inside the backfill window is still flagged as "
      "changed upstream and you have decided not to resolve it first."
    ),
  )
  allow_unposted_source_events: bool = Field(
    default=False,
    description=(
      "Override the unposted-source-event gate on each reclose. Only needed "
      "when a source event inside the backfill window was never committed "
      "and you have decided not to commit or void it first."
    ),
  )
  allow_unreconciled_accounts: bool = Field(
    default=False,
    description=(
      "Override the reconciliation gates on each reclose. Needed when a month "
      "inside the backfill window has a reconciliation the close waits on "
      "that was never compared for it, which is every month closed before "
      "the reconciliation existed, or an account that differs from its "
      "schedules at that month's end."
    ),
  )
  allow_unexplained_residuals: bool = Field(
    default=False,
    description=(
      "Override the group close's residual gate on each reclose of the "
      "consolidation entity's months."
    ),
  )
  restamp: bool = Field(
    default=False,
    description=(
      "Also re-derive months that ALREADY have canonical statement "
      "sets (default: skip them). Use after an engine improvement "
      "changes what a stamp produces — each month reruns the full "
      "reopen → reclose cycle and replaces its sets. A restamp run is "
      "not self-resuming (every month in range stays a candidate); "
      "advance `start_period` between chunks."
    ),
  )
  note: str | None = Field(
    default=None, description="Free-form note attached to each close audit event"
  )

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {},
        {"start_period": "2019-07", "max_periods": 12},
        {"restamp": True, "start_period": "2024-08", "max_periods": 12},
      ]
    }
  )


# ── Responses ──────────────────────────────────────────────────────────────


class FiscalPeriodSummary(BaseModel):
  """One fiscal period row — header view used in calendar listings.

  Status lifecycle: `open` → `closing` → `closed`. `closing`
  is the transient state during a close run; `closed_at` stamps when
  the lock landed.
  """

  name: str = Field(..., description="Period name (YYYY-MM)")
  start_date: date
  end_date: date
  status: str = Field(..., description="'open' | 'closing' | 'closed'")
  closed_at: datetime | None = None
  has_close_receipt: bool = Field(
    default=False,
    description=(
      "Whether this period carries a close receipt. A flag rather than the "
      "receipt itself keeps the calendar listing compact; fetch the receipt "
      "from `get-period-close-status` for the period. False on open periods "
      "and on periods closed before receipts shipped."
    ),
  )


class PendingObligationDetailResponse(BaseModel):
  """One pending schedule-derived obligation blocking close.

  Surfaced on `FiscalCalendarResponse` when `pending_obligations` is in
  the blockers list so callers can name which schedules to promote.
  """

  event_id: str
  schedule_id: str | None = None
  schedule_name: str | None = None
  period: str = Field(..., description="Period in YYYY-MM format")


class FiscalCalendarResponse(BaseModel):
  """Current fiscal calendar state for one entity of a graph."""

  graph_id: str
  entity_id: str | None = Field(
    default=None, description="The entity whose calendar this is."
  )
  fiscal_year_start_month: int
  closed_through: str | None = Field(
    default=None,
    description="Latest closed period (YYYY-MM), or null if nothing closed",
  )
  close_target: str | None = Field(
    default=None, description="Target period the user wants closed through (YYYY-MM)"
  )
  gap_periods: int = Field(
    default=0,
    description=(
      "Number of periods between closed_through and close_target (inclusive "
      "of close_target). 0 means caught up."
    ),
  )
  catch_up_sequence: list[str] = Field(
    default_factory=list,
    description="Ordered list of periods that a close run would process",
  )
  closeable_now: bool = Field(
    default=False,
    description=(
      "Whether the next period in the catch-up sequence passes all closeable gates"
    ),
  )
  blockers: list[str] = Field(
    default_factory=list,
    description=(
      "Structured blocker codes when closeable_now is False: "
      "'sequence_violation', 'period_incomplete', 'sync_stale', "
      "'calendar_not_initialized', 'period_already_closed', "
      "'pending_obligations', 'stranded_obligations', "
      "'reconciling_items', 'unposted_source_events', "
      "'unreconciled_accounts', 'schedule_mismatches', 'unmapped_accounts', "
      "'held_bank_lines', 'settlements_off_account'; on the "
      "consolidation entity, whose close is "
      "the group's, also 'entity_open', 'adjustments_unposted', "
      "'residual_unexplained', 'consolidated_does_not_foot'"
    ),
  )
  # Populated only when the matching code is in `blockers`.
  pending_obligation_count: int = Field(
    default=0,
    description=(
      "Number of pending schedule_entry_due events blocking close. Non-zero "
      "only when `pending_obligations` is in `blockers`."
    ),
  )
  pending_obligation_sample: list[PendingObligationDetailResponse] = Field(
    default_factory=list,
    description=(
      "Sample of up to 5 pending obligations (schedule_id, schedule_name, "
      "period, event_id) ordered by occurred_at. Use `list-event-blocks` "
      "with event_type=schedule_entry_due&status=pending for the full set."
    ),
  )
  earliest_pending_period: str | None = Field(
    default=None,
    description=(
      "Earliest period (YYYY-MM) with a pending obligation blocking close. "
      "Null when no pending_obligations blocker is active."
    ),
  )
  sync_stale_days: int | None = Field(
    default=None,
    description=(
      "Days the most recent sync is stale relative to the period to close. "
      "Populated only when `sync_stale` is in `blockers` and last_sync_at "
      "exists (null when there's a connection but no sync has ever run)."
    ),
  )
  stranded_obligation_count: int = Field(
    default=0,
    description=(
      "Matured schedule_entry_due events already at 'classified' with no "
      "drafted closing entry for their (schedule, period) — adjusting "
      "entries a close would silently omit. Resolve by running "
      "promote-obligations with dispatch_handlers=true (which reaches "
      "them) or voiding the obligation."
    ),
  )
  stranded_obligation_sample: list[PendingObligationDetailResponse] = Field(
    default_factory=list,
    description=(
      "Sample of up to 5 stranded obligations (schedule_id, schedule_name, "
      "period, event_id) ordered by occurred_at."
    ),
  )
  reconciling_item_count: int = Field(
    default=0,
    description=(
      "Posted events in or before this period whose source payload changed "
      "afterwards and that nobody has dispositioned — differences between "
      "the books and the source system. Resolve each with "
      "resolve-reconciling-item, or close over them knowingly with "
      "allow_reconciling_items."
    ),
  )
  reconciling_item_sample: list[str] = Field(
    default_factory=list,
    description=(
      "Source identifiers (or event ids) of up to 5 unresolved reconciling "
      "items, so the blocker names what is holding the close."
    ),
  )
  unposted_source_event_count: int = Field(
    default=0,
    description=(
      "Source events dated in this period that were never committed: bank-feed "
      "lines still captured or classified, and QuickBooks transactions whose "
      "automatic posting failed. Commit or void each, or close over them "
      "knowingly with allow_unposted_source_events."
    ),
  )
  unposted_source_event_sample: list[str] = Field(
    default_factory=list,
    description=(
      "Source identifiers (or event ids) of up to 5 unposted source events, "
      "so the blocker names what is holding the close."
    ),
  )
  held_bank_line_count: int = Field(
    default=0,
    description=(
      "Bank lines a sync held out of an earlier, closed month — dated there, "
      "arriving after it closed — that no close has decided on. They block "
      "the next close: reopen the month they are dated in, which gives them "
      "back to post, or close over them knowingly with allow_held_bank_lines. "
      "Listed by list-event-blocks with status='voided' and "
      "void_reason 'feed_in_closed_month'."
    ),
  )
  held_bank_line_sample: list[str] = Field(
    default_factory=list,
    description=(
      "Up to 5 held lines, oldest first, as 'date: description amount "
      "[event id]', so the blocker names what is holding the close."
    ),
  )
  unreconciled_account_count: int = Field(
    default=0,
    description=(
      "Reconciliations the close waits on that are not reconciled for this "
      "period, including any never compared for it. Run "
      "refresh-reconciliations and clear what it reports, release one with "
      "set-reconciliation-policy, or close over them knowingly with "
      "allow_unreconciled_accounts."
    ),
  )
  unreconciled_account_sample: list[str] = Field(
    default_factory=list,
    description=(
      "Name and status of up to 5 of those reconciliations, so the blocker "
      "names what is holding the close."
    ),
  )
  schedule_mismatch_count: int = Field(
    default=0,
    description=(
      "Accounts a schedule carries a balance on (a prepaid, accumulated "
      "depreciation, an asset's cost, a loan) whose ledger balance at the "
      "period end, as the close will leave it, differs to the cent from what "
      "the schedules say. Correct the books or the schedule "
      "(preview-reconciliations with method 'schedule_register' shows each "
      "side), give the account a schedule reconciliation the close waits on, "
      "or close over them knowingly with allow_schedule_mismatches. "
      "An account with a schedule reconciliation the close already waits on, "
      "or one released with set-reconciliation-policy, is left to that "
      "reconciliation."
    ),
  )
  schedule_mismatch_sample: list[str] = Field(
    default_factory=list,
    description=(
      "Up to 5 of those accounts, largest difference first, as 'account: "
      "ledger X, schedules Y, difference Z (schedule names)', so the blocker "
      "names what is holding the close."
    ),
  )
  unmapped_account_count: int = Field(
    default=0,
    description=(
      "Accounts in this entity's chart with postings through the period that "
      "its mapping does not map to a reporting concept. Their balances are in "
      "no statement, so the month cannot be stated until each is mapped: "
      "suggest-mapping, then create-mapping-association. No override lifts it."
    ),
  )
  unmapped_account_sample: list[str] = Field(
    default_factory=list,
    description=(
      "Code and name of up to 5 of those accounts, so the blocker names what "
      "is holding the close."
    ),
  )
  settlement_off_account_count: int = Field(
    default=0,
    description=(
      "Payments that settle a bill or an invoice without posting to the "
      "account it stands on, so the document reads as paid while its balance "
      "stays and the amount is booked twice. Correct the payment's account, or "
      "clear the settlement with update-event-block (an empty "
      "discharges_event_id). No override lifts it."
    ),
  )
  settlement_off_account_sample: list[str] = Field(
    default_factory=list,
    description=(
      "Up to 5 of those payments, oldest first: the date, event id, what it "
      "settles and what it posts to the document's accounts."
    ),
  )
  group_open_entities: list[str] = Field(
    default_factory=list,
    description=(
      "The group close: the entities the month consolidates, the parent and "
      "its equity-method members included, that have not closed it. Close "
      "each first."
    ),
  )
  group_pending_adjustments: list[str] = Field(
    default_factory=list,
    description=(
      "The group close: the consolidating entries the consolidation entity "
      "neither holds nor has drafted, by kind and member, or what the engine "
      "left out and why. Run propose-consolidation-entries."
    ),
  )
  group_unexplained: list[str] = Field(
    default_factory=list,
    description=(
      "The group close: residuals and intercompany disagreements left "
      "unexplained. Correct the books or post the explaining entry, or close "
      "over them knowingly with allow_unexplained_residuals."
    ),
  )
  group_not_footing: list[str] = Field(
    default_factory=list,
    description=(
      "The group close: the consolidated balance sheet's and equity "
      "statement's validation failures for the month."
    ),
  )
  last_close_at: datetime | None = None
  initialized_at: datetime | None = None
  last_sync_at: datetime | None = Field(
    default=None,
    description="Most recent QB sync timestamp (if connected)",
  )
  periods: list[FiscalPeriodSummary] = Field(
    default_factory=list,
    description="Fiscal period rows for this graph",
  )


class InitializeLedgerResponse(BaseModel):
  fiscal_calendar: FiscalCalendarResponse
  periods_created: int = Field(
    default=0, description="Number of FiscalPeriod rows created by initialization"
  )
  warnings: list[str] = Field(
    default_factory=list,
    description="Non-fatal warnings (e.g., auto_seed_schedules not implemented)",
  )


class ChangeCalendarStartResponse(BaseModel):
  fiscal_calendar: FiscalCalendarResponse
  periods_created: int = Field(
    default=0, description="Open FiscalPeriod rows added by moving the start earlier"
  )
  periods_removed: int = Field(
    default=0, description="Empty FiscalPeriod rows removed by moving the start later"
  )


class ClosePeriodResponse(BaseModel):
  """Response from a single-period close operation."""

  fiscal_calendar: FiscalCalendarResponse
  period: str
  entries_posted: int = Field(
    default=0,
    description=(
      "Total draft entries the close transitioned to posted, across both "
      "post paths (QB pre-publish + local bulk transition). See "
      "entries_published_to_qb / entries_posted_locally for the split."
    ),
  )
  entries_published_to_qb: int = Field(
    default=0,
    description=(
      "Drafts published to QuickBooks by the close's pre-publish step "
      "(each is promoted to posted at publish time)."
    ),
  )
  entries_posted_locally: int = Field(
    default=0,
    description=(
      "Drafts posted by the local bulk transition (entries that don't "
      "publish to QuickBooks, e.g. native-only graphs or local-only "
      "sources)."
    ),
  )
  target_auto_advanced: bool = Field(
    default=False,
    description="Whether close_target was auto-advanced because it was reached",
  )
  rule_summary: dict[str, int] | None = Field(
    default=None,
    description=(
      "Aggregated rule-eval outcome across every schedule Structure with "
      "facts in the closed period — keys: pass/fail/error/skipped. None when "
      "no schedules had facts in the period (auto-run on close)."
    ),
  )
  evaluated_structure_ids: list[str] = Field(
    default_factory=list,
    description=(
      "ids of schedule Structures whose rules were evaluated during the "
      "close. Pairs with rule_summary."
    ),
  )
  statements_stamped: bool = Field(
    default=False,
    description=(
      "Whether the close stamped the period's canonical statement "
      "FactSets (the close-time pivot). False when the tenant hasn't "
      "set up reporting yet — see statement_stamp_note."
    ),
  )
  shadow: bool = Field(
    default=False,
    description=(
      "True when the close ran in shadow (the QuickBooks connection's "
      "write_policy is 'shadow'): nothing was written to QuickBooks, nothing "
      "posted, the in-window drafts were shadowed, and the gates that would "
      "have blocked the close are in gate_findings."
    ),
  )
  entries_shadowed: int = Field(
    default=0,
    description=(
      "Drafts a shadow close took as expectations (status 'shadowed') "
      "instead of posting. Always 0 outside shadow."
    ),
  )
  gate_findings: list[str] = Field(
    default_factory=list,
    description=(
      "Blocker codes a shadow close recorded instead of enforcing: "
      "sync_stale, pending_obligations, stranded_obligations, "
      "reconciling_items, unposted_source_events, unreconciled_accounts, "
      "schedule_mismatches, unmapped_accounts, held_bank_lines, "
      "settlements_off_account. Empty outside shadow."
    ),
  )
  gate_finding_counts: dict[str, int] = Field(
    default_factory=dict,
    description=(
      "Each finding's size: days stale for sync_stale, a count for the rest."
    ),
  )
  statement_stamp_note: str | None = Field(
    default=None,
    description=(
      "Soft-skip reason when statements_stamped is false: "
      "no_coa_mapping | no_entity | no_statement_structures | no_taxonomy."
    ),
  )
  stamped_statement_sets: dict[str, str] = Field(
    default_factory=dict,
    description=(
      "structure_id -> fact_set_id for every canonical statement FactSet "
      "minted by this close (report_id NULL; replaced on reclose)."
    ),
  )
  statement_rule_summary: dict[str, int] | None = Field(
    default=None,
    description=(
      "Aggregated statement-rule verification outcome across the stamped "
      "structures — keys: pass/fail/error/skipped. None when no statement "
      "rules exist. Distinct from rule_summary (the schedule-rule pass)."
    ),
  )


class BackfillPeriodOutcome(BaseModel):
  """Per-month result of a plan-history backfill pass."""

  period: str = Field(..., description="The month, in YYYY-MM")
  status: str = Field(
    ...,
    description=(
      "stamped: reopen → reclose completed. skipped_drafts: the month "
      "holds draft entries the backfill refuses to post — review via "
      "list-period-drafts, then close-period or re-run. failed: the "
      "reclose raised; processing halted (see detail)."
    ),
  )
  statements_stamped: bool = Field(
    default=False,
    description=(
      "Whether the reclose stamped canonical statement FactSets. False "
      "with a statement_stamp_note soft-skip when reporting isn't set up."
    ),
  )
  statement_stamp_note: str | None = Field(
    default=None, description="Soft-skip reason when statements_stamped is false"
  )
  statement_rule_summary: dict[str, int] | None = Field(
    default=None,
    description=(
      "Statement-rule verification tally for the month's stamped sets "
      "(pass/fail/error/skipped); None when no rules ran."
    ),
  )
  detail: str | None = Field(
    default=None, description="Human-readable detail for skipped/failed months"
  )


class BackfillPlanHistoryResponse(BaseModel):
  """Response from one chunked plan-history backfill call."""

  fiscal_calendar: FiscalCalendarResponse
  earliest_available_period: str = Field(
    ...,
    description="First month with ledger data — the hard floor for backfill",
  )
  effective_start_period: str = Field(
    ...,
    description=("The start actually used after clamping to earliest_available_period"),
  )
  closed_through: str = Field(
    ..., description="The close boundary the backfill runs up to (inclusive)"
  )
  period_rows_created: int = Field(
    default=0,
    description=(
      "FiscalPeriod rows seeded (baseline-closed) for months the calendar "
      "didn't cover yet"
    ),
  )
  processed: list[BackfillPeriodOutcome] = Field(
    default_factory=list,
    description="Months this call attempted, oldest first",
  )
  remaining_periods: list[str] = Field(
    default_factory=list,
    description=(
      "Months still lacking canonical statement sets that this call did "
      "not attempt (beyond max_periods, or after a failure halt). Loop "
      "until empty."
    ),
  )


# ── Draft review (read-only) ──────────────────────────────────────────────


class DraftLineItem(BaseModel):
  """A single line item within a draft entry."""

  line_item_id: str
  element_id: str
  element_code: str | None = None
  element_name: str
  debit_amount: Cents = Field(..., description="Debit amount in cents")
  credit_amount: Cents = Field(..., description="Credit amount in cents")
  description: str | None = None


class DraftEntryResponse(BaseModel):
  """A single draft entry with full line item detail for review."""

  entry_id: str
  posting_date: date
  type: str = Field(..., description="Entry type (e.g., 'closing', 'adjusting')")
  memo: str | None = None
  provenance: str | None = Field(
    default=None,
    description=(
      "Where the entry came from (ENTRY_PROVENANCE_VALUES): source_sync, "
      "ai_generated, manual_entry, schedule_derived, system_computed, event_handler"
    ),
  )
  source_structure_id: str | None = Field(
    default=None, description="Schedule structure that generated this entry (if any)"
  )
  source_structure_name: str | None = Field(
    default=None, description="Human-readable name of the source schedule"
  )
  line_items: list[DraftLineItem]
  total_debit: Cents = Field(..., description="Sum of debit amounts in cents")
  total_credit: Cents = Field(..., description="Sum of credit amounts in cents")
  balanced: bool = Field(..., description="True if total_debit == total_credit")
  will_publish_to_qb: bool = Field(
    default=False,
    description=(
      "True if closing the period will publish this draft to QuickBooks — "
      "i.e. the graph has a qb_authoritative/hybrid QB connection AND this "
      "is an RL-originated draft (schedule/manual) not already in QB. False "
      "means it posts locally only."
    ),
  )
  close_disposition: str = Field(
    default="post",
    description=(
      "What the close does with this draft: 'publish' writes it to "
      "QuickBooks, 'post' posts it locally, 'shadow' takes it as an "
      "expectation with nothing written or posted (a shadow connection)."
    ),
  )


class PeriodDraftsResponse(BaseModel):
  """All draft entries for a fiscal period, ready for review before close."""

  period: str = Field(..., description="YYYY-MM period name")
  period_start: date
  period_end: date
  draft_count: int
  total_debit: Cents = Field(..., description="Sum across all drafts, in cents")
  total_credit: Cents = Field(..., description="Sum across all drafts, in cents")
  all_balanced: bool = Field(
    ..., description="True if every draft entry has debit == credit"
  )
  qb_writeback_connection_id: str | None = Field(
    default=None,
    description=(
      "Id of the QuickBooks connection these drafts publish to on close, or "
      "null when the graph has no qb_authoritative/hybrid QB connection (the "
      "drafts post locally only)."
    ),
  )
  qb_write_policy: str | None = Field(
    default=None,
    description=(
      "write_policy of the publishing QB connection ('qb_authoritative' / "
      "'hybrid'), 'shadow' when the connection runs in shadow, or null when "
      "there is no write-back connection."
    ),
  )
  qb_publish_count: int = Field(
    default=0,
    description="Number of drafts that will publish to QuickBooks on close.",
  )
  local_only_count: int = Field(
    default=0,
    description="Number of drafts that post locally only (no QB write-back).",
  )
  shadow: bool = Field(
    default=False,
    description=(
      "True when the connection runs in shadow: the close writes nothing to "
      "QuickBooks and posts nothing; every draft becomes a shadowed "
      "expectation compared with what QuickBooks holds."
    ),
  )
  shadowed_count: int = Field(
    default=0,
    description="Number of drafts the close will shadow (all of them, in shadow).",
  )
  drafts: list[DraftEntryResponse]
