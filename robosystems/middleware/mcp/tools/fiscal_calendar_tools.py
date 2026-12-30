"""Fiscal calendar MCP tools: get-fiscal-calendar, initialize-fiscal-calendar,
change-calendar-start, close-period, reopen-period, backfill-plan-history.

Set-close-target stays REST-only: auto-advance makes it unnecessary in a
normal close.
"""

import asyncio
from typing import Any

from sqlalchemy.exc import SQLAlchemyError

from robosystems.db.extensions import extensions_session
from robosystems.db.platform import platform_session as _platform_session
from robosystems.logger import logger
from robosystems.middleware.mcp.tools._gate import (
  MCPExtensionGateError,
  require_graph_extension_mcp,
)
from robosystems.middleware.operations import run_off_loop
from robosystems.models.api.extensions.fiscal_calendar import (
  BackfillPlanHistoryRequest,
  ChangeCalendarStartRequest,
  InitializeLedgerRequest,
)
from robosystems.operations.locking import RowLockedError
from robosystems.operations.roboledger.commands.fiscal_calendar import (
  PeriodNotClosedError,
  PeriodNotFoundInLedgerError,
  ReopenOrderError,
)
from robosystems.operations.roboledger.commands.fiscal_calendar import (
  change_calendar_start as ops_change_calendar_start,
)
from robosystems.operations.roboledger.commands.fiscal_calendar import (
  initialize_ledger as ops_initialize_ledger,
)
from robosystems.operations.roboledger.commands.fiscal_calendar import (
  reopen_period as ops_reopen_period,
)
from robosystems.operations.roboledger.entity_scope import (
  EntityNotInGraphError,
  NoEntityError,
  find_entity_id,
)
from robosystems.operations.roboledger.fiscal_calendar import (
  CloseGateFailed,
  FiscalCalendarError,
  FiscalCalendarService,
)
from robosystems.operations.roboledger.fiscal_calendar.close_outcomes import (
  close_error_payload,
)
from robosystems.operations.roboledger.fiscal_calendar.close_service import (
  gate_refusal,
)
from robosystems.operations.roboledger.fiscal_calendar.qb_writeback import (
  shadow_close_for_entity,
)
from robosystems.operations.roboledger.fiscal_calendar.service import (
  CalendarAlreadyInitializedError,
  CalendarStartBlockedError,
  CalendarStartLockedError,
  InvalidCloseTargetError,
)
from robosystems.operations.roboledger.reads.fiscal_calendar import (
  build_fiscal_calendar_response,
  entity_sync_state,
)

from ._errors import database_failure
from .constants import ENTITY_ID_ARGUMENT


def _calendar_dict(session, graph_id: str, calendar, service) -> dict[str, Any]:
  """The shared response plus `has_sync_connection`, which only MCP carries."""
  with _platform_session() as platform_db:
    has_sync, last_sync_at = entity_sync_state(
      session, platform_db, graph_id, str(calendar.entity_id)
    )
  response = build_fiscal_calendar_response(
    session, graph_id, calendar, has_sync, last_sync_at, service
  )
  payload = response.model_dump(mode="json")
  payload["has_sync_connection"] = has_sync
  return payload


# ────────────────────────────────────────────────────────────────────────────
# get-fiscal-calendar
# ────────────────────────────────────────────────────────────────────────────


class GetFiscalCalendarTool:
  """Read the current fiscal calendar state for a graph."""

  def __init__(self, graph_client):
    self.client = graph_client

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "get-fiscal-calendar",
      "description": """Get the current fiscal calendar state — what period is next to close, what's blocking it.

**NEW TO THE CLOSE? Call `get-close-playbook` first** — it lays out the full tool sequence, the schedule-setup decisions, and the gotchas this tool's output assumes you know.

**WHEN TO USE:**
- At the START of every close session — check what period you're working on
- Before calling close-period — verify it will succeed (check `closeable_now`)
- To check catch-up state when a user is behind ("close the books — I'm 3 months behind")

**PARAMETERS:**
- entity_id (optional): the entity whose calendar to read; omit for the
  group parent. Each entity of the group closes on its own calendar

**RETURNS:**
- `entity_id`: the entity this calendar belongs to
- `closed_through`: latest period actually closed (YYYY-MM) or null if never closed
- `close_target`: the period the user wants closed through (YYYY-MM)
- `gap_periods`: number of periods between closed_through and close_target
- `catch_up_sequence`: ordered list of periods a close run would process
- `closeable_now`: true if the next period can be closed right now
- `blockers`: list of blocker codes if closeable_now is false:
  - `sequence_violation`: trying to close a non-sequential period
  - `period_incomplete`: the month hasn't ended yet (current month)
  - `sync_stale`: QB sync is older than the period end
  - `calendar_not_initialized`: fiscal calendar not yet set up
  - `pending_obligations`: matured schedule obligations not yet promoted
    (count + sample ride on the response)
  - `stranded_obligations`: matured obligations already classified but
    with no drafted closing entry — adjusting entries a close would
    silently omit (count + sample ride on the response)
  - `reconciling_items`: posted events whose source payload changed
    afterwards and that nobody has dispositioned (count + sample ride on
    the response)
    - resolve each with resolve-reconciling-item
  - `unposted_source_events`: source events dated in the period were
    never committed (inbox lines still captured or classified, or a
    QuickBooks transaction whose automatic posting failed) and cannot
    post into it once it closes — commit or void each (count + sample
    ride on the response)
  - `unreconciled_accounts`: a reconciliation the close waits on is not
    reconciled for the period, or was never compared for it (count +
    sample ride on the response)
    - run refresh-reconciliations
  - `schedule_mismatches`: an account a schedule carries a balance on (a
    prepaid, accumulated depreciation, an asset's cost, a loan) holds a
    different amount at the period end than its schedules say; correct
    the entry or the schedule (count + sample, with the ledger and
    schedule amounts, ride on the response)
    - preview-reconciliations with method `schedule_register` shows both
      sides
  - `unmapped_accounts`: an account with postings through the period that
    the chart's mapping does not map to a concept, so its balances are in
    no statement; nothing lifts this one (count + sample ride on the
    response)
    - map it with suggest-mapping and create-mapping-association
  - `held_bank_lines`: bank lines a sync held out of an earlier, closed
    month (dated there, arriving after it closed) that no close has decided
    on — reopen that month, which gives them back to post, or close over
    them with allow_held_bank_lines (count + sample ride on the response)
  - `settlements_off_account`: a payment settles a bill or an invoice but
    does not post to the account it stands on, so the amount is booked
    twice; nothing lifts this one (count + sample ride on the response)
    - correct the payment's account, or clear its settlement with
      update-event-block and an empty discharges_event_id
  - On the consolidation entity, whose close is the group's (each names
    its items in the matching `group_*` list):
    - `entity_open`: an entity the month consolidates has not closed it
    - `adjustments_unposted`: the month's consolidating entries are
      neither held nor drafted
      - run propose-consolidation-entries
    - `residual_unexplained`: a residual or intercompany disagreement is
      left
    - `consolidated_does_not_foot`: the consolidated balance sheet or
      equity statement fails its checks
- `last_sync_at`: most recent QB sync timestamp (null if no QB connection)
- `periods`: list of all fiscal period rows with status

**WORKFLOW:**
1. Call this first to orient yourself
2. If `closeable_now` is true, proceed with drafting
3. If blocked by `sync_stale`, tell user to sync QB first
4. If blocked by `period_incomplete`, tell user the month hasn't ended
5. If blocked by `pending_obligations` or `stranded_obligations`, run
   promote-obligations (dispatch_handlers=true) — it reaches both — then
   re-check
5b. If blocked by `reconciling_items`, work each with
   preview-reconciling-item then resolve-reconciling-item, then re-check
6. If `gap_periods > 1`, the user is behind — acknowledge and plan a catch-up

**NOTES:** Read-only — safe to call repeatedly, no side effects.""",
      "inputSchema": {
        "type": "object",
        "properties": {"entity_id": ENTITY_ID_ARGUMENT},
        "required": [],
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> Any:
    return await run_off_loop(self._execute_sync, arguments)

  def _execute_sync(self, arguments: dict[str, Any]) -> Any:
    graph_id = self.client.graph_id
    svc = FiscalCalendarService()

    try:
      with extensions_session(graph_id) as session:
        calendar = svc.get(session, graph_id, entity_id=arguments.get("entity_id"))
        if calendar is None:
          return {
            "error": "calendar_not_initialized",
            "message": (
              f"Fiscal calendar not initialized for graph {graph_id}. "
              "Set it up with initialize-fiscal-calendar (same entity_id) "
              "first."
            ),
          }
        return _calendar_dict(session, graph_id, calendar, svc)
    except SQLAlchemyError as exc:
      return database_failure("get-fiscal-calendar", exc)
    except Exception as exc:
      logger.warning(f"get-fiscal-calendar failed: {exc}")
      return {"error": str(exc)}


# ────────────────────────────────────────────────────────────────────────────
# initialize-fiscal-calendar
# ────────────────────────────────────────────────────────────────────────────

_PERIOD_ARGUMENT_PATTERN = r"^\d{4}-(0[1-9]|1[0-2])$"


class InitializeFiscalCalendarTool:
  """Set up an entity's fiscal calendar: where its books start."""

  def __init__(self, graph_client):
    self.client = graph_client

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "initialize-fiscal-calendar",
      "description": """Set up an entity's fiscal calendar — the one-time step before its first close.

**WHEN TO USE:**
- get-fiscal-calendar returns `calendar_not_initialized` for the entity
- A new subsidiary (create-entity) is about to keep books: after its chart
  (initialize-chart-of-accounts), before recording its opening balance

**THE DECISION — pass exactly one (ask the user if it is not clear):**
- `first_open_period`: the first month THESE books will close. Every month
  from it through the current month is created open, and the first close is
  that month. Use for new books, and for books cut over from another system
  at a month-end: the books start the month after the cutover, and the
  balance sheet on the cutover date is recorded with record-opening-balance,
  which dates it the day before the first month (e.g. balances as of
  2026-09-30 → first_open_period '2026-10'). Never earlier than needed:
  every open month before the one you want to close must be closed first,
  in order.
- `closed_through`: the last month already closed ELSEWHERE (QuickBooks, a
  prior system). Months on or before it are created closed — nothing can
  post into them — and the first close is the month after. Use when history
  is already in the ledger and was closed outside RoboLedger.

**PARAMETERS:**
- entity_id (optional): the entity whose calendar to set up; omit for the
  group parent. Each entity keeps its own calendar
- first_open_period / closed_through: YYYY-MM, exactly one (above)
- fiscal_year_start_month (optional, 1-12, default 1): every entity of a
  graph shares the group's month; a mismatch is refused
- note (optional): kept on the audit event

**RETURNS:** the new calendar (same shape as get-fiscal-calendar) and
`periods_created`.

**NOTES:** One-time — a second call returns `already_initialized` with the
existing calendar. To move the start afterwards, before the first close, use
change-calendar-start. Confirm the month with the user before calling.""",
      "inputSchema": {
        "type": "object",
        "properties": {
          "entity_id": ENTITY_ID_ARGUMENT,
          "first_open_period": {
            "type": "string",
            "description": (
              "YYYY-MM: the first month these books close (new or cut-over "
              "books). Exclusive with closed_through."
            ),
            "pattern": _PERIOD_ARGUMENT_PATTERN,
          },
          "closed_through": {
            "type": "string",
            "description": (
              "YYYY-MM: the last month already closed in another system. "
              "Exclusive with first_open_period."
            ),
            "pattern": _PERIOD_ARGUMENT_PATTERN,
          },
          "fiscal_year_start_month": {
            "type": "integer",
            "minimum": 1,
            "maximum": 12,
            "description": "Fiscal year start month (default 1, January).",
          },
          "note": {
            "type": "string",
            "description": "Optional note captured in the audit event",
          },
        },
        "required": [],
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> Any:
    return await run_off_loop(self._execute_sync, arguments)

  def _execute_sync(self, arguments: dict[str, Any]) -> Any:
    graph_id = self.client.graph_id

    try:
      require_graph_extension_mcp("roboledger", graph_id)
    except MCPExtensionGateError as exc:
      return {"error": exc.code, "message": exc.message}

    first_open = arguments.get("first_open_period")
    closed_through = arguments.get("closed_through")
    if bool(first_open) == bool(closed_through):
      return {
        "error": "start_required",
        "message": (
          "Pass exactly one of first_open_period (the first month these "
          "books close) or closed_through (the last month closed in another "
          "system). Ask the user which, and the month."
        ),
      }

    entity_id = arguments.get("entity_id")
    body = InitializeLedgerRequest(
      entity_id=entity_id,
      closed_through=closed_through,
      earliest_data_period=first_open,
      fiscal_year_start_month=int(arguments.get("fiscal_year_start_month", 1)),
      note=arguments.get("note"),
    )
    actor_id = getattr(self.client, "user_id", None) or f"mcp:{graph_id}"
    svc = FiscalCalendarService()

    try:
      with extensions_session(graph_id) as session, _platform_session() as platform_db:
        try:
          response, _warnings = ops_initialize_ledger(
            session,
            platform_db,
            graph_id,
            body,
            actor_id=actor_id,
            service=svc,
            entity_id=entity_id,
          )
        except CalendarAlreadyInitializedError as exc:
          session.rollback()
          existing = svc.get(session, graph_id, entity_id=entity_id)
          return {
            "error": "already_initialized",
            "message": str(exc),
            "fiscal_calendar": (
              _calendar_dict(session, graph_id, existing, svc) if existing else None
            ),
          }
        fc_payload = response.fiscal_calendar.model_dump(mode="json")
        has_sync, _ = entity_sync_state(
          session, platform_db, graph_id, fc_payload["entity_id"]
        )
        fc_payload["has_sync_connection"] = has_sync
        return {
          "periods_created": response.periods_created,
          "fiscal_calendar": fc_payload,
        }
    except InvalidCloseTargetError as exc:
      return {"error": "invalid_period", "message": str(exc)}
    except CalendarStartBlockedError as exc:
      return {
        "error": "calendar_start_blocked",
        "message": str(exc),
        "entries": exc.entries,
        "unposted_source_lines": exc.unposted,
      }
    except RowLockedError as exc:
      return {"error": "row_locked", "message": str(exc)}
    except (EntityNotInGraphError, NoEntityError) as exc:
      return {"error": "entity_not_found", "message": str(exc)}
    except FiscalCalendarError as exc:
      return {"error": "calendar_error", "message": str(exc)}
    except SQLAlchemyError as exc:
      return database_failure("initialize-fiscal-calendar", exc)


# ────────────────────────────────────────────────────────────────────────────
# change-calendar-start
# ────────────────────────────────────────────────────────────────────────────


class ChangeCalendarStartTool:
  """Move an entity's calendar start before its first close."""

  def __init__(self, graph_client):
    self.client = graph_client

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "change-calendar-start",
      "description": """Move where an entity's fiscal calendar starts — allowed only before its first close.

**WHEN TO USE:**
- Bank-feed or imported history predates the calendar's first month: its
  lines can only post through a close of their month, so the calendar has to
  reach back to them. Move the start earlier, then close forward in order
- The calendar was set up starting too early and its leading months are
  empty: move the start later

**PARAMETERS:**
- first_open_period (required): YYYY-MM, the new first month (open)
- entity_id (optional): the entity whose calendar to move; omit for the group
  parent
- note (optional): kept on the audit event

**RETURNS:** the calendar (same shape as get-fiscal-calendar) with
`periods_created` and `periods_removed`.

**NOTES:**
- Earlier adds open months from `first_open_period` up to the current start;
  later removes the leading months before it, refused when they hold any
  journal entry (drafts included) or unposted source line. Each move records
  a `start_changed` audit event
- Refused once any month of the calendar has closed (`calendar_start_locked`
  — history behind the close boundary is reopen-period territory, or is
  compiled as plan history), when moving later would drop activity
  (`calendar_start_blocked`, with the counts), and for a future month
  (`invalid_period`)""",
      "inputSchema": {
        "type": "object",
        "properties": {
          "first_open_period": {
            "type": "string",
            "description": "YYYY-MM: the new first month of the calendar.",
            "pattern": _PERIOD_ARGUMENT_PATTERN,
          },
          "entity_id": ENTITY_ID_ARGUMENT,
          "note": {
            "type": "string",
            "description": "Optional note captured in the audit event",
          },
        },
        "required": ["first_open_period"],
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> Any:
    return await run_off_loop(self._execute_sync, arguments)

  def _execute_sync(self, arguments: dict[str, Any]) -> Any:
    graph_id = self.client.graph_id

    try:
      require_graph_extension_mcp("roboledger", graph_id)
    except MCPExtensionGateError as exc:
      return {"error": exc.code, "message": exc.message}

    body = ChangeCalendarStartRequest(
      entity_id=arguments.get("entity_id"),
      first_open_period=arguments["first_open_period"],
      note=arguments.get("note"),
    )
    actor_id = getattr(self.client, "user_id", None) or f"mcp:{graph_id}"

    try:
      with extensions_session(graph_id) as session, _platform_session() as platform_db:
        response = ops_change_calendar_start(
          session,
          platform_db,
          graph_id,
          body,
          actor_id=actor_id,
          service=FiscalCalendarService(),
          actor_type="agent",
        )
        fc_payload = response.fiscal_calendar.model_dump(mode="json")
        has_sync, _ = entity_sync_state(
          session, platform_db, graph_id, fc_payload["entity_id"]
        )
        fc_payload["has_sync_connection"] = has_sync
        return {
          "periods_created": response.periods_created,
          "periods_removed": response.periods_removed,
          "fiscal_calendar": fc_payload,
        }
    except InvalidCloseTargetError as exc:
      return {"error": "invalid_period", "message": str(exc)}
    except CalendarStartLockedError as exc:
      return {"error": "calendar_start_locked", "message": str(exc)}
    except CalendarStartBlockedError as exc:
      return {
        "error": "calendar_start_blocked",
        "message": str(exc),
        "entries": exc.entries,
        "unposted_source_lines": exc.unposted,
      }
    except RowLockedError as exc:
      return {"error": "row_locked", "message": str(exc)}
    except (EntityNotInGraphError, NoEntityError) as exc:
      return {"error": "entity_not_found", "message": str(exc)}
    except FiscalCalendarError as exc:
      return {"error": "calendar_error", "message": str(exc)}
    except SQLAlchemyError as exc:
      return database_failure("change-calendar-start", exc)


# ────────────────────────────────────────────────────────────────────────────
# close-period
# ────────────────────────────────────────────────────────────────────────────


async def _await_operation(
  operation_id: str, budget_s: float, interval_s: float
) -> tuple[str, Any, float]:
  """Poll a worker operation until it ends or ``budget_s`` runs out.

  Returns ``(outcome, detail, waited_seconds)``: ``completed`` with the
  task's result, ``failed`` with its error message, ``cancelled``, or, still
  going, ``running`` or ``queued``. Losing sight of the operation reads as
  still going: it is running, and that is no reason to redo it.
  """
  from robosystems.middleware.sse.event_storage import (
    OperationStatus,
    get_event_storage,
  )

  storage = get_event_storage()
  # Wall-clock deadline, so a tiny interval still exhausts the budget.
  loop = asyncio.get_running_loop()
  deadline = loop.time() + budget_s
  started_at = loop.time()
  status = None
  while loop.time() < deadline:
    try:
      metadata = await storage.get_operation_metadata(operation_id)
    except Exception as exc:
      logger.warning("lost track of operation %s: %s", operation_id, exc, exc_info=True)
      break
    status = metadata.status if metadata else None
    if metadata and status == OperationStatus.COMPLETED:
      return "completed", metadata.result_data, round(loop.time() - started_at, 1)
    if metadata and status == OperationStatus.FAILED:
      return "failed", metadata.error_message, round(loop.time() - started_at, 1)
    if metadata and status == OperationStatus.CANCELLED:
      return "cancelled", None, round(loop.time() - started_at, 1)
    await asyncio.sleep(interval_s)
  outcome = "running" if status == OperationStatus.RUNNING else "queued"
  return outcome, None, round(loop.time() - started_at, 1)


class ClosePeriodTool:
  """Close a fiscal period — the final commit action of the close workflow."""

  def __init__(self, graph_client):
    self.client = graph_client

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "close-period",
      "description": """Close a fiscal period: post its drafts, lock it, and save its statements.

**WHEN TO USE:**
- Month-end: the step that posts a period's drafts and locks the period

**WHAT IT DOES (atomic):**
1. Validates closeable gates (sequence, period complete, sync current)
2. Bulk-transitions all draft entries in the period to status='posted'
   (under a 'shadow' QuickBooks connection: to 'shadowed' instead — nothing
   posts or publishes, and the gates that would have blocked are returned
   as gate_findings rather than enforced)
3. Validates the BS equation balances for the period
4. Transitions the FiscalPeriod from open → closed
5. Advances closed_through; auto-advances close_target if reached
6. Pivots the posted ledger and stamps the period's canonical statement
   FactSets (balance sheet / income statement / cash flow) — closing IS
   the act that persists the month's statements. Re-closing replaces
   them. Soft-skipped (statements_stamped=false with a note) when the
   tenant has no CoA mapping yet.
7. Auto-runs the rule engine for every schedule Structure with facts in
   the closed period, and the statement rule corpus against the stamped
   sets. Rule outcomes ride on the response as `rule_summary` /
   `evaluated_structure_ids` / `statement_rule_summary`, per schedule and
   statement.
8. Emits a period_closed audit event

**PARAMETERS:**
- period (required): YYYY-MM format (e.g., "2026-03")
- entity_id (optional): the entity whose period to close; omit for the
  group parent. Each entity closes on its own calendar, so a subsidiary's
  close leaves its siblings open
- allow_stale_sync (optional): lifts the sync-current gate, closing on
  QuickBooks data older than the freshness window.
- allow_stranded_obligations (optional): lifts the stranded-obligation gate,
  closing without adjusting entries for matured classified obligations that
  have none drafted. promote-obligations (dispatch_handlers=true) drafts them.
- allow_reconciling_items (optional): lifts the reconciling-item gate,
  closing with posted events still flagged as changed in the source system.
  resolve-reconciling-item settles each one.
- allow_unposted_source_events (optional): lifts the unposted-source-event
  gate, closing without bank-feed lines or QuickBooks transactions dated in
  the period that were never committed; they stay out of the period.
- allow_unreconciled_accounts (optional): lifts the reconciliation gates,
  closing although a reconciliation the close waits on is not reconciled
  for the period, or an account differs from its schedules.
  refresh-reconciliations reports what does not tie.
- allow_schedule_mismatches (optional): lifts the schedule gate only,
  closing although an account differs from its schedules (a balance that
  predates them, say). Every reconciliation is still required.
- allow_unexplained_residuals (optional): on the consolidation entity, lifts
  the group close's residual gate; each difference stays in the
  consolidated statements and is named in the audit note.
- allow_held_bank_lines (optional): lifts the held-bank-line gate, closing
  although bank lines a sync held out of an earlier closed month are
  undecided; each is recorded as decided by this close and none posts.

**RETURNS:**
Two shapes. Usually the receipt below, returned once the close lands. If the
close is still running when this call's budget runs out, you instead get
`status: "in_progress"` with an `operation_id` and `worker_started` (see
NOTES). That is not a failure and not a timeout: the close is running on
the worker and is atomic.

The receipt:
- period: the period that was closed
- entries_posted: TOTAL drafts transitioned to posted, across both post
  paths; entries_published_to_qb / entries_posted_locally carry the
  split (drafts published to QuickBooks are promoted at publish time,
  before the local bulk transition)
- target_auto_advanced: true if close_target moved forward after this close
- fiscal_calendar: updated calendar state (same shape as get-fiscal-calendar)
- rule_summary: aggregated rule-eval tally across every schedule Structure
  with facts in the closed period — keys: pass / fail / error / skipped.
  null when no schedules had facts in the period.
- evaluated_structure_ids: ids of schedule Structures whose rules were
  evaluated. Pairs with rule_summary.
- statements_stamped / statement_stamp_note: whether the close stamped
  the period's canonical statement FactSets (note carries the soft-skip
  reason, e.g. no_coa_mapping).
- stamped_statement_sets: structure_id -> fact_set_id for the minted
  canonical sets; get-information-block renders them.
- statement_rule_summary: verification tally across the stamped
  statements (pass / fail / error / skipped); null when no rules exist.

**GATES (a 422 error names the gate):**
- the period is out of sequence
- the period is the current, still-open month
- the QuickBooks sync is stale (lifted by allow_stale_sync)
- stranded obligations: matured and classified, with no drafted entry
  (lifted by allow_stranded_obligations)
- unresolved reconciling items: posted events whose source payload changed
  afterwards (lifted by allow_reconciling_items)
- source events dated in the period that were never committed: inbox lines,
  QuickBooks transactions whose automatic posting failed (lifted by
  allow_unposted_source_events)
- a reconciliation the close waits on is not reconciled for the period, or
  was never compared for it (lifted by allow_unreconciled_accounts)
- an account a schedule carries a balance on differs at the period end
  from what its schedules say (lifted by allow_schedule_mismatches alone,
  or by allow_unreconciled_accounts with the reconciliation gates)
- bank lines a sync held out of an earlier closed month, undecided (lifted
  by allow_held_bank_lines)
- a payment settles a bill or an invoice without posting to its account
- on the consolidation entity, the group close: every entity the month
  consolidates closed it; its consolidating entries posted or drafted; no
  residual or intercompany disagreement left (lifted by
  allow_unexplained_residuals); the consolidated statements pass
- the balance sheet equation does not balance for the period

**NOTES:**
- The close is dispatched to the worker and this call waits ~18s for it. An
  `in_progress` response means it is running; get-period-close-status shows
  period_status closed and a filled close_receipt once it lands, and
  get-fiscal-calendar shows has_close_receipt on the period row.
  `worker_started: false` means it is queued behind a busy worker. A repeat
  call within 30s returns the same operation (`deduplicated: true`).
- Posted entries cannot be re-drafted; reopen-period undoes a close
- Manual entries (drafted via create-event-block event_type='journal_entry_recorded') are posted alongside schedule drafts
- Which drafts write back to QuickBooks follows the event's source (schedule/manual publish; system posts locally), unless metadata.publish_to_source overrides it per entry. list-period-drafts previews the split
- After close, close_target auto-advances to the next period
- The close runs on the worker, so a slow QuickBooks publish can outlast
  this call. The work is unaffected by that — only who is waiting for it""",
      "inputSchema": {
        "type": "object",
        "properties": {
          "period": {
            "type": "string",
            "description": "Fiscal period in YYYY-MM format",
            "pattern": r"^\d{4}-(0[1-9]|1[0-2])$",
          },
          "entity_id": ENTITY_ID_ARGUMENT,
          "allow_stale_sync": {
            "type": "boolean",
            "description": (
              "Lift the sync-current gate (default false), closing on "
              "QuickBooks data older than the freshness window."
            ),
          },
          "allow_stranded_obligations": {
            "type": "boolean",
            "description": (
              "Override the stranded-obligation gate (default false). "
              "Closes over matured classified obligations that have no "
              "drafted closing entry, knowingly omitting them; the "
              "override is recorded in the close audit note."
            ),
          },
          "allow_reconciling_items": {
            "type": "boolean",
            "description": (
              "Override the reconciling-item gate (default false). Closes "
              "over posted events still flagged as changed in the source "
              "system, leaving those differences undecided; the override "
              "is recorded in the close audit note."
            ),
          },
          "allow_unposted_source_events": {
            "type": "boolean",
            "description": (
              "Override the unposted-source-event gate (default false). "
              "Closes over source events dated in the period that were never "
              "committed, leaving them out of the period; the override is "
              "recorded in the close audit note."
            ),
          },
          "allow_unreconciled_accounts": {
            "type": "boolean",
            "description": (
              "Override the reconciliation gates (default false). Closes "
              "although a reconciliation the close waits on is not reconciled "
              "for the period, or an account differs from its schedules; the "
              "override is recorded in the close audit note."
            ),
          },
          "allow_schedule_mismatches": {
            "type": "boolean",
            "description": (
              "Override the schedule gate only (default false). Closes "
              "although an account's ledger balance differs from what its "
              "schedules say; every reconciliation the close waits on is "
              "still required. Each difference is recorded in the close "
              "audit note."
            ),
          },
          "allow_held_bank_lines": {
            "type": "boolean",
            "description": (
              "Override the held-bank-line gate (default false). Closes "
              "although bank lines a sync held out of an earlier closed month "
              "are undecided; each is recorded as decided and none posts. "
              "Prefer reopening the month they are dated in."
            ),
          },
          "allow_unexplained_residuals": {
            "type": "boolean",
            "description": (
              "On the consolidation entity, close the group month although a "
              "residual or intercompany disagreement is left unexplained."
            ),
          },
          "note": {
            "type": "string",
            "description": "Optional note captured in the audit event",
          },
        },
        "required": ["period"],
      },
    }

  # The server cuts a tool call at 25s; the budget leaves room for dispatch.
  POLL_INTERVAL_S = 1.0
  POLL_BUDGET_S = 18.0

  async def execute(self, arguments: dict[str, Any]) -> Any:
    from robosystems.worker.client import enqueue_task

    graph_id = self.client.graph_id
    period = arguments["period"]

    gate = await run_off_loop(self._gate_check, arguments)
    if gate is not None:
      return gate

    # No sentinel fallback: only the creating user can read the operation.
    user_id = getattr(self.client, "user_id", None)
    if not user_id:
      return {
        "error": "authentication_required",
        "message": "User context required to close a period.",
      }

    try:
      dispatch = await enqueue_task(
        task_type="period_close",
        graph_id=graph_id,
        user_id=str(user_id),
        params={
          "period": period,
          "actor_id": str(user_id),
          "actor_type": "agent",
          "allow_stale_sync": bool(arguments.get("allow_stale_sync", False)),
          "allow_stranded_obligations": bool(
            arguments.get("allow_stranded_obligations", False)
          ),
          "allow_reconciling_items": bool(
            arguments.get("allow_reconciling_items", False)
          ),
          "allow_unposted_source_events": bool(
            arguments.get("allow_unposted_source_events", False)
          ),
          "allow_unreconciled_accounts": bool(
            arguments.get("allow_unreconciled_accounts", False)
          ),
          "allow_schedule_mismatches": bool(
            arguments.get("allow_schedule_mismatches", False)
          ),
          "allow_unexplained_residuals": bool(
            arguments.get("allow_unexplained_residuals", False)
          ),
          "allow_held_bank_lines": bool(arguments.get("allow_held_bank_lines", False)),
          "note": arguments.get("note"),
          "entity_id": arguments.get("entity_id"),
        },
      )
    except Exception as exc:
      # Nothing was queued: the one failure here that is safe to retry.
      logger.warning("close-period could not dispatch: %s", exc, exc_info=True)
      return {
        "error": "dispatch_failed",
        "period": period,
        "message": (
          "The close could not be handed to the worker, so it has NOT "
          "started and nothing was written. Retry; if it keeps failing, "
          "the task queue is unavailable."
        ),
      }
    operation_id = dispatch["operation_id"]

    outcome, detail, waited = await _await_operation(
      operation_id, self.POLL_BUDGET_S, self.POLL_INTERVAL_S
    )
    if outcome == "completed":
      # Already shaped by the task, so fast and slow closes read the same.
      return detail or {}
    if outcome == "failed":
      return {
        "error": "close_failed",
        "operation_id": operation_id,
        "period": period,
        "message": (
          f"{detail or 'The close failed.'} If it ran out of "
          "time rather than erroring, the close may still have landed — "
          "check get-period-close-status before retrying."
        ),
      }
    if outcome == "cancelled":
      return {
        "error": "cancelled",
        "operation_id": operation_id,
        "period": period,
        "message": "The close was cancelled.",
      }

    started = outcome == "running"
    return {
      "status": "in_progress",
      "operation_id": operation_id,
      "period": period,
      "worker_started": started,
      "deduplicated": bool(dispatch.get("deduplicated", False)),
      "waited_seconds": waited,
      "message": (
        (
          f"The close of {period} is running on the worker and is atomic — "
          "NEVER call close-period again for this period. "
        )
        if started
        else (
          f"The close of {period} is queued and has not started yet (the "
          "worker is busy or scaling). It will run — do not re-dispatch. "
        )
      )
      + "Poll get-period-close-status (period_status and close_receipt) or "
      "get-fiscal-calendar (has_close_receipt on the period) every ~10s "
      "until it lands.",
    }

  def _gate_check(self, arguments: dict[str, Any]) -> Any:
    """Refuse an uncloseable period before dispatch. Advisory only: the task
    re-runs the gate under the period fence, which is authoritative."""
    graph_id = self.client.graph_id
    try:
      require_graph_extension_mcp("roboledger", graph_id)
    except MCPExtensionGateError as exc:
      return {"error": exc.code, "message": exc.message}

    period = arguments["period"]
    try:
      with extensions_session(graph_id) as session, _platform_session() as platform_db:
        entity_id = find_entity_id(session, arguments.get("entity_id"))
        has_sync, last_sync_at = entity_sync_state(
          session, platform_db, graph_id, entity_id
        )
        shadow = shadow_close_for_entity(platform_db, graph_id, entity_id)
        gate = FiscalCalendarService().closeable_gate(
          session,
          graph_id,
          period,
          entity_id=entity_id,
          has_sync_connection=has_sync,
          last_sync_at=last_sync_at,
          allow_stale_sync=bool(arguments.get("allow_stale_sync", False)),
          allow_stranded_obligations=bool(
            arguments.get("allow_stranded_obligations", False)
          ),
          allow_reconciling_items=bool(arguments.get("allow_reconciling_items", False)),
          allow_unposted_source_events=bool(
            arguments.get("allow_unposted_source_events", False)
          ),
          allow_unreconciled_accounts=bool(
            arguments.get("allow_unreconciled_accounts", False)
          ),
          allow_schedule_mismatches=bool(
            arguments.get("allow_schedule_mismatches", False)
          ),
          allow_unexplained_residuals=bool(
            arguments.get("allow_unexplained_residuals", False)
          ),
          allow_held_bank_lines=bool(arguments.get("allow_held_bank_lines", False)),
        )
        # What the close itself would refuse: a shadow close records most
        # gates as findings.
        refusal = gate_refusal(gate, shadow=shadow)
        if refusal is None:
          return None
        return close_error_payload(CloseGateFailed(refusal), period=period)
    except SQLAlchemyError as exc:
      return database_failure("close-period", exc)
    except FiscalCalendarError as exc:
      return {"error": "calendar_error", "message": str(exc)}


# ────────────────────────────────────────────────────────────────────────────
# reopen-period
# ────────────────────────────────────────────────────────────────────────────


class ReopenPeriodTool:
  """Reopen a closed fiscal period. Requires a reason for the audit log."""

  def __init__(self, graph_client):
    self.client = graph_client

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "reopen-period",
      "description": """Reopen a closed fiscal period so adjustments can be made.

**WHEN TO USE:**
- A missed entry was discovered after a period was closed
- A correcting entry is needed for a prior period adjustment
- The user wants to re-run the close workflow for a closed period

**NOTES:**
1. Transitions FiscalPeriod from 'closed' → 'closing' (drafts may still exist)
2. Only the latest closed period (closed_through) can be reopened;
   closed_through retreats one month
3. Retracts the month's canonical statement FactSets (a reopened month is
   no longer a closed assertion; re-closing restamps them fresh)
4. Does NOT modify close_target — that's a separate user decision
5. Does NOT modify existing posted entries — they stay posted
6. Emits a period_reopened audit event with the required reason
- Period must be in 'closed' status (422 otherwise)
- Reason must be non-empty (422 otherwise)
- Posted entries stay posted. To "undo" a posted entry, create a reversing
  entry via create-event-block(event_type='journal_entry_recorded',
  metadata.type='reversing'), or reopen + correct + re-close.
- To reach an earlier month: reopen latest-first, one month at a time,
  down to the target (each with its own reason), make the fix, then
  close-period forward. An out-of-order reopen is refused
  (error=reopen_order) with the ordered list — every later closed month
  carries statements stamped from the earlier month's numbers, and a
  reopen would leave those stamps outliving the numbers.

**PARAMETERS:**
- period (required): YYYY-MM format
- reason (required): Why the reopen is needed — captured in the audit log
- entity_id (optional): the entity whose period to reopen; omit for the
  group parent

**RETURNS:**
- Updated fiscal_calendar state
- statement_sets_retracted: how many canonical statement FactSets the
  reopen deleted (0 for months whose statement sets were never stamped)
- held_bank_lines_restored: bank lines a sync held out of the month while it
  was closed, given back as captured to classify and commit
""",
      "inputSchema": {
        "type": "object",
        "properties": {
          "period": {
            "type": "string",
            "description": "Period to reopen in YYYY-MM format",
            "pattern": r"^\d{4}-(0[1-9]|1[0-2])$",
          },
          "entity_id": ENTITY_ID_ARGUMENT,
          "reason": {
            "type": "string",
            "description": "Required reason for the reopen (captured in audit log)",
            "minLength": 1,
          },
          "note": {
            "type": "string",
            "description": "Optional additional note",
          },
        },
        "required": ["period", "reason"],
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> Any:
    return await run_off_loop(self._execute_sync, arguments)

  def _execute_sync(self, arguments: dict[str, Any]) -> Any:
    graph_id = self.client.graph_id

    try:
      require_graph_extension_mcp("roboledger", graph_id)
    except MCPExtensionGateError as exc:
      return {"error": exc.code, "message": exc.message}

    period = arguments["period"]
    reason = arguments.get("reason", "").strip()
    note = arguments.get("note")

    if not reason:
      return {
        "error": "missing_reason",
        "message": "Reopen requires a non-empty reason.",
      }

    actor_id = getattr(self.client, "user_id", None) or f"mcp:{graph_id}"
    svc = FiscalCalendarService()

    try:
      with extensions_session(graph_id) as session, _platform_session() as platform_db:
        try:
          result = ops_reopen_period(
            session,
            platform_db,
            graph_id,
            period,
            actor_id=actor_id,
            entity_id=arguments.get("entity_id"),
            reason=reason,
            note=note,
            service=svc,
            actor_type="agent",
          )
        except PeriodNotFoundInLedgerError:
          return {
            "error": "period_not_found",
            "message": f"Fiscal period {period!r} not found.",
          }
        except PeriodNotClosedError as exc:
          return {
            "error": "not_closed",
            "message": f"Period {period!r} is not closed (status={exc.status!r}).",
          }
        except ReopenOrderError as exc:
          return {
            "error": "reopen_order",
            "message": str(exc),
            "reopen_order": exc.reopen_order,
          }
        except RowLockedError as exc:
          return {"error": "row_locked", "message": str(exc)}
        fc_payload = result.fiscal_calendar.model_dump(mode="json")
        has_sync, _ = entity_sync_state(
          session,
          platform_db,
          graph_id,
          find_entity_id(session, arguments.get("entity_id")),
        )
        fc_payload["has_sync_connection"] = has_sync
        return {
          "period": period,
          "reason": reason,
          "fiscal_calendar": fc_payload,
          "statement_sets_retracted": result.statement_sets_retracted,
          "held_bank_lines_restored": result.held_bank_lines_restored,
        }
    except FiscalCalendarError as exc:
      return {"error": "calendar_error", "message": str(exc)}
    except SQLAlchemyError as exc:
      return database_failure("reopen-period", exc)
    except Exception as exc:
      logger.warning(f"reopen-period failed: {exc}")
      return {"error": str(exc)}


# ────────────────────────────────────────────────────────────────────────────
# backfill-plan-history
# ────────────────────────────────────────────────────────────────────────────


class BackfillPlanHistoryTool:
  """Compile monthly statement history behind the close boundary."""

  def __init__(self, graph_client):
    self.client = graph_client

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "backfill-plan-history",
      "description": """Compile monthly statement history behind the close boundary — the plan's historical columns.

**WHEN TO USE:**
- The Plan page shows only annual (or missing) columns because historical
  months have no stamped statement sets — either never stamped, or
  baseline-closed at calendar initialization and never really closed
- A tenant with deep ledger history (QB sync) wants monthly statement
  columns further back than the calendar currently covers
- After onboarding: CoA mapping is done and the user wants their history
  compiled into the monthly statement series

**WHAT IT DOES (per call, oldest month first):**
1. Finds the earliest month with ledger data (the hard floor — a request
   can never reach past real data)
2. Seeds any missing FiscalPeriod rows back to the clamped start
   (baseline-closed)
3. For each month in range that lacks canonical statement FactSets, runs
   the REAL reopen → reclose cycle: balance validation, statement
   stamping, statement rules, and audit events — identical to a manual
   restamp
4. Stops after max_periods months and reports the rest in
   remaining_periods — call again to continue (chunked, resumable)

**NOTES:**
- Months that already have canonical statement sets are never touched
  (unless restamp=true — the deliberate healing pass that re-derives them)
- Months holding draft entries are SKIPPED, never posted — the backfill
  refuses to commit ledger changes nobody reviewed (resolve via
  list-period-drafts + close-period, then re-run)
- A failed reclose halts the run (no holes in the series); the failure
  rides that month's outcome
- The open month and close_target are never touched

**PARAMETERS:**
- entity_id (optional): the entity whose history to compile; omit for the
  group parent
- start_period (optional): YYYY-MM to backfill from. Defaults to the
  earliest month with ledger data; clamped there when set earlier.
- max_periods (optional, default 12, max 24): months to restamp this call.
- allow_stale_sync (optional): override the sync gate on each reclose —
  rarely needed since historical months predate the last sync.
- allow_stranded_obligations (optional): override the stranded-obligation
  gate on each reclose — only when a matured classified obligation with
  no drafted entry sits inside the backfill window.
- allow_reconciling_items (optional): override the reconciling-item gate
  on each reclose — only when an event inside the backfill window is
  still flagged as changed upstream and you have decided not to resolve
  it first.
- allow_unposted_source_events (optional): override the unposted-source-event
  gate on each reclose — only when a source event inside the backfill window
  was never committed and you have decided not to commit or void it first.
- allow_unreconciled_accounts (optional): override the reconciliation gates
  on each reclose — needed for months closed before a reconciliation
  existed, which were never compared, or where an account differs from its
  schedules at the month's end.
- restamp (optional, default false): also re-derive months that already
  have canonical sets — the healing pass after an engine improvement.
  Advance start_period between chunks (a restamp run is not
  self-resuming).
- note (optional): attached to each close audit event.

**RETURNS:**
- earliest_available_period / effective_start_period / closed_through:
  the resolved range
- period_rows_created: FiscalPeriod rows seeded for uncovered months
- processed: per-month outcomes (stamped | skipped_drafts | failed) with
  statement stamp + rule details
- remaining_periods: months still needing stamps — LOOP UNTIL EMPTY
- fiscal_calendar: refreshed calendar state

**WORKFLOW:**
1. Call with defaults (or a start_period the user chose)
2. Report per-month outcomes to the user
3. If remaining_periods is non-empty, call again
4. Verify in the Plan page / statement series when done""",
      "inputSchema": {
        "type": "object",
        "properties": {
          "entity_id": ENTITY_ID_ARGUMENT,
          "start_period": {
            "type": "string",
            "description": (
              "YYYY-MM to backfill from (default: earliest month with "
              "ledger data; clamped to it when earlier)"
            ),
            "pattern": r"^\d{4}-(0[1-9]|1[0-2])$",
          },
          "max_periods": {
            "type": "integer",
            "description": "Months to restamp in this call (default 12, max 24)",
            "minimum": 1,
            "maximum": 24,
          },
          "allow_stale_sync": {
            "type": "boolean",
            "description": (
              "Override the sync-currency gate on each reclose (default "
              "false). Rarely needed — historical months predate the last "
              "sync in the normal case."
            ),
          },
          "allow_reconciling_items": {
            "type": "boolean",
            "description": (
              "Override the reconciling-item gate on each reclose "
              "(default false). Only needed when an event inside the "
              "backfill window is still flagged as changed upstream."
            ),
          },
          "allow_unposted_source_events": {
            "type": "boolean",
            "description": (
              "Override the unposted-source-event gate on each reclose "
              "(default false). Only needed when a source event inside the "
              "backfill window was never committed."
            ),
          },
          "allow_unreconciled_accounts": {
            "type": "boolean",
            "description": (
              "Override the reconciliation gates on each reclose (default "
              "false). Needed for months closed before a reconciliation "
              "existed, which were never compared, or where an account "
              "differs from its schedules at the month's end."
            ),
          },
          "allow_unexplained_residuals": {
            "type": "boolean",
            "description": (
              "On the consolidation entity, close the group month although a "
              "residual or intercompany disagreement is left unexplained."
            ),
          },
          "allow_stranded_obligations": {
            "type": "boolean",
            "description": (
              "Override the stranded-obligation gate on each reclose "
              "(default false). Only needed when a matured classified "
              "obligation without a drafted entry sits inside the "
              "backfill window."
            ),
          },
          "restamp": {
            "type": "boolean",
            "description": (
              "Also re-derive months that ALREADY have canonical statement "
              "sets (default false). The healing pass after an engine "
              "improvement changes what a stamp produces. NOT self-resuming "
              "— every month in range stays a candidate, so advance "
              "start_period between chunks instead of looping on "
              "remaining_periods."
            ),
          },
          "note": {
            "type": "string",
            "description": "Optional note attached to each close audit event",
          },
        },
        "required": [],
      },
    }

  # As close-period: the server cuts a tool call at 25s, and the backfill
  # recloses up to 24 months, so it runs on the worker.
  POLL_INTERVAL_S = 1.0
  POLL_BUDGET_S = 18.0

  async def execute(self, arguments: dict[str, Any]) -> Any:
    from robosystems.worker.client import enqueue_task

    graph_id = self.client.graph_id
    try:
      require_graph_extension_mcp("roboledger", graph_id)
    except MCPExtensionGateError as exc:
      return {"error": exc.code, "message": exc.message}

    body = BackfillPlanHistoryRequest(
      entity_id=arguments.get("entity_id"),
      start_period=arguments.get("start_period"),
      max_periods=int(arguments.get("max_periods", 12)),
      allow_stale_sync=bool(arguments.get("allow_stale_sync", False)),
      allow_stranded_obligations=bool(
        arguments.get("allow_stranded_obligations", False)
      ),
      allow_reconciling_items=bool(arguments.get("allow_reconciling_items", False)),
      allow_unposted_source_events=bool(
        arguments.get("allow_unposted_source_events", False)
      ),
      allow_unreconciled_accounts=bool(
        arguments.get("allow_unreconciled_accounts", False)
      ),
      allow_unexplained_residuals=bool(
        arguments.get("allow_unexplained_residuals", False)
      ),
      restamp=bool(arguments.get("restamp", False)),
      note=arguments.get("note"),
    )
    # No sentinel fallback: only the creating user can read the operation.
    user_id = getattr(self.client, "user_id", None)
    if not user_id:
      return {
        "error": "authentication_required",
        "message": "User context required to backfill plan history.",
      }
    try:
      dispatch = await enqueue_task(
        task_type="plan_history_backfill",
        graph_id=graph_id,
        user_id=str(user_id),
        params={**body.model_dump(mode="json"), "actor_id": str(user_id)},
      )
    except Exception as exc:
      logger.warning("backfill-plan-history could not dispatch: %s", exc, exc_info=True)
      return {
        "error": "dispatch_failed",
        "message": (
          "The backfill could not be handed to the worker, so it has NOT "
          "started and nothing was written. Retry; if it keeps failing, the "
          "task queue is unavailable."
        ),
      }
    operation_id = dispatch["operation_id"]

    outcome, detail, waited = await _await_operation(
      operation_id, self.POLL_BUDGET_S, self.POLL_INTERVAL_S
    )
    if outcome == "completed":
      if not dispatch.get("deduplicated"):
        return detail or {}
      # The queue folds an identical call within 30s into the one before, so
      # this is that call's answer, not a new chunk.
      return {
        **(detail or {}),
        "deduplicated": True,
        "note": (
          "This repeats a call made in the last 30 seconds and returns its "
          "result; to continue with remaining_periods, call again after that."
        ),
      }
    if outcome == "failed":
      return {
        "error": "backfill_failed",
        "operation_id": operation_id,
        "message": (
          f"{detail or 'The backfill failed.'} Months it reclosed before "
          "failing stay closed; call again to continue from the rest."
        ),
      }
    if outcome == "cancelled":
      return {
        "error": "cancelled",
        "operation_id": operation_id,
        "message": "The backfill was cancelled.",
      }
    return {
      "status": "in_progress",
      "operation_id": operation_id,
      "worker_started": outcome == "running",
      "deduplicated": bool(dispatch.get("deduplicated", False)),
      "waited_seconds": waited,
      "message": (
        "The backfill is running on the worker; do not call it again until it "
        "lands. Poll get-fiscal-calendar every ~10s: the months it recloses "
        "gain their close receipts as it goes."
      ),
    }
