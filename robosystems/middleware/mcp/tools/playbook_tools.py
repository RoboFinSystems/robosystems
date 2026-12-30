"""Workflow playbooks: guidance only, no data and no database access.

Served as a tool rather than docs so the text ships with, and cannot drift
from, the tools it describes, and reaches every MCP client.
"""

from typing import Any

# ── Playbook content ─────────────────────────────────────────────────────────
# Edit with the tool surface; tenant-specific steps belong in the tenant's
# procedures document, not here.

_RECURRING_SEQUENCE: list[str] = [
  "get-fiscal-calendar — orient: read closed_through, close_target, "
  "closeable_now, blockers, catch_up_sequence. Confirm the period you intend "
  "to close is exactly closed_through + 1. On a graph with subsidiaries, "
  "pass entity_id here and on every later step: each entity closes on its "
  "own calendar, and omitted means the group parent.",
  "If blockers include sync_stale: run sync-connection (incremental, no "
  "arguments needed — it auto-resolves the graph's sync connection). The "
  "default incremental window reaches back ~60 days: when the user edited "
  "months older than that, pass an explicit since_date covering the oldest "
  "edit or those changes are silently missed. Then VERIFY the sync: "
  "get-graph-sync-status reports each connection's last_sync_result "
  "(captured / updated / drift / dispatch_failed counts; a 'failed' status "
  "means the attempt raised and last_sync_at did not advance) — and poll "
  "get-fiscal-calendar until last_sync_at advances and the blocker clears. "
  "Prefer all of this over closing with allow_stale_sync=true.",
  "If the sync outcome reports reconciling_items > 0: those are "
  "transactions edited in the source system after they were synced. "
  "That's normal customer behavior, not an alarm. List them with "
  "list-event-blocks (is_reconciling_item=true), then work them one at a "
  "time: preview-reconciling-item shows the posted entries against the "
  "accepted payload and the per-account difference; agree the disposition "
  "with the user; resolve-reconciling-item carries it out and clears the "
  "flag, given the preview's drift_detected_at as expected_drift_detected_at "
  "(refused if the item was flagged again since: preview it again). The three dispositions are RESTATE (regenerate the entries in "
  "place — prior months' figures change; the usual default inside the "
  "current fiscal year, and unavailable once a period is closed unless you "
  "reopen it), CATCH_UP (post the difference as an alignment entry in an "
  "open period — prior statements stand; the right answer when the "
  "reporting cadence has locked those months), and ACKNOWLEDGE (the "
  "difference was already handled by an entry you authored — pass a note "
  "and reference_event_id, and nothing is posted). Resolving is what makes "
  "a disposition stick: the flag returns on every sync until then. An "
  "alignment entry you author by hand (create-event-block, "
  "journal_entry_recorded) should name the items it settles in "
  "metadata.resolves_reconciling_items, each as {event_id, "
  "expected_drift_detected_at} with the stamp from its preview, which "
  "acknowledges them as it records (refused if an item was flagged again "
  "since: preview it again); an item left flagged gets caught up a second "
  "time. What the entry books counts toward the item's next change, and "
  "voiding or reversing the entry (or a catch-up) flags the item again; "
  "superseding it by a correction that books exactly the item's difference "
  "hands the settlement to the correction. An entry that settles a "
  "QuickBooks change stays local, as a catch-up does: create it with "
  "publish_to_source=false and booking only the differences it settles "
  "(anything else goes in its own entry). One that would publish, or books "
  "more, is refused, as is a later patch setting it to publish; so is a "
  "reference already counted for something else (a catch-up, or another "
  "settlement). Before "
  "catching an item up, check the earlier closes for an alignment entry "
  "that already covers it. "
  "resolve-reconciling-item builds its catch-up entry local-only "
  "(source='system', publish_to_source=false) because it mirrors an edit "
  "already made upstream and publishing it would double-apply it. Don't "
  "close over unreviewed reconciling items.",
  "Two order rules the close depends on. (1) Map before you close: run "
  "get-unmapped-elements and map anything with activity in the month "
  "(suggest-mapping / create-mapping-association) BEFORE closing it. "
  "Once a month is closed, a mapping change — or a balance_type / "
  "period_type / trait change — for an account with landed history in it "
  "is refused: the closed month's stamped statements were computed through "
  "the old arcs, and the live render would silently disagree with them. "
  "The refusal names the earliest affected month. (2) Reopen latest-first: "
  "reopen-period accepts only closed_through. To fix an earlier month, "
  "reopen each later month first (each with its own reason), make the "
  "change, then re-close forward month by month.",
  "Schedules ending this period? (an asset sold or transferred, a prepaid "
  "cancelled or refunded): terminate BEFORE promoting obligations, or the "
  "sweep drafts entries the termination says should not exist. "
  "terminate-schedule ends a schedule at a month-end cutoff with no entry "
  "(truncates forward facts + voids the remaining obligation chain) — use "
  "it when the GL effect is already booked or none is wanted. "
  "create-event-block(event_type='asset_disposed') additionally posts the "
  "disposal/derecognition entry atomically — use it when that entry still "
  "needs to be booked.",
  "get-period-close-status (period_start/period_end as YYYY-MM-DD) — see "
  "which schedules are pending / drafted / posted and their amounts.",
  "promote-obligations (dispatch_handlers=true) — draft every matured "
  "schedule's closing entry for the period in one sweep. This is how "
  "schedule-derived drafts come into being; there is no create-closing-entry "
  "tool. Reaches stranded obligations too (already 'classified' by a "
  "flip-only background sweep but never drafted — reported via "
  "stranded_count). Idempotent. Then verify: list-period-drafts should show "
  "one draft per active schedule for the period; investigate any gap before "
  "closing.",
  "(optional) create-event-block(event_type='journal_entry_recorded') — for "
  "any manual / one-off adjusting entries that aren't schedule-driven.",
  "list-period-drafts (period as YYYY-MM) — review every draft with DR/CR "
  "detail; check all_balanced and the QB outbox fields "
  "(will_publish_to_qb / qb_publish_count / local_only_count).",
  "aged-balances (kind='receivables', then 'payables'; as_of the month-end) — "
  "the aging, and each entity's open items tied out to its control account. "
  "A difference_cents is a document never settled or a movement with no "
  "document behind it (a write-off, an unlinked payment, an opening balance); "
  "explain it, never plug it. A committed document whose entry is still a "
  "draft is pending_close_cents, not a difference: the close posts it.",
  "get-trial-balance (end_date the month-end) and list-reconciliations "
  "(period as YYYY-MM) — the books as they stand, read from the ledger, not "
  "the graph, which lags it: each account's balance, and each "
  "reconciliation's standing for the month. Drafts count in neither balance "
  "until the close posts them; list-journal-entries (status='draft') lists "
  "every draft entry, schedule-derived or not.",
  "Summarize to the user (totals, balance check, per-schedule amounts, what "
  "will publish to QuickBooks) and get explicit approval.",
  "close-period (period as YYYY-MM) — atomic: posts the drafts, runs the "
  "balance-sheet equation check, advances closed_through. Use "
  "allow_stale_sync=true only when the user has verified QB is complete "
  "despite a stale sync — normally run sync-connection instead (see the "
  "sync_stale step above). The close runs on the worker, so a heavy month "
  "can outlast the call: if you get status='in_progress' with an "
  "operation_id, the close is already running and NEVER needs re-calling. "
  "Poll get-period-close-status (period_status flips to closed and "
  "close_receipt fills in) or get-fiscal-calendar (has_close_receipt) "
  "every ~10s, then read the receipt. worker_started=false just means it "
  "is queued behind a busy worker; the instruction is the same.",
  "Post-close verification — read the receipt back to the user, don't "
  "assume: entries_posted should equal the reviewed draft count "
  "(entries_published_to_qb / entries_posted_locally carry the split; a "
  "shadow close reports shadow=true, entries_shadowed instead, and its "
  "gate_findings are what would have blocked it — read them out, nothing "
  "was posted or written); "
  "statements_stamped=true with statement_rule_summary passing; "
  "get-period-close-status shows every schedule posted. The close marks "
  "the graph stale and the rebuild pipeline picks it up — poll "
  "get-graph-sync-status until sync_status=fresh before running graph "
  "reads (statements, fact grids) against the newly closed month.",
  "If the tenant runs forecast scenarios: re-run compute-forecast for each "
  "forecast block after the close so the actuals/forecast seam advances to "
  "the new closed_through. Nothing needs re-basing — the walk re-anchors on "
  "the newest closed month by itself and reports the move in its "
  "diagnostics, so the scenario's levers stay as authored. Read "
  "anchor_period on the response to confirm it advanced. A scenario whose "
  "horizon the close has passed entirely computes no months and says so in "
  "its diagnostics — its stale months are cleared and its levers kept, so "
  "extending horizon_months and re-running is all it needs. Scenarios "
  "deliberately built on a counterfactual base carry base_anchor='fixed' "
  "and stay put. Note the anchor only ever advances onto a month the close "
  "stamped: a report published for an open month does not move it.",
]

_INITIATE_SEQUENCE: list[str] = [
  "NO CALENDAR YET — get-fiscal-calendar returns calendar_not_initialized "
  "(a new graph, or a new subsidiary): set it up with "
  "initialize-fiscal-calendar, deciding with the user where these books "
  "start. New or cut-over books pass first_open_period, the first month "
  "they close, the month after the cutover; the balance sheet on the "
  "cutover date is then recorded with record-opening-balance, dated the day "
  "before that month, never as a journal entry inside it (the statements "
  "would read it as a month of activity); books whose history was closed in "
  "another system pass "
  "closed_through, the last month closed there. One-time; until the first "
  "close, change-calendar-start moves the start (earlier for history that "
  "predates it, later to drop empty months).",
  "ORIENT FIRST — call get-fiscal-calendar and read `closed_through` (the "
  "watermark) and `close_target`. `closed_through` may be a BASELINE set at "
  "initialization (e.g. '2026-05') even when those months were never closed "
  "period-by-period in RoboLedger — the books were maintained elsewhere "
  "(QuickBooks) and the watermark says 'treat everything through here as "
  "already handled'. The first close you'll run is `closed_through + 1`. "
  "Note this date — every schedule you create must carry the matching "
  "`closed_through` (see SCHEDULE AUTHORING).",
  "Discover the recurring adjusting entries this company books every month "
  "(depreciation, amortization, prepaid roll-off, accruals). Two "
  "complementary bootstrap modes — use both:",
  "  • Derive from history — query a prior posted close to reconstruct the "
  "recurring entries: read-graph-cypher / financial-statement-analysis, or "
  "list-period-drafts on an already-closed period. History gives you the "
  "resulting amounts and the accounts touched.",
  "  • Interview the user — history gives amounts but NOT the schedule "
  "parameters (cost basis, useful life, method, roll-off, disposal terms) "
  "needed for forward-looking schedules. Ask for the source schedules (e.g. "
  "the depreciation / amortization / prepaid worksheets). You can't infer "
  "'5-yr straight-line on $2,544' from a $42.41/mo line.",
  "For each recurring entry, create a schedule with "
  "create-information-block(block_type='schedule'). See "
  "SCHEDULE AUTHORING below — especially one-pair-per-schedule and the "
  "closed_through watermark rule (a schedule set earlier than the "
  "watermark will block the first close).",
  "(recommended) Write a per-tenant 'Month-End Close Procedures' document "
  "with create-document capturing THIS company's schedules, accounts, and "
  "quirks. Have it reference this playbook for the generic mechanics. Future "
  "closes start by reading it (search-documents).",
  "Run the first close using the recurring sequence.",
]

_SCHEDULE_AUTHORING: list[str] = [
  "ONE SCHEDULE = ONE debit element + ONE credit element pair, except a "
  "loan. A straight-line or custom schedule's entry_template has a single "
  "debit_element_id and a single credit_element_id, so a multi-line entry "
  "(e.g. depreciation across several asset classes) is MULTIPLE schedules, "
  "one per asset/element pair, each with its own basis and its own "
  "SumEquals proof.",
  "LOANS: schedule_metadata.method='effective_interest' with loan_terms "
  "(principal, annual_rate, start_date, day_count, payments, maturity, "
  "note_element_id) computes the amortization table, and "
  "entry_template.legs say which column each line posts. Accrue and pay "
  "through the bank: debit Interest Expense / credit Accrued Interest, both "
  "`interest`. The schedule settles the payment (no feed): debit the note "
  "`principal`, debit Interest Expense `interest`, credit cash or a due-to "
  "`payment`. current_portion_element_id adds the current/noncurrent "
  "reclass. Match day_count to the lender's statement: a bank line of "
  "credit is usually actual/360.",
  "PREVIEW BEFORE CREATE, AND EDIT BY REBUILD. preview-schedule runs the "
  "generator on a definition and keeps nothing: show the person its "
  "roll_forward before creating. To change a schedule, read its definition "
  "from get-information-block (artifact.mechanics) and save the changed "
  "fields by rebuilding the schedule in place (the app's schedule editor "
  "does it); once a month has posted "
  "(mechanics.posted_periods, edit_warning) terminate it and create a "
  "successor instead. Never recreate a schedule beside the one it replaces: "
  "both would book the overlapping months.",
  "USE COA ELEMENT IDs, NOT QNAMES. debit_element_id / credit_element_id / "
  "element_ids take chart-of-accounts element ids (the `id` from "
  "get-unmapped-elements / get-graph-schema), NOT taxonomy qnames like "
  "'us-gaap:Depreciation'. Discover the real ids first with "
  "get-unmapped-elements (match by name/code), get-graph-schema, "
  "suggest-mapping, or read-graph-cypher — never invent them.",
  "PERIOD HORIZON: period_start..period_end is the schedule's full life — "
  "for depreciation/amortization that's period_start + useful life; for a "
  "prepaid it's the roll-off horizon. These schedules are finite by design, "
  "not open-ended; if you don't know the useful life, that's exactly what "
  "the interview must establish (history gives the monthly amount, not the "
  "horizon).",
  "OMITTING schedule_metadata IS SAFE. The SumEquals proof is only generated "
  "when you supply original_amount (cost basis); a monthly_amount-only "
  "schedule simply books monthly_amount each period with no failing rule. "
  "Add schedule_metadata later when you have the basis/useful life.",
  "AMOUNTS ARE IN CENTS. monthly_amount and every schedule_metadata amount "
  "(original_amount, residual_value) are integer cents. $194.83 → 19483.",
  "STRAIGHT-LINE vs CUSTOM CURVE: the default method distributes "
  "monthly_amount evenly (final period absorbs rounding). For a non-linear "
  "single-pair curve (a bond discount, variable leases) set "
  "schedule_metadata.periodic_amounts to explicit per-period cents — its "
  "length must match the number of months and its sum must equal "
  "original_amount less residual_value.",
  "COST BOOKED BEFORE THE FIRST PERIOD: when the cost went on the books "
  "before the schedule starts (a policy paid in December that amortizes "
  "from January, an asset bought the month before it is placed in service), "
  "set schedule_metadata.booked_on to that date. The schedule then carries "
  "its full cost from then until it starts, so the account's schedule "
  "reconciliation ties in the months between.",
  "MATCH THE CALENDAR WATERMARK — the schedule's closed_through is the "
  "last day of the calendar's closed_through month (calendar '2026-05' → "
  "schedule closed_through '2026-05-31'); omit it and create defaults it "
  "to exactly that. This flags every period at/before "
  "the watermark as 'historical' and emits their obligations as 'voided', so "
  "the close workflow starts drafting at the first open period (e.g. June). "
  "This is the SAME rule whether those prior months were actually closed in "
  "RoboLedger or just baseline-watermarked at initialization. WARNING: if "
  "you set closed_through earlier than that, every pre-watermark period "
  "after it becomes a 'pending' obligation, and the first close is BLOCKED with the "
  "pending_obligations gate (earliest_pending_period pointing months back). "
  "Conversely, re-drafting an already-closed month creates duplicate "
  "entries — the watermark prevents both.",
]

_KEY_RULES: list[str] = [
  "PERIOD IDENTIFIERS VARY BY TOOL: list-period-drafts and close-period take "
  "period='YYYY-MM'; get-period-close-status takes "
  "period_start/period_end='YYYY-MM-DD'; the schedule payload's "
  "period_start/period_end are dates ('YYYY-MM-DD'). Match each tool's shape.",
  "NO create-closing-entry TOOL. Schedule drafts come from "
  "promote-obligations (sweep) or "
  "create-event-block(event_type='schedule_entry_due') (single schedule); "
  "manual entries from create-event-block(event_type='journal_entry_recorded').",
  "block_type ENUM OVERSTATES CAPABILITY: only 'schedule' and 'forecast' "
  "are constructible via create-information-block. The statement types "
  "(balance_sheet, income_statement, cash_flow_statement, equity_statement, "
  "comprehensive_income) and 'metric' return HTTP 501 — statements are built "
  "via create-report.",
  "CLOSE BLOCKERS: sequence_violation (close in order), period_incomplete "
  "(month not over yet), period_already_closed (nothing to close; "
  "reopen-period first to change it), sync_stale (QuickBooks sync older than period end "
  "— run sync-connection and poll get-fiscal-calendar until it clears), "
  "calendar_not_initialized (run initialize-fiscal-calendar), "
  "pending_obligations (matured "
  "schedule_entry_due events still 'pending' at/before the period — run "
  "promote-obligations to draft them, or, if they belong to a "
  "pre-watermark month that should never close, the schedule's "
  "closed_through was set wrong; earliest_pending_period names the oldest "
  "one), and stranded_obligations (matured obligations already "
  "'classified' but with no drafted closing entry — adjusting entries the "
  "close would otherwise silently omit; promote-obligations with "
  "dispatch_handlers=true drafts them, or void the obligation), and "
  "reconciling_items (posted events dated at or before the period end still "
  "flagged as changed in the source system since they synced; work each with "
  "preview-reconciling-item then resolve-reconciling-item, as above; "
  "reconciling_item_sample names them), and "
  "unposted_source_events (source events dated in the month never committed "
  "— inbox lines still captured or classified, or a QuickBooks transaction "
  "whose automatic posting failed; once the month closes they can never post "
  "into it, so commit or void each; unposted_source_event_sample names them), "
  "and held_bank_lines (bank lines a sync held out of an earlier, closed "
  "month because they arrived after it closed; reopening that month gives "
  "them back to post, and allow_held_bank_lines closes over them, recording "
  "each as decided; held_bank_line_sample names them), "
  "and unreconciled_accounts (a reconciliation the close waits on is not "
  "reconciled for the month, or was never compared for it; "
  "list-reconciliations shows each one's standing without comparing again; "
  "run refresh-reconciliations, which compares the ledger with the books it was "
  "synced from and each scheduled asset account with its schedules, and "
  "lists what does not tie; an account waiting on a statement needs "
  "record-statement-balance with that period's statement, passing the "
  "statement file's document_id as evidence (find it with list-documents, "
  "read its ending balance with read-document-file; if there is none, ask "
  "the user to upload it); one marked out "
  "of date had the books change after it was compared and needs "
  "refresh-reconciliations again; one marked awaiting review already ties "
  "and needs sign-off-reconciliation, which is the user's decision to make, "
  "so ask rather than refresh again; unreconciled_account_sample names "
  "them), "
  "and schedule_mismatches (an account a schedule carries a balance on — a "
  "prepaid, accumulated depreciation, an asset's cost, a loan — holds a "
  "different amount at the month end than its schedules say, counting the "
  "entries the close will post; preview-reconciliations with method "
  "schedule_register shows both sides and the schedules behind each account; "
  "the fix is a correcting entry or a corrected schedule, which is the user's "
  "decision, so ask; allow_schedule_mismatches closes over it alone and "
  "records each difference, leaving every reconciliation required; "
  "schedule_mismatch_sample names them), "
  "unmapped_accounts (an account with postings that the chart's mapping "
  "does not map to a reporting concept, so its balances are in no statement "
  "and no consolidating entry; map each with suggest-mapping then "
  "create-mapping-association — nothing lifts this gate; "
  "unmapped_account_sample names them), "
  "and settlements_off_account (a payment settles a bill or an invoice but "
  "posts elsewhere, so the amount is booked twice; correct its account, or "
  "clear the settlement with update-event-block and an empty "
  "discharges_event_id — which is right is the user's decision, so ask; "
  "nothing lifts this gate; settlement_off_account_sample names them). "
  "Resolve before close-period; get-fiscal-calendar reports them.",
  "JE PUBLISH SEMANTICS: journal_entry_recorded events with source='manual' "
  "publish to QuickBooks at close through the outbox; source='system' posts "
  "locally only. Set metadata.publish_to_source to decide explicitly rather "
  "than by source: false keeps an entry local whatever its source, true "
  "publishes one that otherwise would not. Either way, an alignment/catch-up "
  "entry that mirrors an edit already made in the source system must stay "
  "local — publishing it would double-apply the edit upstream; "
  "publish_to_source=false says so in the entry itself. list-period-drafts "
  "shows the split (will_publish_to_qb per draft) before anything commits.",
  "SCHEDULE TERMINATION: terminate-schedule ends a schedule early at a "
  "month-end cutoff with no entry (truncates forward facts + voids the "
  "remaining obligation chain past the cutoff); "
  "create-event-block(event_type='asset_disposed') does the same void and "
  "also posts the disposal/derecognition entry atomically. Terminate "
  "BEFORE promote-obligations. delete-information-block is NOT a "
  "termination — it erases the schedule's history.",
  "CHECK THE PER-TENANT PROCEDURES DOC FIRST: call search-documents for a "
  "'close procedures' / 'month-end' document before authoring or closing. It "
  "captures this company's specifics and should reference this playbook.",
  "ENTITIES: a graph is one reporting group — the group parent and the "
  "subsidiaries under it, each with its own books, chart of accounts, "
  "calendar and close. Every close tool (get-fiscal-calendar, "
  "initialize-fiscal-calendar, get-period-close-status, list-period-drafts, promote-obligations, "
  "close-period, reopen-period) and every ledger "
  "write take entity_id; omitted, they act on the group parent. To close a "
  "subsidiary, pass its entity_id on EVERY call of the sequence — its "
  "siblings stay open, and a close with no entity_id closes the parent. "
  "get-graph-info lists the entities with their ids; create-entity adds one.",
  "THE GROUP CLOSE: on a group with a consolidation entity, close each "
  "entity's month first (the parent, every member, and an equity-method "
  "member too), then propose-consolidation-entries for the month, then "
  "close-period with the consolidation entity's entity_id. That close is "
  "the group's: it refuses while an entity is open (entity_open), the "
  "month's consolidating entries are neither posted nor drafted "
  "(adjustments_unposted), a residual or intercompany disagreement is left "
  "(residual_unexplained; allow_unexplained_residuals closes over it, named "
  "in the audit note), or the consolidated statements fail their checks "
  "(consolidated_does_not_foot). To change a member's closed month after "
  "the group has closed it, reopen the group's month first.",
]


def _build_playbook(mode: str) -> dict[str, Any]:
  """Assemble the playbook payload for the requested mode."""
  overview = (
    "The month-end close turns a synced general ledger into a locked, "
    "reported fiscal period. Recurring adjusting entries (depreciation, "
    "amortization, prepaid roll-off) are modeled as SCHEDULES that "
    "auto-emit period obligations; closing a period drafts those entries, "
    "posts them, and advances the calendar. Run get-close-playbook whenever "
    "you're unsure of the sequence — it is version-locked to this build."
  )
  payload: dict[str, Any] = {
    "version_note": (
      "Version-locked to the deployed build: tool names, the sequence, and "
      "the rules below match the tools currently exposed by this server."
    ),
    "mode": mode,
    "overview": overview,
  }
  if mode in ("initiate", "overview"):
    payload["initiate_first_close"] = _INITIATE_SEQUENCE
    payload["schedule_authoring"] = _SCHEDULE_AUTHORING
  if mode in ("recurring", "overview"):
    payload["recurring_close_sequence"] = _RECURRING_SEQUENCE
  payload["key_rules"] = _KEY_RULES
  payload["related_tools"] = [
    "get-fiscal-calendar",
    "initialize-fiscal-calendar",
    "change-calendar-start",
    "get-period-close-status",
    "create-information-block",
    "promote-obligations",
    "create-event-block",
    "list-period-drafts",
    "get-trial-balance",
    "list-journal-entries",
    "list-reconciliations",
    "close-period",
    "search-documents",
    "get-graph-schema",
    "get-unmapped-elements",
    "suggest-mapping",
  ]
  return payload


# ────────────────────────────────────────────────────────────────────────────
# get-close-playbook
# ────────────────────────────────────────────────────────────────────────────


class GetClosePlaybookTool:
  """Return the version-locked month-end close playbook (guidance only)."""

  def __init__(self, graph_client):
    self.client = graph_client

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "get-close-playbook",
      "description": """Get the canonical month-end close playbook — the tool sequence, the setup decisions, and the gotchas that no single tool's schema makes obvious. **Call this FIRST when setting up or running a close** (or whenever you're unsure what to call next). Guidance only — no data, no side effects, safe on read-only graphs. Version-locked to this build, so it never drifts from the actual tools.

**WHEN TO USE:**
- Before authoring recurring schedules (depreciation/amortization/prepaid) for the first time → mode="initiate"
- Before running a monthly close → mode="recurring"
- Any time the close workflow is unclear → mode="overview" (default)

**RELATED TOOLS:** call `search-documents` for this company's own "close procedures" document — it captures tenant-specific accounts/quirks and references this generic playbook.

**RETURNS:** the close overview, the ordered tool sequence for the chosen mode, schedule-authoring rules (incl. one-schedule-per-debit/credit-pair), and key gotchas (period-identifier shapes, amounts-in-cents, which block types 501, close blockers).""",
      "inputSchema": {
        "type": "object",
        "properties": {
          "mode": {
            "type": "string",
            "enum": ["overview", "initiate", "recurring"],
            "description": (
              "Which slice of the playbook to return. 'initiate' = first-time "
              "setup (bootstrap schedules from history + interview). "
              "'recurring' = run a monthly close. 'overview' (default) = both."
            ),
          },
        },
        "required": [],
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> Any:
    mode = arguments.get("mode") or "overview"
    if mode not in ("overview", "initiate", "recurring"):
      mode = "overview"
    return _build_playbook(mode)
