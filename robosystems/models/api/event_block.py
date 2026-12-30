"""API models for the Event Block surface.

Wire shapes for capturing real-world business events and, via the handler
registry, turning them into GL transactions. The storage model is
`models/extensions/roboledger/event.py`.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

EventClass = Literal["economic", "support"]
EventCategory = Literal[
  # Economic categories — change resources, drive GL postings.
  "sales",
  "purchase",
  "financing",
  "payroll",
  "treasury",
  "adjustment",
  "recognition",
  "other",
  # Support categories — value-chain / audit-trail primitives, no GL impact.
  # Valid only when event_class='support'; the DB CHECK enforces the pairing.
  "control",
  "approval",
  "reconciliation",
  "inquiry",
]
ResourceType = Literal[
  "goods",
  "services",
  "money",
  "right",
  "obligation",
  "information",
  "labor",
]

# Keep in sync with `models.extensions.roboledger.event.EVENT_ACTIONS`.
EventAction = Literal[
  "produce",
  "raise",
  "consume",
  "lower",
  "use",
  "cite",
  "work",
  "deliverService",
  "pickup",
  "dropoff",
  "accept",
  "transferCustody",
  "transferAllRights",
  "transfer",
  "move",
  "modify",
  "combine",
  "separate",
  "copy",
]


# The event types that are obligations, which a due date belongs to.
OBLIGATION_EVENT_TYPES: frozenset[str] = frozenset({"invoice_issued", "bill_received"})


class DischargeAllocation(BaseModel):
  """How much of a payment went to one invoice or bill."""

  obligation_event_id: str = Field(
    ..., description="The `invoice_issued` or `bill_received` event it settles."
  )
  amount: int = Field(
    ..., gt=0, description="Positive cents of the payment applied to it."
  )


class CreateEventBlockRequest(BaseModel):
  """Write surface for a single business event."""

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "event_type": "invoice_issued",
          "event_category": "sales",
          "event_class": "economic",
          "agent_id": "ent_customer_acme",
          "resource_type": "services",
          "occurred_at": "2026-05-01T14:30:00Z",
          "source": "quickbooks",
          "external_id": "qb_inv_4521",
          "external_url": "https://app.qbo.intuit.com/app/invoice?txnId=4521",
          "amount": 250000,
          "currency": "USD",
          "description": "April consulting retainer — Acme Corp",
          "metadata": {
            "invoice_number": "INV-2026-0421",
            "terms": "net_30",
          },
          "dimension_ids": ["dim_dept_consulting"],
        },
        {
          "event_type": "bank_transaction",
          "event_category": "treasury",
          "event_class": "economic",
          "occurred_at": "2026-05-03T00:00:00Z",
          "source": "plaid",
          "external_id": "plaid_txn_abc123",
          "amount": -125000,
          "currency": "USD",
          "description": "ACH out — Office rent May 2026",
          "metadata": {
            "merchant_name": "Westlake Properties LLC",
            "category": ["Rent"],
          },
          "apply_handlers": True,
        },
        {
          "event_type": "control_executed",
          "event_category": "control",
          "event_class": "support",
          "occurred_at": "2026-05-06T16:00:00Z",
          "source": "manual",
          "description": "Monthly bank reconciliation completed",
          "metadata": {
            "control_id": "ctl_bank_recon_monthly",
            "reconciled_balance": 4287500,
          },
        },
      ]
    }
  )

  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity whose books the event lands in, by id; every GL row its "
      "handler writes follows it. Omit for the group parent."
    ),
  )
  event_type: str = Field(
    ...,
    description="Open vocabulary: 'invoice_issued' | 'contract_signed' | 'bank_transaction' | ...",
  )
  event_category: EventCategory = Field(
    ...,
    description=(
      "REA classification. Economic categories (sales, purchase, financing, "
      "payroll, treasury, adjustment, recognition, other) require "
      "event_class='economic'. Support categories (control, approval, "
      "reconciliation, inquiry) require event_class='support'. The DB CHECK "
      "rejects mismatched pairings."
    ),
  )
  event_class: EventClass = Field(
    default="economic",
    description=(
      "REA event class. 'economic' events change resources and drive GL "
      "postings; 'support' events are audit-trail / value-chain primitives "
      "(typically captured with apply_handlers=False)."
    ),
  )
  event_action: EventAction | None = Field(
    default=None,
    description=(
      "Canonical action verb refining `event_category`. Disambiguates "
      "concepts ERPs collapse: `transferAllRights` (ownership transfer, "
      "no physical movement) vs `transferCustody` (physical only, no "
      "rights transfer) — load-bearing for consignment, drop-shipping, "
      "marketplace settlement, escrow. Optional; null is valid for "
      "legacy events and during adapter rollout."
    ),
  )

  # REA primitives
  agent_id: str | None = Field(
    default=None,
    description=(
      "ID of the counterparty agent (customer, vendor, employee, "
      "lender) involved in the event. `null` for internal-only events."
    ),
  )
  resource_type: ResourceType | None = Field(
    default=None,
    description=(
      "REA resource kind being exchanged. One of: `goods`, `services`, "
      "`money`, `right`, `obligation`, `information`, `labor`."
    ),
  )
  resource_element_id: str | None = Field(
    default=None,
    description=(
      "ID of the specific element being exchanged, when known (e.g. "
      "the cash account for a treasury movement, the inventory item "
      "for a sale)."
    ),
  )

  # Occurrence
  occurred_at: datetime = Field(
    ..., description="When the event happened in the real world"
  )
  effective_at: datetime | None = Field(
    default=None,
    description="Accounting recognition date, if different from occurred_at",
  )
  due_date: date | None = Field(
    default=None,
    description=(
      "When an obligation falls due: an `invoice_issued` or a "
      "`bill_received`. Give it, or `terms_days`; with neither, the "
      "obligation is due on receipt. Refused on any other event type."
    ),
  )
  terms_days: int | None = Field(
    default=None,
    ge=0,
    le=3650,
    description=(
      "Net terms in days from `occurred_at` (30 for net 30), in place of "
      "`due_date`. Only on an `invoice_issued` or a `bill_received`."
    ),
  )

  # Provenance
  source: str = Field(
    ...,
    description=(
      "'manual' | 'system' | 'schedule', a connected provider name "
      "(e.g. 'quickbooks'), or a source_name registered via an "
      "'external' connection. Validated against the graph's registered "
      "connections."
    ),
  )
  external_id: str | None = Field(
    default=None,
    description=(
      "Source-system dedup key. (source, external_id) is enforced unique "
      "when external_id is provided, so retries from external adapters are "
      "idempotent at the DB level."
    ),
  )
  external_url: str | None = Field(
    default=None, description="Deep link back to source-system record"
  )
  source_version: int | None = Field(
    default=None,
    ge=1,
    description=(
      "The source's revision of this record: a number that only grows, such "
      "as a revision counter or a last-modified timestamp. It matters for a "
      "`journal_entry_recorded` event from the external ledger that keeps "
      "the entity's books (a connection registered with `ledger`): sending "
      "the same `external_id` again with a higher version replaces the "
      "entry in the books, in an open period. An equal or lower version, "
      "or none, is the 409 of a repeat delivery. From any other source it is "
      "stored and has no effect."
    ),
  )

  # Economic value (minor currency units — cents, signed)
  amount: int | None = Field(
    default=None,
    description=(
      "Economic value of the event in **cents** of `currency`, signed. "
      "Sign convention follows the perspective of the entity that owns "
      "the graph: inflows positive, outflows negative. `null` for "
      "non-economic events (e.g. `event_class='support'`)."
    ),
  )
  currency: str = Field(
    default="USD",
    description="ISO 4217 currency code for `amount`.",
  )

  # Payload
  description: str | None = Field(
    default=None,
    description="Free-text human-readable summary of the event.",
  )
  metadata: dict[str, Any] = Field(
    default_factory=dict,
    description=(
      "Free-form payload, opaque to the event surface. When "
      "`apply_handlers=True`, the matched handler's metadata schema "
      "validates this dict — required keys depend on the handler "
      "registered for `event_type`. Use `preview-event-block` to "
      "discover the expected shape without writing."
    ),
  )
  dimension_ids: list[str] = Field(
    default_factory=list,
    description=(
      "Management dimension members tagging this event (department, "
      "class, location, project), one per axis. Every line its handler "
      "writes carries them on the axes the line does not tag itself."
    ),
  )

  # REA duality links: obligation origin and discharge.
  obligated_by_event_id: str | None = Field(
    default=None,
    description=(
      "Forward-materialization link: the event that scheduled or obligated "
      "this one (e.g. depreciation entries point at the asset_acquired event)."
    ),
  )
  discharges_event_id: str | None = Field(
    default=None,
    description=(
      "Settlement link: the obligation this event discharges (e.g. "
      "cash_received pointing at the originating sale_invoiced). Needs an "
      "`amount`, and the entry must post at least that much to the account "
      "the invoice or bill stands on."
    ),
  )
  document_id: str | None = Field(
    default=None,
    description=(
      "The stored document this event rests on, as evidence: the invoice "
      "PDF, the vendor bill, the receipt photo (upload it with "
      "create-document-upload and complete-document-upload). Must be a "
      "document on this graph. While the event is live, the document "
      "cannot be deleted."
    ),
  )

  apply_handlers: bool = Field(
    default=False,
    description=(
      "When True, resolves the event_type to a handler (Python registry "
      "first, then DSL) and fires it atomically with event creation."
    ),
  )

  @model_validator(mode="after")
  def _due_date_is_an_obligations(self) -> CreateEventBlockRequest:
    if self.due_date is None and self.terms_days is None:
      return self
    if self.event_type not in OBLIGATION_EVENT_TYPES:
      raise ValueError(
        "due_date and terms_days belong to an obligation (an invoice_issued "
        f"or a bill_received), not a {self.event_type}."
      )
    if self.due_date is not None and self.terms_days is not None:
      raise ValueError("Give due_date or terms_days, not both.")
    return self

  def resolved_due_date(self) -> date | None:
    """The stated due date, or ``occurred_at`` plus ``terms_days``."""
    if self.terms_days is not None:
      return self.occurred_at.date() + timedelta(days=self.terms_days)
    return self.due_date


class EventBlockEnvelope(BaseModel):
  """Read projection for a single event block.

  Returned by `create-event-block`, `update-event-block`,
  `preview-event-block`, and the read-side `get-event-block`. Mirrors
  the request shape plus server-assigned fields (id, status, audit
  timestamps) and the four nullable correction/duality links.
  """

  model_config = ConfigDict(from_attributes=True)

  id: str = Field(..., description="Event ID (`evt_*` ULID).")
  event_type: str = Field(
    ...,
    description=(
      "Open-vocabulary event type (e.g. `invoice_issued`, "
      "`bank_transaction`, `control_executed`)."
    ),
  )
  event_category: str = Field(
    ...,
    description=(
      "REA category, scoped by `event_class` — economic (`sales`, "
      "`purchase`, `financing`, `payroll`, `treasury`, `adjustment`, "
      "`recognition`, `other`), support (`control`, `approval`, "
      "`reconciliation`, `inquiry`), or operational (`pipeline`, "
      "`engagement`, `schedule`, `other`) for occurrences that drive no "
      "GL — a lead, a lifecycle change, an outreach, a schedule setup."
    ),
  )
  status: str = Field(
    ...,
    description=(
      "Lifecycle state. One of: `captured` (raw, pre-classification), "
      "`classified` (handler ran, GL pending), `committed` (GL "
      "entries posted), `pending` (committed but awaiting fulfillment "
      "of an obligation), `fulfilled` (obligation discharged — "
      "retractable while its ledger rows are still drafts), "
      "`voided` (canceled — terminal), `superseded` (replaced by a "
      "corrected event — terminal). See `UpdateEventBlockRequest"
      ".transition_to` for the valid transition graph."
    ),
  )
  occurred_at: datetime = Field(
    ..., description="When the event happened in the real world (UTC)."
  )
  effective_at: datetime | None = Field(
    default=None,
    description="Accounting recognition date, when different from `occurred_at`.",
  )
  due_date: date | None = Field(
    default=None,
    description=(
      "When the obligation falls due (an `invoice_issued` or a "
      "`bill_received`); null when none was stated, which reads as due on "
      "receipt, and on every other event type."
    ),
  )
  source: str = Field(
    ...,
    description=(
      "Capture source: `manual`, `system`, `schedule`, a connected "
      "provider name (e.g. `quickbooks`), or a registered external "
      "source_name. Used for adapter routing."
    ),
  )
  external_id: str | None = Field(
    default=None,
    description=(
      "Source-system dedup key. Unique with `source` when set, so "
      "adapter retries are idempotent."
    ),
  )
  external_url: str | None = Field(
    default=None, description="Deep link back to the source-system record."
  )
  amount: int | None = Field(
    default=None,
    description=(
      "Economic value in **cents** of `currency`, signed (inflows "
      "positive, outflows negative). `null` for non-economic events."
    ),
  )
  currency: str = Field(..., description="ISO 4217 currency code for `amount`.")
  description: str | None = Field(
    default=None, description="Free-text human-readable summary."
  )
  metadata: dict[str, Any] = Field(
    ...,
    description=(
      "Free-form payload — handler-specific keys when the event ran "
      "through a handler, otherwise whatever the adapter captured."
    ),
  )
  is_reconciling_item: bool = Field(
    default=False,
    description=(
      "True when this event is a reconciling item: a source re-sync "
      "surfaced a changed upstream payload for an event whose GL is "
      "already posted (committed/fulfilled are immutable to sync) — "
      "the local books legitimately no longer mirror the source, and "
      "the difference awaits an explicit disposition (restate the "
      "affected months, or book a catch-up entry in the open period). "
      "The live payload and GL are untouched; the incoming payload is "
      "stashed in `metadata.drift_payload` with "
      "`metadata.drift_detected_at`."
    ),
  )
  dimension_ids: list[str] = Field(
    ...,
    description=(
      "Dimension-member IDs tagging this event (department, fund, "
      "project). Propagate to GL entries produced by the handler."
    ),
  )

  event_class: str = Field(
    ...,
    description=(
      "REA event class — `economic` (drives GL postings) or `support` "
      "(audit-trail / value-chain primitive, no GL impact)."
    ),
  )
  event_action: EventAction | None = Field(
    default=None,
    description=(
      "Canonical action verb refining `event_category`. Null when the "
      "source adapter or capture path didn't supply one."
    ),
  )

  agent_id: str | None = Field(
    default=None, description="Counterparty agent ID, when the event involves one."
  )
  resource_type: str | None = Field(
    default=None,
    description=(
      "REA resource kind being exchanged (`goods`, `services`, "
      "`money`, `right`, `obligation`, `information`, `labor`)."
    ),
  )
  resource_element_id: str | None = Field(
    default=None,
    description="Specific element ID being exchanged, when known.",
  )

  replaced_by_event_id: str | None = Field(
    default=None,
    description=(
      "ID of the event that replaces this one. Set when this event "
      "was superseded (`status='superseded'`); points forward in the "
      "correction chain."
    ),
  )
  replaces_event_id: str | None = Field(
    default=None,
    description=(
      "ID of the event this one replaces, when applicable. Points "
      "backward in the correction chain. Mirror of "
      "`replaced_by_event_id` on the predecessor."
    ),
  )

  obligated_by_event_id: str | None = Field(
    default=None,
    description=(
      "Forward-materialization link — the event that scheduled or "
      "obligated this one (e.g. depreciation entries point at the "
      "originating `asset_acquired` event)."
    ),
  )
  discharges_event_id: str | None = Field(
    default=None,
    description=(
      "Settlement link — the obligation this event discharges (e.g. "
      "`cash_received` pointing at the originating `sale_invoiced`)."
    ),
  )
  document_id: str | None = Field(
    default=None,
    description=(
      "The stored document the event rests on (an invoice, a bill, a "
      "receipt, a statement); read it with get-document."
    ),
  )

  created_at: datetime = Field(..., description="Row creation timestamp (UTC).")
  created_by: str = Field(
    ...,
    description=(
      "ID of the user who captured the event. For adapter-sourced "
      "events, the system actor associated with the adapter."
    ),
  )


class UpdateEventBlockRequest(BaseModel):
  """Status transitions and field corrections for an event block.

  All fields except event_id are optional — only supplied fields are updated.
  """

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "event_id": "evt_abc123",
          "transition_to": "committed",
        },
        {
          "event_id": "evt_abc123",
          "effective_at": "2026-04-30T23:59:59Z",
          "description": "Reviewed and approved by controller",
          "metadata_patch": {
            "reviewed_by": "usr_controller_jane",
            "review_note": "Recognized in April per terms",
          },
        },
        {
          "event_id": "evt_oldwrong",
          "transition_to": "superseded",
          "superseded_by_id": "evt_newcorrect",
        },
      ]
    }
  )

  event_id: str = Field(
    ...,
    description="Target event ID.",
  )

  # Status transition
  transition_to: (
    Literal["classified", "committed", "pending", "fulfilled", "voided", "superseded"]
    | None
  ) = Field(
    default=None,
    description=(
      "Status transition. Valid moves depend on current status: "
      "captured → classified | committed | voided | superseded; "
      "classified → committed | pending | fulfilled | voided | superseded; "
      "committed → pending | fulfilled | voided | superseded; "
      "pending → fulfilled | voided | superseded; "
      "fulfilled → voided | superseded. A retraction (voided, superseded) "
      "is final and is refused from any status once the event's ledger "
      "rows have posted or it has published to QuickBooks — reverse the "
      "posted entries instead. "
      "captured → classified records an account choice without posting "
      "(bank-feed lines: patch classified_element_id, or "
      "accept_suggestion: true, in the same call); the later commit fires "
      "the handler. Note: classified and fulfilled are otherwise set by "
      "handlers, not by callers, but the transition is allowed for corrections."
    ),
  )
  superseded_by_id: str | None = Field(
    default=None,
    description="New event id that replaces this one. Required when transition_to='superseded'.",
  )

  # Field corrections
  description: str | None = Field(
    default=None,
    description=(
      "Replacement free-text summary. Unset = unchanged; pass an empty string to clear."
    ),
  )
  effective_at: datetime | None = Field(
    default=None,
    description=(
      "New accounting recognition date. Unset = unchanged. Useful "
      "when an event was captured against the wrong period."
    ),
  )
  due_date: date | None = Field(
    default=None,
    description=(
      "New due date of an obligation (an `invoice_issued` or a "
      "`bill_received`), such as an extension granted. Unset = unchanged. "
      "It moves no ledger row, so it is accepted in a closed period."
    ),
  )
  metadata_patch: dict[str, Any] = Field(
    default_factory=dict,
    description="Key-value pairs merged into existing metadata (additive patch, not replace).",
  )
  event_action: EventAction | None = Field(
    default=None,
    description=(
      "Set or correct the canonical action verb. Unset = unchanged. "
      "Useful when an adapter improvement makes a previously-NULL verb "
      "fillable, or when reclassifying after the fact."
    ),
  )

  # Duality late-binding (e.g. mark a payment as discharging an invoice
  # after the fact, when the link wasn't known at capture time).
  obligated_by_event_id: str | None = Field(
    default=None, description="Set/update the forward-materialization link."
  )
  discharges_event_id: str | None = Field(
    default=None,
    description=(
      "Set the settlement link: the one invoice or bill this payment "
      "settles, at its full amount; an empty string clears it. Replaces any "
      "`discharge_allocations`. Checked as they are, and refused on an "
      "event with no `amount`."
    ),
  )
  discharge_allocations: list[DischargeAllocation] | None = Field(
    default=None,
    description=(
      "What this payment settles, document by document: one row per "
      "invoice or bill with the positive cents applied to it, together at "
      "most the payment's amount (the rest is unapplied). Replaces any held; "
      "an empty list clears them, and the settlement link becomes the first "
      "row's. Each must be an obligation of this event's entity, not voided: "
      "an invoice for money in, a bill for money out; a journal entry, which "
      "moves no cash, may settle either (bills converted into a note). Once "
      "posted, the payment must post at least what it settles to the "
      "accounts those documents stand on. A person chooses them; "
      "the open items a bank line may settle are `list-discharge-candidates` "
      "over MCP and `dischargeCandidates` over GraphQL."
    ),
  )
  document_id: str | None = Field(
    default=None,
    description=(
      "Set or replace the stored document the event rests on; an empty "
      "string detaches it. Must be a document on this graph. Unset = "
      "unchanged."
    ),
  )

  source_retracted: bool = Field(
    default=False,
    description=(
      "With `transition_to: voided`, for an event from the external ledger "
      "that keeps the entity's books: the source no longer holds this "
      "record, so its posted entries are taken out of the books and the "
      "event is voided, in an open period. Refused for any other event."
    ),
  )

  @model_validator(mode="after")
  def _one_way_to_settle(self) -> UpdateEventBlockRequest:
    if self.discharges_event_id is not None and self.discharge_allocations is not None:
      raise ValueError("Give discharges_event_id or discharge_allocations, not both.")
    return self

  @model_validator(mode="after")
  def _a_retraction_voids(self) -> UpdateEventBlockRequest:
    if self.source_retracted and self.transition_to != "voided":
      raise ValueError("source_retracted goes with transition_to='voided'.")
    return self


# ───────────────────────────────────────────────────────────────────────────
# execute-event-block — publish event to source-of-truth
# ───────────────────────────────────────────────────────────────────────────


class ExecuteEventBlockRequest(BaseModel):
  """Request to publish an event to the source-of-truth system.

  For events on a connection with `write_policy='qb_authoritative'`
  (or `'hybrid'`), this triggers a synchronous write to QuickBooks:
  each draft entry posts as its own JournalEntry, with the entry id as
  the RequestId, and its QuickBooks id is recorded per entry on
  `event.metadata.qb_entry_ids`. The event goes `fulfilled` once no
  draft remains. When QuickBooks rejects an entry, what landed is kept,
  the status is unchanged, and the error is stamped on
  `event.metadata.last_outbound_error` and returned as `qb_error`.

  Events on `'native'` or `'shadow'` books pass through with no QB write.
  """

  event_id: str = Field(
    ...,
    description=(
      "Event ID (`evt_*` ULID) to publish. The event's "
      "`metadata.connection_id` determines which QB connection to write "
      "to; the connection's `write_policy` governs whether a write fires."
    ),
  )
  connection_id: str | None = Field(
    default=None,
    description=(
      "Override for the connection to route the write through. Used by "
      "the close-period batch path where schedule-originated events "
      "don't carry `connection_id` in their metadata. When unset, the "
      "command reads `event.metadata.connection_id`."
    ),
  )


class ExecuteEventBlockResponse(BaseModel):
  """Outcome of an `execute-event-block` call."""

  event_id: str = Field(..., description="Echo of the event ID.")
  status: str = Field(
    ...,
    description=(
      "The event's status after the call. Unchanged when no write fired "
      "(native policy, a source that does not publish) or when drafts in a "
      "later period are still unpublished. `'fulfilled'` once every draft "
      "entry of the event is in QuickBooks and posted. Also unchanged when "
      "QuickBooks rejected an entry — see `qb_error`; retry after fixing "
      "the underlying issue."
    ),
  )
  qb_external_id: str | None = Field(
    default=None,
    description=(
      "QuickBooks JournalEntry ID of the first entry this call published. "
      "Null when nothing was published. When a call publishes several "
      "entries, `qb_entry_ids` holds them all."
    ),
  )
  qb_entry_ids: dict[str, str] | None = Field(
    default=None,
    description=(
      "Every entry of the event now in QuickBooks: ledger entry ID → "
      "QuickBooks JournalEntry ID. Null when none are."
    ),
  )
  qb_error: dict | None = Field(
    default=None,
    description=(
      "QB rejection detail when a publish failed. Shape: "
      "`{code, message, qb_response_at}`. Operator retries after "
      "fixing CoA mapping / amount validation / closed-period."
    ),
  )
