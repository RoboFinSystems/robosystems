"""Agent API models — counterparty CRUD surface.

An Agent is any economic counterparty the entity transacts with —
customers, vendors, employees, lenders, government bodies, etc. Agents
are referenced by transactions and events. They carry
identity (legal name, tax ID, DUNS, LEI) and contact details, plus
source-system linkage for sync from QuickBooks / Xero / Plaid.

Agents have no balance and aren't elements: they're the "with whom"
dimension on Transactions. A counterparty can carry a default account,
which suggests where its bank lines go; it never posts by itself.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class CreateAgentRequest(BaseModel):
  """Create a new economic counterparty.

  `agent_type` is the relationship category (customer, vendor,
  employee, etc.) — the same legal entity may have multiple Agent rows
  if they play multiple roles (e.g. a vendor who also became a
  customer). `source` distinguishes integration-imported rows from
  native-created ones; `external_id` carries the source-system's
  primary key for sync.
  """

  agent_type: str = Field(
    ...,
    description=(
      "Relationship category: 'customer' | 'vendor' | 'employee' | "
      "'owner' | 'supplier' | 'government' | 'lender' | 'self' | 'other'."
    ),
  )
  name: str = Field(..., description="Display name shown in lists and on transactions.")
  legal_name: str | None = Field(
    default=None, description="Full registered legal name (when different from `name`)."
  )

  # Economic identifiers
  tax_id: str | None = Field(
    default=None,
    description=(
      "Tax ID (EIN / SSN / VAT), kept for 1099 and withholding reporting; no "
      "report reads it yet."
    ),
  )
  registration_number: str | None = Field(
    default=None,
    description="Registry-issued company number (e.g. state corp file number).",
  )
  duns: str | None = Field(default=None, description="Dun & Bradstreet DUNS number.")
  lei: str | None = Field(
    default=None, description="Legal Entity Identifier (ISO 17442)."
  )

  # Contact
  email: str | None = None
  phone: str | None = None
  address: dict | None = Field(
    default=None,
    description=(
      "Free-form address object (e.g. "
      '{"line1": "...", "city": "...", "state": "...", "postal_code": "..."}).'
    ),
  )

  # Source system linkage
  source: str = Field(
    default="native",
    description=(
      "Provenance: 'native' (created in-app), 'quickbooks' / 'xero' / "
      "'plaid' (synced from integration). Drives reconciliation behavior."
    ),
  )
  external_id: str | None = Field(
    default=None,
    description="Source system primary key — used to match on subsequent syncs.",
  )

  # State
  is_active: bool = Field(
    default=True,
    description="Inactive agents stay in history but can't be picked for new txns.",
  )
  is_1099_recipient: bool = Field(
    default=False,
    description=(
      "Marks a vendor as 1099-eligible: a flag a year-end 1099 summary will "
      "read. No report reads it yet."
    ),
  )

  metadata: dict = Field(default_factory=dict)

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "agent_type": "vendor",
          "name": "Acme Office Supplies",
          "tax_id": "12-3456789",
          "is_1099_recipient": True,
        },
        {
          "agent_type": "customer",
          "name": "Big Co Inc",
          "legal_name": "Big Co Incorporated",
          "email": "ap@bigco.example.com",
          "address": {
            "line1": "100 Main St",
            "city": "Seattle",
            "state": "WA",
            "postal_code": "98101",
          },
        },
        {
          "agent_type": "employee",
          "name": "Jane Q. Public",
          "source": "native",
        },
      ]
    }
  )


class UpdateAgentRequest(BaseModel):
  """Patch an agent. All fields except `agent_id` are optional —
  pass only what changes. `metadata_patch` is deep-merged into the
  existing metadata dict.
  """

  agent_id: str = Field(..., description="The agent to update.")

  name: str | None = None
  legal_name: str | None = None
  tax_id: str | None = None
  registration_number: str | None = None
  duns: str | None = None
  lei: str | None = None
  email: str | None = None
  phone: str | None = None
  address: dict | None = None
  is_active: bool | None = Field(
    default=None,
    description="Toggle activation. Inactive agents are hidden from new-transaction pickers.",
  )
  is_1099_recipient: bool | None = None
  classification_element_id: str | None = Field(
    default=None,
    description=(
      "The chart account this counterparty's bank lines are usually "
      "classified to, suggested on each new line. An empty string clears "
      "it. Its still-open lines are re-suggested at once. Omit to keep."
    ),
  )
  classification_mode: Literal["suggest", "always_ask"] | None = Field(
    default=None,
    description=(
      "`suggest` offers the default on each line; `always_ask` offers none, "
      "for a counterparty whose lines go to different accounts. Omit to keep."
    ),
  )
  classification_entity_id: str | None = Field(
    default=None,
    description=(
      "The entity whose bank lines the default above is for. Each entity "
      "keeps its own default, on its own chart. Omit for the group parent."
    ),
  )
  metadata_patch: dict = Field(
    default_factory=dict,
    description=(
      "Deep-merged into agent.metadata. Pass `{}` to leave unchanged. The "
      "default classification is set with the fields above, not here."
    ),
  )

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "agent_id": "agt_01HVF8T0M2YTAY3BBNRH0V0",
          "is_1099_recipient": True,
          "tax_id": "12-3456789",
        },
        {
          "agent_id": "agt_01HVF8T0M2YTAY3BBNRH0V0",
          "is_active": False,
        },
      ]
    }
  )


class AgentClassification(BaseModel):
  """A counterparty's default account for one entity's lines, learned from
  committed lines or set by hand."""

  entity_id: str = Field(..., description="The entity whose lines it is for.")
  element_id: str = Field(..., description="The default chart account.")
  account_name: str | None = Field(default=None, description="The account's name.")
  mode: str = Field(
    ...,
    description=("`suggest`: offered on each new line. `always_ask`: never offered."),
  )
  confirmations: int = Field(
    ..., description="Committed lines that went to this account."
  )
  overrides: int = Field(
    ..., description="Committed lines that went elsewhere while it was the default."
  )
  set_by: str | None = Field(default=None, description="Who set or last moved it.")
  set_at: str | None = Field(default=None, description="When it was set or last moved.")
  learned_from: str | None = Field(
    default=None, description="The committed line it was learned from, when it was."
  )


class LearnClassificationDefaultsRequest(BaseModel):
  """Seed counterparty defaults from the bank lines already committed."""

  # A body that names none of this command's fields is not a request for it.
  model_config = ConfigDict(extra="forbid")

  dry_run: bool = Field(
    default=False, description="Report what would be learned without writing it."
  )


class LearnClassificationDefaultsResponse(BaseModel):
  """What seeding the defaults learned."""

  agents_learned: int = Field(
    ...,
    description=(
      "Defaults learned from committed lines, one per counterparty and entity."
    ),
  )
  agents_kept: int = Field(
    ...,
    description=(
      "Counterparty and entity pairs that already had a default, left as they were."
    ),
  )
  lines_read: int = Field(
    ..., description="Committed lines classified to a single account that were read."
  )
  open_lines_resuggested: int = Field(
    ..., description="Still-open lines whose suggestion changed as a result."
  )
  dry_run: bool


class LedgerAgentResponse(BaseModel):
  model_config = ConfigDict(from_attributes=True)

  id: str
  agent_type: str
  name: str
  legal_name: str | None = None

  tax_id: str | None = None
  registration_number: str | None = None
  duns: str | None = None
  lei: str | None = None

  email: str | None = None
  phone: str | None = None
  address: dict | None = None

  source: str
  external_id: str | None = None

  is_active: bool
  is_1099_recipient: bool
  classification: AgentClassification | None = Field(
    default=None,
    description="The default account the group parent's bank lines are suggested.",
  )
  classifications: list[AgentClassification] = Field(
    default_factory=list,
    description="The default account for each entity's bank lines, one per entity.",
  )

  created_at: datetime | None = None
  updated_at: datetime | None = None
  created_by: str | None = None


class TransactionSummary(BaseModel):
  """Minimal transaction projection for agent activity timeline."""

  id: str
  type: str
  date: str
  amount: float = Field(..., description="Amount in dollars of `currency`.")
  currency: str
  status: str
  description: str | None = None
  triggered_by_event_id: str | None = None


class AgentActivityResponse(BaseModel):
  agent: LedgerAgentResponse
  entity_id: str | None = None
  recent_events: list = Field(
    ...,
    description="Event-block envelopes; each `amount` is in cents of `currency`.",
  )
  recent_transactions: list[TransactionSummary]
  event_count: int
  transaction_count: int


# ── Batch classification ─────────────────────────────────────────────────────


class AcceptSuggestionsRequest(BaseModel):
  """Take the suggestion on every open bank line the filters select."""

  # A body that names none of this command's fields is not a request for it.
  model_config = ConfigDict(extra="forbid")

  entity_id: str | None = Field(
    default=None,
    description="The entity whose inbox to act on. Omit for the group parent.",
  )
  event_ids: list[str] | None = Field(
    default=None,
    description=(
      "Explicit lines, as from the inbox's multi-select; each is answered, "
      "even one that cannot be taken. The other filters still narrow them."
    ),
  )
  source: str | None = Field(
    default=None, description="Only lines from this feed (`plaid`, `mercury`)."
  )
  agent_id: str | None = Field(
    default=None, description="Only one counterparty's lines."
  )
  suggestion_source: str | None = Field(
    default=None,
    description=(
      "Only lines whose suggestion came from here: `open_item` (an open bill "
      "or invoice the line pays exactly), `agent_default` (the "
      "counterparty's learned default) or `tier0` (the bank's category)."
    ),
  )
  occurred_from: date | None = Field(
    default=None, description="Only lines dated on or after this day."
  )
  occurred_to: date | None = Field(
    default=None, description="Only lines dated on or before this day."
  )
  commit: bool = Field(
    default=False,
    description=(
      "Post each taken line as well (captured → committed). Off, the lines "
      "are classified and wait for a person to post them."
    ),
  )
  limit: int = Field(
    default=200,
    ge=1,
    le=1000,
    description=(
      "At most this many lines per call, oldest first; `truncated` in the "
      "response says whether more matched."
    ),
  )
  dry_run: bool = Field(
    default=False,
    description=(
      "Report what each line would do without writing. A closed month is "
      "found only when a line actually posts, so a real run can still skip "
      "one a dry run counted."
    ),
  )


class AcceptSuggestionLine(BaseModel):
  """What the batch did with one line."""

  event_id: str = Field(..., description="The line.")
  outcome: Literal["classified", "committed", "skipped"] = Field(
    ..., description="What happened to it."
  )
  reason: str | None = Field(
    default=None,
    description=(
      "Why a skipped line was not taken: `not_open` (already classified, "
      "posted or retracted), `no_suggestion` (nothing to take, or a name that "
      "matches no account), `source_changed` (the feed changed it after "
      "capture), `needs_review` (the suggestion carries a caution, such as an "
      "amount far above the counterparty's usual; classify the line on its "
      "own), `suggestion_changed` (a line taken earlier in the batch moved "
      "the counterparty's default, so this one's suggestion is not the one "
      "selected; review it again), `closed_period`, `locked` (another process "
      "holds it; retry), or `refused` (the handler would not post the choice)."
    ),
  )
  detail: str | None = Field(
    default=None, description="The refusal's own words, when there was one."
  )
  element_id: str | None = Field(
    default=None, description="The account the suggestion names."
  )
  description: str | None = Field(default=None, description="The line's description.")


class AcceptSuggestionsResponse(BaseModel):
  """The batch's counts, and every line it looked at."""

  selected: int = Field(..., description="Lines the filters matched, before the limit.")
  classified: int = Field(
    ..., description="Lines classified to their suggestion and left to post."
  )
  committed: int = Field(
    ..., description="Lines classified to their suggestion and posted."
  )
  skipped: int = Field(..., description="Lines not taken, each with a reason.")
  truncated: bool = Field(
    ..., description="More lines matched than the limit allowed in this call."
  )
  dry_run: bool = Field(..., description="Nothing was written.")
  lines: list[AcceptSuggestionLine] = Field(
    ..., description="Each line looked at, oldest first."
  )


class ClassificationSourceStats(BaseModel):
  """One suggestion source's share of a month's committed bank lines."""

  source: str = Field(
    ...,
    description=(
      "Where the suggestion came from: `agent_default`, `tier0`, `ai`, or "
      "`none` for lines that carried no suggestion."
    ),
  )
  lines: int = Field(
    ..., description="Committed lines whose suggestion came from here."
  )
  accepted: int = Field(..., description="Lines posted to the account suggested.")
  overridden: int = Field(
    ..., description="Lines posted to another account than the one suggested."
  )
  unsuggested: int = Field(
    ..., description="Lines that had no suggestion, so a person chose."
  )
  split: int = Field(..., description="Lines split across accounts.")


class ClassificationStatsResponse(BaseModel):
  """How a month's bank lines were classified, counted from the lines."""

  period: str = Field(..., description="The month, `YYYY-MM`.")
  entity_id: str | None = Field(default=None, description="The entity counted.")
  lines: int = Field(
    ...,
    description="Committed bank lines in the month that recorded an outcome.",
  )
  accepted: int = Field(..., description="Lines posted to the account suggested.")
  overridden: int = Field(
    ..., description="Lines posted to another account than the one suggested."
  )
  unsuggested: int = Field(
    ..., description="Lines that had no suggestion, so a person chose."
  )
  split: int = Field(..., description="Lines split across accounts.")
  unstamped: int = Field(
    ...,
    description=(
      "Committed lines from before outcomes were recorded; outside the share."
    ),
  )
  human_choice_share: float | None = Field(
    default=None,
    description=(
      "The share of lines that needed a person's choice: everything but "
      "`accepted`, over `lines`. Null when no line recorded an outcome."
    ),
  )
  open_lines: int = Field(
    ..., description="Lines in the month still captured or classified, not posted."
  )
  by_source: list[ClassificationSourceStats] = Field(
    ..., description="The same counts per suggestion source, largest first."
  )
