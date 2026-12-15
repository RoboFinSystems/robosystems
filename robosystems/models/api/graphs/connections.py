"""Shared connection models for all providers."""

from datetime import date, datetime
from typing import Annotated, Literal, Self

from pydantic import (
  BaseModel,
  ConfigDict,
  Field,
  NonNegativeInt,
  StringConstraints,
  ValidationInfo,
  field_validator,
  model_validator,
)

# Provider types
ProviderType = Literal["quickbooks", "external", "mercury", "plaid", "netsuite"]

# Source names an external connection can never claim: platform-emitted
# values, platform adapter providers (current and reserved), and the
# provider discriminators themselves.
RESERVED_SOURCE_NAMES = frozenset(
  {
    "manual",
    "system",
    "schedule",
    "quickbooks",
    "netsuite",
    "mercury",
    "xero",
    "plaid",
    "sec",
    "external",
  }
)


class ConnectionBase(BaseModel):
  """Base connection model."""

  provider: ProviderType = Field(..., description="Connection provider type")
  entity_id: str | None = Field(
    default=None,
    min_length=1,
    description=(
      "QuickBooks: the entity whose books it keeps, which can only be the "
      "group parent; omit it. A bank feed names its entity on its own config."
    ),
  )


class QuickBooksConnectionConfig(BaseModel):
  """QuickBooks-specific connection configuration."""

  # QuickBooks connections are handled through OAuth flow
  # Config will be populated after OAuth completion
  realm_id: str | None = Field(default=None, description="QuickBooks Realm ID")
  refresh_token: str | None = Field(default=None, description="OAuth refresh token")


# A NetSuite field's script id (``cseg_...``, ``custcol_...``, ``department``)
# and a list value's internal id.
NetSuiteFieldId = Annotated[
  str, StringConstraints(pattern=r"^[A-Za-z][A-Za-z0-9_]{0,99}$")
]
NetSuiteInternalId = Annotated[str, StringConstraints(pattern=r"^[0-9]{1,18}$")]

# Journal and line fields the write-back sets itself.
_NETSUITE_WRITEBACK_FIELDS = frozenset(
  {
    "account",
    "approved",
    "credit",
    "debit",
    "externalid",
    "id",
    "line",
    "memo",
    "subsidiary",
    "trandate",
  }
)


class NetSuiteConnectionConfig(BaseModel):
  """NetSuite connection configuration.

  NetSuite keeps the group parent's books, as QuickBooks does. With
  `credential_source: oauth` (the default) the connection is created
  `pending_oauth`: a user signs in to the account through `oauth/init` and
  the callback, which stores that user's grant and starts the first sync.
  With `env` (only on deployments that turn on
  `NETSUITE_ENV_CREDENTIAL_CONNECTIONS_ENABLED`) the deployment's own
  integration credentials (the `NETSUITE_*` secrets) are proven against the
  account at once and the connection is `connected`. Either way it mirrors the books (`shadow`) until its write
  policy is changed. No secret travels in this request.

  `journal_fields` and `line_fields` give values for fields an account makes
  mandatory (a department, a custom segment), sent on every journal the
  write-back posts.
  """

  account_id: str | None = Field(
    None,
    min_length=1,
    max_length=64,
    pattern=r"^[A-Za-z0-9_-]+$",
    description=(
      "The NetSuite account id, as in the account's URLs (a sandbox's ends "
      "in `_SB1`, or `-sb1` in a host name). Required with `env`. With "
      "`oauth` it may be omitted: the user then signs in at NetSuite's "
      "shared login and the account they choose is taken from the callback, "
      "as a QuickBooks company is."
    ),
  )
  subsidiary_id: str | None = Field(
    None,
    pattern=r"^[0-9]+$",
    description=(
      "OneWorld: the internal id of the one subsidiary to load, which must "
      "keep USD books. Required when the account has more than one "
      "non-elimination subsidiary: the sync refuses until it is set."
    ),
  )
  accounting_book_id: str | None = Field(
    None,
    pattern=r"^[0-9]+$",
    description=(
      "Multi-Book Accounting: the internal id of the book to load. Omit on "
      "an account with one book."
    ),
  )
  credential_source: Literal["oauth", "env"] = Field(
    "oauth",
    description=(
      "`oauth`: a user signs in to NetSuite and consents (authorization code "
      "grant with PKCE). `env`: this deployment's own `NETSUITE_*` "
      "credentials."
    ),
  )
  client_id: str | None = Field(
    None,
    min_length=1,
    max_length=128,
    description=(
      "`oauth` only: the client id of the account's integration record, when "
      "it is not the deployment's `NETSUITE_OAUTH_CLIENT_ID`. A public "
      "client has no secret."
    ),
  )
  journal_fields: dict[NetSuiteFieldId, NetSuiteInternalId] = Field(
    default_factory=dict,
    max_length=20,
    description=(
      "Write-back: list fields the account requires on every journal, as "
      "field script id → internal id of the value (e.g. a mandatory "
      "department or custom segment)."
    ),
  )
  line_fields: dict[NetSuiteFieldId, NetSuiteInternalId] = Field(
    default_factory=dict,
    max_length=20,
    description=(
      "Write-back: list fields the account requires on every journal line, "
      "as field script id → internal id of the value."
    ),
  )

  @field_validator("account_id")
  @classmethod
  def normalise_account_id(cls, v: str | None) -> str | None:
    """NetSuite's own spelling (`1234567_SB1`), the one the sign-in callback
    stores, so one account never compares unequal to itself."""
    if v is None:
      return None
    from robosystems.adapters.netsuite.client.auth import account_realm

    return account_realm(v)

  @model_validator(mode="after")
  def validate_account_for_env(self) -> Self:
    """The deployment's own credentials are proven against one account at
    once, so `env` must name it."""
    if self.credential_source == "env" and not self.account_id:
      raise ValueError("account_id is required when credential_source is env")
    return self

  @field_validator("journal_fields", "line_fields")
  @classmethod
  def validate_field_defaults(cls, v: dict[str, str]) -> dict[str, str]:
    """The write-back sets the account, amounts, memo, date and subsidiary
    itself; a default can't replace them."""
    taken = sorted(name for name in v if name.lower() in _NETSUITE_WRITEBACK_FIELDS)
    if taken:
      raise ValueError(
        f"{', '.join(taken)} is set by the write-back and can't have a default"
      )
    return v


class MercuryConnectionConfig(BaseModel):
  """Mercury bank-feed connection configuration.

  A bank feed is native accounting: the entity its accounts land on must
  already have a chart of accounts and must not be the one QuickBooks keeps
  (the group parent, while QuickBooks is connected). Over OAuth (the hosted
  default) the connection is created `pending_oauth` and activated by the
  callback. `api_key` — a personal **read-only** Mercury token — connects
  at once without a browser round-trip, but only on deployments that turn
  on `MERCURY_API_KEY_CONNECTIONS_ENABLED` (self-hosted and local); the
  hosted product refuses it.
  """

  since_date: date | None = Field(
    default=None,
    description=(
      "First day of the backfill (ISO 8601). Defaults to two years back. "
      "Incremental syncs never look back before it, and lines dated in a "
      "closed period are never captured."
    ),
  )
  include_treasury: bool = Field(
    default=True,
    description="Capture treasury-account activity alongside checking/savings.",
  )
  api_key: str | None = Field(
    default=None,
    min_length=8,
    description=(
      "A personal read-only Mercury API token, for deployments that allow "
      "the api_key credential mode. Omit to connect over OAuth."
    ),
  )
  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity whose books the feed's accounts land on: a subsidiary's "
      "id, or omit for the group parent. Required when QuickBooks keeps the "
      "parent's books. Each account can be moved to another entity later "
      "with `link-bank-account`."
    ),
  )


class PlaidConnectionConfig(BaseModel):
  """Plaid bank-feed connection configuration.

  A bank feed is native accounting: the entity its accounts land on must
  already have a chart of accounts and must not be the one QuickBooks keeps
  (the group parent, while QuickBooks is connected). The connection is
  created `pending_oauth`; `POST /oauth/init` returns a `link_token` for
  Plaid Link, and the `public_token` Link hands back completes it through
  `POST /oauth/callback/plaid` (as `code`). One connection per institution
  login; a graph can hold several.
  """

  since_date: date | None = Field(
    default=None,
    description=(
      "First day of the backfill (ISO 8601), and how much history Plaid is "
      "asked to pull for the new Item (at most two years). Defaults to as "
      "far back as Plaid goes. Lines dated in a closed period are never "
      "captured, whatever the window."
    ),
  )
  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity whose books the feed's accounts land on: a subsidiary's "
      "id, or omit for the group parent. Required when QuickBooks keeps the "
      "parent's books. Each account can be moved to another entity later "
      "with `link-bank-account`."
    ),
  )


class ExternalConnectionConfig(BaseModel):
  """External-integration connection configuration.

  Registers a source namespace for an integration the platform does not
  run: the connection is registration + telemetry, not execution config.
  The platform holds no credentials for the external source — the
  integration authenticates to its own source and writes here through
  the public API, stamping `source_name` on everything it emits.
  """

  source_name: str = Field(
    ...,
    min_length=2,
    max_length=64,
    pattern=r"^[a-z][a-z0-9_-]{1,63}$",
    description=(
      "Source slug the integration stamps on the events it emits "
      "(lowercase letters, digits, '-', '_'; must start with a letter). "
      "Unique per graph among live connections."
    ),
  )
  display_name: str | None = Field(
    default=None,
    max_length=128,
    description="Human-readable label for the connections UI.",
  )
  ledger: bool = Field(
    default=False,
    description=(
      "The source is the general ledger that keeps an entity's books. The "
      "connection becomes that entity's ledger of record in `shadow`: the "
      "journal entries the source sends land posted, nothing else posts to "
      "those books, nothing is written back, and the close stamps the period "
      "without posting. Refused (409) when another ledger already keeps the "
      "entity's books or the entity has books of its own."
    ),
  )
  entity_id: str | None = Field(
    default=None,
    min_length=1,
    description=(
      "With `ledger`, the entity whose books the source keeps: a "
      "subsidiary's id, or omit for the group parent. One source keeps one "
      "entity's books; register a source per entity."
    ),
  )

  @model_validator(mode="after")
  def entity_needs_ledger(self) -> Self:
    if self.entity_id and not self.ledger:
      raise ValueError(
        "entity_id names the entity a ledger source keeps the books of; set "
        "ledger, or omit it for a source whose events name their own entity"
      )
    return self

  @field_validator("source_name")
  @classmethod
  def validate_not_reserved(cls, v: str) -> str:
    if v in RESERVED_SOURCE_NAMES:
      raise ValueError(
        f"source_name {v!r} is reserved (platform sources and providers: "
        f"{sorted(RESERVED_SOURCE_NAMES)})"
      )
    return v


class CreateConnectionRequest(ConnectionBase):
  """Request to create a new connection."""

  quickbooks_config: QuickBooksConnectionConfig | None = None
  external_config: ExternalConnectionConfig | None = None
  mercury_config: MercuryConnectionConfig | None = None
  plaid_config: PlaidConnectionConfig | None = None
  netsuite_config: NetSuiteConnectionConfig | None = None

  @field_validator(
    "quickbooks_config",
    "external_config",
    "mercury_config",
    "plaid_config",
    "netsuite_config",
  )
  @classmethod
  def validate_provider_config(
    cls,
    v: QuickBooksConnectionConfig
    | ExternalConnectionConfig
    | MercuryConnectionConfig
    | PlaidConnectionConfig
    | NetSuiteConnectionConfig
    | None,
    info: ValidationInfo,
  ) -> (
    QuickBooksConnectionConfig
    | ExternalConnectionConfig
    | MercuryConnectionConfig
    | PlaidConnectionConfig
    | NetSuiteConnectionConfig
    | None
  ):
    """Ensure only the matching provider config is provided.

    Every config is optional for the bank feeds (Mercury, Plaid) — the
    defaults are the connection with the default backfill window."""
    provider = info.data.get("provider")
    field_name = info.field_name
    if field_name is None:
      return v  # Should not happen in practice

    field_to_provider = {
      "quickbooks_config": "quickbooks",
      "external_config": "external",
      "mercury_config": "mercury",
      "plaid_config": "plaid",
      "netsuite_config": "netsuite",
    }
    optional_for = {"mercury", "plaid"}

    expected_provider = field_to_provider.get(field_name)

    if provider == expected_provider and v is None and provider not in optional_for:
      raise ValueError(f"{field_name} is required for {provider} connections")
    elif provider != expected_provider and v is not None:
      raise ValueError(
        f"{field_name} should not be provided for {provider} connections"
      )

    return v


class ConnectionResponse(BaseModel):
  """Connection response model."""

  model_config = {"from_attributes": True}

  connection_id: str = Field(..., description="Unique connection identifier")
  provider: str = Field(..., description="Connection provider type")
  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity whose books the connection keeps: the group parent for "
      "QuickBooks, the entity a bank feed was connected for (each of its "
      "accounts can move to another entity later), the entity an external "
      "ledger source was registered for, and none for any other external "
      "source, whose events name their own."
    ),
  )
  keeps_books: bool = Field(
    default=False,
    description=(
      "Whether this connection is the ledger of record for `entity_id`: its "
      "books are kept in the connected system, and `write_policy` says "
      "whether entries are written back to it or only mirrored. False for a "
      "bank feed or an external source that is not a ledger."
    ),
  )
  status: str = Field(..., description="Connection status")
  created_at: datetime | str = Field(..., description="Creation timestamp")
  updated_at: datetime | str | None = Field(
    default=None, description="Last update timestamp"
  )
  last_sync: datetime | str | None = Field(
    default=None, description="Last sync timestamp"
  )
  write_policy: str | None = Field(
    default=None,
    description=(
      "Outbound write policy: 'qb_authoritative' (QuickBooks is the book of "
      "record and RoboSystems-originated entries publish to it at close), "
      "'shadow' (the connected ledger is the book of record, nothing is "
      "written to it and the close posts nothing locally; the only policy "
      "an external ledger source can hold), or 'native' (no external ledger; "
      "what severing leaves). It governs the books of `entity_id`, and only "
      "on the connection that keeps them. Set via the write-policy endpoint."
    ),
  )
  source_name: str | None = Field(
    default=None,
    description=(
      "External-provider registered source slug — the value the "
      "integration stamps on the events it emits. Null for platform "
      "providers."
    ),
  )
  metadata: dict[str, object] = Field(..., description="Provider-specific metadata")


class ReportSyncRequest(BaseModel):
  """An external integration's report of a run it just finished.

  The platform runs no sync for an external source, so the integration says
  when its last run was: a successful report is the connection's
  `last_sync`, which a period close reads to tell whether the books it
  mirrors are current."""

  status: Literal["succeeded", "failed"] = Field(
    ...,
    description=(
      "'succeeded' moves `last_sync` to now. 'failed' records the outcome "
      "and leaves `last_sync` where it was."
    ),
  )
  counts: dict[Annotated[str, StringConstraints(max_length=64)], NonNegativeInt] = (
    Field(
      default_factory=dict,
      max_length=50,
      description=(
        "What the run did, as the integration counts it (for example "
        "`entries_sent`, `entries_replaced`, `entries_withdrawn`). Shown with "
        "the connection; nothing reads the names."
      ),
    )
  )
  message: str | None = Field(
    default=None,
    max_length=500,
    description="A line about the run: the window it covered, or why it failed.",
  )


class SetWritePolicyRequest(BaseModel):
  """Request to set a connection's source-of-truth write policy.

  The explicit operator opt-in for outbound write-back. `hybrid` is omitted
  until its code path ships."""

  write_policy: Literal["qb_authoritative", "shadow"] = Field(
    ...,
    description=(
      "'qb_authoritative' = QuickBooks authoritative, entries publish to QB; "
      "'shadow' = QuickBooks authoritative and RoboSystems only observes: "
      "nothing is written to QuickBooks, the close posts nothing locally, "
      "its drafts become shadowed expectations and its gates are findings. "
      "'native', books kept in RoboSystems with no write-back, is what "
      "severing leaves, not a choice for a live connection."
    ),
  )


class SyncConnectionRequest(BaseModel):
  """Request to sync a connection."""

  # A body that names none of this command's fields is not a request for it.
  model_config = ConfigDict(extra="forbid")

  full_rebuild: bool = Field(
    default=False,
    description="Pull complete history from the provider, ignoring lookback window. Takes precedence over since_date.",
  )
  since_date: date | None = Field(
    default=None,
    description="Sync data from this date forward (ISO 8601). Ignored if full_rebuild=True. If neither set, provider default applies (e.g., QuickBooks: 60 days).",
  )
  sync_options: dict[str, object] | None = Field(
    default=None,
    description="Provider-specific sync options (escape hatch for fields not exposed at the top level).",
  )


class LinkTokenRequest(BaseModel):
  """Request to create a link token for embedded authentication."""

  entity_id: str = Field(..., min_length=1, description="Entity identifier")
  user_id: str = Field(..., min_length=1, description="User identifier")
  provider: ProviderType | None = Field(
    default=None, description="Provider type (defaults based on connection)"
  )
  products: list[str] | None = Field(
    default=None, description="Data products to request (provider-specific)"
  )
  options: dict[str, object] | None = Field(
    default=None, description="Provider-specific options"
  )


class ExchangeTokenRequest(BaseModel):
  """Exchange temporary token for permanent credentials."""

  connection_id: str = Field(..., description="Connection ID to update")
  public_token: str = Field(
    ..., min_length=1, description="Temporary token from embedded auth"
  )
  metadata: dict[str, object] | None = Field(
    default=None, description="Provider-specific metadata"
  )


class ConnectionProviderInfo(BaseModel):
  """Information about a connection provider."""

  provider: ProviderType = Field(..., description="Provider identifier")
  display_name: str = Field(..., description="Human-readable provider name")
  description: str = Field(..., description="Provider description")
  auth_type: Literal["none", "oauth", "link", "api_key"] = Field(
    ..., description="Authentication type"
  )
  auth_flow: str | None = Field(
    default=None, description="Description of authentication flow"
  )
  required_config: list[str] = Field(..., description="Required configuration fields")
  optional_config: list[str] = Field(
    default_factory=list, description="Optional configuration fields"
  )
  features: list[str] = Field(..., description="Supported features")
  sync_frequency: str | None = Field(default=None, description="Typical sync frequency")
  data_types: list[str] = Field(..., description="Types of data available")
  setup_instructions: str | None = Field(default=None, description="Setup instructions")
  documentation_url: str | None = Field(
    default=None, description="Link to documentation"
  )


class ConnectionOptionsResponse(BaseModel):
  """Response with all available connection options."""

  providers: list[ConnectionProviderInfo] = Field(
    ..., description="Available connection providers"
  )
  total_providers: int = Field(..., description="Total number of providers")
