"""RoboInvestor API request/response models."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Literal, Self

from pydantic import (
  BaseModel,
  ConfigDict,
  Field,
  field_validator,
  model_validator,
)

from robosystems.models.api.common import (  # noqa: F401  DeleteResult re-exported
  Cents,
  DeleteResult,
  PaginationInfo,
)

# ── Portfolio ──────────────────────────────────────────────────────────────


class PortfolioResponse(BaseModel):
  """Read projection for a single portfolio — core fields only.

  Position-level holdings live on the dedicated portfolio-block envelope
  (`PortfolioBlockEnvelope`) returned by molecular operations.
  """

  id: str = Field(..., description="Portfolio ID (`port_*` ULID).")
  name: str = Field(..., description="Display name.")
  description: str | None = Field(default=None, description="Free-text description.")
  strategy: str | None = Field(
    default=None,
    description=(
      "Free-text strategy classification (e.g. `value`, `growth`, "
      "`income`). Open vocabulary."
    ),
  )
  inception_date: date | None = Field(
    default=None,
    description="Date the portfolio was established (YYYY-MM-DD).",
  )
  base_currency: str = Field(
    ...,
    description="ISO 4217 currency code used for portfolio-level aggregates.",
  )
  created_at: datetime = Field(..., description="Row creation timestamp (UTC).")
  updated_at: datetime = Field(..., description="Last-modified timestamp (UTC).")


class PortfolioListResponse(BaseModel):
  """Paginated list of portfolios."""

  portfolios: list[PortfolioResponse] = Field(
    ..., description="Portfolios on this page."
  )
  pagination: PaginationInfo = Field(..., description="Pagination cursor and totals.")


# ── Security ───────────────────────────────────────────────────────────────


class CreateSecurityRequest(BaseModel):
  """CQRS body for `POST /operations/create-security`.

  Mints a new security as Master Data — referenced by positions, never
  created inline by portfolio operations. The `terms` blob carries
  instrument-specific shape (liquidation preference, strike price,
  vesting) used by future waterfall-distribution modeling.
  """

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "entity_id": "ent_acme_holdings",
          "name": "Common Stock Class A",
          "security_type": "common_stock",
          "security_subtype": "class_a",
          "authorized_shares": 10_000_000,
          "outstanding_shares": 6_500_000,
        },
        {
          "entity_id": "ent_seed_co",
          "name": "Series A Convertible Note",
          "security_type": "convertible_note",
          "security_subtype": "series_a",
          "terms": {
            "principal_cents": 50_000_00,
            "interest_rate_bps": 800,
            "discount_pct": 20,
            "valuation_cap_cents": 10_000_000_00,
            "maturity_date": "2028-06-30",
          },
        },
        {
          "source_graph_id": "kg_acme_pre_seed",
          "name": "Founder Warrant — 2026",
          "security_type": "warrant",
          "terms": {
            "strike_price_cents": 25,
            "shares_underlying": 100_000,
            "expiration_date": "2031-05-01",
            "vesting": "cliff_1y_then_monthly_36",
          },
        },
      ]
    }
  )

  entity_id: str | None = Field(
    default=None,
    description=(
      "ID of the issuing entity. Optional only if `source_graph_id` "
      "is set (pre-association before the entity is finalized)."
    ),
  )
  source_graph_id: str | None = Field(
    default=None,
    description=(
      "Optional pre-association to a tenant company graph. Lets you "
      "mint securities for an entity that hasn't been promoted to a "
      "real `entity_id` yet."
    ),
  )
  name: str = Field(
    ...,
    min_length=1,
    max_length=200,
    description=(
      "Display name for the security (e.g. `Common Stock Class A`, "
      "`Series A Preferred`). 1-200 characters."
    ),
  )
  security_type: str = Field(
    ...,
    description=(
      "Instrument family. Open vocabulary — common values: "
      "`common_stock`, `preferred_stock`, `warrant`, "
      "`convertible_note`, `safe`, `option`, `llc_unit`, "
      "`lp_interest`, `restricted_stock_unit`."
    ),
  )
  security_subtype: str | None = Field(
    default=None,
    description=(
      "Free-text refinement of `security_type` (e.g. `class_a`, "
      "`series_a`, `series_seed`). No vocabulary enforcement."
    ),
  )
  terms: dict = Field(
    default_factory=dict,
    description=(
      "Instrument-specific terms blob (JSONB). Shape depends on "
      "`security_type` — common keys include `liquidation_preference`, "
      "`strike_price_cents`, `discount_pct`, `valuation_cap_cents`, "
      "`maturity_date`, `vesting`. Used by future waterfall-"
      "distribution modeling; treat as authoritative storage for "
      "instrument mechanics."
    ),
  )
  authorized_shares: int | None = Field(
    default=None,
    description=(
      "Total shares the issuer is authorized to issue for this class. "
      "`null` for instruments where shares aren't a meaningful unit "
      "(e.g. convertible notes pre-conversion)."
    ),
  )
  outstanding_shares: int | None = Field(
    default=None,
    description=(
      "Shares currently issued and outstanding. Should be "
      "≤ `authorized_shares` when both are set."
    ),
  )


class UpdateSecurityRequest(BaseModel):
  """Patchable security fields. Unset fields are left unchanged."""

  entity_id: str | None = Field(
    default=None,
    description="Reassign to a different issuing entity. Unset = unchanged.",
  )
  source_graph_id: str | None = Field(
    default=None,
    description="Update the pre-association tenant graph. Unset = unchanged.",
  )
  name: str | None = Field(
    default=None,
    description="New display name. Unset = unchanged.",
  )
  security_type: str | None = Field(
    default=None,
    description=(
      "New instrument family. Unset = unchanged. Reclassifying a "
      "security may invalidate existing `terms` shape; the operation "
      "does not validate the cross-field consistency."
    ),
  )
  security_subtype: str | None = Field(
    default=None,
    description="New subtype refinement. Unset = unchanged.",
  )
  terms: dict | None = Field(
    default=None,
    description=(
      "Replacement terms blob. Omit to leave existing terms unchanged; "
      "pass `{}` to clear them."
    ),
  )
  is_active: bool | None = Field(
    default=None,
    description=(
      "Active flag. Set `false` to soft-deactivate (positions remain "
      "addressable but the security is hidden from active lookups)."
    ),
  )
  authorized_shares: int | None = Field(
    default=None,
    description="New authorized share count. Unset = unchanged.",
  )
  outstanding_shares: int | None = Field(
    default=None,
    description="New outstanding share count. Unset = unchanged.",
  )


class UpdateSecurityOperation(UpdateSecurityRequest):
  """CQRS body for `POST /operations/update-security`."""

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "security_id": "sec_acme_common_a",
          "outstanding_shares": 7_250_000,
        },
        {
          "security_id": "sec_legacy_pref_seed",
          "is_active": False,
        },
      ]
    }
  )

  security_id: str = Field(..., description="Target security ID.")


class DeleteSecurityOperation(BaseModel):
  """CQRS body for `POST /operations/delete-security` (soft delete)."""

  model_config = ConfigDict(
    json_schema_extra={"examples": [{"security_id": "sec_misclassified_warrant"}]}
  )

  security_id: str = Field(..., description="Target security ID.")


class SecurityResponse(BaseModel):
  """Read projection for a single security."""

  id: str = Field(..., description="Security ID (`sec_*` ULID).")
  entity_id: str | None = Field(
    default=None, description="ID of the issuing entity, when set."
  )
  entity_name: str | None = Field(
    default=None,
    description=(
      "Cached display name of the issuing entity, denormalized for "
      "list rendering. May lag the entity row's current name briefly."
    ),
  )
  source_graph_id: str | None = Field(
    default=None,
    description=(
      "Tenant graph this security is pre-associated to, when the "
      "issuer entity hasn't been promoted yet."
    ),
  )
  name: str = Field(..., description="Display name of the security.")
  security_type: str = Field(
    ...,
    description=(
      "Instrument family (e.g. `common_stock`, `preferred_stock`, "
      "`warrant`, `convertible_note`)."
    ),
  )
  security_subtype: str | None = Field(
    default=None,
    description="Optional subtype refinement (e.g. `class_a`, `series_a`).",
  )
  terms: dict = Field(
    ...,
    description=(
      "Instrument-specific terms blob. Shape depends on "
      "`security_type` — see `CreateSecurityRequest.terms` for "
      "common keys."
    ),
  )
  is_active: bool = Field(
    ...,
    description=(
      "`true` when the security is in active status; `false` after a "
      "soft-delete or deactivation."
    ),
  )
  authorized_shares: int | None = Field(
    default=None, description="Total shares authorized for this class, when set."
  )
  outstanding_shares: int | None = Field(
    default=None, description="Shares currently issued and outstanding."
  )
  created_at: datetime = Field(..., description="Row creation timestamp (UTC).")
  updated_at: datetime = Field(..., description="Last-modified timestamp (UTC).")


class SecurityListResponse(BaseModel):
  """Paginated list of securities."""

  securities: list[SecurityResponse] = Field(
    ..., description="Securities on this page."
  )
  pagination: PaginationInfo = Field(..., description="Pagination cursor and totals.")


# ── Position ───────────────────────────────────────────────────────────────


class PositionResponse(BaseModel):
  """Read projection for a single position.

  Pairs cents-precision fields (`cost_basis`, `current_value`) with
  pre-computed dollar floats (`*_dollars`) to spare clients the
  conversion. The cents fields are authoritative.
  """

  id: str = Field(..., description="Position ID (`pos_*` ULID).")
  portfolio_id: str = Field(..., description="Owning portfolio ID.")
  security_id: str = Field(..., description="Held security ID.")
  security_name: str | None = Field(
    default=None,
    description=(
      "Cached display name of the held security, denormalized for "
      "list rendering. May lag the security row's current name briefly."
    ),
  )
  entity_name: str | None = Field(
    default=None,
    description="Cached display name of the security's issuing entity.",
  )
  quantity: float = Field(
    ..., description="Quantity held in units defined by `quantity_type`."
  )
  quantity_type: str = Field(
    ...,
    description="Unit basis (`shares`, `units`, `principal`).",
  )
  cost_basis: Cents = Field(
    ...,
    description="Cost basis in **cents** of `currency`. Authoritative.",
  )
  cost_basis_dollars: float = Field(
    ...,
    description=(
      "Cost basis pre-converted to dollars (`cost_basis / 100`). "
      "Convenience for display; `cost_basis` is the source of truth."
    ),
  )
  currency: str = Field(
    ...,
    description="ISO 4217 currency code for `cost_basis` and `current_value`.",
  )
  current_value: Cents | None = Field(
    default=None,
    description=("Latest mark-to-market value in **cents**, or `null` if unmarked."),
  )
  current_value_dollars: float | None = Field(
    default=None,
    description=(
      "Current value in dollars (`current_value / 100`). `null` when "
      "`current_value` is null."
    ),
  )
  valuation_date: date | None = Field(
    default=None, description="Date `current_value` was sourced (YYYY-MM-DD)."
  )
  valuation_source: str | None = Field(
    default=None,
    description="Free-text source attribution for the current valuation.",
  )
  acquisition_date: date | None = Field(
    default=None, description="Date the position was acquired (YYYY-MM-DD)."
  )
  disposition_date: date | None = Field(
    default=None,
    description=(
      "Date the position was disposed, if `status='disposed'`. `null` "
      "for active positions."
    ),
  )
  status: str = Field(
    ...,
    description=(
      "Lifecycle state. One of: `active` (currently held), `disposed` "
      "(soft-deleted via `update-portfolio-block` dispose)."
    ),
  )
  notes: str | None = Field(
    default=None, description="Free-text notes attached to the position."
  )
  created_at: datetime = Field(..., description="Row creation timestamp (UTC).")
  updated_at: datetime = Field(..., description="Last-modified timestamp (UTC).")


class PositionListResponse(BaseModel):
  """Paginated list of positions."""

  positions: list[PositionResponse] = Field(..., description="Positions on this page.")
  pagination: PaginationInfo = Field(..., description="Pagination cursor and totals.")


# ── Holdings (aggregated view) ─────────────────────────────────────────────


class HoldingSecuritySummary(BaseModel):
  """One security held in the portfolio, issued by the holding's entity."""

  security_id: str = Field(..., description="Security ID.")
  security_name: str = Field(..., description="Display name of the security.")
  security_type: str = Field(
    ..., description="Instrument family (e.g. `common_stock`, `warrant`)."
  )
  quantity: float = Field(..., description="Quantity held in `quantity_type` units.")
  quantity_type: str = Field(
    ..., description="Unit basis (`shares`, `units`, `principal`)."
  )
  cost_basis_dollars: float = Field(
    ...,
    description="Cost basis in dollars.",
  )
  current_value_dollars: float | None = Field(
    default=None,
    description="Current value in dollars, or `null` if the position has no mark.",
  )


class HoldingResponse(BaseModel):
  """All securities one portfolio holds in a single issuing entity."""

  entity_id: str = Field(..., description="Issuing entity ID.")
  entity_name: str = Field(..., description="Display name of the entity.")
  source_graph_id: str | None = Field(
    default=None,
    description=(
      "The issuer's tenant graph as recorded on the issuing entity, when "
      "set. Null for the unlinked group."
    ),
  )
  securities: list[HoldingSecuritySummary] = Field(
    ..., description="One row per security held in this entity."
  )
  total_cost_basis_dollars: float = Field(
    ..., description="Sum of cost basis across all securities, in dollars."
  )
  total_current_value_dollars: float | None = Field(
    default=None,
    description=(
      "Sum of current value across the marked securities, in dollars; "
      "an unmarked one adds nothing. `null` only when none has a mark."
    ),
  )
  position_count: int = Field(
    ..., description="Number of distinct active positions backing these holdings."
  )
  marked_position_count: int = Field(
    default=0,
    description=(
      "How many of those positions have a mark, and so how many "
      "`total_current_value_dollars` covers."
    ),
  )
  current_value_is_partial: bool = Field(
    default=False,
    description=(
      "True when some positions have a mark and some do not: "
      "`total_current_value_dollars` then leaves the unmarked ones out and is "
      "not comparable with `total_cost_basis_dollars`, which covers them all."
    ),
  )


class HoldingsListResponse(BaseModel):
  """One portfolio's active positions, grouped by issuing entity."""

  holdings: list[HoldingResponse] = Field(
    ..., description="One row per issuing entity."
  )
  total_entities: int = Field(..., description="Count of entities represented.")
  total_positions: int = Field(
    ..., description="Total active positions backing these holdings."
  )


# ── Portfolio Block (molecule envelope) ────────────────────────────────────


class EntityLite(BaseModel):
  """Lightweight entity projection for embedding in portfolio-block /
  position envelopes. Carries identity-only fields; full entity data
  lives behind the Master Data entity APIs."""

  id: str = Field(..., description="Entity ID (`ent_*` ULID).")
  name: str = Field(..., description="Display name of the entity.")
  source_graph_id: str | None = Field(
    default=None,
    description=(
      "Tenant graph this entity is anchored to, when known. `null` "
      "for entities not yet linked to a graph."
    ),
  )


class SecurityLite(BaseModel):
  """Lightweight security projection for embedding in position
  envelopes. Skips `terms`, `outstanding_shares`, etc. — fetch the
  full `SecurityResponse` when those are needed."""

  id: str = Field(..., description="Security ID (`sec_*` ULID).")
  name: str = Field(..., description="Display name of the security.")
  security_type: str = Field(
    ...,
    description=(
      "Instrument family (e.g. `common_stock`, `preferred_stock`, `warrant`)."
    ),
  )
  security_subtype: str | None = Field(
    default=None, description="Optional subtype refinement (e.g. `class_a`)."
  )
  is_active: bool = Field(
    ..., description="`true` when the security is in active status."
  )
  issuer: EntityLite | None = Field(
    default=None,
    description=(
      "Embedded issuer entity, when one is linked. `null` for pre-issuer securities."
    ),
  )
  source_graph_id: str | None = Field(
    default=None, description="Tenant graph the security is pre-associated to, if any."
  )


class PositionBlock(BaseModel):
  """Position projection embedded inside a `PortfolioBlockEnvelope`.

  Pre-converts cents fields to dollars (`cost_basis_dollars`,
  `current_value_dollars`) for display; the cents-precision fields
  live on the standalone `PositionResponse`. Embeds a `SecurityLite`
  so callers can render the security name without a follow-up fetch.
  """

  id: str = Field(..., description="Position ID (`pos_*` ULID).")
  quantity: float = Field(..., description="Quantity held in `quantity_type` units.")
  quantity_type: str = Field(
    ..., description="Unit basis (`shares`, `units`, `principal`)."
  )
  cost_basis_dollars: float = Field(
    ..., description="Cost basis in dollars (pre-converted from cents)."
  )
  current_value_dollars: float | None = Field(
    default=None,
    description=(
      "Latest mark-to-market value in dollars. `null` when the "
      "position has not been marked."
    ),
  )
  valuation_date: date | None = Field(
    default=None, description="Date the current value was sourced."
  )
  valuation_source: str | None = Field(
    default=None, description="Free-text source attribution for the valuation."
  )
  acquisition_date: date | None = Field(
    default=None, description="Date the position was acquired."
  )
  status: str = Field(
    ...,
    description=(
      "Lifecycle state (`active`, `disposed`). See "
      "`PositionResponse.status` for the full vocabulary."
    ),
  )
  notes: str | None = Field(
    default=None, description="Free-text notes attached to the position."
  )
  security: SecurityLite = Field(
    ..., description="Embedded security details — name, type, issuer."
  )


class PortfolioBlockEnvelope(BaseModel):
  """Molecular response shape for portfolio-block operations.

  Bundles the portfolio core, its embedded positions, and pre-computed
  totals into a single payload — the contract for `create-portfolio-block`,
  `update-portfolio-block`, and the read-side `get-portfolio-block`.
  Cents-precision values aren't surfaced here; use `PositionResponse`
  / `PortfolioResponse` for those.
  """

  id: str = Field(..., description="Portfolio ID (`port_*` ULID).")
  name: str = Field(..., description="Display name.")
  description: str | None = Field(default=None, description="Free-text description.")
  strategy: str | None = Field(
    default=None, description="Free-text strategy classification."
  )
  inception_date: date | None = Field(
    default=None, description="Date the portfolio was established."
  )
  base_currency: str = Field(
    ..., description="ISO 4217 currency code for portfolio aggregates."
  )
  owner: EntityLite | None = Field(
    default=None,
    description=(
      "Embedded owning entity, when set. `null` for unattributed portfolios."
    ),
  )
  positions: list[PositionBlock] = Field(
    ...,
    description=("The portfolio's active positions; disposed ones are not included."),
  )
  total_cost_basis_dollars: float = Field(
    ...,
    description="Sum of `cost_basis_dollars` across the active positions.",
  )
  total_current_value_dollars: float | None = Field(
    default=None,
    description=(
      "Sum of `current_value_dollars` across the marked active positions; "
      "an unmarked one adds nothing. `null` only when no active position "
      "has a mark."
    ),
  )
  active_position_count: int = Field(
    ..., description="Count of positions with `status='active'`."
  )
  marked_position_count: int = Field(
    default=0,
    description=(
      "How many active positions have a mark, and so how many "
      "`total_current_value_dollars` covers."
    ),
  )
  current_value_is_partial: bool = Field(
    default=False,
    description=(
      "True when some active positions have a mark and some do not: "
      "`total_current_value_dollars` then leaves the unmarked ones out and is "
      "not comparable with `total_cost_basis_dollars`, which covers them all."
    ),
  )
  created_at: datetime = Field(..., description="Row creation timestamp (UTC).")
  updated_at: datetime = Field(..., description="Last-modified timestamp (UTC).")


# ── Portfolio Block writes (molecule write surface) ───────────────────────


class PortfolioBlockPositionAdd(BaseModel):
  """A single new position to mint inside a portfolio-block create/update.

  References an existing security; this surface never creates securities
  (Master Data CRUD owns that lifecycle).
  """

  security_id: str = Field(
    ...,
    description=(
      "ID of the existing security this position holds. Securities are "
      "minted via `create-security`; the operation returns 404 if the "
      "ID is unknown."
    ),
  )
  quantity: float = Field(
    ...,
    description=(
      "Quantity held, in units defined by `quantity_type` (e.g. share "
      "count for `shares`, face value for `principal`)."
    ),
  )
  quantity_type: str = Field(
    default="shares",
    description=(
      "Unit basis for `quantity`. Common values: `shares` (equity "
      "units), `units` (generic), `principal` (debt face value)."
    ),
  )
  cost_basis: int = Field(
    default=0,
    description=(
      "Total cost basis for this lot, in **cents** of `currency`. "
      "Stored as integer cents to avoid float precision drift; "
      "$1,250.00 USD is `125000`."
    ),
  )
  currency: str = Field(
    default="USD",
    description="ISO 4217 currency code for `cost_basis` and `current_value`.",
  )
  current_value: int | None = Field(
    default=None,
    description=(
      "Latest mark-to-market value in **cents** of `currency`, or "
      "`null` if unmarked. Pair with `valuation_date` and "
      "`valuation_source` when set."
    ),
  )
  valuation_date: date | None = Field(
    default=None,
    description="Date `current_value` was sourced (YYYY-MM-DD).",
  )
  valuation_source: str | None = Field(
    default=None,
    description=(
      "Free-text source attribution for `current_value` (e.g. "
      "`manual`, `broker_statement`, vendor name)."
    ),
  )
  acquisition_date: date | None = Field(
    default=None,
    description="Date the position was originally acquired (YYYY-MM-DD).",
  )
  notes: str | None = Field(
    default=None,
    description="Free-text notes attached to the position.",
  )


class PortfolioBlockPositionUpdate(BaseModel):
  """Patch-by-id for an existing position in `update-portfolio-block`.

  Unset fields are ignored; `id` is the only required field.
  """

  id: str = Field(
    ...,
    description=(
      "Target position ID. Must belong to the portfolio identified by "
      "`portfolio_id` on the parent operation."
    ),
  )
  quantity: float | None = Field(
    default=None,
    description="New quantity in units of `quantity_type`. Unset = unchanged.",
  )
  quantity_type: str | None = Field(
    default=None,
    description=(
      "New unit basis (`shares` | `units` | `principal`). Unset = unchanged."
    ),
  )
  cost_basis: int | None = Field(
    default=None,
    description=(
      "New cost basis in **cents** of the position's currency. Unset = unchanged."
    ),
  )
  current_value: int | None = Field(
    default=None,
    description=(
      "New mark-to-market value in **cents**. Unset = unchanged. Set "
      "alongside `valuation_date` / `valuation_source` to record a "
      "fresh valuation event."
    ),
  )
  valuation_date: date | None = Field(
    default=None,
    description="New valuation date (YYYY-MM-DD). Unset = unchanged.",
  )
  valuation_source: str | None = Field(
    default=None,
    description="New valuation source attribution. Unset = unchanged.",
  )
  acquisition_date: date | None = Field(
    default=None,
    description="New acquisition date (YYYY-MM-DD). Unset = unchanged.",
  )
  notes: str | None = Field(
    default=None,
    description="New notes. Unset = unchanged.",
  )


class PortfolioBlockPositionDispose(BaseModel):
  """Dispose-by-id for an existing position in `update-portfolio-block`.

  Soft-delete: status flips to `disposed` and `disposition_date` is
  stamped. `disposition_reason`, when supplied, is recorded under
  `metadata.disposition_reason`.
  """

  id: str = Field(
    ...,
    description=(
      "Target position ID to dispose. Must belong to the portfolio "
      "identified by `portfolio_id` on the parent operation."
    ),
  )
  disposition_reason: str | None = Field(
    default=None,
    description=(
      "Optional free-text reason recorded under "
      "`metadata.disposition_reason` on the disposed position."
    ),
  )


class PortfolioBlockPositions(BaseModel):
  """Position deltas applied atomically inside `update-portfolio-block`."""

  add: list[PortfolioBlockPositionAdd] = Field(
    default_factory=list,
    description=(
      "New positions to mint inside this portfolio. Each references an "
      "existing `security_id`."
    ),
  )
  update: list[PortfolioBlockPositionUpdate] = Field(
    default_factory=list,
    description=(
      "Patches to existing positions, addressed by position `id`. "
      "Unset fields on each entry are left unchanged."
    ),
  )
  dispose: list[PortfolioBlockPositionDispose] = Field(
    default_factory=list,
    description=(
      "Positions to soft-dispose, addressed by position `id`. Status "
      "flips to `disposed` and `disposition_date` is stamped."
    ),
  )


class PortfolioBlockPortfolioFields(BaseModel):
  """Fields settable on the portfolio core when creating a block."""

  name: str = Field(
    ...,
    min_length=1,
    max_length=200,
    description="Display name for the portfolio. 1-200 characters.",
  )
  description: str | None = Field(
    default=None,
    description="Free-text description of the portfolio.",
  )
  strategy: str | None = Field(
    default=None,
    description=(
      "Free-text strategy classification (e.g. `value`, `growth`, "
      "`income`). Open vocabulary."
    ),
  )
  inception_date: date | None = Field(
    default=None,
    description="Date the portfolio was established (YYYY-MM-DD).",
  )
  base_currency: str = Field(
    default="USD",
    description=(
      "ISO 4217 currency code used for portfolio-level aggregates "
      "(e.g. `total_cost_basis_dollars`)."
    ),
  )
  entity_id: str | None = Field(
    default=None,
    description=(
      "ID of the owning entity (e.g. fund, trust, or person). "
      "Optional — leave unset for unattributed portfolios."
    ),
  )


class PortfolioBlockPortfolioPatch(BaseModel):
  """Patchable portfolio fields on `update-portfolio-block`. Unset fields ignored."""

  name: str | None = Field(
    default=None,
    description="New display name. Unset = unchanged.",
  )
  description: str | None = Field(
    default=None,
    description="New description. Unset = unchanged.",
  )
  strategy: str | None = Field(
    default=None,
    description="New strategy classification. Unset = unchanged.",
  )
  inception_date: date | None = Field(
    default=None,
    description="New inception date (YYYY-MM-DD). Unset = unchanged.",
  )
  base_currency: str | None = Field(
    default=None,
    description=(
      "New ISO 4217 base currency code. Unset = unchanged. Note: "
      "changing base currency does not retroactively reprice "
      "historical positions."
    ),
  )
  entity_id: str | None = Field(
    default=None,
    description="New owning-entity ID. Unset = unchanged.",
  )


class CreatePortfolioBlockRequest(BaseModel):
  """CQRS body for `POST /operations/create-portfolio-block`.

  Whole envelope validated before any DB write; the portfolio + initial
  positions land in one transaction. Each `position` references an
  existing `security_id` — the operation does not mint securities.
  """

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "portfolio": {
            "name": "Q1 2026 Growth",
            "description": "Mid-cap public equities",
            "strategy": "growth",
            "inception_date": "2026-01-01",
            "base_currency": "USD",
            "entity_id": "ent_acme_holdings",
          },
          "positions": [
            {
              "security_id": "sec_aapl",
              "quantity": 100,
              "quantity_type": "shares",
              "cost_basis": 1850000,
              "currency": "USD",
              "current_value": 2010000,
              "valuation_date": "2026-04-30",
              "valuation_source": "broker_statement",
              "acquisition_date": "2026-01-15",
            },
            {
              "security_id": "sec_msft",
              "quantity": 50,
              "quantity_type": "shares",
              "cost_basis": 2125000,
              "currency": "USD",
              "current_value": 2240000,
              "valuation_date": "2026-04-30",
              "valuation_source": "broker_statement",
              "acquisition_date": "2026-02-08",
            },
          ],
        },
        {
          "portfolio": {
            "name": "Watchlist",
            "base_currency": "USD",
          },
          "positions": [],
        },
      ]
    }
  )

  portfolio: PortfolioBlockPortfolioFields = Field(
    ...,
    description="Core portfolio fields — name, currency, owning entity, etc.",
  )
  positions: list[PortfolioBlockPositionAdd] = Field(
    default_factory=list,
    description=(
      "Initial positions to mint inside the new portfolio. Each "
      "references an existing security; pass `[]` to create an empty "
      "portfolio."
    ),
  )


class UpdatePortfolioBlockOperation(BaseModel):
  """CQRS body for `POST /operations/update-portfolio-block`.

  Carries an optional patch to portfolio fields and three position
  delta lists (`add` / `update` / `dispose`). All apply atomically
  with the portfolio patch — partial failures roll back.
  """

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "portfolio_id": "port_q1_growth_2026",
          "portfolio": {"description": "Pivoted toward defensive holdings"},
          "positions": {
            "add": [],
            "update": [
              {
                "id": "pos_aapl_lot_1",
                "current_value": 1980000,
                "valuation_date": "2026-05-06",
                "valuation_source": "broker_statement",
              },
              {
                "id": "pos_msft_lot_1",
                "current_value": 2310000,
                "valuation_date": "2026-05-06",
                "valuation_source": "broker_statement",
              },
            ],
            "dispose": [
              {
                "id": "pos_oldcorp_lot_3",
                "disposition_reason": "Liquidated; rotated capital",
              }
            ],
          },
        },
        {
          "portfolio_id": "port_q1_growth_2026",
          "positions": {
            "add": [
              {
                "security_id": "sec_googl",
                "quantity": 25,
                "cost_basis": 4250000,
                "acquisition_date": "2026-05-01",
              }
            ]
          },
        },
      ]
    }
  )

  portfolio_id: str = Field(..., description="Target portfolio ID.")
  portfolio: PortfolioBlockPortfolioPatch = Field(
    default_factory=PortfolioBlockPortfolioPatch,
    description=(
      "Patch to portfolio core fields. Omit or leave fields unset to "
      "leave the portfolio core unchanged."
    ),
  )
  positions: PortfolioBlockPositions = Field(
    default_factory=PortfolioBlockPositions,
    description=(
      "Position deltas — additions, in-place updates, and "
      "dispositions — applied atomically with the portfolio patch."
    ),
  )


class DeletePortfolioBlockOperation(BaseModel):
  """CQRS body for `POST /operations/delete-portfolio-block`.

  Cascade-deletes the portfolio plus all of its positions. When the
  portfolio still has active positions, the operation is rejected
  unless `confirm_active_positions=true` is set — safety belt to
  prevent accidental cascade.
  """

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {"portfolio_id": "port_watchlist_2026"},
        {
          "portfolio_id": "port_legacy_2024",
          "confirm_active_positions": True,
        },
      ]
    }
  )

  portfolio_id: str = Field(..., description="Target portfolio ID.")
  confirm_active_positions: bool = Field(
    default=False,
    description=(
      "Required acknowledgement when the portfolio has active "
      "positions. Set `true` to consent to cascade-deleting them; "
      "leave `false` and the operation returns 409 if any active "
      "positions exist."
    ),
  )


class DeletePortfolioBlockResponse(BaseModel):
  """Result envelope for `delete-portfolio-block`. `positions_deleted`
  carries the count of position rows removed alongside the portfolio."""

  deleted: bool = Field(
    ...,
    description="`true` when the portfolio row was removed.",
  )
  portfolio_id: str = Field(
    ...,
    description="ID of the portfolio that was deleted.",
  )
  positions_deleted: int = Field(
    ...,
    description="Count of position rows cascade-deleted with the portfolio.",
  )


# ── Issuers and received reports ─────────────────────────────────────────


class CreateIssuerRequest(BaseModel):
  """CQRS body for `POST /operations/create-issuer`.

  An issuer is a company the fund holds or follows that does not keep its
  books on this platform: an entity in the fund's graph that securities and
  received reports attach to. A company that shares a report in from its own
  graph gets its entity from the share instead.
  """

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {"name": "Acme Co", "legal_name": "Acme Company, Inc.", "tax_id": "12-3456789"}
      ]
    }
  )

  name: str = Field(..., min_length=1, description="The company's name.")
  legal_name: str | None = Field(
    default=None, description="Its legal name, when different."
  )
  lei: str | None = Field(
    default=None, description="Legal Entity Identifier, if it has one."
  )
  cik: str | None = Field(
    default=None, description="SEC Central Index Key, if it has one."
  )
  tax_id: str | None = Field(
    default=None, description="Tax identifier (an EIN in the United States)."
  )
  entity_type: str | None = Field(
    default=None, description="Legal form, e.g. `corporation`, `llc`, `partnership`."
  )
  industry: str | None = Field(default=None, description="Industry, as free text.")
  website: str | None = Field(default=None, description="The company's website.")


class IssuerResponse(BaseModel):
  """An issuer entity in the fund's graph."""

  id: str = Field(..., description="Entity ID; pass it to `ingest-report`.")
  name: str = Field(..., description="The company's name.")
  legal_name: str | None = Field(default=None, description="Its legal name.")
  lei: str | None = Field(default=None, description="Legal Entity Identifier.")
  cik: str | None = Field(default=None, description="SEC Central Index Key.")
  tax_id: str | None = Field(default=None, description="Tax identifier.")
  entity_type: str | None = Field(default=None, description="Legal form.")


# A report sent as rows is assembled in memory before it is stored, at a cost
# that grows with every row, so the request bounds each list. A monthly
# package is a few hundred values; these leave room for a full annual report.
MAX_REPORT_FACTS = 3000
MAX_REPORT_CONCEPTS = 750
MAX_REPORT_SECTIONS = 50
MAX_REPORT_SECTION_LINES = 500
MAX_REPORT_NAMESPACES = 50
# Every line and every sum row is a relationship of the assembled report, and
# the cost of assembling grows with their total, not with any one list.
MAX_REPORT_RELATIONSHIPS = 5000
MAX_REPORT_FACT_DIMENSIONS = 8


class ReportConceptRow(BaseModel):
  """A concept the report uses that the library may not have."""

  qname: str = Field(
    ...,
    description=(
      "Prefixed name, e.g. `rs-gaap:Assets` for a library concept or "
      "`kpi:Headcount` for one of the firm's own. A prefix other than a "
      "library's must be bound in `namespaces`."
    ),
  )
  label: str | None = Field(
    default=None, description="The line's wording in the report."
  )
  kind: str = Field(
    default="monetary",
    description=(
      "The value's type: `monetary`, `shares`, `percent`, `pure`, `decimal`, "
      "`integer`, `string`, `text_block`, `date` or `boolean`."
    ),
  )
  period_type: str | None = Field(
    default=None,
    description="`instant` for a balance at a date, `duration` for a flow over a period.",
  )
  balance: str | None = Field(
    default=None, description="`debit` or `credit`, when monetary."
  )
  abstract: bool = Field(
    default=False, description="True for a heading that carries no value of its own."
  )


class ReportLineRow(BaseModel):
  """One line of a section, top to bottom."""

  concept: str = Field(..., description="The line's concept qname.")
  parent: str | None = Field(
    default=None,
    description="The qname of the line this one sits under; omit for a top line.",
  )
  weight: float | None = Field(
    default=None,
    description=(
      "Set to make the line a term of its parent's total: `1` adds, `-1` "
      "subtracts. The total is then checked against its terms."
    ),
  )


class ReportSumRow(BaseModel):
  """One term of a total the lines do not nest."""

  total: str = Field(..., description="The total's concept qname.")
  term: str = Field(..., description="A concept that adds into it.")
  weight: float = Field(default=1.0, description="`1` adds, `-1` subtracts.")
  group: str | None = Field(
    default=None,
    description=(
      "A name for a second way of reaching the same total, checked on its "
      "own: net position as assets less liabilities, beside net position as "
      "its components."
    ),
  )


class ReportSectionRow(BaseModel):
  """A statement or a table of the report."""

  name: str = Field(..., description="The section's title, e.g. `Balance Sheet`.")
  block_type: str | None = Field(
    default=None,
    description=(
      "`balance_sheet`, `income_statement`, `cash_flow_statement` or "
      "`equity_statement` for a primary statement; omit for any other table."
    ),
  )
  head: str | None = Field(
    default=None,
    description=(
      "An abstract concept the section's top lines hang from. Required when "
      "a top line has nothing beneath it, as in a flat KPI table."
    ),
  )
  layout: Literal["library", "given"] | None = Field(
    default=None,
    description=(
      "`library` lays a `balance_sheet` or an `income_statement` out from the "
      "library: every value sent for a concept the statement places becomes "
      "a line under the nearest line above it that also has a value, and "
      "each total is checked against the lines beneath it. `given` uses "
      "`lines` exactly as sent. Omitted, it is `library` when there are no "
      "`lines` and `given` when there are."
    ),
  )
  lines: list[ReportLineRow] = Field(
    default_factory=list,
    max_length=MAX_REPORT_SECTION_LINES,
    description=(
      "The lines, in order. With `layout: library` these are only the lines "
      "the library cannot place, or places differently than the document: a "
      "concept of the firm's own, each with the `parent` it sits under (a "
      "line of the statement that has a value) and its `weight`. A line "
      "given here replaces the library's placement of that concept."
    ),
  )
  sums: list[ReportSumRow] = Field(
    default_factory=list,
    max_length=MAX_REPORT_SECTION_LINES,
    description=(
      "Totals to check that the lines do not nest, one row per term: a total "
      "whose terms sit elsewhere on the page."
    ),
  )


class ReportFactRow(BaseModel):
  """One value read from the report."""

  concept: str = Field(..., description="The concept qname the value is for.")
  value: float | str | None = Field(
    ..., description="The number, or the text for a non-numeric concept."
  )
  end: date = Field(
    ..., description="The date the value is as of, or the last day of its period."
  )
  start: date | None = Field(
    default=None,
    description="The first day of the period; omit for a balance at a date.",
  )
  unit: str | None = Field(
    default=None,
    description="A currency code (`USD`), `shares` or `pure`. Required for a number.",
  )
  decimals: int | None = Field(
    default=None,
    description=(
      "Precision of the number, never its scale: `0` to the unit, `-3` to the "
      "thousand, `2` to the cent. The value itself goes in full units, so one "
      "sent with `-6` must be a whole number of millions; one that is not is "
      "refused. Totals are checked to this precision."
    ),
  )
  source: str | None = Field(
    default=None,
    description=(
      "Where the value was read from: the document, then `#page=3` for a PDF "
      "or `#sheet=BS&cell=B10` for a workbook, with `&label=` and the line's "
      "wording when useful. Kept on the fact."
    ),
  )
  dims: dict[str, str] = Field(
    default_factory=dict,
    max_length=MAX_REPORT_FACT_DIMENSIONS,
    description=(
      "For a value that belongs to a column or a breakdown: axis qname to "
      "member qname (a fund, governmental activities, a segment). Declare "
      "both in `concepts` as `abstract`. A value with no entry is a total."
    ),
  )
  typed_dims: dict[str, str] = Field(
    default_factory=dict,
    max_length=MAX_REPORT_FACT_DIMENSIONS,
    description=(
      "The same for a breakdown the reporter names itself: axis qname to a "
      "name (a function, a named fund)."
    ),
  )


class ReportRowsInput(BaseModel):
  """A report as rows, for the server to assemble into a holon."""

  period_end: date = Field(..., description="The last day the report covers.")
  kind: str = Field(
    default="monthly-package",
    description=(
      "What the report is, e.g. `monthly-package`, `quarterly-financials`. A "
      "later ingest for the same entity, period end and kind replaces this one."
    ),
  )
  attributed_to: str | None = Field(
    default=None, description="Who or what read the values out of the source document."
  )
  namespaces: dict[str, str] = Field(
    default_factory=dict,
    max_length=MAX_REPORT_NAMESPACES,
    description="Prefix to namespace URI, for concept prefixes that are not a library's.",
  )
  concepts: list[ReportConceptRow] = Field(
    default_factory=list,
    max_length=MAX_REPORT_CONCEPTS,
    description=(
      "The concepts the library does not have, each declared once. A library "
      "concept (`rs-gaap:Assets`) needs no entry unless the report words it "
      "differently."
    ),
  )
  labels: dict[str, str] = Field(
    default_factory=dict,
    max_length=MAX_REPORT_FACTS,
    description=(
      "The document's own wording for a line, by library concept "
      "(`rs-gaap:LaborAndRelatedExpense`: `Personnel Expense`). The report "
      "reads back with this wording; the concept stays the library's."
    ),
  )
  sections: list[ReportSectionRow] = Field(
    default_factory=list,
    max_length=MAX_REPORT_SECTIONS,
    description="The report's statements and tables.",
  )
  facts: list[ReportFactRow] = Field(
    ..., min_length=1, max_length=MAX_REPORT_FACTS, description="The values."
  )

  @model_validator(mode="after")
  def _bounded_in_total(self) -> Self:
    total = sum(len(s.lines) + len(s.sums) for s in self.sections)
    if total > MAX_REPORT_RELATIONSHIPS:
      raise ValueError(
        f"The report's sections hold {total} lines and sum rows; a report "
        f"takes at most {MAX_REPORT_RELATIONSHIPS} in all."
      )
    return self


class FilingSelector(BaseModel):
  """A listed company's filing, as the platform published it."""

  ticker: str = Field(
    ...,
    pattern=r"^[A-Za-z0-9.\-]{1,10}$",
    description="The filer's ticker symbol, e.g. `KHC`.",
  )
  accession: str | None = Field(
    default=None,
    pattern=r"^\d{10}-\d{2}-\d{6}$",
    description=(
      "One filing by its accession number (`0001637459-25-000015`); "
      "`fiscal_year` and `period_type` are then not used. Without it, the "
      "latest annual report."
    ),
  )
  fiscal_year: int | None = Field(
    default=None, ge=1990, le=2100, description="The fiscal year wanted."
  )
  period_type: Literal["annual", "quarterly"] = Field(
    default="annual",
    description=(
      "`annual` takes the latest 10-K, 20-F or 40-F; `quarterly` the latest "
      "of those or a 10-Q, whichever was filed last."
    ),
  )


class CreateReportUploadRequest(BaseModel):
  """CQRS body for `POST /operations/create-report-upload`."""

  file_name: str = Field(
    ...,
    min_length=1,
    max_length=255,
    description=(
      "The report file's name, which says what it is: a holon "
      "(`.holon.jsonld`) or a Tavi model (`.tavi.json`), gzipped (`.gz`) or "
      "not."
    ),
  )
  file_size_bytes: int | None = Field(
    default=None,
    ge=1,
    description="The file's size. When given, an upload of another size is refused.",
  )
  local_path: str | None = Field(
    default=None,
    max_length=1024,
    description=(
      "Where the file is on the caller's disk. Used only to write "
      "`upload_command`; nothing is read from it."
    ),
  )


class CreateReportUploadResponse(BaseModel):
  upload_id: str = Field(..., description="Pass it to `ingest-report` as `upload_id`.")
  upload_url: str = Field(
    ..., description="PUT the file's bytes here, with `content_type` as the type."
  )
  content_type: str = Field(
    ..., description="The `Content-Type` the URL is signed for."
  )
  expires_in: int = Field(..., description="Seconds the URL stays valid.")
  upload_command: str = Field(
    ...,
    description="A shell command that uploads the file. Nothing passes through you.",
  )


class IngestReportRequest(BaseModel):
  """CQRS body for `POST /operations/ingest-report`.

  Give exactly one source. In the call: `holon` (a report file already in
  the holon format), `tavi` (a Tavi JSON file) or `report` (rows read from a
  PDF or a workbook, which the server assembles into a holon). By reference,
  for a file too large to pass as text: `upload_id` (a holon or Tavi file
  uploaded with `create-report-upload`) or `filing` (a listed company's
  filing, read from the platform's published copy). Every route ends in a
  holon that is checked, stored as the record of what was received, and
  loaded onto the entity.
  """

  entity_id: str = Field(
    ..., description="The entity the report is about (see `create-issuer`)."
  )
  holon: str | None = Field(
    default=None,
    max_length=25 * 1024 * 1024,
    description="The text of a `.holon.jsonld` report file.",
  )
  tavi: str | None = Field(
    default=None,
    max_length=25 * 1024 * 1024,
    description=(
      "The text of a `.tavi.json` file. It is converted to a holon, "
      "which is what is stored."
    ),
  )
  report: ReportRowsInput | None = Field(
    default=None, description="The report as rows."
  )
  upload_id: str | None = Field(
    default=None,
    max_length=64,
    pattern=r"^upl_[0-9A-Za-z]+$",
    description=(
      "A report file uploaded with `create-report-upload`: a holon or a Tavi "
      "model, gzipped or not. The upload is removed once the report loads."
    ),
  )
  filing: FilingSelector | None = Field(
    default=None,
    description=(
      "A listed company's annual or quarterly filing by ticker, loaded from "
      "its published holon. Usually with `record_footing_differences`, since "
      "a filing's own arithmetic is the filer's."
    ),
  )
  name: str | None = Field(default=None, description="A display name for the report.")
  require_source: bool = Field(
    default=False, description="Refuse the report unless every value names its source."
  )
  check_breakdowns: bool = Field(
    default=False,
    description=(
      "Also check every total against its terms within each breakdown, "
      "column by column. For a report stated in columns, such as a "
      "government's statements. A filing's breakdowns often carry a total "
      "whose terms are elsewhere, so leave it off for one."
    ),
  )
  sum_member_axes: list[str] = Field(
    default_factory=list,
    max_length=MAX_REPORT_FACT_DIMENSIONS,
    description=(
      "Axis qnames whose members add up: each member is checked against the "
      "members beneath it (a total column against its parts), and a value "
      "with no name on a typed axis against the values that have one."
    ),
  )
  record_footing_differences: bool = Field(
    default=False,
    description=(
      "Load a report whose only failures are totals that differ from the "
      "terms its calculation lists. For a filing taken as filed, by name "
      "(`filing`) or as an uploaded file (`upload_id`), whose own "
      "arithmetic is the filer's. Each such total is then a failed check on "
      "the section it is in (`totals_failed`), so the report loads and says "
      "where it is broken. Every other check still refuses, a balance sheet "
      "that does not balance and members that do not sum included."
    ),
  )
  dry_run: bool = Field(
    default=False,
    description=("Check the report and say what would load, without writing anything."),
  )
  replace_existing: bool = Field(
    default=True,
    description=(
      "Replace the report the entity already holds for the same period end "
      "and kind. Set it false to have the report refused instead, with "
      "nothing changed: for a caller that loads reports with nobody "
      "watching."
    ),
  )


class ReportDeparture(BaseModel):
  """One place a report sent as rows arranges a primary statement differently
  than the library does."""

  section: str = Field(..., description="The section it is in.")
  kind: Literal["moved", "placed", "own_subtotal", "own_layout"] = Field(
    ...,
    description=(
      "moved: a library concept sits under a different line, or with a "
      "different sign, than the library gives it. placed: a library concept "
      "the library does not put on this statement was given a line. "
      "own_subtotal: a concept of the firm's own has library concepts beneath "
      "it. own_layout: the whole statement came with its own lines."
    ),
  )
  concept: str | None = Field(
    default=None, description="The concept, when it is about one."
  )
  library_parent: str | None = Field(
    default=None, description="For `moved`: the line the library puts it under."
  )
  parent: str | None = Field(
    default=None, description="The line the report puts it under."
  )
  detail: str = Field(..., description="The departure as a sentence.")


class IngestReportResponse(BaseModel):
  """What an ingest loaded, or on a dry run what it would load."""

  dry_run: bool = Field(..., description="True when nothing was written.")
  source_filing: dict[str, Any] | None = Field(
    default=None,
    description=(
      "For a report loaded with `filing`: which filing it was (`ticker`, "
      "`accession`, `form`, `filing_date`, `fiscal_year`)."
    ),
  )
  report_id: str | None = Field(
    default=None, description="The report's ID in this graph; null on a dry run."
  )
  entity_id: str = Field(..., description="The entity the report hangs on.")
  period_end: date = Field(..., description="The last day the report covers.")
  kind: str = Field(..., description="What the report is.")
  fact_count: int = Field(..., description="Values loaded as facts.")
  section_count: int = Field(..., description="Statements and tables loaded.")
  calculations_checked: int = Field(
    ..., description="Totals that were compared with their terms; all agreed."
  )
  balance_checked: bool = Field(
    ..., description="Whether total assets were compared with liabilities and equity."
  )
  members_checked: int = Field(
    default=0,
    description=(
      "Members compared with the members beneath them, when `sum_member_axes` "
      "asked for it; all agreed."
    ),
  )
  concepts_added: list[str] = Field(
    default_factory=list,
    description="Concepts the graph did not have, added to its received-reports vocabulary.",
  )
  breakdown_fact_count: int = Field(
    default=0,
    description=(
      "Of `fact_count`, the values that belong to a breakdown: a member of "
      "an axis (a fund, a segment, governmental activities) or a name on a "
      "typed one. In the graph each is a fact with `has_dimensions` true and "
      "its `Dimension` nodes; the totals are the facts with it false."
    ),
  )
  dimensional_facts_not_loaded: int = Field(
    default=0,
    description=(
      "Breakdown values left in the stored file and not loaded: one "
      "reported as nil, or a second statement of a value already loaded."
    ),
  )
  replaced_report_ids: list[str] = Field(
    default_factory=list,
    description=(
      "Earlier ingests for the same entity, period end and kind, now "
      "replaced. On a dry run, the ones a load would replace."
    ),
  )
  stale_standardized_report_ids: list[str] = Field(
    default_factory=list,
    description=(
      "Standardized reports made from a report this ingest replaced. They "
      "keep the values of the replaced report until it is standardized "
      "again. On a dry run, the ones a load would leave so."
    ),
  )
  unplaced_concepts: list[str] = Field(
    default_factory=list,
    description=(
      "Library concepts with a value that no section places, for a report "
      "sent as rows. Their values load, but appear on no statement or table."
    ),
  )
  conforms_to_library: bool | None = Field(
    default=None,
    description=(
      "For a report sent as rows: true when its balance sheet and income "
      "statement are arranged as the library arranges them, so their lines "
      "mean what the same lines mean in any other report. Null for a holon "
      "or a Tavi model, which is not compared."
    ),
  )
  departures: list[ReportDeparture] = Field(
    default_factory=list,
    description=(
      "Each place the report departs from the library's arrangement. The "
      "report still loads; the list is kept with it."
    ),
  )
  footing_differences: list[dict[str, Any]] = Field(
    default_factory=list,
    description=(
      "Totals that differ from their terms, where "
      "`record_footing_differences` was set: the concept, the period, the "
      "value reported and the sum of its terms, as the file's own check "
      "found them."
    ),
  )
  totals_checked: dict[str, int] = Field(
    default_factory=dict,
    description=(
      "The totals the report states, each checked against its terms as a "
      "rule on its section, counted by result: pass, fail, skipped (nothing "
      "to compare). A total is allowed the rounding of its own precision."
    ),
  )
  totals_failed: list[dict[str, Any]] = Field(
    default_factory=list,
    description=(
      "Each total that does not foot: its section, whether that is a "
      "primary statement, the total, and for each period the value "
      "reported, the sum of its terms and the difference."
    ),
  )


# ── Standardizing a received report into a framework ─────────────────────


class MappingTerm(BaseModel):
  """One as-reported line and the sign it enters at."""

  element: str = Field(..., description="The as-reported element's qname.")
  weight: float = Field(
    default=1.0,
    allow_inf_nan=False,
    description=(
      "1 adds, -1 subtracts. Never 0. It applies to the value as the report "
      "states it. `information-block` shows a `negated` row with its sign "
      "reversed, so take a line's direction from the block's calculation "
      "weights, not from the sign a negated row is shown with."
    ),
  )

  @field_validator("weight")
  @classmethod
  def _not_zero(cls, value: float) -> float:
    if value == 0:
      raise ValueError("A weight of 0 takes the line out; leave the term out.")
    return value


class MappingRemainder(BaseModel):
  """A line taken as what a reported total leaves once the other lines under
  the same framework total are taken out. A plug, and marked as one."""

  reported: str = Field(..., description="The total the company reported, by qname.")
  of: str = Field(..., description="The framework total it is the remainder of.")


class _Row(BaseModel):
  """A row of a standardization result. A field the code builds that the
  model does not name is an error, never dropped."""

  model_config = ConfigDict(extra="forbid")


class FrameworkLine(_Row):
  """One framework line or total, with its value for a period."""

  element: str = Field(..., description="The framework element's qname.")
  name: str | None = Field(default=None, description="Its label.")
  kind: str = Field(..., description="`line` (filled by the mapping) or `total`.")
  value: float | None = Field(
    default=None, description="Null when the value is not available."
  )
  status: str = Field(
    ...,
    description=(
      "How the value was reached, or why there is none: `mapped`, "
      "`computed`, `remainder`, `none reported` (the rule says the company "
      "has none, in a statement the period states), `not read yet` (the rule "
      "names no reported line), `not stated` (the period does not state the "
      "statement and not every reported line of the rule has a value), `no "
      "rule`, or `not available: needs …`."
    ),
  )


class StandardizationCheck(_Row):
  """One check on a standardized period."""

  check: str = Field(..., description="`no double count`, `footing` or `tie-back`.")
  ok: bool = Field(..., description="Whether it holds, rounding allowed.")
  detail: str = Field(..., description="What was compared.")
  exact: bool | None = Field(
    default=None, description="False when it holds only within rounding."
  )
  difference: float | None = Field(
    default=None, description="Computed less reported, where two values were compared."
  )


class UnaccountedValue(_Row):
  """A value on the face of the received report the mapping does not
  account for."""

  element: str = Field(..., description="The reported element's qname.")
  name: str | None = Field(default=None, description="Its label in the report.")
  value: float = Field(..., description="Its value for the period.")
  is_total: bool = Field(
    ..., description="Whether the report sums other lines into it."
  )


class MetricValue(_Row):
  """One of the framework's metrics computed for a period."""

  element: str | None = Field(default=None, description="The metric's qname.")
  name: str | None = Field(default=None, description="Its label.")
  value: float | None = Field(default=None, description="The computed value.")
  unit: str | None = Field(
    default=None, description="A currency code for an amount, else `pure` or `days`."
  )


class MetricSkipped(_Row):
  """A metric that could not be computed for a period."""

  rule_id: str = Field(..., description="The rule that was skipped.")
  element_qname: str | None = Field(default=None, description="The metric's qname.")
  reason: str = Field(..., description="Why it was skipped.")
  missing: list[str] = Field(
    default_factory=list, description="The inputs with no value for the period."
  )


class StandardizedPeriod(_Row):
  """An earlier period standardized with the report's own."""

  period_start: date | None = Field(
    default=None, description="Start of the period for flows."
  )
  period_end: date = Field(..., description="The period's last day.")
  lines: list[FrameworkLine] = Field(
    default_factory=list, description="Each framework line and total for the period."
  )
  checks: list[StandardizationCheck] = Field(
    default_factory=list,
    description="The period's checks; one on a statement it does not state is left out.",
  )
  checks_held: int = Field(default=0, description="How many of the checks hold.")
  coverage: dict[str, int] = Field(
    default_factory=dict,
    description="The report's face values by how the mapping accounts for them.",
  )
  left: list[UnaccountedValue] = Field(
    default_factory=list, description="Face values the mapping does not account for."
  )
  problems: list[str] = Field(
    default_factory=list, description="What stops the period being relied on."
  )
  warnings: list[str] = Field(
    default_factory=list,
    description="Mapped or tied lines the received report itself does not foot.",
  )
  metrics: list[MetricValue] = Field(
    default_factory=list, description="The framework's metrics, when stored."
  )
  metrics_skipped: list[MetricSkipped] = Field(
    default_factory=list, description="Metrics not computed, with what each lacks."
  )


class MappingTermValues(_Row):
  """A reported line that fills a framework line, as a reviewer reads it."""

  element: str = Field(..., description="The reported element's qname.")
  name: str | None = Field(default=None, description="Its label in the report.")
  weight: float = Field(..., description="1 adds, -1 subtracts.")
  values: dict[str, float] = Field(
    default_factory=dict, description="Its own value by period end."
  )


class FrameworkTerm(_Row):
  """A term of a framework total."""

  element: str = Field(..., description="The term's qname.")
  weight: float = Field(..., description="1 adds, -1 subtracts.")


class MappingRuleView(_Row):
  """One framework line or total in a mapping read for review."""

  target: str = Field(..., description="The framework element's qname.")
  name: str | None = Field(default=None, description="Its label.")
  kind: str = Field(..., description="`line` or `total`.")
  values: dict[str, float | None] = Field(
    default_factory=dict, description="Its value by period end."
  )
  terms: list[MappingTermValues] = Field(
    default_factory=list, description="The reported lines summed into it."
  )
  absent: str | None = Field(
    default=None,
    description="For a line with no terms: `none` or `elsewhere` (see `MappingRule`).",
  )
  note: str | None = Field(
    default=None, description="Why, where the rule is a judgement."
  )
  remainder: MappingRemainder | None = Field(
    default=None, description="Set when the line is a remainder of a reported total."
  )
  computed_from: list[FrameworkTerm] | None = Field(
    default=None, description="For a total: the terms the framework sums."
  )


class AdjustmentEntry(BaseModel):
  """One adjustment in a period's register, standing or not."""

  # Read back from the register as it was stored, so a key this version does
  # not name is passed over, not refused.

  id: str = Field(..., description="The adjustment's id, which is its fact's id.")
  element: str = Field(..., description="The framework line it is on.")
  amount: float = Field(..., description="What it adds to the line, signed.")
  reason: str | None = Field(default=None, description="Why, in the analyst's words.")
  category: str | None = Field(default=None, description="The kind of adjustment.")
  period_start: str | None = Field(
    default=None, description="The start of the window it was made on, for a flow."
  )
  created_by: str | None = Field(default=None, description="Who recorded it.")
  created_at: str | None = Field(default=None, description="When it was recorded.")
  suggested_by: str | None = Field(
    default=None, description="What proposed it, when not the one who recorded it."
  )
  supersedes: str | None = Field(
    default=None, description="The earlier adjustment it replaced."
  )
  superseded_by: str | None = Field(
    default=None, description="The adjustment that replaced it; it no longer stands."
  )
  withdrawn_at: str | None = Field(
    default=None, description="When it was withdrawn; it no longer stands."
  )
  withdrawn_by: str | None = Field(default=None, description="Who withdrew it.")
  accepted_by: str | None = Field(
    default=None, description="The person who read it and stands behind it."
  )
  accepted_at: str | None = Field(default=None, description="When it was accepted.")


class AdjustedLine(_Row):
  """A line or total an adjustment moves."""

  element: str = Field(..., description="The framework element's qname.")
  name: str | None = Field(default=None, description="Its label.")
  kind: str = Field(..., description="`line` or `total`.")
  reported: float = Field(..., description="The standardized value.")
  adjustment: float = Field(..., description="What the standing adjustments add.")
  adjusted: float = Field(..., description="Reported plus adjustment.")
  fact_id: str | None = Field(
    default=None, description="The adjusted fact, once it has been written."
  )
  reported_fact_id: str = Field(
    ..., description="The standardized fact it starts from."
  )
  adjustment_ids: list[str] = Field(
    default_factory=list, description="The adjustments that move it."
  )
  weights: list[float] = Field(
    default_factory=list,
    description="The weight each of those enters at, in the same order.",
  )


class AdjustedMetric(_Row):
  """A metric over the adjusted view, beside its reported value."""

  element: str | None = Field(default=None, description="The metric's qname.")
  name: str | None = Field(default=None, description="Its label.")
  reported: float | None = Field(
    default=None, description="The metric over the standardized values."
  )
  adjusted: float = Field(..., description="The metric over the adjusted view.")
  fact_id: str = Field(..., description="The adjusted metric's fact.")
  reported_fact_id: str | None = Field(
    default=None, description="The reported metric's fact."
  )
  formula: str | None = Field(default=None, description="The metric's expression.")
  source_fact_ids: list[str] = Field(
    default_factory=list, description="The facts the adjusted metric was computed from."
  )


class DispositionEntry(BaseModel):
  """One disposition in a company's register, standing or not."""

  # Read back from the register as it was stored (see `AdjustmentEntry`).

  id: str = Field(..., description="The disposition's id.")
  total: str | None = Field(default=None, description="The total it is on, by qname.")
  calc_group: str = Field(
    default="", description="The calculation group, where the total is stated two ways."
  )
  section: str | None = Field(default=None, description="The section the total is in.")
  differences: dict[str, float | None] = Field(
    default_factory=dict, description="The difference it was judged on, by period end."
  )
  category: str | None = Field(default=None, description="What the difference is.")
  reason: str | None = Field(
    default=None, description="What was found, in the reviewer's words."
  )
  created_by: str | None = Field(default=None, description="Who recorded it.")
  created_at: str | None = Field(default=None, description="When it was recorded.")
  suggested_by: str | None = Field(
    default=None, description="What drafted it, when not the one who recorded it."
  )
  supersedes: str | None = Field(
    default=None, description="The earlier disposition it replaced."
  )
  superseded_by: str | None = Field(
    default=None, description="The disposition that replaced it; it no longer stands."
  )
  withdrawn_at: str | None = Field(
    default=None, description="When it was withdrawn; it no longer stands."
  )
  withdrawn_by: str | None = Field(default=None, description="Who withdrew it.")
  accepted_by: str | None = Field(
    default=None, description="The person who read it and stands behind it."
  )
  accepted_at: str | None = Field(default=None, description="When it was accepted.")


class FailingCheck(_Row):
  """A total of a received report that does not foot."""

  total: str | None = Field(default=None, description="The total, by qname.")
  calc_group: str = Field(
    default="", description="The calculation group, where the total is stated two ways."
  )
  section: str | None = Field(default=None, description="The section it is in.")
  message: str | None = Field(default=None, description="The check's own message.")
  tolerance: float | None = Field(
    default=None, description="The rounding the check allowed."
  )
  differences: dict[str, float | None] = Field(
    default_factory=dict, description="Reported less computed, by period end."
  )
  disposition: DispositionEntry | None = Field(
    default=None, description="The disposition standing on it, if any."
  )
  holds: bool | None = Field(
    default=None,
    description="Whether the disposition was judged on the difference shown now.",
  )


class MappingRule(BaseModel):
  """How one framework line is filled for one company."""

  target: str = Field(..., description="The framework line's qname.")
  terms: list[MappingTerm] = Field(
    default_factory=list,
    description="The as-reported lines summed into it. Their sum is one fact.",
  )
  absent: Literal["none", "elsewhere"] | None = Field(
    default=None,
    description=(
      "For a line with no terms: `none` when the company has none (it counts "
      "as zero), `elsewhere` when the company states it somewhere not read "
      "yet (everything that depends on it is not available)."
    ),
  )
  remainder: MappingRemainder | None = Field(
    default=None, description="Fill the line as a remainder of a reported total."
  )
  note: str | None = Field(
    default=None, description="Why, where the rule is a judgement."
  )


class MappingTie(BaseModel):
  """A total the framework computes that the company also reported: the two
  must agree."""

  target: str = Field(..., description="The framework element's qname.")
  reported: list[MappingTerm] = Field(
    ..., min_length=1, description="What the company reported for it."
  )


class MappingFix(BaseModel):
  """How one line of a report is read, in place of what code makes of it, for
  a framework that is a reporting style. It never changes a value."""

  statement: Literal["income", "balance", "cashflow"] = Field(
    ..., description="The statement the line is on."
  )
  line: str = Field(..., description="The line, as the report names it.")
  move: Literal["is", "is not", "no value", "answered"] = Field(
    ...,
    description=(
      "`is`: the line is read as the row named in `row`. `is not`: it is not "
      "what its name says, and is placed as a line with no name the style "
      "knows. `no value`: it carries nothing. `answered`: an answer for a "
      "line code left on the line for what a total's named lines do not take; "
      "it moves the line to `row` only where no total the report states "
      "changes by it, and is ignored otherwise."
    ),
  )
  row: str | None = Field(
    default=None,
    description="For `is` and `answered`: the framework's line or total.",
  )


class SetReportMappingRequest(BaseModel):
  """CQRS body for `POST /operations/set-report-mapping`."""

  entity_id: str = Field(..., description="The company the mapping is for.")
  target_taxonomy_id: str = Field(..., description="The framework it maps into.")
  rules: list[MappingRule] = Field(
    default_factory=list,
    max_length=2000,
    description=(
      "One rule a framework line. Required, at least one, unless the "
      "framework is a reporting style: code places a report's lines into a "
      "style, and the mapping holds only `fixes`."
    ),
  )
  ties: list[MappingTie] = Field(default_factory=list, max_length=500)
  fixes: list[MappingFix] = Field(
    default_factory=list,
    max_length=2000,
    description=(
      "For a framework that is a reporting style only: the lines read "
      "otherwise than code reads them."
    ),
  )
  suggested_by: str | None = Field(
    default=None, description="Who or what proposed the mapping."
  )
  replace_reviewed: bool = Field(
    default=True,
    description=(
      "Replace the company's mapping for the framework when a person has "
      "reviewed it. Set it false to have the call refused instead, with "
      "nothing changed: for a caller that drafts mappings with nobody "
      "watching. A draft is replaced either way."
    ),
  )


class ReportMappingRef(BaseModel):
  """One version of a company's mapping, named with its review."""

  mapping_id: str = Field(..., description="The id that version had.")
  version: int = Field(..., description="Its version.")
  status: str = Field(..., description="`draft` or `reviewed`.")
  reviewed_by: str | None = Field(default=None, description="Who reviewed it.")
  reviewed_at: str | None = Field(default=None, description="When it was reviewed.")
  standardized_report_ids: list[str] = Field(
    default_factory=list,
    description=(
      "The standardized reports made through that version. Each still "
      "records it, though once replaced its id names no mapping."
    ),
  )


class ReplacedStandardizedReport(BaseModel):
  """A standardized report named with the mapping it was made through."""

  report_id: str = Field(..., description="The standardized report's id.")
  period_end: date | None = Field(default=None, description="The period it is for.")
  mapping_id: str | None = Field(
    default=None, description="The mapping it was made through."
  )
  mapping_version: int | None = Field(
    default=None, description="That mapping's version."
  )
  mapping_status: str | None = Field(
    default=None,
    description=(
      "That mapping version's standing, `draft` or `reviewed`: its own while "
      "the version is held, and once it has been replaced, what it was when "
      "it went."
    ),
  )


class ReportMappingResponse(BaseModel):
  mapping_id: str = Field(..., description="Pass it to `standardize-report`.")
  entity_id: str
  target_taxonomy_id: str
  version: int = Field(..., description="Counts up each time the mapping is set.")
  status: str = Field(
    ...,
    description="Always `draft`: a new version is unreviewed until a person reviews it.",
  )
  rule_count: int
  arc_count: int
  replaced: list[ReportMappingRef] = Field(
    default_factory=list,
    description=(
      "The company's earlier mapping for the framework, which this one "
      "replaced, with the review it carried. Empty for a first mapping."
    ),
  )


class StandardizeReportRequest(BaseModel):
  """CQRS body for `POST /operations/standardize-report`."""

  report_id: str = Field(..., description="The received report to standardize.")
  mapping_id: str = Field(
    ..., description="The company's mapping (see `set-report-mapping`)."
  )
  period_end: date | None = Field(
    default=None, description="The period to standardize. Defaults to the report's own."
  )
  period_start: date | None = Field(
    default=None,
    description="Start of the period for flows. Defaults to the year the report states.",
  )
  unit: str | None = Field(
    default=None, description="Currency code. Defaults to the report's own."
  )
  stated_in: float | None = Field(
    default=None,
    gt=0,
    le=1e12,
    allow_inf_nan=False,
    description=(
      "The unit the report rounds to (1000000 for millions). Defaults to the "
      "precision most of the period's values state, and to 1 where none "
      "says. A check allows half of it for each value summed."
    ),
  )
  face_sections: list[str] = Field(
    default_factory=list,
    max_length=20,
    description=(
      "Names of the report's primary statements, for a report whose "
      "sections do not say which they are. A section typed as a statement, or "
      "titled as one the way a filing's are, is found without being named. With "
      "no primary statement found, `coverage` and `left` are empty and a "
      "warning says they were not checked."
    ),
  )
  store_with_failures: bool = Field(
    default=False, description="Store the result even when a check fails."
  )
  all_periods: bool = Field(
    default=False,
    description=(
      "Also standardize each earlier period the report states, into the same "
      "stored report, one column per period. An earlier period is kept when "
      "the mapping fills at least one of the framework's statements whole; "
      "its checks are returned and do not stop the report being stored."
    ),
  )
  dry_run: bool = Field(default=False, description="Check and report, storing nothing.")
  replace_reviewed: bool = Field(
    default=True,
    description=(
      "Replace the standardized report the company already has for the "
      "period and framework when it was made through a reviewed mapping. "
      "Set it false to have the call refused instead, with nothing changed: "
      "for a caller that standardizes with nobody watching. A report made "
      "through a draft is replaced either way."
    ),
  )


class StandardizeReportResponse(BaseModel):
  dry_run: bool
  report_id: str | None = Field(
    default=None, description="The standardized report, when one was stored."
  )
  source_report_id: str
  entity_id: str
  mapping_id: str
  mapping_version: int
  period_start: date | None
  period_end: date
  unit: str
  lines: list[FrameworkLine] = Field(
    default_factory=list, description="Each framework line and total, with its value."
  )
  checks: list[StandardizationCheck] = Field(default_factory=list)
  checks_held: int = 0
  coverage: dict[str, int] = Field(
    default_factory=dict,
    description="The report's face values by how the mapping accounts for them.",
  )
  left: list[UnaccountedValue] = Field(
    default_factory=list, description="Face values the mapping does not account for."
  )
  problems: list[str] = Field(default_factory=list)
  warnings: list[str] = Field(
    default_factory=list,
    description=(
      "Lines mapped or tied to that the received report itself does not "
      "foot, and a note when no primary statement was identified, so `left` "
      "was not checked. The result is still stored; the weak point is named."
    ),
  )
  metrics: list[MetricValue] = Field(
    default_factory=list,
    description=(
      "The framework's metrics computed over the stored values for the "
      "period. Empty on a dry run and when nothing was stored."
    ),
  )
  metrics_skipped: list[MetricSkipped] = Field(
    default_factory=list,
    description="Metrics not computed, each with the inputs it lacks.",
  )
  periods: list[StandardizedPeriod] = Field(
    default_factory=list,
    description=(
      "Each earlier period standardized with it (see `all_periods`): its "
      "lines, checks, coverage, what the mapping leaves, problems and "
      "warnings, and when stored its metrics. A check on a statement the "
      "period does not state is left out."
    ),
  )
  replaced_report_ids: list[str] = Field(
    default_factory=list,
    description=(
      "The standardized report this one replaced: the company's earlier one "
      "for the same period and framework. On a dry run, the one a store "
      "would replace."
    ),
  )
  replaced: list[ReplacedStandardizedReport] = Field(
    default_factory=list,
    description=(
      "The same reports, each with the mapping it was made through and "
      "whether that mapping had been reviewed."
    ),
  )


class AdjustReportRequest(BaseModel):
  """CQRS body for `POST /operations/adjust-report`."""

  report_id: str = Field(..., description="The standardized report to adjust.")
  period_end: date | None = Field(
    default=None,
    description=(
      "The period the adjustment is on, for a report that states several. "
      "Defaults to the report's own."
    ),
  )
  element: str | None = Field(
    default=None,
    max_length=500,
    description="The framework line the adjustment is on, by qname. Never a total.",
  )
  amount: float | None = Field(
    default=None,
    allow_inf_nan=False,
    description=(
      "What to add to the line, signed, in the unit and scale the "
      "standardized report states the line in."
    ),
  )
  reason: str | None = Field(
    default=None, max_length=2000, description="Why, in the analyst's words."
  )
  category: str | None = Field(
    default=None,
    max_length=100,
    description="The kind of adjustment, e.g. `impairment` or `restructuring`.",
  )
  supersedes: str | None = Field(
    default=None,
    max_length=100,
    description=(
      "An earlier adjustment on the same line that this one replaces. With "
      "no `element`, the earlier one is withdrawn."
    ),
  )
  suggested_by: str | None = Field(
    default=None,
    max_length=100,
    description="What proposed the adjustment, when it is not the caller (e.g. `ai`).",
  )
  accept: str | None = Field(
    default=None,
    max_length=100,
    description=(
      "A standing adjustment the caller has read and accepts. Recorded on "
      "it with who and when; the amounts do not change, and a first "
      "acceptance is kept."
    ),
  )

  @model_validator(mode="after")
  def _whole(self) -> AdjustReportRequest:
    if self.element is not None and (self.amount is None or not self.reason):
      raise ValueError("An adjustment needs an `amount` and a `reason`.")
    if self.element is None and self.amount is not None:
      raise ValueError("An `amount` needs the `element` it is on.")
    return self


class AdjustReportResponse(BaseModel):
  """A period's adjustments and what they move."""

  report_id: str = Field(..., description="The standardized report.")
  entity_id: str = Field(..., description="The company.")
  period_end: date = Field(..., description="The period the adjustments are on.")
  scenario_id: str | None = Field(
    default=None,
    description=(
      "The adjusted view: the slice the adjusted values and the metrics "
      "computed over them are kept in. Null until the framework has an "
      "adjustment."
    ),
  )
  adjustment_id: str | None = Field(
    default=None, description="The adjustment this call recorded, when it did."
  )
  adjustments: list[AdjustmentEntry] = Field(
    default_factory=list,
    description="Every adjustment recorded for the period, those replaced included.",
  )
  lines: list[AdjustedLine] = Field(
    default_factory=list,
    description=(
      "Each line and total an adjustment moves: reported, adjustment and "
      "adjusted, with the adjustments that move it and the weight each enters at."
    ),
  )
  not_applied: list[str] = Field(
    default_factory=list,
    description=(
      "Standing adjustments that move nothing: the report gives the line no "
      "value for the period, or gives it for another window than the one "
      "the adjustment was made on."
    ),
  )
  metrics: list[AdjustedMetric] = Field(
    default_factory=list,
    description=(
      "Each of the framework's metrics computed over the adjusted view, "
      "beside its reported value."
    ),
  )


class DisposeCheckRequest(BaseModel):
  """CQRS body for `POST /operations/dispose-check`."""

  report_id: str = Field(..., description="The received report whose check fails.")
  total: str | None = Field(
    default=None, max_length=500, description="The total that does not foot, by qname."
  )
  calc_group: str | None = Field(
    default=None,
    max_length=200,
    description="The calculation group, when the report states the total two ways.",
  )
  category: (
    Literal[
      "source_calculation",
      "source_bases_mixed",
      "rounding",
      "reading_error",
      "source_error",
      "other",
    ]
    | None
  ) = Field(
    default=None,
    description=(
      "What the difference is: the source's own calculation does not match "
      "the table it prints (a line left out, or one counted that is not "
      "printed), or mixes two bases; rounding; an error in the reading; an "
      "error in the source's number; or something else."
    ),
  )
  reason: str | None = Field(
    default=None,
    max_length=4000,
    description="What was found, in the reviewer's words.",
  )
  supersedes: str | None = Field(
    default=None,
    max_length=100,
    description=(
      "An earlier disposition on the same total that this one replaces. "
      "With no `total`, the earlier one is withdrawn."
    ),
  )
  suggested_by: str | None = Field(
    default=None,
    max_length=100,
    description="What drafted the disposition, when it is not the caller (e.g. `ai`).",
  )
  accept: str | None = Field(
    default=None,
    max_length=100,
    description=(
      "A standing disposition the caller has read and accepts. Recorded on "
      "it with who and when; a first acceptance is kept. One judged on a "
      "difference the report no longer shows is replaced, not accepted."
    ),
  )

  @model_validator(mode="after")
  def _whole(self) -> DisposeCheckRequest:
    if self.total is not None and not (self.category and self.reason):
      raise ValueError("A disposition needs a `category` and a `reason`.")
    return self


class DisposeCheckResponse(BaseModel):
  """A received report's failing totals and what stands on each."""

  report_id: str = Field(..., description="The received report.")
  entity_id: str = Field(..., description="The company.")
  disposition_id: str | None = Field(
    default=None, description="The disposition this call recorded, when it did."
  )
  checks: list[FailingCheck] = Field(
    default_factory=list,
    description=(
      "Each failing check of the report: the total, its section, the "
      "difference by period, the disposition standing on it, and whether "
      "that was judged on the difference the report shows now (`holds`)."
    ),
  )
  failing: int = Field(default=0, description="Totals that do not foot.")
  disposed: int = Field(
    default=0, description="Failing checks with a disposition that holds."
  )
  accepted: int = Field(
    default=0,
    description="Failing checks whose holding disposition a person has accepted.",
  )
  dispositions: list[DispositionEntry] = Field(
    default_factory=list,
    description="Every disposition recorded for the company, those replaced included.",
  )


class MappingPeriod(_Row):
  """One period of a mapping read against a report."""

  period_end: str = Field(..., description="The period's last day.")
  checks: list[StandardizationCheck] = Field(
    default_factory=list, description="The checks of a dry run for the period."
  )
  left: list[UnaccountedValue] = Field(
    default_factory=list, description="Face values the mapping does not account for."
  )


class FrameworkStatement(BaseModel):
  """One statement or metric block of a framework."""

  id: str = Field(..., description="The structure's id.")
  name: str = Field(..., description="Its name.")
  block_type: str = Field(
    ...,
    description=(
      "`income_statement`, `balance_sheet`, `cash_flow_statement` or `metric`."
    ),
  )
  element_count: int = Field(..., description="Lines, totals or metrics it lists.")


class FrameworkSummary(BaseModel):
  """A framework of the graph's own that reports are standardized into."""

  id: str = Field(..., description="The taxonomy's id, the `target_taxonomy_id`.")
  name: str = Field(..., description="The framework's name.")
  version: str | None = Field(default=None, description="Its version.")
  statements: list[FrameworkStatement] = Field(
    default_factory=list, description="Its statements, in order."
  )
  metric_blocks: list[FrameworkStatement] = Field(
    default_factory=list, description="Its metric blocks."
  )
  line_count: int = Field(..., description="Lines a mapping fills.")
  total_count: int = Field(..., description="Totals the framework computes.")
  mapping_count: int = Field(..., description="Companies mapped into it.")


class FrameworkListResponse(BaseModel):
  """The graph's own frameworks."""

  frameworks: list[FrameworkSummary] = Field(
    default_factory=list, description="Each framework, by name."
  )


class StandardizedReportRef(BaseModel):
  """A standardized report made with a mapping."""

  report_id: str = Field(..., description="The standardized report.")
  source_report_id: str | None = Field(
    default=None, description="The received report it was made from."
  )
  period_end: date | None = Field(
    default=None, description="The newest period it states."
  )
  mapping_version: int | None = Field(
    default=None, description="The mapping version it was made with."
  )


class ReportMappingSummary(BaseModel):
  """One company's mapping into a framework, without its rules."""

  mapping_id: str = Field(..., description="The mapping's id.")
  entity_id: str = Field(..., description="The company it is for.")
  entity_name: str | None = Field(default=None, description="The company's name.")
  target_taxonomy_id: str = Field(..., description="The framework it maps into.")
  version: int = Field(..., description="Counts up each time the mapping is set.")
  status: str = Field(..., description="`draft` or `reviewed`.")
  reviewed_by: str | None = Field(
    default=None, description="Who reviewed this version."
  )
  reviewed_at: str | None = Field(default=None, description="When it was reviewed.")
  rule_count: int = Field(..., description="Framework lines it has a rule for.")
  standardized_reports: list[StandardizedReportRef] = Field(
    default_factory=list,
    description=(
      "The standardized reports made with this mapping, newest period first. "
      "Empty until a report is standardized and stored."
    ),
  )


class ReportMappingListResponse(BaseModel):
  """The graph's report mappings."""

  mappings: list[ReportMappingSummary] = Field(
    default_factory=list, description="Each mapping, by company."
  )


class StandardizationRecordPeriod(BaseModel):
  """An earlier period's checks, as kept on a standardized report."""

  period_start: date | None = Field(
    default=None, description="Start of the period for flows."
  )
  period_end: date = Field(..., description="The period's last day.")
  checks: list[StandardizationCheck] = Field(
    default_factory=list, description="The period's checks."
  )
  problems: list[str] = Field(
    default_factory=list, description="What stops the period being relied on."
  )
  warnings: list[str] = Field(
    default_factory=list,
    description="Mapped or tied lines the received report does not foot.",
  )


class StandardizationRecord(BaseModel):
  """How a standardized report was made, as kept on it."""

  report_id: str = Field(..., description="The standardized report.")
  entity_id: str | None = Field(default=None, description="The company.")
  period_end: date | None = Field(default=None, description="The report's own period.")
  source_report_id: str | None = Field(
    default=None, description="The received report it was made from."
  )
  source_missing: bool = Field(
    default=False,
    description=(
      "True when that report is no longer in the graph: it was replaced by a "
      "later ingest or deleted, and this report still holds its values."
    ),
  )
  mapping_id: str | None = Field(default=None, description="The mapping used.")
  mapping_version: int | None = Field(
    default=None, description="The mapping's version at the time."
  )
  mapping_status: str | None = Field(
    default=None, description="`draft` or `reviewed`, at the time."
  )
  target_taxonomy_id: str | None = Field(default=None, description="The framework.")
  target_version: str | None = Field(
    default=None, description="The framework's version at the time."
  )
  checks: list[StandardizationCheck] = Field(
    default_factory=list, description="The checks on the report's own period."
  )
  coverage: dict[str, int] = Field(
    default_factory=dict,
    description="The report's face values by how the mapping accounts for them.",
  )
  left: list[UnaccountedValue] = Field(
    default_factory=list, description="Face values the mapping does not account for."
  )
  problems: list[str] = Field(
    default_factory=list, description="What was wrong when it was stored anyway."
  )
  warnings: list[str] = Field(
    default_factory=list,
    description="Mapped or tied lines the received report does not foot.",
  )
  earlier_periods: list[StandardizationRecordPeriod] = Field(
    default_factory=list, description="Each earlier period standardized with it."
  )


class PreviewReportMappingRequest(BaseModel):
  """CQRS body for `POST /operations/preview-report-mapping`."""

  mapping_id: str = Field(..., description="The mapping to read.")
  report_id: str | None = Field(
    default=None,
    description=(
      "A received report of the same company. With it, each line and each "
      "reported term carries its value in every period the report states, "
      "and the checks of a dry run are returned."
    ),
  )
  period_end: date | None = Field(
    default=None, description="The latest period to show. Defaults to the report's own."
  )
  period_start: date | None = Field(default=None)
  unit: str | None = Field(default=None)
  stated_in: float | None = Field(default=None, gt=0, le=1e12, allow_inf_nan=False)
  face_sections: list[str] = Field(default_factory=list, max_length=50)


class PreviewReportMappingResponse(BaseModel):
  """A company's mapping as a reviewer reads it."""

  mapping_id: str = Field(..., description="The mapping read.")
  entity_id: str = Field(..., description="The company it is for.")
  target_taxonomy_id: str = Field(..., description="The framework it maps into.")
  version: int = Field(..., description="Counts up each time the mapping is set.")
  status: str = Field(..., description="`draft` or `reviewed`.")
  suggested_by: str | None = Field(
    default=None, description="What drafted the mapping, when it said (e.g. `ai`)."
  )
  reviewed_by: str | None = Field(
    default=None, description="Who reviewed this version."
  )
  reviewed_at: str | None = Field(default=None, description="When it was reviewed.")
  review_note: str | None = Field(
    default=None, description="What the reviewer wanted on record."
  )
  periods: list[str] = Field(
    default_factory=list, description="The period ends shown, latest first."
  )
  rules: list[MappingRuleView] = Field(
    default_factory=list,
    description=(
      "Each framework line and total in statement order: its value by "
      "period; for a line, the reported terms that fill it, each with its "
      "sign and its own value by period, and any note; for a total, what "
      "the framework computes it from."
    ),
  )
  ties: list[MappingTie] = Field(
    default_factory=list,
    description="Totals the company reported that the framework also computes.",
  )
  by_period: list[MappingPeriod] = Field(
    default_factory=list,
    description=(
      "With a report: for each period shown, the checks of a dry run and "
      "the face values the mapping does not account for."
    ),
  )
  problems: list[str] = Field(
    default_factory=list, description="What stops the latest period being relied on."
  )


class ReviewReportMappingRequest(BaseModel):
  """CQRS body for `POST /operations/review-report-mapping`."""

  mapping_id: str = Field(..., description="The mapping reviewed.")
  status: Literal["reviewed", "draft"] = Field(
    default="reviewed",
    description="`reviewed` records the review; `draft` takes one back.",
  )
  note: str | None = Field(
    default=None, max_length=4000, description="What the reviewer wants on record."
  )


class ReviewReportMappingResponse(BaseModel):
  mapping_id: str
  entity_id: str
  version: int
  status: str
  reviewed_by: str | None = None
  reviewed_at: str | None = None
  review_note: str | None = None
