"""Ledger entity API models.

The Entity is the legal/operating subject the ledger reports for —
the company whose books we're keeping. A graph is one reporting
group: the group parent and the subsidiaries under it
(`parent_entity_id`), each keeping its own books, chart of accounts
and close. An operation that names no `entity_id` acts on the group
parent.
"""

from datetime import date
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from robosystems.models.api.common import (
  OptionalCik,
  OptionalCountryCode,
  OptionalLegalForm,
  OptionalLei,
)

ConsolidationMethod = Literal["full", "equity", "cost", "none"]
EntityRole = Literal["operating", "consolidation"]

_METHOD_DESCRIPTION = (
  "How the group's consolidated statements treat this entity: `full` (its "
  "books are summed and an outside owner's share is carried as "
  "noncontrolling interest), `equity` (one investment line and one income "
  "line), `cost` (an investment at cost) or `none` (the group parent, the "
  "consolidation entity, a linked counterparty). Derived from "
  "`ownership_pct` when not given — 50 and above `full`, 20 to 50 `equity`, "
  "below 20 `cost`, unrecorded `full` — and set by a person where control is "
  "not the percentage: a managing member with a minority stake consolidates "
  "in full, a majority without control takes the equity method."
)
_ROLE_DESCRIPTION = (
  "`operating` keeps a company's books. `consolidation` is the group's one "
  "entity for the consolidating entries — eliminations, noncontrolling "
  "interest, the equity-method pick-up — the adjustments column of a "
  "consolidation worksheet, which only the consolidated statements read and "
  "no operating company's statements ever include. Its method is `none`."
)
_MONTH_NOTE = (
  " Membership is by month: a period column wider than a month that overlaps "
  "the interval is summed whole, so a member's books in this graph should "
  "hold only the months it belonged."
)
_JOINED_DESCRIPTION = (
  "The month this entity became a member of the group, as any date in it; "
  "null is a member since the beginning. The consolidated statements include "
  "it from that month." + _MONTH_NOTE
)
_LEFT_DESCRIPTION = (
  "The month this entity left the group, as any date in it; null is a member "
  "still. The consolidated statements include it through that month and "
  "leave it out after." + _MONTH_NOTE
)


class LedgerEntityResponse(BaseModel):
  """Entity details from the extensions OLTP database.

  Returned by entity reads and `update-entity`. Identifiers
  (CIK / ticker / SIC / LEI / tax_id) are present when sourced from
  SEC or registry data; many are null for private companies. The
  address fields are flattened (no nested object) to make them easy
  to project into reporting forms.
  """

  id: str = Field(..., description="Entity identifier (ULID).")
  name: str = Field(..., description="Display name shown in UI.")
  legal_name: str | None = Field(
    default=None, description="Full registered legal name (when different from `name`)."
  )
  uri: str | None = Field(
    default=None,
    description=(
      "The entity's URI, assigned by RoboSystems: "
      "`https://robosystems.ai/entities#<id>`."
    ),
  )

  # Identifiers
  cik: str | None = Field(default=None, description="SEC CIK (Central Index Key).")
  ticker: str | None = Field(default=None, description="Stock ticker symbol.")
  exchange: str | None = Field(
    default=None, description="Listing exchange (e.g. 'NASDAQ', 'NYSE')."
  )
  sic: str | None = Field(default=None, description="SIC industry code.")
  sic_description: str | None = Field(default=None, description="SIC code description.")
  category: str | None = Field(
    default=None, description="Filer category (e.g. 'Large Accelerated Filer')."
  )
  state_of_incorporation: str | None = Field(
    default=None, description="US state or country of incorporation."
  )
  fiscal_year_end: str | None = Field(
    default=None,
    description=(
      "Fiscal year-end as MM-DD, from the entity's fiscal calendar; null "
      "before the calendar is set up. Change it through the calendar."
    ),
  )
  tax_id: str | None = Field(default=None, description="Tax ID (EIN / SSN).")
  lei: str | None = Field(
    default=None, description="Legal Entity Identifier (ISO 17442)."
  )

  # Business info
  industry: str | None = Field(
    default=None,
    description=(
      "Industry, as an id from the industry classification (the `industries` "
      "field). An entity set before the classification may still hold free text."
    ),
  )
  entity_type: str | None = Field(
    default=None,
    description=(
      "Legal form: `corporation`, `llc`, `partnership`, `sole_proprietorship` "
      "or `non_profit`. An entity set before the list may hold other text."
    ),
  )
  reporting_style_id: str | None = Field(
    default=None,
    description=(
      "Active Reporting Style (Structure id) governing this entity's "
      "statement layout. Change it via the change-reporting-style operation."
    ),
  )
  phone: str | None = None
  website: str | None = None
  status: str = Field(
    default="active",
    description="Operational status: 'active' | 'inactive' | 'dissolved'.",
  )

  # Hierarchy
  is_parent: bool = Field(
    default=True,
    description="True for top-level entities; False for subsidiaries.",
  )
  parent_entity_id: str | None = Field(
    default=None, description="Parent entity ID for subsidiaries; null for top-level."
  )
  ownership_pct: float | None = Field(
    default=None,
    description=(
      "The parent's share of this entity, as a percent (100 = wholly "
      "owned). Null on the group parent, and where it was never recorded."
    ),
  )
  consolidation_method: str = Field(default="none", description=_METHOD_DESCRIPTION)
  entity_role: str = Field(default="operating", description=_ROLE_DESCRIPTION)
  joined_on: date | None = Field(default=None, description=_JOINED_DESCRIPTION)
  left_on: date | None = Field(default=None, description=_LEFT_DESCRIPTION)
  is_former: bool = Field(
    default=False,
    description=(
      "True once the month this entity left the group is over: its months in "
      "the group are history, readable under it, and it is no longer current. "
      "False for a member still in, and through the month it leaves."
    ),
  )

  # Source provenance
  source: str = Field(
    default="native",
    description="Provenance: 'native' | 'sec' | 'quickbooks' | 'xero' | 'plaid'.",
  )
  source_id: str | None = Field(
    default=None, description="Source-system primary key for sync reconciliation."
  )
  source_graph_id: str | None = Field(
    default=None,
    description=(
      "Origin graph for received entities (cross-graph linking, e.g. "
      "RoboInvestor portfolio holdings)."
    ),
  )
  connection_id: str | None = Field(
    default=None, description="Source connection that ingested this row."
  )

  # Address
  address_line1: str | None = None
  address_city: str | None = None
  address_state: str | None = None
  address_postal_code: str | None = None
  address_country: str | None = None

  created_at: str | None = None
  updated_at: str | None = None


class UpdateEntityRequest(BaseModel):
  """Update an entity of the graph's reporting group. All fields are
  optional — pass only what changes. Identifiers (CIK, LEI, tax_id) are
  typically set once at onboarding; address fields are flattened to make
  them easy to project into reporting forms (1099, state filings).

  Omit `entity_id` to target the group parent.
  """

  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity to update. Omit to target the group parent — the "
      "single-entity default."
    ),
  )
  name: str | None = None
  legal_name: str | None = None
  cik: OptionalCik = None
  ticker: str | None = None
  exchange: str | None = None
  sic: str | None = None
  sic_description: str | None = None
  category: str | None = None
  state_of_incorporation: str | None = None
  tax_id: str | None = None
  lei: OptionalLei = None
  industry: str | None = Field(
    default=None,
    description=(
      "Industry, as an id from the industry classification (`list-industries` "
      "over MCP, the `industries` GraphQL field), at any level: `technology`, `health-care/biotechnology`, "
      "`technology/software/application/payroll-and-hcm`. An unknown value is "
      "refused with the closest ids."
    ),
  )
  entity_type: OptionalLegalForm = Field(
    default=None,
    description=(
      "Legal form: `corporation`, `llc`, `partnership`, `sole_proprietorship` "
      "or `non_profit`. Changing it leaves the Reporting Style as it is."
    ),
  )
  phone: str | None = None
  website: str | None = None
  address_line1: str | None = None
  address_city: str | None = None
  address_state: str | None = None
  address_postal_code: str | None = None
  address_country: OptionalCountryCode = None
  ownership_pct: float | None = Field(
    default=None,
    gt=0,
    le=100,
    description=(
      "The parent's share of this entity, as a percent. Refused on the "
      "group parent, which has no owner in the graph. A new share re-derives "
      "`consolidation_method` unless that is given too."
    ),
  )
  consolidation_method: ConsolidationMethod | None = Field(
    default=None,
    description=_METHOD_DESCRIPTION
    + " On the group parent and the consolidation entity only `none` holds.",
  )
  entity_role: EntityRole | None = Field(
    default=None,
    description=_ROLE_DESCRIPTION
    + " Refused on the group parent. Marking an entity `consolidation` sets "
    "its method to `none`.",
  )
  joined_on: date | None = Field(
    default=None,
    description=_JOINED_DESCRIPTION
    + " Pass null to clear it. Refused on the consolidation entity.",
  )
  left_on: date | None = Field(
    default=None,
    description=_LEFT_DESCRIPTION
    + " Must not precede `joined_on`. Set it when a subsidiary is sold, "
    "dissolved or deconsolidated; its closed months and stamped statements "
    "stay readable under the group. Pass null to reopen membership. Refused "
    "on the consolidation entity.",
  )

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "name": "Acme Corp",
          "legal_name": "Acme Corporation, Inc.",
          "tax_id": "12-3456789",
          "state_of_incorporation": "DE",
          "entity_type": "corporation",
        },
        {
          "address_line1": "100 Main St",
          "address_city": "Seattle",
          "address_state": "WA",
          "address_postal_code": "98101",
          "address_country": "US",
        },
        {"name": "Acme Holdings, LLC"},
        {"entity_id": "ent_01J9ZK3M4N5P6Q7R8S9T0V1W2X", "ownership_pct": 80},
        {
          "entity_id": "ent_01J9ZK3M4N5P6Q7R8S9T0V1W2X",
          "ownership_pct": 45,
          "consolidation_method": "full",
        },
        {"entity_id": "ent_01J9ZK3M4N5P6Q7R8S9T0V1W2X", "left_on": "2026-12-31"},
      ]
    }
  )


class CreateEntityRequest(BaseModel):
  """Add an entity to the graph's reporting group.

  The new entity is a subsidiary of `parent_entity_id`, default the group
  parent, and keeps its own books: give it a chart next
  (`initialize-chart-of-accounts` with `entity_id`) and a calendar
  (`initialize-fiscal-calendar`, or the `initialize` operation (REST)), then
  name it with `entity_id` on any ledger operation.
  A graph created without an entity gets this one as its group parent.
  There is no cap on entities in a graph; capacity is the tier's.
  """

  name: str = Field(..., min_length=1, max_length=255, description="Display name.")
  legal_name: str | None = Field(
    default=None, description="Registered legal name. Defaults to `name`."
  )
  entity_type: OptionalLegalForm = Field(
    default=None,
    description=(
      "Legal form: `corporation`, `llc`, `partnership`, "
      "`sole_proprietorship`, `non_profit`. Picks the default Reporting "
      "Style (partnership and llc have equity-form Styles of their own; "
      "anything else is corporate) and the equity rows of a chart template."
    ),
  )
  reporting_style_id: str | None = Field(
    default=None,
    description=(
      "Structure id of the Reporting Style to present under, validated in "
      "the graph like change-reporting-style. Omit to derive it from "
      "`entity_type`. A consolidation entity always takes the group "
      "parent's."
    ),
  )
  parent_entity_id: str | None = Field(
    default=None,
    description=(
      "The entity this one is held under. Omit for the group parent; name "
      "a subsidiary to nest a sub-group under it."
    ),
  )
  ownership_pct: float | None = Field(
    default=None,
    gt=0,
    le=100,
    description=(
      "The parent's share of this entity, as a percent (100 = wholly "
      "owned). Omit when not recorded. Refused on a graph's first entity, "
      "which becomes the group parent."
    ),
  )
  consolidation_method: ConsolidationMethod | None = Field(
    default=None,
    description=_METHOD_DESCRIPTION
    + " Omit to derive it; a graph's first entity and a `consolidation` "
    "entity take `none`.",
  )
  entity_role: EntityRole | None = Field(
    default=None,
    description=_ROLE_DESCRIPTION
    + " Default `operating`; a graph's first entity, its group parent, is "
    "always operating. Start a consolidation entity's chart from the "
    "`consolidation` template.",
  )
  joined_on: date | None = Field(
    default=None,
    description=_JOINED_DESCRIPTION
    + " Omit for a subsidiary formed by the parent; give the acquisition "
    "month for one acquired, whose books in this graph then hold only what "
    "follows it. Refused on the consolidation entity.",
  )
  ticker: str | None = Field(
    default=None,
    min_length=1,
    max_length=10,
    description=(
      "Short symbol, unique in the graph; it prefixes the entity's account "
      "names (`coa-<ticker>:1000`). Derived from the name's initials when "
      "omitted."
    ),
  )
  cik: OptionalCik = None
  sic: str | None = None
  sic_description: str | None = None
  category: str | None = None
  state_of_incorporation: str | None = None
  tax_id: str | None = None
  lei: OptionalLei = None
  industry: str | None = Field(
    default=None,
    description=(
      "Industry, as an id from the industry classification (`list-industries` "
      "over MCP, the `industries` GraphQL field), at any level: `technology`, `health-care/biotechnology`, "
      "`technology/software/application/payroll-and-hcm`. An unknown value is "
      "refused with the closest ids."
    ),
  )
  phone: str | None = None
  website: str | None = None
  address_line1: str | None = None
  address_city: str | None = None
  address_state: str | None = None
  address_postal_code: str | None = None
  address_country: OptionalCountryCode = None

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {"name": "Maple Court LLC", "entity_type": "llc", "ownership_pct": 100},
        {
          "name": "Harbor Property Management LLC",
          "legal_name": "Harbor Property Management, LLC",
          "entity_type": "llc",
          "ticker": "HPM",
          "parent_entity_id": "ent_01J9ZK3M4N5P6Q7R8S9T0V1W2X",
          "ownership_pct": 60,
          "state_of_incorporation": "DE",
          "tax_id": "12-3456789",
        },
        {"name": "Pier Market Kiosk LLC", "entity_type": "llc", "ownership_pct": 40},
        {
          "name": "Consolidation Adjustments",
          "entity_type": "llc",
          "entity_role": "consolidation",
        },
      ]
    }
  )


class ChangeReportingStyleRequest(BaseModel):
  """Switch a reporting entity's Reporting Style.

  The Reporting Style governs how the entity's statements are laid out
  (equity-form, close-target concept, per-statement Networks). It's
  validated against the tenant schema — the target must be a renderable
  Style with a complete composition — before the switch is applied.
  """

  reporting_style_id: str = Field(
    ...,
    min_length=1,
    description=(
      "Structure id of the target Reporting Style. Must exist in the "
      "tenant schema with a complete Network composition."
    ),
  )
  entity_id: str | None = Field(
    default=None,
    description=("The entity whose style to change, by id. Omit for the group parent."),
  )

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {"reporting_style_id": "10d05f23-8ea8-5348-b8c9-f1e65bbda4a3"},
      ]
    }
  )


class ChangeReportingStyleResponse(BaseModel):
  """Result of a change-reporting-style operation."""

  entity_id: str = Field(..., description="Entity whose Style was targeted.")
  previous_reporting_style_id: str | None = Field(
    default=None, description="Style id before the change (null for legacy/unset)."
  )
  reporting_style_id: str = Field(..., description="Active Style id after the call.")
  reporting_style_code: str | None = Field(
    default=None,
    description="4-segment Style code (e.g. BSC-CORP-IS02-CF1), when stamped.",
  )
  changed: bool = Field(
    ..., description="False when the target equals the current Style (no-op)."
  )


class IndustryResponse(BaseModel):
  """One node of the industry classification."""

  id: str = Field(
    ..., description="The node's slug path; its ancestors are its id's prefixes."
  )
  parent_id: str | None = Field(
    default=None, description="The parent node; null on a sector."
  )
  level: str = Field(
    ..., description="`sector`, `subsector`, `industry` or `sub-industry`."
  )
  label: str = Field(..., description="The node's own name.")
  path: list[str] = Field(
    ..., description="The names from the sector down to this node, for display."
  )
  carried: bool = Field(
    ...,
    description=(
      "True on the single industry of a subsector nobody has divided; it repeats "
      "the subsector's name and `path` shows it once."
    ),
  )
  replaced_by: str | None = Field(
    default=None,
    description="Set on a retired node: the id that stands for it now. Not offered for new choices.",
  )
