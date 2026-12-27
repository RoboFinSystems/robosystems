"""Report request and response models."""

from datetime import date, datetime
from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from robosystems.models.api.extensions.dimensions import (
  StatementDimension,
  StatementDimensionResponse,
)
from robosystems.models.api.views.view_response import GraphFreshness

LiveStatementScope = Literal["entity", "combined", "consolidated"]

# ── Period specification ─────────────────────────────────────────────────────


class PeriodSpec(BaseModel):
  """A single reporting period column.

  Reports render facts in N period columns side-by-side. Each
  `PeriodSpec` is one column — its `start`/`end` define the
  window the report's facts roll up into; `label` is what the renderer
  prints in the column header. For year-over-year statements, supply two
  PeriodSpecs (current + comparative); for YTD by quarter, supply four.
  """

  start: date = Field(
    ..., description="Period start date (inclusive). Window the column rolls up."
  )
  end: date = Field(
    ..., description="Period end date (inclusive). Window the column rolls up."
  )
  label: str = Field(
    ...,
    description="Column header label (e.g. 'FY2025 Q3', '2024', 'YTD').",
  )


# ── Requests ─────────────────────────────────────────────────────────────────


class CreateReportRequest(BaseModel):
  """Generate report facts from the ledger and publish a Report definition.

  The report is materialized synchronously: we resolve the taxonomy +
  CoA mapping, roll up GL facts into reportable concepts, attach them
  to a fresh `Report` row, evaluate any reporting-rule structures
  (cell-level checks), and stamp `generation_status='published'`.
  Subsequent `regenerate-report` calls re-run the same pipeline against
  the latest ledger state without creating a new Report row.

  `period_start`/`period_end`/`comparative` is the simple path
  (auto-derives current + prior period). For multi-column reports
  (YTD-by-quarter, multi-year) supply `periods` explicitly — when
  set, `period_start`/`period_end`/`comparative` are ignored as
  inputs to period generation.
  """

  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity the report is for, by id. Omit for the entity whose chart "
      "`mapping_id` maps from (the group parent on a one-entity graph). "
      "Named alongside a mapping of another entity's chart, it is refused. "
      "The consolidation entity's report is the group's consolidated "
      "statements."
    ),
  )
  name: str = Field(
    ...,
    description="Human-readable report name shown in lists and headers.",
  )
  taxonomy_id: str = Field(
    default="rs-gaap",
    description=(
      "Taxonomy that defines the structures (BS / IS / CF / Equity / "
      "Schedules) this report can render. Accepts either an exact "
      "tenant-specific taxonomy UUID or a standard name (e.g. 'rs-gaap'). "
      "Standard names resolve to the latest reporting_standard taxonomy "
      "with that name. Defaults to 'rs-gaap', the canonical reporting "
      "vocabulary."
    ),
  )
  mapping_id: str = Field(
    ...,
    description=(
      "Mapping structure that rolls up the tenant's chart of accounts "
      "to the taxonomy's reporting concepts. Its associations are created "
      "one at a time with `create-mapping-association`."
    ),
  )
  period_start: date = Field(
    ...,
    description=(
      "Current-period start (inclusive). Ignored when `periods` is supplied."
    ),
  )
  period_end: date = Field(
    ...,
    description=(
      "Current-period end (inclusive). Must be >= `period_start`. "
      "Ignored when `periods` is supplied."
    ),
  )
  period_type: str = Field(
    default="quarterly",
    description="Period cadence: `monthly`, `quarterly`, or `annual`.",
  )
  comparative: bool = Field(
    default=True,
    description=(
      "When true, automatically generates a prior-period column "
      "(same length as the current period). Ignored when `periods` is "
      "supplied."
    ),
  )
  periods: list[PeriodSpec] | None = Field(
    default=None,
    description=(
      "Explicit period columns. When set, overrides "
      "`period_start`/`period_end`/`comparative`. Use for multi-period "
      "layouts (YTD-by-quarter, multi-year, custom rolling windows)."
    ),
  )

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "name": "Q3 2026 Financials",
          "taxonomy_id": "tax_usgaap_reporting",
          "mapping_id": "map_01HVF8T0M2YTAY3BBNRH0V0",
          "period_start": "2026-07-01",
          "period_end": "2026-09-30",
          "period_type": "quarterly",
          "comparative": True,
        },
        {
          "name": "FY2025 Annual Report",
          "taxonomy_id": "tax_usgaap_reporting",
          "mapping_id": "map_01HVF8T0M2YTAY3BBNRH0V0",
          "period_start": "2025-01-01",
          "period_end": "2025-12-31",
          "period_type": "annual",
          "comparative": True,
        },
        {
          "name": "FY2026 YTD by Quarter",
          "taxonomy_id": "tax_usgaap_reporting",
          "mapping_id": "map_01HVF8T0M2YTAY3BBNRH0V0",
          "period_start": "2026-01-01",
          "period_end": "2026-09-30",
          "period_type": "quarterly",
          "comparative": False,
          "periods": [
            {"start": "2026-01-01", "end": "2026-03-31", "label": "Q1 2026"},
            {"start": "2026-04-01", "end": "2026-06-30", "label": "Q2 2026"},
            {"start": "2026-07-01", "end": "2026-09-30", "label": "Q3 2026"},
          ],
        },
      ]
    }
  )


class RegenerateReportRequest(BaseModel):
  """Regenerate facts for an existing Report against the latest ledger.

  Same pipeline as `create-report` but re-uses the existing Report row.
  All previously persisted facts for the report are dropped and replaced
  — rule evaluation re-runs and `last_generated` is stamped. Useful
  after correcting GL data or adjusting the mapping. To change the
  reporting window, pass any of `period_start` / `period_end` /
  `periods`; omit them to regenerate against the same window stored on
  the report.
  """

  period_start: date | None = Field(
    default=None,
    description=(
      "New current-period start. Optional — omit to keep the existing window."
    ),
  )
  period_end: date | None = Field(
    default=None,
    description=(
      "New current-period end. Optional — omit to keep the existing window."
    ),
  )
  periods: list[PeriodSpec] | None = Field(
    default=None,
    description=(
      "New explicit period columns. Overrides "
      "`period_start`/`period_end` when supplied."
    ),
  )


class ShareReportRequest(BaseModel):
  """Push a published report to every member of a publish list.

  Only reports with `generation_status='published'` are shareable.
  Each share is an independent copy: the report row + all its facts are
  cloned into the recipient's tenant schema with `source_graph_id` /
  `source_report_id` provenance fields populated. Per-target results
  surface in the response (`ShareReportResponse`).
  """

  publish_list_id: str = Field(
    ...,
    description=(
      "Publish list whose members will receive the report. Created "
      "via `create-publish-list`."
    ),
  )


class RevokeReportShareRequest(BaseModel):
  """Withdraw a report previously shared to one recipient graph.

  The sender's half of the share controls: deletes the copy from that
  recipient's tenant schema and stamps the share record `revoked_at`. Scoped
  to a single target — revoking a distribution to a whole publish list means
  one call per member, so a withdrawal is always a deliberate act.
  """

  target_graph_id: str = Field(
    ...,
    description="Recipient graph whose copy should be withdrawn.",
  )


# ── Responses ────────────────────────────────────────────────────────────────


class FactRowResponse(BaseModel):
  """A single fact row inside a rendered statement.

  One row per concept, with one value per period column. Subtotals and
  hierarchy depth come from the structure being projected.
  """

  element_id: str = Field(..., description="Internal element identifier.")
  element_qname: str = Field(
    ...,
    description="QName of the reporting concept (e.g. 'us-gaap:Revenues').",
  )
  element_name: str = Field(..., description="Human-readable concept label.")
  trait: str | None = Field(
    default=None,
    description=(
      "Concept trait flag from the structure (e.g. 'total', "
      "'subtotal', 'header'). Drives presentation."
    ),
  )
  values: list[float | None] = Field(
    default_factory=list,
    description=(
      "One value per period column, in the same order as `periods`. "
      "Null when the concept had no facts in that window."
    ),
  )
  is_subtotal: bool = Field(
    default=False, description="True when the row should render as a subtotal line."
  )
  depth: int = Field(
    default=0,
    description="Indentation depth in the structure hierarchy (0 = root).",
  )
  period_role: str | None = Field(
    default=None,
    description=(
      "On a roll-forward, `start` for the beginning-balance row and `end` "
      "for the ending-balance row — one concept, two rows. Null elsewhere."
    ),
  )


class ValidationCheckResponse(BaseModel):
  """Aggregate result of running reporting rules over a structure.

  Every rule runs once per rendered period column; on a multi-column
  statement each failure and warning is prefixed with the column it was
  found in (`[Prior] …`).
  """

  passed: bool = Field(
    ...,
    description=(
      "True iff at least one rule ran and every rule produced zero failures "
      "on every rendered column. False when nothing was checked "
      "(`status == 'inconclusive'`)."
    ),
  )
  status: str = Field(
    ...,
    description=(
      "`passed` — every rule ran on every column with zero failures; "
      "`failed` — at least one rule failed; `inconclusive` — no validation "
      "rules exist for this block type, so nothing was checked."
    ),
  )
  checks: list[str] = Field(
    ...,
    description="Names of rules that were evaluated.",
  )
  failures: list[str] = Field(
    ...,
    description="Human-readable descriptions of rule failures.",
  )
  warnings: list[str] = Field(
    ...,
    description="Non-blocking advisories from rule evaluation.",
  )


class StructureSummary(BaseModel):
  """A structure available within this report's taxonomy.

  Each structure is a renderable section (Balance Sheet, Income
  Statement, Cash Flow Statement, Equity, or a Schedule). The Report
  row owns the facts; structures are the lenses that project them.
  """

  id: str = Field(..., description="Structure identifier.")
  name: str = Field(..., description="Human-readable structure name.")
  block_type: str = Field(
    ...,
    description=(
      "Structure category: `balance_sheet`, `income_statement`, "
      "`cash_flow_statement`, `equity_statement`, `schedule`."
    ),
  )


class ReportResponse(BaseModel):
  """Report definition summary — header metadata, no facts.

  Returned by `create-report`, `regenerate-report`,
  `file-report`, and `transition-filing-status`. Use the package
  read endpoint to retrieve a Report rehydrated with its rendered
  `InformationBlockEnvelope` items.
  """

  id: str = Field(..., description="Report identifier (ULID).")
  name: str = Field(..., description="Human-readable report name.")
  taxonomy_id: str = Field(..., description="Taxonomy this report renders against.")
  generation_status: str = Field(
    ...,
    description=(
      "Computation lifecycle: `generating`, `published`, `failed`. "
      "Orthogonal to `filing_status`."
    ),
  )
  period_type: str = Field(
    ..., description="Period cadence: `monthly`, `quarterly`, `annual`."
  )
  period_start: date | None = Field(default=None, description="Current-period start.")
  period_end: date | None = Field(default=None, description="Current-period end.")
  comparative: bool = Field(
    ..., description="True when an auto-generated prior-period column is included."
  )
  periods: list[PeriodSpec] | None = Field(
    default=None,
    description=(
      "Explicit period columns when the report was created with a multi-period layout."
    ),
  )
  mapping_id: str | None = Field(
    default=None, description="CoA → taxonomy mapping the facts were rolled up through."
  )
  ai_generated: bool = Field(
    default=False,
    description="True when the report was created by an AI agent rather than a user.",
  )
  created_at: datetime = Field(..., description="When the report row was created.")
  last_generated: datetime | None = Field(
    default=None, description="When the facts were last (re)generated."
  )
  structures: list[StructureSummary] = Field(
    default_factory=list,
    description=(
      "Structures available for this report's taxonomy — renderable "
      "sections (BS / IS / CF / Equity / Schedules)."
    ),
  )
  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity the report is about. Null on a shared-in copy, and on a "
      "report from before entities were recorded, which is the group parent's."
    ),
  )
  entity_name: str | None = Field(
    default=None,
    description="Display name of the entity the report is tagged to.",
  )
  filing_status: str = Field(
    default="draft",
    description=(
      "Filing lifecycle (orthogonal to `generation_status`): `draft`, "
      "`under_review`, `filed`, `archived`."
    ),
  )
  filed_at: datetime | None = Field(
    default=None,
    description=(
      "When the report was transitioned to `filed`. On a report shared in "
      "from another graph this is the sender's filing time, carried over "
      "with `filing_status` so a recipient can tell a draft they were sent "
      "from final statements."
    ),
  )
  filed_by: str | None = Field(
    default=None,
    description=(
      "User ID that transitioned the report to `filed`. Always null on a "
      "report shared in from another graph: the sender's user id resolves "
      "to nobody in the recipient's graph, so it is deliberately not "
      "carried across with `filing_status` and `filed_at`."
    ),
  )
  supersedes_id: str | None = Field(
    default=None,
    description=(
      "When this report restates an earlier filing, the predecessor's report ID."
    ),
  )
  superseded_by_id: str | None = Field(
    default=None,
    description=("When this report has been restated, the successor's report ID."),
  )
  origin: str = Field(
    default="authored",
    description=(
      "How the report came to be in this graph: `authored` from its own books, "
      "`shared` in from another graph, or `uploaded` as a file. Anything but "
      "`authored` is a received report: read-only, and served as the artifact "
      "that arrived."
    ),
  )
  source_graph_id: str | None = Field(
    default=None,
    description=(
      "Origin graph for received (shared) reports — populated only on "
      "the recipient's copy."
    ),
  )
  source_report_id: str | None = Field(
    default=None,
    description=(
      "Origin report ID for received (shared) reports — populated "
      "only on the recipient's copy."
    ),
  )
  shared_at: datetime | None = Field(
    default=None,
    description="When the report was shared into this graph (recipient side).",
  )
  rule_summary: dict[str, int] | None = Field(
    default=None,
    description=(
      "Counts by rule outcome (e.g. `{'passed': 12, 'failed': 1}`) "
      "from the most recent evaluation. Null until rules run."
    ),
  )


class ShareResultItem(BaseModel):
  """Per-target outcome of a `share-report` call."""

  target_graph_id: str = Field(
    ..., description="Recipient graph ID (a publish-list member)."
  )
  status: str = Field(
    ...,
    description=(
      "`shared` when the copy succeeded; `error` when this target "
      "failed (other targets may still have succeeded)."
    ),
  )
  error: str | None = Field(
    default=None, description="Error message when `status='error'`, else null."
  )
  fact_count: int = Field(
    default=0, description="Number of facts copied into the target on success."
  )


class ShareReportResponse(BaseModel):
  """Result of sharing a report to a publish list — one row per target."""

  report_id: str = Field(..., description="The report that was shared.")
  results: list[ShareResultItem] = Field(
    ...,
    description=(
      "Per-recipient outcomes. Inspect to find partial failures — the "
      "share operation does not fail-fast across targets."
    ),
  )


class RevokeReportShareResponse(BaseModel):
  """Outcome of withdrawing a shared report from one recipient."""

  report_id: str = Field(..., description="The report whose share was revoked.")
  target_graph_id: str = Field(..., description="Recipient the copy was pulled from.")
  revoked_at: datetime = Field(..., description="When the share was revoked.")
  copy_deleted: bool = Field(
    ...,
    description=(
      "True when a copy was found and deleted in the recipient's schema. "
      "False when the recipient had already deleted it themselves — the "
      "share is still marked revoked."
    ),
  )


class StatementResponse(BaseModel):
  """Rendered financial statement — facts viewed through a structure.

  Returned by report read endpoints when a single statement is
  requested. The package mode endpoint returns a list of these
  rehydrated as `InformationBlockEnvelope` items instead.
  """

  report_id: str = Field(
    ..., description="The Report this statement was rendered from."
  )
  structure_id: str = Field(..., description="Structure projected for this statement.")
  structure_name: str = Field(..., description="Human-readable structure name.")
  block_type: str = Field(
    ...,
    description=(
      "Structure category: `balance_sheet`, `income_statement`, "
      "`cash_flow_statement`, `equity_statement`, `schedule`."
    ),
  )
  periods: list[PeriodSpec] = Field(
    default_factory=list,
    description="Period columns rendered in this statement, in display order.",
  )
  rows: list[FactRowResponse] = Field(
    default_factory=list,
    description="One row per concept in the structure, in tree order.",
  )
  validation: ValidationCheckResponse | None = Field(
    default=None,
    description=(
      "Outcome of running reporting rules over this structure. Null "
      "when the structure has no rules attached."
    ),
  )
  unmapped_count: int = Field(
    default=0,
    description=(
      "Number of GL elements that fell through the mapping with no "
      "destination concept. Indicates mapping gaps."
    ),
  )


class ReportLifecycle(str, Enum):
  """Which reports a list returns, by filing status.

  A filed report is a record, so it is archived rather than deleted when it
  should leave the primary view; archiving is reversible.
  """

  CURRENT = "current"
  ARCHIVED = "archived"
  ALL = "all"


class ReportListResponse(BaseModel):
  """List of report header summaries (used by report list reads)."""

  reports: list[ReportResponse] = Field(
    ..., description="Report definitions, newest first."
  )


# ── Serialization bundle download ────────────────────────────────────────────


class ReportBundleDownloadResponse(BaseModel):
  """Presigned-URL response for a published Report's serialization bundle.

  Every flavor resolves to a short-lived presigned URL pointing at the
  bundle in S3 — the holon is stamped at publish time; the Tavi, the
  XBRL 2.1, the DataBook and the workbook are materialized on first download and cached by
  `generation_count`.
  The client follows `download_url` to fetch the artifact directly
  from S3 (the API never streams the bytes). Mirrors the
  backup-download shape the frontend already consumes.
  """

  download_url: str = Field(
    ..., description="Presigned URL that streams the bundle directly from S3."
  )
  expires_at: datetime = Field(
    ..., description="UTC timestamp at which the presigned URL stops working."
  )
  content_type: str = Field(
    ..., description="MIME type of the artifact behind the URL."
  )
  format: str = Field(
    ...,
    description=(
      "Serialization flavor delivered by this URL — one of the "
      "`RdfFlavor` / `XbrlFlavor` values (e.g. `tavi`, `xbrl-2.1`)."
    ),
  )
  generation_count: int = Field(
    ..., description="Bundle generation number stamped on the Report."
  )
  omitted_content: list[str] = Field(
    default_factory=list,
    description=(
      "Content the Report carries that this flavor does not. "
      "`disclosure_notes`: the XBRL 2.1 zip ships statements only — "
      "tenant-authored disclosure notes render on screen and ride the "
      "Tavi and holon flavors, but are excluded from this file. "
      "The holon and Tavi JSON carry the statements, notes, "
      "reporting style and FactSet partition but have no home for "
      "`ib_envelopes` (the per-Network Information Block payloads), "
      "`definition_links` (equivalence, general-special, essence-alias and "
      "mapping arcs), `framework_pins` or `filing_lifecycle` (filing status, "
      "supersession, share provenance)."
    ),
  )


# ── Live financial statement (OLTP) ──────────────────────────────────────────


class LiveFinancialStatementRequest(BaseModel):
  """Request for live-financial-statement (OLTP, entity graphs only)."""

  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity whose books this acts on, by id. Omit for the group "
      "parent — the single-entity default."
    ),
  )
  statement_type: str = Field(
    ...,
    description=(
      "income_statement | balance_sheet | cash_flow_statement | equity_statement. "
      "`equity_statement` is provisional — equity balances, not a rollforward "
      "— and is not offered on the MCP surface until it articulates."
    ),
  )
  period_start: date | None = Field(
    default=None,
    description="Explicit window start. Overrides period_type/fiscal_year.",
  )
  period_end: date | None = Field(
    default=None, description="Explicit window end. Overrides period_type/fiscal_year."
  )
  period_type: str | None = Field(
    default=None,
    description="annual | quarterly | instant (ignored when dates supplied)",
  )
  fiscal_year: int | None = Field(
    default=None,
    description="Fiscal year for annual window (anchored on FiscalCalendar)",
  )
  scope: LiveStatementScope | None = Field(
    default=None,
    description=(
      "`entity` (the default): one entity's own books. `combined`: on the "
      "group parent, every member consolidated in full rendered under the "
      "parent's Reporting Style and summed per rs-gaap concept, each for the "
      "months it was a member — the pre-adjustment total, nothing "
      "eliminated. `consolidated`: the same sum plus the consolidation "
      "entity, whose eliminations and noncontrolling interest are the "
      "adjustments column, so a group that posts its consolidating entries "
      "there reads its consolidated statement. An equity-method or cost "
      "member is never summed (its `consolidation_method` says so). Both "
      "group scopes are read on the group parent only (422 on a "
      "subsidiary). An entity with no CoA mapping yet contributes nothing "
      "and is left out of `combined_entity_ids`."
    ),
  )
  consolidated: bool = Field(
    default=False,
    description=(
      "The older spelling of `scope: consolidated`, kept for callers that "
      "pass it; `scope` wins when both are given."
    ),
  )
  limit: int = Field(
    default=1000,
    ge=1,
    le=1000,
    description=(
      "Max fact rows returned. Defaults to the ceiling so a statement is "
      "never cut mid-section — visible rows would stop footing to visible "
      "subtotals. Lower it only for a preview."
    ),
  )
  dimension: StatementDimension | None = Field(
    default=None,
    description=(
      "Slice an income statement by a management dimension (department, "
      "class, location, project). `{type, member_id}` reads one member's "
      "lines, current and prior; `member_id: unallocated` reads the lines no "
      "member of the axis tags. `{type}` alone reads the current window with "
      "one column per member, then Unallocated, then Total, and says in "
      "`dimension.ties_out` whether every row's members plus Unallocated "
      "equal its Total. Composes with `scope` and `entity_id`; a "
      "consolidation entity's lines are untagged, so eliminations read as "
      "Unallocated. Refused (422) on any other statement."
    ),
  )
  include_sources: bool = Field(
    default=False,
    description=(
      "Add each row's `origin` and, per column, the accounts its figure was "
      "summed from (`sources`), each keyed by the entity whose books hold "
      "it, so a figure opens on the account registers behind it. Consolidated "
      "figures list each member's accounts and the consolidation entity's. "
      "Off by default: it multiplies the response. Refused (422) with a "
      "`dimension` read by column."
    ),
  )


class StatementRowSource(BaseModel):
  """One account's part in a statement figure: what that account, in that
  entity's books, contributed to the column."""

  entity_id: str = Field(
    ..., description="The entity whose books hold the lines, the register to open."
  )
  account_id: str = Field(..., description="The account.")
  code: str | None = Field(default=None, description="The account's code.")
  name: str = Field(..., description="The account's name.")
  value: float = Field(
    ..., description="What the account contributed, in the figure's sign."
  )


class LiveStatementFactRow(BaseModel):
  """A single row of an OLTP-backed ad-hoc statement."""

  qname: str
  name: str
  trait: str | None = None
  values: list[float | None]
  depth: int = 0
  is_subtotal: bool = False
  period_role: str | None = Field(
    default=None,
    description=(
      "On the equity roll-forward, `start` for the beginning-balance row and "
      "`end` for the ending-balance row. Null elsewhere."
    ),
  )
  origin: Literal["accounts", "subtotal", "computed"] | None = Field(
    default=None,
    description=(
      "With `include_sources`, how the figure was made: `accounts` (summed "
      "from accounts in at least one column; read each column's `sources`, "
      "which may be empty where they do not add up), `subtotal` (the rows "
      "beneath it), or `computed` (derived from other figures, or a flow, "
      "with no accounts of its own). Null without `include_sources`."
    ),
  )
  sources: list[list[StatementRowSource]] | None = Field(
    default=None,
    description=(
      "With `include_sources`, per column (aligned with `values`), the "
      "accounts the figure was summed from, largest first; their values add "
      "up to the figure. Empty for a column with nothing to show, and for a "
      "subtotal or computed row."
    ),
  )


class LiveFinancialStatementResponse(BaseModel):
  """Rendered OLTP-backed ad-hoc statement."""

  graph_id: str
  entity_id: str | None = Field(
    default=None, description="The entity whose books were rendered."
  )
  scope: str = Field(
    default="entity",
    description=(
      "What was rendered: `entity`, `combined` (the members summed, nothing "
      "eliminated) or `consolidated` (the members plus the consolidation "
      "entity's adjustments)."
    ),
  )
  consolidated: bool = Field(
    default=False,
    description=(
      "Whether the group's entities were summed into this — true for the "
      "`combined` and `consolidated` scopes."
    ),
  )
  combined_entity_ids: list[str] = Field(
    default_factory=list,
    description=(
      "The entities summed, parent first; on `consolidated` the "
      "consolidation entity comes last."
    ),
  )
  presentation: str = Field(
    default="live",
    description=(
      "Always 'live': the books as they stand, through the current mapping. "
      "A closed month's figures as its close stamped them (`as_closed` on "
      "build-fact-grid and on statement columns) can differ once a mapping "
      "was reclassified after the close."
    ),
  )
  statement_type: str
  periods: list[PeriodSpec] = Field(
    ...,
    description=(
      "Rendered columns, aligned with each row's `values`. Current and "
      "prior for income_statement and balance_sheet; current only for "
      "cash_flow_statement — the prior period is pivoted as the "
      "indirect-method delta basis and not rendered."
    ),
  )
  omitted_periods: list[PeriodSpec] = Field(
    default_factory=list,
    description=(
      "Columns left out because they reach back before the books begin: on "
      "books that start from an opening balance, a flow statement column "
      "that starts before the first day it covers, or a balance sheet dated "
      "before it. They would show a partial figure, not the months before "
      "the books. On a group read, also a cash flow or equity statement "
      "column a member joined or left the group within."
    ),
  )
  facts: list[LiveStatementFactRow]
  fact_count: int
  validation: ValidationCheckResponse | None = Field(
    default=None,
    description=(
      "Guard-rail outcome for the rendered columns — accounting equation, "
      "net-income equation, totals footing, operating-plug size. Null only "
      "when no structure rendered."
    ),
  )
  unmapped_count: int = 0
  truncated: bool = False
  dimension: StatementDimensionResponse | None = Field(
    default=None,
    description=(
      "How the statement was sliced by a management dimension, when it was: "
      "the axis, the one member read, or the columns and whether they tie "
      "out to the Total."
    ),
  )


# ── Consolidation worksheet (OLTP) ───────────────────────────────────────────

WorksheetColumnKind = Literal[
  "member", "combined", "adjustments", "consolidated", "not_summed"
]


class ConsolidationWorksheetRequest(BaseModel):
  """Request for consolidation-worksheet (OLTP, entity graphs only)."""

  statement_type: str = Field(
    ...,
    description=(
      "income_statement | balance_sheet | cash_flow_statement | equity_statement."
    ),
  )
  period_start: date | None = Field(
    default=None,
    description="Explicit window start. Overrides period_type/fiscal_year.",
  )
  period_end: date | None = Field(
    default=None, description="Explicit window end. Overrides period_type/fiscal_year."
  )
  period_type: str | None = Field(
    default=None,
    description="annual | quarterly | instant (ignored when dates supplied)",
  )
  fiscal_year: int | None = Field(
    default=None,
    description="Fiscal year for annual window (anchored on FiscalCalendar)",
  )
  limit: int = Field(
    default=1000,
    ge=1,
    le=1000,
    description="Max rows returned. Defaults to the ceiling: the whole statement.",
  )


class WorksheetColumn(BaseModel):
  """One column of the consolidation worksheet."""

  key: str = Field(
    ...,
    description=(
      "The entity id for an entity's column; `combined` and `consolidated` "
      "for the two totals."
    ),
  )
  label: str = Field(..., description="The entity's name, or the total's.")
  kind: WorksheetColumnKind = Field(
    ...,
    description=(
      "`member`: the parent or a member consolidated in full. `combined`: "
      "the members' sum, nothing eliminated. `adjustments`: the "
      "consolidation entity's entries. `consolidated`: combined plus the "
      "adjustments. `not_summed`: an equity-method or cost member, shown "
      "beside the sum and never in it."
    ),
  )
  entity_id: str | None = Field(
    default=None, description="The entity the column reads; null on a total."
  )
  consolidation_method: str | None = Field(
    default=None, description="The entity's `consolidation_method`; null on a total."
  )
  ownership_pct: float | None = Field(
    default=None, description="The parent's share of the entity, where it has one."
  )
  in_sum: bool = Field(
    ..., description="Whether the column is part of the consolidated total."
  )


class WorksheetRow(BaseModel):
  """One line of the consolidation worksheet, a value per column."""

  qname: str = Field(..., description="The rs-gaap concept of the line.")
  name: str = Field(..., description="The line's label.")
  trait: str | None = Field(default=None, description="The concept's classification.")
  values: list[float | None] = Field(
    ..., description="One value per column, aligned with `columns`."
  )
  depth: int = Field(default=0, description="Indentation in the statement.")
  is_subtotal: bool = Field(default=False, description="Whether the line is a total.")
  period_role: str | None = Field(
    default=None,
    description=(
      "On the equity roll-forward, `start` for the beginning-balance row and "
      "`end` for the ending-balance row. Null elsewhere."
    ),
  )


class ConsolidationWorksheetResponse(BaseModel):
  """The group's statement with the entity as the column."""

  graph_id: str = Field(..., description="The graph read.")
  entity_id: str = Field(..., description="The group parent.")
  statement_type: str = Field(..., description="The statement rendered.")
  period: PeriodSpec = Field(
    ...,
    description=(
      "The window every column reads. The cash flow also pivots the prior "
      "window of equal length as its delta basis; it is not rendered."
    ),
  )
  omitted_periods: list[PeriodSpec] = Field(
    default_factory=list,
    description=(
      "Windows the worksheet does not total, as live-financial-statement "
      "leaves them out: before a summed entity's books begin, or, on a cash "
      "flow or equity statement, one a member joined or left the group "
      "within. When it names `period`, `rows` is empty."
    ),
  )
  columns: list[WorksheetColumn] = Field(
    ...,
    description=(
      "The parent, each member consolidated in full, `combined`, the "
      "consolidation entity's adjustments (when the group has one), "
      "`consolidated`, then the equity-method and cost members outside the "
      "sum. A member outside its membership interval for the period has no "
      "column."
    ),
  )
  rows: list[WorksheetRow] = Field(
    ...,
    description=(
      "The union of every column's lines in the parent's Style order; a line "
      "zero in every column is left out."
    ),
  )
  validation: ValidationCheckResponse | None = Field(
    default=None,
    description=(
      "The guard-rail outcome for the consolidated column, the same checks "
      "live-financial-statement runs."
    ),
  )
  unmapped_entity_ids: list[str] = Field(
    default_factory=list,
    description="Entities with no CoA mapping yet, so with no column.",
  )
  unmapped_count: int = Field(
    default=0, description="Unmapped accounts across the summed columns."
  )
  truncated: bool = Field(default=False, description="Whether `limit` cut rows.")


# ── Financial statement analysis (graph Cypher) ─────────────────────────────


class FinancialStatementAnalysisRequest(BaseModel):
  """Request for financial-statement-analysis (graph-backed Cypher)."""

  statement_type: str = Field(
    ...,
    description="income_statement | balance_sheet | cash_flow_statement | equity_statement",
  )
  ticker: str | None = Field(
    default=None,
    description="Company ticker (required on shared-repo graphs, ignored otherwise)",
  )
  report_id: str | None = Field(
    default=None,
    description="Specific report identifier. If omitted, auto-resolves latest by ticker + filters.",
  )
  fiscal_year: int | None = Field(
    default=None,
    description="Filter by fiscal year focus when auto-resolving the report",
  )
  period_type: str | None = Field(
    default=None, description="annual | quarterly | instant"
  )
  limit: int = Field(default=1000, ge=1, le=1000)


class FilingLinks(BaseModel):
  """Where a filing on a shared repository is served."""

  model_config = ConfigDict(extra="allow")

  viewer: str | None = Field(
    default=None,
    description="The xbrlkit viewer over the published holon — the link to show the filing",
  )
  holon: str | None = None
  tavi: str | None = None
  as_filed: str | None = Field(
    default=None, description="The primary document as filed"
  )
  exhibits: dict[str, str] | None = Field(
    default=None, description="An 8-K's exhibits by exhibit number (EX-99.1)"
  )
  manifest: str | None = Field(
    default=None, description="Every file in the filing's public folder, with its URL"
  )
  edgar: str | None = Field(default=None, description="The filing's folder on EDGAR")


class ResolvedReportInfo(BaseModel):
  """Information about the auto-resolved report."""

  report_id: str
  form: str | None = None
  filing_date: str | None = None
  fiscal_year: int | None = None
  fiscal_period: str | None = None
  links: FilingLinks | None = None


class AnalyticalStatementFactRow(BaseModel):
  """A single fact row from the graph-backed statement analysis."""

  qname: str
  name: str
  value: float | None = None
  unit: str | None = Field(
    default=None,
    description=(
      "The fact's unit, e.g. `USD` or `USD/shares`. A line a filer reports in "
      "two units (its own currency and a US-dollar translation) comes back "
      "once per unit."
    ),
  )
  start_date: str | None = None
  end_date: str | None = None
  period_type: str | None = None
  duration_type: str | None = None


class FinancialStatementAnalysisResponse(BaseModel):
  """Results of the financial-statement-analysis view op."""

  graph_id: str
  statement_type: str
  ticker: str | None = None
  report_id: str | None = None
  resolved_report: ResolvedReportInfo | None = None
  facts: list[AnalyticalStatementFactRow]
  fact_count: int
  graph_freshness: GraphFreshness | None = Field(
    default=None,
    description=(
      "On a ledger's graph, whether the graph is current with the books; "
      "null on shared repositories, which are not rebuilt from a ledger."
    ),
  )


# ── Information-block views (disclosures + information-block) ────────────────
#
# xbrlkit's two shaped tools, run over a report held whole. The payload is
# xbrlkit's own; `extra="allow"` keeps keys it adds later.

# xbrlkit's caps (`xbrlkit.serve.MAX_BLOCK_ROWS` / `MAX_BLOCK_MEMBERS_CAP`),
# restated here so the request models need not import the tool module; the
# view tests pin the two pairs equal.
INFORMATION_BLOCK_MAX_ROWS = 400
INFORMATION_BLOCK_MAX_MEMBERS = 200
# The furthest a block is paged to. No section presents this many rows.
INFORMATION_BLOCK_MAX_OFFSET = 100_000


class ReportSelector(BaseModel):
  """Which report a graph-backed view reads — the same contract as
  financial-statement-analysis."""

  ticker: str | None = Field(
    default=None,
    description=(
      "Company ticker. On shared-repository graphs (SEC) it resolves the latest "
      "matching filing when report_id is not given; ignored on tenant graphs."
    ),
  )
  report_id: str | None = Field(
    default=None,
    description=(
      "Specific report identifier. Required on tenant graphs; on SEC, optional "
      "when ticker is given."
    ),
  )
  fiscal_year: int | None = Field(
    default=None, description="Narrow auto-resolution to this fiscal year focus"
  )
  period_type: str | None = Field(
    default=None,
    description=(
      "Which forms auto-resolution considers: annual (10-K / 20-F / 40-F, the "
      "default) or quarterly (10-Q as well)"
    ),
  )


class DisclosuresRequest(ReportSelector):
  """Request for the disclosures view op — the map of a report's sections."""

  topic: str | None = Field(
    default=None,
    description=(
      'A disclosure family\'s name, or part of it ("leases", "income taxes"), '
      "for that family's blocks. Omit for the whole map."
    ),
  )


class InformationBlockRequest(ReportSelector):
  """Request for the information-block view op — one section read whole."""

  block: str = Field(
    ...,
    description="The block id from disclosures (a role name or its last segment also resolves)",
  )
  periods: list[str] | None = Field(
    default=None,
    description=(
      "Period keys to keep, from a previous call's columns. Default keeps the "
      "budgeted set, year and balance columns first on an annual form."
    ),
  )
  member: str | None = Field(
    default=None,
    description="Keep only breakdowns whose member key contains this text (a segment name)",
  )
  max_rows: int | None = Field(
    default=None,
    ge=1,
    le=INFORMATION_BLOCK_MAX_ROWS,
    description=f"Cap on presentation rows (default {INFORMATION_BLOCK_MAX_ROWS})",
  )
  max_members: int | None = Field(
    default=None,
    ge=1,
    le=INFORMATION_BLOCK_MAX_MEMBERS,
    description="An explicit cap on member breakdowns, instead of the response budget",
  )
  offset: int | None = Field(
    default=None,
    ge=0,
    le=INFORMATION_BLOCK_MAX_OFFSET,
    description="Rows to skip: the next_offset a truncated response returned",
  )


class DisclosuresResponse(BaseModel):
  """The disclosures view op's result: xbrlkit's map, stamped with the graph
  and report it was read from.

  Without `topic`: `disclosures` / `count`. With `topic`:
  `disclosure` / `category` / `blocks` / `block_count`.
  """

  model_config = ConfigDict(extra="allow")

  graph_id: str
  report_id: str
  resolved_report: ResolvedReportInfo | None = None
  disclosures: list[dict[str, Any]] | None = None
  count: int | None = None
  disclosure: str | None = None
  category: str | None = None
  blocks: list[dict[str, Any]] | None = None
  block_count: int | None = None
  note: str | None = None


class InformationBlockResponse(BaseModel):
  """The information-block view op's result: xbrlkit's block, stamped."""

  model_config = ConfigDict(extra="allow")

  graph_id: str
  report_id: str
  resolved_report: ResolvedReportInfo | None = None
  block: dict[str, Any]
  columns: list[dict[str, Any]] = Field(default_factory=list)
  axes: list[dict[str, Any]] | None = None
  rows: list[dict[str, Any]] = Field(default_factory=list)
  row_count: int | None = None
  truncated: bool | None = None
  # Paging past max_rows: where this page starts, the headers above its first
  # row (a later page only), and where the next page starts (truncated only).
  offset: int | None = None
  ancestors: list[dict[str, Any]] | None = None
  next_offset: int | None = None
  calculation: list[dict[str, Any]] | None = None
  text: list[dict[str, Any]] | None = None
  note: str | None = None


# ── Filing-text views (describe-filing + search-text + read-text) ─────────────
#
# xbrlkit's text tools over one filing read whole: its own document on the SEC
# repository (an 8-K with its exhibits included), its text blocks on a tenant.

# xbrlkit's caps (`xbrlkit.serve.MAX_WINDOW` / `MAX_HITS` / `MAX_READ`),
# restated so the request models need not import the tool module; the view
# tests pin them equal.
SEARCH_TEXT_MAX_WINDOW = 1500
SEARCH_TEXT_MAX_HITS = 25
READ_TEXT_MAX_LENGTH = 8000


class FilingSelector(ReportSelector):
  """Which filing a text view reads, on the SEC repository: a ticker opens the
  filer's filings from any processed year — the latest annual report unless
  fiscal_year, period_type, accession or form say otherwise — or a report_id
  names one on its own. With form '8-K', fiscal_year is the calendar year the
  release was filed, and a CIK in place of the ticker reaches a filer the
  catalog does not list. A tenant graph is refused: a ledger files no document."""

  accession: str | None = Field(
    default=None,
    description=(
      "SEC only, with ticker: one filing by accession number — a report, or an "
      "8-K from resolved_report.recent_releases"
    ),
  )
  form: str | None = Field(
    default=None,
    description=(
      "SEC only, with ticker: '8-K' reads the latest earnings release, or with "
      "fiscal_year the latest filed in that calendar year"
    ),
  )


class DescribeFilingRequest(FilingSelector):
  """Request for the describe-filing view op — how a filing is laid out."""


class SearchTextRequest(FilingSelector):
  """Request for the search-text view op — words inside one filing."""

  query: str = Field(
    ...,
    min_length=1,
    max_length=500,
    description=(
      "Words matched in order across any spacing, case-insensitive; `|` "
      "between alternative phrases, a trailing `*` for a stem. Not a regular "
      "expression."
    ),
  )
  window: int | None = Field(
    default=None,
    ge=40,
    le=SEARCH_TEXT_MAX_WINDOW,
    description="Characters of context around each match (default 300)",
  )
  max_hits: int | None = Field(
    default=None,
    ge=1,
    le=SEARCH_TEXT_MAX_HITS,
    description="Matches to return (default 10)",
  )


class ReadTextRequest(FilingSelector):
  """Request for the read-text view op — a window of one filing's text."""

  offset: int = Field(default=0, ge=0, description="Character offset to start from")
  length: int | None = Field(
    default=None,
    ge=1,
    le=READ_TEXT_MAX_LENGTH,
    description="Characters to return (default 4000)",
  )


class _FilingTextResponse(BaseModel):
  model_config = ConfigDict(extra="allow")

  graph_id: str
  report_id: str | None = None
  accession: str | None = None
  # How the filing was picked, when it was resolved from a ticker: accession,
  # form, filing date, fiscal period; for an 8-K its items and the filer's
  # recent releases.
  resolved_report: dict[str, Any] | None = None


class DescribeFilingResponse(_FilingTextResponse):
  """The describe-filing view op's result: xbrlkit's layout of the filing."""

  profile: dict[str, Any] | None = None
  filing: dict[str, Any] | None = None
  entity: dict[str, Any] | None = None
  counts: dict[str, Any] | None = None
  sections: dict[str, Any] | None = None


class SearchTextResponse(_FilingTextResponse):
  """The search-text view op's result: matches in document order."""

  query: str
  total: int
  hits: list[dict[str, Any]] = Field(default_factory=list)
  text_chars: int
  text: str | None = None
  sections: list[dict[str, Any]] | None = None
  sections_omitted: int | None = None
  terms: list[dict[str, Any]] | None = None
  note: str | None = None


class ReadTextResponse(_FilingTextResponse):
  """The read-text view op's result: one window of the filing's text."""

  offset: int
  length: int
  text: str
  text_chars: int
  next_offset: int | None = None
  section: str | None = None
