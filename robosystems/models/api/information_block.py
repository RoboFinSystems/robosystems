"""API response models for the Information Block envelope.

Wire-facing types for the cross-domain Information Block construct.
Used by the REST `create-information-block` operation, the GraphQL `informationBlock`/
`informationBlocks` fields, and the MCP read tools.

Adding a block type: register its `*Mechanics` model and add it to
the `ArtifactMechanics` discriminated union here. The envelope shape
stays invariant — a union-arm edit, not an envelope redesign.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Discriminator, Field, RootModel

from robosystems.models.api.extensions.forecasts import (
  CreateForecastRequest,
  DeleteForecastRequest,
  UpdateForecastRequest,
)
from robosystems.models.api.extensions.reconciliations import (
  ReconciliationMethod,
  StatementCycle,
)
from robosystems.models.api.extensions.schedules import (
  CreateScheduleRequest,
  DeleteScheduleRequest,
  EntryTemplateRequest,
  ScheduleMetadataRequest,
  ScheduleReplacementSummary,
  ScheduleRollForwardRow,
  UpdateScheduleRequest,
)

# ── Atom "Lite" projections ────────────────────────────────────────────────


class ElementLite(BaseModel):
  """Element projection for bundling inside an Information Block envelope.

  Narrower than :class:`LibraryElementResponse` — excludes the heavy fields
  (labels, references, classifications) that library browsing needs but
  block consumers don't. Agents + frontends ask for those on demand via
  the full library GraphQL fields when they need them.
  """

  model_config = ConfigDict(from_attributes=True)

  id: str
  qname: str | None = None
  name: str
  code: str | None = None
  element_type: str = Field(
    ..., description="concept | abstract | axis | member | hypercube"
  )
  is_abstract: bool = False
  is_monetary: bool = True
  balance_type: str | None = None
  period_type: str | None = None
  item_type: str | None = Field(
    default=None,
    description=(
      "Value-domain vocabulary (monetary | ratio | percent | multiple | "
      "days | string | …). None means untyped; fall back to is_monetary."
    ),
  )
  documentation: str | None = Field(
    default=None,
    description=(
      "The element's documentation-role label — the catalog's "
      "authoritative value semantics (e.g. whether a percent driver is "
      "a growth rate or a rate-on-base fraction). None when the "
      "element carries no documentation label."
    ),
  )


class ClassificationLite(BaseModel):
  """Classification projection — one row per `association_classifications`
  junction entry.

  Association-side only: concept_arrangement, member_arrangement,
  named_disclosure. Element-side FASB metamodel traits (asset, current,
  operating, …) live in `TraitLite` via `element_traits`.

  Carries enough for the envelope caller to render / filter by category +
  identifier without a follow-up lookup. The full `public.classifications`
  vocabulary catalog (name / description / metadata) is available via the
  library GraphQL surface when callers need the details.
  """

  model_config = ConfigDict(from_attributes=True)

  id: str = Field(..., description="Classification vocabulary row id.")
  category: str = Field(
    ...,
    description=(
      "One of the 3 association-level categories in the "
      "`public.classifications` CHECK constraint: 'concept_arrangement', "
      "'member_arrangement', or 'named_disclosure'."
    ),
  )
  identifier: str = Field(
    ...,
    description=(
      "Vocabulary identifier within the category — e.g. 'RollUp', "
      "'whole_part', 'AssetsRollUp'."
    ),
  )
  is_primary: bool = Field(
    default=True,
    description=(
      "Whether this is the canonical classification for the "
      "(association|element, category) pair. Non-primary rows capture "
      "alternates / AI suggestions alongside the chosen primary."
    ),
  )
  confidence: float | None = Field(
    default=None,
    description=(
      "AI/adapter-supplied confidence (0.0-1.0). Null for deterministic "
      "library-seeded rows."
    ),
  )
  source: str | None = Field(
    default=None,
    description=(
      "Provenance — 'arcrole_analysis', 'disclosure_mechanics', "
      "'fac-traits', adapter name, etc."
    ),
  )


class ConnectionLite(BaseModel):
  """Connection (= Association) projection.

  "Connection" is the ontology term used on the wire; the storage table is
  `associations` (`models/extensions/association.py`).
  """

  model_config = ConfigDict(from_attributes=True)

  id: str
  from_element_id: str
  to_element_id: str
  association_type: str = Field(
    ...,
    description=(
      "presentation | calculation | mapping | equivalence | "
      "general-special | essence-alias"
    ),
  )
  arcrole: str | None = None
  order_value: float | None = None
  weight: float | None = None
  classifications: list[ClassificationLite] = Field(
    default_factory=list,
    description=(
      "Association-level classifications — concept_arrangement, "
      "member_arrangement, named_disclosure rows from the junction. "
      "Empty for library-seeded associations that haven't been "
      "classified yet."
    ),
  )


class FactLite(BaseModel):
  """Fact projection — just the values the envelope caller cares about."""

  model_config = ConfigDict(from_attributes=True)

  id: str
  element_id: str
  # Denormalized from the related Element row so consumers can render fact
  # rows without an additional join through `elements[]`. Populated by
  # `fact_to_lite` when an element lookup is supplied, null when it is not.
  element_name: str | None = None
  element_qname: str | None = None
  value: float | None = Field(
    default=None, description="Numeric value; null for Nonnumeric (text-block) facts."
  )
  text_value: str | None = Field(
    default=None, description="Text payload for Nonnumeric facts; null for numeric."
  )
  fact_type: str = Field(default="Numeric", description="Numeric | Nonnumeric")
  content_type: str | None = Field(
    default=None, description="MIME type of text_value (e.g. 'text/markdown')."
  )
  period_start: date | None = None
  period_end: date
  period_type: str
  unit: str | None = Field(
    default=None,
    description=(
      "The fact's unit as stored: a currency code (USD), pure, shares, or a "
      "prefixed measure (rsx:Star), optionally divided (USD/shares). Null "
      "for Nonnumeric facts, which carry no unit."
    ),
  )
  fact_scope: str = Field(..., description="historical | in_scope")
  fact_set_id: str | None = None
  provenance: dict | None = Field(
    default=None,
    description=(
      "The fact's own typed `FactProvenance` descriptor (discriminated on "
      "`origin`): a `pivot` names the accounts that foot to it, a `rollup` the "
      "concepts and weights it summed, a `derived` value its computations and "
      "the amounts by part. Null means unknown, never the set's descriptor."
    ),
  )
  frozen_at: datetime | None = Field(
    default=None,
    description=(
      "When the fact's column froze: its period fully closed, so the value is "
      "the record. Null is a live column that follows the books."
    ),
  )


class FactSetLite(BaseModel):
  """FactSet projection — period-specific instantiation of the Structure.

  The envelope carries one `FactSetLite` per block when a FactSet row exists
  for the requested period, and leaves `fact_set` null when none does.
  """

  model_config = ConfigDict(from_attributes=True)

  id: str
  structure_id: str | None = None
  period_start: date | None = None
  period_end: date
  factset_type: str = Field(
    ...,
    description=(
      "'report' | 'schedule' | 'custom' | 'disclosure' | 'metric'. Enum "
      "closure enforced by the `public.fact_sets` CHECK constraint."
    ),
  )
  entity_id: str
  report_id: str | None = Field(
    default=None,
    description=(
      "Back-pointer to the parent row in `reports`. Null when the FactSet "
      "does not belong to a report package."
    ),
  )
  scenario_id: str | None = Field(
    default=None,
    description=(
      "Scenario axis (the forecast engine). NULL = actuals; non-NULL "
      "names the owning forecast block whose parallel universe this "
      "set belongs to."
    ),
  )
  provenance: dict | None = Field(
    default=None,
    description=(
      "Typed `FactProvenance` descriptor (discriminated on `origin`: "
      "pivot | schedule | derived | asserted | document | forecast | filed) "
      "recording how this FactSet was constructed. It describes the set, "
      "not each fact: a `pivot` set's mapped leaves aggregate posted line "
      "items, while its subtotals and derivations are computed from those "
      "leaves. Surfaced as JSON, mirroring how mechanics is exposed. Null "
      "when the FactSet carries no descriptor."
    ),
  )
  created_at: datetime | None = Field(
    default=None,
    description=(
      "When the set was computed. For a close-stamped canonical set "
      "(`report_id` null, type `report`) this is the month as closed on "
      "this date: its facts keep that answer while a live render reads "
      "through the mapping arcs as they stand now."
    ),
  )


class RuleTargetLite(BaseModel):
  """Polymorphic rule target — points at the atom the rule is scoped to."""

  model_config = ConfigDict(from_attributes=True)

  target_kind: str = Field(
    ...,
    description=(
      "Which atom type the rule targets — 'structure' | 'element' | "
      "'association' | 'taxonomy'. Enum closure enforced by the "
      "`public.rules` CHECK constraint."
    ),
  )
  target_ref_id: str = Field(
    ...,
    description=(
      "UUID of the target atom — structure_id, element_id, "
      "association_id, or taxonomy_id depending on `target_kind`."
    ),
  )


class RuleVariableLite(BaseModel):
  """`$Variable` → concept qname binding for a rule expression."""

  model_config = ConfigDict(from_attributes=True)

  variable_name: str = Field(
    ..., description="Local name in the rule expression, e.g. 'Assets'."
  )
  variable_qname: str | None = Field(
    default=None,
    description=(
      "Concept qname the variable resolves to, e.g. 'fac:Assets'. Null for "
      "tenant CoA elements (which key on `code`/`element_id`, not qname) — "
      "in that case the binding is carried by `variable_element_id`."
    ),
  )
  variable_element_id: str | None = Field(
    default=None,
    description=(
      "Element id the variable binds to directly. Set for schedule SumEquals "
      "rules over CoA-debit elements that have no qname; null otherwise."
    ),
  )
  fallback_value: float | None = Field(
    default=None,
    description=(
      "Value the variable takes when no fact binds it, e.g. 0 for the "
      "receivables in a quick ratio. Null means a missing fact leaves the rule "
      "unevaluated."
    ),
  )


class VerificationResultLite(BaseModel):
  """Persisted outcome of one Rule evaluation.

  One row per `public.verification_results` entry the rule engine
  writes. The envelope surfaces them so the block viewer's
  "Verification Results" tab and MCP `list-verification-failures`
  tool can render + aggregate without a second round-trip.
  """

  model_config = ConfigDict(from_attributes=True)

  id: str
  rule_id: str
  structure_id: str | None = None
  fact_set_id: str | None = None
  status: str = Field(
    ...,
    description=(
      "'pass' | 'fail' | 'error' | 'skipped'. Enum closure enforced by "
      "the `public.verification_results` CHECK constraint."
    ),
  )
  message: str | None = None
  period_start: date | None = None
  period_end: date | None = None
  evaluated_at: datetime | None = None


class VerificationCategorySummary(BaseModel):
  """Pass/fail/skip counts for one `rule_category` within a block's
  verification results.

  Drives the per-category accordions in the Verification Results panel.
  `category` is the rule's `rule_category`
  (one of the cm:VerificationRule subclasses), resolved by joining each
  result to its Rule.
  """

  model_config = ConfigDict(from_attributes=True)

  category: str
  total: int = 0
  passed: int = 0
  failed: int = 0
  errored: int = 0
  skipped: int = 0


class VerificationSummary(BaseModel):
  """Server-computed aggregate of a block's `verification_results`.

  Overall counts plus a per-`rule_category` breakdown, so the viewer
  renders the grouped Verification Results panel
  without a client-side results→rules join. Status closure is
  `pass | fail | error | skipped` (the `public.verification_results`
  CHECK); `total` is their sum.
  """

  model_config = ConfigDict(from_attributes=True)

  total: int = 0
  passed: int = 0
  failed: int = 0
  errored: int = 0
  skipped: int = 0
  by_category: list[VerificationCategorySummary] = Field(default_factory=list)


class RuleLite(BaseModel):
  """Rule projection for the Information Block envelope.

  One row per `public.rules` entry scoped to this block. The rule
  engine consumes `rule_expression` + `rule_variables` to evaluate
  against the in-scope fact set; the envelope surfaces the rules so
  the UI can render them as a checklist alongside any persisted
  verification results.
  """

  model_config = ConfigDict(from_attributes=True)

  id: str
  rule_category: str = Field(
    ...,
    description=(
      "One of 8 cm:VerificationRule subclasses — "
      "AutomatedAccountingAndReportingChecks, "
      "FundamentalAccountingConceptRelation, PeerConsistencyRule, "
      "PriorPeriodConsistencyRule, ReportLevelModelStructureRule, "
      "ReportingSystemSpecificRule, ToDoManualTask, "
      "XBRLTechnicalSyntaxRule."
    ),
  )
  rule_pattern: str | None = Field(
    default=None,
    description=(
      "Arithmetic / logical pattern evaluated over fact values. "
      "One of 11 cm:BusinessRulePattern mechanisms — Adjustment, "
      "CoExists, EqualTo, Exists, GreaterThan, "
      "GreaterThanOrEqualToZero, LessThan, RollForward, RollUp, "
      "SumEquals, Variance. Null when the rule is a structural check "
      "(see rule_check_kind)."
    ),
  )
  rule_check_kind: str | None = Field(
    default=None,
    description=(
      "Model-structure check kind evaluated over the association graph. "
      "One of 6 kinds — LeafHasClassification, "
      "LibraryOriginImmutability, NoCycles, NoOrphanArcs, "
      "ParentBeforeChild, UniqueQNameInTaxonomy. Null when the rule is "
      "an arithmetic pattern (see rule_pattern). Exactly one of "
      "rule_pattern / rule_check_kind is non-null per rule."
    ),
  )
  rule_expression: str
  rule_target: RuleTargetLite | None = None
  rule_variables: list[RuleVariableLite] = Field(default_factory=list)
  rule_message: str | None = None
  rule_severity: str = Field(
    default="error",
    description=(
      "Failure severity — 'info' | 'warning' | 'error'. Enum closure "
      "enforced by the `public.rules` CHECK constraint."
    ),
  )
  rule_origin: str = Field(
    default="native",
    description=(
      "Provenance — 'forked' (from an upstream artifact, e.g. an external "
      "XBRL taxonomy) or 'native' (authored in this seed or by a tenant). Enum "
      "closure enforced by the `public.rules` CHECK constraint."
    ),
  )


# ── Artifact Mechanics — discriminated union on `kind` ─────────────────────


class ScheduleMechanics(BaseModel):
  """Closing-entry generator mechanics for `block_type='schedule'`.

  Reads the typed `structures.artifact_mechanics` JSONB column, falling back
  to `structures.metadata_` for Schedule rows that lack it.
  `entry_template` and `schedule_metadata` reuse the wire-level request
  shapes so OpenAPI emits one canonical type per concept.
  """

  kind: Literal["closing_entry_generator"] = "closing_entry_generator"
  entry_template: EntryTemplateRequest = Field(
    ...,
    description=(
      "Debit/credit elements + memo template + auto_reverse flag that "
      "drive fact→entry generation for each in-scope period."
    ),
  )
  schedule_metadata: ScheduleMetadataRequest | None = Field(
    default=None,
    description=(
      "Method (straight_line / declining_balance / units_of_production), "
      "original_amount, residual_value, useful_life_months, optional "
      "asset_element_id for net-book-value cross-reference."
    ),
  )
  periods_with_entries: int = Field(
    default=0,
    description=(
      "Number of in-scope periods that have at least one closing entry "
      "posted. Runtime state derived at envelope-build time from the "
      "Entry table."
    ),
  )
  period_start: date | None = Field(
    default=None, description="The schedule's first period start, as defined."
  )
  period_end: date | None = Field(
    default=None,
    description=(
      "The schedule's last period end, as defined. An early end is "
      "`end_date`; rebuild-schedule regenerates to this and ends at it again."
    ),
  )
  monthly_amount: int | None = Field(
    default=None,
    description=(
      "The straight-line monthly amount in cents. With `period_start`, "
      "`period_end`, `entry_template` and `schedule_metadata` this is the "
      "whole definition: rebuild-schedule takes the same fields back."
    ),
  )
  end_date: date | None = Field(
    default=None, description="Where terminate-schedule ended it, when it did."
  )
  posted_periods: list[str] = Field(
    default_factory=list,
    description=(
      "The months (YYYY-MM) holding a posted or shadowed closing entry of "
      "the schedule, which no edit may rewrite."
    ),
  )
  edit_warning: str | None = Field(
    default=None,
    description=(
      "Set once an entry has posted: what deleting, rebuilding or "
      "recreating the schedule would do to that history, and the path an "
      "edit takes instead."
    ),
  )
  outdated_draft_periods: list[str] = Field(
    default_factory=list,
    description=(
      "The months (YYYY-MM) whose unposted closing entry differs from "
      "`entry_template`: its accounts, entry type, memo or auto-reversal. An "
      "edit to the template does not redraft a month already drafted."
    ),
  )
  draft_warning: str | None = Field(
    default=None,
    description=(
      "Set while `outdated_draft_periods` names a month: what closing it "
      "would post, and how to bring the draft over."
    ),
  )


class MetricMechanics(BaseModel):
  """Derivative mechanics for `block_type='metric'`.

  A metric block composes its facts from one or more source blocks at
  read time — covenant tests, ratios, KPI trend computations. The typed
  arm ships today so the discriminated union covers all three
  construction modes (declarative / compositional / derivative); the
  derivation evaluator that actually computes facts from source-block
  FactSets is not yet implemented.

  `source_block_ids` is the ordered list of Structure ids this metric
  derives from; `derivation_type` names the kind of computation
  (`ratio`, `trailing_twelve_month`, `covenant_test`, …), and
  `expression` carries the agent-authored derivation string that the
  evaluator will consume at envelope build time.
  """

  kind: Literal["metric"] = "metric"
  source_block_ids: list[str] = Field(
    default_factory=list,
    description=(
      "Ordered list of Structure ids this metric sources from. Must be "
      "non-empty at evaluation time; empty lists are accepted so library "
      "scaffolding can register metric templates before source linkage "
      "is wired."
    ),
  )
  derivation_type: str | None = Field(
    default=None,
    description=(
      "Free-form label for the derivation kind — 'ratio', "
      "'trailing_twelve_month', 'covenant_test', etc. The evaluator "
      "dispatches on this tag; the set may be locked with a CHECK "
      "constraint once the derivation catalog stabilizes."
    ),
  )
  expression: str | None = Field(
    default=None,
    description=(
      "Derivation expression in the metric DSL — evaluated at envelope "
      "read time to produce the derivative fact value. Opaque string "
      "today; the metric-side parser / evaluator is not yet implemented."
    ),
  )
  unit: str = Field(
    default="ratio",
    description=(
      "Output unit of the derived value — 'ratio', 'percent', 'USD', "
      "'count', etc. Used by the renderer to format the metric badge."
    ),
  )


class LeverAssertionLite(BaseModel):
  """One lever's persisted assertion inside `ForecastMechanics`.

  The create handler expands the wire-level assertion (uniform `value`
  + per-month overrides) into the explicit `values_by_period` map so
  compute never interpolates — every asserted month is stated. The
  values are duplicated as authored facts in the scenario's lever
  FactSet (rules for mechanics, **facts for values** — the facts are
  what `compute-forecast` binds); this mechanics copy is the
  operator-legible round-trip shape.
  """

  qname: str = Field(..., description="rs-driver lever element qname.")
  element_id: str = Field(..., description="Resolved tenant element id.")
  item_type: str | None = Field(
    default=None,
    description="Format family from the catalog (percent | days | ...).",
  )
  values_by_period: dict[str, float] = Field(
    ...,
    description="Expanded per-month assertions keyed by `YYYY-MM`.",
  )


class LineAssertionLite(BaseModel):
  """One statement line's persisted direct assertion inside
  `ForecastMechanics`.

  The manual-override sibling of :class:`LeverAssertionLite`: a lever
  asserts a *driver* whose rule derives a line; a line assertion pins
  the **line itself** (a calc-DAG leaf) to typed values for the months
  it names — winning over driver rules and carry-forward for exactly
  those months (a displaced rule surfaces in the compute response's
  `skipped` list). Subtotals stay calc-DAG-derived, so a manual line
  still articulates through RollUps, RE, balancing cash, and derived
  CF, and stays verification-gated.

  Same persistence doctrine as levers: values are duplicated as
  authored facts in the scenario's lever FactSet (facts are what
  `compute-forecast` binds); this mechanics copy is the
  operator-legible round-trip shape.
  """

  qname: str = Field(..., description="Asserted statement-leaf qname.")
  element_id: str = Field(..., description="Resolved tenant element id.")
  item_type: str | None = Field(
    default=None,
    description="Format family from the element (monetary | ...).",
  )
  period_type: str = Field(
    default="duration",
    description=(
      "The element's period type — duration assertions pin IS lines; "
      "instant assertions pin BS lines through the roll."
    ),
  )
  values_by_period: dict[str, float] = Field(
    ...,
    description="Expanded per-month assertions keyed by `YYYY-MM`.",
  )


class LineGrowthLite(BaseModel):
  """One statement line's persisted growth trajectory inside
  `ForecastMechanics`.

  The generic per-line form of the revenue growth lever: grows an
  income-statement leaf month-over-month at the asserted rate
  (`line[t] = line[t-1] * (1 + rate[t])`), compounding from the base
  month's value. Months without a rate keep the engine's carry-forward.
  Duration leaves only; disjoint from `line_assertions` and from any
  active catalog rule's target (one owner per line).

  Persistence deviates from levers/assertions deliberately: rates are
  NOT duplicated as facts in the scenario FactSet — a growth rate on a
  monetary statement element would be a unit-lying fact. This mechanics
  copy is the single authored store; `compute-forecast` binds rates
  from here.
  """

  qname: str = Field(..., description="Grown statement-leaf qname.")
  element_id: str = Field(..., description="Resolved tenant element id.")
  item_type: str = Field(
    default="percent",
    description="Always 'percent' — the grid row renders rates, not values.",
  )
  values_by_period: dict[str, float] = Field(
    ...,
    description="Expanded per-month growth rates keyed by `YYYY-MM`.",
  )


class ForecastMechanics(BaseModel):
  """Authored scenario container for `block_type='forecast'`.

  The block IS the scenario: its structure id is the `scenario_id`
  every derived forward FactSet carries (NULL = actuals). The authored
  surface is exactly this — scenario identity, horizon, base period,
  lever assertions; everything downstream is derived by
  `compute-forecast` (levers → driven rs-gaap anchors via the
  rs-driver Derive rules → carry-forward for unmodeled IS lines →
  calc-DAG subtotals), landing in the EXISTING statement/metric block
  types stamped with the scenario. Reads directly from the typed
  `structures.artifact_mechanics` JSONB column.
  """

  kind: Literal["forecast"] = "forecast"
  scenario_kind: Literal["budget", "forecast", "projection"] = Field(
    default="forecast",
    description="Scenario kind — display/filter metadata, not machinery.",
  )
  horizon_months: int = Field(
    ...,
    ge=1,
    le=36,
    description="Forward months projected past the base period.",
  )
  base_period: str = Field(
    ...,
    description=(
      "Origin month (`YYYY-MM`) of the authored horizon window — "
      "resolved at create time (request → fiscal calendar "
      "closed-through → newest actual report month) and stored so "
      "recompute is deterministic. Every lever, line assertion and "
      "growth rate is keyed to a month in `base_period + 1 … "
      "base_period + horizon_months`, so this never moves on its own; "
      "`base_anchor` decides whether the *walk* still seeds here."
    ),
  )
  base_anchor: Literal["seam", "fixed"] = Field(
    default="seam",
    description=(
      "Where the walk takes its opening balances. `seam` (default) "
      "re-anchors on the newest closed month at or after "
      "`base_period`, so a scenario survives a period close without "
      "being rebuilt and its first forward month rolls off real "
      "balances. `fixed` pins the walk to `base_period` — the "
      "deliberate counterfactual (“if we had restarted in July”), "
      "whose balances diverge from actuals on purpose."
    ),
  )
  levers: list[LeverAssertionLite] = Field(
    ...,
    description="Expanded lever assertions (authoring order).",
  )
  line_assertions: list[LineAssertionLite] = Field(
    default_factory=list,
    description=(
      "Direct statement-line assertions (authoring order) — manual "
      "overrides that win over driver rules and carry-forward for the "
      "months they name."
    ),
  )
  line_growth: list[LineGrowthLite] = Field(
    default_factory=list,
    description=(
      "Per-line growth trajectories (authoring order) — each grows an "
      "income-statement leaf month-over-month at the asserted rate, "
      "compounding from the base month."
    ),
  )
  computed_months: int = Field(
    default=0,
    description=(
      "Number of forward months with computed scenario FactSets. "
      "Runtime state filled at envelope-build time — 0 until the first "
      "compute-forecast run."
    ),
  )


class StatementMechanics(BaseModel):
  """Renderer mechanics for the statement family of block types.

  Covers `balance_sheet`, `income_statement`, `cash_flow_statement`,
  and `equity_statement`. All fields are optional so library-seeded
  rows that haven't been enriched yet still validate against an empty
  tagged body. The existing `statement(...)` GraphQL field continues
  to serve rendered output; this mechanics model is the source of truth
  for future renderer configuration.
  """

  kind: Literal["statement_renderer"] = "statement_renderer"
  template_id: str | None = Field(
    default=None,
    description=(
      "Pinned template id — when set, the renderer uses that template's "
      "layout instead of the block's default. The templates table is "
      "not yet implemented; the column is reserved so tenant writes can "
      "stamp it without another migration round-trip when it lands."
    ),
  )
  rollup_root_element_ids: list[str] = Field(
    default_factory=list,
    description=(
      "Element ids that anchor the statement's roll-up roots (e.g. the "
      "Assets and LiabilitiesAndEquity totals on a Balance Sheet). "
      "Empty on library-seeded rows until tenant adoption."
    ),
  )
  period_comparisons: int = Field(
    default=1,
    ge=1,
    le=4,
    description=(
      "Number of period columns to render in comparative mode: 1 = "
      "single-period, 2 = prior-period comparison, 3-4 = multi-year "
      "trailing view. Defaults to single-period; overridden by the "
      "template when one is attached."
    ),
  )


class ReconciliationMechanics(BaseModel):
  """Mechanics for `block_type='reconciliation'`: what is compared, against
  what, and how much the close cares.

  A `ledger`-scope reconciliation checks the whole ledger against one
  source (the synced accounting system's own trial balance). An
  `account`-scope one ties a single account to an independent balance.
  """

  kind: Literal["reconciliation"] = "reconciliation"
  scope: Literal["ledger", "account"] = Field(
    ..., description="Whether the block covers the whole ledger or one account."
  )
  method: ReconciliationMethod = Field(
    ..., description="Where the independent side comes from."
  )
  element_id: str | None = Field(
    default=None, description="The account reconciled; null for a ledger-scope block."
  )
  required_for_close: bool = Field(
    default=True,
    description="Whether the period's close waits on this reconciliation.",
  )
  materiality: float = Field(
    default=0.0,
    ge=0,
    allow_inf_nan=False,
    description=(
      "A difference up to this amount still counts as reconciled. Zero means "
      "the two sides must agree to the cent."
    ),
  )
  review_required: bool = Field(
    default=False,
    description=(
      "Whether the close waits for a sign-off as well, not just for the two "
      "sides to reconcile."
    ),
  )
  separate_reviewer: bool = Field(
    default=False,
    description=(
      "Whether the person who signs off must be someone other than the "
      "person who ran the comparison."
    ),
  )
  statement_cycle: StatementCycle | None = Field(
    default=None,
    description=(
      "`statement` blocks only: how often the account's statement is "
      "issued; unset is monthly. A period is covered by the latest "
      "statement ending within the cycle that ends with it."
    ),
  )


# New block-type mechanics models add a `kind` literal and extend this
# union. Pydantic dispatches on `kind` via the discriminator tag.
ArtifactMechanics = Annotated[
  ScheduleMechanics
  | StatementMechanics
  | MetricMechanics
  | ForecastMechanics
  | ReconciliationMechanics,
  Field(discriminator="kind"),
]


# ── Information Model + Artifact envelope components ──────────────────────


class InformationModelResponse(BaseModel):
  """The block's intrinsic shape — concept + member arrangement patterns."""

  concept_arrangement: str | None = Field(
    default=None,
    description=(
      "A Concept Arrangement Pattern: set | roll_up | roll_forward | "
      "roll_forward_info | adjustment | variance | arithmetic | text_block, "
      "a text-block or detail level (level1_textblock … level4_detail, "
      "table_equivalent_textblock), or grid | compound_fact. Null for "
      "block types where the concept arrangement is implicit in their "
      "mechanics."
    ),
  )
  member_arrangement: str | None = Field(
    default=None,
    description=(
      "is_a | whole_part | nested_whole_part | "
      "two_dimension_aggregation | complex_aggregating_whole_part, "
      "or null if non-hypercube."
    ),
  )


class ArtifactResponse(BaseModel):
  """The block's producible-artifact envelope — topic, template, mechanics."""

  topic: str | None = Field(
    default=None,
    description="Structure.description — the block's human-readable topic.",
  )
  renderer_note: str | None = Field(
    default=None, description="e.g. 'in thousands', 'except per share'."
  )
  template: dict[str, Any] | None = Field(
    default=None,
    description=(
      "Reusable layout (ordering, subtotals, styling) when attached. "
      "First-class templates are not yet implemented; this field is "
      "always null on currently-shipped block types."
    ),
  )
  mechanics: ArtifactMechanics


# ── View projections ───────────────────────────────────────────────────────


class RenderingRowLite(BaseModel):
  """One row of a server-side rendered statement.

  Drawn from :class:`FactRow` in
  :mod:`robosystems.operations.roboledger.reports.fact_grid`, restated at the
  API boundary so envelope consumers don't depend on that module. It does not
  carry FactRow's `is_abstract`, `position` or `period_role` (the start/end
  role that tells a roll-forward's two balance rows apart).
  `values` holds one entry per period column in :class:`RenderingLite.periods`.
  """

  model_config = ConfigDict(from_attributes=True)

  element_id: str
  element_qname: str | None = None
  element_name: str
  classification: str | None = Field(
    default=None,
    description=(
      "FASB elementsOfFinancialStatements trait identifier — 'asset', "
      "'liability', 'equity', 'revenue', 'expense'. Surfaced so the "
      "viewer can color-code or group rows without a follow-up trait "
      "lookup."
    ),
  )
  balance_type: str | None = None
  item_type: str | None = Field(
    default=None,
    description=(
      "Value-domain format family from the element (monetary | ratio | "
      "percent | multiple | days | …). Drives per-row value formatting; "
      "None falls back to is_monetary on the element."
    ),
  )
  values: list[float | None] = Field(default_factory=list)
  text_value: str | None = Field(
    default=None,
    description=(
      "Narrative payload for text-block disclosure rows (markdown); "
      "numeric rows carry values instead."
    ),
  )
  is_subtotal: bool = False
  depth: int = 0


class RenderingPeriodLite(BaseModel):
  """One period column in a rendered statement."""

  model_config = ConfigDict(from_attributes=True)

  start: date
  end: date
  label: str | None = None
  forecast: bool | None = Field(
    default=None,
    description=(
      "True when this column comes from a forecast scenario's FactSet "
      "— the machine-readable seam marker (labels also carry a "
      "'(forecast)' suffix, but consumers should key styling off this "
      "flag, not label parsing). None/absent = an actuals column."
    ),
  )
  presentation: str | None = Field(
    default=None,
    description=(
      "'as_closed' when the column's figures are the ones its month's close "
      "stamped, kept as the month closed; a live read of the books "
      "(live-financial-statement) can differ from them once a mapping is "
      "reclassified after the close. None for a report's own snapshot or a "
      "forecast column."
    ),
  )
  stamped_at: datetime | None = Field(
    default=None, description="When the close stamped the column; set with 'as_closed'."
  )


class ValidationLite(BaseModel):
  """Outcome of guard-rail validation on a rendered statement.

  Distinct from :class:`VerificationResultLite` (which surfaces the
  rule-engine outcomes from `public.verification_results`). This lite
  type carries the synchronous guard-rail checks computed at
  envelope-build time — accounting equation, totals foot, etc.
  """

  model_config = ConfigDict(from_attributes=True)

  passed: bool = True
  # `passed` | `failed` | `inconclusive` (no rules for the block type —
  # nothing was checked, and `passed` is False rather than vacuously True).
  status: str = "passed"
  checks: list[str] = Field(default_factory=list)
  failures: list[str] = Field(default_factory=list)
  warnings: list[str] = Field(default_factory=list)


class RenderingLite(BaseModel):
  """Pre-computed rendering projection of an Information Block.

  Computed server-side at envelope-build time for blocks where rendering
  is deterministic (the statement family today; future block types add
  their own rendering builders). The frontend's `BlockView`
  `Rendering` projection consumes this directly — no client-side
  rollup, depth computation, or calculation walk needed.
  """

  model_config = ConfigDict(from_attributes=True)

  rows: list[RenderingRowLite] = Field(default_factory=list)
  periods: list[RenderingPeriodLite] = Field(default_factory=list)
  validation: ValidationLite | None = None
  unmapped_count: int = 0


class ChartSeriesLite(BaseModel):
  """One plottable series in a chart panel.

  Carries structure and identity only — the values live in the sibling
  `rendering.rows` (join on `element_id`), so the chart arm never
  duplicates the value matrix. `key` is the stable series identity for
  client state (colors, toggles); today it equals `element_id`, and
  future axes (the forecast scenario) arrive as new fields on this
  model, never a new arm shape.
  """

  model_config = ConfigDict(from_attributes=True)

  key: str = Field(..., description="Stable series id — element_id today.")
  element_id: str
  label: str = Field(..., description="Display name for legends.")


class ChartPanelLite(BaseModel):
  """One chart panel — series sharing a y-axis format family.

  Mixed-unit catalogs are unplottable on one axis, so the server groups
  rows into panels by `item_type` family (NULL falls back to
  `is_monetary`). The x-axis is always `rendering.periods`.
  """

  model_config = ConfigDict(from_attributes=True)

  label: str | None = Field(
    default=None, description="Panel heading — e.g. 'Monetary', 'Ratios'."
  )
  item_type: str | None = Field(
    default=None,
    description=(
      "Format family shared by the panel's series (monetary | ratio | "
      "percent | multiple | days); None for the untyped fallback panel."
    ),
  )
  kind: str = Field(default="line", description="Per-panel mark — 'line' or 'bar'.")
  series: list[ChartSeriesLite] = Field(default_factory=list)


class ChartLite(BaseModel):
  """Server-shaped chart projection — panel/series CONFIG, never values.

  The second real server-computed View arm (after `rendering`). Values
  come from `rendering.rows` joined by `element_id`; the x-axis is
  `rendering.periods`. Renderers (report-components) turn one panel
  into one chart.
  """

  model_config = ConfigDict(from_attributes=True)

  panels: list[ChartPanelLite] = Field(default_factory=list)


class ViewProjections(BaseModel):
  """The server-computed View projections of an Information Block,
  surfaced at the envelope boundary.

  Two are computed at envelope-build time when their source data is
  available: `rendering` (the rendered rows and periods) for the
  statement family, disclosures, metrics, forecasts and reconciliations,
  and `chart` (panel/series config over the rendering's rows and
  periods) for metric blocks. The other views a client shows are
  derived from the envelope itself — a fact table from
  `InformationBlockEnvelope.facts`, rule outcomes from its rules and
  verification results.
  """

  model_config = ConfigDict(from_attributes=True)

  rendering: RenderingLite | None = None
  chart: ChartLite | None = None


# ── Envelope root ──────────────────────────────────────────────────────────


class InformationBlockSummary(BaseModel):
  """One row of a block list: the envelope's identity with counts in place
  of its atoms. Read in one query, so a graph's whole catalogue lists in the
  time one envelope builds."""

  id: str = Field(..., description="The block's structure id.")
  block_type: str = Field(..., description="Discriminator — 'schedule', …")
  name: str = Field(
    ...,
    description=(
      "The block's own name — the instance ('FY27 Operating Budget'), where "
      "`display_name` is its type's label ('Forecast')."
    ),
  )
  display_name: str = Field(
    ..., description="Registry-sourced display label (e.g., 'Schedule')."
  )
  category: str = Field(
    ..., description="Registry-sourced sidebar grouping ('Close', 'Reporting', …)."
  )
  taxonomy_id: str | None = Field(
    default=None, description="Source taxonomy the Structure was seeded from."
  )
  taxonomy_name: str | None = Field(
    default=None, description="Display name of the source taxonomy."
  )
  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity whose books the block reads: its owner for a schedule, "
      "reconciliation or forecast; the entity asked for, else the group "
      "parent, on a block shared by the group. Null on the library."
    ),
  )
  fact_count: int = Field(
    default=0,
    description=(
      "Facts in the block's scope for that entity, every set — what its "
      "envelope carries. Zero on a library-seeded structure variant and on "
      "a schedule that has run off into history, which a picker leaves out."
    ),
  )
  connection_count: int = Field(
    default=0, description="Arcs the block's structure carries."
  )


class InformationBlockEnvelope(BaseModel):
  """The Information Block exchange format.

  One envelope per block instance. Carries the block's identity + type,
  Information-Model attributes, the Artifact branch (mechanics +
  topic/template), and bundled atoms (elements, connections, facts).
  Rules / dimensions / FactSet / verification_results are present-but-
  empty for blocks where the upstream content (rule engine, FactSet
  expand, dimension catalog) has not yet been implemented.
  """

  id: str
  block_type: str = Field(..., description="Discriminator — 'schedule', …")
  name: str
  display_name: str = Field(
    ..., description="Registry-sourced display label (e.g., 'Schedule')."
  )
  category: str = Field(
    ..., description="Registry-sourced sidebar grouping ('Close', 'Reporting', …)."
  )

  taxonomy_id: str | None = Field(
    default=None,
    description=(
      "Source taxonomy the Structure was seeded from. Always present for "
      "currently-registered block types (the Structure → Taxonomy FK is "
      "non-null); declared optional to keep the shape forward-compatible "
      "with future synthetic blocks that don't originate from a taxonomy."
    ),
  )
  taxonomy_name: str | None = Field(
    default=None, description="Display name of the source taxonomy."
  )

  disclosure_id: str | None = Field(
    default=None,
    description=(
      "Qname of the named Disclosure this block corresponds to "
      "(e.g., 'disclosures:BalanceSheet'), when an inbound "
      "reportedDisclosure-requiresDisclosure arc identifies one. "
      "Null for tenant-authored blocks without a Disclosure mapping."
    ),
  )

  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity whose books the envelope reads. A schedule, "
      "reconciliation or forecast is one entity's own and always reads its "
      "owner's; a block shared by the group (statements, metrics) reads "
      "the entity asked for, else the group parent. Null on the library "
      "and on a graph with no entity yet."
    ),
  )

  information_model: InformationModelResponse
  artifact: ArtifactResponse

  elements: list[ElementLite] = Field(default_factory=list)
  connections: list[ConnectionLite] = Field(default_factory=list)
  facts: list[FactLite] = Field(default_factory=list)
  rules: list[RuleLite] = Field(default_factory=list)

  # Reserved for later phases — declared so the envelope shape is stable.
  dimensions: list[dict[str, Any]] = Field(default_factory=list)
  fact_set: FactSetLite | None = Field(
    default=None,
    description=(
      "The period-specific FactSet this envelope instantiates. Null "
      "when the underlying block has no FactSet row yet — typically "
      "library-seeded statement Structures with no tenant-generated "
      "facts, or Schedule rows written before the create-side FactSet "
      "stamping was added."
    ),
  )
  verification_results: list[VerificationResultLite] = Field(default_factory=list)
  verification_summary: VerificationSummary | None = Field(
    default=None,
    description=(
      "Server-computed aggregate over `verification_results` — overall "
      "pass/fail/error/skip counts plus a per-rule_category breakdown for "
      "the grouped Verification Results panel. Null when the block has no "
      "verification results."
    ),
  )

  view: ViewProjections = Field(
    default_factory=ViewProjections,
    description=(
      "Server-computed view projections (the six `type-of` View "
      "projections). `view.rendering` carries pre-computed rows + periods + "
      "validation for blocks where rendering is deterministic (the "
      "statement family today). Projections without backend support yet "
      "are empty — see :class:`ViewProjections`."
    ),
  )


# ── Request models ─────────────────────────────────────────────────────────


class PreviewScheduleResponse(BaseModel):
  """A generated schedule nobody kept: its envelope as create would leave
  it, period by period."""

  envelope: InformationBlockEnvelope = Field(
    ...,
    description=(
      "The schedule's Information Block envelope as create would leave it. "
      "Its ids are provisional: nothing was written."
    ),
  )
  roll_forward: list[ScheduleRollForwardRow] = Field(default_factory=list)
  warnings: list[str] = Field(
    default_factory=list,
    description=(
      "Things create would go ahead with that deserve a look: an active "
      "schedule already posting to the same accounts over the same months."
    ),
  )
  replaces: ScheduleReplacementSummary | None = Field(
    default=None,
    description="With `replaces_structure_id`: the schedule being replaced.",
  )


class _CreateScheduleArm(BaseModel):
  """Create-information-block body for `block_type="schedule"`.

  Carries a typed schedule payload — full schedule shape is exposed
  inline in the OpenAPI schema so SDK callers see every required field.
  """

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "block_type": "schedule",
          "payload": {
            "name": "Office Building Depreciation",
            "element_ids": [
              "<depreciation_expense_element_id>",
              "<accumulated_depreciation_element_id>",
            ],
            "period_start": "2026-01-01",
            "period_end": "2030-12-31",
            "monthly_amount": 83333,
            "entry_template": {
              "debit_element_id": "<depreciation_expense_element_id>",
              "credit_element_id": "<accumulated_depreciation_element_id>",
              "entry_type": "adjusting",
            },
          },
        }
      ]
    }
  )

  block_type: Literal["schedule"] = Field(
    ...,
    description="Discriminator value selecting this arm.",
  )
  payload: CreateScheduleRequest = Field(
    ...,
    description="Schedule creation payload.",
  )


# Block types whose construction handler still raises 501 — surfaced in
# the union so the OpenAPI schema is honest about which discriminator
# values the registry accepts. To promote a value to its own typed arm:
# (1) add a `_Create<Block>Arm` modeled on `_CreateScheduleArm`,
# (2) drop the value from `_LEGACY_BLOCK_TYPES`,
# (3) add the new arm to `_CreateInformationBlockArms`.
# The `test_create_arm_union_covers_registry` drift test enforces that
# every registry entry remains covered.
_LEGACY_BLOCK_TYPES = Literal[
  "balance_sheet",
  "income_statement",
  "cash_flow_statement",
  "equity_statement",
  "comprehensive_income",
  "regulatory_disclosure",
  "metric",
  "reconciliation",
]


class _CreateLegacyArm(BaseModel):
  """Create-information-block body for block types constructed through
  another operation.

  Statement-family blocks (balance_sheet, income_statement,
  cash_flow_statement, equity_statement, comprehensive_income) are
  constructed via `create-report`, not this endpoint. Disclosure
  structures (regulatory_disclosure) are vocabulary, authored via
  `create-taxonomy-block`; their facts land when `create-report`
  picks them. Metric structures are authored via
  `create-taxonomy-block` and their facts written by `compute-metrics`
  or `assert-metrics`. Reconciliation blocks are created by
  `refresh-reconciliations`. Calling this endpoint with one of these
  block types returns HTTP 501 with a hint pointing to the correct
  construction path.
  """

  block_type: _LEGACY_BLOCK_TYPES = Field(
    ...,
    description=(
      "Statement-family, disclosure, metric or reconciliation block "
      "type. The endpoint returns 501 for these values with a hint "
      "naming the operation that constructs each."
    ),
  )
  payload: dict[str, Any] = Field(
    default_factory=dict,
    description=(
      "Untyped payload — typed-arm validation is skipped because the "
      "dispatch handler raises 501 before the payload is consumed."
    ),
  )


class _CreateForecastArm(BaseModel):
  """Create-information-block body for `block_type="forecast"`.

  Carries a typed forecast payload — the authored scenario container:
  scenario identity, horizon, base period, lever assertions on
  `rs-driver:*` catalog elements. Run `compute-forecast` after
  creating to derive the forward months.
  """

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "block_type": "forecast",
          "payload": {
            "name": "FY26 Operating Budget",
            "scenario_kind": "budget",
            "horizon_months": 12,
            "levers": [
              {"qname": "rs-driver:RevenueGrowthRate", "value": 0.03},
              {"qname": "rs-driver:CostOfRevenueRate", "value": 0.62},
              {"qname": "rs-driver:DaysSalesOutstanding", "value": 45},
              {"qname": "rs-driver:DaysPayableOutstanding", "value": 30},
            ],
          },
        }
      ]
    }
  )

  block_type: Literal["forecast"] = Field(
    ...,
    description="Discriminator value selecting this arm.",
  )
  payload: CreateForecastRequest = Field(
    ...,
    description="Forecast creation payload.",
  )


_CreateInformationBlockArms = Annotated[
  _CreateScheduleArm | _CreateForecastArm | _CreateLegacyArm,
  Discriminator("block_type"),
]


class CreateInformationBlockRequest(RootModel[_CreateInformationBlockArms]):
  """Create an Information Block. The body is a discriminated union on
  `block_type`: pick the arm matching the block type you want to
  create. The schedule and forecast arms carry fully typed payloads;
  the remaining arms accept an untyped payload and return HTTP 501
  with a hint naming the operation that constructs them (statements
  via `create-report`, disclosure and metric structures via
  `create-taxonomy-block`)."""

  @property
  def block_type(self) -> str:
    """Discriminator value of the resolved arm."""
    return self.root.block_type

  @property
  def payload(
    self,
  ) -> CreateScheduleRequest | CreateForecastRequest | dict[str, Any]:
    """Payload of the resolved arm. Typed for the schedule and forecast
    arms; a raw dict for the legacy arms (the dispatch
    handler validates it at runtime against the registry entry's
    request model)."""
    return self.root.payload


class _UpdateScheduleArm(BaseModel):
  """Update-information-block body for `block_type="schedule"`.

  Carries a typed schedule update payload — full editable shape is
  exposed inline.
  """

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "block_type": "schedule",
          "payload": {
            "structure_id": "struct_depr_office_2026",
            "name": "Office Building Depreciation (Renamed)",
          },
        }
      ]
    }
  )

  block_type: Literal["schedule"] = Field(
    ...,
    description="Discriminator value selecting this arm.",
  )
  payload: UpdateScheduleRequest = Field(
    ...,
    description="Schedule update payload.",
  )


class _UpdateLegacyArm(BaseModel):
  """Update-information-block body for block types updated through
  another operation.

  Statement-family blocks are library-seeded and immutable. Disclosure
  and metric structures change through the taxonomy-block operations;
  a reconciliation's policy through `set-reconciliation-policy`.
  Calling this endpoint with one of these block types returns HTTP 501.
  """

  block_type: _LEGACY_BLOCK_TYPES = Field(
    ...,
    description=(
      "Statement-family, disclosure, metric or reconciliation block "
      "type. Updates return 501 — statement Structures are "
      "library-seeded; the others change through their own operations, "
      "named in the 501's hint."
    ),
  )
  payload: dict[str, Any] = Field(
    default_factory=dict,
    description=(
      "Untyped payload — typed-arm validation is skipped because the "
      "dispatch handler raises 501 before the payload is consumed."
    ),
  )


class _UpdateForecastArm(BaseModel):
  """Update-information-block body for `block_type="forecast"`.

  Mutable: name, scenario_kind, horizon_months, base_period, levers
  (full replace). Updating does not recompute — run `compute-forecast`
  to refresh the scenario's derived months.
  """

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "block_type": "forecast",
          "payload": {
            "structure_id": "struct_fy26_budget",
            "levers": [
              {"qname": "rs-driver:RevenueGrowthRate", "value": 0.04},
              {"qname": "rs-driver:CostOfRevenueRate", "value": 0.62},
              {"qname": "rs-driver:DaysSalesOutstanding", "value": 45},
              {"qname": "rs-driver:DaysPayableOutstanding", "value": 30},
            ],
          },
        }
      ]
    }
  )

  block_type: Literal["forecast"] = Field(
    ...,
    description="Discriminator value selecting this arm.",
  )
  payload: UpdateForecastRequest = Field(
    ...,
    description=(
      "Forecast update payload. Updating does NOT recompute — lever, "
      "horizon, or base-period changes leave the scenario's computed "
      "months stale until the next `compute-forecast` run."
    ),
  )


_UpdateInformationBlockArms = Annotated[
  _UpdateScheduleArm | _UpdateForecastArm | _UpdateLegacyArm,
  Discriminator("block_type"),
]


class UpdateInformationBlockRequest(RootModel[_UpdateInformationBlockArms]):
  """Update an Information Block. The body is a discriminated union on
  `block_type` mirroring `CreateInformationBlockRequest`. The schedule
  and forecast arms carry fully typed update payloads; the remaining
  arms return HTTP 501 (statements are library-seeded; the others
  change through their own operations)."""

  @property
  def block_type(self) -> str:
    return self.root.block_type

  @property
  def payload(
    self,
  ) -> UpdateScheduleRequest | UpdateForecastRequest | dict[str, Any]:
    return self.root.payload


class _DeleteScheduleArm(BaseModel):
  """Delete-information-block body for `block_type="schedule"`.

  Carries a typed schedule delete payload — just the `structure_id`.
  """

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "block_type": "schedule",
          "payload": {"structure_id": "struct_depr_office_2026"},
        }
      ]
    }
  )

  block_type: Literal["schedule"] = Field(
    ...,
    description="Discriminator value selecting this arm.",
  )
  payload: DeleteScheduleRequest = Field(
    ...,
    description="Schedule delete payload.",
  )


class _DeleteLegacyArm(BaseModel):
  """Delete-information-block body for block types that don't yet have
  a typed delete path at the API boundary.

  Statement-family blocks cannot be deleted per tenant (the underlying
  Report should be archived via the report APIs instead). Disclosure
  and metric structures are removed through the taxonomy-block
  operations; a reconciliation stops holding the close through
  `set-reconciliation-policy`. Calls return HTTP 501.
  """

  block_type: _LEGACY_BLOCK_TYPES = Field(
    ...,
    description=(
      "Statement-family, disclosure, metric or reconciliation block "
      "type. Deletion returns 501 — statements are library-seeded "
      "(archive the underlying Report instead); the others are managed "
      "through their own operations, named in the 501's hint."
    ),
  )
  payload: dict[str, Any] = Field(
    default_factory=dict,
    description=(
      "Untyped payload — typed-arm validation is skipped because the "
      "dispatch handler raises 501 before the payload is consumed."
    ),
  )


class _DeleteForecastArm(BaseModel):
  """Delete-information-block body for `block_type="forecast"`.

  Removes the scenario's entire parallel universe — the lever FactSet
  and every computed scenario FactSet. Actuals are never touched.
  """

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "block_type": "forecast",
          "payload": {"structure_id": "struct_fy26_budget"},
        }
      ]
    }
  )

  block_type: Literal["forecast"] = Field(
    ...,
    description="Discriminator value selecting this arm.",
  )
  payload: DeleteForecastRequest = Field(
    ...,
    description="Forecast delete payload.",
  )


_DeleteInformationBlockArms = Annotated[
  _DeleteScheduleArm | _DeleteForecastArm | _DeleteLegacyArm,
  Discriminator("block_type"),
]


class DeleteInformationBlockRequest(RootModel[_DeleteInformationBlockArms]):
  """Delete an Information Block. The body is a discriminated union on
  `block_type` mirroring `CreateInformationBlockRequest`. The schedule
  and forecast arms carry fully typed delete payloads; the remaining
  arms return HTTP 501."""

  @property
  def block_type(self) -> str:
    return self.root.block_type

  @property
  def payload(
    self,
  ) -> DeleteScheduleRequest | DeleteForecastRequest | dict[str, Any]:
    return self.root.payload


class DeleteInformationBlockResponse(BaseModel):
  """Response for `delete-information-block`.

  The envelope is gone once the block is deleted, so the response is a
  thin confirmation instead — structure_id + block_type + name for
  caller bookkeeping.
  """

  deleted: Literal[True] = True
  structure_id: str
  block_type: str
  name: str


class EvaluateRulesRequest(BaseModel):
  """Request body for the `evaluate-rules` operation.

  Runs every rule scoped to `structure_id` (plus element/association-
  scoped rules for the structure's atoms), binds `$Variable` references
  to facts via qname lookup, and writes one
  :class:`VerificationResult` row per rule.

  Optional `period_start` / `period_end` narrow the fact-binding
  window; without them the engine uses the most recent `in_scope` fact
  for each element regardless of period.
  """

  structure_id: str = Field(
    ...,
    description=(
      "Structure to evaluate rules for. Resolves all rules scoped to "
      "this structure plus rules attached to its elements and "
      "associations."
    ),
  )
  fact_set_id: str | None = Field(
    default=None,
    description=(
      "Optional FactSet id to stamp on each VerificationResult row. "
      "Allows results to be scoped to a specific period run once write "
      "paths populate the FactSet table on every run."
    ),
  )
  period_start: date | None = Field(
    default=None,
    description="Lower bound on the fact period window (inclusive).",
  )
  period_end: date | None = Field(
    default=None,
    description="Upper bound on the fact period window (inclusive).",
  )
  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity whose facts bind, when no `fact_set_id` pins them; "
      "default the group parent. On a group, each entity's statements "
      "share the structure."
    ),
  )

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {"structure_id": "str_balance_sheet"},
        {
          "structure_id": "str_income_statement",
          "period_start": "2026-01-01",
          "period_end": "2026-03-31",
        },
        {
          "structure_id": "str_balance_sheet",
          "fact_set_id": "fs_01HVF8T0M2YTAY3BBNRH0V0",
          "period_start": "2026-01-01",
          "period_end": "2026-03-31",
        },
      ]
    }
  )


class EvaluateRulesResponse(BaseModel):
  """Response for the `evaluate-rules` operation.

  `results` is the full list of :class:`VerificationResultLite` rows
  written by this evaluation run. `summary` gives counts keyed by
  status for quick display without iterating the list.
  """

  structure_id: str
  results: list[VerificationResultLite]
  summary: dict[str, int] = Field(
    default_factory=dict,
    description=(
      "Status counts keyed by outcome string: "
      "`{'pass': N, 'fail': N, 'error': N, 'skipped': N}`."
    ),
  )


class ComputedMetricLite(BaseModel):
  """One metric computed by a `compute-metrics` run."""

  rule_id: str = Field(..., description="Derive rule that produced the value.")
  element_id: str = Field(..., description="Metric element the fact was written for.")
  element_qname: str | None = Field(
    default=None, description="Metric element qname (e.g. rs-metric:CurrentRatio)."
  )
  name: str = Field(..., description="Metric display name.")
  value: float = Field(..., description="Computed value.")
  unit: str = Field(
    ...,
    description=(
      "Fact unit, derived from the operands' units: USD over USD is pure, "
      "USD times pure is USD, USD over shares is USD/shares."
    ),
  )
  period_type: str = Field(..., description="'instant' or 'duration'.")
  item_type: str | None = Field(
    default=None,
    description=(
      "Format family from the metric element (monetary | ratio | percent "
      "| multiple | days). None means untyped; fall back to unit."
    ),
  )


class SkippedMetricLite(BaseModel):
  """One metric a `compute-metrics` run could not compute.

  Soft-fail by design: a missing operand fact (e.g. InterestExpense for a
  debt-free entity) or an undefined ratio (division by zero) skips the
  metric with a reason — it never errors the run.
  """

  rule_id: str = Field(..., description="Derive rule that was skipped.")
  element_qname: str | None = Field(
    default=None, description="Metric element qname the rule targets."
  )
  reason: str = Field(..., description="Why the metric was skipped.")
  missing: list[str] = Field(
    default_factory=list,
    description="Operand qnames with no bound fact at the period, when applicable.",
  )


class ComputeMetricsRequest(BaseModel):
  """Request body for the `compute-metrics` operation.

  Resolves the `Derive` rules scoped to the metric block, binds each
  rule's operands to the entity's most recent persisted report facts at
  `period_end`, evaluates, and upserts the period's standing
  `factset_type='metric'` FactSet (re-running a period replaces its
  facts). One standing FactSet per (structure, entity, period_end) — the
  accumulating time series.
  """

  structure_id: str = Field(
    ...,
    description="Metric block structure (block_type='metric') to compute.",
  )
  period_end: date = Field(
    ...,
    description=(
      "Period end to compute at. Operands bind to report facts whose "
      "period_end matches exactly (instant balances as of this date; "
      "durations ending on it)."
    ),
  )
  period_start: date | None = Field(
    default=None,
    description=(
      "Optional lower bound for duration-operand binding and the "
      "standing FactSet's period_start."
    ),
  )
  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity whose metrics to compute, by id. Omit for the group parent."
    ),
  )
  scenario_id: str | None = Field(
    default=None,
    description=(
      "Compute on a scenario slice: operands bind that scenario's facts "
      "(actuals as the fallback across the seam) and the standing metric "
      "set is stamped with the scenario. None (the default) computes "
      "actuals only. Pass a forecast block's structure id after "
      "compute-forecast to extend the metric series into its forward "
      "months."
    ),
  )

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {"structure_id": "str_key_financial_metrics", "period_end": "2026-03-31"},
        {
          "structure_id": "str_key_financial_metrics",
          "period_end": "2026-03-31",
          "period_start": "2025-04-01",
        },
      ]
    }
  )


class ComputeMetricsResponse(BaseModel):
  """Response for the `compute-metrics` operation."""

  structure_id: str
  entity_id: str
  period_end: date
  fact_set_id: str | None = Field(
    default=None,
    description=(
      "Standing metric FactSet for the period — None when every metric "
      "was skipped and no prior set existed."
    ),
  )
  computed: list[ComputedMetricLite] = Field(default_factory=list)
  skipped: list[SkippedMetricLite] = Field(default_factory=list)


class MetricObservation(BaseModel):
  """One externally-observed value in an `assert-metrics` request."""

  qname: str = Field(
    ...,
    min_length=1,
    description=(
      "Metric element qname (e.g. rsx:GithubStars). Must resolve to a "
      "concept on the structure's presentation catalog."
    ),
  )
  value: float = Field(..., description="Observed value.")
  unit: str | None = Field(
    default=None,
    description=(
      "The observation's unit of measure. Omit it for the default the "
      "concept's item type implies (USD for monetary, pure otherwise). The "
      "item type bounds what is accepted: a monetary concept takes an ISO "
      "4217 code (EUR), shares takes xbrli:shares, a ratio, percent or "
      "multiple takes xbrli:pure, and a count (integer or decimal) takes "
      "xbrli:pure, a measure under your own extension prefix (rsx:Star), a "
      "Unit Type Registry measure, or one measure divided by another "
      "(USD/rsx:Signup)."
    ),
    examples=["rsx:Star"],
  )


class AssertedMetricLite(BaseModel):
  """One metric written by an `assert-metrics` run."""

  element_id: str = Field(..., description="Metric element the fact was written for.")
  element_qname: str = Field(..., description="Metric element qname.")
  name: str = Field(..., description="Metric display name.")
  value: float = Field(..., description="Asserted value.")
  unit: str = Field(
    ...,
    description=(
      "Fact unit as stored: the observation's own, or the default its "
      "concept's item type implies."
    ),
  )
  period_type: str = Field(..., description="'instant' or 'duration'.")
  item_type: str | None = Field(
    default=None,
    description=(
      "Format family from the metric element (monetary | ratio | percent "
      "| multiple | days). None means untyped; fall back to unit."
    ),
  )


class AssertMetricsRequest(BaseModel):
  """Request body for the `assert-metrics` operation.

  The observation sibling of `compute-metrics`: writes externally-
  observed values (usage counts, marketing numbers, hand-carried
  figures) into the period's standing `factset_type='metric'` FactSet
  with `AssertedProvenance`. Re-asserting a period replaces its facts
  — one standing FactSet per (structure, entity, period_end), the
  accumulating time series.

  Structures carrying `Derive` rules are compute-owned
  (`compute-metrics`) and rejected — asserted and derived metric
  series keep disjoint structures. Asserted series are actuals; there
  is no scenario axis.
  """

  structure_id: str = Field(
    ...,
    description="Metric block structure (block_type='metric') to assert into.",
  )
  period_end: date = Field(
    ...,
    description=(
      "Period end the observations are for — instant concepts (a follower "
      "count at month end) land as of this date; duration concepts (monthly "
      "downloads) end on it."
    ),
  )
  period_start: date | None = Field(
    default=None,
    description=(
      "Window start for duration concepts and the standing FactSet's "
      "period_start. Instant concepts ignore it."
    ),
  )
  entity_id: str | None = Field(
    default=None,
    description=(
      "The entity the asserted values belong to, by id. Omit for the group parent."
    ),
  )
  source_system: str = Field(
    ...,
    min_length=1,
    description=(
      "Identifier of the asserting system (e.g. 'content-machine') — "
      "recorded as the AssertedProvenance source_system."
    ),
  )
  basis_note: str | None = Field(
    default=None,
    description="Free-text basis / source reference for the observations.",
  )
  observations: list[MetricObservation] = Field(
    ...,
    min_length=1,
    description="Observed values, one per metric concept — duplicates rejected.",
  )

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "structure_id": "str_growth_metrics",
          "period_start": "2026-07-01",
          "period_end": "2026-07-31",
          "source_system": "content-machine",
          "observations": [
            {"qname": "rsx:GithubStars", "value": 1240, "unit": "rsx:Star"},
            {"qname": "rsx:NpmDownloads", "value": 3811, "unit": "rsx:Download"},
          ],
        }
      ]
    }
  )


class AssertMetricsResponse(BaseModel):
  """Response for the `assert-metrics` operation."""

  structure_id: str
  entity_id: str
  period_end: date
  fact_set_id: str = Field(
    ...,
    description="Standing metric FactSet the observations were written to.",
  )
  asserted: list[AssertedMetricLite] = Field(default_factory=list)
  replaced: bool = Field(
    default=False,
    description=(
      "True when a prior standing set existed for the period and its "
      "facts were replaced."
    ),
  )


class ForecastMonthLite(BaseModel):
  """One computed forward month in a `compute-forecast` response."""

  period: str = Field(..., description="Month key (`YYYY-MM`).")
  period_start: date
  period_end: date
  income_statement_fact_set_id: str | None = Field(
    default=None,
    description="Scenario IS FactSet upserted for the month.",
  )
  balance_sheet_fact_set_id: str | None = Field(
    default=None,
    description=(
      "Scenario BS FactSet upserted for the month — the full roll: "
      "carry-forward, rule-driven working capital, schedule movements, "
      "RE roll, balancing cash (A = L + E by construction)."
    ),
  )
  cash_flow_fact_set_id: str | None = Field(
    default=None,
    description=(
      "Scenario CF FactSet upserted for the month — indirect-method, "
      "derived from BS deltas + NI, reconciled to the balancing ΔCash."
    ),
  )
  computed_count: int = Field(
    default=0, description="Number of facts emitted for the month across all sets."
  )
  verification_passed: bool | None = Field(
    default=None,
    description=(
      "Whether every rule evaluated against the month's scenario sets "
      "passed. Three states, and the third is not the first: `true` = "
      "rules ran and all passed; `false` = at least one failed or "
      "errored, which halts the walk (see `halted_at`); `null` = **no "
      "rules ran**, so the month is unverified rather than verified. "
      "Treat null as absence of evidence, never as a pass."
    ),
  )
  verification_failures: list[str] = Field(
    default_factory=list,
    description="Failed/errored rule messages for the month (capped).",
  )


class SkippedForecastLite(BaseModel):
  """One rule/month soft-skip in a `compute-forecast` response.

  A skipped rule never aborts the walk — its target falls back to the
  carry-forward value for that month (when a prior value exists).
  """

  rule_id: str | None = None
  element_qname: str | None = None
  period: str = Field(..., description="Month key (`YYYY-MM`) of the skip.")
  reason: str
  missing: list[str] = Field(default_factory=list)


class ComputeForecastRequest(BaseModel):
  """Request body for the `compute-forecast` operation.

  Walks the scenario's driver cascade month-by-month forward from its
  anchor — the newest closed month inside the horizon under
  `base_anchor='seam'` (the default), the block's `base_period` under
  `'fixed'`: lever-driven Derive rules in dependency order, carry-forward
  for unmodeled IS lines, calc-DAG subtotals — upserting per forward
  month a scenario IS FactSet, a BS set (the full roll when the anchor
  month has an actual balance sheet, else the rule-driven working-capital
  instants) and a derived CF set when an actual one exists, all keyed by
  the forecast block's `scenario_id`. Re-running replaces each month's
  values (the compute-metrics drift semantics). A month that fails
  verification halts the walk (`halted_at`). Deterministic and non-AI —
  no credits consumed.
  """

  structure_id: str = Field(
    ...,
    description="Forecast block structure (block_type='forecast') to compute.",
  )
  months: int | None = Field(
    default=None,
    ge=1,
    description=(
      "Forward months to compute — defaults to the block's full "
      "horizon_months; must not exceed it (lever assertions don't "
      "extend past the horizon)."
    ),
  )
  entity_id: str | None = Field(
    default=None,
    description=(
      "Entity to compute for. Defaults to the lever FactSet's entity "
      "(the entity the scenario was authored against)."
    ),
  )

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {"structure_id": "struct_fy26_budget"},
        {"structure_id": "struct_fy26_budget", "months": 6},
      ]
    }
  )


class ComputeForecastResponse(BaseModel):
  """Response for the `compute-forecast` operation."""

  structure_id: str
  scenario_id: str = Field(
    ...,
    description=(
      "The scenario key every emitted FactSet carries — the forecast "
      "block's own structure id."
    ),
  )
  entity_id: str
  base_period: str = Field(
    ...,
    description=(
      "Origin month of the block's authored horizon window — where its "
      "levers are keyed from. Equal to `anchor_period` unless the walk "
      "re-anchored at the seam."
    ),
  )
  anchor_period: str = Field(
    ...,
    description=(
      "Month the walk actually seeded its opening balances from. With "
      "`base_anchor='seam'` this advances to the newest closed month "
      "as periods close, so the first forward month rolls off real "
      "balances instead of a stale base; with `'fixed'` it always "
      "equals `base_period`."
    ),
  )
  months: int = Field(..., description="Forward months requested.")
  months_computed: list[ForecastMonthLite] = Field(default_factory=list)
  halted_at: str | None = Field(
    default=None,
    description=(
      "Month (`YYYY-MM`) where the walk stopped because verification "
      "failed, or null if it ran the full horizon. Each month's opening "
      "balances are the previous month's closing balances, so computing "
      "past a failure yields months derived from a known-wrong one rather "
      "than merely unverified months. When set, `months_computed` ends "
      "at this month and is shorter than `months`; the failing month's "
      "facts are kept so the failure can be inspected."
    ),
  )
  skipped: list[SkippedForecastLite] = Field(default_factory=list)
  diagnostics: list[str] = Field(
    default_factory=list,
    description=(
      "Articulation notes — a missing cash/earnings anchor, schedule "
      "contributions with no base-set landing spot, an absent "
      "cash-flow structure. Informational; the walk still computed."
    ),
  )


__all__ = [
  "ArtifactMechanics",
  "ArtifactResponse",
  "AssertMetricsRequest",
  "AssertMetricsResponse",
  "AssertedMetricLite",
  "ChartLite",
  "ChartPanelLite",
  "ChartSeriesLite",
  "ClassificationLite",
  "ComputeForecastRequest",
  "ComputeForecastResponse",
  "ComputeMetricsRequest",
  "ComputeMetricsResponse",
  "ComputedMetricLite",
  "ConnectionLite",
  "CreateInformationBlockRequest",
  "DeleteInformationBlockRequest",
  "DeleteInformationBlockResponse",
  "ElementLite",
  "EvaluateRulesRequest",
  "EvaluateRulesResponse",
  "FactLite",
  "FactSetLite",
  "ForecastMechanics",
  "ForecastMonthLite",
  "InformationBlockEnvelope",
  "InformationBlockSummary",
  "InformationModelResponse",
  "LeverAssertionLite",
  "LineAssertionLite",
  "MetricMechanics",
  "MetricObservation",
  "PreviewScheduleResponse",
  "RenderingLite",
  "RenderingPeriodLite",
  "RenderingRowLite",
  "RuleLite",
  "RuleTargetLite",
  "RuleVariableLite",
  "ScheduleMechanics",
  "SkippedForecastLite",
  "SkippedMetricLite",
  "StatementMechanics",
  "UpdateInformationBlockRequest",
  "ValidationLite",
  "VerificationCategorySummary",
  "VerificationResultLite",
  "VerificationSummary",
  "ViewProjections",
]
