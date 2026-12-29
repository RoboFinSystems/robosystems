"""API models for the Taxonomy Block envelope.

Wire-facing types for the cross-domain Taxonomy Block construct.
Taxonomy Blocks curate
ontology atomically — elements + structures + associations + rules in
one transactional envelope — mirroring the Information Block pattern
that curates business-logic artifacts.

Four block types:
  * `reporting_standard` — library-origin, read-only
  * `reporting_extension` — tenant, extends a library `reporting_standard`
  * `chart_of_accounts` — tenant, CoA curation
  * `custom_ontology` — tenant, declarative
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

# ── Request models ─────────────────────────────────────────────────────────

ElementItemType = Literal[
  "monetary",
  "string",
  "date",
  "boolean",
  "shares",
  "decimal",
  "integer",
  "text_block",
  "ratio",
  "percent",
  "multiple",
  "days",
]
"""Value domain of an element's facts — mirrors `ELEMENT_ITEM_TYPE_VALUES` in
`models/extensions/element.py`."""


class TaxonomyBlockElementRequest(BaseModel):
  """Element definition inside a Taxonomy Block envelope.

  `qname` is the envelope-local identifier — must be unique within the
  envelope's `elements` list and is used by association / rule / patch
  payloads as the reference token. `parent_ref` may reference another
  envelope-local qname or, for `reporting_extension` blocks, a library
  element qname.
  """

  qname: str = Field(
    ...,
    description=(
      "Envelope-local element identifier. Must be unique within the "
      "envelope's `elements` list. Used as the reference token for "
      "associations, rules, and update patches."
    ),
  )
  name: str = Field(
    ...,
    description="Human-readable element name (e.g. 'Total Assets').",
  )
  trait: str | None = Field(
    default=None,
    description=(
      "FASB metamodel trait for the element. Required for "
      "`chart_of_accounts` blocks; optional for `custom_ontology`."
    ),
  )
  balance_type: str | None = Field(
    default=None, description="'debit' | 'credit' | null for non-monetary concepts."
  )
  element_type: str = Field(
    default="concept",
    description="'concept' | 'abstract' | 'axis' | 'member' | 'hypercube'.",
  )
  period_type: str | None = Field(
    default=None,
    description=(
      "'instant' | 'duration' | null (null = derive from classification "
      "during validation)."
    ),
  )
  is_monetary: bool = Field(
    default=True, description="True for dollar-denominated concepts."
  )
  item_type: ElementItemType | None = Field(
    default=None,
    description=(
      "Value domain of the concept's facts: 'monetary' | 'string' | 'date' | "
      "'boolean' | 'shares' | 'decimal' | 'integer' | 'text_block' | 'ratio' "
      "| 'percent' | 'multiple' | 'days'. Null falls back to `is_monetary`."
    ),
  )
  description: str | None = None
  code: str | None = Field(
    default=None,
    description=(
      "Optional chart-of-accounts code (e.g. '1000', '4100-02'). Only "
      "meaningful for `chart_of_accounts` blocks."
    ),
  )
  sub_classification: str | None = None
  parent_ref: str | None = Field(
    default=None,
    description=(
      "qname of the parent element — either another envelope-local qname "
      "or, for `reporting_extension` blocks, a library element qname."
    ),
  )
  metadata: dict[str, Any] = Field(default_factory=dict)


ConceptArrangement = Literal[
  "set",
  "roll_up",
  "roll_forward",
  "roll_forward_info",
  "adjustment",
  "variance",
  "arithmetic",
  "text_block",
  "level1_textblock",
  "level2_textblock",
  "level3_textblock",
  "level4_detail",
  "table_equivalent_textblock",
  "grid",
  "compound_fact",
]
"""Concept Arrangement Pattern (CAP) value domain — mirrors the
`structures.concept_arrangement` CHECK constraint
(`CONCEPT_ARRANGEMENT_VALUES` in `models/extensions/structure.py`)."""


class TaxonomyBlockStructureRequest(BaseModel):
  """Structure definition inside a Taxonomy Block envelope."""

  name: str = Field(
    ..., description="Envelope-local structure name (unique within envelope)."
  )
  block_type: Literal[
    "chart_of_accounts",
    "custom",
    "balance_sheet",
    "income_statement",
    "cash_flow_statement",
    "equity_statement",
    "coa_mapping",
    "schedule",
    "reconciliation",
    "policy",
    "metric",
    "regulatory_disclosure",
  ] = Field(
    ...,
    description=(
      "DB `structures.block_type` enum. CoA blocks use "
      "`chart_of_accounts`; reporting extensions use the statement "
      "family, `regulatory_disclosure` (disclosure notes), or "
      "`custom`; custom ontology uses `custom`."
    ),
  )
  concept_arrangement: ConceptArrangement | None = Field(
    default=None,
    description=(
      "Concept Arrangement Pattern (CAP) — how the structure's concepts "
      "relate (mirrors the `structures.concept_arrangement` CHECK "
      "vocabulary). A disclosure note footing members to a total is "
      "`roll_up`. Null leaves the pattern unset."
    ),
  )
  description: str | None = None
  role_uri: str | None = None
  target_framework: str | None = Field(
    default=None,
    description=(
      "`coa_mapping` only: the framework this mapping maps the chart into, "
      "e.g. `rs-gaap`. Omitted means the graph's book framework. A chart "
      "holds one mapping per framework."
    ),
  )
  extends_network: str | None = Field(
    default=None,
    description=(
      "`reporting_extension` only: the role URI of the Reporting Style network "
      "this structure extends (e.g. `https://robosystems.ai/seattle/cm-roles/"
      "roles/rs-gaap-presentation/CashFlow-indirect`). Its arcs then render as "
      "rows of that statement for every entity whose Style composes it. "
      "`block_type` must be that network's statement type. A row's parent must "
      "be on the network, a balance sheet, income statement or cash flow row "
      "needs a calculation arc from its section subtotal, an equity movement "
      "hangs from the roll-forward's root, and a tenant concept placed as a row "
      "must set `parent_ref` to the rs-gaap concept it refines — prefer the "
      "rs-gaap concept itself (any library concept may be named, including "
      "ones not yet in this graph)."
    ),
  )
  metadata: dict[str, Any] = Field(default_factory=dict)

  @model_validator(mode="after")
  def _target_framework_only_on_mappings(self) -> TaxonomyBlockStructureRequest:
    if self.target_framework is not None and self.block_type != "coa_mapping":
      raise ValueError("target_framework applies only to coa_mapping structures.")
    return self


class TaxonomyBlockAssociationRequest(BaseModel):
  """Association (arc) between two elements, scoped to a structure."""

  structure_ref: str = Field(
    ...,
    description=(
      "Envelope-local structure name (references a structure declared in "
      "the same envelope)."
    ),
  )
  from_ref: str = Field(..., description="qname of the source element.")
  to_ref: str = Field(..., description="qname of the target element.")
  association_type: Literal[
    "presentation",
    "calculation",
    "mapping",
    "equivalence",
    "general-special",
    "essence-alias",
  ] = Field(
    ...,
    description=(
      "DB `associations.association_type` enum. `presentation` = "
      "parent-child hierarchy; `calculation` = summation arc."
    ),
  )
  order_value: float | None = None
  arcrole: str | None = None
  weight: float | None = Field(
    default=None,
    description=(
      "Calculation-arc coefficient (+1 / -1 for summation, other values "
      "for weighted rollups). Null for non-calculation arcs."
    ),
  )
  metadata: dict[str, Any] = Field(default_factory=dict)


class TaxonomyBlockRuleRequest(BaseModel):
  """Rule definition inside a Taxonomy Block envelope.

  Exactly one of `target_structure_ref`, `target_element_qname`, or
  `target_taxonomy_self` must be set (or all null for a global rule).
  The `model_validator` enforces this contract at the Pydantic layer.

  Only **arithmetic** rule patterns are user-creatable via this API
  (the `rule_pattern` Literal below). The 6 model-structure check
  kinds (`NoCycles`, `NoOrphanArcs`, `ParentBeforeChild`,
  `LeafHasClassification`, `LibraryOriginImmutability`,
  `UniqueQNameInTaxonomy`) are system-managed — they're auto-emitted
  by :func:`emit_auto_rules` at taxonomy-block creation time and
  populate `rules.rule_check_kind` instead of `rule_pattern`.
  """

  name: str = Field(..., description="Rule identifier, unique within envelope.")
  description: str | None = None
  rule_category: Literal[
    "AutomatedAccountingAndReportingChecks",
    "DisclosureMechanicsRule",
    "FundamentalAccountingConceptRelation",
    "PeerConsistencyRule",
    "PriorPeriodConsistencyRule",
    "ReportLevelModelStructureRule",
    "ReportingSystemSpecificRule",
    "ToDoManualTask",
    "XBRLTechnicalSyntaxRule",
  ] = Field(..., description="One of 8 cm:VerificationRule subclasses.")
  rule_pattern: Literal[
    "Adjustment",
    "CoExists",
    "Derive",
    "EqualTo",
    "Exists",
    "GreaterThan",
    "GreaterThanOrEqualToZero",
    "LessThan",
    "RollForward",
    "RollUp",
    "SumEquals",
    "Variance",
  ] = Field(
    ...,
    description=(
      "One of the cm:BusinessRulePattern mechanisms. 'Derive' rules "
      "COMPUTE a value from bound operand facts (compute-metrics) "
      "rather than verify one — the tenant-authored-metric pattern."
    ),
  )
  expression: str = Field(
    ..., description="XPath-flavored predicate body (the rule expression)."
  )
  variables: list[dict[str, Any]] = Field(
    default_factory=list,
    description=(
      "`$Variable` → qname bindings. Each entry is "
      "`{'variable_name': str, 'variable_qname': str}`, plus an optional "
      "numeric `fallback_value` a Derive rule uses when no fact binds the "
      "variable (e.g. 0 for an inventory the entity does not report)."
    ),
  )
  severity: Literal["info", "warning", "error"] = "error"
  target_structure_ref: str | None = Field(
    default=None,
    description=(
      "Envelope-local structure name this rule targets (for structure-"
      "scoped rules). Mutually exclusive with the other target_* fields."
    ),
  )
  target_element_qname: str | None = Field(
    default=None,
    description=(
      "qname of the element this rule targets. Mutually exclusive with "
      "the other target_* fields."
    ),
  )
  target_taxonomy_self: bool = Field(
    default=False,
    description=(
      "True iff the rule targets the envelope's own taxonomy row "
      "(`target_kind='taxonomy'`). Mutually exclusive with the other "
      "target_* fields."
    ),
  )
  message: str | None = None
  metadata: dict[str, Any] = Field(default_factory=dict)

  @model_validator(mode="after")
  def _validate_target_exclusivity(self) -> TaxonomyBlockRuleRequest:
    target_count = sum(
      [
        self.target_structure_ref is not None,
        self.target_element_qname is not None,
        self.target_taxonomy_self,
      ]
    )
    if target_count > 1:
      raise ValueError(
        "Rule target is polymorphic: at most one of target_structure_ref, "
        "target_element_qname, target_taxonomy_self may be set."
      )
    return self


# Envelope list-size caps. Prevent accidental submission of ~18k-element
# us-gaap-sized payloads via the tenant envelope — library ingestion has
# a separate path that bypasses these caps.
_MAX_ELEMENTS = 5000
_MAX_STRUCTURES = 100
_MAX_ASSOCIATIONS = 20000
_MAX_RULES = 500

WritableTaxonomyType = Literal[
  "reporting_standard",
  "reporting_extension",
  "custom_ontology",
  "chart_of_accounts",
  "schedule",
]


class CreateTaxonomyBlockRequest(BaseModel):
  """Request body for the `create-taxonomy-block` operation.

  One envelope per taxonomy instance. `taxonomy_type` discriminates
  which block-type handler the command dispatcher routes to.
  `parent_taxonomy_id` is required for `reporting_extension` (which
  extends a library taxonomy) and ignored otherwise.

  The library path (seeding `reporting_standard` rows) does NOT flow
  through this envelope; library content is not tenant-writable here.
  """

  name: str = Field(..., description="Taxonomy display name.")
  taxonomy_type: WritableTaxonomyType = Field(
    ...,
    description=(
      "Block-type discriminator. `chart_of_accounts` and "
      "`custom_ontology` construct from scratch; `reporting_extension` "
      "extends an existing library `reporting_standard`."
    ),
  )
  parent_taxonomy_id: str | None = Field(
    default=None,
    description=(
      "Required when `taxonomy_type == 'reporting_extension'` — the id "
      "of the library `reporting_standard` being extended."
    ),
  )
  entity_id: str | None = Field(
    default=None,
    description=(
      "For a `chart_of_accounts`: the entity whose books it keeps, default "
      "the group parent. It becomes that entity's primary chart only if the "
      "entity has none; otherwise it is linked beside the primary, which "
      "stays. Not read by other types."
    ),
  )
  version: str | None = None
  description: str | None = None
  standard: str | None = None
  namespace_uri: str | None = None
  elements: list[TaxonomyBlockElementRequest] = Field(
    default_factory=list, max_length=_MAX_ELEMENTS
  )
  structures: list[TaxonomyBlockStructureRequest] = Field(
    default_factory=list, max_length=_MAX_STRUCTURES
  )
  associations: list[TaxonomyBlockAssociationRequest] = Field(
    default_factory=list, max_length=_MAX_ASSOCIATIONS
  )
  rules: list[TaxonomyBlockRuleRequest] = Field(
    default_factory=list, max_length=_MAX_RULES
  )
  metadata: dict[str, Any] = Field(default_factory=dict)

  @model_validator(mode="after")
  def _require_parent_for_extension(self) -> CreateTaxonomyBlockRequest:
    if self.taxonomy_type == "reporting_extension" and not self.parent_taxonomy_id:
      raise ValueError(
        "parent_taxonomy_id is required when taxonomy_type == 'reporting_extension'."
      )
    if self.entity_id is not None and self.taxonomy_type != "chart_of_accounts":
      raise ValueError(
        "entity_id is only accepted for taxonomy_type 'chart_of_accounts'."
      )
    return self

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "name": "Acme CoA",
          "taxonomy_type": "chart_of_accounts",
          "elements": [
            {
              "qname": "acme:Cash",
              "name": "Cash",
              "trait": "asset",
              "balance_type": "debit",
              "code": "1000",
            },
            {
              "qname": "acme:AccountsPayable",
              "name": "Accounts Payable",
              "trait": "liability",
              "balance_type": "credit",
              "code": "2000",
            },
          ],
          "structures": [
            {"name": "main", "block_type": "chart_of_accounts"},
          ],
        },
        {
          "name": "Acme us-gaap Extension",
          "taxonomy_type": "reporting_extension",
          "parent_taxonomy_id": "tax_usgaap_reporting",
          "elements": [
            {
              "qname": "acme:NonGAAPAdjustedRevenue",
              "name": "Non-GAAP Adjusted Revenue",
              "trait": "revenue",
              "balance_type": "credit",
              "parent_ref": "us-gaap:Revenues",
            },
          ],
          "structures": [
            {"name": "income_statement", "block_type": "income_statement"},
          ],
        },
      ]
    }
  )


class ElementUpdatePatch(BaseModel):
  """Partial-update patch for a single element, keyed by qname."""

  qname: str = Field(..., description="qname identifier of the element to update.")
  name: str | None = None
  description: str | None = None
  trait: str | None = None
  balance_type: str | None = None
  period_type: str | None = None
  is_monetary: bool | None = None
  code: str | None = None
  parent_ref: str | None = None
  metadata: dict[str, Any] | None = None
  is_active: bool | None = Field(
    default=None,
    description=(
      "Retire (`false`) or reactivate (`true`) a chart account. Retiring keeps "
      "its history and hides it from account pickers and the chart tree, and "
      "new line items on it are refused — the way to take an account with "
      "activity out of use, since removal needs no facts and no line items."
    ),
  )


class StructureUpdatePatch(BaseModel):
  """Partial-update patch for a single structure, keyed by structure_id.

  `concept_arrangement` makes a mis-CAP'd structure repairable in
  place (e.g. promoting a `set` note to `roll_up` so it gains a
  footing rule); `block_type` stays immutable — it drives block-type
  routing, so changing it is a re-create, not an edit.
  """

  structure_id: str = Field(..., description="Structure id to update.")
  name: str | None = None
  description: str | None = None
  role_uri: str | None = None
  concept_arrangement: ConceptArrangement | None = None
  metadata: dict[str, Any] | None = None


class UpdateTaxonomyBlockRequest(BaseModel):
  """Request body for the `update-taxonomy-block` operation.

  Top-level fields (name / description / version) apply to the taxonomy
  row itself. The delta lists mutate atoms incrementally — the validator
  re-runs every create-time check across the projected post-update
  state before anything commits.

  Each list is bounded as the create request's are: 5,000 elements, 100
  structures, 20,000 associations and 500 rules per list. A larger change
  is sent as several updates.
  """

  taxonomy_id: str
  name: str | None = None
  description: str | None = None
  version: str | None = None
  elements_to_add: list[TaxonomyBlockElementRequest] = Field(
    default_factory=list, max_length=_MAX_ELEMENTS
  )
  elements_to_update: list[ElementUpdatePatch] = Field(
    default_factory=list, max_length=_MAX_ELEMENTS
  )
  elements_to_remove: list[str] = Field(
    default_factory=list,
    max_length=_MAX_ELEMENTS,
    description="qnames of elements to remove.",
  )
  structures_to_add: list[TaxonomyBlockStructureRequest] = Field(
    default_factory=list, max_length=_MAX_STRUCTURES
  )
  structures_to_update: list[StructureUpdatePatch] = Field(
    default_factory=list, max_length=_MAX_STRUCTURES
  )
  structures_to_remove: list[str] = Field(
    default_factory=list,
    max_length=_MAX_STRUCTURES,
    description="Structure ids to remove.",
  )
  associations_to_add: list[TaxonomyBlockAssociationRequest] = Field(
    default_factory=list, max_length=_MAX_ASSOCIATIONS
  )
  associations_to_remove: list[str] = Field(
    default_factory=list,
    max_length=_MAX_ASSOCIATIONS,
    description="Association ids to remove.",
  )
  rules_to_add: list[TaxonomyBlockRuleRequest] = Field(
    default_factory=list, max_length=_MAX_RULES
  )
  rules_to_remove: list[str] = Field(
    default_factory=list, max_length=_MAX_RULES, description="Rule ids to remove."
  )

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "taxonomy_id": "tax_acme_coa",
          "name": "Acme CoA (v2)",
          "version": "2.0",
        },
        {
          "taxonomy_id": "tax_acme_coa",
          "elements_to_add": [
            {
              "qname": "acme:DeferredRevenue",
              "name": "Deferred Revenue",
              "trait": "liability",
              "balance_type": "credit",
              "code": "2200",
            },
          ],
        },
        {
          "taxonomy_id": "tax_acme_coa",
          "elements_to_remove": ["acme:LegacyAccount"],
          "elements_to_update": [
            {"qname": "acme:Cash", "name": "Cash and Cash Equivalents"},
          ],
        },
      ]
    }
  )


class DeleteTaxonomyBlockRequest(BaseModel):
  """Request body for the `delete-taxonomy-block` operation.

  `cascade_facts=False` (default) fails the delete if any Fact rows
  reference elements in this taxonomy. `cascade_facts=True` deletes the
  referencing facts alongside the taxonomy; the response reports
  `facts_deleted`.
  """

  taxonomy_id: str = Field(..., description="The taxonomy to delete.")
  cascade_facts: bool = Field(
    default=False,
    description=(
      "When true, also deletes any Fact rows referencing elements in "
      "this taxonomy. When false (default), the operation fails with "
      "422 if such rows exist."
    ),
  )
  reason: str = Field(
    ...,
    min_length=1,
    description="Human-readable justification (audit log).",
  )

  model_config = ConfigDict(
    json_schema_extra={
      "examples": [
        {
          "taxonomy_id": "tax_acme_coa_legacy",
          "reason": "Replaced by Acme CoA v2.",
        },
        {
          "taxonomy_id": "tax_acme_coa_legacy",
          "cascade_facts": True,
          "reason": "Pruning historical experiment — facts no longer needed.",
        },
      ]
    }
  )


# ── Response models ────────────────────────────────────────────────────────


class TaxonomyBlockElement(BaseModel):
  """Element projection for the Taxonomy Block envelope."""

  model_config = ConfigDict(from_attributes=True)

  id: str
  qname: str | None = None
  name: str
  trait: str | None = None
  balance_type: str | None = None
  period_type: str | None = None
  element_type: str = "concept"
  is_monetary: bool = True
  item_type: str | None = Field(
    default=None,
    description=(
      "Value domain of the element's facts (monetary | string | text_block | "
      "integer | ratio | percent | …). None falls back to `is_monetary`."
    ),
  )
  parent_qname: str | None = None
  depth: int | None = None
  origin: Literal["library", "tenant"] = Field(
    ...,
    description=(
      "Provenance — 'library' if the element's taxonomy is locked "
      "(`is_locked=true`), else 'tenant'."
    ),
  )


class TaxonomyBlockStructure(BaseModel):
  """Structure projection for the Taxonomy Block envelope."""

  model_config = ConfigDict(from_attributes=True)

  id: str
  name: str
  block_type: str
  description: str | None = None
  role_uri: str | None = None
  target_framework: str | None = Field(
    default=None, description="`coa_mapping` only: the framework the mapping maps into."
  )


class TaxonomyBlockAssociation(BaseModel):
  """Association projection for the Taxonomy Block envelope."""

  model_config = ConfigDict(from_attributes=True)

  id: str
  structure_id: str
  from_element_qname: str
  to_element_qname: str
  association_type: str
  order_value: float | None = None
  arcrole: str | None = None
  weight: float | None = None


class TaxonomyBlockRule(BaseModel):
  """Rule projection for the Taxonomy Block envelope.

  Exactly one of `rule_pattern` (arithmetic) or `rule_check_kind`
  (model-structure) is non-null per row, enforced by the
  `check_rule_pattern_kind_xor` DB constraint.
  """

  model_config = ConfigDict(from_attributes=True)

  id: str
  name: str
  rule_category: str
  rule_pattern: str | None = None
  rule_check_kind: str | None = None
  rule_expression: str
  severity: str = "error"
  origin: str = Field(
    default="native",
    description="'forked' | 'native' | 'auto' — matches DB CHECK.",
  )
  target_kind: str | None = None
  target_ref: str | None = Field(
    default=None,
    description=(
      "Polymorphic display string — structure_id, element qname, "
      "association_id, or taxonomy_id depending on `target_kind`."
    ),
  )


class TaxonomyBlockSummary(BaseModel):
  """A Taxonomy Block's header and counts, with none of its rows.

  What a list of blocks returns. The counts are the whole block's, so they
  say how far there is to page when one block is read.
  """

  id: str = Field(..., description="The taxonomy's id.")
  name: str = Field(..., description="The taxonomy's name.")
  taxonomy_type: str = Field(
    ...,
    description=(
      "The block type: `reporting_standard`, `reporting_extension`, "
      "`chart_of_accounts`, `custom_ontology` or `schedule`."
    ),
  )
  display_name: str = Field(
    ..., description="The block type's label, e.g. `Chart of Accounts`."
  )
  category: str = Field(
    ...,
    description=(
      "The group the block type is listed under: `Chart`, `Reporting`, "
      "`Library`, `Custom` or `Close`."
    ),
  )
  parent_taxonomy_id: str | None = Field(
    default=None,
    description="The library taxonomy a reporting extension extends, when it has one.",
  )
  parent_taxonomy_name: str | None = Field(
    default=None, description="That parent taxonomy's name."
  )
  version: str | None = Field(
    default=None, description="The taxonomy's version label, when it carries one."
  )
  standard: str | None = Field(
    default=None,
    description="The reporting standard the taxonomy belongs to, e.g. `rs-gaap`.",
  )
  namespace_uri: str | None = Field(
    default=None, description="The namespace the taxonomy's own concepts are named in."
  )
  is_locked: bool = Field(
    default=False,
    description="True for a library taxonomy, which no graph can change.",
  )

  element_count: int = Field(
    default=0, description="Elements the taxonomy holds, however many were read."
  )
  structure_count: int = Field(
    default=0,
    description=(
      "Structures the block holds: the taxonomy's own, and for a chart of "
      "accounts those of the mappings it owns."
    ),
  )
  association_count: int = Field(
    default=0, description="Associations in those structures."
  )
  rule_count: int = Field(
    default=0,
    description=(
      "Rules that target the taxonomy, one of its structures or one of its elements."
    ),
  )


class TaxonomyBlockEnvelope(TaxonomyBlockSummary):
  """The Taxonomy Block exchange format.

  One envelope per taxonomy instance. Carries identity + type,
  registry-sourced display metadata, the parent taxonomy pointer (for
  `reporting_extension` blocks), and bundled atoms (elements,
  structures, associations, rules, verification results).

  A write answers with every section whole. A read answers with a page of
  each section it was asked for, and the four counts are the whole block's.
  """

  elements: list[TaxonomyBlockElement] = Field(default_factory=list)
  structures: list[TaxonomyBlockStructure] = Field(default_factory=list)
  associations: list[TaxonomyBlockAssociation] = Field(default_factory=list)
  rules: list[TaxonomyBlockRule] = Field(default_factory=list)
  verification_results: list[dict[str, Any]] = Field(default_factory=list)


class DeleteTaxonomyBlockResponse(BaseModel):
  """Response for `delete-taxonomy-block`."""

  deleted: Literal[True] = True
  taxonomy_id: str
  name: str
  facts_deleted: int = 0
  cascade_applied: bool = False


__all__ = [
  "CreateTaxonomyBlockRequest",
  "DeleteTaxonomyBlockRequest",
  "DeleteTaxonomyBlockResponse",
  "ElementUpdatePatch",
  "StructureUpdatePatch",
  "TaxonomyBlockAssociation",
  "TaxonomyBlockAssociationRequest",
  "TaxonomyBlockElement",
  "TaxonomyBlockElementRequest",
  "TaxonomyBlockEnvelope",
  "TaxonomyBlockRule",
  "TaxonomyBlockRuleRequest",
  "TaxonomyBlockStructure",
  "TaxonomyBlockStructureRequest",
  "TaxonomyBlockSummary",
  "UpdateTaxonomyBlockRequest",
  "WritableTaxonomyType",
]
