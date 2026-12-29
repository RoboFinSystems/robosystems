"""Tenant-scoped structures: named groupings of element associations within a
taxonomy (the OLTP side of graph Structure nodes).

Writers populate both ``artifact_mechanics`` (typed) and ``metadata_``
(untyped); readers prefer the former and fall back to the latter.
"""

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import (
  Boolean,
  CheckConstraint,
  DateTime,
  ForeignKey,
  Index,
  String,
)
from sqlalchemy import text as sqlalchemy_text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase
from robosystems.utils.ulid import generate_prefixed_ulid

# Concept Arrangement Pattern (CAP) vocabulary: the source for the CHECK below,
# the API request Literal in ``models/api/taxonomy_block.py`` (a drift test
# ties them), and seed validation.
CONCEPT_ARRANGEMENT_VALUES: tuple[str, ...] = (
  # 8 canonical CAPs
  "set",
  "roll_up",
  "roll_forward",
  "roll_forward_info",
  "adjustment",
  "variance",
  "arithmetic",
  "text_block",
  # 5 cm.xsd text-block / detail specializations (level is the CAP itself)
  "level1_textblock",
  "level2_textblock",
  "level3_textblock",
  "level4_detail",
  "table_equivalent_textblock",
  # 2 pseudo-patterns
  "grid",
  "compound_fact",
)

# CAPs whose facts are narrative text blocks (Nonnumeric facts bound from a
# platform Document) rather than numeric grids. ``level4_detail`` is excluded:
# cm.xsd level 4 is the numeric detail table, not narrative.
TEXT_BLOCK_CAPS: frozenset[str] = frozenset(
  {
    "text_block",
    "level1_textblock",
    "level2_textblock",
    "level3_textblock",
    "table_equivalent_textblock",
  }
)


# `structures.block_type` vocabulary: the source for the CHECK and for the
# tenant-provisioning widen step (a tenant CHECK narrower than public's breaks
# graph creation when the library adds a value).
BLOCK_TYPE_VALUES: tuple[str, ...] = (
  # Renderable financial-statement presentations (the user-facing forms)
  "income_statement",
  "balance_sheet",
  "cash_flow_statement",
  "equity_statement",
  "comprehensive_income",
  # Domain-specific working-paper / schedule patterns
  "schedule",
  "rollforward",
  "reconciliation",
  "policy",
  "metric",
  # Authored FP&A scenario container; derived forward facts land in the
  # statement/metric types stamped with fact_sets.scenario_id.
  "forecast",
  # Chart-of-accounts and CoA→GAAP mapping
  "chart_of_accounts",
  "coa_mapping",
  # Reference-taxonomy network roles (rules, regulatory disclosures,
  # crosswalks); never rendered in report packages.
  "validation_rules",
  "regulatory_disclosure",
  "taxonomy_mapping",
  # Pinned per entity via entities.reporting_style_id.
  "reporting_style",
  # Escape hatch
  "custom",
)


class Structure(ExtensionsBase):
  __tablename__ = "structures"
  __table_args__ = (
    Index("idx_structures_taxonomy", "taxonomy_id"),
    # A received report asks whether the vocabulary already holds a section
    # by the names it is about to use.
    Index("idx_structures_taxonomy_name", "taxonomy_id", "name"),
    Index("idx_structures_type", "block_type"),
    Index(
      "idx_structures_entity",
      "entity_id",
      postgresql_where="entity_id IS NOT NULL",
    ),
    # Serves the role_uri lookup in ``load_disclosure_id_for_structure``.
    Index(
      "idx_structures_role_uri",
      sqlalchemy_text("(metadata->>'role_uri')"),
    ),
    # Serves the extension-network lookup in ``load_rs_gaap_calculations``, so
    # finding the few networks that extend the library's does not read every
    # structure the graph holds.
    Index(
      "idx_structures_extends_network",
      sqlalchemy_text("(metadata->>'extends_network_id')"),
    ),
    CheckConstraint(
      "block_type IN (" + ", ".join(f"'{v}'" for v in BLOCK_TYPE_VALUES) + ")",
      name="check_block_type",
    ),
    CheckConstraint(
      "concept_arrangement IS NULL OR concept_arrangement IN ("
      + ", ".join(f"'{v}'" for v in CONCEPT_ARRANGEMENT_VALUES)
      + ")",
      name="check_concept_arrangement",
    ),
    # Member Arrangement Pattern (MAP), non-aggregating to fully aggregating.
    CheckConstraint(
      "member_arrangement IS NULL OR member_arrangement IN ("
      "'is_a', 'whole_part', 'nested_whole_part', "
      "'two_dimension_aggregation', 'complex_aggregating_whole_part'"
      ")",
      name="check_member_arrangement",
    ),
  )

  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("struct")
  )
  name: Mapped[str] = mapped_column(String, nullable=False)
  description: Mapped[str | None] = mapped_column(String, nullable=True)

  block_type: Mapped[str] = mapped_column(String, nullable=False)

  taxonomy_id: Mapped[str] = mapped_column(
    String, ForeignKey("taxonomies.id"), nullable=False
  )

  # Set on the blocks that are one entity's own: schedules and
  # reconciliations. NULL is shared by the group (the library, the styles).
  entity_id: Mapped[str | None] = mapped_column(String, nullable=True)

  graph_structure_id: Mapped[str | None] = mapped_column(String, nullable=True)

  is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)

  # Seattle Method information-model axes. NULL where a block type declares
  # no default; MAP is NULL for non-hypercube block types.
  concept_arrangement: Mapped[str | None] = mapped_column(String, nullable=True)
  member_arrangement: Mapped[str | None] = mapped_column(String, nullable=True)

  # ``ArtifactMechanics`` (models/api/information_block.py) as JSONB.
  artifact_mechanics: Mapped[Any | None] = mapped_column(JSONB, nullable=True)

  # Structure-level renderer caveat, e.g. "(in thousands, except per share)";
  # not an XBRL parenthetical, which is fact-level.
  renderer_note: Mapped[str | None] = mapped_column(String, nullable=True)

  # References ``structure_templates.id``; deliberately no FK constraint.
  template_id: Mapped[str | None] = mapped_column(String, nullable=True)

  metadata_: Mapped[Any] = mapped_column(
    "metadata", JSONB, nullable=False, default=dict
  )

  created_at: Mapped[datetime] = mapped_column(
    DateTime, nullable=False, default=lambda: datetime.now(UTC)
  )
  updated_at: Mapped[datetime] = mapped_column(
    DateTime,
    nullable=False,
    default=lambda: datetime.now(UTC),
    onupdate=lambda: datetime.now(UTC),
  )
  created_by: Mapped[str] = mapped_column(String, nullable=False, default="system")

  def __repr__(self) -> str:
    return f"<Structure {self.name} ({self.block_type})>"
