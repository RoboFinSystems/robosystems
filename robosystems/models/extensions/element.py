"""Element model: chart-of-accounts entries and reporting concepts alike.

Only XBRL-intrinsic attributes live here. Classifications (SFAC 6 type,
liquidity, the FASB trait axes) live in ``classifications`` +
``element_traits``, mirroring XBRL's traitConcept linkbase model.
"""

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import (
  Boolean,
  CheckConstraint,
  DateTime,
  Float,
  ForeignKey,
  Index,
  Integer,
  String,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.orm import Mapped, mapped_column

from robosystems.db.extensions import ExtensionsBase
from robosystems.utils.ulid import generate_prefixed_ulid

# `elements.source` vocabulary: the single source for the CHECK and for the
# tenant-provisioning widen step (`db.extensions._widen_library_checks`).
#
# 'system': internal FK-anchor elements from the taxonomy seed; not in
#   COA_SOURCES, so they never appear in the chart of accounts.
# 'disclosures' / 'checklist' / 'styles': rs-gaap extension packages.
# 'cm': Conceptual Model posting-role concepts (cm:Debit/cm:Credit); seeded
#   but unlisted (UNLISTED_ELEMENT_SOURCES).
# 'rs-metric' / 'rs-driver': the metric and forecast-lever catalogs.
# 'linked': arrived with a report shared from another graph; not in
#   COA_SOURCES, since the sender's accounts are not the recipient's chart.
# 'netsuite': the NetSuite adapter's chart (migration 0079).
ELEMENT_SOURCE_VALUES: tuple[str, ...] = (
  "fac",
  "rs-gaap",
  "us-gaap",
  "ifrs",
  "quickbooks",
  "xero",
  "plaid",
  "native",
  "import",
  "system",
  "disclosures",
  "checklist",
  "styles",
  "rs-metric",
  "rs-driver",
  "cm",
  "linked",
  "netsuite",
)

# `elements.item_type` vocabulary: the value domain of a concept's facts,
# orthogonal to element_type (its structural role). No CHECK constraint backs
# it; the authoring request's Literal is held to this tuple by a test.
ELEMENT_ITEM_TYPE_VALUES: tuple[str, ...] = (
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
)

# Seeded into every library but left off every listing: cm's two posting-role
# concepts are read by nothing a customer sees. A lookup by id or qname still
# resolves them.
UNLISTED_ELEMENT_SOURCES: tuple[str, ...] = ("cm",)


class Element(ExtensionsBase):
  __tablename__ = "elements"
  __table_args__ = (
    Index("idx_elements_parent", "parent_id"),
    Index("idx_elements_external", "external_id", "external_source"),
    # Scopes the OLTPLoader's per-connection delete during re-sync.
    Index(
      "idx_elements_external_source_connection",
      "external_source",
      "connection_id",
      postgresql_where="connection_id IS NOT NULL",
    ),
    # OLTPLoader UPSERT key: keeps `elem_*` ids stable across re-syncs, since
    # associations point at them. Library elements (no connection) are exempt.
    Index(
      "idx_elements_upsert_key",
      "external_source",
      "connection_id",
      "external_id",
      unique=True,
      postgresql_where="external_id IS NOT NULL AND connection_id IS NOT NULL",
    ),
    Index(
      "idx_elements_active",
      "is_active",
      postgresql_where="is_active = true",
    ),
    Index("idx_elements_taxonomy", "taxonomy_id"),
    Index("idx_elements_source", "source"),
    Index(
      "idx_elements_qname",
      "qname",
      unique=True,
      postgresql_where="qname IS NOT NULL",
    ),
    Index(
      "idx_elements_namespace",
      "namespace",
      postgresql_where="namespace IS NOT NULL",
    ),
    Index(
      "idx_elements_substitution_group",
      "substitution_group",
      postgresql_where="substitution_group IS NOT NULL",
    ),
    Index(
      "idx_elements_agent_id",
      "agent_id",
      postgresql_where="agent_id IS NOT NULL",
    ),
    CheckConstraint(
      "balance_type IN ('debit', 'credit')",
      name="check_element_balance_type",
    ),
    CheckConstraint(
      "period_type IN ('duration', 'instant')",
      name="check_element_period_type",
    ),
    CheckConstraint(
      "element_type IN ('concept', 'abstract', 'axis', 'member', 'hypercube')",
      name="check_element_type",
    ),
    CheckConstraint(
      "source IN (" + ", ".join(f"'{v}'" for v in ELEMENT_SOURCE_VALUES) + ")",
      name="check_element_source",
    ),
  )

  id: Mapped[str] = mapped_column(
    String, primary_key=True, default=lambda: generate_prefixed_ulid("elem")
  )
  code: Mapped[str | None] = mapped_column(String, nullable=True)
  name: Mapped[str] = mapped_column(String, nullable=False)
  description: Mapped[str | None] = mapped_column(String, nullable=True)

  qname: Mapped[str | None] = mapped_column(String, nullable=True)
  namespace: Mapped[str | None] = mapped_column(String, nullable=True)
  uri: Mapped[str | None] = mapped_column(String, nullable=True)
  balance_type: Mapped[str] = mapped_column(String, nullable=False, default="debit")
  period_type: Mapped[str] = mapped_column(String, nullable=False, default="duration")
  substitution_group: Mapped[str | None] = mapped_column(String, nullable=True)

  is_abstract: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
  is_monetary: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
  element_type: Mapped[str] = mapped_column(String, nullable=False, default="concept")
  # Value domain, orthogonal to element_type (the structural role): one of
  # ELEMENT_ITEM_TYPE_VALUES. NULL falls back to is_monetary.
  item_type: Mapped[str | None] = mapped_column(String, nullable=True)

  # Parent element; classification hierarchy lives in associations instead.
  parent_id: Mapped[str | None] = mapped_column(
    String, ForeignKey("elements.id"), nullable=True
  )
  depth: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
  path: Mapped[str] = mapped_column(String, nullable=False, default="")

  taxonomy_id: Mapped[str | None] = mapped_column(
    String, ForeignKey("taxonomies.id"), nullable=True
  )
  source: Mapped[str] = mapped_column(String, nullable=False, default="native")

  currency: Mapped[str] = mapped_column(String, nullable=False, default="USD")

  is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
  is_placeholder: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)

  external_id: Mapped[str | None] = mapped_column(String, nullable=True)
  external_source: Mapped[str | None] = mapped_column(String, nullable=True)
  # Segregates elements per connection so re-syncing one QB book cannot stomp
  # another's in the same graph. NULL for library and native elements.
  connection_id: Mapped[str | None] = mapped_column(String, nullable=True)

  # aliases: alternate spellings and qname variants of the concept.
  # agent_id and embedding (a 1024-dim sentence embedding) are reserved:
  # library rows copy them, but nothing populates or reads them yet.
  agent_id: Mapped[str | None] = mapped_column(String, nullable=True)
  aliases: Mapped[list[str]] = mapped_column(
    ARRAY(String), nullable=False, default=list
  )
  embedding: Mapped[list[float] | None] = mapped_column(ARRAY(Float), nullable=True)

  metadata_: Mapped[Any] = mapped_column(
    "metadata", JSONB, nullable=False, default=dict
  )
  version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)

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
    return f"<Element {self.qname or self.code} {self.name}>"


# ``Account`` is the chart-of-accounts name for the same table; Element is the
# ontology name. Both are exported.
Account = Element
