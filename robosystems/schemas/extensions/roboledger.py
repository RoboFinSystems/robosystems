"""
RoboLedger Schema Extension for LadybugDB

One schema covering two sections: financial reporting (XBRL, SEC filings,
financial statements) and the general ledger (transactions, journal entries,
accounts). Each context sees only the section it can populate — SEC
repositories hold no transaction data, so exposing GL tables there would only
mislead querying agents.

Select a context explicitly:

  from robosystems.schemas.loader import get_contextual_schema_loader

  # SEC repository - reporting only
  loader = get_contextual_schema_loader("repository", "sec")

  # Entity graph - full accounting
  loader = get_contextual_schema_loader("application", "roboledger")
"""

from ..models import Node, Property, Relationship
from ..xbrl import xbrl_node_properties, xbrl_relationship_properties

# Review the invariants in schemas/base.py before adding nodes or edges here.

# ============================================================================
# REPORTING SECTION (XBRL/Financial Statements)
# Used by: SEC repositories, Entity graphs
# ============================================================================

REPORTING_NODES = [
  Node(
    name="Report",
    description="Financial report filed by an entity. report_date is the period end; "
    "fiscal_year_focus, fiscal_period_focus (FY, Q1-Q3) and fiscal_year_end_month "
    "(1-12) are read from the DEI cover page.",
    properties=xbrl_node_properties("Report"),
  ),
  Node(
    name="Fact",
    description="Individual fact/data point from financial reports. Facts may have "
    "dimensional breakdowns (segments, geography, products). Use "
    "has_dimensions=false or NOT (f)-[:FACT_HAS_DIMENSION]->() to get consolidated "
    "totals only (dimension_count is 0 for a consolidated total). fact_type is "
    "Numeric or Nonnumeric; value_type is inline or external, and an externalized "
    "value holds the CDN URL with content_type its MIME type. How Facts combine "
    "depends on their FactSet's factset_type. Report facts (every fact set of an "
    "SEC filing) can repeat one value, once per statement the concept appears on, "
    "so take each (entity, element, period) value once, or anchor on one FactSet "
    "or Report. Schedule facts (a ledger's amortization and depreciation "
    "schedules) are each schedule's own amounts: sum them across schedules.",
    properties=xbrl_node_properties("Fact"),
  ),
  Node(
    name="FactSet",
    description="Period-specific instantiation of a Structure — the facts a "
    "structure produced for one period, as a rendering manifest. The graph "
    "mirror of the OLTP FactSet (models/extensions/roboledger/fact_set.py): "
    "both the tenant materializer and the SEC adapter populate the same "
    "self-describing fields so provenance reads identically across graphs. "
    "factset_type is report, schedule or custom (SEC filings are report); "
    "provenance is the JSON-encoded FactProvenance descriptor "
    "(models/api/fact_provenance.py).",
    properties=xbrl_node_properties("FactSet"),
  ),
]

REPORTING_RELATIONSHIPS = [
  Relationship(
    name="ENTITY_HAS_REPORT",
    from_node="Entity",
    to_node="Report",
    description="Entity has reports (on a shared repository, its filings)",
    properties=xbrl_relationship_properties("ENTITY_HAS_REPORT"),
  ),
  Relationship(
    name="REPORT_HAS_FACT",
    from_node="Report",
    to_node="Fact",
    description="Report contains facts",
    properties=xbrl_relationship_properties("REPORT_HAS_FACT"),
  ),
  Relationship(
    name="FACT_HAS_ELEMENT",
    from_node="Fact",
    to_node="Element",
    description="Fact references element",
    properties=xbrl_relationship_properties("FACT_HAS_ELEMENT"),
  ),
  Relationship(
    name="FACT_HAS_ENTITY",
    from_node="Fact",
    to_node="Entity",
    description="Fact belongs to reporting entity",
    properties=xbrl_relationship_properties("FACT_HAS_ENTITY"),
  ),
  Relationship(
    name="FACT_HAS_PERIOD",
    from_node="Fact",
    to_node="Period",
    description="Fact applies to specific period",
    properties=xbrl_relationship_properties("FACT_HAS_PERIOD"),
  ),
  Relationship(
    name="FACT_HAS_UNIT",
    from_node="Fact",
    to_node="Unit",
    description="Fact has unit of measurement",
    properties=xbrl_relationship_properties("FACT_HAS_UNIT"),
  ),
  # Fact → Dimension relationship (XBRL dimensional qualifiers)
  Relationship(
    name="FACT_HAS_DIMENSION",
    from_node="Fact",
    to_node="Dimension",
    description="Fact has dimensional qualifiers (segments, geography, products)",
    properties=xbrl_relationship_properties("FACT_HAS_DIMENSION"),
  ),
  Relationship(
    name="FACT_SET_CONTAINS_FACT",
    from_node="FactSet",
    to_node="Fact",
    description="Fact set contains facts",
    properties=xbrl_relationship_properties("FACT_SET_CONTAINS_FACT"),
  ),
  Relationship(
    name="STRUCTURE_HAS_FACT_SET",
    from_node="Structure",
    to_node="FactSet",
    description="Structure has a pre-computed set of facts for rendering",
    properties=xbrl_relationship_properties("STRUCTURE_HAS_FACT_SET"),
  ),
  # Report → FactSet: one per statement Structure, one hop instead of
  # Report → Fact ← FactSet.
  Relationship(
    name="REPORT_HAS_FACT_SET",
    from_node="Report",
    to_node="FactSet",
    description="Report contains FactSets (one per statement Structure)",
    properties=xbrl_relationship_properties("REPORT_HAS_FACT_SET"),
  ),
  # Entity → FactSet: a fact set that belongs to a filer and no one report,
  # its standardized series across its filings.
  Relationship(
    name="ENTITY_HAS_FACT_SET",
    from_node="Entity",
    to_node="FactSet",
    description="Entity has FactSets that belong to no one report: a filer's "
    "series of standardized facts, one set a statement and reading, holding "
    "every fiscal year, quarter and balance date",
    properties=[],
  ),
  # Declared with the reporting tables since the SEC repository holds derived
  # facts too: standardized lines, and the quarters no filing states.
  Relationship(
    name="FACT_DERIVED_FROM_FACT",
    from_node="Fact",
    to_node="Fact",
    description="The fact was made from this other fact: a standardized line "
    "from the facts summed into it, a total from its terms, a quarter from the "
    "two spans it is the difference of, a metric from its inputs. weight is "
    "the sign or factor it entered a sum at (null for a formula's input); "
    "computation names what made it; formula is the expression, repeated on "
    "each of the fact's edges. Follow it repeatedly to reach the facts a "
    "report states.",
    properties=[
      Property(name="weight", type="DOUBLE"),
      Property(name="computation", type="STRING"),
      Property(name="formula", type="STRING"),
    ],
  ),
  Relationship(
    name="REPORT_USES_TAXONOMY",
    from_node="Report",
    to_node="Taxonomy",
    description="Report uses XBRL taxonomy",
    properties=xbrl_relationship_properties("REPORT_USES_TAXONOMY"),
  ),
]

# ============================================================================
# TRANSACTION SECTION (General Ledger/Bookkeeping)
# Used by: Entity graphs only (NOT in SEC repositories)
# ============================================================================

TRANSACTION_NODES = [
  Node(
    name="Transaction",
    description="Business event that triggers financial impact (invoice, payment, deposit, etc.). "
    "Represents what happened in the real world. One transaction can produce multiple "
    "ledger entries over its lifecycle (posting, payment, reversal, adjustment).",
    properties=[
      Property(name="identifier", type="STRING", is_primary_key=True),
      Property(name="uri", type="STRING"),
      Property(name="number", type="STRING"),
      Property(name="amount", type="DOUBLE"),
      Property(name="description", type="STRING"),
      Property(name="date", type="DATE"),
      Property(name="reference_number", type="STRING"),
      Property(
        name="type", type="STRING"
      ),  # invoice, payment, bill, expense, deposit, etc.
      Property(
        name="currency", type="STRING"
      ),  # ISO 4217 currency code (USD, EUR, etc.)
      Property(name="merchant_name", type="STRING"),
      Property(name="category", type="STRING"),
      Property(name="pending", type="BOOLEAN"),
      Property(
        name="is_live", type="BOOLEAN"
      ),  # status <> 'void' — live-row filter for counts/sums
      Property(name="updated_at", type="STRING"),
    ],
  ),
  Node(
    name="Entry",
    description="Ledger entry representing the accounting interpretation of a business event. "
    "This is the journal entry — the translation of a transaction into accounting impact. "
    "Each entry independently balances (total debits = total credits) and has its own "
    "posting lifecycle. One transaction can have multiple entries (posting, reversal, adjustment).",
    properties=[
      Property(name="identifier", type="STRING", is_primary_key=True),
      Property(name="uri", type="STRING"),
      Property(name="number", type="STRING"),  # Journal entry ID
      Property(name="memo", type="STRING"),  # Accounting description
      Property(
        name="posting_date", type="DATE"
      ),  # When it hits the books (may differ from transaction date)
      Property(name="type", type="STRING"),  # standard, adjusting, closing, reversing
      Property(name="status", type="STRING"),  # draft, posted, reversed
      Property(
        name="is_live", type="BOOLEAN"
      ),  # status IN ('posted','reversed') — landed; a reversed original keeps
      # its lines so the reversing entry that offsets it nets the pair to zero
      Property(
        name="reversal_of", type="STRING"
      ),  # Entry identifier this reverses (null if not a reversal)
      Property(
        name="provenance", type="STRING"
      ),  # entry origin: source_sync | ai_generated | manual_entry |
      # schedule_derived | system_computed | event_handler (ck_entries_provenance)
      Property(name="updated_at", type="STRING"),
    ],
  ),
  Node(
    name="LineItem",
    description="Individual debit or credit within a ledger entry. Each line item hits "
    "a specific account. The line items within an entry must balance.",
    properties=[
      Property(name="identifier", type="STRING", is_primary_key=True),
      Property(name="uri", type="STRING"),
      Property(name="description", type="STRING"),
      Property(name="debit_amount", type="DOUBLE"),
      Property(name="credit_amount", type="DOUBLE"),
      Property(
        name="has_dimensions", type="BOOLEAN"
      ),  # True if line item has dimensional breakdowns
      Property(
        name="dimension_count", type="INT64"
      ),  # Number of dimensional qualifiers (0=no dimensions)
      Property(
        name="is_live", type="BOOLEAN"
      ),  # denormalized parent Entry.is_live (parent status IN ('posted','reversed'))
      Property(name="updated_at", type="STRING"),
    ],
  ),
]

TRANSACTION_RELATIONSHIPS = [
  # Entity → Entity: a graph is a reporting group, and its parent owns the
  # subsidiaries that keep their books in it.
  Relationship(
    name="ENTITY_OWNS_ENTITY",
    from_node="Entity",
    to_node="Entity",
    description="Group parent owns a subsidiary whose books are in the same graph",
    properties=[],
  ),
  Relationship(
    name="ENTITY_HAS_TRANSACTION",
    from_node="Entity",
    to_node="Transaction",
    description="Entity has financial transactions (business events)",
    properties=[],
  ),
  # Transaction → Entry (one-to-many: a transaction can produce multiple entries)
  Relationship(
    name="TRANSACTION_HAS_ENTRY",
    from_node="Transaction",
    to_node="Entry",
    description="Transaction produces ledger entries (posting, reversal, adjustment)",
    properties=[],
  ),
  # Entry → LineItem (one-to-many: each entry has balanced debit/credit lines)
  Relationship(
    name="ENTRY_HAS_LINE_ITEM",
    from_node="Entry",
    to_node="LineItem",
    description="Ledger entry contains line items (debits and credits that must balance)",
    properties=[],
  ),
  # Entry → Dimension (fund, trust account, product channel, etc.)
  Relationship(
    name="ENTRY_HAS_DIMENSION",
    from_node="Entry",
    to_node="Dimension",
    description="Ledger entry has dimensional qualifiers (fund, trust account, product channel)",
    properties=[],
  ),
  # Transaction → Dimension (source system, API endpoint, etc.)
  Relationship(
    name="TRANSACTION_HAS_DIMENSION",
    from_node="Transaction",
    to_node="Dimension",
    description="Transaction has dimensional qualifiers (source system, provenance)",
    properties=[],
  ),
  Relationship(
    name="LINE_ITEM_RELATES_TO_ELEMENT",
    from_node="LineItem",
    to_node="Element",
    description="Line item maps to XBRL element for reporting",
    properties=[],
  ),
  # LineItem → Dimension relationship (department, class, location, project, etc.)
  Relationship(
    name="LINE_ITEM_HAS_DIMENSION",
    from_node="LineItem",
    to_node="Dimension",
    description="Line item has dimensional qualifiers (department, class, location, project)",
    properties=[],
  ),
  # Entry → Structure provenance (closing entries derived from schedules)
  Relationship(
    name="ENTRY_FROM_SCHEDULE",
    from_node="Entry",
    to_node="Structure",
    description="Closing entry was derived from a schedule structure",
    properties=[],
  ),
  # ── McCarthy bridge ──────────────────────────────────────────────────
  # Event → Transaction (REA: accounting derived from economic events).
  # OLTP source: transactions.triggered_by_event_id.
  Relationship(
    name="EVENT_TRIGGERS_TRANSACTION",
    from_node="Event",
    to_node="Transaction",
    description="REA bridge — the GL Transaction this Event triggered. Materialized "
    "from transactions.triggered_by_event_id; the edge exists only for transactions "
    "originating from an Event (manual-only transactions have no event).",
    properties=[],
  ),
]

# ============================================================================
# LINEAGE SECTION (where a fact came from)
# Used by: Entity graphs. A fact a tenant holds was read from a document, and
# that is an edge, so a ratio walks back to the place on the page each of its
# inputs was read. (What a fact was made from is FACT_DERIVED_FROM_FACT, in
# the reporting section: the SEC repository holds derived facts as well.)
# ============================================================================

LINEAGE_NODES = [
  Node(
    name="SourceDocument",
    description="A document facts were read from (a PDF report, a workbook): "
    "its address, once, for every fact read from it.",
    properties=[
      Property(name="identifier", type="STRING", is_primary_key=True),
      Property(name="uri", type="STRING"),
    ],
  ),
]

LINEAGE_RELATIONSHIPS = [
  Relationship(
    name="FACT_READ_FROM_DOCUMENT",
    from_node="Fact",
    to_node="SourceDocument",
    description="Where in a document the fact was read: the page (from 1, the "
    "document's own count) and the box around the printed value, as fractions "
    "of the page from its top-left corner as displayed (x0, y0 the top-left of "
    "the box, x1, y1 its bottom-right). locator is the whole source link. page "
    "and the box are null where the source names no place.",
    properties=[
      Property(name="page", type="INT64"),
      Property(name="x0", type="DOUBLE"),
      Property(name="y0", type="DOUBLE"),
      Property(name="x1", type="DOUBLE"),
      Property(name="y1", type="DOUBLE"),
      Property(name="locator", type="STRING"),
    ],
  ),
]

# ============================================================================
# CONTEXT-AWARE LOADING
# ============================================================================


class RoboLedgerContext:
  """Selects the node and relationship subset a given context can populate."""

  SEC_REPOSITORY = "sec_repository"
  FULL_ACCOUNTING = "full_accounting"
  TRANSACTION_ONLY = "transaction_only"
  REPORTING_ONLY = "reporting_only"

  @classmethod
  def get_nodes_for_context(cls, context: str) -> list[Node]:
    """Get appropriate nodes based on context"""
    if context == cls.SEC_REPOSITORY or context == cls.REPORTING_ONLY:
      return REPORTING_NODES
    elif context == cls.FULL_ACCOUNTING:
      return REPORTING_NODES + LINEAGE_NODES + TRANSACTION_NODES
    elif context == cls.TRANSACTION_ONLY:
      # Some use cases might only need GL
      return TRANSACTION_NODES
    else:
      return REPORTING_NODES + LINEAGE_NODES + TRANSACTION_NODES

  @classmethod
  def get_relationships_for_context(cls, context: str) -> list[Relationship]:
    """Get appropriate relationships based on context"""
    if context == cls.SEC_REPOSITORY or context == cls.REPORTING_ONLY:
      return REPORTING_RELATIONSHIPS
    elif context == cls.FULL_ACCOUNTING:
      return REPORTING_RELATIONSHIPS + LINEAGE_RELATIONSHIPS + TRANSACTION_RELATIONSHIPS
    elif context == cls.TRANSACTION_ONLY:
      return TRANSACTION_RELATIONSHIPS
    else:
      return REPORTING_RELATIONSHIPS + LINEAGE_RELATIONSHIPS + TRANSACTION_RELATIONSHIPS

  @classmethod
  def get_table_names_for_context(cls, context: str) -> set[str]:
    """Get node table names for a given context (useful for filtering)"""
    nodes = cls.get_nodes_for_context(context)
    return {node.name for node in nodes}

  @classmethod
  def get_all_table_names_for_context(
    cls, context: str, include_base: bool = True
  ) -> dict[str, str]:
    """Get all table names (nodes + relationships) for a context.

    IMPORTANT: Returns tables in dependency order - ALL nodes first, then ALL
    relationships. This ensures foreign key constraints are satisfied during
    materialization (nodes must exist before relationships can reference them).

    Maps table name to entity type ("nodes" or "relationships"), ordered base
    nodes, extension nodes, base relationships, extension relationships.
    """
    from ..base import (
      BASE_NODES,
      BASE_RELATIONSHIPS,
      REPORTING_ONLY_EXCLUDED_NODES,
      REPORTING_ONLY_EXCLUDED_RELATIONSHIPS,
      REPOSITORY_ONLY_NODES,
      REPOSITORY_ONLY_RELATIONSHIPS,
    )

    tables: dict[str, str] = {}

    ext_nodes = cls.get_nodes_for_context(context)
    ext_relationships = cls.get_relationships_for_context(context)

    # Must match what ContextAwareSchemaLoader builds (see base.py exclusions).
    reporting_only = context in (cls.SEC_REPOSITORY, cls.REPORTING_ONLY)
    excluded_nodes = REPORTING_ONLY_EXCLUDED_NODES if reporting_only else frozenset()
    excluded_rels = (
      REPORTING_ONLY_EXCLUDED_RELATIONSHIPS if reporting_only else frozenset()
    )

    # Add ALL nodes first (base nodes before extension nodes)
    if include_base:
      for node in BASE_NODES:
        if node.name not in excluded_nodes:
          tables[node.name] = "nodes"

    repository = include_base and context == cls.SEC_REPOSITORY
    if repository:
      for node in REPOSITORY_ONLY_NODES:
        tables[node.name] = "nodes"

    for node in ext_nodes:
      tables[node.name] = "nodes"

    # Then add ALL relationships (base before extension)
    if include_base:
      for rel in BASE_RELATIONSHIPS:
        if rel.name not in excluded_rels:
          tables[rel.name] = "relationships"
    if repository:
      for rel in REPOSITORY_ONLY_RELATIONSHIPS:
        tables[rel.name] = "relationships"

    for rel in ext_relationships:
      tables[rel.name] = "relationships"

    return tables


# ============================================================================
# EXTENSION DEFINITION
# ============================================================================

# Default to full accounting system for entity graphs
EXTENSION_NODES = REPORTING_NODES + LINEAGE_NODES + TRANSACTION_NODES
EXTENSION_RELATIONSHIPS = (
  REPORTING_RELATIONSHIPS + LINEAGE_RELATIONSHIPS + TRANSACTION_RELATIONSHIPS
)

__all__ = [
  # Full schema (default)
  "EXTENSION_NODES",
  "EXTENSION_RELATIONSHIPS",
  # Section-specific exports
  "REPORTING_NODES",
  "REPORTING_RELATIONSHIPS",
  "TRANSACTION_NODES",
  "TRANSACTION_RELATIONSHIPS",
  # Context-aware loading
  "RoboLedgerContext",
]
