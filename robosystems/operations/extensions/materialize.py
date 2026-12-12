"""Extensions materialization: PostgreSQL OLTP -> DuckDB staging -> LadybugDB.

DuckDB's ``postgres_scanner`` shapes each OLTP table into a graph-shaped staging
table on the instance that holds the graph, then streams it into LadybugDB over
Arrow. Order is a correctness constraint: ``NODE_TABLES`` before
``RELATIONSHIP_TABLES``, each ordered so an edge's endpoints are staged first.
"""

import asyncio
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING
from urllib.parse import urlparse

if TYPE_CHECKING:
  from robosystems.graph_api.client.client import GraphClient
  from robosystems.graph_api.core.ladybug.materialization_lock import (
    MaterializationLock,
  )

from robosystems.config.tuning import TuningConfig
from robosystems.logger import logger
from robosystems.operations.roboledger.entry_status import landed_is_live_sql
from robosystems.operations.roboledger.line_dimensions import (
  REPORT_DIMENSION_TYPES,
  REPORT_EXPLICIT_DIMENSION,
  REPORT_TYPED_DIMENSION,
)
from robosystems.security.error_handling import redact_connection_secrets

# How long ``materialize`` waits for the per-graph lock before giving up.
_LOCK_ACQUIRE_TIMEOUT_SECONDS = 5


class MaterializationLockError(RuntimeError):
  """The per-graph materialization lock could not be taken, or lapsed mid-run.

  Fails closed: the run is retryable, while an unlocked double-writer silently
  duplicates edges (edge tables have no primary key).
  """


# Association types the graph renderer needs. Anything omitted exists in OLTP
# but is invisible to the graph (dropping `mapping` empties every report).
#   presentation     — rendering hierarchies on Reporting Style structures
#   mapping          — CoA → rs-gaap projection
#   calculation      — XBRL rollup arcs
#   general-special  — IS-A inheritance
#   equivalence      — FAC ↔ rs-gaap bridge
#   definition       — XBRL definition arcs (dimensions, hypercubes)
#   derivation       — derived-from arcs
# `has-part` (the cm:Debit/cm:Credit arcs earlier schedules carry) is left
# out: nothing in the graph reads it.
_MATERIALIZED_ASSOCIATION_TYPES: tuple[str, ...] = (
  "presentation",
  "mapping",
  "calculation",
  "general-special",
  "equivalence",
  "definition",
  "derivation",
)
_REPORT_DIMENSION_TYPES_SQL = (
  "(" + ", ".join(f"'{t}'" for t in sorted(REPORT_DIMENSION_TYPES)) + ")"
)
_MATERIALIZED_ASSOCIATION_TYPES_SQL = (
  "(" + ", ".join(f"'{t}'" for t in _MATERIALIZED_ASSOCIATION_TYPES) + ")"
)


@dataclass
class MaterializeResult:
  """Result of a ledger materialization run."""

  graph_id: str
  status: str = "success"
  tables_staged: list[str] = field(default_factory=list)
  tables_materialized: list[str] = field(default_factory=list)
  total_rows: int = 0
  duration_ms: float = 0
  errors: list[str] = field(default_factory=list)
  # Set when a maintenance pause refused the start: planned, not a failure.
  paused_until: datetime | None = None


NODE_TABLES = [
  "Entity",
  "Element",
  # REA primitives
  "Agent",
  "Event",
  "Transaction",
  "Entry",
  "LineItem",
  "Dimension",
  "Structure",
  "Association",
  "Trait",
  # Reporting layer
  "Taxonomy",
  "Report",
  "Period",
  "Unit",
  "Fact",
  "FactSet",
  "SourceDocument",
  # Investor layer
  "Portfolio",
  "Security",
  "Position",
]

RELATIONSHIP_TABLES = [
  # REA edges
  "ENTITY_HAS_AGENT",
  "ENTITY_HAS_EVENT",
  "EVENT_INVOLVES_AGENT",
  "EVENT_AFFECTS_RESOURCE",
  "EVENT_OBLIGATED_BY_EVENT",
  "EVENT_DISCHARGES_EVENT",
  "EVENT_REPLACES_EVENT",
  # roboledger transaction edges
  "ENTITY_OWNS_ENTITY",
  "ENTITY_HAS_TRANSACTION",
  "EVENT_TRIGGERS_TRANSACTION",
  "TRANSACTION_HAS_ENTRY",
  "ENTRY_HAS_LINE_ITEM",
  "LINE_ITEM_RELATES_TO_ELEMENT",
  "STRUCTURE_HAS_ASSOCIATION",
  "ASSOCIATION_HAS_FROM_ELEMENT",
  "ASSOCIATION_HAS_TO_ELEMENT",
  "ELEMENT_HAS_TRAIT",
  "TRANSACTION_HAS_DIMENSION",
  "ENTRY_HAS_DIMENSION",
  "LINE_ITEM_HAS_DIMENSION",
  "ENTRY_FROM_SCHEDULE",
  # A received report's breakdowns: the axis and member each one names
  "DIMENSION_HAS_AXIS_ELEMENT",
  "DIMENSION_HAS_MEMBER_ELEMENT",
  # Base ontology — entity ↔ taxonomy
  "ENTITY_HAS_TAXONOMY",
  "TAXONOMY_EXTENDS_TAXONOMY",
  # Reporting layer
  "STRUCTURE_HAS_TAXONOMY",
  "ENTITY_HAS_REPORT",
  "REPORT_USES_TAXONOMY",
  "REPORT_HAS_FACT",
  "FACT_HAS_ELEMENT",
  "FACT_HAS_PERIOD",
  "FACT_HAS_UNIT",
  "FACT_HAS_ENTITY",
  "FACT_HAS_DIMENSION",
  "STRUCTURE_HAS_FACT_SET",
  "REPORT_HAS_FACT_SET",
  "FACT_SET_CONTAINS_FACT",
  # Where a fact came from
  "FACT_READ_FROM_DOCUMENT",
  "FACT_DERIVED_FROM_FACT",
  # Investor layer
  "ENTITY_HAS_PORTFOLIO",
  "PORTFOLIO_HAS_POSITION",
  "POSITION_IN_SECURITY",
  "ENTITY_ISSUES_SECURITY",
]

# Owning extension per table; a non-base table is materialized only when its
# extension is enabled, since otherwise its graph table doesn't exist. An edge
# belongs to its more specific endpoint's extension.
# RoboLedger's reporting tables (reports and their facts) are one section of
# its schema, carried by every graph that can receive a report: a ledger
# authors them, an investor graph is sent them.
REPORTING_SECTION = "reporting"
RECEIVING_EXTENSIONS = frozenset({"roboledger", "roboinvestor"})

TABLE_EXTENSIONS: dict[str, str] = {
  # ── Nodes ────────────────────────────────────────────────────────────
  "Entity": "base",
  "Element": "base",
  "Dimension": "base",
  "Structure": "base",
  "Association": "base",
  "Trait": "base",
  "Taxonomy": "base",
  "Period": "base",
  "Unit": "base",
  # REA primitives
  "Agent": "base",
  "Event": "base",
  # roboledger nodes
  "Transaction": "roboledger",
  "Entry": "roboledger",
  "LineItem": "roboledger",
  "Report": REPORTING_SECTION,
  "Fact": REPORTING_SECTION,
  "FactSet": REPORTING_SECTION,
  "SourceDocument": REPORTING_SECTION,
  # roboinvestor nodes
  "Portfolio": "roboinvestor",
  "Security": "roboinvestor",
  "Position": "roboinvestor",
  # ── Relationships ────────────────────────────────────────────────────
  # Base ontology edges
  "ENTITY_HAS_TAXONOMY": "base",
  "TAXONOMY_EXTENDS_TAXONOMY": "base",
  "STRUCTURE_HAS_TAXONOMY": "base",
  "STRUCTURE_HAS_ASSOCIATION": "base",
  "ASSOCIATION_HAS_FROM_ELEMENT": "base",
  "ASSOCIATION_HAS_TO_ELEMENT": "base",
  "ELEMENT_HAS_TRAIT": "base",
  # REA edges
  "ENTITY_HAS_AGENT": "base",
  "ENTITY_HAS_EVENT": "base",
  "DIMENSION_HAS_AXIS_ELEMENT": "base",
  "DIMENSION_HAS_MEMBER_ELEMENT": "base",
  "EVENT_INVOLVES_AGENT": "base",
  "EVENT_AFFECTS_RESOURCE": "base",
  "EVENT_OBLIGATED_BY_EVENT": "base",
  "EVENT_DISCHARGES_EVENT": "base",
  "EVENT_REPLACES_EVENT": "base",
  # roboledger edges
  "ENTITY_OWNS_ENTITY": "roboledger",
  "ENTITY_HAS_TRANSACTION": "roboledger",
  "EVENT_TRIGGERS_TRANSACTION": "roboledger",
  "TRANSACTION_HAS_ENTRY": "roboledger",
  "ENTRY_HAS_LINE_ITEM": "roboledger",
  "LINE_ITEM_RELATES_TO_ELEMENT": "roboledger",
  "TRANSACTION_HAS_DIMENSION": "roboledger",
  "ENTRY_HAS_DIMENSION": "roboledger",
  "LINE_ITEM_HAS_DIMENSION": "roboledger",
  "ENTRY_FROM_SCHEDULE": "roboledger",
  "ENTITY_HAS_REPORT": REPORTING_SECTION,
  "REPORT_USES_TAXONOMY": REPORTING_SECTION,
  "REPORT_HAS_FACT": REPORTING_SECTION,
  "FACT_HAS_ELEMENT": REPORTING_SECTION,
  "FACT_HAS_PERIOD": REPORTING_SECTION,
  "FACT_HAS_UNIT": REPORTING_SECTION,
  "FACT_HAS_ENTITY": REPORTING_SECTION,
  "FACT_HAS_DIMENSION": REPORTING_SECTION,
  "STRUCTURE_HAS_FACT_SET": REPORTING_SECTION,
  "REPORT_HAS_FACT_SET": REPORTING_SECTION,
  "FACT_SET_CONTAINS_FACT": REPORTING_SECTION,
  "FACT_READ_FROM_DOCUMENT": REPORTING_SECTION,
  "FACT_DERIVED_FROM_FACT": REPORTING_SECTION,
  # roboinvestor edges
  "ENTITY_HAS_PORTFOLIO": "roboinvestor",
  "PORTFOLIO_HAS_POSITION": "roboinvestor",
  "POSITION_IN_SECURITY": "roboinvestor",
  "ENTITY_ISSUES_SECURITY": "roboinvestor",
}


def _filter_tables_for_extensions(
  tables: list[str], enabled_extensions: set[str]
) -> list[str]:
  """Tables whose owning extension is enabled; base and unknown tables always pass.

  Unknown tables are kept so a typo fails loud instead of being skipped.
  """
  effective = set(enabled_extensions) | {"base"}
  if effective & RECEIVING_EXTENSIONS:
    effective.add(REPORTING_SECTION)
  return [t for t in tables if TABLE_EXTENSIONS.get(t, "base") in effective]


# Schema tables this pipeline deliberately skips.
_UNMATERIALIZED_TABLES: frozenset[str] = frozenset(
  {
    # Written only by SEC XBRL ingestion
    "Label",
    "Reference",
    "Classification",
    "ELEMENT_HAS_LABEL",
    "ELEMENT_HAS_REFERENCE",
    "TAXONOMY_HAS_LABEL",
    "TAXONOMY_HAS_REFERENCE",
    "ASSOCIATION_HAS_CLASSIFICATION",
    # roboinvestor schema-declared, OLTP not yet wired
    "Trade",
    "Benchmark",
    "MarketData",
    "PORTFOLIO_HAS_TRADE",
    "TRADE_INVOLVES_SECURITY",
    "TRADE_CREATES_POSITION",
    "PORTFOLIO_BENCHMARKED_AGAINST",
    "SECURITY_HAS_MARKET_DATA",
  }
)


def _get_all_extension_schema_tables() -> set[str]:
  """Node and relationship names across the roboledger and roboinvestor schemas."""
  from robosystems.schemas.loader import get_contextual_schema_loader

  tables: set[str] = set()
  for ext_name in ("roboledger", "roboinvestor"):
    loader = get_contextual_schema_loader("application", ext_name)
    tables |= set(loader.nodes.keys())
    tables |= set(loader.relationships.keys())
  return tables


def validate_materializer_against_schema() -> None:
  """Raise if the materializer's table lists have drifted from the schemas.

  Catches a schema table not wired in, a wired table no schema declares, and a
  wired table missing from TABLE_EXTENSIONS. Run as a test-time check.
  """
  schema_tables = _get_all_extension_schema_tables()
  materializer_tables = set(NODE_TABLES) | set(RELATIONSHIP_TABLES)

  missing_from_materializer = (
    schema_tables - materializer_tables - _UNMATERIALIZED_TABLES
  )
  stale_in_materializer = materializer_tables - schema_tables
  missing_extension_mapping = materializer_tables - set(TABLE_EXTENSIONS.keys())

  errors: list[str] = []

  if missing_from_materializer:
    errors.append(
      f"Schema declares tables the extensions materializer does not handle: "
      f"{sorted(missing_from_materializer)}.\n"
      f"  Fix: add an entry to NODE_TABLES or RELATIONSHIP_TABLES, a mapping "
      f"in TABLE_EXTENSIONS, and a SQL generator in _staging_sql(). If the "
      f"table is populated only via SEC XBRL ingestion (not extensions "
      f"OLTP), add it to _UNMATERIALIZED_TABLES instead."
    )

  if stale_in_materializer:
    errors.append(
      f"Materializer references tables not declared in any extension schema: "
      f"{sorted(stale_in_materializer)}.\n"
      f"  Fix: these were probably removed from a schema file — delete them "
      f"from NODE_TABLES/RELATIONSHIP_TABLES, TABLE_EXTENSIONS, and "
      f"_staging_sql() too."
    )

  if missing_extension_mapping:
    errors.append(
      f"Materializer tables without TABLE_EXTENSIONS mapping: "
      f"{sorted(missing_extension_mapping)}.\n"
      f"  Fix: add each to TABLE_EXTENSIONS with the owning extension name "
      f"('base', 'roboledger', or 'roboinvestor')."
    )

  if errors:
    raise RuntimeError(
      "Extensions materializer is out of sync with the schema layer:\n\n"
      + "\n\n".join(errors)
    )


_warned_scan_fallback = False


def build_postgres_connstr() -> str:
  """Connection string for ``postgres_scan()`` against the extensions database.

  The scanner runs inside the Graph API process, so the host must be reachable
  from there and the login is handed to that instance: the read-only scan
  login where one is configured, else this process's own
  ``EXTENSIONS_DATABASE_URL``.
  """
  global _warned_scan_fallback
  from robosystems.config import env

  url = env.get_extensions_scan_database_url()
  if not url:
    if env.is_production() or env.is_staging():
      if not _warned_scan_fallback:
        logger.warning(
          "No read-only scan login is configured; staging scans use the "
          "application's database login"
        )
        _warned_scan_fallback = True
    url = env.EXTENSIONS_DATABASE_URL
  parsed = urlparse(url)

  host = parsed.hostname or "localhost"
  port = parsed.port or 5432
  user = parsed.username or "postgres"
  password = parsed.password or "postgres"
  dbname = parsed.path.lstrip("/").split("?")[0] or "extensions"

  connstr = f"dbname={dbname} user={user} password={password} host={host} port={port}"

  return connstr


def _is_currency_sql(unit: str) -> str:
  """A stored unit that is an ISO 4217 code: three upper-case letters, the
  same test the export bundle applies."""
  return f"(length({unit}) = 3 AND {unit} = upper({unit}))"


def _unit_measure_sql(unit: str) -> str:
  """The XBRL measure for a stored unit: currencies under ``iso4217``,
  ``shares`` and ``pure`` under ``xbrli``, anything else (``days``) as stored.
  A divided unit (``USD/shares``) is each side's measure, divided."""

  def one(part: str) -> str:
    return (
      f"CASE WHEN {_is_currency_sql(part)} THEN 'iso4217:' || {part} "
      f"WHEN {part} IN ('shares', 'pure') THEN 'xbrli:' || {part} "
      f"ELSE {part} END"
    )

  over, under = f"split_part({unit}, '/', 1)", f"split_part({unit}, '/', 2)"
  return (
    f"CASE WHEN position('/' IN {unit}) > 0 "
    f"THEN ({one(over)}) || '/' || ({one(under)}) "
    f"ELSE ({one(unit)}) END"
  )


def _group_parent_id(graph_id: str) -> str:
  """The tenant's group parent, which owns the single-entity fanouts. A graph
  with no entity yet keeps the provisioning id, so its fanouts stay empty."""
  from robosystems.db.extensions import extensions_session
  from robosystems.operations.roboledger.entity_scope import (
    NoEntityError,
    resolve_entity_id,
  )

  try:
    with extensions_session(graph_id) as session:
      return resolve_entity_id(session)
  except NoEntityError:
    return f"entity_{graph_id}"


async def _resolve_group_parent(graph_id: str) -> str:
  try:
    return await asyncio.to_thread(_group_parent_id, graph_id)
  except Exception as exc:
    raise RuntimeError(f"Group parent lookup failed: {exc}") from exc


def _sql_literal(value: str) -> str:
  """``value`` escaped for the inside of a single-quoted DuckDB literal."""
  return value.replace("'", "''")


def _staging_sql(graph_id: str, entity_id: str, connstr: str) -> dict[str, str]:
  """``{table_name: CREATE TABLE SQL}`` for every node and relationship table.

  Each statement builds a DuckDB table from ``postgres_scan()`` whose columns
  match the graph schema exactly, ready to COPY into LadybugDB.
  """
  # Every value below lands inside a single-quoted SQL literal.
  graph_id = _sql_literal(graph_id)
  entity_id = _sql_literal(entity_id)
  c = _sql_literal(connstr)  # shorthand for SQL interpolation
  s = graph_id  # tenant schema name in the extensions database
  # `is_live` includes a `reversed` original: its reversal only nets to zero
  # if both halves are summed. Shared predicate with the OLTP reads.
  entry_is_live = landed_is_live_sql("status")
  lineitem_is_live = landed_is_live_sql("e.status")

  tables: dict[str, str] = {}

  # ── Node Tables ──────────────────────────────────────────────────────

  # Entity: minimal row so ENTITY_HAS_TRANSACTION relationships can reference it
  tables["Entity"] = f"""
    CREATE OR REPLACE TABLE Entity AS
    SELECT
      id                              AS identifier,
      uri,
      NULL::VARCHAR                   AS scheme,
      cik,
      ticker,
      exchange,
      name,
      legal_name,
      industry,
      entity_type,
      sic,
      sic_description,
      category,
      state_of_incorporation,
      -- The year end is the fiscal calendar's: the month before it starts.
      (
        SELECT strftime(
          last_day(make_date(2001, ((fc.fiscal_year_start_month + 10) % 12) + 1, 1)),
          '%m-%d'
        )
        FROM postgres_scan('{c}', '{s}', 'fiscal_calendar') fc
        WHERE fc.entity_id = e.id
      )                               AS fiscal_year_end,
      tax_id,
      lei,
      phone,
      website,
      status,
      is_parent,
      parent_entity_id,
      CAST(created_at AS VARCHAR)     AS created_at,
      CAST(updated_at AS VARCHAR)     AS updated_at
    FROM postgres_scan('{c}', '{s}', 'entities') e
  """

  # Forecast (scenario_id set) facts and fact sets stay OLTP-only: the graph
  # has no scenario discriminator, so they would blend plan into history.
  # Every projection reading `facts` goes through this derived table, and
  # every `fact_sets` projection filters `scenario_id IS NULL`. A set a
  # reopen retracted is history the graph never shows.
  actual_facts = (
    f"(SELECT f.* FROM postgres_scan('{c}', '{s}', 'facts') f "
    f"LEFT JOIN postgres_scan('{c}', '{s}', 'fact_sets') sfs "
    f"ON sfs.id = f.fact_set_id "
    f"WHERE sfs.scenario_id IS NULL AND sfs.retracted_at IS NULL)"
  )

  is_abstract = "(e.is_abstract OR e.element_type = 'abstract' OR e.is_placeholder)"
  is_monetary = (
    f"(NOT {is_abstract} AND COALESCE(e.item_type = 'monetary', e.is_monetary))"
  )
  tables["Element"] = f"""
    CREATE OR REPLACE TABLE Element AS
    SELECT
      e.id                            AS identifier,
      -- The stored qname is the identity: OLTP keeps it unique across the
      -- graph, so a sibling entity's chart (`coa-<slug>:4000`) and a tenant
      -- extension concept (`cadence:X`, no code) stay distinct here too. The
      -- prefixed code covers only rows stored without a qname.
      COALESCE(
        e.qname,
        CASE
          WHEN e.external_source = 'quickbooks' THEN 'qb:' || e.code
          WHEN e.external_source = 'xero' THEN 'xero:' || e.code
          WHEN e.external_source = 'plaid' THEN 'plaid:' || e.code
          WHEN e.external_source = 'netsuite' THEN 'ns:' || e.code
          WHEN e.source NOT IN ('native', 'import', 'system') THEN e.code
          ELSE 'rl:' || e.code
        END
      )                               AS qname,
      e.name,
      e.description,
      e.item_type                     AS item_type,
      -- A balance belongs to monetary concepts only; the column itself is
      -- NOT NULL, so text blocks and counts carry a default 'debit' in OLTP.
      CASE WHEN {is_monetary} THEN e.balance_type END AS balance,
      {is_abstract}                   AS is_abstract,
      false                           AS is_dimension_item,
      false                           AS is_domain_member,
      false                           AS is_hypercube_item,
      COALESCE(e.item_type = 'integer', false)  AS is_integer,
      -- Untyped (NULL item_type) falls back to is_monetary, the rule the
      -- holon export follows too.
      (NOT {is_abstract}) AND COALESCE(
        e.item_type NOT IN ('string', 'text_block', 'date', 'boolean'),
        e.is_monetary
      )                               AS is_numeric,
      COALESCE(e.item_type = 'shares', false)   AS is_shares,
      false                           AS is_fraction,
      COALESCE(e.item_type = 'text_block', false) AS is_textblock,
      e.uri                           AS uri,
      e.substitution_group            AS substitution_group,
      e.period_type                   AS period_type,
      NULL::VARCHAR                   AS type,
      NULL::VARCHAR                   AS canonical_concept,
      NULL::DOUBLE                    AS canonical_confidence,
      NULL::FLOAT[384]                AS embedding
    FROM postgres_scan('{c}', '{s}', 'elements') e
    -- An inactive account (a QuickBooks account marked inactive, a retired
    -- element) still carries the history posted to it.
    WHERE e.is_active = true
      OR e.id IN (SELECT element_id FROM postgres_scan('{c}', '{s}', 'line_items'))
      OR e.id IN (SELECT element_id FROM {actual_facts})
  """

  tables["Trait"] = f"""
    CREATE OR REPLACE TABLE "Trait" AS
    SELECT
      id          AS identifier,
      category    AS category,
      type        AS type,
      source      AS source,
      confidence  AS confidence
    FROM postgres_scan('{c}', '{s}', 'traits')
  """

  # ── REA primitives ──────────────────────────────────────────────────
  # JSONB columns are not projected. Event.amount converts cents to major
  # units, like Transaction.amount.

  tables["Agent"] = f"""
    CREATE OR REPLACE TABLE "Agent" AS
    SELECT
      id                              AS identifier,
      NULL::VARCHAR                   AS uri,
      agent_type,
      name,
      legal_name,
      -- Counterparty tax IDs reach the graph as last-4 only (Entity.tax_id
      -- is the filer's public EIN and stays verbatim).
      CASE WHEN coalesce(tax_id, '') = '' THEN NULL
           ELSE '***' || right(tax_id, 4) END AS tax_id,
      registration_number,
      duns,
      lei,
      email,
      phone,
      source,
      external_id,
      is_active,
      is_1099_recipient,
      CAST(created_at AS VARCHAR)     AS created_at,
      CAST(updated_at AS VARCHAR)     AS updated_at
    FROM postgres_scan('{c}', '{s}', 'agents')
  """

  tables["Event"] = f"""
    CREATE OR REPLACE TABLE "Event" AS
    SELECT
      id                              AS identifier,
      NULL::VARCHAR                   AS uri,
      event_type,
      event_category,
      event_class,
      event_action,
      resource_type,
      CAST(occurred_at AS VARCHAR)    AS occurred_at,
      CAST(effective_at AS VARCHAR)   AS effective_at,
      status,
      (status NOT IN ('voided', 'superseded')) AS is_live,
      source,
      external_id,
      external_url,
      CAST(amount AS DOUBLE) / 100.0  AS amount,
      currency,
      description,
      CAST(created_at AS VARCHAR)     AS created_at,
      created_by
    FROM postgres_scan('{c}', '{s}', 'events')
  """

  tables["Transaction"] = f"""
    CREATE OR REPLACE TABLE "Transaction" AS
    SELECT
      id                              AS identifier,
      NULL::VARCHAR                   AS uri,
      number,
      CAST(amount AS DOUBLE) / 100.0  AS amount,
      description,
      date,
      reference_number,
      type,
      currency,
      merchant_name,
      category,
      CASE WHEN status = 'pending' THEN true ELSE false END AS pending,
      (status <> 'void')              AS is_live,
      CAST(updated_at AS VARCHAR)     AS updated_at
    FROM postgres_scan('{c}', '{s}', 'transactions')
  """

  tables["Entry"] = f"""
    CREATE OR REPLACE TABLE Entry AS
    SELECT
      id                              AS identifier,
      NULL::VARCHAR                   AS uri,
      number,
      memo,
      posting_date,
      type,
      status,
      {entry_is_live} AS is_live,
      reversal_of,
      provenance,
      CAST(updated_at AS VARCHAR)     AS updated_at
    FROM postgres_scan('{c}', '{s}', 'entries')
  """

  # is_live is denormalized from the parent Entry so aggregations anchored at
  # LineItem need not traverse back. entry_id is NOT NULL, so the join drops
  # no rows.
  tables["LineItem"] = f"""
    CREATE OR REPLACE TABLE LineItem AS
    SELECT
      li.id                                      AS identifier,
      NULL::VARCHAR                              AS uri,
      li.description,
      CAST(li.debit_amount AS DOUBLE) / 100.0    AS debit_amount,
      CAST(li.credit_amount AS DOUBLE) / 100.0   AS credit_amount,
      COALESCE(lid.n, 0) > 0                     AS has_dimensions,
      COALESCE(lid.n, 0)::BIGINT                 AS dimension_count,
      {lineitem_is_live} AS is_live,
      CAST(li.updated_at AS VARCHAR)             AS updated_at
    FROM postgres_scan('{c}', '{s}', 'line_items') li
    JOIN postgres_scan('{c}', '{s}', 'entries') e ON e.id = li.entry_id
    LEFT JOIN (
      SELECT line_item_id, COUNT(*) AS n
      FROM postgres_scan('{c}', '{s}', 'line_item_dimensions')
      GROUP BY line_item_id
    ) lid ON lid.line_item_id = li.id
  """

  # Every member, retired ones too: the lines that carry one keep their edge.
  # A received report's breakdown reads as the SEC graph's Dimension does: the
  # axis and the member by local name, their URIs, and whether the member is
  # one the taxonomy lists or a name the reporter gave. A management
  # dimension keeps its axis and value as they are.
  report_dimension = f"dimension_type IN {_REPORT_DIMENSION_TYPES_SQL}"
  tables["Dimension"] = f"""
    CREATE OR REPLACE TABLE Dimension AS
    SELECT
      id                              AS identifier,
      CASE WHEN {report_dimension}
           THEN regexp_replace(metadata->>'axis', '^[^:]*:', '')
           ELSE dimension_type END    AS axis,
      CASE WHEN {report_dimension}
           THEN COALESCE(
             regexp_replace(metadata->>'member', '^[^:]*:', ''),
             metadata->>'typed_value')
           ELSE value END             AS member,
      dimension_type,
      CASE WHEN {report_dimension}
           THEN metadata->>'axis_uri' END  AS axis_uri,
      -- A typed member has no URI; the SEC graph carries its name here.
      CASE WHEN {report_dimension}
           THEN COALESCE(metadata->>'member_uri', metadata->>'typed_value')
           END                        AS member_uri,
      NULL::VARCHAR                   AS type,
      dimension_type = '{REPORT_EXPLICIT_DIMENSION}'  AS is_explicit,
      dimension_type = '{REPORT_TYPED_DIMENSION}'     AS is_typed
    FROM postgres_scan('{c}', '{s}', 'dimensions')
  """

  # Structure: synthetic CoA + seed reporting structures (IS, BS, CF)
  tables["Structure"] = f"""
    CREATE OR REPLACE TABLE Structure AS
    -- Synthetic Chart of Accounts structure
    SELECT
      '{graph_id}_coa'                AS identifier,
      NULL::VARCHAR                   AS uri,
      NULL::VARCHAR                   AS network_uri,
      'Chart of Accounts'             AS definition,
      '000001'                        AS number,
      'ChartOfAccounts'               AS type,
      'Chart of Accounts'             AS name,
      'ChartOfAccounts'               AS canonical_type,
      1.0::DOUBLE                     AS canonical_confidence,
      NULL::FLOAT[384]                AS embedding
    UNION ALL
    -- Seed reporting structures (income_statement, balance_sheet)
    SELECT
      id                              AS identifier,
      NULL::VARCHAR                   AS uri,
      NULL::VARCHAR                   AS network_uri,
      description                     AS definition,
      NULL::VARCHAR                   AS number,
      block_type                  AS type,
      name,
      block_type                  AS canonical_type,
      1.0::DOUBLE                     AS canonical_confidence,
      NULL::FLOAT[384]                AS embedding
    FROM postgres_scan('{c}', '{s}', 'structures')
    -- Exclude only the real chart_of_accounts structure — the synthetic
    -- '{graph_id}_coa' node above stands in for it. coa_mapping IS
    -- materialized so the curated 'mapping' associations (CoA -> rs-gaap)
    -- have a valid parent Structure; excluding it left every
    -- STRUCTURE_HAS_ASSOCIATION edge with a dangling FK, failing the whole
    -- (transactional) COPY and leaving the table empty.
    WHERE block_type NOT IN ('chart_of_accounts')
      AND is_active = true
  """

  # Association: CoA parent-child pairs + seed presentation associations
  tables["Association"] = f"""
    CREATE OR REPLACE TABLE Association AS
    -- CoA parent-child hierarchy
    SELECT
      child.id || '_assoc'            AS identifier,
      'parent-child'                  AS arcrole,
      CAST(ROW_NUMBER() OVER (
        PARTITION BY child.parent_id ORDER BY child.code
      ) AS DOUBLE)                    AS order_value,
      'presentation'                  AS association_type,
      NULL::DOUBLE                    AS weight,
      NULL::VARCHAR                   AS root,
      NULL::VARCHAR                   AS preferred_label
    FROM postgres_scan('{c}', '{s}', 'elements') child
    INNER JOIN postgres_scan('{c}', '{s}', 'elements') parent
      ON child.parent_id = parent.id
    WHERE child.parent_id IS NOT NULL
      AND child.is_active = true
    UNION ALL
    -- Seed reporting associations (structure hierarchies)
    SELECT
      id                              AS identifier,
      COALESCE(arcrole, 'parent-child') AS arcrole,
      order_value,
      association_type,
      weight,
      NULL::VARCHAR                   AS root,
      NULL::VARCHAR                   AS preferred_label
    FROM postgres_scan('{c}', '{s}', 'associations')
    -- See _MATERIALIZED_ASSOCIATION_TYPES for the curated list.
    WHERE association_type IN {_MATERIALIZED_ASSOCIATION_TYPES_SQL}
  """

  # ── Relationship Tables ──────────────────────────────────────────────

  # A group parent to each subsidiary it holds. Linked counterparties are
  # other graphs' companies and have no parent here.
  tables["ENTITY_OWNS_ENTITY"] = f"""
    CREATE OR REPLACE TABLE ENTITY_OWNS_ENTITY AS
    SELECT
      parent_entity_id                AS src,
      id                              AS dst
    FROM postgres_scan('{c}', '{s}', 'entities')
    WHERE parent_entity_id IS NOT NULL
      AND source <> 'linked'
  """

  # Each row hangs off the entity whose books it is in. A row from before
  # rows carried one is the group parent's.
  tables["ENTITY_HAS_TRANSACTION"] = f"""
    CREATE OR REPLACE TABLE ENTITY_HAS_TRANSACTION AS
    SELECT
      COALESCE(entity_id, '{entity_id}') AS src,
      id                              AS dst
    FROM postgres_scan('{c}', '{s}', 'transactions')
  """

  tables["TRANSACTION_HAS_ENTRY"] = f"""
    CREATE OR REPLACE TABLE TRANSACTION_HAS_ENTRY AS
    SELECT
      transaction_id                  AS src,
      id                              AS dst
    FROM postgres_scan('{c}', '{s}', 'entries')
    WHERE transaction_id IS NOT NULL
  """

  tables["ENTRY_HAS_LINE_ITEM"] = f"""
    CREATE OR REPLACE TABLE ENTRY_HAS_LINE_ITEM AS
    SELECT
      entry_id                        AS src,
      id                              AS dst
    FROM postgres_scan('{c}', '{s}', 'line_items')
  """

  tables["LINE_ITEM_RELATES_TO_ELEMENT"] = f"""
    CREATE OR REPLACE TABLE LINE_ITEM_RELATES_TO_ELEMENT AS
    SELECT
      id                              AS src,
      element_id                      AS dst
    FROM postgres_scan('{c}', '{s}', 'line_items')
  """

  tables["STRUCTURE_HAS_ASSOCIATION"] = f"""
    CREATE OR REPLACE TABLE STRUCTURE_HAS_ASSOCIATION AS
    -- CoA structure → CoA associations
    SELECT
      '{graph_id}_coa'                AS src,
      child.id || '_assoc'            AS dst
    FROM postgres_scan('{c}', '{s}', 'elements') child
    WHERE child.parent_id IS NOT NULL
      AND child.is_active = true
    UNION ALL
    -- Seed structures → seed associations
    SELECT
      structure_id                    AS src,
      id                              AS dst
    FROM postgres_scan('{c}', '{s}', 'associations')
    -- See _MATERIALIZED_ASSOCIATION_TYPES for the curated list.
    WHERE association_type IN {_MATERIALIZED_ASSOCIATION_TYPES_SQL}
      -- Drop edges whose structure was not materialized (e.g. inactive) so a
      -- single dangling FK can't fail the whole transactional COPY. Structure
      -- nodes are staged before this edge table, so the semi-join is valid.
      AND structure_id IN (SELECT identifier FROM Structure)
  """

  tables["ASSOCIATION_HAS_FROM_ELEMENT"] = f"""
    CREATE OR REPLACE TABLE ASSOCIATION_HAS_FROM_ELEMENT AS
    -- CoA associations
    SELECT
      child.id || '_assoc'            AS src,
      child.parent_id                 AS dst
    FROM postgres_scan('{c}', '{s}', 'elements') child
    WHERE child.parent_id IS NOT NULL
      AND child.is_active = true
    UNION ALL
    -- Seed associations
    SELECT
      id                              AS src,
      from_element_id                 AS dst
    FROM postgres_scan('{c}', '{s}', 'associations')
    -- See _MATERIALIZED_ASSOCIATION_TYPES for the curated list.
    WHERE association_type IN {_MATERIALIZED_ASSOCIATION_TYPES_SQL}
  """

  tables["ASSOCIATION_HAS_TO_ELEMENT"] = f"""
    CREATE OR REPLACE TABLE ASSOCIATION_HAS_TO_ELEMENT AS
    -- CoA associations
    SELECT
      child.id || '_assoc'            AS src,
      child.id                        AS dst
    FROM postgres_scan('{c}', '{s}', 'elements') child
    WHERE child.parent_id IS NOT NULL
      AND child.is_active = true
    UNION ALL
    -- Seed associations
    SELECT
      id                              AS src,
      to_element_id                   AS dst
    FROM postgres_scan('{c}', '{s}', 'associations')
    -- See _MATERIALIZED_ASSOCIATION_TYPES for the curated list.
    WHERE association_type IN {_MATERIALIZED_ASSOCIATION_TYPES_SQL}
  """

  tables["ELEMENT_HAS_TRAIT"] = f"""
    CREATE OR REPLACE TABLE ELEMENT_HAS_TRAIT AS
    SELECT
      element_id                      AS src,
      trait_id                        AS dst
    FROM postgres_scan('{c}', '{s}', 'element_traits')
    -- Drop rows referencing an element/trait that was not materialized so a
    -- single dangling FK can't fail the whole transactional COPY. Element and
    -- Trait nodes are staged before this edge table.
    WHERE element_id IN (SELECT identifier FROM Element)
      AND trait_id IN (SELECT identifier FROM "Trait")
  """

  # Dimension junction tables (empty until dimensions are tagged)
  tables["TRANSACTION_HAS_DIMENSION"] = f"""
    CREATE OR REPLACE TABLE TRANSACTION_HAS_DIMENSION AS
    SELECT
      transaction_id                  AS src,
      dimension_id                    AS dst
    FROM postgres_scan('{c}', '{s}', 'transaction_dimensions')
  """

  tables["ENTRY_HAS_DIMENSION"] = f"""
    CREATE OR REPLACE TABLE ENTRY_HAS_DIMENSION AS
    SELECT
      entry_id                        AS src,
      dimension_id                    AS dst
    FROM postgres_scan('{c}', '{s}', 'entry_dimensions')
  """

  tables["LINE_ITEM_HAS_DIMENSION"] = f"""
    CREATE OR REPLACE TABLE LINE_ITEM_HAS_DIMENSION AS
    SELECT
      line_item_id                    AS src,
      dimension_id                    AS dst
    FROM postgres_scan('{c}', '{s}', 'line_item_dimensions')
  """

  # The elements a received report's breakdown names. Guarded like the other
  # element edges: the ids ride in metadata, with no FK behind them.
  tables["DIMENSION_HAS_AXIS_ELEMENT"] = f"""
    CREATE OR REPLACE TABLE DIMENSION_HAS_AXIS_ELEMENT AS
    SELECT
      id                              AS src,
      metadata->>'axis_element_id'    AS dst
    FROM postgres_scan('{c}', '{s}', 'dimensions')
    WHERE {report_dimension}
      AND (metadata->>'axis_element_id') IN (SELECT identifier FROM Element)
  """

  tables["DIMENSION_HAS_MEMBER_ELEMENT"] = f"""
    CREATE OR REPLACE TABLE DIMENSION_HAS_MEMBER_ELEMENT AS
    SELECT
      id                              AS src,
      metadata->>'member_element_id'  AS dst
    FROM postgres_scan('{c}', '{s}', 'dimensions')
    WHERE {report_dimension}
      AND (metadata->>'member_element_id') IN (SELECT identifier FROM Element)
  """

  tables["ENTRY_FROM_SCHEDULE"] = f"""
    CREATE OR REPLACE TABLE ENTRY_FROM_SCHEDULE AS
    SELECT
      id                              AS src,
      source_structure_id             AS dst
    FROM postgres_scan('{c}', '{s}', 'entries')
    WHERE source_structure_id IS NOT NULL
  """

  # ── REA edges ────────────────────────────────────────────────────────
  # A counterparty is the group's, so every Agent hangs off the group parent;
  # an Event hangs off the entity it happened to.

  tables["ENTITY_HAS_AGENT"] = f"""
    CREATE OR REPLACE TABLE ENTITY_HAS_AGENT AS
    SELECT
      '{entity_id}'                   AS src,
      id                              AS dst
    FROM postgres_scan('{c}', '{s}', 'agents')
  """

  tables["ENTITY_HAS_EVENT"] = f"""
    CREATE OR REPLACE TABLE ENTITY_HAS_EVENT AS
    SELECT
      COALESCE(entity_id, '{entity_id}') AS src,
      id                              AS dst
    FROM postgres_scan('{c}', '{s}', 'events')
  """

  tables["EVENT_INVOLVES_AGENT"] = f"""
    CREATE OR REPLACE TABLE EVENT_INVOLVES_AGENT AS
    SELECT
      id                              AS src,
      agent_id                        AS dst
    FROM postgres_scan('{c}', '{s}', 'events')
    WHERE agent_id IS NOT NULL
  """

  tables["EVENT_AFFECTS_RESOURCE"] = f"""
    CREATE OR REPLACE TABLE EVENT_AFFECTS_RESOURCE AS
    SELECT
      id                              AS src,
      resource_element_id             AS dst
    FROM postgres_scan('{c}', '{s}', 'events')
    WHERE resource_element_id IS NOT NULL
  """

  tables["EVENT_OBLIGATED_BY_EVENT"] = f"""
    CREATE OR REPLACE TABLE EVENT_OBLIGATED_BY_EVENT AS
    SELECT
      id                              AS src,
      obligated_by_event_id           AS dst
    FROM postgres_scan('{c}', '{s}', 'events')
    WHERE obligated_by_event_id IS NOT NULL
  """

  tables["EVENT_DISCHARGES_EVENT"] = f"""
    CREATE OR REPLACE TABLE EVENT_DISCHARGES_EVENT AS
    SELECT
      id                              AS src,
      discharges_event_id             AS dst
    FROM postgres_scan('{c}', '{s}', 'events')
    WHERE discharges_event_id IS NOT NULL
  """

  tables["EVENT_REPLACES_EVENT"] = f"""
    CREATE OR REPLACE TABLE EVENT_REPLACES_EVENT AS
    SELECT
      id                              AS src,
      replaces_event_id               AS dst
    FROM postgres_scan('{c}', '{s}', 'events')
    WHERE replaces_event_id IS NOT NULL
  """

  # McCarthy bridge: the GL Transaction an Event triggered, if any.
  tables["EVENT_TRIGGERS_TRANSACTION"] = f"""
    CREATE OR REPLACE TABLE EVENT_TRIGGERS_TRANSACTION AS
    SELECT
      triggered_by_event_id           AS src,
      id                              AS dst
    FROM postgres_scan('{c}', '{s}', 'transactions')
    WHERE triggered_by_event_id IS NOT NULL
  """

  # ── Reporting Layer ────────────────────────────────────────────────────

  tables["Taxonomy"] = f"""
    CREATE OR REPLACE TABLE Taxonomy AS
    SELECT
      id                              AS identifier,
      namespace_uri                   AS uri,
      name,
      version,
      namespace_uri                   AS namespace,
      description,
      taxonomy_type
    FROM postgres_scan('{c}', '{s}', 'taxonomies')
  """

  tables["Report"] = f"""
    CREATE OR REPLACE TABLE Report AS
    SELECT
      id                              AS identifier,
      NULL::VARCHAR                   AS uri,
      name,
      NULL::VARCHAR                   AS accession_number,
      NULL::VARCHAR                   AS form,
      CAST(last_generated AS VARCHAR) AS filing_date,
      CAST(period_end AS VARCHAR)     AS report_date,
      NULL::VARCHAR                   AS acceptance_date,
      false                           AS is_inline_xbrl,
      NULL::VARCHAR                   AS xbrl_processor_version,
      true                            AS processed,
      CASE WHEN generation_status = 'failed' THEN true ELSE false END AS failed,
      CAST(updated_at AS VARCHAR)     AS updated_at,
      NULL::INT                       AS fiscal_year_focus,
      NULL::VARCHAR                   AS fiscal_period_focus,
      NULL::INT                       AS fiscal_year_end_month
    FROM postgres_scan('{c}', '{s}', 'reports')
    WHERE generation_status = 'published'
  """

  # An instant has no start. Facts store it three ways (NULL, the end date,
  # or the report window's start); keying on the stored value would split one
  # date into up to three Period nodes. Period and FACT_HAS_PERIOD share this
  # key, so a fact and its period still join.
  period_start = "CASE WHEN period_type = 'instant' THEN NULL ELSE period_start END"
  period_key = (
    f"md5(COALESCE(CAST({period_start} AS VARCHAR), 'null') "
    "|| '_' || CAST(period_end AS VARCHAR) || '_' || period_type)"
  )

  tables["Period"] = f"""
    CREATE OR REPLACE TABLE Period AS
    SELECT DISTINCT
      {period_key}
                                      AS identifier,
      NULL::VARCHAR                   AS uri,
      CAST({period_start} AS VARCHAR) AS start_date,
      CAST(period_end AS VARCHAR)     AS end_date,
      EXTRACT(YEAR FROM period_end)::INT AS calendar_year,
      NULL::VARCHAR                   AS calendar_quarter,
      CASE
        WHEN {period_start} IS NOT NULL
        THEN (period_end - {period_start} + 1)::INT
        ELSE 0
      END                             AS days_in_period,
      period_type,
      CASE
        WHEN period_type = 'instant' THEN NULL
        WHEN period_start IS NULL THEN NULL
        WHEN (period_end - period_start) BETWEEN 80 AND 100 THEN 'quarterly'
        WHEN (period_end - period_start) BETWEEN 170 AND 190 THEN 'semi_annual'
        WHEN (period_end - period_start) BETWEEN 260 AND 280 THEN 'nine_months'
        WHEN (period_end - period_start) BETWEEN 350 AND 380 THEN 'annual'
        ELSE 'other'
      END                             AS duration_type,
      NULL::VARCHAR                   AS calendar_period_key
    FROM {actual_facts} f
  """

  # Units come from the facts actually present (numeric facts only — XBRL
  # nonNumeric facts carry no unit). The UNION'd static USD row keeps the
  # legacy ``unit_usd`` node present even for fact-less graphs.
  # One node per identifier: two filers' own units can differ only in case
  # (``brand``, ``Brand``), and the identifier is lowered.
  tables["Unit"] = f"""
    CREATE OR REPLACE TABLE Unit AS
    SELECT
      identifier,
      min(uri)                        AS uri,
      min(measure)                    AS measure,
      min(value)                      AS value,
      NULL::VARCHAR                   AS numerator_uri,
      NULL::VARCHAR                   AS denominator_uri
    FROM (
      SELECT DISTINCT
        'unit_' || lower(unit)        AS identifier,
        {_unit_measure_sql("unit")}   AS uri,
        {_unit_measure_sql("unit")}   AS measure,
        unit                          AS value
      FROM {actual_facts} f
      WHERE fact_type = 'Numeric'
      UNION
      SELECT 'unit_usd', 'iso4217:USD', 'iso4217:USD', 'USD'
    )
    GROUP BY identifier
  """

  # decimals: a currency amount with none stated is cents, the ledger's own
  # precision; another unit's precision is unknown, so it stays NULL, as do
  # nonNumeric facts.
  tables["Fact"] = f"""
    CREATE OR REPLACE TABLE Fact AS
    SELECT
      f.id                            AS identifier,
      NULL::VARCHAR                   AS uri,
      COALESCE(f.string_value, CAST(f.value AS VARCHAR)) AS value,
      f.value                         AS numeric_value,
      f.fact_type                     AS fact_type,
      CASE WHEN f.fact_type = 'Numeric' AND {_is_currency_sql("f.unit")}
           THEN COALESCE(f.decimals, '2')
           ELSE f.decimals END        AS decimals,
      f.value_type                    AS value_type,
      f.content_type                  AS content_type,
      -- Derived, not hardcoded. It read `false` / `0` for every fact while
      -- four graph read paths filter consolidated totals on exactly this
      -- column, so the contract they rely on was being satisfied by the
      -- scenario exclusion upstream rather than by the flag itself. Nothing
      -- is dimensioned in OLTP today except scenario facts, which the
      -- exclusion drops — so this changes no output. It changes what
      -- happens when something dimensioned does reach the graph: the
      -- filters start working instead of silently passing everything.
      COALESCE(fd.n, 0) > 0           AS has_dimensions,
      COALESCE(fd.n, 0)::BIGINT       AS dimension_count
    FROM {actual_facts} f
    LEFT JOIN (
      SELECT fact_id, COUNT(*) AS n
      FROM postgres_scan('{c}', '{s}', 'fact_dimensions')
      GROUP BY fact_id
    ) fd ON fd.fact_id = f.id
  """

  # Where a fact was read. A fact someone read from a document carries a
  # source link in its provenance: the document's address, then a fragment
  # naming the page and the box around the printed value
  # (`report.pdf#page=9&box=0.79,0.57,0.83,0.58`). A link is an address with
  # `://`, or anything with a page fragment; other notes (`Reclass:Q3`, a
  # filing named by its hash) are not places and get no edge. A document is
  # its address without the query string, so a signed link neither splits one
  # document into many nor puts its signature in the graph.
  read_facts = f"""(
    SELECT f.id, json_extract_string(CAST(f.provenance AS VARCHAR), '$.basis_note') AS locator
    FROM {actual_facts} f
    WHERE f.provenance IS NOT NULL
      AND regexp_matches(
        json_extract_string(CAST(f.provenance AS VARCHAR), '$.basis_note'),
        '^[A-Za-z][A-Za-z0-9+.-]*://[^ ]+$|^[^ #]+#(.*&)?page=[0-9]+'
      )
  )"""
  document_uri = "regexp_extract(locator, '^[^#?]+')"
  document_id = f"'doc_' || md5({document_uri})"
  box = "string_split(regexp_extract(locator, '[#&]box=([0-9.,eE+-]+)', 1), ',')"

  tables["SourceDocument"] = f"""
    CREATE OR REPLACE TABLE SourceDocument AS
    SELECT DISTINCT
      {document_id}                   AS identifier,
      {document_uri}                  AS uri
    FROM {read_facts}
  """

  tables["FACT_READ_FROM_DOCUMENT"] = f"""
    CREATE OR REPLACE TABLE FACT_READ_FROM_DOCUMENT AS
    SELECT
      id                              AS src,
      {document_id}                   AS dst,
      TRY_CAST(NULLIF(regexp_extract(locator, '[#&]page=([0-9]+)', 1), '') AS BIGINT) AS page,
      TRY_CAST({box}[1] AS DOUBLE)    AS x0,
      TRY_CAST({box}[2] AS DOUBLE)    AS y0,
      TRY_CAST({box}[3] AS DOUBLE)    AS x1,
      TRY_CAST({box}[4] AS DOUBLE)    AS y1,
      locator
    FROM {read_facts}
  """

  # What a fact was made from: the ids its provenance names, each with the
  # weight it entered at where the fact is a sum.
  tables["FACT_DERIVED_FROM_FACT"] = f"""
    CREATE OR REPLACE TABLE FACT_DERIVED_FROM_FACT AS
    SELECT src, dst, weight, computation, formula
    FROM (
      SELECT
        f.id                          AS src,
        unnest(from_json(json_extract(CAST(f.provenance AS VARCHAR), '$.source_fact_ids'), '["VARCHAR"]')) AS dst,
        unnest(from_json(json_extract(CAST(f.provenance AS VARCHAR), '$.source_weights'), '["DOUBLE"]'))  AS weight,
        COALESCE(
          json_extract_string(CAST(f.provenance AS VARCHAR), '$.computation'),
          json_extract_string(CAST(f.provenance AS VARCHAR), '$.rule')
        )                             AS computation,
        json_extract_string(CAST(f.provenance AS VARCHAR), '$.formula') AS formula
      FROM {actual_facts} f
      WHERE f.provenance IS NOT NULL
        AND json_array_length(json_extract(CAST(f.provenance AS VARCHAR), '$.source_fact_ids')) > 0
    )
    WHERE dst IS NOT NULL
      AND dst IN (SELECT af.id FROM {actual_facts} af)
  """

  tables["FactSet"] = f"""
    CREATE OR REPLACE TABLE FactSet AS
    SELECT
      id                              AS identifier,
      COALESCE(factset_type, '')      AS factset_type,
      COALESCE(CAST(provenance AS VARCHAR), '')  AS provenance
    FROM postgres_scan('{c}', '{s}', 'fact_sets')
    WHERE scenario_id IS NULL AND retracted_at IS NULL
  """

  # ── Base Ontology Relationships (Entity ↔ Taxonomy) ────────────────────

  tables["ENTITY_HAS_TAXONOMY"] = f"""
    CREATE OR REPLACE TABLE ENTITY_HAS_TAXONOMY AS
    SELECT
      entity_id                       AS src,
      taxonomy_id                     AS dst,
      is_primary,
      basis,
      COALESCE(CAST(effective_from AS VARCHAR), '')  AS effective_from,
      COALESCE(CAST(effective_to AS VARCHAR), '')    AS effective_to,
      COALESCE(adoption_context, '')  AS adoption_context
    FROM postgres_scan('{c}', '{s}', 'entity_taxonomies')
  """

  tables["TAXONOMY_EXTENDS_TAXONOMY"] = f"""
    CREATE OR REPLACE TABLE TAXONOMY_EXTENDS_TAXONOMY AS
    SELECT
      id                              AS src,
      parent_taxonomy_id              AS dst,
      COALESCE(extension_type, '')    AS extension_type,
      COALESCE(CAST(effective_date AS VARCHAR), '')  AS effective_date
    FROM postgres_scan('{c}', '{s}', 'taxonomies')
    WHERE parent_taxonomy_id IS NOT NULL
  """

  # ── Reporting Relationships ────────────────────────────────────────────

  tables["STRUCTURE_HAS_TAXONOMY"] = f"""
    CREATE OR REPLACE TABLE STRUCTURE_HAS_TAXONOMY AS
    SELECT
      id                              AS src,
      taxonomy_id                     AS dst
    FROM postgres_scan('{c}', '{s}', 'structures')
    WHERE taxonomy_id IS NOT NULL
      AND block_type NOT IN ('chart_of_accounts', 'coa_mapping')
      AND is_active = true
  """

  # The entity a report was generated for is the one its fact sets carry,
  # the earliest deciding (`entity_scope.report_entity_id`).
  report_entity = f"""(
      SELECT report_id, entity_id
      FROM postgres_scan('{c}', '{s}', 'fact_sets')
      WHERE report_id IS NOT NULL AND entity_id IS NOT NULL
        AND scenario_id IS NULL
      QUALIFY row_number() OVER (
        PARTITION BY report_id ORDER BY created_at, id
      ) = 1
    )"""

  tables["ENTITY_HAS_REPORT"] = f"""
    CREATE OR REPLACE TABLE ENTITY_HAS_REPORT AS
    -- Native reports (no source_graph_id) belong to the entity they were
    -- generated for; one with no facts yet is the group parent's
    SELECT
      COALESCE(own.entity_id, '{entity_id}') AS src,
      rd.id                           AS dst
    FROM postgres_scan('{c}', '{s}', 'reports') rd
    LEFT JOIN {report_entity} own ON own.report_id = rd.id
    WHERE rd.generation_status = 'published'
      AND rd.source_graph_id IS NULL
    UNION ALL
    -- Shared reports belong to the linked entity for their source company:
    -- the row keyed to that company, else the one from before rows were
    -- keyed. A report with no facts to name the company takes the sending
    -- graph's row.
    SELECT
      e.id                            AS src,
      rd.id                           AS dst
    FROM postgres_scan('{c}', '{s}', 'reports') rd
    LEFT JOIN {report_entity} sent ON sent.report_id = rd.id
    JOIN postgres_scan('{c}', '{s}', 'entities') e
      ON e.source = 'linked'
      AND (e.metadata->>'source_graph_id') = rd.source_graph_id
      AND ((e.metadata->>'source_entity_id') = sent.entity_id
           OR (e.metadata->>'source_entity_id') IS NULL
           OR sent.entity_id IS NULL)
    WHERE rd.generation_status = 'published'
      AND rd.source_graph_id IS NOT NULL
    QUALIFY row_number() OVER (
      PARTITION BY rd.id
      ORDER BY
        ((e.metadata->>'source_entity_id') IS NOT DISTINCT FROM sent.entity_id)
          DESC,
        e.id
    ) = 1
  """

  # Inner-joined to `taxonomies` for the same reason as `FACT_HAS_ELEMENT`:
  # `reports.taxonomy_id` has no FK, and a shared report's taxonomy may not
  # have travelled.
  tables["REPORT_USES_TAXONOMY"] = f"""
    CREATE OR REPLACE TABLE REPORT_USES_TAXONOMY AS
    SELECT
      r.id                            AS src,
      r.taxonomy_id                   AS dst
    FROM postgres_scan('{c}', '{s}', 'reports') r
    JOIN postgres_scan('{c}', '{s}', 'taxonomies') t
      ON t.id = r.taxonomy_id
    WHERE r.generation_status = 'published'
  """

  tables["REPORT_HAS_FACT"] = f"""
    CREATE OR REPLACE TABLE REPORT_HAS_FACT AS
    SELECT
      fs.report_id                    AS src,
      f.id                            AS dst
    FROM postgres_scan('{c}', '{s}', 'facts') f
    JOIN postgres_scan('{c}', '{s}', 'fact_sets') fs
      ON fs.id = f.fact_set_id
    WHERE fs.report_id IS NOT NULL
      AND fs.scenario_id IS NULL
      AND fs.retracted_at IS NULL
      -- Report nodes are published reports only; staged before this table.
      AND fs.report_id IN (SELECT identifier FROM Report)
  """

  # Inner-joined to `elements` on purpose: `facts.element_id` has no FK, and
  # one dangling edge would make LadybugDB reject the table, failing the
  # whole blue/green build. Drop the edge instead.
  tables["FACT_HAS_ELEMENT"] = f"""
    CREATE OR REPLACE TABLE FACT_HAS_ELEMENT AS
    SELECT
      f.id                            AS src,
      f.element_id                    AS dst
    FROM {actual_facts} f
    JOIN postgres_scan('{c}', '{s}', 'elements') e
      ON e.id = f.element_id
  """

  tables["FACT_HAS_PERIOD"] = f"""
    CREATE OR REPLACE TABLE FACT_HAS_PERIOD AS
    SELECT
      id                              AS src,
      {period_key}
                                      AS dst
    FROM {actual_facts} f
  """

  # XBRL nonNumeric facts carry no unitRef — numeric facts only.
  tables["FACT_HAS_UNIT"] = f"""
    CREATE OR REPLACE TABLE FACT_HAS_UNIT AS
    SELECT
      id                              AS src,
      'unit_' || lower(unit)          AS dst
    FROM {actual_facts} f
    WHERE fact_type = 'Numeric'
  """

  # A scenario's facts are not in Fact, so their scenario tag has no edge.
  tables["FACT_HAS_DIMENSION"] = f"""
    CREATE OR REPLACE TABLE FACT_HAS_DIMENSION AS
    SELECT
      fd.fact_id                      AS src,
      fd.dimension_id                 AS dst
    FROM postgres_scan('{c}', '{s}', 'fact_dimensions') fd
    WHERE fd.fact_id IN (SELECT identifier FROM Fact)
      AND fd.dimension_id IN (SELECT identifier FROM Dimension)
  """

  tables["FACT_HAS_ENTITY"] = f"""
    CREATE OR REPLACE TABLE FACT_HAS_ENTITY AS
    -- Native facts, report-owned or not (close stamps, schedules and metrics
    -- have no report): entity_id references a local entity directly
    SELECT
      rf.id                           AS src,
      rf.entity_id                    AS dst
    FROM {actual_facts} rf
    JOIN postgres_scan('{c}', '{s}', 'entities') en
      ON en.id = rf.entity_id
    LEFT JOIN postgres_scan('{c}', '{s}', 'fact_sets') fs
      ON fs.id = rf.fact_set_id
    LEFT JOIN postgres_scan('{c}', '{s}', 'reports') rd
      ON fs.report_id = rd.id
    WHERE rd.source_graph_id IS NULL
    UNION ALL
    -- Shared facts: remap entity_id to the linked entity on this graph
    SELECT
      rf.id                           AS src,
      e.id                            AS dst
    FROM postgres_scan('{c}', '{s}', 'facts') rf
    JOIN postgres_scan('{c}', '{s}', 'fact_sets') fs
      ON fs.id = rf.fact_set_id
    JOIN postgres_scan('{c}', '{s}', 'reports') rd
      ON fs.report_id = rd.id
    JOIN postgres_scan('{c}', '{s}', 'entities') e
      ON e.source = 'linked'
      AND (e.metadata->>'source_graph_id') = rd.source_graph_id
      AND ((e.metadata->>'source_entity_id') = rf.entity_id
           OR (e.metadata->>'source_entity_id') IS NULL)
    WHERE rd.source_graph_id IS NOT NULL
      AND fs.scenario_id IS NULL
      AND fs.retracted_at IS NULL
    -- One edge per fact: the keyed row over a row from before the key.
    QUALIFY row_number() OVER (
      PARTITION BY rf.id
      ORDER BY ((e.metadata->>'source_entity_id') IS NULL), e.id
    ) = 1
  """

  tables["STRUCTURE_HAS_FACT_SET"] = f"""
    CREATE OR REPLACE TABLE STRUCTURE_HAS_FACT_SET AS
    SELECT
      structure_id                    AS src,
      id                              AS dst
    FROM postgres_scan('{c}', '{s}', 'fact_sets')
    WHERE structure_id IS NOT NULL
      AND scenario_id IS NULL
      AND retracted_at IS NULL
  """

  tables["REPORT_HAS_FACT_SET"] = f"""
    CREATE OR REPLACE TABLE REPORT_HAS_FACT_SET AS
    SELECT
      report_id                       AS src,
      id                              AS dst
    FROM postgres_scan('{c}', '{s}', 'fact_sets')
    WHERE report_id IS NOT NULL
      AND scenario_id IS NULL
      AND retracted_at IS NULL
      -- Report nodes are published reports only; staged before this table.
      AND report_id IN (SELECT identifier FROM Report)
  """

  tables["FACT_SET_CONTAINS_FACT"] = f"""
    CREATE OR REPLACE TABLE FACT_SET_CONTAINS_FACT AS
    SELECT
      fact_set_id                     AS src,
      id                              AS dst
    FROM {actual_facts} f
    WHERE fact_set_id IS NOT NULL
  """

  # ── Investor Layer ─────────────────────────────────────────────────────

  tables["Portfolio"] = f"""
    CREATE OR REPLACE TABLE Portfolio AS
    SELECT
      id                              AS identifier,
      name,
      description,
      strategy,
      inception_date,
      base_currency
    FROM postgres_scan('{c}', '{s}', 'portfolios')
  """

  tables["Security"] = f"""
    CREATE OR REPLACE TABLE Security AS
    SELECT
      sec.id                          AS identifier,
      sec.name,
      sec.security_type,
      sec.security_subtype,
      sec.is_active,
      NULL::VARCHAR                   AS ticker,
      NULL::VARCHAR                   AS figi,
      -- The security's own column first: it carries the investor's declared
      -- cross-graph intent from the moment the security is created, whereas the
      -- entity join only resolves once `_ensure_linked_entity` has run. Reading
      -- the join alone materialized NULL for every security still awaiting its
      -- handshake — exactly the pre-association state the design turns on.
      COALESCE(
        sec.source_graph_id,
        e.metadata->>'source_graph_id'
      )                               AS source_graph_id
    FROM postgres_scan('{c}', '{s}', 'securities') sec
    LEFT JOIN postgres_scan('{c}', '{s}', 'entities') e
      ON sec.entity_id = e.id
    -- An active position keeps its security in the graph; is_active marks it
    -- retired. Same position set as POSITION_IN_SECURITY.
    WHERE sec.is_active = true
      OR sec.id IN (
        SELECT security_id FROM postgres_scan('{c}', '{s}', 'positions')
        WHERE status = 'active'
      )
  """

  tables["Position"] = f"""
    CREATE OR REPLACE TABLE Position AS
    SELECT
      id                              AS identifier,
      quantity,
      quantity_type,
      CAST(cost_basis AS DOUBLE) / 100.0  AS cost_basis,
      CASE WHEN current_value IS NOT NULL
        THEN CAST(current_value AS DOUBLE) / 100.0
        ELSE NULL
      END                             AS current_value,
      currency,
      acquisition_date,
      status
    FROM postgres_scan('{c}', '{s}', 'positions')
    WHERE status = 'active'
  """

  tables["PORTFOLIO_HAS_POSITION"] = f"""
    CREATE OR REPLACE TABLE PORTFOLIO_HAS_POSITION AS
    SELECT
      portfolio_id                    AS src,
      id                              AS dst,
      NULL::DOUBLE                    AS allocation_percentage
    FROM postgres_scan('{c}', '{s}', 'positions')
    WHERE status = 'active'
  """

  tables["POSITION_IN_SECURITY"] = f"""
    CREATE OR REPLACE TABLE POSITION_IN_SECURITY AS
    SELECT
      id                              AS src,
      security_id                     AS dst
    FROM postgres_scan('{c}', '{s}', 'positions')
    WHERE status = 'active'
  """

  tables["ENTITY_ISSUES_SECURITY"] = f"""
    CREATE OR REPLACE TABLE ENTITY_ISSUES_SECURITY AS
    SELECT
      entity_id                       AS src,
      id                              AS dst
    FROM postgres_scan('{c}', '{s}', 'securities')
    WHERE entity_id IS NOT NULL
      AND is_active = true
  """

  tables["ENTITY_HAS_PORTFOLIO"] = f"""
    CREATE OR REPLACE TABLE ENTITY_HAS_PORTFOLIO AS
    SELECT
      entity_id                       AS src,
      id                              AS dst,
      COALESCE(ownership_type, '')    AS ownership_type
    FROM postgres_scan('{c}', '{s}', 'portfolios')
    WHERE entity_id IS NOT NULL
  """

  return tables


class ExtensionsMaterializer:
  """Materializes a graph's extensions OLTP schema into LadybugDB."""

  async def materialize(
    self,
    graph_id: str,
    entity_id: str | None = None,
    rebuild: bool = True,
    lock_token: str | None = None,
  ) -> MaterializeResult:
    """Stage from PostgreSQL, then materialize into the graph.

    ``graph_id`` is both the graph database and the tenant schema name;
    ``entity_id`` defaults to the group parent (``entity_scope``).

    An existing database takes the blue-green path: a WIP copy is built
    alongside the live graph and swapped in on success, so the live graph keeps
    serving queries and downtime is the length of a file rename. First-time
    creation builds in place. Both paths run under the per-graph
    materialization lock and fail closed if it cannot be taken. With
    ``lock_token`` the caller already holds that lock and the run adopts it;
    the caller releases it. Errors are collected on the result rather than
    raised — check ``status``.
    """
    from robosystems.graph_api.client.factory import get_graph_client

    start_time = time.time()
    result = MaterializeResult(graph_id=graph_id)

    try:
      client = await get_graph_client(graph_id=graph_id, operation_type="write")
    except Exception as e:
      logger.error(f"Failed to get graph client for {graph_id}: {e}")
      result.status = "error"
      result.errors.append(
        redact_connection_secrets(f"Graph client initialization failed: {e!s}")
      )
      result.duration_ms = (time.time() - start_time) * 1000
      return result

    # Per-instance busy signal so ASG refresh workflows wait rather than
    # cycling the node mid-rebuild. The per-graph lock is separate: it is
    # taken below and wraps both build paths.
    from robosystems.middleware.graph.instance_busy import (
      OP_KIND_EXTENSIONS_MATERIALIZE,
      begin_destructive_op,
      end_destructive_op,
    )
    from robosystems.middleware.graph.write_pause import GraphWritesPausedError

    busy_instance_id = client._instance_id or ""
    busy_lease = ""
    try:
      async with client:
        # A start refused by a maintenance pause holds no lease, and lands on
        # the result like any other error.
        busy_lease = await begin_destructive_op(
          busy_instance_id, OP_KIND_EXTENSIONS_MATERIALIZE
        )
        # One lock for both paths: a first build is as exposed to a
        # double-writer as a rebuild.
        if lock_token:
          lock = await self._adopt_lock(graph_id, lock_token)
        else:
          lock = await self._acquire_lock(graph_id)
        try:
          # Resolved under the lock, after the pause and lock gates, so a
          # refused start reports the refusal rather than a lookup.
          if not entity_id:
            entity_id = await _resolve_group_parent(graph_id)
          db_exists = await client.database_exists(graph_id)

          # The ledger is a full projection: copied in place into a populated
          # graph it collides on primary keys, whatever ``rebuild`` says.
          if db_exists:
            await self._materialize_blue_green(
              client, graph_id, entity_id, result, lock
            )
          else:
            await self._materialize_direct(
              client, graph_id, entity_id, rebuild, result, lock
            )
        finally:
          # A no-op if the lock lapsed under us (extend already cleared it).
          if not lock_token:
            await lock.release()
          await lock.aclose()

    except GraphWritesPausedError as e:
      logger.warning(f"Ledger materialization for {graph_id} deferred: {e}")
      result.status = "error"
      result.errors.append(str(e))
      result.paused_until = e.until
    except Exception as e:
      logger.error(f"Ledger materialization failed for {graph_id}: {e}", exc_info=True)
      result.status = "error"
      result.errors.append(redact_connection_secrets(str(e)))
    finally:
      await end_destructive_op(busy_instance_id, busy_lease)

    result.duration_ms = (time.time() - start_time) * 1000

    if result.status != "error":
      logger.info(
        f"Ledger materialization complete for {graph_id}: "
        f"{len(result.tables_materialized)} tables, "
        f"{result.total_rows} rows, "
        f"{result.duration_ms:.0f}ms"
      )

    return result

  async def _acquire_lock(self, graph_id: str) -> MaterializationLock:
    """Take the per-graph materialization lock, failing closed.

    Every failure mode raises ``MaterializationLockError`` — a lock held by
    another run, a Valkey outage, or the lock module failing to import. The
    message tells the two retryable causes apart so an operator reading the
    result knows whether to wait for the other run or look at Valkey.
    """
    try:
      from robosystems.config.valkey_registry import (
        ValkeyDatabase,
        create_async_redis_client,
      )
      from robosystems.graph_api.core.ladybug.materialization_lock import (
        MaterializationLock,
      )

      redis_client = create_async_redis_client(ValkeyDatabase.LOCKS)
      lock = MaterializationLock(redis_client, graph_id)
    except Exception as e:
      raise MaterializationLockError(
        f"Materialization lock service unavailable for {graph_id} "
        f"({e.__class__.__name__}: {e}); retry later"
      ) from e

    acquired = await lock.acquire(timeout_seconds=_LOCK_ACQUIRE_TIMEOUT_SECONDS)
    if acquired:
      return lock
    await lock.aclose()

    if lock.last_backend_error:
      raise MaterializationLockError(
        f"Materialization lock service unavailable for {graph_id} "
        f"({lock.last_backend_error}); retry later"
      )
    raise MaterializationLockError(
      f"Materialization lock for {graph_id} is held by another run; retry later"
    )

  async def _adopt_lock(self, graph_id: str, token: str) -> MaterializationLock:
    """Take over the lock the caller acquired, failing closed.

    The token must still be the stored one: a run that waited in the queue
    past the lock's TTL, or whose lock was taken by another run, refuses to
    write rather than run unlocked.
    """
    try:
      from robosystems.config.valkey_registry import (
        ValkeyDatabase,
        create_async_redis_client,
      )
      from robosystems.graph_api.core.ladybug.materialization_lock import (
        MaterializationLock,
      )

      redis_client = create_async_redis_client(ValkeyDatabase.LOCKS)
    except Exception as e:
      raise MaterializationLockError(
        f"Materialization lock service unavailable for {graph_id} "
        f"({e.__class__.__name__}: {e}); retry later"
      ) from e
    try:
      lock = await MaterializationLock.adopt(redis_client, graph_id, token)
    except Exception as e:
      await redis_client.aclose()
      raise MaterializationLockError(
        f"Materialization lock service unavailable for {graph_id} "
        f"({e.__class__.__name__}: {e}); retry later"
      ) from e
    if lock is None:
      await redis_client.aclose()
      raise MaterializationLockError(
        f"Materialization lock for {graph_id} is no longer held by this run "
        "(it lapsed or another run took it); retry later"
      )
    return lock

  async def _refresh_lock(self, lock: MaterializationLock | None) -> None:
    """Checkpoint: push the lock TTL out, or abort if the lock is no longer ours.

    Called once per table. A run longer than the TTL would otherwise lose the
    lock silently and carry a stale token into the swap while a second run
    builds against the same graph. A backend error here is tolerated — the key
    still has whatever TTL remains, and any competing acquire fails closed
    while the backend is down — but a token mismatch means the lock lapsed
    and someone else may hold it, so the run stops before it can swap.
    """
    if lock is None:
      return
    # The TTL must outlive the longest single step, or a table that is still
    # legitimately copying lets the lock lapse under it.
    step_seconds = max(
      TuningConfig.get_materialization_stage_timeout(),
      TuningConfig.get_materialization_copy_timeout(),
    )
    try:
      still_held = await lock.extend(
        ttl_seconds=max(lock.ttl_seconds, step_seconds + 300)
      )
    except Exception as e:
      logger.warning(f"Materialization lock extend failed for {lock.lock_key}: {e}")
      return
    if not still_held:
      raise MaterializationLockError(
        f"Materialization lock {lock.lock_key} lapsed mid-run (another run may "
        "now hold it); aborting before swap"
      )

  async def _materialize_direct(
    self,
    client: GraphClient,
    graph_id: str,
    entity_id: str,
    rebuild: bool,
    result: MaterializeResult,
    lock: MaterializationLock | None = None,
  ) -> None:
    """Build in place, for first-time creation.

    Unlike the blue-green path there is no fallback copy, so a staging error
    stops the run before COPY: loading what did stage would publish a graph
    missing whole tables. The graph stays stale, and the next run takes the
    blue-green path over the empty database.
    """
    await self._ensure_database(
      client, graph_id, rebuild, lock_token=lock.token if lock else None
    )

    connstr = build_postgres_connstr()

    # Only stage tables whose extension is enabled — the others have no
    # node/rel table in LadybugDB to materialize into.
    enabled_extensions = set(await self._get_graph_extensions(graph_id))

    staging_sql = _staging_sql(graph_id, entity_id, connstr)
    await self._stage_tables(
      client, graph_id, staging_sql, result, enabled_extensions, lock=lock
    )
    if result.status != "success":
      logger.warning(
        f"First build of {graph_id} stopped before COPY: "
        f"{len(result.errors)} staging error(s)"
      )
      return

    await self._materialize_tables(client, graph_id, result, lock=lock)

  async def _materialize_blue_green(
    self,
    client: GraphClient,
    graph_id: str,
    entity_id: str,
    result: MaterializeResult,
    lock: MaterializationLock | None = None,
  ) -> None:
    """Build ``{graph_id}-wip`` alongside the live graph and swap on success.

    The live graph serves queries throughout; downtime is the length of the
    file rename. Only a fully clean build is swapped in — a partial one is
    discarded so the last good graph stays active.

    ``lock`` is the per-graph materialization lock ``materialize`` already
    holds; its token is passed through to the WIP delete and the swap so the
    Graph API endpoints do not re-acquire it.
    """
    wip_id = f"{graph_id}-wip"

    logger.info(f"Blue-green materialization: building WIP {wip_id}")

    try:
      # A leftover WIP means a previous run died before cleanup.
      wip_exists = await client.database_exists(wip_id)
      if wip_exists:
        logger.info(f"Cleaning up leftover WIP database {wip_id}")
        await client.delete_database(
          wip_id, preserve_duckdb=True, lock_token=lock.token if lock else None
        )

      # is_subgraph exempts the WIP from the per-node max_databases cap: on a
      # dedicated single-database instance the live primary already fills the
      # quota, so the transient WIP would otherwise be rejected outright.
      await self._ensure_database(client, wip_id, rebuild=False, is_subgraph=True)

      # Only stage tables whose extension is enabled — the others have no
      # node/rel table in LadybugDB to materialize into.
      enabled_extensions = set(await self._get_graph_extensions(graph_id))

      # Staging writes into graph_id's DuckDB, so the WIP materializes with
      # source_graph_id pointing back at it.
      connstr = build_postgres_connstr()
      staging_sql = _staging_sql(graph_id, entity_id, connstr)
      await self._stage_tables(
        client, graph_id, staging_sql, result, enabled_extensions, lock=lock
      )

      await self._materialize_tables(
        client, wip_id, result, source_graph_id=graph_id, lock=lock
      )

      # Only a clean build ships. A 'partial' WIP — one where an edge table
      # failed to COPY — would swap in a ledger whose statements render empty,
      # so the last good graph stays active and staleness is left set to retry.
      if result.status == "success":
        # Last checkpoint before the swap: a lapsed lock aborts here rather
        # than carrying a stale token into the rename.
        await self._refresh_lock(lock)
        logger.info(f"Swapping WIP {wip_id} → active {graph_id}")
        await client.swap_database(graph_id, lock_token=lock.token if lock else None)
        logger.info(f"Blue-green swap complete for {graph_id}")
      else:
        logger.warning(
          f"Blue-green materialization {result.status} for {graph_id} "
          f"({len(result.errors)} errors), abandoning WIP (active graph untouched)"
        )
        try:
          await client.delete_database(
            wip_id, preserve_duckdb=True, lock_token=lock.token if lock else None
          )
        except Exception as cleanup_err:
          logger.warning(f"Failed to clean up WIP {wip_id} after errors: {cleanup_err}")

    except Exception as e:
      logger.error(f"Blue-green materialization failed for {graph_id}: {e}")
      try:
        wip_exists = await client.database_exists(wip_id)
        if wip_exists:
          await client.delete_database(
            wip_id, preserve_duckdb=True, lock_token=lock.token if lock else None
          )
      except Exception as cleanup_err:
        logger.warning(
          f"Failed to clean up WIP {wip_id} after blue-green failure: {cleanup_err}"
        )
      raise

  async def _ensure_database(
    self,
    client: GraphClient,
    graph_id: str,
    rebuild: bool,
    is_subgraph: bool = False,
    lock_token: str | None = None,
  ) -> None:
    """Ensure the LadybugDB database exists with the graph schema.

    ``is_subgraph=True`` tells the node to skip schema application, since the
    WIP inherits its schema from the source graph. Its exemption from the
    per-node max_databases cap comes from the ``-wip`` suffix, not from this
    flag — see ``counts_toward_capacity`` in the node's database manager — so
    the transient can be built alongside the live primary on a dedicated
    single-database instance while the primary still holds the slot.

    ``lock_token`` is the per-graph materialization lock this run already
    holds. A rebuild deletes the base name, and the node guards every delete
    with that lock (a base-name delete sweeps the graph's blue-green
    temporaries), so the token has to travel or the delete 409s against our
    own lock.
    """
    from robosystems.schemas.loader import get_contextual_schema_loader

    db_exists = await client.database_exists(graph_id)

    if rebuild and db_exists:
      logger.info(f"Rebuilding LadybugDB database for {graph_id}")
      await client.delete_database(
        graph_id, preserve_duckdb=True, lock_token=lock_token
      )
      db_exists = False

    if not db_exists:
      logger.info(f"Creating LadybugDB database for {graph_id}")
      await client.create_database(
        graph_id, schema_type="entity", is_subgraph=is_subgraph
      )

      extensions = await self._get_graph_extensions(graph_id)
      ddl_parts = []

      for ext_name in extensions:
        try:
          loader = get_contextual_schema_loader("application", ext_name)
          for node in loader.nodes.values():
            ddl_parts.append(node.to_cypher() + ";")
          for rel in loader.relationships.values():
            ddl_parts.append(rel.to_cypher() + ";")
          logger.info(f"Loaded {ext_name} schema for {graph_id}")
        except Exception as e:
          logger.warning(f"Could not load schema for extension '{ext_name}': {e}")

      if ddl_parts:
        schema_ddl = "\n".join(ddl_parts)
        await client.install_schema(graph_id=graph_id, custom_ddl=schema_ddl)
        logger.info(f"Installed schema on {graph_id} (extensions: {extensions})")

  async def _get_graph_extensions(self, graph_id: str) -> list[str]:
    """The graph's ``schema_extensions``, defaulting to ``["roboledger"]``."""
    from robosystems.db.platform import SessionFactory
    from robosystems.models.core import Graph

    # The blue-green WIP database has no row in the platform DB, so resolve it
    # back to its source; otherwise the lookup misses, the fallback applies,
    # and the WIP is built without (say) the roboinvestor node tables.
    graph_id = graph_id.removesuffix("-wip")

    try:
      with SessionFactory() as session:
        graph = session.execute(
          __import__("sqlalchemy").select(Graph).where(Graph.graph_id == graph_id)
        ).scalar_one_or_none()
        if graph and graph.schema_extensions:
          return list(graph.schema_extensions)
    except Exception as e:
      logger.warning(f"Could not look up extensions for {graph_id}: {e}")

    return ["roboledger"]

  async def _stage_tables(
    self,
    client: GraphClient,
    graph_id: str,
    staging_sql: dict[str, str],
    result: MaterializeResult,
    enabled_extensions: set[str],
    lock: MaterializationLock | None = None,
  ) -> None:
    """Create the DuckDB staging tables from PostgreSQL via postgres_scanner.

    Only tables whose owning extension is enabled are staged: the rest have no
    node/rel table in LadybugDB and would fail with "Table does not exist".
    Every staging failure is an error, dimension tables included: their source
    tables exist in every tenant schema, so a tenant with no dimension data
    stages an empty table, and a failure says nothing about emptiness.
    """
    all_tables = _filter_tables_for_extensions(
      NODE_TABLES + RELATIONSHIP_TABLES, enabled_extensions
    )

    for table_name in all_tables:
      sql = staging_sql.get(table_name)
      if not sql:
        continue

      await self._refresh_lock(lock)
      try:
        logger.info(f"Staging {table_name} from PostgreSQL → DuckDB")
        # Must be the internal write path: the read-only /tables/query surface
        # rejects DDL and has postgres_scanner disabled.
        await client.execute_write(
          graph_id,
          sql.strip(),
          timeout=float(TuningConfig.get_materialization_stage_timeout()),
        )
        result.tables_staged.append(table_name)
      except Exception as e:
        # Error text derived from the staging SQL is scrubbed before it
        # reaches the log or the tenant-visible result.
        error_msg = redact_connection_secrets(f"Failed to stage {table_name}: {e!s}")
        logger.warning(error_msg)
        result.status = "error"
        result.errors.append(error_msg)

    await self._prune_dangling_edges(client, graph_id, result)

  async def _prune_dangling_edges(
    self, client: GraphClient, graph_id: str, result: MaterializeResult
  ) -> None:
    """Drop staged edges whose endpoint is not a staged node.

    COPY into LadybugDB fails the whole edge table on one missing endpoint
    (deliberately — no ignore_errors), and a failed table discards the
    rebuild. Node tables filter some rows out (inactive securities, unused
    inactive elements), so an edge can still name one. Pruned counts are
    logged: a nonzero count is a data question, not a load failure.
    """
    from robosystems.schemas.loader import get_contextual_schema_loader

    endpoints: dict[str, tuple[str, str]] = {}
    for ext_name in ("roboledger", "roboinvestor"):
      loader = get_contextual_schema_loader("application", ext_name)
      for name, rel in loader.relationships.items():
        endpoints[name] = (rel.from_node, rel.to_node)

    staged = set(result.tables_staged)
    for table_name in result.tables_staged:
      if table_name not in RELATIONSHIP_TABLES or table_name not in endpoints:
        continue
      from_node, to_node = endpoints[table_name]
      if from_node not in staged or to_node not in staged:
        continue
      # NOT EXISTS, not NOT IN: one NULL identifier would make NOT IN
      # unknown for every row and prune nothing.
      sql = (
        f'DELETE FROM "{table_name}" AS r '
        f"WHERE r.src IS NULL OR r.dst IS NULL "
        f'OR NOT EXISTS (SELECT 1 FROM "{from_node}" n WHERE n.identifier = r.src) '
        f'OR NOT EXISTS (SELECT 1 FROM "{to_node}" n WHERE n.identifier = r.dst)'
      )
      try:
        response = await client.execute_write(
          graph_id,
          sql,
          timeout=float(TuningConfig.get_materialization_stage_timeout()),
        )
      except Exception as e:
        logger.warning(
          redact_connection_secrets(f"Could not prune {table_name}: {e!s}")
        )
        continue
      rows = response.get("rows") or [[0]]
      pruned = int(rows[0][0] or 0) if rows and rows[0] else 0
      if pruned:
        logger.warning(
          f"Pruned {pruned} {table_name} edge(s) with no {from_node}/{to_node} "
          f"endpoint in {graph_id}"
        )

  async def _materialize_tables(
    self,
    client: GraphClient,
    graph_id: str,
    result: MaterializeResult,
    source_graph_id: str | None = None,
    lock: MaterializationLock | None = None,
  ) -> None:
    """COPY the staged DuckDB tables into LadybugDB, nodes before edges.

    ``source_graph_id`` points staging reads at a different graph's DuckDB;
    blue-green uses it so the WIP database reads the source's staging tables.

    A node failure aborts the whole run. Every edge table has an FK into some
    node table, so continuing past a missing node produces "Unable to find
    primary key value" on each dependent edge and a graph full of zero-row edge
    tables that still reports success. An edge failure is recorded and
    downgrades the run to ``partial`` but does not abort — one bad edge is not
    necessarily graph-invalidating.
    """
    node_tables = set(NODE_TABLES)
    for table_name in result.tables_staged:
      await self._refresh_lock(lock)
      try:
        logger.info(f"Materializing {table_name} → LadybugDB ({graph_id})")
        response = await client.materialize_table(
          graph_id=graph_id,
          table_name=table_name,
          timeout=float(TuningConfig.get_materialization_copy_timeout()),
          source_graph_id=source_graph_id,
        )
        rows = response.get("rows_ingested", 0)
        result.total_rows += rows
        result.tables_materialized.append(table_name)
        logger.info(f"Materialized {rows} rows for {table_name}")
      except Exception as e:
        error_msg = redact_connection_secrets(
          f"Failed to materialize {table_name}: {e!s}"
        )
        logger.error(error_msg)
        result.errors.append(error_msg)
        if table_name in node_tables:
          result.status = "failed"
          raise RuntimeError(
            f"Node table '{table_name}' failed to materialize — aborting "
            f"so edge tables don't silently load with broken FK targets. "
            f"Original error: {e!s}"
          ) from e
        # Downgrade to 'partial': callers gating on status must not treat a
        # graph missing a relationship table as a clean build.
        if result.status == "success":
          result.status = "partial"
