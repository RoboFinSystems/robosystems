"""Tests for extensions materialization pipeline."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from robosystems.operations.extensions.materialize import (
  NODE_TABLES,
  RELATIONSHIP_TABLES,
  TABLE_EXTENSIONS,
  MaterializeResult,
  _filter_tables_for_extensions,
  _staging_sql,
  build_postgres_connstr,
  validate_materializer_against_schema,
)
from robosystems.operations.roboledger.entry_status import landed_is_live_sql


def _env():
  from robosystems.config import env

  return env


GRAPH_ID = "kg01234567890abcdef"
ENTITY_ID = "entity_kg01234567890abcdef"
CONNSTR = "dbname=extensions user=postgres password=postgres host=pg port=5432"


@pytest.fixture(autouse=True)
def _group_parent_without_a_database(monkeypatch):
  """These tests mock the graph client and never reach Postgres; the parent
  lookup is covered by the entity_scope DB tests."""
  monkeypatch.setattr(
    "robosystems.operations.extensions.materialize._group_parent_id",
    lambda graph_id: f"entity_{graph_id}",
  )


class TestBuildPostgresConnstr:
  def test_parses_url(self):
    with patch.object(
      _env(),
      "EXTENSIONS_DATABASE_URL",
      "postgresql://myuser:mypass@myhost:5433/extensions",
    ):
      result = build_postgres_connstr()

    assert "dbname=extensions" in result
    assert "user=myuser" in result
    assert "password=mypass" in result
    assert "host=myhost" in result
    assert "port=5433" in result

  def test_defaults_for_minimal_url(self):
    with patch.object(
      _env(),
      "EXTENSIONS_DATABASE_URL",
      "postgresql://localhost/",
    ):
      result = build_postgres_connstr()

    assert "host=localhost" in result
    assert "port=5432" in result

  def test_extracts_dbname_from_path(self):
    with patch.object(
      _env(),
      "EXTENSIONS_DATABASE_URL",
      "postgresql://postgres:postgres@pg:5432/extensions",
    ):
      result = build_postgres_connstr()

    assert "dbname=extensions" in result

  def test_prefers_the_scan_login_when_one_is_configured(self, monkeypatch):
    monkeypatch.setenv(
      "EXTENSIONS_SCAN_DATABASE_URL",
      "postgresql://scanner:scanpass@myhost:5433/extensions?sslmode=require",
    )
    with patch.object(
      _env(),
      "EXTENSIONS_DATABASE_URL",
      "postgresql://myuser:mypass@myhost:5433/extensions",
    ):
      result = build_postgres_connstr()

    assert "user=scanner" in result
    assert "password=scanpass" in result
    assert "dbname=extensions" in result
    assert "mypass" not in result

  def test_scan_login_is_built_from_the_secret_and_the_endpoint(self, monkeypatch):
    monkeypatch.delenv("EXTENSIONS_SCAN_DATABASE_URL", raising=False)
    monkeypatch.setenv("DATABASE_ENDPOINT", "db.internal")
    monkeypatch.setenv("POSTGRES_SCAN_USER", "scanner")
    monkeypatch.setenv("POSTGRES_SCAN_PASSWORD", "scanpass")

    url = _env().get_extensions_scan_database_url()

    assert url.startswith("postgresql://scanner:scanpass@db.internal:")
    assert "/extensions" in url

  def test_no_scan_login_without_its_password(self, monkeypatch):
    monkeypatch.delenv("EXTENSIONS_SCAN_DATABASE_URL", raising=False)
    monkeypatch.setenv("DATABASE_ENDPOINT", "db.internal")
    monkeypatch.setenv("POSTGRES_SCAN_USER", "scanner")
    monkeypatch.delenv("POSTGRES_SCAN_PASSWORD", raising=False)

    assert _env().get_extensions_scan_database_url() == ""


class TestStagingSql:
  def test_quotes_in_values_stay_inside_their_literals(self):
    tables = _staging_sql("kg'x", "ent'y", "dbname=d password=p'w")
    sql = "\n".join(tables.values())
    assert "'kg''x'" in sql
    assert "'kg''x_coa'" in sql
    assert "'ent''y'" in sql
    assert "'dbname=d password=p''w'" in sql
    for raw in ("kg'x", "ent'y", "p'w"):
      assert raw not in sql

  def test_generates_all_tables(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    expected = set(NODE_TABLES + RELATIONSHIP_TABLES)
    assert set(tables.keys()) == expected

  def test_node_tables_use_postgres_scan(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    for name in ["Entity", "Element", "Transaction", "Entry", "LineItem", "Dimension"]:
      assert "postgres_scan" in tables[name]
      assert CONNSTR in tables[name]
      assert GRAPH_ID in tables[name]

  def test_entity_table_references_entities(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    assert "'entities'" in tables["Entity"]

  def test_element_uses_qname_prefix(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    sql = tables["Element"]
    # Should derive prefix from external_source, not hardcode
    assert "CASE" in sql
    assert "'qb:'" in sql
    assert "'rl:'" in sql

  def test_element_takes_the_stored_qname_first(self):
    # OLTP is the identity authority: a stored qname (a library concept, a
    # tenant extension, a per-entity chart's coa-<slug>:, a severed QuickBooks
    # account's qb:) is emitted verbatim; the prefixed code covers only rows
    # stored without one.
    sql = " ".join(_staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)["Element"].split())
    assert "COALESCE( e.qname, CASE" in sql
    assert "e.uri AS uri" in sql

  def test_element_reads_from_elements(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    assert "'elements'" in tables["Element"]

  def test_amounts_converted_to_dollars(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    # Transaction amounts and LineItem amounts should divide by 100
    assert "/ 100.0" in tables["Transaction"]
    assert "/ 100.0" in tables["LineItem"]

  def test_relationship_tables_have_src_dst(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    for name in RELATIONSHIP_TABLES:
      sql = tables[name]
      assert "AS src" in sql
      assert "AS dst" in sql

  def test_entity_has_transaction_uses_entity_id(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    assert ENTITY_ID in tables["ENTITY_HAS_TRANSACTION"]

  def test_structure_table_is_static(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    assert f"'{GRAPH_ID}_coa'" in tables["Structure"]
    assert "ChartOfAccounts" in tables["Structure"]


class TestNonnumericFactStaging:
  """Migration 0021 closed the OLTP/graph fact asymmetry — the staging SQL
  must pass the non-numeric slots through instead of hardcoding them."""

  def test_fact_value_coalesces_string_value(self):
    sql = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)["Fact"]
    # Columns are `f.`-qualified since the projection became a join (the
    # dimension count), so match on the shape rather than the prefix.
    assert "COALESCE(f.string_value, CAST(f.value AS VARCHAR))" in sql

  def test_a_received_reports_breakdown_reads_as_the_sec_graphs_does(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    dimension = tables["Dimension"]
    # The axis and member by local name, their URIs, and which kind it is; a
    # management dimension keeps its own axis and value.
    assert "regexp_replace(metadata->>'axis', '^[^:]*:', '')" in dimension
    assert "ELSE dimension_type END" in dimension
    assert "dimension_type = 'xbrl_explicit'  AS is_explicit" in dimension
    assert "dimension_type = 'xbrl_typed'     AS is_typed" in dimension
    # A fact reaches its breakdown, and the breakdown its axis and member.
    edge = tables["FACT_HAS_DIMENSION"]
    assert "'fact_dimensions'" in edge
    # A forecast scenario's facts are not in Fact; neither is their tag.
    assert "fd.fact_id IN (SELECT identifier FROM Fact)" in edge
    for name, key in (
      ("DIMENSION_HAS_AXIS_ELEMENT", "axis_element_id"),
      ("DIMENSION_HAS_MEMBER_ELEMENT", "member_element_id"),
    ):
      assert f"metadata->>'{key}'" in tables[name]
      assert "IN (SELECT identifier FROM Element)" in tables[name]
      assert "dimension_type IN ('xbrl_explicit', 'xbrl_typed')" in tables[name]

  def test_fact_type_and_value_type_pass_through(self):
    sql = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)["Fact"]
    # Passed through from the OLTP columns, not hardcoded literals.
    assert "'Numeric'" not in sql.replace("fact_type = 'Numeric'", "")
    assert "'inline'" not in sql
    assert "fact_type" in sql
    assert "value_type" in sql
    assert "content_type" in sql

  def test_fact_decimals_default_to_cents_for_currency_amounts_only(self):
    import duckdb

    sql = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)["Fact"]
    # The decimals CASE, evaluated over representative rows: a stated value
    # wins; an unstated currency amount is cents (never '-2', which claims
    # hundreds); another unit's precision is unknown; nonNumeric carries none.
    case = sql[sql.index("CASE WHEN f.fact_type") : sql.index("AS decimals")]
    rows = (
      duckdb.connect()
      .execute(
        f"SELECT {case} FROM (VALUES "
        "('Numeric', 'USD', NULL), ('Numeric', 'USD', 'INF'), "
        "('Numeric', 'days', NULL), ('Numeric', 'pure', NULL), "
        "('Nonnumeric', NULL, NULL)) f(fact_type, unit, decimals)"
      )
      .fetchall()
    )
    assert [r[0] for r in rows] == ["2", "INF", None, None, None]

  def test_unit_table_derives_from_fact_units(self):
    sql = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)["Unit"]
    assert "'unit_' || lower(unit)" in sql
    assert "WHERE fact_type = 'Numeric'" in sql
    # Static USD fallback keeps the legacy node for fact-less graphs.
    assert "'unit_usd'" in sql

  def test_units_that_differ_only_in_case_make_one_node(self):
    import re

    import duckdb

    # Two reports' own units can differ only in case. The identifier is
    # lowered, so they are one node; two rows with one key fail the copy.
    sql = re.sub(
      r"postgres_scan\('[^']*', '[^']*', '(\w+)'\)",
      r"\1",
      _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)["Unit"],
    )
    db = duckdb.connect()
    db.execute(
      "CREATE TABLE fact_sets AS SELECT 'fs' AS id, NULL AS scenario_id, NULL AS retracted_at"
    )
    db.execute(
      "CREATE TABLE facts AS SELECT * FROM (VALUES "
      "('fs', 'Numeric', 'USD'), ('fs', 'Numeric', 'brand'), "
      "('fs', 'Numeric', 'Brand'), ('fs', 'Nonnumeric', NULL)) "
      "t(fact_set_id, fact_type, unit)"
    )
    db.execute(sql)
    rows = db.execute("SELECT identifier, uri FROM Unit ORDER BY identifier").fetchall()
    assert rows == [("unit_brand", "Brand"), ("unit_usd", "iso4217:USD")]

  def test_lineage_tables_read_a_facts_provenance(self):
    import json
    import re

    import duckdb

    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    db = duckdb.connect()
    db.execute(
      "CREATE TABLE fact_sets AS SELECT * FROM (VALUES "
      "('fs', NULL, NULL), ('scenario', 'sc', NULL)) "
      "t(id, scenario_id, retracted_at)"
    )
    read = {"basis_note": "https://example.com/r.pdf#page=9&box=0.1,0.2,0.3,0.4"}
    unplaced = {"basis_note": "https://example.com/r.pdf"}
    signed = {"basis_note": "https://example.com/r.pdf?X-Sig=abc&Expires=9#page=2"}
    filed = {"basis_note": "report=r1 sha256=0a1b"}
    noted = {"basis_note": "Reclass:Q3"}
    summed = {
      "computation": "report-mapping",
      "source_fact_ids": ["read", "unplaced", "gone"],
      "source_weights": [1.0, -1.0, 1.0],
    }
    ratio = {"formula": "a / b", "source_fact_ids": ["summed", "read"]}
    db.execute("CREATE TABLE facts (id VARCHAR, fact_set_id VARCHAR, provenance JSON)")
    db.executemany(
      "INSERT INTO facts VALUES (?, ?, ?)",
      [
        ("read", "fs", json.dumps(read)),
        ("unplaced", "fs", json.dumps(unplaced)),
        ("signed", "fs", json.dumps(signed)),
        ("filed", "fs", json.dumps(filed)),
        ("noted", "fs", json.dumps(noted)),
        ("plain", "fs", None),
        ("summed", "fs", json.dumps(summed)),
        ("ratio", "fs", json.dumps(ratio)),
        # A scenario's facts are not in the graph, so neither are their edges.
        ("adjusted", "scenario", json.dumps(summed)),
      ],
    )
    for name in ("SourceDocument", "FACT_READ_FROM_DOCUMENT", "FACT_DERIVED_FROM_FACT"):
      db.execute(
        re.sub(r"postgres_scan\('[^']*', '[^']*', '(\w+)'\)", r"\1", tables[name])
      )

    # One node for the document, however many facts were read from it and
    # whatever a link's query string carried.
    documents = db.execute("SELECT identifier, uri FROM SourceDocument").fetchall()
    assert [uri for _, uri in documents] == ["https://example.com/r.pdf"]

    placed = db.execute(
      "SELECT src, dst, page, x0, y0, x1, y1 FROM FACT_READ_FROM_DOCUMENT ORDER BY src"
    ).fetchall()
    assert placed == [
      ("read", documents[0][0], 9, 0.1, 0.2, 0.3, 0.4),
      ("signed", documents[0][0], 2, None, None, None, None),
      ("unplaced", documents[0][0], None, None, None, None, None),
    ]

    # An edge per input that is in the graph; a formula's inputs have no weight.
    derived = db.execute(
      "SELECT src, dst, weight, computation, formula "
      "FROM FACT_DERIVED_FROM_FACT ORDER BY src, dst"
    ).fetchall()
    assert derived == [
      ("ratio", "read", None, None, "a / b"),
      ("ratio", "summed", None, None, "a / b"),
      ("summed", "read", 1.0, "report-mapping", None),
      ("summed", "unplaced", -1.0, "report-mapping", None),
    ]

  def test_unit_measures_prefix_only_currencies_with_iso4217(self):
    import duckdb

    from robosystems.operations.information_block.units import unit_measure_sql

    rows = (
      duckdb.connect()
      .execute(
        f"SELECT {unit_measure_sql('unit')} FROM (VALUES "
        "('USD'), ('EUR'), ('pure'), ('shares'), ('days'), ('USD/shares'), "
        "('rsx:Star'), ('USD/rsx:Signup')) t(unit)"
      )
      .fetchall()
    )
    assert [r[0] for r in rows] == [
      "iso4217:USD",
      "iso4217:EUR",
      "xbrli:pure",
      "xbrli:shares",
      "days",
      "iso4217:USD/xbrli:shares",
      "rsx:Star",
      "iso4217:USD/rsx:Signup",
    ]

  def test_fact_has_unit_excludes_nonnumeric(self):
    sql = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)["FACT_HAS_UNIT"]
    assert "'unit_' || lower(unit)" in sql
    assert "WHERE fact_type = 'Numeric'" in sql

  def test_element_item_type_passes_through_with_derived_flags(self):
    sql = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)["Element"]
    assert "e.item_type" in sql
    assert "COALESCE(e.item_type = 'text_block', false)" in sql
    # NULL item_type falls back to is_monetary, as the holon export does.
    flat = " ".join(sql.split())
    assert (
      "e.item_type NOT IN ('string', 'text_block', 'date', 'boolean'), "
      "e.is_monetary )" in flat
    )


class TestEdgeForeignKeyGuards:
  """#757 — coa_mapping structures are materialized so curated 'mapping'
  associations have a valid parent Structure, and edge tables semi-join their
  node sets so one dangling FK can't fail the whole (transactional) COPY and
  zero out the table."""

  def test_structure_no_longer_excludes_coa_mapping(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    sql = tables["Structure"]
    # coa_mapping must NOT be in the exclusion list — its 'mapping' associations
    # reference it as their parent structure.
    assert "'coa_mapping'" not in sql
    # the real chart_of_accounts is still excluded (synthetic node replaces it).
    assert "'chart_of_accounts'" in sql

  def test_structure_has_association_guards_dangling_structure(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    sql = tables["STRUCTURE_HAS_ASSOCIATION"]
    assert "structure_id IN (SELECT identifier FROM Structure)" in sql

  def test_element_has_trait_guards_dangling_refs(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    sql = tables["ELEMENT_HAS_TRAIT"]
    assert "element_id IN (SELECT identifier FROM Element)" in sql
    assert 'trait_id IN (SELECT identifier FROM "Trait")' in sql


class TestREAStaging:
  """REA primitives — Agent + Event nodes + 7 base edges + the
  EVENT_TRIGGERS_TRANSACTION McCarthy bridge edge.
  """

  def test_agent_table_sources_from_agents(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    assert "Agent" in tables
    assert "'agents'" in tables["Agent"]
    # JSONB columns intentionally NOT materialized to the graph.
    assert "address" not in tables["Agent"]
    assert "metadata" not in tables["Agent"]

  def test_agent_tax_id_masked_to_last_four(self):
    """The graph never carries more than the last four of a counterparty
    tax ID, whatever wrote the OLTP row — QuickBooks delivers it masked,
    a native write may not. Entity.tax_id is the filer's public EIN and
    stays verbatim."""
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    assert "'***' || right(tax_id, 4)" in tables["Agent"]
    assert "AS tax_id" in tables["Agent"]
    assert "right(tax_id, 4)" not in tables["Entity"]
    assert "tax_id," in tables["Entity"]

  def test_event_table_sources_from_events_with_event_action(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    assert "Event" in tables
    assert "'events'" in tables["Event"]
    assert "event_action" in tables["Event"]

  def test_event_amount_converted_from_cents(self):
    """Event.amount mirrors Transaction.amount — BigInteger cents → DOUBLE
    currency-major."""
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    assert "CAST(amount AS DOUBLE) / 100.0" in tables["Event"]

  def test_ledger_spine_carries_is_live_flag(self):
    """Every ledger-spine node materializes an is_live boolean so ad-hoc /
    AI Cypher can restrict to live rows with one uniform `WHERE n.is_live`
    instead of a non-uniform per-node status filter."""
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    assert "(status NOT IN ('voided', 'superseded')) AS is_live" in tables["Event"]
    assert "(status <> 'void')" in tables["Transaction"]
    # Entry liveness is the ledger's landed-status predicate, not `posted` alone:
    # a `reversed` original keeps its lines so the reversing entry that offsets it
    # nets the pair to zero. Asserted through the shared constant so the graph and
    # the OLTP reads cannot drift apart again.
    assert landed_is_live_sql("status") in tables["Entry"]
    assert "'reversed'" in tables["Entry"]
    for node in ("Event", "Transaction", "Entry", "LineItem"):
      assert "is_live" in tables[node]

  def test_line_item_is_live_denormalizes_parent_entry(self):
    """LineItem has no status column; its liveness is its parent Entry's,
    joined in at materialization so `WHERE li.is_live` needs no Entry hop.
    entry_id is NOT NULL, so the inner join drops no rows."""
    sql = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)["LineItem"]
    assert landed_is_live_sql("e.status") in sql
    assert "'entries'" in sql
    assert "e.id = li.entry_id" in sql

  def test_entry_provenance_materialized_and_in_schema(self):
    """Entry.provenance (origin: manual_entry / schedule_derived / etc.) is
    carried into the graph AND declared as a schema Property. The materializer
    has always SELECTed it, but a missing schema Property meant the by-name
    graph loader silently dropped it — this guards against that regressing."""
    from robosystems.schemas.extensions.roboledger import TRANSACTION_NODES

    assert "provenance" in _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)["Entry"]
    entry_node = next(n for n in TRANSACTION_NODES if n.name == "Entry")
    assert "provenance" in {p.name for p in entry_node.properties}

  def test_factset_type_and_provenance_materialized_and_in_schema(self):
    """FactSet.factset_type + provenance are carried into the graph AND declared
    as schema Properties. The graph FactSet node was degenerate ({identifier}
    only) and materialize collapsed the OLTP FactSet to `SELECT id AS identifier`,
    silently dropping provenance — this alignment carries both columns. A column
    present in the staging SELECT but missing as a schema Property is dropped by
    the by-name graph loader (same failure class as Entry.provenance), so guard
    both ends stay in sync."""
    from robosystems.schemas.extensions.roboledger import REPORTING_NODES

    sql = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)["FactSet"]
    assert "factset_type" in sql
    assert "provenance" in sql
    factset_node = next(n for n in REPORTING_NODES if n.name == "FactSet")
    prop_names = {p.name for p in factset_node.properties}
    assert "factset_type" in prop_names
    assert "provenance" in prop_names

  def test_entity_has_agent_and_event_fan_out_from_entity_id(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    assert ENTITY_ID in tables["ENTITY_HAS_AGENT"]
    assert ENTITY_ID in tables["ENTITY_HAS_EVENT"]

  def test_event_involves_agent_filters_null_agent_id(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    sql = tables["EVENT_INVOLVES_AGENT"]
    assert "agent_id IS NOT NULL" in sql

  def test_event_self_ref_edges_filter_nulls(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    for edge, col in (
      ("EVENT_OBLIGATED_BY_EVENT", "obligated_by_event_id"),
      ("EVENT_DISCHARGES_EVENT", "discharges_event_id"),
      ("EVENT_REPLACES_EVENT", "replaces_event_id"),
    ):
      sql = tables[edge]
      assert f"{col} IS NOT NULL" in sql, f"{edge} should filter on {col}"

  def test_event_triggers_transaction_uses_triggered_by_event_id(self):
    """McCarthy bridge — `transactions.triggered_by_event_id` is the src;
    transaction id is the dst. Only populated for transactions originating
    from an Event (manual-only transactions have no event)."""
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    sql = tables["EVENT_TRIGGERS_TRANSACTION"]
    assert "triggered_by_event_id" in sql
    assert "AS src" in sql
    assert "transactions" in sql
    assert "triggered_by_event_id IS NOT NULL" in sql


class TestMaterializeResult:
  def test_defaults(self):
    result = MaterializeResult(graph_id=GRAPH_ID)
    assert result.status == "success"
    assert result.tables_staged == []
    assert result.tables_materialized == []
    assert result.total_rows == 0
    assert result.duration_ms == 0
    assert result.errors == []


class TestTableOrdering:
  def test_nodes_before_relationships(self):
    """Node tables should be listed before relationship tables."""
    all_tables = NODE_TABLES + RELATIONSHIP_TABLES
    node_end = max(all_tables.index(n) for n in NODE_TABLES)
    rel_start = min(all_tables.index(r) for r in RELATIONSHIP_TABLES)
    assert node_end < rel_start

  def test_entity_is_first_node(self):
    assert NODE_TABLES[0] == "Entity"

  def test_node_categories(self):
    """Verify NODE_TABLES contains the expected per-extension breakdown.

    Category-level checks beat a hardcoded total count because they produce
    an informative failure message when a new node is added — you can see
    *which* category grew unexpectedly, not just that the number changed.
    """
    by_extension: dict[str, list[str]] = {
      "base": [],
      "roboledger": [],
      "reporting": [],
      "roboinvestor": [],
    }
    for name in NODE_TABLES:
      ext = TABLE_EXTENSIONS.get(name, "base")
      by_extension[ext].append(name)

    # Base ontology nodes universally applicable to the extensions pipeline
    assert set(by_extension["base"]) == {
      "Entity",
      "Element",
      "Dimension",
      "Structure",
      "Association",
      "Trait",
      "Taxonomy",
      "Period",
      "Unit",
      # REA primitives — universal across RoboX extensions
      "Agent",
      "Event",
    }
    # RoboLedger-specific: the three-level ledger
    assert set(by_extension["roboledger"]) == {"Transaction", "Entry", "LineItem"}
    # The reporting section, on every graph that can receive a report
    assert set(by_extension["reporting"]) == {
      "Report",
      "Fact",
      "FactSet",
      "SourceDocument",
    }
    # RoboInvestor-specific nodes
    assert set(by_extension["roboinvestor"]) == {
      "Portfolio",
      "Security",
      "Position",
    }

  def test_relationship_categories(self):
    """Same breakdown for RELATIONSHIP_TABLES — fails loud with the missing
    or extra rel names, not just a count diff."""
    by_extension: dict[str, list[str]] = {
      "base": [],
      "roboledger": [],
      "reporting": [],
      "roboinvestor": [],
    }
    for name in RELATIONSHIP_TABLES:
      ext = TABLE_EXTENSIONS.get(name, "base")
      by_extension[ext].append(name)

    # Base ontology edges (taxonomy infrastructure + entity↔taxonomy + REA)
    assert set(by_extension["base"]) == {
      "ENTITY_HAS_TAXONOMY",
      "TAXONOMY_EXTENDS_TAXONOMY",
      "STRUCTURE_HAS_TAXONOMY",
      "STRUCTURE_HAS_ASSOCIATION",
      "ASSOCIATION_HAS_FROM_ELEMENT",
      "ASSOCIATION_HAS_TO_ELEMENT",
      "ELEMENT_HAS_TRAIT",
      # A received report's breakdowns
      "DIMENSION_HAS_AXIS_ELEMENT",
      "DIMENSION_HAS_MEMBER_ELEMENT",
      # REA edges
      "ENTITY_HAS_AGENT",
      "ENTITY_HAS_EVENT",
      "EVENT_INVOLVES_AGENT",
      "EVENT_AFFECTS_RESOURCE",
      "EVENT_OBLIGATED_BY_EVENT",
      "EVENT_DISCHARGES_EVENT",
      "EVENT_REPLACES_EVENT",
    }
    # RoboLedger edges: three-level ledger + dimensional tags
    assert set(by_extension["roboledger"]) == {
      "ENTITY_OWNS_ENTITY",
      "ENTITY_HAS_TRANSACTION",
      "EVENT_TRIGGERS_TRANSACTION",  # McCarthy bridge
      "TRANSACTION_HAS_ENTRY",
      "ENTRY_HAS_LINE_ITEM",
      "LINE_ITEM_RELATES_TO_ELEMENT",
      "TRANSACTION_HAS_DIMENSION",
      "ENTRY_HAS_DIMENSION",
      "LINE_ITEM_HAS_DIMENSION",
      "ENTRY_FROM_SCHEDULE",
    }
    # The reporting section's edges
    assert set(by_extension["reporting"]) == {
      "ENTITY_HAS_REPORT",
      # Where a fact came from
      "FACT_READ_FROM_DOCUMENT",
      "FACT_DERIVED_FROM_FACT",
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
    }
    # RoboInvestor edges (entity↔portfolio + security issuance + portfolio structure)
    assert set(by_extension["roboinvestor"]) == {
      "ENTITY_HAS_PORTFOLIO",
      "PORTFOLIO_HAS_POSITION",
      "POSITION_IN_SECURITY",
      "ENTITY_ISSUES_SECURITY",
    }


class TestSchemaConsistency:
  """Guardrails that keep materialize.py in sync with the schema layer.

  These tests are the drift detector for option A of the schema-awareness
  question — they don't make the materializer schema-driven, but they catch
  the common failure modes (forgotten edge wiring, stale references,
  missing extension mappings) at test time instead of at runtime.
  """

  def test_materializer_in_sync_with_schema(self):
    """Fail loud if any schema table is missing from the materializer (or
    vice versa), unless explicitly in the SEC-only / deferred allow-list."""
    # Raises RuntimeError with a clear diff if drift is detected.
    validate_materializer_against_schema()

  def test_every_materializer_table_has_extension_mapping(self):
    """Every entry in NODE_TABLES and RELATIONSHIP_TABLES must be in
    TABLE_EXTENSIONS — otherwise the extension-filter pass would treat it
    as 'base' by default, which can silently wrong-classify investor
    tables onto ledger-only graphs."""
    mapped = set(TABLE_EXTENSIONS.keys())
    unmapped = (set(NODE_TABLES) | set(RELATIONSHIP_TABLES)) - mapped
    assert not unmapped, (
      f"Tables missing from TABLE_EXTENSIONS: {sorted(unmapped)}. "
      f"Add each with its owning extension name."
    )

  def test_extension_filter_excludes_investor_from_ledger_only_graph(self):
    """On a roboledger-only graph, investor node and edge tables must not
    be staged (they don't exist in the LadybugDB schema and would cause
    'Table does not exist' errors)."""
    tables = _filter_tables_for_extensions(
      NODE_TABLES + RELATIONSHIP_TABLES, {"roboledger"}
    )
    investor_leak = {
      "Portfolio",
      "Security",
      "Position",
      "ENTITY_HAS_PORTFOLIO",
      "PORTFOLIO_HAS_POSITION",
      "POSITION_IN_SECURITY",
      "ENTITY_ISSUES_SECURITY",
    } & set(tables)
    assert not investor_leak, (
      f"Investor tables leaked into ledger-only filter: {sorted(investor_leak)}"
    )

  def test_extension_filter_excludes_ledger_from_investor_only_graph(self):
    """Symmetrically — the general ledger must not leak into an investor-only
    materialization."""
    tables = _filter_tables_for_extensions(
      NODE_TABLES + RELATIONSHIP_TABLES, {"roboinvestor"}
    )
    ledger_leak = {
      "Transaction",
      "Entry",
      "LineItem",
      "ENTITY_HAS_TRANSACTION",
      "ENTRY_HAS_LINE_ITEM",
    } & set(tables)
    assert not ledger_leak, (
      f"Ledger tables leaked into investor-only filter: {sorted(ledger_leak)}"
    )

  def test_a_receiving_graph_stages_the_reporting_section(self):
    """An investor graph receives reports, so their tables stage there as on
    a ledger; a graph with neither extension has nowhere to put them."""
    reporting = {
      name for name, section in TABLE_EXTENSIONS.items() if section == "reporting"
    }
    assert {"Report", "Fact", "FactSet", "ENTITY_HAS_REPORT"} <= reporting
    for enabled in ({"roboledger"}, {"roboinvestor"}, {"roboledger", "roboinvestor"}):
      staged = set(
        _filter_tables_for_extensions(NODE_TABLES + RELATIONSHIP_TABLES, enabled)
      )
      assert reporting <= staged, f"reporting tables missing with enabled={enabled}"
    assert not reporting & set(
      _filter_tables_for_extensions(NODE_TABLES + RELATIONSHIP_TABLES, set())
    )

  def test_extension_filter_base_always_included(self):
    """Base tables (Entity, Taxonomy, ENTITY_HAS_TAXONOMY, etc.) must
    materialize regardless of which extension is enabled."""
    base_tables = {"Entity", "Element", "Taxonomy", "ENTITY_HAS_TAXONOMY"}
    for enabled in ({"roboledger"}, {"roboinvestor"}, {"roboledger", "roboinvestor"}):
      tables = set(
        _filter_tables_for_extensions(NODE_TABLES + RELATIONSHIP_TABLES, enabled)
      )
      missing = base_tables - tables
      assert not missing, (
        f"Base tables missing from filter with enabled={enabled}: {sorted(missing)}"
      )


class TestExtensionsMaterializer:
  @pytest.mark.asyncio
  async def test_materialize_success(self):
    from robosystems.operations.extensions.materialize import ExtensionsMaterializer

    mock_client = AsyncMock()
    mock_client.database_exists.return_value = True
    mock_client.execute_write.return_value = {"success": True}
    mock_client.materialize_table.return_value = {"rows_ingested": 10}

    materializer = ExtensionsMaterializer()

    with (
      patch(
        "robosystems.graph_api.client.factory.get_graph_client",
        return_value=mock_client,
      ),
      patch.object(
        _env(),
        "EXTENSIONS_DATABASE_URL",
        "postgresql://postgres:postgres@pg:5432/extensions",
      ),
    ):
      mock_client.__aenter__ = AsyncMock(return_value=mock_client)
      mock_client.__aexit__ = AsyncMock(return_value=False)

      result = await materializer.materialize(GRAPH_ID)

    assert result.status == "success"
    assert result.total_rows > 0
    assert len(result.tables_staged) > 0
    assert len(result.tables_materialized) > 0

  @pytest.mark.asyncio
  async def test_materialize_client_failure(self):
    from robosystems.operations.extensions.materialize import ExtensionsMaterializer

    materializer = ExtensionsMaterializer()

    with patch(
      "robosystems.graph_api.client.factory.get_graph_client",
      side_effect=Exception("Connection refused"),
    ):
      result = await materializer.materialize(GRAPH_ID)

    assert result.status == "error"
    assert len(result.errors) > 0
    assert "Connection refused" in result.errors[0]

  @pytest.mark.asyncio
  async def test_a_failed_parent_lookup_fails_the_run(self):
    from robosystems.operations.extensions.materialize import ExtensionsMaterializer

    mock_client = AsyncMock()
    mock_client.__aenter__ = AsyncMock(return_value=mock_client)
    mock_client.__aexit__ = AsyncMock(return_value=False)

    with (
      patch(
        "robosystems.operations.extensions.materialize._group_parent_id",
        side_effect=RuntimeError("extensions database unreachable"),
      ),
      patch(
        "robosystems.graph_api.client.factory.get_graph_client",
        return_value=mock_client,
      ),
    ):
      result = await ExtensionsMaterializer().materialize(GRAPH_ID)

    assert result.status == "error"
    assert "Group parent lookup failed" in result.errors[0]
    mock_client.database_exists.assert_not_called()

  @pytest.mark.asyncio
  async def test_default_entity_id(self):
    from robosystems.operations.extensions.materialize import ExtensionsMaterializer

    mock_client = AsyncMock()
    mock_client.database_exists.return_value = False
    mock_client.create_database.return_value = {"success": True}
    mock_client.install_schema.return_value = {"success": True}
    mock_client.execute_write.return_value = {"success": True}
    mock_client.materialize_table.return_value = {"rows_ingested": 0}

    materializer = ExtensionsMaterializer()

    with (
      patch(
        "robosystems.graph_api.client.factory.get_graph_client",
        return_value=mock_client,
      ),
      patch.object(
        _env(),
        "EXTENSIONS_DATABASE_URL",
        "postgresql://postgres:postgres@pg:5432/extensions",
      ),
      patch(
        "robosystems.schemas.loader.get_contextual_schema_loader",
      ) as mock_loader,
    ):
      mock_loader.return_value.nodes = {}
      mock_loader.return_value.relationships = {}
      mock_client.__aenter__ = AsyncMock(return_value=mock_client)
      mock_client.__aexit__ = AsyncMock(return_value=False)

      result = await materializer.materialize(GRAPH_ID)

    assert result.graph_id == GRAPH_ID

  @pytest.mark.asyncio
  async def test_get_graph_extensions_strips_wip_suffix(self):
    """Blue-green builds a transient ``{graph_id}-wip`` database that is not a
    row in the platform DB. ``_get_graph_extensions`` must strip the ``-wip``
    suffix and resolve the source graph so the WIP inherits the source's full
    extension set — otherwise the lookup misses, falls back to roboledger-only,
    and materializing roboinvestor tables (Portfolio, …) fails."""
    from robosystems.operations.extensions.materialize import ExtensionsMaterializer

    base_id = "kg19ed34f81c37ba3f31fa"
    captured = {}

    class _FakeGraph:
      schema_extensions = ["roboledger", "roboinvestor"]

    class _FakeResult:
      def scalar_one_or_none(self):
        return _FakeGraph() if captured.get("id") == base_id else None

    class _FakeSession:
      def __enter__(self):
        return self

      def __exit__(self, *exc):
        return False

      def execute(self, stmt):
        captured["id"] = next(iter(stmt.compile().params.values()))
        return _FakeResult()

    materializer = ExtensionsMaterializer()
    with patch(
      "robosystems.db.platform.SessionFactory",
      return_value=_FakeSession(),
    ):
      exts = await materializer._get_graph_extensions(f"{base_id}-wip")

    # -wip stripped before the lookup, so the source graph's extensions resolve
    assert captured["id"] == base_id
    assert exts == ["roboledger", "roboinvestor"]


class TestPartialStatusAndSwapGate:
  """A failed edge COPY must not ship as success.

  Edge failures are deliberately non-fatal for the remaining tables, but a
  graph missing a whole relationship table (ENTRY_HAS_LINE_ITEM,
  TRANSACTION_HAS_ENTRY) renders empty statements — the blue-green swap and
  the Dagster consumer both gate on status, so 'partial' has to be a status
  they can see, not a note buried in result.errors.
  """

  def _materializer(self):
    from robosystems.operations.extensions.materialize import (
      ExtensionsMaterializer,
    )

    return ExtensionsMaterializer()

  @pytest.mark.asyncio
  async def test_edge_failure_marks_result_partial(self):
    materializer = self._materializer()
    result = MaterializeResult(graph_id=GRAPH_ID)
    result.tables_staged = ["Entity", "ENTRY_HAS_LINE_ITEM", "TRANSACTION_HAS_ENTRY"]

    async def materialize_table(graph_id, table_name, timeout, source_graph_id=None):
      if table_name == "ENTRY_HAS_LINE_ITEM":
        raise RuntimeError("COPY exploded")
      return {"rows_ingested": 10}

    client = AsyncMock()
    client.materialize_table.side_effect = materialize_table

    await materializer._materialize_tables(client, GRAPH_ID, result)

    assert result.status == "partial"
    assert len(result.errors) == 1
    # The failure is non-fatal: the remaining edge table still materialized.
    assert result.tables_materialized == ["Entity", "TRANSACTION_HAS_ENTRY"]

  @pytest.mark.asyncio
  async def test_node_failure_still_fatal(self):
    materializer = self._materializer()
    result = MaterializeResult(graph_id=GRAPH_ID)
    result.tables_staged = ["Entity", "ENTRY_HAS_LINE_ITEM"]

    client = AsyncMock()
    client.materialize_table.side_effect = RuntimeError("COPY exploded")

    with pytest.raises(RuntimeError):
      await materializer._materialize_tables(client, GRAPH_ID, result)

    assert result.status == "failed"

  async def _run_blue_green(self, final_status: str, lock=None):
    """Drive _materialize_blue_green with a stubbed pipeline."""
    materializer = self._materializer()
    result = MaterializeResult(graph_id=GRAPH_ID)

    async def fake_materialize_tables(
      client, graph_id, res, source_graph_id=None, lock=None
    ):
      res.status = final_status

    client = AsyncMock()
    client.database_exists.return_value = False

    if lock is None:
      lock = _held_lock()

    with (
      patch.object(materializer, "_ensure_database", new=AsyncMock()),
      patch.object(
        materializer, "_get_graph_extensions", new=AsyncMock(return_value=[])
      ),
      patch.object(materializer, "_stage_tables", new=AsyncMock()),
      patch.object(materializer, "_materialize_tables", new=fake_materialize_tables),
      patch(
        "robosystems.operations.extensions.materialize.build_postgres_connstr",
        return_value=CONNSTR,
      ),
    ):
      await materializer._materialize_blue_green(
        client, GRAPH_ID, ENTITY_ID, result, lock
      )

    return client

  @pytest.mark.asyncio
  async def test_clean_build_swaps(self):
    client = await self._run_blue_green("success")
    client.swap_database.assert_called_once()

  @pytest.mark.asyncio
  async def test_partial_build_does_not_swap(self):
    client = await self._run_blue_green("partial")
    client.swap_database.assert_not_called()
    # WIP is abandoned so the last good graph stays active.
    client.delete_database.assert_called_once()

  @pytest.mark.asyncio
  async def test_error_build_does_not_swap(self):
    client = await self._run_blue_green("error")
    client.swap_database.assert_not_called()

  @pytest.mark.asyncio
  async def test_clean_build_passes_lock_token_to_swap(self):
    lock = _held_lock(token="tok-123")
    client = await self._run_blue_green("success", lock=lock)
    client.swap_database.assert_called_once_with(GRAPH_ID, lock_token="tok-123")

  @pytest.mark.asyncio
  async def test_lapsed_lock_aborts_before_swap(self):
    """A lock that lapsed mid-run (extend sees a token mismatch) must abort
    the run and abandon the WIP rather than swap with a stale token — another
    run may now hold the lock and be building against the same graph."""
    from robosystems.operations.extensions.materialize import (
      MaterializationLockError,
    )

    lock = _held_lock()
    lock.extend.return_value = False

    with pytest.raises(MaterializationLockError):
      await self._run_blue_green("success", lock=lock)

  @pytest.mark.asyncio
  async def test_lapsed_lock_abandons_wip(self):
    from robosystems.operations.extensions.materialize import (
      MaterializationLockError,
    )

    materializer = self._materializer()
    result = MaterializeResult(graph_id=GRAPH_ID)
    lock = _held_lock(token="tok-abc")
    lock.extend.return_value = False

    async def fake_materialize_tables(
      client, graph_id, res, source_graph_id=None, lock=None
    ):
      res.status = "success"

    client = AsyncMock()
    # WIP does not exist before the build; exists once the build is abandoned.
    client.database_exists.side_effect = [False, True]

    with (
      patch.object(materializer, "_ensure_database", new=AsyncMock()),
      patch.object(
        materializer, "_get_graph_extensions", new=AsyncMock(return_value=[])
      ),
      patch.object(materializer, "_stage_tables", new=AsyncMock()),
      patch.object(materializer, "_materialize_tables", new=fake_materialize_tables),
      patch(
        "robosystems.operations.extensions.materialize.build_postgres_connstr",
        return_value=CONNSTR,
      ),
      pytest.raises(MaterializationLockError),
    ):
      await materializer._materialize_blue_green(
        client, GRAPH_ID, ENTITY_ID, result, lock
      )

    client.swap_database.assert_not_called()
    client.delete_database.assert_called_once_with(
      f"{GRAPH_ID}-wip", preserve_duckdb=True, lock_token="tok-abc"
    )

  @pytest.mark.asyncio
  async def test_extend_backend_error_is_tolerated(self):
    """A Valkey blip during extend is not a lost lock: the key still carries
    its remaining TTL and competing acquires fail closed while Valkey is down."""
    lock = _held_lock()
    lock.extend.side_effect = ConnectionError("valkey blip")

    client = await self._run_blue_green("success", lock=lock)
    client.swap_database.assert_called_once()

  @pytest.mark.asyncio
  async def test_lock_refreshed_per_materialized_table(self):
    materializer = self._materializer()
    result = MaterializeResult(graph_id=GRAPH_ID)
    result.tables_staged = ["Entity", "Element", "ENTRY_HAS_LINE_ITEM"]
    lock = _held_lock()

    client = AsyncMock()
    client.materialize_table.return_value = {"rows_ingested": 1}

    await materializer._materialize_tables(client, GRAPH_ID, result, lock=lock)

    assert lock.extend.await_count == 3

  @pytest.mark.asyncio
  async def test_lapsed_lock_stops_materialize_tables_before_next_copy(self):
    from robosystems.operations.extensions.materialize import (
      MaterializationLockError,
    )

    materializer = self._materializer()
    result = MaterializeResult(graph_id=GRAPH_ID)
    result.tables_staged = ["Entity", "Element"]
    lock = _held_lock()
    lock.extend.side_effect = [True, False]

    client = AsyncMock()
    client.materialize_table.return_value = {"rows_ingested": 1}

    with pytest.raises(MaterializationLockError):
      await materializer._materialize_tables(client, GRAPH_ID, result, lock=lock)

    # The second table never COPYs once the lock is known to be gone.
    assert client.materialize_table.await_count == 1

  @pytest.mark.asyncio
  async def test_tuned_copy_timeout_reaches_the_copy_and_the_lock(self, monkeypatch):
    """A dedicated deployment raises the per-table timeout; the lock TTL must
    then outlive the longer COPY or it lapses under a healthy run."""
    monkeypatch.setenv("TUNING_MATERIALIZATION_COPY_TIMEOUT", "7200")
    materializer = self._materializer()
    result = MaterializeResult(graph_id=GRAPH_ID)
    result.tables_staged = ["Entity"]
    lock = _held_lock()

    client = AsyncMock()
    client.materialize_table.return_value = {"rows_ingested": 1}

    await materializer._materialize_tables(client, GRAPH_ID, result, lock=lock)

    assert client.materialize_table.await_args.kwargs["timeout"] == 7200.0
    lock.extend.assert_awaited_with(ttl_seconds=7500)

  @pytest.mark.asyncio
  async def test_default_timeouts_keep_the_lock_ttl(self, monkeypatch):
    monkeypatch.delenv("TUNING_MATERIALIZATION_COPY_TIMEOUT", raising=False)
    monkeypatch.delenv("TUNING_MATERIALIZATION_STAGE_TIMEOUT", raising=False)
    materializer = self._materializer()
    result = MaterializeResult(graph_id=GRAPH_ID)
    result.tables_staged = ["Entity"]
    lock = _held_lock()

    client = AsyncMock()
    client.materialize_table.return_value = {"rows_ingested": 1}

    await materializer._materialize_tables(client, GRAPH_ID, result, lock=lock)

    assert client.materialize_table.await_args.kwargs["timeout"] == 300.0
    lock.extend.assert_awaited_with(ttl_seconds=3600)


def _held_lock(token: str = "tok"):
  """A MaterializationLock stand-in that is held and extends cleanly."""
  lock = AsyncMock()
  lock.token = token
  lock.lock_key = f"materialize_lock:{GRAPH_ID}"
  lock.ttl_seconds = 3600
  lock.acquired = True
  lock.acquire.return_value = True
  lock.extend.return_value = True
  lock.release.return_value = True
  lock.last_backend_error = None
  return lock


class TestMaterializeLockGate:
  """``materialize`` takes the per-graph lock around BOTH build paths and
  fails closed when it cannot — an unlocked double-writer silently duplicates
  relationship-table edges, whereas a refused run is retried by the sensor."""

  def _client(self, db_exists: bool):
    client = AsyncMock()
    client.database_exists.return_value = db_exists
    client.execute_write.return_value = {"success": True}
    client.materialize_table.return_value = {"rows_ingested": 1}
    client.create_database.return_value = {"success": True}
    client.install_schema.return_value = {"success": True}
    client.__aenter__ = AsyncMock(return_value=client)
    client.__aexit__ = AsyncMock(return_value=False)
    client._instance_id = "i-test"
    return client

  async def _run(self, db_exists: bool, lock, lock_token=None, adopted="lock"):
    from robosystems.operations.extensions.materialize import ExtensionsMaterializer

    lock_cls = MagicMock(return_value=lock)
    lock_cls.adopt = AsyncMock(return_value=lock if adopted == "lock" else adopted)
    self.lock_cls = lock_cls
    client = self._client(db_exists)
    schema_loader = MagicMock()
    schema_loader.return_value.nodes = {}
    schema_loader.return_value.relationships = {}
    materializer = ExtensionsMaterializer()

    with (
      patch(
        "robosystems.graph_api.client.factory.get_graph_client",
        return_value=client,
      ),
      patch.object(
        _env(),
        "EXTENSIONS_DATABASE_URL",
        "postgresql://postgres:postgres@pg:5432/extensions",
      ),
      patch(
        "robosystems.graph_api.core.ladybug.materialization_lock.MaterializationLock",
        lock_cls,
      ),
      patch(
        "robosystems.config.valkey_registry.create_async_redis_client",
        return_value=AsyncMock(),
      ),
      patch(
        "robosystems.middleware.graph.instance_busy.begin_destructive_op",
        new=AsyncMock(),
      ),
      patch(
        "robosystems.middleware.graph.instance_busy.end_destructive_op",
        new=AsyncMock(),
      ),
      patch("robosystems.schemas.loader.get_contextual_schema_loader", schema_loader),
    ):
      result = await materializer.materialize(GRAPH_ID, lock_token=lock_token)

    return client, result

  @pytest.mark.asyncio
  async def test_a_handed_token_is_adopted_not_reacquired(self):
    """The manual path's API call took the lock at submit; the run adopts
    that token, so nothing can slip in between, and leaves release to the
    task that owns it."""
    lock = _held_lock(token="tok-api")
    client, result = await self._run(db_exists=True, lock=lock, lock_token="tok-api")

    assert self.lock_cls.adopt.await_args.args[1:] == (GRAPH_ID, "tok-api")
    lock.acquire.assert_not_awaited()
    lock.release.assert_not_awaited()
    client.swap_database.assert_awaited_once_with(GRAPH_ID, lock_token="tok-api")
    assert result.status == "success"

  @pytest.mark.asyncio
  async def test_a_token_no_longer_held_fails_closed(self):
    """A run that waited in the queue past its lock's TTL, or whose lock
    another run has taken, refuses to write."""
    lock = _held_lock()
    client, result = await self._run(
      db_exists=True, lock=lock, lock_token="tok-stale", adopted=None
    )

    assert result.status == "error"
    assert "no longer held" in result.errors[0]
    client.execute_write.assert_not_called()
    client.swap_database.assert_not_called()

  @pytest.mark.asyncio
  async def test_first_build_path_acquires_lock(self):
    lock = _held_lock()
    client, result = await self._run(db_exists=False, lock=lock)

    lock.acquire.assert_awaited_once()
    lock.release.assert_awaited_once()
    # No database yet -> direct path (create + COPY in place), no swap.
    client.create_database.assert_awaited()
    client.swap_database.assert_not_called()
    assert result.status == "success"

  @pytest.mark.asyncio
  async def test_rebuild_path_acquires_lock_and_passes_token(self):
    lock = _held_lock(token="tok-bg")
    client, result = await self._run(db_exists=True, lock=lock)

    lock.acquire.assert_awaited_once()
    lock.release.assert_awaited_once()
    client.swap_database.assert_awaited_once_with(GRAPH_ID, lock_token="tok-bg")
    assert result.status == "success"

  @pytest.mark.asyncio
  async def test_lock_held_by_another_run_fails_closed(self):
    lock = _held_lock()
    lock.acquire.return_value = False
    lock.acquired = False
    client, result = await self._run(db_exists=False, lock=lock)

    assert result.status == "error"
    assert "held by another run" in result.errors[0]
    client.create_database.assert_not_called()
    client.execute_write.assert_not_called()

  @pytest.mark.asyncio
  async def test_lock_backend_outage_fails_closed(self):
    """A Valkey outage must NOT degrade to an unlocked run, and the message
    must say the lock service is unavailable, not that another run holds it."""
    lock = _held_lock()
    lock.acquire.return_value = False
    lock.acquired = False
    lock.last_backend_error = "Connection refused"
    client, result = await self._run(db_exists=True, lock=lock)

    assert result.status == "error"
    assert "lock service unavailable" in result.errors[0]
    assert "held by another run" not in result.errors[0]
    client.execute_write.assert_not_called()
    client.swap_database.assert_not_called()

  @pytest.mark.asyncio
  async def test_lock_construction_failure_fails_closed(self):
    """A lock that cannot even be constructed (Valkey client factory raising)
    used to proceed unlocked; it must now refuse the run."""
    from robosystems.operations.extensions.materialize import ExtensionsMaterializer

    client = self._client(db_exists=False)
    materializer = ExtensionsMaterializer()

    with (
      patch(
        "robosystems.graph_api.client.factory.get_graph_client",
        return_value=client,
      ),
      patch(
        "robosystems.config.valkey_registry.create_async_redis_client",
        side_effect=RuntimeError("no valkey"),
      ),
      patch(
        "robosystems.middleware.graph.instance_busy.begin_destructive_op",
        new=AsyncMock(),
      ),
      patch(
        "robosystems.middleware.graph.instance_busy.end_destructive_op",
        new=AsyncMock(),
      ),
    ):
      result = await materializer.materialize(GRAPH_ID)

    assert result.status == "error"
    assert "lock service unavailable" in result.errors[0]
    client.create_database.assert_not_called()


class TestScenarioExclusion:
  """Forecast scenario fact sets must not reach the graph.

  `FactSet.scenario_id` is the scenario axis — NULL means actuals, and
  `forecast_compute` stamps every scenario month with a non-NULL
  scenario_id. The graph schema carries no scenario discriminator, so a
  materialized forecast would blend plan into history for every graph
  reader (fact grids, Cypher, analytical views). Until an OLAP scenario
  leg exists, every fact/fact_set projection must exclude scenario rows.
  """

  GUARDED_FACT_TABLES = [
    "Fact",
    "Period",
    "Unit",
    "FACT_HAS_ELEMENT",
    "FACT_HAS_PERIOD",
    "FACT_HAS_UNIT",
    "FACT_SET_CONTAINS_FACT",
  ]
  FACT_SET_TABLES = ["FactSet", "STRUCTURE_HAS_FACT_SET", "REPORT_HAS_FACT_SET"]
  JOINED_FACT_TABLES = ["REPORT_HAS_FACT", "FACT_HAS_ENTITY"]

  def test_fact_projections_route_through_scenario_guard(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    for name in self.GUARDED_FACT_TABLES:
      assert "sfs.scenario_id IS NULL" in tables[name], (
        f"{name} reads facts without the scenario guard"
      )

  def test_fact_set_projections_filter_scenario(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    for name in self.FACT_SET_TABLES:
      assert "scenario_id IS NULL" in tables[name], (
        f"{name} projects fact_sets without filtering scenario rows"
      )

  def test_fact_set_projections_filter_retracted(self):
    # The FactSet node leaves out a set a reopen retracted; an edge that
    # kept it would name a node the graph never has.
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    for name in self.FACT_SET_TABLES:
      assert "retracted_at IS NULL" in tables[name], (
        f"{name} projects fact_sets without filtering retracted sets"
      )

  def test_joined_fact_projections_filter_retracted(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    for name in self.JOINED_FACT_TABLES:
      assert "fs.retracted_at IS NULL" in tables[name], (
        f"{name} joins fact_sets without filtering retracted sets"
      )

  def test_joined_fact_projections_filter_scenario(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    for name in self.JOINED_FACT_TABLES:
      assert "fs.scenario_id IS NULL" in tables[name], (
        f"{name} joins fact_sets without filtering scenario rows"
      )

  def test_fact_has_entity_filters_both_union_branches(self):
    sql = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)["FACT_HAS_ENTITY"]
    assert sql.count("fs.scenario_id IS NULL") == 2, (
      "FACT_HAS_ENTITY has two UNION branches; both must filter scenarios"
    )

  def test_has_dimensions_is_derived_not_hardcoded(self):
    """The flag four graph read paths filter consolidated totals on.

    It read `false` / `0` for every fact, so the "consolidated totals only"
    contract was being upheld by the scenario exclusion upstream rather
    than by the flag itself — a filter that passes everything the moment
    anything dimensioned reaches the graph. Nothing dimensioned does today
    (only scenario facts carry a junction row, and those are excluded), so
    deriving it changes no output; it changes what happens when that stops
    being true.
    """
    sql = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)["Fact"]
    assert "false                           AS has_dimensions" not in sql
    assert "0::BIGINT                       AS dimension_count" not in sql
    assert "fact_dimensions" in sql, (
      "has_dimensions must come from the junction, not a literal"
    )
    assert "COALESCE(fd.n, 0) > 0" in sql
    assert "COALESCE(fd.n, 0)::BIGINT" in sql

  def test_a_line_items_dimension_flag_comes_from_its_members(self):
    """A line carries department, class, location and project members; the
    graph's flag and count are read from them, never a literal."""
    sql = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)["LineItem"]
    assert "line_item_dimensions" in sql
    assert "COALESCE(lid.n, 0) > 0" in sql
    assert "COALESCE(lid.n, 0)::BIGINT" in sql

  def test_a_retired_member_keeps_its_node(self):
    """Lines that carry a retired member keep their edge, so its node stays."""
    sql = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)["Dimension"]
    assert "is_active" not in sql

  def test_no_unguarded_facts_scan_anywhere(self):
    """Completeness sweep: any projection reading facts or fact_sets must
    carry a scenario filter — catches future projections added without one."""
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    for name, sql in tables.items():
      if "'facts'" in sql or "'fact_sets'" in sql:
        assert "scenario_id IS NULL" in sql, (
          f"{name} reads facts/fact_sets without a scenario filter"
        )


class TestAnExistingGraphAlwaysRebuildsBlueGreen:
  """``rebuild`` defaults to false on the API and the MCP tool. In place into a
  populated graph, the ledger's COPY collides on primary keys."""

  @pytest.mark.asyncio
  @pytest.mark.parametrize("rebuild", [True, False])
  async def test_a_populated_graph_is_rebuilt_alongside(self, rebuild):
    from robosystems.operations.extensions.materialize import (
      ExtensionsMaterializer,
    )

    materializer = ExtensionsMaterializer()
    client = AsyncMock()
    client.database_exists.return_value = True
    client.__aenter__ = AsyncMock(return_value=client)
    client.__aexit__ = AsyncMock(return_value=False)

    with (
      patch(
        "robosystems.graph_api.client.factory.get_graph_client",
        return_value=client,
      ),
      patch.object(materializer, "_acquire_lock", new=AsyncMock()),
      patch.object(materializer, "_materialize_blue_green", new=AsyncMock()) as bg,
      patch.object(materializer, "_materialize_direct", new=AsyncMock()) as direct,
    ):
      await materializer.materialize(GRAPH_ID, rebuild=rebuild)

    bg.assert_awaited_once()
    direct.assert_not_awaited()


class TestRebuildDeleteCarriesTheLock:
  """The node guards every delete with the base's materialization lock, and
  a rebuild deletes the base name. The run already holds that lock, so its
  token has to ride the delete or the rebuild 409s against itself."""

  @pytest.mark.asyncio
  async def test_direct_rebuild_passes_its_token_to_the_base_delete(self):
    from robosystems.operations.extensions.materialize import (
      ExtensionsMaterializer,
    )

    materializer = ExtensionsMaterializer()
    client = AsyncMock()
    client.database_exists.return_value = True
    lock = _held_lock("tok-rebuild")

    with patch.object(
      materializer, "_get_graph_extensions", new=AsyncMock(return_value=[])
    ):
      await materializer._ensure_database(
        client, GRAPH_ID, rebuild=True, lock_token=lock.token
      )

    client.delete_database.assert_awaited_once_with(
      GRAPH_ID, preserve_duckdb=True, lock_token="tok-rebuild"
    )
    client.create_database.assert_awaited_once()

  @pytest.mark.asyncio
  async def test_the_direct_path_hands_its_lock_to_ensure_database(self):
    from robosystems.operations.extensions.materialize import (
      ExtensionsMaterializer,
    )

    materializer = ExtensionsMaterializer()
    result = MaterializeResult(graph_id=GRAPH_ID)
    client = AsyncMock()
    lock = _held_lock("tok-direct")

    with (
      patch.object(materializer, "_ensure_database", new=AsyncMock()) as ensure,
      patch.object(
        materializer, "_get_graph_extensions", new=AsyncMock(return_value=[])
      ),
      patch.object(materializer, "_stage_tables", new=AsyncMock()),
      patch.object(materializer, "_materialize_tables", new=AsyncMock()),
      patch(
        "robosystems.operations.extensions.materialize.build_postgres_connstr",
        return_value=CONNSTR,
      ),
    ):
      await materializer._materialize_direct(
        client, GRAPH_ID, ENTITY_ID, True, result, lock
      )

    ensure.assert_awaited_once_with(client, GRAPH_ID, True, lock_token="tok-direct")


class TestPruneDanglingEdges:
  """An edge naming a node the node table left out is dropped before COPY,
  which would otherwise fail the edge table and discard the rebuild."""

  @pytest.mark.asyncio
  async def test_dangling_edges_are_pruned_and_valid_ones_kept(self):
    import duckdb

    from robosystems.operations.extensions.materialize import ExtensionsMaterializer

    db = duckdb.connect()
    db.execute('CREATE TABLE "LineItem"(identifier VARCHAR)')
    db.execute('CREATE TABLE "Element"(identifier VARCHAR)')
    db.execute('CREATE TABLE "LINE_ITEM_RELATES_TO_ELEMENT"(src VARCHAR, dst VARCHAR)')
    db.execute("INSERT INTO \"LineItem\" VALUES ('li_1'), ('li_2')")
    # A NULL identifier must not stop the prune (it would under NOT IN).
    db.execute("INSERT INTO \"Element\" VALUES ('el_active'), (NULL)")
    db.execute(
      'INSERT INTO "LINE_ITEM_RELATES_TO_ELEMENT" VALUES '
      "('li_1', 'el_active'), ('li_2', 'el_missing')"
    )

    async def execute_write(graph_id, sql, timeout=None):
      return {"rows": [list(r) for r in db.execute(sql).fetchall()]}

    client = MagicMock()
    client.execute_write = AsyncMock(side_effect=execute_write)
    result = MaterializeResult(
      graph_id=GRAPH_ID,
      tables_staged=["Element", "LineItem", "LINE_ITEM_RELATES_TO_ELEMENT"],
    )

    await ExtensionsMaterializer()._prune_dangling_edges(client, GRAPH_ID, result)

    remaining = db.execute(
      'SELECT src, dst FROM "LINE_ITEM_RELATES_TO_ELEMENT"'
    ).fetchall()
    assert remaining == [("li_1", "el_active")]

  @pytest.mark.asyncio
  async def test_an_edge_whose_node_table_was_not_staged_is_left_alone(self):
    from robosystems.operations.extensions.materialize import ExtensionsMaterializer

    client = MagicMock()
    client.execute_write = AsyncMock()
    result = MaterializeResult(
      graph_id=GRAPH_ID, tables_staged=["LineItem", "LINE_ITEM_RELATES_TO_ELEMENT"]
    )

    await ExtensionsMaterializer()._prune_dangling_edges(client, GRAPH_ID, result)

    client.execute_write.assert_not_called()


class TestInactiveNodesWithHistory:
  def test_element_keeps_inactive_accounts_that_carry_history(self):
    sql = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)["Element"]
    assert "'line_items'" in sql and "'facts'" in sql

  def test_security_keeps_retired_securities_held_by_a_position(self):
    sql = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)["Security"]
    assert "'positions'" in sql


class TestIncompleteBuildsNeverPublish:
  """A build that did not stage everything must not reach the live graph."""

  def _materializer(self):
    from robosystems.operations.extensions.materialize import (
      ExtensionsMaterializer,
    )

    return ExtensionsMaterializer()

  @pytest.mark.asyncio
  async def test_a_dimension_staging_failure_fails_the_run(self):
    materializer = self._materializer()
    result = MaterializeResult(graph_id=GRAPH_ID)
    staging_sql = {
      "Entity": "CREATE OR REPLACE TABLE Entity AS SELECT 1",
      "TRANSACTION_HAS_DIMENSION": "CREATE OR REPLACE TABLE x AS SELECT 1",
    }

    async def execute_write(graph_id, sql, timeout):
      if "TABLE x" in sql:
        raise TimeoutError("staging timed out")
      return {"success": True}

    client = AsyncMock()
    client.execute_write.side_effect = execute_write

    with patch.object(materializer, "_prune_dangling_edges", new=AsyncMock()):
      await materializer._stage_tables(
        client, GRAPH_ID, staging_sql, result, {"roboledger"}
      )

    assert result.status == "error"
    assert any("TRANSACTION_HAS_DIMENSION" in e for e in result.errors)
    assert "TRANSACTION_HAS_DIMENSION" not in result.tables_staged

  async def _run_direct(self, staging_status: str) -> AsyncMock:
    materializer = self._materializer()
    result = MaterializeResult(graph_id=GRAPH_ID)

    async def fake_stage_tables(client, graph_id, sql, res, extensions, lock=None):
      res.status = staging_status

    materialize_tables = AsyncMock()
    with (
      patch.object(materializer, "_ensure_database", new=AsyncMock()),
      patch.object(
        materializer, "_get_graph_extensions", new=AsyncMock(return_value=[])
      ),
      patch.object(materializer, "_stage_tables", new=fake_stage_tables),
      patch.object(materializer, "_materialize_tables", new=materialize_tables),
      patch(
        "robosystems.operations.extensions.materialize.build_postgres_connstr",
        return_value=CONNSTR,
      ),
    ):
      await materializer._materialize_direct(
        AsyncMock(), GRAPH_ID, ENTITY_ID, False, result, _held_lock()
      )
    return materialize_tables

  @pytest.mark.asyncio
  async def test_a_first_build_stops_before_copy_on_a_staging_error(self):
    materialize_tables = await self._run_direct("error")
    materialize_tables.assert_not_awaited()

  @pytest.mark.asyncio
  async def test_a_first_build_copies_after_clean_staging(self):
    materialize_tables = await self._run_direct("success")
    materialize_tables.assert_awaited_once()

  def test_report_edges_reach_only_published_reports(self):
    tables = _staging_sql(GRAPH_ID, ENTITY_ID, CONNSTR)
    for name in ("REPORT_HAS_FACT", "REPORT_HAS_FACT_SET"):
      assert "IN (SELECT identifier FROM Report)" in tables[name], name
