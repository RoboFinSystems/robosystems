"""Tests for CypherTool read-only validation.

Regression guard for the MCP read-path bypass: `read-graph-cypher` previously
validated with a hand-rolled keyword list that omitted LOAD / COPY / ATTACH /
INSTALL / EXPORT / USE, allowing a "read-only" tool to read local files, reach
instance metadata (SSRF), and ATTACH other tenants' databases. It now delegates
those categories to the central security.cypher_analyzer (the same analyzer the
REST /query endpoint uses).
"""

from types import SimpleNamespace

import pytest

from robosystems.middleware.mcp.exceptions import GraphAPIError, GraphValidationError
from robosystems.middleware.mcp.tools.constants import (
  INVESTOR_AMOUNT_GUIDANCE,
  LEDGER_AMOUNT_GUIDANCE,
  LEDGER_STATUS_GUIDANCE,
  MATERIALIZED_GRAPH_GUIDANCE,
  MATERIALIZED_POSITIONS_GUIDANCE,
)
from robosystems.middleware.mcp.tools.cypher_tool import (
  CypherTool,
  assert_read_only_cypher,
)


@pytest.fixture
def tool() -> CypherTool:
  # _validate_read_only reads only the client's graph_id, so a stand-in client
  # exercises the validator without a live GraphMCPClient.
  return CypherTool(SimpleNamespace(graph_id="kg1a0b70352e2fdcc071f1"))


class TestValidateReadOnly:
  """`_validate_read_only` must reject write, bulk, admin, and DDL operations."""

  @pytest.mark.parametrize(
    "query",
    [
      "LOAD FROM '/etc/passwd' RETURN *",
      "COPY (MATCH (n) RETURN n) TO '/tmp/x.csv'",
      "IMPORT DATABASE '/tmp/dump'",
      "ATTACH '/data/other_tenant' AS x (dbtype kuzu)",
      "INSTALL httpfs",
      "INSTALL httpfs; LOAD FROM 'http://169.254.169.254/latest/meta-data/' RETURN *",
      "EXPORT DATABASE '/tmp/dump'",
      "USE other_database",
    ],
  )
  def test_blocks_bulk_and_admin_operations(self, tool, query):
    """The previously-missed bulk/admin verbs are now rejected."""
    with pytest.raises(ValueError, match="read-only"):
      tool._validate_read_only(query)

  @pytest.mark.parametrize(
    "query",
    [
      "CREATE (n:Foo)",
      "MATCH (n) SET n.x = 1",
      "MATCH (n) DELETE n",
      "MERGE (n:Foo {id: 1})",
      "MATCH (n) REMOVE n.x",
      "DROP TABLE Foo",
    ],
  )
  def test_still_blocks_writes(self, tool, query):
    """Existing write protection is preserved (no regression)."""
    with pytest.raises(ValueError, match="read-only"):
      tool._validate_read_only(query)

  @pytest.mark.parametrize(
    "query",
    [
      "MATCH (t:schema_table) RETURN t",
      "MATCH ()-[r:schema_rel]->() RETURN r",
      "MATCH (t:`schema_table`) RETURN t",
    ],
  )
  def test_blocks_catalog_labels(self, query):
    """The engine's catalog labels are read through get-graph-schema."""
    with pytest.raises(ValueError, match="get-graph-schema"):
      assert_read_only_cypher(query)

  @pytest.mark.parametrize(
    "query",
    [
      "MATCH (n:Entity) RETURN n LIMIT 10",
      "MATCH (a)-[r]->(b) RETURN DISTINCT labels(a)[0], type(r) LIMIT 5",
      # Bulk keyword appears only inside a string literal — must not false-positive
      "MATCH (n) WHERE n.name CONTAINS 'load' RETURN n",
    ],
  )
  def test_allows_legitimate_reads(self, tool, query):
    """Pure reads pass, including bulk keywords quoted inside string literals."""
    tool._validate_read_only(query)  # should not raise


class TestSharedRepositoryReadLimits:
  """The tool applies a shared repository's declared read limits itself.

  The Operator path reaches the engine through this tool without the
  StatementKernel, so the rule has to hold here too.
  """

  STATEMENT = "MATCH (f:Fact) WHERE f.value CONTAINS 'going concern' RETURN f LIMIT 5"

  def test_refused_on_the_shared_repository(self):
    tool = CypherTool(SimpleNamespace(graph_id="sec"))
    with pytest.raises(ValueError, match="search-text") as refused:
      tool._validate_read_only(self.STATEMENT)
    # Corpus search is named only on a deployment that runs OpenSearch.
    assert "search-documents" not in str(refused.value)

  def test_the_refusal_names_corpus_search_where_it_runs(self, monkeypatch):
    from robosystems.config.env import EnvConfig

    monkeypatch.setattr(EnvConfig, "SEMANTIC_SEARCH_ENABLED", True)
    monkeypatch.setattr(EnvConfig, "OPENSEARCH_ENABLED", True)
    tool = CypherTool(SimpleNamespace(graph_id="sec"))
    with pytest.raises(ValueError, match="search-documents"):
      tool._validate_read_only(self.STATEMENT)

  def test_refused_on_a_shared_repository_subgraph(self):
    with pytest.raises(ValueError, match=r"Fact\.value"):
      assert_read_only_cypher(self.STATEMENT, "sec_historical")

  def test_same_statement_allowed_on_a_tenant_graph(self, tool):
    tool._validate_read_only(self.STATEMENT)  # should not raise

  def test_no_graph_id_applies_no_repository_limits(self):
    assert_read_only_cypher(self.STATEMENT)  # should not raise


class TestLedgerAmountGuidance:
  """Graph ledger amounts are dollars; the close and schedule tools speak cents.

  Two different models divided graph amounts by 100 after reading a cents rule
  in another tool's description, so the unit is stated wherever a ledger query
  is written.
  """

  @staticmethod
  def _tool(graph_id: str, extensions: tuple[str, ...]) -> CypherTool:
    return CypherTool(SimpleNamespace(graph_id=graph_id), schema_extensions=extensions)

  def test_ledger_graph_states_dollars(self):
    description = self._tool(
      "kg1a0b70352e2fdcc071f1", ("roboledger",)
    ).get_tool_definition()["description"]
    assert LEDGER_AMOUNT_GUIDANCE in description
    assert description.index(LEDGER_STATUS_GUIDANCE) < description.index(
      LEDGER_AMOUNT_GUIDANCE
    )

  def test_non_ledger_graph_omits_it(self):
    description = self._tool("kg1a0b70352e2fdcc071f1", ()).get_tool_definition()[
      "description"
    ]
    assert LEDGER_AMOUNT_GUIDANCE not in description

  def test_sec_repository_omits_it(self):
    description = self._tool("sec", ("roboledger",)).get_tool_definition()[
      "description"
    ]
    assert LEDGER_AMOUNT_GUIDANCE not in description


class TestFactAggregationGuidance:
  """How Facts combine depends on their fact set: a concept on several
  statements is several report Facts with one value, taken once; two
  schedules booking to one account are two amounts, summed."""

  def test_facts_are_aggregated_distinct_or_anchored(self):
    assert "always safe to aggregate" not in LEDGER_STATUS_GUIDANCE
    assert "`DISTINCT`" in LEDGER_STATUS_GUIDANCE
    assert "FactSet" in LEDGER_STATUS_GUIDANCE

  def test_report_and_schedule_sets_combine_differently(self):
    assert "factset_type" in LEDGER_STATUS_GUIDANCE
    assert "`schedule`" in LEDGER_STATUS_GUIDANCE
    assert "Sum them" in LEDGER_STATUS_GUIDANCE

  def test_a_balance_points_at_the_trial_balance(self):
    assert "`get-trial-balance`" in LEDGER_STATUS_GUIDANCE

  def test_the_fact_node_says_the_same(self):
    from robosystems.schemas.extensions.roboledger import REPORTING_NODES

    fact = next(n for n in REPORTING_NODES if n.name == "Fact")
    assert "schedule" in fact.description
    assert "once" in fact.description


class TestPropertyDiscoveryExample:
  """On LadybugDB `keys(n)` over an unlabeled match is the union of every
  node table's columns, so the example reads the catalog instead."""

  @pytest.mark.parametrize(
    "graph_id", ["kg1a0b7042ceafb8156215", "kg1a0b7042ceafb8156215_memory"]
  )
  def test_properties_come_from_the_table_catalog(self, graph_id):
    description = CypherTool(
      SimpleNamespace(graph_id=graph_id), schema_extensions=()
    ).get_tool_definition()["description"]
    assert "MATCH (n) RETURN label(n) AS label, keys(n)" not in description
    assert "CALL show_tables()" in description
    assert "CALL table_info(" in description


class TestInvestorAmountGuidance:
  """The graph's Position amounts are dollars; the investor API returns the
  same field names in cents, so the unit is stated where Cypher is written."""

  @staticmethod
  def _description(graph_id: str, extensions: tuple[str, ...]) -> str:
    tool = CypherTool(SimpleNamespace(graph_id=graph_id), schema_extensions=extensions)
    return tool.get_tool_definition()["description"]

  def test_investor_graph_states_dollars(self):
    assert INVESTOR_AMOUNT_GUIDANCE in self._description(
      "kg1a0b7042ceafb8156215", ("roboinvestor",)
    )

  def test_ledger_only_graph_omits_it(self):
    assert INVESTOR_AMOUNT_GUIDANCE not in self._description(
      "kg1a0b70352e2fdcc071f1", ("roboledger",)
    )

  def test_graph_with_both_extensions_states_both(self):
    description = self._description(
      "kg1a0b7042ceafb8156215", ("roboledger", "roboinvestor")
    )
    assert LEDGER_AMOUNT_GUIDANCE in description
    assert INVESTOR_AMOUNT_GUIDANCE in description

  def test_sec_repository_omits_it(self):
    assert INVESTOR_AMOUNT_GUIDANCE not in self._description(
      "sec", ("roboledger", "roboinvestor")
    )


class TestMaterializedGraphGuidance:
  """A tenant ledger's graph trails its writes until the next materialization,
  so live-state reads are routed to the typed tools. The shared repository has
  no live books behind it, so it never carries the note."""

  @staticmethod
  def _description(graph_id: str, extensions: tuple[str, ...]) -> str:
    tool = CypherTool(SimpleNamespace(graph_id=graph_id), schema_extensions=extensions)
    return tool.get_tool_definition()["description"]

  @pytest.mark.parametrize(
    "extensions", [("roboledger",), ("roboledger", "roboinvestor")]
  )
  def test_tenant_ledger_graph_states_it(self, extensions):
    assert MATERIALIZED_GRAPH_GUIDANCE in self._description(
      "kg1a0b70352e2fdcc071f1", extensions
    )

  def test_an_investor_graph_states_the_lag_without_ledger_tools(self):
    """The ledger note routes to ledger reads an investor graph does not serve."""
    description = self._description("kg1a0b70352e2fdcc071f1", ("roboinvestor",))
    assert MATERIALIZED_GRAPH_GUIDANCE not in description
    assert MATERIALIZED_POSITIONS_GUIDANCE in description

  def test_a_subgraph_carries_no_ledger_guidance(self):
    """A subgraph is written directly and serves no ledger tool."""
    description = self._description("kg1a0b70352e2fdcc071f1_ws", ("roboledger",))
    assert MATERIALIZED_GRAPH_GUIDANCE not in description
    assert LEDGER_AMOUNT_GUIDANCE not in description
    assert "`get-example-queries`" in description

  def test_example_queries_named_only_with_the_ledger_extension(self):
    assert "get-example-queries" not in self._description("kg1a0b70352e2fdcc071f1", ())

  def test_it_precedes_the_query_guidance(self):
    description = self._description("kg1a0b70352e2fdcc071f1", ("roboledger",))
    assert description.index(MATERIALIZED_GRAPH_GUIDANCE) < description.index(
      LEDGER_STATUS_GUIDANCE
    )

  def test_custom_graph_omits_it(self):
    assert MATERIALIZED_GRAPH_GUIDANCE not in self._description(
      "kg1a0b70352e2fdcc071f1", ()
    )

  @pytest.mark.parametrize("graph_id", ["sec", "sec_historical"])
  def test_shared_repository_omits_it(self, graph_id):
    assert MATERIALIZED_GRAPH_GUIDANCE not in self._description(
      graph_id, ("roboledger", "roboinvestor")
    )


class TestExecuteErrorClass:
  """The rewrapped error keeps telling a caller's mistake from a fault."""

  @pytest.mark.asyncio
  @pytest.mark.parametrize(
    ("raised", "expected"),
    [
      (GraphValidationError("Binder exception"), GraphValidationError),
      (GraphAPIError("Server error"), GraphAPIError),
    ],
  )
  async def test_error_class_survives(self, raised, expected):
    async def fail(*_args, **_kwargs):
      raise raised

    tool = CypherTool(
      SimpleNamespace(graph_id="kg1a0b70352e2fdcc071f1", execute_query=fail)
    )
    with pytest.raises(GraphAPIError) as excinfo:
      await tool.execute({"query": "MATCH (n) RETURN n LIMIT 1"})
    assert type(excinfo.value) is expected
    assert str(excinfo.value).startswith("Query execution failed: ")
