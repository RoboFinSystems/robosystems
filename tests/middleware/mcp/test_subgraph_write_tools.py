"""Tests for the subgraph write/DDL MCP tools."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from robosystems.middleware.mcp.tools.subgraph_write_tools import (
  AddNodeTableTool,
  AddRelationshipTableTool,
  WriteCypherTool,
  _validate_subgraph_context,
  _validate_write_query,
)


@pytest.fixture
def mock_subgraph_client():
  """Mock client pointing to a subgraph."""
  client = MagicMock()
  client.graph_id = "kg1234567890abcdef_scratch"
  client.execute_query = AsyncMock(return_value=[])
  client.graph_client = MagicMock()
  client.graph_client.install_schema = AsyncMock(
    return_value={
      "success": True,
      "message": "Schema installed",
      "statements_executed": 1,
    }
  )
  return client


@pytest.fixture
def mock_parent_client():
  """Mock client pointing to a parent graph (not a subgraph)."""
  client = MagicMock()
  client.graph_id = "kg1234567890abcdef"
  client.execute_query = AsyncMock(return_value=[])
  client.graph_client = MagicMock()
  return client


def _graph_tables(*names):
  """The Graph API client start_import reads the table list through."""
  from unittest.mock import patch

  client = MagicMock()
  client.get_schema = AsyncMock(
    return_value=[{"name": name, "type": "NODE"} for name in names]
  )
  client.close = AsyncMock()
  return patch(
    "robosystems.graph_api.client.factory.GraphClientFactory.create_client",
    AsyncMock(return_value=client),
  )


class TestValidateSubgraphContext:
  """Tests for subgraph-only enforcement."""

  @pytest.mark.unit
  def test_subgraph_passes(self):
    assert _validate_subgraph_context("kg1234567890abcdef_scratch") is None

  @pytest.mark.unit
  def test_parent_graph_blocked(self):
    result = _validate_subgraph_context("kg1234567890abcdef")
    assert result is not None
    assert result["error"] == "subgraph_required"

  @pytest.mark.unit
  def test_shared_repo_parent_blocked(self):
    """Shared repo parent (e.g., 'sec') is not a subgraph, so blocked."""
    result = _validate_subgraph_context("sec")
    assert result is not None
    assert result["error"] == "subgraph_required"

  @pytest.mark.unit
  def test_shared_repo_subgraph_blocked(self):
    """Shared repo subgraph (e.g., 'sec_historical') is read-only."""
    result = _validate_subgraph_context("sec_historical")
    assert result is not None
    assert result["error"] == "read_only"

  @pytest.mark.unit
  def test_shared_repo_another_subgraph_blocked(self):
    """Another shared repo subgraph name is also read-only."""
    result = _validate_subgraph_context("sec_archive2024")
    assert result is not None
    assert result["error"] == "read_only"


class TestValidateWriteQuery:
  """Tests for write query validation."""

  @pytest.mark.unit
  def test_create_allowed(self):
    assert _validate_write_query("CREATE (n:Concept {name: 'test'})") is None

  @pytest.mark.unit
  def test_merge_allowed(self):
    assert _validate_write_query("MERGE (n:Concept {identifier: 'c1'})") is None

  @pytest.mark.unit
  def test_set_allowed(self):
    assert _validate_write_query("MATCH (n:Concept) SET n.name = 'new'") is None

  @pytest.mark.unit
  def test_delete_allowed(self):
    assert _validate_write_query("MATCH (n:Concept) DELETE n") is None

  @pytest.mark.unit
  def test_detach_delete_allowed(self):
    assert _validate_write_query("MATCH (n:Concept) DETACH DELETE n") is None

  @pytest.mark.unit
  def test_remove_allowed(self):
    assert _validate_write_query("MATCH (n:Concept) REMOVE n.category") is None

  @pytest.mark.unit
  def test_read_only_blocked(self):
    result = _validate_write_query("MATCH (n) RETURN n")
    assert result is not None
    assert "write operation" in result

  @pytest.mark.unit
  def test_catalog_label_blocked(self):
    result = _validate_write_query("MATCH (t:schema_table) SET t.x = 1")
    assert result is not None
    assert "get-graph-schema" in result

  @pytest.mark.unit
  def test_drop_blocked(self):
    result = _validate_write_query("DROP TABLE Concept")
    assert result is not None
    assert "Blocked" in result

  @pytest.mark.unit
  def test_alter_blocked(self):
    result = _validate_write_query("ALTER TABLE Concept ADD COLUMN x STRING")
    assert result is not None
    assert "Blocked" in result

  @pytest.mark.unit
  def test_create_node_table_blocked(self):
    result = _validate_write_query("CREATE NODE TABLE Foo(id STRING, PRIMARY KEY(id))")
    assert result is not None
    assert "Blocked" in result

  @pytest.mark.unit
  def test_opaque_statement_call_blocked(self):
    """CALL GQL('...') classifies as a write, so it would satisfy the
    write requirement — and the DDL/bulk/admin gates cannot see inside the
    string. The tool refuses the shape itself rather than relying on the
    engine-side validator."""
    result = _validate_write_query(
      "CALL GQL('CREATE NODE TABLE Evil(id INT64, PRIMARY KEY(id))')"
    )
    assert result is not None
    assert "CALL GQL" in result

  @pytest.mark.unit
  def test_quoted_procedure_name_blocked(self):
    """A backtick-quoted CALL target resolves to the same procedure in the
    engine but is masked before the analyzer reads the name — the tool
    refuses the quoted shape rather than trusting a name it cannot see."""
    result = _validate_write_query(
      "CALL `GQL`('CREATE NODE TABLE Evil(id INT64, PRIMARY KEY(id))')"
    )
    assert result is not None
    assert "quoted procedure name" in result

  @pytest.mark.unit
  def test_load_csv_blocked(self):
    result = _validate_write_query("LOAD CSV FROM 'file.csv' AS row CREATE (n:Foo)")
    assert result is not None
    assert "Blocked" in result

  @pytest.mark.unit
  def test_keyword_in_string_literal_not_blocked(self):
    # "DROP" in a string value should not trigger the block
    result = _validate_write_query("CREATE (n:Concept {name: 'DROP this idea'})")
    assert result is None


class TestWriteCypherTool:
  """Tests for WriteCypherTool."""

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_tool_definition(self, mock_subgraph_client):
    tool = WriteCypherTool(mock_subgraph_client)
    defn = tool.get_tool_definition()
    assert defn["name"] == "write-graph-cypher"
    assert "query" in defn["inputSchema"]["properties"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_write_success(self, mock_subgraph_client):
    tool = WriteCypherTool(mock_subgraph_client)
    result = await tool.execute(
      {"query": "CREATE (n:Concept {identifier: 'c1', name: 'test'})"}
    )
    assert result["success"] is True
    mock_subgraph_client.execute_query.assert_called_once()

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_blocked_on_parent_graph(self, mock_parent_client):
    tool = WriteCypherTool(mock_parent_client)
    result = await tool.execute(
      {"query": "CREATE (n:Concept {identifier: 'c1', name: 'test'})"}
    )
    assert result["error"] == "subgraph_required"
    mock_parent_client.execute_query.assert_not_called()

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_empty_query_rejected(self, mock_subgraph_client):
    tool = WriteCypherTool(mock_subgraph_client)
    result = await tool.execute({"query": ""})
    assert result["error"] == "invalid_query"

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_read_query_rejected(self, mock_subgraph_client):
    tool = WriteCypherTool(mock_subgraph_client)
    result = await tool.execute({"query": "MATCH (n) RETURN n"})
    assert result["error"] == "invalid_query"


class TestAddNodeTableTool:
  """Tests for AddNodeTableTool."""

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_tool_definition(self, mock_subgraph_client):
    tool = AddNodeTableTool(mock_subgraph_client)
    defn = tool.get_tool_definition()
    assert defn["name"] == "add-node-table"
    assert "table_name" in defn["inputSchema"]["properties"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_create_node_table_success(self, mock_subgraph_client):
    tool = AddNodeTableTool(mock_subgraph_client)
    result = await tool.execute(
      {
        "table_name": "CompanyProfile",
        "properties": [
          {"name": "identifier", "type": "STRING", "is_primary_key": True},
          {"name": "ticker", "type": "STRING"},
          {"name": "sector", "type": "STRING"},
        ],
      }
    )
    assert result["success"] is True
    assert result["table_name"] == "CompanyProfile"
    mock_subgraph_client.graph_client.install_schema.assert_called_once()
    call_args = mock_subgraph_client.graph_client.install_schema.call_args
    ddl = call_args.kwargs["custom_ddl"]
    assert "CREATE NODE TABLE IF NOT EXISTS `CompanyProfile`" in ddl
    assert "PRIMARY KEY(`identifier`)" in ddl

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_blocked_on_parent_graph(self, mock_parent_client):
    tool = AddNodeTableTool(mock_parent_client)
    result = await tool.execute(
      {
        "table_name": "Foo",
        "properties": [
          {"name": "identifier", "type": "STRING", "is_primary_key": True}
        ],
      }
    )
    assert result["error"] == "subgraph_required"

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_invalid_table_name(self, mock_subgraph_client):
    tool = AddNodeTableTool(mock_subgraph_client)
    result = await tool.execute(
      {
        "table_name": "123bad",
        "properties": [
          {"name": "identifier", "type": "STRING", "is_primary_key": True}
        ],
      }
    )
    assert result["error"] == "invalid_table_name"

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_missing_primary_key(self, mock_subgraph_client):
    tool = AddNodeTableTool(mock_subgraph_client)
    result = await tool.execute(
      {
        "table_name": "Foo",
        "properties": [{"name": "name", "type": "STRING"}],
      }
    )
    assert result["error"] == "missing_primary_key"

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_invalid_property_type(self, mock_subgraph_client):
    tool = AddNodeTableTool(mock_subgraph_client)
    result = await tool.execute(
      {
        "table_name": "Foo",
        "properties": [
          {"name": "identifier", "type": "BIGINT", "is_primary_key": True}
        ],
      }
    )
    assert result["error"] == "invalid_property_type"

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_empty_properties(self, mock_subgraph_client):
    tool = AddNodeTableTool(mock_subgraph_client)
    result = await tool.execute({"table_name": "Foo", "properties": []})
    assert result["error"] == "invalid_properties"


class TestAddRelationshipTableTool:
  """Tests for AddRelationshipTableTool."""

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_tool_definition(self, mock_subgraph_client):
    tool = AddRelationshipTableTool(mock_subgraph_client)
    defn = tool.get_tool_definition()
    assert defn["name"] == "add-relationship-table"
    assert "from_node" in defn["inputSchema"]["properties"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_create_relationship_success(self, mock_subgraph_client):
    tool = AddRelationshipTableTool(mock_subgraph_client)
    result = await tool.execute(
      {
        "table_name": "FINDING_SUPPORTS",
        "from_node": "ResearchFinding",
        "to_node": "Concept",
        "properties": [{"name": "strength", "type": "DOUBLE"}],
      }
    )
    assert result["success"] is True
    assert result["table_name"] == "FINDING_SUPPORTS"
    call_args = mock_subgraph_client.graph_client.install_schema.call_args
    ddl = call_args.kwargs["custom_ddl"]
    assert "CREATE REL TABLE IF NOT EXISTS `FINDING_SUPPORTS`" in ddl
    assert "FROM `ResearchFinding` TO `Concept`" in ddl
    assert "`strength` DOUBLE" in ddl

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_relationship_without_properties(self, mock_subgraph_client):
    tool = AddRelationshipTableTool(mock_subgraph_client)
    result = await tool.execute(
      {
        "table_name": "LINKS_TO",
        "from_node": "Concept",
        "to_node": "Concept",
      }
    )
    assert result["success"] is True
    call_args = mock_subgraph_client.graph_client.install_schema.call_args
    ddl = call_args.kwargs["custom_ddl"]
    assert "FROM `Concept` TO `Concept`)" in ddl

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_blocked_on_parent_graph(self, mock_parent_client):
    tool = AddRelationshipTableTool(mock_parent_client)
    result = await tool.execute(
      {
        "table_name": "REL",
        "from_node": "A",
        "to_node": "B",
      }
    )
    assert result["error"] == "subgraph_required"

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_invalid_from_node(self, mock_subgraph_client):
    tool = AddRelationshipTableTool(mock_subgraph_client)
    result = await tool.execute(
      {
        "table_name": "REL",
        "from_node": "123bad",
        "to_node": "Concept",
      }
    )
    assert result["error"] == "invalid_from_node"


@pytest.fixture
def mock_shared_subgraph_client():
  """Mock client pointing to a shared repository subgraph (read-only)."""
  client = MagicMock()
  client.graph_id = "sec_historical"
  client.execute_query = AsyncMock(return_value=[])
  client.graph_client = MagicMock()
  client.graph_client.install_schema = AsyncMock(
    return_value={
      "success": True,
      "message": "Schema installed",
      "statements_executed": 1,
    }
  )
  return client


class TestSharedRepoWriteProtection:
  """All write tools must block writes on shared repository subgraphs."""

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_write_cypher_blocked_on_shared_subgraph(
    self, mock_shared_subgraph_client
  ):
    tool = WriteCypherTool(mock_shared_subgraph_client)
    result = await tool.execute(
      {"query": "CREATE (n:Entity {identifier: 'test', name: 'Test'})"}
    )
    assert result["error"] == "read_only"
    mock_shared_subgraph_client.execute_query.assert_not_called()

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_add_node_table_blocked_on_shared_subgraph(
    self, mock_shared_subgraph_client
  ):
    tool = AddNodeTableTool(mock_shared_subgraph_client)
    result = await tool.execute(
      {
        "table_name": "TestNode",
        "properties": [
          {"name": "identifier", "type": "STRING", "is_primary_key": True}
        ],
      }
    )
    assert result["error"] == "read_only"
    mock_shared_subgraph_client.graph_client.install_schema.assert_not_called()

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_add_relationship_table_blocked_on_shared_subgraph(
    self, mock_shared_subgraph_client
  ):
    tool = AddRelationshipTableTool(mock_shared_subgraph_client)
    result = await tool.execute(
      {"table_name": "TEST_REL", "from_node": "Entity", "to_node": "Entity"}
    )
    assert result["error"] == "read_only"
    mock_shared_subgraph_client.graph_client.install_schema.assert_not_called()


@pytest.mark.unit
def _catalog(tables, columns, connections=()):
  """An execute_query that answers SHOW_TABLES, TABLE_INFO and SHOW_CONNECTION."""

  async def run(query, parameters=None):
    if "SHOW_TABLES" in query:
      return tables
    if "TABLE_INFO" in query:
      return [{"name": c} for c in columns]
    if "SHOW_CONNECTION" in query:
      return [
        {"source table name": f, "destination table name": t} for f, t in connections
      ]
    return []

  return AsyncMock(side_effect=run)


_PERSON = {
  "table_name": "Person",
  "properties": [
    {"name": "identifier", "type": "STRING", "is_primary_key": True},
    {"name": "name", "type": "STRING"},
  ],
}


class TestExistingTable:
  """The DDL is IF NOT EXISTS: a repeat call must say what the table really
  holds, never report requested properties it did not add."""

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_same_node_table_is_unchanged(self, mock_subgraph_client):
    mock_subgraph_client.execute_query = _catalog(
      [{"name": "Person", "type": "NODE"}], ["identifier", "name"]
    )
    result = await AddNodeTableTool(mock_subgraph_client).execute(_PERSON)
    assert result["success"] is True
    assert result["created"] is False
    mock_subgraph_client.graph_client.install_schema.assert_not_called()

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_new_property_on_existing_node_table_is_refused(
    self, mock_subgraph_client
  ):
    mock_subgraph_client.execute_query = _catalog(
      [{"name": "Person", "type": "NODE"}], ["identifier"]
    )
    result = await AddNodeTableTool(mock_subgraph_client).execute(_PERSON)
    assert result["error"] == "table_exists"
    assert result["missing_properties"] == ["name"]
    assert result["properties"] == ["identifier"]
    mock_subgraph_client.graph_client.install_schema.assert_not_called()

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_node_table_named_like_a_relationship_is_refused(
    self, mock_subgraph_client
  ):
    mock_subgraph_client.execute_query = _catalog(
      [{"name": "PERSON", "type": "REL"}], []
    )
    result = await AddNodeTableTool(mock_subgraph_client).execute(_PERSON)
    assert result["error"] == "table_exists"
    mock_subgraph_client.graph_client.install_schema.assert_not_called()

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_same_relationship_table_is_unchanged(self, mock_subgraph_client):
    mock_subgraph_client.execute_query = _catalog(
      [{"name": "WORKS_ON", "type": "REL"}], ["since"], [("Person", "Project")]
    )
    result = await AddRelationshipTableTool(mock_subgraph_client).execute(
      {
        "table_name": "WORKS_ON",
        "from_node": "Person",
        "to_node": "Project",
        "properties": [{"name": "since", "type": "STRING"}],
      }
    )
    assert result["success"] is True
    assert result["created"] is False
    mock_subgraph_client.graph_client.install_schema.assert_not_called()

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_relationship_table_with_other_endpoints_is_refused(
    self, mock_subgraph_client
  ):
    mock_subgraph_client.execute_query = _catalog(
      [{"name": "WORKS_ON", "type": "REL"}], [], [("Person", "Project")]
    )
    result = await AddRelationshipTableTool(mock_subgraph_client).execute(
      {"table_name": "WORKS_ON", "from_node": "Person", "to_node": "Team"}
    )
    assert result["error"] == "table_exists"
    assert result["connections"] == [{"from_node": "Person", "to_node": "Project"}]
    assert "Person -> Project" in result["message"]
    mock_subgraph_client.graph_client.install_schema.assert_not_called()

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_new_table_is_created(self, mock_subgraph_client):
    mock_subgraph_client.execute_query = _catalog(
      [{"name": "Project", "type": "NODE"}], ["identifier"]
    )
    result = await AddNodeTableTool(mock_subgraph_client).execute(_PERSON)
    assert result["success"] is True
    assert result["created"] is True
    mock_subgraph_client.graph_client.install_schema.assert_called_once()


class TestDdlClearsSchemaCache:
  """A successful DDL tool call through the dispatcher drops the schema cache."""

  @pytest.mark.asyncio
  @pytest.mark.parametrize(
    ("tool_name", "attr", "tool_cls", "arguments"),
    [
      (
        "add-node-table",
        "add_node_table_tool",
        AddNodeTableTool,
        {
          "table_name": "CompanyProfile",
          "properties": [
            {"name": "identifier", "type": "STRING", "is_primary_key": True}
          ],
        },
      ),
      (
        "add-relationship-table",
        "add_relationship_table_tool",
        AddRelationshipTableTool,
        {"table_name": "OWNS", "from_node": "Company", "to_node": "Asset"},
      ),
    ],
  )
  async def test_schema_cache_cleared(
    self, mock_subgraph_client, tool_name, attr, tool_cls, arguments
  ):
    from robosystems.middleware.mcp.tools.manager import GraphMCPTools

    tools = GraphMCPTools(mock_subgraph_client)
    setattr(tools, attr, tool_cls(mock_subgraph_client))
    tools.schema_tool._schema_cache = [{"label": "Stale"}]
    tools.schema_tool._schema_cache_time = 1e18

    result = await tools.call_tool(tool_name, arguments, return_raw=True)

    assert result["success"] is True
    assert tools.schema_tool._schema_cache is None


class TestSubgraphImportTools:
  """The two bulk-import tools: subgraph-only, and thin over the operation."""

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_create_is_refused_on_a_parent_graph(self, mock_parent_client):
    from robosystems.middleware.mcp.tools.subgraph_write_tools import (
      CreateSubgraphImportTool,
    )

    result = await CreateSubgraphImportTool(mock_parent_client).execute(
      {"tables": ["Person"]}
    )
    assert result["error"] == "subgraph_required"

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_create_returns_uploads_and_the_next_step(self, mock_subgraph_client):
    from unittest.mock import patch

    from robosystems.middleware.mcp.tools.subgraph_write_tools import (
      CreateSubgraphImportTool,
    )

    mock_subgraph_client.user = MagicMock(id="user_1")
    with (
      _graph_tables("Person"),
      patch(
        "robosystems.operations.uploads.presign_upload", return_value="https://put"
      ),
    ):
      result = await CreateSubgraphImportTool(mock_subgraph_client).execute(
        {"tables": ["Person"]}
      )

    assert result["uploads"] == [{"table_name": "Person", "upload_url": "https://put"}]
    assert "run-subgraph-import" in result["next"]

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_create_refuses_a_table_the_graph_lacks(self, mock_subgraph_client):
    from unittest.mock import patch

    from robosystems.middleware.mcp.tools.subgraph_write_tools import (
      CreateSubgraphImportTool,
    )

    mock_subgraph_client.user = MagicMock(id="user_1")
    with (
      _graph_tables("Person"),
      patch("robosystems.operations.uploads.presign_upload") as presign,
    ):
      result = await CreateSubgraphImportTool(mock_subgraph_client).execute(
        {"tables": ["Person", "Widget"]}
      )

    assert result["error"] == "invalid_input"
    assert "Widget" in result["message"]
    presign.assert_not_called()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_bad_table_name_is_an_input_error(self, mock_subgraph_client):
    from robosystems.middleware.mcp.tools.subgraph_write_tools import (
      CreateSubgraphImportTool,
    )

    mock_subgraph_client.user = MagicMock(id="user_1")
    result = await CreateSubgraphImportTool(mock_subgraph_client).execute(
      {"tables": ["bad name"]}
    )
    assert result["error"] == "invalid_input"

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_run_needs_a_user(self, mock_subgraph_client):
    from robosystems.middleware.mcp.tools.subgraph_write_tools import (
      RunSubgraphImportTool,
    )

    mock_subgraph_client.user = None
    result = await RunSubgraphImportTool(mock_subgraph_client).execute(
      {"import_id": "x", "tables": ["Person"]}
    )
    assert result["error"] == "authentication_required"

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_run_is_refused_on_a_parent_graph(self, mock_parent_client):
    from robosystems.middleware.mcp.tools.subgraph_write_tools import (
      RunSubgraphImportTool,
    )

    result = await RunSubgraphImportTool(mock_parent_client).execute(
      {"import_id": "x", "tables": ["Person"]}
    )
    assert result["error"] == "subgraph_required"

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_refused_run_says_why_and_when_to_retry(self, mock_subgraph_client):
    from robosystems.middleware.mcp.tools.subgraph_write_tools import (
      RunSubgraphImportTool,
    )
    from robosystems.operations.graph.subgraph_import import SubgraphImportRefused

    mock_subgraph_client.user = MagicMock(id="user_1")
    with patch(
      "robosystems.operations.graph.subgraph_import.run_import",
      AsyncMock(side_effect=SubgraphImportRefused("writes_paused", "paused", 120)),
    ):
      result = await RunSubgraphImportTool(mock_subgraph_client).execute(
        {"import_id": "x", "tables": ["Person"]}
      )
    assert result == {
      "error": "writes_paused",
      "message": "paused",
      "retry_after_seconds": 120,
    }
