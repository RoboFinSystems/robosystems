"""Tests for the subgraph write/DDL MCP tools."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from robosystems.middleware.mcp.tools.subgraph_write_tools import (
  AlterSubgraphTableTool,
  CreateSubgraphNodeTableTool,
  CreateSubgraphRelationshipTableTool,
  DropSubgraphTableTool,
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


SCHEMA_OPS = "robosystems.operations.graph.subgraph_schema"

_SCHEMA_TOOLS = [
  (
    CreateSubgraphNodeTableTool,
    "create-subgraph-node-table",
    "create_node_table",
    {
      "table_name": "Person",
      "properties": [{"name": "identifier", "type": "STRING", "is_primary_key": True}],
    },
  ),
  (
    CreateSubgraphRelationshipTableTool,
    "create-subgraph-relationship-table",
    "create_relationship_table",
    {"table_name": "KNOWS", "from_node": "Person", "to_node": "Person"},
  ),
  (
    AlterSubgraphTableTool,
    "alter-subgraph-table",
    "alter_table",
    {
      "table_name": "Person",
      "action": "add_property",
      "property_name": "age",
      "property_type": "INT64",
    },
  ),
  (
    DropSubgraphTableTool,
    "drop-subgraph-table",
    "drop_table",
    {"table_name": "Person"},
  ),
]


class TestSubgraphSchemaTools:
  """The four table tools are thin: each refuses a non-subgraph and hands the
  call to the operations layer, whose refusals come back as error results."""

  @pytest.mark.unit
  @pytest.mark.parametrize(("tool_cls", "name", "op", "args"), _SCHEMA_TOOLS)
  def test_definition_names_the_subgraph_scope(
    self, mock_subgraph_client, tool_cls, name, op, args
  ):
    defn = tool_cls(mock_subgraph_client).get_tool_definition()
    assert defn["name"] == name
    assert "Subgraphs only" in defn["description"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  @pytest.mark.parametrize(("tool_cls", "name", "op", "args"), _SCHEMA_TOOLS)
  async def test_refused_on_a_parent_graph(
    self, mock_parent_client, tool_cls, name, op, args
  ):
    with patch(f"{SCHEMA_OPS}.{op}", new=AsyncMock()) as run:
      result = await tool_cls(mock_parent_client).execute(args)
    assert result["error"] == "subgraph_required"
    run.assert_not_awaited()

  @pytest.mark.asyncio
  @pytest.mark.unit
  @pytest.mark.parametrize(("tool_cls", "name", "op", "args"), _SCHEMA_TOOLS)
  async def test_refused_on_a_shared_repository_subgraph(
    self, tool_cls, name, op, args
  ):
    client = MagicMock()
    client.graph_id = "sec_historical"
    with patch(f"{SCHEMA_OPS}.{op}", new=AsyncMock()) as run:
      result = await tool_cls(client).execute(args)
    assert result["error"] == "read_only"
    run.assert_not_awaited()

  @pytest.mark.asyncio
  @pytest.mark.unit
  @pytest.mark.parametrize(("tool_cls", "name", "op", "args"), _SCHEMA_TOOLS)
  async def test_delegates_to_the_operation(
    self, mock_subgraph_client, tool_cls, name, op, args
  ):
    done = {"success": True, "table_name": args["table_name"]}
    with patch(f"{SCHEMA_OPS}.{op}", new=AsyncMock(return_value=done)) as run:
      result = await tool_cls(mock_subgraph_client).execute(args)
    assert result == done
    assert run.await_args.kwargs["graph_id"] == mock_subgraph_client.graph_id
    assert run.await_args.kwargs["table_name"] == args["table_name"]

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_refusal_comes_back_as_an_error_result(self, mock_subgraph_client):
    from robosystems.operations.graph.subgraph_schema import SubgraphSchemaError

    refusal = SubgraphSchemaError(
      "graph_busy", "An import is running", 30, table_name="Person"
    )
    with patch(f"{SCHEMA_OPS}.drop_table", new=AsyncMock(side_effect=refusal)):
      result = await DropSubgraphTableTool(mock_subgraph_client).execute(
        {"table_name": "Person"}
      )
    assert result == {
      "error": "graph_busy",
      "message": "An import is running",
      "table_name": "Person",
      "retry_after_seconds": 30,
    }

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_any_other_failure_raises(self, mock_subgraph_client):
    from robosystems.middleware.mcp.exceptions import GraphAPIError

    with patch(
      f"{SCHEMA_OPS}.drop_table", new=AsyncMock(side_effect=RuntimeError("down"))
    ):
      with pytest.raises(GraphAPIError):
        await DropSubgraphTableTool(mock_subgraph_client).execute(
          {"table_name": "Person"}
        )

  @pytest.mark.unit
  def test_drop_and_alter_are_marked_destructive(self):
    from robosystems.middleware.mcp.tools.annotations import tool_hints

    for name in ("alter-subgraph-table", "drop-subgraph-table"):
      assert tool_hints(name).destructive is True
    for name in ("create-subgraph-node-table", "create-subgraph-relationship-table"):
      assert tool_hints(name).destructive is False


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


class TestDdlClearsSchemaCache:
  """A successful table tool call through the dispatcher drops the in-process
  schema cache; a refused one leaves it."""

  @pytest.mark.asyncio
  @pytest.mark.unit
  @pytest.mark.parametrize(("tool_cls", "name", "op", "args"), _SCHEMA_TOOLS)
  async def test_schema_cache_cleared(
    self, mock_subgraph_client, tool_cls, name, op, args
  ):
    from robosystems.middleware.mcp.tools.manager import GraphMCPTools

    tools = GraphMCPTools(mock_subgraph_client)
    tools.schema_tools = {name: tool_cls(mock_subgraph_client)}
    tools.schema_tool._schema_cache = [{"label": "Stale"}]
    tools.schema_tool._schema_cache_time = 1e18

    with patch(f"{SCHEMA_OPS}.{op}", new=AsyncMock(return_value={"success": True})):
      result = await tools.call_tool(name, args, return_raw=True)

    assert result["success"] is True
    assert tools.schema_tool._schema_cache is None

  @pytest.mark.asyncio
  @pytest.mark.unit
  async def test_a_refusal_keeps_the_cache(self, mock_subgraph_client):
    from robosystems.middleware.mcp.tools.manager import GraphMCPTools
    from robosystems.operations.graph.subgraph_schema import SubgraphSchemaError

    tools = GraphMCPTools(mock_subgraph_client)
    tools.schema_tools = {
      "drop-subgraph-table": DropSubgraphTableTool(mock_subgraph_client)
    }
    tools.schema_tool._schema_cache = [{"label": "Kept"}]
    tools.schema_tool._schema_cache_time = 1e18

    refusal = SubgraphSchemaError("no_such_table", "No table named 'Nope'")
    with patch(f"{SCHEMA_OPS}.drop_table", new=AsyncMock(side_effect=refusal)):
      result = await tools.call_tool(
        "drop-subgraph-table", {"table_name": "Nope"}, return_raw=True
      )

    assert result["error"] == "no_such_table"
    assert tools.schema_tool._schema_cache == [{"label": "Kept"}]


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
