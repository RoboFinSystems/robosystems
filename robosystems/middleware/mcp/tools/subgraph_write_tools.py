"""Schema and data write tools, for subgraphs only.

The parent graph is read-only to raw statements; its writes go through
structured extension ops.
"""

from typing import Any

from robosystems.config.constants import (
  MAX_COLUMNS_PER_FILE,
  MAX_FILE_SIZE_MB,
  MAX_FOOTER_MB,
)
from robosystems.logger import logger
from robosystems.middleware.graph.utils import is_subgraph
from robosystems.operations.graph.subgraph_schema import VALID_PROPERTY_TYPES

from ..client import is_applied_write_refusal
from ..exceptions import GraphAPIError, GraphValidationError
from .base_tool import BaseTool

# Imported lazily: the adapter chain imports back into this package.
_is_shared_repository_or_subgraph = None


def _get_is_shared_repository_or_subgraph():
  global _is_shared_repository_or_subgraph
  if _is_shared_repository_or_subgraph is None:
    from robosystems.config.shared_repositories import is_shared_repository_or_subgraph

    _is_shared_repository_or_subgraph = is_shared_repository_or_subgraph
  return _is_shared_repository_or_subgraph


def _validate_subgraph_context(graph_id: str) -> dict[str, Any] | None:
  """Error dict unless the graph is a non-shared subgraph."""
  if not is_subgraph(graph_id):
    return {
      "error": "subgraph_required",
      "message": "This tool only works on subgraphs, not the parent graph. "
      "Use create-subgraph to create a subgraph first, then run this tool on "
      "it: connect its connector_url (list-subgraphs returns it), or on a "
      "connection that serves many graphs, pass its id as `graph`.",
    }

  if _get_is_shared_repository_or_subgraph()(graph_id):
    return {
      "error": "read_only",
      "message": "Shared repository graphs are read-only. "
      "Write operations are not allowed on shared repositories or their subgraphs.",
    }

  return None


def _validate_write_query(query: str) -> str | None:
  """Error message, or None. Uses the kernel's analyzer predicates, since this
  guard also covers the Operator path, which bypasses the kernel."""
  from robosystems.security.cypher_analyzer import (
    has_opaque_statement_call,
    is_admin_operation,
    is_bulk_operation,
    is_schema_ddl,
    is_write_operation,
    references_catalog_label,
  )

  # A string payload (CALL GQL('...')) counts as a write but is opaque to the
  # gates below; refuse it, as the kernel does.
  if has_opaque_statement_call(query):
    return (
      "Blocked operation detected. Procedures that execute a statement passed "
      "as a string (e.g. CALL GQL), and CALLs with a quoted procedure name, are "
      "not allowed; submit the statement directly with an unquoted name."
    )

  if references_catalog_label(query):
    return (
      "Blocked operation detected. Catalog labels (schema_table, schema_rel) "
      "are not queryable; use get-graph-schema."
    )

  if is_schema_ddl(query) or is_bulk_operation(query) or is_admin_operation(query):
    return "Blocked operation detected. DDL and system operations are not allowed in write queries."

  if not is_write_operation(query):
    return (
      "Query must contain a write operation (CREATE, MERGE, SET, DELETE, REMOVE). "
      "For read queries, use read-graph-cypher instead."
    )

  return None


class WriteCypherTool(BaseTool):
  """Execute write Cypher queries on subgraphs."""

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "write-graph-cypher",
      "description": (
        "Execute a write Cypher query on the active subgraph.\n\n"
        "**WHEN TO USE:**\n"
        "- To create, update or delete data in a subgraph\n"
        "- Only on subgraphs — the parent graph is not writable here\n\n"
        "**PARAMETERS:**\n"
        "- ``query``: Cypher limited to CREATE, MERGE, SET, DELETE, REMOVE\n\n"
        "**RETURNS:** `success`, plus `result` — the rows the query itself "
        "RETURNs, which is empty for a bare CREATE or SET. There is no "
        "affected-row count; to confirm a write, RETURN what you wrote.\n\n"
        "**NOTES:**\n"
        "- Built for crafting a graph a statement at a time. Many rows go in "
        "one call as a list parameter (`UNWIND $rows AS r MERGE ...`): at most "
        "1,000 items and 50,000 characters across them, and 10,000 characters "
        "in any one string. Past a few hundred rows, or for long text, use "
        "create-subgraph-import instead.\n"
        "- The dialect is LadybugDB, not Neo4j, and a refused statement comes "
        "back as one generic validation error, so check the rules below "
        "first.\n"
        "- Every label and relationship type must already exist "
        "(`get-graph-schema`; add one with `create-subgraph-node-table` / "
        "`create-subgraph-relationship-table`), and a relationship only joins the node "
        "tables it was declared between, in that direction.\n"
        "- Only the properties a table declares can be set; there are no "
        "ad-hoc properties.\n"
        "- CREATE needs the node's primary key, and fails if a node with that "
        "key exists: upsert with `MERGE (n:Label {identifier: $id}) SET ...`.\n"
        "- A node's or relationship's type is `label(n)` / `label(r)`: "
        "`type(r)` does not parse, and `labels(n)` returns a string, so "
        "`labels(n)[0]` is not the label.\n\n"
        "**Examples:**\n"
        "```cypher\n"
        "// Create a node\n"
        "CREATE (c:Concept {identifier: 'c1', name: 'revenue', category: 'metric'})\n\n"
        "// Create a relationship\n"
        "MATCH (a:Concept {identifier: 'c1'}), (b:Concept {identifier: 'c2'}) "
        "CREATE (a)-[:CONCEPT_RELATES_TO {relationship_type: 'depends_on'}]->(b)\n\n"
        "// Update a property\n"
        "MATCH (c:Concept {identifier: 'c1'}) SET c.confidence = 0.95\n\n"
        "// Delete a node\n"
        "MATCH (o:Observation {identifier: 'obs1'}) DETACH DELETE o\n"
        "```"
      ),
      "inputSchema": {
        "type": "object",
        "properties": {
          "query": {
            "type": "string",
            "description": "Cypher write query (CREATE, MERGE, SET, DELETE)",
          },
          "parameters": {
            "type": "object",
            "description": "Optional query parameters",
            "additionalProperties": True,
          },
        },
        "required": ["query"],
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    self._log_tool_execution("write-graph-cypher", arguments)

    error = _validate_subgraph_context(self.client.graph_id)
    if error:
      return error

    query = arguments.get("query", "").strip()
    if not query:
      return {"error": "invalid_query", "message": "Query parameter is required"}

    validation_error = _validate_write_query(query)
    if validation_error:
      return {"error": "invalid_query", "message": validation_error}

    parameters = arguments.get("parameters", {})

    try:
      result = await self.client.execute_query(query, parameters)
      return {
        "success": True,
        "result": result,
        "message": "Write query executed successfully",
      }
    except GraphValidationError as e:
      # The write stands; only what it returned was too large to send back.
      if is_applied_write_refusal(str(e)):
        logger.warning(f"Write query applied, result not returned: {e}")
        return {
          "success": True,
          "result": None,
          "result_returned": False,
          "message": str(e),
        }
      # The engine refused the statement: the caller's to change, not a fault.
      logger.warning(f"Write query refused: {e}")
      raise GraphValidationError(f"Write query failed: {e}") from e
    except Exception as e:
      logger.error(f"Write query failed: {e}")
      raise GraphAPIError(f"Write query failed: {e}")


_PROPERTY_TYPE_SCHEMA = {"type": "string", "enum": list(VALID_PROPERTY_TYPES)}


async def _schema_call(name: str, arguments: dict[str, Any], run) -> dict[str, Any]:
  """Run one schema operation: a refusal comes back as an error result, any
  other failure as a GraphAPIError."""
  from robosystems.operations.graph.subgraph_schema import SubgraphSchemaError

  try:
    return await run()
  except SubgraphSchemaError as e:
    return e.as_dict()
  except Exception as e:
    logger.error(
      f"{name} failed: {e}",
      extra={"table_name": arguments.get("table_name"), "error_type": type(e).__name__},
    )
    raise GraphAPIError(f"{name} failed: {e}")


class CreateSubgraphNodeTableTool(BaseTool):
  """Create a node table in the subgraph."""

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "create-subgraph-node-table",
      "description": (
        "Create a node table in this subgraph's schema. Subgraphs only.\n\n"
        "**WHEN TO USE:**\n"
        "- To add a node type the subgraph does not have yet\n\n"
        "**RETURNS:** The table and its properties, with `created: false` when "
        "it already existed with them.\n\n"
        "**NOTES:**\n"
        "- Declare the properties you know now. A repeat call asking for "
        "properties the table lacks is refused; add them with "
        "alter-subgraph-table.\n"
        "- DOUBLE is binary floating point (budget * 1.1 can store "
        "49500.00000000001). Keep money as INT64 in minor units (cents).\n\n"
        "Example — a CompanyProfile node type:\n"
        "```json\n"
        '{"table_name": "CompanyProfile", "properties": [\n'
        '  {"name": "identifier", "type": "STRING", "is_primary_key": true},\n'
        '  {"name": "ticker", "type": "STRING"},\n'
        '  {"name": "sector", "type": "STRING"}\n'
        "]}\n"
        "```"
      ),
      "inputSchema": {
        "type": "object",
        "properties": {
          "table_name": {
            "type": "string",
            "description": "Name for the node table (e.g., 'CompanyProfile')",
          },
          "properties": {
            "type": "array",
            "description": "Property definitions; mark one is_primary_key",
            "items": {
              "type": "object",
              "properties": {
                "name": {"type": "string"},
                "type": _PROPERTY_TYPE_SCHEMA,
                "is_primary_key": {"type": "boolean", "default": False},
              },
              "required": ["name", "type"],
            },
          },
        },
        "required": ["table_name", "properties"],
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    from robosystems.operations.graph.subgraph_schema import create_node_table

    self._log_tool_execution("create-subgraph-node-table", arguments)
    error = _validate_subgraph_context(self.client.graph_id)
    if error:
      return error
    return await _schema_call(
      "create-subgraph-node-table",
      arguments,
      lambda: create_node_table(
        graph_id=self.client.graph_id,
        table_name=arguments.get("table_name", ""),
        properties=arguments.get("properties") or [],
      ),
    )


class CreateSubgraphRelationshipTableTool(BaseTool):
  """Create a relationship table in the subgraph."""

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "create-subgraph-relationship-table",
      "description": (
        "Create a relationship table in this subgraph's schema, joining one "
        "node table to another. Subgraphs only.\n\n"
        "**WHEN TO USE:**\n"
        "- To add a relationship type the subgraph does not have yet\n\n"
        "**RETURNS:** The table and its properties, with `created: false` when "
        "it already existed with them.\n\n"
        "**NOTES:** Both node tables must exist first. The table joins only "
        "`from_node` to `to_node`, in that direction. A repeat call with other "
        "endpoints or new properties is refused; add properties with "
        "alter-subgraph-table.\n\n"
        "Example — a FINDING_SUPPORTS relationship:\n"
        "```json\n"
        '{"table_name": "FINDING_SUPPORTS", "from_node": "ResearchFinding", '
        '"to_node": "Concept", "properties": [\n'
        '  {"name": "strength", "type": "DOUBLE"}\n'
        "]}\n"
        "```"
      ),
      "inputSchema": {
        "type": "object",
        "properties": {
          "table_name": {
            "type": "string",
            "description": "Name for the relationship table (e.g., 'FINDING_SUPPORTS')",
          },
          "from_node": {"type": "string", "description": "Source node table name"},
          "to_node": {"type": "string", "description": "Target node table name"},
          "properties": {
            "type": "array",
            "description": "Optional property definitions",
            "items": {
              "type": "object",
              "properties": {
                "name": {"type": "string"},
                "type": _PROPERTY_TYPE_SCHEMA,
              },
              "required": ["name", "type"],
            },
          },
        },
        "required": ["table_name", "from_node", "to_node"],
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    from robosystems.operations.graph.subgraph_schema import (
      create_relationship_table,
    )

    self._log_tool_execution("create-subgraph-relationship-table", arguments)
    error = _validate_subgraph_context(self.client.graph_id)
    if error:
      return error
    return await _schema_call(
      "create-subgraph-relationship-table",
      arguments,
      lambda: create_relationship_table(
        graph_id=self.client.graph_id,
        table_name=arguments.get("table_name", ""),
        from_node=arguments.get("from_node", ""),
        to_node=arguments.get("to_node", ""),
        properties=arguments.get("properties") or [],
      ),
    )


class AlterSubgraphTableTool(BaseTool):
  """Add, drop or rename one property of a subgraph table."""

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "alter-subgraph-table",
      "description": (
        "Change one property of a table in this subgraph: add it, drop it, or "
        "rename it. Subgraphs only.\n\n"
        "**WHEN TO USE:**\n"
        "- A table needs a property it was created without\n"
        "- A property is misnamed or no longer wanted\n\n"
        "**RETURNS:** The table's properties after the change.\n\n"
        "**NOTES:** An added property is empty on existing rows. Dropping a "
        "property deletes its values. A node table's primary key cannot be "
        "dropped or renamed. Refused while an import into the subgraph is "
        "running."
      ),
      "inputSchema": {
        "type": "object",
        "properties": {
          "table_name": {"type": "string", "description": "The table to change"},
          "action": {
            "type": "string",
            "enum": ["add_property", "drop_property", "rename_property"],
          },
          "property_name": {
            "type": "string",
            "description": "The property to add, drop or rename",
          },
          "property_type": {
            **_PROPERTY_TYPE_SCHEMA,
            "description": "Type of the property to add (add_property only)",
          },
          "new_property_name": {
            "type": "string",
            "description": "The new name (rename_property only)",
          },
        },
        "required": ["table_name", "action", "property_name"],
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    from robosystems.operations.graph.subgraph_schema import alter_table

    self._log_tool_execution("alter-subgraph-table", arguments)
    error = _validate_subgraph_context(self.client.graph_id)
    if error:
      return error
    return await _schema_call(
      "alter-subgraph-table",
      arguments,
      lambda: alter_table(
        graph_id=self.client.graph_id,
        table_name=arguments.get("table_name", ""),
        action=arguments.get("action", ""),
        property_name=arguments.get("property_name", ""),
        property_type=arguments.get("property_type"),
        new_property_name=arguments.get("new_property_name"),
      ),
    )


class DropSubgraphTableTool(BaseTool):
  """Drop a subgraph table and its rows."""

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "drop-subgraph-table",
      "description": (
        "Drop a table from this subgraph, with every row in it. Subgraphs "
        "only.\n\n"
        "**WHEN TO USE:**\n"
        "- A table was created by mistake or is no longer needed\n"
        "- To recreate a table with a different primary key or endpoints\n\n"
        "**RETURNS:** `dropped: true` and the table name.\n\n"
        "**NOTES:** Cannot be undone. A node table that a relationship table "
        "still joins is refused: drop the relationship table first. Refused "
        "while an import into the subgraph is running."
      ),
      "inputSchema": {
        "type": "object",
        "properties": {
          "table_name": {"type": "string", "description": "The table to drop"},
        },
        "required": ["table_name"],
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    from robosystems.operations.graph.subgraph_schema import drop_table

    self._log_tool_execution("drop-subgraph-table", arguments)
    error = _validate_subgraph_context(self.client.graph_id)
    if error:
      return error
    return await _schema_call(
      "drop-subgraph-table",
      arguments,
      lambda: drop_table(
        graph_id=self.client.graph_id,
        table_name=arguments.get("table_name", ""),
      ),
    )


def _import_user_id(client) -> str | None:
  user = getattr(client, "user", None)
  return str(user.id) if user is not None else None


_NO_USER = {
  "error": "authentication_required",
  "message": "User context required for this operation.",
}

_IMPORT_TABLES_SCHEMA = {
  "type": "array",
  "items": {"type": "string"},
  "minItems": 1,
  "description": "Names of tables that exist in this subgraph's schema",
}


class CreateSubgraphImportTool(BaseTool):
  """Presign Parquet uploads for a bulk import into a subgraph's tables."""

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "create-subgraph-import",
      "description": (
        "Start a bulk import into this subgraph's own tables: get one upload "
        "URL per table, for a Parquet file of rows to add to that table. "
        "Subgraphs only; a main graph loads through the staging pipeline.\n\n"
        "**WHEN TO USE:**\n"
        "- To load more rows than write-graph-cypher is comfortable with "
        "(hundreds or more), or rows carrying long text\n"
        "- You can run shell commands, so you can write Parquet files and PUT "
        "them. Without a shell, use write-graph-cypher\n\n"
        "**WORKFLOW:**\n"
        "1. Create the tables first (create-subgraph-node-table, "
        "create-subgraph-relationship-table).\n"
        "2. Call this with the table names.\n"
        "3. PUT one Parquet file to each `upload_url` with the returned "
        "`content_type` header. The bytes go straight to storage, not through "
        "this connection.\n"
        "4. Call run-subgraph-import with the `import_id` and the table names.\n\n"
        "**PARAMETERS:** each file has columns named as the table's properties. A node "
        "table's file must carry its primary key column, under the key's own "
        "name, and list each key once. A relationship table's file carries "
        "`from` and `to` (the two nodes' key values), then its properties. Write each column with the "
        "property's own type: a value that cannot be read as that type is "
        "stored as empty. Every table named must already exist.\n\n"
        "**RETURNS:** `import_id`, `content_type`, `expires_in`, and `uploads` "
        "(`table_name`, `upload_url`). Nothing is recorded until "
        "run-subgraph-import; an import never run expires with its files."
      ),
      "inputSchema": {
        "type": "object",
        "properties": {"tables": _IMPORT_TABLES_SCHEMA},
        "required": ["tables"],
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    from robosystems.operations.graph.subgraph_import import (
      SubgraphImportError,
      start_import,
    )

    self._log_tool_execution("create-subgraph-import", arguments)

    error = _validate_subgraph_context(self.client.graph_id)
    if error:
      return error
    user_id = _import_user_id(self.client)
    if user_id is None:
      return _NO_USER

    try:
      result = await start_import(
        graph_id=self.client.graph_id,
        user_id=user_id,
        tables=arguments.get("tables") or [],
      )
    except SubgraphImportError as e:
      return {"error": "invalid_input", "message": str(e)}
    result["next"] = (
      "PUT a Parquet file to each upload_url with the Content-Type header set "
      "to content_type, then call run-subgraph-import with import_id and tables."
    )
    return result


class RunSubgraphImportTool(BaseTool):
  """Copy the uploaded Parquet files into the subgraph's tables."""

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "run-subgraph-import",
      "description": (
        "Run a bulk import started with create-subgraph-import: add each "
        "uploaded file's rows to its table in this subgraph, node tables before "
        "relationship tables. Subgraphs only.\n\n"
        "**WHEN TO USE:**\n"
        "- After every file of a create-subgraph-import has been PUT\n"
        "- Again, with `remaining`, while the result says `done` is false\n\n"
        "**RETURNS:** `tables` (per table: `status` and `rows_ingested`, plus "
        "`values_nulled` and a `warning` when values could not be read as their "
        "column's type and were stored as empty), the total `rows_ingested`, "
        "and `remaining` — the tables a single call did not reach. While "
        "`done` is false, call again with `tables` set to `remaining`.\n\n"
        "**NOTES:** Rows are added, never replaced: a node whose key "
        "is already in the table is skipped, and so is a relationship between "
        "two nodes that already have one in that table, so repeating a table "
        "is safe. A table once started is finished, so send a very large "
        "file in a call of its own. Each file is at most "
        f"{MAX_FILE_SIZE_MB} MB with at most {MAX_COLUMNS_PER_FILE:,} columns "
        f"and a {MAX_FOOTER_MB} MB footer (write large row groups), and must "
        "fit the graph's storage limit. "
        "A relationship row whose `from` or `to` node does not exist "
        "fails that table's copy. A table's `status` is `imported`, "
        "`not_uploaded`, `no_such_table` or `failed` (with `stage` and "
        "`message`; stage `limits` means the file was refused before staging)."
      ),
      "inputSchema": {
        "type": "object",
        "properties": {
          "import_id": {
            "type": "string",
            "description": "The import_id create-subgraph-import returned",
          },
          "tables": _IMPORT_TABLES_SCHEMA,
        },
        "required": ["import_id", "tables"],
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    from robosystems.operations.graph.subgraph_import import (
      SubgraphImportError,
      SubgraphImportRefused,
      run_import,
    )

    self._log_tool_execution("run-subgraph-import", arguments)

    error = _validate_subgraph_context(self.client.graph_id)
    if error:
      return error
    user_id = _import_user_id(self.client)
    if user_id is None:
      return _NO_USER

    try:
      return await run_import(
        graph_id=self.client.graph_id,
        user_id=user_id,
        import_id=str(arguments.get("import_id") or ""),
        tables=arguments.get("tables") or [],
      )
    except SubgraphImportError as e:
      return {"error": "invalid_input", "message": str(e)}
    except SubgraphImportRefused as e:
      refusal: dict[str, Any] = {"error": e.code, "message": str(e)}
      if e.retry_after_seconds:
        refusal["retry_after_seconds"] = e.retry_after_seconds
      return refusal
    except Exception as e:
      logger.error(f"Subgraph import failed: {e}")
      raise GraphAPIError(f"Subgraph import failed: {e}")
