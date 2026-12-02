"""Install and read LadybugDB database schemas.

Installed DDL is checked against an allowlist of CREATE NODE/REL TABLE, CREATE
INDEX, and COMMENT ON forms before anything executes; everything else — DROP,
ALTER, DML, file and system calls — is rejected. Changing or dropping a table
has its own endpoint, subgraphs only, which takes the change as fields and
builds the statement itself.
"""

import re
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Path
from fastapi import status as http_status

from robosystems.config.storage.graph import graph_db_filename
from robosystems.graph_api.core.ladybug import get_ladybug_service
from robosystems.graph_api.core.utils import validate_database_name
from robosystems.graph_api.models.database import (
  QueryRequest,
  SchemaAlterRequest,
  SchemaInstallRequest,
  SchemaInstallResponse,
)
from robosystems.logger import logger

router = APIRouter(prefix="/databases", tags=["Graph Schema"])


ALLOWED_DDL_PATTERNS = {
  # Node table creation (with optional IF NOT EXISTS, optional backtick-quoted identifier)
  r"^\s*CREATE\s+NODE\s+TABLE\s+(IF\s+NOT\s+EXISTS\s+)?`?\w+`?\s*\(",
  # Relationship table creation (with optional IF NOT EXISTS, optional backtick-quoted identifier)
  r"^\s*CREATE\s+REL\s+TABLE\s+(IF\s+NOT\s+EXISTS\s+)?`?\w+`?\s*\(",
  # Index creation
  r"^\s*CREATE\s+INDEX\s+`?\w+`?\s+ON\s+`?\w+`?",
  # Comments
  r"^\s*COMMENT\s+ON\s+(TABLE|COLUMN)\s+`?\w+`?",
}

# Dangerous DDL patterns to explicitly block
DANGEROUS_DDL_PATTERNS = {
  r"DROP\s+(TABLE|DATABASE|SCHEMA|INDEX)",
  r"ALTER\s+(TABLE|DATABASE|SCHEMA)",
  r"TRUNCATE\s+TABLE",
  r"DELETE\s+FROM",
  r"UPDATE\s+\w+\s+SET",
  r"GRANT\s+\w+",
  r"REVOKE\s+\w+",
  r"CREATE\s+(USER|ROLE)",
  r"CALL\s+\w+\.",  # Block system calls
  r"LOAD\s+CSV",  # Block file operations
  r"COPY\s+FROM",  # Block file operations
}


def validate_ddl_statement(statement: str) -> bool:
  """True if the statement is safe to execute (deny list first, then allowlist)."""
  statement_upper = statement.upper().strip()

  for pattern in DANGEROUS_DDL_PATTERNS:
    if re.search(pattern, statement_upper):
      logger.warning(f"Blocked dangerous DDL pattern: {pattern}")
      return False

  for pattern in ALLOWED_DDL_PATTERNS:
    if re.match(pattern, statement_upper):
      return True

  logger.warning(f"DDL statement doesn't match allowed patterns: {statement[:100]}...")
  return False


def escape_identifier(identifier: str) -> str:
  """Return an identifier safe to interpolate into a query, or raise ValueError."""
  cleaned = identifier.strip().strip("'\"")

  if not re.match(r"^[a-zA-Z_][a-zA-Z0-9_]*$", cleaned):
    raise ValueError(f"Invalid identifier: {identifier}")

  return cleaned


@router.post("/{graph_id}/schema", response_model=SchemaInstallResponse)
async def install_schema(
  request: SchemaInstallRequest,
  graph_id: str = Path(..., description="Graph database identifier"),
  ladybug_service=Depends(get_ladybug_service),
) -> SchemaInstallResponse:
  """
  Install custom schema on an existing database.

  Executes DDL commands to install or update the schema of a database.
  This is useful for adding new node/relationship types or properties
  after database creation.
  """
  if ladybug_service.read_only:
    raise HTTPException(
      status_code=http_status.HTTP_403_FORBIDDEN,
      detail="Schema installation not allowed on read-only nodes",
    )

  # Validate database exists (check file directly — list_databases() excludes -wip/-prev)
  db_path = ladybug_service.db_manager.base_path / graph_db_filename(graph_id)
  if not db_path.exists():
    raise HTTPException(
      status_code=http_status.HTTP_404_NOT_FOUND,
      detail=f"Database '{graph_id}' not found",
    )

  if request.type not in ["custom", "ddl"]:
    raise HTTPException(
      status_code=http_status.HTTP_400_BAD_REQUEST,
      detail="Schema type must be 'custom' or 'ddl'",
    )

  if not request.ddl:
    raise HTTPException(
      status_code=http_status.HTTP_400_BAD_REQUEST,
      detail="DDL commands are required",
    )

  try:
    with ladybug_service.db_manager.get_connection(graph_id, read_only=False) as conn:
      statements = [stmt.strip() for stmt in request.ddl.split(";") if stmt.strip()]
      executed_count = 0

      logger.info(
        f"Installing schema on database {graph_id}: {len(statements)} statements"
      )

      # Validate every statement before executing any of them.
      for i, statement in enumerate(statements):
        if not validate_ddl_statement(statement):
          error_msg = f"DDL statement {i + 1} contains forbidden operations or doesn't match allowed patterns"
          logger.error(f"Blocked DDL execution: {error_msg}")
          raise HTTPException(
            status_code=http_status.HTTP_400_BAD_REQUEST,
            detail=error_msg,
          )

      # Install atomically: all statements land, or none do.
      try:
        conn.execute("BEGIN TRANSACTION")

        for i, statement in enumerate(statements):
          try:
            conn.execute(statement)
            executed_count += 1
            logger.debug(
              f"Executed DDL statement {i + 1}/{len(statements)} on {graph_id}"
            )
          except Exception as e:
            try:
              conn.execute("ROLLBACK")
            except Exception:
              pass  # Rollback can fail if the connection is broken

            error_msg = f"Failed to execute DDL statement {i + 1}: {e!s}"
            logger.error(error_msg)
            return SchemaInstallResponse(
              success=False,
              message=error_msg,
              statements_executed=0,  # 0 because we rolled back
            )

        conn.execute("COMMIT")

        if request.metadata:
          logger.info(f"Schema metadata for {graph_id}: {request.metadata}")

        return SchemaInstallResponse(
          success=True,
          message=f"Schema installed successfully on database {graph_id}",
          statements_executed=executed_count,
        )

      except Exception:
        try:
          conn.execute("ROLLBACK")
        except Exception:
          pass
        raise

  except Exception as e:
    logger.error(f"Schema installation failed for {graph_id}: {e}")
    return SchemaInstallResponse(
      success=False,
      message=f"Schema installation failed: {e!s}",
      statements_executed=0,
    )


def _alter_statement(request: SchemaAlterRequest) -> str:
  """The one statement a change maps to. Every name has passed its pattern."""
  table = f"`{request.table_name}`"
  if request.action == "drop_table":
    return f"DROP TABLE {table}"
  if not request.property_name:
    raise ValueError("property_name is required")
  prop = f"`{request.property_name}`"
  if request.action == "add_property":
    if not request.property_type:
      raise ValueError("property_type is required to add a property")
    return f"ALTER TABLE {table} ADD {prop} {request.property_type}"
  if request.action == "drop_property":
    return f"ALTER TABLE {table} DROP {prop}"
  if not request.new_property_name:
    raise ValueError("new_property_name is required to rename a property")
  return f"ALTER TABLE {table} RENAME {prop} TO `{request.new_property_name}`"


@router.post("/{graph_id}/schema/alter", response_model=SchemaInstallResponse)
async def alter_schema(
  request: SchemaAlterRequest,
  graph_id: str = Path(..., description="Subgraph database identifier"),
  ladybug_service=Depends(get_ladybug_service),
) -> SchemaInstallResponse:
  """Change or drop one table of a subgraph. Refused on any other database:
  a main graph's schema is rebuilt from its sources, so a change made here
  would not survive and could break the rebuild."""
  from robosystems.middleware.graph.utils import is_subgraph

  if not is_subgraph(graph_id):
    raise HTTPException(
      status_code=http_status.HTTP_403_FORBIDDEN,
      detail="Tables can be changed on subgraphs only",
    )
  if ladybug_service.read_only:
    raise HTTPException(
      status_code=http_status.HTTP_403_FORBIDDEN,
      detail="Schema changes not allowed on read-only nodes",
    )
  db_path = ladybug_service.db_manager.base_path / graph_db_filename(graph_id)
  if not db_path.exists():
    raise HTTPException(
      status_code=http_status.HTTP_404_NOT_FOUND,
      detail=f"Database '{graph_id}' not found",
    )
  try:
    statement = _alter_statement(request)
  except ValueError as e:
    raise HTTPException(status_code=http_status.HTTP_400_BAD_REQUEST, detail=str(e))

  try:
    with ladybug_service.db_manager.get_connection(graph_id, read_only=False) as conn:
      conn.execute(statement)
  except Exception as e:
    logger.warning(f"Schema change refused on {graph_id}: {e}")
    return SchemaInstallResponse(
      success=False, message=f"Schema change failed: {e!s}", statements_executed=0
    )
  logger.info(f"Schema change on {graph_id}: {request.action} {request.table_name}")
  return SchemaInstallResponse(
    success=True, message="Schema changed", statements_executed=1
  )


@router.get("/{graph_id}/schema")
async def get_schema(
  graph_id: str = Path(..., description="Graph database identifier"),
  ladybug_service=Depends(get_ladybug_service),
) -> dict[str, Any]:
  """
  Get database schema information.

  Retrieves the complete schema of a database including all node tables,
  relationship tables, and their properties.
  """
  validated_graph_id = validate_database_name(graph_id)

  if validated_graph_id not in ladybug_service.db_manager.list_databases():
    from robosystems.graph_api.routers.health import is_warming_up

    if is_warming_up():
      raise HTTPException(
        status_code=http_status.HTTP_503_SERVICE_UNAVAILABLE,
        detail={
          "error": "Database warming up",
          "reason": "Replica database is still loading",
          "status": "warming",
          "retry_after": 30,
        },
      )
    raise HTTPException(
      status_code=http_status.HTTP_404_NOT_FOUND,
      detail=f"Database '{validated_graph_id}' not found",
    )

  try:
    schema_info = {
      "database": validated_graph_id,
      "tables": [],
      "node_tables": [],
      "rel_tables": [],
    }

    query_request = QueryRequest(
      database=validated_graph_id,
      cypher="CALL SHOW_TABLES() RETURN id, name, type, comment",
    )

    result = ladybug_service.execute_query(query_request)

    for row in result.data:
      table_info = {
        "id": row.get("id"),
        "name": row.get("name"),
        "type": row.get("type"),
        "comment": row.get("comment"),
      }

      schema_info["tables"].append(table_info)

      table_type = table_info.get("type") or ""
      if table_type:
        table_type = table_type.upper()
        if table_type == "NODE":
          schema_info["node_tables"].append(table_info["name"])
        elif table_type == "REL":
          schema_info["rel_tables"].append(table_info["name"])

    for table in schema_info["tables"]:
      table_name = table.get("name", "")
      try:
        # Escaped because the name is interpolated into the Cypher below.
        safe_table_name = escape_identifier(table_name)

        info_request = QueryRequest(
          database=validated_graph_id,
          cypher=f"CALL TABLE_INFO('{safe_table_name}') RETURN *",
        )
        info_result = ladybug_service.execute_query(info_request)

        properties = []
        for prop_row in info_result.data:
          # Columns arrive as [index, name, type, default, isPrimaryKey].
          if isinstance(prop_row, dict) and len(prop_row) > 0:
            # RETURN * yields a dict with a single key holding that array.
            values = next(iter(prop_row.values())) if len(prop_row) == 1 else prop_row
            if isinstance(values, list) and len(values) >= 3:
              properties.append(
                {
                  "name": values[1],
                  "type": values[2],
                }
              )
          elif isinstance(prop_row, list) and len(prop_row) >= 3:
            properties.append(
              {
                "name": prop_row[1],
                "type": prop_row[2],
              }
            )

        table["properties"] = properties

      except ValueError:
        logger.warning(f"Skipping table with invalid name: {table_name}")
        table["properties"] = []
      except Exception as e:
        # Property detail is best-effort; the table still gets listed.
        logger.debug(f"Could not get properties for table {table_name}: {e}")
        table["properties"] = []

    return schema_info

  except Exception as e:
    logger.error(f"Failed to get schema for database {validated_graph_id}: {e}")
    raise HTTPException(
      status_code=http_status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail=f"Failed to retrieve schema: {e!s}",
    )
