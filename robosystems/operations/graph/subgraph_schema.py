"""A subgraph's own tables: create, change and drop them.

A subgraph's schema is its database's catalog and nothing else records it, so
these read the catalog, change it, and clear the cached schema reads. Every
function refuses a graph that is not a tenant subgraph: a main graph's schema
is rebuilt from its sources, and a shared repository is read-only.
"""

import re
from typing import Any

from robosystems.logger import logger

VALID_PROPERTY_TYPES = ("BOOLEAN", "DOUBLE", "INT32", "INT64", "STRING")
TABLE_NAME_PATTERN = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,63}$")
PROPERTY_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
ALTER_ACTIONS = ("add_property", "drop_property", "rename_property")

# Held for one statement; long enough for a slow catalog change, short enough
# that a lost holder frees the graph quickly.
SCHEMA_LOCK_TTL_SECONDS = 120

_FIXED_COLUMNS = (
  "To change its properties, use alter-subgraph-table; to replace it, "
  "drop-subgraph-table and create it again."
)


class SubgraphSchemaError(Exception):
  """A schema request refused or failed. ``code`` names the reason and
  ``details`` carries what the caller needs to correct it."""

  def __init__(
    self,
    code: str,
    message: str,
    retry_after_seconds: int | None = None,
    **details: Any,
  ):
    super().__init__(message)
    self.code = code
    self.retry_after_seconds = retry_after_seconds
    self.details = details

  def as_dict(self) -> dict[str, Any]:
    result: dict[str, Any] = {"error": self.code, "message": str(self), **self.details}
    if self.retry_after_seconds:
      result["retry_after_seconds"] = self.retry_after_seconds
    return result


def _check_subgraph(graph_id: str) -> None:
  from robosystems.config.shared_repositories import is_shared_repository_or_subgraph
  from robosystems.middleware.graph.utils import is_subgraph

  if not is_subgraph(graph_id):
    raise SubgraphSchemaError(
      "subgraph_required",
      "Only a subgraph's tables can be created, changed or dropped.",
    )
  if is_shared_repository_or_subgraph(graph_id):
    raise SubgraphSchemaError(
      "read_only", "Shared repositories and their subgraphs are read-only."
    )


def _check_table_name(name: str, field: str = "table_name") -> None:
  if not TABLE_NAME_PATTERN.match(name or ""):
    raise SubgraphSchemaError(
      f"invalid_{field}",
      f"{field} '{name}' must start with a letter, contain only letters, "
      "numbers and underscores, and be 1-64 characters.",
    )


def _check_property_name(name: str) -> None:
  if not PROPERTY_NAME_PATTERN.match(name or ""):
    raise SubgraphSchemaError(
      "invalid_property_name",
      f"Property name '{name}' must start with a lowercase letter and contain "
      "only lowercase letters, numbers and underscores.",
    )


def _check_property_type(ptype: str) -> None:
  if ptype not in VALID_PROPERTY_TYPES:
    raise SubgraphSchemaError(
      "invalid_property_type",
      f"Property type '{ptype}' is not valid. Use one of: "
      f"{', '.join(VALID_PROPERTY_TYPES)}.",
    )


def _check_properties(properties: list[dict[str, Any]]) -> None:
  for prop in properties:
    _check_property_name(prop.get("name", ""))
    _check_property_type(prop.get("type", ""))


async def _client(graph_id: str) -> Any:
  from robosystems.graph_api.client.factory import GraphClientFactory

  client = await GraphClientFactory.create_client(
    graph_id=graph_id, operation_type="write"
  )
  # The factory leaves the client unbound; catalog reads go to the bound graph.
  client.graph_id = graph_id
  return client


async def _existing_table(client: Any, table_name: str) -> dict[str, Any] | None:
  """The table in the catalog under this name (case-insensitive), with its
  properties, primary key and, for a relationship table, its endpoint pairs;
  None when there is none."""
  tables = await client.execute_query("CALL SHOW_TABLES() RETURN name, type")
  match = next(
    (t for t in tables if str(t.get("name", "")).lower() == table_name.lower()),
    None,
  )
  if match is None:
    return None
  name = match["name"]
  # The name came from the catalog and passed TABLE_NAME_PATTERN.
  columns = await client.execute_query(f"CALL TABLE_INFO('{name}') RETURN *")
  existing: dict[str, Any] = {
    "name": name,
    "type": str(match.get("type", "")).upper(),
    "properties": [c["name"] for c in columns if c.get("name")],
    "primary_key": [c["name"] for c in columns if c.get("primary key")],
  }
  if existing["type"] == "REL":
    pairs = await client.execute_query(f"CALL SHOW_CONNECTION('{name}') RETURN *")
    existing["connections"] = [
      (p.get("source table name"), p.get("destination table name")) for p in pairs
    ]
  return existing


def _has(existing: dict[str, Any], prop: str) -> bool:
  return prop.lower() in {p.lower() for p in existing["properties"]}


def _missing(requested: list[dict[str, Any]], existing: dict[str, Any]) -> list[str]:
  return [p["name"] for p in requested if not _has(existing, p["name"])]


async def _schema_changed(graph_id: str) -> None:
  from robosystems.middleware.mcp.cache import invalidate_schema_cache

  await invalidate_schema_cache(graph_id)


async def _install(client: Any, graph_id: str, ddl: str, table_name: str) -> None:
  result = await client.install_schema(graph_id=graph_id, custom_ddl=ddl)
  if not result.get("success", False):
    logger.warning(f"Table create failed on {graph_id} ({table_name}): {result}")
    raise SubgraphSchemaError(
      "schema_install_failed", result.get("message", "Schema installation failed")
    )


async def create_node_table(
  *, graph_id: str, table_name: str, properties: list[dict[str, Any]]
) -> dict[str, Any]:
  """Create a node table. A table already holding every requested property
  answers ``created: false``; one missing any is refused with table_exists."""
  _check_subgraph(graph_id)
  _check_table_name(table_name)
  if not properties:
    raise SubgraphSchemaError("invalid_properties", "Declare at least one property.")
  _check_properties(properties)
  pk_names = [p["name"] for p in properties if p.get("is_primary_key")]
  if not pk_names:
    raise SubgraphSchemaError(
      "missing_primary_key", "Mark one property is_primary_key: true."
    )

  parts = [f"`{p['name']}` {p['type']}" for p in properties]
  parts.append(f"PRIMARY KEY({', '.join(f'`{n}`' for n in pk_names)})")
  ddl = f"CREATE NODE TABLE IF NOT EXISTS `{table_name}`({', '.join(parts)})"

  client = await _client(graph_id)
  try:
    existing = await _existing_table(client, table_name)
    if existing is not None:
      return _existing_node_result(existing, properties)
    await _install(client, graph_id, ddl, table_name)
  finally:
    await client.close()
  await _schema_changed(graph_id)
  return {
    "success": True,
    "created": True,
    "table_name": table_name,
    "properties": [p["name"] for p in properties],
    "primary_key": pk_names,
    "message": f"Node table '{table_name}' created.",
  }


def _existing_node_result(
  existing: dict[str, Any], properties: list[dict[str, Any]]
) -> dict[str, Any]:
  name = existing["name"]
  if existing["type"] != "NODE":
    raise SubgraphSchemaError(
      "table_exists",
      f"'{name}' is already a relationship table. Name the node table something else.",
    )
  missing = _missing(properties, existing)
  if missing:
    raise SubgraphSchemaError(
      "table_exists",
      f"Node table '{name}' already exists without {', '.join(missing)}, and "
      f"was left unchanged. {_FIXED_COLUMNS}",
      table_name=name,
      properties=existing["properties"],
      missing_properties=missing,
    )
  return {
    "success": True,
    "created": False,
    "table_name": name,
    "properties": existing["properties"],
    "message": f"Node table '{name}' already exists with these properties; "
    "nothing changed.",
  }


async def create_relationship_table(
  *,
  graph_id: str,
  table_name: str,
  from_node: str,
  to_node: str,
  properties: list[dict[str, Any]],
) -> dict[str, Any]:
  """Create a relationship table from ``from_node`` to ``to_node``, both of
  which must exist. A repeat with the same endpoints and properties answers
  ``created: false``; other endpoints or new properties are refused."""
  _check_subgraph(graph_id)
  _check_table_name(table_name)
  _check_table_name(from_node, "from_node")
  _check_table_name(to_node, "to_node")
  _check_properties(properties)

  props = "".join(f", `{p['name']}` {p['type']}" for p in properties)
  ddl = (
    f"CREATE REL TABLE IF NOT EXISTS `{table_name}`"
    f"(FROM `{from_node}` TO `{to_node}`{props})"
  )

  client = await _client(graph_id)
  try:
    existing = await _existing_table(client, table_name)
    if existing is not None:
      return _existing_rel_result(existing, from_node, to_node, properties)
    await _install(client, graph_id, ddl, table_name)
  finally:
    await client.close()
  await _schema_changed(graph_id)
  return {
    "success": True,
    "created": True,
    "table_name": table_name,
    "from_node": from_node,
    "to_node": to_node,
    "properties": [p["name"] for p in properties],
    "message": f"Relationship table '{table_name}' created.",
  }


def _existing_rel_result(
  existing: dict[str, Any],
  from_node: str,
  to_node: str,
  properties: list[dict[str, Any]],
) -> dict[str, Any]:
  name = existing["name"]
  if existing["type"] != "REL":
    raise SubgraphSchemaError(
      "table_exists",
      f"'{name}' is already a node table. Name the relationship table something else.",
    )
  connections = existing.get("connections", [])
  joins = any(
    str(f).lower() == from_node.lower() and str(t).lower() == to_node.lower()
    for f, t in connections
  )
  missing = _missing(properties, existing)
  if not joins or missing:
    problems = []
    if not joins:
      problems.append(
        "joins "
        + ", ".join(f"{f} -> {t}" for f, t in connections)
        + f", not {from_node} -> {to_node}"
      )
    if missing:
      problems.append(f"has no {', '.join(missing)}")
    raise SubgraphSchemaError(
      "table_exists",
      f"Relationship table '{name}' already exists and "
      f"{' and '.join(problems)}; it was left unchanged. {_FIXED_COLUMNS}",
      table_name=name,
      connections=[{"from_node": f, "to_node": t} for f, t in connections],
      properties=existing["properties"],
    )
  return {
    "success": True,
    "created": False,
    "table_name": name,
    "from_node": from_node,
    "to_node": to_node,
    "properties": existing["properties"],
    "message": f"Relationship table '{name}' already exists with these "
    "properties; nothing changed.",
  }


async def _take_schema_lock(graph_id: str) -> Any:
  """Refuse during a write pause, then take the graph's write lock, so a
  change cannot land under an import's copy into the same table."""
  from fastapi import HTTPException

  from robosystems.middleware.graph.write_pause import refuse_while_writes_paused
  from robosystems.operations.graph.commands.materialize import (
    acquire_materialize_lock,
  )

  def retry_after(exc: HTTPException) -> int | None:
    value = (getattr(exc, "headers", None) or {}).get("Retry-After")
    return int(value) if value else None

  try:
    await refuse_while_writes_paused()
  except HTTPException as exc:
    raise SubgraphSchemaError(
      "writes_paused",
      "Graph writes are paused for maintenance; try later.",
      retry_after(exc),
    ) from exc
  try:
    return await acquire_materialize_lock(graph_id, SCHEMA_LOCK_TTL_SECONDS)
  except HTTPException as exc:
    if exc.status_code == 409:
      raise SubgraphSchemaError(
        "graph_busy",
        "An import or another write into this subgraph is running; try again shortly.",
        retry_after(exc) or 30,
      ) from exc
    raise SubgraphSchemaError(
      "lock_unavailable",
      "The change cannot start now; retry shortly.",
      retry_after(exc),
    ) from exc


async def _release(lock: Any) -> None:
  """Release the lock without masking the call's own outcome: a lock left
  behind expires with its TTL."""
  try:
    await lock.release()
  except Exception as exc:
    logger.warning(f"Schema lock release failed: {exc}")
  finally:
    try:
      await lock.aclose()
    except Exception as exc:
      logger.warning(f"Schema lock close failed: {exc}")


async def _apply(client: Any, graph_id: str, change: dict[str, Any]) -> None:
  from robosystems.graph_api.client.exceptions import GraphAPIError

  try:
    result = await client.alter_schema(graph_id, change)
  except GraphAPIError as exc:
    # A route the graph tier does not have yet answers FastAPI's bare 404.
    if exc.status_code == 404 and (exc.response_data or {}).get("detail") == (
      "Not Found"
    ):
      raise SubgraphSchemaError(
        "graph_tier_outdated",
        "The graph tier serving this subgraph does not support table changes "
        "yet; retry after it is upgraded.",
      ) from exc
    raise
  if not result.get("success", False):
    raise SubgraphSchemaError(
      "schema_change_failed", result.get("message", "Schema change failed")
    )


async def alter_table(
  *,
  graph_id: str,
  table_name: str,
  action: str,
  property_name: str,
  property_type: str | None = None,
  new_property_name: str | None = None,
) -> dict[str, Any]:
  """Add, drop or rename one property of a table. An added property is empty
  on existing rows; a dropped one takes its values with it. A node table's
  primary key cannot be dropped or renamed."""
  _check_subgraph(graph_id)
  _check_table_name(table_name)
  if action not in ALTER_ACTIONS:
    raise SubgraphSchemaError(
      "invalid_action", f"action must be one of: {', '.join(ALTER_ACTIONS)}."
    )
  _check_property_name(property_name)
  if action == "add_property":
    if not property_type:
      raise SubgraphSchemaError(
        "invalid_property_type", "property_type is required to add a property."
      )
    _check_property_type(property_type)
  if action == "rename_property":
    if not new_property_name:
      raise SubgraphSchemaError(
        "invalid_property_name", "new_property_name is required to rename."
      )
    _check_property_name(new_property_name)

  lock = await _take_schema_lock(graph_id)
  try:
    client = await _client(graph_id)
    try:
      existing = await _existing_table(client, table_name)
      if existing is None:
        raise SubgraphSchemaError(
          "no_such_table", f"No table named '{table_name}' in this subgraph."
        )
      name = existing["name"]
      if action == "add_property" and _has(existing, property_name):
        raise SubgraphSchemaError(
          "property_exists",
          f"'{name}' already has '{property_name}'.",
          properties=existing["properties"],
        )
      if action != "add_property":
        if not _has(existing, property_name):
          raise SubgraphSchemaError(
            "no_such_property",
            f"'{name}' has no property '{property_name}'.",
            properties=existing["properties"],
          )
        if property_name.lower() in {p.lower() for p in existing["primary_key"]}:
          raise SubgraphSchemaError(
            "primary_key_fixed",
            f"'{property_name}' is the primary key of '{name}' and cannot be "
            "dropped or renamed.",
          )
      if action == "rename_property" and _has(existing, new_property_name or ""):
        raise SubgraphSchemaError(
          "property_exists",
          f"'{name}' already has '{new_property_name}'.",
          properties=existing["properties"],
        )
      await _apply(
        client,
        graph_id,
        {
          "action": action,
          "table_name": name,
          "property_name": property_name,
          "property_type": property_type,
          "new_property_name": new_property_name,
        },
      )
      after = await _read_after_change(client, name)
    finally:
      await client.close()
  finally:
    await _release(lock)
  await _schema_changed(graph_id)
  return {
    "success": True,
    "table_name": name,
    "action": action,
    "properties": (after or existing)["properties"],
    "message": f"Table '{name}' changed.",
  }


async def _read_after_change(client: Any, name: str) -> dict[str, Any] | None:
  """The table as it stands after a change that has already landed; a failed
  read is logged rather than reported, so the result matches the outcome."""
  try:
    return await _existing_table(client, name)
  except Exception as exc:
    logger.warning(f"Re-reading '{name}' after its change failed: {exc}")
    return None


async def drop_table(*, graph_id: str, table_name: str) -> dict[str, Any]:
  """Drop a table and every row in it. A node table that a relationship table
  still joins is refused by the engine; drop the relationship table first."""
  _check_subgraph(graph_id)
  _check_table_name(table_name)

  lock = await _take_schema_lock(graph_id)
  try:
    client = await _client(graph_id)
    try:
      existing = await _existing_table(client, table_name)
      if existing is None:
        raise SubgraphSchemaError(
          "no_such_table", f"No table named '{table_name}' in this subgraph."
        )
      name = existing["name"]
      await _apply(client, graph_id, {"action": "drop_table", "table_name": name})
    finally:
      await client.close()
  finally:
    await _release(lock)
  await _schema_changed(graph_id)
  return {
    "success": True,
    "table_name": name,
    "dropped": True,
    "message": f"Table '{name}' and its rows dropped.",
  }
