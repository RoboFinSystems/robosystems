"""Read-only MCP access to the extensions GraphQL schema.

The context is built from the MCP client rather than `get_context`, since the
MCP layer has already authenticated. Mutations and subscriptions are refused,
and a depth / field / alias gate bounds query cost.
"""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from typing import Any, cast

from graphql import (
  DocumentNode,
  FragmentDefinitionNode,
  GraphQLObjectType,
  GraphQLSchema,
  OperationDefinitionNode,
  OperationType,
  get_introspection_query,
  graphql_sync,
  print_schema,
  print_type,
)
from graphql import (
  parse as gql_parse,
)

from robosystems.logger import logger

from .base_tool import BaseTool

# Imported lazily (MCP loads before the app is wired); module-level so tests
# can patch it.
gql_schema: Any = None


def _ensure_gql_schema() -> Any:
  global gql_schema
  if gql_schema is None:
    from robosystems.graphql import schema as _s

    gql_schema = _s
  return gql_schema


# The schema is fixed for the process lifetime, so no TTL.
_SCHEMA_CACHE: dict[str, str] = {}

_FORMATS = ("index", "sdl", "introspection")
_MAX_TYPES = 25
_INDEX_HEADER = (
  "# Query root fields: name(arguments): return type. For a type's own fields "
  "call get-graphql-schema with types=[...]; format='sdl' is the whole schema."
)

_MAX_DEPTH = 10
_MAX_FIELDS = 200
_MAX_ALIASES = 20


def _anon_ctx(graph_id: str = "") -> dict[str, Any]:
  return {
    "request": SimpleNamespace(),
    "user": None,
    "graph_id": graph_id,
    "schema_extensions": (),
    "graph_type": "",
  }


def _core_schema(schema: Any) -> GraphQLSchema:
  return schema._schema


# The schema is built once per process for the deployment's flags; a graph
# answers only the root fields of the extensions it has. Each domain's fields
# are the ones its resolver class declares.
def _domain_root_fields(schema: Any) -> dict[str, frozenset[str]]:
  from strawberry.schema.config import StrawberryConfig
  from strawberry.types.base import get_object_definition

  from robosystems.graphql.resolvers.investor import InvestorQuery
  from robosystems.graphql.resolvers.ledger import LedgerQuery

  config = getattr(schema, "config", None) or StrawberryConfig()
  convert = config.name_converter.get_graphql_name
  return {
    domain: frozenset(
      convert(f) for f in get_object_definition(cls, strict=True).fields
    )
    for domain, cls in (("roboledger", LedgerQuery), ("roboinvestor", InvestorQuery))
  }


def _withheld_root_fields(
  schema: Any, extensions: tuple[str, ...] | None
) -> frozenset[str]:
  """Root fields of the domains the graph does not have; ``None`` withholds
  nothing."""
  if extensions is None:
    return frozenset()
  query = _core_schema(schema).query_type
  core_fields = set(query.fields) if query is not None else set()
  return frozenset(
    name
    for domain, names in _domain_root_fields(schema).items()
    if domain not in extensions
    for name in names & core_fields
  )


def _graph_schema(core: GraphQLSchema, withheld: frozenset[str]) -> GraphQLSchema:
  """The schema less the withheld root fields, and the types only they reach."""
  if not withheld:
    return core
  query = core.query_type
  if query is None:
    return core
  # graphql-core types the named-type constructor as returning the base class.
  root = cast(
    "GraphQLObjectType",
    GraphQLObjectType(
      query.name,
      {name: f for name, f in query.fields.items() if name not in withheld},
      description=query.description,
    ),
  )
  return GraphQLSchema(query=root, directives=core.directives)


def _root_index(core: GraphQLSchema) -> str:
  """Every Query field on one line, without descriptions."""
  lines = [_INDEX_HEADER]
  query = core.query_type
  for name, field in (query.fields if query else {}).items():
    args = ", ".join(f"{arg}: {spec.type}" for arg, spec in field.args.items())
    lines.append(f"{name}({args}): {field.type}" if args else f"{name}: {field.type}")
  return "\n".join(lines)


def _types_sdl(core: GraphQLSchema, names: list[str]) -> tuple[str, list[str]]:
  found: list[str] = []
  unknown: list[str] = []
  for name in names:
    named = core.type_map.get(name)
    if named is None or name.startswith("__"):
      unknown.append(name)
    else:
      found.append(print_type(named))
  return "\n\n".join(found), unknown


def _reject_non_query(doc: DocumentNode) -> str | None:
  for defn in doc.definitions:
    operation = getattr(defn, "operation", None)
    if operation in (OperationType.MUTATION, OperationType.SUBSCRIPTION):
      return operation.value
  return None


def _walk_complexity(
  selections: Any,
  depth: int,
  fragments: dict[str, Any],
  visited: set[str],
) -> tuple[int, int, int]:
  """Return (max_depth, fields, aliases).

  Fragment spreads are expanded inline, or fields could hide behind named
  fragments; ``visited`` guards against spread cycles.
  """
  max_depth = depth
  total_fields = 0
  total_aliases = 0

  for sel in selections:
    sel_kind = type(sel).__name__
    if sel_kind == "FieldNode":
      total_fields += 1
      if sel.alias is not None:
        total_aliases += 1
      if sel.selection_set:
        child_depth, child_fields, child_aliases = _walk_complexity(
          sel.selection_set.selections, depth + 1, fragments, visited
        )
        max_depth = max(max_depth, child_depth)
        total_fields += child_fields
        total_aliases += child_aliases
    elif sel_kind == "InlineFragmentNode":
      if sel.selection_set:
        child_depth, child_fields, child_aliases = _walk_complexity(
          sel.selection_set.selections, depth, fragments, visited
        )
        max_depth = max(max_depth, child_depth)
        total_fields += child_fields
        total_aliases += child_aliases
    elif sel_kind == "FragmentSpreadNode":
      name = sel.name.value
      if name in visited:
        continue
      fragment = fragments.get(name)
      if fragment is None or not fragment.selection_set:
        continue
      visited.add(name)
      try:
        child_depth, child_fields, child_aliases = _walk_complexity(
          fragment.selection_set.selections, depth, fragments, visited
        )
      finally:
        visited.discard(name)
      max_depth = max(max_depth, child_depth)
      total_fields += child_fields
      total_aliases += child_aliases

  return max_depth, total_fields, total_aliases


def _check_complexity(doc: DocumentNode) -> str | None:
  """Error string when an operation exceeds a limit; unused fragments cost nothing."""
  fragments: dict[str, Any] = {}
  for defn in doc.definitions:
    if isinstance(defn, FragmentDefinitionNode):
      fragments[defn.name.value] = defn

  for defn in doc.definitions:
    if not isinstance(defn, OperationDefinitionNode):
      continue
    if not getattr(defn, "selection_set", None):
      continue
    depth, fields, aliases = _walk_complexity(
      defn.selection_set.selections, 1, fragments, set()
    )
    if depth > _MAX_DEPTH:
      return f"Query depth {depth} exceeds limit of {_MAX_DEPTH}"
    if fields > _MAX_FIELDS:
      return f"Field count {fields} exceeds limit of {_MAX_FIELDS}"
    if aliases > _MAX_ALIASES:
      return f"Alias count {aliases} exceeds limit of {_MAX_ALIASES}"
  return None


class GraphqlSchemaTool(BaseTool):
  """Return the extensions GraphQL schema: an index, named types, or all of it."""

  def __init__(self, client: Any, schema_extensions: tuple[str, ...] | None = None):
    super().__init__(client)
    # The graph's extensions; None lists the deployment's whole schema.
    self._schema_extensions = schema_extensions

  def get_tool_definition(self) -> dict[str, Any]:
    ledger = self._schema_extensions is None or "roboledger" in self._schema_extensions
    example = (
      "['TrialBalance', 'TrialBalanceRow']"
      if ledger
      else "['PortfolioList', 'Portfolio']"
    )
    return {
      "name": "get-graphql-schema",
      "description": (
        "Return the GraphQL schema for the extensions endpoint, in the size "
        "you need.\n\n"
        "**WHEN TO USE:**\n"
        "- Before query-graphql, to discover fields, arguments and types\n"
        "- When a query fails on an unknown field — the schema lists the "
        "fields this graph answers, which follow its extensions (roboledger, "
        "roboinvestor)\n\n"
        "**PARAMETERS:**\n"
        "- ``format``: ``index`` (default) lists every Query root field with "
        "its arguments and return type, one per line — start here. ``sdl`` is "
        "the whole schema as Schema Definition Language, and is large: ask "
        "for it only when the index and ``types`` are not enough. "
        "``introspection`` is the full JSON introspection result, for tooling "
        "that consumes the standard format.\n"
        "- ``types``: names of types to read in full, with their fields and "
        f"descriptions, e.g. ``{example}``. Takes "
        "the return types the index names. ``format`` is ignored with it.\n\n"
        "**RETURNS:** ``schema``, the text asked for. With ``types``, "
        "``unknown_types`` names any that the schema does not have."
      ),
      "inputSchema": {
        "type": "object",
        "properties": {
          "format": {
            "type": "string",
            "enum": list(_FORMATS),
            "description": "What to return. Defaults to 'index'.",
          },
          "types": {
            "type": "array",
            "items": {"type": "string"},
            "maxItems": _MAX_TYPES,
            "description": "Type names to return in full, as SDL.",
          },
        },
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    self._log_tool_execution("get-graphql-schema", arguments)

    format_ = arguments.get("format", "index")
    if format_ not in _FORMATS:
      return {
        "error": "invalid_argument",
        "message": "format must be 'index', 'sdl' or 'introspection'",
      }

    types = arguments.get("types")
    if types is not None:
      if (
        not isinstance(types, list)
        or not types
        or len(types) > _MAX_TYPES
        or not all(isinstance(name, str) for name in types)
      ):
        return {
          "error": "invalid_argument",
          "message": f"types must be a list of 1 to {_MAX_TYPES} type names",
        }
      sdl, unknown = _types_sdl(self._graph_core(_ensure_gql_schema()), types)
      response: dict[str, Any] = {"schema": sdl}
      if unknown:
        response["unknown_types"] = unknown
      return response

    # The deployment's whole schema needs no graph to key it.
    if self._schema_extensions is None and format_ in _SCHEMA_CACHE:
      return {"schema": _SCHEMA_CACHE[format_]}

    schema = _ensure_gql_schema()
    withheld = _withheld_root_fields(schema, self._schema_extensions)
    cache_key = format_ if not withheld else f"{format_}:{','.join(sorted(withheld))}"
    if cache_key in _SCHEMA_CACHE:
      return {"schema": _SCHEMA_CACHE[cache_key]}

    graph_core = _graph_schema(_core_schema(schema), withheld)
    if format_ == "index":
      result = _root_index(graph_core)
    elif format_ == "sdl":
      result = print_schema(graph_core) if withheld else str(schema)
    elif withheld:
      r = graphql_sync(graph_core, get_introspection_query())
      if r.errors or r.data is None:
        logger.warning(f"Introspection query failed: {r.errors}")
        return {
          "error": "introspection_failed",
          "message": "; ".join(str(e.message) for e in (r.errors or []))
          or "no data returned",
        }
      result = json.dumps(r.data)
    else:
      r = schema.execute_sync(
        get_introspection_query(),
        context_value=_anon_ctx(),
      )
      if r.errors or r.data is None:
        # Not cached, or the failure would stick until restart.
        logger.warning(f"Introspection query failed: {r.errors}")
        return {
          "error": "introspection_failed",
          "message": "; ".join(str(e.message) for e in (r.errors or []))
          or "no data returned",
        }
      result = json.dumps(r.data)

    _SCHEMA_CACHE[cache_key] = result
    return {"schema": result}

  def _graph_core(self, schema: Any) -> GraphQLSchema:
    return _graph_schema(
      _core_schema(schema), _withheld_root_fields(schema, self._schema_extensions)
    )


class GraphqlQueryTool(BaseTool):
  """Execute a read-only GraphQL query against the extensions endpoint."""

  def __init__(self, client: Any, schema_extensions: tuple[str, ...] = ()) -> None:
    super().__init__(client)
    self._schema_extensions = schema_extensions

  def get_tool_definition(self) -> dict[str, Any]:
    if "roboledger" in self._schema_extensions or not self._schema_extensions:
      example = "{ fiscalCalendar { closedThrough closeTarget } }"
    else:
      example = "{ portfolios { portfolios { id name } } }"
    return {
      "name": "query-graphql",
      "description": (
        "Execute a read-only GraphQL query against the extensions "
        "endpoint.\n\n"
        "**WHEN TO USE:**\n"
        "- For typed reads of extensions data (roboledger, roboinvestor)\n"
        "- After get-graphql-schema, which lists the fields to query and "
        "returns any type in full\n\n"
        "**PARAMETERS:**\n"
        "- ``query``: the GraphQL query string. Mutations and subscriptions "
        "are rejected.\n"
        "- **graph_id is set from context** — never pass it as a query "
        "argument. The schema already reflects the graph_id from the URL.\n\n"
        "**RETURNS:** The query result, shaped by the fields requested.\n\n"
        f"**NOTES:** A minimal query looks like ``{example}``."
      ),
      "inputSchema": {
        "type": "object",
        "properties": {
          "query": {
            "type": "string",
            "description": "GraphQL query string to execute.",
          },
          "variables": {
            "type": "object",
            "description": "Optional variable values for the query.",
            "additionalProperties": True,
          },
          "operationName": {
            "type": "string",
            "description": "Optional operation name for multi-operation documents.",
          },
        },
        "required": ["query"],
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    self._log_tool_execution("query-graphql", arguments)

    # As on HTTP (`graphql/context.py`): a subgraph has no extensions schema,
    # and resolvers would otherwise dead-end or resolve to the parent.
    from robosystems.middleware.graph.utils.subgraph import (
      is_subgraph,
      parse_subgraph_id,
    )

    graph_id = getattr(self.client, "graph_id", "") or ""
    if is_subgraph(graph_id):
      parent = parse_subgraph_id(graph_id)
      on_parent = f" `{parent.parent_graph_id}`" if parent else ""
      return {
        "error": "invalid_target",
        "message": (
          "query-graphql is not available on a subgraph, which has no "
          f"extensions schema; run it on the parent graph{on_parent}."
        ),
      }

    query = arguments.get("query", "").strip()
    if not query:
      return {"error": "invalid_query", "message": "query is required"}

    # graphql-core raises more than GraphQLSyntaxError on malformed input.
    try:
      doc = gql_parse(query)
    except Exception as e:
      return {"error": "parse_error", "message": str(e)}

    op_kind = _reject_non_query(doc)
    if op_kind:
      return {
        "error": "read_only_violation",
        "message": f"{op_kind} operations are not allowed via MCP",
      }

    complexity_error = _check_complexity(doc)
    if complexity_error:
      return {"error": "query_too_complex", "message": complexity_error}

    schema = _ensure_gql_schema()

    ctx = await self._build_context()
    variables = arguments.get("variables") or {}
    operation_name = arguments.get("operationName")

    result = await schema.execute(
      query,
      context_value=ctx,
      variable_values=variables,
      operation_name=operation_name,
    )

    response: dict[str, Any] = {}
    if result.data is not None:
      response["data"] = result.data
    if result.errors:
      response["errors"] = [
        {
          "message": e.message,
          "extensions": e.extensions or {},
        }
        for e in result.errors
      ]
    return response

  async def _build_context(self) -> dict[str, Any]:
    user = await asyncio.to_thread(self._fetch_user)
    return {
      "request": SimpleNamespace(),
      "user": user,
      "graph_id": self.client.graph_id,
      "schema_extensions": self._schema_extensions,
      # These tools serve user entity graphs only; shared repos never get them.
      "graph_type": "entity",
      # Field resolvers mask counterparty tax IDs for this surface.
      "surface": "mcp",
    }

  def _fetch_user(self) -> Any:
    # By-id lookup only for callers that thread `user_id` without `user`.
    user = getattr(self.client, "user", None)
    if user is not None:
      return user

    user_id = getattr(self.client, "user_id", None)
    if not user_id:
      return None

    from robosystems.database import SessionFactory
    from robosystems.models.core import User

    # Independent session (see platform_session docs).
    db = SessionFactory()
    try:
      return db.get(User, user_id)
    finally:
      db.close()
