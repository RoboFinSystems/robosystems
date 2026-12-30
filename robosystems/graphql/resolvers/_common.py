"""Shared resolver helpers: pagination guards and the auth/extension-gate/
session prelude every data resolver runs.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

import strawberry
import strawberry.exceptions
from graphql import (
  FieldNode,
  FragmentSpreadNode,
  GraphQLIncludeDirective,
  GraphQLSkipDirective,
  InlineFragmentNode,
  SelectionNode,
  SelectionSetNode,
)
from graphql.execution.values import get_directive_values
from sqlalchemy.orm import Session
from strawberry.types import Info

from robosystems.graphql.context import (
  GraphQLContext,
  require_graph_id,
  require_user,
)

_MIN_LIMIT = 1
_MAX_LIMIT = 1000
_MIN_OFFSET = 0


def resolve_pagination(
  limit: int | None, offset: int | None, *, default_limit: int
) -> tuple[int, int]:
  """Default null pagination args, then bounds-check.

  The args are nullable in the schema (not `Int! = N`) because codegen clients
  send explicit `null` for omitted variables, which a non-null arg rejects.
  """
  resolved_limit = default_limit if limit is None else limit
  resolved_offset = 0 if offset is None else offset
  validate_pagination(resolved_limit, resolved_offset)
  return resolved_limit, resolved_offset


def validate_pagination(limit: int, offset: int) -> None:
  """Raise `INVALID_PAGINATION` (in `errors[]`, not a 500) when out of range."""
  if not _MIN_LIMIT <= limit <= _MAX_LIMIT:
    raise strawberry.exceptions.StrawberryGraphQLError(
      message=f"limit must be between {_MIN_LIMIT} and {_MAX_LIMIT}",
      extensions={"code": "INVALID_PAGINATION"},
    )
  if offset < _MIN_OFFSET:
    raise strawberry.exceptions.StrawberryGraphQLError(
      message=f"offset must be >= {_MIN_OFFSET}",
      extensions={"code": "INVALID_PAGINATION"},
    )


def require_extension(info: Info[GraphQLContext, None], extension: str) -> None:
  """Raise `EXTENSION_NOT_PROVISIONED` if the graph lacks this extension.

  Not done in `get_context`, which would break the `hello` probe and
  introspection. Deliberately weaker than the REST gate: no
  `graph_type == "repository"` check, because SEC declares `roboledger` so
  ledger-shaped reads work against shared data.
  """
  if extension not in info.context["schema_extensions"]:
    raise strawberry.exceptions.StrawberryGraphQLError(
      message=f"{extension} is not provisioned for this graph",
      extensions={"code": "EXTENSION_NOT_PROVISIONED"},
    )


def require_any_extension(
  info: Info[GraphQLContext, None], extensions: tuple[str, ...]
) -> None:
  """Like :func:`require_extension`, but any one of several will do.

  For reads whose rows can arrive via cross-graph share on a graph that never
  provisioned the owning extension. A policy gate only: every tenant schema
  has all the tables.
  """
  provisioned = info.context["schema_extensions"]
  if not any(extension in provisioned for extension in extensions):
    raise strawberry.exceptions.StrawberryGraphQLError(
      message=(f"none of {', '.join(extensions)} is provisioned for this graph"),
      extensions={"code": "EXTENSION_NOT_PROVISIONED"},
    )


def open_extensions_session(info: Info[GraphQLContext, None], extension: str):
  """Auth, extension-gate, and extensions-session prelude.

  `require_user` here only catches anonymous introspection; `get_context`
  already enforced graph access.
  """
  require_user(info)
  require_extension(info, extension)
  graph_id = require_graph_id(info)
  # Local import keeps this module importable without a running extensions DB.
  from robosystems.db.extensions import extensions_session

  return extensions_session(graph_id)


def open_extensions_session_for_any(
  info: Info[GraphQLContext, None], extensions: tuple[str, ...]
):
  """`open_extensions_session` gated by :func:`require_any_extension`."""
  require_user(info)
  require_any_extension(info, extensions)
  graph_id = require_graph_id(info)
  from robosystems.db.extensions import extensions_session

  return extensions_session(graph_id)


def open_library_session(info: Info[GraphQLContext, None]):
  """Extensions session for library reads.

  Rows follow the `search_path`: `library` sees `public`, a tenant sees its
  own schema then `public`. A tenant schema exists only on a graph with an
  extension, so any other graph is refused before the session opens.
  """
  require_user(info)
  graph_id = require_graph_id(info)
  # Local import keeps this module importable without a running extensions DB.
  from robosystems.db.extensions import LIBRARY_GRAPH_ID, extensions_session

  if graph_id != LIBRARY_GRAPH_ID:
    require_any_extension(info, ("roboledger", "roboinvestor"))

  return extensions_session(graph_id)


def _left_out(node: SelectionNode, variables: dict[str, Any]) -> bool:
  """Whether `@skip(if: true)` or `@include(if: false)` drops the selection."""
  skip = get_directive_values(GraphQLSkipDirective, node, variables)
  if skip and skip.get("if") is True:
    return True
  include = get_directive_values(GraphQLIncludeDirective, node, variables)
  return bool(include) and include.get("if") is False


def selects(info: Info[GraphQLContext, None], *path: str) -> bool:
  """Whether the query selects the field at ``path`` beneath the one being
  resolved, through any fragment and after `@include` and `@skip`. For a
  field that costs a read of its own: a resolver asks before it loads what
  nobody selected.

  Read from the query's own syntax tree, so every form a query may take is
  walked: Strawberry's `selected_fields` cannot convert an inline fragment
  that names no type.
  """
  # `_raw_info` is graphql-core's own resolve info, private to Strawberry: the
  # inline-fragment tests are what would catch an upgrade that moved it.
  fragments = info._raw_info.fragments
  variables = info.variable_values
  # Fragments already walked for the rest of a path, and found without it: the
  # answer is the same wherever one is spread.
  walked: set[tuple[str, tuple[str, ...]]] = set()

  def reaches(selection_set: SelectionSetNode | None, names: tuple[str, ...]) -> bool:
    for node in selection_set.selections if selection_set else ():
      if _left_out(node, variables):
        continue
      if isinstance(node, FieldNode):
        if node.name.value == names[0] and (
          len(names) == 1 or reaches(node.selection_set, names[1:])
        ):
          return True
      elif isinstance(node, InlineFragmentNode):
        if reaches(node.selection_set, names):
          return True
      elif isinstance(node, FragmentSpreadNode):
        fragment = fragments.get(node.name.value)
        if fragment is None or (node.name.value, names) in walked:
          continue
        walked.add((node.name.value, names))
        if reaches(fragment.selection_set, names):
          return True
    return False

  return any(reaches(node.selection_set, path) for node in info._raw_info.field_nodes)


async def load_once(
  info: Info[GraphQLContext, None],
  extension: str,
  key: str,
  loader: Callable[[Session], Any],
) -> Any:
  """Run `loader` once per request for `key`; every field that asks shares it.

  For per-item fields on list types: without this each list item opens its own
  session and query, so one aliased list query fans out to thousands.
  """
  loads = info.context.setdefault("loads", {})
  if key not in loads:
    from robosystems.middleware.operations import run_off_loop

    def run() -> Any:
      with open_extensions_session(info, extension) as session:
        return loader(session)

    loads[key] = asyncio.ensure_future(run_off_loop(run))
  return await loads[key]
