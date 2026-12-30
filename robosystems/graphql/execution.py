"""Execution-time guards for the extensions GraphQL surface.

`OffloadSyncResolvers`: Strawberry runs sync resolvers inline on the event
loop, and the API has one uvicorn worker, so an OLTP statement in a resolver
would stall every request. User-written sync resolvers run through
`run_off_loop` (the limiter REST and MCP share); default attribute resolvers
and introspection stay inline.

`MaskUnexpectedErrors`: a non-deliberate exception would reach the client as
`str(exc)`, naming tables and constraints. Those are replaced with a fixed
message; a statement timeout gets its own code so a client can retry.

`ExtensionsSchema`: Strawberry logs every error at ERROR. A caller's mistake
(parse, validation, a deliberate refusal) is logged at WARNING instead, so
ERROR stays the server's faults. A line is the message and the path, without
the excerpt of the document ``str(error)`` adds, and a request logs a bounded
number of them. `log_masked_fault` keeps a fault behind a
deliberate "not initialized" refusal at ERROR too.
"""

from __future__ import annotations

import asyncio
import json
import sys
from collections.abc import Callable, Iterator
from functools import partial
from typing import Any

import pydantic
import strawberry
from graphql import (
  GraphQLError,
  GraphQLResolveInfo,
  is_input_object_type,
)
from sqlalchemy.exc import ProgrammingError
from strawberry.extensions import SchemaExtension
from strawberry.extensions.utils import is_introspection_field
from strawberry.schema.schema_converter import GraphQLCoreConverter
from strawberry.types import ExecutionContext
from strawberry.utils.logging import StrawberryLogger

from robosystems.db.extensions import is_statement_timeout
from robosystems.middleware.extensions import STATEMENT_TIMEOUT_DETAIL

INTERNAL_ERROR_MESSAGE = "Internal error"
INTERNAL_ERROR_CODE = "INTERNAL_ERROR"
STATEMENT_TIMEOUT_CODE = "STATEMENT_TIMEOUT"


def _on_event_loop() -> bool:
  try:
    asyncio.get_running_loop()
  except RuntimeError:
    return False
  return True


def _is_user_sync_resolver(info: GraphQLResolveInfo) -> bool:
  """True for a hand-written (not default attribute) sync resolver."""
  field = info.parent_type.fields.get(info.field_name)
  if field is None:
    return False
  definition = field.extensions.get(GraphQLCoreConverter.DEFINITION_BACKREF)
  resolver = getattr(definition, "base_resolver", None)
  if resolver is None:
    return False
  return not resolver.is_async


class OffloadSyncResolvers(SchemaExtension):
  """Run user-written sync resolvers in the runner thread pool.

  Skipped when there is no running event loop — `schema.execute_sync` from a
  worker thread (the MCP GraphQL tool's introspection, the unit tests) has
  nothing to protect and cannot await.
  """

  def resolve(
    self,
    _next: Callable[..., Any],
    root: Any,
    info: GraphQLResolveInfo,
    *args: Any,
    **kwargs: Any,
  ) -> Any:
    if (
      info.field_name == "isOneOf"
      and info.parent_type.name == "__Type"
      and not is_input_object_type(root)
    ):
      # Strawberry's own resolver fails on a list or a non-null type.
      return False
    if (
      not _on_event_loop()
      or is_introspection_field(info)
      or not _is_user_sync_resolver(info)
    ):
      return _next(root, info, *args, **kwargs)
    # Local import: the schema must stay importable without the platform DB.
    from robosystems.middleware.operations import run_off_loop

    return run_off_loop(partial(_next, root, info, *args, **kwargs))


def _request_id(context: Any) -> str | None:
  request = None
  if isinstance(context, dict):
    request = context.get("request")
  else:
    request = getattr(context, "request", None)
  state = getattr(request, "state", None)
  return getattr(state, "request_id", None)


def _is_deliberate(error: GraphQLError) -> bool:
  """Parse/validation errors (no original exception) and any `GraphQLError`
  the code raised on purpose keep their message and extensions."""
  original = error.original_error
  return original is None or isinstance(original, GraphQLError)


# A missing tenant schema or table: the domain was never provisioned for the
# graph, which is what "not initialized" means.
_UNPROVISIONED_SQLSTATES = frozenset({"42P01", "3F000"})
_FAULT_VALUE_ERRORS = (pydantic.ValidationError, json.JSONDecodeError, UnicodeError)


def log_masked_fault(code: str) -> None:
  """Called from the ``except`` that turns a read failure into ``code``. The
  refusal drops its cause and is logged as the caller's, so a cause that is
  ours (any other SQL error, a response model rejecting a row) is logged
  here at ERROR, with its traceback."""
  exc = sys.exception()
  if exc is None:
    return
  if isinstance(exc, ProgrammingError):
    if getattr(exc.orig, "pgcode", None) in _UNPROVISIONED_SQLSTATES:
      return
  elif not isinstance(exc, _FAULT_VALUE_ERRORS):
    return
  StrawberryLogger.logger.error(
    f"{code} returned for a fault: {type(exc).__name__}", exc_info=exc
  )


class MaskUnexpectedErrors(SchemaExtension):
  """Replace unintended resolver exceptions with a fixed message.

  Deliberate `GraphQLError`s pass through. Masked errors carry the request id
  so a report matches the server log line Strawberry already writes.
  """

  def _rewrite(self, error: GraphQLError, request_id: str | None) -> GraphQLError:
    original = error.original_error
    if original is not None and is_statement_timeout(original):
      message = STATEMENT_TIMEOUT_DETAIL
      code = STATEMENT_TIMEOUT_CODE
    else:
      message = INTERNAL_ERROR_MESSAGE
      code = INTERNAL_ERROR_CODE
    extensions: dict[str, Any] = {"code": code}
    if request_id:
      extensions["requestId"] = request_id
    return GraphQLError(
      message=message,
      nodes=error.nodes,
      source=error.source,
      positions=error.positions,
      path=error.path,
      original_error=None,
      extensions=extensions,
    )

  def _process_result(self, result: Any) -> None:
    errors = getattr(result, "errors", None)
    if not errors:
      return
    request_id = _request_id(self.execution_context.context)
    result.errors = [
      error if _is_deliberate(error) else self._rewrite(error, request_id)
      for error in errors
    ]

  def on_operation(self) -> Iterator[None]:
    yield
    result = self.execution_context.result
    if result is None:
      return
    if hasattr(result, "errors"):
      self._process_result(result)
    elif hasattr(result, "initial_result"):
      self._process_result(getattr(result, "initial_result", None))


_LOGGED_ERRORS = 20
_LOGGED_CHARACTERS = 500


def _log_line(error: GraphQLError) -> str:
  path = ".".join(str(key) for key in error.path or ())
  line = f"{error.message} (at {path})" if path else error.message
  return line[:_LOGGED_CHARACTERS]


class ExtensionsSchema(strawberry.Schema):
  """Logs a caller's mistakes at WARNING, the server's faults at ERROR."""

  def process_errors(
    self,
    errors: list[GraphQLError],
    execution_context: ExecutionContext | None = None,
  ) -> None:
    # Faults first, so a caller's mistakes cannot crowd one out.
    ordered = sorted(errors, key=_is_deliberate)
    for error in ordered[:_LOGGED_ERRORS]:
      if _is_deliberate(error):
        StrawberryLogger.logger.warning("%s", _log_line(error))
      else:
        StrawberryLogger.logger.error(
          "%s", _log_line(error), exc_info=error.original_error
        )
    if len(ordered) > _LOGGED_ERRORS:
      StrawberryLogger.logger.warning(
        "%d more errors in the same request", len(ordered) - _LOGGED_ERRORS
      )


__all__ = [
  "INTERNAL_ERROR_CODE",
  "INTERNAL_ERROR_MESSAGE",
  "STATEMENT_TIMEOUT_CODE",
  "ExtensionsSchema",
  "MaskUnexpectedErrors",
  "OffloadSyncResolvers",
  "log_masked_fault",
]
