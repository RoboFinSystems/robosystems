"""The execution-time guards: sync resolvers leave the event loop, and only
deliberate errors reach ``errors[]`` verbatim."""

from __future__ import annotations

import logging
import threading
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import strawberry
from graphql import GraphQLError
from sqlalchemy.exc import IntegrityError, OperationalError, ProgrammingError
from strawberry.exceptions import StrawberryGraphQLError

from robosystems.graphql.execution import (
  INTERNAL_ERROR_CODE,
  INTERNAL_ERROR_MESSAGE,
  STATEMENT_TIMEOUT_CODE,
  ExtensionsSchema,
  MaskUnexpectedErrors,
  OffloadSyncResolvers,
  log_masked_fault,
)

_LEAKY_SQL = 'INSERT INTO "kg00000000000000aa".entities (id) VALUES (%(id)s)'


@strawberry.type
class Leaf:
  label: str


@strawberry.type
class Query:
  @strawberry.field
  def thread_ident(self) -> str:
    return str(threading.get_ident())

  @strawberry.field
  def leaf(self) -> Leaf:
    return Leaf(label="x")

  @strawberry.field
  def integrity(self) -> str:
    raise IntegrityError(_LEAKY_SQL, {"id": "secret"}, Exception("duplicate key"))

  @strawberry.field
  def timeout(self) -> str:
    raise OperationalError(_LEAKY_SQL, {}, MagicMock(pgcode="57014"))

  @strawberry.field
  def deliberate(self) -> str:
    raise StrawberryGraphQLError(
      message="Ledger not initialized", extensions={"code": "LEDGER_NOT_INITIALIZED"}
    )

  @strawberry.field
  def plain_python(self) -> str:
    raise KeyError("column_that_names_the_schema")


schema = strawberry.Schema(
  query=Query, extensions=[OffloadSyncResolvers, MaskUnexpectedErrors]
)


def _ctx(request_id: str | None = "req_abc") -> dict:
  request = SimpleNamespace(state=SimpleNamespace(request_id=request_id))
  return {"request": request}


class TestOffloadSyncResolvers:
  @pytest.mark.asyncio
  async def test_sync_resolver_runs_off_the_loop_thread(self) -> None:
    result = await schema.execute("{ threadIdent }", context_value=_ctx())
    assert not result.errors
    assert result.data["threadIdent"] != str(threading.get_ident())

  @pytest.mark.asyncio
  async def test_default_field_resolvers_stay_inline(self) -> None:
    """Attribute getters on returned objects are not worth a thread hop; the
    offload only wraps resolvers someone wrote."""
    result = await schema.execute("{ leaf { label } }", context_value=_ctx())
    assert not result.errors
    assert result.data == {"leaf": {"label": "x"}}

  def test_no_running_loop_runs_inline(self) -> None:
    """`execute_sync` from a worker thread has no loop to protect and cannot
    await — the resolver runs where it is called."""
    result = schema.execute_sync("{ threadIdent }", context_value=_ctx())
    assert not result.errors
    assert result.data["threadIdent"] == str(threading.get_ident())

  def test_introspection_is_untouched(self) -> None:
    result = schema.execute_sync("{ __typename }", context_value=_ctx())
    assert result.data == {"__typename": "Query"}


class TestMaskUnexpectedErrors:
  def test_database_fault_is_masked_and_carries_the_request_id(self) -> None:
    result = schema.execute_sync("{ integrity }", context_value=_ctx("req_42"))
    assert result.errors is not None and len(result.errors) == 1
    error = result.errors[0]
    assert error.message == INTERNAL_ERROR_MESSAGE
    assert error.extensions == {"code": INTERNAL_ERROR_CODE, "requestId": "req_42"}
    assert "kg00000000000000aa" not in str(error)
    assert "secret" not in str(error)
    assert error.path == ["integrity"]

  def test_plain_python_error_is_masked(self) -> None:
    result = schema.execute_sync("{ plainPython }", context_value=_ctx())
    assert result.errors[0].message == INTERNAL_ERROR_MESSAGE
    assert "column_that_names_the_schema" not in result.errors[0].message

  def test_statement_timeout_gets_its_own_code(self) -> None:
    result = schema.execute_sync("{ timeout }", context_value=_ctx())
    error = result.errors[0]
    assert error.extensions["code"] == STATEMENT_TIMEOUT_CODE
    assert "INSERT" not in error.message
    assert "time limit" in error.message

  def test_deliberate_graphql_error_passes_through(self) -> None:
    result = schema.execute_sync("{ deliberate }", context_value=_ctx())
    error = result.errors[0]
    assert error.message == "Ledger not initialized"
    assert error.extensions == {"code": "LEDGER_NOT_INITIALIZED"}

  def test_validation_error_passes_through(self) -> None:
    result = schema.execute_sync("{ noSuchField }", context_value=_ctx())
    assert result.errors[0].message.startswith("Cannot query field")

  def test_missing_request_id_omits_the_extension_key(self) -> None:
    result = schema.execute_sync("{ integrity }", context_value=_ctx(None))
    assert result.errors[0].extensions == {"code": INTERNAL_ERROR_CODE}

  @pytest.mark.asyncio
  async def test_masking_applies_on_the_async_path_too(self) -> None:
    result = await schema.execute("{ integrity }", context_value=_ctx())
    assert result.errors[0].message == INTERNAL_ERROR_MESSAGE


logged_schema = ExtensionsSchema(query=Query, extensions=[MaskUnexpectedErrors])


def _strawberry_levels(caplog: pytest.LogCaptureFixture) -> list[int]:
  return [r.levelno for r in caplog.records if r.name == "strawberry.execution"]


class TestExtensionsSchemaLogging:
  @pytest.mark.parametrize("query", ["{ deliberate }", "{ noSuchField }", "{ leaf"])
  def test_a_callers_mistake_logs_at_warning(
    self, query: str, caplog: pytest.LogCaptureFixture
  ) -> None:
    with caplog.at_level(logging.INFO, logger="strawberry.execution"):
      logged_schema.execute_sync(query, context_value=_ctx())
    assert _strawberry_levels(caplog) == [logging.WARNING]

  def test_a_server_fault_logs_at_error_with_its_traceback(
    self, caplog: pytest.LogCaptureFixture
  ) -> None:
    with caplog.at_level(logging.INFO, logger="strawberry.execution"):
      result = logged_schema.execute_sync("{ plainPython }", context_value=_ctx())
    assert result.errors[0].message == INTERNAL_ERROR_MESSAGE
    records = [r for r in caplog.records if r.name == "strawberry.execution"]
    assert [r.levelno for r in records] == [logging.ERROR]
    assert records[0].exc_info is not None

  def test_a_line_is_the_message_and_never_the_document(
    self, caplog: pytest.LogCaptureFixture
  ) -> None:
    query = "{ plainPython noSuchField }" + " " * 5_000 + "# the_end"
    with caplog.at_level(logging.INFO, logger="strawberry.execution"):
      logged_schema.execute_sync(query, context_value=_ctx())
      logged_schema.execute_sync("{ plainPython }", context_value=_ctx())
      logged_schema.execute_sync("{ " + "x" * 5_000 + " }", context_value=_ctx())
    lines = [r.getMessage() for r in caplog.records if r.name == "strawberry.execution"]
    assert len(lines) == 3
    assert lines[0].startswith("Cannot query field 'noSuchField'")
    assert lines[1].endswith("(at plainPython)")
    assert all(len(line) <= 500 and "GraphQL request" not in line for line in lines)

  def test_a_request_logs_a_bounded_number_of_errors_faults_first(
    self, caplog: pytest.LogCaptureFixture
  ) -> None:
    refused = [GraphQLError(f"refused {i}") for i in range(30)]
    fault = GraphQLError("boom", path=["x"], original_error=ValueError("ours"))
    with caplog.at_level(logging.INFO, logger="strawberry.execution"):
      logged_schema.process_errors([*refused, fault])
    records = [r for r in caplog.records if r.name == "strawberry.execution"]
    assert [r.levelno for r in records] == [logging.ERROR] + [logging.WARNING] * 20
    assert records[0].getMessage() == "boom (at x)" and records[0].exc_info
    assert records[-1].getMessage() == "11 more errors in the same request"


def _pydantic_error() -> Exception:
  import pydantic

  try:
    pydantic.TypeAdapter(int).validate_python("x")
  except pydantic.ValidationError as exc:
    return exc
  raise AssertionError("unreachable")


class TestLogMaskedFault:
  """A "not initialized" refusal drops its cause; the cause is logged at
  ERROR when it is ours."""

  def _levels_for(self, exc: Exception, caplog: pytest.LogCaptureFixture) -> list[int]:
    with caplog.at_level(logging.INFO, logger="strawberry.execution"):
      try:
        raise exc
      except Exception:
        log_masked_fault("LEDGER_NOT_INITIALIZED")
    return _strawberry_levels(caplog)

  @pytest.mark.parametrize("pgcode", ["42P01", "3F000"])
  def test_an_unprovisioned_schema_is_the_callers(
    self, pgcode: str, caplog: pytest.LogCaptureFixture
  ) -> None:
    exc = ProgrammingError(_LEAKY_SQL, {}, MagicMock(pgcode=pgcode))
    assert self._levels_for(exc, caplog) == []

  def test_a_domain_refusal_is_the_callers(
    self, caplog: pytest.LogCaptureFixture
  ) -> None:
    assert self._levels_for(ValueError("bad period"), caplog) == []

  @pytest.mark.parametrize(
    "exc",
    [
      ProgrammingError(_LEAKY_SQL, {}, MagicMock(pgcode="42703")),
      _pydantic_error(),
    ],
    ids=["undefined-column", "response-model"],
  )
  def test_a_fault_of_ours_logs_at_error(
    self, exc: Exception, caplog: pytest.LogCaptureFixture
  ) -> None:
    assert self._levels_for(exc, caplog) == [logging.ERROR]
