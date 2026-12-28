"""An operation holds no platform connection while its command runs.

The gates in front of a command, a GraphQL query, a view and a Cypher
statement read the platform database on short sessions of their own, opened
off the event loop and closed before the work starts. These tests put a
counting pool in place of the session factory and drive real concurrency
through the registrar.
"""

from __future__ import annotations

import asyncio
import inspect
import threading
from contextlib import contextmanager
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import APIRouter, Depends, FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic import BaseModel

from robosystems.middleware.extensions import OperationRegistrar, OperationSpec
from robosystems.middleware.operations import (
  OperationContext,
  execute_operation,
  get_idempotency_cache,
)

GRAPH_ID = "kg01234567890abcdef"
EXTENSIONS = "robosystems.middleware.extensions"
GRAPH_USER = "robosystems.models.core.GraphUser"
ENFORCEMENT = "robosystems.middleware.billing.enforcement"


class _CountingPool:
  """A stand-in for the platform session factory with a fixed number of
  connections. It records every checkout: on which thread, and how many
  sessions are open at once."""

  def __init__(self, size: int) -> None:
    self._slots = threading.BoundedSemaphore(size)
    self._lock = threading.Lock()
    self.loop_thread: int | None = None
    self.open = 0
    self.checkouts = 0
    self.on_loop_thread = 0
    self.exhausted = 0

  def __call__(self) -> MagicMock:
    with self._lock:
      self.checkouts += 1
      if threading.get_ident() == self.loop_thread:
        self.on_loop_thread += 1
    if not self._slots.acquire(timeout=10):
      with self._lock:
        self.exhausted += 1
      raise TimeoutError("platform pool exhausted")
    with self._lock:
      self.open += 1
    session = MagicMock()
    session.close.side_effect = self._release
    return session

  def _release(self) -> None:
    with self._lock:
      self.open -= 1
    self._slots.release()


class _Body(BaseModel):
  name: str = "x"


class _Result(BaseModel):
  ok: bool = True


def _graph_row() -> MagicMock:
  row = MagicMock()
  row.graph_type = "entity"
  row.schema_extensions = ["roboledger"]
  row.is_repository = False
  return row


@contextmanager
def _tenant_session(graph_id: str):
  yield MagicMock()


async def _dispatch(ctx, runner, cache, on_fresh_success=None):
  return await execute_operation(ctx, runner, None, on_fresh_success=on_fresh_success)


def _ctx(*, graph_id, user_id, op, idempotency_key, body) -> OperationContext:
  return OperationContext(
    domain="roboledger", operation_name=op, graph_id=graph_id, user_id=user_id
  )


def _app(command) -> FastAPI:
  user = MagicMock()
  user.id = "usr_test"
  router = APIRouter(prefix="/extensions/roboledger/{graph_id}/operations")
  registrar = OperationRegistrar(
    router=router,
    domain="roboledger",
    tag="test",
    rate_limit_dep=Depends(lambda: None),
    ctx_builder=_ctx,
    dispatcher=_dispatch,
    session_factory=_tenant_session,
    schema_missing_404=lambda: None,
    user_dep=lambda: user,
    graph_id_pattern=r"^kg[0-9a-f]+$",
    extension="roboledger",
  )
  registrar.register(
    OperationSpec(
      name="hold-open",
      summary="A command that waits until it is released.",
      command=command,
      request_model=_Body,
      result_type=_Result,
    )
  )
  app = FastAPI()
  app.include_router(router)
  app.dependency_overrides[get_idempotency_cache] = lambda: None
  return app


# Module-level so the registrar can resolve it by name at call time.
_started = 0
_started_lock = threading.Lock()
_release = threading.Event()


def _hold_open_command(session, body, *, created_by: str) -> _Result:
  global _started
  with _started_lock:
    _started += 1
  _release.wait(20)
  return _Result()


@pytest.mark.unit
async def test_no_platform_session_is_open_while_commands_run():
  """Twenty concurrent commands against a platform pool of two.

  Every request passes its gates on short sessions, off the event loop, and
  none is open once the commands are running or queued for a runner slot.
  """
  global _started
  _started = 0
  _release.clear()
  requests = 20
  pool = _CountingPool(size=2)
  pool.loop_thread = threading.get_ident()
  app = _app(_hold_open_command)

  with (
    patch("robosystems.database.SessionFactory", pool),
    patch(f"{EXTENSIONS}.Graph.get_by_id", return_value=_graph_row()),
    patch(f"{EXTENSIONS}.require_graph_access", return_value=None),
    patch(f"{GRAPH_USER}.user_has_write_access", return_value=True),
    patch(f"{ENFORCEMENT}.require_graph_access", return_value=None),
    patch(f"{EXTENSIONS}.mark_graph_stale"),
  ):
    async with AsyncClient(
      transport=ASGITransport(app=app), base_url="http://test"
    ) as client:
      path = f"/extensions/roboledger/{GRAPH_ID}/operations/hold-open"
      calls = [
        asyncio.create_task(client.post(path, json={"name": "x"}))
        for _ in range(requests)
      ]

      # Each request checks out twice (the extension gate, the write role).
      # Once all have, every command is running or queued behind the limiter.
      for _ in range(400):
        if pool.checkouts >= 2 * requests and pool.open == 0 and _started > 0:
          break
        await asyncio.sleep(0.025)
      open_while_running = pool.open
      commands_started = _started

      _release.set()
      responses = await asyncio.gather(*calls)

  assert [r.status_code for r in responses] == [200] * requests
  assert pool.checkouts == 2 * requests
  assert commands_started > 0
  assert open_while_running == 0, "a platform session outlived its gate"
  assert pool.on_loop_thread == 0, "a platform session was opened on the event loop"
  assert pool.exhausted == 0
  assert pool.open == 0


@pytest.mark.unit
async def test_graphql_context_opens_its_sessions_off_the_loop_and_closes_them():
  from robosystems.graphql import context as graphql_context

  pool = _CountingPool(size=1)
  pool.loop_thread = threading.get_ident()
  user = MagicMock()
  user.id = "usr_test"
  request = MagicMock()
  request.headers = {}

  with (
    patch("robosystems.database.SessionFactory", pool),
    patch.object(
      graphql_context, "get_current_user", new_callable=AsyncMock, return_value=user
    ),
    patch(f"{GRAPH_USER}.user_has_access", return_value=True),
    patch(f"{EXTENSIONS}.Graph.get_by_id", return_value=_graph_row()),
    patch.object(graphql_context, "require_graph_access", return_value=None),
  ):
    ctx = await graphql_context.get_context(
      request=request, api_key="rfs_valid", graph_id=GRAPH_ID
    )

  assert ctx["schema_extensions"] == ("roboledger",)
  # The access check and the graph gate, one short session each.
  assert pool.checkouts == 2
  assert pool.on_loop_thread == 0
  assert pool.open == 0
  assert "db" not in inspect.signature(graphql_context.get_context).parameters


@pytest.mark.unit
async def test_view_gate_opens_its_session_off_the_loop_and_closes_it():
  from robosystems.routers.extensions.roboledger import views

  pool = _CountingPool(size=1)
  pool.loop_thread = threading.get_ident()
  user = MagicMock()
  user.id = "usr_test"

  with (
    patch("robosystems.database.SessionFactory", pool),
    patch.object(views, "require_graph_access", return_value=None) as gate,
  ):
    await views._require_readable_graph(graph_id=GRAPH_ID, user=user)

  assert gate.call_count == 1
  assert pool.checkouts == 1
  assert pool.on_loop_thread == 0
  assert pool.open == 0
  assert "session" not in inspect.signature(views._require_readable_graph).parameters


@pytest.mark.unit
async def test_cypher_route_takes_no_request_session_and_its_gates_close_theirs():
  from robosystems.routers.graphs.query import execute

  assert "session" not in inspect.signature(execute.execute_cypher_query).parameters

  pool = _CountingPool(size=1)
  graph = MagicMock()
  graph.graph_tier = "ladybug-standard"
  authorization = MagicMock()
  authorization.is_write = True
  user = MagicMock()

  with (
    patch("robosystems.database.SessionFactory", pool),
    patch(f"{ENFORCEMENT}.require_graph_access", return_value=graph) as gate,
    patch.object(
      execute.statement_kernel, "authorize", return_value=authorization
    ) as authorize,
  ):
    assert execute._gate_readable_graph(GRAPH_ID) == "ladybug-standard"
    assert pool.open == 0
    assert execute._authorize_statement(GRAPH_ID, "CREATE (n)", user) is authorization
    assert pool.open == 0

  assert authorize.call_count == 1
  # Read strength for the route, then write strength for the write.
  assert [c.kwargs["require_write"] for c in gate.call_args_list] == [False, True]
  assert pool.checkouts == 2


@pytest.mark.unit
async def test_shared_repository_limits_read_the_access_row_off_the_loop():
  from robosystems.routers.graphs.query import execute

  pool = _CountingPool(size=1)
  pool.loop_thread = threading.get_ident()
  user = MagicMock()
  user.id = "usr_test"

  with (
    patch("robosystems.database.SessionFactory", pool),
    patch.object(
      execute.UserRepository, "get_by_user_and_repository", return_value=None
    ),
  ):
    with pytest.raises(execute.HTTPException) as refused:
      await execute._check_shared_repository_limits("sec", user)

  assert refused.value.status_code == 403
  assert pool.checkouts == 1
  assert pool.on_loop_thread == 0
  assert pool.open == 0
