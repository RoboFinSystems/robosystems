"""Tests for the MCP registrar infrastructure.

Covers the three primitives every registrar-generated tool depends on:

1. `derive_input_schema` — Pydantic `model_json_schema()` → MCP `inputSchema`
   (with `$ref` inlining, title stripping, strict `additionalProperties`).
2. `translate_error` (+ `_exception_code`) — `error_map` → MCP error envelope
   shape `{"error": <kebab-code>, "message": ...}`.
3. `_RegistrarMCPTool.execute` — the full call pipeline: gate → validation
   → `pre_validate` → `command(session, body[, created_by])` → model_dump
   response OR mapped error.

These run on every write tool generated via `build_tools_for_extension`
(18+ across roboledger + roboinvestor), so a regression here affects the
entire registrar surface.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from pydantic import BaseModel, Field

from robosystems.middleware.extensions import ErrorMap, OperationSpec
from robosystems.middleware.mcp.tools._gate import MCPExtensionGateError
from robosystems.middleware.mcp.tools.registrar import (
  _exception_code,
  _RegistrarMCPTool,
  build_tools_for_extension,
  derive_input_schema,
  translate_error,
)
from robosystems.security.operation_audit import AuditCaller

# ── Schema derivation ─────────────────────────────────────────────────────


class _Leaf(BaseModel):
  code: str
  weight: float | None = None


class _Outer(BaseModel):
  """Docstring is used as MCP tool description fallback."""

  name: str = Field(..., description="Item name")
  leaf: _Leaf


class TestDeriveInputSchema:
  def test_inlines_refs_and_strips_title(self) -> None:
    schema = derive_input_schema(_Outer)

    # Top-level plumbing
    assert schema["type"] == "object"
    assert schema["additionalProperties"] is False
    assert "title" not in schema

    # $ref to _Leaf was inlined — no `$defs` block, nested object carries
    # its own properties directly.
    assert "$defs" not in schema
    leaf_schema = schema["properties"]["leaf"]
    assert leaf_schema["type"] == "object"
    assert "code" in leaf_schema["properties"]

  def test_required_list_preserved(self) -> None:
    schema = derive_input_schema(_Outer)
    assert set(schema["required"]) == {"name", "leaf"}

  def test_additional_properties_not_overridden(self) -> None:
    """If Pydantic emits additionalProperties=true for a `dict` field,
    don't stomp on it — only set the top-level default to False."""

    class WithDict(BaseModel):
      meta: dict[str, Any] = Field(default_factory=dict)

    schema = derive_input_schema(WithDict)
    assert schema["additionalProperties"] is False

  def test_top_level_discriminated_union_is_flattened(self) -> None:
    """Pydantic discriminated-union ``RootModel`` request bodies (e.g.
    ``CreateInformationBlockRequest``) emit a schema with top-level
    ``oneOf``. Anthropic's tool API rejects top-level oneOf/anyOf/allOf,
    so the registrar must flatten the schema into a permissive object
    envelope. Regression test for the 2026-05-19 MCP-tool registration
    failure.
    """
    from typing import Annotated, Literal

    from pydantic import Discriminator, RootModel

    class _AArm(BaseModel):
      kind: Literal["a"]
      payload: dict[str, Any] = Field(default_factory=dict)

    class _BArm(BaseModel):
      kind: Literal["b"]
      payload: dict[str, Any] = Field(default_factory=dict)

    class _DiscriminatedRequest(
      RootModel[Annotated[_AArm | _BArm, Discriminator("kind")]]
    ):
      """A discriminated-union RootModel."""

    schema = derive_input_schema(_DiscriminatedRequest)

    # No top-level union — Anthropic API constraint.
    assert "oneOf" not in schema
    assert "anyOf" not in schema
    assert "allOf" not in schema

    # Flattened envelope: object with discriminator as enum + payload.
    assert schema["type"] == "object"
    assert "kind" in schema["properties"]
    assert schema["properties"]["kind"]["type"] == "string"
    assert set(schema["properties"]["kind"]["enum"]) == {"a", "b"}
    assert schema["properties"]["payload"]["type"] == "object"
    assert schema["required"] == ["kind"]
    # Permissive payload — strict validation happens at dispatch time.
    assert schema["additionalProperties"] is True

  def test_create_information_block_schema_has_no_top_level_union(self) -> None:
    """Regression check for the production case that triggered the
    Anthropic API rejection — ``CreateInformationBlockRequest`` is a
    discriminated union with a typed arm per authored block type.
    """
    from robosystems.models.api.information_block import (
      CreateInformationBlockRequest,
    )

    schema = derive_input_schema(CreateInformationBlockRequest)
    assert "oneOf" not in schema
    assert "anyOf" not in schema
    assert "allOf" not in schema
    assert schema["type"] == "object"
    # block_type enum covers every registered block type
    assert "forecast" in schema["properties"]["block_type"]["enum"]
    assert "schedule" in schema["properties"]["block_type"]["enum"]

  def test_typed_arm_union_exposes_payload_fields(self) -> None:
    """When a discriminated-union arm carries a *typed* payload, the
    flattener must surface that arm's real fields under a nested
    ``payload.anyOf`` (no top-level union) so a codebase-blind MCP client
    can construct a valid call instead of guessing field names. This is
    the legibility fix — the opposite of the all-untyped permissive path.
    """
    from typing import Annotated, Literal

    from pydantic import Discriminator, RootModel

    class _SchedulePayload(BaseModel):
      name: str = Field(..., description="Schedule name")
      monthly_amount: int = Field(..., description="Amount in cents")

    class _TypedArm(BaseModel):
      kind: Literal["sched"]
      payload: _SchedulePayload

    class _UntypedArm(BaseModel):
      kind: Literal["legacy"]
      payload: dict[str, Any] = Field(default_factory=dict)

    class _Req(RootModel[Annotated[_TypedArm | _UntypedArm, Discriminator("kind")]]):
      """A union mixing a typed arm and an untyped one."""

    schema = derive_input_schema(_Req)

    # Still no top-level union — Anthropic API constraint holds.
    assert "oneOf" not in schema
    assert "anyOf" not in schema
    assert "allOf" not in schema

    assert set(schema["properties"]["kind"]["enum"]) == {"sched", "legacy"}
    # payload is enriched into an anyOf because at least one arm is typed.
    payload = schema["properties"]["payload"]
    assert "anyOf" in payload
    # The typed arm's real field names are present and discoverable.
    typed_option = next(
      o for o in payload["anyOf"] if "'sched'" in (o.get("title") or "")
    )
    assert set(typed_option["properties"]) == {"name", "monthly_amount"}
    # payload becomes required once it carries structure.
    assert schema["required"] == ["kind", "payload"]

  def test_create_information_block_payload_is_legible(self) -> None:
    """End-to-end legibility check on the production model: the schedule
    arm's real fields and a copy-pasteable example must reach the MCP
    boundary. Regression guard for the 2026-06-17 close-workflow
    legibility gap — a blind agent could not author schedules because the
    payload was an opaque ``{additionalProperties: true}`` blob.
    """
    from robosystems.models.api.information_block import (
      CreateInformationBlockRequest,
    )

    schema = derive_input_schema(CreateInformationBlockRequest)
    payload = schema["properties"]["payload"]
    assert "anyOf" in payload

    schedule_option = next(
      o for o in payload["anyOf"] if "'schedule'" in (o.get("title") or "")
    )
    fields = schedule_option.get("properties") or {}
    # The fields a caller actually needs to set, not invent.
    for field in ("name", "taxonomy_id", "element_ids", "entry_template"):
      assert field in fields, f"schedule field {field!r} not exposed"

    # At least one copy-pasteable example body reached the envelope.
    examples = schema.get("examples") or []
    assert any(ex.get("block_type") == "schedule" for ex in examples)


# ── Error translation ─────────────────────────────────────────────────────


class DemoNotFoundError(Exception):
  pass


class DemoBusyError(Exception):
  def __init__(self, count: int) -> None:
    super().__init__(f"{count} in-flight")
    self.count = count


class DemoUnmappedError(Exception):
  pass


class TestTranslateError:
  def test_bare_int_mapping_uses_str_exc(self) -> None:
    error_map: ErrorMap = {DemoNotFoundError: 404}
    result = translate_error(DemoNotFoundError("element x not found"), error_map)
    # Class name `DemoNotFoundError` → strip "Error" → `DemoNotFound`
    # → kebab-case → `demo_not_found`
    assert result == {"error": "demo_not_found", "message": "element x not found"}

  def test_tuple_mapping_uses_detail_factory(self) -> None:
    error_map: ErrorMap = {
      DemoBusyError: (
        409,
        lambda e: f"{e.count} active — dispose first",  # type: ignore[attr-defined]
      ),
    }
    result = translate_error(DemoBusyError(3), error_map)
    assert result["error"] == "demo_busy"
    assert result["message"] == "3 active — dispose first"

  def test_unmapped_exception_falls_back(self) -> None:
    result = translate_error(DemoUnmappedError("oops"), {})
    assert result == {"error": "command_failed", "message": "oops"}

  def test_subclass_match_via_isinstance(self) -> None:
    """Subclasses of mapped errors should resolve to the parent's entry."""

    class _ChildNotFoundError(DemoNotFoundError):
      pass

    error_map: ErrorMap = {DemoNotFoundError: 404}
    result = translate_error(_ChildNotFoundError("missing"), error_map)
    # Resolves to the parent's entry → `demo_not_found` (from DemoNotFoundError).
    assert result["error"] == "demo_not_found"


class TestExceptionCode:
  @pytest.mark.parametrize(
    ("cls_name", "expected"),
    [
      ("NotFoundError", "not_found"),
      ("ElementNotFoundError", "element_not_found"),
      ("IOError", "io"),  # a trailing acronym stays one token
      ("BusyError", "busy"),
      ("JSONParseError", "json_parse"),
      ("NotAReconcilingItemError", "not_a_reconciling_item"),
      ("NotAChartAccountError", "not_a_chart_account"),
      ("QBAuthFailedError", "qb_auth_failed"),
      ("QuickBooksKeptEntityError", "quick_books_kept_entity"),
      ("Value2Error", "value2"),
    ],
  )
  def test_kebab_conversion(self, cls_name: str, expected: str) -> None:
    cls = type(cls_name, (Exception,), {})
    assert _exception_code(cls) == expected


# ── _RegistrarMCPTool — full pipeline ─────────────────────────────────────


class _Request(BaseModel):
  """Demo request body used by the test spec below."""

  id: str = Field(..., description="Identifier")
  value: int = Field(0, description="Count")


class _Response(BaseModel):
  id: str
  echoed: int


def _noop_command(session, body: _Request, created_by: str) -> _Response:  # type: ignore[no-untyped-def]
  return _Response(id=body.id, echoed=body.value)


def _spec(**overrides) -> OperationSpec:
  defaults: dict[str, Any] = {
    "name": "demo-op",
    "summary": "Demo Op",
    "command": _noop_command,
    "request_model": _Request,
    "error_map": {DemoNotFoundError: 404},
  }
  defaults.update(overrides)
  return OperationSpec(**defaults)


def _registrar_stub(extension: str = "roboledger") -> MagicMock:
  """Minimal registrar with the fields `_RegistrarMCPTool` reads."""
  reg = MagicMock()
  reg.extension = extension
  reg.session_factory = lambda gid: _session_cm()
  return reg


class _Session:
  def __enter__(self):
    return self

  def __exit__(self, *_exc):
    return False


def _session_cm():
  return _Session()


def _client(graph_id: str = "kg01ABC", user_id: str | None = None) -> MagicMock:
  c = MagicMock()
  c.graph_id = graph_id
  if user_id is None:
    # Explicitly drop the attribute so `getattr(..., "user_id", None)` → None
    del c.user_id
  else:
    c.user_id = user_id
  return c


class TestRegistrarToolDefinition:
  def test_definition_uses_spec_description_when_set(self) -> None:
    tool = _RegistrarMCPTool(
      client=_client(),
      spec=_spec(description="Explicit."),
      registrar=_registrar_stub(),
    )
    defn = tool.get_tool_definition()
    assert defn["name"] == "demo-op"
    assert defn["description"] == "Explicit."
    assert defn["inputSchema"]["type"] == "object"
    assert defn["inputSchema"]["additionalProperties"] is False

  def test_definition_falls_back_to_command_docstring(self) -> None:
    tool = _RegistrarMCPTool(
      client=_client(),
      spec=_spec(description=None),
      registrar=_registrar_stub(),
    )
    defn = tool.get_tool_definition()
    # `_noop_command` has no docstring; `_spec` sets summary="Demo Op".
    assert defn["description"] == "Demo Op"


class _InflightCache:
  """In-memory stand-in for the idempotency cache's reserve/release pair."""

  def __init__(self) -> None:
    self.held: dict[tuple[str, str, str, str], str] = {}

  async def reserve(self, user_id, graph_id, op, key, fingerprint) -> bool:
    k = (user_id, graph_id, op, key)
    if k in self.held:
      return False
    self.held[k] = fingerprint
    return True

  async def release(self, user_id, graph_id, op, key) -> None:
    self.held.pop((user_id, graph_id, op, key), None)


@pytest.fixture(autouse=True)
def _inflight_cache():
  cache = _InflightCache()
  with patch(
    "robosystems.middleware.mcp.tools.registrar.get_idempotency_cache",
    return_value=cache,
  ):
    yield cache


class TestRegistrarToolAuditAndInflight:
  @pytest.mark.asyncio
  async def test_every_call_emits_an_operation_audit_line(self) -> None:
    tool = _RegistrarMCPTool(
      client=_client(graph_id="kg_audit", user_id="usr_42"),
      spec=_spec(),
      registrar=_registrar_stub(),
    )
    with (
      patch(
        "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
        return_value=MagicMock(),
      ),
      patch("robosystems.middleware.mcp.tools.registrar.log_operation_audit") as audit,
    ):
      await tool.execute({"id": "x", "value": 3})

    audit.assert_called_once()
    kwargs = audit.call_args.kwargs
    assert kwargs["operation_name"] == "demo-op"
    assert kwargs["user_id"] == "usr_42"
    assert kwargs["graph_id"] == "kg_audit"
    assert kwargs["status"] == "completed"
    assert kwargs["surface"] == "mcp"

  @pytest.mark.asyncio
  async def test_domain_failure_is_audited_as_failed(self) -> None:
    def _boom(session, body: _Request, created_by: str) -> _Response:  # type: ignore[no-untyped-def]
      raise DemoNotFoundError("nope")

    tool = _RegistrarMCPTool(
      client=_client(user_id="usr_42"),
      spec=_spec(command=_boom),
      registrar=_registrar_stub(),
    )
    with (
      patch(
        "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
        return_value=MagicMock(),
      ),
      patch("robosystems.middleware.mcp.tools.registrar.log_operation_audit") as audit,
    ):
      result = await tool.execute({"id": "x", "value": 3})

    assert "error" in result
    assert audit.call_args.kwargs["status"] == "failed"
    assert audit.call_args.kwargs["http_status"] == 422

  @pytest.mark.asyncio
  async def test_identical_concurrent_call_is_refused_and_released_after(
    self, _inflight_cache: _InflightCache
  ) -> None:
    import asyncio
    import threading

    gate = threading.Event()
    calls = 0

    def _slow(session, body: _Request, created_by: str) -> _Response:  # type: ignore[no-untyped-def]
      nonlocal calls
      calls += 1
      gate.wait(timeout=5)
      return _Response(id=body.id, echoed=body.value)

    tool = _RegistrarMCPTool(
      client=_client(user_id="usr_42"),
      spec=_spec(command=_slow),
      registrar=_registrar_stub(),
    )
    with patch(
      "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
      return_value=MagicMock(),
    ):
      first = asyncio.ensure_future(tool.execute({"id": "x", "value": 3}))
      while calls == 0:
        await asyncio.sleep(0.005)
      # Same arguments while the first is running → refused, not executed.
      dup = await tool.execute({"id": "x", "value": 3})
      # Different arguments are a different call and run.
      gate.set()
      other = await tool.execute({"id": "y", "value": 4})
      result = await first
      # Once released, the identical call is a deliberate repeat and runs.
      again = await tool.execute({"id": "x", "value": 3})

    assert dup["error"] == "in_progress"
    assert result == {"id": "x", "echoed": 3}
    assert other == {"id": "y", "echoed": 4}
    assert again == {"id": "x", "echoed": 3}
    assert calls == 3
    assert _inflight_cache.held == {}


class TestRegistrarToolExecute:
  @pytest.mark.asyncio
  async def test_happy_path_returns_model_dump(self) -> None:
    tool = _RegistrarMCPTool(
      client=_client(user_id="usr_42"),
      spec=_spec(),
      registrar=_registrar_stub(),
    )
    # Gate passes; session factory yields a fake session.
    with patch(
      "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
      return_value=MagicMock(),
    ):
      result = await tool.execute({"id": "x", "value": 3})

    assert result == {"id": "x", "echoed": 3}

  @pytest.mark.asyncio
  async def test_command_runs_in_a_worker_thread(self) -> None:
    """The MCP server shares the API's single event loop. The command is sync
    database work and must leave the loop free while it runs."""
    import threading

    seen: dict[str, Any] = {}

    def _recording_command(session, body: _Request, created_by: str) -> _Response:  # type: ignore[no-untyped-def]
      seen["thread"] = threading.current_thread()
      return _Response(id=body.id, echoed=body.value)

    tool = _RegistrarMCPTool(
      client=_client(user_id="usr_42"),
      spec=_spec(command=_recording_command),
      registrar=_registrar_stub(),
    )
    with patch(
      "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
      return_value=MagicMock(),
    ):
      result = await tool.execute({"id": "x", "value": 3})

    assert result == {"id": "x", "echoed": 3}
    assert seen["thread"] is not threading.main_thread()

  @pytest.mark.asyncio
  async def test_mark_stale_reason_marks_graph_after_success(self) -> None:
    tool = _RegistrarMCPTool(
      client=_client(graph_id="kg_stale", user_id="usr_42"),
      spec=_spec(mark_stale_reason="demo_changed"),
      registrar=_registrar_stub(),
    )
    with (
      patch(
        "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
        return_value=MagicMock(),
      ),
      patch("robosystems.middleware.mcp.tools.registrar.mark_graph_stale") as stale,
    ):
      result = await tool.execute({"id": "x", "value": 3})

    assert result == {"id": "x", "echoed": 3}
    stale.assert_called_once_with("kg_stale", "demo_changed")

  @pytest.mark.asyncio
  async def test_requires_graph_id_passes_client_graph_id_kwarg(self) -> None:
    """`requires_graph_id=True` must reach the MCP invocation site too —
    the adapter passes the client's graph_id, mirroring the REST runner."""
    seen: dict[str, Any] = {}

    def _command(session, body: _Request, created_by: str, *, graph_id: str):
      seen["created_by"] = created_by
      seen["graph_id"] = graph_id
      return _Response(id=body.id, echoed=body.value)

    tool = _RegistrarMCPTool(
      client=_client(graph_id="kg_gid", user_id="usr_42"),
      spec=_spec(command=_command, requires_graph_id=True),
      registrar=_registrar_stub(),
    )
    with patch(
      "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
      return_value=MagicMock(),
    ):
      result = await tool.execute({"id": "x", "value": 3})

    assert result == {"id": "x", "echoed": 3}
    assert seen == {"created_by": "usr_42", "graph_id": "kg_gid"}

  @pytest.mark.asyncio
  async def test_requires_surface_tells_the_command_an_ai_client_called(self) -> None:
    """`requires_surface=True` hands the command `surface="mcp"` here, as the
    REST runner hands it `"rest"`: the event-handler approval gate keys on it."""
    seen: dict[str, Any] = {}

    def _command(session, body: _Request, created_by: str, *, surface: str):
      seen["surface"] = surface
      return _Response(id=body.id, echoed=body.value)

    tool = _RegistrarMCPTool(
      client=_client(graph_id="kg_gid", user_id="usr_42"),
      spec=_spec(command=_command, requires_surface=True),
      registrar=_registrar_stub(),
    )
    with patch(
      "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
      return_value=MagicMock(),
    ):
      await tool.execute({"id": "x", "value": 3})

    assert seen == {"surface": "mcp"}

  @pytest.mark.asyncio
  @pytest.mark.parametrize(
    ("caller", "run"),
    [
      (AuditCaller(operator_type="standardize", operation_id="op_7"), "op_7"),
      (AuditCaller(operation_id="op_7"), None),
      (None, None),
    ],
    ids=["an operator's run", "no operator named", "an outside client"],
  )
  async def test_only_an_operator_run_is_named_to_the_command(
    self, caller, run
  ) -> None:
    """The command learns which operator run calls it from the tool pipeline
    itself, and nothing in the arguments can say so."""
    from robosystems.db.extensions import operator_run_id

    seen: dict[str, Any] = {}

    class _TenantSession(_Session):
      def __init__(self) -> None:
        self.info: dict[str, Any] = {}

    def _command(session, body: _Request, created_by: str):
      seen["run"] = operator_run_id(session)
      return _Response(id=body.id, echoed=body.value)

    registrar = _registrar_stub()
    registrar.session_factory = lambda gid: _TenantSession()
    client = _client(user_id="usr_42")
    client.audit_caller = caller
    tool = _RegistrarMCPTool(
      client=client, spec=_spec(command=_command), registrar=registrar
    )
    with patch(
      "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
      return_value=MagicMock(),
    ):
      await tool.execute({"id": "x", "value": 3, "operator_run_id": "op_forged"})

    assert seen == {"run": run}

  @pytest.mark.asyncio
  async def test_gate_rejection_short_circuits_before_validation(self) -> None:
    """A gate error must return the code/message envelope and skip
    Pydantic validation (so an otherwise invalid body still produces the
    gate error, not a validation error)."""
    tool = _RegistrarMCPTool(
      client=_client(), spec=_spec(), registrar=_registrar_stub()
    )
    with patch(
      "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
      side_effect=MCPExtensionGateError("repository_write_forbidden", "nope"),
    ):
      result = await tool.execute({"totally": "invalid"})

    assert result == {
      "error": "repository_write_forbidden",
      "message": "nope",
    }

  @pytest.mark.asyncio
  async def test_validation_error_returns_invalid_arguments(self) -> None:
    tool = _RegistrarMCPTool(
      client=_client(), spec=_spec(), registrar=_registrar_stub()
    )
    with patch(
      "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
      return_value=MagicMock(),
    ):
      # `id` is required; omit it
      result = await tool.execute({"value": 5})

    assert result["error"] == "invalid_arguments"
    assert "validation" in result["message"].lower()

  @pytest.mark.asyncio
  async def test_pre_validate_hook_translates_http_exception(self) -> None:
    from fastapi import HTTPException

    def bad_period(_body: _Request) -> None:
      raise HTTPException(status_code=422, detail="period required")

    tool = _RegistrarMCPTool(
      client=_client(),
      spec=_spec(pre_validate=bad_period),
      registrar=_registrar_stub(),
    )
    with patch(
      "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
      return_value=MagicMock(),
    ):
      result = await tool.execute({"id": "x", "value": 1})

    assert result["error"] == "invalid_arguments"
    assert "period required" in result["message"]

  @pytest.mark.asyncio
  async def test_requires_created_by_false_omits_kwarg(self) -> None:
    """Specs with `requires_created_by=False` invoke the command without
    the `created_by` kwarg (e.g. `update-*` ops)."""
    received: dict[str, Any] = {}

    def capture_cmd(session, body):  # no created_by
      received["session"] = session
      received["body"] = body
      return _Response(id=body.id, echoed=body.value)

    spec = _spec(command=capture_cmd, requires_created_by=False)
    tool = _RegistrarMCPTool(
      client=_client(user_id="usr_1"), spec=spec, registrar=_registrar_stub()
    )
    with patch(
      "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
      return_value=MagicMock(),
    ):
      result = await tool.execute({"id": "y", "value": 7})

    assert result == {"id": "y", "echoed": 7}
    assert "created_by" not in received

  @pytest.mark.asyncio
  async def test_error_map_domain_exception_translated(self) -> None:
    def raising_cmd(session, body, created_by: str):
      raise DemoNotFoundError(f"no such id {body.id}")

    tool = _RegistrarMCPTool(
      client=_client(user_id="usr_1"),
      spec=_spec(command=raising_cmd),
      registrar=_registrar_stub(),
    )
    with patch(
      "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
      return_value=MagicMock(),
    ):
      result = await tool.execute({"id": "x", "value": 0})

    assert result["error"] == "demo_not_found"
    assert "no such id x" in result["message"]

  @pytest.mark.asyncio
  async def test_unmapped_exception_falls_back_to_command_failed(self) -> None:
    """A fault is logged server-side and the caller gets a fixed message —
    raw exception text can carry SQL, bound parameters and internal paths,
    none of which belongs in front of the LLM."""

    def raising_cmd(session, body, created_by: str):
      raise RuntimeError("boom [SQL: INSERT ...] [parameters: {'secret': 1}]")

    tool = _RegistrarMCPTool(
      client=_client(user_id="usr_1"),
      spec=_spec(command=raising_cmd),
      registrar=_registrar_stub(),
    )
    with (
      patch(
        "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
        return_value=MagicMock(),
      ),
      patch("robosystems.middleware.mcp.tools.registrar.log_operation_audit") as audit,
    ):
      result = await tool.execute({"id": "x", "value": 0})

    assert result["error"] == "command_failed"
    assert audit.call_args.kwargs["http_status"] == 500
    assert "boom" not in result["message"]
    assert "parameters" not in result["message"]
    assert "see server logs" in result["message"]

  @pytest.mark.asyncio
  async def test_db_programming_error_is_a_fixed_message(self) -> None:
    from sqlalchemy.exc import ProgrammingError

    def raising_cmd(session, body, created_by: str):
      raise ProgrammingError(
        "INSERT INTO t VALUES (%(v)s)", {"v": "secret"}, Exception("syntax error")
      )

    tool = _RegistrarMCPTool(
      client=_client(user_id="usr_1"),
      spec=_spec(command=raising_cmd),
      registrar=_registrar_stub(),
    )
    with patch(
      "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
      return_value=MagicMock(),
    ):
      result = await tool.execute({"id": "x", "value": 0})

    assert result["error"] == "command_failed"
    assert "secret" not in result["message"]
    assert "INSERT" not in result["message"]

  @pytest.mark.asyncio
  async def test_cancelled_statement_is_a_timeout_answer(self) -> None:
    from sqlalchemy.exc import OperationalError

    def raising_cmd(session, body, created_by: str):
      raise OperationalError(
        "SELECT * FROM t WHERE v = %(v)s", {"v": "secret"}, MagicMock(pgcode="57014")
      )

    tool = _RegistrarMCPTool(
      client=_client(user_id="usr_1"),
      spec=_spec(command=raising_cmd),
      registrar=_registrar_stub(),
    )
    with patch(
      "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
      return_value=MagicMock(),
    ):
      result = await tool.execute({"id": "x", "value": 0})

    assert result["error"] == "statement_timeout"
    assert "secret" not in result["message"]
    assert "SELECT" not in result["message"]

  @staticmethod
  async def _run_integrity_error(orig: MagicMock) -> dict:
    from sqlalchemy.exc import IntegrityError

    def raising_cmd(session, body, created_by: str):
      raise IntegrityError("INSERT INTO elements VALUES (%(v)s)", {"v": "secret"}, orig)

    tool = _RegistrarMCPTool(
      client=_client(user_id="usr_1"),
      spec=_spec(command=raising_cmd),
      registrar=_registrar_stub(),
    )
    with patch(
      "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
      return_value=MagicMock(),
    ):
      return await tool.execute({"id": "x", "value": 0})

  @pytest.mark.asyncio
  async def test_duplicate_is_a_conflict_naming_the_existing_key(self) -> None:
    """Found live 2026-09-27: a duplicate element escaped as a raw exception
    and reached the caller as "Database connection failed", so the model
    gave up instead of reusing the element."""
    orig = MagicMock(pgcode="23505")
    orig.diag.message_detail = (
      "Key (qname)=(cadence:SubscriptionRevenue) already exists."
    )
    result = await self._run_integrity_error(orig)

    assert result["error"] == "conflict"
    assert "cadence:SubscriptionRevenue" in result["message"]
    assert "Reuse the existing object" in result["message"]
    assert "secret" not in result["message"]
    assert "INSERT" not in result["message"]

  @pytest.mark.asyncio
  async def test_other_constraint_names_only_the_constraint(self) -> None:
    orig = MagicMock(pgcode="23503")
    orig.diag.constraint_name = "fk_associations_element"
    orig.diag.message_detail = "Key (element_id)=(secret) is not present."
    result = await self._run_integrity_error(orig)

    assert result["error"] == "invalid_request"
    assert "fk_associations_element" in result["message"]
    assert "secret" not in result["message"]

  @pytest.mark.asyncio
  async def test_schema_missing_is_not_initialized(self) -> None:
    from sqlalchemy.exc import ProgrammingError

    def raising_cmd(session, body, created_by: str):
      raise ProgrammingError("stmt", {}, Exception('relation "events" does not exist'))

    reg = _registrar_stub()
    reg.schema_missing_404.return_value = MagicMock(detail="Ledger not initialized.")
    tool = _RegistrarMCPTool(
      client=_client(user_id="usr_1"),
      spec=_spec(command=raising_cmd),
      registrar=reg,
    )
    with patch(
      "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
      return_value=MagicMock(),
    ):
      result = await tool.execute({"id": "x", "value": 0})

    assert result == {"error": "not_initialized", "message": "Ledger not initialized."}

  @pytest.mark.asyncio
  async def test_unmapped_value_error_keeps_its_message(self) -> None:
    """A domain refusal the map did not name is a request problem, and its
    message is the useful part (REST answers 422 with the same text)."""

    def raising_cmd(session, body, created_by: str):
      raise ValueError("period must be YYYY-MM")

    tool = _RegistrarMCPTool(
      client=_client(user_id="usr_1"),
      spec=_spec(command=raising_cmd),
      registrar=_registrar_stub(),
    )
    with patch(
      "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
      return_value=MagicMock(),
    ):
      result = await tool.execute({"id": "x", "value": 0})

    assert result == {"error": "invalid_request", "message": "period must be YYYY-MM"}

  @pytest.mark.asyncio
  async def test_list_response_is_dumped_per_item(self) -> None:
    def list_cmd(session, body, created_by: str):
      return [_Response(id="a", echoed=1), _Response(id="b", echoed=2)]

    tool = _RegistrarMCPTool(
      client=_client(user_id="usr_1"),
      spec=_spec(command=list_cmd),
      registrar=_registrar_stub(),
    )
    with patch(
      "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
      return_value=MagicMock(),
    ):
      result = await tool.execute({"id": "x", "value": 0})

    assert result == [{"id": "a", "echoed": 1}, {"id": "b", "echoed": 2}]

  @pytest.mark.asyncio
  async def test_created_by_falls_back_when_client_has_no_user_id(self) -> None:
    captured: dict[str, Any] = {}

    def capture_cmd(session, body, created_by: str):
      captured["created_by"] = created_by
      return _Response(id=body.id, echoed=body.value)

    tool = _RegistrarMCPTool(
      # user_id=None → sentinel fallback `mcp:{graph_id}`
      client=_client(graph_id="kg_ABC", user_id=None),
      spec=_spec(command=capture_cmd),
      registrar=_registrar_stub(),
    )
    with patch(
      "robosystems.middleware.mcp.tools.registrar.require_graph_extension_mcp",
      return_value=MagicMock(),
    ):
      await tool.execute({"id": "x", "value": 0})

    assert captured["created_by"] == "mcp:kg_ABC"


# ── build_tools_for_extension — factory ───────────────────────────────────


class TestBuildToolsForExtension:
  def test_returns_dict_keyed_by_spec_name(self) -> None:
    """Assemble a stub Registrar with two specs and verify the factory
    returns a `{name: tool}` dispatch dict."""
    from robosystems.middleware.extensions import OperationRegistrar

    spec_a = _spec(name="op-a")
    spec_b = _spec(name="op-b")
    fake_reg = MagicMock()
    fake_reg.extension = "demo-ext"
    fake_reg._registered = [spec_a, spec_b]
    fake_reg.session_factory = lambda gid: _session_cm()

    with patch.object(
      OperationRegistrar,
      "specs_for_extension",
      classmethod(lambda _cls, ext: [(fake_reg, spec_a), (fake_reg, spec_b)]),
    ):
      tools = build_tools_for_extension(
        extension="demo-ext", client=_client(), meta_getter=None
      )

    assert set(tools.keys()) == {"op-a", "op-b"}
    assert all(isinstance(t, _RegistrarMCPTool) for t in tools.values())


def test_the_codes_the_operators_read_are_the_codes_the_commands_raise():
  """The two operators recognise a kept record by its error code, and the
  code is made from the exception's class name: a renamed class must fail
  here, not go unrecognised in a run."""
  from robosystems.middleware.mcp.tools.registrar import _exception_code
  from robosystems.operations.operators.implementations.report_reader import (
    operator as report_reader,
  )
  from robosystems.operations.operators.implementations.standardize import (
    operator as standardize,
  )
  from robosystems.operations.roboinvestor.commands.reports import (
    ReportAlreadyHeldError,
  )
  from robosystems.operations.roboinvestor.commands.standardize import (
    ReviewedMappingError,
    ReviewedReportError,
  )

  assert _exception_code(ReportAlreadyHeldError) == report_reader.REPORT_KEPT
  assert _exception_code(ReviewedMappingError) == standardize.REVIEWED_MAPPING_KEPT
  assert _exception_code(ReviewedReportError) == standardize.REVIEWED_REPORT_KEPT
