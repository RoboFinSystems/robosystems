"""Tests for the bounded tool-use loop (run_tool_loop).

The load-bearing behavior is error feedback: when a tool call fails, the loop
must feed the error back to the model as an error-status tool result so it
can self-correct — the thing the old single-shot pipeline never did. The
transcript is Converse content blocks throughout.
"""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock

import pytest

from robosystems.operations.operators.ai_client import AIResponse
from robosystems.operations.operators.base import OperatorMode
from robosystems.operations.operators.operator_context import OperatorContext
from robosystems.operations.operators.progress import NoOpProgress
from robosystems.operations.operators.tool_loop import run_tool_loop

pytestmark = pytest.mark.asyncio


def _tool_use_block(tool_id: str, name: str, **inp) -> dict:
  return {"toolUse": {"toolUseId": tool_id, "name": name, "input": inp}}


def _tool_use(tool_id: str, name: str, **inp) -> AIResponse:
  """A model turn that calls one tool."""
  return AIResponse(
    content="",
    model="m",
    input_tokens=10,
    output_tokens=5,
    stop_reason="tool_use",
    content_blocks=[_tool_use_block(tool_id, name, **inp)],
  )


def _final(text: str) -> AIResponse:
  """A model turn that answers in natural language."""
  return AIResponse(
    content=text,
    model="m",
    input_tokens=10,
    output_tokens=5,
    stop_reason="end_turn",
    content_blocks=[{"text": text}],
  )


def _tools_mock(call_results: list) -> MagicMock:
  tools = MagicMock()
  tools.get_tool_schemas = AsyncMock(
    return_value=[
      {
        "name": "read-graph-cypher",
        "description": "run cypher",
        "inputSchema": {"type": "object"},
      }
    ]
  )
  tools.call_tool = AsyncMock(side_effect=call_results)
  tools.stale_graph_notice = AsyncMock(return_value=None)
  return tools


def _ctx(ai: MagicMock, tools: MagicMock, query: str = "How many companies?"):
  return OperatorContext(
    graph_id="kg_test",
    user_id="u",
    query=query,
    mode=OperatorMode.STANDARD,
    history=[],
    ai=ai,
    tools=tools,
    progress=NoOpProgress(),
  )


def _tool_result_blocks(messages: list) -> list[dict]:
  """Flatten every toolResult payload across a message list."""
  return [
    block["toolResult"]
    for msg in messages
    if isinstance(msg.content, list)
    for block in msg.content
    if isinstance(block, dict) and "toolResult" in block
  ]


def _is_error(result: dict) -> bool:
  return result["status"] == "error"


def _result_text(result: dict) -> str:
  return result["content"][0]["text"]


async def test_happy_path_captures_rows_and_cypher():
  ai = MagicMock()
  ai.create_message = AsyncMock(
    side_effect=[
      _tool_use("t1", "read-graph-cypher", query="MATCH (e:Entity) RETURN count(e)"),
      _final("There are 42 companies."),
    ]
  )
  rows = [{"count": 42}]
  tools = _tools_mock(call_results=[rows])
  ctx = _ctx(ai, tools)

  result = await run_tool_loop(
    ctx,
    system="sys",
    tool_names=["read-graph-cypher"],
    max_iterations=5,
    max_tokens=1000,
  )

  assert result.text == "There are 42 companies."
  assert result.rows == rows
  assert result.cypher == "MATCH (e:Entity) RETURN count(e)"
  assert result.tools_called == ["read-graph-cypher"]
  assert result.iterations == 2
  assert result.hit_cap is False
  tools.get_tool_schemas.assert_awaited_once_with(["read-graph-cypher"])
  # Tools were handed to the model on the first turn.
  assert ai.create_message.call_args_list[0].kwargs["tools"]


async def test_cypher_on_a_stale_graph_hands_the_model_its_freshness():
  ai = MagicMock()
  ai.create_message = AsyncMock(
    side_effect=[
      _tool_use("t1", "read-graph-cypher", query="MATCH (e:Entity) RETURN count(e)"),
      _final("There are 42 companies, as of the last rebuild."),
    ]
  )
  rows = [{"count": 42}]
  tools = _tools_mock(call_results=[rows])
  notice = {"stale": True, "stale_since": "2026-10-01T09:00:00+00:00"}
  tools.stale_graph_notice = AsyncMock(return_value=notice)
  ctx = _ctx(ai, tools)

  result = await run_tool_loop(
    ctx,
    system="sys",
    tool_names=["read-graph-cypher"],
    max_iterations=5,
    max_tokens=1000,
  )

  # The captured rows stay rows; the model sees them beside the freshness.
  assert result.rows == rows
  blocks = _tool_result_blocks(ai.create_message.call_args_list[1].kwargs["messages"])
  seen = _result_text(blocks[0])
  assert '"graph_freshness"' in seen
  assert '"count": 42' in seen or '"count":42' in seen


async def test_capped_cypher_hands_the_model_its_truncation():
  """A capped result keeps its rows as rows and tells the model beside them.

  The rows are realistic in size: a capped read runs far past the tool
  result's character cap, so a notice written after the rows would be cut
  off before the model saw it.
  """
  from robosystems.middleware.mcp.client import QueryRows

  ai = MagicMock()
  ai.create_message = AsyncMock(
    side_effect=[
      _tool_use("t1", "read-graph-cypher", query="MATCH (e:Entity) RETURN e.name"),
      _final("At least a thousand companies."),
    ]
  )
  rows = QueryRows(
    [{"e.name": f"Company {i:04d}", "e.cik": f"{i:010d}"} for i in range(1000)]
  )
  rows.truncation = {
    "truncated": True,
    "row_cap": 1000,
    "row_count": 1000,
    "message": "m",
  }
  tools = _tools_mock(call_results=[rows])
  notice = {"stale": True, "stale_since": "2026-10-01T09:00:00+00:00"}
  tools.stale_graph_notice = AsyncMock(return_value=notice)
  ctx = _ctx(ai, tools)

  result = await run_tool_loop(
    ctx,
    system="sys",
    tool_names=["read-graph-cypher"],
    max_iterations=5,
    max_tokens=1000,
  )

  assert result.rows == list(rows)
  blocks = _tool_result_blocks(ai.create_message.call_args_list[1].kwargs["messages"])
  seen = _result_text(blocks[0])
  assert "[truncated;" in seen  # the rows did run past the cap
  assert '"truncation": {"truncated": true, "row_cap": 1000' in seen
  assert '"graph_freshness": {"stale": true' in seen
  assert seen.index('"truncation"') < seen.index('"rows"')


async def test_tool_error_is_fed_back_and_model_retries():
  """A raised tool error (cypher_tool raises ValueError on a bad query) is
  returned to the model as an is_error tool_result, and the model retries."""
  ai = MagicMock()
  ai.create_message = AsyncMock(
    side_effect=[
      _tool_use("t1", "read-graph-cypher", query="MATCH bad syntax"),
      _tool_use("t2", "read-graph-cypher", query="MATCH (e:Entity) RETURN e LIMIT 1"),
      _final("Fixed the query and found the answer."),
    ]
  )
  rows = [{"e": 1}]
  tools = _tools_mock(call_results=[ValueError("Invalid Cypher near 'bad'"), rows])
  ctx = _ctx(ai, tools)

  result = await run_tool_loop(
    ctx,
    system="sys",
    tool_names=["read-graph-cypher"],
    max_iterations=5,
    max_tokens=1000,
  )

  assert result.text == "Fixed the query and found the answer."
  assert result.rows == rows
  assert result.cypher == "MATCH (e:Entity) RETURN e LIMIT 1"
  assert result.tools_called == ["read-graph-cypher", "read-graph-cypher"]
  assert result.iterations == 3
  assert result.hit_cap is False

  # The SECOND model call must have seen the error as an is_error tool_result.
  second_call_messages = ai.create_message.call_args_list[1].kwargs["messages"]
  blocks = _tool_result_blocks(second_call_messages)
  assert any(_is_error(b) for b in blocks)
  assert any("Invalid Cypher" in _result_text(b) for b in blocks)


async def test_empty_followup_does_not_clobber_captured_rows():
  """A later zero-row read-graph-cypher must not wipe the rows from an earlier
  successful query (finding #2 — last-non-empty wins)."""
  ai = MagicMock()
  ai.create_message = AsyncMock(
    side_effect=[
      _tool_use("t1", "read-graph-cypher", query="MATCH (e:Entity) RETURN e LIMIT 5"),
      _tool_use(
        "t2", "read-graph-cypher", query="MATCH (e:Entity) WHERE e.name='nope' RETURN e"
      ),
      _final("Here are the entities."),
    ]
  )
  good_rows = [{"e": 1}, {"e": 2}, {"e": 3}]
  tools = _tools_mock(call_results=[good_rows, []])  # second query returns []
  ctx = _ctx(ai, tools)

  result = await run_tool_loop(
    ctx,
    system="s",
    tool_names=["read-graph-cypher"],
    max_iterations=5,
    max_tokens=100,
  )

  assert result.rows == good_rows  # not clobbered by the empty follow-up
  assert result.cypher == "MATCH (e:Entity) RETURN e LIMIT 5"


async def test_error_dict_result_is_flagged_and_not_captured_as_rows():
  """Registrar/domain tools report failure as {"error": ...} rather than
  raising — that path must also be fed back as is_error and not mistaken for
  a result set."""
  ai = MagicMock()
  ai.create_message = AsyncMock(
    side_effect=[
      _tool_use("t1", "read-graph-cypher", query="MATCH (n) RETURN n"),
      _final("done"),
    ]
  )
  tools = _tools_mock(call_results=[{"error": "boom", "message": "bad request"}])
  ctx = _ctx(ai, tools)

  result = await run_tool_loop(
    ctx,
    system="s",
    tool_names=["read-graph-cypher"],
    max_iterations=5,
    max_tokens=100,
  )

  assert result.rows is None  # error dict is not a result set
  blocks = _tool_result_blocks(ai.create_message.call_args_list[1].kwargs["messages"])
  assert any(_is_error(b) for b in blocks)


async def test_hits_iteration_cap_then_forces_a_final_answer():
  ai = MagicMock()
  # The model never stops asking for tools → the loop must cap it.
  ai.create_message = AsyncMock(
    side_effect=[
      _tool_use("t1", "read-graph-cypher", query="MATCH (n) RETURN n LIMIT 1"),
      _tool_use("t2", "read-graph-cypher", query="MATCH (n) RETURN n LIMIT 1"),
      _final("Best-effort answer from what I gathered."),
    ]
  )
  rows = [{"n": 1}]
  tools = _tools_mock(call_results=[rows, rows])
  ctx = _ctx(ai, tools)

  result = await run_tool_loop(
    ctx,
    system="s",
    tool_names=["read-graph-cypher"],
    max_iterations=2,
    max_tokens=100,
  )

  assert result.hit_cap is True
  # `iterations` counts model calls: 2 loop turns + the forced-final turn.
  assert result.iterations == 3
  assert result.error_retries == 0
  assert result.text == "Best-effort answer from what I gathered."
  assert ai.create_message.await_count == 3

  final_kwargs = ai.create_message.call_args_list[2].kwargs
  # The transcript carries tool blocks, so `tools` must stay defined
  # (Converse rejects the request otherwise); the nudge forbids further tool
  # use in words.
  assert final_kwargs["tools"]
  assert "tool_choice" not in final_kwargs
  # The answer-now nudge is appended to the trailing user turn (no second
  # consecutive user message).
  last_user = final_kwargs["messages"][-1]
  assert last_user.role == "user"
  assert any(
    isinstance(b, dict) and "step limit" in b.get("text", "") for b in last_user.content
  )


async def test_unadvertised_tool_is_refused_without_dispatch():
  """The advertised set is enforced at dispatch, not just at advertisement.

  get_tool_schemas filters what the model is SHOWN, but the model can emit
  any name it likes — and call_tool dispatches whatever the underlying
  manager exposes, including write tools when the surface was built
  write-capable. A name outside the advertised set must be refused before
  call_tool, not after.
  """
  ai = MagicMock()
  ai.create_message = AsyncMock(
    side_effect=[
      _tool_use("t1", "delete-journal-entry", entry_id="je_1"),
      _final("That tool isn't available."),
    ]
  )
  tools = _tools_mock(call_results=[])
  ctx = _ctx(ai, tools)

  result = await run_tool_loop(
    ctx,
    system="sys",
    tool_names=["read-graph-cypher"],
    max_iterations=5,
    max_tokens=1000,
  )

  tools.call_tool.assert_not_awaited()
  assert result.text == "That tool isn't available."

  # The refusal is fed back to the model as an is_error tool_result so the
  # transcript stays valid and the model can continue.
  second_turn_messages = ai.create_message.call_args_list[1].kwargs["messages"]
  blocks = _tool_result_blocks(second_turn_messages)
  assert len(blocks) == 1
  assert _is_error(blocks[0])
  assert "not available" in _result_text(blocks[0])


async def test_all_error_turn_is_not_charged_against_the_tool_budget():
  """A turn whose tool calls all fail costs the model a correction, not a
  step: with a budget of TWO turns, error → fixed query → answer must complete
  normally. Charging the error would spend both turns before the answer and
  force the nudge (hit_cap) instead."""
  ai = MagicMock()
  ai.create_message = AsyncMock(
    side_effect=[
      _tool_use("t1", "read-graph-cypher", query="MATCH bad syntax"),
      _tool_use("t2", "read-graph-cypher", query="MATCH (e:Entity) RETURN e LIMIT 1"),
      _final("Fixed and answered."),
    ]
  )
  rows = [{"e": 1}]
  tools = _tools_mock(call_results=[ValueError("Invalid Cypher near 'bad'"), rows])
  ctx = _ctx(ai, tools)

  result = await run_tool_loop(
    ctx,
    system="s",
    tool_names=["read-graph-cypher"],
    max_iterations=2,
    max_tokens=100,
  )

  assert result.hit_cap is False
  assert result.text == "Fixed and answered."
  assert result.rows == rows
  assert result.error_retries == 1
  assert result.iterations == 3


async def test_error_retry_budget_is_bounded():
  """Uncharged retries are capped by max_error_retries; past that an
  all-error turn is charged like any other, so a model that never fixes its
  query still hits the cap and gets nudged."""
  ai = MagicMock()
  ai.create_message = AsyncMock(
    side_effect=[
      _tool_use("t1", "read-graph-cypher", query="MATCH bad"),
      _tool_use("t2", "read-graph-cypher", query="MATCH still bad"),
      _final("I couldn't get a working query."),
    ]
  )
  tools = _tools_mock(call_results=[ValueError("bad"), ValueError("still bad")])
  ctx = _ctx(ai, tools)

  result = await run_tool_loop(
    ctx,
    system="s",
    tool_names=["read-graph-cypher"],
    max_iterations=1,
    max_tokens=100,
    max_error_retries=1,
  )

  # 1 free retry + 1 charged turn + the nudge = 3 model calls.
  assert ai.create_message.await_count == 3
  assert result.hit_cap is True
  assert result.error_retries == 1
  assert result.rows is None


async def test_mixed_turn_with_one_success_is_charged():
  """A turn is only free when EVERY tool call in it failed — one success
  means the model got usable information and the turn counts."""
  ai = MagicMock()
  mixed = AIResponse(
    content="",
    model="m",
    input_tokens=10,
    output_tokens=5,
    stop_reason="tool_use",
    content_blocks=[
      _tool_use_block("t1", "read-graph-cypher", query="bad"),
      _tool_use_block("t2", "read-graph-cypher", query="ok"),
    ],
  )
  ai.create_message = AsyncMock(side_effect=[mixed, _final("answer")])
  tools = _tools_mock(call_results=[ValueError("bad"), [{"n": 1}]])
  ctx = _ctx(ai, tools)

  result = await run_tool_loop(
    ctx,
    system="s",
    tool_names=["read-graph-cypher"],
    max_iterations=1,
    max_tokens=100,
  )

  # Charged: the single budgeted turn is spent, so the next call is the
  # answer-now nudge. Had the turn been free, the loop would have made a
  # normal second call and finished without hit_cap.
  assert result.error_retries == 0
  assert result.hit_cap is True
  assert result.text == "answer"
  assert ai.create_message.await_count == 2


async def test_credit_ceiling_stops_the_loop_between_calls():
  """Once accumulated spend reaches max_credits, no further tool turn starts;
  the model is nudged to answer from what it has, with the credit-limit
  wording rather than the step-limit one."""
  ai = MagicMock()
  ai.total_credits = 50.0
  ai.create_message = AsyncMock(
    side_effect=[
      _tool_use("t1", "read-graph-cypher", query="MATCH (n) RETURN n LIMIT 1"),
      _final("best effort within budget"),
    ]
  )
  tools = _tools_mock(call_results=[[{"n": 1}]])
  ctx = _ctx(ai, tools)

  result = await run_tool_loop(
    ctx,
    system="s",
    tool_names=["read-graph-cypher"],
    max_iterations=5,
    max_tokens=100,
    max_credits=10.0,
  )

  assert result.hit_credit_ceiling is True
  assert result.hit_cap is False
  assert result.text == "best effort within budget"
  assert ai.create_message.await_count == 2  # first turn + the nudge only
  final_kwargs = ai.create_message.call_args_list[1].kwargs
  last_user = final_kwargs["messages"][-1]
  assert any(
    isinstance(b, dict) and "credit limit" in b.get("text", "")
    for b in last_user.content
  )


async def test_first_model_call_runs_even_over_the_ceiling():
  """The first call's cost is unknowable up front (the pre-flight gates the
  run); the ceiling is checked between calls, so a model that answers on its
  first turn is unaffected by a tiny ceiling."""
  ai = MagicMock()
  ai.total_credits = 999.0
  ai.create_message = AsyncMock(side_effect=[_final("direct answer")])
  tools = _tools_mock(call_results=[])
  ctx = _ctx(ai, tools)

  result = await run_tool_loop(
    ctx,
    system="s",
    tool_names=["read-graph-cypher"],
    max_iterations=5,
    max_tokens=100,
    max_credits=1.0,
  )

  assert result.text == "direct answer"
  assert result.hit_credit_ceiling is False
  assert ai.create_message.await_count == 1


async def test_every_model_call_requests_conversation_caching():
  """The transcript grows monotonically, so every call — loop turns and the
  nudge alike — marks the trailing turn for caching; the next call reads the
  entry the previous one wrote."""
  ai = MagicMock()
  ai.create_message = AsyncMock(
    side_effect=[
      _tool_use("t1", "read-graph-cypher", query="MATCH (n) RETURN n LIMIT 1"),
      _final("nudged answer"),
    ]
  )
  tools = _tools_mock(call_results=[[{"n": 1}]])
  ctx = _ctx(ai, tools)

  await run_tool_loop(
    ctx,
    system="s",
    tool_names=["read-graph-cypher"],
    max_iterations=1,
    max_tokens=100,
  )

  assert ai.create_message.await_count == 2  # one loop turn + the nudge
  assert all(
    c.kwargs["cache_conversation"] is True for c in ai.create_message.call_args_list
  )


def _two_tools_mock(call_results: list) -> MagicMock:
  tools = MagicMock()
  tools.get_tool_schemas = AsyncMock(
    return_value=[
      {"name": "get-graph-schema", "description": "schema", "inputSchema": {}},
      {"name": "read-graph-cypher", "description": "cypher", "inputSchema": {}},
    ]
  )
  tools.call_tool = AsyncMock(side_effect=call_results)
  tools.stale_graph_notice = AsyncMock(return_value=None)
  return tools


async def test_orientation_tool_results_escape_the_default_cap():
  """A 20k-char schema is fed back whole (a truncated schema hides the
  relationships the model needs), while a 20k-char query result is still
  capped at the default — the console paginates rows, the model doesn't
  need them all."""
  ai = MagicMock()
  ai.create_message = AsyncMock(
    side_effect=[
      _tool_use("t1", "get-graph-schema"),
      _tool_use("t2", "read-graph-cypher", query="MATCH (n) RETURN n LIMIT 500"),
      _final("done"),
    ]
  )
  big_schema = [{"label": f"Node{i}", "properties": ["x" * 40] * 4} for i in range(100)]
  big_rows = [{"n": "y" * 100} for _ in range(200)]
  tools = _two_tools_mock(call_results=[big_schema, big_rows])
  ctx = _ctx(ai, tools)

  await run_tool_loop(
    ctx,
    system="s",
    tool_names=["get-graph-schema", "read-graph-cypher"],
    max_iterations=5,
    max_tokens=100,
  )

  schema_block = _tool_result_blocks(
    ai.create_message.call_args_list[1].kwargs["messages"]
  )[0]
  assert "truncated" not in _result_text(schema_block)
  assert len(_result_text(schema_block)) > 12000

  rows_blocks = _tool_result_blocks(
    ai.create_message.call_args_list[2].kwargs["messages"]
  )
  assert "truncated" in _result_text(rows_blocks[-1])


async def test_cancel_between_calls_stops_the_loop_without_a_wrap_up_call():
  """A cancel lands on the operation store; the loop must consult it before
  every call. Once seen, no further model call is made — not even the nudge.
  On the worker this used to run to completion behind a 'cancelled' status."""
  ai = MagicMock()
  ai.total_credits = 0.0
  ai.create_message = AsyncMock(
    side_effect=[
      _tool_use("t1", "read-graph-cypher", query="MATCH (n) RETURN n LIMIT 1"),
      _final("should never be composed"),
    ]
  )
  tools = _tools_mock(call_results=[[{"n": 1}]])
  ctx = _ctx(ai, tools)
  ctx.progress = MagicMock()
  ctx.progress.report = AsyncMock()
  ctx.progress.is_cancelled = AsyncMock(side_effect=[False, True])

  result = await run_tool_loop(
    ctx,
    system="s",
    tool_names=["read-graph-cypher"],
    max_iterations=5,
    max_tokens=100,
  )

  assert result.cancelled is True
  assert result.hit_cap is False
  assert result.hit_credit_ceiling is False
  assert ai.create_message.await_count == 1
  assert result.iterations == 1
  assert result.tools_called == ["read-graph-cypher"]
  assert result.rows == [{"n": 1}]


async def test_a_run_cancelled_while_queued_spends_nothing():
  ai = MagicMock()
  ai.total_credits = 0.0
  ai.create_message = AsyncMock(side_effect=[_final("never")])
  tools = _tools_mock(call_results=[])
  ctx = _ctx(ai, tools)
  ctx.progress = MagicMock()
  ctx.progress.report = AsyncMock()
  ctx.progress.is_cancelled = AsyncMock(return_value=True)

  result = await run_tool_loop(
    ctx, system="s", tool_names=["read-graph-cypher"], max_iterations=5, max_tokens=100
  )

  assert result.cancelled is True
  assert result.iterations == 0
  ai.create_message.assert_not_awaited()


async def test_cancel_at_the_cap_skips_the_wrap_up_call():
  """The post-loop nudge is the loop's only other model call; a cancel that
  lands as the cap is hit must stop it too."""
  ai = MagicMock()
  ai.total_credits = 0.0
  ai.create_message = AsyncMock(
    side_effect=[
      _tool_use("t1", "read-graph-cypher", query="MATCH (n) RETURN n LIMIT 1"),
      _final("the nudge answer that must not be requested"),
    ]
  )
  tools = _tools_mock(call_results=[[{"n": 1}]])
  ctx = _ctx(ai, tools)
  ctx.progress = MagicMock()
  ctx.progress.report = AsyncMock()
  # Not cancelled at the top of the only iteration; cancelled by the time the
  # cap is reached and the wrap-up would run.
  ctx.progress.is_cancelled = AsyncMock(side_effect=[False, True])

  result = await run_tool_loop(
    ctx,
    system="s",
    tool_names=["read-graph-cypher"],
    max_iterations=1,
    max_tokens=100,
  )

  assert result.cancelled is True
  assert result.hit_cap is False
  assert ai.create_message.await_count == 1
  assert result.rows == [{"n": 1}]


async def test_user_message_override_replaces_the_opening_turn():
  """Per-request context (recalled memories) is prefixed onto the question in
  the transcript, never in the cached system prefix."""
  ai = MagicMock()
  ai.create_message = AsyncMock(return_value=_final("42"))
  ctx = _ctx(ai, _tools_mock([]))

  await run_tool_loop(
    ctx,
    system="sys",
    tool_names=["read-graph-cypher"],
    max_iterations=5,
    max_tokens=1000,
    user_message="REMEMBERED CONTEXT:\n- x\n\nQUESTION: How many companies?",
  )

  kwargs = ai.create_message.await_args.kwargs
  assert kwargs["system"] == "sys"
  opening = kwargs["messages"][-1]
  assert opening.role == "user"
  assert opening.content == "REMEMBERED CONTEXT:\n- x\n\nQUESTION: How many companies?"


async def test_opening_turn_defaults_to_the_question():
  ai = MagicMock()
  ai.create_message = AsyncMock(return_value=_final("42"))
  ctx = _ctx(ai, _tools_mock([]), query="How many companies?")

  await run_tool_loop(
    ctx,
    system="sys",
    tool_names=["read-graph-cypher"],
    max_iterations=5,
    max_tokens=1000,
  )
  assert (
    ai.create_message.await_args.kwargs["messages"][-1].content == "How many companies?"
  )


async def test_assistant_turn_is_replayed_verbatim_including_reasoning():
  """A reasoning model returns a reasoningContent block alongside its tool
  call; the replayed assistant turn must carry the model's blocks unchanged
  (the reasoning signature is checked on replay)."""
  reasoning = {"reasoningContent": {"reasoningText": {"text": "…", "signature": "s"}}}
  turn = AIResponse(
    content="",
    model="m",
    input_tokens=10,
    output_tokens=5,
    stop_reason="tool_use",
    content_blocks=[reasoning, _tool_use_block("t1", "read-graph-cypher", query="q")],
  )
  ai = MagicMock()
  ai.create_message = AsyncMock(side_effect=[turn, _final("done")])
  tools = _tools_mock(call_results=[[{"n": 1}]])
  ctx = _ctx(ai, tools)

  await run_tool_loop(
    ctx, system="s", tool_names=["read-graph-cypher"], max_iterations=5, max_tokens=100
  )

  second_call_messages = ai.create_message.call_args_list[1].kwargs["messages"]
  assistant_turns = [m for m in second_call_messages if m.role == "assistant"]
  assert assistant_turns[-1].content == turn.content_blocks
  # And the tool result answers the toolUse id, with success status.
  results = _tool_result_blocks(second_call_messages)
  assert results == [
    {"toolUseId": "t1", "content": [{"text": '[{"n": 1}]'}], "status": "success"}
  ]


async def test_wrap_up_tool_call_is_terminal_and_never_dispatched():
  """Converse cannot forbid tool use on the wrap-up turn, so a model that
  asks for another tool anyway gets no dispatch: the loop answers from what
  it has (the fallback text when the turn carried no text)."""
  ai = MagicMock()
  ai.create_message = AsyncMock(
    side_effect=[
      _tool_use("t1", "read-graph-cypher", query="MATCH (n) RETURN n LIMIT 1"),
      _tool_use("t2", "read-graph-cypher", query="MATCH (n) RETURN n LIMIT 2"),
    ]
  )
  tools = _tools_mock(call_results=[[{"n": 1}]])
  ctx = _ctx(ai, tools)

  result = await run_tool_loop(
    ctx, system="s", tool_names=["read-graph-cypher"], max_iterations=1, max_tokens=100
  )

  assert result.hit_cap is True
  assert tools.call_tool.await_count == 1  # the wrap-up's request was not run
  assert result.tools_called == ["read-graph-cypher"]
  assert result.rows == [{"n": 1}]
  assert "couldn't compose a final answer" in result.text


async def test_effort_reaches_every_call_including_the_wrap_up():
  ai = MagicMock()
  ai.create_message = AsyncMock(
    side_effect=[
      _tool_use("t1", "read-graph-cypher", query="MATCH (n) RETURN n LIMIT 1"),
      _final("answer"),
    ]
  )
  tools = _tools_mock(call_results=[[{"n": 1}]])

  await run_tool_loop(
    _ctx(ai, tools),
    system="s",
    tool_names=["read-graph-cypher"],
    max_iterations=1,
    max_tokens=100,
    effort="high",
  )

  assert ai.create_message.await_count == 2
  assert [c.kwargs["effort"] for c in ai.create_message.call_args_list] == [
    "high",
    "high",
  ]


async def test_a_write_from_an_unbilled_turn_is_not_dispatched():
  """A turn the graph could not pay for must not write."""
  ai = MagicMock()
  ai.last_call_unbilled = True
  ai.total_credits = 0.0
  ai.create_message = AsyncMock(
    side_effect=[
      _tool_use("t1", "create-agent", agent_type="vendor"),
      _final("stopped"),
    ]
  )
  tools = MagicMock()
  tools.get_tool_schemas = AsyncMock(
    return_value=[{"name": "create-agent", "description": "", "inputSchema": {}}]
  )
  tools.call_tool = AsyncMock(return_value={"id": "agt_1"})

  result = await run_tool_loop(
    _ctx(ai, tools),
    system="s",
    tool_names=["create-agent"],
    max_iterations=3,
    max_tokens=100,
    write_tools=frozenset({"create-agent"}),
  )

  tools.call_tool.assert_not_awaited()
  assert result.writes == []
