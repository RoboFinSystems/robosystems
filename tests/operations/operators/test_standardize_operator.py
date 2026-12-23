"""The standardization operator: the question, the answer read back, and a run
driven end to end over fakes."""

from datetime import date
from typing import Any

import pytest

from robosystems.operations.operators import get_operator_class
from robosystems.operations.operators.ai_client import AIResponse
from robosystems.operations.operators.base import OperatorMode
from robosystems.operations.operators.implementations.standardize import (
  operator as module,
)
from robosystems.operations.operators.implementations.standardize.asking import (
  ANSWER_TOOL,
  answer_tool,
  build_user,
  read_picks,
)
from robosystems.operations.operators.implementations.standardize.framework import (
  Framework,
)
from robosystems.operations.operators.implementations.standardize.operator import (
  StandardizeOperator,
  StandardizeRunError,
  _request,
)
from robosystems.operations.operators.operator_context import OperatorContext
from robosystems.operations.standardization import ReportLine, Target, TargetLine
from robosystems.operations.standardization.agreement import Pick

pytestmark = pytest.mark.unit


def row(name: str, parent: str | None = None, weight: float = 1.0, subtotal=False):
  return ReportLine(
    name=name,
    label=name.split(":")[-1],
    statement="income",
    value=1_000_000.0,
    statement_name="Statements of Income",
    calc_parent=parent,
    calc_weight=weight,
    is_subtotal=subtotal,
  )


ROWS = [
  row("co:Sales", "co:Operating"),
  row("co:Selling", "co:Operating", -1.0),
  row("co:Operating", subtotal=True),
]
FRAMEWORK = Framework(
  taxonomy_id="tax_1",
  target=Target(
    name="Example framework",
    version="1",
    lines=(
      TargetLine("tgt:Revenue", "Revenue", "income", "Sales to customers."),
      TargetLine("tgt:Costs", "Costs", "income", "Operating costs."),
    ),
    totals={"income": ("Operating income",)},
  ),
  lines={"tgt:Revenue": "income", "tgt:Costs": "income"},
  totals={"income": {"tgt:OperatingIncome": "Operating income"}},
  computed={
    "income": {"tgt:OperatingIncome": [("tgt:Revenue", 1.0), ("tgt:Costs", -1.0)]}
  },
)
RIGHT = [
  {"n": 0, "kind": "line", "pick": "revenue"},
  {"n": 1, "kind": "line", "pick": "costs"},
  {"n": 2, "kind": "total", "pick": "operating_income"},
]


class TestAsking:
  def test_the_question_shows_the_lines_and_the_framework(self):
    text = build_user(
      "Example Co",
      "Statements of Income",
      ROWS,
      {"tgt:Revenue": ("Revenue", "Sales to customers.")},
      {"tgt:OperatingIncome": "Operating income"},
      rules="Leases are debt.",
      memories=["A first pass."],
    )
    assert '"revenue": "Revenue. Sales to customers."' in text
    assert '"adds_into": "minus Operating"' in text
    assert "Leases are debt." in text and "A first pass." in text

  def test_the_tool_offers_only_the_frameworks_own_names(self):
    schema = answer_tool(3, ["revenue"], ["operating_income"])["inputSchema"]
    entry = schema["properties"]["lines"]["items"]["properties"]
    assert entry["pick"]["enum"] == ["revenue", "operating_income", ""]
    assert schema["properties"]["lines"]["minItems"] == 3

  def test_an_answer_is_read_by_line(self):
    picks = read_picks(
      {"lines": RIGHT},
      ROWS,
      {"revenue": "tgt:Revenue", "costs": "tgt:Costs"},
      {"operating_income": "tgt:OperatingIncome"},
    )
    assert picks == {
      "co:Sales": Pick("line", "tgt:Revenue"),
      "co:Selling": Pick("line", "tgt:Costs"),
      "co:Operating": Pick("total", "tgt:OperatingIncome"),
    }

  def test_what_cannot_be_read_is_dropped_never_placed(self):
    picks = read_picks(
      {
        "lines": [
          {"n": 0, "kind": "line", "pick": "not_a_line"},
          {"n": 1, "kind": "total", "pick": "revenue"},
          {"n": 9, "kind": "none", "pick": ""},
          {"n": True, "kind": "none", "pick": ""},
          {"n": 2, "kind": "none", "pick": ""},
          {"n": 2, "kind": "line", "pick": "revenue"},
          "noise",
        ]
      },
      ROWS,
      {"revenue": "tgt:Revenue"},
      {},
    )
    assert picks == {"co:Operating": Pick("none")}
    assert read_picks({"lines": "x"}, ROWS, {}, {}) == {}


class TestRequest:
  def test_it_needs_a_report_and_a_framework(self):
    with pytest.raises(StandardizeRunError, match="report_id"):
      _request({"report_id": "rpt_1"})

  @pytest.mark.parametrize("runs", [0, 6, True, "3"])
  def test_runs_is_bounded(self, runs):
    with pytest.raises(StandardizeRunError, match="runs"):
      _request({"report_id": "r", "target_taxonomy_id": "t", "runs": runs})

  def test_a_period_is_a_date(self):
    with pytest.raises(StandardizeRunError, match="period_end"):
      _request({"report_id": "r", "target_taxonomy_id": "t", "period_end": "soon"})

  def test_defaults(self):
    request = _request({"report_id": "r", "target_taxonomy_id": "t"})
    assert request.runs == 3 and request.store is True and request.model is None


class FakeAI:
  def __init__(self, answers: list[Any]) -> None:
    self.answers = list(answers)
    self.calls: list[dict[str, Any]] = []
    self.total_credits = 0.0

  async def create_message(self, **kwargs: Any) -> AIResponse:
    self.calls.append(kwargs)
    self.total_credits += 1.0
    answer = self.answers.pop(0)
    blocks = (
      []
      if answer is None
      else [{"toolUse": {"toolUseId": "t", "name": ANSWER_TOOL, "input": answer}}]
    )
    return AIResponse(
      content="",
      model="m",
      input_tokens=1,
      output_tokens=1,
      stop_reason="tool_use",
      content_blocks=blocks,
    )


class FakeTools:
  graph_id = "kg1"

  def __init__(self, failing: bool = False) -> None:
    self.calls: list[tuple[str, dict[str, Any]]] = []
    self.failing = failing

  async def call_tool(self, name: str, arguments: dict[str, Any], return_raw=False):
    self.calls.append((name, arguments))
    if name == "set-report-mapping":
      return {"result": {"mapping_id": "map_1", "version": 1}}
    if name == "standardize-report":
      checks = [{"check": "tie-back", "detail": "x vs y", "ok": not self.failing}]
      stored = None if arguments.get("dry_run") else "rpt_std"
      return {
        "checks": checks,
        "checks_held": 0 if self.failing else 1,
        "left": [],
        "problems": [],
        "report_id": stored,
      }
    return {}


class FakeProgress:
  def __init__(self, cancel_after: int | None = None) -> None:
    self.cancel_after = cancel_after
    self.asked = 0

  async def report(self, message: str, percent=None, details=None) -> None:
    return None

  async def is_cancelled(self) -> bool:
    self.asked += 1
    return self.cancel_after is not None and self.asked > self.cancel_after


@pytest.fixture
def stage(monkeypatch):
  monkeypatch.setattr(
    module,
    "_load",
    lambda graph_id, request: module._Loaded(
      "Example Co", "ent_1", date(2024, 12, 31), FRAMEWORK
    ),
  )
  monkeypatch.setattr(module, "face_lines", lambda *a, **k: list(ROWS))
  monkeypatch.setattr(module, "_period_start", lambda model, end: date(2024, 1, 1))

  async def model(graph_id: str, report_id: str, coordinates=None):
    return object(), False

  import robosystems.operations.roboledger.views.information_blocks as views

  monkeypatch.setattr(views, "load_report_model", model)


def context(ai, tools, progress=None, **extra) -> OperatorContext:
  return OperatorContext(
    graph_id="kg1",
    user_id="u1",
    query="standardize",
    mode=OperatorMode.EXTENDED,
    extra={"report_id": "rpt_1", "target_taxonomy_id": "tax_1", **extra},
    ai=ai,
    tools=tools,
    progress=progress or FakeProgress(),
  )


class TestRun:
  def test_it_is_registered_for_investor_graphs_and_never_auto_chosen(self):
    cls = get_operator_class("standardize")
    assert cls is StandardizeOperator
    assert cls.spec.graph_scope.schema_extension == "roboinvestor"
    assert cls.spec.read_only is False
    assert cls().can_handle("standardize this report") == 0.0

  def test_it_runs_on_the_quality_profile_unless_a_model_is_named(self):
    from robosystems.config.operators import ModelProfile, OperatorConfig

    assert (
      OperatorConfig.OPERATOR_MODEL_OVERRIDES["standardize"] is ModelProfile.QUALITY
    )
    assert OperatorConfig.resolve_model(
      None, "standardize"
    ) == OperatorConfig.resolve_model(ModelProfile.QUALITY)

  async def test_agreed_runs_store_a_draft_and_the_standardized_report(self, stage):
    ai, tools = FakeAI([{"lines": RIGHT}] * 3), FakeTools()
    result = await StandardizeOperator().run(context(ai, tools))
    assert [name for name, _ in tools.calls] == [
      "set-report-mapping",
      "standardize-report",
      "standardize-report",
    ]
    body = tools.calls[0][1]
    assert body["suggested_by"] == "standardize-operator"
    assert body["rules"] == [
      {"target": "tgt:Revenue", "terms": [{"element": "co:Sales", "weight": 1.0}]},
      {"target": "tgt:Costs", "terms": [{"element": "co:Selling", "weight": 1.0}]},
    ]
    assert body["ties"] == [
      {
        "target": "tgt:OperatingIncome",
        "reported": [{"element": "co:Operating", "weight": 1.0}],
      }
    ]
    assert tools.calls[1][1]["dry_run"] is True
    assert "dry_run" not in tools.calls[2][1]
    assert result.metadata["standardized_report_id"] == "rpt_std"
    assert result.metadata["outcome"] == "stored"
    assert result.metadata["model_calls"] == 3 and result.metadata["unsettled"] == []
    assert len(ai.calls) == 3 and len(ai.calls[0]["tools"]) == 1

  async def test_a_line_the_runs_split_on_is_left_and_noted(self, stage):
    other = [RIGHT[0], {"n": 1, "kind": "none", "pick": ""}, RIGHT[2]]
    ai = FakeAI([{"lines": RIGHT}, {"lines": other}, {"lines": RIGHT}])
    tools = FakeTools()
    result = await StandardizeOperator().run(context(ai, tools))
    assert [u["line"] for u in result.metadata["unsettled"]] == ["co:Selling"]
    costs = tools.calls[0][1]["rules"][1]
    assert costs["absent"] == "none" and "Unsettled" in costs["note"]
    assert tools.calls[-1][0] == "remember"

  async def test_an_unread_answer_settles_nothing(self, stage):
    ai, tools = FakeAI([{"lines": RIGHT}, None, {"lines": RIGHT}]), FakeTools()
    result = await StandardizeOperator().run(context(ai, tools))
    assert len(result.metadata["unsettled"]) == 2
    assert result.metadata["unanswered_calls"] == 1
    assert result.metadata["placed"] == 0

  async def test_a_failed_check_stores_the_draft_and_no_report(self, stage):
    ai, tools = FakeAI([{"lines": RIGHT}] * 3), FakeTools(failing=True)
    result = await StandardizeOperator().run(context(ai, tools))
    assert [name for name, _ in tools.calls] == [
      "set-report-mapping",
      "standardize-report",
      "remember",
    ]
    assert result.metadata["failing"] == ["tie-back: x vs y"]
    assert result.metadata["outcome"] == "draft_only"
    assert "standardized_report_id" not in result.metadata

  async def test_a_tool_that_raises_after_the_draft_still_names_the_draft(self, stage):
    class Raising(FakeTools):
      async def call_tool(self, name, arguments, return_raw=False):
        if name == "standardize-report":
          self.calls.append((name, arguments))
          raise RuntimeError("the worker lost its connection")
        return await super().call_tool(name, arguments, return_raw)

    ai, tools = FakeAI([{"lines": RIGHT}] * 3), Raising()
    result = await StandardizeOperator().run(context(ai, tools))
    assert result.metadata["mapping_id"] == "map_1"
    assert "lost its connection" in result.metadata["error"]
    assert "map_1" in result.content
    assert "standardized_report_id" not in result.metadata

  async def test_store_off_writes_nothing_and_returns_the_mapping(self, stage):
    ai, tools = FakeAI([{"lines": RIGHT}]), FakeTools()
    result = await StandardizeOperator().run(context(ai, tools, runs=1, store=False))
    assert tools.calls == []
    assert result.metadata["mapping"]["entity_id"] == "ent_1"
    assert result.metadata["outcome"] == "not_stored"

  async def test_a_cancel_stops_before_the_next_model_call(self, stage):
    ai, tools = FakeAI([{"lines": RIGHT}] * 3), FakeTools()
    result = await StandardizeOperator().run(
      context(ai, tools, FakeProgress(cancel_after=1))
    )
    assert len(ai.calls) == 1 and tools.calls == []
    assert result.metadata["stop_reason"] == "cancelled"
    assert result.metadata["outcome"] == "stopped" and result.metadata["cancelled"]

  async def test_the_credit_ceiling_stops_the_run(self, stage):
    ai, tools = FakeAI([{"lines": RIGHT}] * 3), FakeTools()
    result = await StandardizeOperator().run(context(ai, tools, max_credits=2))
    assert len(ai.calls) == 2 and tools.calls == []
    assert result.metadata["stop_reason"] == "credit ceiling reached"
    assert result.metadata["cancelled"] is False

  async def test_a_request_that_cannot_be_made_fails_the_run(self):
    with pytest.raises(ValueError, match="report_id"):
      await StandardizeOperator().run(
        OperatorContext(
          graph_id="kg1", user_id="u", query="", mode=OperatorMode.EXTENDED, extra={}
        )
      )
