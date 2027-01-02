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

  @pytest.mark.parametrize("from_notes", ["yes", 1, None])
  def test_from_notes_is_true_or_false(self, from_notes):
    with pytest.raises(StandardizeRunError, match="from_notes"):
      _request({"report_id": "r", "target_taxonomy_id": "t", "from_notes": from_notes})

  def test_notes_are_not_read_unless_asked(self):
    assert _request({"report_id": "r", "target_taxonomy_id": "t"}).from_notes is False
    asked = {"report_id": "r", "target_taxonomy_id": "t", "from_notes": True}
    assert _request(asked).from_notes is True

  @pytest.mark.parametrize("agreement", ["most", 2, None, ""])
  def test_agreement_is_all_or_majority(self, agreement):
    with pytest.raises(StandardizeRunError, match="agreement"):
      _request({"report_id": "r", "target_taxonomy_id": "t", "agreement": agreement})

  def test_agreement_is_every_run_unless_asked(self):
    assert _request({"report_id": "r", "target_taxonomy_id": "t"}).agreement == "all"
    asked = {"report_id": "r", "target_taxonomy_id": "t", "agreement": "majority"}
    assert _request(asked).agreement == "majority"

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

  def test_a_reviewed_mapping_is_replaced_only_when_the_request_says_true(self):
    asked = {"report_id": "r", "target_taxonomy_id": "t"}
    assert _request(asked).replace_reviewed is False
    assert _request({**asked, "replace_reviewed": True}).replace_reviewed is True
    for other in ("true", 1, None):
      with pytest.raises(StandardizeRunError, match="replace_reviewed"):
        _request({**asked, "replace_reviewed": other})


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

  async def test_a_call_that_could_not_be_billed_stops_the_run(self, stage):
    class UnbilledAI(FakeAI):
      last_call_unbilled = True

    ai, tools = UnbilledAI([{"lines": RIGHT}] * 3), FakeTools()
    result = await StandardizeOperator().run(context(ai, tools))
    assert len(ai.calls) == 1 and tools.calls == []
    assert result.metadata["outcome"] == "stopped"
    assert result.metadata["stop_reason"] == "a model call could not be billed"
    assert result.metadata["cancelled"] is False

  async def test_a_request_that_cannot_be_made_fails_the_run(self):
    with pytest.raises(ValueError, match="report_id"):
      await StandardizeOperator().run(
        OperatorContext(
          graph_id="kg1", user_id="u", query="", mode=OperatorMode.EXTENDED, extra={}
        )
      )


REVIEWED = {
  "mapping_id": "map_reviewed",
  "version": 4,
  "status": "reviewed",
  "reviewed_by": "usr_reviewer",
  "reviewed_at": "2026-03-02T09:30:00+00:00",
}
STANDARDIZED = {
  "report_id": "rpt_std_before",
  "period_end": "2024-12-31",
  "mapping_id": "map_0",
  "mapping_version": 2,
  "mapping_status": "reviewed",
}


def held_mapping(record: dict[str, Any], run_id=None, replaced=()):
  """A mapping as a run finds it held: its record, and the operator run that
  stored it with what that store replaced."""
  from robosystems.models.api.extensions.investor import ReportMappingRef
  from robosystems.operations.roboinvestor.commands.standardize import HeldMapping

  return HeldMapping(
    ref=ReportMappingRef.model_validate(record),
    run_id=run_id,
    replaced=tuple(ReportMappingRef.model_validate(r) for r in replaced),
  )


def standardized_report(record: dict[str, Any]):
  from robosystems.models.api.extensions.investor import ReplacedStandardizedReport

  return ReplacedStandardizedReport.model_validate(record)


class TestWhatARunMayReplace:
  @staticmethod
  def holds(monkeypatch, *held, standardized=()):
    """The company as a run finds it: its mapping, and the standardized
    report it has for the period."""
    monkeypatch.setattr(
      module,
      "_load",
      lambda graph_id, request: module._Loaded(
        "Example Co", "ent_1", date(2024, 12, 31), FRAMEWORK, held, standardized
      ),
    )

  @pytest.fixture
  def reviewed(self, stage, monkeypatch):
    """The company's mapping into the framework has been reviewed."""
    self.holds(monkeypatch, held_mapping(REVIEWED))

  async def test_a_reviewed_mapping_is_used_as_it_stands_with_no_model_call(
    self, reviewed
  ):
    ai, tools = FakeAI([{"lines": RIGHT}] * 3), FakeTools()
    result = await StandardizeOperator().run(context(ai, tools))
    assert ai.calls == []
    assert [name for name, _ in tools.calls] == ["standardize-report"] * 2
    assert [c[1].get("dry_run", False) for c in tools.calls] == [True, False]
    for _, arguments in tools.calls:
      assert arguments["mapping_id"] == "map_reviewed"
      assert arguments["replace_reviewed"] is False
    assert result.metadata["outcome"] == "stored"
    assert result.metadata["reviewed_mapping_used"] is True
    assert result.metadata["model_calls"] == 0
    assert result.metadata["mapping_version"] == 4
    assert "map_reviewed" in result.content and "usr_reviewer" in result.content

  async def test_a_run_that_stores_nothing_is_made_whatever_the_company_has(
    self, reviewed
  ):
    ai, tools = FakeAI([{"lines": RIGHT}]), FakeTools()
    result = await StandardizeOperator().run(context(ai, tools, runs=1, store=False))
    assert result.metadata["outcome"] == "not_stored" and tools.calls == []

  async def test_the_store_is_told_to_keep_a_reviewed_mapping_the_run_never_saw(
    self, stage
  ):
    ai, tools = FakeAI([{"lines": RIGHT}] * 3), FakeTools()
    asked = context(ai, tools, replace_reviewed=True)
    result = await StandardizeOperator().run(asked)
    assert tools.calls[0][1]["replace_reviewed"] is False
    assert result.metadata["replaced_mappings"] == []

  async def test_a_report_made_through_a_reviewed_mapping_refuses_the_run_too(
    self, stage, monkeypatch
  ):
    self.holds(
      monkeypatch,
      held_mapping({**REVIEWED, "status": "draft"}),
      standardized=(standardized_report(STANDARDIZED),),
    )
    ai, tools = FakeAI([{"lines": RIGHT}] * 3), FakeTools()
    with pytest.raises(ValueError) as refusal:
      await StandardizeOperator().run(context(ai, tools))
    said = str(refusal.value)
    assert "rpt_std_before (made through mapping map_0, version 2, reviewed)" in said
    assert ai.calls == [] and tools.calls == []
    asked = context(ai, tools, replace_reviewed=True)
    result = await StandardizeOperator().run(asked)
    assert result.metadata["outcome"] == "stored"
    assert [c[1]["replace_reviewed"] for c in tools.calls] == [False, True, True]

  async def test_a_reviewed_report_the_store_finds_is_kept_and_named(
    self, stage, monkeypatch
  ):
    class Refusing(FakeTools):
      async def call_tool(self, name, arguments, return_raw=False):
        if name == "standardize-report":
          self.calls.append((name, arguments))
          return {"error": module.REVIEWED_REPORT_KEPT, "message": "It was kept."}
        return await super().call_tool(name, arguments, return_raw)

    kept = standardized_report(STANDARDIZED)
    monkeypatch.setattr(module, "_held_standardized", lambda graph, loaded: (kept,))
    ai, tools = FakeAI([{"lines": RIGHT}] * 3), Refusing()
    result = await StandardizeOperator().run(context(ai, tools))
    assert result.metadata["outcome"] == "draft_only"
    assert result.metadata["not_stored_reason"] == "reviewed_report_kept"
    assert result.metadata["kept_standardized_report"] == STANDARDIZED
    assert result.metadata["mapping_id"] == "map_1"
    assert "rpt_std_before" in result.content and "map_1" in result.content
    assert "standardized_report_id" not in result.metadata

  async def test_a_later_attempt_finishes_with_the_draft_its_run_stored(
    self, stage, monkeypatch
  ):
    own = held_mapping(
      {**REVIEWED, "mapping_id": "map_own", "version": 5, "status": "draft"},
      run_id="op_1",
      replaced=(REVIEWED,),
    )
    self.holds(monkeypatch, own)
    ai, tools = FakeAI([]), FakeTools()
    retried = context(ai, tools, replace_reviewed=True)
    retried.operation_id = "op_1"
    result = await StandardizeOperator().run(retried)
    assert ai.calls == []
    assert [(n, a["mapping_id"]) for n, a in tools.calls] == [
      ("standardize-report", "map_own"),
      ("standardize-report", "map_own"),
    ]
    assert result.metadata["outcome"] == "stored" and result.metadata["resumed"]
    assert result.metadata["mapping_id"] == "map_own"
    assert [m["mapping_id"] for m in result.metadata["replaced_mappings"]] == [
      "map_reviewed"
    ]
    assert "map_reviewed (version 4, reviewed by usr_reviewer" in result.content
    assert retried.writes[0] == {
      "tool": "set-report-mapping",
      "mapping_id": "map_own",
      "replaced": result.metadata["replaced_mappings"],
    }

  @pytest.mark.parametrize("operation_id", ["op_2", None])
  async def test_a_draft_another_run_stored_is_never_taken_for_its_own(
    self, stage, monkeypatch, operation_id
  ):
    theirs = held_mapping(
      {**REVIEWED, "status": "draft"}, run_id="op_1", replaced=(REVIEWED,)
    )
    self.holds(monkeypatch, theirs)
    ai, tools = FakeAI([{"lines": RIGHT}] * 3), FakeTools()
    other = context(ai, tools)
    other.operation_id = operation_id
    result = await StandardizeOperator().run(other)
    assert len(ai.calls) == 3 and tools.calls[0][0] == "set-report-mapping"
    assert "resumed" not in result.metadata

  async def test_what_the_store_replaced_is_named_in_the_result(self, stage):
    class Replacing(FakeTools):
      async def call_tool(self, name, arguments, return_raw=False):
        answer = await super().call_tool(name, arguments, return_raw)
        if name == "set-report-mapping":
          draft = {**REVIEWED, "status": "draft", "reviewed_by": None}
          draft["standardized_report_ids"] = ["rpt_std_before", "rpt_std_2023"]
          answer["result"]["replaced"] = [{**draft, "reviewed_at": None}]
        if name == "standardize-report" and not arguments.get("dry_run"):
          answer["replaced"] = [STANDARDIZED]
          answer["warnings"] = ["An adjustment on tgt:Costs no longer moves anything"]
        return answer

    ai, tools = FakeAI([{"lines": RIGHT}] * 3), Replacing()
    ctx = context(ai, tools)
    result = await StandardizeOperator().run(ctx)
    assert result.metadata["replaced_mappings"][0]["mapping_id"] == "map_reviewed"
    assert result.metadata["replaced_standardized_reports"] == [STANDARDIZED]
    assert "map_reviewed (version 4, draft)" in result.content
    assert (
      "rpt_std_before (made through mapping map_0, version 2, reviewed)"
      in result.content
    )
    # The other years made through the replaced mapping, less the one this
    # run replaced itself.
    assert "still recording it: rpt_std_2023." in result.content
    assert result.metadata["warnings"] == [
      "An adjustment on tgt:Costs no longer moves anything"
    ]
    assert "no longer moves anything" in result.content
    # What each store replaced is on the landed write as soon as it returns.
    assert [(w["tool"], bool(w["replaced"])) for w in ctx.writes] == [
      ("set-report-mapping", True),
      ("standardize-report", True),
    ]

  def test_the_refusal_the_run_listens_for_is_the_one_the_tool_gives(self):
    from robosystems.middleware.mcp.tools.registrar import translate_error
    from robosystems.operations.roboinvestor.commands.standardize import (
      ReviewedMappingError,
      ReviewedReportError,
    )
    from robosystems.routers.extensions.roboinvestor import operations

    spec = next(
      s
      for s in operations._registrar.registered_specs
      if s.name == "set-report-mapping"
    )
    refusal = ReviewedMappingError(
      "Example Co", "Example framework", held_mapping(REVIEWED).ref
    )
    answer = translate_error(refusal, spec.error_map)
    assert answer["error"] == module.REVIEWED_MAPPING_KEPT
    assert "map_reviewed" in answer["message"]
    spec = next(
      s
      for s in operations._registrar.registered_specs
      if s.name == "standardize-report"
    )
    refusal = ReviewedReportError(
      "Example Co",
      "Example framework",
      standardized_report(STANDARDIZED),
    )
    answer = translate_error(refusal, spec.error_map)
    assert answer["error"] == module.REVIEWED_REPORT_KEPT
    assert "rpt_std_before" in answer["message"]


class TestAnchors:
  """A framework may name the elements a report states that each of its lines
  takes. Those are placed by code, and a model is asked about the rest."""

  @pytest.fixture
  def anchored(self, monkeypatch, stage):
    from dataclasses import replace

    framework = replace(
      FRAMEWORK,
      anchors={
        "income": {"co:Sales": "tgt:Revenue", "co:Operating": "tgt:OperatingIncome"}
      },
    )
    monkeypatch.setattr(
      module,
      "_load",
      lambda graph_id, request: module._Loaded(
        "Example Co", "ent_1", date(2024, 12, 31), framework
      ),
    )
    return framework

  async def test_an_anchored_line_is_placed_and_only_the_rest_is_asked(self, anchored):
    rest = {"lines": [{"n": 0, "kind": "line", "pick": "costs"}]}
    ai, tools = FakeAI([rest] * 3), FakeTools()
    result = await StandardizeOperator().run(context(ai, tools))
    body = tools.calls[0][1]
    assert body["rules"] == [
      {"target": "tgt:Revenue", "terms": [{"element": "co:Sales", "weight": 1.0}]},
      {"target": "tgt:Costs", "terms": [{"element": "co:Selling", "weight": 1.0}]},
    ]
    assert body["ties"][0]["target"] == "tgt:OperatingIncome"
    assert result.metadata["anchored"] == 2 and result.metadata["model_calls"] == 3
    asked = ai.calls[0]["messages"][0].content
    assert '"Selling"' in asked and '"Sales"' not in asked
    assert result.metadata["outcome"] == "stored"

  async def test_a_statement_anchored_whole_asks_no_model(self, monkeypatch, anchored):
    from dataclasses import replace

    whole = replace(
      anchored,
      anchors={"income": anchored.anchors["income"] | {"co:Selling": "tgt:Costs"}},
    )
    monkeypatch.setattr(
      module,
      "_load",
      lambda graph_id, request: module._Loaded(
        "Example Co", "ent_1", date(2024, 12, 31), whole
      ),
    )
    ai, tools = FakeAI([]), FakeTools()
    result = await StandardizeOperator().run(context(ai, tools))
    assert ai.calls == [] and result.metadata["model_calls"] == 0
    assert result.metadata["anchored"] == 3 and result.metadata["outcome"] == "stored"

  async def test_a_line_stated_by_member_is_still_asked(self, monkeypatch, anchored):
    from dataclasses import replace

    rows = [replace(ROWS[0], element="co:Sales"), *ROWS[1:]]
    monkeypatch.setattr(module, "face_lines", lambda *a, **k: list(rows))
    ai = FakeAI([{"lines": RIGHT[:2]}] * 3)
    result = await StandardizeOperator().run(context(ai, FakeTools()))
    assert result.metadata["anchored"] == 1
    assert '"Sales"' in ai.calls[0]["messages"][0].content

  def test_anchors_are_read_from_the_frameworks_metadata(self):
    from types import SimpleNamespace

    from robosystems.operations.operators.implementations.standardize.framework import (
      _anchors,
    )

    taxonomy = SimpleNamespace(
      name="Example",
      metadata_={
        "anchors": {
          "tgt:Revenue": ["us-gaap:Revenues", "us-gaap:SalesRevenueNet"],
          "tgt:OperatingIncome": ["us-gaap:OperatingIncomeLoss"],
          "tgt:NotThere": ["us-gaap:Goodwill"],
        }
      },
    )
    lines = {"tgt:Revenue": "income"}
    totals = {"income": {"tgt:OperatingIncome": "Operating income"}}
    assert _anchors(taxonomy, lines, totals) == {
      "income": {
        "us-gaap:Revenues": "tgt:Revenue",
        "us-gaap:SalesRevenueNet": "tgt:Revenue",
        "us-gaap:OperatingIncomeLoss": "tgt:OperatingIncome",
      }
    }

  def test_an_element_anchored_to_two_lines_is_refused(self):
    from types import SimpleNamespace

    from robosystems.operations.operators.implementations.standardize.framework import (
      _anchors,
    )
    from robosystems.operations.roboinvestor.commands.standardize import (
      StandardizeError,
    )

    taxonomy = SimpleNamespace(
      name="Example",
      metadata_={"anchors": {"tgt:A": ["us-gaap:X"], "tgt:B": ["us-gaap:X"]}},
    )
    with pytest.raises(StandardizeError, match="both"):
      _anchors(taxonomy, {"tgt:A": "income", "tgt:B": "income"}, {})


class TestAReportingStyle:
  """A framework that is a reporting style: code places the lines, a model is
  asked only about what code leaves, and the answers are kept as fixes."""

  @pytest.fixture
  def styled(self, monkeypatch, stage):
    from robosystems.operations.roboinvestor.commands.standardize import (
      FrameworkStyle,
    )
    from robosystems.operations.standardization.styles import load_style

    style = load_style("CorporateFiler")

    def own(row: str) -> str:
      return "fs:" + row.split(":")[1]

    balance = style.rows["balance"]
    framework = Framework(
      taxonomy_id="tax_style",
      target=Target(
        name="Corporate filer style",
        version=style.target.version,
        lines=tuple(
          TargetLine(own(line.id), line.label, "balance", line.definition)
          for line in style.target.lines_of("balance")
        ),
      ),
      lines={own(line.id): "balance" for line in style.target.lines_of("balance")},
      totals={"balance": {own(t): t for t in style.totals["balance"]}},
      style=FrameworkStyle(
        name="CorporateFiler",
        version=style.target.version,
        rows={"balance": {row: own(row) for row in balance}},
      ),
    )

    def line(name: str, value: float, parent: str | None, subtotal=False):
      return ReportLine(
        name=name,
        label=name.split(":")[-1],
        statement="balance",
        value=value,
        statement_name="Balance sheet",
        calc_parent=parent,
        is_subtotal=subtotal,
      )

    rows = [
      line(
        "us-gaap:CashAndCashEquivalentsAtCarryingValue", 250, "us-gaap:AssetsCurrent"
      ),
      line("co:DepositsWithSuppliers", 50, "us-gaap:AssetsCurrent"),
      line("us-gaap:InventoryNet", 200, "us-gaap:AssetsCurrent"),
      line("us-gaap:AssetsCurrent", 500, None, subtotal=True),
    ]
    monkeypatch.setattr(module, "face_lines", lambda *a, **k: list(rows))
    monkeypatch.setattr(
      module,
      "_load",
      lambda graph_id, request: module._Loaded(
        "Example Co", "ent_1", date(2024, 12, 31), framework
      ),
    )
    return framework

  async def test_only_the_line_code_leaves_is_asked_and_its_answer_is_a_fix(
    self, styled
  ):
    answer = {"lines": [{"n": 0, "kind": "line", "pick": "prepaid_expense_current"}]}
    ai, tools = FakeAI([answer] * 3), FakeTools()
    result = await StandardizeOperator().run(context(ai, tools))
    asked = ai.calls[0]["messages"][0].content
    assert '"DepositsWithSuppliers"' in asked and '"InventoryNet"' not in asked
    body = tools.calls[0][1]
    assert "rules" not in body and body["fixes"] == [
      {
        "statement": "balance",
        "line": "co:DepositsWithSuppliers",
        "move": "answered",
        "row": "fs:PrepaidExpenseCurrent",
      }
    ]
    assert result.metadata["placed_by_code"] == 2
    assert result.metadata["asked_lines"] == 1 and result.metadata["model_calls"] == 3
    assert result.metadata["outcome"] == "stored"

  async def test_runs_that_split_leave_the_line_where_code_put_it(self, styled):
    yes = {"lines": [{"n": 0, "kind": "line", "pick": "prepaid_expense_current"}]}
    no = {"lines": [{"n": 0, "kind": "none", "pick": ""}]}
    ai, tools = FakeAI([yes, no, yes]), FakeTools()
    result = await StandardizeOperator().run(context(ai, tools))
    assert tools.calls[0][1]["fixes"] == []
    assert [u["line"] for u in result.metadata["unsettled"]] == [
      "co:DepositsWithSuppliers"
    ]
    assert result.metadata["outcome"] == "stored"

  async def test_lines_with_no_name_the_style_knows_are_asked_what_they_are(
    self, monkeypatch, styled
  ):
    """A statement read from a page: the report's own subtotal is not one the
    style recognises, so nothing under it can be placed until it is named."""

    def line(name: str, value: float, parent: str | None, subtotal=False):
      return ReportLine(
        name=name,
        label=name.split(":")[-1],
        statement="balance",
        value=value,
        statement_name="Balance sheet",
        calc_parent=parent,
        is_subtotal=subtotal,
      )

    rows = [
      line("co:CashAtBank", 300, "co:TotalCurrentAssets"),
      line("co:Stock", 200, "co:TotalCurrentAssets"),
      line("co:TotalCurrentAssets", 500, None, subtotal=True),
    ]
    monkeypatch.setattr(module, "face_lines", lambda *a, **k: list(rows))
    said = {
      "lines": [
        {"n": 0, "kind": "line", "pick": "cash_and_cash_equivalents_at_carrying_value"},
        {"n": 1, "kind": "line", "pick": "inventory_net"},
        {"n": 2, "kind": "total", "pick": "assets_current"},
      ]
    }
    ai, tools = FakeAI([said] * 3), FakeTools()
    result = await StandardizeOperator().run(context(ai, tools))
    assert tools.calls[0][1]["fixes"] == [
      {
        "statement": "balance",
        "line": "co:CashAtBank",
        "move": "is",
        "row": "fs:CashAndCashEquivalentsAtCarryingValue",
      },
      {
        "statement": "balance",
        "line": "co:Stock",
        "move": "is",
        "row": "fs:InventoryNet",
      },
      {
        "statement": "balance",
        "line": "co:TotalCurrentAssets",
        "move": "is",
        "row": "fs:AssetsCurrent",
      },
    ]
    assert result.metadata["placed_by_code"] == 0
    assert result.metadata["asked_lines"] == 3 and result.metadata["model_calls"] == 3

  async def test_on_a_page_read_statement_an_unnamed_subtotal_is_asked_about(
    self, monkeypatch, styled
  ):
    """Its lines happen to carry names the style knows, so code places them,
    but nobody has said what the report's own subtotal is."""

    def line(name: str, value: float, parent: str | None, subtotal=False):
      return ReportLine(
        name=name,
        label=name.split(":")[-1],
        statement="balance",
        value=value,
        statement_name="Balance sheet",
        calc_parent=parent,
        is_subtotal=subtotal,
      )

    rows = [
      line("co:CashAndCashEquivalentsAtCarryingValue", 300, "co:TotalCurrentAssets"),
      line("co:InventoryNet", 200, "co:TotalCurrentAssets"),
      line("co:TotalCurrentAssets", 500, None, subtotal=True),
    ]
    monkeypatch.setattr(module, "face_lines", lambda *a, **k: list(rows))
    said = {"lines": [{"n": 0, "kind": "total", "pick": "assets_current"}]}
    ai, tools = FakeAI([said] * 3), FakeTools()
    result = await StandardizeOperator().run(context(ai, tools))
    asked = ai.calls[0]["messages"][0].content
    assert '"TotalCurrentAssets"' in asked and '"InventoryNet"' not in asked
    assert tools.calls[0][1]["fixes"] == [
      {
        "statement": "balance",
        "line": "co:TotalCurrentAssets",
        "move": "is",
        "row": "fs:AssetsCurrent",
      }
    ]
    assert result.metadata["placed_by_code"] == 2


class TestATotalDescribed:
  def test_a_total_says_what_it_adds_up(self):
    from robosystems.operations.operators.implementations.standardize.asking import (
      describe_total,
    )

    names = {"fw:Selling": "Selling", "fw:Research": "Research"}
    said = describe_total(
      "Operating expenses", [("fw:Selling", 1.0), ("fw:Research", 1.0)], names
    )
    assert said == "Operating expenses. The sum of: Selling; Research."
    assert describe_total(
      "Gross profit", [("fw:Revenue", 1.0), ("fw:Cost", -1.0)], {}
    ) == ("Gross profit. The sum of: Revenue; less Cost.")
    assert describe_total("Assets", [], {}) == "Assets"
    many = [(f"fw:L{n}", 1.0) for n in range(15)]
    assert describe_total("All", many, {}).endswith("; and 3 more.")

  async def test_the_model_is_shown_each_total_with_its_terms(self, stage):
    ai = FakeAI([{"lines": RIGHT}] * 3)
    await StandardizeOperator().run(context(ai, FakeTools()))
    asked = ai.calls[0]["messages"][0].content
    assert "Operating income. The sum of: Revenue; less Costs." in asked
