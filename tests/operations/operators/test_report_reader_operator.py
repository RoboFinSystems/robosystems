"""The report reader operator: its checks in code, and a run driven over fakes."""

from pathlib import Path
from typing import Any

import pytest

from robosystems.operations.document_service import (
  DocumentFileError,
  DocumentReadBusyError,
  DocumentReadLimitError,
)
from robosystems.operations.operators import get_operator_class
from robosystems.operations.operators.ai_client import (
  AIProviderError,
  AIResponse,
)
from robosystems.operations.operators.anthropic_api import to_messages_content
from robosystems.operations.operators.base import OperatorMode
from robosystems.operations.operators.implementations.report_reader import (
  operator as module,
)
from robosystems.operations.operators.implementations.report_reader.operator import (
  PAGES_TOOL,
  READING_TOOL,
  ReportReaderError,
  ReportReaderOperator,
  _request,
  scale_problems,
)
from robosystems.operations.operators.implementations.report_reader.pages import (
  openings,
  stated_scales,
)
from robosystems.operations.operators.operator_context import OperatorContext
from robosystems.operations.operators.tracked_ai import _recorded
from robosystems.operations.roboinvestor.reading import Built, Reading

pytestmark = pytest.mark.unit

READING: dict[str, Any] = {
  "company": "Example Foods plc",
  "prefix": "exf",
  "currency": "EUR",
  "scale": 1000000,
  "periods": [{"end": "2024-12-31", "start": "2024-01-01"}],
  "statements": [
    {
      "name": "Consolidated income statement",
      "block_type": "income_statement",
      "period": "duration",
      "pages": [
        {
          "page": 4,
          "lines": [
            {"element": "Sales", "label": "Sales", "values": [100], "parent": "Profit"},
            {"element": "Costs", "label": "Costs", "values": [-60], "parent": "Profit"},
            {"element": "Profit", "label": "Profit", "values": [40]},
          ],
        }
      ],
    }
  ],
}
TEXTS = [
  "Cover",
  "Contents",
  "Review",
  "Income statement, in millions of euros",
  "Notes",
]


def built(problems: list[str] | None = None, not_boxed: list[str] | None = None):
  return Built(
    holon="{}",
    facts=3,
    boxed=3 - len(not_boxed or []),
    calculations_checked=1,
    problems=problems or [],
    not_boxed=not_boxed or [],
  )


class TestChecksInCode:
  def test_a_scale_the_pages_do_not_name_is_a_problem(self):
    reading = Reading.model_validate(READING)
    assert scale_problems(reading, TEXTS, [4]) == []
    units = reading.model_copy(update={"scale": 1.0})
    assert "name 1,000,000" in scale_problems(units, TEXTS, [4])[0]

  def test_a_scale_that_is_no_power_of_a_thousand_is_a_problem(self):
    odd = Reading.model_validate(READING).model_copy(update={"scale": 100.0})
    assert "one of" in scale_problems(odd, TEXTS, [4])[0]

  def test_pages_that_name_no_scale_leave_it_to_the_reading(self):
    reading = Reading.model_validate(READING)
    assert scale_problems(reading, ["a", "b"], [1, 2]) == []
    assert stated_scales(["in thousands", "CHF million"], [1, 2, 9]) == {1e3, 1e6}

  def test_openings_number_the_pages_from_one(self):
    assert openings(["first  page", "second"]) == (
      "--- page 1 ---\nfirst page\n--- page 2 ---\nsecond"
    )


class TestRequest:
  def test_it_needs_a_document(self):
    with pytest.raises(ReportReaderError, match="document_id"):
      _request({})

  @pytest.mark.parametrize("pages", [[0], ["4"], [True], "4"])
  def test_pages_are_numbers_from_one(self, pages):
    with pytest.raises(ReportReaderError, match="pages"):
      _request({"document_id": "d", "pages": pages})

  def test_a_follow_on_needs_a_framework(self):
    with pytest.raises(ReportReaderError, match="target_taxonomy_id"):
      _request({"document_id": "d", "standardize": {"runs": 3}})

  def test_pages_given_are_held_to_the_same_limit_as_pages_found(self):
    with pytest.raises(ReportReaderError, match="12 pages at most"):
      _request({"document_id": "d", "pages": list(range(1, 14))})

  def test_defaults(self):
    request = _request({"document_id": "d", "pages": [9, 4, 4]})
    assert request.pages == (4, 9) and request.repairs == 2 and request.store

  def test_a_report_held_is_replaced_only_when_the_request_says_true(self):
    assert _request({"document_id": "d"}).replace_existing is False
    assert _request({"document_id": "d", "replace_existing": True}).replace_existing
    for other in ("true", 1, None):
      with pytest.raises(ReportReaderError, match="replace_existing"):
        _request({"document_id": "d", "replace_existing": other})
      follow_on = {"target_taxonomy_id": "t", "replace_reviewed": other}
      with pytest.raises(ReportReaderError, match="replace_reviewed"):
        _request({"document_id": "d", "standardize": follow_on})


class TestADocumentInAMessage:
  def test_a_pdf_goes_to_the_messages_api_as_base64(self):
    block = {"document": {"format": "pdf", "name": "s", "source": {"bytes": b"%PDF"}}}
    assert to_messages_content([block]) == [
      {
        "type": "document",
        "source": {
          "type": "base64",
          "media_type": "application/pdf",
          "data": "JVBERg==",
        },
      }
    ]

  def test_anything_but_a_pdf_is_refused(self):
    with pytest.raises(AIProviderError):
      to_messages_content([{"document": {"format": "docx", "source": {"bytes": b"x"}}}])

  def test_the_run_record_keeps_its_size_and_hash_not_its_bytes(self):
    block = {"document": {"format": "pdf", "name": "s", "source": {"bytes": b"%PDF"}}}
    kept = _recorded([block, {"text": "read it"}])
    assert (
      kept[0]["document"]["bytes"] == 4 and len(kept[0]["document"]["sha256"]) == 64
    )
    assert "source" not in kept[0]["document"] and kept[1] == {"text": "read it"}
    assert _recorded("plain") == "plain"


def call(tool: str, answer: dict[str, Any], stop: str = "tool_use") -> AIResponse:
  return AIResponse(
    content="",
    model="m",
    input_tokens=1,
    output_tokens=1,
    stop_reason=stop,
    content_blocks=[
      {"toolUse": {"toolUseId": f"id-{tool}", "name": tool, "input": answer}}
    ],
  )


class FakeAI:
  def __init__(self, answers: list[AIResponse]) -> None:
    self.answers = list(answers)
    self.calls: list[dict[str, Any]] = []
    self.total_credits = 0.0

  async def create_message(self, **kwargs: Any) -> AIResponse:
    self.calls.append({**kwargs, "messages": list(kwargs["messages"])})
    self.total_credits += 1.0
    return self.answers.pop(0)


class FakeTools:
  graph_id = "kg1"

  def __init__(self) -> None:
    self.calls: list[tuple[str, dict[str, Any]]] = []

  async def call_tool(self, name: str, arguments: dict[str, Any], return_raw=False):
    self.calls.append((name, arguments))
    if name == "create-issuer":
      return {"result": {"id": "ent_new"}}
    if name == "ingest-report":
      return {"result": {"report_id": "rpt_1"}}
    return {}


class FakeProgress:
  async def report(self, message: str, percent=None, details=None) -> None:
    return None

  async def is_cancelled(self) -> bool:
    return False


@pytest.fixture
def stage(monkeypatch):
  """A stored PDF of five pages; ``builds`` is what each reading builds into."""
  builds: list[Built] = []
  monkeypatch.setattr(module, "_fetch", lambda graph, doc, into: "report-2024.pdf")
  monkeypatch.setattr(module, "page_count", lambda pdf: len(TEXTS))
  monkeypatch.setattr(module, "page_texts", lambda pdf, count, pages: list(TEXTS))
  monkeypatch.setattr(module, "pages_pdf", lambda pdf, pages: b"%PDF-subset")
  monkeypatch.setattr(module, "check_places", lambda pdf, pages: None)
  monkeypatch.setattr(module, "_issuer", lambda graph, company: None)
  seen: list[tuple[Any, ...]] = []

  def build(reading: Reading, pdf: Path, source: str, report: str) -> Built:
    seen.append((reading.company, source, report))
    return builds.pop(0)

  monkeypatch.setattr(module, "build_report", build)
  return builds, seen


def context(ai, tools, **extra) -> OperatorContext:
  return OperatorContext(
    graph_id="kg1",
    user_id="u1",
    query="read",
    mode=OperatorMode.EXTENDED,
    extra={"document_id": "doc_1", **extra},
    ai=ai,
    tools=tools,
    progress=FakeProgress(),
  )


class TestRun:
  def test_it_is_for_investor_graphs_and_never_auto_chosen(self):
    cls = get_operator_class("report-reader")
    assert cls is ReportReaderOperator
    assert cls.spec.graph_scope.schema_extension == "roboinvestor"
    assert cls().can_handle("read this pdf") == 0.0

  async def test_a_clean_reading_is_loaded_with_its_issuer(self, stage):
    builds, seen = stage
    builds.append(built())
    ai = FakeAI([call(PAGES_TOOL, {"pages": [4, 99]}), call(READING_TOOL, READING)])
    tools = FakeTools()
    result = await ReportReaderOperator().run(context(ai, tools))
    assert [name for name, _ in tools.calls] == ["create-issuer", "ingest-report"]
    assert tools.calls[0][1] == {"name": "Example Foods plc"}
    ingest = tools.calls[1][1]
    assert ingest["entity_id"] == "ent_new" and ingest["require_source"] is True
    assert seen == [("Example Foods plc", "report-2024.pdf", "exf-2024-annual")]
    assert result.metadata["pages"] == [4] and result.metadata["outcome"] == "loaded"
    assert result.metadata["attempt_problems"] == [[]]
    assert result.metadata["report_id"] == "rpt_1" and result.metadata["values"] == 3
    # The pages go to the model as a file; the reading comes back through one tool.
    read = ai.calls[1]
    assert (
      read["messages"][0].content[0]["document"]["source"]["bytes"] == b"%PDF-subset"
    )
    assert [t["name"] for t in read["tools"]] == [READING_TOOL]

  async def test_given_pages_and_an_entity_skip_the_search_and_the_issuer(self, stage):
    builds, _ = stage
    builds.append(built())
    ai, tools = FakeAI([call(READING_TOOL, READING)]), FakeTools()
    result = await ReportReaderOperator().run(
      context(ai, tools, pages=[4], entity_id="ent_7")
    )
    assert len(ai.calls) == 1
    assert [name for name, _ in tools.calls] == ["ingest-report"]
    assert result.metadata["entity_id"] == "ent_7"

  async def test_what_code_finds_wrong_goes_back_to_be_corrected(self, stage):
    builds, _ = stage
    builds += [
      built(not_boxed=["page 4, 'Costs', column 1, value -60: not found"]),
      built(),
    ]
    ai = FakeAI([call(READING_TOOL, READING), call(READING_TOOL, READING)])
    tools = FakeTools()
    result = await ReportReaderOperator().run(context(ai, tools, pages=[4]))
    assert result.metadata["attempts"] == 2 and result.metadata["report_id"] == "rpt_1"
    kept = result.metadata["attempt_problems"]
    assert len(kept) == 2 and "not found" in kept[0][0] and kept[1] == []
    second = ai.calls[1]["messages"]
    assert [m.role for m in second] == ["user", "assistant", "user"]
    back = second[2].content[0]["toolResult"]
    assert back["toolUseId"] == f"id-{READING_TOOL}" and back["status"] == "error"
    assert "not found" in back["content"][0]["text"]

  async def test_a_file_name_with_a_space_or_a_hash_is_encoded_in_the_place(
    self, stage, monkeypatch
  ):
    builds, seen = stage
    builds.append(built())
    monkeypatch.setattr(
      module, "_fetch", lambda graph, doc, into: "Annual Report 2024 #2.pdf"
    )
    ai = FakeAI([call(READING_TOOL, READING)])
    result = await ReportReaderOperator().run(context(ai, FakeTools(), pages=[4]))
    assert seen[0][1] == "Annual%20Report%202024%20%232.pdf"
    assert result.metadata["file_name"] == "Annual Report 2024 #2.pdf"

  async def test_a_long_pdf_is_read_when_its_pages_are_given(self, stage, monkeypatch):
    builds, _ = stage
    builds.append(built())
    long = [*TEXTS, *[""] * module.MAX_DOCUMENT_PAGES]
    monkeypatch.setattr(module, "page_count", lambda pdf: len(long))
    monkeypatch.setattr(module, "page_texts", lambda pdf, count, pages: list(long))
    ai = FakeAI([call(READING_TOOL, READING)])
    result = await ReportReaderOperator().run(context(ai, FakeTools(), pages=[4]))
    assert result.metadata["outcome"] == "loaded"
    with pytest.raises(ValueError, match="give `pages`"):
      await ReportReaderOperator().run(context(FakeAI([]), FakeTools()))

  async def test_a_page_past_the_end_is_refused_before_any_call(self, stage):
    ai = FakeAI([])
    with pytest.raises(ValueError, match="past its end"):
      await ReportReaderOperator().run(context(ai, FakeTools(), pages=[4, 99]))
    assert ai.calls == []

  async def test_a_wrong_scale_is_sent_back_like_any_other_problem(self, stage):
    builds, _ = stage
    builds += [built(), built()]
    units = {**READING, "scale": 1}
    ai = FakeAI([call(READING_TOOL, units), call(READING_TOOL, READING)])
    result = await ReportReaderOperator().run(context(ai, FakeTools(), pages=[4]))
    assert result.metadata["attempts"] == 2 and result.metadata["scale"] == 1000000
    assert (
      "scale is 1"
      in ai.calls[1]["messages"][2].content[0]["toolResult"]["content"][0]["text"]
    )

  async def test_a_reading_still_wrong_when_attempts_run_out_loads_nothing(self, stage):
    builds, _ = stage
    builds += [built(problems=["Profit does not foot"])] * 2
    ai = FakeAI([call(READING_TOOL, READING)] * 2)
    tools = FakeTools()
    result = await ReportReaderOperator().run(context(ai, tools, pages=[4], repairs=1))
    assert tools.calls == []
    assert result.metadata["problems"] == ["Profit does not foot"]
    assert result.metadata["outcome"] == "not_loaded"
    assert result.metadata["attempt_problems"] == [["Profit does not foot"]] * 2
    assert "nothing was loaded" in result.content

  async def test_a_line_on_a_page_that_was_not_read_goes_back_to_be_corrected(
    self, stage
  ):
    builds, seen = stage
    builds.append(built())
    elsewhere = {
      **READING,
      "statements": [
        {**READING["statements"][0], "pages": [{"page": 5, "lines": []}]},
      ],
    }
    ai = FakeAI([call(READING_TOOL, elsewhere), call(READING_TOOL, READING)])
    result = await ReportReaderOperator().run(context(ai, FakeTools(), pages=[4]))
    assert result.metadata["attempts"] == 2 and len(seen) == 1
    assert "the pages read are [4]" in result.metadata["attempt_problems"][0][0]

  @pytest.mark.parametrize(
    "read", ["page_count", "page_texts", "pages_pdf", "check_places"]
  )
  @pytest.mark.parametrize(
    ("refusal", "said"),
    [
      (DocumentReadLimitError("Document doc_1 is past a bound.", "memory"), "bound"),
      (DocumentReadBusyError("busy"), "try again"),
      (DocumentFileError("unreadable"), "could not be read as a PDF"),
    ],
    ids=["past a bound", "no read could start", "not a PDF"],
  )
  async def test_a_file_its_reader_refuses_fails_the_run_before_the_reading_is_asked_for(
    self, stage, monkeypatch, read, refusal, said
  ):
    def refuse(*args):
      raise refusal

    monkeypatch.setattr(module, read, refuse)
    ai, tools = FakeAI([]), FakeTools()
    with pytest.raises(ValueError, match=said):
      await ReportReaderOperator().run(context(ai, tools, pages=[4]))
    assert ai.calls == [] and tools.calls == []

  @pytest.mark.parametrize(
    ("limit", "remedy"),
    [
      ("size", "Name the statement pages in `pages` to leave that page out."),
      ("memory", "Name the statement pages in `pages` so that only those are read."),
      ("time", "Name the statement pages in `pages` so that only those are read."),
    ],
  )
  async def test_a_refusal_while_every_page_is_read_says_the_remedy(
    self, stage, monkeypatch, limit, remedy
  ):
    def refuse(*args):
      raise DocumentReadLimitError("Document doc_1 is past a bound.", limit)

    monkeypatch.setattr(module, "page_texts", refuse)
    with pytest.raises(ValueError) as refused:
      await ReportReaderOperator().run(context(FakeAI([]), FakeTools()))
    assert str(refused.value) == f"Document doc_1 is past a bound. {remedy}"
    with pytest.raises(ValueError) as named:
      await ReportReaderOperator().run(context(FakeAI([]), FakeTools(), pages=[4]))
    assert str(named.value) == "Document doc_1 is past a bound."

  async def test_values_the_reader_refuses_to_find_fail_the_run_and_are_not_sent_back(
    self, stage, monkeypatch
  ):
    def build(reading, locate, source, report):
      raise DocumentReadLimitError("Document doc_1 is past a bound.", "time")

    monkeypatch.setattr(module, "build_report", build)
    ai, tools = FakeAI([call(READING_TOOL, READING)] * 3), FakeTools()
    with pytest.raises(ValueError, match="past a bound"):
      await ReportReaderOperator().run(context(ai, tools, pages=[4]))
    assert len(ai.calls) == 1 and tools.calls == []

  async def test_no_correction_starts_without_time_for_another_read(
    self, stage, monkeypatch
  ):
    builds, _ = stage
    builds.append(built(problems=["Profit does not foot"]))
    clock = [0.0]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])

    class SlowAI(FakeAI):
      async def create_message(self, **kwargs: Any) -> AIResponse:
        clock[0] += 500
        return await super().create_message(**kwargs)

    ai, tools = SlowAI([call(READING_TOOL, READING)] * 3), FakeTools()
    result = await ReportReaderOperator().run(context(ai, tools, pages=[4]))
    assert len(ai.calls) == 1 and tools.calls == []
    assert result.metadata["outcome"] == "not_loaded"
    assert result.metadata["attempts"] == 1 and result.metadata["out_of_time"] is True

  async def test_no_read_starts_without_time_for_it(self, stage, monkeypatch):
    clock = [0.0]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])

    def slow_pages(pdf, pages):
      clock[0] += module.MAX_RUN_SECONDS
      return b"%PDF-subset"

    monkeypatch.setattr(module, "pages_pdf", slow_pages)
    ai = FakeAI([])
    with pytest.raises(ValueError, match="no time left"):
      await ReportReaderOperator().run(context(ai, FakeTools(), pages=[4]))
    assert ai.calls == []

  def test_a_run_allows_for_the_longest_call_its_model_client_gives(self):
    from robosystems.operations.operators import ai_client, anthropic_api

    assert module.LONGEST_CALL_SECONDS >= ai_client._BEDROCK_READ_TIMEOUT
    assert module.LONGEST_CALL_SECONDS >= anthropic_api._READ_TIMEOUT_SECONDS
    assert module.MAX_RUN_SECONDS > module.LONGEST_CALL_SECONDS
    (profile,) = ReportReaderOperator.spec.execution_profile.values()
    assert profile.max_time == module.MAX_RUN_SECONDS

  async def test_a_reading_that_does_not_fit_its_shape_is_a_problem_not_a_crash(
    self, stage
  ):
    builds, _ = stage
    ai = FakeAI([call(READING_TOOL, {"company": "x"})])
    result = await ReportReaderOperator().run(
      context(ai, FakeTools(), pages=[4], repairs=0)
    )
    assert "does not fit its shape" in result.metadata["problems"][0]

  async def test_an_answer_cut_off_fails_the_run_and_says_why(self, stage):
    ai = FakeAI([call(READING_TOOL, READING, stop="max_tokens")])
    with pytest.raises(ValueError, match="cut off"):
      await ReportReaderOperator().run(context(ai, FakeTools(), pages=[4]))

  async def test_a_scan_fails_the_run_before_any_model_call(self, stage, monkeypatch):
    monkeypatch.setattr(module, "page_texts", lambda pdf, count, pages: ["", "  "])
    ai = FakeAI([])
    with pytest.raises(ValueError, match="no text layer"):
      await ReportReaderOperator().run(context(ai, FakeTools()))
    assert ai.calls == []

  async def test_a_request_that_cannot_be_made_fails_the_run(self):
    with pytest.raises(ValueError, match="document_id"):
      await ReportReaderOperator().run(
        OperatorContext(
          graph_id="kg1", user_id="u", query="", mode=OperatorMode.EXTENDED, extra={}
        )
      )

  async def test_a_cancel_ends_the_run_as_stopped_with_nothing_loaded(self, stage):
    class Cancelled(FakeProgress):
      async def is_cancelled(self) -> bool:
        return True

    tools = FakeTools()
    ctx = context(FakeAI([]), tools, pages=[4])
    ctx.progress = Cancelled()
    result = await ReportReaderOperator().run(ctx)
    assert result.metadata["outcome"] == "stopped" and result.metadata["cancelled"]
    assert tools.calls == []

  async def test_a_reading_that_could_not_be_billed_is_not_loaded(self, stage):
    builds, _ = stage
    builds.append(built())

    class UnbilledAI(FakeAI):
      last_call_unbilled = True

    ai, tools = UnbilledAI([call(READING_TOOL, READING)]), FakeTools()
    result = await ReportReaderOperator().run(context(ai, tools, pages=[4]))
    assert len(ai.calls) == 1 and tools.calls == []
    assert result.metadata["outcome"] == "stopped"
    assert result.metadata["stop_reason"] == "the reading could not be billed"
    assert result.metadata["cancelled"] is False

  async def test_store_off_returns_the_reading_and_writes_nothing(self, stage):
    builds, _ = stage
    builds.append(built())
    tools = FakeTools()
    result = await ReportReaderOperator().run(
      context(FakeAI([call(READING_TOOL, READING)]), tools, pages=[4], store=False)
    )
    assert (
      tools.calls == [] and result.metadata["reading"]["company"] == "Example Foods plc"
    )
    assert result.metadata["outcome"] == "read"

  async def test_standardization_is_queued_as_its_own_run(self, stage, monkeypatch):
    builds, _ = stage
    builds.append(built())
    queued: list[tuple[Any, ...]] = []

    async def enqueue(task_type, graph_id, user_id, params=None):
      queued.append((task_type, graph_id, user_id, params))
      return {"operation_id": "op_2"}

    import robosystems.worker.client as worker

    monkeypatch.setattr(worker, "enqueue_task", enqueue)
    result = await ReportReaderOperator().run(
      context(
        FakeAI([call(READING_TOOL, READING)]),
        FakeTools(),
        pages=[4],
        standardize={"target_taxonomy_id": "tax_1", "runs": 3},
      )
    )
    assert result.metadata["standardize_operation_id"] == "op_2"
    task_type, graph_id, user_id, params = queued[0]
    assert (task_type, graph_id, user_id) == ("operator", "kg1", "u1")
    assert params["operator_type"] == "standardize"
    assert params["context"] == {
      "target_taxonomy_id": "tax_1",
      "runs": 3,
      "report_id": "rpt_1",
    }

  async def test_nothing_is_queued_when_the_reading_was_not_loaded(
    self, stage, monkeypatch
  ):
    builds, _ = stage
    builds.append(built(problems=["x"]))
    import robosystems.worker.client as worker

    async def never(*a, **k):
      raise AssertionError("queued")

    monkeypatch.setattr(worker, "enqueue_task", never)
    result = await ReportReaderOperator().run(
      context(
        FakeAI([call(READING_TOOL, READING)]),
        FakeTools(),
        pages=[4],
        repairs=0,
        standardize={"target_taxonomy_id": "tax_1"},
      )
    )
    assert "standardize_operation_id" not in result.metadata


class HoldingTools(FakeTools):
  """A graph where the company already has a report for the period."""

  async def call_tool(self, name: str, arguments: dict[str, Any], return_raw=False):
    if name != "ingest-report":
      return await super().call_tool(name, arguments, return_raw)
    self.calls.append((name, arguments))
    held = {
      "replaced_report_ids": ["rpt_held"],
      "stale_standardized_report_ids": ["rpt_standardized"],
    }
    if arguments.get("dry_run"):
      return {"result": {"report_id": None, **held}}
    if arguments.get("replace_existing") is False:
      return {"error": module.REPORT_KEPT, "message": "It was kept."}
    return {"result": {"report_id": "rpt_1", **held}}


class TestWhatARunMayReplace:
  async def test_a_reading_is_not_loaded_over_a_report_already_held(self, stage):
    builds, _ = stage
    builds.append(built())
    ai, tools = FakeAI([call(READING_TOOL, READING)]), HoldingTools()
    result = await ReportReaderOperator().run(
      context(ai, tools, pages=[4], entity_id="ent_7")
    )
    assert [
      (n, a.get("replace_existing"), a.get("dry_run")) for n, a in tools.calls
    ] == [("ingest-report", False, None), ("ingest-report", None, True)]
    assert result.metadata["outcome"] == "would_replace"
    assert result.metadata["would_replace_report_ids"] == ["rpt_held"]
    assert result.metadata["would_stale_standardized_report_ids"] == [
      "rpt_standardized"
    ]
    assert "report_id" not in result.metadata
    assert "rpt_held" in result.content and "billed" in result.content
    assert result.tools_called == []

  async def test_asked_to_it_loads_in_its_place_and_names_what_it_replaced(self, stage):
    builds, _ = stage
    builds.append(built())
    ai, tools = FakeAI([call(READING_TOOL, READING)]), HoldingTools()
    result = await ReportReaderOperator().run(
      context(ai, tools, pages=[4], entity_id="ent_7", replace_existing=True)
    )
    assert [a["replace_existing"] for _, a in tools.calls] == [True]
    assert result.metadata["outcome"] == "loaded"
    assert result.metadata["replaced_report_ids"] == ["rpt_held"]
    assert result.metadata["stale_standardized_report_ids"] == ["rpt_standardized"]
    assert "rpt_held" in result.content and "rpt_standardized" in result.content

  async def test_a_first_report_says_it_replaced_nothing(self, stage):
    builds, _ = stage
    builds.append(built())
    ai, tools = FakeAI([call(READING_TOOL, READING)]), FakeTools()
    result = await ReportReaderOperator().run(context(ai, tools, pages=[4]))
    assert tools.calls[-1][1]["replace_existing"] is False
    assert result.metadata["replaced_report_ids"] == []
    assert result.metadata["stale_standardized_report_ids"] == []
    assert "replaced" not in result.content

  @pytest.mark.parametrize("replace_existing", [False, True])
  @pytest.mark.parametrize(
    "given", [{}, {"replace_reviewed": True}], ids=["not given", "given"]
  )
  async def test_the_follow_on_run_carries_only_the_leave_its_own_context_gave(
    self, stage, monkeypatch, replace_existing, given
  ):
    builds, _ = stage
    builds.append(built())
    queued: list[dict[str, Any]] = []

    async def enqueue(task_type, graph_id, user_id, params=None):
      queued.append(params)
      return {"operation_id": "op_2"}

    import robosystems.worker.client as worker

    monkeypatch.setattr(worker, "enqueue_task", enqueue)
    await ReportReaderOperator().run(
      context(
        FakeAI([call(READING_TOOL, READING)]),
        FakeTools(),
        pages=[4],
        replace_existing=replace_existing,
        standardize={"target_taxonomy_id": "tax_1", **given},
      )
    )
    assert queued[0]["context"] == {
      "target_taxonomy_id": "tax_1",
      "report_id": "rpt_1",
      **given,
    }

  async def test_nothing_is_queued_behind_a_reading_that_was_not_loaded(
    self, stage, monkeypatch
  ):
    builds, _ = stage
    builds.append(built())
    queued: list[Any] = []

    async def enqueue(*a, **k):
      queued.append(a)
      return {"operation_id": "op_2"}

    import robosystems.worker.client as worker

    monkeypatch.setattr(worker, "enqueue_task", enqueue)
    result = await ReportReaderOperator().run(
      context(
        FakeAI([call(READING_TOOL, READING)]),
        HoldingTools(),
        pages=[4],
        entity_id="ent_7",
        standardize={"target_taxonomy_id": "tax_1"},
      )
    )
    assert result.metadata["outcome"] == "would_replace"
    assert queued == [] and "standardize_operation_id" not in result.metadata

  async def test_a_later_attempt_answers_with_the_report_its_run_loaded(
    self, stage, monkeypatch
  ):
    queued: list[dict[str, Any]] = []
    asked: list[tuple[str, str]] = []

    async def enqueue(task_type, graph_id, user_id, params=None):
      queued.append(params)
      return {"operation_id": "op_2"}

    def loaded_by(graph_id: str, operation_id: str):
      asked.append((graph_id, operation_id))
      return {
        "report_id": "rpt_first_attempt",
        "entity_id": "ent_7",
        "replaced_report_ids": ["rpt_held"],
        "stale_standardized_report_ids": ["rpt_standardized"],
      }

    import robosystems.worker.client as worker

    monkeypatch.setattr(worker, "enqueue_task", enqueue)
    monkeypatch.setattr(module, "_loaded_by", loaded_by)
    ai, tools = FakeAI([]), FakeTools()
    retried = context(ai, tools, standardize={"target_taxonomy_id": "tax_1"})
    retried.operation_id = "op_1"
    result = await ReportReaderOperator().run(retried)
    assert asked == [("kg1", "op_1")] and ai.calls == [] and tools.calls == []
    assert result.metadata["outcome"] == "loaded" and result.metadata["resumed"]
    assert result.metadata["report_id"] == "rpt_first_attempt"
    assert result.metadata["replaced_report_ids"] == ["rpt_held"]
    assert [q["context"]["report_id"] for q in queued] == ["rpt_first_attempt"]
    assert retried.writes == [
      {
        "tool": "ingest-report",
        "report_id": "rpt_first_attempt",
        "replaced_report_ids": ["rpt_held"],
      }
    ]

  async def test_a_run_with_no_earlier_load_reads_as_usual(self, stage, monkeypatch):
    builds, _ = stage
    builds.append(built())
    monkeypatch.setattr(module, "_loaded_by", lambda graph_id, operation_id: None)
    ai, tools = FakeAI([call(READING_TOOL, READING)]), FakeTools()
    first = context(ai, tools, pages=[4])
    first.operation_id = "op_1"
    result = await ReportReaderOperator().run(first)
    assert len(ai.calls) == 1 and "resumed" not in result.metadata
    assert result.metadata["outcome"] == "loaded"

  def test_the_refusal_the_run_listens_for_is_the_one_the_tool_gives(self):
    from robosystems.middleware.mcp.tools.registrar import translate_error
    from robosystems.operations.roboinvestor.commands.reports import (
      ReportAlreadyHeldError,
    )
    from robosystems.routers.extensions.roboinvestor import operations

    spec = next(
      s for s in operations._registrar.registered_specs if s.name == "ingest-report"
    )
    refusal = ReportAlreadyHeldError("It holds rpt_held.", ["rpt_held"])
    answer = translate_error(refusal, spec.error_map)
    assert answer["error"] == module.REPORT_KEPT and "rpt_held" in answer["message"]
