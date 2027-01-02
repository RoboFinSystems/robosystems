"""What an unattended operator run may replace, on a provisioned tenant.

A company's reviewed mapping and a report already held stand unless the
request asks for them to be replaced, and a run that replaces anything names
it. The model is a fake; every command the operators call runs for real."""

from __future__ import annotations

import json
import threading
from datetime import date
from typing import Any
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.exc import OperationalError
from xbrlkit.author import (
  ConceptRow,
  EntityRow,
  FactRow,
  LineRow,
  ReportRows,
  SectionRow,
  build_report,
)
from xbrlkit.serialize import to_holon

from robosystems.config import env
from robosystems.db.extensions import extensions_session
from robosystems.middleware.mcp.tools.registrar import translate_error
from robosystems.models.api.extensions.investor import (
  IngestReportRequest,
  ReviewReportMappingRequest,
  SetReportMappingRequest,
  StandardizeReportRequest,
)
from robosystems.models.api.taxonomy_block import CreateTaxonomyBlockRequest
from robosystems.models.extensions import Association, Report, Structure
from robosystems.models.extensions.entity import Entity
from robosystems.operations.operators.ai_client import AIResponse
from robosystems.operations.operators.base import OperatorMode
from robosystems.operations.operators.implementations.report_reader import (
  operator as reader_module,
)
from robosystems.operations.operators.implementations.report_reader.operator import (
  READING_TOOL,
  ReportReaderOperator,
)
from robosystems.operations.operators.implementations.standardize.asking import (
  ANSWER_TOOL,
)
from robosystems.operations.operators.implementations.standardize.operator import (
  StandardizeOperator,
)
from robosystems.operations.operators.operator_context import OperatorContext
from robosystems.operations.roboinvestor.commands.reports import ingest_report
from robosystems.operations.roboinvestor.commands.review import review_report_mapping
from robosystems.operations.roboinvestor.commands.standardize import (
  MAPPING_KIND,
  StandardizeError,
  set_report_mapping,
  standardize_report,
)
from robosystems.operations.roboinvestor.reading import Built
from robosystems.operations.roboledger.report_work import read_holon
from robosystems.operations.taxonomy_block.commands import create_taxonomy_block
from robosystems.routers.extensions.roboinvestor import operations as investor_ops

# The reader's file reads are faked by the fixture its own tests use, so the
# two stay in step.
from tests.operations.operators.test_report_reader_operator import (
  stage as reader_files,  # noqa: F401
)
from tests.tenant_schema import claim_provisioned_schema, release_tenant_schema

pytestmark = pytest.mark.integration

GRAPH = "kgf6f6f6f6f6f6f6f6f6"
ISSUER = "ent_issuer_harrowgate"
COMPANY = "Harrowgate Mills Example"
ANALYST, REVIEWER, RUNNER = "usr_analyst", "usr_reviewer", "usr_runner"
_S3 = "robosystems.operations.roboledger.commands.report_import.S3Client"
_ARTIFACTS = (
  "robosystems.operations.roboledger.commands.reports.delete_report_artifacts"
)
_ISSUER_BY_NAME = reader_module._issuer


@pytest.fixture()
def tenant():
  url = env.EXTENSIONS_DATABASE_URL
  if not url:
    pytest.skip("EXTENSIONS_DATABASE_URL not configured")
  db = create_engine(url)
  try:
    with db.connect() as probe:
      probe.execute(text("SELECT 1"))
  except OperationalError as exc:
    db.dispose()
    pytest.skip(f"extensions database unreachable: {exc.orig}")
  try:
    claim_provisioned_schema(GRAPH)
    with patch(_S3) as s3, patch(_ARTIFACTS):
      s3.return_value.upload_string.return_value = True
      with extensions_session(GRAPH) as session:
        session.add(
          Entity(
            id=ISSUER,
            name=COMPANY,
            source="linked",
            is_parent=False,
            status="active",
            created_by=ANALYST,
          )
        )
      yield GRAPH
  finally:
    with db.begin() as conn:
      release_tenant_schema(conn, GRAPH)
    db.dispose()


# ── what the tenant holds ────────────────────────────────────────────────


def _holon(year: int, scale: float = 1.0, new_line: bool = False) -> str:
  """The company's annual report for ``year``, in its own names. With
  ``new_line`` it states a cost it never stated before."""
  start, end = date(year, 1, 1), date(year, 12, 31)
  flows = {
    "co:Sales": 1000 * scale,
    "co:CostOfSales": -600 * scale,
    "co:Selling": -150 * scale,
    "co:Admin": -50 * scale,
    "co:OperatingProfit": 200 * scale,
  }
  if new_line:
    flows["co:Restructuring"] = -40 * scale
    flows["co:OperatingProfit"] -= 40 * scale
  stocks = {
    "co:Cash": 300 * scale,
    "co:Stock": 200 * scale,
    "co:TotalAssets": 500 * scale,
    "co:Loans": 100 * scale,
    "co:Equity": 400 * scale,
    "co:TotalLiabilitiesAndEquity": 500 * scale,
  }

  def under(total: str, *terms: str) -> list[LineRow]:
    return [LineRow(concept=t, parent=total, weight=1) for t in terms] + [
      LineRow(concept=total)
    ]

  model = build_report(
    ReportRows(
      report_id=f"harrowgate-{year}",
      entity=EntityRow(identifier="harrowgate", name=COMPANY),
      reporting_style="authored-package",
      period_end=end,
      form="Annual report",
      namespaces={"co": "https://example.com/harrowgate"},
      concepts=[
        *[
          ConceptRow(qname=q, label=q.split(":")[1], period_type="duration")
          for q in flows
        ],
        *[
          ConceptRow(qname=q, label=q.split(":")[1], period_type="instant")
          for q in stocks
        ],
        ConceptRow(qname="co:IncomeHead", label="Income statement", abstract=True),
        ConceptRow(qname="co:BalanceHead", label="Balance sheet", abstract=True),
      ],
      sections=[
        SectionRow(
          name="Income statement",
          block_type="income_statement",
          head="co:IncomeHead",
          lines=under(
            "co:OperatingProfit", *[q for q in flows if q != "co:OperatingProfit"]
          ),
        ),
        SectionRow(
          name="Balance sheet",
          block_type="balance_sheet",
          head="co:BalanceHead",
          lines=under("co:TotalAssets", "co:Cash", "co:Stock")
          + under("co:TotalLiabilitiesAndEquity", "co:Loans", "co:Equity"),
        ),
      ],
      facts=[
        *[
          FactRow(
            concept=q,
            value=v,
            start=start,
            end=end,
            unit="EUR",
            decimals=0,
            source="report.pdf#page=4",
          )
          for q, v in flows.items()
        ],
        *[
          FactRow(
            concept=q,
            value=v,
            end=end,
            unit="EUR",
            decimals=0,
            source="report.pdf#page=5",
          )
          for q, v in stocks.items()
        ],
      ],
    )
  )
  return to_holon(model)


def _receive(holon: str) -> str:
  with extensions_session(GRAPH) as session:
    return str(
      ingest_report(
        session,
        IngestReportRequest(entity_id=ISSUER, holon=holon, require_source=True),
        ANALYST,
        GRAPH,
      ).report_id
    )


def _framework(fw: str = "fw") -> str:
  """The house framework. A second one, under another prefix, has the same
  name and the same lines."""

  def element(name: str, period: str = "duration", **more) -> dict:
    return {"qname": f"{fw}:{name}", "name": name, "period_type": period, **more}

  def listed(block: str, head: str, *names: str) -> list[dict]:
    return [
      {
        "structure_ref": block,
        "from_ref": f"{fw}:{head}",
        "to_ref": f"{fw}:{name}",
        "association_type": "presentation",
        "order_value": float(i),
      }
      for i, name in enumerate(names)
    ]

  def term(block: str, total: str, name: str, weight: float) -> dict:
    return {
      "structure_ref": block,
      "from_ref": f"{fw}:{total}",
      "to_ref": f"{fw}:{name}",
      "association_type": "calculation",
      "weight": weight,
    }

  with extensions_session(GRAPH) as session:
    return create_taxonomy_block(
      session,
      CreateTaxonomyBlockRequest.model_validate(
        {
          "name": "House framework 1",
          "taxonomy_type": "custom_ontology",
          "version": "1",
          "standard": fw,
          "namespace_uri": f"https://example.com/framework/{fw}",
          "elements": [
            element("IncomeHead", element_type="abstract", is_monetary=False),
            element("BalanceHead", element_type="abstract", is_monetary=False),
            element("Revenue"),
            element("Costs"),
            element("OperatingIncome"),
            element("Cash", "instant"),
            element("OtherAssets", "instant"),
            element("Assets", "instant"),
            element("Debt", "instant"),
            element("Equity", "instant"),
          ],
          "structures": [
            {"name": "Income", "block_type": "income_statement"},
            {"name": "Balance", "block_type": "balance_sheet"},
          ],
          "associations": [
            *listed("Income", "IncomeHead", "Revenue", "Costs", "OperatingIncome"),
            term("Income", "OperatingIncome", "Revenue", 1),
            term("Income", "OperatingIncome", "Costs", -1),
            *listed(
              "Balance",
              "BalanceHead",
              "Cash",
              "OtherAssets",
              "Assets",
              "Debt",
              "Equity",
            ),
            term("Balance", "Assets", "Cash", 1),
            term("Balance", "Assets", "OtherAssets", 1),
          ],
          "metadata": {
            "identities": [
              {
                "name": "Assets equal debt and equity",
                "terms": [
                  [f"{fw}:Assets", 1],
                  [f"{fw}:Debt", -1],
                  [f"{fw}:Equity", -1],
                ],
              }
            ]
          },
        }
      ),
      ANALYST,
    ).id


PERSONS_NOTE = "Selling costs sit with cost of sales: agreed with the company."
PERSONS_MAPPING = {
  "rules": [
    {"target": "fw:Revenue", "terms": [{"element": "co:Sales"}]},
    {
      "target": "fw:Costs",
      "terms": [
        {"element": "co:CostOfSales", "weight": -1},
        {"element": "co:Selling", "weight": -1},
        {"element": "co:Admin", "weight": -1},
      ],
      "note": PERSONS_NOTE,
    },
    {"target": "fw:Cash", "terms": [{"element": "co:Cash"}]},
    {"target": "fw:OtherAssets", "terms": [{"element": "co:Stock"}]},
    {"target": "fw:Debt", "terms": [{"element": "co:Loans"}]},
    {"target": "fw:Equity", "terms": [{"element": "co:Equity"}]},
  ],
  "ties": [
    {"target": "fw:OperatingIncome", "reported": [{"element": "co:OperatingProfit"}]},
    {"target": "fw:Assets", "reported": [{"element": "co:TotalAssets"}]},
  ],
}


def _persons_mapping(taxonomy_id: str, reviewed: bool) -> str:
  """A mapping a person made for the company, reviewed or still a draft."""
  with extensions_session(GRAPH) as session:
    mapping_id = set_report_mapping(
      session,
      SetReportMappingRequest.model_validate(
        {"entity_id": ISSUER, "target_taxonomy_id": taxonomy_id, **PERSONS_MAPPING}
      ),
      ANALYST,
    ).mapping_id
  if reviewed:
    _review(mapping_id)
  return mapping_id


def _review(mapping_id: str) -> None:
  with extensions_session(GRAPH) as session:
    review_report_mapping(
      session,
      ReviewReportMappingRequest(mapping_id=mapping_id, note="Read against the notes."),
      REVIEWER,
    )


def _mappings() -> list[dict[str, Any]]:
  """The company's mappings as they stand, oldest first: each with its
  review, its rules and notes, and every term it maps."""
  with extensions_session(GRAPH) as session:
    rows = session.execute(
      select(Structure).where(Structure.entity_id == ISSUER).order_by(Structure.id)
    ).scalars()
    held = [s for s in rows if (s.metadata_ or {}).get("kind") == MAPPING_KIND]
    held.sort(key=lambda s: s.metadata_["version"])
    return [
      {
        "id": str(s.id),
        **s.metadata_,
        "terms": sorted(
          (str(a.from_element_id), str(a.to_element_id), float(a.weight or 1))
          for a in session.execute(
            select(Association).where(Association.structure_id == s.id)
          ).scalars()
        ),
      }
      for s in held
    ]


def _report_ids() -> set[str]:
  with extensions_session(GRAPH) as session:
    return {str(i) for i in session.execute(select(Report.id)).scalars()}


def _standardized(report_id: str, mapping_id: str) -> str:
  with extensions_session(GRAPH) as session:
    stored = standardize_report(
      session,
      StandardizeReportRequest(report_id=report_id, mapping_id=mapping_id),
      ANALYST,
      GRAPH,
    )
  assert stored.report_id, stored.checks
  return str(stored.report_id)


# ── the run's doubles ────────────────────────────────────────────────────


class CommandTools:
  """The operator's tools, each run as the platform runs it: the registered
  command of that name in its own transaction on the tenant, and a refusal
  answered as the tool layer answers one. A tool with no command here (a
  note to memory) answers with nothing."""

  graph_id = GRAPH

  def __init__(self, run_id: str | None = None) -> None:
    # The operation the run is recorded under, named to each command as the
    # platform's tool layer names it.
    self.run_id = run_id
    self.calls: list[tuple[str, dict[str, Any]]] = []
    self.specs = {spec.name: spec for spec in investor_ops._registrar.registered_specs}

  def named(self, tool: str) -> list[dict[str, Any]]:
    return [arguments for name, arguments in self.calls if name == tool]

  async def call_tool(self, name: str, arguments: dict[str, Any], return_raw=False):
    self.calls.append((name, arguments))
    spec = self.specs.get(name)
    if spec is None:
      return {}
    body = spec.request_model.model_validate(arguments)
    more: dict[str, Any] = {"created_by": RUNNER}
    if spec.requires_graph_id:
      more["graph_id"] = GRAPH
    try:
      with extensions_session(GRAPH) as session:
        if self.run_id:
          from robosystems.db.extensions import bind_operator_run

          bind_operator_run(session, self.run_id)
        return spec.command(session, body, **more).model_dump(mode="json")
    except tuple(spec.error_map) as exc:
      return translate_error(exc, spec.error_map)


class Killed(BaseException):
  """The worker stopping under a run: not an Exception, as a cancel is not."""


class StoppedTools(CommandTools):
  """Runs each command for real until the run is stopped: before the named
  tool is called, or just after its store has landed."""

  def __init__(self, run_id: str, before: str = "", after: str = "") -> None:
    super().__init__(run_id)
    self.before, self.after = before, after

  async def call_tool(self, name: str, arguments: dict[str, Any], return_raw=False):
    if name == self.before:
      raise Killed(name)
    answer = await super().call_tool(name, arguments, return_raw)
    if name == self.after and not arguments.get("dry_run"):
      raise Killed(name)
    return answer


class Progress:
  async def report(self, message: str, percent=None, details=None) -> None:
    return None

  async def is_cancelled(self) -> bool:
    return False


PLACED = {
  "Sales": ("line", "revenue"),
  "CostOfSales": ("line", "costs"),
  "Selling": ("line", "costs"),
  "Admin": ("line", "costs"),
  "OperatingProfit": ("total", "operating_income"),
  "Cash": ("line", "cash"),
  "Stock": ("line", "other_assets"),
  "TotalAssets": ("total", "assets"),
  "Loans": ("line", "debt"),
  "Equity": ("line", "equity"),
  "TotalLiabilitiesAndEquity": ("none", ""),
}
# The same, with the company's loans left off the framework: its identity
# then does not hold.
DEBT_LEFT_OUT = {**PLACED, "Loans": ("none", "")}


class PlacingModel:
  """A model that answers each statement's question from a table, by the
  line's printed name."""

  total_credits = 0.0

  def __init__(self, placed: dict[str, tuple[str, str]], before_answer=None) -> None:
    self.placed = placed
    self.before_answer = before_answer
    self.calls = 0

  async def create_message(self, **kwargs: Any) -> AIResponse:
    self.calls += 1
    if self.before_answer:
      self.before_answer(self.calls)
    asked = json.loads(kwargs["messages"][0].content)
    answer = {
      "lines": [
        {"n": line["n"], "kind": kind, "pick": pick}
        for line in asked["statement_lines"]
        for kind, pick in [self.placed[line["line"]]]
      ]
    }
    return _tool_use(ANSWER_TOOL, answer)


class ReadingModel:
  """A model that gives one reading, whatever it is shown."""

  total_credits = 0.0

  def __init__(self, reading: dict[str, Any]) -> None:
    self.reading = reading
    self.calls = 0

  async def create_message(self, **kwargs: Any) -> AIResponse:
    self.calls += 1
    return _tool_use(READING_TOOL, self.reading)


def _tool_use(tool: str, answer: dict[str, Any]) -> AIResponse:
  return AIResponse(
    content="",
    model="m",
    input_tokens=1,
    output_tokens=1,
    stop_reason="tool_use",
    content_blocks=[{"toolUse": {"toolUseId": "t", "name": tool, "input": answer}}],
  )


def _context(ai: Any, tools: CommandTools, **extra: Any) -> OperatorContext:
  return OperatorContext(
    graph_id=GRAPH,
    user_id=RUNNER,
    query="run",
    mode=OperatorMode.EXTENDED,
    extra=extra,
    operation_id=tools.run_id,
    ai=ai,
    tools=tools,
    progress=Progress(),
  )


@pytest.fixture()
def stored_reports(monkeypatch):
  """Each report's stored file by its id, read back as the operator reads a
  report whole."""
  files: dict[str, str] = {}

  async def load(graph_id: str, report_id: str, coordinates=None):
    return read_holon(files[report_id]), False

  import robosystems.operations.roboledger.views.information_blocks as views

  monkeypatch.setattr(views, "load_report_model", load)
  return files


@pytest.fixture()
def company(tenant, stored_reports):
  """The company with its 2024 annual report received, and the framework."""
  holon = _holon(2024)
  report_id = _receive(holon)
  stored_reports[report_id] = holon
  return {"report_id": report_id, "taxonomy_id": _framework()}


async def _standardize(
  company: dict[str, str],
  ai: PlacingModel,
  tools: CommandTools | None = None,
  **extra: Any,
):
  tools = tools or CommandTools()
  result = await StandardizeOperator().run(
    _context(
      ai,
      tools,
      report_id=company["report_id"],
      target_taxonomy_id=company["taxonomy_id"],
      **extra,
    )
  )
  return result, tools


READING: dict[str, Any] = {
  "company": COMPANY,
  "prefix": "co",
  "currency": "EUR",
  "scale": 1000000,
  "periods": [{"end": "2024-12-31", "start": "2024-01-01"}],
  "statements": [
    {
      "name": "Income statement",
      "block_type": "income_statement",
      "period": "duration",
      "pages": [
        {
          "page": 4,
          "lines": [{"element": "Sales", "label": "Sales", "values": [2000]}],
        }
      ],
    }
  ],
}


async def _read(
  reader_files,  # noqa: F811
  monkeypatch,
  holon: str,
  reading: dict[str, Any] = READING,
  tools: CommandTools | None = None,
  **extra: Any,
):
  """A reader run whose reading builds into ``holon``. The issuer is looked
  up, and the report loaded, for real."""
  builds, _ = reader_files
  builds.append(
    Built(
      holon=holon, facts=11, boxed=11, calculations_checked=3, problems=[], not_boxed=[]
    )
  )
  monkeypatch.setattr(reader_module, "_issuer", _ISSUER_BY_NAME)
  ai, tools = ReadingModel(reading), tools or CommandTools()
  result = await ReportReaderOperator().run(
    _context(ai, tools, document_id="doc_1", pages=[4], **extra)
  )
  return result, tools, ai


# ── the standardization operator ─────────────────────────────────────────


class TestAReviewedMappingStands:
  async def test_a_run_goes_through_it_with_no_model_call_and_leaves_it_alone(
    self, company
  ):
    reviewed = _persons_mapping(company["taxonomy_id"], reviewed=True)
    before = _mappings()
    ai = PlacingModel(PLACED)
    result, tools = await _standardize(company, ai)
    assert result.metadata["outcome"] == "stored", result.metadata
    assert ai.calls == 0 and result.metadata["model_calls"] == 0
    assert tools.named("set-report-mapping") == []
    assert result.metadata["mapping_id"] == reviewed and reviewed in result.content
    record = _standardized_records()[result.metadata["standardized_report_id"]]
    assert record["mapping_id"] == reviewed and record["mapping_status"] == "reviewed"
    after = _mappings()
    assert after == before
    assert after[0]["status"] == "reviewed" and after[0]["reviewed_by"] == REVIEWER
    assert after[0]["rules"]["fw:Costs"]["note"] == PERSONS_NOTE
    # With `store` off the run replaces nothing, so a draft is made.
    result, tools = await _standardize(company, PlacingModel(PLACED), store=False)
    assert result.metadata["outcome"] == "not_stored" and tools.calls == []
    assert result.metadata["mapping"]["entity_id"] == ISSUER
    assert _mappings() == before

  async def test_the_next_years_report_goes_through_it_too(self, held, stored_reports):
    holon = _holon(2025, 1.5)
    next_year = _receive(holon)
    stored_reports[next_year] = holon
    ai = PlacingModel(PLACED)
    result, _ = await _standardize({**held, "report_id": next_year}, ai)
    assert result.metadata["outcome"] == "stored", result.metadata
    assert ai.calls == 0
    assert result.metadata["replaced_standardized_reports"] == []
    assert {
      held["standardized_id"],
      result.metadata["standardized_report_id"],
    } <= _report_ids()

  async def test_a_line_it_does_not_cover_is_named_and_nothing_is_stored(
    self, company, stored_reports
  ):
    reviewed = _persons_mapping(company["taxonomy_id"], reviewed=True)
    before = _mappings()
    holon = _holon(2025, new_line=True)
    next_year = _receive(holon)
    stored_reports[next_year] = holon
    reports = _report_ids()
    ai = PlacingModel(PLACED)
    result, _ = await _standardize({**company, "report_id": next_year}, ai)
    assert ai.calls == 0
    assert result.metadata["outcome"] == "not_stored"
    assert result.metadata["not_stored_reason"] == "reviewed_mapping_failed_checks"
    assert result.metadata["failing"]
    assert [line["element"] for line in result.metadata["left"]] == ["co:Restructuring"]
    assert "Restructuring" in result.content and reviewed in result.content
    assert _mappings() == before and _report_ids() == reports

  async def test_the_same_period_again_is_refused_and_names_the_report(self, held):
    before = _report_ids()
    ai, tools = PlacingModel(PLACED), CommandTools()
    with pytest.raises(ValueError, match=held["standardized_id"]):
      await _standardize(held, ai, tools)
    assert ai.calls == 0 and _report_ids() == before

  async def test_a_run_started_again_after_it_stored_is_not_refused(self, company):
    _persons_mapping(company["taxonomy_id"], reviewed=True)
    ai = PlacingModel(PLACED)
    with pytest.raises(Killed):
      await _standardize(company, ai, StoppedTools("op_1", after="standardize-report"))
    result, _ = await _standardize(company, ai, CommandTools("op_1"))
    assert result.metadata["outcome"] == "stored" and ai.calls == 0
    assert list(_standardized_records()) == [result.metadata["standardized_report_id"]]

  async def test_asked_to_the_run_replaces_it_and_says_what_it_replaced(self, company):
    reviewed = _persons_mapping(company["taxonomy_id"], reviewed=True)
    reviewed_at = _mappings()[0]["reviewed_at"]
    result, _ = await _standardize(company, PlacingModel(PLACED), replace_reviewed=True)
    assert result.metadata["outcome"] == "stored"
    assert result.metadata["replaced_mappings"] == [
      {
        "mapping_id": reviewed,
        "version": 1,
        "status": "reviewed",
        "reviewed_by": REVIEWER,
        "reviewed_at": reviewed_at,
        "standardized_report_ids": [],
      }
    ]
    assert reviewed in result.content and "reviewed" in result.content
    (now,) = _mappings()
    assert now["id"] == result.metadata["mapping_id"] != reviewed
    assert now["version"] == 2 and now["status"] == "draft"

  async def test_a_draft_that_fails_its_checks_is_returned_and_never_stored_over_it(
    self, company
  ):
    reviewed = _persons_mapping(company["taxonomy_id"], reviewed=True)
    before = _mappings()
    result, tools = await _standardize(
      company, PlacingModel(DEBT_LEFT_OUT), replace_reviewed=True
    )
    assert _mappings() == before
    assert tools.named("set-report-mapping") == []
    assert tools.named("standardize-report") == []
    assert result.metadata["outcome"] == "not_stored"
    assert result.metadata["kept_mapping"]["mapping_id"] == reviewed
    assert result.metadata["failing"]
    assert result.metadata["mapping"]["entity_id"] == ISSUER
    assert "mapping_id" not in result.metadata
    assert reviewed in result.content and "not stored" in result.content

  async def test_a_review_recorded_while_a_run_is_asking_still_stands(self, company):
    draft = _persons_mapping(company["taxonomy_id"], reviewed=False)

    def review_after_the_first_answer(call: int) -> None:
      if call == 2:
        _review(draft)

    ai = PlacingModel(PLACED, before_answer=review_after_the_first_answer)
    result, tools = await _standardize(company, ai)
    (still,) = _mappings()
    assert still["id"] == draft and still["status"] == "reviewed"
    assert still["rules"]["fw:Costs"]["note"] == PERSONS_NOTE
    assert tools.named("standardize-report") == []
    assert result.metadata["outcome"] == "not_stored"
    assert result.metadata["kept_mapping"]["mapping_id"] == draft
    assert result.metadata["kept_mapping"]["reviewed_by"] == REVIEWER
    assert result.metadata["mapping"]["entity_id"] == ISSUER
    assert draft in result.content


class TestADraftMappingIsReplacedAndNamed:
  async def test_a_first_run_replaces_nothing_and_a_second_names_the_first(
    self, company
  ):
    first, _ = await _standardize(company, PlacingModel(PLACED))
    assert first.metadata["outcome"] == "stored"
    assert first.metadata["replaced_mappings"] == []
    assert "Replaced" not in first.content
    second, _ = await _standardize(company, PlacingModel(PLACED))
    assert second.metadata["outcome"] == "stored"
    assert second.metadata["replaced_mappings"] == [
      {
        "mapping_id": first.metadata["mapping_id"],
        "version": 1,
        "status": "draft",
        "reviewed_by": None,
        "reviewed_at": None,
        "standardized_report_ids": [first.metadata["standardized_report_id"]],
      }
    ]
    assert first.metadata["mapping_id"] in second.content
    assert first.metadata["replaced_standardized_reports"] == []
    assert second.metadata["replaced_standardized_reports"] == [
      {
        "report_id": first.metadata["standardized_report_id"],
        "period_end": "2024-12-31",
        "mapping_id": first.metadata["mapping_id"],
        "mapping_version": 1,
        "mapping_status": "draft",
      }
    ]
    (now,) = _mappings()
    assert now["id"] == second.metadata["mapping_id"] and now["version"] == 2

  async def test_a_persons_draft_is_replaced_and_named(self, company):
    draft = _persons_mapping(company["taxonomy_id"], reviewed=False)
    result, tools = await _standardize(company, PlacingModel(PLACED))
    assert result.metadata["outcome"] == "stored"
    assert [m["mapping_id"] for m in result.metadata["replaced_mappings"]] == [draft]
    assert result.metadata["replaced_mappings"][0]["status"] == "draft"
    assert draft in result.content and "draft" in result.content
    assert tools.named("set-report-mapping")[0]["replace_reviewed"] is False


class TestSettingAMappingByHand:
  def test_it_can_be_told_to_leave_a_reviewed_mapping(self, company):
    reviewed = _persons_mapping(company["taxonomy_id"], reviewed=True)
    before = _mappings()
    body = {
      "entity_id": ISSUER,
      "target_taxonomy_id": company["taxonomy_id"],
      **PERSONS_MAPPING,
    }
    with (
      pytest.raises(StandardizeError, match=reviewed),
      extensions_session(GRAPH) as s,
    ):
      set_report_mapping(
        s,
        SetReportMappingRequest.model_validate({**body, "replace_reviewed": False}),
        ANALYST,
      )
    assert _mappings() == before
    with extensions_session(GRAPH) as s:
      again = set_report_mapping(
        s, SetReportMappingRequest.model_validate(body), ANALYST
      ).model_dump(mode="json")
    assert [m["mapping_id"] for m in again["replaced"]] == [reviewed]
    assert again["replaced"][0]["status"] == "reviewed"
    assert again["replaced"][0]["reviewed_by"] == REVIEWER
    assert again["version"] == 2


# ── the report reader ────────────────────────────────────────────────────


@pytest.fixture()
def held(company):
  """The company's 2024 report standardized through a mapping a person made."""
  mapping_id = _persons_mapping(company["taxonomy_id"], reviewed=True)
  return {
    **company,
    "mapping_id": mapping_id,
    "standardized_id": _standardized(company["report_id"], mapping_id),
  }


class TestAReportAlreadyHeldStands:
  async def test_a_reading_of_the_same_company_period_and_kind_is_not_loaded(
    self,
    held,
    reader_files,  # noqa: F811
    monkeypatch,
  ):
    before = _report_ids()
    result, tools, ai = await _read(reader_files, monkeypatch, _holon(2024, scale=2))
    assert _report_ids() == before
    assert result.metadata["outcome"] == "would_replace"
    assert result.metadata["would_replace_report_ids"] == [held["report_id"]]
    assert result.metadata["would_stale_standardized_report_ids"] == [
      held["standardized_id"]
    ]
    assert "report_id" not in result.metadata
    assert held["report_id"] in result.content
    assert "nothing was loaded" in result.content.lower()
    assert "replace_existing" in result.content and "billed" in result.content
    assert ai.calls == 1
    assert result.metadata["reading"]["company"] == COMPANY
    loads = [b for b in tools.named("ingest-report") if not b.get("dry_run")]
    assert [body["replace_existing"] for body in loads] == [False]

  async def test_asked_to_it_replaces_the_report_and_names_what_it_replaced(
    self,
    held,
    reader_files,  # noqa: F811
    monkeypatch,
  ):
    result, _, _ = await _read(
      reader_files, monkeypatch, _holon(2024, scale=2), replace_existing=True
    )
    assert result.metadata["outcome"] == "loaded"
    assert result.metadata["replaced_report_ids"] == [held["report_id"]]
    assert result.metadata["stale_standardized_report_ids"] == [held["standardized_id"]]
    assert held["report_id"] in result.content
    assert held["standardized_id"] in result.content
    now = _report_ids()
    assert held["report_id"] not in now and result.metadata["report_id"] in now

  async def test_another_period_loads_beside_it_and_replaces_nothing(
    self,
    held,
    reader_files,  # noqa: F811
    monkeypatch,
  ):
    before = _report_ids()
    next_year = {**READING, "periods": [{"end": "2025-12-31", "start": "2025-01-01"}]}
    result, _, _ = await _read(reader_files, monkeypatch, _holon(2025), next_year)
    assert result.metadata["outcome"] == "loaded"
    assert result.metadata["replaced_report_ids"] == []
    assert result.metadata["stale_standardized_report_ids"] == []
    assert _report_ids() == before | {result.metadata["report_id"]}

  async def test_the_follow_on_run_is_given_no_leave_the_caller_did_not_give(
    self,
    held,
    stored_reports,
    reader_files,  # noqa: F811
    monkeypatch,
  ):
    queued: list[dict[str, Any]] = []

    async def enqueue(task_type, graph_id, user_id, params=None):
      queued.append(params)
      return {"operation_id": "op_follow_on"}

    import robosystems.worker.client as worker

    monkeypatch.setattr(worker, "enqueue_task", enqueue)
    holon = _holon(2024, scale=2)
    result, _, _ = await _read(
      reader_files,
      monkeypatch,
      holon,
      replace_existing=True,
      standardize={"target_taxonomy_id": held["taxonomy_id"]},
    )
    assert result.metadata["standardize_operation_id"] == "op_follow_on"
    follow_on = queued[0]["context"]
    assert follow_on == {
      "target_taxonomy_id": held["taxonomy_id"],
      "report_id": result.metadata["report_id"],
    }
    stored_reports[result.metadata["report_id"]] = holon
    before = _mappings()
    ai, tools = PlacingModel(PLACED), CommandTools()
    with pytest.raises(ValueError, match=held["mapping_id"]):
      await StandardizeOperator().run(_context(ai, tools, **follow_on))
    assert ai.calls == 0 and _mappings() == before


class TestIngestingAReportByHand:
  def test_a_dry_run_names_what_a_load_would_replace(self, held):
    with extensions_session(GRAPH) as s:
      would = ingest_report(
        s,
        IngestReportRequest(
          entity_id=ISSUER, holon=_holon(2024, scale=2), dry_run=True
        ),
        ANALYST,
        GRAPH,
      )
    assert would.dry_run and would.report_id is None
    assert would.replaced_report_ids == [held["report_id"]]
    assert would.stale_standardized_report_ids == [held["standardized_id"]]
    assert held["report_id"] in _report_ids()

  def test_it_can_be_told_to_leave_a_report_already_held(self, held):
    before = _report_ids()
    body = {"entity_id": ISSUER, "holon": _holon(2024, scale=2)}
    with pytest.raises(Exception, match=held["report_id"]):
      with extensions_session(GRAPH) as s:
        ingest_report(
          s,
          IngestReportRequest.model_validate({**body, "replace_existing": False}),
          ANALYST,
          GRAPH,
        )
    assert _report_ids() == before
    with extensions_session(GRAPH) as s:
      loaded = ingest_report(
        s, IngestReportRequest.model_validate(body), ANALYST, GRAPH
      )
    assert loaded.replaced_report_ids == [held["report_id"]]


# ── one rule, both operators ─────────────────────────────────────────────


@pytest.mark.parametrize(
  "site", ["the mapping", "the standardized report", "the received report"]
)
@pytest.mark.parametrize("asked", [False, True], ids=["by default", "when asked"])
async def test_an_unattended_run_replaces_what_is_held_only_when_asked(
  site,
  asked,
  held,
  reader_files,  # noqa: F811
  monkeypatch,
):
  """The same rule at each place an operator stores over something held: the
  command is told not to replace it unless the request asked, and what was
  replaced comes back in the result."""
  if site == "the received report":
    flags = {"replace_existing": True} if asked else {}
    result, tools, _ = await _read(
      reader_files, monkeypatch, _holon(2024, scale=2), **flags
    )
    stores = [b for b in tools.named("ingest-report") if not b.get("dry_run")]
    kept = held["report_id"] in _report_ids()
    named = result.metadata.get("replaced_report_ids", [])
    leave, was_held = "replace_existing", held["report_id"]
  else:
    if site == "the standardized report":
      # The person changes the reviewed mapping, which makes it a draft; the
      # year's standardized report was still made through the reviewed one.
      _persons_mapping(held["taxonomy_id"], reviewed=False)
    flags = {"replace_reviewed": True} if asked else {}
    try:
      result, tools = await _standardize(held, PlacingModel(PLACED), **flags)
      said = result.metadata
    except ValueError:
      said, tools = {}, CommandTools()
    if site == "the mapping":
      stores = tools.named("set-report-mapping")
      kept = held["mapping_id"] in {m["id"] for m in _mappings()}
      named = [m["mapping_id"] for m in said.get("replaced_mappings", [])]
      was_held = held["mapping_id"]
    else:
      stores = tools.named("standardize-report")
      kept = held["standardized_id"] in _report_ids()
      named = [r["report_id"] for r in said.get("replaced_standardized_reports", [])]
      was_held = held["standardized_id"]
    leave = "replace_reviewed"
  assert kept is not asked
  assert named == ([was_held] if asked else [])
  assert all(body[leave] is asked for body in stores)
  assert bool(stores) is (asked or site == "the received report")


# ── a standardized report made through a reviewed mapping ────────────────


def _standardized_records() -> dict[str, dict[str, Any]]:
  """Each standardized report's own record of how it was made, by its id."""
  with extensions_session(GRAPH) as session:
    return {
      str(report.id): report.metadata_["standardization"]
      for report in session.execute(select(Report)).scalars()
      if "standardization" in (report.metadata_ or {})
    }


class TestAReportMadeThroughAReviewedMappingStands:
  async def test_a_mapping_changed_after_its_review_does_not_open_the_report(
    self, held
  ):
    # Changing a reviewed mapping means setting it again, which makes a draft.
    edited = _persons_mapping(held["taxonomy_id"], reviewed=False)
    before = _report_ids()
    ai, tools = PlacingModel(PLACED), CommandTools()
    with pytest.raises(ValueError) as refusal:
      await StandardizeOperator().run(
        _context(
          ai,
          tools,
          report_id=held["report_id"],
          target_taxonomy_id=held["taxonomy_id"],
        )
      )
    said = str(refusal.value)
    assert held["standardized_id"] in said
    assert f"mapping {held['mapping_id']}, version 1, reviewed" in said
    assert ai.calls == 0 and tools.calls == []
    assert _report_ids() == before
    assert [m["id"] for m in _mappings()] == [edited]

    result, _ = await _standardize(held, PlacingModel(PLACED), replace_reviewed=True)
    assert result.metadata["outcome"] == "stored"
    assert result.metadata["replaced_standardized_reports"] == [
      {
        "report_id": held["standardized_id"],
        "period_end": "2024-12-31",
        "mapping_id": held["mapping_id"],
        "mapping_version": 1,
        "mapping_status": "reviewed",
      }
    ]
    assert f"{held['standardized_id']} (made through mapping" in result.content
    assert "reviewed" in result.content

  async def test_a_framework_of_the_same_name_keeps_its_own_report(
    self, held, stored_reports
  ):
    second = _framework("fx")
    result, _ = await _standardize(
      {"report_id": held["report_id"], "taxonomy_id": second}, PlacingModel(PLACED)
    )
    assert result.metadata["outcome"] == "stored", result.metadata.get("error")
    assert result.metadata["replaced_standardized_reports"] == []
    records = _standardized_records()
    assert records[held["standardized_id"]]["mapping_status"] == "reviewed"
    assert {r["target_taxonomy_id"] for r in records.values()} == {
      held["taxonomy_id"],
      second,
    }
    # Standardized again into the second, it replaces its own and not the first's.
    again, _ = await _standardize(
      {"report_id": held["report_id"], "taxonomy_id": second}, PlacingModel(PLACED)
    )
    assert [
      r["report_id"] for r in again.metadata["replaced_standardized_reports"]
    ] == [result.metadata["standardized_report_id"]]
    assert held["standardized_id"] in _report_ids()

  def test_standardizing_by_hand_can_be_told_to_leave_it_and_is_told_what_it_replaced(
    self, held
  ):
    edited = _persons_mapping(held["taxonomy_id"], reviewed=False)
    body = {"report_id": held["report_id"], "mapping_id": edited}

    def standardize(**more: Any):
      with extensions_session(GRAPH) as session:
        return standardize_report(
          session, StandardizeReportRequest(**body, **more), ANALYST, GRAPH
        )

    for dry_run in (True, False):
      with pytest.raises(StandardizeError, match=held["standardized_id"]):
        standardize(replace_reviewed=False, dry_run=dry_run)
    assert held["standardized_id"] in _report_ids()
    would = standardize(dry_run=True)
    assert would.replaced_report_ids == [held["standardized_id"]]
    assert would.replaced[0].mapping_status == "reviewed"
    stored = standardize()
    assert stored.replaced_report_ids == [held["standardized_id"]]
    assert stored.replaced[0].mapping_id == held["mapping_id"]
    assert held["standardized_id"] not in _report_ids()

  async def test_the_other_years_made_through_a_replaced_mapping_are_named(
    self, held, stored_reports
  ):
    holon = _holon(2025)
    next_year = _receive(holon)
    stored_reports[next_year] = holon
    result, _ = await _standardize(
      {"report_id": next_year, "taxonomy_id": held["taxonomy_id"]},
      PlacingModel(PLACED),
      replace_reviewed=True,
    )
    (replaced,) = result.metadata["replaced_mappings"]
    assert replaced["mapping_id"] == held["mapping_id"]
    assert replaced["standardized_report_ids"] == [held["standardized_id"]]
    assert f"still recording it: {held['standardized_id']}." in result.content


# ── a review recorded while a store is in flight ─────────────────────────


class TestAReviewAndAStoreAtOnce:
  BODY: dict[str, Any] = {"entity_id": ISSUER, **PERSONS_MAPPING}

  def test_a_review_not_yet_committed_is_waited_for_and_then_stands(self, company):
    draft = _persons_mapping(company["taxonomy_id"], reviewed=False)
    body = SetReportMappingRequest.model_validate(
      {
        **self.BODY,
        "target_taxonomy_id": company["taxonomy_id"],
        "replace_reviewed": False,
      }
    )
    out: dict[str, Any] = {}

    def store() -> None:
      try:
        with extensions_session(GRAPH) as session:
          out["stored"] = set_report_mapping(session, body, RUNNER)
      except Exception as exc:
        out["refused"] = exc

    # The reviewer's call has recorded the review and has not yet returned.
    reviewing = extensions_session(GRAPH)
    session = reviewing.__enter__()
    said = review_report_mapping(
      session, ReviewReportMappingRequest(mapping_id=draft, note="Read."), REVIEWER
    )
    storing = threading.Thread(target=store)
    storing.start()
    storing.join(1.5)
    waited = storing.is_alive()
    reviewing.__exit__(None, None, None)
    storing.join(20)
    assert said.status == "reviewed" and waited
    assert isinstance(out.get("refused"), StandardizeError) and draft in str(
      out["refused"]
    )
    (still,) = _mappings()
    assert still["id"] == draft and still["status"] == "reviewed"

  def test_a_review_behind_a_store_is_told_the_mapping_is_gone(self, company):
    draft = _persons_mapping(company["taxonomy_id"], reviewed=False)
    body = SetReportMappingRequest.model_validate(
      {**self.BODY, "target_taxonomy_id": company["taxonomy_id"]}
    )
    out: dict[str, Any] = {}

    def review() -> None:
      try:
        with extensions_session(GRAPH) as session:
          out["reviewed"] = review_report_mapping(
            session, ReviewReportMappingRequest(mapping_id=draft), REVIEWER
          )
      except Exception as exc:
        out["refused"] = exc

    storing = extensions_session(GRAPH)
    session = storing.__enter__()
    stored = set_report_mapping(session, body, RUNNER)
    reviewing = threading.Thread(target=review)
    reviewing.start()
    reviewing.join(1.5)
    waited = reviewing.is_alive()
    storing.__exit__(None, None, None)
    reviewing.join(20)
    assert waited and "reviewed" not in out
    assert isinstance(out.get("refused"), StandardizeError)
    (now,) = _mappings()
    assert now["id"] == stored.mapping_id and now["status"] == "draft"


# ── a run the worker starts again ────────────────────────────────────────


class TestARunStartedAgain:
  async def test_it_names_the_reviewed_mapping_its_first_attempt_replaced(
    self, company
  ):
    reviewed = _persons_mapping(company["taxonomy_id"], reviewed=True)
    asked = {
      "report_id": company["report_id"],
      "target_taxonomy_id": company["taxonomy_id"],
      "replace_reviewed": True,
    }
    first = _context(
      PlacingModel(PLACED),
      StoppedTools("op_run_1", before="standardize-report"),
      **asked,
    )
    with pytest.raises(Killed):
      await StandardizeOperator().run(first)
    (draft,) = _mappings()
    assert draft["id"] != reviewed and draft["status"] == "draft"
    # What the store replaced was on the landed write before the run stopped.
    assert [m["mapping_id"] for m in first.writes[0]["replaced"]] == [reviewed]
    assert first.writes[0]["replaced"][0]["status"] == "reviewed"

    # The same operation again; the model would answer differently this time.
    ai = PlacingModel(DEBT_LEFT_OUT)
    result, tools = await _standardize(
      company, ai, CommandTools("op_run_1"), replace_reviewed=True
    )
    assert ai.calls == 0 and tools.named("set-report-mapping") == []
    assert result.metadata["outcome"] == "stored" and result.metadata["resumed"]
    assert result.metadata["mapping_id"] == draft["id"]
    assert [m["mapping_id"] for m in result.metadata["replaced_mappings"]] == [reviewed]
    assert result.metadata["replaced_mappings"][0]["reviewed_by"] == REVIEWER
    assert reviewed in result.content and "reviewed" in result.content
    assert [m["id"] for m in _mappings()] == [draft["id"]]

  async def test_it_names_the_reviewed_report_its_first_attempt_replaced(self, held):
    asked = {
      "report_id": held["report_id"],
      "target_taxonomy_id": held["taxonomy_id"],
      "replace_reviewed": True,
    }
    first = _context(
      PlacingModel(PLACED),
      StoppedTools("op_run_2", after="standardize-report"),
      **asked,
    )
    with pytest.raises(Killed):
      await StandardizeOperator().run(first)
    assert held["standardized_id"] not in _report_ids()
    result, _ = await _standardize(
      held, PlacingModel(PLACED), CommandTools("op_run_2"), replace_reviewed=True
    )
    assert result.metadata["outcome"] == "stored"
    assert [
      (r["report_id"], r["mapping_status"])
      for r in result.metadata["replaced_standardized_reports"]
    ] == [(held["standardized_id"], "reviewed")]
    assert [m["mapping_id"] for m in result.metadata["replaced_mappings"]] == [
      held["mapping_id"]
    ]
    assert held["standardized_id"] in result.content

  @pytest.mark.parametrize("other", ["op_another_run", None])
  async def test_it_never_takes_another_runs_draft_for_its_own(self, company, other):
    theirs, _ = await _standardize(
      company, PlacingModel(PLACED), CommandTools("op_run_3")
    )
    ai = PlacingModel(PLACED)
    result, tools = await _standardize(company, ai, CommandTools(other))
    assert ai.calls > 0 and "resumed" not in result.metadata
    assert len(tools.named("set-report-mapping")) == 1
    assert [m["mapping_id"] for m in result.metadata["replaced_mappings"]] == [
      theirs.metadata["mapping_id"]
    ]
    assert result.metadata["mapping_id"] != theirs.metadata["mapping_id"]

  async def test_a_reader_run_answers_with_its_own_report_and_queues_what_follows(
    self,
    company,
    reader_files,  # noqa: F811
    monkeypatch,
  ):
    queued: list[dict[str, Any]] = []
    stopping = {"now": True}

    async def enqueue(task_type, graph_id, user_id, params=None):
      if stopping["now"]:
        raise Killed("before the follow-on is queued")
      queued.append(params)
      return {"operation_id": "op_follow_on"}

    import robosystems.worker.client as worker

    monkeypatch.setattr(worker, "enqueue_task", enqueue)
    next_year = {**READING, "periods": [{"end": "2025-12-31", "start": "2025-01-01"}]}
    asked = {"standardize": {"target_taxonomy_id": company["taxonomy_id"]}}
    before = _report_ids()
    with pytest.raises(Killed):
      await _read(
        reader_files,
        monkeypatch,
        _holon(2025),
        next_year,
        CommandTools("op_read_1"),
        **asked,
      )
    (loaded,) = _report_ids() - before

    stopping["now"] = False
    result, tools, ai = await _read(
      reader_files,
      monkeypatch,
      _holon(2025),
      next_year,
      CommandTools("op_read_1"),
      **asked,
    )
    assert ai.calls == 0 and tools.calls == []
    assert result.metadata["outcome"] == "loaded" and result.metadata["resumed"]
    assert result.metadata["report_id"] == loaded
    assert result.metadata["replaced_report_ids"] == []
    assert [q["context"]["report_id"] for q in queued] == [loaded]
    assert _report_ids() == before | {loaded}

  @pytest.mark.parametrize("other", ["op_another_read", None])
  async def test_a_reader_run_never_takes_another_runs_report_for_its_own(
    self,
    held,
    reader_files,  # noqa: F811
    monkeypatch,
    other,
  ):
    next_year = {**READING, "periods": [{"end": "2025-12-31", "start": "2025-01-01"}]}
    theirs, _, _ = await _read(
      reader_files, monkeypatch, _holon(2025), next_year, CommandTools("op_read_2")
    )
    result, _, ai = await _read(
      reader_files, monkeypatch, _holon(2025, scale=2), next_year, CommandTools(other)
    )
    assert ai.calls == 1 and "resumed" not in result.metadata
    assert result.metadata["outcome"] == "would_replace"
    assert result.metadata["would_replace_report_ids"] == [theirs.metadata["report_id"]]
    assert theirs.metadata["report_id"] in _report_ids()

  async def test_a_reader_run_that_replaced_a_report_still_names_it(
    self,
    held,
    reader_files,  # noqa: F811
    monkeypatch,
  ):
    async def enqueue(task_type, graph_id, user_id, params=None):
      raise Killed("before the follow-on is queued")

    import robosystems.worker.client as worker

    monkeypatch.setattr(worker, "enqueue_task", enqueue)
    asked = {
      "replace_existing": True,
      "standardize": {"target_taxonomy_id": held["taxonomy_id"]},
    }
    with pytest.raises(Killed):
      await _read(
        reader_files,
        monkeypatch,
        _holon(2024, scale=2),
        tools=CommandTools("op_read_3"),
        **asked,
      )
    monkeypatch.setattr(worker, "enqueue_task", _queue_nothing)
    result, _, ai = await _read(
      reader_files,
      monkeypatch,
      _holon(2024, scale=2),
      tools=CommandTools("op_read_3"),
      **asked,
    )
    assert ai.calls == 0 and result.metadata["outcome"] == "loaded"
    assert result.metadata["replaced_report_ids"] == [held["report_id"]]
    assert result.metadata["stale_standardized_report_ids"] == [held["standardized_id"]]
    assert held["report_id"] in result.content


async def _queue_nothing(task_type, graph_id, user_id, params=None):
  return {"operation_id": "op_follow_on"}


# ── a review recorded after the report was made ──────────────────────────


def _reads_as(company: dict[str, str]) -> list[tuple[str, str | None]]:
  """The company's standardized report for 2024 as a store would find it:
  its id, and the standing of the mapping it was made through."""
  from robosystems.operations.roboinvestor.commands.standardize import (
    held_standardized_reports,
  )

  with extensions_session(GRAPH) as session:
    return [
      (r.report_id, r.mapping_status)
      for r in held_standardized_reports(
        session, ISSUER, company["taxonomy_id"], date(2024, 12, 31)
      )
    ]


class TestAReviewAfterTheReportWasMade:
  async def test_the_report_stays_reviewed_once_its_mapping_is_changed(self, company):
    # A run's draft and report; a person reads the draft and reviews it.
    first, _ = await _standardize(company, PlacingModel(PLACED), CommandTools("op_a"))
    draft = first.metadata["mapping_id"]
    report = first.metadata["standardized_report_id"]
    assert _reads_as(company) == [(report, "draft")]
    _review(draft)
    assert _reads_as(company) == [(report, "reviewed")]
    # They then change one thing, which makes a new version, a draft.
    edited = _persons_mapping(company["taxonomy_id"], reviewed=False)
    assert _reads_as(company) == [(report, "reviewed")]
    record = _standardized_records()[report]
    assert record["mapping_status"] == "reviewed"
    assert record["mapping_reviewed_by"] == REVIEWER and record["mapping_reviewed_at"]

    ai, tools = PlacingModel(PLACED), CommandTools("op_b")
    with pytest.raises(ValueError) as refusal:
      await _standardize(company, ai, tools)
    said = str(refusal.value)
    assert report in said and f"mapping {draft}, version 1, reviewed" in said
    assert ai.calls == 0 and tools.calls == []
    assert report in _report_ids() and [m["id"] for m in _mappings()] == [edited]

    result, _ = await _standardize(
      company, PlacingModel(PLACED), CommandTools("op_c"), replace_reviewed=True
    )
    assert result.metadata["outcome"] == "stored"
    assert result.metadata["replaced_standardized_reports"] == [
      {
        "report_id": report,
        "period_end": "2024-12-31",
        "mapping_id": draft,
        "mapping_version": 1,
        "mapping_status": "reviewed",
      }
    ]
    assert "version 1, reviewed" in result.content

  async def test_a_review_taken_back_no_longer_keeps_the_report(self, held):
    assert _reads_as(held) == [(held["standardized_id"], "reviewed")]
    with extensions_session(GRAPH) as session:
      review_report_mapping(
        session,
        ReviewReportMappingRequest(mapping_id=held["mapping_id"], status="draft"),
        REVIEWER,
      )
    # The mapping is still held, so its own standing is the answer.
    assert _reads_as(held) == [(held["standardized_id"], "draft")]
    _persons_mapping(held["taxonomy_id"], reviewed=False)
    assert _reads_as(held) == [(held["standardized_id"], "draft")]
    assert _standardized_records()[held["standardized_id"]]["mapping_status"] == "draft"
    result, _ = await _standardize(held, PlacingModel(PLACED))
    assert result.metadata["outcome"] == "stored"
    assert [
      (r["report_id"], r["mapping_status"])
      for r in result.metadata["replaced_standardized_reports"]
    ] == [(held["standardized_id"], "draft")]

  async def test_a_reviewed_report_that_appears_while_a_run_is_asking_is_kept(
    self, company
  ):
    made: dict[str, str] = {}

    def a_person_works_meanwhile(call: int) -> None:
      if call == 2:
        reviewed = _persons_mapping(company["taxonomy_id"], reviewed=True)
        made["report"] = _standardized(company["report_id"], reviewed)
        made["draft"] = _persons_mapping(company["taxonomy_id"], reviewed=False)

    ai = PlacingModel(PLACED, before_answer=a_person_works_meanwhile)
    result, tools = await _standardize(company, ai)
    assert result.metadata["outcome"] == "draft_only"
    assert result.metadata["not_stored_reason"] == "reviewed_report_kept"
    assert result.metadata["kept_standardized_report"]["report_id"] == made["report"]
    assert result.metadata["kept_standardized_report"]["mapping_status"] == "reviewed"
    assert "standardized_report_id" not in result.metadata
    assert made["report"] in _report_ids() and made["report"] in result.content
    # The person's draft was a draft, so the run's draft took its place.
    assert [m["mapping_id"] for m in result.metadata["replaced_mappings"]] == [
      made["draft"]
    ]
    assert [b["replace_reviewed"] for b in tools.named("standardize-report")] == [False]

  async def test_a_run_finishes_with_its_own_draft_though_a_person_has_reviewed_it(
    self, company
  ):
    persons = _persons_mapping(company["taxonomy_id"], reviewed=False)
    asked = {
      "report_id": company["report_id"],
      "target_taxonomy_id": company["taxonomy_id"],
    }
    first = _context(
      PlacingModel(PLACED), StoppedTools("op_d", after="standardize-report"), **asked
    )
    with pytest.raises(Killed):
      await StandardizeOperator().run(first)
    (own,) = _mappings()
    (report,) = [r for r, _ in _reads_as(company)]
    _review(own["id"])

    ai = PlacingModel(PLACED)
    result, tools = await _standardize(company, ai, CommandTools("op_d"))
    assert ai.calls == 0 and tools.named("set-report-mapping") == []
    assert result.metadata["outcome"] == "stored" and result.metadata["resumed"]
    assert [m["mapping_id"] for m in result.metadata["replaced_mappings"]] == [persons]
    (still,) = _mappings()
    assert still["id"] == own["id"] and still["status"] == "reviewed"
    assert report not in _report_ids()
    # Another run finds reviewed work and is refused, as any run is.
    with pytest.raises(ValueError, match=own["id"]):
      await _standardize(company, PlacingModel(PLACED), CommandTools("op_e"))


# ── a store and what it replaces are one decision ────────────────────────


class TestTwoStoresAtOnce:
  @pytest.mark.parametrize("replace_reviewed", [False, True])
  def test_a_store_behind_another_sees_what_the_first_stored(
    self, held, replace_reviewed
  ):
    from robosystems.operations.roboledger.commands.report_import import (
      delete_received_reports,
    )

    with extensions_session(GRAPH) as session:
      delete_received_reports(session, [held["standardized_id"]], ANALYST)
    body = {"report_id": held["report_id"], "mapping_id": held["mapping_id"]}
    out: dict[str, Any] = {}

    def second() -> None:
      try:
        with extensions_session(GRAPH) as session:
          out["stored"] = standardize_report(
            session,
            StandardizeReportRequest(**body, replace_reviewed=replace_reviewed),
            RUNNER,
            GRAPH,
          )
      except Exception as exc:
        out["refused"] = exc

    # A person's store through the reviewed mapping has not yet returned.
    storing = extensions_session(GRAPH)
    session = storing.__enter__()
    theirs = standardize_report(
      session, StandardizeReportRequest(**body), REVIEWER, GRAPH
    )
    behind = threading.Thread(target=second)
    behind.start()
    behind.join(2)
    waited = behind.is_alive()
    storing.__exit__(None, None, None)
    behind.join(30)
    assert waited and theirs.replaced_report_ids == []
    if replace_reviewed:
      assert out["stored"].replaced_report_ids == [theirs.report_id]
      assert out["stored"].replaced[0].mapping_status == "reviewed"
      assert _reads_as(held) == [(out["stored"].report_id, "reviewed")]
    else:
      assert isinstance(out.get("refused"), StandardizeError)
      assert str(theirs.report_id) in str(out["refused"])
      assert _reads_as(held) == [(theirs.report_id, "reviewed")]


# ── a framework whose name another taxonomy takes ────────────────────────


def test_a_report_under_the_plain_kind_is_replaced_once_a_namesake_exists(held):
  def kinds() -> dict[str, str]:
    with extensions_session(GRAPH) as session:
      return {
        str(r.id): r.metadata_["import"]["kind"]
        for r in session.execute(select(Report)).scalars()
        if (r.metadata_ or {}).get("standardization", {}).get("target_taxonomy_id")
        == held["taxonomy_id"]
      }

  assert kinds() == {held["standardized_id"]: "Standardized: House framework 1"}
  _framework("fx")
  with extensions_session(GRAPH) as session:
    again = standardize_report(
      session,
      StandardizeReportRequest(
        report_id=held["report_id"], mapping_id=held["mapping_id"]
      ),
      ANALYST,
      GRAPH,
    )
  assert again.replaced_report_ids == [held["standardized_id"]]
  assert again.replaced[0].mapping_status == "reviewed"
  assert kinds() == {
    str(again.report_id): f"Standardized: House framework 1 ({held['taxonomy_id']})"
  }
