"""StandardizeOperator: a received report mapped into a fund's framework.

Code drives the run. The model is asked one typed question a statement, more
than once, and only what every run agrees on settles; the calculation trees
give the signs; the platform's own dry run decides whether anything is stored.
What the run could not settle is written on the draft mapping for a reviewer.
The operator never reviews a mapping, accepts an adjustment or disposes of a
check.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import date
from typing import Any

from robosystems.operations.operators.ai_client import AIMessage
from robosystems.operations.operators.base import (
  ExecutionProfile,
  GraphScope,
  Operator,
  OperatorCapability,
  OperatorMode,
  OperatorResult,
  OperatorSpec,
)
from robosystems.operations.operators.implementations.standardize.asking import (
  ANSWER_TOOL,
  SYSTEM,
  answer_tool,
  build_user,
  line_options,
  read_picks,
)
from robosystems.operations.operators.implementations.standardize.framework import (
  Framework,
  load_framework,
)
from robosystems.operations.operators.operator_context import OperatorContext
from robosystems.operations.operators.operator_registry import register_operator
from robosystems.operations.standardization import (
  Decision,
  ReportLine,
  face_lines,
  face_spans,
  option_name,
  resolve,
)
from robosystems.operations.standardization.agreement import Pick, agree
from robosystems.operations.standardization.mapping import Drafted, draft

logger = logging.getLogger(__name__)

OPERATOR_TYPE = "standardize"
SUGGESTED_BY = "standardize-operator"
DEFAULT_RUNS = 3
MAX_RUNS = 5
# A fiscal year of 52 or 53 weeks, with room for a date a day either side.
_LONGEST_YEAR = 372
_STATEMENTS = ("income", "balance", "cashflow")
_NOTE_LIMIT = 20


class StandardizeRunError(ValueError):
  """The run cannot start or cannot go on; the message is for the caller."""


@dataclass(frozen=True)
class _Request:
  report_id: str
  taxonomy_id: str
  runs: int
  rules: str | None
  rules_document_id: str | None
  memories: tuple[str, ...]
  period_end: date | None
  period_start: date | None
  face_sections: tuple[str, ...]
  model: str | None
  max_credits: float | None
  store: bool


@dataclass(frozen=True)
class _Loaded:
  company: str
  entity_id: str
  period_end: date
  framework: Framework


def _request(extra: dict[str, Any]) -> _Request:
  report_id = extra.get("report_id")
  taxonomy_id = extra.get("target_taxonomy_id")
  if not isinstance(report_id, str) or not isinstance(taxonomy_id, str):
    raise StandardizeRunError(
      "context needs `report_id` (a received report) and `target_taxonomy_id` "
      "(the framework it is mapped into)."
    )
  runs = extra.get("runs", DEFAULT_RUNS)
  if not isinstance(runs, int) or isinstance(runs, bool) or not 1 <= runs <= MAX_RUNS:
    raise StandardizeRunError(f"`runs` is a whole number from 1 to {MAX_RUNS}.")

  def day(name: str) -> date | None:
    raw = extra.get(name)
    if raw is None:
      return None
    try:
      return date.fromisoformat(str(raw))
    except ValueError as exc:
      raise StandardizeRunError(f"`{name}` is a date, as YYYY-MM-DD.") from exc

  ceiling = extra.get("max_credits")
  memories = extra.get("memories") or []
  sections = extra.get("face_sections") or []
  return _Request(
    report_id=report_id,
    taxonomy_id=taxonomy_id,
    runs=runs,
    rules=extra.get("rules") if isinstance(extra.get("rules"), str) else None,
    rules_document_id=extra.get("rules_document_id")
    if isinstance(extra.get("rules_document_id"), str)
    else None,
    memories=tuple(str(m) for m in memories if m) if isinstance(memories, list) else (),
    period_end=day("period_end"),
    period_start=day("period_start"),
    face_sections=tuple(str(s) for s in sections) if isinstance(sections, list) else (),
    model=extra.get("model") if isinstance(extra.get("model"), str) else None,
    max_credits=float(ceiling) if isinstance(ceiling, (int, float)) else None,
    store=extra.get("store", True) is not False,
  )


def _load(graph_id: str, request: _Request) -> _Loaded:
  from robosystems.db.extensions import extensions_session
  from robosystems.models.extensions import Report
  from robosystems.models.extensions.entity import Entity

  with extensions_session(graph_id) as session:
    report = session.get(Report, request.report_id)
    if report is None or not report.entity_id:
      raise StandardizeRunError(
        f"Report '{request.report_id}' is not a report on an entity here."
      )
    entity = session.get(Entity, report.entity_id)
    period_end = request.period_end or report.period_end
    if entity is None or period_end is None:
      raise StandardizeRunError(
        f"Report '{request.report_id}' has no entity or no period end; give "
        "`period_end`."
      )
    return _Loaded(
      company=entity.name,
      entity_id=str(entity.id),
      period_end=period_end,
      framework=load_framework(session, request.taxonomy_id),
    )


def _period_start(model: Any, period_end: date) -> date | None:
  """The start of the longest period up to a fiscal year that the report
  states a flow for, ending on ``period_end``."""
  starts = {
    start
    for spans in face_spans(model, period_end).values()
    for start in spans
    if 0 < (period_end - start).days <= _LONGEST_YEAR
  }
  return min(starts) if starts else None


def _unwrap(answer: Any) -> dict[str, Any]:
  """A tool's answer as its result. Raises ``StandardizeRunError`` for a
  refusal, with what the platform said."""
  if not isinstance(answer, dict):
    raise StandardizeRunError(f"unexpected tool answer: {str(answer)[:300]}")
  if answer.get("error"):
    detail = answer.get("message") or answer.get("detail") or answer["error"]
    raise StandardizeRunError(str(detail)[:1500])
  result = answer.get("result", answer)
  return result if isinstance(result, dict) else answer


def _failing(result: dict[str, Any]) -> list[str]:
  out = [
    f"{check.get('check')}: {check.get('detail')}"
    for check in result.get("checks", [])
    if not check.get("ok")
  ]
  return out + [f"problem: {problem}" for problem in result.get("problems", [])]


@register_operator(OPERATOR_TYPE)
class StandardizeOperator(Operator):
  spec = OperatorSpec(
    name="Standardization Operator",
    description=(
      "Maps a received report into a framework held in the graph and "
      "standardizes it: a draft mapping, the standardized report when its "
      "checks hold, and the lines left for a reviewer"
    ),
    capabilities=[OperatorCapability.FINANCIAL_ANALYSIS],
    version="0.1.0",
    requires_credits=True,
    supported_modes=[OperatorMode.EXTENDED],
    graph_scope=GraphScope(schema_extension="roboinvestor"),
    execution_profile={
      OperatorMode.EXTENDED: ExecutionProfile(
        min_time=30, max_time=900, avg_time=180, tool_calls=4
      ),
    },
  )

  def can_handle(self, query: str, context: dict[str, Any] | None = None) -> float:
    # Chosen by name only: it writes, and it needs a report and a framework.
    return 0.0

  async def run(self, ctx: OperatorContext) -> OperatorResult:
    """A run that cannot be made (no such report or framework, a report that
    cannot be read, a draft the platform refuses) raises, so its operation is
    recorded as failed with the reason. A run that was made ends as completed,
    and ``outcome`` says how: ``stored`` (the standardized report is stored),
    ``draft_only`` (the draft mapping is stored; a check failed or the rest
    could not run), ``not_stored`` (``store`` was off) or ``stopped``."""
    try:
      return await self._run(ctx)
    except StandardizeRunError as exc:
      # A plain ValueError is the one error whose message a failed operation
      # shows its caller, and these messages are written for the caller.
      raise ValueError(str(exc)) from exc

  async def _run(self, ctx: OperatorContext) -> OperatorResult:
    from robosystems.operations.roboinvestor.commands.standardize import (
      StandardizeError,
    )
    from robosystems.operations.roboledger.views.information_blocks import (
      load_report_model,
    )

    request = _request(ctx.extra)
    await ctx.progress.report("Loading the report and the framework", percent=2)
    try:
      loaded = await asyncio.to_thread(_load, ctx.graph_id, request)
    except StandardizeError as exc:
      raise StandardizeRunError(str(exc)) from exc
    try:
      model, _ = await load_report_model(ctx.graph_id, request.report_id)
    except Exception as exc:
      logger.warning("Report %s not read whole: %s", request.report_id, exc)
      raise StandardizeRunError(
        "The report could not be read whole: its stored publication is missing "
        "or cannot be read. Have it ingested again."
      ) from exc
    period_start = request.period_start or _period_start(model, loaded.period_end)
    lines = await asyncio.to_thread(face_lines, model, loaded.period_end, period_start)
    if not lines:
      raise StandardizeRunError(
        f"The report states no face line for the period ending {loaded.period_end}."
      )
    rules = request.rules
    if rules is None and request.rules_document_id:
      document = _unwrap(
        await ctx.tools.call_tool(
          "get-document",
          {"document_id": request.rules_document_id},
          return_raw=True,
        )
      )
      rules = (
        document.get("content") if isinstance(document.get("content"), str) else None
      )

    framework = loaded.framework
    decisions: dict[str, dict[str, Decision]] = {}
    stated: dict[str, dict[str, str]] = {}
    split: dict[str, dict[str, tuple[Pick | None, ...]]] = {}
    asked = 0
    unanswered = 0
    stopped: str | None = None
    statements = [
      s
      for s in _STATEMENTS
      if any(line.statement == s for line in lines)
      and any(at == s for at in framework.lines.values())
    ]
    total_calls = len(statements) * request.runs
    for statement in statements:
      rows = [line for line in lines if line.statement == statement]
      runs: list[dict[str, Pick]] = []
      for _ in range(request.runs):
        if await ctx.progress.is_cancelled():
          stopped = "cancelled"
          break
        if (
          request.max_credits is not None
          and getattr(ctx.ai, "total_credits", 0.0) >= request.max_credits
        ):
          stopped = "credit ceiling reached"
          break
        picks = await self._ask(
          ctx, request, loaded.company, statement, rows, framework, rules
        )
        if not picks:
          unanswered += 1
        runs.append(picks)
        asked += 1
        await ctx.progress.report(
          f"Asked {asked} of {total_calls} ({statement})",
          percent=5 + 75 * asked / max(total_calls, 1),
        )
      if stopped:
        break
      agreed = agree(rows, runs)
      decisions[statement] = resolve(
        rows, agreed.answers, additive=statement in framework.target.additive
      )
      stated[statement] = agreed.totals
      split[statement] = agreed.split
    if stopped:
      return OperatorResult(
        content=f"Standardization stopped ({stopped}) after {asked} model calls; "
        "nothing was stored.",
        metadata={
          "outcome": "stopped",
          "stop_reason": stopped,
          "cancelled": stopped == "cancelled",
          "model_calls": asked,
        },
      )

    drafted = draft(
      [line for line in lines if line.statement in statements],
      decisions,
      framework.lines,
      framework.computed,
      framework.target.additive,
      stated,
      split,
      framework.outflows,
    )
    metadata: dict[str, Any] = {
      "report_id": request.report_id,
      "entity_id": loaded.entity_id,
      "target_taxonomy_id": framework.taxonomy_id,
      "period_start": period_start.isoformat() if period_start else None,
      "period_end": loaded.period_end.isoformat(),
      "runs": request.runs,
      "model_calls": asked,
      # Calls that came back with no readable answer: a statement left
      # unsettled by these was not a disagreement.
      "unanswered_calls": unanswered,
      "face_lines": len(lines),
      "placed": sum(len(rule.terms) for rule in drafted.rules),
      "ties": len(drafted.ties),
      "widened_ties": list(drafted.widened),
      "unsettled": [
        {
          "line": u.line,
          "label": u.label,
          "statement": u.statement,
          "value": u.value,
          "reason": u.reason,
          "picks": list(u.picks),
        }
        for u in drafted.unsettled
      ],
    }
    if not request.store:
      metadata["mapping"] = _body(loaded.entity_id, framework.taxonomy_id, drafted)
      metadata["outcome"] = "not_stored"
      return OperatorResult(
        content=_summary(loaded.company, drafted, None, None), metadata=metadata
      )

    await ctx.progress.report("Storing the draft mapping", percent=85)
    mapping = _unwrap(
      await ctx.tools.call_tool(
        "set-report-mapping",
        _body(loaded.entity_id, framework.taxonomy_id, drafted),
        return_raw=True,
      )
    )
    ctx.writes.append(
      {"tool": "set-report-mapping", "mapping_id": mapping.get("mapping_id")}
    )
    metadata["mapping_id"] = mapping.get("mapping_id")
    metadata["mapping_version"] = mapping.get("version")
    standardize: dict[str, Any] = {
      "report_id": request.report_id,
      "mapping_id": mapping["mapping_id"],
      "period_end": loaded.period_end.isoformat(),
      "all_periods": True,
    }
    if period_start:
      standardize["period_start"] = period_start.isoformat()
    if request.face_sections:
      standardize["face_sections"] = list(request.face_sections)
    # The draft is stored by now. Whatever stops the rest, the caller is told
    # where the draft is, so a run is never reported failed with a mapping it
    # does not name.
    stored: dict[str, Any] | None = None
    try:
      await ctx.progress.report("Checking the mapping", percent=90)
      checked = _unwrap(
        await ctx.tools.call_tool(
          "standardize-report", {**standardize, "dry_run": True}, return_raw=True
        )
      )
      failing = _failing(checked)
      metadata["checks"] = len(checked.get("checks", []))
      metadata["checks_held"] = checked.get("checks_held", 0)
      metadata["failing"] = failing
      metadata["outcome"] = "draft_only"
      metadata["left"] = [
        {k: v.get(k) for k in ("element", "name", "value", "is_total")}
        for v in checked.get("left", [])
      ]
      if not failing:
        await ctx.progress.report("Storing the standardized report", percent=95)
        stored = _unwrap(
          await ctx.tools.call_tool("standardize-report", standardize, return_raw=True)
        )
        ctx.writes.append(
          {"tool": "standardize-report", "report_id": stored.get("report_id")}
        )
        metadata["standardized_report_id"] = stored.get("report_id")
        metadata["outcome"] = "stored"
    except Exception as exc:
      logger.warning(
        "Standardization of %s stopped after the draft was stored: %s",
        ctx.graph_id,
        exc,
      )
      metadata["error"] = str(exc)[:1500]
      metadata["outcome"] = "draft_only"
      return OperatorResult(
        content=(
          f"{loaded.company}: draft mapping stored as {mapping.get('mapping_id')}; "
          f"it could not be checked or standardized: {str(exc)[:500]}"
        ),
        metadata=metadata,
        tools_called=[w["tool"] for w in ctx.writes],
      )
    await self._reflect(ctx, loaded.company, framework, drafted, failing)
    return OperatorResult(
      content=_summary(loaded.company, drafted, checked, stored),
      metadata=metadata,
      tools_called=[w["tool"] for w in ctx.writes],
    )

  async def _ask(
    self,
    ctx: OperatorContext,
    request: _Request,
    company: str,
    statement: str,
    rows: list[ReportLine],
    framework: Framework,
    rules: str | None,
  ) -> dict[str, Pick]:
    """One run of one statement's question. An answer that cannot be read is
    an empty run: every line then counts as not agreed."""
    by_qname = {line.id: line for line in framework.target.lines_of(statement)}
    target_lines = {q: (line.label, line.definition) for q, line in by_qname.items()}
    totals = framework.totals.get(statement, {})
    by_line = line_options(target_lines)
    by_total = {option_name(qname): qname for qname in totals}
    response = await ctx.ai.create_message(
      messages=[
        AIMessage(
          role="user",
          content=build_user(
            company,
            rows[0].statement_name or statement,
            rows,
            target_lines,
            totals,
            rules,
            request.memories,
          ),
        )
      ],
      system=SYSTEM,
      max_tokens=16000,
      # Agreement means something only between independent answers.
      temperature=1.0,
      model=request.model,
      operator_type=OPERATOR_TYPE,
      operation_description=f"Standardization: place {statement} lines",
      tools=[answer_tool(len(rows), list(by_line), list(by_total))],
    )
    for call in response.tool_calls:
      if call.name == ANSWER_TOOL:
        return read_picks(call.input, rows, by_line, by_total)
    logger.warning(
      "Standardization run gave no answer for %s on %s (stop: %s)",
      statement,
      ctx.graph_id,
      response.stop_reason,
    )
    return {}

  async def _reflect(
    self,
    ctx: OperatorContext,
    company: str,
    framework: Framework,
    drafted: Drafted,
    failing: list[str],
  ) -> None:
    """Leave the fund a note of what this pass could not settle. A note, never
    a rule: the rules document is a person's to change."""
    if not drafted.unsettled and not failing:
      return
    parts = [
      f"{company}, {framework.target.name}: an unreviewed first pass by the "
      "standardization operator, not a ruling."
    ]
    if drafted.unsettled:
      named = "; ".join(
        f'"{u.label}" ({u.reason})' for u in drafted.unsettled[:_NOTE_LIMIT]
      )
      parts.append(f"Lines it left for a person: {named}.")
    if failing:
      parts.append(
        "Checks that did not hold: " + "; ".join(failing[:_NOTE_LIMIT]) + "."
      )
    try:
      await ctx.tools.call_tool(
        "remember",
        {
          "text": " ".join(parts)[:4000],
          "memory_type": "note",
          "tags": ["standardization", "first-pass"],
        },
        return_raw=True,
      )
      ctx.writes.append({"tool": "remember"})
    except Exception as exc:
      logger.warning("Standardization note not stored for %s: %s", ctx.graph_id, exc)


def _body(entity_id: str, taxonomy_id: str, drafted: Drafted) -> dict[str, Any]:
  rules: list[dict[str, Any]] = []
  for rule in drafted.rules:
    row: dict[str, Any] = {
      "target": rule.target,
      "terms": [
        {"element": element, "weight": weight} for element, weight in rule.terms
      ],
    }
    if rule.absent:
      row["absent"] = rule.absent
    if rule.note:
      row["note"] = rule.note[:2000]
    rules.append(row)
  return {
    "entity_id": entity_id,
    "target_taxonomy_id": taxonomy_id,
    "rules": rules,
    "ties": [
      {
        "target": tie.target,
        "reported": [{"element": e, "weight": w} for e, w in tie.reported],
      }
      for tie in drafted.ties
    ],
    "suggested_by": SUGGESTED_BY,
  }


def _summary(
  company: str,
  drafted: Drafted,
  checked: dict[str, Any] | None,
  stored: dict[str, Any] | None,
) -> str:
  placed = sum(len(rule.terms) for rule in drafted.rules)
  text = (
    f"{company}: {placed} lines placed, {len(drafted.ties)} totals tied, "
    f"{len(drafted.unsettled)} left for a reviewer."
  )
  if checked is None:
    return text + " Nothing stored (store was off)."
  failing = _failing(checked)
  text += f" Draft mapping stored; {checked.get('checks_held', 0)} of "
  text += f"{len(checked.get('checks', []))} checks hold."
  if stored and stored.get("report_id"):
    return text + f" Standardized report stored as {stored['report_id']}."
  return text + f" No standardized report stored: {'; '.join(failing[:5])}"
