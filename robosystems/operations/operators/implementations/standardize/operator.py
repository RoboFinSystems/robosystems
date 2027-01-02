"""StandardizeOperator: a received report mapped into a fund's framework.

Code drives the run. The model is asked one typed question a statement, more
than once, and only what every run agrees on settles; the calculation trees
give the signs; the platform's own dry run decides whether anything is stored.
What the run could not settle is written on the draft mapping for a reviewer.
The operator never reviews a mapping, accepts an adjustment or disposes of a
check, and it never stores over a mapping a person has reviewed, or over a
standardized report made through one, unless its request says to. Whatever a
run replaces, its result names, and a run started again after its worker
stopped finishes with the draft its first attempt stored.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Collection
from dataclasses import dataclass
from datetime import date
from typing import Any

from robosystems.models.api.extensions.investor import (
  ReplacedStandardizedReport,
  ReportMappingRef,
)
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
  LEFTOVER_SYSTEM,
  NOTES_SYSTEM,
  SYSTEM,
  answer_tool,
  build_user,
  describe_total,
  line_options,
  read_picks,
)
from robosystems.operations.operators.implementations.standardize.framework import (
  Framework,
  load_framework,
)
from robosystems.operations.operators.operator_context import OperatorContext
from robosystems.operations.operators.operator_registry import register_operator
from robosystems.operations.roboinvestor.commands.standardize import (
  HeldMapping,
  describe_mapping,
  describe_standardized,
)
from robosystems.operations.standardization import (
  Decision,
  Override,
  ReportLine,
  face_lines,
  face_spans,
  option_name,
  resolve,
)
from robosystems.operations.standardization.agreement import Pick, agree
from robosystems.operations.standardization.leftover import leftovers
from robosystems.operations.standardization.mapping import Drafted, Unsettled, draft
from robosystems.operations.standardization.note_lines import note_lines
from robosystems.operations.standardization.place import SUBTOTAL, UNPLACED, place
from robosystems.operations.standardization.styles import StyleError, load_style

logger = logging.getLogger(__name__)

OPERATOR_TYPE = "standardize"
SUGGESTED_BY = "standardize-operator"
DEFAULT_RUNS = 3
# The namespaces a filed report's standard lines carry. A report with none of
# them on a statement names its lines itself, as one read from a page does.
_STANDARD_PREFIXES = frozenset({"us-gaap", "ifrs-full", "srt", "dei"})
AGREE_ALL = "all"
AGREE_MAJORITY = "majority"
MAX_RUNS = 5
# A fiscal year of 52 or 53 weeks, with room for a date a day either side.
_LONGEST_YEAR = 372
_STATEMENTS = ("income", "balance", "cashflow")
_NOTE_LIMIT = 20
# How `set-report-mapping` answers when told not to replace a reviewed mapping
# and the company has one, and how `standardize-report` answers when told not
# to replace a standardized report made through one.
REVIEWED_MAPPING_KEPT = "reviewed_mapping"
REVIEWED_REPORT_KEPT = "reviewed_report"
_STORE_ATTEMPTS = 3
_WARNINGS_SAID = 3
_LEFT_SAID = 5


def _pick_text(pick: Pick | None) -> str:
  if pick is None:
    return "no answer"
  return "none" if pick.kind == "none" else f"{pick.kind} {pick.target}"


class StandardizeRunError(ValueError):
  """The run cannot start or cannot go on; the message is for the caller."""


@dataclass(frozen=True)
class _Request:
  report_id: str
  taxonomy_id: str
  runs: int
  # "all": a line settles only where every run agrees. "majority": where more
  # than half do.
  agreement: str
  # Whether a framework line the face leaves empty is offered the report's
  # figures from outside the statements.
  from_notes: bool
  rules: str | None
  rules_document_id: str | None
  memories: tuple[str, ...]
  period_end: date | None
  period_start: date | None
  face_sections: tuple[str, ...]
  model: str | None
  max_credits: float | None
  store: bool
  replace_reviewed: bool


@dataclass(frozen=True)
class _Loaded:
  company: str
  entity_id: str
  period_end: date
  framework: Framework
  # The company's mapping for the framework as the run found it, and the
  # standardized report for the period that a store would replace.
  held: tuple[HeldMapping, ...] = ()
  standardized: tuple[ReplacedStandardizedReport, ...] = ()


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
  agreement = extra.get("agreement", AGREE_ALL)
  if agreement not in (AGREE_ALL, AGREE_MAJORITY):
    raise StandardizeRunError(f"`agreement` is `{AGREE_ALL}` or `{AGREE_MAJORITY}`.")

  def day(name: str) -> date | None:
    raw = extra.get(name)
    if raw is None:
      return None
    try:
      return date.fromisoformat(str(raw))
    except ValueError as exc:
      raise StandardizeRunError(f"`{name}` is a date, as YYYY-MM-DD.") from exc

  from_notes = extra.get("from_notes", False)
  if not isinstance(from_notes, bool):
    raise StandardizeRunError("`from_notes` is true or false.")
  replace_reviewed = extra.get("replace_reviewed", False)
  if not isinstance(replace_reviewed, bool):
    raise StandardizeRunError("`replace_reviewed` is true or false.")
  ceiling = extra.get("max_credits")
  memories = extra.get("memories") or []
  sections = extra.get("face_sections") or []
  return _Request(
    report_id=report_id,
    taxonomy_id=taxonomy_id,
    runs=runs,
    agreement=agreement,
    from_notes=from_notes,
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
    replace_reviewed=replace_reviewed,
  )


def _load(graph_id: str, request: _Request) -> _Loaded:
  from robosystems.db.extensions import extensions_session
  from robosystems.models.extensions import Report
  from robosystems.models.extensions.entity import Entity
  from robosystems.operations.roboinvestor.commands.standardize import (
    held_report_mappings,
    held_standardized_reports,
  )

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
    framework = load_framework(session, request.taxonomy_id)
    return _Loaded(
      company=entity.name,
      entity_id=str(entity.id),
      period_end=period_end,
      framework=framework,
      held=tuple(held_report_mappings(session, str(entity.id), framework.taxonomy_id)),
      standardized=tuple(
        held_standardized_reports(
          session, str(entity.id), framework.taxonomy_id, period_end
        )
      ),
    )


def _held(graph_id: str, loaded: _Loaded) -> tuple[HeldMapping, ...]:
  """The company's mapping for the framework as it stands now."""
  from robosystems.db.extensions import extensions_session
  from robosystems.operations.roboinvestor.commands.standardize import (
    held_report_mappings,
  )

  with extensions_session(graph_id) as session:
    return tuple(
      held_report_mappings(session, loaded.entity_id, loaded.framework.taxonomy_id)
    )


def _held_standardized(
  graph_id: str, loaded: _Loaded
) -> tuple[ReplacedStandardizedReport, ...]:
  """The standardized report a store would replace, as it stands now."""
  from robosystems.db.extensions import extensions_session
  from robosystems.operations.roboinvestor.commands.standardize import (
    held_standardized_reports,
  )

  with extensions_session(graph_id) as session:
    return tuple(
      held_standardized_reports(
        session, loaded.entity_id, loaded.framework.taxonomy_id, loaded.period_end
      )
    )


def _anchored(
  lines: list[ReportLine], statement: str, framework: Framework
) -> dict[str, Pick]:
  """The lines of one statement the framework anchors, each as the pick a run
  would have made. Only a line the report states under an element of its own:
  a second line on an element, stated by member, is a question."""
  anchors = framework.anchors.get(statement, {})
  totals = framework.totals.get(statement, {})
  out: dict[str, Pick] = {}
  for line in lines:
    if line.statement != statement or line.element or line.adjusted:
      continue
    target = anchors.get(line.name)
    if target:
      out[line.name] = Pick("total" if target in totals else "line", target)
  return out


def _reviewed(held: tuple[HeldMapping, ...]) -> ReportMappingRef | None:
  return next((m.ref for m in held if m.ref.status == "reviewed"), None)


def _reviewed_report(
  held: tuple[ReplacedStandardizedReport, ...],
) -> ReplacedStandardizedReport | None:
  return next((r for r in held if r.mapping_status == "reviewed"), None)


def _named(mapping: ReportMappingRef | dict[str, Any]) -> str:
  return describe_mapping(ReportMappingRef.model_validate(mapping))


def _named_report(report: ReplacedStandardizedReport | dict[str, Any]) -> str:
  return describe_standardized(ReplacedStandardizedReport.model_validate(report))


def _is(answer: Any, refusal: str) -> bool:
  return isinstance(answer, dict) and answer.get("error") == refusal


def _rehearse(
  graph_id: str,
  user_id: str,
  request: _Request,
  loaded: _Loaded,
  body: dict[str, Any],
  period_start: date | None,
) -> dict[str, Any]:
  """The checks the draft would get, with nothing stored."""
  from robosystems.db.extensions import extensions_session
  from robosystems.models.api.extensions.investor import SetReportMappingRequest
  from robosystems.operations.roboinvestor.commands.standardize import (
    StandardizeError,
    rehearse_report_mapping,
  )

  try:
    with extensions_session(graph_id) as session:
      return rehearse_report_mapping(
        session,
        SetReportMappingRequest.model_validate(body),
        request.report_id,
        user_id,
        graph_id,
        period_end=loaded.period_end,
        period_start=period_start,
        face_sections=list(request.face_sections),
      ).model_dump(mode="json")
  except StandardizeError as exc:
    raise StandardizeRunError(str(exc)[:1500]) from exc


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
      "checks hold, and the lines left for a reviewer. A company whose "
      "mapping a person has reviewed is standardized through that mapping, "
      "with no model call. A reviewed mapping, and a standardized report made "
      "through one, are kept unless `replace_reviewed` is set, and the result "
      "names whatever was replaced"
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
    cannot be read, a draft the platform refuses, or a company whose
    standardized report for the period was made through a reviewed mapping,
    when the request does not say to replace it)
    raises, so its operation is recorded as failed with the reason. A run
    that was made ends as completed, and ``outcome`` says how: ``stored``
    (the standardized report is stored), ``draft_only`` (the draft mapping is
    stored; a check failed, the rest could not run, or a standardized report
    made through a reviewed mapping was kept: ``kept_standardized_report``
    names it), ``not_stored`` (``store`` was off, or a reviewed mapping was
    kept: ``kept_mapping`` names it) or ``stopped``.

    A company whose mapping has been reviewed is standardized through it and
    the model is not asked (``reviewed_mapping_used``), unless the request
    replaces reviewed work or stores nothing.

    A run requeued after its worker died is the same operation. Where its
    earlier attempt had stored the draft, it finishes with that draft and
    does not ask the model again, and it names what that attempt replaced."""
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
    # A draft this same operation stored is an earlier attempt's, never
    # another run's: the command records the run that stored it.
    own = next(
      (m for m in loaded.held if ctx.operation_id and m.run_id == ctx.operation_id),
      None,
    )
    through = None
    if request.store and own is None and not request.replace_reviewed:
      # A run with a draft of its own already stored is finished with it
      # instead, whoever has reviewed that draft since.
      through = _reviewed(loaded.held)
      if through is None:
        # Known from the request alone, so said before anything is spent.
        _refuse_reviewed_report(loaded, _reviewed_report(loaded.standardized))
    try:
      model, _ = await load_report_model(ctx.graph_id, request.report_id)
    except Exception as exc:
      logger.warning("Report %s not read whole: %s", request.report_id, exc)
      raise StandardizeRunError(
        "The report could not be read whole: its stored publication is missing "
        "or cannot be read. Have it ingested again."
      ) from exc
    period_start = request.period_start or _period_start(model, loaded.period_end)
    if own is not None and request.store:
      return await self._resume(ctx, request, loaded, own, period_start)
    if through is not None:
      return await self._through_reviewed(ctx, request, loaded, through, period_start)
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
    if framework.style is not None:
      return await self._run_style(ctx, request, loaded, lines, rules, period_start)
    decisions: dict[str, dict[str, Decision]] = {}
    stated: dict[str, dict[str, str]] = {}
    split: dict[str, dict[str, tuple[Pick | None, ...]]] = {}
    outvoted: list[dict[str, Any]] = []
    from_notes: list[dict[str, Any]] = []
    asked = 0
    unanswered = 0
    stopped: str | None = None
    statements = [
      s
      for s in _STATEMENTS
      if any(line.statement == s for line in lines)
      and any(at == s for at in framework.lines.values())
    ]
    # A line the framework anchors is placed by code, the same in every run;
    # a model is asked about the rest.
    anchored = {s: _anchored(lines, s, framework) for s in statements}
    asking = {
      s: [
        line for line in lines if line.statement == s and line.name not in anchored[s]
      ]
      for s in statements
    }
    total_calls = sum(1 for s in statements if asking[s]) * request.runs
    for statement in statements:
      rows = [line for line in lines if line.statement == statement]
      runs: list[dict[str, Pick]] = []
      for _ in range(request.runs):
        if not asking[statement]:
          runs.append(dict(anchored[statement]))
          continue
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
          ctx, request, loaded.company, statement, asking[statement], framework, rules
        )
        if not picks:
          unanswered += 1
        runs.append(anchored[statement] | picks)
        asked += 1
        if getattr(ctx.ai, "last_call_unbilled", False) is True:
          # Answers that could not be paid for are not stored.
          stopped = "a model call could not be billed"
          break
        await ctx.progress.report(
          f"Asked {asked} of {total_calls} ({statement})",
          percent=5 + 75 * asked / max(total_calls, 1),
        )
      if stopped:
        break
      # Every run asked counts, answered or not: a call that came back empty
      # is a run that did not agree.
      needed = len(runs) // 2 + 1 if request.agreement == AGREE_MAJORITY else None
      agreed = agree(rows, runs, needed)
      outvoted += [
        {
          "line": name,
          "statement": statement,
          "picks": [_pick_text(pick) for pick in picks],
        }
        for name, picks in agreed.outvoted.items()
      ]
      answers = dict(agreed.answers)
      if request.from_notes and not stopped:
        # Only for a line no run placed anything on: a line the face fills,
        # or leans to, is never offered a second figure.
        leaned = {answer.choice for answer in agreed.answers.values() if answer.choice}
        wanted = {
          line.id: line.label
          for line in framework.target.lines_of(statement)
          if line.id not in leaned
        }
        offered = await asyncio.to_thread(
          note_lines, model, statement, loaded.period_end, period_start, wanted
        )
        if offered:
          said: list[dict[str, Pick]] = []
          for _ in range(request.runs):
            picks = await self._ask(
              ctx,
              request,
              loaded.company,
              statement,
              offered,
              framework,
              rules,
              only=set(wanted),
            )
            asked += 1
            unanswered += not picks
            said.append(picks)
          read = agree(offered, said, needed)
          taken: dict[str, list[ReportLine]] = {}
          for row in offered:
            answer = read.answers[row.name]
            if answer.fits == 1.0 and answer.choice:
              taken.setdefault(answer.choice, []).append(row)
          for target, found in taken.items():
            # Two figures for one line would be added together: neither is
            # taken, and both are named for a person.
            if len(found) == 1:
              rows.append(found[0])
              lines.append(found[0])
              answers[found[0].name] = read.answers[found[0].name]
            from_notes += [
              {
                "line": row.name,
                "label": row.label,
                "target": target,
                "value": row.value,
                "placed": len(found) == 1,
              }
              for row in found
            ]
      decisions[statement] = resolve(
        rows, answers, additive=statement in framework.target.additive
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
      "agreement": request.agreement,
      # Lines settled with a run dissenting; empty unless `agreement` is
      # `majority`.
      "outvoted": outvoted,
      # Figures read from outside the statements for a line the face left
      # empty; empty unless `from_notes` is set.
      "from_notes": from_notes,
      # Lines the framework's own anchors placed, with no model asked.
      "anchored": sum(len(placed) for placed in anchored.values()),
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
    body = _body(loaded.entity_id, framework.taxonomy_id, drafted)
    lead = _counts(loaded.company, drafted)
    return await self._store(
      ctx, request, loaded, period_start, metadata, body, lead, drafted
    )

  async def _store(
    self,
    ctx: OperatorContext,
    request: _Request,
    loaded: _Loaded,
    period_start: date | None,
    metadata: dict[str, Any],
    body: dict[str, Any],
    lead: str,
    drafted: Drafted,
  ) -> OperatorResult:
    """Store the draft and the standardized report made through it, or say
    why not."""
    if not request.store:
      metadata["mapping"] = body
      metadata["outcome"] = "not_stored"
      return OperatorResult(content=_summary(lead, None, None), metadata=metadata)

    await ctx.progress.report("Storing the draft mapping", percent=85)
    mapping, kept = await self._store_draft(ctx, request, loaded, body, period_start)
    if mapping is None:
      metadata |= kept
      metadata["mapping"] = body
      metadata["outcome"] = "not_stored"
      return OperatorResult(content=_kept_summary(lead, kept), metadata=metadata)
    replaced = [m for m in mapping.get("replaced") or [] if isinstance(m, dict)]
    # What the store replaced is on the landed write from this moment, so a
    # run that is stopped after it still names it.
    ctx.writes.append(
      {
        "tool": "set-report-mapping",
        "mapping_id": mapping.get("mapping_id"),
        "replaced": replaced,
      }
    )
    metadata["mapping_id"] = mapping.get("mapping_id")
    metadata["mapping_version"] = mapping.get("version")
    metadata["replaced_mappings"] = replaced
    return await self._finish(
      ctx, request, loaded, period_start, metadata, lead, drafted
    )

  async def _resume(
    self,
    ctx: OperatorContext,
    request: _Request,
    loaded: _Loaded,
    own: HeldMapping,
    period_start: date | None,
  ) -> OperatorResult:
    """Finish a run whose earlier attempt stored its draft and then stopped:
    check and standardize through that draft, and name what storing it
    replaced. The model is not asked again, so the draft that was checked
    before it replaced anything is the one that stands."""
    replaced = [m.model_dump(mode="json") for m in own.replaced]
    ctx.writes.append(
      {
        "tool": "set-report-mapping",
        "mapping_id": own.ref.mapping_id,
        "replaced": replaced,
      }
    )
    metadata: dict[str, Any] = {
      "report_id": request.report_id,
      "entity_id": loaded.entity_id,
      "target_taxonomy_id": loaded.framework.taxonomy_id,
      "period_start": period_start.isoformat() if period_start else None,
      "period_end": loaded.period_end.isoformat(),
      "resumed": True,
      "model_calls": 0,
      "mapping_id": own.ref.mapping_id,
      "mapping_version": own.ref.version,
      "replaced_mappings": replaced,
    }
    lead = (
      f"{loaded.company}: an earlier attempt of this run stored its draft "
      f"mapping, {own.ref.mapping_id}, and was interrupted. This attempt "
      "finished with that draft and did not ask the model again."
    )
    return await self._finish(ctx, request, loaded, period_start, metadata, lead, None)

  async def _through_reviewed(
    self,
    ctx: OperatorContext,
    request: _Request,
    loaded: _Loaded,
    mapping: ReportMappingRef,
    period_start: date | None,
  ) -> OperatorResult:
    """Standardize the report through the mapping a person reviewed, as it
    stands: no model is asked and the mapping is not changed. Stored when its
    checks hold. The lines it does not cover are named either way."""
    standardize = _standardize_arguments(
      request, loaded, mapping.mapping_id, period_start
    )
    metadata: dict[str, Any] = {
      "report_id": request.report_id,
      "entity_id": loaded.entity_id,
      "target_taxonomy_id": loaded.framework.taxonomy_id,
      "period_start": period_start.isoformat() if period_start else None,
      "period_end": loaded.period_end.isoformat(),
      "reviewed_mapping_used": True,
      "model_calls": 0,
      "mapping_id": mapping.mapping_id,
      "mapping_version": mapping.version,
      "replaced_mappings": [],
    }

    async def project(**more: Any) -> dict[str, Any]:
      # The command knows a report an earlier attempt of this same run stored
      # and lets it be stored again; any other made through a reviewed mapping
      # is kept.
      answer = await ctx.tools.call_tool(
        "standardize-report", {**standardize, **more}, return_raw=True
      )
      if _is(answer, REVIEWED_REPORT_KEPT):
        held = await asyncio.to_thread(_held_standardized, ctx.graph_id, loaded)
        _refuse_reviewed_report(loaded, _reviewed_report(held))
      return _unwrap(answer)

    await ctx.progress.report("Checking the reviewed mapping", percent=50)
    checked = await project(dry_run=True)
    failing = _failing(checked)
    left = _left(checked)
    metadata |= {
      "checks": len(checked.get("checks", [])),
      "checks_held": checked.get("checks_held", 0),
      "failing": failing,
      "warnings": list(checked.get("warnings") or []),
      "left": left,
    }
    lead = (
      f"{loaded.company}: put through its reviewed mapping {_named(mapping)}, "
      f"with no model call; {metadata['checks_held']} of {metadata['checks']} "
      "checks hold."
    )
    uncovered = _left_note(left)
    if failing:
      metadata["outcome"] = "not_stored"
      metadata["not_stored_reason"] = "reviewed_mapping_failed_checks"
      return OperatorResult(
        content=(
          f"{lead} Nothing was stored and the mapping was not changed: "
          f"{'; '.join(failing[:5])}.{uncovered} For a new draft, set `store` "
          "to false in `context` to get it without storing it, or "
          "`replace_reviewed` to true to have a draft that holds its checks "
          "take the mapping's place."
        ),
        metadata=metadata,
      )
    await ctx.progress.report("Storing the standardized report", percent=90)
    stored = await project()
    if not stored.get("report_id"):
      raise StandardizeRunError(
        f"{loaded.company}'s report or its mapping changed while the run was "
        "checking it, so nothing was stored. Run it again."
      )
    earlier = [r for r in stored.get("replaced") or [] if isinstance(r, dict)]
    ctx.writes.append(
      {
        "tool": "standardize-report",
        "report_id": stored["report_id"],
        "replaced": earlier,
      }
    )
    metadata |= {
      "standardized_report_id": stored["report_id"],
      "replaced_standardized_reports": earlier,
      "warnings": list(stored.get("warnings") or []),
      "outcome": "stored",
    }
    return OperatorResult(
      content=(
        f"{lead} Standardized report stored as {stored['report_id']}."
        f"{uncovered}{_took_place_note(earlier)}"
        f"{_warnings_note(metadata['warnings'])}"
      ),
      metadata=metadata,
      tools_called=[w["tool"] for w in ctx.writes],
    )

  async def _finish(
    self,
    ctx: OperatorContext,
    request: _Request,
    loaded: _Loaded,
    period_start: date | None,
    metadata: dict[str, Any],
    lead: str,
    drafted: Drafted | None,
  ) -> OperatorResult:
    """Check the stored draft and, when its checks hold, store the
    standardized report. ``metadata`` names the draft and what it replaced."""
    mapping_id = str(metadata["mapping_id"])
    replaced = metadata["replaced_mappings"]
    standardize = _standardize_arguments(request, loaded, mapping_id, period_start)
    # The draft is stored by now. Whatever stops the rest, the caller is told
    # where the draft is, so a run is never reported failed with a mapping it
    # does not name.
    stored: dict[str, Any] | None = None
    try:
      await ctx.progress.report("Checking the mapping", percent=90)
      answer = await ctx.tools.call_tool(
        "standardize-report", {**standardize, "dry_run": True}, return_raw=True
      )
      if _is(answer, REVIEWED_REPORT_KEPT):
        return await self._report_kept(ctx, loaded, metadata, lead)
      checked = _unwrap(answer)
      failing = _failing(checked)
      metadata["checks"] = len(checked.get("checks", []))
      metadata["checks_held"] = checked.get("checks_held", 0)
      metadata["failing"] = failing
      metadata["warnings"] = list(checked.get("warnings") or [])
      metadata["outcome"] = "draft_only"
      metadata["left"] = _left(checked)
      if not failing:
        await ctx.progress.report("Storing the standardized report", percent=95)
        answer = await ctx.tools.call_tool(
          "standardize-report", standardize, return_raw=True
        )
        if _is(answer, REVIEWED_REPORT_KEPT):
          return await self._report_kept(ctx, loaded, metadata, lead)
        stored = _unwrap(answer)
        earlier = [r for r in stored.get("replaced") or [] if isinstance(r, dict)]
        ctx.writes.append(
          {
            "tool": "standardize-report",
            "report_id": stored.get("report_id"),
            "replaced": earlier,
          }
        )
        metadata["standardized_report_id"] = stored.get("report_id")
        metadata["replaced_standardized_reports"] = earlier
        # The store's own warnings: among them, an adjustment a person
        # recorded that no longer moves anything.
        metadata["warnings"] = list(stored.get("warnings") or [])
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
          f"{loaded.company}: draft mapping stored as {mapping_id}; it could "
          f"not be checked or standardized: {str(exc)[:500]}"
          + _replaced_note(replaced, [])
        ),
        metadata=metadata,
        tools_called=[w["tool"] for w in ctx.writes],
      )
    if drafted is not None:
      await self._reflect(ctx, loaded.company, loaded.framework, drafted, failing)
    earlier = metadata.get("replaced_standardized_reports") or []
    return OperatorResult(
      content=_summary(lead, checked, stored)
      + _took_place_note(earlier)
      + _replaced_note(replaced, [r.get("report_id") for r in earlier])
      + _warnings_note(metadata["warnings"]),
      metadata=metadata,
      tools_called=[w["tool"] for w in ctx.writes],
    )

  async def _report_kept(
    self,
    ctx: OperatorContext,
    loaded: _Loaded,
    metadata: dict[str, Any],
    lead: str,
  ) -> OperatorResult:
    """The result of a run whose draft is stored and whose standardized
    report is not, because the one the company has for the period was made
    through a reviewed mapping and the request did not ask to replace it."""
    kept = _reviewed_report(
      await asyncio.to_thread(_held_standardized, ctx.graph_id, loaded)
    )
    metadata["outcome"] = "draft_only"
    metadata["not_stored_reason"] = "reviewed_report_kept"
    metadata["kept_standardized_report"] = (
      kept.model_dump(mode="json") if kept else None
    )
    named = _named_report(kept) if kept else "the one it has for the period"
    return OperatorResult(
      content=(
        f"{lead} Draft mapping stored as {metadata['mapping_id']}. No "
        f"standardized report was stored: {loaded.company}'s standardized "
        f"report {named} was made through a reviewed mapping, and an "
        "unattended run does not replace it. Set `replace_reviewed` to true "
        "in `context` to have it replaced."
        + _replaced_note(metadata["replaced_mappings"], [])
      ),
      metadata=metadata,
      tools_called=[w["tool"] for w in ctx.writes],
    )

  async def _store_draft(
    self,
    ctx: OperatorContext,
    request: _Request,
    loaded: _Loaded,
    body: dict[str, Any],
    period_start: date | None,
  ) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Store the draft as the company's mapping, unless a person has reviewed
    the one it would replace. Returns the stored mapping, or None with what
    the result says about the mapping that was kept.

    A reviewed mapping the request asked to replace is replaced only by a
    draft that holds its checks, so the draft is checked first with nothing
    stored. The command is told it may replace a reviewed mapping only when
    the run has checked its draft against one: a review recorded while the
    run was asking is found here, not stored over.
    """
    reviewed = _reviewed(loaded.held)
    for _ in range(_STORE_ATTEMPTS):
      if reviewed is not None:
        kept: dict[str, Any] = {"kept_mapping": reviewed.model_dump(mode="json")}
        if not request.replace_reviewed:
          return None, {**kept, "not_stored_reason": "reviewed_mapping_kept"}
        await ctx.progress.report("Checking the draft before it replaces a mapping")
        checked = await asyncio.to_thread(
          _rehearse, ctx.graph_id, ctx.user_id, request, loaded, body, period_start
        )
        failing = _failing(checked)
        if failing:
          return None, {
            **kept,
            "not_stored_reason": "draft_failed_checks",
            "checks": len(checked.get("checks", [])),
            "checks_held": checked.get("checks_held", 0),
            "failing": failing,
          }
      answer = await ctx.tools.call_tool(
        "set-report-mapping",
        {**body, "replace_reviewed": reviewed is not None},
        return_raw=True,
      )
      if not _is(answer, REVIEWED_MAPPING_KEPT):
        return _unwrap(answer), {}
      reviewed = _reviewed(await asyncio.to_thread(_held, ctx.graph_id, loaded))
    raise StandardizeRunError(
      f"{loaded.company}'s mapping changed each time the run went to store its "
      "draft, so nothing was stored. Run it again."
    )

  async def _run_style(
    self,
    ctx: OperatorContext,
    request: _Request,
    loaded: _Loaded,
    lines: list[ReportLine],
    rules: str | None,
    period_start: date | None,
  ) -> OperatorResult:
    """A report into a framework that is a reporting style. Code places the
    lines. A model is asked only about the ones code leaves on a total's line
    for what is left, and where every run agrees the answer is kept as a fix
    on the company's mapping. No answer changes a total."""
    framework = loaded.framework
    held = framework.style
    assert held is not None
    try:
      style = load_style(held.name)
    except StyleError as exc:
      raise StandardizeRunError(str(exc)) from exc
    fixes: list[dict[str, Any]] = []
    unsettled: list[Unsettled] = []
    outvoted: list[dict[str, Any]] = []
    by_code = asked_lines = asked = unanswered = 0
    stopped: str | None = None

    async def put(
      statement: str, rows: list[ReportLine], only: set[str] | None
    ) -> list[dict[str, Pick]] | None:
      """One question asked ``runs`` times; None where the run has to stop."""
      nonlocal asked, unanswered, stopped
      runs: list[dict[str, Pick]] = []
      for _ in range(request.runs):
        if await ctx.progress.is_cancelled():
          stopped = "cancelled"
          return None
        if (
          request.max_credits is not None
          and getattr(ctx.ai, "total_credits", 0.0) >= request.max_credits
        ):
          stopped = "credit ceiling reached"
          return None
        picks = await self._ask(
          ctx,
          request,
          loaded.company,
          statement,
          rows,
          framework,
          rules,
          only=only,
          said=LEFTOVER_SYSTEM if only is not None else "",
        )
        unanswered += not picks
        runs.append(picks)
        asked += 1
        if getattr(ctx.ai, "last_call_unbilled", False) is True:
          stopped = "a model call could not be billed"
          return None
        await ctx.progress.report(f"Asked {asked} ({statement})", percent=None)
      return runs

    def split_on(statement: str, row: ReportLine, agreed: Any, why: str) -> None:
      unsettled.append(
        Unsettled(
          row.name,
          row.label,
          statement,
          row.value,
          why,
          tuple(_pick_text(p) for p in agreed.split.get(row.name, ())),
        )
      )

    for statement, own in held.rows.items():
      stated = [line for line in lines if line.statement == statement]
      if not stated:
        continue
      back = {q: row for row, q in own.items()}
      placed = place(stated, style)
      # A report whose lines carry no name the style knows (one read from a
      # page) leaves code nothing to start from: its own subtotals are not
      # recognised, so the lines under them are placed nowhere. Those lines
      # and subtotals are put to the whole statement's question first, and
      # what every run agrees on is read as the line or total it names.
      # A statement none of whose lines carries a standard name was read
      # from a page. There a subtotal code does not recognise is one nobody
      # has named yet, and a line code put on the row for what sits outside
      # the totals (interest paid, below the statement) is one it could not
      # read, so both are asked about as well.
      tagged = any(line.name.split(":")[0] in _STANDARD_PREFIXES for line in stated)
      outside = style.outside.get(statement)
      unknown = [
        line
        for line in stated
        if line.value
        and style.row_for(line.element or line.name, statement) is None
        and (
          placed[line.name].how in (UNPLACED, SUBTOTAL)
          or (not tagged and outside is not None and placed[line.name].row == outside)
        )
      ]
      named: list[Override] = []
      if unknown and (
        not tagged or any(placed[line.name].how == UNPLACED for line in unknown)
      ):
        runs = await put(statement, unknown, None)
        if runs is None:
          break
        asked_lines += len(unknown)
        needed = len(runs) // 2 + 1 if request.agreement == AGREE_MAJORITY else None
        agreed = agree(unknown, runs, needed)
        for row in unknown:
          answer = agreed.answers[row.name]
          target = agreed.totals.get(row.name) or (
            answer.choice if answer.fits == 1.0 else None
          )
          if target in back:
            fixes.append(
              {"statement": statement, "line": row.name, "move": "is", "row": target}
            )
            named.append(Override(row.name, "is", back[target]))
          elif row.name in agreed.split:
            split_on(statement, row, agreed, "the runs did not agree on what it is")
        placed = place(stated, style, overrides=named)
      left = leftovers(stated, placed, style)
      asking = {i for one in left for i in one.indices}
      by_code += sum(
        1
        for i, line in enumerate(stated)
        if i not in asking
        and placed[line.name].carries_value
        and not placed[line.name].overridden
      )
      for one in left:
        offered = {own[row.id] for row in one.target.lines if row.id in own}
        offered &= set(framework.lines)
        rows = [stated[i] for i in one.indices]
        if len(offered) < 2:
          continue
        runs = await put(statement, rows, offered)
        if runs is None:
          break
        asked_lines += len(rows)
        needed = len(runs) // 2 + 1 if request.agreement == AGREE_MAJORITY else None
        agreed = agree(rows, runs, needed)
        outvoted += [
          {
            "line": name,
            "statement": statement,
            "picks": [_pick_text(pick) for pick in picks],
          }
          for name, picks in agreed.outvoted.items()
        ]
        for row in rows:
          answer = agreed.answers[row.name]
          if answer.fits == 1.0 and answer.choice in offered:
            fixes.append(
              {
                "statement": statement,
                "line": row.name,
                "move": "answered",
                "row": answer.choice,
              }
            )
          elif 0.0 < answer.fits < 1.0:
            split_on(
              statement,
              row,
              agreed,
              "the runs did not agree; left on the line for what its total's "
              "named lines do not take",
            )
      if stopped:
        break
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
    drafted = Drafted(unsettled=unsettled)
    metadata: dict[str, Any] = {
      "report_id": request.report_id,
      "entity_id": loaded.entity_id,
      "target_taxonomy_id": framework.taxonomy_id,
      "period_start": period_start.isoformat() if period_start else None,
      "period_end": loaded.period_end.isoformat(),
      "runs": request.runs,
      "agreement": request.agreement,
      "outvoted": outvoted,
      "from_notes": [],
      "anchored": 0,
      "style": held.name,
      # Lines code placed, lines a model was asked about, and the answers
      # kept: the fixes stored on the mapping.
      "placed_by_code": by_code,
      "asked_lines": asked_lines,
      "fixes": fixes,
      "model_calls": asked,
      "unanswered_calls": unanswered,
      "face_lines": len(lines),
      "placed": by_code + len(fixes),
      "ties": 0,
      "widened_ties": [],
      "unsettled": [
        {
          "line": u.line,
          "label": u.label,
          "statement": u.statement,
          "value": u.value,
          "reason": u.reason,
          "picks": list(u.picks),
        }
        for u in unsettled
      ],
    }
    body = {
      "entity_id": loaded.entity_id,
      "target_taxonomy_id": framework.taxonomy_id,
      "fixes": fixes,
      "suggested_by": SUGGESTED_BY,
    }
    lead = (
      f"{loaded.company}: {by_code} lines placed by code, {len(fixes)} of "
      f"{asked_lines} left over placed by an agreed answer, {len(unsettled)} "
      "left for a reviewer."
    )
    return await self._store(
      ctx, request, loaded, period_start, metadata, body, lead, drafted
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
    only: Collection[str] | None = None,
    said: str | None = None,
  ) -> dict[str, Pick]:
    """One run of one statement's question. An answer that cannot be read is
    an empty run: every line then counts as not agreed. With ``only``, the
    rows are figures from outside the statements and those are the framework
    lines still empty: the question is whether any may fill one."""
    by_qname = {
      line.id: line
      for line in framework.target.lines_of(statement)
      if only is None or line.id in only
    }
    target_lines = {q: (line.label, line.definition) for q, line in by_qname.items()}
    totals = framework.totals.get(statement, {}) if only is None else {}
    names = {line.id: line.label for line in framework.target.lines} | totals
    computed = framework.computed.get(statement, {})
    described = {
      qname: describe_total(label, computed.get(qname, []), names)
      for qname, label in totals.items()
    }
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
            described,
            rules,
            request.memories,
          ),
        )
      ],
      system=SYSTEM + (said or (NOTES_SYSTEM if only is not None else "")),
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


def _refuse_reviewed_report(
  loaded: _Loaded, report: ReplacedStandardizedReport | None
) -> None:
  """Raise for a company whose standardized report for the period was made
  through a reviewed mapping: a run that was not asked to replace it is not
  made."""
  if report is None:
    return
  raise StandardizeRunError(
    f"{loaded.company} has a standardized report into "
    f"{loaded.framework.target.name} for the period to "
    f"{loaded.period_end.isoformat()}: {_named_report(report)}. An unattended "
    "run does not replace a standardized report made through a reviewed "
    "mapping, so this one was not made: no model call was made and nothing "
    "was changed. For a new draft, set `store` to false in `context` to get "
    "it without storing it, or `replace_reviewed` to true to have a draft "
    "that holds its checks take its place."
  )


def _standardize_arguments(
  request: _Request, loaded: _Loaded, mapping_id: str, period_start: date | None
) -> dict[str, Any]:
  arguments: dict[str, Any] = {
    "report_id": request.report_id,
    "mapping_id": mapping_id,
    "period_end": loaded.period_end.isoformat(),
    "all_periods": True,
    "replace_reviewed": request.replace_reviewed,
  }
  if period_start:
    arguments["period_start"] = period_start.isoformat()
  if request.face_sections:
    arguments["face_sections"] = list(request.face_sections)
  return arguments


def _left(checked: dict[str, Any]) -> list[dict[str, Any]]:
  """The face lines the mapping does not cover."""
  return [
    {k: v.get(k) for k in ("element", "name", "value", "is_total")}
    for v in checked.get("left", [])
  ]


def _left_note(left: list[dict[str, Any]]) -> str:
  if not left:
    return ""
  named = ", ".join(str(v.get("name") or v["element"]) for v in left[:_LEFT_SAID])
  more = f" and {len(left) - _LEFT_SAID} more" if len(left) > _LEFT_SAID else ""
  return f" Lines the mapping does not cover, in `left`: {named}{more}."


def _took_place_note(earlier: list[dict[str, Any]]) -> str:
  if not earlier:
    return ""
  return (
    " It took the place of the standardized report "
    f"{'; '.join(_named_report(r) for r in earlier)}."
  )


def _replaced_note(replaced: list[dict[str, Any]], gone: list[Any]) -> str:
  """What the stored draft took the place of, for the run's own words.
  ``gone`` are standardized reports the run has itself replaced."""
  if not replaced:
    return ""
  named = "; ".join(_named(mapping) for mapping in replaced)
  asked = any(mapping.get("status") == "reviewed" for mapping in replaced)
  note = f" Replaced the company's earlier mapping: {named}" + (
    ", as the request asked." if asked else "."
  )
  still = sorted(
    {
      str(report_id)
      for mapping in replaced
      for report_id in mapping.get("standardized_report_ids") or []
    }
    - {str(report_id) for report_id in gone}
  )
  if still:
    note += f" Standardized through it and still recording it: {', '.join(still)}."
  return note


def _warnings_note(warnings: list[str]) -> str:
  if not warnings:
    return ""
  more = len(warnings) - _WARNINGS_SAID
  return (
    " Warnings: "
    + " ".join(str(w).rstrip(".") + "." for w in warnings[:_WARNINGS_SAID])
    + (f" And {more} more, in `warnings`." if more > 0 else "")
  )


def _counts(company: str, drafted: Drafted) -> str:
  placed = sum(len(rule.terms) for rule in drafted.rules)
  return (
    f"{company}: {placed} lines placed, {len(drafted.ties)} totals tied, "
    f"{len(drafted.unsettled)} left for a reviewer."
  )


def _kept_summary(lead: str, kept: dict[str, Any]) -> str:
  """A run whose draft was not stored because a reviewed mapping stands."""
  text = lead + " The draft was not stored: "
  held = _named(kept["kept_mapping"])
  if kept["not_stored_reason"] == "draft_failed_checks":
    text += (
      f"it does not hold its checks ({'; '.join(kept['failing'][:5])}), so the "
      f"reviewed mapping {held} was kept."
    )
  else:
    text += (
      f"the company's mapping {held} was reviewed while the run was asking, "
      "and an unattended run does not replace a reviewed mapping. Set "
      "`replace_reviewed` to store a draft over it."
    )
  return text + " The draft is in `mapping`; the model calls were made and are billed."


def _summary(
  lead: str, checked: dict[str, Any] | None, stored: dict[str, Any] | None
) -> str:
  text = lead
  if checked is None:
    return text + " Nothing stored (store was off)."
  failing = _failing(checked)
  text += f" Draft mapping stored; {checked.get('checks_held', 0)} of "
  text += f"{len(checked.get('checks', []))} checks hold."
  if stored and stored.get("report_id"):
    return text + f" Standardized report stored as {stored['report_id']}."
  return text + f" No standardized report stored: {'; '.join(failing[:5])}"
