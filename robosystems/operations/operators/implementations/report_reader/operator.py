"""ReportReaderOperator: a stored PDF's primary statements into a received report.

The model types the statements as printed and nothing else. Code finds every
value on its page and draws its box, checks that every printed total foots and
that the scale agrees with what the pages say, and sends back what is wrong
for the model to correct. Only a reading with nothing left to correct is
loaded, through `ingest-report`. What a line means is not decided here: that
is the standardization operator's, which a run can queue to follow. A reading
is never loaded over a report the company already has for the period unless
the request says to, and a run that replaces one names it.
"""

from __future__ import annotations

import asyncio
import logging
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from time import monotonic
from typing import Any
from urllib.parse import quote

from pydantic import ValidationError

from robosystems.operations.document_service import (
  DocumentFileError,
  DocumentReadBusyError,
  DocumentReadLimitError,
  StoredPdfReader,
)
from robosystems.operations.operators.ai_client import AIMessage, AIResponse
from robosystems.operations.operators.base import (
  ExecutionProfile,
  GraphScope,
  Operator,
  OperatorCapability,
  OperatorMode,
  OperatorResult,
  OperatorSpec,
)
from robosystems.operations.operators.implementations.report_reader.pages import (
  check_places,
  openings,
  page_count,
  page_texts,
  pages_pdf,
  stated_scales,
)
from robosystems.operations.operators.operator_context import OperatorContext
from robosystems.operations.operators.operator_registry import register_operator
from robosystems.operations.roboinvestor.reading import (
  Built,
  Reading,
  build_report,
  report_id,
)

logger = logging.getLogger(__name__)

OPERATOR_TYPE = "report-reader"
PAGES_TOOL = "statement_pages"
READING_TOOL = "reading"
# How `ingest-report` answers when told not to replace a report already held
# and the company has one for the period.
REPORT_KEPT = "report_already_held"
DEFAULT_REPAIRS = 2
MAX_REPAIRS = 4
# The three statements seldom run past six pages; more than this is a sign the
# notes were taken for statements.
MAX_STATEMENT_PAGES = 12
MAX_DOCUMENT_PAGES = 600
# The declared time of a run. One model call is given at most
# LONGEST_CALL_SECONDS by its client, and loading what was read takes a little
# more, so a read of the statements starts only while both still fit.
MAX_RUN_SECONDS = 1500
LONGEST_CALL_SECONDS = 900
_LOADING_SECONDS = 120
# How long a read of the stored file waits for its turn before the run fails.
_FILE_READ_WAIT_SECONDS = 60
_PROBLEMS_SENT = 60
_PROBLEMS_KEPT = 20
# The answer is one call's whole output, and the route does not stream.
_READ_MAX_TOKENS = 21000

PAGES_SYSTEM = "You find the primary financial statements in a company's report."

READ_SYSTEM = """\
You read a company's primary financial statements out of a PDF, exactly as \
printed. You make no judgement about what a line means: every line keeps the \
document's own wording, and nothing is renamed, merged, netted or reclassified.

What to capture, for the consolidated income statement, balance sheet and cash \
flow statement:
- Every printed line that has a number, top to bottom, subtotals and totals \
included, with its value in every column.
- Values as printed, in the unit the page states. A figure in parentheses is \
negative. Do not multiply by the scale; state the scale once.
- A column of note references is not a column of values.
- For each line, the printed total it adds into (`parent`). The lines under a \
total, each at its weight, must sum to the total in every column: check the \
arithmetic before you answer.
- Where a statement opens with a line from another statement (profit at the \
top of the cash flow statement), list it under `borrowed` and do not repeat \
its values.
- Balances printed on the cash flow statement (cash at the beginning and end \
of the year) are `instant` lines with the date of each column in `ends`.
- Per-share lines are `per_share`. Leave out share counts.
- A breakdown printed beside a total (profit attributable to shareholders and \
to non-controlling interests) goes in `sums`, and those lines have no parent.

Every value you give is then searched for on its page by a program. A value \
that is not on the page as you typed it, or a total that does not foot, comes \
back to you to correct.

Answer by calling `reading` once, with the whole reading. Write no prose."""


class ReportReaderError(ValueError):
  """The run cannot start or cannot go on; the message is for the caller."""


class _Stopped(Exception):
  """The caller stopped the run, or its own ceiling did."""

  def __init__(self, reason: str, cancelled: bool = False) -> None:
    super().__init__(reason)
    self.reason = reason
    self.cancelled = cancelled


@dataclass(frozen=True)
class _Request:
  document_id: str
  entity_id: str | None
  pages: tuple[int, ...]
  repairs: int
  model: str | None
  max_credits: float | None
  store: bool
  replace_existing: bool
  standardize: dict[str, Any] | None


def _request(extra: dict[str, Any]) -> _Request:
  document_id = extra.get("document_id")
  if not isinstance(document_id, str) or not document_id:
    raise ReportReaderError(
      "context needs `document_id`: a PDF stored in this graph "
      "(`create-document-upload`, then `complete-document-upload`)."
    )
  pages = extra.get("pages") or []
  if not isinstance(pages, list) or not all(
    isinstance(p, int) and not isinstance(p, bool) and p >= 1 for p in pages
  ):
    raise ReportReaderError("`pages` is a list of page numbers, from 1.")
  if len(set(pages)) > MAX_STATEMENT_PAGES:
    raise ReportReaderError(
      f"`pages` names {len(set(pages))} pages; the statements are read "
      f"{MAX_STATEMENT_PAGES} pages at most a run."
    )
  repairs = extra.get("repairs", DEFAULT_REPAIRS)
  if (
    not isinstance(repairs, int)
    or isinstance(repairs, bool)
    or not (0 <= repairs <= MAX_REPAIRS)
  ):
    raise ReportReaderError(f"`repairs` is a whole number from 0 to {MAX_REPAIRS}.")
  then = extra.get("standardize")
  if then is not None and not (
    isinstance(then, dict) and isinstance(then.get("target_taxonomy_id"), str)
  ):
    raise ReportReaderError(
      "`standardize` is the standardization operator's context without "
      "`report_id`: at least `target_taxonomy_id`."
    )
  replace_existing = extra.get("replace_existing", False)
  if not isinstance(replace_existing, bool):
    raise ReportReaderError("`replace_existing` is true or false.")
  # Said now, not after the reading is paid for and the follow-on run starts.
  if then and not isinstance(then.get("replace_reviewed", False), bool):
    raise ReportReaderError("`standardize.replace_reviewed` is true or false.")
  ceiling = extra.get("max_credits")
  return _Request(
    document_id=document_id,
    entity_id=extra.get("entity_id")
    if isinstance(extra.get("entity_id"), str)
    else None,
    pages=tuple(sorted(set(pages))),
    repairs=repairs,
    model=extra.get("model") if isinstance(extra.get("model"), str) else None,
    max_credits=float(ceiling) if isinstance(ceiling, (int, float)) else None,
    store=extra.get("store", True) is not False,
    replace_existing=replace_existing,
    standardize=dict(then) if then else None,
  )


def _source_name(file_name: str) -> str:
  """A stored file's name as the document part of a value's place. A place is
  `document#page=N&box=...` with no space in it, so a name with a space or a
  `#` is percent-encoded; the reader of a place decodes it."""
  return quote(file_name, safe="")


def _fetch(graph_id: str, document_id: str, into: Path) -> str:
  """The stored PDF written to ``into``; returns its file name."""
  from robosystems.database import SessionFactory
  from robosystems.operations.document_service import DocumentService

  session = SessionFactory()
  try:
    with into.open("wb+") as handle:
      doc = DocumentService(session).download_pdf(graph_id, document_id, handle)
    return str(doc.file_name or document_id)
  except KeyError as exc:
    raise ReportReaderError(f"Document '{document_id}' is not in this graph.") from exc
  except DocumentFileError as exc:
    raise ReportReaderError(str(exc)) from exc
  finally:
    session.close()


async def _from_file[T](request: _Request, read: Callable[..., T], *args: Any) -> T:
  """One read of the stored file, off the event loop. A file its reader
  refuses fails the run, with the bound it is past said to the caller."""
  try:
    return await asyncio.to_thread(read, *args)
  except DocumentReadLimitError as exc:
    hint = ""
    if not request.pages and exc.limit == "size":
      hint = " Name the statement pages in `pages` to leave that page out."
    elif not request.pages and exc.limit in ("memory", "time"):
      hint = " Name the statement pages in `pages` so that only those are read."
    raise ReportReaderError(f"{exc}{hint}") from exc
  except DocumentReadBusyError as exc:
    raise ReportReaderError(
      "No read of a stored file could start; try again in a few minutes."
    ) from exc
  except DocumentFileError as exc:
    raise ReportReaderError("The file could not be read as a PDF.") from exc


def _issuer(graph_id: str, company: str) -> str | None:
  """An entity already in the graph under the company's name, if there is one."""
  from sqlalchemy import select

  from robosystems.db.extensions import extensions_session
  from robosystems.models.extensions.entity import Entity

  with extensions_session(graph_id) as session:
    found = session.execute(
      select(Entity.id).where(Entity.name == company).limit(1)
    ).scalar_one_or_none()
  return str(found) if found else None


def _unwrap(answer: Any) -> dict[str, Any]:
  if not isinstance(answer, dict):
    raise ReportReaderError(f"unexpected tool answer: {str(answer)[:300]}")
  if answer.get("error"):
    detail = answer.get("message") or answer.get("detail") or answer["error"]
    raise ReportReaderError(str(detail)[:1500])
  result = answer.get("result", answer)
  return result if isinstance(result, dict) else answer


def _ids(answer: dict[str, Any], key: str) -> list[str]:
  return [str(i) for i in answer.get(key) or []]


def _loaded_by(graph_id: str, operation_id: str) -> dict[str, Any] | None:
  """The report an earlier attempt of this same operation loaded, if one did.
  The load records the operation that made it, so this is never another
  run's report."""
  from robosystems.db.extensions import extensions_session
  from robosystems.operations.roboinvestor.commands.reports import (
    report_loaded_by_run,
  )

  with extensions_session(graph_id) as session:
    return report_loaded_by_run(session, operation_id)


def _tool(name: str, description: str, schema: dict[str, Any]) -> dict[str, Any]:
  return {"name": name, "description": description, "inputSchema": schema}


def _answer(response: AIResponse, tool: str) -> tuple[str, dict[str, Any]] | None:
  for call in response.tool_calls:
    if call.name == tool:
      return call.id, call.input
  return None


def scale_problems(reading: Reading, texts: list[str], pages: list[int]) -> list[str]:
  """What is wrong with the reading's scale, checked against the words the
  statement pages use. A page in millions read as units passes every footing
  check, so this is checked apart from them."""
  if reading.scale not in (1.0, 1e3, 1e6, 1e9):
    return [
      f"scale is {reading.scale:g}: it is what one printed unit is worth, one of "
      "1, 1000, 1000000 or 1000000000"
    ]
  named = stated_scales(texts, pages)
  if named and reading.scale not in named:
    words = ", ".join(f"{scale:,.0f}" for scale in sorted(named))
    return [
      f"scale is {reading.scale:,.0f} and the statement pages name {words}: "
      "state the scale the statements are printed in"
    ]
  return []


@register_operator(OPERATOR_TYPE)
class ReportReaderOperator(Operator):
  spec = OperatorSpec(
    name="Report Reader Operator",
    description=(
      "Reads the primary statements of a PDF stored in the graph into a "
      "received report: every value boxed on its page, every total checked. "
      "A report the company already has for the period is kept unless "
      "`replace_existing` is set, and the result names whatever was replaced"
    ),
    capabilities=[OperatorCapability.FINANCIAL_ANALYSIS],
    version="0.1.0",
    requires_credits=True,
    supported_modes=[OperatorMode.EXTENDED],
    # The read is one call and most of the run: measured on a four-page set of
    # statements (2026-12-22).
    first_call_tokens={"input": 36_000, "output": 8_400},
    graph_scope=GraphScope(schema_extension="roboinvestor"),
    execution_profile={
      OperatorMode.EXTENDED: ExecutionProfile(
        min_time=60, max_time=MAX_RUN_SECONDS, avg_time=300, tool_calls=3
      ),
    },
  )

  def can_handle(self, query: str, context: dict[str, Any] | None = None) -> float:
    # Chosen by name only: it writes, and it needs a stored document.
    return 0.0

  async def run(self, ctx: OperatorContext) -> OperatorResult:
    """A run that cannot be made (no such document, a scan, an answer cut
    off, a load the platform refuses) raises, so its operation is recorded as
    failed with the reason. A run that was made ends as completed, and
    ``outcome`` says how: ``loaded``, ``not_loaded`` (read, never clean),
    ``would_replace`` (read clean, and kept out of the graph because the
    company already has a report for the period), ``read`` (``store`` was
    off) or ``stopped`` (cancelled, or the ceiling).

    A run requeued after its worker died is the same operation. Where its
    earlier attempt had loaded the report, it answers ``loaded`` with that
    report and what loading it replaced, and reads nothing again."""
    try:
      request = _request(ctx.extra)
      if request.store and ctx.operation_id:
        earlier = await asyncio.to_thread(_loaded_by, ctx.graph_id, ctx.operation_id)
        if earlier is not None:
          return await self._already_loaded(ctx, request, earlier)
      with tempfile.TemporaryDirectory() as folder:
        return await self._run(ctx, request, Path(folder) / "document.pdf")
    except ReportReaderError as exc:
      # A plain ValueError is the one error whose message a failed operation
      # shows its caller, and these messages are written for the caller.
      raise ValueError(str(exc)) from exc
    except _Stopped as stop:
      return OperatorResult(
        content=f"Reading stopped ({stop.reason}); nothing was loaded.",
        metadata={
          "outcome": "stopped",
          "stop_reason": stop.reason,
          "cancelled": stop.cancelled,
          "document_id": ctx.extra.get("document_id"),
        },
      )

  async def _run(
    self, ctx: OperatorContext, request: _Request, path: Path
  ) -> OperatorResult:
    reads_start_by = (
      monotonic() + MAX_RUN_SECONDS - LONGEST_CALL_SECONDS - _LOADING_SECONDS
    )
    await ctx.progress.report("Fetching the document", percent=2)
    file_name = await asyncio.to_thread(_fetch, ctx.graph_id, request.document_id, path)
    pdf = StoredPdfReader(
      ctx.graph_id,
      request.document_id,
      path,
      slot_wait_seconds=_FILE_READ_WAIT_SECONDS,
    )
    # The pages are counted before any is read, and only those the run needs
    # are read: the ones named, or every page of a file within the limit.
    count = await _from_file(request, page_count, pdf)
    past_end = [p for p in request.pages if p > count]
    if past_end:
      raise ReportReaderError(
        f"The PDF has {count} pages; `pages` names {past_end}, past its end."
      )
    if not request.pages and count > MAX_DOCUMENT_PAGES:
      raise ReportReaderError(
        f"The PDF has {count} pages; give `pages` for one this long."
      )
    texts = await _from_file(request, page_texts, pdf, count, request.pages)
    if not any(text.strip() for text in texts):
      raise ReportReaderError(
        f"{'The pages named have' if request.pages else 'The PDF has'} no text "
        "layer (a scan). There is nothing to find a value on, so it cannot be "
        "read."
      )
    metadata: dict[str, Any] = {
      "document_id": request.document_id,
      "file_name": file_name,
      "document_pages": len(texts),
    }

    pages = list(request.pages)
    if not pages:
      await self._stop_if_asked(ctx, request)
      await ctx.progress.report("Finding the statements", percent=8)
      pages = await self._find_pages(ctx, request, texts)
    metadata["pages"] = pages

    reading, built, problems, history = await self._read(
      ctx, request, pdf, file_name, texts, pages, reads_start_by
    )
    attempts = len(history)
    metadata["attempts"] = attempts
    if problems and attempts <= request.repairs:
      metadata["out_of_time"] = True
    # What code found wrong after each attempt, the last one included: the
    # record of how a reading was corrected, or why it never came clean.
    metadata["attempt_problems"] = history
    if reading is None or built is None or problems:
      metadata["problems"] = problems[:_PROBLEMS_SENT]
      metadata["outcome"] = "not_loaded"
      return OperatorResult(
        content=(
          f"{file_name}: the statements on pages {pages} could not be read "
          f"cleanly in {attempts} attempt(s); {len(problems)} problem(s) left, "
          "and nothing was loaded."
        ),
        metadata=metadata,
      )
    values = sum(
      1
      for statement in reading.statements
      for page in statement.pages
      for line in page.lines
      for value in line.values
      if value is not None
    )
    metadata |= {
      "company": reading.company,
      "currency": reading.currency,
      "scale": reading.scale,
      "periods": [p.end.isoformat() for p in reading.periods],
      "values": values,
      "facts": built.facts,
      "boxed": built.boxed,
      "totals_checked": built.calculations_checked,
      "totals_off_by_rounding": built.rounded,
      "scale_named_on_pages": sorted(stated_scales(texts, pages)),
    }
    if not request.store:
      metadata["reading"] = reading.model_dump(mode="json")
      metadata["outcome"] = "read"
      return OperatorResult(
        content=(
          f"{reading.company}: {values} values read from pages {pages}, "
          f"{built.boxed} boxed. Nothing loaded (store was off)."
        ),
        metadata=metadata,
      )

    if getattr(ctx.ai, "last_call_unbilled", False) is True:
      # A reading that could not be paid for is not loaded.
      raise _Stopped("the reading could not be billed")
    await ctx.progress.report("Loading the report", percent=90)
    entity_id = request.entity_id or await asyncio.to_thread(
      _issuer, ctx.graph_id, reading.company
    )
    if entity_id is None:
      issuer: dict[str, Any] = {"name": reading.company}
      if reading.lei:
        issuer["lei"] = reading.lei
      created = _unwrap(
        await ctx.tools.call_tool("create-issuer", issuer, return_raw=True)
      )
      entity_id = str(created["id"])
      ctx.writes.append({"tool": "create-issuer", "entity_id": entity_id})
    load = {
      "entity_id": entity_id,
      "holon": built.holon,
      "require_source": True,
      # A total the document itself rounds away from its lines is kept on
      # the report as a difference; the report still loads, unchanged.
      "record_footing_differences": True,
    }
    # Which report a load would replace is decided by what the document says
    # (the company, the period, the kind), so the load is told to keep one
    # already held unless the request asked for it to be replaced.
    answer = await ctx.tools.call_tool(
      "ingest-report",
      {**load, "replace_existing": request.replace_existing},
      return_raw=True,
    )
    metadata["entity_id"] = entity_id
    read = (
      f"{reading.company}: {values} values read from pages {pages}, "
      f"{built.boxed} boxed on their page, {built.calculations_checked} totals "
      "checked."
    )
    if isinstance(answer, dict) and answer.get("error") == REPORT_KEPT:
      return await self._kept(ctx, request, reading, load, metadata, read, answer)
    received = _unwrap(answer)
    if not received.get("report_id"):
      raise ReportReaderError("The load answered without a report.")
    return await self._loaded(
      ctx,
      request,
      metadata,
      read,
      str(received["report_id"]),
      _ids(received, "replaced_report_ids"),
      _ids(received, "stale_standardized_report_ids"),
    )

  async def _already_loaded(
    self, ctx: OperatorContext, request: _Request, earlier: dict[str, Any]
  ) -> OperatorResult:
    """The result of a run whose earlier attempt loaded the report and then
    stopped: that report, what loading it replaced, and the follow-on run
    the request asked for."""
    metadata: dict[str, Any] = {
      "document_id": request.document_id,
      "entity_id": earlier.get("entity_id"),
      "resumed": True,
    }
    lead = (
      "An earlier attempt of this run read the document and loaded it before "
      "it was interrupted. This attempt read nothing again."
    )
    return await self._loaded(
      ctx,
      request,
      metadata,
      lead,
      str(earlier["report_id"]),
      _ids(earlier, "replaced_report_ids"),
      _ids(earlier, "stale_standardized_report_ids"),
    )

  async def _loaded(
    self,
    ctx: OperatorContext,
    request: _Request,
    metadata: dict[str, Any],
    lead: str,
    report: str,
    replaced: list[str],
    stale: list[str],
  ) -> OperatorResult:
    """The result of a run whose report is in the graph: what the load
    replaced, and the standardization the request asked to follow."""
    # What the load replaced is on the landed write from this moment, so a
    # run that is stopped after it still names it.
    ctx.writes.append(
      {"tool": "ingest-report", "report_id": report, "replaced_report_ids": replaced}
    )
    metadata |= {
      "report_id": report,
      "replaced_report_ids": replaced,
      "stale_standardized_report_ids": stale,
      "outcome": "loaded",
    }
    content = f"{lead} Loaded as report {report}."
    if replaced:
      content += (
        f" It replaced the report the company had for the period, "
        f"{', '.join(replaced)}, as the request asked."
      )
    if stale:
      content += (
        f" Standardized from the replaced report and still on its values: "
        f"{', '.join(stale)}."
      )
    if request.standardize:
      queued = await self._queue_standardize(ctx, request, report)
      metadata["standardize_operation_id"] = queued
      content += (
        f" Standardization queued as operation {queued}."
        if queued
        else " Standardization could not be queued."
      )
    return OperatorResult(
      content=content,
      metadata=metadata,
      tools_called=[w["tool"] for w in ctx.writes],
    )

  async def _kept(
    self,
    ctx: OperatorContext,
    request: _Request,
    reading: Reading,
    load: dict[str, Any],
    metadata: dict[str, Any],
    read: str,
    refusal: dict[str, Any],
  ) -> OperatorResult:
    """The result of a clean reading that was not loaded, because the company
    already has a report for the period and the request did not ask for it
    to be replaced. The report it would replace, and the standardized
    reports made from that one, are named from a dry run of the same load."""
    would_replace: list[str] = []
    would_stale: list[str] = []
    try:
      dry = _unwrap(
        await ctx.tools.call_tool(
          "ingest-report", {**load, "dry_run": True}, return_raw=True
        )
      )
      would_replace = _ids(dry, "replaced_report_ids")
      would_stale = _ids(dry, "stale_standardized_report_ids")
    except Exception as exc:
      logger.warning("Report kept on %s could not be named: %s", ctx.graph_id, exc)
    metadata |= {
      "would_replace_report_ids": would_replace,
      "would_stale_standardized_report_ids": would_stale,
      # The load's own answer, which names the report even if the dry run
      # could not.
      "refusal_message": str(refusal.get("message") or ""),
      "reading": reading.model_dump(mode="json"),
      "outcome": "would_replace",
    }
    held = f"report {', '.join(would_replace)}" if would_replace else "a report"
    content = (
      f"{read} Nothing was loaded: {reading.company} already has {held} for "
      "the period this document states, and an unattended run does not "
      "replace a report already held. Which report that is was known only "
      "once the document had been read, so the reading's model calls were "
      "made and are billed."
    )
    if would_stale:
      content += (
        f" Replacing it would leave {', '.join(would_stale)}, standardized "
        "from it, on its values."
      )
    content += " Set `replace_existing` to true in `context` to load in its place."
    if request.standardize:
      content += " Standardization was not queued."
    return OperatorResult(
      content=content,
      metadata=metadata,
      tools_called=[w["tool"] for w in ctx.writes],
    )

  async def _stop_if_asked(self, ctx: OperatorContext, request: _Request) -> None:
    if await ctx.progress.is_cancelled():
      raise _Stopped("cancelled", cancelled=True)
    if (
      request.max_credits is not None
      and getattr(ctx.ai, "total_credits", 0.0) >= request.max_credits
    ):
      raise _Stopped("credit ceiling reached")

  async def _find_pages(
    self, ctx: OperatorContext, request: _Request, texts: list[str]
  ) -> list[int]:
    response = await ctx.ai.create_message(
      messages=[
        AIMessage(
          role="user",
          content=(
            "Below is the opening text of every page of a PDF. Name the pages "
            "that print the consolidated income statement, the consolidated "
            "balance sheet and the consolidated cash flow statement "
            "themselves, by calling `statement_pages`. Not the notes, not a "
            "summary or highlights table, not the statement of comprehensive "
            "income or of changes in equity, not the parent company's own "
            "statements.\n\n" + openings(texts)
          ),
        )
      ],
      system=PAGES_SYSTEM,
      max_tokens=1000,
      temperature=0.0,
      model=request.model,
      operator_type=OPERATOR_TYPE,
      operation_description="Report reader: find the statement pages",
      tools=[
        _tool(
          PAGES_TOOL,
          "Name the pages that print the three primary statements.",
          {
            "type": "object",
            "properties": {
              "pages": {
                "type": "array",
                "items": {"type": "integer", "minimum": 1, "maximum": len(texts)},
                "description": "Page numbers, from 1, in order.",
              }
            },
            "required": ["pages"],
          },
        )
      ],
    )
    answer = _answer(response, PAGES_TOOL)
    found = answer[1].get("pages") if answer else None
    pages = sorted(
      {p for p in found or [] if isinstance(p, int) and 1 <= p <= len(texts)}
    )
    if not pages:
      raise ReportReaderError("No statement pages were found; give them as `pages`.")
    if len(pages) > MAX_STATEMENT_PAGES:
      raise ReportReaderError(
        f"{len(pages)} pages were named as statement pages ({pages}), more than "
        f"{MAX_STATEMENT_PAGES}; give the right ones as `pages`."
      )
    return pages

  async def _read(
    self,
    ctx: OperatorContext,
    request: _Request,
    pdf: StoredPdfReader,
    file_name: str,
    texts: list[str],
    pages: list[int],
    reads_start_by: float,
  ) -> tuple[Reading | None, Built | None, list[str], list[list[str]]]:
    """The statements as printed, corrected until nothing is left to correct
    or the attempts run out, or the run has no time left for another read.
    Returns the last reading, what it built into, what is still wrong, and
    what was wrong after each attempt."""
    order = ", ".join(f"its page {n + 1} is page {p}" for n, p in enumerate(pages))
    subset = await _from_file(request, pages_pdf, pdf, pages)
    await _from_file(request, check_places, pdf, pages)
    messages = [
      AIMessage(
        role="user",
        content=[
          {
            "document": {
              "format": "pdf",
              "name": "statements",
              "source": {"bytes": subset},
            }
          },
          {
            "text": (
              f"These are pages {pages} of a longer report: in the attached file "
              f"{order} of the report. Give each line the report's own page "
              "number. Read the three primary statements."
            )
          },
        ],
      )
    ]
    schema = Reading.model_json_schema()
    tools = [_tool(READING_TOOL, "Give the whole reading.", schema)]
    reading: Reading | None = None
    built: Built | None = None
    problems: list[str] = ["the model gave no reading"]
    history: list[list[str]] = []
    for attempt in range(request.repairs + 1):
      if monotonic() >= reads_start_by:
        if attempt:
          break
        raise ReportReaderError(
          "The run had no time left to read the statements once the file was "
          "read; try again."
        )
      await self._stop_if_asked(ctx, request)
      await ctx.progress.report(
        f"Reading pages {pages} (attempt {attempt + 1})",
        percent=15 + 70 * attempt / (request.repairs + 1),
      )
      response = await ctx.ai.create_message(
        messages=messages,
        system=READ_SYSTEM,
        max_tokens=_READ_MAX_TOKENS,
        temperature=0.0,
        model=request.model,
        operator_type=OPERATOR_TYPE,
        operation_description="Report reader: read the statements",
        tools=tools,
      )
      if response.stop_reason == "max_tokens":
        raise ReportReaderError(
          "The reading was cut off: the statements are longer than one answer "
          "holds. Give fewer `pages` a run."
        )
      answer = _answer(response, READING_TOOL)
      if answer is None:
        problems = ["no reading was given: call `reading` with the whole reading"]
        call_id = None
      else:
        call_id, raw = answer
        try:
          reading = Reading.model_validate(raw)
        except ValidationError as exc:
          reading, built = None, None
          problems = [f"the reading does not fit its shape: {str(exc)[:1500]}"]
        else:
          built, problems = await self._build(request, pdf, file_name, reading, pages)
          if built is not None:
            problems = problems + scale_problems(reading, texts, pages)
      history.append(problems[:_PROBLEMS_KEPT])
      if not problems:
        return reading, built, [], history
      if attempt == request.repairs:
        break
      correction = (
        "A program checked the reading against the pages. Correct these and "
        "give the whole reading again:\n"
        + "\n".join(f"- {problem}" for problem in problems[:_PROBLEMS_SENT])
      )
      messages.append(AIMessage(role="assistant", content=response.content_blocks))
      messages.append(
        AIMessage(
          role="user",
          content=(
            [
              {
                "toolResult": {
                  "toolUseId": call_id,
                  "content": [{"text": correction}],
                  "status": "error",
                }
              }
            ]
            if call_id
            else correction
          ),
        )
      )
    return reading, built, problems, history

  async def _build(
    self,
    request: _Request,
    pdf: StoredPdfReader,
    file_name: str,
    reading: Reading,
    pages: list[int],
  ) -> tuple[Built | None, list[str]]:
    """The reading built into a report, and what code found wrong with it.
    Values are looked for only on the pages the model was given."""
    elsewhere = sorted(
      {page.page for statement in reading.statements for page in statement.pages}
      - set(pages)
    )
    if elsewhere:
      return None, [
        f"lines are given on page {elsewhere}, and the pages read are {pages}: "
        "give each line the page of the report it is printed on"
      ]
    try:
      built = await _from_file(
        request,
        build_report,
        reading,
        pdf.places,
        _source_name(file_name),
        report_id(reading),
      )
    except ReportReaderError:
      raise
    except Exception as exc:  # a reading the report builder cannot take
      return None, [f"the reading could not be built into a report: {exc}"]
    return built, built.problems + built.not_boxed

  async def _queue_standardize(
    self, ctx: OperatorContext, request: _Request, report: str
  ) -> str | None:
    """Queue the standardization operator on the report as its own run, with
    its own record, ceiling and cancel. Returns its operation id."""
    from robosystems.worker.client import enqueue_task

    assert request.standardize is not None
    try:
      queued = await enqueue_task(
        "operator",
        ctx.graph_id,
        ctx.user_id,
        {
          "operator_type": "standardize",
          "query": "Standardize the report the reader loaded.",
          "mode": OperatorMode.EXTENDED.value,
          "history": [],
          "thread_id": None,
          "context": {**request.standardize, "report_id": report},
          "enable_rag": False,
        },
      )
    except Exception as exc:
      logger.warning("Standardization not queued for %s: %s", ctx.graph_id, exc)
      return None
    return str(queued.get("operation_id") or "") or None
