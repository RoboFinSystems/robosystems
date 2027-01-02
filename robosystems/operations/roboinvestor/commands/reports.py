"""Receiving a report into a fund's graph: the issuer it is about, and the
ingest itself.

The importer is shared (``operations/roboledger/commands/report_import``);
this is the receiver's side of it. A report arrives as a holon, as a Tavi
compiled model or as rows, and the last two become a holon first, so every
report in the graph was loaded from a serialization that is stored and can be
downloaded.
"""

from __future__ import annotations

import math
from typing import Any, cast

from sqlalchemy import or_, select
from sqlalchemy.orm import Session
from xbrlkit.author import (
  STATEMENT_TITLES,
  ConceptRow,
  EntityRow,
  FactRow,
  LineRow,
  ReportRows,
  SectionRow,
  SumRow,
)
from xbrlkit.model import XbrlModel
from xbrlkit.namespaces import ENTITY_SCHEME

from robosystems.db.extensions import operator_run_id
from robosystems.models.api.extensions.investor import (
  MAX_REPORT_CONCEPTS,
  MAX_REPORT_FACTS,
  MAX_REPORT_RELATIONSHIPS,
  CreateIssuerRequest,
  IngestReportRequest,
  IngestReportResponse,
  IssuerResponse,
  ReportDeparture,
  ReportRowsInput,
)
from robosystems.models.extensions.entity import Entity
from robosystems.models.extensions.roboledger.report import Report
from robosystems.operations.library.reads.statement_layout import (
  LAID_OUT_STATEMENTS,
  lay_out_statement,
  library_concepts,
)
from robosystems.operations.roboinvestor.commands.report_sources import (
  discard_report_upload,
  published_filing_holon,
  read_report_upload,
)
from robosystems.operations.roboledger.commands.report_import import (
  ReportImportEntityNotFoundError,
  ReportImportRefusedError,
  import_report,
)
from robosystems.operations.roboledger.report_budget import Rehearsal, rehearse
from robosystems.operations.roboledger.report_work import read_holon

LEI_SCHEME = "http://standards.iso.org/iso/17442"
CIK_SCHEME = "http://www.sec.gov/CIK"
# How a report assembled from rows describes its own composition.
ROWS_REPORTING_STYLE = "authored-package"
# The heading a statement laid out by the server hangs from.
SECTION_HEAD_PREFIX = "rs-report"
SECTION_HEAD_NAMESPACE = "https://robosystems.ai/report-sections#"
_SECTION_HEADS = {
  "balance_sheet": ("BalanceSheet", "Balance Sheet"),
  "income_statement": ("IncomeStatement", "Income Statement"),
}


class IssuerAlreadyExistsError(Exception):
  """An issuer with the same identifier is already in the graph."""

  def __init__(self, entity_id: str, name: str) -> None:
    self.entity_id = entity_id
    super().__init__(
      f"An issuer with that identifier already exists: {name} ({entity_id})."
    )


class IngestRequestError(ValueError):
  """The request does not say one thing to ingest."""


class ReportAlreadyHeldError(Exception):
  """The entity already holds a report for the period end and kind, and the
  caller asked that a report already held be kept."""

  def __init__(self, message: str, report_ids: list[str]) -> None:
    self.report_ids = report_ids
    super().__init__(message)


def create_issuer(
  session: Session, body: CreateIssuerRequest, created_by: str
) -> IssuerResponse:
  """Add a company that keeps its books elsewhere, for securities and
  received reports to attach to. Raises ``IssuerAlreadyExistsError`` when an
  entity already carries one of its identifiers."""
  identifiers = [
    column == value
    for column, value in (
      (Entity.lei, body.lei),
      (Entity.cik, body.cik),
      (Entity.tax_id, body.tax_id),
    )
    if value
  ]
  if identifiers:
    existing = (
      session.execute(select(Entity).where(or_(*identifiers))).scalars().first()
    )
    if existing is not None:
      raise IssuerAlreadyExistsError(str(existing.id), str(existing.name))

  entity = Entity(
    name=body.name,
    legal_name=body.legal_name,
    lei=body.lei,
    cik=body.cik,
    tax_id=body.tax_id,
    entity_type=body.entity_type,
    industry=body.industry,
    website=body.website,
    # Not a member of the fund's own reporting group: a counterparty it holds.
    source="linked",
    is_parent=False,
    status="active",
    metadata_={"issuer": True},
    created_by=created_by,
  )
  session.add(entity)
  session.flush()
  return IssuerResponse(
    id=str(entity.id),
    name=str(entity.name),
    legal_name=entity.legal_name,
    lei=entity.lei,
    cik=entity.cik,
    tax_id=entity.tax_id,
    entity_type=entity.entity_type,
  )


def ingest_report(
  session: Session,
  body: IngestReportRequest,
  created_by: str,
  graph_id: str,
) -> IngestReportResponse:
  """Load one report onto an entity: from a holon, a Tavi model or rows in
  the call, or from an uploaded file or a published filing by reference.

  Raises ``IngestRequestError`` unless exactly one source is given,
  ``ReportSourceNotFoundError`` and ``ReportSourceError`` for an upload or a
  filing that is not there or cannot be used,
  ``ReportImportEntityNotFoundError`` for an entity outside the graph,
  ``ReportAlreadyHeldError`` when ``replace_existing`` is off and the
  entity holds a report for the same period end and kind, and
  ``ReportImportRefusedError`` with the reasons when the report cannot be
  read, built or checked.
  """
  given = [
    v
    for v in (body.holon, body.report, body.tavi, body.upload_id, body.filing)
    if v is not None
  ]
  if len(given) != 1:
    raise IngestRequestError(
      "Give exactly one of `holon`, `tavi`, `report`, `upload_id` or `filing`."
    )

  expected: int | None = None
  unplaced: list[str] = []
  departures: list[ReportDeparture] | None = None
  rehearsal: Rehearsal | None = None
  check = {
    "dimensional": body.check_breakdowns,
    "sum_members": sorted(body.sum_member_axes),
  }
  upload_key: str | None = None
  source_filing: dict[str, Any] | None = None
  tavi_text = body.tavi
  holon_text = body.holon or ""
  if body.upload_id is not None:
    kind, text, upload_key = read_report_upload(graph_id, body.upload_id)
    if kind == "tavi":
      tavi_text = text
    else:
      holon_text = text
  elif body.filing is not None:
    holon_text, source_filing = published_filing_holon(body.filing)
  if body.report is not None:
    rehearsal, unplaced, departures = _holon_from_rows(
      session, body.entity_id, body.report, check
    )
  elif tavi_text is not None:
    rehearsal = _holon_from_tavi(tavi_text, check)
  if rehearsal is not None:
    holon_text = rehearsal.holon_text
    # Identical rows collapse to one fact, so the count is the model's own.
    expected = rehearsal.built_facts

  try:
    result = import_report(
      session,
      graph_id,
      holon_text=holon_text,
      entity_id=body.entity_id,
      created_by=created_by,
      name=body.name,
      expected_facts=expected,
      require_source=body.require_source,
      check_breakdowns=body.check_breakdowns,
      sum_member_axes=body.sum_member_axes,
      record_footing_differences=body.record_footing_differences,
      dry_run=body.dry_run,
      replace_existing=body.replace_existing,
      rehearsal=rehearsal,
    )
  except ReportImportRefusedError as exc:
    from robosystems.operations.roboledger.commands.report_import import (
      ALREADY_HELD,
    )

    held = next((p for p in exc.problems if p.get("code") == ALREADY_HELD), None)
    if held is not None:
      raise ReportAlreadyHeldError(
        str(held["message"]), [str(i) for i in held["report_ids"]]
      ) from exc
    if body.report is None:
      raise
    # The holon is what the rows were built into, and it fits the budget.
    built = read_holon(holon_text)
    problems = [_with_terms(built, problem) for problem in exc.problems]
    if unplaced:
      # A value on no statement is the usual reason a total above it is short.
      problems.append(
        {
          "code": "unplaced",
          "message": (
            "No section places these concepts, so no total counts them; give "
            "each a line with the `parent` it sits under: "
            f"{', '.join(unplaced)}."
          ),
        }
      )
    raise ReportImportRefusedError(problems) from exc
  if departures is not None and result.report_id and not result.dry_run:
    report = session.get(Report, result.report_id)
    if report is not None:
      report.metadata_ = {
        **(report.metadata_ or {}),
        "layout": {
          "conforms_to_library": not departures,
          "departures": [d.model_dump(exclude_none=True) for d in departures],
        },
      }
  if upload_key is not None and result.report_id and not result.dry_run:
    # Loaded: the upload has done its work. A dry run keeps it for the load.
    discard_report_upload(upload_key)
  run_id = operator_run_id(session)
  if run_id and result.report_id and not result.dry_run:
    # An operator run's load says which run it was and what it replaced, so
    # a later attempt of that run knows the report for its own.
    loaded = session.get(Report, result.report_id)
    if loaded is not None:
      loaded.metadata_ = {
        **(loaded.metadata_ or {}),
        RUN_STAMP: {
          "operation_id": run_id,
          "replaced_report_ids": list(result.replaced_report_ids),
        },
      }
  return IngestReportResponse(
    dry_run=result.dry_run,
    source_filing=source_filing,
    report_id=result.report_id or None,
    entity_id=result.entity_id,
    period_end=result.period_end,
    kind=result.kind,
    fact_count=result.fact_count,
    section_count=result.structure_count,
    calculations_checked=result.calculations_checked,
    balance_checked=result.balance_checked,
    members_checked=result.members_checked,
    concepts_added=result.concepts_added,
    breakdown_fact_count=result.breakdown_fact_count,
    dimensional_facts_not_loaded=result.dimensional_facts_not_loaded,
    replaced_report_ids=result.replaced_report_ids,
    stale_standardized_report_ids=standardized_from(
      session, result.replaced_report_ids
    ),
    unplaced_concepts=unplaced,
    conforms_to_library=None if departures is None else not departures,
    departures=departures or [],
    footing_differences=result.footing_differences,
    totals_checked=result.totals_checked,
    totals_failed=result.totals_failed,
  )


def _with_terms(model: XbrlModel, problem: dict) -> dict:
  """A total that does not foot, with the date it is for and the lines that
  were counted toward it: what a reader needs to see which line is wrong,
  missing, or sitting under another total."""
  if problem.get("code") != "does_not_foot":
    return problem
  period = next((p for p in model.periods if p.id == problem.get("period")), None)
  network = next(
    (
      n
      for n in model.networks
      if n.kind == "calculation" and n.role_uri == problem.get("role")
    ),
    None,
  )
  if period is None or network is None:
    return problem
  # A total in a column is short of that column's lines, never the report's.
  column = problem.get("breakdown") or {}
  values = {
    fact.concept_qname: fact.numeric_value
    for fact in model.facts
    if fact.period_id == period.id
    and {d.axis_qname: d.member_qname or d.typed_value or "" for d in fact.dims}
    == column
  }
  terms = [
    {"concept": arc.to_qname, "weight": arc.weight, "value": values[arc.to_qname]}
    for arc in network.arcs
    if arc.from_qname == problem.get("concept") and values.get(arc.to_qname) is not None
  ]
  when = (
    f"{period.start.isoformat()} to {period.end.isoformat()}"
    if period.start and period.end
    else period.end.isoformat()
    if period.end
    else None
  )
  return {**problem, "when": when, "terms": terms}


def _holon_from_tavi(tavi_text: str, check: dict[str, Any]) -> Rehearsal:
  """Read a Tavi compiled model and write it as the holon that is stored,
  under the report's budget. A document that would lose a value on the way is
  refused, and so is one past the counts a report takes."""
  return rehearse(
    tavi=tavi_text,
    limits={
      "facts": MAX_REPORT_FACTS,
      "concepts": MAX_REPORT_CONCEPTS,
      "relationships": MAX_REPORT_RELATIONSHIPS,
    },
    check=check,
  )


def _identity(entity: Entity) -> tuple[str, str]:
  """The entity's identifier and the scheme that names it."""
  if entity.lei:
    return str(entity.lei), LEI_SCHEME
  if entity.cik:
    return str(entity.cik), CIK_SCHEME
  return str(entity.id), ENTITY_SCHEME


def _sections(
  session: Session, rows: ReportRowsInput
) -> tuple[list[SectionRow], dict[str, str], list[ReportDeparture]]:
  """The report's sections, with the lines of any primary statement sent
  without them laid out from the library; the headings that needed; and each
  place a statement departs from the library's arrangement.

  Refuses a concept of the firm's own on a primary statement that is not a
  term of a library concept's total: the statement's structure is the
  library's, and the firm's own lines hang from it.
  """
  reported = {fact.concept for fact in rows.facts}
  named = reported | {line.concept for s in rows.sections for line in s.lines}
  library = set(library_concepts(session, named))
  headings = {c.qname for c in rows.concepts if c.abstract}
  sections: list[SectionRow] = []
  heads: dict[str, str] = {}
  problems: list[dict] = []
  departures: list[ReportDeparture] = []
  for section in rows.sections:
    lines = [LineRow.model_validate(line.model_dump()) for line in section.lines]
    head = section.head
    from_library = section.layout == "library" or (section.layout is None and not lines)
    if from_library:
      if section.block_type not in LAID_OUT_STATEMENTS:
        problems.append(
          {
            "code": "row",
            "message": (
              f"section {section.name!r}: only a balance_sheet or an "
              "income_statement is laid out from the library; give this one "
              "its lines."
            ),
          }
        )
        continue
      # A line given wins for its own placement; the lines the library hangs
      # beneath it stay beneath it.
      given = {line.concept for line in lines}
      placement = {
        line.concept: line
        for line in lay_out_statement(session, section.block_type, reported)
      }
      departures.extend(_departures(section.name, lines, placement, library))
      laid_out = [
        LineRow(concept=line.concept, parent=line.parent, weight=line.weight)
        for line in placement.values()
        if line.concept not in given
      ]
      if not laid_out:
        problems.append(
          {
            "code": "row",
            "message": (
              f"section {section.name!r}: none of the values sent is for a "
              f"concept the library places on a {section.block_type}."
            ),
          }
        )
        continue
      lines = laid_out + lines
      if head is None:
        local, label = _SECTION_HEADS[section.block_type]
        head = f"{SECTION_HEAD_PREFIX}:{local}"
        heads[head] = label
    elif not lines:
      problems.append(
        {"code": "row", "message": f"section {section.name!r}: no lines."}
      )
      continue
    elif section.block_type in LAID_OUT_STATEMENTS:
      departures.append(
        ReportDeparture(
          section=section.name,
          kind="own_layout",
          detail=(
            f"{section.name} came with its own lines, so it is not arranged "
            "as the library arranges it."
          ),
        )
      )
    if section.block_type in STATEMENT_TITLES:
      problems.extend(
        _unanchored(section.name, lines, library, headings | {head or ""})
      )
    sections.append(
      SectionRow(
        name=section.name,
        block_type=section.block_type,
        head=head,
        lines=lines,
        sums=[SumRow.model_validate(s.model_dump()) for s in section.sums],
      )
    )
  if problems:
    raise ReportImportRefusedError(problems)
  return sections, heads, departures


def _unanchored(
  section: str, lines: list[LineRow], library: set[str], headings: set[str]
) -> list[dict]:
  """A problem for each concept of the firm's own on a primary statement
  that does not add, line by line, into a library concept."""
  by_concept = {line.concept: line for line in lines}

  def anchored(concept: str, seen: frozenset[str] = frozenset()) -> bool:
    line = by_concept.get(concept)
    if line is None or concept in seen or line.parent is None or line.weight is None:
      return False
    return line.parent in library or anchored(line.parent, seen | {concept})

  return [
    {
      "code": "unanchored",
      "concept": line.concept,
      "message": (
        f"section {section!r}: {line.concept} is not a library concept, so on "
        "a primary statement it needs a `parent` and a `weight` that make it "
        "a term of a library concept's total, directly or through another "
        "line that is. Use a library concept with the document's wording in "
        "`labels` where one fits."
      ),
    }
    for line in lines
    if line.concept not in library
    and line.concept not in headings
    and not anchored(line.concept)
  ]


def _departures(
  section: str, given: list[LineRow], placement: dict, library: set[str]
) -> list[ReportDeparture]:
  """Where the lines given for a statement laid out from the library differ
  from the library's own placement."""
  out: list[ReportDeparture] = []
  for line in given:
    theirs = placement.get(line.concept)
    if theirs is not None:
      if (theirs.parent, theirs.weight) == (line.parent, line.weight):
        continue
      out.append(
        ReportDeparture(
          section=section,
          kind="moved",
          concept=line.concept,
          library_parent=theirs.parent,
          parent=line.parent,
          detail=(
            f"{line.concept} sits under {line.parent or 'the statement'} with "
            f"weight {line.weight}; the library puts it under "
            f"{theirs.parent or 'the statement'} with weight {theirs.weight}."
          ),
        )
      )
    elif line.concept in library:
      out.append(
        ReportDeparture(
          section=section,
          kind="placed",
          concept=line.concept,
          parent=line.parent,
          detail=(
            f"{line.concept} sits under {line.parent or 'the statement'}; the "
            "library does not put it on this statement."
          ),
        )
      )
    else:
      beneath = sorted(
        other.concept
        for other in given
        if other.parent == line.concept and other.concept in library
      )
      if beneath:
        out.append(
          ReportDeparture(
            section=section,
            kind="own_subtotal",
            concept=line.concept,
            parent=line.parent,
            detail=(
              f"{line.concept} is a total of the firm's own over library "
              f"concepts: {', '.join(beneath)}."
            ),
          )
        )
  return out


def _concepts(
  session: Session,
  rows: ReportRowsInput,
  sections: list[SectionRow],
  heads: dict[str, str],
) -> list[ConceptRow]:
  """The declared concepts, then the library's own description of any library
  concept the report uses without declaring it, worded as the document words
  it where the rows say how."""
  concepts = [ConceptRow.model_validate(c.model_dump()) for c in rows.concepts]
  declared = {c.qname for c in concepts}
  for qname, label in heads.items():
    if qname not in declared:
      concepts.append(ConceptRow(qname=qname, label=label, abstract=True))
      declared.add(qname)
  used = {fact.concept for fact in rows.facts}
  for section in sections:
    used.update(line.concept for line in section.lines)
    used.update(q for term in section.sums for q in (term.total, term.term))
    if section.head:
      used.add(section.head)
  for qname, concept in sorted(library_concepts(session, used - declared).items()):
    concepts.append(
      ConceptRow(
        qname=qname,
        label=rows.labels.get(qname) or concept.label,
        kind="monetary" if concept.monetary else "string",
        # str columns; the model validates them against its Literals.
        period_type=cast("Any", concept.period_type),
        balance=cast("Any", concept.balance) if concept.monetary else None,
        abstract=concept.abstract,
      )
    )
  return concepts


# How many values a scale refusal names before it only counts the rest.
_SCALE_EXAMPLES = 5


def _refuse_values_finer_than_their_precision(rows: ReportRowsInput) -> None:
  """Refuse a number that is finer than the precision it is sent with.

  A row has no scale: `decimals` is precision only. A value read off a page
  stated in millions and sent as printed with `decimals: -6` would load a
  million times too small and still pass every total, so a value that is not
  a whole number of the unit its `decimals` names is refused."""
  finer = []
  for fact in rows.facts:
    if fact.decimals is None or fact.decimals >= 0:
      continue
    if isinstance(fact.value, bool) or not isinstance(fact.value, (int, float)):
      continue
    unit = 10.0**-fact.decimals
    if not math.isclose(fact.value, round(fact.value / unit) * unit, abs_tol=0.005):
      finer.append(fact)
  if not finer:
    return
  named = "; ".join(
    f"{fact.concept} {fact.value:,.15g} with decimals {fact.decimals}"
    for fact in finer[:_SCALE_EXAMPLES]
  )
  more = len(finer) - _SCALE_EXAMPLES
  raise ReportImportRefusedError(
    [
      {
        "code": "scale",
        "message": (
          f"{len(finer)} value(s) are finer than the precision they are sent "
          f"with: {named}{f'; and {more} more' if more > 0 else ''}. A value "
          "goes in full units and `decimals` only says how precise it is: a "
          "page stated in millions that prints 25,846 is sent as 25846000000 "
          "with `decimals: -6`. If the value is already in full units, send "
          "the `decimals` it is really precise to."
        ),
      }
    ]
  )


def _holon_from_rows(
  session: Session, entity_id: str, rows: ReportRowsInput, check: dict[str, Any]
) -> tuple[Rehearsal, list[str], list[ReportDeparture]]:
  """Assemble the rows into a holon, under the report's budget; returns it
  with the reported library concepts no section places, and where its
  statements depart from the library's arrangement.

  Refuses a concept of the firm's own that has a value and no line."""
  entity = session.get(Entity, entity_id)
  if entity is None:
    raise ReportImportEntityNotFoundError(f"Entity '{entity_id}' is not in this graph.")
  identifier, scheme = _identity(entity)
  _refuse_values_finer_than_their_precision(rows)
  sections, heads, departures = _sections(session, rows)
  # Counted again here: a statement laid out from the library brings lines
  # the request did not hold.
  laid_out = sum(len(s.lines) + len(s.sums) for s in sections)
  if laid_out > MAX_REPORT_RELATIONSHIPS:
    raise ReportImportRefusedError(
      [
        {
          "code": "too_large",
          "message": (
            f"The report's sections hold {laid_out} lines and sum rows once "
            "laid out; a report takes at most "
            f"{MAX_REPORT_RELATIONSHIPS} in all."
          ),
        }
      ]
    )
  placed = {line.concept for section in sections for line in section.lines}
  unplaced = sorted({fact.concept for fact in rows.facts} - placed)
  namespaces = dict(rows.namespaces)
  if heads:
    namespaces.setdefault(SECTION_HEAD_PREFIX, SECTION_HEAD_NAMESPACE)
  try:
    report = ReportRows(
      report_id=f"{entity_id}-{rows.kind}-{rows.period_end.isoformat()}",
      entity=EntityRow(
        identifier=identifier,
        scheme=scheme,
        name=str(entity.name),
        legal_name=entity.legal_name,
      ),
      reporting_style=ROWS_REPORTING_STYLE,
      period_end=rows.period_end,
      form=rows.kind,
      attributed_to=rows.attributed_to,
      namespaces=namespaces,
      concepts=_concepts(session, rows, sections, heads),
      sections=sections,
      facts=[FactRow.model_validate(f.model_dump()) for f in rows.facts],
    )
  except ValueError as exc:
    raise ReportImportRefusedError([{"code": "row", "message": str(exc)}]) from exc
  rehearsal = rehearse(rows=report.model_dump(mode="json"), check=check)
  # After the build, so a concept nobody declared is named as that first.
  adrift = sorted(set(unplaced) - set(library_concepts(session, set(unplaced))))
  if adrift:
    raise ReportImportRefusedError(
      [
        {
          "code": "unanchored",
          "message": (
            "These concepts are not the library's and no section gives them "
            f"a line: {', '.join(adrift)}. Give each a line: on a statement, "
            "under the `parent` it adds into; otherwise in a table of its own."
          ),
        }
      ]
    )
  return rehearsal, unplaced, departures


RUN_STAMP = "run"


def report_loaded_by_run(session: Session, run_id: str) -> dict[str, Any] | None:
  """The received report an operator run loaded, by the run's own operation
  id: its id, its entity, what the load replaced and the standardized
  reports made from what it replaced. None when the run has loaded none."""
  for report in session.execute(
    select(Report).where(Report.origin == "uploaded").order_by(Report.id)
  ).scalars():
    meta = report.metadata_ or {}
    stamp = meta.get(RUN_STAMP)
    if (
      isinstance(stamp, dict)
      and stamp.get("operation_id") == run_id
      and "standardization" not in meta
    ):
      replaced = [str(i) for i in stamp.get("replaced_report_ids") or []]
      return {
        "report_id": str(report.id),
        "entity_id": str(report.entity_id) if report.entity_id else None,
        "replaced_report_ids": replaced,
        "stale_standardized_report_ids": standardized_from(session, replaced),
      }
  return None


def standardized_from(session: Session, source_report_ids: list[str]) -> list[str]:
  """The standardized reports made from any of these reports. A standardized
  report is not rebuilt when its source is replaced: it says so instead."""
  if not source_report_ids:
    return []
  sources = set(source_report_ids)
  return sorted(
    str(report.id)
    for report in session.execute(select(Report)).scalars()
    if ((report.metadata_ or {}).get("standardization") or {}).get("source_report_id")
    in sources
  )
