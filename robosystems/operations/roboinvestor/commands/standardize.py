"""Standardize a received report into a framework of the fund's own.

A received report keeps the company's own lines. A fund compares companies in
a framework of its own (a taxonomy it loaded with ``create-taxonomy-block``).
Two commands carry a report across:

``set_report_mapping`` stores how one company's lines map into the framework:
one arc per as-reported line, to one framework line, with a sign.

``standardize_report`` projects a received report through that mapping. Four
layers of calculation, each in one place: the report's own tree (as loaded);
the mapping (a framework line's fact is the signed sum of what maps to it);
the framework's totals (its own calculation arcs, never mapped); and the
framework's metrics (its metric blocks, computed here over the result by the
platform's metrics engine). The result is a
second report on the same entity, in the framework's names, whose facts say
which received facts they were made from.
"""

from __future__ import annotations

import math
from collections import Counter
from dataclasses import dataclass, field
from datetime import date
from typing import Any, NamedTuple

from sqlalchemy import case, delete, func, select
from sqlalchemy.orm import Session
from xbrlkit.author import (
  ConceptRow,
  EntityRow,
  FactRow,
  LineRow,
  ReportRows,
  SectionRow,
)
from xbrlkit.check import tolerance

from robosystems.db.extensions import operator_run_id
from robosystems.models.api.extensions.investor import (
  MetricSkipped,
  MetricValue,
  ReplacedStandardizedReport,
  ReportMappingRef,
  ReportMappingResponse,
  SetReportMappingRequest,
  StandardizeReportRequest,
  StandardizeReportResponse,
)
from robosystems.models.api.fact_provenance import (
  DerivedProvenance,
  RollupChild,
  RollupProvenance,
)
from robosystems.models.api.information_block import ComputeMetricsRequest
from robosystems.models.extensions import (
  Association,
  Element,
  Fact,
  FactSet,
  Report,
  Structure,
  Taxonomy,
  VerificationResult,
)
from robosystems.models.extensions.entity import Entity
from robosystems.operations.information_block.metrics import cmd_compute_metrics
from robosystems.operations.roboledger.commands.report_import import import_report
from robosystems.operations.roboledger.report_budget import rehearse
from robosystems.operations.standardization import Override, face_lines, statement_of
from robosystems.operations.standardization.layers import Fixes
from robosystems.operations.standardization.place import UNPLACED
from robosystems.operations.standardization.standardized import (
  STANDARDIZED,
  standardized,
)
from robosystems.operations.standardization.styles import StyleError, load_style

MAPPING_KIND = "report_mapping"
STATEMENT_BLOCK_TYPES = ("income_statement", "balance_sheet", "cash_flow_statement")
COMPUTATION = "report-standardization"
# What the shared title rule calls the three statements a mapping is checked
# against. A filing's sections arrive typed as disclosures, so its statements
# are known by their titles, as the standardization operator knows them.
_FACE_STATEMENTS = frozenset({"income", "balance", "cashflow"})
# A name or a description is read to this length. What a framework or a report
# costs to read is then the number of things in it, whatever is written in them.
MAX_NAME_LENGTH = 500
MAX_DESCRIPTION_LENGTH = 2_000
MAX_UNIT_LENGTH = 64
NO_FACE = (
  "No primary statement was identified in this report, so which face values the "
  "mapping leaves out and whether it counts a line twice were not checked. Name "
  "the statements in face_sections."
)


class StandardizeError(ValueError):
  """The request names something that is not there, or cannot be used."""


class ReviewedMappingError(StandardizeError):
  """The company's mapping for the framework has been reviewed, and the
  caller asked that a reviewed mapping be kept."""

  def __init__(self, company: str, framework: str, held: ReportMappingRef) -> None:
    self.held = held
    super().__init__(
      f"{company} has a reviewed mapping into {framework}: {describe_mapping(held)}. "
      "It was kept and nothing was stored, because `replace_reviewed` is false."
    )


class ReviewedReportError(StandardizeError):
  """The standardized report a store would replace was made through a
  reviewed mapping, and the caller asked that such a report be kept."""

  def __init__(
    self, company: str, framework: str, held: ReplacedStandardizedReport
  ) -> None:
    self.held = held
    super().__init__(
      f"{company} has a standardized report into {framework} for the period: "
      f"{describe_standardized(held)}. It was kept and nothing was stored, "
      "because `replace_reviewed` is false."
    )


def describe_mapping(mapping: ReportMappingRef) -> str:
  """A mapping version in a sentence: its id, its version and its review."""
  if mapping.status != "reviewed":
    return f"{mapping.mapping_id} (version {mapping.version}, {mapping.status})"
  by = f" by {mapping.reviewed_by}" if mapping.reviewed_by else ""
  on = f" on {mapping.reviewed_at[:10]}" if mapping.reviewed_at else ""
  return f"{mapping.mapping_id} (version {mapping.version}, reviewed{by}{on})"


def describe_standardized(report: ReplacedStandardizedReport) -> str:
  """A standardized report in a sentence: its id and the mapping it was made
  through, with that mapping's version and status."""
  version = (
    f", version {report.mapping_version}" if report.mapping_version is not None else ""
  )
  return (
    f"{report.report_id} (made through mapping {report.mapping_id}{version}, "
    f"{report.mapping_status or 'draft'})"
  )


# ── the mapping ──────────────────────────────────────────────────────────


def _clear_unstated_metrics(
  session: Session, taxonomy: Taxonomy, entity_id: str, blocks: list[str]
) -> None:
  """Empty the framework's metric sets for a period no report states.

  A report standardized again for fewer periods leaves the metrics of the
  period it dropped; they would be read as current over values that are gone.
  A period any report of the company still states in the framework's lines
  is kept. The sets stay, empty, as an adjusted view's do.
  """
  if not blocks:
    return
  stated = set(
    session.execute(
      select(Fact.period_end)
      .join(FactSet, FactSet.id == Fact.fact_set_id)
      .join(Report, Report.id == FactSet.report_id)
      .join(Element, Element.id == Fact.element_id)
      .where(
        Report.entity_id == entity_id,
        Element.taxonomy_id == taxonomy.id,
        Fact.value.is_not(None),
      )
      .distinct()
    ).scalars()
  )
  left = session.execute(
    select(FactSet.id).where(
      FactSet.structure_id.in_(blocks),
      FactSet.factset_type == "metric",
      FactSet.scenario_id.is_(None),
      FactSet.entity_id == entity_id,
      FactSet.period_end.not_in(stated),
    )
  ).scalars()
  for fact_set_id in list(left):
    session.execute(delete(Fact).where(Fact.fact_set_id == fact_set_id))
  session.flush()


def _recompute_other_periods(
  session: Session,
  entity_id: str,
  blocks: list[str],
  stored: set[date],
  created_by: str,
) -> None:
  """Compute again the framework's metrics for each period this call did not
  store whose metrics name a value that is gone.

  A period two reports state has its metrics computed over the newest. When
  that report is standardized again without the period, the other report's
  values are what stand, and the metrics follow them: they are not left
  naming values that are gone.
  """
  if not blocks:
    return
  held = session.execute(
    select(FactSet.id, FactSet.structure_id, FactSet.period_start, FactSet.period_end)
    .where(
      FactSet.structure_id.in_(blocks),
      FactSet.factset_type == "metric",
      FactSet.scenario_id.is_(None),
      FactSet.entity_id == entity_id,
      FactSet.period_end.not_in(stored),
    )
    .order_by(FactSet.period_end, FactSet.id)
  ).all()
  for fact_set_id, structure_id, start, end in held:
    named = {
      str(source)
      for provenance in session.execute(
        select(Fact.provenance).where(Fact.fact_set_id == fact_set_id)
      ).scalars()
      for source in (provenance or {}).get("source_fact_ids") or []
    }
    if not named:
      continue
    live = set(
      session.execute(select(Fact.id).where(Fact.id.in_(sorted(named)))).scalars()
    )
    if named <= {str(i) for i in live}:
      # Computed over values that still stand: left as it is.
      continue
    cmd_compute_metrics(
      session,
      ComputeMetricsRequest(
        structure_id=str(structure_id),
        entity_id=entity_id,
        period_start=start,
        period_end=end,
      ),
      created_by,
    )


@dataclass(frozen=True)
class FrameworkStyle:
  """A framework that is an rs-gaap reporting style held in the graph: code
  places a report's lines into it, and a mapping into it holds only fixes."""

  name: str
  version: str
  # statement -> the style's row -> the framework's element for it
  rows: dict[str, dict[str, str]]


def framework_style(taxonomy: Taxonomy) -> FrameworkStyle | None:
  """The style a framework says it is, in its metadata as
  ``style: {name, version, rows: {statement: {row: element}}}``; None for a
  framework of a firm's own."""
  given = (taxonomy.metadata_ or {}).get("style")
  if given is None:
    return None
  try:
    return FrameworkStyle(
      name=str(given["name"]),
      version=str(given["version"]),
      rows={
        str(statement): {str(row): str(q) for row, q in rows.items()}
        for statement, rows in given["rows"].items()
      },
    )
  except (AttributeError, KeyError, TypeError) as exc:
    raise StandardizeError(
      f"{taxonomy.name}: `style` must be {{name, version, rows: "
      "{statement: {row: element}}}}."
    ) from exc


def set_report_mapping(
  session: Session, body: SetReportMappingRequest, created_by: str
) -> ReportMappingResponse:
  """Store one company's mapping into a framework, replacing its earlier one
  and saying which it replaced.

  Raises ``StandardizeError`` when the entity, the framework, a framework
  line or an as-reported line is not in the graph, and
  ``ReviewedMappingError`` when ``replace_reviewed`` is off and the earlier
  mapping has been reviewed.

  Called by an operator run, the stored version remembers the run and what
  it replaced. A later attempt of the same run that stores again is told
  what the first attempt replaced, not its own earlier draft.
  """
  # Locked, so two calls for one company make versions 1 and 2, never 1 twice.
  entity = session.get(Entity, body.entity_id, with_for_update=True)
  if entity is None:
    raise StandardizeError(f"Entity '{body.entity_id}' is not in this graph.")
  taxonomy = session.get(Taxonomy, body.target_taxonomy_id)
  if taxonomy is None:
    raise StandardizeError(
      f"Taxonomy '{body.target_taxonomy_id}' is not in this graph."
    )
  target = _target(session, taxonomy)
  style = framework_style(taxonomy)

  problems: list[str] = []
  if style is None:
    if not body.rules:
      problems.append("a mapping takes at least one rule")
    if body.fixes:
      problems.append(f"{taxonomy.name} is not a reporting style, so it takes no fixes")
  else:
    if body.rules or body.ties:
      problems.append(
        f"{taxonomy.name} is a reporting style: code places a report's lines "
        "into it, so a mapping holds `fixes` and no rules or ties"
      )
    for fix in body.fixes:
      rows = style.rows.get(fix.statement, {})
      if fix.move in ("is", "answered") and fix.row not in rows.values():
        problems.append(
          f"'{fix.row}' is not a row of {taxonomy.name} on the {fix.statement} "
          "statement"
        )
      if fix.move not in ("is", "answered") and fix.row is not None:
        problems.append(f"'{fix.line}': only `is` and `answered` name a row")
  wanted = {term.element for rule in body.rules for term in rule.terms}
  wanted |= {term.element for tie in body.ties for term in tie.reported}
  wanted |= {rule.remainder.reported for rule in body.rules if rule.remainder}
  sources = {
    e.qname: e
    for e in session.execute(select(Element).where(Element.qname.in_(wanted))).scalars()
  }
  for qname in sorted(wanted - set(sources)):
    problems.append(f"no element '{qname}' in this graph")
  seen: dict[str, str] = {}
  for target_qname, times in Counter(rule.target for rule in body.rules).items():
    if times > 1:
      problems.append(f"'{target_qname}' has {times} rules; a line takes one")
  for rule in body.rules:
    line = target.elements.get(rule.target)
    if line is None or rule.target not in target.lines:
      problems.append(f"'{rule.target}' is not a line of {taxonomy.name}")
    if not rule.terms and rule.remainder is None and rule.absent is None:
      problems.append(f"'{rule.target}' has no terms: say why with `absent`")
    if rule.remainder and rule.terms:
      problems.append(f"'{rule.target}' is a remainder and takes no terms")
    if rule.remainder and rule.remainder.of not in target.totals:
      problems.append(f"'{rule.remainder.of}' is not a total of {taxonomy.name}")
    elif rule.remainder and rule.target not in {
      term for term, _ in target.totals[rule.remainder.of]
    }:
      problems.append(f"'{rule.target}' is not a term of {rule.remainder.of}")
    for term in rule.terms:
      if term.element in seen:
        problems.append(
          f"'{term.element}' feeds both {seen[term.element]} and {rule.target}"
        )
      seen[term.element] = rule.target
  for tie in body.ties:
    if tie.target not in target.elements:
      problems.append(f"'{tie.target}' is not in {taxonomy.name}")
  if problems:
    raise StandardizeError("; ".join(problems))

  # Read under their own lock: a review being recorded is either seen here or
  # waits for this call, so the check and the delete below are one decision.
  earlier = _mapping_structures(session, body.entity_id, taxonomy.id, lock=True)
  made = _made_through(session, {str(old.id) for old in earlier})
  held = [_mapping_ref(old, made) for old in earlier]
  if not body.replace_reviewed:
    reviewed = next((m for m in held if m.status == "reviewed"), None)
    if reviewed is not None:
      raise ReviewedMappingError(str(entity.name), str(taxonomy.name), reviewed)
  run_id = operator_run_id(session)
  replaced: list[ReportMappingRef] = []
  for old, ref in zip(earlier, held, strict=True):
    own = _own_attempt(old.metadata_, run_id)
    replaced += [ref] if own is None else _refs(ReportMappingRef, own)
  version = 1 + max((int(s.metadata_.get("version", 0)) for s in earlier), default=0)
  for old, ref in zip(earlier, held, strict=True):
    _record_standing(session, ref)
    session.execute(delete(Association).where(Association.structure_id == old.id))
    session.delete(old)
  session.flush()

  structure = Structure(
    name=f"Mapping: {entity.name} to {taxonomy.name}",
    block_type="custom",
    taxonomy_id=taxonomy.id,
    entity_id=body.entity_id,
    metadata_={
      "kind": MAPPING_KIND,
      "version": version,
      "status": "draft",
      "rules": {
        rule.target: {
          k: v
          for k, v in (
            ("absent", rule.absent),
            ("note", rule.note),
            ("remainder", rule.remainder.model_dump() if rule.remainder else None),
          )
          if v is not None
        }
        for rule in body.rules
      },
      "ties": [tie.model_dump() for tie in body.ties],
      **({"fixes": [fix.model_dump() for fix in body.fixes]} if style else {}),
      **_run_stamp(run_id, replaced),
    },
    created_by=created_by,
  )
  session.add(structure)
  session.flush()
  arcs = 0
  for rule in body.rules:
    for order, term in enumerate(rule.terms):
      session.add(
        Association(
          structure_id=structure.id,
          from_element_id=sources[term.element].id,
          to_element_id=target.elements[rule.target].id,
          association_type="mapping",
          order_value=float(order),
          weight=term.weight,
          suggested_by=body.suggested_by,
          created_by=created_by,
        )
      )
      arcs += 1
  session.flush()
  return ReportMappingResponse(
    mapping_id=str(structure.id),
    entity_id=body.entity_id,
    target_taxonomy_id=str(taxonomy.id),
    version=version,
    status="draft",
    rule_count=len(body.rules),
    arc_count=arcs,
    replaced=replaced,
  )


def _mapping_structures(
  session: Session, entity_id: str, taxonomy_id: str, lock: bool = False
) -> list[Structure]:
  query = (
    select(Structure)
    .where(
      Structure.taxonomy_id == taxonomy_id,
      Structure.entity_id == entity_id,
      Structure.block_type == "custom",
    )
    .order_by(Structure.id)
  )
  if lock:
    # Read again once the lock is had, whatever the session already holds.
    query = query.with_for_update().execution_options(populate_existing=True)
  rows = session.execute(query).scalars()
  return [s for s in rows if (s.metadata_ or {}).get("kind") == MAPPING_KIND]


def _made_through(session: Session, mapping_ids: set[str]) -> dict[str, list[str]]:
  """Each mapping's standardized reports, by the mapping id they record."""
  out: dict[str, list[str]] = {}
  if not mapping_ids:
    return out
  for report_id, meta in session.execute(
    select(Report.id, Report.metadata_).order_by(Report.id)
  ).all():
    made = (meta or {}).get("standardization")
    if isinstance(made, dict) and str(made.get("mapping_id")) in mapping_ids:
      out.setdefault(str(made["mapping_id"]), []).append(str(report_id))
  return out


def _record_standing(session: Session, going: ReportMappingRef) -> None:
  """Write a mapping version's standing onto the reports made through it, as
  the version goes: whether it had been reviewed, by whom and when. While a
  version is held its own record says so; once it is replaced, each report
  made through it is the only place left that can."""
  if not going.standardized_report_ids:
    return
  for report in session.execute(
    select(Report).where(Report.id.in_(going.standardized_report_ids))
  ).scalars():
    meta = dict(report.metadata_ or {})
    meta["standardization"] = {
      **(meta.get("standardization") or {}),
      "mapping_status": going.status,
      "mapping_reviewed_by": going.reviewed_by,
      "mapping_reviewed_at": going.reviewed_at,
    }
    report.metadata_ = meta


def _mapping_ref(mapping: Structure, made: dict[str, list[str]]) -> ReportMappingRef:
  meta = mapping.metadata_ or {}
  return ReportMappingRef(
    mapping_id=str(mapping.id),
    version=int(meta.get("version", 0)),
    status=str(meta.get("status", "draft")),
    reviewed_by=meta.get("reviewed_by"),
    reviewed_at=meta.get("reviewed_at"),
    standardized_report_ids=made.get(str(mapping.id), []),
  )


# What an operator run leaves on a record it stores: its operation id, and
# what that store replaced.
_RUN = "run"


def _run_stamp(run_id: str | None, replaced: list[Any]) -> dict[str, Any]:
  if not run_id:
    return {}
  return {
    _RUN: {
      "operation_id": run_id,
      "replaced": [record.model_dump(mode="json") for record in replaced],
    }
  }


def _own_attempt(
  meta: dict[str, Any] | None, run_id: str | None
) -> list[dict[str, Any]] | None:
  """What the run's own earlier attempt replaced when it stored this record;
  None for a record any other caller stored."""
  stamp = (meta or {}).get(_RUN)
  if not run_id or not isinstance(stamp, dict) or stamp.get("operation_id") != run_id:
    return None
  return [r for r in stamp.get("replaced") or [] if isinstance(r, dict)]


def _refs[T: (ReportMappingRef, ReplacedStandardizedReport)](
  model: type[T], rows: list[dict[str, Any]]
) -> list[T]:
  return [model.model_validate(row) for row in rows]


@dataclass(frozen=True)
class HeldMapping:
  """A company's mapping as held, and where an operator run stored it, the
  run and what its store replaced."""

  ref: ReportMappingRef
  run_id: str | None = None
  replaced: tuple[ReportMappingRef, ...] = ()


def held_report_mappings(
  session: Session, entity_id: str, taxonomy_id: str
) -> list[HeldMapping]:
  """What setting a mapping for the company and framework would replace:
  the mapping held now, with its review. Empty when there is none."""
  held = _mapping_structures(session, entity_id, taxonomy_id)
  made = _made_through(session, {str(mapping.id) for mapping in held})
  out: list[HeldMapping] = []
  for mapping in held:
    stamp = (mapping.metadata_ or {}).get(_RUN)
    run_id = stamp.get("operation_id") if isinstance(stamp, dict) else None
    out.append(
      HeldMapping(
        ref=_mapping_ref(mapping, made),
        run_id=str(run_id) if run_id else None,
        replaced=tuple(
          _refs(ReportMappingRef, _own_attempt(mapping.metadata_, run_id) or [])
        ),
      )
    )
  return out


def _standardized_kind(session: Session, taxonomy: Taxonomy) -> str:
  """What a standardized report into the framework is called. The importer
  names a report's sections by its kind, so where another taxonomy in the
  graph has the same name the framework's id is added: each then has its own
  report for a period."""
  kind = f"Standardized: {taxonomy.name}"
  namesake = session.execute(
    select(Taxonomy.id)
    .where(Taxonomy.name == taxonomy.name, Taxonomy.id != taxonomy.id)
    .limit(1)
  ).first()
  return f"{kind} ({taxonomy.id})" if namesake else kind


def _standardized_slot(
  session: Session, entity_id: str, taxonomy: Taxonomy, period_end: date
) -> list[Report]:
  """The standardized report a store for the company, framework and period
  end takes the place of. The framework is known by the id every
  standardized report records, never by its name, so two frameworks of one
  name do not share a report."""
  rows = session.execute(
    select(Report)
    .where(
      Report.origin == "uploaded",
      Report.entity_id == entity_id,
      Report.period_end == period_end,
    )
    .order_by(Report.id)
  ).scalars()
  out: list[Report] = []
  for report in rows:
    meta = report.metadata_ or {}
    made = meta.get("standardization")
    if not isinstance(made, dict):
      continue
    target = made.get("target_taxonomy_id")
    # A record with no framework id on it is told by its kind, as it was.
    named = (meta.get("import") or {}).get("kind") == f"Standardized: {taxonomy.name}"
    if target == str(taxonomy.id) or (target is None and named):
      out.append(report)
  return out


def _remove_renamed(
  session: Session,
  graph_id: str,
  entity: Entity,
  slot: list[Report],
  kind: str,
  removed_by: str,
) -> None:
  """Remove the framework's own earlier report for the period where it is
  stored under another kind than the one about to be loaded, as happens once
  a second taxonomy takes or gives up the framework's name. The load replaces
  only a report of its own kind, so this one is removed here."""
  from sqlalchemy import event

  from robosystems.operations.roboledger.commands.report_import import (
    delete_received_reports,
  )
  from robosystems.operations.roboledger.commands.reports import (
    delete_report_artifacts,
  )

  renamed = [
    str(held.id)
    for held in slot
    if ((held.metadata_ or {}).get("import") or {}).get("kind") != kind
  ]
  if not renamed:
    return
  # The company first, then the vocabulary, as a load takes them.
  session.get(Entity, entity.id, with_for_update=True)
  delete_received_reports(session, renamed, removed_by)
  event.listen(
    session,
    "after_commit",
    lambda _session: delete_report_artifacts(graph_id, renamed),
    once=True,
  )


def _standardized_ref(session: Session, report: Report) -> ReplacedStandardizedReport:
  """A standardized report with the mapping it records. While that mapping
  version is held, its own standing is the answer, so a review recorded or
  taken back since the report was made is read here. Once the version has
  been replaced, the report's record is: the standing was written on it as
  the version went."""
  made = (report.metadata_ or {}).get("standardization") or {}
  status = str(made.get("mapping_status") or "draft")
  mapping = (
    session.get(Structure, made["mapping_id"]) if made.get("mapping_id") else None
  )
  if mapping is not None and (mapping.metadata_ or {}).get("kind") == MAPPING_KIND:
    status = str((mapping.metadata_ or {}).get("status") or "draft")
  version = made.get("mapping_version")
  return ReplacedStandardizedReport(
    report_id=str(report.id),
    period_end=report.period_end,
    mapping_id=made.get("mapping_id"),
    mapping_version=int(version) if version is not None else None,
    mapping_status=status,
  )


def held_standardized_reports(
  session: Session, entity_id: str, taxonomy_id: str, period_end: date
) -> list[ReplacedStandardizedReport]:
  """What storing a standardized report for the company, framework and
  period end would replace, each with its mapping's status."""
  taxonomy = session.get(Taxonomy, taxonomy_id)
  if taxonomy is None:
    return []
  return [
    _standardized_ref(session, report)
    for report in _standardized_slot(session, entity_id, taxonomy, period_end)
  ]


def rehearse_report_mapping(
  session: Session,
  mapping: SetReportMappingRequest,
  report_id: str,
  created_by: str,
  graph_id: str,
  *,
  period_end: date | None = None,
  period_start: date | None = None,
  face_sections: list[str] | None = None,
) -> StandardizeReportResponse:
  """The checks a mapping would get against a report, with nothing stored:
  the mapping is set and the report standardized as a dry run inside a
  savepoint that is then rolled back, so the company's own mapping stands
  untouched whatever the answer. The ``mapping_id`` in the answer names
  nothing afterwards.

  Raises what ``set_report_mapping`` and ``standardize_report`` raise.
  """
  point = session.begin_nested()
  try:
    drafted = set_report_mapping(
      session, mapping.model_copy(update={"replace_reviewed": True}), created_by
    )
    return standardize_report(
      session,
      StandardizeReportRequest(
        report_id=report_id,
        mapping_id=drafted.mapping_id,
        period_end=period_end,
        period_start=period_start,
        face_sections=face_sections or [],
        all_periods=True,
        dry_run=True,
      ),
      created_by,
      graph_id,
    )
  finally:
    if point.is_active:
      point.rollback()


# ── the framework ────────────────────────────────────────────────────────


@dataclass
class _Projection:
  """One period of a report standardized: the framework's values, what each
  was made from, and the checks on them."""

  end: date
  start: date | None
  unit: str
  values: dict[str, float | None]
  status: dict[str, str]
  made_from: dict[str, list[tuple[str, float]]]
  facts: dict[str, ReportedFact]
  checks: list[dict[str, Any]]
  coverage: dict[str, int]
  left: list[dict[str, Any]]
  problems: list[str]
  warnings: list[str]
  lines: list[dict[str, Any]]
  # The unit the period's values are rounded to.
  rounding: float = 1.0
  # A remainder line -> (the reported total, the framework terms taken out).
  remainder_of: dict[str, tuple[str, list[str]]] = field(default_factory=dict)
  # Totals stored without their terms beside them: ones the report states and
  # the values under them do not come to.
  unfooted: frozenset[str] = frozenset()


class ReportedFact(NamedTuple):
  """One value a received report states, as far as a mapping reads it."""

  id: str
  value: Any
  unit: str | None
  period_start: date | None
  period_end: date
  decimals: Any


class FrameworkElement(NamedTuple):
  """One element of a framework, as far as a mapping reads it."""

  id: str
  qname: str | None
  name: str
  period_type: str | None
  balance_type: str | None
  description: str | None
  is_abstract: bool


class FrameworkStatement(NamedTuple):
  """One statement of a framework: the section that lists its lines."""

  id: str
  block_type: str
  name: str


@dataclass
class _Target:
  """A framework as the projection needs it: its lines (filled by a
  mapping), its totals (computed from its own calculation arcs) and the
  statements that list them."""

  taxonomy: Taxonomy
  elements: dict[str, FrameworkElement] = field(default_factory=dict)  # by qname
  # total qname -> [(term qname, weight)], in arc order
  totals: dict[str, list[tuple[str, float]]] = field(default_factory=dict)
  lines: set[str] = field(default_factory=set)
  # statement structure -> its elements in presentation order
  statements: list[tuple[FrameworkStatement, list[str]]] = field(default_factory=list)
  order: list[str] = field(default_factory=list)  # totals, terms before totals
  # statement structure id -> its own totals, for what stays inside a statement
  calc: dict[str, dict[str, list[tuple[str, float]]]] = field(default_factory=dict)


def _target(session: Session, taxonomy: Taxonomy) -> _Target:
  out = _Target(taxonomy=taxonomy)
  # Read as plain columns, a row at a time, each text cut to a length.
  by_id: dict[str, FrameworkElement] = {}
  defined_in: dict[str, str] = {}
  for row in session.execute(
    select(
      Element.id,
      Element.qname,
      func.left(Element.name, MAX_NAME_LENGTH),
      Element.period_type,
      Element.balance_type,
      func.left(Element.description, MAX_DESCRIPTION_LENGTH),
      Element.is_abstract,
    ).where(Element.taxonomy_id == taxonomy.id)
  ):
    element = FrameworkElement(str(row[0]), *row[1:])
    by_id[element.id] = element
    if element.qname:
      out.elements[element.qname] = element
  structures = [
    FrameworkStatement(str(row[0]), *row[1:])
    for row in session.execute(
      select(Structure.id, Structure.block_type, Structure.name).where(
        Structure.taxonomy_id == taxonomy.id,
        Structure.block_type.in_(STATEMENT_BLOCK_TYPES),
      )
    )
  ]
  for structure in sorted(
    structures, key=lambda s: STATEMENT_BLOCK_TYPES.index(s.block_type)
  ):
    listed: list[str] = []
    for from_id, to_id, kind, weight in session.execute(
      select(
        Association.from_element_id,
        Association.to_element_id,
        Association.association_type,
        Association.weight,
      )
      .where(Association.structure_id == structure.id)
      # A framework need not number a total's terms. Ids sort as written, so
      # terms that tie keep the order the framework gives them.
      .order_by(Association.order_value, Association.id)
    ):
      up, down = by_id.get(str(from_id)), by_id.get(str(to_id))
      if up is None or down is None or not up.qname or not down.qname:
        continue
      if kind == "calculation":
        term = (down.qname, _weight(weight))
        # A total listed on two statements is computed once, from the terms
        # of the first that gives them.
        if defined_in.setdefault(up.qname, str(structure.id)) == str(structure.id):
          out.totals.setdefault(up.qname, []).append(term)
        out.calc.setdefault(str(structure.id), {}).setdefault(up.qname, []).append(term)
      elif kind == "presentation" and not down.is_abstract:
        listed.append(down.qname)
    out.statements.append((structure, listed))
  for _, listed in out.statements:
    out.lines |= {q for q in listed if q not in out.totals}
  # Terms before the totals that use them.
  done: set[str] = set()

  def visit(qname: str, path: frozenset[str]) -> None:
    if qname in done or qname not in out.totals:
      return
    if qname in path:
      raise StandardizeError(f"'{qname}' is a term of its own total")
    for term, _ in out.totals[qname]:
      visit(term, path | {qname})
    done.add(qname)
    out.order.append(qname)

  for qname in out.totals:
    visit(qname, frozenset())
  return out


# ── the projection ───────────────────────────────────────────────────────


def _weight(weight: Any) -> float:
  return 1.0 if weight is None else float(weight)


def _rounding(facts: Any) -> float:
  """The unit a report's values are rounded to (1000000 for millions), from
  the precision most of them state (the coarser, where two are as common);
  1 where none says."""
  stated: Counter[int] = Counter()
  for fact in facts:
    try:
      stated[int(str(fact.decimals))] += 1
    except TypeError, ValueError:
      continue
  if not stated:
    return 1.0
  most = max(stated.values())
  return float(10 ** -min(d for d, n in stated.items() if n == most))


def _identities(taxonomy: Taxonomy) -> list[tuple[str, list[tuple[str, float]]]]:
  """The framework's identities (sums that must come to zero), kept in its
  metadata as ``identities: [{name, terms: [[qname, weight], …]}]``."""
  out = []
  try:
    for identity in (taxonomy.metadata_ or {}).get("identities") or []:
      out.append(
        (str(identity["name"]), [(str(t), float(w)) for t, w in identity["terms"]])
      )
  except (KeyError, TypeError, ValueError) as exc:
    raise StandardizeError(
      f"{taxonomy.name}: `identities` must be a list of "
      "{name, terms: [[qname, weight], …]}."
    ) from exc
  return out


def _num(fact: ReportedFact) -> float:
  return float(fact.value) if fact.value is not None else 0.0


def _weighted(parts: list[tuple[str, float]], values: dict[str, float | None]) -> float:
  """Σ weight·value over ``parts``, each known to have a value."""
  return sum(w * (values[t] or 0.0) for t, w in parts)


def _names(session: Session, stmt: Any) -> dict[str, str]:
  """An ``(element id, qname)`` query as a mapping, without the unnamed."""
  return {str(i): str(q) for i, q in session.execute(stmt).all() if q}


def _stated(
  session: Session, set_ids: list[str]
) -> list[tuple[ReportedFact, str | None, str | None]]:
  """A report's values, each beside its concept's qname and name.

  A concept is read once, however many values state it, and each value as
  plain columns: what a report costs to read is then its number of values.
  The values come in the order of their ids, so where a report states a
  line twice for one period the one read first is the same on every read. A
  unit or a precision longer than any real one is read as not given: cut
  short, two units could read as one.
  """
  if not set_ids:
    return []
  stated = (Fact.fact_set_id.in_(set_ids), Fact.value.is_not(None))
  named = {
    element_id: (qname, name)
    for element_id, qname, name in session.execute(
      select(Element.id, Element.qname, func.left(Element.name, MAX_NAME_LENGTH)).where(
        Element.id.in_(select(Fact.element_id).where(*stated))
      )
    )
  }
  return [
    (ReportedFact(str(fact_id), *columns), *named[element_id])
    for fact_id, element_id, *columns in session.execute(
      select(
        Fact.id,
        Fact.element_id,
        Fact.value,
        case((func.length(Fact.unit) <= MAX_UNIT_LENGTH, Fact.unit)),
        Fact.period_start,
        Fact.period_end,
        case((func.length(Fact.decimals) <= MAX_UNIT_LENGTH, Fact.decimals)),
      )
      .where(*stated)
      .order_by(Fact.id)
    )
    if element_id in named
  ]


def _reach(start: str, edges: dict[str, set[str]]) -> set[str]:
  seen: set[str] = set()
  stack = list(edges.get(start, ()))
  while stack:
    node = stack.pop()
    if node not in seen:
      seen.add(node)
      stack.extend(edges.get(node, ()))
  return seen


def standardize_report(
  session: Session,
  body: StandardizeReportRequest,
  created_by: str,
  graph_id: str,
  *,
  target: _Target | None = None,
) -> StandardizeReportResponse:
  """Project a received report through its entity's mapping and store the
  result as a report in the framework's names.

  Nothing is stored when a check fails, unless ``store_with_failures`` is
  set; ``dry_run`` never stores. Raises ``StandardizeError`` for a report or
  mapping that is not there. A caller that has read the mapping's framework
  already passes it as ``target``, so it is read once.
  """
  report = session.get(Report, body.report_id)
  if report is None or not report.entity_id:
    raise StandardizeError(
      f"Report '{body.report_id}' is not a report on an entity here."
    )
  mapping = session.get(Structure, body.mapping_id)
  if mapping is None or (mapping.metadata_ or {}).get("kind") != MAPPING_KIND:
    raise StandardizeError(f"'{body.mapping_id}' is not a report mapping.")
  if mapping.entity_id != report.entity_id:
    raise StandardizeError("The mapping belongs to another entity than the report.")
  taxonomy = session.get(Taxonomy, mapping.taxonomy_id)
  entity = session.get(Entity, report.entity_id)
  if taxonomy is None or entity is None:
    raise StandardizeError("The mapping's framework or the report's entity is gone.")
  if target is None or target.taxonomy.id != taxonomy.id:
    target = _target(session, taxonomy)
  meta = mapping.metadata_ or {}
  style = framework_style(taxonomy)

  # Layer 1: the report's own facts for the year, and its own tree.
  sets = session.execute(
    select(FactSet.id, FactSet.structure_id).where(
      FactSet.report_id == report.id, FactSet.structure_id.is_not(None)
    )
  ).all()
  rows = _stated(session, [s.id for s in sets])

  ever_stated = {qname for _, qname, _ in rows if qname}
  rules = meta.get("rules")
  ties = meta.get("ties") or []
  if not isinstance(rules, dict) or not isinstance(ties, list):
    raise StandardizeError(f"'{body.mapping_id}' is not a report mapping.")
  identities = _identities(taxonomy)

  # What every period shares: the report's own tree, and the mapping's arcs.
  children: dict[str, set[str]] = {}
  parents: dict[str, set[str]] = {}
  structure_ids = [s.structure_id for s in sets]
  face_ids = {
    str(s.id)
    for s in session.execute(
      select(
        Structure.id, Structure.block_type, Structure.name, Structure.description
      ).where(Structure.id.in_(structure_ids))
    ).all()
    if s.block_type in STATEMENT_BLOCK_TYPES
    or any(s.name.endswith(name) for name in body.face_sections)
    or statement_of(s.description) in _FACE_STATEMENTS
  }
  on_face = Association.structure_id.in_(face_ids)
  qname_of = _names(
    session,
    select(Element.id, Element.qname).where(
      Element.id.in_(select(Association.from_element_id).where(on_face))
      | Element.id.in_(select(Association.to_element_id).where(on_face))
    ),
  )
  for from_id, to_id in session.execute(
    select(Association.from_element_id, Association.to_element_id).where(
      Association.structure_id.in_(face_ids),
      Association.association_type == "calculation",
    )
  ).all():
    up, down = qname_of.get(str(from_id)), qname_of.get(str(to_id))
    if up and down:
      children.setdefault(up, set()).add(down)
      parents.setdefault(down, set()).add(up)
  # Layer 2: the lines the mapping fills.
  arcs = session.execute(
    select(Association.from_element_id, Association.to_element_id, Association.weight)
    .where(
      Association.structure_id == mapping.id,
      Association.association_type == "mapping",
    )
    .order_by(Association.order_value)
  ).all()
  source_qname = _names(
    session,
    select(Element.id, Element.qname).where(
      Element.id.in_([a.from_element_id for a in arcs])
    ),
  )
  target_qname = {str(e.id): q for q, e in target.elements.items()}
  terms_of: dict[str, list[tuple[str, float]]] = {}
  used: dict[str, str] = {}
  arc_problems: list[str] = []
  for arc in arcs:
    line = target_qname.get(str(arc.to_element_id))
    source = source_qname.get(str(arc.from_element_id))
    if line is None or source is None:
      continue
    terms_of.setdefault(line, []).append((source, _weight(arc.weight)))
    if source in used and used[source] != line:
      arc_problems.append(f"'{source}' feeds both {used[source]} and {line}")
    used[source] = line

  # A total the report itself does not foot is a weaker thing to map or to
  # tie to: say so, without stopping.
  broken = {
    str(detail.get("parent"))
    for detail in session.execute(
      select(VerificationResult.detail).where(
        VerificationResult.structure_id.in_(structure_ids),
        VerificationResult.status == "fail",
      )
    ).scalars()
    if isinstance(detail, dict)
  }

  def period_facts(
    end: date, start: date | None, unit: str | None
  ) -> tuple[
    date | None, str, dict[str, ReportedFact], dict[str, str | None], dict[str, str]
  ]:
    """What the report states for one period in one unit: the period's start,
    the unit, and each element's fact, name and any other unit it is in."""
    if start is None:
      spans = Counter(
        f.period_start
        for f, _, _ in rows
        if f.period_end == end and f.period_start and (end - f.period_start).days > 300
      )
      start = spans.most_common(1)[0][0] if spans else None
    given = unit
    unit = (
      unit
      or body.unit
      or (
        Counter(
          f.unit for f, _, _ in rows if f.period_end == end and len(f.unit or "") == 3
        ).most_common(1)
        or [(None, 0)]
      )[0][0]
    )
    if unit is None:
      raise StandardizeError(
        f"The report states no monetary value for the period to {end.isoformat()}."
      )
    facts: dict[str, ReportedFact] = {}
    names: dict[str, str | None] = {}
    other_unit: dict[str, str] = {}
    for fact, qname, name in rows:
      if fact.period_end != end or not qname:
        continue
      if fact.period_start not in (None, start):
        continue
      if fact.unit != unit:
        other_unit[qname] = str(fact.unit)
        continue
      facts.setdefault(qname, fact)
      names[qname] = name
    if not facts and given is None:
      raise StandardizeError(
        f"The report states no value in {unit} for the period to {end.isoformat()}."
      )
    return start, unit, facts, names, other_unit

  def project(end: date, start: date | None, unit: str | None) -> _Projection:
    """One period of the report, through the mapping, with its checks."""
    given = unit
    start, unit, facts, names, other_unit = period_facts(end, start, unit)
    face = {q for q in qname_of.values() if q in facts}
    problems = list(arc_problems)

    unit_size = body.stated_in or _rounding(facts.values())
    values: dict[str, float | None] = {}
    status: dict[str, str] = {}
    made_from: dict[str, list[tuple[str, float]]] = {}
    counted: dict[str, int] = {}
    plugged: set[str] = set()
    remainder_of: dict[str, tuple[str, list[str]]] = {}
    # A framework statement is stated for the period when at least half of
    # its mapped lines have a source value there.
    in_stated: set[str] = set()
    for _, listed in target.statements:
      fed = [q for q in listed if q in target.lines and terms_of.get(q)]
      have = sum(1 for q in fed if any(t in facts for t, _ in terms_of[q]))
      if fed and have * 2 >= len(fed):
        in_stated.update(listed)
    for line in sorted(target.lines):
      rule = rules.get(line)
      terms = terms_of.get(line, [])
      if rule is None and not terms:
        values[line], status[line], counted[line] = None, "no rule", 0
        problems.append(f"the mapping has no rule for {line}")
        continue
      rule = rule or {}
      if rule.get("remainder"):
        continue
      if not terms:
        # "The company has none" holds only where the statement is stated.
        none = rule.get("absent") == "none" and line in in_stated
        values[line] = 0.0 if none else None
        status[line] = "none reported" if none else "not read yet"
        counted[line] = 0
        made_from[line] = []
        continue
      present = [(q, w) for q, w in terms if q in facts]
      for q, _ in terms:
        # A line the company states in one year and not another is not a
        # fault; one the report never states is.
        if q not in facts and q in other_unit:
          problems.append(f"{line}: '{q}' is stated in {other_unit[q]}, not {unit}")
        elif q not in facts and q not in ever_stated:
          problems.append(f"{line}: '{q}' has no value in the report")
      if len(present) < len(terms) and line not in in_stated:
        # In a statement the period does not state, a line is not available
        # unless every one of its terms has a value: never zero, and never
        # the sum of the part that happens to be stated elsewhere.
        values[line], status[line], counted[line] = None, "not stated", 0
        continue
      values[line] = sum(w * _num(facts[q]) for q, w in present)
      status[line], made_from[line], counted[line] = "mapped", present, len(present)

    def total_of(qname: str) -> None:
      parts = target.totals[qname]
      for term, _ in parts:
        if term in target.totals and term not in values:
          total_of(term)
      missing = [t for t, _ in parts if values.get(t) is None]
      values[qname] = None if missing else _weighted(parts, values)
      status[qname] = (
        f"not available: needs {', '.join(missing)}" if missing else "computed"
      )
      counted[qname] = sum(counted.get(t, 0) for t, _ in parts)

    # A remainder: what a reported total leaves once the other lines under the
    # same framework total are taken out. A plug, and marked as one.
    for line, rule in rules.items():
      spec = rule.get("remainder")
      if not spec or line not in target.lines:
        continue
      whole = target.totals.get(spec.get("of"), [])
      weight = next((w for t, w in whole if t == line), 0.0)
      if not weight:
        problems.append(f"{line}: no longer a term of {spec.get('of')}")
        values[line], status[line], counted[line] = None, "remainder not available", 0
        continue
      others = [(t, w) for t, w in whole if t != line]
      for t, _ in others:
        if t in target.totals and t not in values:
          total_of(t)
      fact = facts.get(spec.get("reported"))
      if fact is None or any(values.get(t) is None for t, _ in others):
        values[line], status[line], counted[line] = None, "remainder not available", 0
        continue
      values[line] = (_num(fact) - _weighted(others, values)) / weight
      status[line] = "remainder"
      remainder_of[line] = (spec["reported"], [t for t, _ in others])
      counted[line] = 1 + sum(counted.get(t, 0) for t, _ in others)
      plugged.add(spec["reported"])

    # Layer 3: the framework's totals.
    for qname in target.order:
      total_of(qname)

    # The checks.
    checks: list[dict[str, Any]] = []

    def leaves(qname: str) -> set[str]:
      if qname not in target.totals:
        return {qname}
      return set().union(*(leaves(t) for t, _ in target.totals[qname]))

    together = [leaves(q) for q in target.totals]
    clashes = 0
    for source, line in used.items():
      for other in sorted(_reach(source, children) & set(used)):
        beside = used[other]
        if beside == line or any(line in g and beside in g for g in together):
          clashes += 1
          checks.append(
            {
              "check": "no double count",
              "ok": False,
              "detail": (
                f"{other} (to {beside}) is inside {source} (to {line}) in the "
                "report's own tree, and the framework adds the two"
              ),
            }
          )
    if not clashes:
      checks.append(
        {
          "check": "no double count",
          "ok": True,
          "detail": f"{len(used)} mapped lines, none counted inside another",
        }
      )
    for identity_name, parts in identities:
      if any(values.get(t) is None for t, _ in parts):
        if given is not None:
          continue  # an earlier period that does not state the statement
        checks.append(
          {
            "check": "footing",
            "ok": False,
            "detail": f"{identity_name}: an input is not available",
          }
        )
        continue
      off = _weighted(parts, values)
      # Each value is rounded to the unit on its own.
      allowed = unit_size / 2 * max(1, sum(counted.get(t, 0) for t, _ in parts))
      checks.append(
        {
          "check": "footing",
          "ok": abs(off) <= allowed,
          "exact": abs(off) < 1,
          "difference": off,
          "detail": identity_name,
        }
      )
    tied: set[str] = set(plugged)
    for tie in ties:
      try:
        parts = [(t["element"], float(t["weight"])) for t in tie["reported"]]
        if not parts or "target" not in tie:
          raise KeyError("target")
      except (KeyError, TypeError, ValueError) as exc:
        raise StandardizeError(f"'{body.mapping_id}' is not a report mapping.") from exc
      label = " + ".join(q for q, _ in parts)
      tied.add(parts[0][0])
      value = values.get(tie["target"])
      if value is None or any(q not in facts for q, _ in parts):
        if given is not None:
          continue  # an earlier period that does not state the total
        checks.append(
          {
            "check": "tie-back",
            "ok": False,
            "detail": f"{tie['target']} vs {label}: nothing to compare",
          }
        )
        continue
      reported = sum(w * _num(facts[q]) for q, w in parts)
      allowed = unit_size / 2 * (counted.get(tie["target"], 0) + len(parts))
      checks.append(
        {
          "check": "tie-back",
          "ok": abs(value - reported) <= allowed,
          "exact": abs(value - reported) < 1,
          "difference": value - reported,
          "detail": f"{tie['target']} vs {label}",
        }
      )

    mapped = set(used)

    def made_of_mapped(qname: str, path: frozenset[str] = frozenset()) -> bool:
      if qname in mapped:
        return True
      kids = children.get(qname)
      if not kids or qname in path:
        return False
      return all(made_of_mapped(k, path | {qname}) for k in kids)

    coverage: Counter[str] = Counter()
    left: list[dict[str, Any]] = []
    for qname in sorted(face):
      if qname in mapped:
        state = "mapped"
      elif qname in tied:
        state = "tied"
      elif _reach(qname, parents) & mapped:
        state = "under a mapped line"
      elif made_of_mapped(qname):
        state = "made of mapped lines"
      else:
        state = "left"
        left.append(
          {
            "element": qname,
            "name": names.get(qname),
            "value": _num(facts[qname]),
            "is_total": qname in children,
          }
        )
      coverage[state] += 1

    warnings = [
      f"{qname} does not foot in the report as received; it "
      + (f"feeds {used[qname]}" if qname in used else "is what a total here ties to")
      for qname in sorted(broken & (set(used) | tied))
    ]
    if not face_ids:
      warnings.append(NO_FACE)

    lines_out = [
      {
        "element": q,
        "name": target.elements[q].name,
        "kind": "total" if q in target.totals else "line",
        "value": values.get(q),
        "status": status.get(q, "not in a statement"),
      }
      for _, listed in target.statements
      for q in listed
    ]
    return _Projection(
      end=end,
      start=start,
      unit=unit,
      values=values,
      status=status,
      made_from=made_from,
      facts=facts,
      checks=checks,
      coverage=dict(coverage),
      left=left,
      problems=problems,
      warnings=warnings,
      lines=lines_out,
      rounding=unit_size,
      remainder_of=remainder_of,
    )

  def project_style(end: date, start: date | None, unit: str | None) -> _Projection:
    """One period of the report placed into a reporting style by code, with
    the mapping's fixes applied: the same values, sources and checks a
    projection through rules gives, made by the standardization core."""
    assert style is not None
    start, unit, facts, names, _ = period_facts(end, start, unit)
    unit_size = body.stated_in or _rounding(facts.values())
    try:
      read = load_style(style.name)
    except StyleError as exc:
      raise StandardizeError(f"{taxonomy.name}: {exc}") from exc
    if read.target.version != style.version:
      raise StandardizeError(
        f"{taxonomy.name} was made from version {style.version} of the "
        f"{style.name} style and this deployment has {read.target.version}: "
        "load the style again."
      )
    # Imported here: the reader of a report held whole builds on the ledger.
    from robosystems.operations.roboledger.views.information_blocks import (
      ReportNotFoundError,
      tenant_report_model,
    )

    try:
      model = tenant_report_model(graph_id, str(report.id))
    except ReportNotFoundError as exc:
      raise StandardizeError(str(exc)) from exc
    lines = face_lines(model, end, start)
    fixes: dict[str, list[Override]] = {}
    answers: dict[str, dict[str, str]] = {}
    for fix in meta.get("fixes") or []:
      row = next(
        (
          own
          for own, q in style.rows.get(fix["statement"], {}).items()
          if q == fix.get("row")
        ),
        None,
      )
      if fix["move"] == "answered":
        if row:
          answers.setdefault(fix["statement"], {})[fix["line"]] = row
        continue
      fixes.setdefault(fix["statement"], []).append(
        Override(line=fix["line"], move=fix["move"], row=row)
      )
    values: dict[str, float | None] = {}
    status: dict[str, str] = {}
    made_from: dict[str, list[tuple[str, float]]] = {}
    counted: dict[str, int] = {}
    checks: list[dict[str, Any]] = []
    problems: list[str] = []
    left: list[dict[str, Any]] = []
    warnings: list[str] = []
    coverage: Counter[str] = Counter()
    unfooted: set[str] = set()
    for statement, own in style.rows.items():
      stated = [line for line in lines if line.statement == statement]
      if not stated:
        continue
      found, sources = standardized(
        stated,
        read,
        Fixes(overrides=tuple(fixes.get(statement, ()))),
        answers.get(statement),
      )
      stating = {source.total: source.line for source in sources if source.total}
      for row in found:
        if row.reading != STANDARDIZED or row.value is None:
          continue
        qname = own.get(row.row)
        if qname is None or qname not in target.elements:
          problems.append(f"{taxonomy.name} has no element for the row {row.row}")
          continue
        values[qname], status[qname] = row.value, row.how
        counted[qname] = max(row.parts, 1)
        if row.is_total and row.check is not None:
          # A total the report does not foot as received fails in the report,
          # not in the reading of it: said, and not held against the reading.
          own_total = stating.get(row.row)
          as_received = row.check == "fails" and own_total in broken
          if as_received:
            warnings.append(
              f"{own_total} does not foot in the report as received; it is "
              f"what {qname} is read from"
            )
          checks.append(
            {
              "check": "tie-back",
              "ok": row.check != "fails" or as_received,
              "detail": f"{qname}: the report's own total, "
              + ("does not foot as received" if as_received else row.check),
            }
          )
      for source in sources:
        if source.reading != STANDARDIZED:
          continue
        qname = own.get(source.row or "")
        if qname and source.weight is not None:
          coverage["mapped"] += 1
          if source.line in facts:
            made_from.setdefault(qname, []).append((source.line, source.weight))
        elif source.how == UNPLACED and source.value:
          coverage["left"] += 1
          left.append(
            {
              "element": source.line,
              "name": source.label,
              "value": source.value,
              "is_total": False,
            }
          )
        else:
          coverage[source.how] += 1
    # A total is stored with its terms beside it only where they come to it
    # by the importer's own measure, which foots what it is given to the
    # precision the values are stated at. One the report states over lines the
    # style places elsewhere, or over terms each rounded on its own, is kept
    # as stated with its terms in its provenance.
    allowed = tolerance(str(-round(math.log10(unit_size))))
    for total, terms in target.totals.items():
      value = values.get(total)
      if value is None:
        continue
      have = [(t, w) for t, w in terms if values.get(t) is not None]
      if not have or abs(_weighted(have, values) - value) > allowed:
        unfooted.add(total)
    for identity_name, parts in identities:
      if any(values.get(t) is None for t, _ in parts):
        checks.append(
          {
            "check": "footing",
            "ok": False,
            "detail": f"{identity_name}: an input is not available",
          }
        )
        continue
      off = _weighted(parts, values)
      allowed = unit_size / 2 * max(1, sum(counted.get(t, 0) for t, _ in parts))
      checks.append(
        {
          "check": "footing",
          "ok": abs(off) <= allowed,
          "exact": abs(off) < 1,
          "difference": off,
          "detail": identity_name,
        }
      )
    lines_out = [
      {
        "element": q,
        "name": target.elements[q].name,
        "kind": "total" if q in target.totals else "line",
        "value": values.get(q),
        "status": status.get(q, "not stated"),
      }
      for _, listed in target.statements
      for q in listed
    ]
    return _Projection(
      end=end,
      start=start,
      unit=unit,
      values=values,
      status=status,
      made_from=made_from,
      facts=facts,
      checks=checks,
      coverage=dict(coverage),
      left=left,
      problems=problems,
      warnings=warnings,
      lines=lines_out,
      rounding=unit_size,
      unfooted=frozenset(unfooted),
    )

  first_end = body.period_end or report.period_end
  if first_end is None:
    raise StandardizeError("The report states no period end; give `period_end`.")
  if style is not None:
    main = project_style(first_end, body.period_start, None)
  else:
    main = project(first_end, body.period_start, None)
  # Earlier periods the report also states, each kept when the mapping fills
  # at least one of the framework's statements whole.
  earlier: list[_Projection] = []
  # A style is read for the period asked for; the earlier ones are not built.
  if body.all_periods and style is None:
    ends = sorted(
      {
        f.period_end
        for f, _, _ in rows
        if f.unit == main.unit and f.period_end < main.end
      },
      reverse=True,
    )
    for other in ends:
      shot = project(other, None, main.unit)
      if any(
        listed and all(shot.values.get(q) is not None for q in listed)
        for _, listed in target.statements
      ):
        earlier.append(shot)
  start, end, unit = main.start, main.end, main.unit
  # What a store replaces is named with the mapping it was made through; a
  # dry run names what a store would replace. A caller that asked for a
  # report made through a reviewed mapping to be kept is refused here.
  if not body.dry_run:
    # A store takes the company before it reads what it will replace, as a
    # load does, so the check, the names and the delete are one decision.
    session.get(Entity, entity.id, with_for_update=True, populate_existing=True)
  run_id = operator_run_id(session)
  slot = _standardized_slot(session, str(entity.id), taxonomy, end)
  would_replace = [_standardized_ref(session, held) for held in slot]
  if not body.replace_reviewed:
    # A report the same operator run stored is that run's own, whoever has
    # reviewed its mapping since.
    reviewed = next(
      (
        ref
        for held, ref in zip(slot, would_replace, strict=True)
        if ref.mapping_status == "reviewed"
        and _own_attempt(held.metadata_, run_id) is None
      ),
      None,
    )
    if reviewed is not None:
      raise ReviewedReportError(str(entity.name), str(taxonomy.name), reviewed)
  checks, coverage, left = main.checks, main.coverage, main.left
  problems, warnings, lines_out = main.problems, main.warnings, main.lines
  failed = [c for c in checks if not c["ok"]]
  response = StandardizeReportResponse.model_validate(
    {
      "dry_run": body.dry_run,
      "report_id": None,
      "source_report_id": str(report.id),
      "entity_id": str(entity.id),
      "mapping_id": str(mapping.id),
      "mapping_version": int(meta.get("version", 0)),
      "period_start": start,
      "period_end": end,
      "unit": unit,
      "lines": lines_out,
      "checks": checks,
      "checks_held": len(checks) - len(failed),
      "coverage": dict(coverage),
      "left": left,
      "problems": problems,
      "warnings": warnings,
      "periods": [
        {
          "period_start": shot.start,
          "period_end": shot.end,
          "lines": shot.lines,
          "checks": shot.checks,
          "checks_held": sum(1 for c in shot.checks if c["ok"]),
          "coverage": shot.coverage,
          "left": shot.left,
          "problems": shot.problems,
          "warnings": shot.warnings,
        }
        for shot in earlier
      ],
    }
  )
  if body.dry_run:
    response.replaced = would_replace
    response.replaced_report_ids = [r.report_id for r in would_replace]
  if body.dry_run or ((failed or problems) and not body.store_with_failures):
    return response

  # Store it: a report in the framework's names, through the importer.
  listed_once = list(
    dict.fromkeys(q for _, listed in target.statements for q in listed)
  )
  if not listed_once:
    raise StandardizeError(f"{taxonomy.name} lists no line on a statement.")
  prefix = listed_once[0].split(":")[0]
  kind = _standardized_kind(session, taxonomy)
  # A concept listed on two statements is declared, and stated, once.
  concepts = [
    ConceptRow(
      qname=q,
      label=target.elements[q].name,
      period_type="instant"
      if target.elements[q].period_type == "instant"
      else "duration",
    )
    for q in listed_once
  ]
  sections = []
  for index, (structure, listed) in enumerate(target.statements):
    head = f"{prefix}:{structure.block_type}_heading"
    if any(s.block_type == structure.block_type for s, _ in target.statements[:index]):
      head = f"{head}_{index + 1}"
    concepts.append(ConceptRow(qname=head, label=structure.name, abstract=True))
    # A total is stated with its terms only where every term is a line of the
    # statement: the importer foots what a section gives it, and a total with
    # a term listed elsewhere would be footed against part of itself. Its
    # terms are in the fact's provenance either way.
    here = set(listed)
    parent = {
      term: (total, weight)
      for total in listed
      if total in target.totals
      and total not in main.unfooted
      and all(term in here for term, _ in target.totals[total])
      for term, weight in target.totals[total]
    }
    sections.append(
      SectionRow(
        name=structure.name,
        block_type=structure.block_type,
        head=head,
        lines=[
          LineRow(
            concept=q,
            parent=parent[q][0] if q in parent else None,
            weight=parent[q][1] if q in parent else None,
          )
          for q in listed
        ],
      )
    )
  fact_rows = []
  for shot in (main, *earlier):
    # Stated as the source states it: to the unit its values are rounded to.
    decimals = -round(math.log10(shot.rounding))
    for q in listed_once:
      if shot.values.get(q) is None:
        continue
      instant = (target.elements[q].period_type or "duration") == "instant"
      fact_rows.append(
        FactRow(
          concept=q,
          value=shot.values[q],
          end=shot.end,
          start=None if instant else shot.start,
          unit=unit,
          decimals=decimals,
          source=f"urn:robosystems:report:{report.id}",
          source_kind="derivation",
        )
      )
  _remove_renamed(session, graph_id, entity, slot, kind, created_by)
  # Built under the report's budget, like every report that is loaded.
  rehearsal = rehearse(
    rows=ReportRows(
      report_id=f"{report.id}-standardized",
      entity=EntityRow(identifier=str(entity.id), name=str(entity.name)),
      reporting_style="authored-package",
      period_end=end,
      form=kind,
      attributed_to=f"Standardized from report {report.id} through mapping {mapping.id} v{meta.get('version')}",
      namespaces={prefix: taxonomy.namespace_uri or f"urn:taxonomy:{taxonomy.id}"},
      concepts=concepts,
      sections=sections,
      facts=fact_rows,
    ).model_dump(mode="json"),
    check={"dimensional": False, "sum_members": []},
  )
  imported = import_report(
    session,
    graph_id,
    holon_text=rehearsal.holon_text,
    rehearsal=rehearsal,
    entity_id=str(entity.id),
    created_by=created_by,
    name=f"{entity.name}: {kind}, period to {end.isoformat()}",
    require_source=True,
  )
  # A later attempt of the same operator run names what its first replaced.
  replaced: list[ReplacedStandardizedReport] = []
  for held, ref in zip(slot, would_replace, strict=True):
    own = _own_attempt(held.metadata_, run_id)
    replaced += [ref] if own is None else _refs(ReplacedStandardizedReport, own)
  stored = session.get(Report, imported.report_id)
  if stored is not None:
    stored.metadata_ = {
      **(stored.metadata_ or {}),
      **_run_stamp(run_id, replaced),
      "standardization": {
        "source_report_id": str(report.id),
        "mapping_id": str(mapping.id),
        "mapping_version": meta.get("version"),
        "mapping_status": meta.get("status"),
        "target_taxonomy_id": str(taxonomy.id),
        "target_version": taxonomy.version,
        "checks": checks,
        "coverage": dict(coverage),
        "left": left,
        "problems": problems,
        "warnings": warnings,
        "earlier_periods": [
          {
            "period_start": shot.start.isoformat() if shot.start else None,
            "period_end": shot.end.isoformat(),
            "checks": shot.checks,
            "problems": shot.problems,
            "warnings": shot.warnings,
          }
          for shot in earlier
        ],
      },
    }
  # Each fact says what it was made from: a line, the received facts summed
  # into it; a total, its terms beside it.
  new_sets = [
    s.id
    for s in session.execute(
      select(FactSet).where(FactSet.report_id == imported.report_id)
    ).scalars()
  ]
  written = session.execute(
    select(Fact, Element.qname)
    .join(Element, Element.id == Fact.element_id)
    .where(Fact.fact_set_id.in_(new_sets))
  ).all()
  new_id = {(qname, fact.period_end): str(fact.id) for fact, qname in written}
  shots = {shot.end: shot for shot in (main, *earlier)}
  for fact, qname in written:
    shot = shots.get(fact.period_end)
    if shot is None:
      continue
    at = fact.period_end
    if qname in target.totals:
      stated = [(t, w) for t, w in target.totals[qname] if (t, at) in new_id]
      fact.provenance = RollupProvenance(
        rule="calculation",
        children=[RollupChild(qname=t, weight=w) for t, w in target.totals[qname]],
        source_fact_ids=[new_id[(t, at)] for t, _ in stated],
        source_weights=[w for _, w in stated],
      ).model_dump(mode="json", exclude_none=True)
    elif qname in shot.remainder_of:
      # A plug: what the reported total leaves once the other terms are out.
      reported, others = shot.remainder_of[qname]
      fact.provenance = DerivedProvenance(
        computation=f"{COMPUTATION}-remainder",
        formula=f"{reported} less {', '.join(others) or 'nothing'}",
        source_fact_ids=[str(shot.facts[reported].id)]
        + [new_id[(t, at)] for t in others if (t, at) in new_id],
        source_concepts=[reported, *others],
      ).model_dump(mode="json", exclude_none=True)
    elif qname in shot.made_from:
      terms = shot.made_from[qname]
      fact.provenance = DerivedProvenance(
        computation=COMPUTATION,
        formula=" ".join(f"{w:+g}*{q}" for q, w in terms) or shot.status.get(qname),
        source_fact_ids=[str(shot.facts[q].id) for q, _ in terms],
        source_concepts=[q for q, _ in terms],
        source_weights=[w for _, w in terms] or None,
      ).model_dump(mode="json", exclude_none=True)
  session.flush()
  # The framework's metrics, for every period stored: values and the metrics
  # over them are written by the one call, so neither can be stale.
  blocks = [
    str(b.id)
    for b in session.execute(
      select(Structure).where(
        Structure.taxonomy_id == taxonomy.id, Structure.block_type == "metric"
      )
    ).scalars()
  ]
  for shot in (main, *earlier):
    computed: list[dict[str, Any]] = []
    skipped: list[MetricSkipped] = []
    for block in blocks:
      run = cmd_compute_metrics(
        session,
        ComputeMetricsRequest(
          structure_id=block,
          entity_id=str(entity.id),
          period_start=shot.start,
          period_end=shot.end,
        ),
        created_by,
      )
      computed += [
        {"element": m.element_qname, "name": m.name, "value": m.value, "unit": m.unit}
        for m in run.computed
      ]
      skipped += [MetricSkipped(**m.model_dump()) for m in run.skipped]
    values = [MetricValue(**metric) for metric in computed]
    if shot is main:
      response.metrics, response.metrics_skipped = values, skipped
    else:
      for period in response.periods:
        if period.period_end == shot.end:
          period.metrics, period.metrics_skipped = values, skipped
  _clear_unstated_metrics(session, taxonomy, str(entity.id), blocks)
  _recompute_other_periods(
    session,
    str(entity.id),
    blocks,
    {shot.end for shot in (main, *earlier)},
    created_by,
  )
  # Adjustments recorded for the period stand over the new values. Imported
  # here because that module builds on this one.
  from robosystems.operations.roboinvestor.commands.adjust import (
    reapply_adjustments,
  )

  response.warnings = [
    *response.warnings,
    *reapply_adjustments(session, imported.report_id),
  ]
  response.report_id = imported.report_id
  response.replaced = replaced
  response.replaced_report_ids = [record.report_id for record in replaced]
  return response


__all__ = [
  "HeldMapping",
  "ReviewedMappingError",
  "ReviewedReportError",
  "StandardizeError",
  "describe_mapping",
  "describe_standardized",
  "held_report_mappings",
  "held_standardized_reports",
  "rehearse_report_mapping",
  "set_report_mapping",
  "standardize_report",
]
