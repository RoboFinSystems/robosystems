"""Reviewing a company's mapping: reading it whole, and marking it reviewed.

A mapping is drafted (by a person or an AI operator) and then read by a
person. ``preview_report_mapping`` returns it as a reviewer needs it: each
framework line, the reported lines that fill it with their signs, the value
of each in every period the report states, the notes, and the checks.
``review_report_mapping`` records the outcome, with who and when. Setting the
mapping again makes a new version, which starts unreviewed.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from robosystems.models.api.extensions.investor import (
  FrameworkLine,
  PreviewReportMappingRequest,
  PreviewReportMappingResponse,
  ReviewReportMappingRequest,
  ReviewReportMappingResponse,
  StandardizationCheck,
  StandardizeReportRequest,
  UnaccountedValue,
)
from robosystems.models.extensions import (
  Association,
  Element,
  Fact,
  FactSet,
  Report,
  Structure,
  Taxonomy,
)
from robosystems.operations.roboinvestor.commands.standardize import (
  MAPPING_KIND,
  MAX_NAME_LENGTH,
  StandardizeError,
  _target,
  _weight,
  standardize_report,
)


def _mapping(session: Session, mapping_id: str, lock: bool = False) -> Structure:
  mapping = session.get(
    Structure, mapping_id, with_for_update=lock or None, populate_existing=lock
  )
  if mapping is None or (mapping.metadata_ or {}).get("kind") != MAPPING_KIND:
    raise StandardizeError(f"'{mapping_id}' is not a report mapping.")
  return mapping


def _review_state(meta: dict[str, Any]) -> dict[str, Any]:
  return {
    "status": meta.get("status", "draft"),
    "reviewed_by": meta.get("reviewed_by"),
    "reviewed_at": meta.get("reviewed_at"),
    "review_note": meta.get("review_note"),
  }


def preview_report_mapping(
  session: Session,
  body: PreviewReportMappingRequest,
  created_by: str,
  graph_id: str,
) -> PreviewReportMappingResponse:
  """A mapping as a reviewer reads it. Stores nothing.

  With ``report_id`` each line and each reported term carries its value in
  every period the report states, and the checks of a dry run are returned.
  """
  mapping = _mapping(session, body.mapping_id)
  taxonomy = session.get(Taxonomy, mapping.taxonomy_id)
  if taxonomy is None:
    raise StandardizeError("The mapping's framework is gone.")
  target = _target(session, taxonomy)
  meta = mapping.metadata_ or {}
  # Read as plain columns, a name cut to a length, as the framework is.
  arcs = session.execute(
    select(
      Association.from_element_id,
      Association.to_element_id,
      Association.weight,
      Association.suggested_by,
    )
    .where(
      Association.structure_id == mapping.id,
      Association.association_type == "mapping",
    )
    .order_by(Association.order_value)
  ).all()
  source = {
    str(element_id): (qname, name)
    for element_id, qname, name in session.execute(
      select(Element.id, Element.qname, func.left(Element.name, MAX_NAME_LENGTH)).where(
        Element.id.in_([a.from_element_id for a in arcs])
      )
    ).all()
  }
  line_of = {str(e.id): q for q, e in target.elements.items()}
  terms: dict[str, list[dict[str, Any]]] = {}
  for arc in arcs:
    line, reported = (
      line_of.get(str(arc.to_element_id)),
      source.get(str(arc.from_element_id)),
    )
    if line is None or reported is None:
      continue
    terms.setdefault(line, []).append(
      {
        "element": reported[0],
        "name": reported[1],
        "weight": _weight(arc.weight),
        "values": {},
      }
    )

  periods: list[str] = []
  by_period: dict[str, dict[str, FrameworkLine]] = {}
  checks: dict[str, list[StandardizationCheck]] = {}
  left: dict[str, list[UnaccountedValue]] = {}
  problems: list[str] = []
  if body.report_id is not None:
    report = session.get(Report, body.report_id)
    if report is None or report.entity_id != mapping.entity_id:
      raise StandardizeError(
        f"Report '{body.report_id}' is not a report on the mapping's entity."
      )
    run = standardize_report(
      session,
      StandardizeReportRequest(
        report_id=body.report_id,
        mapping_id=body.mapping_id,
        period_start=body.period_start,
        period_end=body.period_end,
        unit=body.unit,
        stated_in=body.stated_in,
        face_sections=body.face_sections,
        all_periods=True,
        dry_run=True,
      ),
      created_by,
      graph_id,
      target=target,
    )
    problems = run.problems
    shots = [
      (run.period_end, run.period_start, run.lines, run.checks, run.left),
      *[(p.period_end, p.period_start, p.lines, p.checks, p.left) for p in run.periods],
    ]
    starts: dict[str, Any] = {}
    for end, start, lines, period_checks, period_left in shots:
      key = end.isoformat()
      starts[key] = start
      periods.append(key)
      by_period[key] = {line.element: line for line in lines}
      checks[key] = period_checks
      left[key] = period_left
    # Each reported term's own value in each of those periods.
    # A term's qname is read once, and its values in the order the
    # standardization reads them, so the sheet shows the value it used.
    wanted = {t["element"] for group in terms.values() for t in group}
    qname_of = {
      element_id: qname
      for element_id, qname in session.execute(
        select(Element.id, Element.qname).where(Element.qname.in_(wanted))
      )
      if qname
    }
    rows = session.execute(
      select(Fact.element_id, Fact.period_end, Fact.period_start, Fact.value)
      .join(FactSet, FactSet.id == Fact.fact_set_id)
      .where(
        FactSet.report_id == report.id,
        FactSet.structure_id.is_not(None),
        Fact.unit == run.unit,
        Fact.value.is_not(None),
        Fact.element_id.in_(list(qname_of)),
      )
      .order_by(Fact.id)
    )
    seen: dict[tuple[str, str], float] = {}
    for element_id, end, start, value in rows:
      qname = qname_of[element_id]
      key = end.isoformat()
      # The value for the window the standardization read, where the report
      # also states another.
      if key in periods and start in (None, starts[key]):
        seen.setdefault((qname, key), float(value))
    for group in terms.values():
      for term in group:
        term["values"] = {
          key: seen[(term["element"], key)]
          for key in periods
          if (term["element"], key) in seen
        }

  def values(qname: str) -> dict[str, Any]:
    return {
      key: line.value if (line := by_period[key].get(qname)) else None
      for key in periods
    }

  rules = meta.get("rules", {})
  out_rules = []
  for _, listed in target.statements:
    for qname in listed:
      rule = rules.get(qname, {})
      out_rules.append(
        {
          "target": qname,
          "name": target.elements[qname].name,
          "kind": "total" if qname in target.totals else "line",
          "values": values(qname),
          "terms": terms.get(qname, []),
          **{k: rule[k] for k in ("absent", "note", "remainder") if rule.get(k)},
          **(
            {
              "computed_from": [
                {"element": t, "weight": w} for t, w in target.totals[qname]
              ]
            }
            if qname in target.totals
            else {}
          ),
        }
      )
  suggested = next((a.suggested_by for a in arcs if a.suggested_by), None)
  return PreviewReportMappingResponse.model_validate(
    dict(
      mapping_id=str(mapping.id),
      entity_id=str(mapping.entity_id),
      target_taxonomy_id=str(taxonomy.id),
      version=int(meta.get("version", 0)),
      suggested_by=suggested,
      periods=periods,
      rules=out_rules,
      ties=meta.get("ties", []),
      by_period=[
        {"period_end": key, "checks": checks[key], "left": left[key]} for key in periods
      ],
      problems=problems,
      **_review_state(meta),
    )
  )


def review_report_mapping(
  session: Session, body: ReviewReportMappingRequest, created_by: str
) -> ReviewReportMappingResponse:
  """Record a person's review of a mapping: reviewed, or back to draft.

  The review is of this version. Setting the mapping again makes a new
  version, which starts as a draft. The version is locked while its review
  is recorded, as it is while a new one replaces it, so a review is never
  recorded on a version that is at that moment being replaced: it waits, and
  is then told the mapping is gone.
  """
  mapping = _mapping(session, body.mapping_id, lock=True)
  meta = dict(mapping.metadata_ or {})
  meta["status"] = body.status
  if body.status == "reviewed":
    meta["reviewed_by"] = created_by
    meta["reviewed_at"] = datetime.now(UTC).isoformat()
    meta["review_note"] = body.note
  else:
    for key in ("reviewed_by", "reviewed_at"):
      meta.pop(key, None)
    meta["review_note"] = body.note
  mapping.metadata_ = meta
  session.flush()
  return ReviewReportMappingResponse(
    mapping_id=str(mapping.id),
    entity_id=str(mapping.entity_id),
    version=int(meta.get("version", 0)),
    **_review_state(meta),
  )


__all__ = ["preview_report_mapping", "review_report_mapping"]
