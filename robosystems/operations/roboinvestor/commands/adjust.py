"""Adjust a standardized report, without changing what was reported.

An analyst's adjustment (an impairment taken out of operating income, a
one-off gain) is a record of its own: an amount on one framework line for one
company and period, with a reason and who made it. It never edits a received
or a standardized value. The adjusted values (the line, and each total above
it in its own statement) are written to a separate slice, the framework's
adjusted view. The framework's metrics are then computed over that view,
taking an adjusted value where there is one and the reported one elsewhere, so
a metric exists twice: reported and adjusted.

An adjustment moves its line and the totals of that statement only. It
carries no tax effect, and nothing to another statement.

An adjustment may be proposed by an AI operator (``suggested_by``) and is
then accepted by a person, which is recorded on it with who and when. It
moves the adjusted values from the moment it is recorded; acceptance says
who stands behind it.

An adjustment is never deleted. One that is replaced or withdrawn stays in
the period's register, marked with what replaced it.

An adjustment belongs to the company and the period, not to one stored
report: standardizing the report again applies it to the new values, and
where two reports state one period the adjusted values are built on the one
named in the call.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from robosystems.models.api.extensions.investor import (
  AdjustReportRequest,
  AdjustReportResponse,
)
from robosystems.models.api.fact_provenance import (
  AssertedProvenance,
  DerivedProvenance,
)
from robosystems.models.api.information_block import ComputeMetricsRequest
from robosystems.models.extensions import (
  Element,
  Fact,
  FactSet,
  Report,
  Structure,
  Taxonomy,
)
from robosystems.models.extensions.entity import Entity
from robosystems.operations.information_block.metrics import cmd_compute_metrics
from robosystems.operations.roboinvestor.commands.standardize import (
  StandardizeError,
  _Target,
  _target,
)
from robosystems.operations.roboledger.fact_set import create_fact_set
from robosystems.utils.ulid import generate_prefixed_ulid

VIEW_KIND = "adjusted_view"
REGISTER_KIND = "report_adjustments"
COMPUTATION = "report-adjustment"
SOURCE_SYSTEM = "adjust-report"


def _view(
  session: Session, taxonomy: Taxonomy, created_by: str, create: bool = True
) -> Structure | None:
  """The framework's adjusted view: the slice adjusted values are kept in."""

  def held() -> Structure | None:
    for structure in session.execute(
      select(Structure)
      .where(
        Structure.taxonomy_id == taxonomy.id,
        Structure.block_type == "custom",
        Structure.entity_id.is_(None),
      )
      .order_by(Structure.created_at, Structure.id)
    ).scalars():
      if (structure.metadata_ or {}).get("kind") == VIEW_KIND:
        return structure
    return None

  view = held()
  if view is not None or not create:
    return view
  # Locked, so two first adjustments in one framework make one view.
  session.get(Taxonomy, taxonomy.id, with_for_update=True)
  view = held()
  if view is not None:
    return view
  view = Structure(
    name=f"Adjusted: {taxonomy.name}",
    block_type="custom",
    taxonomy_id=taxonomy.id,
    metadata_={"kind": VIEW_KIND},
    created_by=created_by,
  )
  session.add(view)
  session.flush()
  return view


def _standing(
  session: Session, view: Structure, entity_id: str, end: date, factset_type: str
) -> FactSet | None:
  return session.execute(
    select(FactSet)
    .where(
      FactSet.scenario_id == view.id,
      FactSet.factset_type == factset_type,
      FactSet.entity_id == entity_id,
      FactSet.period_end == end,
    )
    .order_by(FactSet.created_at.desc())
    .limit(1)
  ).scalar_one_or_none()


def _reported(session: Session, report_id: str, end: date) -> dict[str, Fact]:
  """The standardized report's facts for one of its periods, by element."""
  rows = session.execute(
    select(Fact, Element.qname)
    .join(Element, Element.id == Fact.element_id)
    .join(FactSet, FactSet.id == Fact.fact_set_id)
    .where(
      FactSet.report_id == report_id,
      FactSet.structure_id.is_not(None),
      Fact.period_end == end,
      Fact.value.is_not(None),
    )
  ).all()
  return {qname: fact for fact, qname in rows if qname}


def _other_report_stating(
  session: Session, report: Report, taxonomy: Taxonomy, end: date
) -> Report | None:
  """Another standardized report of the company in this framework that
  states the period, the newest first; None when there is none."""
  ids = session.execute(
    select(FactSet.report_id)
    .join(Fact, Fact.fact_set_id == FactSet.id)
    .join(Report, Report.id == FactSet.report_id)
    .join(Element, Element.id == Fact.element_id)
    .where(
      Report.entity_id == report.entity_id,
      Report.id != report.id,
      FactSet.structure_id.is_not(None),
      FactSet.scenario_id.is_(None),
      Element.taxonomy_id == taxonomy.id,
      Fact.period_end == end,
      Fact.value.is_not(None),
    )
    .distinct()
  ).scalars()
  others = session.execute(
    select(Report).where(Report.id.in_(list(ids))).order_by(Report.created_at.desc())
  ).scalars()
  for other in others:
    made = (other.metadata_ or {}).get("standardization") or {}
    if made.get("target_taxonomy_id") == str(taxonomy.id):
      return other
  return None


def _period(session: Session, report: Report, wanted: date | None) -> date:
  """The period an adjustment is on: the one asked for, which the report
  must state, or the report's own."""
  ends = set(
    session.execute(
      select(Fact.period_end)
      .join(FactSet, FactSet.id == Fact.fact_set_id)
      .where(FactSet.report_id == report.id, FactSet.structure_id.is_not(None))
      .distinct()
    ).scalars()
  )
  if not ends:
    raise StandardizeError("The standardized report holds no values.")
  if wanted is None:
    own = report.period_end
    return own if own is not None and own in ends else max(ends)
  if wanted not in ends:
    stated = ", ".join(sorted(e.isoformat() for e in ends))
    raise StandardizeError(
      f"The report states no period to {wanted.isoformat()}; it states {stated}."
    )
  return wanted


def _context(session: Session, report_id: str) -> tuple[Report, Taxonomy, _Target]:
  report = session.get(Report, report_id)
  made = (report.metadata_ or {}).get("standardization") if report else None
  if report is None or not report.entity_id or not made:
    raise StandardizeError(f"Report '{report_id}' is not a standardized report here.")
  taxonomy = session.get(Taxonomy, made.get("target_taxonomy_id"))
  if taxonomy is None:
    raise StandardizeError("The report's framework is gone.")
  return report, taxonomy, _target(session, taxonomy)


def _active(register: FactSet | None) -> list[dict[str, Any]]:
  entries = (register.metadata_ or {}).get("adjustments", []) if register else []
  return [
    e for e in entries if not e.get("superseded_by") and not e.get("withdrawn_at")
  ]


def _effects(
  target: _Target, active: list[dict[str, Any]]
) -> dict[str, dict[str, float]]:
  """element -> {adjustment id -> the weight it enters at}: 1 on its own
  line, and the product of the arcs' weights on each total above the line in
  the line's own statement. A line listed on two statements belongs to the
  first, and a total to the statement that gives its terms first."""
  on_line: dict[str, dict[str, float]] = {}
  for entry in active:
    on_line.setdefault(entry["element"], {})[entry["id"]] = 1.0
  out: dict[str, dict[str, float]] = {q: dict(w) for q, w in on_line.items()}
  placed: set[str] = set()
  for structure, listed in target.statements:
    totals = target.calc.get(str(structure.id), {})
    here: dict[str, dict[str, float]] = {
      q: on_line[q]
      for q in listed
      if q in on_line and q not in totals and q not in placed
    }
    for total in target.order:  # terms before the totals that use them
      if total not in totals or total in placed:
        continue
      carried: dict[str, float] = {}
      for term, weight in totals[total]:
        for adjustment_id, at in here.get(term, {}).items():
          carried[adjustment_id] = carried.get(adjustment_id, 0.0) + weight * at
      if carried:
        here[total] = carried
        out[total] = carried
    placed.update(here)
    placed.update(totals)
  return out


def _window(fact: Fact) -> str | None:
  return fact.period_start.isoformat() if fact.period_start else None


def _rows(
  session: Session,
  *,
  report: Report,
  target: _Target,
  register: FactSet | None,
  end: date,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
  """The period's adjusted values from the adjustments that stand, and the
  standing adjustments that move nothing: one whose line the report gives no
  value for, or gives for another window than the one it was made on."""
  reported = _reported(session, str(report.id), end)
  applied: list[dict[str, Any]] = []
  idle: list[dict[str, Any]] = []
  for entry in _active(register):
    base = reported.get(entry["element"])
    fits = base is not None and entry.get("period_start", _window(base)) == _window(
      base
    )
    (applied if fits else idle).append(entry)
  amount = {e["id"]: float(e["amount"]) for e in applied}
  effects = _effects(target, applied)

  rows: list[dict[str, Any]] = []
  seen: set[str] = set()
  for _, listed in target.statements:
    for qname in listed:
      if qname in seen or qname not in effects or qname not in reported:
        continue
      seen.add(qname)
      base = reported[qname]
      change = sum(at * amount[a] for a, at in effects[qname].items())
      rows.append(
        {
          "element": qname,
          "name": target.elements[qname].name,
          "kind": "total" if qname in target.totals else "line",
          "reported": float(base.value or 0.0),
          "adjustment": change,
          "adjusted": float(base.value or 0.0) + change,
          "fact_id": None,
          "reported_fact_id": str(base.id),
          "adjustment_ids": list(effects[qname]),
          "weights": list(effects[qname].values()),
          "fact": base,
        }
      )
  return rows, idle


def _held(session: Session, values: FactSet | None) -> dict[str, Fact]:
  """The adjusted facts written before, by element."""
  if values is None:
    return {}
  return {
    str(fact.element_id): fact
    for fact in session.execute(
      select(Fact).where(Fact.fact_set_id == values.id)
    ).scalars()
  }


def _read(
  session: Session, view: Structure | None, entity_id: str, end: date, rows: list
) -> list[dict[str, Any]]:
  """``rows`` as they stand written, changing nothing."""
  held = (
    _held(session, _standing(session, view, entity_id, end, "report")) if view else {}
  )
  for row in rows:
    fact = held.get(str(row.pop("fact").element_id))
    row["fact_id"] = str(fact.id) if fact is not None else None
  return rows


def _write(
  session: Session,
  *,
  report: Report,
  view: Structure,
  rows: list[dict[str, Any]],
  end: date,
  created_by: str,
) -> list[dict[str, Any]]:
  """Write the period's adjusted values over again."""
  entity_id = str(report.entity_id)
  values = _standing(session, view, entity_id, end, "report")
  if values is None and rows:
    values = create_fact_set(
      session,
      structure_id=str(view.id),
      period_end=end,
      factset_type="report",
      entity_id=entity_id,
      scenario_id=str(view.id),
      provenance=DerivedProvenance(computation=COMPUTATION),
      created_by=created_by,
      metadata={"kind": "adjusted_values", "report_id": str(report.id)},
    )
    session.flush()
  elif values is not None:
    values.metadata_ = {**(values.metadata_ or {}), "report_id": str(report.id)}
  # A line's adjusted fact keeps its id from one writing to the next, so what
  # was computed from it still names it.
  held = _held(session, values)
  for row in rows:
    base: Fact = row.pop("fact")
    ids, weights = row["adjustment_ids"], row["weights"]
    fact = held.pop(str(base.element_id), None)
    if fact is None and values is not None:
      fact = Fact(
        id=generate_prefixed_ulid("fact"),
        element_id=base.element_id,
        fact_type="Numeric",
        entity_id=entity_id,
        structure_id=str(view.id),
        fact_set_id=values.id,
      )
      session.add(fact)
    if fact is None:
      continue
    row["fact_id"] = str(fact.id)
    fact.value = row["adjusted"]
    fact.decimals = base.decimals
    fact.period_start = base.period_start
    fact.period_end = base.period_end
    fact.period_type = base.period_type
    fact.unit = base.unit
    fact.provenance = DerivedProvenance(
      computation=COMPUTATION,
      formula="reported " + " ".join(f"{w:+g}*adjustment" for w in weights),
      source_fact_ids=[str(base.id), *ids],
      source_concepts=[row["element"]],
      source_weights=[1.0, *weights],
    ).model_dump(mode="json", exclude_none=True)
  for gone in held.values():
    session.delete(gone)
  session.flush()
  return rows


def _clear(session: Session, view: Structure, entity_id: str, end: date) -> None:
  """Take the period's adjusted values and metrics out of the view."""
  sets = [
    *_metric_sets(session, view, entity_id, end),
    *filter(None, [_standing(session, view, entity_id, end, "report")]),
  ]
  for held in sets:
    for fact in session.execute(
      select(Fact).where(Fact.fact_set_id == held.id)
    ).scalars():
      session.delete(fact)
  session.flush()


def _metric_sets(
  session: Session, view: Structure, entity_id: str, end: date
) -> list[FactSet]:
  return list(
    session.execute(
      select(FactSet).where(
        FactSet.scenario_id == view.id,
        FactSet.factset_type == "metric",
        FactSet.entity_id == entity_id,
        FactSet.period_end == end,
      )
    ).scalars()
  )


def _recompute_metrics(
  session: Session,
  *,
  report: Report,
  taxonomy: Taxonomy,
  view: Structure,
  register: FactSet | None,
  end: date,
  created_by: str,
) -> None:
  """The framework's metrics over the adjusted view, written over again.
  With no adjustment standing there is no adjusted metric."""
  reported = _reported(session, str(report.id), end)
  entity_id = str(report.entity_id)
  if not _active(register):
    for held in _metric_sets(session, view, entity_id, end):
      for fact in session.execute(
        select(Fact).where(Fact.fact_set_id == held.id)
      ).scalars():
        session.delete(fact)
    session.flush()
    return
  starts = {f.period_start for f in reported.values() if f.period_start is not None}
  for block in session.execute(
    select(Structure).where(
      Structure.taxonomy_id == taxonomy.id, Structure.block_type == "metric"
    )
  ).scalars():
    cmd_compute_metrics(
      session,
      ComputeMetricsRequest(
        structure_id=str(block.id),
        entity_id=entity_id,
        period_start=min(starts) if starts else None,
        period_end=end,
        scenario_id=str(view.id),
      ),
      created_by,
    )


def _metrics(
  session: Session, view: Structure, entity_id: str, end: date
) -> list[dict[str, Any]]:
  """Each metric computed over the adjusted view, beside the reported one."""
  rows = session.execute(
    select(Fact, Element, FactSet.scenario_id)
    .join(Element, Element.id == Fact.element_id)
    .join(FactSet, FactSet.id == Fact.fact_set_id)
    .where(
      FactSet.factset_type == "metric",
      FactSet.entity_id == entity_id,
      FactSet.period_end == end,
      FactSet.retracted_at.is_(None),
      Fact.period_end == end,
      Fact.value.is_not(None),
    )
    .order_by(FactSet.created_at.desc())
  ).all()
  plain: dict[str, Fact] = {}
  over: dict[str, tuple[Fact, Element]] = {}
  for fact, element, scenario_id in rows:
    key = str(element.id)
    if scenario_id is None:
      plain.setdefault(key, fact)
    elif scenario_id == view.id:
      over.setdefault(key, (fact, element))
  return [
    {
      "element": element.qname,
      "name": element.name,
      "reported": float(plain[key].value or 0.0) if key in plain else None,
      "adjusted": float(fact.value or 0.0),
      "fact_id": str(fact.id),
      "reported_fact_id": str(plain[key].id) if key in plain else None,
      "formula": (fact.provenance or {}).get("formula"),
      "source_fact_ids": (fact.provenance or {}).get("source_fact_ids", []),
    }
    for key, (fact, element) in over.items()
  ]


def adjust_report(
  session: Session, body: AdjustReportRequest, created_by: str
) -> AdjustReportResponse:
  """Record, replace, withdraw or accept one adjustment on a standardized
  report, and write the period's adjusted values over again.

  With no ``element``, ``supersedes`` or ``accept`` nothing is written: the
  call returns what stands. Raises ``StandardizeError`` for a report that is
  not a standardized one, a line that is not the framework's or has no value,
  and an adjustment to replace or accept that is not standing.
  """
  report, taxonomy, target = _context(session, body.report_id)
  entity_id = str(report.entity_id)
  writes = (
    body.element is not None or body.supersedes is not None or body.accept is not None
  )
  if writes:
    # The register is read, changed and written back: one writer per company.
    session.get(Entity, entity_id, with_for_update=True)
  end = _period(session, report, body.period_end)
  reported = _reported(session, str(report.id), end)
  # Only a new or replaced adjustment can need a view made; accepting one
  # needs the register it stands in.
  view = _view(
    session,
    taxonomy,
    created_by,
    create=body.element is not None or body.supersedes is not None,
  )
  register = _standing(session, view, entity_id, end, "custom") if view else None
  standing = {e["id"]: e for e in _active(register)}

  if body.element is not None:
    if body.element not in target.lines:
      kind = "a total" if body.element in target.totals else "not a line"
      raise StandardizeError(
        f"'{body.element}' is {kind} of the framework; an adjustment is on a line."
      )
    if body.element not in reported:
      raise StandardizeError(f"'{body.element}' has no value in this report to adjust.")
  if body.supersedes is not None:
    earlier = standing.get(body.supersedes)
    if earlier is None:
      raise StandardizeError(
        f"'{body.supersedes}' is not an adjustment standing on this report's period."
      )
    if body.element is not None and earlier["element"] != body.element:
      raise StandardizeError(
        f"'{body.supersedes}' is on {earlier['element']}; an adjustment replaces "
        "one on its own line."
      )
  if body.accept is not None and body.accept not in standing:
    raise StandardizeError(
      f"'{body.accept}' is not an adjustment standing on this report's period."
    )

  recorded: str | None = None
  now = datetime.now(UTC).isoformat()
  changed = body.element is not None or body.supersedes is not None
  if changed and view is not None:
    if register is None:
      register = create_fact_set(
        session,
        structure_id=str(view.id),
        period_end=end,
        factset_type="custom",
        entity_id=entity_id,
        scenario_id=str(view.id),
        provenance=AssertedProvenance(
          source_system=SOURCE_SYSTEM, asserted_by=created_by
        ),
        created_by=created_by,
        metadata={"kind": REGISTER_KIND, "adjustments": []},
      )
      session.flush()
    entries = [dict(e) for e in (register.metadata_ or {}).get("adjustments", [])]
    if body.element is not None:
      base = reported[body.element]
      # The adjustment is a fact of its own: the amount, on the line.
      fact = Fact(
        element_id=base.element_id,
        value=float(body.amount or 0.0),
        fact_type="Numeric",
        decimals=base.decimals,
        period_start=base.period_start,
        period_end=base.period_end,
        period_type=base.period_type,
        unit=base.unit,
        entity_id=entity_id,
        structure_id=str(view.id),
        fact_set_id=register.id,
        provenance=AssertedProvenance(
          source_system=SOURCE_SYSTEM,
          asserted_by=created_by,
          basis_note=body.reason,
        ).model_dump(mode="json", exclude_none=True),
      )
      session.add(fact)
      session.flush()
      recorded = str(fact.id)
      entries.append(
        {
          "id": recorded,
          "element": body.element,
          "amount": float(body.amount or 0.0),
          "reason": body.reason,
          "category": body.category,
          "period_start": _window(base),
          "created_by": created_by,
          "created_at": now,
          "suggested_by": body.suggested_by,
          "supersedes": body.supersedes,
        }
      )
    if body.supersedes is not None:
      for entry in entries:
        if entry["id"] == body.supersedes:
          if recorded is not None:
            entry["superseded_by"] = recorded
          else:
            entry["withdrawn_at"] = now
            entry["withdrawn_by"] = created_by
    register.metadata_ = {**(register.metadata_ or {}), "adjustments": entries}
    session.flush()

  if body.accept is not None and register is not None:
    # Acceptance is a mark on the record: who read it and stands behind it.
    # The first one is kept.
    entries = [dict(e) for e in (register.metadata_ or {}).get("adjustments", [])]
    for entry in entries:
      if entry["id"] == body.accept and not entry.get("accepted_by"):
        entry["accepted_by"] = created_by
        entry["accepted_at"] = now
    register.metadata_ = {**(register.metadata_ or {}), "adjustments": entries}
    session.flush()

  rows, idle = _rows(session, report=report, target=target, register=register, end=end)
  if changed and view is not None:
    lines = _write(
      session, report=report, view=view, rows=rows, end=end, created_by=created_by
    )
    _recompute_metrics(
      session,
      report=report,
      taxonomy=taxonomy,
      view=view,
      register=register,
      end=end,
      created_by=created_by,
    )
  else:
    lines = _read(session, view, entity_id, end, rows)
  return AdjustReportResponse.model_validate(
    {
      "report_id": str(report.id),
      "entity_id": entity_id,
      "period_end": end,
      "scenario_id": str(view.id) if view else None,
      "adjustment_id": recorded,
      "adjustments": (register.metadata_ or {}).get("adjustments", [])
      if register
      else [],
      "lines": lines,
      "not_applied": [e["id"] for e in idle],
      "metrics": _metrics(session, view, entity_id, end) if view else [],
    }
  )


def reapply_adjustments(session: Session, report_id: str) -> list[str]:
  """After a report is standardized again: the adjustments on its periods,
  which belong to the company and period and not to one stored report, are
  applied to the new values. Returns a warning for each that no longer moves
  anything."""
  report, taxonomy, target = _context(session, report_id)
  view = _view(session, taxonomy, "system", create=False)
  if view is None:
    return []
  entity_id = str(report.entity_id)
  # Read whole first: the loop writes.
  registers = list(
    session.execute(
      select(FactSet)
      .where(
        FactSet.scenario_id == view.id,
        FactSet.factset_type == "custom",
        FactSet.entity_id == entity_id,
      )
      .order_by(FactSet.period_end, FactSet.created_at)
    ).scalars()
  )
  warnings: list[str] = []
  for register in registers:
    end = register.period_end
    if not _reported(session, str(report.id), end):
      other = _other_report_stating(session, report, taxonomy, end)
      if other is not None:
        # Another report of the company states the period, and the adjusted
        # values stand on a report's. Where they stand on that one they are
        # left as they are; where they stood on the report this call replaced
        # (it stated the period before and does not now), they are built
        # again on the one that still states it.
        held = _standing(session, view, entity_id, end, "report")
        built_on = (held.metadata_ or {}).get("report_id") if held else None
        stands_on = (
          session.get(Report, str(built_on))
          if built_on and _reported(session, str(built_on), end)
          else None
        )
        by = str(register.created_by or "system")
        if stands_on is None:
          stands_on = other
          rows, _ = _rows(
            session, report=other, target=target, register=register, end=end
          )
          _write(session, report=other, view=view, rows=rows, end=end, created_by=by)
        # The adjusted metrics are computed again either way: one can read a
        # value of another period (an average, an opening balance) that this
        # call replaced, whether or not its own lines moved.
        _recompute_metrics(
          session,
          report=stands_on,
          taxonomy=taxonomy,
          view=view,
          register=register,
          end=end,
          created_by=by,
        )
        continue
      # No report states the period any more: nothing adjusted is left
      # standing on values that are gone.
      _clear(session, view, entity_id, end)
      if _active(register):
        warnings.append(
          f"{len(_active(register))} adjustment(s) for the period to "
          f"{end.isoformat()} apply to nothing: the report no longer states it"
        )
      continue
    by = str(register.created_by or "system")
    rows, idle = _rows(
      session, report=report, target=target, register=register, end=end
    )
    _write(session, report=report, view=view, rows=rows, end=end, created_by=by)
    _recompute_metrics(
      session,
      report=report,
      taxonomy=taxonomy,
      view=view,
      register=register,
      end=end,
      created_by=by,
    )
    warnings += [
      f"adjustment {entry['id']} on {entry['element']} for the period to "
      f"{end.isoformat()} applies to nothing: the line has no value there"
      for entry in idle
    ]
  return warnings


__all__ = ["adjust_report", "reapply_adjustments"]
