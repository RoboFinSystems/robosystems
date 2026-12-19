"""compute-metrics / assert-metrics: write a standing metric FactSet.

Both write one ``factset_type='metric'`` set per (structure, entity,
period_end), replacing it on re-run. ``compute-metrics`` evaluates ``Derive``
rules for a value (LHS = the metric, RHS operands bound to persisted facts);
``assert-metrics`` writes externally observed values and refuses structures
that carry Derive rules, so the two never share a structure.

Beyond plain arithmetic, ``avg($X)`` averages an instant operand's begin and
end values (begin at ``period_start - 1 day``, a bound duration operand's
start - 1 day, or the newest earlier report period end), and an operand
naming another rule's target is an in-run dependency evaluated first.

Soft-fail per metric: a missing operand, unresolvable qname, missing prior
period or division by zero skips that metric with a reason. An operand whose
variable declares ``fallback_value`` (XBRL formula's fallbackValue) takes that
value instead when no fact binds it — QuickRatio's short-term investments
and receivables are 0 for an entity that reports none — so only the operands
a metric cannot do without skip it.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta

from sqlalchemy import func, or_, select
from sqlalchemy.orm import Session

from robosystems.models.api.fact_provenance import (
  AssertedProvenance,
  DerivedProvenance,
)
from robosystems.models.api.information_block import (
  AssertedMetricLite,
  AssertMetricsRequest,
  AssertMetricsResponse,
  ComputedMetricLite,
  ComputeMetricsRequest,
  ComputeMetricsResponse,
  MetricObservation,
  SkippedMetricLite,
)
from robosystems.models.extensions import (
  Association,
  Element,
  Entity,
  Rule,
  Structure,
)
from robosystems.models.extensions.roboledger.fact import Fact
from robosystems.models.extensions.roboledger.fact_set import FactSet

# Not from the registry: it imports every handler module, so importing it
# here would be circular.
from robosystems.operations.information_block.metric import METRIC_BLOCK_TYPE
from robosystems.operations.information_block.rules.expressions import (
  InvalidRuleExpression,
  derive_unit,
  desugar_aggregates,
  evaluate_derivation,
  lhs_variable_names,
  parse_arithmetic_expression,
)
from robosystems.operations.information_block.units import (
  PURE,
  InvalidUnit,
  combine_units,
  default_unit,
  require_admitted,
  validated_unit,
)
from robosystems.operations.roboledger.entity_scope import resolve_entity_id
from robosystems.operations.roboledger.fact_set import (
  create_fact_set,
  lock_for_standing_set,
)
from robosystems.operations.roboledger.reports.calc_dag import topo_sort_calculations
from robosystems.utils.ulid import generate_prefixed_ulid


def _metric_entity_id(session: Session, entity_id: str | None) -> str:
  """The entity a metric run is for. A company the fund follows has metrics
  too, over the reports it sent; any other name resolves as a ledger entity."""
  issuer = session.get(Entity, entity_id) if entity_id else None
  if issuer is not None and issuer.source == "linked":
    return str(issuer.id)
  return resolve_entity_id(session, entity_id)


@dataclass(frozen=True)
class _BoundOperand:
  value: float
  period_start: date | None
  fact_id: str
  unit: str | None


def _bind_operand(
  session: Session,
  *,
  element_id: str,
  entity_id: str,
  period_end: date,
  period_start: date | None,
  scenario_id: str | None = None,
) -> _BoundOperand | None:
  """Most recent persisted fact for one operand ending exactly at ``period_end``.

  Binds report and metric sets, so a metric computed on another structure
  resolves. A requested ``period_start`` must match the fact's exactly; with
  none, the longest window wins (FY over Q4 over December), then the newest
  set: a newer monthly report must not answer for the year.
  ``scenario_id=None`` binds actuals only; otherwise scenario facts are
  preferred with actuals as fallback, so an ``avg()`` begin at the seam
  still reaches the actual base month.
  """
  stmt = (
    select(Fact.value, Fact.period_start, Fact.id, Fact.unit)
    .join(FactSet, Fact.fact_set_id == FactSet.id)
    .where(
      FactSet.factset_type.in_(("report", "metric")),
      FactSet.scenario_id.is_(None)
      if scenario_id is None
      else or_(FactSet.scenario_id.is_(None), FactSet.scenario_id == scenario_id),
      FactSet.retracted_at.is_(None),
      # A report's set with no structure holds its breakdowns (a segment's or
      # a fund's share of a line), never the line itself.
      or_(FactSet.structure_id.is_not(None), FactSet.report_id.is_(None)),
      Fact.entity_id == entity_id,
      Fact.element_id == element_id,
      Fact.period_end == period_end,
      Fact.fact_scope == "in_scope",
      Fact.value.is_not(None),
    )
    .order_by(
      FactSet.scenario_id.asc().nulls_last(),
      Fact.period_start.asc().nulls_first(),
      FactSet.created_at.desc(),
    )
    .limit(1)
  )
  if period_start is not None:
    # The window must match exactly: a shorter one ending on the same day
    # (December for the year) is a different number. Instants carry no start.
    stmt = stmt.where(
      or_(Fact.period_start.is_(None), Fact.period_start == period_start)
    )
  row = session.execute(stmt).first()
  if row is None:
    return None
  return _BoundOperand(
    value=float(row[0]), period_start=row[1], fact_id=str(row[2]), unit=row[3]
  )


def _latest_report_period_end_before(
  session: Session,
  entity_id: str,
  before: date,
  scenario_id: str | None = None,
) -> date | None:
  """The entity's newest report-fact ``period_end`` strictly before a date.

  ``scenario_id`` also admits that scenario's forward months; ``None`` pins
  actuals.
  """
  return session.execute(
    select(func.max(Fact.period_end))
    .select_from(Fact)
    .join(FactSet, Fact.fact_set_id == FactSet.id)
    .where(
      FactSet.factset_type == "report",
      FactSet.scenario_id.is_(None)
      if scenario_id is None
      else or_(FactSet.scenario_id.is_(None), FactSet.scenario_id == scenario_id),
      FactSet.retracted_at.is_(None),
      Fact.entity_id == entity_id,
      Fact.period_end < before,
      Fact.fact_scope == "in_scope",
      Fact.value.is_not(None),
    )
  ).scalar()


def _computed_unit(target: Element, derived: str | None) -> str:
  """A computed metric's unit: what its operands make it. A rule built from
  constants alone has no unit to derive and takes the concept's default, and
  a count of days is a pure number its concept names (receivables over
  revenue, times 365).

  Raises :class:`InvalidUnit` when a typed concept does not admit the unit
  its operands make: a ratio that works out to an amount is a wrong rule,
  not a ratio in dollars. An untyped concept takes what its operands make.
  """
  if derived is None:
    return default_unit(target)
  if derived == PURE and target.item_type == "days":
    return default_unit(target)
  if target.item_type is not None:
    require_admitted(derived, target)
  return derived


def _fallback_values(variables: list[dict]) -> dict[str, float]:
  """Declared ``fallback_value`` per variable name, for operands that take a
  value rather than skip the metric when no fact binds them.

  Raises :class:`ValueError` for a fallback that is not a number, so the rule
  skips with that reason rather than computing from a bad constant.
  """
  fallbacks: dict[str, float] = {}
  for v in variables:
    if "fallback_value" not in v or v["fallback_value"] is None:
      continue
    raw = v["fallback_value"]
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
      raise ValueError(
        f"variable {v.get('variable_name')!r} has a non-numeric fallback_value {raw!r}"
      )
    fallbacks[v["variable_name"]] = float(raw)
  return fallbacks


def _load_derive_rules(
  session: Session, structure_id: str, element_ids: list[str]
) -> list[Rule]:
  """Derive rules scoped to the structure or its elements."""
  conditions = [Rule.target_structure_id == structure_id]
  if element_ids:
    conditions.append(Rule.target_element_id.in_(element_ids))
  return list(
    session.execute(
      select(Rule)
      .where(or_(*conditions), Rule.rule_pattern == "Derive")
      .order_by(Rule.id)
    )
    .scalars()
    .all()
  )


def cmd_compute_metrics(
  session: Session,
  body: ComputeMetricsRequest,
  created_by: str,
) -> ComputeMetricsResponse:
  """Compute every Derive rule on a metric block for one period, fully
  replacing the period's standing metric FactSet. Flushes; the caller owns
  the commit."""
  structure = session.get(Structure, body.structure_id)
  if structure is None:
    raise ValueError(f"Structure not found: {body.structure_id}")
  if structure.block_type != METRIC_BLOCK_TYPE:
    raise ValueError(
      f"compute-metrics targets a block_type='metric' structure; "
      f"{body.structure_id!r} is {structure.block_type!r}"
    )

  entity_id = _metric_entity_id(session, body.entity_id)

  associations = (
    session.execute(
      select(Association).where(Association.structure_id == body.structure_id)
    )
    .scalars()
    .all()
  )
  element_ids = {
    x
    for x in (
      {a.from_element_id for a in associations}
      | {a.to_element_id for a in associations}
    )
    if x is not None
  }
  order_by_element: dict[str, float] = {}
  for a in associations:
    if a.to_element_id is not None and a.order_value is not None:
      order_by_element.setdefault(a.to_element_id, float(a.order_value))

  rules = _load_derive_rules(session, body.structure_id, list(element_ids))
  rules.sort(
    key=lambda r: order_by_element.get(r.target_element_id or "", float("inf"))
  )

  # Evaluate dependencies first. Sort by dependency depth rather than Kahn
  # emission order, which isn't deterministic among independents; arc order
  # breaks ties. Cycle members soft-skip on unbound operands.
  targets_by_rule = {
    rule.id: (
      session.get(Element, rule.target_element_id) if rule.target_element_id else None
    )
    for rule in rules
  }
  run_target_qnames = {
    t.qname for t in targets_by_rule.values() if t is not None and t.qname
  }
  dependency_map: dict[str, list[tuple[str, float]]] = {}
  for rule in rules:
    target = targets_by_rule.get(rule.id)
    if target is None or not target.qname:
      continue
    operand_qnames = {
      v.get("variable_qname")
      for v in (rule.rule_variables or [])
      if isinstance(v, dict)
    }
    dependency_map[target.qname] = [
      (q, 1.0)
      for q in operand_qnames
      if q and q != target.qname and q in run_target_qnames
    ]
  depth_by_qname: dict[str, int] = {}
  for qname in topo_sort_calculations(dependency_map):
    depth_by_qname[qname] = 1 + max(
      (depth_by_qname.get(d, 0) for d, _ in dependency_map.get(qname, [])),
      default=-1,
    )
  rules.sort(
    key=lambda r: (
      depth_by_qname.get(getattr(targets_by_rule.get(r.id), "qname", None) or "", 0),
      order_by_element.get(r.target_element_id or "", float("inf")),
    )
  )

  computed: list[ComputedMetricLite] = []
  skipped: list[SkippedMetricLite] = []
  pending_facts: list[dict] = []
  computed_by_qname: dict[str, float] = {}
  unit_by_qname: dict[str, str] = {}
  fact_id_by_qname: dict[str, str] = {}

  qname_cache: dict[str, Element | None] = {}

  def _element_by_qname(qname: str) -> Element | None:
    if qname not in qname_cache:
      qname_cache[qname] = session.execute(
        select(Element).where(Element.qname == qname).limit(1)
      ).scalar_one_or_none()
    return qname_cache[qname]

  # Resolved once so every avg() in the run shares one begin date.
  _prior_cache: list[date | None] = []

  def _data_driven_prior() -> date | None:
    if not _prior_cache:
      _prior_cache.append(
        _latest_report_period_end_before(
          session, entity_id, body.period_end, body.scenario_id
        )
      )
    return _prior_cache[0]

  def _begin_date(duration_start: date | None) -> date | None:
    if body.period_start is not None:
      return body.period_start - timedelta(days=1)
    if duration_start is not None:
      return duration_start - timedelta(days=1)
    return _data_driven_prior()

  for rule in rules:
    target = targets_by_rule.get(rule.id)
    target_qname = target.qname if target is not None else None

    def _skip(reason: str, missing: list[str] | None = None) -> None:
      skipped.append(
        SkippedMetricLite(
          rule_id=rule.id,
          element_qname=target_qname,
          reason=reason,
          missing=missing or [],
        )
      )

    if target is None:
      _skip("rule has no resolvable target element")
      continue

    variables = rule.rule_variables or []
    names = [v.get("variable_name") for v in variables]
    if not all(isinstance(n, str) and n for n in names):
      _skip("rule variables are missing variable_name entries")
      continue
    qname_by_name = {v["variable_name"]: v.get("variable_qname") for v in variables}
    try:
      fallback_by_name = _fallback_values(variables)
    except ValueError as exc:
      _skip(str(exc))
      continue

    raw_expression = (
      rule.rule_expression if isinstance(rule.rule_expression, str) else ""
    )
    expression, avg_operands = desugar_aggregates(raw_expression)
    try:
      parsed = parse_arithmetic_expression(expression, names + list(avg_operands))
      lhs_names = lhs_variable_names(parsed)
    except InvalidRuleExpression as exc:
      _skip(f"expression error: {exc}")
      continue
    if len(lhs_names) != 1:
      _skip(f"expected a single LHS metric variable, got {lhs_names!r}")
      continue

    operand_names = [n for n in names if n != lhs_names[0]]
    values: dict[str, float] = {}
    # None is an operand with no unit of its own: a declared fallback.
    units: dict[str, str | None] = {}
    missing: list[str] = []
    duration_start: date | None = None
    # What the value was made from: the facts bound, and the metrics of this
    # run it used.
    input_fact_ids: list[str] = []
    input_concepts: list[str] = []
    for name in operand_names:
      qname = qname_by_name.get(name)
      if qname and qname in computed_by_qname:
        # In-run metric dependency — topo order guarantees it ran first.
        values[name] = computed_by_qname[qname]
        units[name] = unit_by_qname.get(qname)
        input_concepts.append(qname)
        if qname in fact_id_by_qname:
          input_fact_ids.append(fact_id_by_qname[qname])
        continue
      operand_element = _element_by_qname(qname) if qname else None
      bound = (
        _bind_operand(
          session,
          element_id=operand_element.id,
          entity_id=entity_id,
          period_end=body.period_end,
          period_start=body.period_start,
          scenario_id=body.scenario_id,
        )
        if operand_element is not None
        else None
      )
      if bound is None and name in fallback_by_name:
        # An absent fact (or a concept the tenant never received) takes the
        # declared fallback: no inventory reported is zero inventory.
        values[name] = fallback_by_name[name]
        continue
      if operand_element is None:
        missing.append(qname or name)
        continue
      if bound is None:
        if qname and qname in run_target_qnames:
          missing.append(f"{qname} (metric not computed)")
        else:
          missing.append(qname or name)
        continue
      values[name] = bound.value
      units[name] = bound.unit
      input_fact_ids.append(bound.fact_id)
      if qname:
        input_concepts.append(qname)
      if bound.period_start is not None and duration_start is None:
        duration_start = bound.period_start

    mismatched: list[str] = []
    for synth_name, base_name in avg_operands.items():
      if base_name not in values:
        if base_name not in names:
          missing.append(f"{base_name} (avg operand not declared)")
        continue  # base already recorded as missing above
      begin_date = _begin_date(duration_start)
      qname = qname_by_name.get(base_name)
      if begin_date is None:
        missing.append(f"{qname or base_name} (no prior period for avg)")
        continue
      operand_element = _element_by_qname(qname) if qname else None
      begin_bound = (
        _bind_operand(
          session,
          element_id=operand_element.id,
          entity_id=entity_id,
          period_end=begin_date,
          period_start=None,
          scenario_id=body.scenario_id,
        )
        if operand_element is not None
        else None
      )
      if begin_bound is not None:
        begin_value = begin_bound.value
        input_fact_ids.append(begin_bound.fact_id)
      elif base_name in fallback_by_name:
        begin_value = fallback_by_name[base_name]
      elif operand_element is None:
        missing.append(qname or base_name)
        continue
      else:
        missing.append(f"{qname} (prior @ {begin_date})")
        continue
      values[synth_name] = (begin_value + values[base_name]) / 2.0
      begin_unit = begin_bound.unit if begin_bound is not None else None
      end_unit = units.get(base_name)
      if begin_unit and end_unit and begin_unit != end_unit:
        mismatched.append(f"{qname or base_name} ({begin_unit} then {end_unit})")
      units[synth_name] = end_unit or begin_unit

    if missing:
      _skip("no report fact bound for operand(s)", missing=missing)
      continue

    if mismatched:
      _skip("an averaged operand changes unit across the period", missing=mismatched)
      continue

    try:
      value = evaluate_derivation(parsed, values)
    except InvalidRuleExpression as exc:
      _skip(f"evaluation error: {exc}")
      continue

    try:
      unit = _computed_unit(target, derive_unit(parsed, units, combine_units))
    except InvalidUnit as exc:
      _skip(f"the rule's operands do not make a unit this metric can carry: {exc}")
      continue
    period_type = target.period_type or "instant"
    fact_period_start = None
    if period_type == "duration":
      fact_period_start = body.period_start or duration_start

    fact_id = generate_prefixed_ulid("fact")
    if target_qname:
      fact_id_by_qname[target_qname] = fact_id
    pending_facts.append(
      {
        "id": fact_id,
        "element_id": target.id,
        "value": value,
        "period_start": fact_period_start,
        "period_type": period_type,
        "unit": unit,
        "provenance": DerivedProvenance(
          computation="compute-metrics",
          formula=raw_expression,
          source_fact_ids=input_fact_ids,
          source_concepts=input_concepts,
        ).model_dump(mode="json", exclude_none=True),
      }
    )
    computed.append(
      ComputedMetricLite(
        rule_id=rule.id,
        element_id=target.id,
        element_qname=target_qname,
        name=target.name,
        value=value,
        unit=unit,
        period_type=period_type,
        item_type=target.item_type,
      )
    )
    if target_qname:
      computed_by_qname[target_qname] = value
      unit_by_qname[target_qname] = unit

  # Evaluation ran in dependency order; present in arc order.
  computed.sort(key=lambda m: order_by_element.get(m.element_id, float("inf")))
  pending_facts.sort(
    key=lambda pf: order_by_element.get(pf["element_id"], float("inf"))
  )

  provenance = DerivedProvenance(computation="compute-metrics", source_fact_ids=[])

  lock_for_standing_set(session, body.structure_id, "Metrics")
  standing = session.execute(
    select(FactSet)
    .where(
      FactSet.structure_id == body.structure_id,
      FactSet.factset_type == "metric",
      FactSet.entity_id == entity_id,
      FactSet.period_end == body.period_end,
      FactSet.scenario_id.is_(None)
      if body.scenario_id is None
      else FactSet.scenario_id == body.scenario_id,
    )
    .order_by(FactSet.created_at.desc())
    .limit(1)
  ).scalar_one_or_none()

  if standing is None and pending_facts:
    standing = create_fact_set(
      session,
      structure_id=body.structure_id,
      period_start=body.period_start,
      period_end=body.period_end,
      factset_type="metric",
      entity_id=entity_id,
      scenario_id=body.scenario_id,
      provenance=provenance,
      created_by=created_by,
    )
    session.flush()
  elif standing is not None:
    # Full replace — the period's values are re-derived state.
    for fact in (
      session.execute(select(Fact).where(Fact.fact_set_id == standing.id))
      .scalars()
      .all()
    ):
      session.delete(fact)
    standing.provenance = provenance.model_dump(mode="json")

  if standing is not None:
    for pf in pending_facts:
      session.add(
        Fact(
          id=pf.get("id") or generate_prefixed_ulid("fact"),
          element_id=pf["element_id"],
          value=pf["value"],
          fact_type="Numeric",
          period_start=pf["period_start"],
          period_end=body.period_end,
          period_type=pf["period_type"],
          unit=pf["unit"],
          entity_id=entity_id,
          structure_id=body.structure_id,
          fact_set_id=standing.id,
          provenance=pf.get("provenance"),
        )
      )
    session.flush()

  return ComputeMetricsResponse(
    structure_id=body.structure_id,
    entity_id=entity_id,
    period_end=body.period_end,
    fact_set_id=standing.id if standing is not None else None,
    computed=computed,
    skipped=skipped,
  )


# Mirrors forecast._ASSERTION_BLOCKED_SOURCES (importing it would be
# circular).
_ASSERTION_BLOCKED_ELEMENT_SOURCES = {
  "rs-metric": "rs-metric concepts are computed by compute-metrics, never asserted",
  "rs-driver": "rs-driver concepts are forecast levers — assert them via `levers`",
}


def cmd_assert_metrics(
  session: Session,
  body: AssertMetricsRequest,
  created_by: str,
) -> AssertMetricsResponse:
  """Write externally observed metric values for one period, with the same
  full-replace upsert as ``cmd_compute_metrics``.

  Structures carrying Derive rules are rejected, so the two writers never
  clobber each other. Flushes; the caller owns the commit.
  """
  structure = session.get(Structure, body.structure_id)
  if structure is None:
    raise ValueError(f"Structure not found: {body.structure_id}")
  if structure.block_type != METRIC_BLOCK_TYPE:
    raise ValueError(
      f"assert-metrics targets a block_type='metric' structure; "
      f"{body.structure_id!r} is {structure.block_type!r}"
    )

  entity_id = resolve_entity_id(session, body.entity_id)

  associations = (
    session.execute(
      select(Association).where(Association.structure_id == body.structure_id)
    )
    .scalars()
    .all()
  )
  element_ids = {
    x
    for x in (
      {a.from_element_id for a in associations}
      | {a.to_element_id for a in associations}
    )
    if x is not None
  }
  order_by_element: dict[str, float] = {}
  for a in associations:
    if a.to_element_id is not None and a.order_value is not None:
      order_by_element.setdefault(a.to_element_id, float(a.order_value))

  rules = _load_derive_rules(session, body.structure_id, list(element_ids))
  if rules:
    raise ValueError(
      f"Structure {body.structure_id!r} carries {len(rules)} Derive rule(s) "
      "and is compute-owned (compute-metrics); asserted and derived metric "
      "series keep disjoint structures"
    )

  seen: set[str] = set()
  duplicates: set[str] = set()
  for obs in body.observations:
    if obs.qname in seen:
      duplicates.add(obs.qname)
    seen.add(obs.qname)
  if duplicates:
    raise ValueError(
      f"Duplicate observation qname(s): {sorted(duplicates)!r} — one "
      "observation per concept per period"
    )

  qname_cache: dict[str, Element | None] = {}

  def _element_by_qname(qname: str) -> Element | None:
    if qname not in qname_cache:
      qname_cache[qname] = session.execute(
        select(Element).where(Element.qname == qname).limit(1)
      ).scalar_one_or_none()
    return qname_cache[qname]

  unknown: list[str] = []
  abstract: list[str] = []
  blocked: list[str] = []
  outside: list[str] = []
  resolved: list[tuple[MetricObservation, Element]] = []
  for obs in body.observations:
    element = _element_by_qname(obs.qname)
    if element is None:
      unknown.append(obs.qname)
      continue
    if element.is_abstract:
      abstract.append(obs.qname)
      continue
    doctrine = _ASSERTION_BLOCKED_ELEMENT_SOURCES.get(element.source or "")
    if doctrine is not None:
      blocked.append(f"{obs.qname} ({doctrine})")
      continue
    if element_ids and element.id not in element_ids:
      # Would persist but never render.
      outside.append(obs.qname)
      continue
    resolved.append((obs, element))

  problems: list[str] = []
  if unknown:
    problems.append(f"unknown qname(s): {unknown!r}")
  if abstract:
    problems.append(f"abstract concept(s) cannot carry facts: {abstract!r}")
  if blocked:
    problems.append(f"blocked concept(s): {blocked!r}")
  if outside:
    problems.append(
      f"concept(s) not on the structure's presentation catalog: {outside!r}"
    )
  if problems:
    raise ValueError("assert-metrics rejected: " + "; ".join(problems))

  unit_by_observation: dict[str, str] = {}
  if any(obs.unit is not None for obs, _ in resolved):
    from robosystems.operations.taxonomy_block.validators import (
      load_library_prefixes,
    )

    reserved = frozenset(load_library_prefixes(session))
    bad_units: list[str] = []
    for obs, element in resolved:
      if obs.unit is None:
        continue
      try:
        unit_by_observation[obs.qname] = validated_unit(
          obs.unit, element, reserved_prefixes=reserved
        )
      except InvalidUnit as exc:
        bad_units.append(str(exc))
    if bad_units:
      raise ValueError("assert-metrics rejected: " + "; ".join(bad_units))

  resolved.sort(key=lambda pair: order_by_element.get(pair[1].id, float("inf")))

  asserted: list[AssertedMetricLite] = []
  pending_facts: list[dict] = []
  for obs, element in resolved:
    unit = unit_by_observation.get(obs.qname) or default_unit(element)
    period_type = element.period_type or "instant"
    fact_period_start = body.period_start if period_type == "duration" else None
    pending_facts.append(
      {
        "element_id": element.id,
        "value": obs.value,
        "period_start": fact_period_start,
        "period_type": period_type,
        "unit": unit,
      }
    )
    asserted.append(
      AssertedMetricLite(
        element_id=element.id,
        element_qname=obs.qname,
        name=element.name,
        value=obs.value,
        unit=unit,
        period_type=period_type,
        item_type=element.item_type,
      )
    )

  provenance = AssertedProvenance(
    source_system=body.source_system,
    asserted_by=created_by,
    basis_note=body.basis_note,
  )

  lock_for_standing_set(session, body.structure_id, "Metrics")
  standing = session.execute(
    select(FactSet)
    .where(
      FactSet.structure_id == body.structure_id,
      FactSet.factset_type == "metric",
      FactSet.entity_id == entity_id,
      FactSet.period_end == body.period_end,
      # Asserted series are actuals — the scenario axis never applies.
      FactSet.scenario_id.is_(None),
    )
    .order_by(FactSet.created_at.desc())
    .limit(1)
  ).scalar_one_or_none()

  replaced = standing is not None
  if standing is None:
    standing = create_fact_set(
      session,
      structure_id=body.structure_id,
      period_start=body.period_start,
      period_end=body.period_end,
      factset_type="metric",
      entity_id=entity_id,
      provenance=provenance,
      created_by=created_by,
    )
    session.flush()
  else:
    # Full replace — the period's values are re-asserted state.
    for fact in (
      session.execute(select(Fact).where(Fact.fact_set_id == standing.id))
      .scalars()
      .all()
    ):
      session.delete(fact)
    standing.provenance = provenance.model_dump(mode="json")

  for pf in pending_facts:
    session.add(
      Fact(
        id=generate_prefixed_ulid("fact"),
        element_id=pf["element_id"],
        value=pf["value"],
        fact_type="Numeric",
        period_start=pf["period_start"],
        period_end=body.period_end,
        period_type=pf["period_type"],
        unit=pf["unit"],
        entity_id=entity_id,
        structure_id=body.structure_id,
        fact_set_id=standing.id,
      )
    )
  session.flush()

  return AssertMetricsResponse(
    structure_id=body.structure_id,
    entity_id=entity_id,
    period_end=body.period_end,
    fact_set_id=standing.id,
    asserted=asserted,
    replaced=replaced,
  )


__all__ = ["cmd_assert_metrics", "cmd_compute_metrics"]
