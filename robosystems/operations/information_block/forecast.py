"""Handlers for ``block_type='forecast'``, the authored scenario container.

The block holds the scenario's horizon, base period, lever assertions on
``rs-driver:*`` elements, line assertions on statement leaves, and per-line
growth rates. The block IS the scenario: its structure id is the
``scenario_id`` every derived FactSet carries (NULL = actuals).

Lever and line-assertion values are stored as facts in one
``factset_type='custom'`` FactSet whose ``scenario_id`` is the block itself,
so they stay out of actuals reads. Authoring never computes; derivation is
``compute-forecast`` (:mod:`.forecast_compute`).
"""

from __future__ import annotations

from datetime import date
from typing import TYPE_CHECKING

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from robosystems.db.integrity import violates
from robosystems.models.api.fact_provenance import AssertedProvenance
from robosystems.models.api.information_block import (
  ArtifactResponse,
  ForecastMechanics,
  InformationBlockEnvelope,
  InformationModelResponse,
  LeverAssertionLite,
  LineAssertionLite,
  LineGrowthLite,
  RenderingLite,
  RenderingPeriodLite,
  RenderingRowLite,
  ViewProjections,
)
from robosystems.models.extensions import Dimension, Element, Structure
from robosystems.models.extensions.roboledger.dimension_junctions import (
  fact_dimensions,
)
from robosystems.models.extensions.roboledger.fact import Fact
from robosystems.models.extensions.roboledger.fact_set import FactSet
from robosystems.operations.information_block.envelope import (
  elements_to_lites,
  fact_set_to_lite,
  fact_to_lite,
  load_base_envelope_atoms,
  window_month_axis,
)
from robosystems.operations.information_block.forecast_history import (
  LeverHistory,
  back_solve_lever_history,
)
from robosystems.operations.information_block.metrics import (
  _latest_report_period_end_before,
)
from robosystems.operations.information_block.units import PURE, default_unit
from robosystems.operations.roboledger.entity_scope import resolve_entity_id
from robosystems.operations.roboledger.fact_set import create_fact_set
from robosystems.operations.roboledger.fiscal_calendar.periods import (
  add_months,
  period_date_range,
  period_from_date,
)
from robosystems.operations.roboledger.reports.calc_dag import (
  load_rs_gaap_calculations,
)
from robosystems.utils.ulid import generate_prefixed_ulid

if TYPE_CHECKING:
  from sqlalchemy.orm import Session

  from robosystems.models.api.extensions.forecasts import (
    CreateForecastRequest,
    DeleteForecastRequest,
    LeverAssertionRequest,
    LineAssertionRequest,
    LineGrowthRequest,
    UpdateForecastRequest,
  )

FORECAST_BLOCK_TYPE = "forecast"
FORECAST_DISPLAY_NAME = "Forecast"
FORECAST_CATEGORY = "Planning"

_LEVER_SOURCE = "rs-driver"


def _resolve_base_period(
  session: Session, entity_id: str, requested: str | None
) -> str:
  """Resolve the base period: request value, then the fiscal calendar's
  ``closed_through_period``, then the entity's newest actual report month
  (annual-comparative tenants have no calendar spine)."""
  if requested is not None:
    return requested

  from robosystems.models.extensions.roboledger.fiscal_calendar import FiscalCalendar

  calendar = (
    session.query(FiscalCalendar)
    .filter(FiscalCalendar.entity_id == entity_id)
    .one_or_none()
  )
  if calendar is not None and calendar.closed_through_period:
    return calendar.closed_through_period

  newest = _latest_report_period_end_before(session, entity_id, date(9999, 12, 31))
  if newest is not None:
    return period_from_date(newest)

  raise ValueError(
    "Cannot resolve a base period: the fiscal calendar has no closed-through "
    "period and no actual report facts exist to project from. Pass "
    "base_period explicitly."
  )


def _expand_levers(
  session: Session,
  levers: list[LeverAssertionRequest],
  base_period: str,
  horizon_months: int,
) -> list[LeverAssertionLite]:
  """Resolve + expand wire-level lever assertions to explicit per-month maps
  (uniform ``value`` fill, then per-month overrides).

  Qnames must be ``rs-driver`` elements; override months outside the horizon
  are rejected rather than dropped.
  """
  months = [add_months(base_period, i) for i in range(1, horizon_months + 1)]
  month_set = set(months)

  expanded: list[LeverAssertionLite] = []
  seen: set[str] = set()
  for lever in levers:
    if lever.qname in seen:
      raise ValueError(f"Duplicate lever qname {lever.qname!r} in the assertion set.")
    seen.add(lever.qname)

    element = session.execute(
      select(Element).where(Element.qname == lever.qname).limit(1)
    ).scalar_one_or_none()
    if element is None:
      raise ValueError(
        f"Lever qname {lever.qname!r} did not resolve to an Element. "
        "Levers must name rs-driver catalog concepts (see the Driver "
        "Catalog structure)."
      )
    if element.source != _LEVER_SOURCE:
      raise ValueError(
        f"Lever qname {lever.qname!r} resolves to a source={element.source!r} "
        f"element — levers must be {_LEVER_SOURCE!r} catalog concepts."
      )

    overrides = lever.values_by_period or {}
    outside = sorted(set(overrides) - month_set)
    if outside:
      raise ValueError(
        f"Lever {lever.qname!r} has values_by_period entries outside the "
        f"horizon ({base_period} + {horizon_months} months): {outside}"
      )

    values: dict[str, float] = {}
    for month in months:
      if month in overrides:
        values[month] = float(overrides[month])
      elif lever.value is not None:
        values[month] = float(lever.value)
    if not values:
      raise ValueError(f"Lever {lever.qname!r} asserts no months within the horizon.")

    expanded.append(
      LeverAssertionLite(
        qname=lever.qname,
        element_id=element.id,
        item_type=element.item_type,
        values_by_period=values,
      )
    )
  return expanded


_ASSERTION_BLOCKED_SOURCES = {
  _LEVER_SOURCE: "rs-driver concepts are levers — assert them via `levers`",
  "rs-metric": "rs-metric concepts are computed by compute-metrics, never asserted",
}


def _expand_line_assertions(
  session: Session,
  assertions: list[LineAssertionRequest],
  base_period: str,
  horizon_months: int,
) -> list[LineAssertionLite]:
  """Resolve + expand wire-level line assertions, as for levers.

  An assertion must name a non-abstract statement leaf that isn't a lever or
  metric; subtotals stay derived so a manual line still articulates.
  """
  if not assertions:
    return []

  months = [add_months(base_period, i) for i in range(1, horizon_months + 1)]
  month_set = set(months)
  calc_parent_ids = set(load_rs_gaap_calculations(session).keys())

  expanded: list[LineAssertionLite] = []
  seen: set[str] = set()
  for assertion in assertions:
    if assertion.qname in seen:
      raise ValueError(
        f"Duplicate line-assertion qname {assertion.qname!r} in the assertion set."
      )
    seen.add(assertion.qname)

    element = session.execute(
      select(Element).where(Element.qname == assertion.qname).limit(1)
    ).scalar_one_or_none()
    if element is None:
      raise ValueError(
        f"Line-assertion qname {assertion.qname!r} did not resolve to an "
        "Element — assertions name rs-gaap (or tenant extension) "
        "statement concepts."
      )
    blocked = _ASSERTION_BLOCKED_SOURCES.get(element.source or "")
    if blocked is not None:
      raise ValueError(f"Line-assertion qname {assertion.qname!r}: {blocked}.")
    if element.is_abstract:
      raise ValueError(
        f"Line-assertion qname {assertion.qname!r} is abstract — assert a "
        "concrete statement leaf."
      )
    if element.id in calc_parent_ids:
      raise ValueError(
        f"Line-assertion qname {assertion.qname!r} is a calc-DAG subtotal — "
        "assertions are leaves-only so the manual value still articulates "
        "(subtotals derive from their children)."
      )

    overrides = assertion.values_by_period or {}
    outside = sorted(set(overrides) - month_set)
    if outside:
      raise ValueError(
        f"Line assertion {assertion.qname!r} has values_by_period entries "
        f"outside the horizon ({base_period} + {horizon_months} months): "
        f"{outside}"
      )

    values: dict[str, float] = {}
    for month in months:
      if month in overrides:
        values[month] = float(overrides[month])
      elif assertion.value is not None:
        values[month] = float(assertion.value)
    if not values:
      raise ValueError(
        f"Line assertion {assertion.qname!r} asserts no months within the horizon."
      )

    expanded.append(
      LineAssertionLite(
        qname=assertion.qname,
        element_id=element.id,
        item_type=element.item_type,
        period_type=element.period_type or "duration",
        values_by_period=values,
      )
    )
  return expanded


def _expand_line_growth(
  session: Session,
  entries: list[LineGrowthRequest],
  base_period: str,
  horizon_months: int,
) -> list[LineGrowthLite]:
  """Resolve + expand wire-level line-growth entries to per-month rate maps.

  Line-assertion validation plus duration lines only: a balance-sheet line
  rolls from the IS, so growing it would fight the roll. Cross-list
  conflicts are checked separately by :func:`_check_line_growth_conflicts`.
  """
  if not entries:
    return []

  months = [add_months(base_period, i) for i in range(1, horizon_months + 1)]
  month_set = set(months)
  calc_parent_ids = set(load_rs_gaap_calculations(session).keys())

  expanded: list[LineGrowthLite] = []
  seen: set[str] = set()
  for entry in entries:
    if entry.qname in seen:
      raise ValueError(
        f"Duplicate line-growth qname {entry.qname!r} in the growth set."
      )
    seen.add(entry.qname)

    element = session.execute(
      select(Element).where(Element.qname == entry.qname).limit(1)
    ).scalar_one_or_none()
    if element is None:
      raise ValueError(
        f"Line-growth qname {entry.qname!r} did not resolve to an Element "
        "— growth entries name rs-gaap (or tenant extension) statement "
        "concepts."
      )
    blocked = _ASSERTION_BLOCKED_SOURCES.get(element.source or "")
    if blocked is not None:
      raise ValueError(f"Line-growth qname {entry.qname!r}: {blocked}.")
    if element.is_abstract:
      raise ValueError(
        f"Line-growth qname {entry.qname!r} is abstract — grow a concrete "
        "statement leaf."
      )
    if element.id in calc_parent_ids:
      raise ValueError(
        f"Line-growth qname {entry.qname!r} is a calc-DAG subtotal — "
        "growth is leaves-only so the grown line still articulates "
        "(subtotals derive from their children)."
      )
    if element.period_type == "instant":
      raise ValueError(
        f"Line-growth qname {entry.qname!r} is a balance-sheet (instant) "
        "line — the BS rolls from the IS and the working-capital levers; "
        "grow the driving income-statement line instead."
      )

    overrides = entry.values_by_period or {}
    outside = sorted(set(overrides) - month_set)
    if outside:
      raise ValueError(
        f"Line growth {entry.qname!r} has values_by_period entries "
        f"outside the horizon ({base_period} + {horizon_months} months): "
        f"{outside}"
      )

    values: dict[str, float] = {}
    for month in months:
      if month in overrides:
        values[month] = float(overrides[month])
      elif entry.value is not None:
        values[month] = float(entry.value)
    if not values:
      raise ValueError(
        f"Line growth {entry.qname!r} asserts no months within the horizon."
      )

    expanded.append(
      LineGrowthLite(
        qname=entry.qname,
        element_id=element.id,
        values_by_period=values,
      )
    )
  return expanded


def _check_line_growth_conflicts(
  session: Session,
  levers: list[LeverAssertionLite],
  line_assertions: list[LineAssertionLite],
  line_growth: list[LineGrowthLite],
) -> None:
  """Reject a grown line that is also asserted or driven by an active catalog
  rule. Must run on the final lists: an update replacing ``levers`` alone can
  activate a rule over a stored growth entry."""
  if not line_growth:
    return
  growth_qnames = {g.qname for g in line_growth}
  overlap = growth_qnames & {a.qname for a in line_assertions}
  if overlap:
    raise ValueError(
      f"Line(s) named by both line_growth and line_assertions: "
      f"{sorted(overlap)} — an assertion pins the value, growth derives "
      "it; pick one per line."
    )

  from robosystems.operations.information_block.forecast_history import (
    DRIVER_PREFIX,
    driver_rules,
  )

  lever_qnames = {lv.qname for lv in levers}
  for rule in driver_rules(session):
    variables = rule.rule_variables or []
    rule_levers = {
      v["variable_qname"]
      for v in variables
      if isinstance(v, dict)
      and isinstance(v.get("variable_qname"), str)
      and v["variable_qname"].startswith(DRIVER_PREFIX)
    }
    if not rule_levers or not rule_levers <= lever_qnames:
      continue  # rule inactive in this scenario
    target = (
      session.get(Element, rule.target_element_id) if rule.target_element_id else None
    )
    if target is not None and target.qname in growth_qnames:
      raise ValueError(
        f"Line growth {target.qname!r} is already driven by "
        f"{', '.join(sorted(rule_levers))} in this scenario — set that "
        "lever instead of a growth entry."
      )


def _load_lever_fact_set(session: Session, structure_id: str) -> FactSet | None:
  """The scenario's lever FactSet — ``'custom'`` + self-referential scenario."""
  return session.execute(
    select(FactSet)
    .where(
      FactSet.structure_id == structure_id,
      FactSet.factset_type == "custom",
      FactSet.scenario_id == structure_id,
    )
    .order_by(FactSet.created_at.desc())
    .limit(1)
  ).scalar_one_or_none()


def _ensure_scenario_dimension(session: Session, scenario_id: str, name: str) -> str:
  """Get-or-create the ``scenario`` Dimension for a forecast Structure, keyed
  by structure id (stable across renames)."""
  existing = session.execute(
    select(Dimension.id).where(
      Dimension.dimension_type == "scenario",
      Dimension.value == scenario_id,
    )
  ).scalar_one_or_none()
  if existing is not None:
    return existing
  dimension = Dimension(
    dimension_type="scenario",
    name=name,
    value=scenario_id,
  )
  try:
    # Savepoint: the get-or-create is racy across two concurrent first
    # writers of the same scenario; the loser reads the row that won.
    with session.begin_nested():
      session.add(dimension)
      session.flush()
  except IntegrityError as exc:
    if not violates(exc, "uq_dimension_type_value"):
      raise
    winner = session.execute(
      select(Dimension.id).where(
        Dimension.dimension_type == "scenario",
        Dimension.value == scenario_id,
      )
    ).scalar_one_or_none()
    if winner is None:
      raise
    return winner
  return dimension.id


def _write_lever_fact_set(
  session: Session,
  structure: Structure,
  mechanics: ForecastMechanics,
  entity_id: str,
  created_by: str,
) -> FactSet:
  """Persist the lever + line assertions as authored facts in one scenario set.

  Growth rates aren't facts (see ``forecast_compute``) but their months
  still widen the set's period envelope.
  """
  asserted_months = sorted(
    {m for lv in mechanics.levers for m in lv.values_by_period}
    | {m for la in mechanics.line_assertions for m in la.values_by_period}
    | {m for lg in mechanics.line_growth for m in lg.values_by_period}
  )
  span_start = period_date_range(asserted_months[0])[0]
  span_end = period_date_range(asserted_months[-1])[1]

  fact_set = create_fact_set(
    session,
    structure_id=structure.id,
    scenario_id=structure.id,
    period_start=span_start,
    period_end=span_end,
    factset_type="custom",
    entity_id=entity_id,
    provenance=AssertedProvenance(
      source_system="forecast-levers", asserted_by=created_by
    ),
    created_by=created_by,
  )
  session.flush()

  authored_element_ids = [lv.element_id for lv in mechanics.levers] + [
    la.element_id for la in mechanics.line_assertions
  ]
  elements_by_id = {
    e.id: e
    for e in session.execute(
      select(Element).where(Element.id.in_(authored_element_ids))
    )
    .scalars()
    .all()
  }

  new_facts: list[Fact] = []

  def _add_fact(element_id: str, month: str, value: float, period_type: str) -> None:
    element = elements_by_id.get(element_id)
    unit = default_unit(element) if element is not None else PURE
    month_start, month_end = period_date_range(month)
    new_facts.append(
      Fact(
        id=generate_prefixed_ulid("fact"),
        element_id=element_id,
        value=value,
        fact_type="Numeric",
        period_start=None if period_type == "instant" else month_start,
        period_end=month_end,
        period_type=period_type,
        unit=unit,
        entity_id=entity_id,
        structure_id=structure.id,
        fact_set_id=fact_set.id,
      )
    )

  for lever in mechanics.levers:
    for month, value in sorted(lever.values_by_period.items()):
      _add_fact(lever.element_id, month, value, "duration")
  for assertion in mechanics.line_assertions:
    for month, value in sorted(assertion.values_by_period.items()):
      _add_fact(assertion.element_id, month, value, assertion.period_type)
  session.add_all(new_facts)
  session.flush()
  if new_facts:
    scenario_dimension_id = _ensure_scenario_dimension(
      session, structure.id, structure.name or structure.id
    )
    session.execute(
      fact_dimensions.insert(),
      [
        {"fact_id": fact.id, "dimension_id": scenario_dimension_id}
        for fact in new_facts
      ],
    )
  return fact_set


def create(
  session: Session,
  payload: CreateForecastRequest,
  created_by: str,
) -> str:
  """Create a forecast block and its lever FactSet; returns the structure_id."""
  entity_id = resolve_entity_id(session, payload.entity_id)
  base_period = _resolve_base_period(session, entity_id, payload.base_period)
  levers = _expand_levers(session, payload.levers, base_period, payload.horizon_months)
  line_assertions = _expand_line_assertions(
    session, payload.line_assertions, base_period, payload.horizon_months
  )
  line_growth = _expand_line_growth(
    session, payload.line_growth, base_period, payload.horizon_months
  )
  _check_line_growth_conflicts(session, levers, line_assertions, line_growth)

  mechanics = ForecastMechanics(
    scenario_kind=payload.scenario_kind,
    horizon_months=payload.horizon_months,
    base_period=base_period,
    base_anchor=payload.base_anchor,
    levers=levers,
    line_assertions=line_assertions,
    line_growth=line_growth,
  )

  # The scenario is owned by the levers' (rs-driver) taxonomy.
  lever_element = session.get(Element, levers[0].element_id)
  assert lever_element is not None  # resolved in _expand_levers
  structure = Structure(
    name=payload.name,
    block_type=FORECAST_BLOCK_TYPE,
    taxonomy_id=lever_element.taxonomy_id,
    concept_arrangement="set",
    member_arrangement=None,
    artifact_mechanics=mechanics.model_dump(mode="json"),
    metadata_={},
    created_by=created_by,
  )
  session.add(structure)
  session.flush()

  _write_lever_fact_set(session, structure, mechanics, entity_id, created_by)
  structure_id = structure.id
  session.commit()
  return structure_id


def _load_forecast_or_404(session: Session, structure_id: str) -> Structure:
  # Locked: `update` read-modify-writes `artifact_mechanics`. Contention
  # raises `RowLockedError` (409).
  from robosystems.operations.locking import lock_by_id

  structure = lock_by_id(
    session,
    Structure,
    structure_id,
    f"Forecast {structure_id} is being written by another process. Retry in a moment.",
  )
  if structure is None or structure.block_type != FORECAST_BLOCK_TYPE:
    raise ValueError(
      f"Forecast structure_id={structure_id!r} not found (or wrong block_type)."
    )
  return structure


def update(
  session: Session,
  payload: UpdateForecastRequest,
  updated_by: str,
) -> str:
  """Update a forecast block in place.

  Changing ``horizon_months`` or ``base_period`` requires re-supplying the
  authored lists: the stored expansion has lost the uniform-vs-override
  distinction. Computed months go stale until the next ``compute-forecast``.
  """
  structure = _load_forecast_or_404(session, payload.structure_id)
  current = ForecastMechanics.model_validate(structure.artifact_mechanics or {})

  if payload.name is not None:
    structure.name = payload.name

  scenario_kind = payload.scenario_kind or current.scenario_kind
  horizon_months = payload.horizon_months or current.horizon_months
  base_period = payload.base_period or current.base_period

  window_changed = (
    horizon_months != current.horizon_months or base_period != current.base_period
  )
  if window_changed and payload.levers is None:
    raise ValueError(
      "Changing horizon_months or base_period requires re-supplying `levers` "
      "— the horizon window shifted, so every lever's per-month assertions "
      "must be restated."
    )
  if window_changed and payload.line_assertions is None and current.line_assertions:
    raise ValueError(
      "Changing horizon_months or base_period requires re-supplying "
      "`line_assertions` (or an empty list to clear them) — the horizon "
      "window shifted, so every asserted month must be restated."
    )
  if window_changed and payload.line_growth is None and current.line_growth:
    raise ValueError(
      "Changing horizon_months or base_period requires re-supplying "
      "`line_growth` (or an empty list to clear it) — the horizon window "
      "shifted, so every growth month must be restated."
    )

  levers = current.levers
  if payload.levers is not None:
    levers = _expand_levers(session, payload.levers, base_period, horizon_months)
  line_assertions = current.line_assertions
  if payload.line_assertions is not None:
    line_assertions = _expand_line_assertions(
      session, payload.line_assertions, base_period, horizon_months
    )
  line_growth = current.line_growth
  if payload.line_growth is not None:
    line_growth = _expand_line_growth(
      session, payload.line_growth, base_period, horizon_months
    )
  _check_line_growth_conflicts(session, levers, line_assertions, line_growth)

  next_mechanics = ForecastMechanics(
    scenario_kind=scenario_kind,
    horizon_months=horizon_months,
    base_period=base_period,
    base_anchor=payload.base_anchor or current.base_anchor,
    levers=levers,
    line_assertions=line_assertions,
    line_growth=line_growth,
  )
  structure.artifact_mechanics = next_mechanics.model_dump(mode="json")

  if (
    payload.levers is not None
    or payload.line_assertions is not None
    or payload.line_growth is not None
  ):
    existing = _load_lever_fact_set(session, structure.id)
    entity_id = existing.entity_id if existing is not None else None
    if existing is not None:
      session.delete(existing)  # facts cascade via the DB FK
      session.flush()
    _write_lever_fact_set(
      session,
      structure,
      next_mechanics,
      resolve_entity_id(session, entity_id),
      updated_by,
    )

  session.flush()
  structure_id = structure.id
  session.commit()
  return structure_id


def delete(
  session: Session,
  payload: DeleteForecastRequest,
  deleted_by: str,
) -> str:
  """Hard-delete a forecast block and every FactSet keyed to its scenario
  (computed months attach to other structures, so the structure delete
  alone wouldn't reach them)."""
  structure = _load_forecast_or_404(session, payload.structure_id)
  structure_id = structure.id

  scenario_sets = (
    session.execute(select(FactSet).where(FactSet.scenario_id == structure_id))
    .scalars()
    .all()
  )
  # VerificationResult.fact_set_id has no FK; sweep explicitly.
  set_ids = [fs.id for fs in scenario_sets]
  if set_ids:
    from robosystems.models.extensions import VerificationResult

    for stale in (
      session.execute(
        select(VerificationResult).where(VerificationResult.fact_set_id.in_(set_ids))
      )
      .scalars()
      .all()
    ):
      session.delete(stale)
  for fact_set in scenario_sets:
    session.delete(fact_set)
  session.flush()

  session.delete(structure)
  session.commit()
  return structure_id


def build_envelope(
  session: Session,
  structure_id: str,
  fact_set_id: str | None = None,
  scenario_id: str | None = None,
  series: bool = False,
  series_history: int | None = None,
  series_forecast: int | None = None,
  entity_id: str | None = None,
) -> InformationBlockEnvelope | None:
  """Reload a forecast Structure and pack its envelope as the assumptions grid.

  ``scenario_id`` is ignored (the block is the scenario). Rows are levers,
  then line assertions, then line-growth rates; columns span the closed
  months plus the horizon. Behind the seam each row shows the realized value
  (:mod:`.forecast_history`), and a horizon month that has since closed
  shows its actual, not the stale assertion. ``series_history`` /
  ``series_forecast`` window the axis as for statement series.
  """
  atoms = load_base_envelope_atoms(
    session,
    structure_id,
    expected_block_type=FORECAST_BLOCK_TYPE,
    fact_set_id=fact_set_id,
  )
  if atoms is None:
    return None
  structure = atoms.structure

  mechanics = ForecastMechanics.model_validate(structure.artifact_mechanics or {})

  computed_months = (
    session.execute(
      select(FactSet.period_end)
      .where(
        FactSet.scenario_id == structure_id,
        FactSet.factset_type == "report",
      )
      .distinct()
    )
    .scalars()
    .all()
  )
  mechanics = mechanics.model_copy(update={"computed_months": len(computed_months)})

  # The container is arc-less, so authored elements load off the mechanics.
  authored_element_ids = (
    [lv.element_id for lv in mechanics.levers]
    + [la.element_id for la in mechanics.line_assertions]
    + [lg.element_id for lg in mechanics.line_growth]
  )
  authored_elements = list(
    session.execute(select(Element).where(Element.id.in_(authored_element_ids)))
    .scalars()
    .all()
  )
  elements_by_id = {e.id: e for e in authored_elements}

  horizon_months = [
    add_months(mechanics.base_period, i) for i in range(1, mechanics.horizon_months + 1)
  ]
  # A scenario is its entity's own: its history is that entity's books,
  # whichever entity the caller is looking at.
  lever_set = _load_lever_fact_set(session, structure_id)
  owner_entity_id = lever_set.entity_id if lever_set is not None else entity_id
  history = (
    back_solve_lever_history(session, mechanics, owner_entity_id)
    if owner_entity_id
    else LeverHistory()
  )
  actual_months = set(history.months)
  months = sorted(actual_months | set(horizon_months))
  forecast_months = {month for month in horizon_months if month not in actual_months}
  # Must match the statement series' window: the Plan grid unions the axes,
  # and an unwindowed axis would resurface trimmed months as phantom columns.
  months = window_month_axis(months, forecast_months, series_history, series_forecast)

  def lever_value(lever: LeverAssertionLite, month: str) -> float | None:
    if month in forecast_months:
      return lever.values_by_period.get(month)
    return history.lever_values.get(lever.qname, {}).get(month)

  def line_value(assertion: LineAssertionLite, month: str) -> float | None:
    if month in forecast_months:
      return assertion.values_by_period.get(month)
    return history.line_values.get(assertion.element_id, {}).get(month)

  def growth_value(entry: LineGrowthLite, month: str) -> float | None:
    """Asserted rate ahead of the seam; realized ``v[t]/v[t-1] - 1`` behind
    it, blank when either actual is missing or the prior is zero."""
    if month in forecast_months:
      return entry.values_by_period.get(month)
    values = history.line_values.get(entry.element_id, {})
    current_v = values.get(month)
    prior_v = values.get(add_months(month, -1))
    if current_v is None or prior_v is None or prior_v == 0:
      return None
    return current_v / prior_v - 1.0

  rows = [
    RenderingRowLite(
      element_id=lever.element_id,
      element_qname=lever.qname,
      element_name=(
        elements_by_id[lever.element_id].name
        if lever.element_id in elements_by_id
        else lever.qname
      ),
      balance_type=None,
      item_type=lever.item_type,
      values=[lever_value(lever, month) for month in months],
    )
    for lever in mechanics.levers
  ]
  rows.extend(
    RenderingRowLite(
      element_id=assertion.element_id,
      element_qname=assertion.qname,
      element_name=(
        elements_by_id[assertion.element_id].name
        if assertion.element_id in elements_by_id
        else assertion.qname
      ),
      balance_type=(
        elements_by_id[assertion.element_id].balance_type
        if assertion.element_id in elements_by_id
        else None
      ),
      item_type=assertion.item_type,
      values=[line_value(assertion, month) for month in months],
    )
    for assertion in mechanics.line_assertions
  )
  rows.extend(
    RenderingRowLite(
      element_id=entry.element_id,
      element_qname=entry.qname,
      element_name=(
        elements_by_id[entry.element_id].name
        if entry.element_id in elements_by_id
        else entry.qname
      ),
      balance_type=None,
      item_type=entry.item_type,
      values=[growth_value(entry, month) for month in months],
    )
    for entry in mechanics.line_growth
  )
  rendering = RenderingLite(
    rows=rows,
    periods=[
      RenderingPeriodLite(
        start=period_date_range(month)[0],
        end=period_date_range(month)[1],
        forecast=True if month in forecast_months else None,
      )
      for month in months
    ],
    validation=None,
    unmapped_count=0,
  )

  facts: list[Fact] = []
  if lever_set is not None:
    facts = list(
      session.execute(select(Fact).where(Fact.fact_set_id == lever_set.id))
      .scalars()
      .all()
    )

  return InformationBlockEnvelope(
    id=structure.id,
    block_type=FORECAST_BLOCK_TYPE,
    name=structure.name,
    display_name=FORECAST_DISPLAY_NAME,
    category=FORECAST_CATEGORY,
    taxonomy_id=structure.taxonomy_id,
    taxonomy_name=atoms.taxonomy_name,
    information_model=InformationModelResponse(
      concept_arrangement=structure.concept_arrangement or "set",
      member_arrangement=structure.member_arrangement,
    ),
    artifact=ArtifactResponse(
      topic=structure.description,
      renderer_note=structure.renderer_note,
      template=None,
      mechanics=mechanics,
    ),
    elements=elements_to_lites(session, authored_elements),
    connections=[],
    facts=[fact_to_lite(f, elements_by_id) for f in facts],
    rules=atoms.rules,
    fact_set=fact_set_to_lite(lever_set) if lever_set is not None else None,
    verification_results=atoms.verification_results,
    verification_summary=atoms.verification_summary,
    view=ViewProjections(rendering=rendering, chart=None),
  )


__all__ = [
  "FORECAST_BLOCK_TYPE",
  "FORECAST_CATEGORY",
  "FORECAST_DISPLAY_NAME",
  "build_envelope",
  "create",
  "delete",
  "update",
]
