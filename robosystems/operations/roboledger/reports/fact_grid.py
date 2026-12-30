"""Report fact generation and structure rendering.

1. generate_report_facts() — mapped trial balance -> structure-agnostic
   ReportFacts (one per element x period), persisted for materialization.
2. render_structure_view() — applies a structure's hierarchy to those facts,
   computing subtotals and ordering for display.

The two entry points live here. What they call is beside them, by subject:
`facts` (the data shapes), `balances`, `retained_earnings`, `cash_flow`,
`rollforwards` and `structure`.
"""

from __future__ import annotations

import re
from datetime import date, timedelta

from sqlalchemy.orm import Session

from robosystems.operations.roboledger.commands.opening_balances import books_start
from robosystems.operations.roboledger.entity_scope import membership_window
from robosystems.operations.roboledger.line_dimensions import (
  LineSlice,
)
from robosystems.operations.roboledger.reports.balances import (
  _count_unmapped,
  _emit_net_income_facts,
  _emit_subtotal_facts,
  _period_balance_facts,
  _synthesize_ppe_net_facts,
)
from robosystems.operations.roboledger.reports.calc_dag import (
  load_rs_gaap_calculations,
)
from robosystems.operations.roboledger.reports.cash_flow import (
  CASH_ROLLFORWARD_ROOTS,
  _check_cash_flow_tie_out,
  _derive_cash_flow_facts,
  _emit_flow_facts,
  _emit_noncash_and_settlement_facts,
  _is_consolidation_entity,
  _load_opening_facts,
  _reconcile_operating_to_cash,
  state_gross_flows,
)
from robosystems.operations.roboledger.reports.facts import (
  FactGrid,
  FactRow,
  PeriodSpec,
  ReportFact,
  ReportFacts,
  _facts_to_balance_dict,
  _HierarchyNode,
)
from robosystems.operations.roboledger.reports.rollforwards import (
  _NCI_ROOT,
  _ROLLFORWARD_ROOTS_BY_BLOCK,
  ROLLFORWARD_ROOTS,
  _acquired_cash_as_a_flow,
  _emit_equity_movement_facts,
  _emit_nci_movement_facts,
  _emit_opening_cash_facts,
  _emit_opening_equity_facts,
  _leaving_member_facts,
  _with_opening_balance,
)
from robosystems.operations.roboledger.reports.structure import (
  _CF_GROSS_SECTIONS,
  _PLACED_BY_CALCULATION,
  _build_rows,
  _calculation_ancestry,
  _collect_hierarchy_element_ids,
  _load_calculations,
  _load_reporting_structure,
  _place_strays_by_calculation,
  _roll_up_facts_to_structure,
)

# ── Stage 1: Generate facts (structure-agnostic) ─────────────────────────


def _arc_type_for_taxonomy(session: Session, taxonomy_id: str) -> str:
  """CoA->target arc type to walk: always ``mapping`` (CoA -> rs-gaap leaf).

  A hook for per-taxonomy dispatch should a tenant taxonomy need
  ``equivalence``-direct rendering.
  """
  return "mapping"


def generate_report_facts(
  session: Session,
  taxonomy_id: str,
  mapping_id: str,
  periods: list[PeriodSpec],
  close_target_qname: str = "rs-gaap:RetainedEarningsAccumulatedDeficit",
  entity_id: str | None = None,
  line_slice: LineSlice | None = None,
  acquired_on: date | None = None,
  left_on: date | None = None,
) -> ReportFacts:
  """Generate structure-agnostic facts for all mapped elements across periods.

  ``entity_id`` restricts the pivot to that entity's entries; every caller
  that reports for an entity passes it. ``close_target_qname`` is the equity
  concept cumulative earnings close to — the Reporting Style's earnings home
  (``PartnersCapital`` / ``MembersEquity`` for PART/LLC) — so earnings land on
  the form's capital line and the BS foots.

  A column starting before the books' first day carries only its balances,
  as a live statement leaves it out: that holds for a column that ends
  inside the books too (a calendar year for books opening in July), whose
  flows would be the months since the opening labelled as the whole year.

  ``line_slice`` sums only one management dimension member's lines (or the
  axis's Unallocated). A slice states the income statement: the mapped
  balances, net income and the subtotals, never the cash flow or equity
  derivations, whose cash and equity lines are not tagged.

  ``acquired_on`` is the eve a group read's member opened its books on when
  it was acquired. In the column opening the day after, the cash it held
  then is the group's cash acquired, an investing inflow, and the column
  opens on none of it, so the group's cash flow opens where its previous
  month closed.

  ``left_on`` is the last day a group read's member that left is read on
  (the end of its last month). The column opening the day after is read
  for its cash alone: the column's own facts are not the group's and are
  dropped, its balances at the column's end held at none, and the cash it
  held on ``left_on`` is the group's cash divested, an investing outflow,
  so the group's cash flow opens where its previous month closed and moves
  to a close without the member.
  """
  arc_type = _arc_type_for_taxonomy(session, taxonomy_id)
  facts: list[ReportFact] = []
  # Columns reaching back before the books are computed, since later columns
  # measure change from their balances, but never plugged or reported.
  start = _books_start(session, entity_id)
  covered = [p for p in periods if start is None or p.start >= start]

  for period in periods:
    facts.extend(
      _period_balance_facts(
        session,
        mapping_id,
        period.start,
        period.end,
        arc_type=arc_type,
        close_target_qname=close_target_qname,
        entity_id=entity_id,
        line_slice=line_slice,
      )
    )

  # NetIncomeLoss as its own fact: the IS bottom line and the first child
  # of the CF Operating rollup.
  _emit_net_income_facts(session, facts, periods)

  if line_slice is not None:
    state_gross_flows(session, facts)
    _emit_subtotal_facts(session, facts, periods)
    if start is not None:
      facts = [f for f in facts if _within_the_books(f, start)]
    return ReportFacts(
      facts=facts,
      periods=periods,
      unmapped_count=_count_unmapped(session, mapping_id, arc_type=arc_type),
      taxonomy_id=taxonomy_id,
      mapping_id=mapping_id,
      warnings=[],
    )

  # PPE Net = Gross - AccumulatedDepreciation for gross + contra mappings;
  # skipped when a direct PPE Net fact exists.
  _synthesize_ppe_net_facts(session, facts, periods)

  # Investing/financing CF facts from per-line flow concepts. Must run
  # before _derive_cash_flow_facts so its "direct fact wins" guard skips
  # the ΔBS derivation for these leaves.
  flow_ids = _emit_flow_facts(session, facts, periods, mapping_id, arc_type, entity_id)

  # The equity statement's movement rows, from every equity line, cash or not.
  _emit_equity_movement_facts(
    session, facts, periods, mapping_id, arc_type, entity_id, close_target_qname
  )
  _emit_nci_movement_facts(session, facts, periods, mapping_id, arc_type, entity_id)

  # Balances the day before each period starts, where that is not the previous
  # column's end (year-over-year, YTD, rolling). The cash flow measures change
  # from a period's opening, not from whichever column precedes it. Kept out of
  # ``facts`` so they are never rendered.
  opening_facts = _load_opening_facts(session, mapping_id, periods, arc_type, entity_id)
  if acquired_on is not None:
    _acquired_cash_as_a_flow(session, facts, opening_facts, periods, acquired_on)

  # Operating CF from BS deltas (indirect method); needs every period's BS.
  derived = _derive_cash_flow_facts(session, facts, periods, opening_facts)

  # Entries with no cash line, and payments settled through payables: the
  # non-cash part comes out of operating, and a settled bill's capex or debt
  # reaches its own section. Adjusts the leaves derived above.
  settlement_flows, settlement_warnings = _emit_noncash_and_settlement_facts(
    session, facts, periods, mapping_id, arc_type, entity_id, derived
  )
  warnings = _flows_without_a_row(
    session, facts, flow_ids | settlement_flows, entity_id
  )
  warnings.extend(settlement_warnings)

  # Every flow is in place at its cash effect; a payment is now stated as
  # the payment. Before the reconcile, which reads the sections by weight.
  state_gross_flows(session, facts)

  # Book ΔCash - Investing - Financing - (NI + DDA + ΔWC) on an operating
  # leaf so the CF foots to actual cash. Must precede the subtotal roll-up.
  _reconcile_operating_to_cash(
    session,
    facts,
    covered,
    opening_facts,
    holds_no_cash=_is_consolidation_entity(session, entity_id),
  )

  if left_on is not None:
    facts = _leaving_member_facts(
      session,
      facts,
      opening_facts,
      periods,
      left_on,
      mapping_id=mapping_id,
      arc_type=arc_type,
      entity_id=entity_id,
      close_target_qname=close_target_qname,
    )

  # Calc-DAG subtotals as facts, so rules scoped to a subtotal can bind.
  # Runs after every leaf and derived fact is in place.
  _emit_subtotal_facts(session, facts, periods)

  # Warning-only: a mismatch flags incomplete investing/financing attribution.
  _check_cash_flow_tie_out(facts, covered, opening_facts)

  # Last, so no step above reads a balance dated outside every column.
  _emit_opening_equity_facts(
    session,
    facts,
    periods,
    mapping_id,
    arc_type,
    entity_id,
    close_target_qname,
    acquired_on=acquired_on,
  )
  _emit_opening_cash_facts(
    session,
    facts,
    periods,
    mapping_id,
    arc_type,
    entity_id,
    acquired_on=acquired_on,
  )

  if start is not None:
    facts = [f for f in facts if _within_the_books(f, start)]

  unmapped_count = _count_unmapped(session, mapping_id, arc_type=arc_type)

  return ReportFacts(
    facts=facts,
    periods=periods,
    unmapped_count=unmapped_count,
    taxonomy_id=taxonomy_id,
    mapping_id=mapping_id,
    warnings=warnings,
  )


def _books_start(session: Session, entity_id: str | None) -> date | None:
  """The first day the entity's books cover, when they start from an opening
  balance."""
  return books_start(session, [entity_id]) if entity_id else None


def columns_before_the_books(
  session: Session,
  statement_type: str,
  periods: list[PeriodSpec],
  entity_ids: list[str],
) -> set[int]:
  """The columns that reach back before the books begin, by index: a flow
  column starting before the first day an opening balance covers, or a
  balance sheet dated before the opening itself. Such a column has no
  activity to show for the months before the books, only a partial figure."""
  return _columns_before(statement_type, periods, books_start(session, entity_ids))


def _columns_before(
  statement_type: str, periods: list[PeriodSpec], start: date | None
) -> set[int]:
  if start is None:
    return set()
  opening = start - timedelta(days=1)
  if statement_type == "balance_sheet":
    return {i for i, p in enumerate(periods) if p.end < opening}
  return {i for i, p in enumerate(periods) if p.start < start}


def group_columns_before_the_books(
  session: Session,
  statement_type: str,
  periods: list[PeriodSpec],
  members: list,
) -> set[int]:
  """``columns_before_the_books`` for a group read: a member's books hold
  back only the part of a column it is summed for, so one that joins later,
  from an opening balance, leaves the earlier comparatives standing and its
  own months stated. ``members`` are ``GroupMember``s."""
  omitted: set[int] = set()
  for member in members:
    start = books_start(session, [member.id])
    if start is None:
      continue
    for i, period in enumerate(periods):
      if statement_type == "balance_sheet":
        struck = membership_window(member, period.end.replace(day=1), period.end)
        window = (period.start, period.end) if struck else None
      else:
        window = membership_window(member, period.start, period.end)
      if window is not None and _columns_before(
        statement_type,
        [PeriodSpec(start=window[0], end=window[1], label=period.label)],
        start,
      ):
        omitted.add(i)
  return omitted


def _within_the_books(fact: ReportFact, start: date) -> bool:
  """A flow from the books' first day on, or a balance from the opening on:
  anything earlier is a partial figure the books cannot support."""
  if fact.period_type == "instant":
    return fact.period_end >= start - timedelta(days=1)
  return fact.period_start >= start


def _flows_without_a_row(
  session: Session,
  facts: list[ReportFact],
  flow_ids: set[str],
  entity_id: str | None,
) -> list[str]:
  """Name each emitted flow the entity's cash flow statement has no row for.

  Such a fact matches no row when rendered and the operating reconciling
  adjustment absorbs its cash, so the statement foots with the flow in the
  wrong section and nothing says so.
  """
  if not flow_ids:
    return []
  from robosystems.operations.roboledger.entity_scope import resolve_entity_id
  from robosystems.operations.roboledger.reports.network_picker import (
    entity_taggable_flows,
  )

  try:
    rows = entity_taggable_flows(session, entity_id or resolve_entity_id(session))
  except LookupError:
    return []
  if not rows:
    return []
  # Signed, per column: an inflow and an outflow of one flow stay distinct,
  # and a comparative grid is not summed into one figure.
  missing: dict[str, dict[date, float]] = {}
  for f in facts:
    if f.element_id in flow_ids and f.element_qname not in rows:
      by_period = missing.setdefault(f.element_qname, {})
      by_period[f.period_end] = by_period.get(f.period_end, 0.0) + f.value
  return [
    f"{qname} ({amounts}) has no row on this company's cash flow statement, "
    "so its cash lands in the operating reconciling adjustment. Present the row "
    "in the reporting style, or tag the lines with a flow the statement shows."
    for qname, by_period in sorted(missing.items())
    for amounts in [
      ", ".join(
        f"{amount:,.2f} for the period ending {end.isoformat()}"
        for end, amount in sorted(by_period.items())
      )
    ]
  ]


# ── Stage 2: Render structure view ───────────────────────────────────────


def render_structure_view(
  session: Session,
  facts: list[ReportFact],
  block_type: str,
  periods: list[PeriodSpec],
  reporting_style_id: str,
  *,
  places_flows: bool = False,
  absent_as_none: bool = False,
  stated_only: bool = False,
) -> FactGrid:
  """Apply the Reporting Style's structure for ``block_type`` to ``facts``.

  Facts outside the hierarchy roll up via ``general-special`` arcs to their
  nearest in-structure ancestor. On a balance sheet or income statement a
  fact with none takes a row of its own under the nearest calculation
  ancestor the statement presents (``_place_strays_by_calculation``);
  elsewhere it is dropped from the view (still persisted for audit).

  ``places_flows`` extends that to the cash flow statement, for a group read
  under the parent's Style: a member's flow and the consolidation entity's
  offset of it carry the member's form, which the parent's need not present.

  ``absent_as_none`` reads a column with no fact for a row as null, not 0.0;
  ``stated_only`` renders a report as it arrived, its own facts and the
  headings over them, no total computed from its lines (``_build_rows``).
  """
  (
    structure_id,
    structure_name,
    concept_arrangement,
    hierarchy,
  ) = _load_reporting_structure(session, block_type, reporting_style_id)

  if not hierarchy:
    return FactGrid(
      structure_id=structure_id or "",
      structure_name=structure_name or "",
      block_type=block_type,
      periods=periods,
    )

  if block_type == "equity_statement":
    # The parent's capital rolls forward first and the noncontrolling interest
    # after it, whatever the roots' qnames sort to.
    hierarchy = sorted(hierarchy, key=lambda root: root.qname == _NCI_ROOT)

  in_structure = _collect_hierarchy_element_ids(hierarchy)
  strays: list[ReportFact] = []
  rolled_up = _roll_up_facts_to_structure(session, facts, in_structure, dropped=strays)

  period_balances = [_facts_to_balance_dict(rolled_up, p.start, p.end) for p in periods]

  # ``arithmetic`` Disclosures compose calcs across taxonomies: every calc
  # whose subtotal is in the element set. Others use the structure's own.
  if concept_arrangement == "arithmetic":
    calculations = _load_calculations(session, element_ids=in_structure)
  else:
    calculations = _load_calculations(session, structure_id=structure_id)

  # Facts are already natural-signed.
  rows = _build_rows(
    hierarchy,
    period_balances,
    calculations,
    pre_signed=True,
    keep=_ROLLFORWARD_ROOTS_BY_BLOCK.get(block_type, frozenset()),
    absent_as_none=absent_as_none,
    stated_only=stated_only,
  )
  if strays and (
    block_type in _PLACED_BY_CALCULATION
    or (places_flows and block_type == "cash_flow_statement")
  ):
    ancestry = _calculation_ancestry(
      session, {f.element_id for f in strays}, {row.element_id for row in rows}
    )
    if block_type == "cash_flow_statement":
      # Only a flow of the two gross sections: an income statement concept
      # the operating section sums is no row of this statement.
      sections = {
        row.element_id for row in rows if row.element_qname in _CF_GROSS_SECTIONS
      }
      strays = [
        f for f in strays if sections.intersection(ancestry.get(f.element_id, ()))
      ]
    rows = _place_strays_by_calculation(
      rows, strays, periods, ancestry, absent_as_none=absent_as_none
    )
  warnings: list[str] = []
  if block_type == "equity_statement":
    warnings = _equity_outside_every_rollforward(session, strays, rows, periods)
    rows = _with_opening_balance(
      rows, facts, periods, hierarchy, absent_as_none=absent_as_none
    )
  if block_type == "cash_flow_statement":
    _show_cash_signed(rows, hierarchy, calculations, load_rs_gaap_calculations(session))
    rows = _with_opening_balance(
      rows,
      facts,
      periods,
      hierarchy,
      roots=CASH_ROLLFORWARD_ROOTS,
      suffixes=(", beginning of period", ", end of period"),
      absent_as_none=absent_as_none,
    )

  return FactGrid(
    structure_id=structure_id,
    structure_name=structure_name,
    block_type=block_type,
    periods=periods,
    rows=rows,
    warnings=warnings,
  )


def _equity_outside_every_rollforward(
  session: Session,
  strays: list[ReportFact],
  rows: list[FactRow],
  periods: list[PeriodSpec],
) -> list[str]:
  """Equity balances the statement's closing balance leaves out: no row, and
  no roll-forward root sums them through the calc DAG. The balance sheet's
  equity holds them, so the two disagree by their amount. The case is an
  LLC or partnership Style, whose capital root is a calc leaf, holding
  another form's capital."""
  ends = {p.end for p in periods}
  balances = [
    f
    for f in strays
    if f.period_type == "instant"
    and f.classification == "equity"
    and not f.audit_only
    and f.period_end in ends
    and abs(f.value) >= 0.005
  ]
  if not balances:
    return []
  roots = {r.element_id for r in rows if r.element_qname in ROLLFORWARD_ROOTS}
  # Climb past presented rows: only a root's sum decides the closing balance.
  parents = _calculation_ancestry(session, {f.element_id for f in balances}, roots)

  def reaches_a_root(element_id: str) -> bool:
    frontier, seen = [element_id], {element_id}
    while frontier:
      for parent in parents.get(frontier.pop(), []):
        if parent in roots:
          return True
        if parent not in seen:
          seen.add(parent)
          frontier.append(parent)
    return False

  latest: dict[str, ReportFact] = {}
  for fact in balances:
    held = latest.get(fact.element_id)
    if held is None or fact.period_end > held.period_end:
      latest[fact.element_id] = fact
  return [
    f"{fact.element_name} holds {fact.value:,.2f} at {fact.period_end} that no "
    "roll-forward on this statement includes, so its ending balance is short "
    "of the balance sheet's equity by that amount."
    for element_id, fact in sorted(latest.items(), key=lambda kv: kv[1].element_name)
    if not reaches_a_root(element_id)
  ]


_PAIRED_WORDING = re.compile(
  r"\b(Increase|Gains?|Income) \((Decrease|Loss(?:es)?|Expense)\)"
)


def cash_effect_wording(label: str) -> str:
  """A label worded for its cash effect: "Gain (Loss) on Sale" reads
  "(Gain) Loss on Sale", so a gain in parentheses is a gain."""
  return _PAIRED_WORDING.sub(r"(\1) \2", label, count=1)


def _show_cash_signed(
  rows: list[FactRow],
  hierarchy: list[_HierarchyNode],
  calculations: dict[str, list[tuple[str, float]]],
  library: dict[str, list[tuple[str, float]]] | None = None,
) -> None:
  """Show a cash flow row its section subtracts (a gain, presented from its
  income statement fact; a payment) at its cash effect, as a negated label
  would, so every section reads as a plain sum, and word it to match: an
  asset's change in balance, subtracted, reads "(Increase) Decrease". The
  fact keeps its own sign.

  ``calculations`` is the arrangement the statement foots by, which holds no
  section whose summands the Style does not all present (the LLC and
  partnership statements leave out the corporate financing rows). A row
  such a section subtracts is subtracted all the same, so ``library``, the
  whole calculation DAG, is read beside it."""
  parent_of: dict[str, str] = {}

  def _walk(node: _HierarchyNode) -> None:
    for child in node.children:
      parent_of.setdefault(child.element_id, node.element_id)
      _walk(child)

  for root in hierarchy:
    _walk(root)
  subtracted = {
    child
    for arcs in (calculations, library or {})
    for parent, children in arcs.items()
    for child, weight in children
    if weight < 0 and parent_of.get(child) == parent
  }
  for row in rows:
    if row.element_id in subtracted:
      row.values = [None if v is None else 0.0 - v for v in row.values]
    if row.element_id in subtracted:
      row.element_name = cash_effect_wording(row.element_name)


def _whole_month_span(period_start: date, period_end: date) -> int | None:
  """Months spanned when the range is exactly N whole calendar months, else None."""
  from robosystems.operations.roboledger.fiscal_calendar.periods import (
    last_day_of_month,
  )

  if period_start.day != 1:
    return None
  if period_end.day != last_day_of_month(period_end.year, period_end.month):
    return None
  months = (
    (period_end.year - period_start.year) * 12
    + (period_end.month - period_start.month)
    + 1
  )
  return months if months >= 1 else None


def _compute_prior_period(
  period_start: date, period_end: date, *, fiscal_year_start_month: int = 1
) -> tuple[date, date]:
  """The comparative prior period.

  A month, a quarter of the fiscal year or twelve months -> the one before
  it, in calendar months (equal-day arithmetic would miss stored monthly
  FactSets); a span longer than a year -> the span before it, so the two
  never overlap. Any other run of whole months, a year to date or three
  months that are not a fiscal quarter -> the same months a year earlier.
  A run from the first of a month to part way through a later one, a year to
  date, -> the same dates a year earlier, unless it is longer than a year; one
  within its month, a month to date, -> the same days of the month before.
  Otherwise the equal-length window ending the day before period_start.
  ``fiscal_year_start_month`` places the quarters; 1 is the calendar's.
  """
  from robosystems.operations.roboledger.fiscal_calendar.periods import (
    add_months,
    last_day_of_month,
    parse_period,
    period_name,
  )

  prior_end = period_start - timedelta(days=1)

  months = _whole_month_span(period_start, period_end)
  if months is not None:
    fiscal_quarter = (
      months == 3 and (period_start.month - fiscal_year_start_month) % 3 == 0
    )
    step = months if months in (1, 12) or months > 12 or fiscal_quarter else 12
    start_year, start_month = parse_period(
      add_months(period_name(period_start.year, period_start.month), -step)
    )
    end_year, end_month = parse_period(
      add_months(period_name(period_end.year, period_end.month), -step)
    )
    return (
      date(start_year, start_month, 1),
      date(end_year, end_month, last_day_of_month(end_year, end_month)),
    )

  spanned = (period_end.year - period_start.year) * 12 + (
    period_end.month - period_start.month
  )
  if period_start.day == 1 and 1 <= spanned <= 11:
    # Part way through its month, so never 29 February.
    return (
      period_start.replace(year=period_start.year - 1),
      period_end.replace(year=period_end.year - 1),
    )

  if period_start.day == 1 and spanned == 0:
    # A shorter month before ends on its own last day.
    return (
      prior_end.replace(day=1),
      prior_end.replace(day=min(period_end.day, prior_end.day)),
    )

  duration = (period_end - period_start).days + 1
  return prior_end - timedelta(days=duration - 1), prior_end
