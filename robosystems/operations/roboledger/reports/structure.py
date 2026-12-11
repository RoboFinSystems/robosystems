"""A reporting structure applied to facts: its hierarchy and calculations,
the rollup of facts onto it, and the rows it renders."""

from __future__ import annotations

from typing import Any

from sqlalchemy import text
from sqlalchemy.orm import Session

from robosystems.operations.roboledger.reports.calc_dag import (
  EXTENDS_NETWORK_KEY,
  topo_sort_calculations,
)
from robosystems.operations.roboledger.reports.facts import (
  FactRow,
  PeriodSpec,
  ReportFact,
  _Balance,
  _HierarchyNode,
  _natural_sign,
  _unsigned_zero,
  is_money_element,
  without_float_noise,
)

# ── Ancestor rollup ────────────────────────────────────────────────────────


def _collect_hierarchy_element_ids(hierarchy: list[_HierarchyNode]) -> set[str]:
  ids: set[str] = set()

  def _walk(node: _HierarchyNode) -> None:
    ids.add(node.element_id)
    for child in node.children:
      _walk(child)

  for root in hierarchy:
    _walk(root)
  return ids


# The statements whose stray facts take a row by calculation. The cash flow
# statement keeps its own contract: a flow its network has no row for is named
# in ``ReportFacts.warnings`` rather than placed.
_PLACED_BY_CALCULATION: frozenset[str] = frozenset(
  {"balance_sheet", "income_statement"}
)
# The cash flow sections stated gross, one row per flow.
_CF_GROSS_SECTIONS: frozenset[str] = frozenset(
  {
    "rs-gaap:NetCashProvidedByUsedInInvestingActivities",
    "rs-gaap:NetCashProvidedByUsedInFinancingActivities",
  }
)


def _calculation_ancestry(
  session: Session, element_ids: set[str], presented: set[str], max_depth: int = 4
) -> dict[str, list[str]]:
  """``{summand element_id: [subtotal element_ids]}`` from every calculation
  arc that sums one of ``element_ids``, climbing breadth-first through
  unpresented subtotals until each path reaches a presented element or runs
  out. Library arcs live in their own structures (``rs-gaap-calculations``),
  not in the Style's presentation structure, so the walk is unscoped."""
  parents: dict[str, list[str]] = {}
  frontier = set(element_ids)
  seen = set(frontier)
  for _ in range(max_depth):
    if not frontier:
      break
    rows = session.execute(
      text(
        """
        SELECT DISTINCT from_element_id AS target, to_element_id AS source
        FROM associations
        WHERE association_type = 'calculation'
          AND to_element_id = ANY(:sources)
        """
      ),
      {"sources": sorted(frontier)},
    ).fetchall()
    next_frontier: set[str] = set()
    for row in rows:
      target = str(row.target)
      parents.setdefault(str(row.source), []).append(target)
      if target not in presented and target not in seen:
        next_frontier.add(target)
    seen |= next_frontier
    frontier = next_frontier
  return parents


def _place_strays_by_calculation(
  rows: list[FactRow],
  strays: list[ReportFact],
  periods: list[PeriodSpec],
  parents: dict[str, list[str]],
  *,
  absent_as_none: bool = False,
) -> list[FactRow]:
  """Give a fact the Style presents no row for a row of its own, as the last
  child of the nearest calculation ancestor the statement does present.

  The case is a concept of another entity form on this Style: an LLC's
  members' equity on the corporate balance sheet. Its subtotal already holds
  it (the calculation DAG summed it when the subtotal fact was emitted), so
  without a row the subtotal did not foot and the amount showed nowhere. A
  stray with no presented calculation ancestor belongs to another statement
  and stays off this one; a stray whose ancestor is itself a valued stray is
  covered by that ancestor's row. ``parents`` maps a summand to the subtotals
  that sum it (``_calculation_ancestry``); the arcs' weights play no part,
  because the footing check weights a child by its balance type against its
  parent's, the same convention every presented row follows.
  """
  by_element: dict[str, list[ReportFact]] = {}
  for fact in strays:
    by_element.setdefault(fact.element_id, []).append(fact)
  valued: dict[str, tuple[ReportFact, list[float | None]]] = {}
  for element_id, facts in by_element.items():
    values: list[float | None] = []
    for p in periods:
      in_column = [
        f.value for f in facts if (f.period_start, f.period_end) == (p.start, p.end)
      ]
      values.append(
        None if absent_as_none and not in_column else _unsigned_zero(sum(in_column))
      )
    if any(v not in (None, 0, 0.0) for v in values):
      valued[element_id] = (facts[0], values)
  if not valued:
    return rows

  # The deepest presented ancestor is the most specific subtotal; among the
  # rows for one element (rare), the first in presentation order.
  presented: dict[str, tuple[int, int]] = {}
  for index, row in enumerate(rows):
    presented.setdefault(row.element_id, (row.depth, index))
  summed = {target for targets in parents.values() for target in targets}

  def _anchor(element_id: str) -> str | None:
    frontier = [element_id]
    visited = {element_id}
    while frontier:
      found: list[str] = []
      next_frontier: list[str] = []
      for current in frontier:
        for parent in parents.get(current, []):
          if parent in visited:
            continue
          visited.add(parent)
          if parent in presented:
            found.append(parent)
          elif parent in valued:
            return None
          else:
            next_frontier.append(parent)
      if found:
        return max(found, key=lambda eid: (presented[eid][0], -presented[eid][1]))
      frontier = next_frontier
    return None

  placed: dict[str, list[FactRow]] = {}
  for element_id, (first, values) in valued.items():
    anchor = _anchor(element_id)
    if anchor is None:
      continue
    placed.setdefault(anchor, []).append(
      FactRow(
        element_id=element_id,
        element_qname=first.element_qname,
        element_name=first.element_name,
        classification=first.classification,
        balance_type=first.balance_type,
        values=values,
        is_subtotal=element_id in summed,
      )
    )
  if not placed:
    return rows

  result: list[FactRow] = []
  for row in rows:
    for stray in placed.pop(row.element_id, ()):
      stray.depth = row.depth + 1
      # Just before its ancestor in the presentation order, where a merge
      # with another entity's grid keeps it.
      stray.position = row.position - 0.5
      result.append(stray)
    result.append(row)
  return result


def _resolve_renderable_ancestor(
  session: Session,
  element_id: str,
  in_structure: set[str],
  cache: dict[str, str | None],
) -> str | None:
  """Nearest ancestor of ``element_id`` in ``in_structure``, or ``None``.

  Walks ``equivalence``, ``mapping`` and ``general-special`` arcs together
  breadth-first, so the nearest ancestor wins when several paths exist.
  """
  if element_id in cache:
    return cache[element_id]
  if element_id in in_structure:
    cache[element_id] = element_id
    return element_id

  visited: set[str] = {element_id}
  frontier: list[str] = [element_id]

  while frontier:
    # Arc directions differ: ``general-special`` points parent -> child;
    # ``mapping`` / ``equivalence`` point child (CoA) -> anchor.
    parent_rows = session.execute(
      text(
        """
        SELECT DISTINCT a.from_element_id AS parent_id
        FROM associations a
        WHERE a.association_type = 'general-special'
          AND a.to_element_id = ANY(:children)
        UNION
        SELECT DISTINCT a.to_element_id AS parent_id
        FROM associations a
        WHERE a.association_type IN ('mapping', 'equivalence')
          AND a.from_element_id = ANY(:children)
        """
      ),
      {"children": frontier},
    ).fetchall()

    next_frontier: list[str] = []
    for r in parent_rows:
      pid = r.parent_id
      if pid in visited:
        continue
      visited.add(pid)
      if pid in in_structure:
        cache[element_id] = pid
        return pid
      next_frontier.append(pid)
    frontier = next_frontier

  cache[element_id] = None
  return None


def _roll_up_facts_to_structure(
  session: Session,
  facts: list[ReportFact],
  in_structure: set[str],
  *,
  dropped: list[ReportFact] | None = None,
) -> list[ReportFact]:
  """Repoint out-of-structure facts at their nearest in-structure ancestor.

  Facts with no ancestor are dropped, and so is one whose ancestor has a
  fact of its own; both are collected into ``dropped`` when given, for the
  caller to present another way. No aggregation here —
  ``_facts_to_balance_dict`` sums facts sharing an element_id.
  """
  if not facts:
    return facts

  # An in-structure element with its own fact for a period is authoritative
  # (as in ``_build_rows``); detail rolling up onto it would double-count
  # (e.g. APIC + RE onto StockholdersEquity in the equity roll-forward).
  # Keyed per period.
  direct_keys = {
    (f.element_id, f.period_start, f.period_end)
    for f in facts
    if not f.audit_only and f.element_id in in_structure
  }

  cache: dict[str, str | None] = {}
  rolled: list[ReportFact] = []
  for fact in facts:
    if fact.audit_only:
      continue
    if fact.element_id in in_structure:
      rolled.append(fact)
      continue
    ancestor = _resolve_renderable_ancestor(
      session, fact.element_id, in_structure, cache
    )
    if ancestor is None:
      if dropped is not None:
        dropped.append(fact)
      continue
    if (ancestor, fact.period_start, fact.period_end) in direct_keys:
      # The ancestor's own fact already holds this one, so it is not added
      # again; it still has no row, which is the caller's to give it.
      if dropped is not None:
        dropped.append(fact)
      continue
    rolled.append(
      ReportFact(
        element_id=ancestor,
        element_qname=fact.element_qname,
        element_name=fact.element_name,
        classification=fact.classification,
        balance_type=fact.balance_type,
        value=fact.value,
        period_start=fact.period_start,
        period_end=fact.period_end,
        period_type=fact.period_type,
        source_values=fact.source_values,
        source_shares=fact.source_shares,
        origin=fact.origin,
        derivation=fact.derivation,
      )
    )
  return rolled


def _load_reporting_structure(
  session: Session,
  report_type: str,
  reporting_style_id: str,
) -> tuple[str, str, str | None, list[_HierarchyNode]]:
  """(structure_id, structure_name, concept_arrangement, root_nodes) for a report type.

  The Network is the one the Reporting Style pins for the statement type.
  When the Style composes none, returns empty values ("nothing to render").
  """
  # Lazy: the picker's import chain pulls commands code into the reads layer.
  from robosystems.operations.roboledger.reports.network_picker import (
    NoNetworkForStatementTypeError,
    get_render_network,
    network_structure_ids,
  )

  try:
    network = get_render_network(session, reporting_style_id, report_type)
  except NoNetworkForStatementTypeError:
    return "", "", None, []

  structure_id = network.structure_id
  structure_name = network.name
  concept_arrangement = network.concept_arrangement

  assoc_result = session.execute(
    text("""
      SELECT
        ea.from_element_id AS parent_id,
        ea.to_element_id AS child_id,
        e.id AS element_id,
        e.qname,
        e.name,
        cls.identifier AS classification,
        e.balance_type,
        e.is_abstract,
        e.is_monetary,
        e.item_type,
        e.depth,
        ea.order_value
      FROM associations ea
      JOIN elements e ON e.id = ea.to_element_id
      LEFT JOIN (
        SELECT et.element_id, t.identifier
        FROM element_traits et
        JOIN traits t ON t.id = et.trait_id
        WHERE et.is_primary = TRUE
          AND t.category = 'elementsOfFinancialStatements'
      ) cls ON cls.element_id = e.id
      WHERE ea.structure_id = ANY(:structure_ids)
        AND ea.association_type = 'presentation'
        AND ea.from_element_id != :structure_id
      ORDER BY ea.order_value
    """),
    # A tenant extension's rows hang under the network's own concepts.
    {
      "structure_id": structure_id,
      "structure_ids": network_structure_ids(session, structure_id),
    },
  )

  children_map: dict[str, list[dict[str, Any]]] = {}
  all_child_ids: set[str] = set()
  element_info: dict[str, dict[str, Any]] = {}

  for row in assoc_result:
    child_data = {
      "element_id": row.element_id,
      "qname": row.qname,
      "name": row.name,
      "classification": row.classification,
      "balance_type": row.balance_type or "debit",
      "is_abstract": row.is_abstract,
      "is_monetary": is_money_element(row.item_type, row.is_monetary),
      "depth": row.depth or 0,
      "order": row.order_value,
    }
    children_map.setdefault(row.parent_id, []).append(child_data)
    all_child_ids.add(row.child_id)
    element_info[row.element_id] = child_data

  # Roots: parents that are never a child.
  root_parent_ids: set[str] = set(children_map.keys()) - all_child_ids

  if root_parent_ids:
    placeholders = ", ".join(f":p{i}" for i in range(len(root_parent_ids)))
    params = {f"p{i}": pid for i, pid in enumerate(root_parent_ids)}
    root_result = session.execute(
      text(f"""
        SELECT e.id, e.qname, e.name, cls.identifier AS classification,
               e.balance_type, e.is_abstract, e.is_monetary, e.item_type, e.depth
        FROM elements e
        LEFT JOIN (
          SELECT et.element_id, t.identifier
          FROM element_traits et
          JOIN traits t ON t.id = et.trait_id
          WHERE et.is_primary = TRUE
            AND t.category = 'elementsOfFinancialStatements'
        ) cls ON cls.element_id = e.id
        WHERE e.id IN ({placeholders})
      """),
      params,
    )
    for row in root_result:
      element_info[row.id] = {
        "element_id": row.id,
        "qname": row.qname,
        "name": row.name,
        "classification": row.classification,
        "balance_type": row.balance_type or "debit",
        "is_abstract": row.is_abstract,
        "is_monetary": is_money_element(row.item_type, row.is_monetary),
        "depth": row.depth or 0,
      }

  # The presentation hierarchy is a DAG; render each element once, under
  # the first parent that reaches it, or shared subtrees double-count.
  emitted: set[str] = set()

  def _build_tree(element_id: str, depth: int) -> _HierarchyNode | None:
    if element_id in emitted:
      return None
    emitted.add(element_id)
    info = element_info.get(element_id, {})
    node = _HierarchyNode(
      element_id=element_id,
      qname=info.get("qname", ""),
      name=info.get("name", ""),
      classification=info.get("classification", ""),
      balance_type=info.get("balance_type", "debit"),
      is_abstract=info.get("is_abstract", False),
      depth=depth,
      is_monetary=info.get("is_monetary", True),
    )
    for child_data in children_map.get(element_id, []):
      child_node = _build_tree(child_data["element_id"], depth + 1)
      if child_node is not None:
        node.children.append(child_node)
    return node

  root_order = _load_root_order(session, structure_id)
  roots: list[_HierarchyNode] = []
  for root_id in sorted(
    root_parent_ids,
    key=lambda rid: _root_sort_key(rid, root_order, element_info),
  ):
    root_node = _build_tree(root_id, 0)
    if root_node is not None:
      roots.append(root_node)

  return structure_id, structure_name, concept_arrangement, roots


def _root_sort_key(
  root_id: str,
  root_order: dict[str, float],
  element_info: dict[str, dict[str, Any]],
) -> tuple[float, int, str]:
  """Explicit root order, then debit-balance roots first (Assets before
  L+E), then qname — roots come from a set, so the tiebreak keeps it stable."""
  explicit = root_order.get(root_id, float("inf"))
  info = element_info.get(root_id, {})
  bt_priority = 0 if info.get("balance_type") == "debit" else 1
  return (explicit, bt_priority, info.get("qname") or "")


def _load_root_order(
  session: Session,
  structure_id: str,
) -> dict[str, float]:
  """Root ordering, stored as presentation arcs from the structure_id itself."""
  result = session.execute(
    text("""
      SELECT to_element_id, order_value
      FROM associations
      WHERE structure_id = :structure_id
        AND from_element_id = :structure_id
        AND association_type = 'presentation'
      ORDER BY order_value
    """),
    {"structure_id": structure_id},
  )
  return {row.to_element_id: row.order_value for row in result}


def _load_calculations(
  session: Session,
  structure_id: str | None = None,
  element_ids: set[str] | None = None,
) -> dict[str, list[tuple[str, float]]]:
  """Calculation arcs as subtotal element_id -> [(summand element_id, weight)].

  With ``structure_id``: calcs authored inside that structure. With
  ``element_ids``: calcs from any structure whose subtotal is in the set,
  composed into one DAG.
  """
  if structure_id is not None:
    result = session.execute(
      text("""
        SELECT from_element_id, to_element_id, weight
        FROM associations
        WHERE structure_id = :structure_id
          AND association_type = 'calculation'
        ORDER BY order_value
      """),
      {"structure_id": structure_id},
    )
  elif element_ids:
    placeholders = ", ".join(f":e{i}" for i in range(len(element_ids)))
    params = {f"e{i}": eid for i, eid in enumerate(element_ids)}
    result = session.execute(
      text(f"""
        SELECT a.structure_id, a.from_element_id, a.to_element_id, a.weight,
               s.metadata ->> '{EXTENDS_NETWORK_KEY}' IS NOT NULL AS is_extension
        FROM associations a
        JOIN structures s ON s.id = a.structure_id
        WHERE a.association_type = 'calculation'
          AND a.from_element_id IN ({placeholders})
          AND (s.metadata ->> '{EXTENDS_NETWORK_KEY}' IS NULL OR s.is_active)
        ORDER BY a.structure_id, a.order_value
      """),
      params,
    )
  else:
    return {}

  calculations: dict[str, list[tuple[str, float]]] = {}

  if structure_id is not None:
    for row in result:
      weight = row.weight if row.weight is not None else 1.0
      calculations.setdefault(row.from_element_id, []).append(
        (row.to_element_id, weight)
      )
    return calculations

  # Several calc structures may target the same element as alternative
  # arrangements (merging them double-counts). Keep only arrangements whose
  # summands are all in the hierarchy, then pick one per target.
  assert element_ids is not None  # narrowed by the elif above
  by_struct_target: dict[tuple[str, str], list[tuple[str, float]]] = {}
  # A tenant extension adds summands to the library's arrangement rather than
  # offering one of its own.
  extension_summands: dict[str, list[tuple[str, float]]] = {}
  for row in result:
    weight = row.weight if row.weight is not None else 1.0
    if row.is_extension:
      if row.to_element_id in element_ids:
        extension_summands.setdefault(row.from_element_id, []).append(
          (row.to_element_id, weight)
        )
      continue
    by_struct_target.setdefault((row.structure_id, row.from_element_id), []).append(
      (row.to_element_id, weight)
    )

  candidates_per_target: dict[str, list[tuple[str, list[tuple[str, float]]]]] = {}
  for (sid, target), sources in by_struct_target.items():
    if not all(src_id in element_ids for src_id, _ in sources):
      continue
    candidates_per_target.setdefault(target, []).append((sid, sources))

  for target, candidates in candidates_per_target.items():
    # Most summands wins: the smallest variant is usually an identity check
    # (Assets = LiabilitiesAndEquity), meant for validation, not computation.
    candidates.sort(key=lambda c: (-len(c[1]), c[0]))
    calculations[target] = candidates[0][1]
  for target, summands in extension_summands.items():
    chosen = calculations.setdefault(target, [])
    chosen.extend(arc for arc in summands if arc not in chosen)
  return calculations


def _balance_value(
  balances: dict[str, _Balance],
  element_id: str,
  pre_signed: bool,
  balance_type: str,
) -> float | None:
  """The element's balance, or ``None`` when absent (distinct from a present 0.0,
  which callers prefer over a derived rollup)."""
  balance = balances.get(element_id)
  if balance is None:
    return None
  if pre_signed:
    return balance.net_balance
  return _natural_sign(balance.net_balance, balance_type)


# ASC 205-20 redundant-subtotal suppression (see _build_rows); IS-only concepts.
_CONTINUING_OPS_QNAME = "rs-gaap:IncomeLossFromContinuingOperations"
_DISCONTINUED_OPS_QNAME = "rs-gaap:IncomeLossFromDiscontinuedOperationsNetOfTax"


def _build_rows(
  hierarchy: list[_HierarchyNode],
  period_balances: list[dict[str, _Balance]],
  calculations: dict[str, list[tuple[str, float]]],
  pre_signed: bool = False,
  keep: frozenset[str] = frozenset(),
  *,
  absent_as_none: bool = False,
  stated_only: bool = False,
) -> list[FactRow]:
  """Build FactRows (one value per period) in presentation order.

  Pass 1 collects leaf balances and parent rollups, then calc subtotals are
  resolved; pass 2 emits rows post-order. A root in ``keep`` stays at zero:
  a roll-forward's ending balance, whose opening is placed after.

  ``absent_as_none`` leaves a column with no fact for the row null rather
  than 0.0. ``stated_only`` is a report as it arrived: a row carries only its
  own facts, never a total computed from its lines or its calculation, and a
  row is kept when it states something or heads a line that does.
  """
  n_periods = len(period_balances)

  # Keyed on presence, not non-zero, so a legitimate 0 wins over a rollup.
  computed_per_period: list[dict[str, float]] = [{} for _ in range(n_periods)]
  present_per_period: list[set[str]] = [set() for _ in range(n_periods)]
  # Under ``stated_only``: rows heading a line that states something.
  heads: set[str] = set()

  def _collect(node: _HierarchyNode) -> tuple[list[float], list[bool]]:
    """(values, presence) per period; a direct fact, even 0, beats a child rollup."""
    if node.children:
      child_totals = [0.0] * n_periods
      child_present = [False] * n_periods
      for child in node.children:
        child_vals, child_pres = _collect(child)
        for i in range(n_periods):
          child_totals[i] += child_vals[i]
          child_present[i] = child_present[i] or child_pres[i]
      vals: list[float] = []
      present: list[bool] = []
      for i in range(n_periods):
        direct = _balance_value(
          period_balances[i], node.element_id, pre_signed, node.balance_type
        )
        if direct is not None:
          chosen, is_present = direct, True
        elif child_present[i] and not stated_only:
          chosen, is_present = child_totals[i], True
        else:
          chosen, is_present = 0.0, False
        computed_per_period[i][node.element_id] = chosen
        if is_present:
          present_per_period[i].add(node.element_id)
        vals.append(chosen)
        present.append(is_present)
      if stated_only:
        if any(child_present):
          heads.add(node.element_id)
        # A line stated anywhere below keeps the headings above it.
        present = [p or c for p, c in zip(present, child_present, strict=True)]
      return vals, present
    else:
      vals = []
      present = []
      for i in range(n_periods):
        v = _balance_value(
          period_balances[i], node.element_id, pre_signed, node.balance_type
        )
        if v is not None:
          computed_per_period[i][node.element_id] = v
          present_per_period[i].add(node.element_id)
          vals.append(v)
          present.append(True)
        else:
          computed_per_period[i][node.element_id] = 0.0
          vals.append(0.0)
          present.append(False)
      return vals, present

  for root in hierarchy:
    _collect(root)

  # Calcs chain, so resolve in dependency order. A report as it arrived
  # states its totals or leaves them out.
  for elem_id in [] if stated_only else topo_sort_calculations(calculations):
    sources = calculations[elem_id]
    for i in range(n_periods):
      # A pass-1 value is authoritative; the calc is only the fallback.
      if elem_id in present_per_period[i]:
        continue
      computed = sum(
        computed_per_period[i].get(src_id, 0.0) * weight for src_id, weight in sources
      )
      computed_per_period[i][elem_id] = computed
      if any(src_id in present_per_period[i] for src_id, _ in sources):
        present_per_period[i].add(elem_id)

  # Pass 2: post-order, so each subtotal follows its details.
  rows: list[FactRow] = []

  calc_targets = set(calculations.keys())

  def _is_money(node: _HierarchyNode) -> bool:
    """An abstract is stored with no item type and is_monetary false; the
    value it carries is its children's sum, so it is money when they are."""
    if node.is_abstract and node.children:
      return any(_is_money(child) for child in node.children)
    return node.is_monetary

  def _emit(node: _HierarchyNode) -> None:
    for child in node.children or []:
      _emit(child)
    # An abstract over several subtotals heads a calc cascade whose children
    # overlap; summing them double-counts, so it renders value-less.
    subtotal_children = sum(
      1
      for child in (node.children or [])
      if child.children or child.element_id in calc_targets
    )
    if node.is_abstract and subtotal_children > 1:
      vals: list[float | None] = [None] * n_periods
    else:
      vals = [
        None
        if absent_as_none and node.element_id not in present_per_period[i]
        else _unsigned_zero(computed_per_period[i].get(node.element_id, 0.0))
        for i in range(n_periods)
      ]
      if _is_money(node):
        vals = [None if v is None else without_float_noise(v) for v in vals]
    # Calc targets count too: their summands may be siblings, not children.
    is_subtotal = bool(node.children) or node.element_id in calc_targets
    rows.append(
      FactRow(
        element_id=node.element_id,
        element_qname=node.qname,
        element_name=node.name,
        classification=node.classification,
        balance_type=node.balance_type,
        values=vals,
        is_subtotal=is_subtotal,
        is_abstract=node.is_abstract,
        depth=node.depth,
        position=len(rows),
        summands=tuple(calculations.get(node.element_id, ())),
      )
    )

  for root in hierarchy:
    _emit(root)

  # The full presentation tree is hundreds of concepts; keep only populated rows.
  rows = [
    r
    for r in rows
    if any(v not in (None, 0, 0.0) for v in r.values)
    or (r.depth == 0 and r.element_qname in keep)
    # A stated zero is stated.
    or (stated_only and (r.element_id in heads or any(v is not None for v in r.values)))
  ]

  # ASC 205-20: without discontinued ops, the continuing-operations subtotal
  # duplicates net income.
  if not any(r.element_qname == _DISCONTINUED_OPS_QNAME for r in rows):
    rows = [r for r in rows if r.element_qname != _CONTINUING_OPS_QNAME]

  return rows
