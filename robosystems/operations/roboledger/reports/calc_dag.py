"""Shared rs-gaap calculation-DAG loading + bottom-up subtotal resolution.

The fact producer (``fact_grid``) and the rollup validator
(``information_block.rules``) both resolve subtotals here, so they can never
disagree.

- children come from the ``rs-gaap-calculations`` calculation arcs, plus
  those of the tenant extension networks layered onto the library's;
- a direct fact wins over the calc sum, keyed on presence, so a legitimately
  zero fact is not overwritten;
- an absent summand contributes 0;
- targets resolve in topological order, so chained subtotals work.
"""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.orm import Session

# A tenant extension network names the library network it extends here, in
# ``structures.metadata``. Its arcs layer onto that network wherever the
# network is read; the library structure itself stays library-only.
EXTENDS_NETWORK_KEY = "extends_network_id"

CALCULATIONS_STANDARD = "rs-gaap-calculations"

PPE_NET_QNAME = "rs-gaap:PropertyPlantAndEquipmentNet"
PPE_GROSS_QNAME = "rs-gaap:PropertyPlantAndEquipmentGross"
PPE_ACCUMULATED_DEPRECIATION_QNAME = (
  "rs-gaap:AccumulatedDepreciationDepletionAndAmortizationPropertyPlantAndEquipment"
)

# child qname → the parent fact_grid synthesizes from it. No calculation arc
# joins them, so reachability walks these edges alongside the calc DAG.
SYNTHESIZED_PARENTS: dict[str, str] = {
  PPE_GROSS_QNAME: PPE_NET_QNAME,
  PPE_ACCUMULATED_DEPRECIATION_QNAME: PPE_NET_QNAME,
}


def load_rs_gaap_calculations(
  session: Session,
) -> dict[str, list[tuple[str, float]]]:
  """Load the rs-gaap-calculations DAG as ``parent_element_id → [(child_id, weight)]``.

  Global to the standard, not scoped to any presentation structure. A tenant
  extension network's calc arcs join it, after the library's, so a row it
  layers onto a statement foots that statement's subtotal everywhere the DAG
  is read.
  """
  # Two lookups, each from its own index: the library's arcs by its taxonomy,
  # and the extension networks by the key they carry. Neither reads the arcs
  # or the structures of anything else the graph holds.
  rows = session.execute(
    text(f"""
      SELECT parent, child, weight
      FROM (
        SELECT a.from_element_id AS parent, a.to_element_id AS child, a.weight,
               a.order_value, 0 AS tier
        FROM taxonomies t
        JOIN structures s ON s.taxonomy_id = t.id
        JOIN associations a ON a.structure_id = s.id
        WHERE t.standard = '{CALCULATIONS_STANDARD}'
          AND a.association_type = 'calculation'
        UNION ALL
        SELECT a.from_element_id, a.to_element_id, a.weight, a.order_value, 1
        FROM structures s
        JOIN taxonomies t ON t.id = s.taxonomy_id
        JOIN associations a ON a.structure_id = s.id
        WHERE s.metadata ->> '{EXTENDS_NETWORK_KEY}' IS NOT NULL
          AND s.is_active = true
          AND t.standard IS DISTINCT FROM '{CALCULATIONS_STANDARD}'
          AND a.association_type = 'calculation'
      ) arcs
      ORDER BY tier, order_value, parent, child
    """)
  ).fetchall()
  calculations: dict[str, list[tuple[str, float]]] = {}
  seen: set[tuple[str, str]] = set()
  for r in rows:
    # A pair arced in two calc structures would double-count the child.
    if (r.parent, r.child) in seen:
      continue
    seen.add((r.parent, r.child))
    weight = float(r.weight) if r.weight is not None else 1.0
    calculations.setdefault(r.parent, []).append((r.child, weight))
  return calculations


def merge_calculations(
  global_calcs: dict[str, list[tuple[str, float]]],
  local_calcs: dict[str, list[tuple[str, float]]],
) -> dict[str, list[tuple[str, float]]]:
  """Merged DAG for evaluating one structure: LOCAL arcs win per parent.

  A note decomposing ``rs-gaap:Revenues`` into its own members must foot
  against those, not the global children absent from its FactSet. Neither
  input is mutated.
  """
  merged = dict(global_calcs)
  merged.update(local_calcs)
  return merged


def topo_sort_calculations(
  calculations: dict[str, list[tuple[str, float]]],
) -> list[str]:
  """Return calc subtotal targets in topological dependency order."""
  targets = set(calculations.keys())
  deps: dict[str, set[str]] = {t: set() for t in targets}
  for target, sources in calculations.items():
    for src_id, _ in sources:
      if src_id in targets:
        deps[target].add(src_id)

  # Kahn's algorithm.
  ready = [t for t, d in deps.items() if not d]
  ordered: list[str] = []
  while ready:
    n = ready.pop(0)
    ordered.append(n)
    for other, other_deps in deps.items():
      if n in other_deps:
        other_deps.discard(n)
        if not other_deps and other not in ordered and other not in ready:
          ready.append(other)
  # Leftovers are a cycle (rejected upstream); degrade rather than crash.
  for t in targets:
    if t not in ordered:
      ordered.append(t)
  return ordered


def resolve_calc_dag(
  balances: dict[str, float],
  present: set[str],
  calculations: dict[str, list[tuple[str, float]]],
  order: list[str] | None = None,
) -> dict[str, float]:
  """Resolve every calc target bottom-up: direct fact wins, else Σ child·weight.

  ``present`` is the element_ids with a direct fact. Returns ``balances`` plus
  every computed subtotal. Pass ``order`` to avoid re-sorting per period.
  """
  if order is None:
    order = topo_sort_calculations(calculations)
  computed: dict[str, float] = dict(balances)
  for elem_id in order:
    direct = computed.get(elem_id, 0.0)
    summed = sum(computed.get(src, 0.0) * w for src, w in calculations.get(elem_id, ()))
    computed[elem_id] = direct if elem_id in present else summed
  return computed
