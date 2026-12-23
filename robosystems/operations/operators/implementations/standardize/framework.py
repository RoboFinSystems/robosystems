"""A framework held in a tenant graph, read into what the core works on."""

from __future__ import annotations

from dataclasses import dataclass, field

from sqlalchemy.orm import Session

from robosystems.models.extensions.taxonomy import Taxonomy
from robosystems.operations.roboinvestor.commands.standardize import (
  StandardizeError,
  _target,
)
from robosystems.operations.standardization import Target, TargetLine

_STATEMENT = {
  "income_statement": "income",
  "balance_sheet": "balance",
  "cash_flow_statement": "cashflow",
}


@dataclass(frozen=True)
class Framework:
  taxonomy_id: str
  target: Target
  # Every line with its statement, in the framework's order.
  lines: dict[str, str] = field(default_factory=dict)
  # statement -> total -> its label
  totals: dict[str, dict[str, str]] = field(default_factory=dict)
  # statement -> total -> (term, weight), for the totals computed inside it
  computed: dict[str, dict[str, list[tuple[str, float]]]] = field(default_factory=dict)
  # Cash flow lines that state cash going out as a positive amount: the ones
  # the framework declares with a credit balance.
  outflows: frozenset[str] = frozenset()


def load_framework(session: Session, taxonomy_id: str) -> Framework:
  """Raises ``StandardizeError`` when the framework is not in the graph or has
  no statement to map into."""
  taxonomy = session.get(Taxonomy, taxonomy_id)
  if taxonomy is None:
    raise StandardizeError(f"Taxonomy '{taxonomy_id}' is not in this graph.")
  held = _target(session, taxonomy)
  lines: dict[str, str] = {}
  rows: list[TargetLine] = []
  totals: dict[str, dict[str, str]] = {}
  computed: dict[str, dict[str, list[tuple[str, float]]]] = {}
  outflows: set[str] = set()
  for structure, listed in held.statements:
    statement = _STATEMENT.get(structure.block_type)
    if statement is None:
      continue
    computed[statement] = dict(held.calc.get(str(structure.id), {}))
    for qname in listed:
      element = held.elements[qname]
      if qname in held.totals:
        totals.setdefault(statement, {})[qname] = element.name
      elif qname in held.lines and qname not in lines:
        lines[qname] = statement
        if statement == "cashflow" and element.balance_type == "credit":
          outflows.add(qname)
        rows.append(
          TargetLine(qname, element.name, statement, element.description or "")
        )
  if not rows:
    raise StandardizeError(f"{taxonomy.name} has no statement lines to map into.")
  return Framework(
    taxonomy_id=str(taxonomy.id),
    target=Target(
      name=taxonomy.name,
      version=str(taxonomy.version or ""),
      lines=tuple(rows),
      totals={s: tuple(named.values()) for s, named in totals.items()},
    ),
    lines=lines,
    totals=totals,
    computed=computed,
    outflows=frozenset(outflows),
  )
