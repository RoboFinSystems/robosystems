"""A framework held in a tenant graph, read into what the core works on."""

from __future__ import annotations

from dataclasses import dataclass, field

from sqlalchemy.orm import Session

from robosystems.models.extensions.taxonomy import Taxonomy
from robosystems.operations.roboinvestor.commands.standardize import (
  FrameworkStyle,
  StandardizeError,
  _target,
  framework_style,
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
  # statement -> an element as a report states it -> the line or total of the
  # framework that takes it, where the framework says so itself. A line named
  # here is placed without a model being asked.
  anchors: dict[str, dict[str, str]] = field(default_factory=dict)
  # Set for a framework that is an rs-gaap reporting style: code places a
  # report's lines into it, and a model is asked only about what code leaves.
  style: FrameworkStyle | None = None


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
      # A cash flow statement the framework adds up inside itself is read
      # like the other two: a line's sign comes from the framework's own
      # weights, and a subtotal's parts are not counted twice. One that only
      # lists a few lines is not.
      additive=frozenset(
        {"income", "balance"} | ({"cashflow"} if computed.get("cashflow") else set())
      ),
    ),
    lines=lines,
    totals=totals,
    computed=computed,
    outflows=frozenset(outflows),
    anchors=_anchors(taxonomy, lines, totals),
    style=framework_style(taxonomy),
  )


def _anchors(
  taxonomy: Taxonomy, lines: dict[str, str], totals: dict[str, dict[str, str]]
) -> dict[str, dict[str, str]]:
  """The framework's anchors, kept in its metadata as
  ``anchors: {<line or total>: [<reported element>, …]}``: the elements a
  report may state that the framework takes on that line whoever reports them.
  An anchor for something the framework does not have on a statement is
  ignored; an element anchored to two places on one statement is refused."""
  given = (taxonomy.metadata_ or {}).get("anchors") or {}
  out: dict[str, dict[str, str]] = {}
  try:
    for target, names in given.items():
      on = {lines[target]} if target in lines else set()
      on |= {statement for statement, named in totals.items() if target in named}
      for statement in on:
        for name in names:
          held = out.setdefault(statement, {}).setdefault(str(name), str(target))
          if held != target:
            raise StandardizeError(
              f"{taxonomy.name}: `anchors` puts '{name}' on both '{held}' and "
              f"'{target}'."
            )
  except (AttributeError, TypeError) as exc:
    raise StandardizeError(
      f"{taxonomy.name}: `anchors` must be {{line: [reported element, …]}}."
    ) from exc
  return out
