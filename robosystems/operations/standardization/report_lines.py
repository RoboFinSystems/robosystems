"""A report held as an xbrlkit model, read into the lines the core works on.

Reads the face of each primary statement in presentation order, with the
consolidated value for one period and each line's parent in the report's own
calculation tree. Any report xbrlkit loads reads the same way: a filing, or a
report a fund received.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Mapping
from datetime import date
from itertools import combinations
from typing import Any

from robosystems.operations.standardization.types import ReportLine

# What a statement's title says, most specific first: comprehensive income is
# not the income statement, and "operations" alone is too broad to be one.
_COMPREHENSIVE = ("comprehensive income", "comprehensive loss")
_TITLES: tuple[tuple[str, tuple[str, ...]], ...] = (
  ("balance", ("balance sheet", "financial position", "financial condition")),
  ("cashflow", ("cash flow",)),
  (
    "income",
    # "loss" for a filer with nothing else to call it: statements of loss, of
    # net loss and comprehensive loss, of comprehensive loss alone.
    ("income", "operation", "earnings", "profit and loss", "profit or loss", "loss"),
  ),
)
_NOT_PRIMARY = ("parenthetical", "equity", "deficit", "capital", "partners")


def statement_of(definition: str | None) -> str | None:
  """Which statement a presentation network is, from its definition
  (``"0000004 - Statement - Consolidated Balance Sheets"``): ``income``,
  ``balance``, ``cashflow``, ``comprehensive``, or None for anything else."""
  text = (definition or "").lower()
  if " - statement - " not in text:
    return None
  title = text.split(" - statement - ", 1)[1]
  if any(word in title for word in _NOT_PRIMARY):
    return None
  for statement, words in _TITLES:
    if any(word in title for word in words):
      # A statement of comprehensive income alone is not the income statement;
      # one statement of income and comprehensive income is.
      if statement == "income" and any(word in title for word in _COMPREHENSIVE):
        joined = " and comprehensive" in title or " and other comprehensive" in title
        return "income" if joined else "comprehensive"
      return statement
  return None


def _is_heading(label: str) -> bool:
  low = label.lower()
  return (
    len(label) <= 60
    and "abstract" not in low
    and not any(word in low for word in ("statement", "line items", "table"))
  )


def _label(concept: Any, preferred_role: str | None) -> str:
  for want in (preferred_role, "terseLabel", "label"):
    if not want:
      continue
    suffix = want.rsplit("/", 1)[-1]
    for label in concept.labels or []:
      if label.role.endswith(suffix):
        return label.value
  return concept.pref_label or concept.name


def _precision(fact: Any) -> float:
  try:
    return float(fact.decimals)
  except TypeError, ValueError:
    return float("inf")


def _is_monetary(model: Any, qname: str) -> bool:
  """Amounts of money only: a per-share figure or a share count is on the face
  of a statement and is no line of a target."""
  concept = model.concepts.get(qname)
  return concept is not None and concept.item_type == "monetaryItemType"


def _values(
  model: Any, concepts: set[str], end: date, start: date | None
) -> dict[str, float]:
  """The consolidated value of each concept for the period: instants at
  ``end``, durations from ``start`` to ``end``. With no ``start``, the span most
  of the statement's lines are stated for, the longer where two are as common
  (a quarterly report's year to date).

  A line the face states only by member (common stock by class, a payable
  split between related and other parties) has no fact without a dimension;
  its value is the sum over the members of the one axis it is stated on.
  """
  periods = {p.id: p for p in model.periods}
  found: dict[str, dict[date | None, Any]] = defaultdict(dict)
  # concept -> span -> axis -> member -> the fact
  by_member: dict[str, dict[date | None, dict[str, dict[str, Any]]]] = {}
  for fact in model.facts:
    if fact.concept_qname not in concepts or fact.is_nil:
      continue
    if fact.numeric_value is None or not _is_monetary(model, fact.concept_qname):
      continue
    period = periods.get(fact.period_id)
    if period is None or period.end != end:
      continue
    span = None if period.period_type == "instant" else period.start
    if fact.dims:
      if len(fact.dims) == 1:
        dim = fact.dims[0]
        members = (
          by_member.setdefault(fact.concept_qname, {})
          .setdefault(span, {})
          .setdefault(dim.axis_qname, {})
        )
        held = members.get(dim.member_qname)
        if held is None or _precision(fact) > _precision(held):
          members[dim.member_qname] = fact
      continue
    held = found[fact.concept_qname].get(span)
    if held is None or _precision(fact) > _precision(held):
      found[fact.concept_qname][span] = fact
  if start is None:
    spans = Counter(s for by in found.values() for s in by if s is not None)
    if spans:
      most = max(spans.values())
      start = min(s for s, n in spans.items() if n == most)
  out: dict[str, float] = {}
  for qname, by in found.items():
    fact = by.get(start) if start in by else by.get(None)
    if fact is not None:
      out[qname] = float(fact.numeric_value)
  for qname, by_span in by_member.items():
    if qname in out:
      continue
    axes = by_span.get(start) or by_span.get(None) or {}
    if len(axes) == 1:
      (members,) = axes.values()
      out[qname] = sum(_leaves([float(f.numeric_value) for f in members.values()]))
  return out


def _leaves(values: list[float]) -> list[float]:
  """The member values with any that is the sum of others taken out: a filer
  states fee income by service line and again for the group the lines belong
  to, and adding both counts the lines twice."""
  kept = sorted(values, key=abs, reverse=True)
  if len(kept) > 14:
    return kept
  changed = True
  while changed and len(kept) > 2:
    changed = False
    for i, whole in enumerate(kept):
      rest = kept[:i] + kept[i + 1 :]
      if any(
        abs(sum(combo) - whole) <= max(1.0, abs(whole) * 1e-9)
        for size in range(2, len(rest) + 1)
        for combo in combinations(rest, size)
      ):
        kept = rest
        changed = True
        break
  return kept


def _statement_lines(
  model: Any,
  network: Any,
  statement: str,
  stated: Mapping[str, float] | None,
  period_end: date,
  period_start: date | None,
) -> list[ReportLine]:
  calc_parent: dict[str, str] = {}
  calc_weight: dict[str, float] = {}
  for other in model.networks:
    if other.kind == "calculation" and other.role_uri == network.role_uri:
      for arc in other.arcs:
        if arc.to_qname not in calc_parent:
          calc_parent[arc.to_qname] = arc.from_qname
          weight = getattr(arc, "weight", None)
          calc_weight[arc.to_qname] = 1.0 if weight is None else float(weight)
  totals = set(calc_parent.values())
  children: dict[str, list[Any]] = defaultdict(list)
  listed: set[str] = set()
  for arc in network.arcs:
    children[arc.from_qname].append(arc)
    listed.add(arc.to_qname)
  for arcs in children.values():
    arcs.sort(key=lambda a: a.order or 0.0)
  if stated is None:
    stated = _values(model, listed, period_end, period_start)
  title = (network.definition or "").split(" - ", 2)[-1]
  lines: list[ReportLine] = []
  seen: set[str] = set()

  def walk(
    qname: str, heading: str | None, role: str | None, path: frozenset[str]
  ) -> None:
    concept = model.concepts.get(qname)
    if concept is None or qname in path:
      return
    label = _label(concept, role)
    if concept.is_abstract:
      heading = label if _is_heading(label) else heading
    elif qname in stated and qname not in seen:
      seen.add(qname)
      lines.append(
        ReportLine(
          name=qname,
          label=label,
          statement=statement,
          value=stated[qname],
          statement_name=title,
          section=heading,
          calc_parent=calc_parent.get(qname),
          calc_weight=calc_weight.get(qname, 1.0),
          is_subtotal=qname in totals,
        )
      )
    for arc in children.get(qname, []):
      walk(arc.to_qname, heading, arc.preferred_label, path | {qname})

  for root in [q for q in children if q not in listed]:
    walk(root, None, None, frozenset())
  return lines


def face_lines(
  model: Any,
  period_end: date,
  period_start: date | None = None,
  values: Mapping[str, float] | None = None,
) -> list[ReportLine]:
  """Every line on the face of the income statement, the balance sheet and the
  cash flow statement with a value for the period, in presentation order.

  ``values`` replaces the report's own facts, for a caller that has already
  chosen them. Where a report has no income statement of its own, its statement
  of comprehensive income is read as one.
  """
  taken: dict[str, Any] = {}
  for network in sorted(model.networks, key=lambda n: n.definition or ""):
    if network.kind != "presentation":
      continue
    statement = statement_of(network.definition)
    if statement:
      taken.setdefault(statement, network)
  if "income" not in taken and "comprehensive" in taken:
    taken["income"] = taken["comprehensive"]
  lines: list[ReportLine] = []
  for statement in ("income", "balance", "cashflow"):
    if statement in taken:
      lines += _statement_lines(
        model, taken[statement], statement, values, period_end, period_start
      )
  return lines
