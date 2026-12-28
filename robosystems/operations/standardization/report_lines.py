"""A report held as an xbrlkit model, read into the lines the core works on.

Reads the face of each primary statement in presentation order, with the
consolidated value for one period and each line's parent in the report's own
calculation tree. Any report xbrlkit loads reads the same way: a filing, or a
report a fund received.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Collection, Mapping, Sequence
from datetime import date
from itertools import combinations, product
from math import prod
from typing import Any

from robosystems.operations.standardization.types import (
  DERIVED,
  PerShareLine,
  ReportLine,
  allowance,
  rounding,
)

# What a statement's title says, most specific first: comprehensive income is
# not the income statement, and "operations" alone is too broad to be one.
# Filers word the comprehensive statement many ways (comprehensive earnings,
# comprehensive (loss) income, comprehensive operations), so the word alone
# marks it.
_COMPREHENSIVE = "comprehensive"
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
# A statement of loss is an income statement; one of loan losses, loss reserves
# or an allowance is a roll-forward and is not.
_NOT_PRIMARY = (
  "parenthetical",
  "equity",
  "deficit",
  "capital",
  "partners",
  "allowance",
  "reserve",
  "loan loss",
  "credit loss",
)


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
      if statement == "income" and _COMPREHENSIVE in title:
        return "income" if _joined(title, words) else "comprehensive"
      return statement
  return None


def _joined(title: str, income_words: tuple[str, ...]) -> bool:
  """One statement of income and comprehensive income, whatever joins the two
  (and, an ampersand, a comma, "and total"): an income word comes before
  "comprehensive". Retained earnings ahead of it is a statement of equity's
  wording, not an income statement's."""
  if " and comprehensive" in title or " and other comprehensive" in title:
    return True
  head = title.split(_COMPREHENSIVE, 1)[0].replace("retained earnings", "")
  return any(word in head for word in income_words)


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


def _unit(fact: Any) -> str | None:
  """The unit a fact is stated in, where the model's facts carry one."""
  return getattr(fact, "unit", None) or getattr(fact, "unit_id", None)


def _better(fact: Any, held: Any) -> bool:
  """Whether a fact is taken over the one held for the same figure: the more
  precise, and of two as precise the one whose identifier sorts first, so the
  choice does not rest on the order the facts arrive in."""
  ours, theirs = _precision(fact), _precision(held)
  if ours != theirs:
    return ours > theirs
  return str(getattr(fact, "id", "") or "") < str(getattr(held, "id", "") or "")


# concept -> the fact that states each of its figures: a plain figure by its
# value, a member's by ``axis=member``.
_Known = dict[str, dict[float | str, str]]


def _values(
  model: Any, concepts: set[str], end: date, start: date | None
) -> tuple[
  dict[str, float],
  dict[str, dict[str, dict[str, float]]],
  dict[str, dict[str, dict[str, float]]],
  dict[str, tuple[float, ...]],
  _Known,
]:
  """The consolidated value of each concept for the period; for a concept
  with none, what the report states by member (concept -> axis -> member ->
  value); the same for a concept that has a consolidated value too; for
  a concept the report states more than once for the period with different
  figures, the figures not taken; and which fact states each figure, for a
  model whose facts carry an ``id``.
  Instants at ``end``, durations from ``start`` to ``end``. With no
  ``start``, the span most of the statement's lines are stated for, the longer
  where two are as common (a quarterly report's year to date).
  """
  periods = {p.id: p for p in model.periods}
  found: dict[str, dict[date | None, Any]] = defaultdict(dict)
  figures: dict[str, dict[date | None, set[float]]] = defaultdict(
    lambda: defaultdict(set)
  )
  # concept -> span -> axis -> member -> the fact
  by_member: dict[str, dict[date | None, dict[str, dict[str, Any]]]] = {}
  plain_ids: dict[tuple[str, date | None, float], tuple[Any, str]] = {}
  mine = [
    fact
    for fact in model.facts
    if fact.concept_qname in concepts
    and not fact.is_nil
    and fact.numeric_value is not None
    and _is_monetary(model, fact.concept_qname)
    and (period := periods.get(fact.period_id)) is not None
    and period.end == end
  ]
  # A statement is in one currency. A filer that states its figures again in
  # another (a convenience translation) tags each line twice for the period:
  # the currency most of the plain figures are in is the statement's, and a
  # figure in any other is not read.
  units = Counter(unit for fact in mine if not fact.dims and (unit := _unit(fact)))
  main = min(units, key=lambda unit: (-units[unit], unit)) if units else None
  for fact in mine:
    if main is not None and _unit(fact) not in (None, main):
      continue
    period = periods[fact.period_id]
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
        if held is None or _better(fact, held):
          members[dim.member_qname] = fact
      continue
    figures[fact.concept_qname][span].add(float(fact.numeric_value))
    if getattr(fact, "id", None) is not None:
      # Of two facts that state the same figure, the more precise one.
      at = (fact.concept_qname, span, float(fact.numeric_value))
      ours = (_precision(fact), str(fact.id))
      # As ``_better`` chooses: the more precise, then the identifier that
      # sorts first, whatever order the facts arrive in.
      if (
        at not in plain_ids
        or ours[0] > plain_ids[at][0]
        or (ours[0] == plain_ids[at][0] and ours[1] < plain_ids[at][1])
      ):
        plain_ids[at] = ours
    held = found[fact.concept_qname].get(span)
    if held is None or _better(fact, held):
      found[fact.concept_qname][span] = fact
  if start is None:
    spans = Counter(s for by in found.values() for s in by if s is not None)
    if spans:
      most = max(spans.values())
      start = min(s for s, n in spans.items() if n == most)
  out: dict[str, float] = {}
  also: dict[str, tuple[float, ...]] = {}
  known: _Known = defaultdict(dict)
  for qname, by in found.items():
    span = start if start in by else None
    fact = by.get(span)
    if fact is not None:
      out[qname] = float(fact.numeric_value)
      others = sorted(figures[qname][span] - {out[qname]})
      if others:
        also[qname] = tuple(others)
  for (qname, span, value), (_, identifier) in plain_ids.items():
    if span == (start if start in found[qname] else None):
      known[qname][value] = identifier
  stated_by_member: dict[str, dict[str, dict[str, float]]] = {}
  beside: dict[str, dict[str, dict[str, float]]] = {}
  for qname, by_span in by_member.items():
    axes = by_span.get(start) or by_span.get(None) or {}
    for axis, members in axes.items():
      for member, fact in members.items():
        if getattr(fact, "id", None) is not None:
          known[qname][f"{axis}={member}"] = str(fact.id)
    if axes:
      (beside if qname in out else stated_by_member)[qname] = {
        axis: {member: float(fact.numeric_value) for member, fact in members.items()}
        for axis, members in axes.items()
      }
  return out, stated_by_member, beside, also, known


_ByMember = Mapping[str, Mapping[str, Mapping[str, float]]]


def _face_member(
  plain: Mapping[str, float], by_member: _ByMember, totals: set[str]
) -> tuple[str, str] | None:
  """The member a whole statement is stated under, where there is one: a
  successor company's column after a reorganization, the figures as reported
  beside the figures as adjusted, one consolidated entity.

  The sign is the statement's own totals: at least two of them, and at least
  half of those that have any figure, have none of their own and one under
  that member, and no other member has as many."""
  stated = {q for q in totals if q in plain or q in by_member}
  only: Counter[tuple[str, str]] = Counter()
  for qname in stated - plain.keys():
    for axis, members in by_member[qname].items():
      for member in members:
        only[(axis, member)] += 1
  if not only:
    return None
  most = max(only.values())
  if most < 2 or most * 2 < len(stated):
    return None
  best = [found for found, count in only.items() if count == most]
  # Two members that qualify alike are two sets of figures (two registrants
  # in one filing, the figures as reported and as adjusted): which one the
  # statement is, the totals decide line by line, not this.
  return best[0] if len(best) == 1 else None


def _leaves(members: Mapping[str, float]) -> dict[str, float]:
  """The members with any whose value is the sum of others taken out: a filer
  states fee income by service line and again for the group the lines belong
  to, and adding both counts the lines twice."""
  # A member with no amount adds nothing and proves nothing: left in the
  # sums below, it would make either of two equal members the sum of the
  # other and it.
  empty = {member: value for member, value in members.items() if not value}
  kept = sorted(
    ((member, value) for member, value in members.items() if value),
    key=lambda item: (-abs(item[1]), item[0]),
  )
  if len(kept) > 14:
    return dict(members)
  changed = True
  while changed and len(kept) > 2:
    changed = False
    for i, (_, whole) in enumerate(kept):
      rest = kept[:i] + kept[i + 1 :]
      if any(
        abs(sum(value for _, value in combo) - whole) <= max(1.0, abs(whole) * 1e-9)
        for size in range(2, len(rest) + 1)
        for combo in combinations(rest, size)
      ):
        kept = rest
        changed = True
        break
  return {**dict(kept), **empty}


# One way a line stated by member could come to a figure: the value, and the
# members (``axis=member``) it is summed from.
_Reading = tuple[float, tuple[str, ...]]
_MOST_READINGS = 4000


# A line the reader adds beside the statement's own: its value and the members
# it is summed from, the line it adds into and how, and the element it is
# placed by (None for members of the total's own element: its remainder).
_Added = tuple[float, tuple[str, ...], str, float, str | None]
TWICE = "stated more than once for the period"


# The most members of one axis whose every grouping is tried.
_MOST_GROUPED = 10


def _readings(
  axes: Mapping[str, Mapping[str, float]], every: bool = False
) -> list[_Reading]:
  """The figures a line stated by member could stand for, likeliest first:
  on each axis its members summed, then its largest member alone (the member
  that is the whole, or one of two that repeat each other).

  With ``every``, each other member alone and then each group of members as
  well. Members of one axis need not split a line cleanly: a filer states a
  balance for related parties and again for each named party among them, or
  tags a note's members with the element a face line carries. Only a total to
  test against can say which members are the line, so these are for a caller
  that has one."""
  sums: list[_Reading] = []
  alone: list[_Reading] = []
  others: list[_Reading] = []
  groups: list[_Reading] = []
  for axis, members in sorted(axes.items()):
    leaves = _leaves(members)
    sums.append(
      (sum(leaves.values()), tuple(f"{axis}={member}" for member in sorted(leaves)))
    )
    if len(leaves) < len(members):
      # A member taken out as the sum of others may be one more part that
      # happens to equal them: every member summed is the other reading, for
      # a total to choose between.
      sums.append(
        (
          sum(members.values()),
          tuple(f"{axis}={member}" for member in sorted(members)),
        )
      )
    if len(members) < 2:
      continue
    ranked = sorted(members.items(), key=lambda item: (-abs(item[1]), item[0]))
    alone.append((ranked[0][1], (f"{axis}={ranked[0][0]}",)))
    if not every:
      continue
    others.extend((value, (f"{axis}={member}",)) for member, value in ranked[1:])
    if len(members) <= _MOST_GROUPED:
      for size in range(2, len(members)):
        for group in combinations(ranked, size):
          if {member for member, _ in group} != set(leaves):
            groups.append(
              (
                sum(value for _, value in group),
                tuple(f"{axis}={member}" for member, _ in sorted(group)),
              )
            )
  return sums + alone + others + groups


def _derive(
  plain: Mapping[str, float],
  by_member: Mapping[str, Mapping[str, Mapping[str, float]]],
  calc_parent: Mapping[str, str],
  calc_weight: Mapping[str, float],
  beside: Mapping[str, Mapping[str, Mapping[str, float]]] | None = None,
  also: Mapping[str, Sequence[float]] | None = None,
  added: dict[str, _Added] | None = None,
) -> dict[str, _Reading]:
  """A value for each line the statement states only by member, where the
  report's own sums say which value it is.

  The test is the total the line adds into. What that total has left after
  its plainly stated parts is what its member-stated parts must come to, so
  each takes the reading (or none) that closes the gap. A line whose members
  sit in a note and repeat another line closes nothing, and gets no value; a
  line whose members are the missing part of the total gets their sum.

  A line with no total to test against (it adds into nothing, or into a line
  with no plain figure) keeps the simple reading: its members summed, where it
  is stated on one axis alone.

  ``beside`` is what the report states by member for lines that have a plain
  figure too. Where a total's parts do not come to it, and one part's members
  do make it whole, the plain figure is a copy of the line stated elsewhere
  at less precision (a note's rounded figure), and the line takes its members.
  Only where exactly one part can do that.

  Three more things can make such a total whole, each tried the same way and
  taken only where it is the one thing that does. ``also`` is the other
  figures the report states for a line it states more than once for the
  period: the line takes the one its total needs. A part's members can be a
  second line on the same element (payables, and payables to an affiliate
  under a member): that line is written to ``added``. And the total's own
  element stated by member can be a part of it (revenue of one business
  beside the other's lines), written to ``added`` too.
  """
  unit = rounding(list(plain.values()))
  parts: dict[str, list[str]] = defaultdict(list)
  for child, parent in calc_parent.items():
    parts[parent].append(child)
  waiting: dict[str | None, list[str]] = defaultdict(list)
  for qname in by_member:
    waiting[calc_parent.get(qname)].append(qname)
  out: dict[str, _Reading] = {}

  def simple(qname: str) -> None:
    if len(by_member[qname]) == 1:
      out[qname] = _readings(by_member[qname])[0]

  for parent, lines in waiting.items():
    if parent is None or parent not in plain:
      for qname in lines:
        simple(qname)
      continue
    gap = plain[parent] - sum(
      calc_weight.get(part, 1.0) * plain[part]
      for part in parts[parent]
      if part in plain
    )
    allowed = allowance(unit, len(parts[parent]))
    options: list[list[_Reading | None]] = []
    for every in (True, False):
      options = [[*_readings(by_member[qname], every), None] for qname in sorted(lines)]
      if prod(len(choices) for choices in options) <= _MOST_READINGS:
        break
    else:
      options = [[choices[0], None] for choices in options]
    best: tuple[int, tuple[_Reading | None, ...]] | None = None
    for picked in product(*options):
      total = sum(
        calc_weight.get(qname, 1.0) * reading[0]
        for qname, reading in zip(sorted(lines), picked, strict=True)
        if reading is not None
      )
      left = abs(gap - total)
      unread = sum(1 for reading in picked if reading is None)
      # Of the readings that close the total, the one that reads more lines,
      # and of those the likeliest (the first tried).
      if left <= allowed and (best is None or unread < best[0]):
        best = (unread, picked)
    if best is None:
      # No reading closes the total, so the total says nothing about these.
      for qname in lines:
        simple(qname)
      continue
    for qname, reading in zip(sorted(lines), best[1], strict=True):
      if reading is not None:
        out[qname] = reading

  values = {**plain, **{qname: value for qname, (value, _) in out.items()}}
  for parent, below in parts.items():
    if parent not in plain:
      continue
    allowed = allowance(unit, len(below))
    left = plain[parent] - sum(
      calc_weight.get(q, 1.0) * values[q] for q in below if q in values
    )
    if abs(left) <= allowed:
      continue
    # With a part of the total not stated at all, what is left may be that
    # part: only a line's members as a whole are then taken for it, not any
    # one of them or any group that happens to come to the figure.
    every = all(q in values for q in below)
    stated_beside, twice = beside or {}, also or {}
    # What would make the total whole: a line restated, or a line added.
    restated: dict[str, _Reading] = {}
    more: dict[str, _Added] = {}
    for qname in below:
      if qname not in plain:
        continue
      weight = calc_weight.get(qname, 1.0)
      fits = [
        other
        for other in twice.get(qname, ())
        if abs(left - weight * (other - plain[qname])) <= allowed
      ]
      # Two other figures that would each do: nothing says which.
      if len(fits) == 1:
        restated[qname] = (fits[0], (f"{qname} ({TWICE})",))
      if qname not in stated_beside:
        continue
      readings = _readings(stated_beside[qname], every)[: None if every else 1]
      for reading in readings:
        if abs(left - weight * (reading[0] - plain[qname])) <= allowed:
          restated.setdefault(qname, reading)
          break
      for value, members in readings:
        # The same line stated again is not a second one, and a line that
        # its members restate needs no line beside it for the same amount.
        if qname in restated or abs(value - plain[qname]) <= allowed:
          break
        if abs(left - weight * value) <= allowed:
          more[f"{qname}[{'+'.join(members)}]"] = (
            value,
            members,
            parent,
            weight,
            qname,
          )
          break
    own = _readings(stated_beside.get(parent, {}), every)[: None if every else 1]
    # Weight 1: a member of the total's own element is the total's own kind
    # of amount, whatever the total's weight into the line above it.
    for value, members in own:
      # A member that is the whole total (net income, in the column for
      # retained earnings) is the total stated again, not a part of it.
      if abs(value - plain[parent]) <= allowed:
        continue
      if abs(left - value) <= allowed:
        more[f"{parent}[{'+'.join(members)}]"] = (value, members, parent, 1.0, None)
        break
    if len(restated) + len(more) == 1:
      out.update(restated)
      if added is not None:
        added.update(more)
  return out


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
  derived: dict[str, _Reading] = {}
  added: dict[str, _Added] = {}
  # Values a caller supplies are not read from the report's facts, so their
  # lines name none.
  known: _Known = {}
  if stated is None:
    stated, by_member, beside, also, known = _values(
      model, listed, period_end, period_start
    )
    # A statement stated under one member is read from it throughout: its
    # figure for a line before a plain one stated in some other context, and
    # never its figure added to another member's.
    face = _face_member(stated, by_member, totals)
    under: dict[str, _Reading] = {}
    if face is not None:
      axis, member = face
      for qname, axes in (*by_member.items(), *beside.items()):
        if member in axes.get(axis, {}):
          under[qname] = (axes[axis][member], (f"{axis}={member}",))
      stated = {**stated, **{qname: value for qname, (value, _) in under.items()}}
      by_member = {q: axes for q, axes in by_member.items() if q not in under}
      beside = {q: axes for q, axes in beside.items() if q not in under}
      also = {q: others for q, others in also.items() if q not in under}
    derived = _derive(stated, by_member, calc_parent, calc_weight, beside, also, added)
    stated = {**stated, **{qname: value for qname, (value, _) in derived.items()}}
    derived = {**under, **derived}
  title = (network.definition or "").split(" - ", 2)[-1]
  lines: list[ReportLine] = []
  seen: set[str] = set()
  # A line is read where it is first presented, and what it presents is read
  # from there once, however many headings list it.
  entered: set[str] = set()

  def facts_of(qname: str, value: float, members: tuple[str, ...]) -> tuple[str, ...]:
    """The facts a line's figure is read from: its members' where it is made
    from them, else the one that states the figure."""
    stating = known.get(qname, {})
    keys: tuple[float | str, ...] = members or (value,)
    return tuple(stating[key] for key in keys if key in stating)

  def walk(qname: str, heading: str | None, role: str | None) -> None:
    concept = model.concepts.get(qname)
    if concept is None or qname in entered:
      return
    entered.add(qname)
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
          adjusted=DERIVED if qname in derived else None,
          derived_from=derived[qname][1] if qname in derived else (),
          facts=facts_of(
            qname, stated[qname], derived[qname][1] if qname in derived else ()
          ),
        )
      )
    for arc in children.get(qname, []):
      walk(arc.to_qname, heading, arc.preferred_label)

  for root in [q for q in children if q not in listed]:
    walk(root, None, None)
  for name, (value, members, parent, weight, element) in added.items():
    at = next((i for i, line in enumerate(lines) if line.name == parent), None)
    if at is None:
      # The total has a figure and is in the calculation, and is not a line
      # of this statement's presentation: nowhere to put a part of it.
      continue
    lines.insert(
      at,
      ReportLine(
        name=name,
        label=name.rsplit(":", 1)[-1],
        statement=statement,
        value=value,
        statement_name=title,
        section=lines[at].section,
        calc_parent=parent,
        calc_weight=weight,
        adjusted=DERIVED,
        derived_from=members,
        element=element,
        facts=facts_of(element or name, value, members),
      ),
    )
  return lines


def _faces(model: Any) -> dict[str, Any]:
  """statement -> the presentation network read as it. Where a report has no
  income statement of its own, its statement of comprehensive income is read
  as one."""
  taken: dict[str, Any] = {}
  for network in sorted(model.networks, key=lambda n: n.definition or ""):
    if network.kind != "presentation":
      continue
    statement = statement_of(network.definition)
    if statement:
      taken.setdefault(statement, network)
  if "income" not in taken and "comprehensive" in taken:
    taken["income"] = taken["comprehensive"]
  return taken


def face_lines(
  model: Any,
  period_end: date,
  period_start: date | None = None,
  values: Mapping[str, float] | None = None,
  statements: Collection[str] | None = None,
) -> list[ReportLine]:
  """Every line on the face of the income statement, the balance sheet and the
  cash flow statement with a value for the period, in presentation order.

  ``values`` replaces the report's own facts, for a caller that has already
  chosen them. ``statements`` reads only those named.
  """
  taken = _faces(model)
  lines: list[ReportLine] = []
  for statement in ("income", "balance", "cashflow"):
    if statement in taken and (statements is None or statement in statements):
      lines += _statement_lines(
        model, taken[statement], statement, values, period_end, period_start
      )
  return lines


def face_spans(model: Any, period_end: date) -> dict[str, tuple[date, ...]]:
  """statement -> the starts of the durations the report states it for, up to
  ``period_end``: the one ``face_lines`` takes when given no start first, then
  the others, the longest first.

  A quarterly report states its income statement for the three months and for
  the year to date, and a reader of quarters wants both. A span counts only
  where at least half as many lines are stated for it as for the most common
  one: a cash flow statement for the year to date shares a few elements with
  the income statement, and their three-month figures do not make it a
  three-month cash flow statement. The balance sheet has no span and is left
  out.
  """
  periods = {p.id: p for p in model.periods}
  out: dict[str, tuple[date, ...]] = {}
  for statement, network in _faces(model).items():
    if statement not in ("income", "cashflow"):
      continue
    listed = {arc.to_qname for arc in network.arcs}
    stated: dict[date, set[str]] = defaultdict(set)
    for fact in model.facts:
      if fact.concept_qname not in listed or fact.is_nil or fact.dims:
        continue
      if fact.numeric_value is None or not _is_monetary(model, fact.concept_qname):
        continue
      period = periods.get(fact.period_id)
      if period is None or period.end != period_end:
        continue
      if period.period_type != "instant" and period.start is not None:
        stated[period.start].add(fact.concept_qname)
    if not stated:
      continue
    most = max(len(names) for names in stated.values())
    first = min(start for start, names in stated.items() if len(names) == most)
    others = sorted(
      start
      for start, names in stated.items()
      if start != first and 2 * len(names) >= most
    )
    out[statement] = (first, *others)
  return out


_PER_SHARE_TYPES = {"sharesItemType": "shares", "perShareItemType": "per_share"}
_CLASS_OF_STOCK = "StatementClassOfStockAxis"


def per_share_lines(
  model: Any, period_end: date, period_start: date | None = None
) -> list[PerShareLine]:
  """The share counts and per-share amounts the statements state for the
  period: earnings per share and the weighted shares on the income statement,
  the shares outstanding on the balance sheet or beside it in parentheses.

  Read from every statement of the report, the parenthetical ones and the
  statement of equity included, since that is where a filer puts them. The
  value without a dimension; for a share count stated only by class of stock,
  the classes added up. A per-share amount by class is no one figure and is
  left out.
  """
  measure_of: dict[str, str] = {}
  title_of: dict[str, str] = {}
  for network in sorted(model.networks, key=lambda n: n.definition or ""):
    definition = network.definition or ""
    if network.kind != "presentation" or " - statement - " not in definition.lower():
      continue
    for arc in network.arcs:
      concept = model.concepts.get(arc.to_qname)
      measure = _PER_SHARE_TYPES.get(getattr(concept, "item_type", None) or "")
      if concept is not None and measure and not concept.is_abstract:
        measure_of.setdefault(arc.to_qname, measure)
        title_of.setdefault(arc.to_qname, definition.split(" - ", 2)[-1])
  periods = {p.id: p for p in model.periods}
  found: dict[str, dict[date | None, Any]] = defaultdict(dict)
  by_class: dict[str, dict[date | None, dict[str, Any]]] = {}
  for fact in model.facts:
    qname = fact.concept_qname
    if qname not in measure_of or fact.is_nil or fact.numeric_value is None:
      continue
    period = periods.get(fact.period_id)
    if period is None or period.end != period_end:
      continue
    span = None if period.period_type == "instant" else period.start
    if fact.dims:
      dim = fact.dims[0]
      if len(fact.dims) == 1 and dim.axis_qname.endswith(_CLASS_OF_STOCK):
        classes = by_class.setdefault(qname, {}).setdefault(span, {})
        held = classes.get(dim.member_qname)
        if held is None or _precision(fact) > _precision(held):
          classes[dim.member_qname] = fact
      continue
    held = found[qname].get(span)
    if held is None or _precision(fact) > _precision(held):
      found[qname][span] = fact
  if period_start is None:
    spans = Counter(s for by in found.values() for s in by if s is not None)
    if spans:
      most = max(spans.values())
      period_start = min(s for s, n in spans.items() if n == most)
  lines: list[PerShareLine] = []
  for qname, measure in measure_of.items():
    by = found.get(qname, {})
    fact = by.get(period_start) if period_start in by else by.get(None)
    if fact is not None:
      value = float(fact.numeric_value)
    elif measure == "shares" and qname in by_class:
      classes = by_class[qname].get(period_start) or by_class[qname].get(None)
      if not classes:
        continue
      value = sum(float(f.numeric_value) for f in classes.values())
    else:
      continue
    concept = model.concepts[qname]
    lines.append(
      PerShareLine(
        name=qname,
        label=_label(concept, None),
        measure="shares" if measure == "shares" else "per_share",
        value=value,
        statement_name=title_of[qname],
      )
    )
  return lines
