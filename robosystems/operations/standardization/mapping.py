"""From decisions to a mapping: the rules a framework line is filled by.

A decision says which target line a report line is counted in. A mapping also
needs the sign it enters at, a word for every target line nothing was placed
on, and the totals the report states that the target computes itself. All
three come from the two calculation trees, the report's and the target's, so
no model is asked for them.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field

from robosystems.operations.standardization.agreement import Pick
from robosystems.operations.standardization.types import Decision, ReportLine

# What the note of a rule says when nothing was placed on its line.
NOTHING_PLACED = "No line on the face of the statements was placed here."


@dataclass(frozen=True)
class Rule:
  target: str
  terms: tuple[tuple[str, float], ...] = ()  # (the report's element, its sign)
  absent: str | None = None
  note: str | None = None


@dataclass(frozen=True)
class Tie:
  """A total of the target and what the report states for it: the stated
  total, and with it any line the target's total holds that the report states
  outside its own."""

  target: str
  reported: tuple[tuple[str, float], ...]


@dataclass(frozen=True)
class Unsettled:
  """A report line left for a person, with what each run said of it."""

  line: str
  label: str
  statement: str
  value: float
  reason: str
  picks: tuple[str, ...] = ()


@dataclass
class Drafted:
  rules: list[Rule] = field(default_factory=list)
  ties: list[Tie] = field(default_factory=list)
  unsettled: list[Unsettled] = field(default_factory=list)
  # Ties made on more than the stated total, each said in a sentence.
  widened: list[str] = field(default_factory=list)


def _report_sign(line: ReportLine, on_face: Mapping[str, ReportLine]) -> float:
  """How the line adds into the top of its own statement: the weights of its
  calculation tree multiplied up from the line."""
  sign, seen, at = 1.0, {line.name}, line
  while at.calc_parent and at.calc_parent in on_face and at.calc_parent not in seen:
    sign *= -1.0 if at.calc_weight < 0 else 1.0
    seen.add(at.calc_parent)
    at = on_face[at.calc_parent]
  return sign


def _target_sign(
  target: str, parent_of: Mapping[str, tuple[str, float]], upto: str | None = None
) -> float:
  """The same for a line of the target, through the totals of its statement,
  to the top or to the total ``upto``."""
  sign, seen, at = 1.0, {target}, target
  while at != upto and at in parent_of and parent_of[at][0] not in seen:
    total, weight = parent_of[at]
    sign *= -1.0 if weight < 0 else 1.0
    seen.add(total)
    at = total
  return sign


def _sign(
  line: ReportLine,
  target: str,
  additive: bool,
  on_face: Mapping[str, ReportLine],
  parent_of: Mapping[str, tuple[str, float]],
  outflows: frozenset[str],
) -> float:
  """The sign a report line enters its target line at (see ``draft``)."""
  in_a_total = line.calc_parent in on_face or any(
    other.calc_parent == line.name for other in on_face.values()
  )
  if not in_a_total:
    return 1.0
  if additive:
    return _report_sign(line, on_face) * _target_sign(target, parent_of)
  return _report_sign(line, on_face) * (-1.0 if target in outflows else 1.0)


def _ancestors(line: ReportLine, on_face: Mapping[str, ReportLine]) -> list[str]:
  out: list[str] = []
  at = line
  while at.calc_parent and at.calc_parent in on_face and at.calc_parent not in out:
    out.append(at.calc_parent)
    at = on_face[at.calc_parent]
  return out


def _wider(
  stated: ReportLine,
  total: str,
  rows: Sequence[ReportLine],
  on_face: Mapping[str, ReportLine],
  computed: Mapping[str, Sequence[tuple[str, float]]],
  fed: Mapping[str, str],
) -> list[str]:
  """The report lines that make the target's total wider than the total the
  report states: placed under the target's total, and outside the stated one
  in the report's own tree, beside it under the line it adds into. Empty
  unless that is the whole of the difference: where a line under the stated
  total is not carried into the target's, or the report's tree does not place
  the outside lines, the two are tied as stated, so that a difference fails
  the check and a person sees it."""
  inside: set[str] = set()
  pending = [total]
  while pending:
    for term, _ in computed.get(pending.pop(), ()):
      if term not in inside:
        inside.add(term)
        pending.append(term)
  carried = {element for element, line in fed.items() if line in inside}
  under = {row.name for row in rows if stated.name in _ancestors(row, on_face)}
  for row in rows:
    if row.name not in under or row.is_subtotal or not row.value:
      continue
    chain = [row.name, *_ancestors(row, on_face)]
    upto = chain[: chain.index(stated.name)]
    if not any(name in carried for name in upto):
      return []
  outside = sorted(carried - under - {stated.name})
  # The report has to say where the outside lines sit: beside the stated total,
  # under the line it adds into. A report read from a page often states a total
  # with no tree under it, and then every line of the statement is "outside".
  above = stated.calc_parent
  if not (carried & under) or not above or above not in on_face:
    return []
  if any(above not in _ancestors(on_face[name], on_face) for name in outside):
    return []
  return outside


def _whole(
  line: ReportLine,
  placed_on: str,
  rows: Sequence[ReportLine],
  on_face: Mapping[str, ReportLine],
  fed: Mapping[str, str],
) -> ReportLine | None:
  """The stated total to take in place of its parts, for a part a mapping
  cannot carry: the line ``line`` adds into, where the report states it as a
  line of its own, nothing else feeds from it, and every other part of it
  with a value went to the same target line."""
  total = on_face.get(line.calc_parent or "")
  if total is None or total.element or total.derived_from or total.name in fed:
    return None
  for part in rows:
    if part.calc_parent != total.name or part.name == line.name or not part.value:
      continue
    if part.element or part.derived_from:
      continue
    if fed.get(part.name) != placed_on:
      return None
  return total


def _said(pick: Pick | None) -> str:
  if pick is None:
    return "no answer"
  if pick.kind == "none":
    return "none"
  return f"{pick.kind} {pick.target}"


def draft(
  lines: Sequence[ReportLine],
  decisions: Mapping[str, Mapping[str, Decision]],
  target_lines: Mapping[str, str],
  statement_totals: Mapping[str, Mapping[str, Sequence[tuple[str, float]]]],
  additive: frozenset[str],
  stated_totals: Mapping[str, Mapping[str, str]] | None = None,
  split: Mapping[str, Mapping[str, Sequence[Pick | None]]] | None = None,
  outflows: frozenset[str] = frozenset(),
) -> Drafted:
  """The mapping the decisions make.

  ``decisions``, ``stated_totals`` and ``split`` are keyed by statement, then
  by line name. ``target_lines`` is every line of the target with its
  statement, in the target's order; ``statement_totals`` the totals each
  statement of the target computes inside itself, as (term, weight).

  ``outflows`` names the target lines that state cash going out as a positive
  amount (capital expenditure, dividends paid).

  A report states a line's direction in one of two ways. A filing's tags state
  every amount positive and put the direction in the tree's weights; a
  statement read from a page states it in the printed sign, with every line
  adding. Either way the amount times the weights up to the top of the
  statement is the line's effect on that top, so the sign a line enters at is
  worked from the tree, never from the look of the value:

  - On an additive statement: how the line adds into the top of the report's
    statement, times how its target line adds into the top of the target's. A
    cost the report subtracts, placed on a line the target subtracts, enters
    as it is stated; placed on a line the target adds, it enters negated.
  - On any other statement: how the line adds into the top of the report's
    statement, negated for a target line in ``outflows``.
  - A line the report puts in no total enters as stated: nothing says more.
  """
  stated_totals = stated_totals or {}
  split = split or {}
  out = Drafted()
  terms: dict[str, list[tuple[str, float]]] = {name: [] for name in target_lines}
  notes: dict[str, list[str]] = {name: [] for name in target_lines}
  fed: dict[str, str] = {}

  def leave(line: ReportLine, reason: str, picks: Sequence[Pick | None] = ()) -> None:
    said = tuple(_said(pick) for pick in picks)
    out.unsettled.append(
      Unsettled(line.name, line.label, line.statement, line.value, reason, said)
    )
    leaning = [p.target for p in picks if p and p.kind == "line" and p.target]
    if leaning and leaning[0] in notes:
      notes[leaning[0]].append(
        f'Unsettled: "{line.label}" ({line.name}), {reason}'
        + (f": the runs said {', '.join(said)}" if said else "")
      )

  for statement in dict.fromkeys(line.statement for line in lines):
    rows = [line for line in lines if line.statement == statement]
    on_face = {line.name: line for line in rows}
    parent_of: dict[str, tuple[str, float]] = {}
    for total, parts in statement_totals.get(statement, {}).items():
      for term, weight in parts:
        parent_of.setdefault(term, (total, weight))
    decided = decisions.get(statement, {})
    by_member: list[tuple[ReportLine, str]] = []
    for line in rows:
      decision = decided.get(line.name)
      if decision is None or decision.how == "unsettled":
        leave(
          line, "the runs did not agree", split.get(statement, {}).get(line.name, ())
        )
        continue
      if decision.target_line is None:
        continue
      if decision.target_line not in terms:
        leave(line, f"placed on {decision.target_line}, which is not a line")
        continue
      element = line.element or line.name
      if line.derived_from or line.element:
        by_member.append((line, decision.target_line))
        continue
      if fed.get(element, decision.target_line) != decision.target_line:
        leave(line, f"already counted in {fed[element]} from another statement")
        continue
      if element in fed:
        continue
      fed[element] = decision.target_line
      sign = _sign(
        line, decision.target_line, statement in additive, on_face, parent_of, outflows
      )
      terms[decision.target_line].append((element, sign))
    for line, placed_on in by_member:
      if line.calc_parent and fed.get(line.calc_parent) == placed_on:
        # An earlier part stated by member already took this total whole.
        continue
      whole = _whole(line, placed_on, rows, on_face, fed)
      if whole is None:
        leave(line, "stated by member only; a mapping takes a line the report states")
        continue
      for part in rows:
        if part.calc_parent == whole.name and fed.get(part.name) == placed_on:
          del fed[part.name]
          terms[placed_on] = [t for t in terms[placed_on] if t[0] != part.name]
      fed[whole.name] = placed_on
      sign = _sign(
        whole, placed_on, statement in additive, on_face, parent_of, outflows
      )
      terms[placed_on].append((whole.name, sign))
      notes[placed_on].append(
        f'The report states "{line.label}" by member only, so the total it adds '
        f'into, "{whole.label}", is taken whole.'
      )
    computed = statement_totals.get(statement, {})
    for name, total in stated_totals.get(statement, {}).items():
      if name not in on_face or name in fed:
        continue
      wider = _wider(on_face[name], total, rows, on_face, computed, fed)
      reported = [(on_face[name].element or name, 1.0)]
      for element in wider:
        weight = next(w for e, w in terms[fed[element]] if e == element)
        reported.append(
          (element, weight * _target_sign(fed[element], parent_of, total))
        )
      if wider:
        out.widened.append(
          f'"{on_face[name].label}" ({name}) is tied to {total} together with '
          f"{', '.join(wider)}: the framework's total holds them and the report "
          "states them outside its own."
        )
      out.ties.append(Tie(total, tuple(reported)))

  for name in target_lines:
    note = " ".join(notes[name]) or None
    if terms[name]:
      out.rules.append(Rule(name, tuple(terms[name]), note=note))
    else:
      out.rules.append(
        Rule(name, absent="none", note=" ".join(filter(None, [NOTHING_PLACED, note])))
      )
  return out
