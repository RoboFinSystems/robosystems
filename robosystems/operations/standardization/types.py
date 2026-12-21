"""The shapes the standardization core works on.

A report is a list of ``ReportLine``; a target is the framework its lines are
mapped into. Neither knows where it came from: an SEC filing and a report
received on a tenant graph are read into the same lines, and an investor's own
framework and one of the platform's reporting styles into the same target.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any, Literal


def rounding(values: Sequence[float]) -> float:
  """The unit the values are stated in: the largest power of ten, up to a
  million, that divides nearly all of them. Nearly, so that one figure stated
  to the dollar among figures in thousands (a par value) does not set it."""
  stated = [value for value in values if value]
  unit = 1_000_000.0
  while unit > 1.0:
    fits = sum(1 for value in stated if not abs(value) % unit)
    if fits >= 0.9 * len(stated):
      break
    unit /= 10.0
  return unit


def allowance(unit: float, parts: int) -> float:
  """How far a total may sit from its parts added up and still be their sum.

  Each figure is rounded to the unit, so it is off by half a unit at most:
  ``parts`` figures and their total, by half a unit each. Anything wider
  would pass a missing line the size of the unit as rounding."""
  return unit * (max(1, parts) + 1) / 2


# A line the report states only by member, with no figure for the whole: the
# value is the members summed. Nothing in the report was wrong, so this is no
# correction: it belongs to the standardized reading, not the corrected one.
DERIVED = "derived from members"


# Where a suggested mapping came from.
Source = Literal["lookup", "decision_model", "drag", "model", "review"]


@dataclass(frozen=True)
class ReportLine:
  """One line of a statement as the report states it, with a value."""

  name: str  # the element or line name, as the report states it
  label: str
  statement: str  # the target's name for the statement this line is on
  value: float
  statement_name: str = ""  # the report's own title for the statement
  section: str | None = None  # the heading the line sits under
  calc_parent: str | None = None  # the line this one adds into, in the report
  calc_weight: float = 1.0  # how it adds into that line: 1 or -1
  is_subtotal: bool = False
  # The type of the adjustment that restated or added this line, or
  # ``DERIVED``; None for a line as the report states it.
  adjusted: str | None = None
  # For a derived line: the members (``axis=member``) its value is summed from.
  derived_from: tuple[str, ...] = ()
  # The element a line is placed by, where its name is not one: a second line
  # on an element the statement already has, stated by member.
  element: str | None = None
  # The identifiers of the facts the value is read from, where the report's
  # facts carry one: the fact that states it, or the member facts it is made
  # from. Empty for a line an adjustment added.
  facts: tuple[str, ...] = ()


# How a mapping fix reads a line: as a row or total of the target, as not what
# its name says, or as carrying nothing.
Move = Literal["is", "is not", "no value"]


@dataclass(frozen=True)
class Override:
  """A mapping fix for one line of one statement: how the line is read, in
  place of what code would make of it. It never changes a value."""

  line: str
  move: Move
  row: str | None = None  # for "is": the row or total of the target


# What an adjustment says was wrong with the report itself.
AdjustmentType = Literal[
  "sign",
  "weight",
  "scale",
  "restated",
  "missing part",
  "does not foot",
  "derived from members",
]
# Which reading of a statement each type belongs to.
READING: dict[str, str] = {
  DERIVED: "standardized",
  "sign": "corrected",
  "weight": "corrected",
  "scale": "corrected",
  "restated": "corrected",
  "missing part": "corrected",
  "does not foot": "corrected",
}


@dataclass(frozen=True)
class Adjustment:
  """A change to what a report states, for a report that is wrong as filed.

  It restates one line (``factor``: -1 for a sign, a power of ten for a
  scale; for ``weight``, -1 turns round how the line adds into its total and
  leaves its value as filed, for a loss a filer's calculation adds where it
  should take it off; or, for ``restated``, the ``amount`` another fact of the same report
  states for it, named in ``sources``) or adds a line the report left out
  (``amount``, adding into ``parent``). The filed line is never changed: the
  adjusted lines are a second reading, each one marked with the adjustment
  that made it. An amount is never supplied from outside the report: it is
  computed from the report's lines or it is a fact the report states."""

  type: AdjustmentType
  line: str  # the line restated, or the name the added line takes
  factor: float | None = None
  amount: float | None = None
  parent: str | None = None  # an added line: the line of the report it adds into
  # Where the amount comes from in the report: for a derived line the members
  # (``axis=member``) it is summed from; for a restated line or a missing
  # part taken from a fact, that fact (``element`` or ``element[axis=member]``).
  sources: tuple[str, ...] = ()


@dataclass(frozen=True)
class PerShareLine:
  """A share count or a per-share amount a statement states. No line of a
  target and in no total: read beside the face lines, for per-share measures."""

  name: str
  label: str
  measure: Literal["shares", "per_share"]
  value: float
  statement_name: str = ""


@dataclass(frozen=True)
class TargetLine:
  """A line of the target that a mapping fills."""

  id: str
  label: str
  statement: str
  definition: str = ""


@dataclass(frozen=True)
class Target:
  """A framework as the questions need it: the lines a mapping fills, and the
  totals it computes from them itself."""

  name: str
  version: str
  lines: tuple[TargetLine, ...]
  # statement -> the labels of the totals the target computes
  totals: dict[str, tuple[str, ...]] = field(default_factory=dict)
  # Statements whose lines add up into the target's totals. On these a reported
  # subtotal whose parts go to different lines would count them twice.
  additive: frozenset[str] = frozenset({"income", "balance"})

  def lines_of(self, statement: str) -> tuple[TargetLine, ...]:
    return tuple(line for line in self.lines if line.statement == statement)


@dataclass(frozen=True)
class Answer:
  """What was answered about one report line, before any rule is applied."""

  choice: str  # the target line picked
  probability: float  # of that pick, among the lines offered
  fits: float  # that some target line holds the report line at all


@dataclass(frozen=True)
class Decision:
  """Where a report line goes once the rules have run."""

  line: str
  target_line: str | None
  how: str

  @property
  def settled(self) -> bool:
    return self.how != "unsettled"


@dataclass(frozen=True)
class Candidate:
  """A suggested mapping for one report line. A hint: the rules and the checks
  run on whatever is built from it, whatever its source."""

  issuer: str
  line: str
  statement: str
  target_line: str | None  # None: no line of the target holds this
  probability: float | None
  source: Source
  target_version: str
  question_version: str
  evidence: dict[str, Any] | None = None

  def as_row(self) -> dict[str, Any]:
    return {
      "issuer": self.issuer,
      "line": self.line,
      "statement": self.statement,
      "target_line": self.target_line,
      "probability": self.probability,
      "source": self.source,
      "target_version": self.target_version,
      "question_version": self.question_version,
      "evidence": self.evidence,
    }
