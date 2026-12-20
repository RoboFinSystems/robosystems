"""The shapes the standardization core works on.

A report is a list of ``ReportLine``; a target is the framework its lines are
mapped into. Neither knows where it came from: an SEC filing and a report
received on a tenant graph are read into the same lines, and an investor's own
framework and one of the platform's reporting styles into the same target.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal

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
