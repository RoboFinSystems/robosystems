"""From answers to decisions: the rules code applies, with no model call.

The report's own calculation tree settles double counting, so the answers can
be stored once and these rules changed without asking again:

- a line whose total went to the same target line is counted through that
  total, so it goes nowhere;
- on an additive statement, a subtotal whose parts went to different target
  lines goes nowhere, and one whose parts all went to its own line is mapped;
- every other line follows the companion answer: yes takes the choice, no means
  no target line holds it, and anything between is unsettled.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from robosystems.operations.standardization.questions import QUESTION_VERSION
from robosystems.operations.standardization.types import (
  Answer,
  Candidate,
  Decision,
  ReportLine,
  Target,
)

MAPPED = "mapped"
NONE = "none"
UNSETTLED = "unsettled"
COUNTED_IN_TOTAL = "counted in its total"
SPLIT_SUBTOTAL = "split subtotal"
SUBTOTAL_AGREES = "subtotal, parts agree"


@dataclass(frozen=True)
class Thresholds:
  """On the companion answer. Starting values, not tuned."""

  yes: float = 0.7
  no: float = 0.3


def resolve(
  lines: Sequence[ReportLine],
  answers: Mapping[str, Answer],
  additive: bool,
  thresholds: Thresholds = Thresholds(),
) -> dict[str, Decision]:
  """Decide each line of one statement, from the top of its tree down."""
  # A line the model did not answer is unsettled, never an error: a response
  # can come back short.
  silent = Answer(choice="", probability=0.0, fits=(thresholds.yes + thresholds.no) / 2)
  answers = {line.name: answers.get(line.name, silent) for line in lines}
  on_face = {line.name for line in lines}
  parts_of: dict[str, list[str]] = defaultdict(list)
  for line in lines:
    if line.calc_parent in on_face and line.calc_parent != line.name:
      parts_of[line.calc_parent].append(line.name)
  out: dict[str, Decision] = {}

  def by_companion(name: str) -> Decision:
    answer = answers[name]
    if answer.fits >= thresholds.yes:
      return Decision(name, answer.choice, MAPPED)
    if answer.fits <= thresholds.no:
      return Decision(name, None, NONE)
    return Decision(name, None, UNSETTLED)

  def decide(name: str, mapped_above: frozenset[str]) -> None:
    if name in out:
      return
    answer = answers[name]
    if answer.choice in mapped_above:
      out[name] = Decision(name, None, COUNTED_IN_TOTAL)
    elif additive and parts_of[name]:
      went = {
        answers[part].choice
        for part in parts_of[name]
        if answers[part].fits > thresholds.no
      }
      if went - {answer.choice}:
        out[name] = Decision(name, None, SPLIT_SUBTOTAL)
      elif answer.fits <= thresholds.no:
        out[name] = Decision(name, None, NONE)
      else:
        out[name] = Decision(name, answer.choice, SUBTOTAL_AGREES)
    else:
      out[name] = by_companion(name)
    picked = out[name].target_line
    below = mapped_above | {picked} if picked else mapped_above
    for part in parts_of[name]:
      decide(part, below)

  for line in lines:
    if line.calc_parent not in on_face or line.calc_parent == line.name:
      decide(line.name, frozenset())
  # A cycle in a report's tree has no top; its lines stand on their own answer.
  for line in lines:
    if line.name not in out:
      out[line.name] = by_companion(line.name)
  return out


def candidates(
  issuer: str,
  lines: Sequence[ReportLine],
  answers: Mapping[str, Answer],
  decisions: Mapping[str, Decision],
  target: Target,
) -> list[Candidate]:
  """One candidate per line asked, the raw answer kept beside the decision so
  the rules can be rerun on it later."""
  return [
    Candidate(
      issuer=issuer,
      line=line.name,
      statement=line.statement,
      target_line=decisions[line.name].target_line,
      probability=answers[line.name].probability,
      source="decision_model",
      target_version=target.version,
      question_version=QUESTION_VERSION,
      evidence={
        "choice": answers[line.name].choice,
        "fits": answers[line.name].fits,
        "how": decisions[line.name].how,
      },
    )
    for line in lines
  ]
