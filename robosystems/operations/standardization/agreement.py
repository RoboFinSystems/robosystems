"""Several answers to the same question, read as one.

A model asked once places every line with the same confidence, right or wrong,
and a wrong placement can pass every check. Asked more than once, it disagrees
with itself on the lines it is unsure of. So a line settles only where every
run gave the same pick; anything less is left for a person.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Literal

from robosystems.operations.standardization.types import Answer, ReportLine

Kind = Literal["line", "total", "none"]


@dataclass(frozen=True)
class Pick:
  """What one run said of one report line: the target line it is counted in,
  the total of the target it states, or neither."""

  kind: Kind
  target: str | None = None


@dataclass(frozen=True)
class Agreed:
  """One statement's runs read together."""

  # Per line name, in the form the calculation-tree rules take: a line every
  # run placed alike fits, one every run left out does not, and the rest sit
  # between the two and stay unsettled.
  answers: dict[str, Answer]
  # Line name -> the target's total every run said it states.
  totals: dict[str, str]
  # Line name -> each run's pick, for the lines the runs did not agree on.
  split: dict[str, tuple[Pick | None, ...]]


def agree(lines: Sequence[ReportLine], runs: Sequence[Mapping[str, Pick]]) -> Agreed:
  """Read ``runs`` (line name -> pick, one mapping a run) together. A line a
  run did not answer counts against agreement."""
  if not runs:
    raise ValueError("no runs to read")
  answers: dict[str, Answer] = {}
  totals: dict[str, str] = {}
  split: dict[str, tuple[Pick | None, ...]] = {}
  for line in lines:
    picks = tuple(run.get(line.name) for run in runs)
    first = picks[0]
    unanimous = first is not None and all(pick == first for pick in picks)
    if unanimous and first is not None and first.kind == "line" and first.target:
      answers[line.name] = Answer(choice=first.target, probability=1.0, fits=1.0)
      continue
    if unanimous and first is not None and first.kind in ("total", "none"):
      answers[line.name] = Answer(choice="", probability=1.0, fits=0.0)
      if first.kind == "total" and first.target:
        totals[line.name] = first.target
      continue
    placed = Counter(
      pick.target for pick in picks if pick and pick.kind == "line" and pick.target
    )
    choice, times = placed.most_common(1)[0] if placed else ("", 0)
    answers[line.name] = Answer(choice=choice, probability=times / len(picks), fits=0.5)
    split[line.name] = picks
  return Agreed(answers=answers, totals=totals, split=split)
