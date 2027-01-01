"""Several answers to the same question, read as one.

A model asked once places every line with the same confidence, right or wrong,
and a wrong placement can pass every check. Asked more than once, it disagrees
with itself on the lines it is unsure of. So a line settles only where every
run gave the same pick; anything less is left for a person.

A caller may ask for less than every run (``needed``), never less than more
than half. A line settled that way is also listed as outvoted, with each
run's pick, so the one that dissented is on the record.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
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
  # Line name -> each run's pick, for the lines settled with a run dissenting.
  outvoted: dict[str, tuple[Pick | None, ...]] = field(default_factory=dict)


def agree(
  lines: Sequence[ReportLine],
  runs: Sequence[Mapping[str, Pick]],
  needed: int | None = None,
) -> Agreed:
  """Read ``runs`` (line name -> pick, one mapping a run) together. A line a
  run did not answer counts against agreement. ``needed`` is how many runs
  must give the same pick for a line to settle: every run unless given, and
  always more than half."""
  if not runs:
    raise ValueError("no runs to read")
  needed = len(runs) if needed is None else needed
  if not len(runs) / 2 < needed <= len(runs):
    raise ValueError(f"{needed} of {len(runs)} runs is not more than half of them")
  answers: dict[str, Answer] = {}
  totals: dict[str, str] = {}
  split: dict[str, tuple[Pick | None, ...]] = {}
  outvoted: dict[str, tuple[Pick | None, ...]] = {}
  for line in lines:
    picks = tuple(run.get(line.name) for run in runs)
    said = Counter(pick for pick in picks if pick is not None)
    top, times = said.most_common(1)[0] if said else (None, 0)
    settled = top is not None and times >= needed
    if settled and times < len(picks):
      outvoted[line.name] = picks
    if settled and top is not None and top.kind == "line" and top.target:
      answers[line.name] = Answer(choice=top.target, probability=1.0, fits=1.0)
      continue
    if settled and top is not None and top.kind in ("total", "none"):
      answers[line.name] = Answer(choice="", probability=1.0, fits=0.0)
      if top.kind == "total" and top.target:
        totals[line.name] = top.target
      continue
    outvoted.pop(line.name, None)
    placed = Counter(
      pick.target for pick in picks if pick and pick.kind == "line" and pick.target
    )
    choice, count = placed.most_common(1)[0] if placed else ("", 0)
    answers[line.name] = Answer(choice=choice, probability=count / len(picks), fits=0.5)
    split[line.name] = picks
  return Agreed(answers=answers, totals=totals, split=split, outvoted=outvoted)
