"""Propose the fixes code can find alone: one move on one line that makes a
failing statement add up.

For each statement of the staged filer corpus with a total that fails, every
single move is tried on every line: read the line as carrying nothing, read it
as not the row or total its name says, flip its sign (or, for a line whose
value another statement of the same report states too, turn round how it adds
into its total: the value is then not what is wrong). A move is kept only where
every total the filer states on that statement then holds, and only where it is
the one move that does: two different moves that both make a statement add up
do not say which is true, so neither is accepted and both are written as
rejected for a reader or a model to settle.

A mapping fix is preferred to an adjustment: where reading a line differently
makes the statement add up, the report is taken to be right. And of the
mapping fixes, reading a line as a total the filer otherwise does not state is
preferred where that total then holds: a pre-tax subtotal filed under an
unusual element is the pre-tax total, not a line that carries nothing.

Where no single move does it, one more thing is tried: several lines turned
round together. A filer that tags values with the sign printed on the face,
into elements its calculation already subtracts, leaves a total off by exactly
twice those lines. The set is taken only where the filer's own sum for the
total is off by exactly twice the lines, no other set of up to four lines
would do, and every total then holds.

Writes one batch (``operations/standardization/layers``):

    uv run python -m robosystems.taxonomy.scripts.propose_single_fixes \\
        data/filer-corpus.duckdb data/standardization-fixes --batch single-moves-1
"""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Collection, Mapping
from itertools import combinations
from pathlib import Path

from robosystems.operations.standardization.layers import (
  AdjustmentRecord,
  OverrideRecord,
  read_fixes,
  write_batch,
)
from robosystems.operations.standardization.overrides import (
  adjusted,
  judge,
  statuses,
)
from robosystems.operations.standardization.place import TOTAL, place
from robosystems.operations.standardization.rollup import FAILS
from robosystems.operations.standardization.shape import shape_of
from robosystems.operations.standardization.styles import Style, read_style
from robosystems.operations.standardization.types import (
  Adjustment,
  Override,
  ReportLine,
  rounding,
)
from robosystems.taxonomy.scripts.ask_leftover_lines import SHAPES
from robosystems.taxonomy.scripts.generate_filer_styles import Corpus

STATEMENTS = ("income", "balance", "cashflow")
RULE = "rule:single-move"


# name -> the values the report's other statements state for it.
Elsewhere = Mapping[str, Collection[float]]
# The most lines turned round together.
MOST_TURNED = 4


def _turn(line: ReportLine, elsewhere: Elsewhere | None) -> Adjustment:
  """A line turned round: its weight where another statement states the same
  value (the value is then right), else its sign."""
  stated = line.value in (elsewhere or {}).get(line.name, ())
  return Adjustment("weight" if stated else "sign", line.name, factor=-1.0)


def turned_together(
  lines: list[ReportLine], elsewhere: Elsewhere | None = None
) -> list[Adjustment]:
  """The lines that, turned round together, make the filer's own sums whole:
  for each line of the report that is not the sum of its parts, the one set
  of up to ``MOST_TURNED`` of those parts that it is off by exactly twice.
  Empty where any such line has no set, or more than one."""
  by_name = {line.name: line for line in lines}
  parts: dict[str, list[ReportLine]] = {}
  for line in lines:
    if line.calc_parent in by_name and line.calc_parent != line.name:
      parts.setdefault(line.calc_parent, []).append(line)
  unit = rounding([line.value for line in lines])
  out: dict[str, Adjustment] = {}
  for name, below in parts.items():
    left = by_name[name].value - sum(part.value * part.calc_weight for part in below)
    if abs(left) <= unit * len(below):
      continue
    # Turning a part round moves the sum by twice what it adds.
    found = [
      group
      for size in range(1, min(MOST_TURNED, len(below)) + 1)
      for group in combinations([part for part in below if part.value], size)
      if abs(left + 2 * sum(part.value * part.calc_weight for part in group)) <= unit
    ]
    if len(found) != 1:
      return []
    for part in found[0]:
      out[part.name] = _turn(part, elsewhere)
  return list(out.values())


def candidates(
  lines: list[ReportLine], elsewhere: Elsewhere | None = None
) -> list[Override | Adjustment]:
  """Every single move on every line. ``elsewhere`` is what the report's
  other statements state, by line name: a line stated there with the same
  value has its value right, so what can be wrong with it is how it adds in
  (net income at the head of a cash flow statement, with a weight of -1)."""
  out: list[Override | Adjustment] = []
  for line in lines:
    if not line.value:
      continue
    out.append(Override(line.name, "no value"))
    out.append(Override(line.name, "is not"))
    if line.value in (elsewhere or {}).get(line.name, ()):
      out.append(Adjustment("weight", line.name, factor=-1.0))
    out.append(Adjustment("sign", line.name, factor=-1.0))
  return out


def propose(
  lines: list[ReportLine],
  style: Style,
  standing: tuple[tuple[Override, ...], tuple[Adjustment, ...]] = ((), ()),
  elsewhere: Elsewhere | None = None,
) -> tuple[list[Override | Adjustment], list[Override | Adjustment]]:
  """(accepted, rejected) for one statement: the one move that makes every
  total hold, or the several that each do."""
  before = statuses(lines, style, *standing)
  if FAILS not in before.values():
    return [], []
  clean: list[Override | Adjustment] = []
  for move in candidates(lines, elsewhere):
    fixes = ([move], []) if isinstance(move, Override) else ([], [move])
    if judge(lines, style, *fixes, standing=standing).clean:
      clean.append(move)
  # Two readings of one line that both work are one finding, the milder kept:
  # a line that is not what its name says before a line that carries nothing.
  mapping: dict[str, Override] = {}
  for move in clean:
    if isinstance(move, Override) and (
      move.line not in mapping or move.move == "is not"
    ):
      mapping[move.line] = move
  # Likewise a line turned round and the same line with its sign flipped:
  # the value is stated elsewhere, so it is the weight.
  turned = {
    move.line
    for move in clean
    if isinstance(move, Adjustment) and move.type == "weight"
  }
  found: list[Override | Adjustment] = list(mapping.values()) or [
    move
    for move in clean
    if isinstance(move, Adjustment)
    and not (move.type == "sign" and move.line in turned)
  ]
  if len(found) == 1 and isinstance(found[0], Override):
    found = [_as_total(lines, style, standing, found[0])]
  if not found:
    several = turned_together(lines, elsewhere)
    if len(several) > 1 and judge(lines, style, [], several, standing=standing).clean:
      return list(several), []
  return (found, []) if len(found) == 1 else ([], found)


def _as_total(
  lines: list[ReportLine],
  style: Style,
  standing: tuple[tuple[Override, ...], tuple[Adjustment, ...]],
  fix: Override,
) -> Override:
  """A line that has to be read as other than its name says, read as a total
  of the style the filer does not otherwise state, where exactly one total
  makes every stated total hold with the line checked as that total."""
  statement = lines[0].statement
  held = adjusted(lines, standing[1])
  stated = {
    placement.row
    for placement in place(held, style, overrides=standing[0]).values()
    if placement.how == TOTAL
  }
  fits = []
  for total in style.totals.get(statement, {}):
    if total in stated:
      continue
    read = Override(fix.line, "is", total)
    if not judge(lines, style, [read], [], standing=standing).clean:
      continue
    # Checked as that total, not only harmless as it.
    if total in statuses(lines, style, [*standing[0], read], standing[1]):
      fits.append(read)
  return fits[0] if len(fits) == 1 else fix


def main() -> None:
  parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n", 1)[0])
  parser.add_argument("corpus", type=Path, help="the file stage_filer_corpus wrote")
  parser.add_argument("root", type=Path, help="the folder the batches are kept in")
  parser.add_argument("--batch", required=True, help="a name no batch has used")
  parser.add_argument("--style", default="CorporateFiler", choices=sorted(SHAPES))
  args = parser.parse_args()
  style = read_style(args.style)
  corpus = Corpus(args.corpus)
  filing = dict(corpus.con.execute("SELECT rep, accession_number FROM rep").fetchall())
  kept = read_fixes(args.root, args.style)
  overrides: list[OverrideRecord] = []
  adjustments: list[AdjustmentRecord] = []
  counts: Counter[str] = Counter()
  for rep, lines in corpus.reports():
    if shape_of(lines) != SHAPES[args.style]:
      continue
    for statement in STATEMENTS:
      stated = [line for line in lines if line.statement == statement]
      if not stated or not style.rows.get(statement):
        continue
      standing = kept.get((filing[rep], statement))
      held = (standing.overrides, standing.adjustments) if standing else ((), ())
      failing = [t for t, s in statuses(stated, style, *held).items() if s == FAILS]
      if not failing:
        continue
      counts["statements with a failing total"] += 1
      elsewhere: dict[str, set[float]] = {}
      for line in lines:
        if line.statement != statement:
          elsewhere.setdefault(line.name, set()).add(line.value)
      accepted, rejected = propose(stated, style, held, elsewhere)
      counts[
        "code fixes it"
        if accepted
        else "several moves would, and nothing says which"
        if rejected
        else "code finds no fix"
      ] += 1
      evidence = "failing: " + ", ".join(sorted(failing))
      for move, ok in [*((m, True) for m in accepted), *((m, False) for m in rejected)]:
        reason = (
          "the one move that makes every stated total hold"
          if ok
          else "one of several moves that each make every stated total hold"
        )
        if isinstance(move, Override):
          counts[f"{'accepted' if ok else 'rejected'}: {move.move}"] += 1
          overrides.append(
            OverrideRecord(filing[rep], statement, move, RULE, reason, evidence, ok)
          )
        else:
          counts[f"{'accepted' if ok else 'rejected'}: {move.type}"] += 1
          adjustments.append(
            AdjustmentRecord(
              filing[rep], statement, move, RULE, "computed", reason, evidence, ok
            )
          )
  written = write_batch(args.root, args.batch, args.style, overrides, adjustments)
  for label, count in counts.most_common():
    print(f"  {count:5d}  {label}")
  print(
    "wrote " + ", ".join(str(path) for path in written)
    if written
    else "nothing proposed, so no batch was written"
  )


if __name__ == "__main__":
  main()
