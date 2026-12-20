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
makes the statement add up, the report is taken to be right.

Writes one batch (``operations/standardization/layers``):

    uv run python -m robosystems.taxonomy.scripts.propose_single_fixes \\
        data/filer-corpus.duckdb data/standardization-fixes --batch single-moves-1
"""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Mapping
from pathlib import Path

from robosystems.operations.standardization.layers import (
  AdjustmentRecord,
  OverrideRecord,
  read_fixes,
  write_batch,
)
from robosystems.operations.standardization.overrides import judge, statuses
from robosystems.operations.standardization.rollup import FAILS
from robosystems.operations.standardization.shape import shape_of
from robosystems.operations.standardization.styles import Style, read_style
from robosystems.operations.standardization.types import (
  Adjustment,
  Override,
  ReportLine,
)
from robosystems.taxonomy.scripts.ask_leftover_lines import SHAPES
from robosystems.taxonomy.scripts.generate_filer_styles import Corpus

STATEMENTS = ("income", "balance", "cashflow")
RULE = "rule:single-move"


def candidates(
  lines: list[ReportLine], elsewhere: Mapping[str, float] | None = None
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
    if elsewhere and elsewhere.get(line.name) == line.value:
      out.append(Adjustment("weight", line.name, factor=-1.0))
    out.append(Adjustment("sign", line.name, factor=-1.0))
  return out


def propose(
  lines: list[ReportLine],
  style: Style,
  standing: tuple[tuple[Override, ...], tuple[Adjustment, ...]] = ((), ()),
  elsewhere: Mapping[str, float] | None = None,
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
  return (found, []) if len(found) == 1 else ([], found)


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
      elsewhere = {
        line.name: line.value for line in lines if line.statement != statement
      }
      accepted, rejected = propose(stated, style, held, elsewhere)
      counts[
        "one move fixes it"
        if accepted
        else "several moves would"
        if rejected
        else "no single move does"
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
