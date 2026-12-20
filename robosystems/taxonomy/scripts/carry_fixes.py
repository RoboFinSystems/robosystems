"""Carry the fixes accepted for one period's filings to the same filers'
filings of another period.

A fix is keyed to a filing. A filer's report for another year mostly has the
same lines and the same mistakes, so each accepted fix is tried on the same
statement of that filer's other report and kept where that statement's own
totals take it (``operations/standardization/overrides.carried``). A fix that
carries an amount is never carried.

Filers are matched by CIK. Writes one batch into the same folder, each row
saying which filing it was carried from:

    uv run python -m robosystems.taxonomy.scripts.carry_fixes \\
        data/filer-corpus.duckdb data/filer-corpus-fy2024.duckdb \\
        data/standardization-fixes --batch carried-fy2025-to-fy2024-1
"""

from __future__ import annotations

import argparse
from collections import Counter
from pathlib import Path

import duckdb

from robosystems.operations.standardization.layers import (
  AdjustmentRecord,
  OverrideRecord,
  read_fixes,
  write_batch,
)
from robosystems.operations.standardization.overrides import carried, statuses
from robosystems.operations.standardization.rollup import FAILS
from robosystems.operations.standardization.shape import shape_of
from robosystems.operations.standardization.styles import read_style
from robosystems.taxonomy.scripts.ask_leftover_lines import SHAPES
from robosystems.taxonomy.scripts.generate_filer_styles import Corpus

STATEMENTS = ("income", "balance", "cashflow")
RULE = "rule:carried"


def main() -> None:
  parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n", 1)[0])
  parser.add_argument("source", type=Path, help="the staged corpus the fixes are for")
  parser.add_argument("corpus", type=Path, help="the staged corpus to carry them to")
  parser.add_argument("root", type=Path, help="the folder the batches are kept in")
  parser.add_argument("--batch", required=True, help="a name no batch has used")
  parser.add_argument("--style", default="CorporateFiler", choices=sorted(SHAPES))
  args = parser.parse_args()
  style = read_style(args.style)
  kept = read_fixes(args.root, args.style)
  con = duckdb.connect(str(args.source), read_only=True)
  filer = dict(con.execute("SELECT accession_number, cik FROM rep").fetchall())
  con.close()
  # filer -> statement -> the filing its fixes are for
  have: dict[str, dict[str, str]] = {}
  # In the order of the filings' numbers, so that where the source holds two
  # of a filer's filings the later one is the one carried, every run.
  for filing, statement in sorted(kept):
    if filing in filer and filer[filing] is not None:
      have.setdefault(str(filer[filing]), {})[statement] = filing
  corpus = Corpus(args.corpus)
  about = {
    rep: (accession, None if cik is None else str(cik))
    for rep, accession, cik in corpus.con.execute(
      "SELECT rep, accession_number, cik FROM rep"
    ).fetchall()
  }
  overrides: list[OverrideRecord] = []
  adjustments: list[AdjustmentRecord] = []
  counts: Counter[str] = Counter()
  for rep, lines in corpus.reports():
    filing, cik = about[rep]
    if shape_of(lines) != SHAPES[args.style] or cik not in have:
      continue
    for statement, origin in have[cik].items():
      stated = [line for line in lines if line.statement == statement]
      if not stated or origin == filing or (filing, statement) in kept:
        continue
      counts["statements with a fix to carry"] += 1
      fixes = kept[(origin, statement)]
      moves, changes = carried(stated, style, fixes.overrides, fixes.adjustments)
      if not moves and not changes:
        counts["nothing carried"] += 1
        continue
      before = statuses(stated, style)
      after = statuses(stated, style, moves, changes)
      failing = sorted(total for total, status in before.items() if status == FAILS)
      still = sorted(total for total, status in after.items() if status == FAILS)
      counts["carried"] += 1
      counts["carried, and every total then holds"] += not still
      evidence = f"failing before: {failing}; failing after: {still}"
      reason = f"carried from {origin}, where the filer's totals accepted it"
      for move in moves:
        counts[f"carried: {move.move}"] += 1
        overrides.append(
          OverrideRecord(filing, statement, move, RULE, reason, evidence, True)
        )
      for change in changes:
        counts[f"carried: {change.type}"] += 1
        adjustments.append(
          AdjustmentRecord(
            filing, statement, change, RULE, "computed", reason, evidence, True
          )
        )
  written = write_batch(args.root, args.batch, args.style, overrides, adjustments)
  for label, count in counts.most_common():
    print(f"  {count:5d}  {label}")
  print("wrote " + ", ".join(str(path) for path in written))


if __name__ == "__main__":
  main()
