"""Score the filer styles on the staged filer corpus.

Three measures, printed:

- per style, how the totals a filer reports compare with the same totals
  computed from the style's rows: holds, differs by reclassification, fails
- for corporate filers, how reliably each high-level concept is available: a
  value that agrees with the filer's own totals, a value the rows do not add
  up to, a total the filer does not state that is derived from the rows, one
  that is not derived because a line of unknown place may belong to it, no
  value because the filer states none, no value because it was missed, or the
  statement not read
- for corporate filers, what deriving a total is worth: each total a filer
  states (and the rows agree with) is taken out of the report, its parts left
  adding into the line above it, and derived again. How often it is derived,
  and how often the derived figure is the filer's
- for corporate filers, how often each per-share measure is read
- for corporate filers, how much sits on an "other" row: the lines code could
  place under a total and on no row of it. With ``--answers``, the file
  ``ask_leftover_lines`` wrote, the same again with the firm answers applied,
  and the totals scored again to show that none moved
- with ``--fixes``, the folder of mapping fixes and adjustments
  (``operations/standardization/layers``): the corporate totals and concepts
  again with the accepted fixes applied. The batch files are not kept in the
  repository; ``propose_single_fixes`` writes the first one into the folder

A sector style is scored on the filers it was not derived from. The corpus
figures quoted for a change to placement, the reader or the styles come from
this script, before and after.

Usage:
    uv run python -m robosystems.taxonomy.scripts.score_filer_styles \\
        data/filer-corpus.duckdb [--answers data/leftover-answers.jsonl] \\
        [--fixes data/standardization-fixes]
"""

from __future__ import annotations

import argparse
import re
from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import replace
from pathlib import Path

from robosystems.operations.standardization.layers import Fixes, read_fixes
from robosystems.operations.standardization.leftover import settled
from robosystems.operations.standardization.overrides import adjusted
from robosystems.operations.standardization.per_share import MEASURES, per_share
from robosystems.operations.standardization.place import OTHER, TOTAL, place
from robosystems.operations.standardization.report_lines import (
  face_lines,
  per_share_lines,
)
from robosystems.operations.standardization.rollup import (
  DERIVED,
  FAILS,
  HOLDS,
  NOT_STATED,
  NOTHING_BENEATH,
  rollup,
)
from robosystems.operations.standardization.shape import shape_of
from robosystems.operations.standardization.styles import Style, read_style
from robosystems.operations.standardization.types import (
  Answer,
  ReportLine,
  rounding,
)
from robosystems.taxonomy.scripts.ask_leftover_lines import answers_of, read
from robosystems.taxonomy.scripts.generate_filer_styles import Corpus

STATEMENTS = ("income", "balance", "cashflow")
# style -> (the shape it is for, whether it was derived from every other filer)
STYLES = {
  "CorporateFiler": ("corporate", False),
  "BankFiler": ("bank", True),
  "InsurerFiler": ("insurer", True),
  "ReitFiler": ("reit", True),
}
_PRETAX = (
  "IncomeLossFromContinuingOperationsBeforeIncomeTaxes"
  "ExtraordinaryItemsNoncontrollingInterest"
)
_CASH_AND_RESTRICTED = "CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents"
# statement, concept, the rows that state it (any one will do), and the names
# a filer would use for it: with none of those on the statement, the filer
# states no such thing and there was nothing to miss.
CONCEPTS: tuple[tuple[str, str, tuple[str, ...], str | None], ...] = (
  ("income", "Revenue", ("Revenues",), r"Revenue|Sales"),
  ("income", "Gross profit", ("GrossProfit",), r"Revenue|Sales|GrossProfit"),
  ("income", "Operating income", ("OperatingIncomeLoss",), None),
  ("income", "Pre-tax income", (_PRETAX,), None),
  ("income", "Net income", ("NetIncomeLoss",), None),
  (
    "balance",
    "Cash",
    ("CashAndCashEquivalentsAtCarryingValue", _CASH_AND_RESTRICTED),
    r"Cash",
  ),
  ("balance", "Current assets", ("AssetsCurrent",), None),
  ("balance", "Assets", ("Assets",), None),
  ("balance", "Current liabilities", ("LiabilitiesCurrent",), None),
  ("balance", "Liabilities", ("Liabilities",), None),
  ("balance", "Equity", ("StockholdersEquity",), None),
  (
    "cashflow",
    "Cash from operations",
    ("NetCashProvidedByUsedInOperatingActivities",),
    None,
  ),
  (
    "cashflow",
    "Capital expenditure",
    ("PaymentsToAcquirePropertyPlantAndEquipment", "PaymentsToAcquireProductiveAssets"),
    r"PaymentsToAcquire.*(Property|Productive|Equipment|Software|Oil|Mining"
    r"|RealEstate|Intangible)|Capital(Expenditure|ized)|PaymentsToDevelop"
    r"|PaymentsToExplore|PaymentsFor.*(Software|Construction)"
    r"|PurchaseOf.*(Equipment|Property)",
  ),
  (
    "cashflow",
    "Cash from investing",
    ("NetCashProvidedByUsedInInvestingActivities",),
    r"Investing|PaymentsToAcquire|ProceedsFromSale|Purchase",
  ),
  (
    "cashflow",
    "Cash from financing",
    ("NetCashProvidedByUsedInFinancingActivities",),
    r"Financing|ProceedsFrom(Issuance|Related|Notes|Loans|Lines)|Repayments"
    r"|PaymentsOfDividends",
  ),
)
TRUSTED, UNSOUND, FROM_ROWS, WITHHELD, ABSENT, MISSED, UNREAD = (
  "value agrees with the filer's totals",
  "rows do not add up",
  "derived from the rows",
  "not derived",
  "the filer states none",
  "missed",
  "statement not read",
)


def _local(name: str) -> str:
  return name.rsplit(":", 1)[-1]


# report by its place in the list -> statement -> line -> the answer about it
Answers = Mapping[int, Mapping[str, Mapping[str, Answer]]]


# report by its place in the list -> statement -> the accepted fixes for it
Fixed = Mapping[int, Mapping[str, Fixes]]
_NO_FIXES = Fixes()


def score_totals(
  reports: list[list[ReportLine]],
  style: Style,
  answers: Answers | None = None,
  fixes: Fixed | None = None,
) -> tuple[Counter, int]:
  """Outcomes of every reported total, and the filers with none failing."""
  outcomes: Counter[str] = Counter()
  clean = 0
  for n, lines in enumerate(reports):
    ok = True
    for statement in STATEMENTS:
      stated = [line for line in lines if line.statement == statement]
      if not stated or not style.rows.get(statement):
        continue
      firm = settled((answers or {}).get(n, {}).get(statement, {}))
      fix = (fixes or {}).get(n, {}).get(statement, _NO_FIXES)
      stated = adjusted(stated, fix.adjustments)
      placed = place(stated, style, firm, fix.overrides)
      for check in rollup(stated, placed, style).checks:
        outcomes[check.status] += 1
        ok = ok and check.status != FAILS
    clean += ok
  return outcomes, clean


def score_concepts(
  reports: list[list[ReportLine]], style: Style, fixes: Fixed | None = None
) -> dict[str, Counter[str]]:
  out: dict[str, Counter[str]] = defaultdict(Counter)
  for n, lines in enumerate(reports):
    for statement in STATEMENTS:
      asked = [concept for concept in CONCEPTS if concept[0] == statement]
      stated = [line for line in lines if line.statement == statement]
      if not stated:
        for _, label, _, _ in asked:
          out[label][UNREAD] += 1
        continue
      fix = (fixes or {}).get(n, {}).get(statement, _NO_FIXES)
      stated = adjusted(stated, fix.adjustments)
      placed = place(stated, style, overrides=fix.overrides)
      rolled = rollup(stated, placed, style)
      status = {check.total: check.status for check in rolled.checks}
      reported = {p.row for p in placed.values() if p.how == TOTAL}

      for _, label, rows, names in asked:
        found: str | None = None
        for row in ("rs-gaap:" + name for name in rows):
          standing = rolled.totals.get(row)
          if row in reported:
            found = UNSOUND if status.get(row) == FAILS else TRUSTED
          elif row in rolled.values:
            found = TRUSTED
          elif standing and standing.how == DERIVED:
            found = FROM_ROWS
          elif (
            standing
            and standing.how == NOT_STATED
            and standing.reason != NOTHING_BENEATH
          ):
            found = WITHHELD
          if found:
            break
        if not found:
          named = names and any(re.search(names, _local(line.name)) for line in stated)
          found = ABSENT if names and not named else MISSED
        out[label][found] += 1
  return out


def hidden(lines: Sequence[ReportLine], name: str) -> list[ReportLine]:
  """The statement with one line taken out and its parts adding into the line
  above it: what the report would be had the filer not stated that total."""
  gone = next(line for line in lines if line.name == name)
  return [
    replace(
      line,
      calc_parent=gone.calc_parent,
      calc_weight=line.calc_weight * gone.calc_weight,
    )
    if line.calc_parent == name
    else line
    for line in lines
    if line.name != name
  ]


def score_hidden(
  reports: Sequence[list[ReportLine]], style: Style
) -> dict[str, tuple[int, int, int]]:
  """total -> how many filers state it with rows that agree and a line above
  it, how many of those it is derived for once hidden, and for how many of
  those the derived figure is the filer's."""
  out: dict[str, list[int]] = defaultdict(lambda: [0, 0, 0])
  for lines in reports:
    for statement in STATEMENTS:
      stated = [line for line in lines if line.statement == statement]
      if not stated:
        continue
      by_name = {line.name: line for line in stated}
      placed = place(stated, style)
      holds = {
        check.total
        for check in rollup(stated, placed, style).checks
        if check.status == HOLDS
      }
      allowed = rounding([line.value for line in stated]) * len(stated)
      for placement in placed.values():
        line = by_name[placement.line]
        if (
          placement.how != TOTAL
          or placement.row not in holds
          or line.calc_parent not in by_name
        ):
          continue
        without = hidden(stated, line.name)
        again = rollup(without, place(without, style), style).totals.get(
          placement.row or ""
        )
        counts = out[placement.row or ""]
        counts[0] += 1
        if again and again.how == DERIVED and again.value is not None:
          counts[1] += 1
          counts[2] += abs(again.value - line.value) <= allowed
  return {total: (a, b, c) for total, (a, b, c) in out.items()}


def score_left(
  reports: Sequence[list[ReportLine]], style: Style, answers: Answers | None = None
) -> dict[str, tuple[int, int, float]]:
  """statement -> the lines that carry a value to a row, how many of them sit
  on an other row, and the share of the amount carried that sits there."""
  out: dict[str, tuple[int, int, float]] = {}
  for statement in STATEMENTS:
    carried = left = 0
    amount = amount_left = 0.0
    for n, lines in enumerate(reports):
      stated = [line for line in lines if line.statement == statement]
      if not stated:
        continue
      firm = settled((answers or {}).get(n, {}).get(statement, {}))
      for name, placement in place(stated, style, firm).items():
        if not placement.carries_value:
          continue
        value = abs(next(line.value for line in stated if line.name == name))
        carried += 1
        amount += value
        if placement.how == OTHER:
          left += 1
          amount_left += value
    out[statement] = (carried, left, amount_left / amount if amount else 0.0)
  return out


def main() -> None:
  parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n", 1)[0])
  parser.add_argument("corpus", type=Path, help="the file stage_filer_corpus wrote")
  parser.add_argument(
    "--answers", type=Path, help="the file ask_leftover_lines wrote, to apply"
  )
  parser.add_argument("--fixes", type=Path, help="the folder of fix batches, to apply")
  args = parser.parse_args()
  by_shape: dict[str, list[list[ReportLine]]] = defaultdict(list)
  measures: Counter[str] = Counter()
  asked = (
    {record["rep"]: record for record in read(args.answers, "CorporateFiler")}
    if args.answers
    else {}
  )
  answers: dict[int, dict[str, dict[str, Answer]]] = {}
  corpus = Corpus(args.corpus)
  filing = dict(corpus.con.execute("SELECT rep, accession_number FROM rep").fetchall())
  kept = read_fixes(args.fixes, "CorporateFiler") if args.fixes else {}
  fixes: dict[int, dict[str, Fixes]] = {}
  for rep, model, end in corpus.models():
    lines = face_lines(model, end)
    shape = shape_of(lines)
    if shape == "corporate" and rep in asked:
      answers[len(by_shape[shape])] = answers_of(asked[rep])
    if shape == "corporate":
      # Keyed by the report's place in ``by_shape["corporate"]``, which it is
      # appended to just below: the two have to stay in step.
      for statement in STATEMENTS:
        if (filing[rep], statement) in kept:
          fixes.setdefault(len(by_shape[shape]), {})[statement] = kept[
            (filing[rep], statement)
          ]
    by_shape[shape].append(lines)
    if shape == "corporate":
      measures.update(list(per_share(per_share_lines(model, end))))
  print(
    "filers by shape: "
    + ", ".join(f"{shape} {len(found)}" for shape, found in sorted(by_shape.items()))
  )

  print("\nreported totals against the style's rows")
  for name, (shape, held_out) in STYLES.items():
    reports = by_shape[shape][1::2] if held_out else by_shape[shape]
    outcomes, clean = score_totals(reports, read_style(name))
    total = sum(outcomes.values()) or 1
    shares = ", ".join(f"{k} {v / total:.1%}" for k, v in outcomes.most_common())
    print(
      f"  {name}: {len(reports)} filers{' (held out)' if held_out else ''}, "
      f"{total} totals: {shares}; no total failing {clean / len(reports):.0%}"
    )

  corporate = by_shape["corporate"]
  count = len(corporate) or 1
  columns = (TRUSTED, UNSOUND, FROM_ROWS, WITHHELD, ABSENT, MISSED, UNREAD)
  print(f"\nhigh-level concepts, {len(corporate)} corporate filers")
  print("  " + " | ".join(("concept", *columns)))
  scored = score_concepts(corporate, read_style("CorporateFiler"))
  for _, label, _, _ in CONCEPTS:
    cells = " ".join(f"{scored[label][column] / count:7.1%}" for column in columns)
    print(f"  {label:22s} {cells}")

  if fixes:
    style = read_style("CorporateFiler")
    outcomes, clean = score_totals(corporate, style, fixes=fixes)
    total = sum(outcomes.values()) or 1
    shares = ", ".join(f"{k} {v / total:.1%}" for k, v in outcomes.most_common())
    print(
      f"\nwith the accepted fixes applied ({len(fixes)} filers have one): "
      f"{shares}; no total failing {clean / count:.0%}"
    )
    print("  " + " | ".join(("concept", *columns)))
    fixed = score_concepts(corporate, style, fixes)
    for _, label, _, _ in CONCEPTS:
      cells = " ".join(f"{fixed[label][column] / count:7.1%}" for column in columns)
      print(f"  {label:22s} {cells}")

  print(f"\na stated total hidden and derived again, {len(corporate)} corporate filers")
  print("  total | filers | derived | of those, the filer's figure")
  again = score_hidden(corporate, read_style("CorporateFiler"))
  for total, (asked_of, derived, right) in sorted(
    again.items(), key=lambda found: -found[1][0]
  ):
    print(
      f"  {_local(total)[:44]:44s} {asked_of:5d} {derived / (asked_of or 1):7.1%} "
      f"{right / (derived or 1):7.1%}"
    )

  print(f"\nper-share measures read, {len(corporate)} corporate filers")
  for measure in MEASURES:
    print(f"  {measure:50s} {measures[measure] / count:6.1%}")

  style = read_style("CorporateFiler")
  print(f"\nlines left on an other row, {len(corporate)} corporate filers")

  def show(label: str, found: dict[str, tuple[int, int, float]]) -> None:
    for statement, (carried, left, share) in found.items():
      print(
        f"  {label:22s} {statement:9s} {left:6d} of {carried:6d} lines "
        f"({left / (carried or 1):.1%}), {share:.1%} of the amount"
      )

  show("as placed by code", score_left(corporate, style))
  if answers:
    show("with firm answers", score_left(corporate, style, answers))
    outcomes, clean = score_totals(corporate, style, answers)
    total = sum(outcomes.values()) or 1
    shares = ", ".join(f"{k} {v / total:.1%}" for k, v in outcomes.most_common())
    print(f"  totals with firm answers: {shares}; no total failing {clean / count:.0%}")


if __name__ == "__main__":
  main()
