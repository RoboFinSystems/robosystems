"""Score the filer styles on the staged filer corpus.

Three measures, printed:

- per style, how the totals a filer reports compare with the same totals
  computed from the style's rows: holds, differs by reclassification, fails
- for corporate filers, how reliably each high-level concept is available: a
  value that agrees with the filer's own totals, a value the rows do not add
  up to, no value because the filer states none, no value because it was
  missed, or the statement not read
- for corporate filers, how often each per-share measure is read

A sector style is scored on the filers it was not derived from. The corpus
figures quoted for a change to placement, the reader or the styles come from
this script, before and after.

Usage:
    uv run python -m robosystems.taxonomy.scripts.score_filer_styles data/filer-corpus.duckdb
"""

from __future__ import annotations

import argparse
import re
from collections import Counter, defaultdict
from pathlib import Path

from robosystems.operations.standardization.per_share import MEASURES, per_share
from robosystems.operations.standardization.place import TOTAL, place
from robosystems.operations.standardization.report_lines import (
  face_lines,
  per_share_lines,
)
from robosystems.operations.standardization.rollup import FAILS, rollup
from robosystems.operations.standardization.shape import shape_of
from robosystems.operations.standardization.styles import Style, read_style
from robosystems.operations.standardization.types import ReportLine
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
TRUSTED, UNSOUND, ABSENT, MISSED, UNREAD = (
  "value agrees with the filer's totals",
  "rows do not add up",
  "the filer states none",
  "missed",
  "statement not read",
)


def _local(name: str) -> str:
  return name.rsplit(":", 1)[-1]


def score_totals(reports: list[list[ReportLine]], style: Style) -> tuple[Counter, int]:
  """Outcomes of every reported total, and the filers with none failing."""
  outcomes: Counter[str] = Counter()
  clean = 0
  for lines in reports:
    ok = True
    for statement in STATEMENTS:
      stated = [line for line in lines if line.statement == statement]
      if not stated or not style.rows.get(statement):
        continue
      for check in rollup(stated, place(stated, style), style).checks:
        outcomes[check.status] += 1
        ok = ok and check.status != FAILS
    clean += ok
  return outcomes, clean


def score_concepts(
  reports: list[list[ReportLine]], style: Style
) -> dict[str, Counter[str]]:
  out: dict[str, Counter[str]] = defaultdict(Counter)
  for lines in reports:
    for statement in STATEMENTS:
      asked = [concept for concept in CONCEPTS if concept[0] == statement]
      stated = [line for line in lines if line.statement == statement]
      if not stated:
        for _, label, _, _ in asked:
          out[label][UNREAD] += 1
        continue
      placed = place(stated, style)
      rolled = rollup(stated, placed, style)
      totals = style.totals[statement]
      status = {check.total: check.status for check in rolled.checks}
      reported = {p.row for p in placed.values() if p.how == TOTAL}

      def computed(
        row: str,
        path: frozenset[str] = frozenset(),
        totals=totals,
        values=rolled.values,
      ) -> bool:
        if row in values:
          return True
        if row not in totals or row in path:
          return False
        return any(computed(term, path | {row}) for term, _ in totals[row])

      for _, label, rows, names in asked:
        found: str | None = None
        for row in ("rs-gaap:" + name for name in rows):
          if row in reported:
            found = UNSOUND if status.get(row) == FAILS else TRUSTED
          elif computed(row):
            found = TRUSTED
          if found:
            break
        if not found:
          named = names and any(re.search(names, _local(line.name)) for line in stated)
          found = ABSENT if names and not named else MISSED
        out[label][found] += 1
  return out


def main() -> None:
  parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n", 1)[0])
  parser.add_argument("corpus", type=Path, help="the file stage_filer_corpus wrote")
  args = parser.parse_args()
  by_shape: dict[str, list[list[ReportLine]]] = defaultdict(list)
  measures: Counter[str] = Counter()
  for _, model, end in Corpus(args.corpus).models():
    lines = face_lines(model, end)
    shape = shape_of(lines)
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
  columns = (TRUSTED, UNSOUND, ABSENT, MISSED, UNREAD)
  print(f"\nhigh-level concepts, {len(corporate)} corporate filers")
  print("  " + " | ".join(("concept", *columns)))
  scored = score_concepts(corporate, read_style("CorporateFiler"))
  for _, label, _, _ in CONCEPTS:
    cells = " ".join(f"{scored[label][column] / count:7.1%}" for column in columns)
    print(f"  {label:22s} {cells}")

  print(f"\nper-share measures read, {len(corporate)} corporate filers")
  for measure in MEASURES:
    print(f"  {measure:50s} {measures[measure] / count:6.1%}")


if __name__ == "__main__":
  main()
