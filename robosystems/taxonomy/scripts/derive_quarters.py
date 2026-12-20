"""Derive each filer's quarters from the compiled standardized tables.

``compile_standardized`` writes what each filing states: a quarterly report's
income statement for the three months and the year to date, its cash flow
statement for the year to date, an annual report's for the year. This reads
those tables for every form and year given and writes one more, ``quarters``:
every row of every statement for each quarter of each filer's year, whether
the filer states it or it is the difference of two spans it does state (the
fourth quarter; cash flow after the first), and the balance sheet at each
quarter's end.

A filer is its CIK, and a quarter is placed by dates alone: the spans a filer
states say where its year starts, so nothing rests on the fiscal year and
period a filing names for itself.

Readings are kept apart as the compile keeps them. The standardized quarter
uses the standardized reading of both spans. A corrected quarter is written
where either span has a corrected reading, from the corrected one where there
is one and the standardized one where there is not.

Usage:
    uv run python -m robosystems.taxonomy.scripts.derive_quarters \\
        data/standardized-quarters data/standardized data/standardized-10q-fy2025
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from collections.abc import Sequence
from datetime import date
from pathlib import Path

import duckdb
import pyarrow as pa

from robosystems.operations.standardization.quarters import (
  QuarterValue,
  Span,
  balances,
  quarters,
)
from robosystems.operations.standardization.standardized import (
  CORRECTED,
  STANDARDIZED,
)

SCHEMA_VERSION = 1
_TEXT = pa.string()
QUARTERS = pa.schema(
  [
    ("schema_version", pa.int32()),
    ("cik", _TEXT),
    ("style", _TEXT),
    ("statement", _TEXT),
    ("reading", _TEXT),
    ("row", _TEXT),
    ("is_total", pa.bool_()),
    ("year_start", pa.date32()),
    ("quarter", pa.int32()),
    ("period_start", pa.date32()),
    ("period_end", pa.date32()),
    ("value", pa.float64()),
    ("how", _TEXT),
    ("one_sided", pa.bool_()),
    ("filing", _TEXT),
    ("less_filing", _TEXT),
  ]
)

# (filing, period start, period end) -> row -> value
_Read = dict[tuple[str, date | None, date], dict[str, float | None]]


def derive(
  standardized: _Read,
  corrected: _Read,
  placed: Sequence[QuarterValue] = (),
  balance_rows: frozenset[str] = frozenset(),
) -> dict[str, list[QuarterValue]]:
  """reading -> the quarters of one filer's one statement. ``corrected`` holds
  only the spans that have a corrected reading. A balance sheet has no spans
  of its own to place it in the year, so it is given the quarters found for
  the filer's income or cash flow statement (``placed``). ``balance_rows`` are
  the rows that are a balance wherever they sit."""

  def both(read: _Read) -> list[QuarterValue]:
    found = [
      Span(filing, start, end, rows, balance_rows)
      for (filing, start, end), rows in read.items()
    ]
    flows = quarters(span for span in found if span.start is not None)
    sheets = balances((span for span in found if span.start is None), placed)
    return [*flows, *sheets]

  out = {STANDARDIZED: both(standardized)}
  if corrected:
    changed = {filing for filing, _, _ in corrected}
    out[CORRECTED] = [
      value
      for value in both({**standardized, **corrected})
      if value.filing in changed or value.less in changed
    ]
  return out


def write(path: Path, rows: list[dict]) -> Path:
  partial = path.with_name(path.name + ".partial")
  table = pa.Table.from_pylist(rows, schema=QUARTERS)
  con = duckdb.connect()
  con.register("derived", table)
  target = partial.as_posix().replace("'", "''")
  con.execute(f"COPY derived TO '{target}' (FORMAT parquet)")
  con.close()
  partial.replace(path)
  return path


def main() -> None:
  parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n", 1)[0])
  parser.add_argument("out", type=Path, help="the folder to write quarters into")
  parser.add_argument(
    "compiled", type=Path, nargs="+", help="folders compile_standardized wrote"
  )
  args = parser.parse_args()
  args.out.mkdir(parents=True, exist_ok=True)
  con = duckdb.connect()
  filings = [str(folder / "filings.parquet") for folder in args.compiled]
  values = [str(folder / "values.parquet") for folder in args.compiled]
  found = con.execute(
    """
    SELECT f.cik, f.style, v.statement, v.reading, v.filing, v.period_start,
           v.period_end, v."row", v.is_total, v.value, v.is_balance
    FROM read_parquet(?, union_by_name = true) v
    JOIN read_parquet(?, union_by_name = true) f USING (filing)
    WHERE f.cik IS NOT NULL AND f.style IS NOT NULL AND v.period_end IS NOT NULL
    """,
    [values, filings],
  )
  # (cik, style) -> statement -> reading -> span -> row -> value
  read: dict[tuple[str, str], dict[str, dict[str, _Read]]] = defaultdict(
    lambda: defaultdict(lambda: {STANDARDIZED: {}, CORRECTED: {}})
  )
  totals: set[str] = set()
  kept_balances: set[str] = set()
  while batch := found.fetchmany(200_000):
    for (
      cik,
      style,
      statement,
      reading,
      filing,
      start,
      end,
      row,
      total,
      value,
      balance,
    ) in batch:
      if balance:
        kept_balances.add(row)
      spans = read[(cik, style)][statement][reading]
      spans.setdefault((filing, start, end), {})[row] = value
      if total:
        totals.add(row)
  rows: list[dict] = []
  counts: Counter[str] = Counter()
  for (cik, style), statements in sorted(read.items()):
    placed: list[QuarterValue] = []
    # The flow statements first: their quarters place the balance sheet.
    for statement in sorted(statements, key=lambda name: name == "balance"):
      by_reading = statements[statement]
      derived = derive(
        by_reading[STANDARDIZED],
        by_reading[CORRECTED],
        placed,
        frozenset(kept_balances),
      )
      if statement != "balance":
        placed += derived[STANDARDIZED]
      for reading, quarter_values in derived.items():
        seen: set[tuple[date | None, date]] = set()
        for value in quarter_values:
          if (value.start, value.end) not in seen:
            seen.add((value.start, value.end))
            counts[f"{statement}, {reading}: quarters {value.how}"] += 1
          rows.append(
            {
              "schema_version": SCHEMA_VERSION,
              "cik": cik,
              "style": style,
              "statement": statement,
              "reading": reading,
              "row": value.row,
              "is_total": value.row in totals,
              "year_start": value.year_start,
              "quarter": value.quarter,
              "period_start": value.start,
              "period_end": value.end,
              "value": value.value,
              "how": value.how,
              "one_sided": value.one_sided,
              "filing": value.filing,
              "less_filing": value.less,
            }
          )
  print(f"wrote {write(args.out / 'quarters.parquet', rows)}: {len(rows):,} rows")
  for label, count in sorted(counts.items()):
    print(f"  {count:6d}  {label}")


if __name__ == "__main__":
  main()
