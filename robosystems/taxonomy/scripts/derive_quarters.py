"""Derive each filer's quarters from the compiled standardized tables.

``compile_standardized`` writes what each filing states: a quarterly report's
income statement for the three months and the year to date, its cash flow
statement for the year to date, an annual report's for the year. This reads
those tables for every form and year given and writes one more, ``quarters``:
every row of every statement for each quarter of each filer's year, whether
the filer states it or it is the difference of two spans it does state (the
fourth quarter; cash flow after the first), and the balance sheet at each
quarter's end. Beside them, in the same table, each flow statement's trailing
twelve months at the end of every span to date (``trailing``): the year
before, plus the span, less the same span a year earlier. At a year end the
trailing twelve months are the year, which a filing states and this leaves
to it.

A filer is its CIK, and a quarter is placed by dates alone: the spans a filer
states say where its year starts, so nothing rests on the fiscal year and
period a filing names for itself. A quarter is placed only in one of the
filer's fiscal years: a year it states on any of its statements, or the year
a span to date opens. That is one that opens the day after a year the filer
states ends; and, for a filer with no year behind it, one that opens the day
after its fiscal year end as its own filing's cover page gives the month, or
as the graph holds the month and day for the filer. A quarter in a first
period from the day a filer began, or in the months before a year end moved,
is kept with its place marked as a guess, and its trailing twelve months are
not written.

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
from collections.abc import Iterable, Mapping, Sequence
from datetime import date
from pathlib import Path

import duckdb
import pyarrow as pa

from robosystems.operations.standardization.quarters import (
  _SAME_OPENING,
  DIFFERENCE,
  STATED,
  QuarterValue,
  Span,
  _is_year,
  balances,
  fiscal_years,
  opens_a_year,
  quarters,
  year_end_of,
)
from robosystems.operations.standardization.standardized import (
  CORRECTED,
  STANDARDIZED,
)
from robosystems.operations.standardization.trailing import (
  TRAILING,
  TrailingValue,
  trailing,
)

SCHEMA_VERSION = 4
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
    ("quarter_inferred", pa.bool_()),
    ("from_start", pa.date32()),
    ("year_gap", pa.float64()),
    # A value for the twelve months to ``period_end`` that are not a year the
    # filer states. ``year_start`` is then the first day of the year it ends
    # in, and the three statements it was read from are ``filing`` from
    # ``from_start``, ``year_filing`` over ``year_from`` to ``year_to``, and
    # ``less_filing`` from ``less_from`` to the day before ``period_start``.
    ("trailing", pa.bool_()),
    ("year_filing", _TEXT),
    ("year_from", pa.date32()),
    ("year_to", pa.date32()),
    ("less_from", pa.date32()),
  ]
)

# (filing, period start, period end) -> row -> value
_Read = dict[tuple[str, date | None, date], dict[str, float | None]]
# The years a filer states, first day and last; as a mapping, each to the
# month its filing's cover page gives for the filer's year end.
_Years = Iterable[tuple[date, date]] | Mapping[tuple[date, date], int | None]


def derive(
  standardized: _Read,
  corrected: _Read,
  placed: Sequence[QuarterValue] = (),
  balance_rows: frozenset[str] = frozenset(),
  filed: Mapping[str, date] | None = None,
  years: _Years = (),
  year_end: tuple[int, int] | None = None,
  cover: Mapping[str, int] | None = None,
) -> dict[str, list[QuarterValue]]:
  """reading -> the quarters of one filer's one statement. ``corrected`` holds
  only the spans that have a corrected reading. A balance sheet has no spans
  of its own to place it in the year, so it is given the quarters found for
  the filer's income or cash flow statement (``placed``). ``balance_rows`` are
  the rows that are a balance on this statement; ``filed`` the day each
  filing was filed, where known; ``years`` the years the filer states on any
  statement, which place a quarter where this one's year was not read. What
  is on record for where the filer's fiscal year ends: ``year_end`` the month
  and day the graph holds, ``cover`` the month each filing's own cover page
  gives."""
  years = years if isinstance(years, Mapping) else tuple(years)

  def both(read: _Read) -> list[QuarterValue]:
    found = [
      Span(
        filing,
        start,
        end,
        rows,
        balance_rows,
        (filed or {}).get(filing),
        (cover or {}).get(filing),
      )
      for (filing, start, end), rows in read.items()
    ]
    flows = quarters(
      (span for span in found if span.start is not None), years, year_end
    )
    sheets = balances((span for span in found if span.start is None), placed)
    return [*flows, *sheets]

  out = {STANDARDIZED: both(standardized)}
  if corrected:
    changed = {filing for filing, _, _ in corrected}
    found = both({**standardized, **corrected})
    # A quarter is corrected whole where either of its spans is: the cash it
    # ends on comes from the longer span alone, and belongs with the flows
    # even where only the shorter span was corrected.
    touched = {
      (value.start, value.end)
      for value in found
      if value.filing in changed or value.less in changed
    }
    out[CORRECTED] = [value for value in found if (value.start, value.end) in touched]
  return out


def derive_trailing(
  standardized: _Read,
  corrected: _Read,
  balance_rows: frozenset[str] = frozenset(),
  filed: Mapping[str, date] | None = None,
  years: _Years = (),
  year_end: tuple[int, int] | None = None,
  cover: Mapping[str, int] | None = None,
) -> dict[str, list[TrailingValue]]:
  """reading -> the trailing twelve months of one filer's one flow statement,
  less the years its filings state. Corrected as a quarter is: whole, where
  any of the three spans has a corrected reading.

  A value is named for the fiscal year its span to date is in, so none is
  written for a span to date outside the filer's fiscal years: one that no
  fiscal year the filer states holds and that opens none (``opens_a_year``,
  by ``years``, ``year_end`` and ``cover`` as a quarter is placed). The
  months a filer reported on its old calendar after a year end moved would
  take the name of a year that never ran."""
  stated_elsewhere: dict[tuple[date, date], int | None] = (
    dict(years) if isinstance(years, Mapping) else dict.fromkeys(years)
  )

  def found(read: _Read) -> list[TrailingValue]:
    months = stated_elsewhere | {
      (start, end): (cover or {}).get(filing)
      for filing, start, end in read
      if start is not None
    }
    spans = {(start, end) for _, start, end in read if start is not None}
    stated = fiscal_years(months, year_end, months)

    def in_a_fiscal_year(value: TrailingValue) -> bool:
      """Whether the span to date opens a fiscal year the filer states, which
      settles it whatever is on record, or opens one by ``opens_a_year``."""
      return any(
        abs((s - value.from_start).days) <= _SAME_OPENING and e >= value.end
        for s, e in stated
      ) or opens_a_year(value.from_start, spans, stated, year_end, months)

    return [
      value
      for value in trailing(
        Span(filing, start, end, rows, balance_rows, (filed or {}).get(filing))
        for (filing, start, end), rows in read.items()
        if start is not None
      )
      # A year a filing states is its own fact already.
      if (value.how == TRAILING or value.from_start != value.start)
      and in_a_fiscal_year(value)
    ]

  out = {STANDARDIZED: found(standardized)}
  if corrected:
    changed = {filing for filing, _, _ in corrected}
    values = found({**standardized, **corrected})
    touched = {
      (value.start, value.end)
      for value in values
      if {value.filing, value.year_filing, value.less} & changed
    }
    out[CORRECTED] = [value for value in values if (value.start, value.end) in touched]
  return out


def _place(value: TrailingValue) -> int:
  """How many quarters into its year a trailing value's span to date ends."""
  return round(((value.end - value.from_start).days + 1) / 91.31)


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


def derive_folders(
  compiled: Sequence[Path], part: int = 0, parts: int = 1
) -> tuple[list[dict], Counter[str]]:
  """The quarters' rows for every filer in the folders given, and what was met
  on the way.

  With ``parts``, for one share of the filers: a filer's quarters need every
  one of its filings and nobody else's, so the shares can be derived apart, in
  any order, and together are the whole."""
  con = duckdb.connect()
  filings = [str(folder / "filings.parquet") for folder in compiled]
  values = [str(folder / "values.parquet") for folder in compiled]
  # Tables compiled from a corpus staged before it kept the day have none.
  described = con.execute(
    "DESCRIBE SELECT * FROM read_parquet(?, union_by_name = true)", [filings]
  ).fetchall()
  compiled_with = {row[0] for row in described}
  filed_column = "f.filed" if "filed" in compiled_with else "NULL"
  # Tables compiled before the filer's fiscal year end was kept have none, and
  # a filer the graph holds none for has none either way.
  year_end_column = (
    "f.fiscal_year_end" if "fiscal_year_end" in compiled_with else "NULL"
  )
  cover_column = (
    "f.fiscal_year_end_month" if "fiscal_year_end_month" in compiled_with else "NULL"
  )
  found = con.execute(
    f"""
    SELECT f.cik, f.style, v.statement, v.reading, v.filing, v.period_start,
           v.period_end, v."row", v.is_total, v.value, v.is_balance,
           {filed_column} AS filed, {year_end_column} AS fiscal_year_end,
           {cover_column} AS fiscal_year_end_month
    FROM read_parquet(?, union_by_name = true) v
    JOIN read_parquet(?, union_by_name = true) f USING (filing)
    WHERE f.cik IS NOT NULL AND f.style IS NOT NULL AND v.period_end IS NOT NULL
      AND hash(f.cik) % ? = ?
    """,
    [values, filings, parts, part],
  )
  # (cik, style) -> statement -> reading -> span -> row -> value
  read: dict[tuple[str, str], dict[str, dict[str, _Read]]] = defaultdict(
    lambda: defaultdict(lambda: {STANDARDIZED: {}, CORRECTED: {}})
  )
  # A row is a total or a balance on one statement and may be neither on
  # another (net income, on the cash flow statement), so both are kept by
  # statement, and by style (below).
  totals: set[tuple[str, str, str]] = set()
  kept_balances: dict[tuple[str, str], set[str]] = defaultdict(set)
  filed: dict[str, date] = {}
  year_ends: dict[str, tuple[int, int]] = {}
  cover: dict[str, int] = {}
  styles: dict[str, set[str]] = defaultdict(set)
  left_out: set[tuple[str, str, str]] = set()
  counts: Counter[str] = Counter()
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
      day,
      recorded,
      cover_month,
    ) in batch:
      styles[cik].add(style)
      if day is not None:
        filed[filing] = day
      if cover_month is not None and 1 <= cover_month <= 12:
        cover[filing] = int(cover_month)
      if cik not in year_ends and (year_end := year_end_of(recorded)) is not None:
        year_ends[cik] = year_end
      # By style too: a row can be a total in one style and a plain row in
      # another, and a balance in one must not stop another's differences.
      if balance:
        kept_balances[(style, statement)].add(row)
      if total:
        totals.add((style, statement, row))
      spans = read[(cik, style)][statement][reading]
      # A flow statement read with no span has no period to place: left out,
      # and counted, where a null start would pass for a balance sheet's.
      if start is None and statement != "balance":
        if (filing, statement, reading) not in left_out:
          left_out.add((filing, statement, reading))
          counts[f"{statement}, {reading}: read with no span, left out"] += 1
        continue
      spans.setdefault((filing, start, end), {})[row] = value
  # A filer read into two styles has its filings in two groups, and no
  # difference is taken across them: the styles' rows are not the same rows.
  counts["filers read into more than one style"] = sum(
    len(found_styles) > 1 for found_styles in styles.values()
  )
  # The years a filer states, on any flow statement and in any style: its
  # fiscal calendar is its own, whichever statement a filing's year was read
  # from. Each with the month its filing's cover page gives for the filer's
  # year end. Which of two that would take one name is its fiscal year is
  # settled where a quarter is placed.
  years: dict[str, dict[tuple[date, date], int | None]] = defaultdict(dict)
  for (cik, _), statements in read.items():
    for by_reading in statements.values():
      years[cik] |= {
        (start, end): cover.get(filing)
        for filing, start, end in by_reading[STANDARDIZED]
        if start is not None and _is_year(start, end)
      }
  rows: list[dict] = []
  for (cik, style), statements in sorted(read.items()):
    placed: list[QuarterValue] = []
    # The flow statements first: their quarters place the balance sheet.
    for statement in sorted(statements, key=lambda name: name == "balance"):
      by_reading = statements[statement]
      derived = derive(
        by_reading[STANDARDIZED],
        by_reading[CORRECTED],
        placed,
        frozenset(kept_balances[(style, statement)]),
        filed,
        years[cik],
        year_ends.get(cik),
        cover,
      )
      if statement != "balance":
        placed += derived[STANDARDIZED]
      for reading, quarter_values in derived.items():
        # A quarter is a difference where any of its rows is: the cash a
        # derived cash flow quarter ends on is stated, and the quarter is not.
        hows: dict[tuple[date | None, date], set[str]] = defaultdict(set)
        # Kept with their values, and given no fiscal year or period.
        unplaced: set[tuple[date | None, date]] = set()
        for value in quarter_values:
          hows[(value.start, value.end)].add(value.how)
          if value.inferred or value.quarter is None:
            unplaced.add((value.start, value.end))
        for found_hows in hows.values():
          how = DIFFERENCE if DIFFERENCE in found_hows else STATED
          counts[f"{statement}, {reading}: quarters {how}"] += 1
        if unplaced:
          counts[f"{statement}, {reading}: quarters placed in no year"] += len(unplaced)
        for value in quarter_values:
          rows.append(
            {
              "schema_version": SCHEMA_VERSION,
              "cik": cik,
              "style": style,
              "statement": statement,
              "reading": reading,
              "row": value.row,
              "is_total": (style, statement, value.row) in totals,
              "year_start": value.year_start,
              "quarter": value.quarter,
              "period_start": value.start,
              "period_end": value.end,
              "value": value.value,
              "how": value.how,
              "one_sided": value.one_sided,
              "filing": value.filing,
              "less_filing": value.less,
              "quarter_inferred": value.inferred,
              "from_start": value.from_start,
              "year_gap": value.year_gap,
              "trailing": False,
            }
          )
      if statement == "balance":
        continue
      twelve_months = derive_trailing(
        by_reading[STANDARDIZED],
        by_reading[CORRECTED],
        frozenset(kept_balances[(style, statement)]),
        filed,
        years[cik],
        year_ends.get(cik),
        cover,
      )
      for reading, trailing_values in twelve_months.items():
        counts[f"{statement}, {reading}: trailing twelve months"] += len(
          {value.end for value in trailing_values}
        )
        for value in trailing_values:
          rows.append(
            {
              "schema_version": SCHEMA_VERSION,
              "cik": cik,
              "style": style,
              "statement": statement,
              "reading": reading,
              "row": value.row,
              "is_total": (style, statement, value.row) in totals,
              "year_start": value.from_start,
              # The quarter of that year the twelve months end with.
              "quarter": place if 1 <= (place := _place(value)) <= 3 else None,
              "period_start": value.start,
              "period_end": value.end,
              "value": value.value,
              "how": value.how,
              "one_sided": value.one_sided,
              "filing": value.filing,
              "less_filing": value.less,
              "quarter_inferred": False,
              "from_start": value.from_start,
              "trailing": True,
              "year_filing": value.year_filing,
              "year_from": value.year_start,
              "year_to": value.year_end,
              "less_from": value.less_start,
            }
          )
  con.close()
  return rows, counts


def main() -> None:
  parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n", 1)[0])
  parser.add_argument("out", type=Path, help="the folder to write quarters into")
  parser.add_argument(
    "compiled", type=Path, nargs="+", help="folders compile_standardized wrote"
  )
  args = parser.parse_args()
  args.out.mkdir(parents=True, exist_ok=True)
  rows, counts = derive_folders(args.compiled)
  print(f"wrote {write(args.out / 'quarters.parquet', rows)}: {len(rows):,} rows")
  for label, count in sorted(counts.items()):
    print(f"  {count:6d}  {label}")


if __name__ == "__main__":
  main()
