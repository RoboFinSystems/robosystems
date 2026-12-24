"""Compile the staged filer corpus into standardized statements, as Parquet.

Every filing with a filer style is read, placed and rolled up, with the
accepted fixes applied, and written as three tables:

- ``filings``: one row a filing: its form and the fiscal period it names, its
  shape, the style it was read into (none where its shape has no style yet),
  the statements read, any statement whose fixes were set aside, and any held
  back (below)
- ``values``: one row for each row or total of the style that has a standing in
  a statement (and whether it is a balance at the period's end, as the cash a
  cash flow statement ends on is, or a flow over the period), in the
  standardized reading and, where the statement has a correcting adjustment,
  the corrected one: the value, how it was arrived at, and for a total the
  filer states, how the rows compare with it
- ``sources``: one row for each line of the report in each reading: its value,
  the row it went to and the weight it carries there, how it was placed,
  whether it is as filed, derived or adjusted, the identifiers of the filed
  facts the value is read from (a standardized value's way back to them), and
  the style total it states where it is one

Every row of ``values`` and ``sources`` carries the period its statement was
read for. A quarterly report states its income statement for the three months
and for the year to date, and each is read and written (``months`` tells them
apart); its cash flow statement is stated for the year to date only. The
quarters a filer never states are ``derive_quarters``'s to work out, from
these tables.

A quarterly report may state its cash flow for the trailing twelve months too.
That is no fiscal period, and a year-long span would pass for the filer's year,
so it is not read where the statement is also stated for a shorter span.

An income statement of a style still in draft (banks, insurers) that comes to a
handful of rows has lost its lines to its bottom line. It is held back:
``filings`` names it, ``sources`` keeps its lines, and it has no ``values``.

The tables have fixed columns and types (``TABLES``), whatever a run
contains, and read in DuckDB as they are::

    SELECT ticker, value FROM 'out/values.parquet' JOIN 'out/filings.parquet'
    USING (filing) WHERE "row" = 'rs-gaap:Revenues' AND reading = 'standardized'

Fixes are kept as files while the reader and the styles change under them, so
each statement's fixes are checked again here and applied only where the
filer's totals still take them (``overrides.sound``).

Usage:
    uv run python -m robosystems.taxonomy.scripts.compile_standardized \\
        data/filer-corpus.duckdb data/standardized \\
        [--fixes data/standardization-fixes]
"""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import date
from pathlib import Path

import duckdb
import pyarrow as pa

from robosystems.operations.standardization.layers import Fixes, read_fixes
from robosystems.operations.standardization.overrides import carried, sound
from robosystems.operations.standardization.report_lines import face_lines, face_spans
from robosystems.operations.standardization.shape import shape_of
from robosystems.operations.standardization.standardized import standardized
from robosystems.operations.standardization.styles import Style, read_style
from robosystems.operations.standardization.types import ReportLine
from robosystems.taxonomy.scripts.ask_leftover_lines import SHAPES
from robosystems.taxonomy.scripts.generate_filer_styles import Corpus

STATEMENTS = ("income", "balance", "cashflow")
SCHEMA_VERSION = 6
# The styles whose income statement can lose its lines to its bottom line, and
# the most rows one that did has: net income, the parts of it attributed to
# each class of holder, comprehensive income.
_DRAFT_STYLES = frozenset({"BankFiler", "InsurerFiler"})
_BOTTOM_LINE_ROWS = 4
# Days in a span as long as a year. A quarterly report's year to date is
# shorter, unless the filer began before its year did.
_YEAR_LONG = 350

_TEXT, _NUMBER, _TEXTS = pa.string(), pa.float64(), pa.list_(pa.string())
# The period a statement is read for. A balance sheet has an end only; a
# quarterly report's income statement is read once for the three months and
# once for the year to date, so the months tell the two apart.
_PERIOD = [
  ("period_start", pa.date32()),
  ("period_end", pa.date32()),
  ("months", pa.int32()),
]
# table -> its columns in order, with their types.
TABLES: dict[str, pa.Schema] = {
  "filings": pa.schema(
    [
      ("schema_version", pa.int32()),
      ("filing", _TEXT),
      ("cik", _TEXT),
      ("ticker", _TEXT),
      ("form", _TEXT),
      ("fiscal_year", pa.int32()),
      ("fiscal_period", _TEXT),
      ("report_id", _TEXT),
      ("entity_id", _TEXT),
      ("filed", pa.date32()),
      # The month and day the filer's fiscal year ends, four digits, as the
      # graph holds it for the filer: the same on every filing of one filer.
      ("fiscal_year_end", _TEXT),
      # The month the report's own cover page gives for the end of the filer's
      # fiscal year: what the filer said when it filed, which the one value
      # above cannot.
      ("fiscal_year_end_month", pa.int32()),
      ("report_date", pa.date32()),
      ("period_end", pa.date32()),
      ("shape", _TEXT),
      ("style", _TEXT),
      ("statements", _TEXTS),
      ("fixes_set_aside", _TEXTS),
      ("held_back", _TEXTS),
    ]
  ),
  "values": pa.schema(
    [
      ("filing", _TEXT),
      ("statement", _TEXT),
      *_PERIOD,
      ("reading", _TEXT),
      ("row", _TEXT),
      ("is_total", pa.bool_()),
      ("is_balance", pa.bool_()),
      ("value", _NUMBER),
      ("how", _TEXT),
      ("check", _TEXT),
      ("reason", _TEXT),
      ("unsure", _NUMBER),
      ("parts", pa.int32()),
      ("terms", _TEXTS),
      ("term_weights", pa.list_(pa.float64())),
      ("fix_lines", pa.int32()),
      ("added_to_foot", _NUMBER),
      ("unit", _TEXT),
      ("unit_id", _TEXT),
    ]
  ),
  "sources": pa.schema(
    [
      ("filing", _TEXT),
      ("statement", _TEXT),
      *_PERIOD,
      ("reading", _TEXT),
      ("line", _TEXT),
      ("label", _TEXT),
      ("value", _NUMBER),
      ("row", _TEXT),
      ("weight", _NUMBER),
      ("how", _TEXT),
      ("calc_parent", _TEXT),
      ("adjusted", _TEXT),
      ("derived_from", _TEXTS),
      ("overridden", pa.bool_()),
      ("facts", _TEXTS),
      ("total", _TEXT),
    ]
  ),
}


def _day(value: object) -> date | None:
  if value is None or isinstance(value, date):
    return value
  return date.fromisoformat(str(value)[:10])


def _unit(
  lines: Sequence[ReportLine], unit_of: Mapping[str, tuple[str, str | None]]
) -> tuple[str | None, str | None]:
  """The unit a statement's values are in: the one most of its lines' facts
  are stated in. None where the facts carry no unit."""
  found = Counter(
    unit_of[fact] for line in lines for fact in line.facts if fact in unit_of
  )
  return found.most_common(1)[0][0] if found else (None, None)


def fiscal_spans(
  form: str | None, end: date, starts: Sequence[date]
) -> tuple[date, ...]:
  """The spans of a statement that are fiscal periods: all of them, less a
  quarterly report's year-long ones where it states a shorter one."""
  if not (form or "").startswith("10-Q"):
    return tuple(starts)
  shorter = tuple(start for start in starts if (end - start).days + 1 < _YEAR_LONG)
  return shorter or tuple(starts)


def only_a_bottom_line(style: str, statement: str, values: Sequence[dict]) -> bool:
  """Whether an income statement came to its bottom line and nothing above it,
  in any of the spans it was read for."""
  if statement != "income" or style not in _DRAFT_STYLES:
    return False
  rows = Counter(
    value["period_start"]
    for value in values
    if value["reading"] == "standardized" and value["value"] is not None
  )
  return any(count <= _BOTTOM_LINE_ROWS for count in rows.values())


def write(folder: Path, name: str, rows: list[dict]) -> Path:
  """One table as Parquet with its fixed columns, written beside its final
  name and moved into place. No rows is still a table."""
  path = folder / f"{name}.parquet"
  partial = folder / f"{name}.parquet.partial"
  table = pa.Table.from_pylist(rows, schema=TABLES[name])
  con = duckdb.connect()
  con.register("compiled", table)
  target = partial.as_posix().replace("'", "''")
  con.execute(f"COPY compiled TO '{target}' (FORMAT parquet)")
  con.close()
  partial.replace(path)
  return path


def read_kept(fixes: Path | None) -> dict[str, dict[tuple[str, str], Fixes]]:
  """style -> its accepted fixes, by filing and statement, from a folder of
  batches. A folder that holds no accepted fix is a wrong folder far more often
  than a corpus nobody has fixed, and the tables would not say which."""
  if fixes is None:
    return {}
  if not fixes.is_dir():
    raise ValueError(f"{fixes} is not a folder")
  kept = {name: read_fixes(fixes, name) for name in SHAPES}
  if not any(kept.values()):
    raise ValueError(f"no accepted fix found under {fixes}")
  return kept


def compile_reports(
  corpus: Corpus,
  styles: Mapping[str, Style],
  kept: Mapping[str, Mapping[tuple[str, str], Fixes]],
) -> tuple[dict[str, list[dict]], Counter[str]]:
  """The three tables' rows for a corpus, and what was met on the way."""
  style_for = {shape: name for name, shape in SHAPES.items()}
  about = {
    rep: (accession, report_date, ticker, cik)
    for rep, accession, report_date, ticker, cik in corpus.con.execute(
      "SELECT rep, accession_number, report_date, ticker, cik FROM rep"
    ).fetchall()
  }
  # A corpus staged before the stager kept them has no form or fiscal period,
  # and one staged before it kept the day a report was filed has no day.
  staged = {row[0] for row in corpus.con.execute("DESCRIBE rep").fetchall()}
  kept_columns = staged >= {"form", "fiscal_year", "fiscal_period"}
  filed: dict[int, object] = (
    dict(corpus.con.execute("SELECT rep, filing_date FROM rep").fetchall())
    if "filing_date" in staged
    else {}
  )
  # The filer's fiscal year end, where staged and on record.
  year_end: dict[int, object] = (
    dict(corpus.con.execute("SELECT rep, fiscal_year_end FROM rep").fetchall())
    if "fiscal_year_end" in staged
    else {}
  )
  cover_month: dict[int, object] = (
    dict(corpus.con.execute("SELECT rep, fiscal_year_end_month FROM rep").fetchall())
    if "fiscal_year_end_month" in staged
    else {}
  )
  # The report's and the filer's identifiers in the graph, where staged.
  in_graph: dict[int, tuple[str | None, str | None]] = (
    {
      rep: (report_id, entity_id)
      for rep, report_id, entity_id in corpus.con.execute(
        "SELECT rep, report_id, entity_id FROM rep"
      ).fetchall()
    }
    if "report_id" in staged
    else {}
  )
  fiscal: dict[int, tuple[str | None, int | None, str | None]] = (
    {
      rep: (form, year, period)
      for rep, form, year, period in corpus.con.execute(
        "SELECT rep, form, fiscal_year, fiscal_period FROM rep"
      ).fetchall()
    }
    if kept_columns
    else {}
  )
  filings: list[dict] = []
  values: list[dict] = []
  sources: list[dict] = []
  counts: Counter[str] = Counter()
  for rep, model, end in corpus.models():
    lines = face_lines(model, end)
    form = fiscal.get(rep, (None, None, None))[0]
    spans: dict[str, tuple[date, ...]] = {}
    for statement, stated_for in face_spans(model, end).items():
      spans[statement] = fiscal_spans(form, end, stated_for)
      if spans[statement][0] != stated_for[0]:
        # The reader takes the trailing year first; the statement is read
        # again for the filer's own period.
        again = face_lines(model, end, spans[statement][0], statements=(statement,))
        lines = [line for line in lines if line.statement != statement] + again
        counts["statements read for the fiscal period, not the trailing year"] += 1
    # fact -> its unit, for a corpus staged with them
    unit_of = {
      fact.id: (fact.unit_id, fact.unit)
      for fact in model.facts
      if getattr(fact, "unit_id", None) is not None
    }
    shape = shape_of(lines)
    name = style_for.get(shape)
    filing, report_date, ticker, cik = about[rep]
    read = [s for s in STATEMENTS if any(line.statement == s for line in lines)]
    set_aside: list[str] = []
    held_back: list[str] = []
    counts[f"{shape}: {'read into ' + name if name else 'no style yet'}"] += 1
    style = styles[name] if name else None
    for statement in read:
      if style is None or not style.rows.get(statement):
        continue
      stated = [line for line in lines if line.statement == statement]
      fixes = kept.get(style.name, {}).get((filing, statement), Fixes())
      if (fixes.overrides or fixes.adjustments) and not sound(
        stated, style, fixes.overrides, fixes.adjustments
      ):
        fixes = Fixes()
        set_aside.append(statement)
        counts["statements whose fixes were set aside"] += 1
      elif fixes.overrides or fixes.adjustments:
        counts["statements with fixes applied"] += 1
      starts = spans.get(statement, ())
      readings = [(starts[0] if starts else None, stated, fixes)]
      # The statement's other spans (a quarterly report's three months beside
      # its year to date). The fixes were found on the first, so each is tried
      # on the others as a fix is on a filer's other period.
      for start in starts[1:]:
        other = face_lines(model, end, start, statements=(statement,))
        if not other:
          continue
        moves, changes = (
          carried(other, style, fixes.overrides, fixes.adjustments)
          if fixes.overrides or fixes.adjustments
          else ((), ())
        )
        readings.append((start, other, Fixes(tuple(moves), tuple(changes))))
        counts["statements read for a second span"] += 1
      stated_values: list[dict] = []
      for start, read_for, with_fixes in readings:
        period = {
          "period_start": start,
          "period_end": end,
          "months": None if start is None else round((end - start).days / 30.44),
        }
        found, read_lines = standardized(read_for, style, with_fixes)
        unit_id, unit = _unit(read_for, unit_of)
        stated_values.extend(
          {
            "filing": filing,
            **period,
            **{k: v for k, v in value.__dict__.items() if k != "terms"},
            "is_balance": value.row in style.balances,
            "terms": [term for term, _ in value.terms],
            "term_weights": [weight for _, weight in value.terms],
            "unit": unit,
            "unit_id": unit_id,
          }
          for value in found
        )
        sources.extend(
          {
            "filing": filing,
            **period,
            **{
              **source.__dict__,
              "derived_from": list(source.derived_from),
              "facts": list(source.facts),
            },
          }
          for source in read_lines
        )
      if only_a_bottom_line(style.name, statement, stated_values):
        held_back.append(statement)
        counts[f"{style.name}: {statement} statements held back"] += 1
      else:
        values.extend(stated_values)
    filings.append(
      {
        "schema_version": SCHEMA_VERSION,
        "filing": filing,
        "cik": None if cik is None else str(cik),
        "ticker": ticker,
        "form": form,
        "fiscal_year": fiscal.get(rep, (None, None, None))[1],
        "fiscal_period": fiscal.get(rep, (None, None, None))[2],
        "report_id": in_graph.get(rep, (None, None))[0],
        "entity_id": in_graph.get(rep, (None, None))[1],
        "filed": _day(filed.get(rep)),
        "fiscal_year_end": year_end.get(rep) or None,
        "fiscal_year_end_month": cover_month.get(rep),
        "report_date": _day(report_date),
        "period_end": _day(end),
        "shape": shape,
        "style": name,
        "statements": read,
        "fixes_set_aside": set_aside,
        "held_back": held_back,
      }
    )
  return {"filings": filings, "values": values, "sources": sources}, counts


def main() -> None:
  parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n", 1)[0])
  parser.add_argument("corpus", type=Path, help="the file stage_filer_corpus wrote")
  parser.add_argument("out", type=Path, help="the folder to write the tables into")
  parser.add_argument("--fixes", type=Path, help="the folder of fix batches, to apply")
  args = parser.parse_args()
  args.out.mkdir(parents=True, exist_ok=True)
  try:
    kept = read_kept(args.fixes)
  except ValueError as error:
    parser.error(f"--fixes: {error}")
  styles = {name: read_style(name) for name in SHAPES}
  tables, counts = compile_reports(Corpus(args.corpus), styles, kept)
  for label, table in tables.items():
    print(f"wrote {write(args.out, label, table)}: {len(table):,} rows")
  for label, count in sorted(counts.items()):
    print(f"  {count:5d}  {label}")


if __name__ == "__main__":
  main()
