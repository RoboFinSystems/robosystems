"""Compile the staged filer corpus into standardized statements, as Parquet.

Every filing with a filer style is read, placed and rolled up, with the
accepted fixes applied, and written as three tables:

- ``filings``: one row a filing: its shape, the style it was read into (none
  where its shape has no style yet), the statements read, and any statement
  whose fixes were set aside
- ``values``: one row for each row or total of the style that has a standing
  in a statement, in the standardized reading and, where the statement has a
  correcting adjustment, the corrected one: the value, how it was arrived at,
  and for a total the filer states, how the rows compare with it
- ``sources``: one row for each line of the report in each reading: its value,
  the row it went to and the weight it carries there, how it was placed, and
  whether it is as filed, derived or adjusted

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
from datetime import date
from pathlib import Path

import duckdb
import pyarrow as pa

from robosystems.operations.standardization.layers import Fixes, read_fixes
from robosystems.operations.standardization.overrides import sound
from robosystems.operations.standardization.report_lines import face_lines
from robosystems.operations.standardization.shape import shape_of
from robosystems.operations.standardization.standardized import standardized
from robosystems.operations.standardization.styles import read_style
from robosystems.taxonomy.scripts.ask_leftover_lines import SHAPES
from robosystems.taxonomy.scripts.generate_filer_styles import Corpus

STATEMENTS = ("income", "balance", "cashflow")
SCHEMA_VERSION = 1


_TEXT, _NUMBER, _TEXTS = pa.string(), pa.float64(), pa.list_(pa.string())
# table -> its columns in order, with their types.
TABLES: dict[str, pa.Schema] = {
  "filings": pa.schema(
    [
      ("schema_version", pa.int32()),
      ("filing", _TEXT),
      ("cik", _TEXT),
      ("ticker", _TEXT),
      ("report_date", pa.date32()),
      ("period_end", pa.date32()),
      ("shape", _TEXT),
      ("style", _TEXT),
      ("statements", _TEXTS),
      ("fixes_set_aside", _TEXTS),
    ]
  ),
  "values": pa.schema(
    [
      ("filing", _TEXT),
      ("statement", _TEXT),
      ("reading", _TEXT),
      ("row", _TEXT),
      ("is_total", pa.bool_()),
      ("value", _NUMBER),
      ("how", _TEXT),
      ("check", _TEXT),
      ("reason", _TEXT),
      ("unsure", _NUMBER),
      ("parts", pa.int32()),
    ]
  ),
  "sources": pa.schema(
    [
      ("filing", _TEXT),
      ("statement", _TEXT),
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
    ]
  ),
}


def _day(value: object) -> date | None:
  if value is None or isinstance(value, date):
    return value
  return date.fromisoformat(str(value)[:10])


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


def main() -> None:
  parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n", 1)[0])
  parser.add_argument("corpus", type=Path, help="the file stage_filer_corpus wrote")
  parser.add_argument("out", type=Path, help="the folder to write the tables into")
  parser.add_argument("--fixes", type=Path, help="the folder of fix batches, to apply")
  args = parser.parse_args()
  args.out.mkdir(parents=True, exist_ok=True)
  style_for = {shape: name for name, shape in SHAPES.items()}
  styles = {name: read_style(name) for name in SHAPES}
  kept = {name: read_fixes(args.fixes, name) for name in SHAPES} if args.fixes else {}
  corpus = Corpus(args.corpus)
  about = {
    rep: (accession, report_date, ticker, cik)
    for rep, accession, report_date, ticker, cik in corpus.con.execute(
      "SELECT rep, accession_number, report_date, ticker, cik FROM rep"
    ).fetchall()
  }
  filings: list[dict] = []
  values: list[dict] = []
  sources: list[dict] = []
  counts: Counter[str] = Counter()
  for rep, model, end in corpus.models():
    lines = face_lines(model, end)
    shape = shape_of(lines)
    name = style_for.get(shape)
    filing, report_date, ticker, cik = about[rep]
    read = [s for s in STATEMENTS if any(line.statement == s for line in lines)]
    set_aside: list[str] = []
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
      found, read_lines = standardized(stated, style, fixes)
      values.extend({"filing": filing, **value.__dict__} for value in found)
      sources.extend(
        {
          "filing": filing,
          **{**source.__dict__, "derived_from": list(source.derived_from)},
        }
        for source in read_lines
      )
    filings.append(
      {
        "schema_version": SCHEMA_VERSION,
        "filing": filing,
        "cik": None if cik is None else str(cik),
        "ticker": ticker,
        "report_date": _day(report_date),
        "period_end": _day(end),
        "shape": shape,
        "style": name,
        "statements": read,
        "fixes_set_aside": set_aside,
      }
    )
  for label, table in (("filings", filings), ("values", values), ("sources", sources)):
    print(f"wrote {write(args.out, label, table)}: {len(table):,} rows")
  for label, count in sorted(counts.items()):
    print(f"  {count:5d}  {label}")


if __name__ == "__main__":
  main()
