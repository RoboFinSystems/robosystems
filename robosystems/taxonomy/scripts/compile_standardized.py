"""Compile the staged filer corpus into standardized statements, as Parquet.

Every filing with a filer style is read, placed and rolled up, with the
accepted fixes applied, and written as three tables:

- ``filings``: one row a filing: its shape, the style it was read into (none
  where its shape has no style yet), and the statements read
- ``values``: one row for each row or total of the style that has a standing
  in a statement, in the standardized reading and, where the statement has a
  correcting adjustment, the corrected one: the value, how it was arrived at,
  and for a total the filer states, how the rows compare with it
- ``sources``: one row for each line of the report in each reading: its value,
  the row it went to and the weight it carries there, how it was placed, and
  whether it is as filed, derived or adjusted

The tables read in DuckDB as they are::

    SELECT ticker, value FROM 'out/values.parquet' JOIN 'out/filings.parquet'
    USING (filing) WHERE row = 'rs-gaap:Revenues' AND reading = 'standardized'

Usage:
    uv run python -m robosystems.taxonomy.scripts.compile_standardized \\
        data/filer-corpus.duckdb data/standardized \\
        [--fixes data/standardization-fixes]
"""

from __future__ import annotations

import argparse
from collections import Counter
from pathlib import Path

import duckdb
import pandas as pd

from robosystems.operations.standardization.layers import Fixes, read_fixes
from robosystems.operations.standardization.report_lines import face_lines
from robosystems.operations.standardization.shape import shape_of
from robosystems.operations.standardization.standardized import standardized
from robosystems.operations.standardization.styles import read_style
from robosystems.taxonomy.scripts.ask_leftover_lines import SHAPES
from robosystems.taxonomy.scripts.generate_filer_styles import Corpus

STATEMENTS = ("income", "balance", "cashflow")
SCHEMA_VERSION = 1


def write(folder: Path, name: str, rows: list[dict]) -> Path:
  """One table as Parquet, written beside its final name and moved into place."""
  path = folder / f"{name}.parquet"
  partial = folder / f"{name}.parquet.partial"
  frame = pd.DataFrame(rows)
  con = duckdb.connect()
  con.register("frame", frame)
  con.execute(f"COPY frame TO '{partial.as_posix()}' (FORMAT parquet)")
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
    filings.append(
      {
        "schema_version": SCHEMA_VERSION,
        "filing": filing,
        "cik": cik,
        "ticker": ticker,
        "report_date": report_date,
        "period_end": end,
        "shape": shape,
        "style": name,
        "statements": read,
      }
    )
    counts[f"{shape}: {'read into ' + name if name else 'no style yet'}"] += 1
    if name is None:
      continue
    style = styles[name]
    for statement in read:
      if not style.rows.get(statement):
        continue
      stated = [line for line in lines if line.statement == statement]
      fixes = kept.get(name, {}).get((filing, statement), Fixes())
      rows, lines_read = standardized(stated, style, fixes)
      values.extend({"filing": filing, **row.__dict__} for row in rows)
      sources.extend(
        {"filing": filing, **{**line.__dict__, "derived_from": list(line.derived_from)}}
        for line in lines_read
      )
  for label, rows in (("filings", filings), ("values", values), ("sources", sources)):
    print(f"wrote {write(args.out, label, rows)}: {len(rows):,} rows")
  for label, count in sorted(counts.items()):
    print(f"  {count:5d}  {label}")


if __name__ == "__main__":
  main()
