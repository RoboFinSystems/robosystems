"""Stage the face statements of one form and fiscal year from the public SEC
graph's Parquet export into a DuckDB file.

The export (``icebug-disk/`` on the ``robosystems/sec-xbrl-knowledge-graphs``
dataset) is one Parquet file a node table and, for each relationship, a row
pointer file and a target file in compressed-sparse-row form: a source node's
targets are ``indices[indptr[i] : indptr[i + 1]]``, and a node's offset is its
row number in its table. This reads only what the face statements need: each
report's statement structures (every one the filing calls a statement; the
reader decides from its title which is the income statement), their presentation and calculation arcs, the
facts in them with their periods and single dimensions, and the labels of the
elements on them.

    uv run python -m robosystems.taxonomy.scripts.stage_filer_corpus \\
        data/downloads/huggingface/icebug-disk data/filer-corpus.duckdb \\
        [--form 10-Q] [--fiscal-year 2025]

One form and one fiscal year a file. Each report keeps the form, fiscal year
and fiscal period it names for itself, and the day it was filed.

Its one reader is ``generate_filer_styles``.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

_LABEL = "http://www.xbrl.org/2003/role/label"
_DOCUMENTATION = "http://www.xbrl.org/2003/role/documentation"


def stage(parquet: Path, out: Path, form: str, fiscal_year: int) -> dict[str, int]:
  """Build the staged tables in ``out``; returns each table's row count."""

  def node(table: str, columns: str, where: str = "true") -> str:
    return (
      f"(SELECT file_row_number AS off, {columns} FROM read_parquet("
      f"'{parquet}/nodes_{table}.parquet', file_row_number=true) WHERE {where})"
    )

  def ptr(edge: str) -> str:
    return (
      "(SELECT file_row_number AS src, ptr AS lo, "
      "lead(ptr) OVER (ORDER BY file_row_number) AS hi FROM read_parquet("
      f"'{parquet}/indptr_{edge}.parquet', file_row_number=true))"
    )

  def idx(edge: str) -> str:
    return (
      "(SELECT file_row_number AS pos, target AS dst FROM read_parquet("
      f"'{parquet}/indices_{edge}.parquet', file_row_number=true))"
    )

  def many(edge: str, source: str, key: str) -> str:
    """Each row of ``source`` joined to every target of its ``key`` node."""
    return (
      f"{source} s JOIN {ptr(edge)} p ON p.src = s.{key} "
      f"JOIN {idx(edge)} i ON i.pos >= p.lo AND i.pos < p.hi"
    )

  def one(edge: str, key: str, alias: str) -> str:
    """The single target of an edge every source has exactly one of."""
    return (
      f"JOIN {ptr(edge)} p{alias} ON p{alias}.src = {key} "
      f"JOIN {idx(edge)} x{alias} ON x{alias}.pos = p{alias}.lo"
    )

  steps: list[tuple[str, str]] = [
    (
      "rep",
      f"""SELECT r.off AS rep, r.accession_number, r.report_date, e.ticker, e.cik,
                 r.form, r.fiscal_year_focus AS fiscal_year,
                 r.fiscal_period_focus AS fiscal_period, r.filing_date
          FROM {node("Report", "accession_number, report_date, filing_date, form, fiscal_year_focus, fiscal_period_focus", f"form = '{form}' AND fiscal_year_focus = {fiscal_year}")} r
          JOIN (SELECT s.off AS ent, i.dst AS rep
                FROM {many("ENTITY_HAS_REPORT", node("Entity", "cik"), "off")}) er
            ON er.rep = r.off
          JOIN {node("Entity", "ticker, cik")} e ON e.off = er.ent""",
    ),
    (
      "sstruct",
      f"""SELECT f.rep, x.struct, x.definition, f.fs
          FROM (SELECT s.rep, i.dst AS fs FROM {many("REPORT_HAS_FACT_SET", "rep", "rep")}) f
          JOIN (SELECT s.off AS struct, s.definition, i.dst AS fs
                FROM {many("STRUCTURE_HAS_FACT_SET", node("Structure", "definition, type", "type = 'Statement'"), "off")}) x
            USING (fs)""",
    ),
    (
      "arcs",
      f"""SELECT sa.rep, sa.struct, a.association_type AS kind, a.order_value,
                 a.weight, a.preferred_label, ef.qname AS from_q, et.qname AS to_q
          FROM (SELECT DISTINCT s.rep, s.struct, i.dst AS assoc
                FROM {many("STRUCTURE_HAS_ASSOCIATION", "(SELECT DISTINCT rep, struct FROM sstruct)", "struct")}) sa
          JOIN {node("Association", "association_type, order_value, weight, preferred_label", "association_type IN ('Presentation', 'Calculation')")} a
            ON a.off = sa.assoc
          {one("ASSOCIATION_HAS_FROM_ELEMENT", "sa.assoc", "f")}
          {one("ASSOCIATION_HAS_TO_ELEMENT", "sa.assoc", "t")}
          JOIN {node("Element", "qname")} ef ON ef.off = xf.dst
          JOIN {node("Element", "qname")} et ON et.off = xt.dst""",
    ),
    (
      "els",
      f"""SELECT e.qname, bool_or(e.is_abstract) AS is_abstract,
                 any_value(e.item_type) AS item_type, any_value(e.balance) AS balance,
                 any_value(e.period_type) AS period_type
          FROM {node("Element", "qname, is_abstract, item_type, balance, period_type")} e
          WHERE e.qname IN (SELECT from_q FROM arcs UNION SELECT to_q FROM arcs)
          GROUP BY e.qname""",
    ),
    (
      "facts",
      f"""SELECT sf.rep, sf.struct, sf.fact, el.qname, f.numeric_value, f.decimals,
                 f.dimension_count, pd.period_type, pd.start_date, pd.end_date
          FROM (SELECT DISTINCT s.rep, s.struct, i.dst AS fact
                FROM {many("FACT_SET_CONTAINS_FACT", "sstruct", "fs")}) sf
          JOIN {node("Fact", "numeric_value, decimals, dimension_count")} f
            ON f.off = sf.fact AND f.numeric_value IS NOT NULL
           AND NOT isnan(f.numeric_value) AND f.dimension_count <= 1
          {one("FACT_HAS_ELEMENT", "sf.fact", "e")}
          JOIN {node("Element", "qname")} el ON el.off = xe.dst
          {one("FACT_HAS_PERIOD", "sf.fact", "p")}
          JOIN {node("Period", "period_type, start_date, end_date")} pd ON pd.off = xp.dst""",
    ),
    (
      "fdims",
      f"""SELECT f.fact, d.axis, d.member
          FROM (SELECT DISTINCT fact FROM facts WHERE dimension_count = 1) f
          {one("FACT_HAS_DIMENSION", "f.fact", "d")}
          JOIN {node("Dimension", "axis, member")} d ON d.off = xd.dst""",
    ),
    (
      "texts",
      f"""SELECT qname, role, arg_max(value, n) AS value
          FROM (SELECT e.qname, l.type AS role, l.value, count(*) AS n
                FROM (SELECT s.qname, i.dst AS label
                      FROM {many("ELEMENT_HAS_LABEL", node("Element", "qname", "qname IN (SELECT qname FROM els) AND qname LIKE 'us-gaap:%'"), "off")}) e
                JOIN {node("Label", "value, type", f"type IN ('{_LABEL}', '{_DOCUMENTATION}')")} l
                  ON l.off = e.label
                GROUP BY ALL)
          GROUP BY qname, role""",
    ),
  ]
  counts: dict[str, int] = {}
  with duckdb.connect(str(out)) as con:
    con.execute("SET preserve_insertion_order = false")
    for name, sql in steps:
      con.execute(f"CREATE OR REPLACE TABLE {name} AS {sql}")
      row = con.execute(f"SELECT count(*) FROM {name}").fetchone()
      counts[name] = int(row[0]) if row else 0
  return counts


def main() -> None:
  parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n", 1)[0])
  parser.add_argument("parquet", type=Path, help="the export's icebug-disk folder")
  parser.add_argument("out", type=Path, help="the DuckDB file to write")
  parser.add_argument("--form", default="10-K")
  parser.add_argument("--fiscal-year", type=int, default=2025)
  args = parser.parse_args()
  for table, rows in stage(args.parquet, args.out, args.form, args.fiscal_year).items():
    print(f"{table}: {rows:,} rows")


if __name__ == "__main__":
  main()
