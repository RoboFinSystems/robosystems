"""Stage the face statements of one form and fiscal year from the SEC graph's
tables, as Parquet, into a DuckDB file.

The tables are read in any of three layouts. The export (``icebug-disk/`` on
the ``robosystems/sec-xbrl-knowledge-graphs`` dataset) is one Parquet file a
node table and, for each relationship, a row pointer file and a target file in
compressed-sparse-row form: a source node's targets are ``indices[indptr[i] :
indptr[i + 1]]``, and a node's offset is its row number in its table. The
process stage's own output is ``nodes/<Table>`` and ``relationships/<NAME>`` as
Parquet, one file or a folder of part files, a relationship a row of ``from``
and ``to`` identifiers. The pipeline's staging database is one DuckDB file, a
table a node type and a table a relationship, already deduplicated: what a run
inside the pipeline reads. Whichever it is, this reads only what the face
statements need: each report's statement structures (every one the filing
calls a statement; the reader decides from its title which is the income
statement), their presentation and calculation arcs, the facts in them with
their periods and single dimensions, and the labels of the elements on them.

    uv run python -m robosystems.taxonomy.scripts.stage_filer_corpus \\
        data/downloads/huggingface/icebug-disk data/filer-corpus.duckdb \\
        [--form 10-Q] [--fiscal-year 2025]

One form and one fiscal year a file. Each report keeps the form, fiscal year
and fiscal period it names for itself, the day it was filed, its own and its
filer's identifiers in the graph, and where the filer's fiscal year ends two
ways: the month the report's own cover page gives
(``Report.fiscal_year_end_month``), and the month and day the graph holds for
the filer (``Entity.fiscal_year_end``, four digits, the filer's latest); each
fact keeps its identifier and its unit too.

Its one reader is ``generate_filer_styles``.
"""

from __future__ import annotations

import argparse
import shutil
from collections.abc import Sequence
from pathlib import Path

import duckdb

_LABEL = "http://www.xbrl.org/2003/role/label"
# A part file's place in the order its filings were filed.
_FILED_IN = r"regexp_extract(filename, 'filed=(\d{4}-Q\d)', 1) || '/' || filename"
_DOCUMENTATION = "http://www.xbrl.org/2003/role/documentation"


class _Icebug:
  """The export's layout: a node's key is its row number in its table, and a
  relationship is a row-pointer file and a target file."""

  def __init__(self, folder: Path) -> None:
    self.folder = folder

  def has(self, edge: str) -> bool:
    return (self.folder / f"indptr_{edge}.parquet").exists()

  def node(self, table: str, columns: str, where: str = "true") -> str:
    return (
      f"(SELECT file_row_number AS off, {columns} FROM read_parquet("
      f"'{self.folder}/nodes_{table}.parquet', file_row_number=true) WHERE {where})"
    )

  def _ptr(self, edge: str) -> str:
    return (
      "(SELECT file_row_number AS src, ptr AS lo, "
      "lead(ptr) OVER (ORDER BY file_row_number) AS hi FROM read_parquet("
      f"'{self.folder}/indptr_{edge}.parquet', file_row_number=true))"
    )

  def _idx(self, edge: str) -> str:
    return (
      "(SELECT file_row_number AS pos, target AS dst FROM read_parquet("
      f"'{self.folder}/indices_{edge}.parquet', file_row_number=true))"
    )

  def many(self, edge: str, source: str, key: str) -> str:
    return (
      f"{source} s JOIN {self._ptr(edge)} p ON p.src = s.{key} "
      f"JOIN {self._idx(edge)} i ON i.pos >= p.lo AND i.pos < p.hi"
    )

  def one(self, edge: str, key: str, alias: str) -> str:
    # Only where the first target starts is needed, so the row pointers are
    # read as they are: working out where each source's targets end means a
    # window over every source of the corpus.
    first = (
      "(SELECT file_row_number AS src, ptr AS lo FROM read_parquet("
      f"'{self.folder}/indptr_{edge}.parquet', file_row_number=true))"
    )
    return (
      f"JOIN {first} p{alias} ON p{alias}.src = {key} "
      f"JOIN {self._idx(edge)} x{alias} ON x{alias}.pos = p{alias}.lo"
    )


class _Tables:
  """The process stage's layout: ``nodes/<Table>`` and ``relationships/<NAME>``
  as one Parquet file or a folder of part files, a node keyed by its
  identifier and a relationship a row of ``from`` and ``to``.

  Part files are written a batch at a time and deduplicated only at staging,
  so a shared node (an element, a period) and a filing processed twice appear
  more than once: every node is read once by identifier, every relationship
  once by its two ends.
  """

  def __init__(self, folder: Path) -> None:
    self.folder = folder

  def has(self, edge: str) -> bool:
    single = self.folder / "relationships" / f"{edge}.parquet"
    return single.exists() or (self.folder / "relationships" / edge).is_dir()

  def _files(self, kind: str, name: str, *, named: bool = False) -> str:
    single = self.folder / kind / f"{name}.parquet"
    found = [single] if single.exists() else []
    found += sorted((self.folder / kind / name).glob("*.parquet"))
    if not found:
      raise FileNotFoundError(f"no {kind}/{name} table under {self.folder}")
    listed = ", ".join("'" + str(path).replace("'", "''") + "'" for path in found)
    return f"read_parquet([{listed}], union_by_name=true{', filename=true' if named else ''})"

  def node(self, table: str, columns: str, where: str = "true") -> str:
    # A filer is written once a filing, with what it said of itself then (its
    # fiscal year end among it). What its latest filing says is taken, by the
    # quarter it was filed in and then the file, as staging takes it.
    latest = table == "Entity"

    def one(column: str) -> str:
      return f"arg_max({column}, {_FILED_IN})" if latest else f"any_value({column})"

    kept = "".join(
      f", {one(column.strip())} AS {column.strip()}"
      for column in columns.split(",")
      if column.strip() != "identifier"
    )
    return (
      f"(SELECT * FROM (SELECT identifier AS off, identifier{kept} "
      f"FROM {self._files('nodes', table, named=latest)} GROUP BY identifier) "
      f"WHERE {where})"
    )

  def _edge(self, edge: str) -> str:
    return (
      '(SELECT DISTINCT "from" AS src, "to" AS dst '
      f"FROM {self._files('relationships', edge)})"
    )

  def many(self, edge: str, source: str, key: str) -> str:
    return f"{source} s JOIN {self._edge(edge)} i ON i.src = s.{key}"

  def one(self, edge: str, key: str, alias: str) -> str:
    return f"JOIN {self._edge(edge)} x{alias} ON x{alias}.src = {key}"


class _Staging:
  """The pipeline's staging database: one DuckDB file, a table a node type
  and a table a relationship (``src`` and ``dst``), already deduplicated. It
  is written every day and published inside the system, so it is what a run
  in the pipeline reads."""

  # Every table the stager reads but the units, which a file may lack.
  REQUIRED = frozenset(
    {
      "Association",
      "Dimension",
      "Element",
      "Entity",
      "Fact",
      "FactSet",
      "Label",
      "Period",
      "Report",
      "Structure",
      "ASSOCIATION_HAS_FROM_ELEMENT",
      "ASSOCIATION_HAS_TO_ELEMENT",
      "ELEMENT_HAS_LABEL",
      "ENTITY_HAS_REPORT",
      "FACT_HAS_DIMENSION",
      "FACT_HAS_ELEMENT",
      "FACT_HAS_PERIOD",
      "FACT_SET_CONTAINS_FACT",
      "REPORT_HAS_FACT_SET",
      "STRUCTURE_HAS_ASSOCIATION",
      "STRUCTURE_HAS_FACT_SET",
    }
  )

  def __init__(self, path: Path) -> None:
    self.path = path
    self.tables: set[str] = set()

  def prepare(self, con: duckdb.DuckDBPyConnection) -> None:
    at = str(self.path).replace("'", "''")
    try:
      con.execute(f"ATTACH '{at}' AS graph (READ_ONLY)")
    except duckdb.Error as error:
      raise FileNotFoundError(
        f"{self.path} is not a staging database this DuckDB can read: {error}"
      ) from error
    self.tables = {
      row[0]
      for row in con.execute(
        "SELECT table_name FROM information_schema.tables WHERE table_catalog = 'graph'"
      ).fetchall()
    }
    missing = sorted(self.REQUIRED - self.tables)
    if missing:
      raise FileNotFoundError(f"{self.path} has no table {', '.join(missing)}")
    # The joins take a node's identifier as its key, so a report or a filer
    # held twice would count its facts twice.
    for table in ("Report", "Entity"):
      rows, distinct = con.execute(
        f'SELECT count(*), count(DISTINCT identifier) FROM graph."{table}"'
      ).fetchone() or (0, 0)
      if rows != distinct:
        raise ValueError(
          f"{self.path} holds {rows - distinct} repeated {table} identifiers"
        )

  def has(self, edge: str) -> bool:
    return edge in self.tables and (edge != "FACT_HAS_UNIT" or "Unit" in self.tables)

  def node(self, table: str, columns: str, where: str = "true") -> str:
    return (
      f'(SELECT * FROM (SELECT identifier AS off, {columns} FROM graph."{table}") '
      f"WHERE {where})"
    )

  def many(self, edge: str, source: str, key: str) -> str:
    return f'{source} s JOIN graph."{edge}" i ON i.src = s.{key}'

  def one(self, edge: str, key: str, alias: str) -> str:
    return f'JOIN graph."{edge}" x{alias} ON x{alias}.src = {key}'


def layout_of(folder: Path) -> _Icebug | _Tables | _Staging:
  """Which of the three layouts a path holds."""
  if folder.is_file():
    return _Staging(folder)
  if (folder / "nodes_Report.parquet").exists():
    return _Icebug(folder)
  if (folder / "nodes").is_dir():
    return _Tables(folder)
  raise FileNotFoundError(f"{folder} holds no layout of the graph's tables")


def stage(
  parquet: Path,
  out: Path,
  form: str | Sequence[str],
  fiscal_year: int | None = None,
  *,
  memory_limit: str | None = None,
  threads: int | None = None,
) -> dict[str, int]:
  """Build the staged tables in ``out``; returns each table's row count.

  One form or several, and one fiscal year or, with none given, every report
  of those forms whatever year it names for itself (or names none)."""
  source = layout_of(parquet)
  forms = [form] if isinstance(form, str) else list(form)
  listed = ", ".join("'" + name.replace("'", "''") + "'" for name in forms)
  wanted = f"form IN ({listed})"
  if fiscal_year is not None:
    wanted += f" AND fiscal_year_focus = {int(fiscal_year)}"
  node, many, one = source.node, source.many, source.one

  steps: list[tuple[str, str]] = [
    (
      "rep",
      f"""SELECT r.off AS rep, r.accession_number, r.report_date, e.ticker, e.cik,
                 r.form, r.fiscal_year_focus AS fiscal_year,
                 r.fiscal_period_focus AS fiscal_period, r.filing_date,
                 r.identifier AS report_id, e.identifier AS entity_id,
                 e.fiscal_year_end, r.fiscal_year_end_month
          FROM {node("Report", "identifier, accession_number, report_date, filing_date, form, fiscal_year_focus, fiscal_period_focus, fiscal_year_end_month", wanted)} r
          JOIN (SELECT s.off AS ent, i.dst AS rep
                FROM {many("ENTITY_HAS_REPORT", node("Entity", "cik"), "off")}) er
            ON er.rep = r.off
          JOIN {node("Entity", "identifier, ticker, cik, fiscal_year_end")} e
            ON e.off = er.ent""",
    ),
    (
      "sstruct",
      f"""SELECT f.rep, x.struct, x.definition, f.fs
          FROM (SELECT s.rep, i.dst AS fs FROM {many("REPORT_HAS_FACT_SET", "rep", "rep")}) f
          -- A set a report was filed with, never one derived from it: a
          -- standardized statement hangs off the same report, on a structure
          -- of the same type, and read here it would be standardized again.
          JOIN {node("FactSet", "factset_type", "factset_type NOT IN ('standardized', 'corrected')")} k
            ON k.off = f.fs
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
      # A filer can define an element of its own one way in one report and
      # another in the next. One definition is taken whole, the same one every
      # time; one that is an amount first, or the line would be dropped.
      f"""SELECT qname, is_abstract, d.item_type, d.balance, d.period_type FROM (
          SELECT e.qname, bool_or(e.is_abstract) AS is_abstract,
                 arg_max(
                   struct_pack(item_type := e.item_type, balance := e.balance,
                               period_type := e.period_type),
                   struct_pack(
                     a := coalesce(e.item_type LIKE '%monetaryItemType', false),
                     b := coalesce(e.item_type, ''), c := coalesce(e.balance, ''),
                     d := coalesce(e.period_type, ''))) AS d
          FROM {node("Element", "qname, is_abstract, item_type, balance, period_type")} e
          WHERE e.qname IN (SELECT from_q FROM arcs UNION SELECT to_q FROM arcs)
          GROUP BY e.qname)""",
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
    if memory_limit:
      con.execute(f"SET memory_limit = '{memory_limit}'")
    if threads:
      con.execute(f"SET threads = {int(threads)}")
    if isinstance(source, _Staging):
      source.prepare(con)
    for name, sql in steps:
      con.execute(f"CREATE OR REPLACE TABLE {name} AS {sql}")
      row = con.execute(f"SELECT count(*) FROM {name}").fetchone()
      counts[name] = int(row[0]) if row else 0
    # Each staged fact's identifier in the graph, read once the facts are
    # chosen: a column of strings over every fact of the corpus is costly to
    # carry through the joins above, and cheap to look up for the few kept.
    con.execute(
      f"""CREATE OR REPLACE TEMP TABLE fact_ids AS
          SELECT n.off AS fact, n.identifier AS fact_id
          FROM {node("Fact", "identifier")} n
          WHERE n.off IN (SELECT DISTINCT fact FROM facts)"""
    )
    con.execute("ALTER TABLE facts ADD COLUMN fact_id VARCHAR")
    con.execute(
      "UPDATE facts SET fact_id = i.fact_id FROM fact_ids i WHERE i.fact = facts.fact"
    )
    # And its unit, the same way: a statement's standardized values are in
    # the currency its facts are stated in. Left empty where the tables given
    # do not include units (a copy of the export without them).
    con.execute("ALTER TABLE facts ADD COLUMN unit_id VARCHAR")
    con.execute("ALTER TABLE facts ADD COLUMN unit VARCHAR")
    if source.has("FACT_HAS_UNIT"):
      con.execute(
        f"""CREATE OR REPLACE TEMP TABLE fact_units AS
            SELECT f.fact, u.identifier AS unit_id, u.value AS unit
            FROM (SELECT DISTINCT fact FROM facts) f
            {one("FACT_HAS_UNIT", "f.fact", "u")}
            JOIN {node("Unit", "identifier, value")} u ON u.off = xu.dst"""
      )
      con.execute(
        "UPDATE facts SET unit_id = u.unit_id, unit = u.unit "
        "FROM fact_units u WHERE u.fact = facts.fact"
      )
  return counts


# A corpus's tables and what says which part a row of each is in: its report,
# or for a table of elements and members, whatever names them there.
_SPLIT = {
  "rep": "SELECT t.*, p.part FROM rep t JOIN parts p USING (rep)",
  "sstruct": "SELECT t.*, p.part FROM sstruct t JOIN parts p USING (rep)",
  "arcs": "SELECT t.*, p.part FROM arcs t JOIN parts p USING (rep)",
  "facts": "SELECT t.*, p.part FROM facts t JOIN parts p USING (rep)",
  "fdims": """SELECT t.*, f.part FROM fdims t JOIN (
                SELECT DISTINCT f.fact, p.part FROM facts f JOIN parts p USING (rep)
                WHERE f.dimension_count = 1) f USING (fact)""",
  "els": """SELECT t.*, a.part FROM els t JOIN (
              SELECT from_q AS qname, p.part FROM arcs a JOIN parts p USING (rep)
              UNION SELECT to_q, p.part FROM arcs a JOIN parts p USING (rep)
            ) a USING (qname)""",
}


def split(
  corpus: Path,
  out: Path,
  size: int,
  *,
  memory_limit: str | None = None,
  threads: int | None = None,
) -> list[Path]:
  """A staged corpus as folders of at most ``size`` reports each, which
  ``Corpus`` reads as it reads the whole. Each part holds what its reports
  need and nothing else, so a reader of one does not search the rest. The
  documentation texts, which only the style generator reads, are left out."""
  con = duckdb.connect(str(corpus))
  try:
    con.execute("SET preserve_insertion_order = false")
    if memory_limit:
      con.execute(f"SET memory_limit = '{memory_limit}'")
    if threads:
      con.execute(f"SET threads = {int(threads)}")
    con.execute(
      "CREATE OR REPLACE TEMP TABLE parts AS SELECT rep, "
      f"CAST((row_number() OVER (ORDER BY rep) - 1) // {int(size)} AS INTEGER) AS part "
      "FROM rep"
    )
    parts = [
      row[0]
      for row in con.execute("SELECT DISTINCT part FROM parts ORDER BY 1").fetchall()
    ]
    folders = [out / f"{part:04d}" for part in parts]
    for folder in folders:
      folder.mkdir(parents=True)
    for table, sql in _SPLIT.items():
      # Written to every part in one pass, a folder a part, and each folder
      # then moved to its part: nothing is sorted and nothing read twice.
      whole = out / table
      at = whole.as_posix().replace("'", "''")
      con.execute(f"COPY ({sql}) TO '{at}' (FORMAT parquet, PARTITION_BY (part))")
      for part, folder in zip(parts, folders, strict=True):
        written = whole / f"part={part}"
        if written.is_dir():
          written.rename(folder / table)
          continue
        # No row of this table is this part's: the table is still there.
        (folder / table).mkdir()
        empty = (folder / table / "none.parquet").as_posix().replace("'", "''")
        con.execute(
          f"COPY (SELECT * EXCLUDE (part) FROM ({sql}) LIMIT 0) "
          f"TO '{empty}' (FORMAT parquet)"
        )
      shutil.rmtree(whole, ignore_errors=True)
    return folders
  finally:
    con.close()


def main() -> None:
  parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n", 1)[0])
  parser.add_argument(
    "parquet",
    type=Path,
    help="the export's icebug-disk folder, the process stage's folder, "
    "or the staging DuckDB file",
  )
  parser.add_argument("out", type=Path, help="the DuckDB file to write")
  parser.add_argument("--form", default="10-K")
  parser.add_argument("--fiscal-year", type=int, default=2025)
  args = parser.parse_args()
  for table, rows in stage(args.parquet, args.out, args.form, args.fiscal_year).items():
    print(f"{table}: {rows:,} rows")


if __name__ == "__main__":
  main()
