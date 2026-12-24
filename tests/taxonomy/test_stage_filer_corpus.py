"""The stager reads the graph's tables in either layout and stages the same
rows from both: the public export's, and the process stage's part files."""

import shutil

import duckdb
import pytest
from xbrlkit.serialize.lpg import GraphTables, write_icebug, write_parquet

from robosystems.taxonomy.scripts.stage_filer_corpus import layout_of, split, stage

pytestmark = pytest.mark.unit

ACCESSION = "0000000000-25-000001"
SHEET = "0000002 - Statement - Consolidated Balance Sheets"
STYLE_SHEET = "BSC-CORP - Statement - Balance sheet"


def _tables() -> GraphTables:
  """One fictional filer's quarterly report: a balance sheet of two lines, one
  of them also stated by member, and a second report of another form."""

  def element(qname: str, abstract: bool = False) -> dict:
    return {
      "identifier": f"el-{qname}",
      "qname": qname,
      "name": qname.split(":")[1],
      "is_abstract": abstract,
      "item_type": "monetaryItemType",
      "balance": "debit",
      "period_type": "instant",
    }

  def report(identifier: str, accession: str, form: str) -> dict:
    return {
      "identifier": identifier,
      "accession_number": accession,
      "form": form,
      "filing_date": "2025-11-04",
      "report_date": "2025-09-30",
      "fiscal_year_focus": 2025,
      "fiscal_period_focus": "Q3",
      "fiscal_year_end_month": 12,
    }

  def fact(identifier: str, value: float, dimensions: int = 0) -> dict:
    return {
      "identifier": identifier,
      "numeric_value": value,
      "decimals": "-3",
      "dimension_count": dimensions,
    }

  def arc(identifier: str, kind: str, order: float, weight: float | None) -> dict:
    return {
      "identifier": identifier,
      "association_type": kind,
      "order_value": order,
      "weight": weight,
    }

  def edges(*pairs: tuple[str, str]) -> list[dict]:
    return [{"from": start, "to": end} for start, end in pairs]

  tables = GraphTables()
  tables.nodes.update(
    {
      "Entity": [
        {
          "identifier": "ent",
          "cik": "0000000001",
          "ticker": "FCTN",
          "fiscal_year_end": "1231",
        }
      ],
      "Report": [report("rep", ACCESSION, "10-Q"), report("other", "0-25-2", "8-K")],
      "Structure": [
        {"identifier": "st", "definition": SHEET, "type": "Statement"},
        # A style's statement, as the standardization writes one.
        {"identifier": "st-style", "definition": STYLE_SHEET, "type": "Statement"},
      ],
      "FactSet": [
        {"identifier": "fs", "factset_type": "report"},
        # The same report's standardized statement: derived, never filed.
        {"identifier": "fs-derived", "factset_type": "standardized"},
      ],
      "Element": [
        element("x:Abstract", abstract=True),
        element("us-gaap:Cash"),
        element("us-gaap:Assets"),
      ],
      "Period": [
        {
          "identifier": "now",
          "period_type": "instant",
          "start_date": None,
          "end_date": "2025-09-30",
        }
      ],
      "Fact": [
        fact("f-cash", 60_100.0),
        fact("f-assets", 100_400.0),
        fact("f-m", 9.0, 1),
      ],
      "Dimension": [{"identifier": "dim", "axis": "x:SiteAxis", "member": "x:North"}],
      "Unit": [{"identifier": "usd", "value": "USD"}],
      "Association": [
        arc("a1", "Presentation", 1.0, None),
        arc("a2", "Presentation", 2.0, None),
        arc("a3", "Calculation", 1.0, 1.0),
      ],
      "Label": [
        {
          "identifier": "lab",
          "value": "Cash",
          "type": "http://www.xbrl.org/2003/role/label",
        }
      ],
    }
  )
  tables.relationships.update(
    {
      "ENTITY_HAS_REPORT": edges(("ent", "rep"), ("ent", "other")),
      "REPORT_HAS_FACT_SET": edges(("rep", "fs"), ("rep", "fs-derived")),
      "STRUCTURE_HAS_FACT_SET": edges(("st", "fs"), ("st-style", "fs-derived")),
      "STRUCTURE_HAS_ASSOCIATION": edges(("st", "a1"), ("st", "a2"), ("st", "a3")),
      "ASSOCIATION_HAS_FROM_ELEMENT": edges(
        ("a1", "el-x:Abstract"), ("a2", "el-x:Abstract"), ("a3", "el-us-gaap:Assets")
      ),
      "ASSOCIATION_HAS_TO_ELEMENT": edges(
        ("a1", "el-us-gaap:Cash"),
        ("a2", "el-us-gaap:Assets"),
        ("a3", "el-us-gaap:Cash"),
      ),
      "FACT_SET_CONTAINS_FACT": edges(
        ("fs", "f-cash"), ("fs", "f-assets"), ("fs", "f-m")
      ),
      "FACT_HAS_ELEMENT": edges(
        ("f-cash", "el-us-gaap:Cash"),
        ("f-assets", "el-us-gaap:Assets"),
        ("f-m", "el-us-gaap:Cash"),
      ),
      "FACT_HAS_PERIOD": edges(("f-cash", "now"), ("f-assets", "now"), ("f-m", "now")),
      "FACT_HAS_DIMENSION": edges(("f-m", "dim")),
      "FACT_HAS_UNIT": edges(("f-cash", "usd"), ("f-assets", "usd"), ("f-m", "usd")),
      "ELEMENT_HAS_LABEL": edges(("el-us-gaap:Cash", "lab")),
    }
  )
  return tables


def _staged(source, out) -> dict[str, list[tuple]]:
  """What was staged, without the keys a layout gives its nodes."""
  stage(source, out, "10-Q", 2025)
  con = duckdb.connect(str(out), read_only=True)
  queries = {
    "rep": "SELECT accession_number, form, fiscal_year, fiscal_period, filing_date, "
    "report_date, ticker, cik, report_id, entity_id, fiscal_year_end, "
    "fiscal_year_end_month FROM rep",
    "sstruct": "SELECT definition FROM sstruct",
    "arcs": "SELECT kind, order_value, weight, from_q, to_q FROM arcs",
    "els": "SELECT qname, is_abstract, item_type, period_type FROM els",
    "facts": "SELECT fact_id, qname, numeric_value, dimension_count, period_type, "
    "end_date, unit_id, unit FROM facts",
    "fdims": "SELECT f.fact_id, d.axis, d.member FROM fdims d JOIN facts f USING (fact)",
    "texts": "SELECT qname, value FROM texts",
  }
  found = {
    name: sorted(con.execute(sql).fetchall(), key=repr) for name, sql in queries.items()
  }
  con.close()
  return found


@pytest.fixture
def layouts(tmp_path):
  tables = _tables()
  export, processed = tmp_path / "export", tmp_path / "processed"
  write_icebug(tables, export)
  write_parquet(tables, processed)
  return export, processed


def test_both_layouts_stage_the_same_rows(layouts, tmp_path):
  export, processed = layouts
  from_export = _staged(export, tmp_path / "a.duckdb")
  from_processed = _staged(processed, tmp_path / "b.duckdb")
  assert from_export == from_processed
  assert from_export["rep"] == [
    (
      ACCESSION,
      "10-Q",
      2025,
      "Q3",
      "2025-11-04",
      "2025-09-30",
      "FCTN",
      "0000000001",
      "rep",
      "ent",
      "1231",
      12,
    )
  ]
  assert [row[0] for row in from_export["facts"]] == ["f-assets", "f-cash", "f-m"]
  assert from_export["fdims"] == [("f-m", "x:SiteAxis", "x:North")]


def test_a_standardized_statement_is_not_read_back_as_a_filed_one(layouts, tmp_path):
  # The report carries its standardized statement too, on a style's structure
  # of the same type; only the statement it was filed with is staged.
  export, processed = layouts
  for layout, name in ((export, "a"), (processed, "b")):
    path = tmp_path / f"{name}.duckdb"
    _staged(layout, path)
    with duckdb.connect(str(path), read_only=True) as con:
      found = con.execute("SELECT DISTINCT definition FROM sstruct").fetchall()
    assert found == [(SHEET,)]


def test_part_files_that_repeat_rows_are_read_once(layouts, tmp_path):
  # The process stage writes a batch a part file and leaves duplicates to
  # staging: a shared element, or a filing processed twice.
  _, processed = layouts
  parts = tmp_path / "parts"
  for kind in ("nodes", "relationships"):
    for table in (processed / kind).glob("*.parquet"):
      folder = parts / kind / table.stem
      folder.mkdir(parents=True)
      shutil.copy(table, folder / "part_a.parquet")
      shutil.copy(table, folder / "part_b.parquet")
  assert _staged(parts, tmp_path / "c.duckdb") == _staged(
    processed, tmp_path / "d.duckdb"
  )


def test_part_files_give_a_filer_what_its_latest_filing_says(layouts, tmp_path):
  # A filer is written once a filing. Its year end moved from June to
  # December, and a later row says nothing at all.
  _, processed = layouts
  parts = tmp_path / "parts"
  shutil.copytree(processed, parts)
  entity = parts / "nodes" / "Entity.parquet"
  folder = parts / "nodes" / "Entity"
  folder.mkdir()
  con = duckdb.connect()
  for quarter, said in (
    ("2025-Q4", "'1231'"),
    ("2025-Q1", "'0630'"),
    ("2026-Q1", "NULL"),
  ):
    con.execute(
      f"COPY (SELECT * REPLACE (CAST({said} AS VARCHAR) AS fiscal_year_end) "
      f"FROM '{entity}') TO '{folder}/filed={quarter}.parquet' (FORMAT parquet)"
    )
  entity.unlink()

  (staged,) = _staged(parts, tmp_path / "c.duckdb")["rep"]

  assert staged[-2:] == ("1231", 12)


def test_a_folder_that_is_neither_layout_is_refused(tmp_path):
  with pytest.raises(FileNotFoundError):
    layout_of(tmp_path)


def test_a_staged_fact_keeps_its_unit(layouts, tmp_path):
  export, _ = layouts
  units = {
    (row[0], row[6], row[7]) for row in _staged(export, tmp_path / "u.duckdb")["facts"]
  }
  assert units == {
    ("f-cash", "usd", "USD"),
    ("f-assets", "usd", "USD"),
    ("f-m", "usd", "USD"),
  }


def test_tables_without_units_stage_with_the_unit_empty(layouts, tmp_path):
  _, processed = layouts
  (processed / "relationships" / "FACT_HAS_UNIT.parquet").unlink()
  facts = _staged(processed, tmp_path / "n.duckdb")["facts"]
  assert len(facts) == 3 and {(row[6], row[7]) for row in facts} == {(None, None)}


def _staging(processed, path, statements=()):
  # One DuckDB file, a table a node type and a relationship as src and dst.
  con = duckdb.connect(str(path))
  for table in (processed / "nodes").glob("*.parquet"):
    con.execute(f"CREATE TABLE \"{table.stem}\" AS SELECT * FROM '{table}'")
  for table in (processed / "relationships").glob("*.parquet"):
    con.execute(
      f'CREATE TABLE "{table.stem}" AS '
      f'SELECT "from" AS src, "to" AS dst FROM \'{table}\''
    )
  for statement in statements:
    con.execute(statement)
  con.close()
  return path


def test_the_staging_database_stages_the_same_rows(layouts, tmp_path):
  export, processed = layouts
  staging = _staging(processed, tmp_path / "sec.duckdb")
  assert _staged(staging, tmp_path / "s.duckdb") == _staged(
    export, tmp_path / "e.duckdb"
  )


def test_a_staging_database_without_units_stages_with_the_unit_empty(layouts, tmp_path):
  _, processed = layouts
  staging = _staging(processed, tmp_path / "sec.duckdb", ['DROP TABLE "FACT_HAS_UNIT"'])
  facts = _staged(staging, tmp_path / "s.duckdb")["facts"]
  assert len(facts) == 3 and {(row[6], row[7]) for row in facts} == {(None, None)}


def test_a_staging_database_missing_a_table_is_refused_by_name(layouts, tmp_path):
  _, processed = layouts
  staging = _staging(processed, tmp_path / "sec.duckdb", ['DROP TABLE "Period"'])
  with pytest.raises(FileNotFoundError, match="Period"):
    _staged(staging, tmp_path / "s.duckdb")


def test_a_staging_database_holding_a_report_twice_is_refused(layouts, tmp_path):
  _, processed = layouts
  staging = _staging(
    processed,
    tmp_path / "sec.duckdb",
    ['INSERT INTO "Report" SELECT * FROM "Report" LIMIT 1'],
  )
  with pytest.raises(ValueError, match="repeated Report"):
    _staged(staging, tmp_path / "s.duckdb")


def test_a_file_that_is_no_database_is_refused(tmp_path):
  other = tmp_path / "notes.txt"
  other.write_text("not a database")
  with pytest.raises(FileNotFoundError, match="not a staging database"):
    _staged(other, tmp_path / "s.duckdb")


def test_a_corpus_split_into_parts_reads_as_the_whole(layouts, tmp_path):
  from robosystems.taxonomy.scripts.generate_filer_styles import Corpus

  _, processed = layouts
  # A second report of the form, on the same elements, with a fact of its own.
  staging = _staging(
    processed,
    tmp_path / "sec.duckdb",
    [
      "INSERT INTO Report BY NAME SELECT * REPLACE ('rep-2' AS identifier, "
      "'0000000000-25-000009' AS accession_number) FROM Report "
      "WHERE identifier = 'rep'",
      "INSERT INTO ENTITY_HAS_REPORT VALUES ('ent', 'rep-2')",
      "INSERT INTO REPORT_HAS_FACT_SET VALUES ('rep-2', 'fs-2')",
      "INSERT INTO FactSet BY NAME SELECT 'fs-2' AS identifier, "
      "'report' AS factset_type",
      "INSERT INTO STRUCTURE_HAS_FACT_SET VALUES ('st', 'fs-2')",
      "INSERT INTO Fact BY NAME SELECT * REPLACE ('f-2' AS identifier) "
      "FROM Fact WHERE identifier = 'f-cash'",
      "INSERT INTO FACT_SET_CONTAINS_FACT VALUES ('fs-2', 'f-2')",
      "INSERT INTO FACT_HAS_ELEMENT VALUES ('f-2', 'el-us-gaap:Cash')",
      "INSERT INTO FACT_HAS_PERIOD VALUES ('f-2', 'now')",
    ],
  )
  corpus = tmp_path / "corpus.duckdb"
  stage(staging, corpus, ["10-Q", "10-K"])

  def read(path) -> dict:
    return {
      rep: (end, sorted(fact.id for fact in model.facts), model)
      for rep, model, end in Corpus(path).models()
    }

  whole = read(corpus)
  folders = split(corpus, tmp_path / "parts", 1)
  parts = [read(folder) for folder in folders]

  assert [sorted(part) for part in parts] == [["rep"], ["rep-2"]]
  for part in parts:
    for rep, (end, facts, model) in part.items():
      assert (end, facts) == whole[rep][:2]
      assert model.networks == whole[rep][2].networks
      assert model.concepts.keys() == whole[rep][2].concepts.keys()
      members = [fact.dims for fact in model.facts if fact.dims]
      assert members == [fact.dims for fact in whole[rep][2].facts if fact.dims]


def test_a_year_left_out_stages_every_report_of_the_forms(layouts, tmp_path):
  _, processed = layouts
  staging = _staging(
    processed,
    tmp_path / "sec.duckdb",
    ["UPDATE Report SET fiscal_year_focus = NULL WHERE identifier = 'rep'"],
  )
  assert stage(staging, tmp_path / "all.duckdb", ("10-K", "10-Q"))["rep"] == 1
  assert stage(staging, tmp_path / "one.duckdb", "10-Q", 2025)["rep"] == 0


@pytest.mark.parametrize("other_first", [True, False])
def test_an_element_defined_two_ways_is_an_amount_every_time(
  layouts, tmp_path, other_first
):
  # A filer's own element, a text in one year's report and an amount in the
  # next: which is met first must not decide whether its line is read.
  _, processed = layouts
  kinds = ["stringItemType", "xbrli:monetaryItemType"]
  if not other_first:
    kinds.reverse()
  staging = _staging(
    processed,
    tmp_path / "sec.duckdb",
    [
      "DELETE FROM Element WHERE qname = 'us-gaap:Cash'",
      *(
        "INSERT INTO Element BY NAME SELECT "
        f"'{identifier}' AS identifier, 'us-gaap:Cash' AS qname, "
        f"false AS is_abstract, '{kind}' AS item_type, "
        # Each with a balance of its own; the text's sorts last.
        f"'{'credit' if 'monetary' in kind else 'debit'}' AS balance"
        for identifier, kind in zip(("el-us-gaap:Cash", "el-again"), kinds, strict=True)
      ),
    ],
  )
  stage(staging, tmp_path / "corpus.duckdb", "10-Q", 2025)
  con = duckdb.connect(str(tmp_path / "corpus.duckdb"), read_only=True)
  found = con.execute(
    "SELECT item_type, balance FROM els WHERE qname = 'us-gaap:Cash'"
  ).fetchall()
  con.close()
  assert found == [("xbrli:monetaryItemType", "credit")]
