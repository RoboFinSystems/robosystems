"""A staging file standardized whole: the filings' statements and the filer's
series are in its own tables afterwards, and nothing filed is touched."""

import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path

import duckdb
import pytest
from xbrlkit.serialize.lpg import ISO_8601_URI, graph_id

import robosystems
from robosystems.adapters.sec.processors.ingestion.standardization import (
  add_tables,
  standardize_staging,
)
from robosystems.operations.standardization.layers import OverrideRecord, write_batch
from robosystems.operations.standardization.types import Override

pytestmark = pytest.mark.unit

YEAR = (date(2025, 1, 1), date(2025, 12, 31))
QUARTER = (date(2025, 1, 1), date(2025, 3, 31))
CONCEPTS = {
  # element: (statement, balance)
  "us-gaap:AssetsCurrent": ("balance", "debit"),
  "us-gaap:AssetsNoncurrent": ("balance", "debit"),
  "us-gaap:Assets": ("balance", "debit"),
  "us-gaap:Revenues": ("income", "credit"),
  "us-gaap:OperatingIncomeLoss": ("income", "credit"),
  "us-gaap:NetIncomeLoss": ("income", "credit"),
}
TITLES = {
  "balance": "0000002 - Statement - Consolidated Balance Sheets",
  "income": "0000004 - Statement - Consolidated Statements of Income",
}


def _period(start: date | None, end: date) -> str:
  span = end.isoformat() if start is None else f"{start.isoformat()}/{end.isoformat()}"
  return graph_id("period", f"{ISO_8601_URI}#{span}")


def _staging(path):
  """One fictional filer's annual report and its first quarterly report, in
  the staging file's tables as they were before a fact had a fiscal period."""
  tables: dict[str, tuple[str, list[tuple]]] = {
    "Entity": (
      "identifier VARCHAR, ticker VARCHAR, cik VARCHAR, fiscal_year_end VARCHAR",
      [],
    ),
    "Report": (
      "identifier VARCHAR, accession_number VARCHAR, report_date VARCHAR, "
      "filing_date VARCHAR, form VARCHAR, fiscal_year_focus BIGINT, "
      "fiscal_period_focus VARCHAR, fiscal_year_end_month INTEGER",
      [],
    ),
    "Structure": ("identifier VARCHAR, definition VARCHAR, type VARCHAR", []),
    "FactSet": ("identifier VARCHAR, factset_type VARCHAR, provenance VARCHAR", []),
    "Element": (
      "identifier VARCHAR, qname VARCHAR, is_abstract BOOLEAN, item_type VARCHAR, "
      "balance VARCHAR, period_type VARCHAR",
      [],
    ),
    "Period": (
      "identifier VARCHAR, period_type VARCHAR, start_date VARCHAR, end_date VARCHAR",
      [],
    ),
    "Fact": (
      "identifier VARCHAR, numeric_value DOUBLE, decimals VARCHAR, "
      "dimension_count BIGINT",
      [],
    ),
    "Dimension": ("identifier VARCHAR, axis VARCHAR, member VARCHAR", []),
    "Unit": ("identifier VARCHAR, value VARCHAR", []),
    "Association": (
      "identifier VARCHAR, association_type VARCHAR, order_value DOUBLE, "
      "weight DOUBLE, preferred_label VARCHAR",
      [],
    ),
    "Label": ("identifier VARCHAR, value VARCHAR, type VARCHAR", []),
  }
  for edge in (
    "ENTITY_HAS_REPORT",
    "REPORT_HAS_FACT_SET",
    "STRUCTURE_HAS_FACT_SET",
    "STRUCTURE_HAS_ASSOCIATION",
    "ASSOCIATION_HAS_FROM_ELEMENT",
    "ASSOCIATION_HAS_TO_ELEMENT",
    "FACT_SET_CONTAINS_FACT",
    "FACT_HAS_ELEMENT",
    "FACT_HAS_PERIOD",
    "FACT_HAS_DIMENSION",
    "FACT_HAS_ENTITY",
    "FACT_HAS_UNIT",
    "ELEMENT_HAS_LABEL",
  ):
    tables[edge] = ("src VARCHAR, dst VARCHAR", [])

  def add(table: str, *row) -> None:
    tables[table][1].append(row)

  add("Entity", "ent", "FCTN", "0000000001", "1231")
  add("Unit", "usd", "USD")
  add("Element", "el-head", "x:Head", True, "stringItemType", None, "duration")
  for qname, (statement, balance) in CONCEPTS.items():
    kind = "instant" if statement == "balance" else "duration"
    add("Element", f"el-{qname}", qname, False, "monetaryItemType", balance, kind)
  figures = {
    # The quarterly report names no fiscal year for itself; it is read anyway.
    ("annual", "10-K", 2025, "FY", *YEAR): (40.0, 60.0, 100.0, 500.0, 70.0, 50.0),
    ("quarterly", "10-Q", None, "Q1", *QUARTER): (30.0, 60.0, 90.0, 120.0, 15.0, 10.0),
  }
  for (name, form, year, period, start, end), values in figures.items():
    add("Report", name, f"acc-{name}", str(end), str(end), form, year, period, 12)
    add("ENTITY_HAS_REPORT", "ent", name)
    ends = {"balance": _period(None, end), "income": _period(start, end)}
    add("Period", ends["balance"], "instant", None, str(end))
    add("Period", ends["income"], "duration", str(start), str(end))
    for statement, title in TITLES.items():
      at = f"{name}-{statement}"
      add("Structure", f"st-{at}", title, "Statement")
      add("FactSet", f"fs-{at}", "report", None)
      add("REPORT_HAS_FACT_SET", name, f"fs-{at}")
      add("STRUCTURE_HAS_FACT_SET", f"st-{at}", f"fs-{at}")
    for order, (qname, (statement, _)) in enumerate(CONCEPTS.items()):
      at, value = f"{name}-{statement}", values[order]
      arcs = [("Presentation", "el-head", f"el-{qname}", None)]
      if qname in ("us-gaap:AssetsCurrent", "us-gaap:AssetsNoncurrent"):
        arcs.append(("Calculation", "el-us-gaap:Assets", f"el-{qname}", 1.0))
      for kind, up, down, weight in arcs:
        arc = f"{kind}-{name}-{qname}"
        add("Association", arc, kind, float(order), weight, None)
        add("STRUCTURE_HAS_ASSOCIATION", f"st-{at}", arc)
        add("ASSOCIATION_HAS_FROM_ELEMENT", arc, up)
        add("ASSOCIATION_HAS_TO_ELEMENT", arc, down)
      fact = f"f-{name}-{qname}"
      add("Fact", fact, value, "0", 0)
      add("FACT_SET_CONTAINS_FACT", f"fs-{at}", fact)
      add("FACT_HAS_ELEMENT", fact, f"el-{qname}")
      add("FACT_HAS_PERIOD", fact, ends[statement])
      add("FACT_HAS_ENTITY", fact, "ent")
      add("FACT_HAS_UNIT", fact, "usd")
  con = duckdb.connect(str(path))
  for name, (columns, rows) in tables.items():
    con.execute(f'CREATE TABLE "{name}" ({columns})')
    if rows:
      marks = ", ".join("?" for _ in rows[0])
      con.executemany(f'INSERT INTO "{name}" VALUES ({marks})', rows)
  con.close()
  return path


@pytest.fixture(scope="module")
def run(tmp_path_factory):
  """The step run once for real, its worker processes included."""
  folder = tmp_path_factory.mktemp("standardized")
  filed = _staging(folder / "filed.duckdb")
  staging = folder / "sec.duckdb"
  shutil.copyfile(filed, staging)
  fixes = folder / "fixes"
  # A fix for a filing that is not here: a folder of fixes has to hold one.
  write_batch(
    fixes,
    "elsewhere",
    "CorporateFiler",
    overrides=[
      OverrideRecord(
        "acc-elsewhere", "income", Override("us-gaap:X", "drop"), "rule:test"
      )
    ],
  )
  said: list[str] = []
  outcome = standardize_staging(
    staging, folder / "work", fixes, workers=2, log=said.append
  )
  return folder, filed, staging, outcome, said


def _rows(path, sql: str) -> list[tuple]:
  con = duckdb.connect(str(path), read_only=True)
  try:
    return con.execute(sql).fetchall()
  finally:
    con.close()


def test_every_annual_and_quarterly_report_is_standardized(run):
  _, _, staging, outcome, _ = run
  assert outcome.filings == 2
  assert _rows(
    staging,
    """SELECT r.identifier, count(*) FROM FactSet s
       JOIN REPORT_HAS_FACT_SET e ON e.dst = s.identifier
       JOIN Report r ON r.identifier = e.src
       WHERE s.factset_type = 'standardized' GROUP BY 1 ORDER BY 1""",
  ) == [("annual", 2), ("quarterly", 2)]


def test_the_filers_series_holds_its_year_and_its_quarter(run):
  _, _, staging, _, _ = run
  found = _rows(
    staging,
    """SELECT f.fiscal_year, f.fiscal_period, f.numeric_value
       FROM ENTITY_HAS_FACT_SET h
       JOIN FACT_SET_CONTAINS_FACT c ON c.src = h.dst
       JOIN Fact f ON f.identifier = c.dst
       JOIN FACT_HAS_ELEMENT x ON x.src = f.identifier
       JOIN Element e ON e.identifier = x.dst
       WHERE h.src = 'ent' AND e.qname = 'rs-gaap:Assets' ORDER BY 1, 2""",
  )
  assert found == [(2025, "FY", 100.0), (2025, "Q1", 90.0)]


def test_every_standardized_fact_leads_back_to_a_filed_one(run):
  _, filed, staging, _, _ = run
  before = {row[0] for row in _rows(filed, "SELECT identifier FROM Fact")}
  derived = {
    row[0]
    for row in _rows(staging, "SELECT identifier FROM Fact WHERE basis IS NOT NULL")
  }
  edges = _rows(staging, "SELECT src, dst FROM FACT_DERIVED_FROM_FACT")
  assert derived and {start for start, _ in edges} == derived
  assert {end for _, end in edges} <= derived | before


def test_nothing_filed_is_changed(run):
  _, filed, staging, _, _ = run
  tables = [
    row[0] for row in _rows(filed, "SELECT table_name FROM information_schema.tables")
  ]
  for table in tables:
    columns = ", ".join(
      f'"{row[0]}"' for row in _rows(filed, f'DESCRIBE SELECT * FROM "{table}"')
    )
    sql = f'SELECT {columns} FROM "{table}"'
    before, after = _rows(filed, sql), _rows(staging, sql)
    assert set(before) <= set(after), table


def test_a_period_a_filing_brought_is_not_added_again(run):
  _, _, staging, outcome, _ = run
  for table in ("Period", "Element", "Fact", "FactSet", "Structure"):
    ((rows, distinct),) = _rows(
      staging, f'SELECT count(*), count(DISTINCT identifier) FROM "{table}"'
    )
    assert rows == distinct, table
  # Both periods of both reports were there already.
  assert outcome.rows["Period"] == 0


def test_the_run_says_what_it_did_and_leaves_no_folder(run):
  folder, _, _, outcome, said = run
  assert not (folder / "work").exists()
  assert set(outcome.checks) <= {
    "holds",
    "differs by reclassification",
    "fails",
    "given",
  }
  assert outcome.rows["Fact"] == outcome.rows["FACT_HAS_PERIOD"] > 0
  assert set(outcome.seconds) == {
    "read",
    "split",
    "compile",
    "quarters",
    "project",
    "add",
  }
  assert any("read 2 reports" in line for line in said)


def test_a_file_already_standardized_is_refused_and_left_as_it_is(run, tmp_path):
  _, _, staging, _, _ = run
  before = _rows(staging, "SELECT count(*) FROM Fact")
  with pytest.raises(ValueError, match="already holds"):
    standardize_staging(staging, tmp_path / "work", None)
  assert _rows(staging, "SELECT count(*) FROM Fact") == before
  assert not (tmp_path / "work").exists()


def test_a_file_with_no_report_to_standardize_is_refused(tmp_path):
  staging = _staging(tmp_path / "sec.duckdb")
  with pytest.raises(ValueError, match="holds no 20-F"):
    standardize_staging(staging, tmp_path / "work", None, forms=("20-F",))
  assert not (tmp_path / "work").exists()


def test_a_table_the_file_lacks_is_made_as_the_engine_loads_it(tmp_path):
  staging, graph = tmp_path / "sec.duckdb", tmp_path / "graph"
  (graph / "nodes").mkdir(parents=True)
  (graph / "relationships").mkdir()
  con = duckdb.connect(str(staging))
  con.execute("CREATE TABLE Period AS SELECT 'p1' AS identifier, 'old' AS uri")
  con.execute(
    "COPY (SELECT unnest(['p1', 'p2']) AS identifier, 'new' AS uri, 4 AS days) "
    f"TO '{graph}/nodes/Period.parquet' (FORMAT parquet)"
  )
  con.execute(
    """COPY (SELECT 'a' AS "from", 'b' AS "to", 1.0::DOUBLE AS weight) """
    f"TO '{graph}/relationships/FACT_DERIVED_FROM_FACT.parquet' (FORMAT parquet)"
  )
  con.close()

  assert add_tables(staging, graph) == {"Period": 1, "FACT_DERIVED_FROM_FACT": 1}

  assert _rows(staging, "SELECT * FROM Period ORDER BY 1") == [
    ("p1", "old", None),
    ("p2", "new", 4),
  ]
  assert _rows(staging, "SELECT src, dst, weight FROM FACT_DERIVED_FROM_FACT") == [
    ("a", "b", 1.0)
  ]


def test_the_workers_can_import_the_package_when_only_the_loader_could():
  """Dagster takes the package's folder off the search path once the code is
  loaded. ``-S`` leaves out what an installed copy would add to it."""
  root = str(Path(robosystems.__file__).parent.parent)
  packages = [path for path in sys.path if path.endswith("site-packages")]
  code = f"""
import os, sys
sys.path += {packages!r}
sys.path.insert(0, {root!r})
from robosystems.adapters.sec.processors.ingestion import standardization
sys.path.remove({root!r})
before = list(sys.path)
with standardization._workers(1, initializer=standardization._open_worker, initargs=(None,)) as pool:
  assert pool.submit(os.getpid).result() != os.getpid()
assert sys.path == before
"""
  ran = subprocess.run(
    [sys.executable, "-S", "-c", code], cwd="/", capture_output=True, text=True
  )
  assert ran.returncode == 0, ran.stderr[-2000:]
