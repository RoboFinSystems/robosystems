"""The compiled tables keep their columns and types whatever a run holds."""

from datetime import date

import duckdb
import pytest

from robosystems.taxonomy.scripts.compile_standardized import TABLES, write

pytestmark = pytest.mark.unit


def described(path) -> dict[str, str]:
  found = duckdb.connect().execute(f"DESCRIBE SELECT * FROM '{path}'").fetchall()
  return {name: kind for name, kind, *_ in found}


SOURCE = {
  "filing": "0000000000-26-000001",
  "statement": "income",
  "reading": "standardized",
  "line": "us-gaap:Revenues",
  "label": "Revenues",
  "value": 10.0,
  "row": None,
  "weight": None,
  "how": "total",
  "calc_parent": None,
  "adjusted": None,
  "derived_from": [],
  "overridden": False,
}


def test_a_table_with_no_rows_still_has_its_columns(tmp_path):
  for name, schema in TABLES.items():
    path = write(tmp_path, name, [])
    assert list(described(path)) == schema.names


def test_columns_that_are_empty_in_a_run_keep_their_types(tmp_path):
  # Every list empty and every optional column null: the types hold.
  path = write(tmp_path, "sources", [SOURCE])
  kinds = described(path)
  assert kinds["derived_from"] == "VARCHAR[]"
  assert (kinds["row"], kinds["weight"], kinds["adjusted"]) == (
    "VARCHAR",
    "DOUBLE",
    "VARCHAR",
  )
  assert not (tmp_path / "sources.parquet.partial").exists()


def test_a_written_table_reads_back(tmp_path):
  filing = {
    "schema_version": 3,
    "filing": SOURCE["filing"],
    "cik": "1",
    "ticker": None,
    "form": "10-Q",
    "fiscal_year": 2025,
    "fiscal_period": "Q3",
    "report_id": "report-1",
    "entity_id": "entity-1",
    "filed": date(2026, 2, 1),
    "report_date": date(2026, 2, 1),
    "period_end": date(2025, 12, 31),
    "shape": "corporate",
    "style": "CorporateFiler",
    "statements": ["income"],
    "fixes_set_aside": [],
  }
  path = write(tmp_path, "filings", [filing])
  found = duckdb.connect().execute(f"SELECT * FROM '{path}'").fetchall()
  assert found == [tuple(filing.values())]


def test_a_folder_with_a_quote_in_its_name_is_written_to(tmp_path):
  folder = tmp_path / "it's here"
  folder.mkdir()
  assert write(folder, "values", []).exists()


def test_a_row_carries_the_period_it_was_read_for(tmp_path):
  # A quarterly income statement is two sets of rows, told apart by the months.
  rows = [
    {**SOURCE, "period_start": start, "period_end": date(2025, 9, 30), "months": n}
    for start, n in ((date(2025, 7, 1), 3), (date(2025, 1, 1), 9))
  ]
  path = write(tmp_path, "sources", rows)
  found = duckdb.connect().execute(
    f"SELECT months, period_start FROM '{path}' ORDER BY months"
  )
  assert found.fetchall() == [(3, date(2025, 7, 1)), (9, date(2025, 1, 1))]
  # A row written without a period (a balance sheet's start) is null there.
  kinds = described(write(tmp_path, "values", []))
  assert (kinds["period_start"], kinds["months"]) == ("DATE", "INTEGER")


@pytest.mark.parametrize("fixes", ["no-such-folder", "empty"])
def test_a_fixes_folder_that_holds_no_fix_stops_the_compile(
  tmp_path, monkeypatch, fixes
):
  # Before the corpus is opened: a run that applied no fixes used to look
  # like any other.
  from robosystems.taxonomy.scripts import compile_standardized

  (tmp_path / "empty").mkdir()
  monkeypatch.setattr(
    "sys.argv",
    [
      "compile_standardized",
      str(tmp_path / "no-corpus.duckdb"),
      str(tmp_path / "out"),
      "--fixes",
      str(tmp_path / fixes),
    ],
  )

  with pytest.raises(SystemExit) as stopped:
    compile_standardized.main()
  assert stopped.value.code == 2
