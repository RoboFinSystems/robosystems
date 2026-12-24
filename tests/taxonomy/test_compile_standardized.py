"""The compiled tables keep their columns and types whatever a run holds."""

from datetime import date
from types import SimpleNamespace

import duckdb
import pytest

from robosystems.operations.standardization.styles import load_style
from robosystems.taxonomy.scripts import compile_standardized
from robosystems.taxonomy.scripts.compile_standardized import (
  TABLES,
  compile_reports,
  fiscal_spans,
  only_a_bottom_line,
  write,
)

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
    "fiscal_year_end": "1231",
    "fiscal_year_end_month": 12,
    "report_date": date(2026, 2, 1),
    "period_end": date(2025, 12, 31),
    "shape": "corporate",
    "style": "CorporateFiler",
    "statements": ["income"],
    "fixes_set_aside": [],
    "held_back": [],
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


QUARTER, TO_DATE, TRAILING = date(2025, 7, 1), date(2025, 1, 1), date(2024, 10, 1)
END = date(2025, 9, 30)
OPERATING = "NetCashProvidedByUsedInOperatingActivities"
STATED = {
  # statement -> (title, line -> the total it adds into)
  "income": (
    "Consolidated Statements of Operations",
    {
      "Revenues": "NetIncomeLoss",
      "CostsAndExpenses": "NetIncomeLoss",
      "NetIncomeLoss": None,
    },
  ),
  "cashflow": (
    "Consolidated Statements of Cash Flows",
    {
      "ProfitLoss": OPERATING,
      "ShareBasedCompensation": OPERATING,
      OPERATING: None,
    },
  ),
}
FIGURES = {
  "Revenues": 500.0,
  "CostsAndExpenses": 300.0,
  "NetIncomeLoss": 200.0,
  "ProfitLoss": 200.0,
  "ShareBasedCompensation": 30.0,
  OPERATING: 230.0,
}


class _Corpus:
  """One fictional filer's quarterly report, its cash flow statement stated for
  the trailing twelve months beside the year to date and the quarter."""

  def __init__(self, form: str, year_end: bool = True) -> None:
    self.con = duckdb.connect()
    self.con.execute(
      "CREATE TABLE rep AS SELECT 1 AS rep, 'acc-1' AS accession_number, "
      "'2025-09-30' AS report_date, 'FCTN' AS ticker, '0000000001' AS cik, "
      f"'{form}' AS form, 2025 AS fiscal_year, 'Q3' AS fiscal_period"
      # A corpus staged before the stager kept the filer's year end has none.
      + (", '1231' AS fiscal_year_end, 12 AS fiscal_year_end_month" if year_end else "")
    )

  def models(self):
    spans = {
      "income": {QUARTER: 1.0, TO_DATE: 3.0},
      "cashflow": {TRAILING: 4.0, TO_DATE: 3.0, QUARTER: 1.0},
    }
    concepts = {
      f"us-gaap:{name}": SimpleNamespace(
        name=name,
        pref_label=name,
        is_abstract=name == "Head",
        item_type="monetaryItemType",
        labels=[],
      )
      for name in (*FIGURES, "Head")
    }
    facts, networks = [], []
    for order, (statement, (title, lines)) in enumerate(STATED.items()):
      definition = f"000000{order} - Statement - {title}"
      arcs = [("presentation", "Head", name) for name in lines]
      arcs += [("calculation", up, name) for name, up in lines.items() if up]
      for kind in ("presentation", "calculation"):
        networks.append(
          SimpleNamespace(
            kind=kind,
            definition=definition,
            role_uri=f"role-{order}",
            arcs=[
              SimpleNamespace(
                from_qname=f"us-gaap:{up}",
                to_qname=f"us-gaap:{down}",
                order=n,
                preferred_label=None,
                weight=-1.0 if down == "CostsAndExpenses" else 1.0,
              )
              for n, (of, up, down) in enumerate(arcs)
              if of == kind
            ],
          )
        )
      facts += [
        SimpleNamespace(
          concept_qname=f"us-gaap:{name}",
          period_id=start,
          numeric_value=FIGURES[name] * scale,
          decimals="0",
          dims=[],
          is_nil=False,
          id=f"{name}-{start}",
        )
        for start, scale in spans[statement].items()
        for name in lines
      ]
    periods = [
      SimpleNamespace(id=start, period_type="duration", start=start, end=END)
      for start in (QUARTER, TO_DATE, TRAILING)
    ]
    model = SimpleNamespace(
      concepts=concepts, periods=periods, facts=facts, networks=networks
    )
    yield 1, model, END


def _compiled(monkeypatch, form: str, shape: str = "corporate", year_end: bool = True):
  monkeypatch.setattr(compile_standardized, "shape_of", lambda lines: shape)
  styles = {name: load_style(name) for name in ("CorporateFiler", "BankFiler")}
  return compile_reports(_Corpus(form, year_end), styles, {})


def _starts(tables, statement: str) -> dict[date, float]:
  row = {"income": "rs-gaap:NetIncomeLoss", "cashflow": "rs-gaap:ProfitLoss"}
  return {
    value["period_start"]: value["value"]
    for value in tables["values"]
    if value["statement"] == statement and value["row"] == row[statement]
  }


@pytest.mark.parametrize(
  ("staged", "carried"), [(True, ("1231", 12)), (False, (None, None))]
)
def test_a_filing_carries_its_filers_fiscal_year_end_where_it_was_staged(
  monkeypatch, staged, carried
):
  """Both ways the graph has it: the month and day it holds for the filer,
  and the month the report's own cover page gives."""
  tables, _ = _compiled(monkeypatch, "10-Q", year_end=staged)
  assert [
    (filing["fiscal_year_end"], filing["fiscal_year_end_month"])
    for filing in tables["filings"]
  ] == [carried]


def test_a_quarterly_reports_trailing_year_is_not_read(monkeypatch):
  tables, counts = _compiled(monkeypatch, "10-Q")
  assert _starts(tables, "cashflow") == {TO_DATE: 600.0, QUARTER: 200.0}
  assert _starts(tables, "income") == {TO_DATE: 600.0, QUARTER: 200.0}
  assert {s["period_start"] for s in tables["sources"]} == {TO_DATE, QUARTER}
  assert counts["statements read for the fiscal period, not the trailing year"] == 1


def test_an_annual_report_keeps_its_year_beside_a_quarter(monkeypatch):
  tables, _ = _compiled(monkeypatch, "10-K")
  assert set(_starts(tables, "cashflow")) == {TRAILING, TO_DATE, QUARTER}


def test_the_spans_of_a_quarterly_report_keep_their_order():
  assert fiscal_spans("10-Q", END, (QUARTER, TO_DATE)) == (QUARTER, TO_DATE)
  assert fiscal_spans("10-Q", END, (TRAILING, QUARTER)) == (QUARTER,)
  # The only span it has is kept, whatever its length.
  assert fiscal_spans("10-Q", END, (TRAILING,)) == (TRAILING,)
  assert fiscal_spans(None, END, (TRAILING, QUARTER)) == (TRAILING, QUARTER)


def test_a_banks_statement_that_lost_its_lines_is_held_back(monkeypatch):
  tables, counts = _compiled(monkeypatch, "10-Q", "bank")
  assert _starts(tables, "income") == {}
  assert _starts(tables, "cashflow") == {TO_DATE: 600.0, QUARTER: 200.0}
  assert tables["filings"][0]["held_back"] == ["income"]
  # What was read is kept, for whoever tunes the style.
  assert any(s["statement"] == "income" for s in tables["sources"])
  assert counts["BankFiler: income statements held back"] == 1
  # The corporate style is not in draft: a short statement is a short one.
  assert _compiled(monkeypatch, "10-Q")[0]["filings"][0]["held_back"] == []


def test_a_statement_is_held_back_by_its_rows_with_a_value():
  def rows(count: int, start: date = QUARTER, **more) -> list[dict]:
    given = {"period_start": start, "reading": "standardized", "value": 1.0}
    return [{**given, **more} for _ in range(count)]

  assert only_a_bottom_line("BankFiler", "income", rows(4))
  assert only_a_bottom_line("InsurerFiler", "income", rows(4) + rows(3, value=None))
  assert not only_a_bottom_line("BankFiler", "income", rows(5))
  assert not only_a_bottom_line("BankFiler", "cashflow", rows(1))
  assert not only_a_bottom_line("ReitFiler", "income", rows(1))
  # One span of it is enough: its quarters would be told apart by nothing else.
  assert only_a_bottom_line("BankFiler", "income", rows(9) + rows(2, TO_DATE))
