"""A fiscal label names one value.

For one filer, one statement's row and one fiscal year and period, a reader
who follows the label gets one fact, on one date, and a read by period type
agrees with a read by label.

Fictional filers go through the real ``derive_quarters`` and
``project_standardized``. Where a test reads the graph, the projected tables
are loaded into an embedded LadybugDB made with the graph's own schema, and
the Cypher is the fact grid's, the statement view's, or the rule the
documentation gives.
"""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from datetime import date, timedelta
from itertools import pairwise
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import duckdb
import ladybug as lbug
import pytest
from xbrlkit.schema import ddl

from robosystems.operations.roboledger.views import fact_query
from robosystems.operations.roboledger.views.financial_statement_query import (
  build_financial_statement_query,
)
from robosystems.operations.standardization.quarters import (
  QUARTER_DAYS,
  YEAR_DAYS,
  is_quarter,
)
from robosystems.taxonomy.scripts.compile_standardized import write
from robosystems.taxonomy.scripts.derive_quarters import derive_folders
from robosystems.taxonomy.scripts.derive_quarters import write as write_quarters
from robosystems.taxonomy.scripts.project_standardized import PURE, period_row, project

pytestmark = pytest.mark.unit

REVENUE = "rs-gaap:Revenues"
OPERATING_CASH = "rs-gaap:NetCashProvidedByUsedInOperatingActivities"
ASSETS = "rs-gaap:Assets"
DEPRECIATION = "rs-gaap:DepreciationDepletionAndAmortization"
FILED_REVENUE = "us-gaap:Revenues"
CIK = "0000000001"
DAY = timedelta(days=1)


# ---------------------------------------------------------------------------
# A fictional filer's reports, as the compiled tables hold them
# ---------------------------------------------------------------------------


class Reports:
  """What some filers' reports state, one value at a time."""

  def __init__(self, year_end: str | None = None, cover: int | None = None) -> None:
    self.filings: list[dict] = []
    self.values: list[dict] = []
    self.counts: Counter[str] = Counter()
    # The month and day a filer's fiscal year ends, as the graph holds it
    # (four digits), by filer; ``year_end`` is the first filer's.
    self.year_ends: dict[str, str | None] = {CIK: year_end}
    # The month the cover page of each report filed from here on gives for
    # the end of the filer's fiscal year, by filer; ``cover`` the first's.
    self.covers: dict[str, int | None] = {CIK: cover}

  def report(self, name: str, form: str, filed: date, cik: str = CIK) -> str:
    self.filings.append(
      {
        "schema_version": 5,
        "filing": name,
        "cik": cik,
        "form": form,
        "report_id": f"report-{name}",
        "entity_id": f"entity-{cik}",
        "filed": filed,
        "fiscal_year_end": self.year_ends.get(cik),
        "fiscal_year_end_month": self.covers.get(cik),
        "style": "CorporateFiler",
        "shape": "corporate",
        "statements": ["income", "cashflow", "balance"],
        "fixes_set_aside": [],
      }
    )
    return name

  def states(
    self,
    name: str,
    start: date | None,
    end: date,
    amount: float,
    *,
    row: str = REVENUE,
    statement: str = "income",
    reading: str = "standardized",
  ) -> None:
    self.values.append(
      {
        "filing": name,
        "statement": statement,
        "period_start": start,
        "period_end": end,
        "months": None if start is None else round((end - start).days / 30.44),
        "reading": reading,
        "row": row,
        "is_total": True,
        "is_balance": False,
        "value": amount,
        "how": "stated by the filer",
        "check": "given",
        "unit": "USD",
        "unit_id": "unit-usd",
        "terms": [],
        "term_weights": [],
      }
    )

  def income(self, name: str, form: str, filed: date, *spans: tuple) -> None:
    """One report and the income statement spans it states revenue for."""
    self.report(name, form, filed)
    for start, end, amount in spans:
      self.states(name, start, end, amount)

  def project(self, tmp_path: Path) -> Path:
    """The graph tables, through the real derive and projection."""
    folder = tmp_path / "compiled"
    folder.mkdir()
    write(folder, "filings", self.filings)
    write(folder, "values", self.values)
    write(folder, "sources", [])
    rows, self.counts = derive_folders([folder])
    out = tmp_path / "graph"
    project(out, [folder], write_quarters(tmp_path / "quarters.parquet", rows))
    return out


def series_facts(out: Path) -> list[dict[str, Any]]:
  """Every fact of every filer's series, with its period and its label."""
  nodes, rels = out / "nodes", out / "relationships"
  found = duckdb.connect().execute(
    f"""
    SELECT h."to" AS filer, s.factset_type AS reading,
           json_extract_string(s.provenance, '$.statement') AS statement,
           e.qname AS "row", p.start_date AS "start", p.end_date AS "end",
           p.days_in_period AS days, f.numeric_value AS value, f.basis,
           f.fiscal_year, f.fiscal_period
    FROM '{nodes}/Fact.parquet' f
    JOIN '{rels}/FACT_SET_CONTAINS_FACT.parquet' c ON c."to" = f.identifier
    JOIN '{nodes}/FactSet.parquet' s ON s.identifier = c."from"
    JOIN '{rels}/FACT_HAS_PERIOD.parquet' hp ON hp."from" = f.identifier
    JOIN '{nodes}/Period.parquet' p ON p.identifier = hp."to"
    JOIN '{rels}/FACT_HAS_ELEMENT.parquet' he ON he."from" = f.identifier
    JOIN '{nodes}/Element.parquet' e ON e.identifier = he."to"
    JOIN '{rels}/FACT_HAS_ENTITY.parquet' h ON h."from" = f.identifier
    WHERE json_extract_string(s.provenance, '$.scope') = 'entity'
    ORDER BY filer, reading, statement, "end", "start", "row"
    """
  )
  columns = [column[0] for column in found.description]
  return [dict(zip(columns, row, strict=True)) for row in found.fetchall()]


def periods_by_label(series: list[dict[str, Any]], reading: str = "standardized"):
  """(filer, statement, row, fiscal year, fiscal period) -> its periods."""
  held: dict[tuple, set[tuple]] = defaultdict(set)
  for fact in series:
    if fact["reading"] == reading and fact["fiscal_period"]:
      label = (fact["fiscal_year"], fact["fiscal_period"])
      held[(fact["filer"], fact["statement"], fact["row"], *label)].add(
        (fact["start"], fact["end"])
      )
  return held


def labels_on_two_periods(series: list[dict[str, Any]]) -> dict[tuple, list]:
  return {
    label: sorted(periods, key=str)
    for label, periods in periods_by_label(series).items()
    if len(periods) > 1
  }


def labels_of(series: list[dict[str, Any]], row: str = REVENUE) -> dict[tuple, tuple]:
  """(start, end) -> (fiscal year, fiscal period) for one row's standardized
  series; a period with no label is (0, "")."""
  return {
    (fact["start"], fact["end"]): (fact["fiscal_year"], fact["fiscal_period"])
    for fact in series
    if fact["reading"] == "standardized" and fact["row"] == row
  }


# ---------------------------------------------------------------------------
# The embedded graph
# ---------------------------------------------------------------------------


class Graph:
  """A throwaway LadybugDB with the graph's schema."""

  def __init__(self, path: Path) -> None:
    self.db = lbug.Database(str(path))
    self.conn = lbug.Connection(self.db)
    for statement in ddl():
      self.conn.execute(statement)

  def close(self) -> None:
    self.conn.close()
    self.db.close()

  def rows(self, query: str, parameters: dict | None = None) -> list[dict[str, Any]]:
    result = self.conn.execute(query, parameters or {})
    columns = result.get_column_names()
    found = []
    while result.has_next():
      found.append(dict(zip(columns, result.get_next(), strict=True)))
    return found

  @property
  def repository(self) -> AsyncMock:
    async def execute_query(query, parameters=None):
      return self.rows(query, parameters)

    repository = AsyncMock()
    repository.execute_query.side_effect = execute_query
    return repository

  def load(self, out: Path, tickers: dict[str, str]) -> None:
    """The projected tables, and the nodes the graph already has for them: the
    filers (``tickers`` is entity id -> ticker), the unit and the reports."""
    con = duckdb.connect()
    rels = out / "relationships"

    def named(table: str, column: str) -> list[str]:
      found = con.execute(
        f"""SELECT DISTINCT "{column}" FROM '{rels}/{table}.parquet'"""
      )
      return [row[0] for row in found.fetchall()]

    for table in sorted((out / "nodes").glob("*.parquet")):
      self.conn.execute(f"COPY {table.stem} FROM '{table}'")
    for entity in named("FACT_HAS_ENTITY", "to"):
      self.entity(entity, tickers[entity])
    for unit in named("FACT_HAS_UNIT", "to"):
      if unit == PURE["identifier"]:
        continue  # projected with the ratios stated in it
      self.conn.execute("CREATE (:Unit {identifier: $id, value: 'USD'})", {"id": unit})
    for report in named("REPORT_HAS_FACT_SET", "from"):
      self.conn.execute("CREATE (:Report {identifier: $id})", {"id": report})
    for table in sorted(rels.glob("*.parquet")):
      (count,) = con.execute(f"SELECT count(*) FROM '{table}'").fetchone() or (0,)
      if count:
        self.conn.execute(f"COPY {table.stem} FROM '{table}'")

  def entity(self, identifier: str, ticker: str) -> None:
    self.conn.execute(
      "CREATE (:Entity {identifier: $id, ticker: $ticker, cik: $id, name: $ticker})",
      {"id": identifier, "ticker": ticker},
    )

  def fact(
    self,
    identifier: str,
    entity: str,
    qname: str,
    start: date | None,
    end: date,
    value: float,
    fact_set: str,
    report: str | None = None,
  ) -> None:
    """One fact by hand, on a period classified as the graph's are."""
    period = period_row(start, end)
    self.conn.execute(
      "MERGE (p:Period {identifier: $identifier}) ON CREATE SET "
      "p.start_date = $start_date, p.end_date = $end_date, "
      "p.days_in_period = $days_in_period, p.period_type = $period_type, "
      "p.duration_type = $duration_type",
      {
        key: period[key]
        for key in (
          "identifier",
          "start_date",
          "end_date",
          "days_in_period",
          "period_type",
          "duration_type",
        )
      },
    )
    self.conn.execute(
      "MERGE (e:Element {identifier: $q}) ON CREATE SET e.qname = $q, e.name = $q",
      {"q": qname},
    )
    self.conn.execute(
      "CREATE (:Fact {identifier: $id, value: $raw, numeric_value: $value, "
      "decimals: '0', has_dimensions: false, fiscal_year: 0, fiscal_period: '', "
      "basis: '', check_status: ''})",
      {"id": identifier, "raw": str(value), "value": value},
    )
    for rel, label, key in (
      ("FACT_HAS_ELEMENT", "Element", qname),
      ("FACT_HAS_ENTITY", "Entity", entity),
      ("FACT_HAS_PERIOD", "Period", period["identifier"]),
      ("FACT_HAS_UNIT", "Unit", "unit-usd"),
    ):
      self.conn.execute(
        f"MATCH (f:Fact {{identifier: $f}}), (n:{label} {{identifier: $n}}) "
        f"CREATE (f)-[:{rel}]->(n)",
        {"f": identifier, "n": key},
      )
    self.conn.execute(
      "MATCH (s:FactSet {identifier: $s}), (f:Fact {identifier: $f}) "
      "CREATE (s)-[:FACT_SET_CONTAINS_FACT]->(f)",
      {"s": fact_set, "f": identifier},
    )
    if report:
      self.conn.execute(
        "MATCH (r:Report {identifier: $r}), (f:Fact {identifier: $f}) "
        "CREATE (r)-[:REPORT_HAS_FACT]->(f)",
        {"r": report, "f": identifier},
      )


@pytest.fixture
def graph(tmp_path):
  held = Graph(tmp_path / "graph.lbug")
  yield held
  held.close()


@pytest.fixture(autouse=True)
def no_renamed_filers():
  with patch(
    "robosystems.adapters.sec.mcp.report_resolver.renamed_filer_cik",
    AsyncMock(return_value=None),
  ):
    yield


async def fact_grid(graph: Graph, graph_id: str = "sec", **selectors) -> list[dict]:
  """The fact grid's own read, on the embedded graph."""
  with (
    patch.object(
      fact_query, "get_universal_repository", AsyncMock(return_value=graph.repository)
    ),
    patch.object(fact_query, "_has_ledger_schema", return_value=False),
    patch.object(fact_query, "_report_standing", return_value={}),
  ):
    facts, truncated = await fact_query.query_fact_grid(graph_id, **selectors)
  assert truncated is False
  return facts


# ---------------------------------------------------------------------------
# One reading under a label
# ---------------------------------------------------------------------------

# The read the Cypher guidance and the documentation give for a standardized
# row: the element and the label, nothing more.
BY_LABEL = """
MATCH (ent:Entity {ticker: $ticker})<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})
      -[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_PERIOD]->(p:Period)
WHERE e.qname = 'rs-gaap:Revenues' AND f.fiscal_period = 'FY'
RETURN p.end_date AS period_end, f.numeric_value AS value
"""

# The corrected reading of the same periods, as the documentation gives it:
# through its fact set, beside the labelled fact of the same period.
CORRECTED_BESIDE_STANDARDIZED = """
MATCH (ent:Entity {ticker: $ticker})<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})
      -[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_PERIOD]->(p:Period),
      (ent)-[:ENTITY_HAS_FACT_SET]->(fs:FactSet)-[:FACT_SET_CONTAINS_FACT]->(c:Fact),
      (c)-[:FACT_HAS_ELEMENT]->(e), (c)-[:FACT_HAS_PERIOD]->(p)
WHERE e.qname = 'rs-gaap:Revenues' AND f.fiscal_period = 'FY'
  AND fs.factset_type = 'corrected'
RETURN DISTINCT f.fiscal_year AS fiscal_year, p.end_date AS period_end,
       f.value AS standardized, c.value AS corrected
"""


@pytest.fixture
def corrected_filer(tmp_path, graph):
  """Two annual reports, the later with an accepted correction to revenue."""
  reports = Reports()
  reports.income(
    "k-24", "10-K", date(2025, 2, 20), (date(2024, 1, 1), date(2024, 12, 31), 400.0)
  )
  reports.income(
    "k-25", "10-K", date(2026, 2, 20), (date(2025, 1, 1), date(2025, 12, 31), 500.0)
  )
  reports.states(
    "k-25", date(2025, 1, 1), date(2025, 12, 31), 530.0, reading="corrected"
  )
  out = reports.project(tmp_path)
  graph.load(out, {f"entity-{CIK}": "CRCT"})
  return out


def test_a_read_by_label_returns_one_fact_a_period_where_a_statement_was_corrected(
  graph, corrected_filer
):
  found = graph.rows(BY_LABEL, {"ticker": "CRCT"})

  assert sorted((row["period_end"], row["value"]) for row in found) == [
    ("2024-12-31", 400.0),
    ("2025-12-31", 500.0),
  ]


def test_the_corrected_reading_is_reached_through_its_fact_set_and_has_no_label(
  graph, corrected_filer
):
  beside = graph.rows(CORRECTED_BESIDE_STANDARDIZED, {"ticker": "CRCT"})
  assert sorted(
    (r["fiscal_year"], r["period_end"], r["standardized"], r["corrected"])
    for r in beside
  ) == [(2024, "2024-12-31", "400.0", "400.0"), (2025, "2025-12-31", "500.0", "530.0")]

  corrected = [f for f in series_facts(corrected_filer) if f["reading"] == "corrected"]
  assert {(f["end"], f["value"]) for f in corrected} == {
    ("2024-12-31", 400.0),
    ("2025-12-31", 530.0),
  }
  assert {(f["fiscal_year"], f["fiscal_period"]) for f in corrected} == {(0, "")}


def test_the_published_guidance_gives_the_reads_tested_here():
  from robosystems.adapters.sec.manifest import SEC_MANIFEST

  def flat(text: str) -> str:
    return " ".join(text.split())

  root = Path(__file__).resolve().parents[2]
  page = flat((root / "docs/technical/SEC-Data-Model-and-Query-Rules.md").read_text())
  guidance = flat(SEC_MANIFEST.cypher_query_guidance or "")

  for published in (page, guidance):
    assert "`f.fiscal_period = 'FY'`" in published
    assert "corrected" in published
    assert fact_query.QUARTER_LONG in published
    # A row on two statements: the statement is picked through the fact set.
    assert """fs.provenance CONTAINS '"statement":"cashflow"'""" in published
    # Sentences that said the label alone gives one value a period.
    assert "on one fact, on one period. Three things" not in published
    assert "to read the company's series, one value per period. " not in published
    assert "one value for a company, fiscal year and period" not in published
  assert flat(CORRECTED_BESIDE_STANDARDIZED) in page
  assert flat(ONE_STATEMENT) in page


async def test_the_fact_grid_and_a_read_by_label_agree_where_a_statement_was_corrected(
  graph, corrected_filer
):
  by_label = graph.rows(BY_LABEL, {"ticker": "CRCT"})
  facts = await fact_grid(
    graph, elements=[REVENUE], entities=["CRCT"], fiscal_period="FY"
  )

  assert sorted((f["period_end"], f["value"]) for f in facts) == sorted(
    (row["period_end"], row["value"]) for row in by_label
  )


# The read the documentation gives for a row that is on two statements: the
# statement is picked through the fact set of the filer's series.
ONE_STATEMENT = """
MATCH (ent:Entity {ticker: $ticker})-[:ENTITY_HAS_FACT_SET]->(fs:FactSet)
      -[:FACT_SET_CONTAINS_FACT]->(f:Fact {has_dimensions: false})
      -[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_PERIOD]->(p:Period)
WHERE e.qname = 'rs-gaap:DepreciationDepletionAndAmortization'
  AND f.fiscal_period = 'FY' AND fs.factset_type = 'standardized'
  AND fs.provenance CONTAINS '"statement":"cashflow"'
RETURN f.fiscal_year AS fiscal_year, p.end_date AS period_end, f.value AS value
"""


@pytest.fixture
def a_row_on_two_statements(tmp_path, graph):
  """Depreciation on the income statement and on the cash flow statement,
  where it takes in more in one year and the same in the next; and in a third
  year on the cash flow statement alone, as most filers carry it."""
  reports = Reports("1231")
  for year, income, cash in (
    (2024, 100.0, 130.0),
    (2025, 110.0, 110.0),
    (2026, None, 120.0),
  ):
    name = reports.report(f"k-{year}", "10-K", date(year + 1, 2, 20))
    start, end = date(year, 1, 1), date(year, 12, 31)
    reports.states(name, start, end, 1000.0)
    if income is not None:
      reports.states(name, start, end, income, row=DEPRECIATION)
    reports.states(name, start, end, cash, row=DEPRECIATION, statement="cashflow")
  graph.load(reports.project(tmp_path), {f"entity-{CIK}": "TWO"})


async def test_a_row_on_two_statements_has_a_value_in_each_and_the_statement_picks_one(
  graph, a_row_on_two_statements
):
  by_label = graph.rows(
    BY_LABEL.replace("rs-gaap:Revenues", DEPRECIATION), {"ticker": "TWO"}
  )
  # One fact in each statement's series under the one label, as published.
  assert sorted((row["period_end"], row["value"]) for row in by_label) == [
    ("2024-12-31", 100.0),
    ("2024-12-31", 130.0),
    ("2025-12-31", 110.0),
    ("2025-12-31", 110.0),
    ("2026-12-31", 120.0),
  ]

  def of(statement: str) -> list[tuple]:
    query = ONE_STATEMENT.replace(
      '"statement":"cashflow"', f'"statement":"{statement}"'
    )
    return sorted(
      (row["fiscal_year"], row["period_end"], row["value"])
      for row in graph.rows(query, {"ticker": "TWO"})
    )

  # The query as published reads the cash flow statement's: a value a year.
  assert of("cashflow") == [
    (2024, "2024-12-31", "130.0"),
    (2025, "2025-12-31", "110.0"),
    (2026, "2026-12-31", "120.0"),
  ]
  assert of("income") == [(2024, "2024-12-31", "100.0"), (2025, "2025-12-31", "110.0")]
  # The fact grid picks for the reader: the income statement's where it has
  # one, else the cash flow statement's.
  facts = await fact_grid(
    graph, elements=[DEPRECIATION], entities=["TWO"], fiscal_period="FY"
  )
  assert sorted((f["period_end"], f["value"]) for f in facts) == [
    ("2024-12-31", 100.0),
    ("2025-12-31", 110.0),
    ("2026-12-31", 120.0),
  ]


# ---------------------------------------------------------------------------
# One date under a label
# ---------------------------------------------------------------------------

# A filer's fiscal year end as the graph holds it, or none on record: the two
# ways the derive step knows a filer's calendar.
ON_RECORD = pytest.mark.parametrize("year_end", ["1231", None])


def a_first_year_from_a_march_start(year_end: str | None) -> Reports:
  """Statements that begin 2024-03-01 in a year that ends 2024-12-31, then an
  ordinary 2025."""
  reports = Reports(year_end)
  j24, j25 = date(2024, 3, 1), date(2025, 1, 1)
  reports.income("q1-24", "10-Q", date(2024, 5, 10), (j24, date(2024, 3, 31), 10.0))
  reports.income(
    "q2-24",
    "10-Q",
    date(2024, 8, 10),
    (date(2024, 4, 1), date(2024, 6, 30), 30.0),
    (j24, date(2024, 6, 30), 40.0),
  )
  reports.income(
    "q3-24",
    "10-Q",
    date(2024, 11, 10),
    (date(2024, 7, 1), date(2024, 9, 30), 35.0),
    (j24, date(2024, 9, 30), 75.0),
  )
  reports.income("k-24", "10-K", date(2025, 3, 1), (j24, date(2024, 12, 31), 115.0))
  reports.states(
    "k-24", None, date(2024, 12, 31), 900.0, row=ASSETS, statement="balance"
  )
  reports.income("q1-25", "10-Q", date(2025, 5, 10), (j25, date(2025, 3, 31), 50.0))
  reports.income(
    "q2-25",
    "10-Q",
    date(2025, 8, 10),
    (date(2025, 4, 1), date(2025, 6, 30), 60.0),
    (j25, date(2025, 6, 30), 110.0),
  )
  reports.income(
    "q3-25",
    "10-Q",
    date(2025, 11, 10),
    (date(2025, 7, 1), date(2025, 9, 30), 70.0),
    (j25, date(2025, 9, 30), 180.0),
  )
  reports.income("k-25", "10-K", date(2026, 3, 1), (j25, date(2025, 12, 31), 260.0))
  reports.states(
    "k-25", None, date(2025, 12, 31), 990.0, row=ASSETS, statement="balance"
  )
  return reports


@ON_RECORD
def test_a_quarter_of_a_first_year_shorter_than_a_year_takes_no_label(
  tmp_path, year_end
):
  reports = a_first_year_from_a_march_start(year_end)
  series = series_facts(reports.project(tmp_path))

  assert labels_on_two_periods(series) == {}
  # The build's own count says how many quarters it could not place.
  assert reports.counts["income, standardized: quarters placed in no year"] == 3
  revenue = labels_of(series)
  # The year that is a year long keeps every label it had.
  assert {
    period: label for period, label in revenue.items() if period[1] > "2025-01-01"
  } == {
    ("2025-01-01", "2025-03-31"): (2025, "Q1"),
    ("2025-04-01", "2025-06-30"): (2025, "Q2"),
    ("2025-07-01", "2025-09-30"): (2025, "Q3"),
    ("2025-10-01", "2025-12-31"): (2025, "Q4"),
    ("2025-01-01", "2025-12-31"): (2025, "FY"),
  }
  # The quarters of the short one are in the series, with their values and
  # no label, and so is the period itself.
  assert {
    period: label for period, label in revenue.items() if period[1] < "2025-01-01"
  } == {
    ("2024-04-01", "2024-06-30"): (0, ""),
    ("2024-07-01", "2024-09-30"): (0, ""),
    ("2024-10-01", "2024-12-31"): (0, ""),
    ("2024-03-01", "2024-12-31"): (0, ""),
  }
  # The balance sheet a short year ends on is not a fiscal year's, nor a
  # quarter's of the next.
  assert labels_of(series, ASSETS) == {
    (None, "2024-12-31"): (0, ""),
    (None, "2025-12-31"): (2025, "FY"),
  }


def a_year_end_moved_from_march_to_december(
  year_end: str | None, *, with_the_new_year: bool
) -> Reports:
  """A last March year, nine months to December 2024 reported on two
  quarterly reports (the report for the nine months is another form, and is
  not read), then calendar 2025. The year end on record is the new one."""
  reports = Reports(year_end)
  apr, jan = date(2024, 4, 1), date(2025, 1, 1)
  reports.income(
    "k-fy24", "10-K", date(2024, 5, 30), (date(2023, 4, 1), date(2024, 3, 31), 400.0)
  )
  reports.income("q-jun24", "10-Q", date(2024, 8, 9), (apr, date(2024, 6, 30), 101.0))
  reports.income(
    "q-sep24",
    "10-Q",
    date(2024, 11, 8),
    (date(2024, 7, 1), date(2024, 9, 30), 102.0),
    (apr, date(2024, 9, 30), 203.0),
  )
  reports.income("q1-25", "10-Q", date(2025, 5, 9), (jan, date(2025, 3, 31), 111.0))
  reports.income(
    "q2-25",
    "10-Q",
    date(2025, 8, 8),
    (date(2025, 4, 1), date(2025, 6, 30), 112.0),
    (jan, date(2025, 6, 30), 223.0),
  )
  if with_the_new_year:
    reports.income(
      "q3-25",
      "10-Q",
      date(2025, 11, 7),
      (date(2025, 7, 1), date(2025, 9, 30), 113.0),
      (jan, date(2025, 9, 30), 336.0),
    )
    reports.income("k-25", "10-K", date(2026, 2, 27), (jan, date(2025, 12, 31), 450.0))
  return reports


@ON_RECORD
@pytest.mark.parametrize("with_the_new_year", [False, True])
def test_a_quarter_of_a_year_cut_short_by_a_new_year_end_takes_no_label(
  tmp_path, with_the_new_year, year_end
):
  reports = a_year_end_moved_from_march_to_december(
    year_end, with_the_new_year=with_the_new_year
  )
  series = series_facts(reports.project(tmp_path))

  assert labels_on_two_periods(series) == {}
  revenue = labels_of(series)
  assert revenue[("2023-04-01", "2024-03-31")] == (2024, "FY")
  assert revenue[("2024-04-01", "2024-06-30")] == (0, "")
  assert revenue[("2024-07-01", "2024-09-30")] == (0, "")
  if with_the_new_year:
    # Once the new year is stated whole, its quarters are placed in it.
    assert {label for period, label in revenue.items() if period[0] >= "2025"} == {
      (2025, "Q1"),
      (2025, "Q2"),
      (2025, "Q3"),
      (2025, "Q4"),
      (2025, "FY"),
    }
  else:
    # Before it is, the new year's quarters are placed by the year end on
    # record; with none on record nothing says that January opens a year.
    placed = (2025, "Q2") if year_end else (0, "")
    assert revenue[("2025-04-01", "2025-06-30")] == placed


@ON_RECORD
def test_a_year_in_progress_keeps_its_quarters_labels(tmp_path, year_end):
  """The latest quarters of every filer are held only by a span to date. It
  opens the day after the filer's year end; and with no year end on record,
  the year before it is stated whole, and that places them."""
  reports = Reports(year_end)
  reports.income(
    "k-24", "10-K", date(2025, 2, 20), (date(2024, 1, 1), date(2024, 12, 31), 400.0)
  )
  jan = date(2025, 1, 1)
  reports.income("q1-25", "10-Q", date(2025, 5, 9), (jan, date(2025, 3, 31), 111.0))
  reports.income(
    "q2-25",
    "10-Q",
    date(2025, 8, 8),
    (date(2025, 4, 1), date(2025, 6, 30), 112.0),
    (jan, date(2025, 6, 30), 223.0),
  )
  revenue = labels_of(series_facts(reports.project(tmp_path)))

  assert revenue[("2025-01-01", "2025-03-31")] == (2025, "Q1")
  assert revenue[("2025-04-01", "2025-06-30")] == (2025, "Q2")


def quarterly(reports: Reports, name, filed, quarter, to_date=None, *, balance=None):
  """A quarterly report: the quarter, the year to date where it differs, and
  the balance sheet at the quarter's end."""
  reports.income(
    name, "10-Q", filed, *([quarter] if to_date is None else [quarter, to_date])
  )
  if balance is not None:
    reports.states(name, None, quarter[1], balance, row=ASSETS, statement="balance")


def annual(
  reports: Reports, name, filed, start, end, amount, *, form="10-K", balance=None
):
  """An annual report, or with ``form`` one for a transition period."""
  reports.income(name, form, filed, (start, end, amount))
  if balance is not None:
    reports.states(name, None, end, balance, row=ASSETS, statement="balance")


def calendar_year(
  reports: Reports, year: int, *, upto: int = 4, opens: date | None = None
):
  """A calendar year's reports, as far as ``upto`` (4 is the annual report
  too), each quarter worth 100. With ``opens``, the filer's statements begin
  that day and not on the first of January."""
  jan = opens or date(year, 1, 1)
  ends = [date(year, 3, 31), date(year, 6, 30), date(year, 9, 30), date(year, 12, 31)]
  starts = [jan, date(year, 4, 1), date(year, 7, 1), date(year, 10, 1)]
  for n in range(min(upto, 3)):
    to_date = None if n == 0 else (jan, ends[n], 100.0 * (n + 1))
    quarterly(
      reports,
      f"q{n + 1}-{year}",
      date(year, 5 + 3 * n, 10),
      (starts[n], ends[n], 100.0),
      to_date,
      balance=900.0 + n,
    )
  if upto >= 4:
    annual(
      reports, f"k-{year}", date(year + 1, 2, 20), jan, ends[3], 400.0, balance=990.0
    )


def labelled(series: list[dict[str, Any]], row: str = REVENUE) -> dict[tuple, tuple]:
  """(start, end) -> label, for the periods of a row that carry one."""
  return {period: label for period, label in labels_of(series, row).items() if label[1]}


def test_a_first_year_registrant_keeps_the_labels_its_year_end_gives(tmp_path):
  """No annual report before it, and none yet: only the filer's fiscal year
  end says that its spans to date open a year."""
  reports = Reports("1231")
  calendar_year(reports, 2026, upto=3)
  series = series_facts(reports.project(tmp_path))

  assert labelled(series) == {
    ("2026-01-01", "2026-03-31"): (2026, "Q1"),
    ("2026-04-01", "2026-06-30"): (2026, "Q2"),
    ("2026-07-01", "2026-09-30"): (2026, "Q3"),
  }
  assert labelled(series, ASSETS) == {
    (None, "2026-03-31"): (2026, "Q1"),
    (None, "2026-06-30"): (2026, "Q2"),
    (None, "2026-09-30"): (2026, "Q3"),
  }
  assert not [name for name in reports.counts if "placed in no year" in name]


def test_a_first_year_registrant_whose_year_ends_in_january_is_named_for_that_year(
  tmp_path,
):
  reports = Reports("0131")
  feb = date(2026, 2, 1)
  quarterly(reports, "q1", date(2026, 6, 5), (feb, date(2026, 4, 30), 100.0))
  quarterly(
    reports,
    "q2",
    date(2026, 9, 5),
    (date(2026, 5, 1), date(2026, 7, 31), 100.0),
    (feb, date(2026, 7, 31), 200.0),
  )
  series = series_facts(reports.project(tmp_path))

  assert labelled(series) == {
    ("2026-02-01", "2026-04-30"): (2027, "Q1"),
    ("2026-05-01", "2026-07-31"): (2027, "Q2"),
  }


@pytest.mark.parametrize(
  ("year_end", "opens"),
  [
    # Statements that begin on the fifth of March, five and nine weeks in.
    ("1231", date(2026, 3, 5)),
    ("1231", date(2026, 2, 6)),
    # No year end on record: the dates alone cannot tell a first-year
    # registrant from one whose statements begin partway through a year.
    (None, None),
  ],
)
def test_a_first_period_that_opens_no_fiscal_year_takes_no_label(
  tmp_path, year_end, opens
):
  reports = Reports(year_end)
  calendar_year(reports, 2026, upto=3, opens=opens)
  series = series_facts(reports.project(tmp_path))

  assert labelled(series) == {}
  assert labelled(series, ASSETS) == {}
  # The quarters are in the series all the same.
  assert ("2026-04-01", "2026-06-30") in labels_of(series)
  assert reports.counts["income, standardized: quarters placed in no year"] >= 2


def a_june_year_end_moved_to_december(
  year_end: str | None, stage: int, covers: tuple[int | None, int | None] = (None, None)
) -> Reports:
  """A June year end moved to December: the last June year, a quarterly
  report on the old calendar, a report for the six months between (another
  form), then calendar 2026 as far as ``stage`` reports. ``covers`` are the
  months the cover pages give, before the move and from the report for the
  six months on."""
  reports = Reports(year_end, covers[0])
  jul = date(2025, 7, 1)
  annual(
    reports,
    "k-jun25",
    date(2025, 9, 1),
    date(2024, 7, 1),
    date(2025, 6, 30),
    400.0,
    balance=900.0,
  )
  quarterly(
    reports,
    "q-sep25",
    date(2025, 11, 10),
    (jul, date(2025, 9, 30), 101.0),
    balance=901.0,
  )
  reports.covers[CIK] = covers[1]
  annual(
    reports,
    "kt-dec25",
    date(2026, 3, 1),
    jul,
    date(2025, 12, 31),
    203.0,
    form="10-KT",
    balance=902.0,
  )
  calendar_year(reports, 2026, upto=stage)
  return reports


@pytest.mark.parametrize("stage", [2, 3, 4])
def test_the_months_between_two_year_ends_take_no_label_and_the_new_year_does(
  tmp_path, stage
):
  """The year end on record is the new one, so the six months the filer
  reported from July open no year, at every stage of the year after."""
  series = series_facts(
    a_june_year_end_moved_to_december("1231", stage).project(tmp_path)
  )

  assert labels_on_two_periods(series) == {}
  new_year = {
    ("2026-01-01", "2026-03-31"): (2026, "Q1"),
    ("2026-04-01", "2026-06-30"): (2026, "Q2"),
    ("2026-07-01", "2026-09-30"): (2026, "Q3"),
    ("2026-10-01", "2026-12-31"): (2026, "Q4"),
    ("2026-01-01", "2026-12-31"): (2026, "FY"),
  }
  kept = min(stage, 3) if stage < 4 else 5
  assert labelled(series) == {
    ("2024-07-01", "2025-06-30"): (2025, "FY"),
    **dict(list(new_year.items())[:kept]),
  }
  assert labels_of(series)[("2025-07-01", "2025-09-30")] == (0, "")
  assert labels_of(series)[("2025-10-01", "2025-12-31")] == (0, "")
  # The balance sheet the six months end on is no quarter's of the next year.
  assert labels_of(series, ASSETS)[(None, "2025-12-31")] == (0, "")
  assert labels_of(series, ASSETS)[(None, "2026-06-30")] == (2026, "Q2")


@pytest.mark.parametrize("stage", [2, 3, 4])
def test_with_no_year_end_on_record_a_moved_year_end_still_puts_no_label_on_two_dates(
  tmp_path, stage
):
  series = series_facts(
    a_june_year_end_moved_to_december(None, stage).project(tmp_path)
  )

  assert labels_on_two_periods(series) == {}


@ON_RECORD
def test_of_two_stated_years_that_overlap_one_is_the_fiscal_year(tmp_path, year_end):
  """A June year end, then a whole calendar year reported over its second
  half: two annual reports whose years share six months. The calendar year
  ends on the year end on record, and ends later."""
  reports = Reports(year_end)
  jul = date(2023, 7, 1)
  quarterly(
    reports,
    "q-sep23",
    date(2023, 11, 10),
    (jul, date(2023, 9, 30), 10.0),
    balance=901.0,
  )
  quarterly(
    reports,
    "q-dec23",
    date(2024, 2, 10),
    (date(2023, 10, 1), date(2023, 12, 31), 20.0),
    (jul, date(2023, 12, 31), 30.0),
    balance=902.0,
  )
  quarterly(
    reports,
    "q-mar24",
    date(2024, 5, 10),
    (date(2024, 1, 1), date(2024, 3, 31), 30.0),
    (jul, date(2024, 3, 31), 60.0),
    balance=903.0,
  )
  annual(
    reports, "k-jun24", date(2024, 9, 20), jul, date(2024, 6, 30), 100.0, balance=904.0
  )
  quarterly(
    reports,
    "q-sep24",
    date(2024, 11, 10),
    (date(2024, 7, 1), date(2024, 9, 30), 50.0),
    (date(2024, 1, 1), date(2024, 9, 30), 120.0),
    balance=905.0,
  )
  annual(
    reports,
    "k-dec24",
    date(2025, 3, 20),
    date(2024, 1, 1),
    date(2024, 12, 31),
    180.0,
    balance=906.0,
  )
  calendar_year(reports, 2025)
  series = series_facts(reports.project(tmp_path))

  # No label on two dates: not a year's, not a quarter's, not twelve trailing
  # months'.
  assert labels_on_two_periods(series) == {}
  revenue = labels_of(series)
  assert revenue[("2024-01-01", "2024-12-31")] == (2024, "FY")
  # The June year keeps its figures and names no year; its first two quarters
  # are in no fiscal year, and its last two are the calendar year's first.
  assert revenue[("2023-07-01", "2024-06-30")] == (0, "")
  assert revenue[("2023-07-01", "2023-09-30")] == (0, "")
  assert revenue[("2023-10-01", "2023-12-31")] == (0, "")
  assert revenue[("2024-01-01", "2024-03-31")] == (2024, "Q1")
  assert revenue[("2024-04-01", "2024-06-30")] == (2024, "Q2")
  assert revenue[("2024-07-01", "2024-09-30")] == (2024, "Q3")
  assert revenue[("2024-10-01", "2024-12-31")] == (2024, "Q4")
  assert labels_of(series, ASSETS)[(None, "2024-06-30")] == (2024, "Q2")
  assert labels_of(series, ASSETS)[(None, "2024-12-31")] == (2024, "FY")


@pytest.mark.parametrize(
  ("year_end", "covers"),
  [
    # The record still says June. The cover pages of the reports on the new
    # calendar say December, and that is what shows the move.
    ("0630", (6, 12)),
    ("0630", (12, 12)),
    (None, (6, 12)),
  ],
)
def test_a_record_not_yet_moved_does_not_hide_a_move_the_cover_pages_show(
  tmp_path, year_end, covers
):
  series = series_facts(
    a_june_year_end_moved_to_december(year_end, 2, covers).project(tmp_path)
  )

  assert labels_on_two_periods(series) == {}
  assert labelled(series) == {
    ("2024-07-01", "2025-06-30"): (2025, "FY"),
    ("2026-01-01", "2026-03-31"): (2026, "Q1"),
    ("2026-04-01", "2026-06-30"): (2026, "Q2"),
  }


@pytest.mark.parametrize("stage", [2, 3, 4])
def test_a_record_not_yet_moved_and_no_cover_page_still_puts_no_label_on_two_dates(
  tmp_path, stage
):
  series = series_facts(
    a_june_year_end_moved_to_december("0630", stage).project(tmp_path)
  )

  assert labels_on_two_periods(series) == {}


def a_fiscal_year(
  reports: Reports, tag: str, start: date, ends: list[date], upto: int = 4
):
  """One fiscal year from ``start`` whose quarters end on ``ends``, as far
  as ``upto`` reports (4 is the annual report too), each quarter worth 100."""
  starts = [start] + [end + DAY for end in ends[:3]]
  for n in range(min(upto, 3)):
    to_date = None if n == 0 else (start, ends[n], 100.0 * (n + 1))
    quarterly(
      reports,
      f"q{n + 1}-{tag}",
      ends[n] + timedelta(days=40),
      (starts[n], ends[n], 100.0),
      to_date,
      balance=900.0 + n,
    )
  if upto >= 4:
    annual(
      reports,
      f"k-{tag}",
      ends[3] + timedelta(days=50),
      start,
      ends[3],
      400.0,
      balance=990.0,
    )


def _calendar(year: int) -> list[date]:
  return [date(year, 3, 31), date(year, 6, 30), date(year, 9, 30), date(year, 12, 31)]


def _labels_from(series, day: str) -> set[tuple]:
  return {label for period, label in labelled(series).items() if period[1] >= day}


# Fiscal 2026, three quarters in, with the trailing twelve months at each.
IN_PROGRESS = {(2026, f"Q{n}{trailing}") for n in (1, 2, 3) for trailing in ("", "TTM")}


@pytest.mark.parametrize(
  "year_end",
  # The filer's own; a day that is none of its year ends, as the record is
  # wrong for some filers that never moved theirs; and none on record.
  ["1231", "0630", "0513", None],
)
def test_a_filer_with_years_behind_it_is_placed_by_them_whatever_is_on_record(
  tmp_path, year_end
):
  reports = Reports(year_end)
  calendar_year(reports, 2024)
  calendar_year(reports, 2025)
  calendar_year(reports, 2026, upto=3)
  series = series_facts(reports.project(tmp_path))

  assert labels_on_two_periods(series) == {}
  assert _labels_from(series, "2026-01-01") == IN_PROGRESS
  assert labelled(series, ASSETS)[(None, "2026-06-30")] == (2026, "Q2")
  assert not [name for name in reports.counts if "placed in no year" in name]


@pytest.mark.parametrize("year_end", ["0103", "1226"])
def test_a_year_of_weeks_is_placed_where_the_record_is_a_day_past_the_week(
  tmp_path, year_end
):
  """Years that end 28 December 2024 and 3 January 2026: a record of
  26 December is eight days from the second."""

  def of_weeks(first: date, weeks=(13, 13, 13, 13)) -> list[date]:
    return [end for _, end in _weeks(first, weeks)]

  reports = Reports(year_end)
  a_fiscal_year(reports, "2024", date(2023, 12, 31), of_weeks(date(2023, 12, 31)))
  a_fiscal_year(
    reports, "2025", date(2024, 12, 29), of_weeks(date(2024, 12, 29), (13, 13, 13, 14))
  )
  a_fiscal_year(reports, "2026", date(2026, 1, 4), of_weeks(date(2026, 1, 4)), upto=3)
  series = series_facts(reports.project(tmp_path))

  assert labels_on_two_periods(series) == {}
  assert _labels_from(series, "2026-01-04") == IN_PROGRESS


@ON_RECORD
def test_a_year_end_moved_in_the_past_keeps_every_label_and_trailing_value(
  tmp_path, year_end
):
  """September years to 2024, a quarter between, then calendar years: the
  record is December, and the September years are the filer's own."""
  reports = Reports(year_end)
  for year in (2023, 2024):
    ends = [
      date(year - 1, 12, 31),
      date(year, 3, 31),
      date(year, 6, 30),
      date(year, 9, 30),
    ]
    a_fiscal_year(reports, f"s{year}", date(year - 1, 10, 1), ends)
  annual(
    reports, "kt-2024", date(2025, 2, 20), date(2024, 10, 1), date(2024, 12, 31), 100.0
  )
  a_fiscal_year(reports, "2025", date(2025, 1, 1), _calendar(2025))
  a_fiscal_year(reports, "2026", date(2026, 1, 1), _calendar(2026), upto=3)
  series = series_facts(reports.project(tmp_path))

  assert labels_on_two_periods(series) == {}
  named = set(labelled(series).values())
  # The trailing twelve months of a year on the old calendar are written.
  assert {(2024, "Q1TTM"), (2024, "Q2TTM"), (2024, "Q3TTM")} <= named
  assert {(year, f"Q{n}") for year in (2023, 2024, 2025) for n in (1, 2, 3, 4)} <= named
  assert {(2023, "FY"), (2024, "FY"), (2025, "FY")} | IN_PROGRESS <= named
  # The quarter between the two calendars is in no fiscal year.
  assert labels_of(series)[("2024-10-01", "2024-12-31")] == (0, "")


@pytest.mark.parametrize("year_end", ["0630", "1231", None])
def test_years_that_overlap_and_are_named_apart_both_keep_their_labels(
  tmp_path, year_end
):
  """A December year end moved to June, and the whole year to June then
  reported: calendar 2023 and July 2023 to June 2024 share six months and
  take two names, so no label of theirs is on two dates."""
  reports = Reports(year_end)
  a_fiscal_year(reports, "2023", date(2023, 1, 1), _calendar(2023))
  jul = date(2023, 7, 1)
  quarterly(
    reports,
    "q3-j24",
    date(2024, 5, 10),
    (date(2024, 1, 1), date(2024, 3, 31), 100.0),
    (jul, date(2024, 3, 31), 300.0),
    balance=902.0,
  )
  annual(
    reports, "k-j24", date(2024, 8, 20), jul, date(2024, 6, 30), 400.0, balance=990.0
  )
  ends = [date(2024, 9, 30), date(2024, 12, 31), date(2025, 3, 31), date(2025, 6, 30)]
  a_fiscal_year(reports, "j25", date(2024, 7, 1), ends)
  series = series_facts(reports.project(tmp_path))

  assert labels_on_two_periods(series) == {}
  revenue = labels_of(series)
  assert revenue[("2023-01-01", "2023-12-31")] == (2023, "FY")
  assert revenue[("2023-07-01", "2024-06-30")] == (2024, "FY")
  assert revenue[("2024-07-01", "2025-06-30")] == (2025, "FY")
  assert revenue[("2023-07-01", "2023-09-30")] == (2023, "Q3")
  assert revenue[("2024-01-01", "2024-03-31")] == (2024, "Q3")


@pytest.mark.parametrize("year_end", ["1231", "0531"])
def test_a_year_on_a_new_calendar_keeps_its_label_where_the_record_is_the_old_one(
  tmp_path, year_end
):
  """A December year end moved to May: calendar 2025 is fiscal 2025 and June
  2025 to May 2026 is fiscal 2026, whichever of the two is on record."""
  reports = Reports(year_end)
  calendar_year(reports, 2024)
  calendar_year(reports, 2025)
  jun = date(2025, 6, 1)
  quarterly(
    reports,
    "q3-m26",
    date(2026, 4, 10),
    (date(2025, 12, 1), date(2026, 2, 28), 100.0),
    (jun, date(2026, 2, 28), 300.0),
    balance=902.0,
  )
  annual(
    reports, "k-m26", date(2026, 7, 20), jun, date(2026, 5, 31), 400.0, balance=990.0
  )
  series = series_facts(reports.project(tmp_path))

  assert labels_on_two_periods(series) == {}
  revenue = labels_of(series)
  assert revenue[("2025-01-01", "2025-12-31")] == (2025, "FY")
  assert revenue[("2025-06-01", "2026-05-31")] == (2026, "FY")
  assert revenue[("2025-12-01", "2026-02-28")] == (2026, "Q3")


# ---------------------------------------------------------------------------
# Sixty ordinary calendars
# ---------------------------------------------------------------------------


def _month_end(year: int, month: int) -> date:
  return date(year + (month == 12), month % 12 + 1, 1) - DAY


def _nearest_saturday(day: date) -> date:
  before = day - timedelta(days=(day.weekday() - 5) % 7)
  after = before + timedelta(days=7)
  return before if (day - before) <= (after - day) else after


def _calendar_years(kind: str, fye_month: int, pattern: tuple[int, ...], extra_in: int):
  """[(year start, [quarter ends])] for three fiscal years ending 2024..2026."""
  years = []
  if kind == "month":
    for y in (2024, 2025, 2026):
      end = _month_end(y, fye_month)
      start = _month_end(y - 1, fye_month) + DAY
      ends = []
      for q in (1, 2, 3):
        m = (fye_month + 3 * q - 1) % 12 + 1
        yy = start.year if m >= start.month else start.year + 1
        ends.append(_month_end(yy, m))
      years.append((start, [*ends, end]))
  else:
    year_ends = [
      _nearest_saturday(_month_end(y, fye_month)) for y in (2023, 2024, 2025, 2026)
    ]
    for prev, end in pairwise(year_ends):
      start = prev + DAY
      weeks = ((end - start).days + 1) // 7
      shape = list(pattern)
      if weeks == sum(shape) + 1:
        shape[extra_in] += 1
      assert sum(shape) == weeks, (weeks, shape)
      ends, at = [], start
      for n in shape:
        at = at + timedelta(weeks=n)
        ends.append(at - DAY)
      years.append((start, ends))
  return years


def _days(start: date, end: date) -> float:
  return float((end - start).days + 1)


def _sixty_calendars():
  """(cik, [(year start, [quarter ends])]) for sixty filers: month-end years
  ending in any month, and 52/53-week years of 13-13-13-13 (the 53rd week in
  the fourth quarter or the first), 12-12-12-16 and 16-12-12-12 weeks."""
  filers = 0
  for kind, pattern, extra in (
    ("month", (0,), 0),
    ("week", (13, 13, 13, 13), 3),
    ("week", (13, 13, 13, 13), 0),
    ("week", (12, 12, 12, 16), 3),
    ("week", (16, 12, 12, 12), 0),
  ):
    for fye_month in range(1, 13):
      filers += 1
      yield f"{filers:010d}", _calendar_years(kind, fye_month, pattern, extra)


def _named(year_start: date) -> int:
  """The calendar year a fiscal year ends in, a year that runs a few days
  into January still being the year before."""
  return (
    date(year_start.year + 1, year_start.month, min(year_start.day, 28))
    - timedelta(days=14)
  ).year


def _on_record(years, record: str) -> str | None:
  """A filer's fiscal year end as the graph holds it. ``its own``: the month
  and day its latest year ends, which a year of weeks moves a few days from
  year to year. ``another``: a day six months from any of its year ends, as
  the record is wrong for some filers. ``none``: nothing on record."""
  end = years[-1][1][-1]
  if record == "none":
    return None
  if record == "another":
    return f"{(end.month + 5) % 12 + 1:02d}{min(end.day, 28):02d}"
  return f"{end:%m%d}"


@pytest.mark.parametrize("record", ["its own", "another", "none"])
@pytest.mark.parametrize("last_year_reported", [True, False])
def test_sixty_ordinary_calendars_are_labelled_by_their_fiscal_calendar(
  tmp_path, last_year_reported, record
):
  """Every filer earns one unit a day, so a flow that is not the days in its
  period is a gap or an overlap. Run with every annual report in, and with
  the last year still in progress; with each filer's fiscal year end on
  record, with a record that is wrong, and with none. A filer with years
  behind it is placed by them, whatever is on record."""
  reports = Reports()
  expect: dict[tuple, tuple[int, str]] = {}
  filers = 0
  for cik, years in _sixty_calendars():
    filers += 1
    reports.year_ends[cik] = _on_record(years, record)
    for year_start, ends in years:
      named = _named(year_start)
      quarter_start = year_start
      for i, end in enumerate(ends, 1):
        if i == 4 and not last_year_reported and year_start == years[-1][0]:
          break
        name = reports.report(
          f"{cik}-{end}", "10-K" if i == 4 else "10-Q", end + timedelta(days=40), cik
        )
        spans = [(year_start, end)]
        if 1 < i < 4:
          spans.append((quarter_start, end))
        for start, stop in spans:
          reports.states(name, start, stop, _days(start, stop))
        reports.states(
          name,
          year_start,
          end,
          _days(year_start, end),
          row=OPERATING_CASH,
          statement="cashflow",
        )
        reports.states(name, None, end, 1.0, row=ASSETS, statement="balance")
        expect[(cik, "q", quarter_start, end)] = (named, f"Q{i}")
        if i == 4:
          expect[(cik, "y", year_start, end)] = (named, "FY")
        quarter_start = end + DAY

  series = [
    fact
    for fact in series_facts(reports.project(tmp_path))
    if fact["reading"] == "standardized"
  ]
  problems: Counter[str] = Counter()
  shown: dict[str, list] = defaultdict(list)
  seen_labels: dict[tuple, set] = defaultdict(set)

  def note(kind: str, detail) -> None:
    problems[kind] += 1
    if len(shown[kind]) < 4:
      shown[kind].append(detail)

  flows = 0
  for fact in series:
    # The two flow statements the filers state, and nothing computed from them.
    if fact["statement"] not in ("income", "cashflow"):
      continue
    flows += 1
    cik = fact["filer"].removeprefix("entity-")
    start, end = date.fromisoformat(fact["start"]), date.fromisoformat(fact["end"])
    span = f"{start}/{end}"
    length = _days(start, end)
    year, period = fact["fiscal_year"], fact["fiscal_period"]
    if abs(fact["value"] - length) > 1e-6:
      note(
        "flow value is not the days in its period (gap or overlap)",
        (cik, fact["statement"], span, fact["value"], fact["basis"], period),
      )
    if period.endswith("TTM"):
      if not 350 <= length <= 380:
        note("trailing period is not a year long", (cik, span, length))
      continue
    want = expect.get((cik, "y" if length >= 350 else "q", start, end))
    if want is None:
      note(
        "a period the filer has no quarter or year for",
        (cik, fact["statement"], span, fact["basis"], year, period),
      )
      continue
    if period == "" and year == 0:
      note("unlabelled (inferred) quarter", (cik, fact["statement"], span))
      continue
    if (year, period) != want:
      note(
        "label differs from the fiscal calendar",
        (cik, fact["statement"], span, (year, period), want),
      )
    seen_labels[(cik, fact["statement"], year, period)].add(span)
  for label, spans in seen_labels.items():
    if len(spans) > 1:
      note("one label on two periods", (label, sorted(spans)))

  assert filers == 60
  # On each flow statement: four quarters and the year, three times, and the
  # trailing twelve months at three quarter ends of the second and third
  # years. A year in progress has three quarters and no fourth or year.
  assert flows == 60 * 2 * (21 if last_year_reported else 19)
  assert dict(problems) == {}, dict(shown)


@pytest.mark.parametrize(
  ("first_period", "record", "cover_page", "labelled_flows", "labelled_sheets"),
  [
    # A company in its first year as a registrant: every quarter and balance
    # sheet is named by its fiscal calendar, from its year end alone.
    ("opens its year", "its own", False, 360, 180),
    # Its statements begin a month into the year: nothing is named.
    ("a month into its year", "its own", False, 0, 0),
    # Nothing on record, or a record that is wrong and nothing else: the
    # dates cannot tell the two apart.
    ("opens its year", "none", False, 0, 0),
    ("opens its year", "another", False, 0, 0),
    # The month on its reports' own cover pages outranks a wrong record, and
    # stands in for a missing one.
    ("opens its year", "another", True, 360, 180),
    ("opens its year", "none", True, 360, 180),
    ("two months into its year", "none", True, 0, 0),
  ],
)
def test_sixty_calendars_as_first_year_registrants(
  tmp_path, first_period, record, cover_page, labelled_flows, labelled_sheets
):
  """The same sixty calendars, each as a filer whose only reports are the
  three quarterly reports of its newest year: no annual report before them
  and none yet."""
  reports = Reports()
  expect: dict[tuple, tuple[int, str]] = {}
  into = {"opens its year": 0, "a month into its year": 31}.get(first_period, 62)
  for cik, years in _sixty_calendars():
    reports.year_ends[cik] = _on_record(years, record)
    year_start, ends = years[-1]
    reports.covers[cik] = ends[-1].month if cover_page else None
    began = year_start + timedelta(days=into)
    quarter_start = year_start
    for i, end in enumerate(ends[:3], 1):
      name = reports.report(f"{cik}-{end}", "10-Q", end + timedelta(days=40), cik)
      spans = [(began, end)] + ([(quarter_start, end)] if i > 1 else [])
      for start, stop in spans:
        reports.states(name, start, stop, _days(start, stop))
      reports.states(
        name, began, end, _days(began, end), row=OPERATING_CASH, statement="cashflow"
      )
      reports.states(name, None, end, 1.0, row=ASSETS, statement="balance")
      expect[(cik, quarter_start.isoformat(), end.isoformat())] = (
        _named(year_start),
        f"Q{i}",
      )
      quarter_start = end + DAY

  series = [
    fact
    for fact in series_facts(reports.project(tmp_path))
    if fact["reading"] == "standardized" and fact["fiscal_period"]
  ]
  flows = [fact for fact in series if fact["statement"] in ("income", "cashflow")]
  sheets = [fact for fact in series if fact["statement"] == "balance"]
  wrong = [
    fact
    for fact in flows
    if expect.get((fact["filer"].removeprefix("entity-"), fact["start"], fact["end"]))
    != (fact["fiscal_year"], fact["fiscal_period"])
  ]

  assert wrong == []
  assert (len(flows), len(sheets)) == (labelled_flows, labelled_sheets)
  unplaced = sum(
    count for name, count in reports.counts.items() if "placed in no year" in name
  )
  assert (unplaced == 0) == (labelled_flows == 360)


# ---------------------------------------------------------------------------
# A read by period type agrees with the label
# ---------------------------------------------------------------------------


def _weeks(first_day: date, weeks: tuple[int, ...]) -> list[tuple[date, date]]:
  """(start, end) of each quarter of a year laid out in weeks."""
  quarters, start = [], first_day
  for count in weeks:
    end = start + timedelta(weeks=count) - DAY
    quarters.append((start, end))
    start = end + DAY
  return quarters


LAYOUTS = {
  # ticker -> (cik, weeks a quarter, the long quarter, its days)
  "LATE": ("0000000011", (12, 12, 12, 16), "Q4", 112),
  "LEAP": ("0000000012", (12, 12, 12, 17), "Q4", 119),
  "EARLY": ("0000000013", (16, 12, 12, 12), "Q1", 112),
}
YEAR_OPENS = date(2024, 12, 29)


@pytest.fixture
def week_filers(tmp_path, graph) -> dict[str, list[tuple[date, date]]]:
  """Three filers whose fiscal 2025 has one quarter of sixteen or seventeen
  weeks, each earning one unit a day. Returns ticker -> its four quarters."""
  reports = Reports()
  laid_out = {}
  for ticker, (cik, weeks, _, _) in LAYOUTS.items():
    quarters = _weeks(YEAR_OPENS, weeks)
    laid_out[ticker] = quarters
    for place, (start, end) in enumerate(quarters, 1):
      name = reports.report(
        f"{ticker}-{place}", "10-K" if place == 4 else "10-Q", end + 40 * DAY, cik
      )
      reports.states(name, YEAR_OPENS, end, _days(YEAR_OPENS, end))
      if 1 < place < 4:
        reports.states(name, start, end, _days(start, end))
  graph.load(
    reports.project(tmp_path),
    {f"entity-{cik}": ticker for ticker, (cik, *_) in LAYOUTS.items()},
  )
  return laid_out


def _periods(facts: list[dict]) -> list[tuple[str, str, float]]:
  return sorted((f["period_start"], f["period_end"], f["value"]) for f in facts)


@pytest.mark.parametrize("ticker", sorted(LAYOUTS))
async def test_a_quarterly_read_returns_every_quarter_the_series_labels(
  graph, week_filers, ticker
):
  quarters = week_filers[ticker]
  facts = await fact_grid(
    graph,
    elements=[REVENUE],
    entities=[ticker],
    fiscal_year=2025,
    period_type="quarterly",
  )

  assert _periods(facts) == [
    (start.isoformat(), end.isoformat(), _days(start, end)) for start, end in quarters
  ]
  assert LAYOUTS[ticker][3] in {
    (date.fromisoformat(f["period_end"]) - date.fromisoformat(f["period_start"])).days
    + 1
    for f in facts
  }


@pytest.mark.parametrize("ticker", sorted(LAYOUTS))
async def test_a_quarter_asked_for_by_label_is_the_same_with_and_without_quarterly(
  graph, week_filers, ticker
):
  _, _, label, days = LAYOUTS[ticker]
  start, end = week_filers[ticker][int(label[1]) - 1]
  asked = {"elements": [REVENUE], "entities": [ticker], "fiscal_year": 2025}

  by_label = await fact_grid(graph, **asked, fiscal_period=label)
  both = await fact_grid(graph, **asked, fiscal_period=label, period_type="quarterly")

  assert _periods(by_label) == [(start.isoformat(), end.isoformat(), float(days))]
  assert _periods(both) == _periods(by_label)


async def test_a_half_year_is_not_a_quarter(graph, week_filers):
  # EARLY's second report states twenty-eight weeks to date: 196 days.
  start, end = YEAR_OPENS, week_filers["EARLY"][1][1]
  assert _days(start, end) == 196
  asked = {"elements": [REVENUE], "entities": ["EARLY"]}

  every = await fact_grid(graph, **asked, periods=[end.isoformat()])
  quarterly = await fact_grid(
    graph, **asked, periods=[end.isoformat()], period_type="quarterly"
  )

  assert (start.isoformat(), end.isoformat(), 196.0) in _periods(every)
  assert [f["period_start"] for f in quarterly] == [
    week_filers["EARLY"][1][0].isoformat()
  ]


# Period lengths in days, either side of every bound.
LENGTHS = (79, 80, 84, 100, 101, 112, 119, 120, 121, 196, 349, 350, 364, 371, 380, 381)
OPENS = date(2025, 1, 6)
TENANT = "kgffffffffffffffff01"


@pytest.fixture
def lengths_graph(graph) -> Graph:
  """One filer with a fact of each length three ways: on a standardized row,
  on a filed element of a report's income statement, and at a date."""
  graph.entity("ent", "SPAN")
  graph.conn.execute("CREATE (:Unit {identifier: 'unit-usd', value: 'USD'})")
  graph.conn.execute("CREATE (:Report {identifier: 'report', form: '10-K'})")
  graph.conn.execute(
    "CREATE (:FactSet {identifier: 'standardized', factset_type: 'standardized', "
    "provenance: $provenance})",
    {"provenance": json.dumps({"statement": "income", "scope": "filing"})},
  )
  graph.conn.execute("CREATE (:FactSet {identifier: 'filed', factset_type: 'report'})")
  graph.conn.execute(
    "CREATE (:Structure {identifier: 'income', canonical_type: 'income_statement'})"
  )
  graph.conn.execute(
    "MATCH (s:Structure {identifier: 'income'}), (fs:FactSet {identifier: 'filed'}) "
    "CREATE (s)-[:STRUCTURE_HAS_FACT_SET]->(fs)"
  )
  for days in LENGTHS:
    end = OPENS + timedelta(days=days - 1)
    graph.fact(f"standardized-{days}", "ent", REVENUE, OPENS, end, days, "standardized")
    graph.fact(
      f"filed-{days}", "ent", FILED_REVENUE, OPENS, end, days, "filed", "report"
    )
  graph.fact("standardized-0", "ent", REVENUE, None, OPENS, 0.0, "standardized")
  graph.fact("filed-0", "ent", FILED_REVENUE, None, OPENS, 0.0, "filed", "report")
  return graph


async def _standardized_rows(graph: Graph, period_type: str) -> set[int]:
  facts = await fact_grid(
    graph, elements=[REVENUE], entities=["SPAN"], period_type=period_type
  )
  return {int(fact["value"]) for fact in facts}


async def _filed_elements(graph: Graph, period_type: str) -> set[int]:
  facts = await fact_grid(
    graph, elements=[FILED_REVENUE], entities=["SPAN"], period_type=period_type
  )
  return {int(fact["value"]) for fact in facts}


async def _a_tenant_graph(graph: Graph, period_type: str) -> set[int]:
  with (
    patch.object(fact_query, "_outside_entity_ids", return_value=[]),
    patch.object(fact_query, "_group_labels", return_value={}),
  ):
    facts = await fact_grid(
      graph, TENANT, elements=[FILED_REVENUE], period_type=period_type
    )
  return {int(fact["value"]) for fact in facts}


async def _the_statement_view(graph: Graph, period_type: str) -> set[int]:
  query, parameters = build_financial_statement_query(
    statement_type="income_statement",
    report_id="report",
    period_type=period_type,
    limit=300,
  )
  return {int(row["value"]) for row in graph.rows(query, parameters)}


def _of(bounds: tuple[int, int]) -> set[int]:
  return {days for days in LENGTHS if bounds[0] <= days <= bounds[1]}


@pytest.mark.parametrize(
  "read",
  [_standardized_rows, _filed_elements, _a_tenant_graph, _the_statement_view],
  ids=lambda read: read.__name__.strip("_"),
)
@pytest.mark.parametrize(
  ("period_type", "lengths"),
  [
    ("quarterly", _of(QUARTER_DAYS)),
    ("annual", _of(YEAR_DAYS)),
    ("instant", {0}),
  ],
)
async def test_every_read_by_period_type_takes_the_series_own_bounds(
  lengths_graph, read, period_type, lengths
):
  assert await read(lengths_graph, period_type) == lengths


def test_a_quarter_and_a_year_are_as_long_as_the_series_says():
  # Seventeen weeks are 119 days; four calendar months are 120 or more.
  assert _of(QUARTER_DAYS) == {80, 84, 100, 101, 112, 119}
  assert _of(YEAR_DAYS) == {350, 364, 371, 380}
  for days in LENGTHS:
    end = OPENS + timedelta(days=days - 1)
    assert is_quarter(OPENS, end) == (days in _of(QUARTER_DAYS))
    # The graph's own name for a year-long period is what an annual read
    # filters on: it has to mean the lengths the projection labels a year.
    assert (period_row(OPENS, end)["duration_type"] == "annual") == (
      days in _of(YEAR_DAYS)
    )


# ---------------------------------------------------------------------------
# The fact grid on the same filers
# ---------------------------------------------------------------------------


def filed_beside(graph: Graph, reports: Reports, focus: dict[str, tuple[int, str]]):
  """The filer's own revenue fact for every income span a report states, on
  a report that names its fiscal year and period as the filer does: what the
  fact grid falls back to where a filer has no standardized value."""
  graph.conn.execute("CREATE (:FactSet {identifier: 'filed', factset_type: 'report'})")
  for filing in reports.filings:
    year, period = focus[filing["filing"]]
    graph.conn.execute(
      "MATCH (r:Report {identifier: $id}) SET r.form = $form, "
      "r.fiscal_year_focus = $year, r.fiscal_period_focus = $period, "
      "r.accession_number = $id",
      {
        "id": f"report-{filing['filing']}",
        "form": filing["form"],
        "year": year,
        "period": period,
      },
    )
  stated = [
    value
    for value in reports.values
    if value["row"] == REVENUE and value["reading"] == "standardized"
  ]
  for n, value in enumerate(stated):
    graph.fact(
      f"filed-{n}",
      f"entity-{CIK}",
      FILED_REVENUE,
      value["period_start"],
      value["period_end"],
      value["value"],
      "filed",
      f"report-{value['filing']}",
    )


def _answers(facts: list[dict]) -> list[tuple]:
  return sorted(
    (f["element_id"], f["period_start"], f["period_end"], f["value"], f.get("source"))
    for f in facts
  )


async def test_a_first_year_registrants_quarter_is_one_standardized_row_in_the_grid(
  tmp_path, graph
):
  reports = Reports("1231")
  calendar_year(reports, 2026, upto=3)
  graph.load(reports.project(tmp_path), {f"entity-{CIK}": "NEW"})
  filed_beside(graph, reports, {f"q{n}-2026": (2026, f"Q{n}") for n in (1, 2, 3)})
  asked = {"entities": ["NEW"], "fiscal_year": 2026, "fiscal_period": "Q2"}
  quarter = [(REVENUE, "2026-04-01", "2026-06-30", 100.0, "standardized")]

  assert _answers(await fact_grid(graph, elements=[REVENUE], **asked)) == quarter
  # The plain concept is answered by the same row, not by the filer's own
  # quarter and six months to date.
  assert _answers(await fact_grid(graph, canonical_concepts=["revenue"], **asked)) == (
    quarter
  )


@pytest.mark.parametrize("year_end", ["1231", "0630"])
async def test_a_wrong_record_changes_nothing_the_grid_returns_for_a_filer_with_history(
  tmp_path, graph, year_end
):
  reports = Reports(year_end)
  calendar_year(reports, 2024)
  calendar_year(reports, 2025)
  calendar_year(reports, 2026, upto=3)
  graph.load(reports.project(tmp_path), {f"entity-{CIK}": "WRNG"})
  focus = {
    f"q{n}-{year}": (year, f"Q{n}") for year in (2024, 2025, 2026) for n in (1, 2, 3)
  }
  focus |= {f"k-{year}": (year, "FY") for year in (2024, 2025)}
  filed_beside(graph, reports, focus)
  asked = {"entities": ["WRNG"], "fiscal_year": 2026, "fiscal_period": "Q2"}
  quarter = [(REVENUE, "2026-04-01", "2026-06-30", 100.0, "standardized")]

  assert _answers(await fact_grid(graph, elements=[REVENUE], **asked)) == quarter
  assert _answers(await fact_grid(graph, canonical_concepts=["revenue"], **asked)) == (
    quarter
  )
  trailing = await fact_grid(
    graph, elements=[REVENUE], entities=["WRNG"], fiscal_year=2026, fiscal_period="TTM"
  )
  assert sorted(f["period_end"] for f in trailing) == [
    "2026-03-31",
    "2026-06-30",
    "2026-09-30",
  ]


async def test_the_series_name_for_a_year_that_ends_in_january_finds_its_quarter(
  tmp_path, graph
):
  reports = Reports("0131")
  feb = date(2026, 2, 1)
  quarterly(reports, "q1", date(2026, 6, 5), (feb, date(2026, 4, 30), 100.0))
  quarterly(
    reports,
    "q2",
    date(2026, 9, 5),
    (date(2026, 5, 1), date(2026, 7, 31), 100.0),
    (feb, date(2026, 7, 31), 200.0),
  )
  graph.load(reports.project(tmp_path), {f"entity-{CIK}": "JAN"})

  facts = await fact_grid(
    graph, elements=[REVENUE], entities=["JAN"], fiscal_year=2027, fiscal_period="Q2"
  )

  assert _answers(facts) == [
    (REVENUE, "2026-05-01", "2026-07-31", 100.0, "standardized")
  ]


async def test_after_a_year_end_moved_a_fiscal_read_returns_the_new_years_quarter(
  tmp_path, graph
):
  """Fiscal 2026, second quarter, after the second quarterly report of the
  new calendar: April to June 2026, never October to December 2025."""
  reports = a_june_year_end_moved_to_december("1231", 2)
  graph.load(reports.project(tmp_path), {f"entity-{CIK}": "MOVE"})
  asked = {"entities": ["MOVE"], "fiscal_year": 2026, "fiscal_period": "Q2"}

  revenue = await fact_grid(graph, elements=[REVENUE], **asked)
  assets = await fact_grid(graph, canonical_concepts=["total_assets"], **asked)

  assert _answers(revenue) == [
    (REVENUE, "2026-04-01", "2026-06-30", 100.0, "standardized")
  ]
  assert [(f["period_end"], f["value"]) for f in assets] == [("2026-06-30", 901.0)]


async def test_of_a_quarter_and_the_span_since_a_filer_began_a_quarterly_read_returns_the_quarter(
  tmp_path, graph
):
  """Both a quarter long, both ending the same day: the series keeps the
  shorter for the quarter, and so does a read by period type."""
  reports = Reports("1231")
  began = date(2026, 3, 5)
  quarterly(
    reports,
    "q2",
    date(2026, 8, 10),
    (date(2026, 4, 1), date(2026, 6, 30), 30.0),
    (began, date(2026, 6, 30), 40.0),
  )
  quarterly(
    reports,
    "q3",
    date(2026, 11, 10),
    (date(2026, 7, 1), date(2026, 9, 30), 35.0),
    (began, date(2026, 9, 30), 75.0),
  )
  graph.load(reports.project(tmp_path), {f"entity-{CIK}": "BGN"})
  filed_beside(graph, reports, {"q2": (2026, "Q2"), "q3": (2026, "Q3")})
  asked = {"entities": ["BGN"], "period_type": "quarterly"}
  quarters = [("2026-04-01", "2026-06-30", 30.0), ("2026-07-01", "2026-09-30", 35.0)]

  for selector in (
    {"elements": [REVENUE]},
    {"elements": [FILED_REVENUE]},
    {"canonical_concepts": ["revenue"]},
  ):
    assert _periods(await fact_grid(graph, **selector, **asked)) == quarters, selector
  # Without the period type the span since the filer began is still there.
  every = await fact_grid(
    graph, elements=[REVENUE], entities=["BGN"], periods=["2026-06-30"]
  )
  assert ("2026-03-05", "2026-06-30", 40.0) in _periods(every)


# ---------------------------------------------------------------------------
# A metric follows the label of what it was computed from
# ---------------------------------------------------------------------------

CURRENT_ASSETS, CURRENT_LIABILITIES = (
  "rs-gaap:AssetsCurrent",
  "rs-gaap:LiabilitiesCurrent",
)
CURRENT_RATIO = "rs-metric:CurrentRatio"


def _metric_facts(out: Path, reading: str = "standardized") -> dict[str, tuple]:
  """period end -> (value, fiscal year, fiscal period) of the current ratio."""
  nodes, rels = out / "nodes", out / "relationships"
  found = duckdb.connect().execute(
    f"""
    SELECT p.end_date, f.numeric_value, f.fiscal_year, f.fiscal_period
    FROM '{nodes}/Fact.parquet' f
    JOIN '{rels}/FACT_SET_CONTAINS_FACT.parquet' c ON c."to" = f.identifier
    JOIN '{nodes}/FactSet.parquet' s ON s.identifier = c."from"
    JOIN '{rels}/FACT_HAS_PERIOD.parquet' hp ON hp."from" = f.identifier
    JOIN '{nodes}/Period.parquet' p ON p.identifier = hp."to"
    JOIN '{rels}/FACT_HAS_ELEMENT.parquet' he ON he."from" = f.identifier
    JOIN '{nodes}/Element.parquet' e ON e.identifier = he."to"
    WHERE f.basis = 'metric' AND e.qname = ? AND s.factset_type = ?
    """,
    [CURRENT_RATIO, reading],
  )
  return {end: tuple(rest) for end, *rest in found.fetchall()}


def _with_working_capital(reports: Reports) -> Reports:
  """Current assets of 200 and current liabilities of 100 at every balance
  sheet date the reports state."""
  for name, end in sorted(
    {(v["filing"], v["period_end"]) for v in reports.values if v["row"] == ASSETS}
  ):
    reports.states(name, None, end, 200.0, row=CURRENT_ASSETS, statement="balance")
    reports.states(name, None, end, 100.0, row=CURRENT_LIABILITIES, statement="balance")
  return reports


@pytest.mark.parametrize(
  ("opens", "named"),
  [
    # A first-year registrant: the ratio at each quarter's end is named as
    # the balance sheet it was computed from is.
    (
      None,
      {
        "2026-03-31": (2026, "Q1"),
        "2026-06-30": (2026, "Q2"),
        "2026-09-30": (2026, "Q3"),
      },
    ),
    # Statements that begin partway through the year: the balance sheets at
    # its quarter ends name no year, and the ratio is written all the same,
    # naming none.
    (date(2026, 3, 5), {"2026-06-30": (0, ""), "2026-09-30": (0, "")}),
  ],
)
def test_a_metric_at_a_balance_date_is_written_with_that_balance_sheets_label(
  tmp_path, opens, named
):
  reports = Reports("1231")
  calendar_year(reports, 2026, upto=3, opens=opens)
  out = _with_working_capital(reports).project(tmp_path)

  assert _metric_facts(out) == {end: (2.0, *label) for end, label in named.items()}


@pytest.mark.asyncio
async def test_a_ratio_comes_back_from_the_grid_as_a_figure_in_dollars_does(
  tmp_path, graph
):
  reports = Reports("1231")
  calendar_year(reports, 2026)
  graph.load(_with_working_capital(reports).project(tmp_path), {f"entity-{CIK}": "AAA"})
  asked = [CURRENT_RATIO, "rs-metric:WorkingCapital"]
  got = await fact_grid(graph, elements=asked, entity="AAA", fiscal_year=2026)
  assert {fact["element_id"] for fact in got} == set(asked)


INTEREST = "rs-gaap:InterestExpenseNonoperating"
OTHER_INTEREST = "rs-gaap:InterestExpense"
OPERATING_INCOME = "rs-gaap:OperatingIncomeLoss"
COVERAGE = "rs-metric:InterestCoverage"


def _twelve_months(tmp_path, before: str = INTEREST, unit: str = "unit-usd"):
  """(row -> value, check) of the twelve months to March 2026, for a filer
  whose interest was on ``before`` until then and that states 2026 in ``unit``."""
  reports = Reports("1231")
  for name, form, filed, start, end, row, interest in (
    (
      "k-25",
      "10-K",
      date(2026, 2, 20),
      date(2025, 1, 1),
      date(2025, 12, 31),
      before,
      80,
    ),
    (
      "q-25",
      "10-Q",
      date(2025, 4, 20),
      date(2025, 1, 1),
      date(2025, 3, 31),
      before,
      20,
    ),
    (
      "q-26",
      "10-Q",
      date(2026, 4, 20),
      date(2026, 1, 1),
      date(2026, 3, 31),
      INTEREST,
      20,
    ),
  ):
    reports.report(name, form, filed)
    reports.states(name, start, end, float(interest), row=row)
    reports.states(name, start, end, interest * 10.0, row=OPERATING_INCOME)
  for value in reports.values:
    if value["filing"] == "q-26":
      value["unit_id"] = unit
  out = reports.project(tmp_path)
  found = duckdb.connect().execute(
    f"""
    SELECT split_part(uri, '#', -1), numeric_value, check_status
    FROM '{out}/nodes/Fact.parquet' WHERE fiscal_period = 'Q1TTM'
    """
  )
  return {row: (value, check) for row, value, check in found.fetchall()}


def test_twelve_months_across_a_line_that_moved_rows_say_so_and_make_no_metric(
  tmp_path,
):
  whole = _twelve_months(tmp_path)
  assert whole[INTEREST] == (80.0, "") and whole[COVERAGE][0] == 10.0

  moved = tmp_path / "moved"
  moved.mkdir()
  part = _twelve_months(moved, before=OTHER_INTEREST)
  assert part[INTEREST] == (20.0, "one-sided")
  assert part[OTHER_INTEREST] == (60.0, "one-sided")
  assert part[OPERATING_INCOME] == (800.0, "")
  assert COVERAGE not in part


def test_no_twelve_months_are_added_up_across_two_currencies(tmp_path):
  assert _twelve_months(tmp_path, unit="unit-cad") == {}
