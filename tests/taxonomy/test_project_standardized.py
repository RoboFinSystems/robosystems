"""The compiled standardized tables as the graph's nodes and relationships."""

from datetime import date

import duckdb
import pytest
from xbrlkit.schema import node_table
from xbrlkit.serialize.lpg import graph_id

from robosystems.operations.standardization.styles import style_networks
from robosystems.operations.standardization.trailing import TrailingValue
from robosystems.taxonomy.scripts import project_standardized
from robosystems.taxonomy.scripts.compile_standardized import write
from robosystems.taxonomy.scripts.derive_quarters import _place, derive_folders
from robosystems.taxonomy.scripts.derive_quarters import write as write_quarters
from robosystems.taxonomy.scripts.project_standardized import (
  PURE,
  element_id,
  period_row,
  project,
  structure_id,
)

pytestmark = pytest.mark.unit

REVENUE, COSTS, GROSS = (
  "rs-gaap:Revenues",
  "rs-gaap:CostOfRevenue",
  "rs-gaap:GrossProfit",
)
JAN, SEP, OCT, DEC = (
  date(2025, 1, 1),
  date(2025, 9, 30),
  date(2025, 10, 1),
  date(2025, 12, 31),
)
YEAR, NINE = "k-25", "q3-25"


def _filing(filing: str, form: str) -> dict:
  return {
    "schema_version": 3,
    "filing": filing,
    "cik": "0000000001",
    "form": form,
    "report_id": f"report-{filing}",
    "entity_id": "entity-1",
    "style": "CorporateFiler",
    "shape": "corporate",
    "statements": ["income"],
    "fixes_set_aside": [],
  }


def _value(filing: str, end: date, row: str, value: float, **more) -> dict:
  return {
    "filing": filing,
    "statement": "income",
    "period_start": JAN,
    "period_end": end,
    "months": 12 if end == DEC else 9,
    "reading": "standardized",
    "row": row,
    "is_total": False,
    "is_balance": False,
    "value": value,
    "how": "placed",
    "unit": "USD",
    "unit_id": "unit-usd",
    "terms": [],
    "term_weights": [],
    **more,
  }


def _source(filing: str, end: date, line: str, value: float, fact: str, **more) -> dict:
  return {
    "filing": filing,
    "statement": "income",
    "period_start": JAN,
    "period_end": end,
    "reading": "standardized",
    "line": line,
    "label": line,
    "value": value,
    "how": "name",
    "derived_from": [],
    "overridden": False,
    "facts": [fact],
    **more,
  }


@pytest.fixture(scope="module")
def compiled(tmp_path_factory):
  """A fictional filer's year and its nine months: revenue a total it states,
  cost of revenue a row, gross profit a total derived from the two."""
  tmp_path = tmp_path_factory.mktemp("standardized")
  folder = tmp_path / "compiled"
  folder.mkdir()
  write(folder, "filings", [_filing(YEAR, "10-K"), _filing(NINE, "10-Q")])
  write(
    folder,
    "values",
    [
      _value(YEAR, DEC, REVENUE, 500.0, is_total=True, how="stated by the filer"),
      _value(YEAR, DEC, COSTS, 300.0),
      _value(
        YEAR,
        DEC,
        GROSS,
        200.0,
        is_total=True,
        how="derived from the rows",
        terms=[REVENUE, COSTS],
        term_weights=[1.0, -1.0],
      ),
      _value(NINE, SEP, REVENUE, 350.0, is_total=True, how="stated by the filer"),
      _value(NINE, SEP, COSTS, 200.0),
      # A total with no figure is no fact.
      _value(NINE, SEP, GROSS, None, is_total=True, how="not stated"),
    ],
  )
  write(
    folder,
    "sources",
    [
      _source(YEAR, DEC, "us-gaap:Revenues", 500.0, "filed-revenue", total=REVENUE),
      _source(
        YEAR, DEC, "us-gaap:CostOfGoodsSold", 300.0, "filed-cost", row=COSTS, weight=1.0
      ),
      _source(NINE, SEP, "us-gaap:Revenues", 350.0, "filed-revenue-9m", total=REVENUE),
    ],
  )
  quarter = {
    "schema_version": 2,
    "cik": "0000000001",
    "style": "CorporateFiler",
    "statement": "income",
    "reading": "standardized",
    "row": REVENUE,
    "is_total": True,
    "year_start": JAN,
    "quarter": 4,
    "period_start": OCT,
    "period_end": DEC,
    "value": 150.0,
    "how": "difference",
    "one_sided": False,
    "filing": YEAR,
    "less_filing": NINE,
    "quarter_inferred": False,
    "from_start": JAN,
  }
  quarters = write_quarters(tmp_path / "quarters.parquet", [quarter])
  return folder, quarters


def _read(out, table: str) -> list[dict]:
  kind = "nodes" if table[0].isupper() and not table.isupper() else "relationships"
  found = duckdb.connect().execute(f"SELECT * FROM '{out / kind / table}.parquet'")
  columns = [column[0] for column in found.description]
  return [dict(zip(columns, row, strict=True)) for row in found.fetchall()]


def _fact(filing: str, end: date, row: str) -> str:
  return graph_id(
    "fact", f"standardized:{filing}#income#{JAN}/{end}#standardized#{row}"
  )


@pytest.fixture(scope="module")
def projected(compiled, tmp_path_factory):
  folder, quarters = compiled
  out = tmp_path_factory.mktemp("projected") / "graph"
  project(out, [folder], quarters)
  return out


def test_each_value_with_a_figure_is_a_fact_in_its_statements_set(projected):
  facts = {row["identifier"]: row for row in _read(projected, "Fact")}
  assert facts[_fact(YEAR, DEC, REVENUE)]["numeric_value"] == 500.0
  assert _fact(NINE, SEP, GROSS) not in facts
  sets = _read(projected, "FactSet")
  year_set = graph_id("factset", f"standardized:{YEAR}#income#{JAN}/{DEC}#standardized")
  assert {row["factset_type"] for row in sets} == {"standardized"}
  assert {"from": f"report-{YEAR}", "to": year_set} in _read(
    projected, "REPORT_HAS_FACT_SET"
  )
  assert {"from": year_set, "to": _fact(YEAR, DEC, COSTS)} in _read(
    projected, "FACT_SET_CONTAINS_FACT"
  )


def test_a_set_hangs_off_the_styles_structure_and_a_fact_off_its_element(projected):
  _, elements, networks = style_networks("CorporateFiler")
  income = next(n for n in networks if n.statement == "income")
  hung = _read(projected, "STRUCTURE_HAS_FACT_SET")
  sets = {row["to"] for row in hung}
  kinds = {row["identifier"]: row["type"] for row in _read(projected, "Structure")}
  # A filer's metrics hang off their package's structure, not a statement's.
  assert {row["from"] for row in hung if kinds[row["from"]] == "Statement"} == {
    structure_id(income.role)
  }
  assert sets == {row["identifier"] for row in _read(projected, "FactSet")}
  revenue = element_id(elements[REVENUE].namespace_uri, REVENUE)
  assert {"from": _fact(YEAR, DEC, REVENUE), "to": revenue} in _read(
    projected, "FACT_HAS_ELEMENT"
  )
  named = {row["identifier"]: row["qname"] for row in _read(projected, "Element")}
  assert named[revenue] == REVENUE


def test_every_fact_names_what_it_was_made_from(projected):
  lineage = {
    (row["from"], row["to"]): (row["weight"], row["computation"])
    for row in _read(projected, "FACT_DERIVED_FROM_FACT")
  }
  # A total the filer states is the filed fact that states it.
  assert lineage[(_fact(YEAR, DEC, REVENUE), "filed-revenue")] == (1.0, "stated total")
  # A row is the filed facts of the lines placed on it.
  assert lineage[(_fact(YEAR, DEC, COSTS), "filed-cost")] == (1.0, "name")
  # A derived total is the rows it sums, each at its weight.
  gross = _fact(YEAR, DEC, GROSS)
  assert lineage[(gross, _fact(YEAR, DEC, REVENUE))] == (1.0, "sum of rows")
  assert lineage[(gross, _fact(YEAR, DEC, COSTS))] == (-1.0, "sum of rows")


SERIES = "series:0000000001#CorporateFiler#income#standardized"


def _in_series(start: date, end: date, row: str, series: str = SERIES) -> str:
  return graph_id("fact", f"{series}#{start}/{end}#{row}")


def test_a_filers_series_is_one_set_holding_its_year_and_its_quarters(projected):
  series = graph_id("factset", SERIES)
  metrics = graph_id("factset", SERIES.replace("#income#", "#filer_metrics#"))
  assert sorted(_read(projected, "ENTITY_HAS_FACT_SET"), key=str) == sorted(
    [{"from": "entity-1", "to": series}, {"from": "entity-1", "to": metrics}], key=str
  )
  assert series not in {row["to"] for row in _read(projected, "REPORT_HAS_FACT_SET")}
  held = {
    row["to"]
    for row in _read(projected, "FACT_SET_CONTAINS_FACT")
    if row["from"] == series
  }
  # The year the annual report states, every row of it, and the quarter.
  assert held == {
    _in_series(JAN, DEC, REVENUE),
    _in_series(JAN, DEC, COSTS),
    _in_series(JAN, DEC, GROSS),
    _in_series(OCT, DEC, REVENUE),
  }
  # The nine months are a span, not a period of the series.
  assert _in_series(JAN, SEP, REVENUE) not in held
  (described,) = [r for r in _read(projected, "FactSet") if r["identifier"] == series]
  assert '"scope":"entity"' in described["provenance"]
  assert '"policy":"as first reported"' in described["provenance"]


def test_a_year_in_the_series_is_the_filings_fact_and_a_quarter_a_difference(projected):
  facts = {row["identifier"]: row for row in _read(projected, "Fact")}
  year, quarter = _in_series(JAN, DEC, REVENUE), _in_series(OCT, DEC, REVENUE)
  assert facts[year]["numeric_value"] == 500.0
  assert facts[quarter]["numeric_value"] == 150.0
  made_from = {
    (row["from"], row["to"]): (row["weight"], row["computation"])
    for row in _read(projected, "FACT_DERIVED_FROM_FACT")
    if row["from"] in (year, quarter)
  }
  assert made_from == {
    (year, _fact(YEAR, DEC, REVENUE)): (1.0, "as stated"),
    (quarter, _fact(YEAR, DEC, REVENUE)): (1.0, "difference of spans"),
    (quarter, _fact(NINE, SEP, REVENUE)): (-1.0, "difference of spans"),
  }
  assert {"from": quarter, "to": "unit-usd"} in _read(projected, "FACT_HAS_UNIT")
  assert {"from": year, "to": "entity-1"} in _read(projected, "FACT_HAS_ENTITY")


def _folder(tmp_path, filings: list[dict], values: list[dict]):
  folder = tmp_path / "compiled"
  folder.mkdir()
  write(folder, "filings", filings)
  write(folder, "values", values)
  write(folder, "sources", [])
  return folder


def _series_values(out, series: str = SERIES) -> dict[tuple[str, str], float]:
  """(period end, row) -> value, for the facts of one series."""
  con = duckdb.connect()
  rows = con.execute(
    f"""
    SELECT p.end_date, f.uri, f.numeric_value
    FROM '{out}/relationships/FACT_SET_CONTAINS_FACT.parquet' c
    JOIN '{out}/nodes/Fact.parquet' f ON f.identifier = c."to"
    JOIN '{out}/relationships/FACT_HAS_PERIOD.parquet' h ON h."from" = f.identifier
    JOIN '{out}/nodes/Period.parquet' p ON p.identifier = h."to"
    WHERE c."from" = ?
    """,
    [graph_id("factset", series)],
  ).fetchall()
  return {(end, uri.rsplit("#", 1)[-1]): value for end, uri, value in rows}


def test_a_series_needs_no_quarters(tmp_path):
  folder = _folder(
    tmp_path, [_filing(YEAR, "10-K")], [_value(YEAR, DEC, REVENUE, 500.0)]
  )
  project(tmp_path / "out", [folder])

  assert _series_values(tmp_path / "out") == {("2025-12-31", REVENUE): 500.0}


def test_a_period_two_annual_reports_state_comes_whole_from_the_first_filed(tmp_path):
  first = {**_filing("k-first", "10-K"), "filed": date(2026, 2, 1)}
  again = {**_filing("k-again", "10-K"), "filed": date(2026, 6, 1)}
  folder = _folder(
    tmp_path,
    [again, first],
    [
      _value("k-again", DEC, REVENUE, 480.0),
      _value("k-again", DEC, COSTS, 290.0),
      _value("k-first", DEC, REVENUE, 500.0),
    ],
  )
  project(tmp_path / "out", [folder])

  # No row of the later report is mixed in, though the first states fewer.
  assert _series_values(tmp_path / "out") == {("2025-12-31", REVENUE): 500.0}


def test_a_corrected_series_is_whole(tmp_path):
  earlier = date(2024, 12, 31)
  folder = _folder(
    tmp_path,
    [_filing(YEAR, "10-K"), _filing("k-24", "10-K")],
    [
      _value(YEAR, DEC, REVENUE, 500.0),
      _value(YEAR, DEC, REVENUE, 510.0, reading="corrected"),
      {**_value("k-24", earlier, REVENUE, 400.0), "period_start": date(2024, 1, 1)},
    ],
  )
  out = tmp_path / "out"
  project(out, [folder])

  corrected = "series:0000000001#CorporateFiler#income#corrected"
  assert _series_values(out) == {
    ("2025-12-31", REVENUE): 500.0,
    ("2024-12-31", REVENUE): 400.0,
  }
  assert _series_values(out, corrected) == {
    ("2025-12-31", REVENUE): 510.0,
    ("2024-12-31", REVENUE): 400.0,
  }
  # The year with no correction goes back to its standardized fact.
  taken = graph_id("fact", f"{corrected}#2024-01-01/2024-12-31#{REVENUE}")
  plain = graph_id(
    "fact", f"standardized:k-24#income#2024-01-01/2024-12-31#standardized#{REVENUE}"
  )
  assert {"from": taken, "to": plain, "weight": 1.0} in [
    {key: row[key] for key in ("from", "to", "weight")}
    for row in _read(out, "FACT_DERIVED_FROM_FACT")
  ]
  assert {row["factset_type"] for row in _read(out, "FactSet")} == {
    "standardized",
    "corrected",
  }


def test_a_filings_own_set_names_no_policy(projected):
  described = {
    row["identifier"]: row["provenance"] for row in _read(projected, "FactSet")
  }
  year_set = graph_id("factset", f"standardized:{YEAR}#income#{JAN}/{DEC}#standardized")

  assert '"scope":"filing"' in described[year_set]
  assert "policy" not in described[year_set]


def test_a_quarter_read_from_a_filing_that_was_not_compiled_stops_the_run(
  compiled, tmp_path
):
  folder, quarters = compiled
  elsewhere = tmp_path / "elsewhere.parquet"
  duckdb.connect().execute(
    f"COPY (SELECT * REPLACE ('q3-never-compiled' AS less_filing) FROM '{quarters}') "
    f"TO '{elsewhere}' (FORMAT parquet)"
  )

  with pytest.raises(ValueError, match="q3-never-compiled"):
    project(tmp_path / "out", [folder], elsewhere)
  assert not (tmp_path / "out" / "nodes").exists()


def test_a_balance_series_corrected_at_one_date_is_whole(tmp_path):
  # Two year ends, the later one corrected: a balance has no start, and the
  # year with no correction still has to be found for the corrected series.
  def at(filing, end, value, **more):
    return {
      **_value(filing, end, "rs-gaap:Assets", value, **more),
      "statement": "balance",
      "period_start": None,
    }

  earlier = date(2024, 12, 31)
  filings = [
    {**_filing(YEAR, "10-K"), "statements": ["balance"]},
    {**_filing("k-24", "10-K"), "statements": ["balance"]},
  ]
  folder = _folder(
    tmp_path,
    filings,
    [
      at(YEAR, DEC, 900.0),
      at(YEAR, DEC, 950.0, reading="corrected"),
      at("k-24", earlier, 800.0),
    ],
  )
  out = tmp_path / "out"
  project(out, [folder])

  series = "series:0000000001#CorporateFiler#balance#corrected"
  assert _series_values(out, series) == {
    ("2025-12-31", "rs-gaap:Assets"): 950.0,
    ("2024-12-31", "rs-gaap:Assets"): 800.0,
  }


needs_the_columns = pytest.mark.skipif(
  "basis" not in node_table("Fact").columns,
  reason="the schema in use has no columns for a derived fact",
)


@needs_the_columns
def test_a_derived_fact_says_what_it_is_and_a_series_fact_its_fiscal_period(projected):
  facts = {row["identifier"]: row for row in _read(projected, "Fact")}

  def said(identifier):
    row = facts[identifier]
    return (row["fiscal_year"], row["fiscal_period"], row["basis"])

  # In the filing's own set: how the value was arrived at, and no period.
  assert said(_fact(YEAR, DEC, REVENUE)) == (0, "", "stated")
  assert said(_fact(YEAR, DEC, COSTS)) == (0, "", "placed")
  assert said(_fact(YEAR, DEC, GROSS)) == (0, "", "derived")
  # In the series: the year is the one it ends in, a year as stated is what
  # the filing's fact is, and a quarter no filing states is a difference.
  assert said(_in_series(JAN, DEC, REVENUE)) == (2025, "FY", "stated")
  assert said(_in_series(JAN, DEC, GROSS)) == (2025, "FY", "derived")
  assert said(_in_series(OCT, DEC, REVENUE)) == (2025, "Q4", "difference")


@needs_the_columns
@pytest.mark.parametrize(
  ("start", "end", "named"),
  [
    # Fifty-three weeks from the last Sunday of 2023.
    (date(2023, 12, 31), date(2025, 1, 4), 2024),
    # Fifty-two weeks from the first Saturday of January, and from a Tuesday.
    (date(2025, 1, 4), date(2026, 1, 2), 2025),
    (date(2024, 1, 2), date(2024, 12, 30), 2024),
    # A year ending at the end of January is named for that January.
    (date(2024, 1, 29), date(2025, 2, 2), 2025),
    (date(2024, 7, 1), date(2025, 6, 30), 2025),
  ],
)
def test_a_year_is_named_for_the_calendar_year_its_quarters_are_in(
  tmp_path, start, end, named
):
  value = {
    **_value(YEAR, end, REVENUE, 500.0, how="stated by the filer"),
    "period_start": start,
  }
  check = {**value, "row": COSTS, "how": "placed", "check": None}
  total = {**value, "row": GROSS, "check": "differs by reclassification"}
  folder = _folder(tmp_path, [_filing(YEAR, "10-K")], [value, check, total])
  out = tmp_path / "out"
  project(out, [folder])
  facts = {row["uri"]: row for row in _read(out, "Fact")}
  year = facts[f"{SERIES}#{start}/{end}#{REVENUE}"]
  beside = facts[f"{SERIES}#{start}/{end}#{GROSS}"]

  assert (year["fiscal_year"], year["fiscal_period"]) == (named, "FY")
  assert beside["check_status"] == "reclassified" and year["check_status"] == ""


def test_quarters_written_before_they_named_their_span_are_refused(compiled, tmp_path):
  folder, quarters = compiled
  old = tmp_path / "old.parquet"
  duckdb.connect().execute(
    f"COPY (SELECT * EXCLUDE (from_start) FROM '{quarters}') TO '{old}' (FORMAT parquet)"
  )

  with pytest.raises(ValueError, match="run derive_quarters again"):
    project(tmp_path / "out", [folder], old)


def test_a_quarter_no_filing_states_has_its_period_whole(projected):
  wanted = period_row(OCT, DEC)
  periods = {row["identifier"]: row for row in _read(projected, "Period")}
  assert periods[wanted["identifier"]]["days_in_period"] == 92
  assert periods[wanted["identifier"]]["start_date"] == "2025-10-01"
  assert period_row(None, DEC)["period_type"] == "instant"


def test_no_relationship_points_at_a_node_this_did_not_write(projected):
  nodes = {
    table: {row["identifier"] for row in _read(projected, table)}
    for table in ("Fact", "FactSet", "Element", "Period", "Structure", "Association")
  }
  ends = {
    "FACT_SET_CONTAINS_FACT": ("FactSet", "Fact"),
    "STRUCTURE_HAS_FACT_SET": ("Structure", "FactSet"),
    "FACT_HAS_ELEMENT": ("Fact", "Element"),
    "FACT_HAS_PERIOD": ("Fact", "Period"),
    "STRUCTURE_HAS_ASSOCIATION": ("Structure", "Association"),
    "ASSOCIATION_HAS_FROM_ELEMENT": ("Association", "Element"),
    "ASSOCIATION_HAS_TO_ELEMENT": ("Association", "Element"),
  }
  for table, (start, end) in ends.items():
    rows = _read(projected, table)
    assert rows, table
    assert {row["from"] for row in rows} <= nodes[start], table
    assert {row["to"] for row in rows} <= nodes[end], table
  # Every fact has an element and a period.
  for table in ("FACT_HAS_ELEMENT", "FACT_HAS_PERIOD"):
    assert {row["from"] for row in _read(projected, table)} == nodes["Fact"]


def test_projecting_twice_writes_the_same_rows(compiled, projected, tmp_path):
  folder, quarters = compiled
  again = tmp_path / "again"
  project(again, [folder], quarters)
  for table in ("Fact", "FactSet", "Period", "FACT_DERIVED_FROM_FACT", "Association"):
    key = repr
    assert sorted(_read(projected, table), key=key) == sorted(
      _read(again, table), key=key
    )


def test_trailing_twelve_months_are_a_series_fact_made_of_three(tmp_path):
  def stated(filing: str, start: date, end: date, value: float) -> dict:
    return _value(filing, end, REVENUE, value, period_start=start, months=None)

  year_24, half_24, half_25 = "k-24", "q2-24", "q2-25"
  folder = _folder(
    tmp_path,
    [_filing(year_24, "10-K"), _filing(half_24, "10-Q"), _filing(half_25, "10-Q")],
    [
      stated(year_24, date(2024, 1, 1), date(2024, 12, 31), 500.0),
      stated(half_24, date(2024, 1, 1), date(2024, 6, 30), 200.0),
      stated(half_25, date(2025, 1, 1), date(2025, 6, 30), 260.0),
    ],
  )
  rows, counts = derive_folders([folder])
  assert counts["income, standardized: trailing twelve months"] == 1
  quarters = write_quarters(tmp_path / "quarters.parquet", rows)
  out = tmp_path / "out"
  project(out, [folder], quarters)

  assert _series_values(out)[("2025-06-30", REVENUE)] == 560.0
  twelve = _in_series(date(2024, 7, 1), date(2025, 6, 30), REVENUE)
  (fact,) = [row for row in _read(out, "Fact") if row["identifier"] == twelve]
  assert (fact["fiscal_year"], fact["fiscal_period"]) == (2025, "Q2TTM")
  assert (fact["basis"], fact["check_status"]) == ("trailing", "")

  def filed(filing: str, start: date, end: date) -> str:
    return graph_id(
      "fact", f"standardized:{filing}#income#{start}/{end}#standardized#{REVENUE}"
    )

  made_from = {
    row["to"]: (row["weight"], row["computation"])
    for row in _read(out, "FACT_DERIVED_FROM_FACT")
    if row["from"] == twelve
  }
  said = "trailing twelve months"
  assert made_from == {
    filed(half_25, date(2025, 1, 1), date(2025, 6, 30)): (1.0, said),
    filed(year_24, date(2024, 1, 1), date(2024, 12, 31)): (1.0, said),
    filed(half_24, date(2024, 1, 1), date(2024, 6, 30)): (-1.0, said),
  }
  # The year the annual report states is the series' own year, once.
  years = [r for r in _read(out, "Fact") if r["fiscal_period"] == "FY"]
  assert [r["numeric_value"] for r in years] == [500.0]


def test_quarters_written_before_the_trailing_twelve_months_are_refused(
  compiled, tmp_path
):
  folder, quarters = compiled
  old = tmp_path / "old.parquet"
  duckdb.connect().execute(
    f"COPY (SELECT * EXCLUDE (\"trailing\") FROM '{quarters}') TO '{old}' (FORMAT parquet)"
  )
  with pytest.raises(ValueError, match="trailing twelve months"):
    project(tmp_path / "out", [folder], old)


@pytest.mark.parametrize(
  "opened, end, place",
  [
    # A first quarter of fourteen weeks, in a year of fifty-three.
    (date(2024, 9, 29), date(2025, 1, 4), 1),
    (date(2025, 1, 1), date(2025, 6, 30), 2),
    (date(2025, 1, 1), date(2025, 9, 30), 3),
    # Past the third quarter's end the label names no quarter.
    (date(2025, 1, 1), date(2025, 11, 30), 4),
  ],
)
def test_trailing_twelve_months_are_placed_by_how_far_into_the_year_they_end(
  opened, end, place
):
  value = TrailingValue(REVENUE, date(2024, 7, 1), end, 1.0, "trailing", "q", opened)
  assert _place(value) == place


MARGIN = "rs-filer-metric:GrossProfitMargin"


def test_a_filers_metric_is_a_fact_that_leads_to_the_series_facts_it_is_made_of(
  projected,
):
  key = (
    f"series:0000000001#CorporateFiler#filer_metrics#standardized#{JAN}/{DEC}#{MARGIN}"
  )
  margin = graph_id("fact", key)
  (fact,) = [row for row in _read(projected, "Fact") if row["identifier"] == margin]
  # Gross profit of 200 on revenues of 500, for the year the series holds.
  assert (fact["numeric_value"], fact["basis"]) == (0.4, "metric")
  assert (fact["fiscal_year"], fact["fiscal_period"]) == (2025, "FY")
  made_from = {
    row["to"]: (row["weight"], row["computation"], row["formula"])
    for row in _read(projected, "FACT_DERIVED_FROM_FACT")
    if row["from"] == margin
  }
  said = "Gross Profit Margin = Gross Profit / Revenues"
  rule = "$GrossProfitMargin = ($GrossProfit / $Revenues)"
  assert made_from == {
    _in_series(JAN, DEC, GROSS): (1.0, said, rule),
    _in_series(JAN, DEC, REVENUE): (1.0, said, rule),
  }
  # A ratio is stated in the unit a filing's ratios are, and the graph has it;
  # the element is the package's own.
  (unit,) = [
    row["to"] for row in _read(projected, "FACT_HAS_UNIT") if row["from"] == margin
  ]
  units = {row["identifier"]: row["value"] for row in _read(projected, "Unit")}
  assert units == {unit: "pure"} and unit == graph_id("unit", PURE["uri"])
  named = {row["identifier"]: row["qname"] for row in _read(projected, "Element")}
  (element,) = [
    row["to"] for row in _read(projected, "FACT_HAS_ELEMENT") if row["from"] == margin
  ]
  assert named[element] == MARGIN


def test_a_metric_package_is_a_structure_that_lists_its_metrics(projected):
  structures = {row["name"]: row for row in _read(projected, "Structure")}
  assert structures["Filer Metrics"]["type"] == "Metrics"
  assert structures["Key Financial Metrics"]["type"] == "Metrics"
  listed = {
    row["to"]
    for row in _read(projected, "STRUCTURE_HAS_ASSOCIATION")
    if row["from"] == structures["Filer Metrics"]["identifier"]
  }
  assert len(listed) == 14


def test_a_metric_with_no_balance_before_its_year_is_not_written(projected):
  # Return on equity wants the equity a year ago, which this filer never states.
  facts = [row["uri"] for row in _read(projected, "Fact")]
  assert not [uri for uri in facts if uri.endswith("rs-metric:ReturnOnEquity")]


def test_every_filers_metrics_are_written_when_they_fill_a_batch(tmp_path, monkeypatch):
  """A batch is written while the series is still being read."""
  monkeypatch.setattr(project_standardized, "_METRIC_BATCH", 1)
  filers = ("0000000001", "0000000002", "0000000003")
  filings, values = [], []
  for cik in filers:
    filing = f"k-{cik}"
    filings.append({**_filing(filing, "10-K"), "cik": cik})
    values += [
      _value(filing, DEC, REVENUE, 500.0),
      _value(filing, DEC, GROSS, 200.0),
    ]
  out = tmp_path / "graph"
  project(out, [_folder(tmp_path, filings, values)])
  margins = [
    row
    for row in _read(out, "Fact")
    if row["basis"] == "metric" and MARGIN in row["uri"]
  ]
  assert [row["numeric_value"] for row in margins] == [0.4] * len(filers)
