"""The compiled standardized tables as the graph's nodes and relationships."""

from datetime import date

import duckdb
import pytest
from xbrlkit.serialize.lpg import graph_id

from robosystems.operations.standardization.styles import style_networks
from robosystems.taxonomy.scripts.compile_standardized import write
from robosystems.taxonomy.scripts.derive_quarters import write as write_quarters
from robosystems.taxonomy.scripts.project_standardized import (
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
  sets = {row["to"] for row in _read(projected, "STRUCTURE_HAS_FACT_SET")}
  assert {row["from"] for row in _read(projected, "STRUCTURE_HAS_FACT_SET")} == {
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


def test_a_quarter_hangs_off_the_filer_and_is_the_difference_of_two_facts(projected):
  key = f"quarters:0000000001#CorporateFiler#income#{OCT}/{DEC}#standardized"
  quarter_set, quarter = graph_id("factset", key), graph_id("fact", f"{key}#{REVENUE}")
  assert _read(projected, "ENTITY_HAS_FACT_SET") == [
    {"from": "entity-1", "to": quarter_set}
  ]
  assert quarter_set not in {
    row["to"] for row in _read(projected, "REPORT_HAS_FACT_SET")
  }
  facts = {row["identifier"]: row for row in _read(projected, "Fact")}
  assert facts[quarter]["numeric_value"] == 150.0
  made_from = {
    row["to"]: row["weight"]
    for row in _read(projected, "FACT_DERIVED_FROM_FACT")
    if row["from"] == quarter
  }
  assert made_from == {_fact(YEAR, DEC, REVENUE): 1.0, _fact(NINE, SEP, REVENUE): -1.0}
  assert {"from": quarter, "to": "unit-usd"} in _read(projected, "FACT_HAS_UNIT")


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
