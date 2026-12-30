"""Project the compiled standardized tables into the graph's node and
relationship tables, as Parquet in the layout the process stage writes.

What goes into the graph, beside the filings already there:

- **The lens.** Each filer style as a ``Taxonomy``, its ``Element`` rows, one
  ``Structure`` a statement and that statement's presentation and calculation
  ``Association`` rows: what a renderer walks to lay a statement out.
- **A filing's standardized statements.** One ``FactSet`` for each statement,
  period and reading of a filing, hung off the report that was filed
  (``REPORT_HAS_FACT_SET``) and off the style's structure
  (``STRUCTURE_HAS_FACT_SET``), and one ``Fact`` for each row or total with a
  value, on the style's element, the period, the filer and the unit.
- **A filer's series.** One ``FactSet`` for each statement and reading of a
  filer, hung off the filer (``ENTITY_HAS_FACT_SET``) and off the style's
  structure, holding every period of that statement: each fiscal year an
  annual report states, each quarter ``derive_quarters`` found, and the
  balance sheet at each of their ends, and the trailing twelve months of a
  flow statement at the end of each span to date. One period, one filing:
  every row of a period comes from the same statement, so the column adds up
  as that filing's does (a difference from two, trailing twelve months from
  three, row by row the same ones). Where two annual reports state the same
  period the one filed first is taken (as first reported; an annual report's
  comparative columns are not compiled, so nothing restated is on hand to
  prefer). Only
  a ``10-K`` supplies a fiscal year: an amended or a transition-period
  report is another form and is not read for one. A
  corrected series is written for a statement with a correction in any
  period, and is whole: a period with no correction takes the standardized
  figures. Where a filer has no corrected series its standardized one is
  the corrected one.
- **A filer's metrics.** For the styles the metric packages are declared for
  (``metric_packages``), each package is a ``Structure`` of type ``Metrics``
  whose arcs list its metrics as elements, and each filer has one ``FactSet``
  for a package and reading, hung off the filer and that structure. A metric
  over a span is computed for each fiscal year and each trailing twelve
  months of the series, and one at a date for each balance sheet, from the
  series' own facts (``operations/standardization/metrics``). Its ``basis``
  is ``metric``, it carries the fiscal year and period of what it was
  computed over, and a ratio has no unit.
- **The way back.** ``FACT_DERIVED_FROM_FACT`` from every standardized fact to
  what it was made from, with the weight it entered at: the filed facts placed
  on a row, the filed fact a stated total is, the rows a derived total sums,
  and for a fact of a series the one statement fact it was taken from, the
  two a quarter is the difference of, or the three its trailing twelve months
  are made of. A metric leads to the series facts it was computed from, each
  at the share it entered at (a half for either end of an average), with the
  rule in ``formula``. Followed repeatedly it ends at facts a filing states.

Nothing filed is rewritten: no ``Fact`` a report states is touched, and the
standardized facts are not linked by ``REPORT_HAS_FACT``, so a count of what a
report states is what it was.

Identifiers are the graph's own (``xbrlkit.serialize.lpg.graph_id``), so a
period, an element or a unit named here is the node already there, and running
this twice writes the same rows. The fact set type is the reading,
``standardized`` or ``corrected``.

What a derived fact is, it says itself, in the four columns the schema keeps
for one. ``basis``: ``stated`` (a figure the filer states), ``placed`` (filed
lines read onto a row), ``derived`` (rows added up into a total the filer
does not state) or ``difference`` (one span less a shorter one). ``check_status``,
for a total the filer states: ``holds``, ``reclassified``, ``fails`` or
``given``. And on a fact of a filer's standardized series, ``fiscal_year`` and
``fiscal_period`` (``FY``, ``Q1`` to ``Q4``): the filer's own year, named for
the calendar year it ends in, so the same year can be asked of filers whose
years end in different months. The label names one value in a statement: for
one filer, one statement's row and one year and period it is on one fact, on
one date. A series is a statement's, so a row that is on two statements
(depreciation, on the income statement and the cash flow statement) has a
labelled fact in each, told apart by the fact set. A fact of a corrected
series carries no label: it is reached through its fact set, on the period
of the standardized fact that has one. A balance sheet at a year's end is
``FY``. The twelve months
to the end of a span to date are ``Q1TTM``, ``Q2TTM`` or ``Q3TTM``, by the
quarter of the year they end with, of the year they end in, with ``basis``
``trailing``: the year before, plus the span, less the same span a year
earlier, each a fact of a filing it leads back to. A balance on a flow
statement (the cash a cash flow statement ends on) has the same period and
label and is no sum: it is the span to date's own figure, with that fact's
``basis``. At a year end the trailing twelve months are the ``FY`` fact. A fact in a
filing's own set carries neither, and neither does a quarter whose place in
its year was a guess: one no longer span holds, and one outside the filer's
fiscal years (a first period from the day a filer began, the months before a
year end moved), which would otherwise take the name of a year it is not in.
Nor does a year an annual report states where another of the filer's stated
years shares days with it, would take the same name, and is taken as its
fiscal year (``quarters.fiscal_years``).

The two relationships and the four columns come from ``xbrlkit.schema``. Read
with a version that lacks them, the relationships are written all the same
(``schema-additions.json`` lists what the schema in use does not declare) and
the columns are left out.

Usage:
    uv run python -m robosystems.taxonomy.scripts.project_standardized \\
        data/standardized-graph data/standardized data/standardized-10q-fy2025 \\
        [--quarters data/standardized-quarters/quarters.parquet]

Every filing a quarter was read from has to be among the compiled folders
given, or that quarter's way back is cut short.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Iterable, Sequence
from datetime import date
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
from xbrlkit.periods import duration_period, instant_period
from xbrlkit.schema import NODE_TABLES, REL_TABLES
from xbrlkit.serialize.lpg import ISO_8601_URI, graph_id

from robosystems.operations.standardization.metric_packages import (
  METRIC_STYLES,
  MetricCatalog,
  MetricElement,
  read_catalogs,
  read_metrics,
)
from robosystems.operations.standardization.metrics import Held, compute, read
from robosystems.operations.standardization.quarters import fiscal_years, year_end_of
from robosystems.operations.standardization.styles import style_networks
from robosystems.operations.standardization.trailing import TRAILING_PERIOD
from robosystems.taxonomy.scripts.ask_leftover_lines import SHAPES

PARENT_CHILD = "http://www.xbrl.org/2003/arcrole/parent-child"
# The relationships this writes, with their properties, for a schema that does
# not declare them yet (``xbrlkit`` before 0.31).
NEW_RELATIONSHIPS: dict[str, tuple[tuple[str, str], ...]] = {
  "ENTITY_HAS_FACT_SET": (),
  "FACT_DERIVED_FROM_FACT": (
    ("weight", "DOUBLE"),
    ("computation", "VARCHAR"),
    ("formula", "VARCHAR"),
  ),
}
_TYPES = {
  "STRING": "VARCHAR",
  "DOUBLE": "DOUBLE",
  "BOOLEAN": "BOOLEAN",
  "INT32": "INTEGER",
  "INT64": "BIGINT",
}
_NODES = {table.name: table for table in NODE_TABLES}
_RELS = {table.name: table for table in REL_TABLES}


def element_id(namespace_uri: str, qname: str) -> str:
  """An element's identifier, as the graph mints one: from its namespace and
  local name."""
  return graph_id("element", f"{namespace_uri}#{qname.split(':', 1)[-1]}")


def structure_id(role: str) -> str:
  return graph_id("structure", f"structure:rs-gaap#{role}")


def period_row(start: date | None, end: date) -> dict[str, Any]:
  """A period's node, with the calendar fields the graph gives one: a quarter
  no filing states has to arrive whole."""
  if start is None:
    period, uri, days = instant_period(end), f"{ISO_8601_URI}#{end.isoformat()}", 0
  else:
    period = duration_period(start, end)
    uri = f"{ISO_8601_URI}#{start.isoformat()}/{end.isoformat()}"
    days = (end - start).days + 1
  return {
    "identifier": graph_id("period", uri),
    "uri": uri,
    "start_date": None if start is None else start.isoformat(),
    "end_date": end.isoformat(),
    "calendar_year": period.calendar_year,
    "calendar_quarter": period.calendar_quarter,
    "days_in_period": days,
    "period_type": period.period_type,
    "duration_type": period.duration_type,
    "calendar_period_key": period.calendar_period_key
    or (end.isoformat() if start is None else None),
  }


def style_rows(names: Iterable[str]) -> dict[str, list[dict[str, Any]]]:
  """The styles as the graph's rows: table -> rows. A style statement is one
  structure holding its presentation and its calculation arcs, as a filed
  statement's is."""
  rows: dict[str, list[dict[str, Any]]] = {
    name: []
    for name in (
      "Taxonomy",
      "Element",
      "Structure",
      "Association",
      "STRUCTURE_HAS_TAXONOMY",
      "STRUCTURE_HAS_ASSOCIATION",
      "ASSOCIATION_HAS_FROM_ELEMENT",
      "ASSOCIATION_HAS_TO_ELEMENT",
      "style_structures",
      "style_elements",
    )
  }
  seen: set[tuple[str, str]] = set()

  def once(table: str, row: dict[str, Any]) -> None:
    if (table, row["identifier"]) not in seen:
      seen.add((table, row["identifier"]))
      rows[table].append(row)

  for name in names:
    code, elements, networks = style_networks(name)

    def element(qname: str, elements: dict[str, Any] = elements) -> str:
      spec = elements[qname]
      identifier = element_id(spec.namespace_uri, qname)
      taxonomy = graph_id("taxonomy", spec.namespace_uri)
      once(
        "Taxonomy",
        {
          "identifier": taxonomy,
          "uri": spec.namespace_uri,
          "name": spec.namespace,
          "namespace": spec.namespace_uri,
          "taxonomy_type": "reporting",
        },
      )
      once(
        "Element",
        {
          "identifier": identifier,
          "uri": f"{spec.namespace_uri}#{qname.split(':', 1)[-1]}",
          "qname": qname,
          "name": qname.split(":", 1)[-1],
          "period_type": spec.period_type,
          "balance": spec.balance_type,
          "is_abstract": bool(spec.is_abstract),
          "is_numeric": not spec.is_abstract,
          "item_type": "monetaryItemType" if spec.is_monetary else spec.item_type,
          "substitution_group": spec.substitution_group,
        },
      )
      return identifier

    for network in networks:
      structure = structure_id(network.role)
      once(
        "Structure",
        {
          "identifier": structure,
          "uri": network.role,
          "network_uri": network.role,
          "definition": f"{code} - Statement - {network.name}",
          "number": code,
          "type": "Statement",
          "name": network.name,
        },
      )
      rows["style_structures"].append(
        {"style": name, "statement": network.statement, "structure_id": structure}
      )
      taxonomies: set[str] = set()
      for arc in (*network.presentation, *network.calculation):
        calculation = arc.association_type == "calculation"
        kind = (
          "Calculation"
          if calculation
          else "Presentation"
          if arc.arcrole == PARENT_CHILD
          else "Other"
        )
        identifier = graph_id(
          "association",
          f"{network.role}#{arc.arcrole}#{arc.from_qname}#{arc.to_qname}#{arc.order}",
        )
        if (identifier, structure) in seen:
          continue
        seen.add((identifier, structure))
        start, end = element(arc.from_qname), element(arc.to_qname)
        taxonomies.add(graph_id("taxonomy", elements[arc.to_qname].namespace_uri))
        once(
          "Association",
          {
            "identifier": identifier,
            "arcrole": arc.arcrole,
            "order_value": arc.order,
            "association_type": kind,
            "weight": arc.weight if calculation else None,
          },
        )
        rows["STRUCTURE_HAS_ASSOCIATION"].append({"from": structure, "to": identifier})
        rows["ASSOCIATION_HAS_FROM_ELEMENT"].append({"from": identifier, "to": start})
        rows["ASSOCIATION_HAS_TO_ELEMENT"].append({"from": identifier, "to": end})
        for qname, at in ((arc.from_qname, start), (arc.to_qname, end)):
          rows["style_elements"].append({"qname": qname, "element_id": at})
      rows["STRUCTURE_HAS_TAXONOMY"] += [
        {"from": structure, "to": taxonomy} for taxonomy in sorted(taxonomies)
      ]
  return rows


def metric_rows(
  catalogs: Iterable[MetricCatalog], styles: Iterable[str]
) -> dict[str, list[dict[str, Any]]]:
  """The metric packages as the graph's rows, in the tables ``style_rows``
  fills: each package one structure whose arcs list its metrics, and each
  metric an element. A filer's metrics hang off that structure as its
  statements do off a style's."""
  names = (
    "Taxonomy",
    "Element",
    "Structure",
    "Association",
    "STRUCTURE_HAS_TAXONOMY",
    "STRUCTURE_HAS_ASSOCIATION",
    "ASSOCIATION_HAS_FROM_ELEMENT",
    "ASSOCIATION_HAS_TO_ELEMENT",
    "style_structures",
    "style_elements",
  )
  rows: dict[str, list[dict[str, Any]]] = {name: [] for name in names}
  styles = list(styles)
  for catalog in catalogs:
    taxonomy = graph_id("taxonomy", catalog.namespace_uri)
    rows["Taxonomy"].append(
      {
        "identifier": taxonomy,
        "uri": catalog.namespace_uri,
        "name": catalog.prefix,
        "namespace": catalog.namespace_uri,
        "taxonomy_type": "reporting",
      }
    )
    structure = structure_id(catalog.role)
    rows["Structure"].append(
      {
        "identifier": structure,
        "uri": catalog.role,
        "network_uri": catalog.role,
        "definition": f"{catalog.package} - Metrics - {catalog.name}",
        "number": catalog.package,
        "type": "Metrics",
        "name": catalog.name,
      }
    )
    rows["STRUCTURE_HAS_TAXONOMY"].append({"from": structure, "to": taxonomy})
    rows["style_structures"] += [
      {"style": style, "statement": catalog.statement, "structure_id": structure}
      for style in styles
    ]

    def element(spec: MetricElement, catalog: MetricCatalog = catalog) -> str:
      identifier = element_id(catalog.namespace_uri, spec.qname)
      local = spec.qname.split(":", 1)[-1]
      rows["Element"].append(
        {
          "identifier": identifier,
          "uri": f"{catalog.namespace_uri}#{local}",
          "qname": spec.qname,
          "name": local,
          "period_type": spec.period_type,
          "balance": spec.balance,
          "is_abstract": spec.abstract,
          "is_numeric": not spec.abstract,
          "item_type": "monetaryItemType" if spec.monetary else spec.item_type,
          "substitution_group": None,
        }
      )
      rows["style_elements"].append({"qname": spec.qname, "element_id": identifier})
      return identifier

    container = element(catalog.container_element)
    for order, spec in enumerate(catalog.elements, 1):
      listed = element(spec)
      arc = graph_id(
        "association",
        f"{catalog.role}#{PARENT_CHILD}#{catalog.container}#{spec.qname}#{float(order)}",
      )
      rows["Association"].append(
        {
          "identifier": arc,
          "arcrole": PARENT_CHILD,
          "order_value": float(order),
          "association_type": "Presentation",
          "weight": None,
        }
      )
      rows["STRUCTURE_HAS_ASSOCIATION"].append({"from": structure, "to": arc})
      rows["ASSOCIATION_HAS_FROM_ELEMENT"].append({"from": arc, "to": container})
      rows["ASSOCIATION_HAS_TO_ELEMENT"].append({"from": arc, "to": listed})
  return rows


def _columns(table: str) -> list[tuple[str, str]]:
  """A table's columns in schema order with their DuckDB types."""
  if table in _NODES:
    return [(p.name, _TYPES[p.type]) for p in _NODES[table].properties]
  head = [("from", "VARCHAR"), ("to", "VARCHAR")]
  if table in _RELS:
    return [*head, *((p.name, _TYPES[p.type]) for p in _RELS[table].properties)]
  return [*head, *NEW_RELATIONSHIPS[table]]


def _register(con: duckdb.DuckDBPyConnection, name: str, rows: list[dict]) -> None:
  """Rows a few thousand long, as a table DuckDB can join to."""
  columns = sorted({key for row in rows for key in row}) or ["empty"]
  table = pa.table(
    {column: pa.array([row.get(column) for row in rows]) for column in columns}
  )
  con.register(f"{name}_rows", table)
  con.execute(f'CREATE OR REPLACE TABLE "{name}" AS SELECT * FROM {name}_rows')


def _write(con: duckdb.DuckDBPyConnection, out: Path, table: str, source: str) -> int:
  """One graph table from the rows of ``source``, cast to the schema's
  columns in order (a column the source lacks is null) and each row once."""
  kind = "nodes" if table in _NODES else "relationships"
  have = {row[0] for row in con.execute(f"DESCRIBE SELECT * FROM {source}").fetchall()}
  select = ", ".join(
    f"CAST({f'{chr(34)}{name}{chr(34)}' if name in have else 'NULL'} AS {kind_of}) "
    f'AS "{name}"'
    for name, kind_of in _columns(table)
  )
  path = out / kind / f"{table}.parquet"
  path.parent.mkdir(parents=True, exist_ok=True)
  target = path.as_posix().replace("'", "''")
  con.execute(
    f"COPY (SELECT DISTINCT {select} FROM {source}) TO '{target}' (FORMAT parquet)"
  )
  row = con.execute(f"SELECT count(*) FROM '{target}'").fetchone()
  return int(row[0]) if row else 0


_SPAN = "coalesce(CAST({start} AS VARCHAR), '') || '/' || CAST({end} AS VARCHAR)"


def project(
  out: Path,
  compiled: Sequence[Path],
  quarters: Path | None = None,
  *,
  memory_limit: str | None = None,
  threads: int | None = None,
) -> dict[str, int]:
  """Write the graph tables under ``out``; returns each table's row count.

  ``quarters`` is the file ``derive_quarters`` wrote, or a folder of them."""
  if quarters is not None and quarters.is_dir():
    quarters = quarters / "*.parquet"
  out.mkdir(parents=True, exist_ok=True)
  spill = (out / "spill").as_posix()
  con = duckdb.connect(config={"temp_directory": spill})
  if memory_limit:
    con.execute(f"SET memory_limit = '{memory_limit}'")
  if threads:
    con.execute(f"SET threads = {int(threads)}")
  con.create_function("graph_id", graph_id, ["VARCHAR", "VARCHAR"], "VARCHAR")
  styles = style_rows(sorted(SHAPES))
  catalogs = read_catalogs()
  for name, rows in metric_rows(catalogs, METRIC_STYLES).items():
    styles[name] = [*styles[name], *rows]
  for name, rows in styles.items():
    _register(con, name, rows)
  con.execute(
    "CREATE OR REPLACE TABLE style_elements AS "
    "SELECT DISTINCT qname, element_id FROM style_elements"
  )
  files = {
    name: [str(folder / f"{name}.parquet") for folder in compiled]
    for name in ("filings", "values", "sources")
  }
  span = _SPAN.format(start="v.period_start", end="v.period_end")
  # Tables compiled before the filer's fiscal year end was kept have none.
  compiled_with = {
    row[0]
    for row in con.execute(
      "DESCRIBE SELECT * FROM read_parquet(?, union_by_name = true)", [files["filings"]]
    ).fetchall()
  }
  year_end = "f.fiscal_year_end" if "fiscal_year_end" in compiled_with else "NULL"
  cover = (
    "f.fiscal_year_end_month" if "fiscal_year_end_month" in compiled_with else "NULL"
  )
  # Every standardized value of a filing the graph can hold: one with a
  # figure, in a filing staged with its report's and filer's identifiers.
  con.execute(
    f"""
    CREATE TABLE stated AS
    SELECT v.*, f.report_id, f.entity_id, f.cik, f.style, f.form, f.filed,
           CAST({year_end} AS VARCHAR) AS fiscal_year_end,
           CAST({cover} AS INTEGER) AS fiscal_year_end_month,
           'standardized:' || v.filing || '#' || v.statement || '#' || {span}
             || '#' || v.reading AS set_key
    FROM read_parquet(?, union_by_name = true) v
    JOIN read_parquet(?, union_by_name = true) f USING (filing)
    WHERE v.value IS NOT NULL AND f.report_id IS NOT NULL AND f.style IS NOT NULL
    """,
    [files["values"], files["filings"]],
  )
  con.execute(
    """
    CREATE TABLE sets AS
    SELECT set_key, graph_id('factset', set_key) AS set_id, any_value(reading) AS reading,
           any_value(style) AS style, any_value(statement) AS statement,
           any_value(filing) AS filing, any_value(report_id) AS report_id,
           any_value(entity_id) AS entity_id, CAST(NULL AS VARCHAR) AS scope_entity,
           CAST(NULL AS VARCHAR) AS policy
    FROM stated GROUP BY set_key
    """
  )
  con.execute(
    """
    CREATE TABLE facts AS
    SELECT s.set_key, t.set_id, s.set_key || '#' || s."row" AS fact_key,
           graph_id('fact', s.set_key || '#' || s."row") AS fact_id,
           s."row", s.value, s.period_start, s.period_end, s.entity_id, s.unit_id,
           s.filing, s.statement, s.reading, s.terms, s.term_weights,
           CASE s.how WHEN 'placed' THEN 'placed'
                      WHEN 'stated by the filer' THEN 'stated'
                      WHEN 'derived from the rows' THEN 'derived' END AS basis,
           CASE s."check" WHEN 'differs by reclassification' THEN 'reclassified'
                          ELSE s."check" END AS check_status,
           CAST(NULL AS INTEGER) AS fiscal_year, CAST(NULL AS VARCHAR) AS fiscal_period
    FROM stated s JOIN sets t USING (set_key)
    """
  )
  # What each fact was made from. A row: the filed facts of the lines placed
  # on it. A total the filer states: the filed fact that states it. A total
  # derived: the rows it sums.
  source_span = _SPAN.format(start="s.period_start", end="s.period_end")
  con.execute(
    f"""
    CREATE TABLE lineage AS
    WITH lines AS (
      SELECT 'standardized:' || s.filing || '#' || s.statement || '#' || {source_span}
               || '#' || s.reading AS set_key,
             s."row", s.total, s.weight, s.how, s.adjusted, s.facts
      FROM read_parquet(?, union_by_name = true) s
      WHERE len(s.facts) > 0
    )
    SELECT f.fact_id AS "from", unnest(l.facts) AS "to", l.weight,
           CASE WHEN l.adjusted IS NULL THEN l.how
                ELSE l.how || ', ' || l.adjusted END AS computation
    FROM lines l JOIN facts f ON f.set_key = l.set_key AND f."row" = l."row"
    WHERE l."row" IS NOT NULL
    UNION ALL
    SELECT f.fact_id, unnest(l.facts), 1.0, 'stated total'
    FROM lines l JOIN facts f ON f.set_key = l.set_key AND f."row" = l.total
    WHERE l.total IS NOT NULL
    UNION ALL
    SELECT f.fact_id, g.fact_id, t.weight, 'sum of rows'
    FROM (SELECT fact_id, set_key, unnest(terms) AS term,
                 unnest(term_weights) AS weight FROM facts) t
    JOIN facts f USING (fact_id)
    JOIN facts g ON g.set_key = t.set_key AND g."row" = t.term
    """,
    [files["sources"]],
  )
  _series(con, quarters)
  _metrics(con, catalogs)
  # Every fact says how its value was arrived at. One that does not was
  # compiled with a way this does not know, and would pass for a filed fact.
  unsaid = con.execute(
    "SELECT fact_key FROM facts WHERE basis IS NULL ORDER BY fact_key LIMIT 3"
  ).fetchall()
  if unsaid:
    raise ValueError(
      "Facts with no basis, so nothing is written: "
      + ", ".join(row[0] for row in unsaid)
    )
  repeated = con.execute(
    "SELECT fact_key FROM facts GROUP BY fact_key HAVING count(*) > 1 LIMIT 3"
  ).fetchall()
  if repeated:
    raise ValueError(
      "More than one value for the same fact, so nothing is written: "
      + ", ".join(row[0] for row in repeated)
    )
  # Periods: every one a fact is on, the quarters no filing states included.
  periods = con.execute(
    "SELECT DISTINCT period_start, period_end FROM facts"
  ).fetchall()
  _register(con, "Unit", [PURE])
  _register(con, "Period", [period_row(start, end) for start, end in periods])
  con.execute(
    f"""
    CREATE TABLE fact_periods AS
    SELECT DISTINCT period_start, period_end,
      graph_id('period', '{ISO_8601_URI}#' || CASE WHEN period_start IS NULL
        THEN CAST(period_end AS VARCHAR)
        ELSE CAST(period_start AS VARCHAR) || '/' || CAST(period_end AS VARCHAR) END
      ) AS period_id
    FROM facts
    """
  )
  tables = {
    "Fact": """SELECT fact_id AS identifier, fact_key AS uri,
                      CAST(value AS VARCHAR) AS value, value AS numeric_value,
                      'Numeric' AS fact_type, 'standardized' AS value_type,
                      false AS has_dimensions, 0 AS dimension_count,
                      -- The label is the standardized reading's alone: a
                      -- corrected fact with it would be a second value
                      -- under the same year and period.
                      CASE WHEN reading = 'standardized'
                           THEN coalesce(fiscal_year, 0) ELSE 0 END AS fiscal_year,
                      CASE WHEN reading = 'standardized'
                           THEN coalesce(fiscal_period, '') ELSE '' END AS fiscal_period,
                      coalesce(basis, '') AS basis,
                      coalesce(check_status, '') AS check_status FROM facts""",
    "FactSet": """SELECT set_id AS identifier, reading AS factset_type,
                         CASE WHEN scope_entity IS NULL
                           THEN to_json(struct_pack(style := style,
                             statement := statement, filing := filing,
                             scope := 'filing'))
                           ELSE to_json(struct_pack(style := style,
                             statement := statement, scope := 'entity',
                             policy := policy)) END AS provenance
                  FROM sets""",
    "REPORT_HAS_FACT_SET": """SELECT report_id AS "from", set_id AS "to" FROM sets
                              WHERE scope_entity IS NULL""",
    "ENTITY_HAS_FACT_SET": """SELECT scope_entity AS "from", set_id AS "to" FROM sets
                              WHERE scope_entity IS NOT NULL""",
    "STRUCTURE_HAS_FACT_SET": """SELECT y.structure_id AS "from", s.set_id AS "to"
                                 FROM sets s JOIN style_structures y
                                   ON y.style = s.style AND y.statement = s.statement""",
    "FACT_SET_CONTAINS_FACT": 'SELECT set_id AS "from", fact_id AS "to" FROM facts',
    "FACT_HAS_ELEMENT": """SELECT f.fact_id AS "from", e.element_id AS "to"
                           FROM facts f JOIN style_elements e ON e.qname = f."row" """,
    "FACT_HAS_PERIOD": """SELECT f.fact_id AS "from", p.period_id AS "to"
                          FROM facts f JOIN fact_periods p
                            ON p.period_end = f.period_end
                           AND p.period_start IS NOT DISTINCT FROM f.period_start""",
    "FACT_HAS_ENTITY": """SELECT fact_id AS "from", entity_id AS "to" FROM facts
                          WHERE entity_id IS NOT NULL""",
    "FACT_HAS_UNIT": """SELECT fact_id AS "from", unit_id AS "to" FROM facts
                        WHERE unit_id IS NOT NULL""",
    "FACT_DERIVED_FROM_FACT": "SELECT * FROM lineage",
    **{
      name: f'SELECT * FROM "{name}"'
      for name in (
        "Taxonomy",
        "Element",
        "Structure",
        "Association",
        "Period",
        "Unit",
        "STRUCTURE_HAS_TAXONOMY",
        "STRUCTURE_HAS_ASSOCIATION",
        "ASSOCIATION_HAS_FROM_ELEMENT",
        "ASSOCIATION_HAS_TO_ELEMENT",
      )
    },
  }
  counts = {name: _write(con, out, name, f"({sql})") for name, sql in tables.items()}
  (out / "schema-additions.json").write_text(
    json.dumps(
      {
        "relationships": {
          name: {"properties": dict(properties)}
          for name, properties in NEW_RELATIONSHIPS.items()
          if name not in _RELS
        },
        "factset_types": ["standardized", "corrected"],
      },
      indent=2,
    )
    + "\n",
    encoding="utf-8",
  )
  con.close()
  return counts


AS_FIRST_REPORTED = "as first reported"
_SERIES_COLUMNS = (
  'cik VARCHAR, style VARCHAR, statement VARCHAR, reading VARCHAR, "row" VARCHAR, '
  "period_start DATE, period_end DATE, value DOUBLE, how VARCHAR, filing VARCHAR, "
  "less_filing VARCHAR, from_start DATE, fiscal_year INTEGER, fiscal_period VARCHAR, "
  # Of a value for trailing twelve months: the year added, and the first day
  # of the span taken off. Of a quarter that is a difference the span taken
  # off starts where the longer one does, and this is empty.
  "year_filing VARCHAR, year_from DATE, year_to DATE, less_from DATE, "
  # Not every span the value was worked out from has the row.
  "one_sided BOOLEAN"
)
# A fiscal year is named for the calendar year it ends in, read from the day
# it starts: a year of fifty-two or fifty-three weeks may end a few days into
# the next calendar year and is still the year its quarters are in. So is one
# that starts a few days into January, hence the two weeks.
_FISCAL_YEAR = "year(CAST({start} + INTERVAL 1 YEAR - INTERVAL 14 DAY AS DATE))"
_YEAR_LONG = "{end} - {start} BETWEEN 349 AND 379"

_UNIT = "cik, style, statement, period_start, period_end"


def _other_years(con: duckdb.DuckDBPyConnection) -> None:
  """``other_years``: the years a filer's annual reports state that are not
  taken as its fiscal years (``quarters.fiscal_years``, as the quarters were
  placed). Two of them can overlap, after a year end moved and a whole year
  was reported on the new calendar, and both would take one name."""
  found = con.execute(
    f"""
    SELECT cik, any_value(fiscal_year_end), period_start, period_end,
           any_value(fiscal_year_end_month)
    FROM stated
    WHERE form = '10-K' AND reading = 'standardized' AND statement <> 'balance'
      AND {_YEAR_LONG.format(start="period_start", end="period_end")}
    GROUP BY cik, period_start, period_end
    """
  ).fetchall()
  # filer -> year -> the month its filing's cover page gives
  stated: dict[str, dict[tuple[date, date], int | None]] = {}
  year_ends: dict[str, tuple[int, int]] = {}
  for cik, recorded, start, end, cover_month in found:
    stated.setdefault(cik, {})[(start, end)] = cover_month
    if cik not in year_ends and (year_end := year_end_of(recorded)) is not None:
      year_ends[cik] = year_end
  others = [
    (cik, start, end)
    for cik, years in stated.items()
    if len(years) > 1
    for start, end in sorted(
      set(years) - fiscal_years(years, year_ends.get(cik), years)
    )
  ]
  con.execute(
    "CREATE TABLE other_years (cik VARCHAR, period_start DATE, period_end DATE)"
  )
  if others:
    con.executemany("INSERT INTO other_years VALUES (?, ?, ?)", others)


def _series(con: duckdb.DuckDBPyConnection, quarters: Path | None) -> None:
  """Add each filer's series to ``sets``, ``facts`` and ``lineage``.

  A series fact is its own, in a set that hangs off the filer. One a filing
  states is a copy of the filing's fact, at weight 1, and a quarter that is a
  difference is the longer span's fact less the shorter span's. In the
  corrected series each side is the filing's corrected fact where it has one.
  """
  con.execute(f"CREATE TABLE series_rows ({_SERIES_COLUMNS})")
  if quarters is not None:
    have = {
      row[0]
      for row in con.execute(
        "DESCRIBE SELECT * FROM read_parquet(?)", [str(quarters)]
      ).fetchall()
    }
    if "from_start" not in have:
      raise ValueError(
        f"{quarters} was written before a quarter named the start of the span "
        "it was read from; run derive_quarters again"
      )
    if "trailing" not in have:
      raise ValueError(
        f"{quarters} was written before it held the trailing twelve months; "
        "run derive_quarters again"
      )
    con.execute(
      """
      INSERT INTO series_rows
      SELECT q.cik, q.style, q.statement, q.reading, q."row", q.period_start,
             q.period_end, q.value, q.how, q.filing, q.less_filing, q.from_start,
             -- A year and a period together or neither: a period with no
             -- year to be in names nothing.
             -- Trailing twelve months are named for the year they end in.
             CASE WHEN coalesce(q."trailing", false) THEN {year}
                  WHEN q.quarter IS NULL OR q.quarter_inferred
                    OR q.year_start IS NULL THEN NULL
                  ELSE {year} END,
             -- The balance sheet a year ends on is the year's.
             CASE WHEN coalesce(q."trailing", false)
                    THEN coalesce('Q' || q.quarter, '') || '{trailing}'
                  WHEN q.quarter IS NULL OR q.quarter_inferred
                    OR q.year_start IS NULL THEN NULL
                  WHEN q.period_start IS NULL AND q.quarter = 4 THEN 'FY'
                  ELSE 'Q' || q.quarter END,
             q.year_filing, q.year_from, q.year_to, q.less_from,
             coalesce(q.one_sided, false)
      FROM read_parquet(?) q
      WHERE q.value IS NOT NULL AND q.cik IN (SELECT cik FROM stated)
      """.format(
        year=_FISCAL_YEAR.format(start="q.year_start"), trailing=TRAILING_PERIOD
      ),
      [str(quarters)],
    )
  _other_years(con)
  # The periods an annual report states that the quarters do not already
  # hold (its year-end balance sheet is the fourth quarter's): each from the
  # report filed first.
  con.execute(
    f"""
    INSERT INTO series_rows
    WITH held AS (SELECT DISTINCT {_UNIT} FROM series_rows),
    first AS (
      SELECT {_UNIT}, filing FROM (
        SELECT DISTINCT {_UNIT}, filing, filed FROM stated
        WHERE form = '10-K' AND reading = 'standardized'
      )
      QUALIFY row_number() OVER (
        PARTITION BY {_UNIT} ORDER BY filed NULLS LAST, filing
      ) = 1
    ),
    -- The day the year a report covers starts: its balance sheet has no
    -- start of its own to say which year it ends.
    -- A year that is not taken as the filer's fiscal year names none.
    years AS (
      SELECT filing, period_end, min(period_start) AS year_start FROM stated s
      WHERE {_YEAR_LONG.format(start="period_start", end="period_end")}
        AND NOT EXISTS (
          SELECT 1 FROM other_years o
          WHERE o.cik = s.cik AND o.period_start = s.period_start
            AND o.period_end = s.period_end
        )
      GROUP BY ALL
    )
    SELECT s.cik, s.style, s.statement, s.reading, s."row", s.period_start,
           s.period_end, s.value, 'stated', s.filing, NULL, s.period_start,
           CASE WHEN y.year_start IS NULL THEN NULL
                ELSE {_FISCAL_YEAR.format(start="y.year_start")} END,
           CASE WHEN y.year_start IS NULL THEN NULL
                WHEN s.period_start IS NULL OR s.period_start = y.year_start THEN 'FY'
           END, NULL, NULL, NULL, NULL, false
    FROM stated s
    JOIN first f ON f.filing = s.filing AND f.statement = s.statement
      AND f.period_end = s.period_end
      AND f.period_start IS NOT DISTINCT FROM s.period_start
    LEFT JOIN years y ON y.filing = s.filing AND y.period_end = s.period_end
    WHERE NOT EXISTS (
      SELECT 1 FROM held h
      WHERE h.cik = s.cik AND h.style = s.style AND h.statement = s.statement
        AND h.period_end = s.period_end
        AND h.period_start IS NOT DISTINCT FROM s.period_start
    )
    """
  )
  # A corrected series is whole: a period with no correction takes the
  # standardized rows.
  con.execute(
    f"""
    INSERT INTO series_rows
    WITH corrected AS (
      SELECT DISTINCT {_UNIT} FROM series_rows WHERE reading = 'corrected'
    ),
    series AS (SELECT DISTINCT cik, style, statement FROM corrected)
    SELECT s.cik, s.style, s.statement, 'corrected', s."row", s.period_start,
           s.period_end, s.value, s.how, s.filing, s.less_filing, s.from_start,
           s.fiscal_year, s.fiscal_period, s.year_filing, s.year_from, s.year_to,
           s.less_from, s.one_sided
    FROM series_rows s
    JOIN series y USING (cik, style, statement)
    WHERE s.reading = 'standardized' AND NOT EXISTS (
      SELECT 1 FROM corrected c
      WHERE c.cik = s.cik AND c.style = s.style AND c.statement = s.statement
        AND c.period_end = s.period_end
        AND c.period_start IS NOT DISTINCT FROM s.period_start
    )
    """
  )
  # A sum or a difference of spans is of one currency: a filer that changed the
  # one it reports in has none across the change.
  con.execute(
    """
    CREATE TABLE statement_units AS
    SELECT filing, statement, any_value(unit_id) AS unit_id FROM stated GROUP BY ALL
    """
  )
  con.execute(
    """
    DELETE FROM series_rows q WHERE q.how IN ('difference', 'trailing') AND EXISTS (
      SELECT 1 FROM statement_units a, statement_units b
      WHERE a.filing = q.filing AND a.statement = q.statement
        AND b.filing IN (q.less_filing, q.year_filing) AND b.statement = q.statement
        AND a.unit_id <> b.unit_id
    )
    """
  )
  # Every filing a series value was read from has to be here: without it the
  # value has no fact to go back to, or a difference only one of its two.
  absent = con.execute(
    """
    SELECT DISTINCT named FROM (
      SELECT filing AS named FROM series_rows
      UNION SELECT less_filing FROM series_rows WHERE less_filing IS NOT NULL
      UNION SELECT year_filing FROM series_rows WHERE year_filing IS NOT NULL
    ) WHERE named NOT IN (SELECT DISTINCT filing FROM stated) ORDER BY named
    """
  ).fetchall()
  if absent:
    raise ValueError(
      f"{len(absent)} filings the quarters were read from are not among the "
      "compiled folders given (or were compiled without their report's "
      f"identifier), so nothing is written: {', '.join(r[0] for r in absent[:3])}"
    )
  span = _SPAN.format(start="q.period_start", end="q.period_end")
  con.execute(
    f"""
    CREATE TABLE series_facts AS
    SELECT q.*, e.entity_id, u.unit_id, k.set_key,
           graph_id('factset', k.set_key) AS set_id,
           k.set_key || '#' || {span} || '#' || q."row" AS fact_key,
           graph_id('fact', k.set_key || '#' || {span} || '#' || q."row") AS fact_id
    FROM series_rows q
    JOIN (SELECT cik, min(entity_id) AS entity_id FROM stated GROUP BY cik) e
      USING (cik)
    LEFT JOIN statement_units u
      ON u.filing = q.filing AND u.statement = q.statement,
    LATERAL (SELECT 'series:' || q.cik || '#' || q.style || '#' || q.statement
                      || '#' || q.reading AS set_key) k
    """
  )
  con.execute(
    f"""
    INSERT INTO sets
    SELECT set_key, any_value(set_id), any_value(reading), any_value(style),
           any_value(statement), NULL, NULL, any_value(entity_id),
           any_value(entity_id), '{AS_FIRST_REPORTED}'
    FROM series_facts GROUP BY set_key
    """
  )

  def source(filing: str, start: str, end: str) -> str:
    """The key of the filing's fact a series value was read from, less its
    reading."""
    at = _SPAN.format(start=start, end=end)
    return f"'standardized:' || {filing} || '#' || q.statement || '#' || {at}"

  whole = source("q.filing", "q.from_start", "q.period_end")
  part = source(
    "q.less_filing",
    "coalesce(q.less_from, q.from_start)",
    "q.period_start - INTERVAL 1 DAY",
  )
  part = part.replace(
    "CAST(q.period_start - INTERVAL 1 DAY AS VARCHAR)",
    "CAST(CAST(q.period_start - INTERVAL 1 DAY AS DATE) AS VARCHAR)",
  )
  year = source("q.year_filing", "q.year_from", "q.year_to")
  # The filing's fact in the series' own reading where it has one, else its
  # standardized fact (a corrected quarter may have one side uncorrected).
  con.execute(
    f"""
    CREATE TABLE series_sources AS
    WITH sides AS (
      SELECT q.fact_id, q.reading, q."row", {whole} AS at, 1.0 AS weight,
             CASE q.how WHEN 'difference' THEN 'difference of spans'
                        WHEN 'trailing' THEN 'trailing twelve months'
                        ELSE 'as stated' END AS computation
      FROM series_facts q
      UNION ALL
      SELECT q.fact_id, q.reading, q."row", {part}, -1.0,
             CASE q.how WHEN 'trailing' THEN 'trailing twelve months'
                        ELSE 'difference of spans' END
      FROM series_facts q WHERE q.less_filing IS NOT NULL
      UNION ALL
      SELECT q.fact_id, q.reading, q."row", {year}, 1.0, 'trailing twelve months'
      FROM series_facts q WHERE q.year_filing IS NOT NULL
    )
    SELECT s.fact_id, coalesce(own.fact_id, plain.fact_id) AS source_id, s.weight,
           s.computation, coalesce(own.basis, plain.basis) AS basis,
           coalesce(own.check_status, plain.check_status) AS check_status
    FROM sides s
    LEFT JOIN facts own ON own.fact_key = s.at || '#' || s.reading || '#' || s."row"
    LEFT JOIN facts plain ON plain.fact_key = s.at || '#standardized#' || s."row"
    WHERE coalesce(own.fact_id, plain.fact_id) IS NOT NULL
    """
  )
  con.execute(
    "INSERT INTO lineage "
    "SELECT fact_id, source_id, weight, computation FROM series_sources"
  )
  # A fact taken from a filing as stated is what that filing's fact is; a
  # difference or twelve trailing months are their own basis, and no total of
  # the filer's tests either.
  con.execute(
    """
    INSERT INTO facts
    SELECT q.set_key, q.set_id, q.fact_key, q.fact_id, q."row", q.value,
           q.period_start, q.period_end, q.entity_id, q.unit_id, q.filing,
           q.statement, q.reading, NULL, NULL,
           CASE WHEN q.how IN ('difference', 'trailing') THEN q.how ELSE s.basis END,
           CASE WHEN q.how NOT IN ('difference', 'trailing') THEN s.check_status
                WHEN q.one_sided THEN 'one-sided' END,
           q.fiscal_year, q.fiscal_period
    FROM series_facts q
    -- One row a fact: one taken as stated has one source, the fact it is.
    -- Joined on the identifier alone: a condition on this side of the join
    -- would cost the hash join.
    LEFT JOIN (SELECT fact_id, basis, check_status FROM series_sources
               WHERE computation = 'as stated') s USING (fact_id)
    """
  )


METRIC = "metric"
# The unit of a ratio, as a filing's own ratios are stated in.
_PURE_URI = "http://www.xbrl.org/2003/instance#pure"
PURE = {
  "identifier": graph_id("unit", _PURE_URI),
  "uri": _PURE_URI,
  "measure": "xbrli:pure",
  "value": "pure",
}
# How many filers' metrics are held before they are written to the tables.
_METRIC_BATCH = 500
_METRIC_COLUMNS = (
  "set_key",
  "reading",
  "style",
  "statement",
  "entity_id",
  "fact_key",
  "row",
  "value",
  "period_start",
  "period_end",
  "unit_id",
  "fiscal_year",
  "fiscal_period",
)


def _metrics(con: duckdb.DuckDBPyConnection, catalogs: Sequence[MetricCatalog]) -> None:
  """Add each filer's metrics to ``sets``, ``facts`` and ``lineage``.

  Computed from the filer's series, one reading at a time: a flow metric for
  each fiscal year and each twelve trailing months the series holds, a figure
  at a date for each balance sheet. A metric takes the fiscal year and period
  of what it was computed over, so one at a balance date the series could not
  place in a year is written all the same, and like that balance sheet names
  none. A metric fact is in a set of its own that
  hangs off the filer and off its package's structure, and leads to the series
  facts it was computed from, each at the share it entered at, with the rule
  beside it.
  """
  con.execute("ALTER TABLE lineage ADD COLUMN formula VARCHAR")
  metrics = read(read_metrics())
  by_name = {one.metric.qname: one.metric for one in metrics}
  statement_of = {
    spec.qname: catalog.statement for catalog in catalogs for spec in catalog.elements
  }
  monetary = {
    spec.qname for catalog in catalogs for spec in catalog.elements if spec.monetary
  }
  operands = sorted(
    {
      operand
      for one in metrics
      for named in one.metric.operands.values()
      for operand in (named, *one.metric.beside.get(named, ()))
      if operand not in by_name
    }
  )
  con.execute(f"CREATE TABLE metric_facts ({', '.join(_METRIC_COLUMNS_SQL)})")
  con.execute(
    'CREATE TABLE metric_sources (fact_key VARCHAR, "to" VARCHAR, weight DOUBLE, '
    "computation VARCHAR, formula VARCHAR)"
  )
  found = con.cursor().execute(
    """
    SELECT q.cik, q.style, q.reading, q.statement, q."row", q.period_start,
           q.period_end, q.value, q.fact_id, q.fiscal_year, q.fiscal_period,
           q.entity_id, q.unit_id, q.one_sided
    FROM series_facts q
    WHERE list_contains(?, q.style) AND list_contains(?, q."row")
      -- A span has to be named to be known for a year or for twelve trailing
      -- months; a balance sheet is one whatever it is named.
      AND (q.fiscal_period IS NOT NULL OR q.statement = 'balance')
    -- The income statement before the cash flow statement: a row on both is
    -- read from the first.
    ORDER BY q.cik, q.style, q.reading, q.statement = 'income' DESC, q.statement
    """,
    [list(METRIC_STYLES), operands],
  )
  facts: list[tuple] = []
  sources: list[tuple] = []

  def flush() -> None:
    # As tables, not row by row: a corpus has more than a million of these.
    for name, rows, width in (
      ("metric_facts", facts, len(_METRIC_COLUMNS)),
      ("metric_sources", sources, 5),
    ):
      if not rows:
        continue
      columns = list(zip(*rows, strict=True))
      con.register(
        "metric_batch",
        pa.table({f"c{i}": pa.array(columns[i]) for i in range(width)}),
      )
      con.execute(f"INSERT INTO {name} SELECT * FROM metric_batch")
      con.unregister("metric_batch")
      rows.clear()

  def one_filer(key: tuple[str, str, str], rows: list[tuple]) -> None:
    cik, style, reading = key
    flows: dict[tuple[date, date], dict[str, Held]] = {}
    stocks: dict[date, dict[str, Held]] = {}
    labels: dict[tuple[date | None, date], tuple[int | None, str | None]] = {}
    units: dict[str, str | None] = {}
    entity = rows[0][11]
    for (
      *_,
      statement,
      row,
      start,
      end,
      value,
      fact,
      year,
      period,
      _entity,
      unit,
      one_sided,
    ) in rows:
      units[fact] = unit
      held = Held(value, fact, unit, one_sided)
      if statement == "balance":
        stocks.setdefault(end, {}).setdefault(row, held)
        labels.setdefault((None, end), (year, period))
      elif (
        start is not None
        and period is not None
        and (period == "FY" or period.endswith(TRAILING_PERIOD))
      ):
        flows.setdefault((start, end), {}).setdefault(row, held)
        labels.setdefault((start, end), (year, period))

    def key_of(qname: str, start: date | None, end: date) -> str:
      at = (
        end.isoformat() if start is None else f"{start.isoformat()}/{end.isoformat()}"
      )
      return f"series:{cik}#{style}#{statement_of[qname]}#{reading}#{at}#{qname}"

    def fact_of(qname: str, start: date | None, end: date) -> str:
      return graph_id("fact", key_of(qname, start, end))

    for value in compute(metrics, flows, stocks, flows, fact_of=fact_of):
      label = labels.get((value.start, value.end))
      if label is None:
        continue
      rule = by_name[value.qname]
      statement = statement_of[value.qname]
      fact_key = key_of(value.qname, value.start, value.end)
      unit = (
        next((units[fact] for fact, _ in value.made_from if units.get(fact)), None)
        if value.qname in monetary
        else PURE["identifier"]
      )
      facts.append(
        (
          f"series:{cik}#{style}#{statement}#{reading}",
          reading,
          style,
          statement,
          entity,
          fact_key,
          value.qname,
          round(value.value, 2 if value.qname in monetary else 6) + 0.0,
          value.start,
          value.end,
          unit,
          *label,
        )
      )
      sources.extend(
        (fact_key, source, weight, rule.message or METRIC, rule.expression)
        for source, weight in value.made_from
      )

  current: tuple[str, str, str] | None = None
  held: list[tuple] = []
  filers = 0
  while batch := found.fetchmany(100_000):
    for row in batch:
      key = (row[0], row[1], row[2])
      if key != current:
        if current is not None:
          one_filer(current, held)
          filers += 1
          if filers % _METRIC_BATCH == 0:
            flush()
        current, held = key, []
      held.append(row)
  if current is not None:
    one_filer(current, held)
  flush()
  con.execute(
    f"""
    INSERT INTO sets
    SELECT set_key, graph_id('factset', set_key), any_value(reading),
           any_value(style), any_value(statement), NULL, NULL, any_value(entity_id),
           any_value(entity_id), '{AS_FIRST_REPORTED}'
    FROM metric_facts GROUP BY set_key
    """
  )
  con.execute(
    f"""
    INSERT INTO facts
    SELECT m.set_key, graph_id('factset', m.set_key), m.fact_key,
           graph_id('fact', m.fact_key), m."row", m.value, m.period_start,
           m.period_end, m.entity_id, m.unit_id, NULL, m.statement, m.reading,
           NULL, NULL, '{METRIC}', NULL, m.fiscal_year, m.fiscal_period
    FROM metric_facts m
    """
  )
  con.execute(
    """
    INSERT INTO lineage
    SELECT graph_id('fact', s.fact_key), s."to", s.weight, s.computation, s.formula
    FROM metric_sources s
    """
  )


_METRIC_COLUMNS_SQL = (
  "set_key VARCHAR",
  "reading VARCHAR",
  "style VARCHAR",
  "statement VARCHAR",
  "entity_id VARCHAR",
  "fact_key VARCHAR",
  '"row" VARCHAR',
  "value DOUBLE",
  "period_start DATE",
  "period_end DATE",
  "unit_id VARCHAR",
  "fiscal_year INTEGER",
  "fiscal_period VARCHAR",
)


def main() -> None:
  parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n", 1)[0])
  parser.add_argument("out", type=Path, help="the folder to write the tables into")
  parser.add_argument(
    "compiled", type=Path, nargs="+", help="folders compile_standardized wrote"
  )
  parser.add_argument("--quarters", type=Path, help="the file derive_quarters wrote")
  args = parser.parse_args()
  for table, rows in project(args.out, args.compiled, args.quarters).items():
    print(f"  {rows:10,d}  {table}")


if __name__ == "__main__":
  main()
