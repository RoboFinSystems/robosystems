"""Financial statement view: the `Structure → FactSet → Fact` traversal over
any graph with the roboledger schema materialized.

SEC-specific resolution (tickers, form codes) lives in
`adapters/sec/mcp/report_resolver.py`.
"""

from __future__ import annotations

from typing import Any

from sqlalchemy.exc import SQLAlchemyError

from robosystems.config import env
from robosystems.config.shared_repositories import is_shared_repository_or_subgraph
from robosystems.logger import logger
from robosystems.middleware.graph import get_universal_repository
from robosystems.middleware.operations import run_off_loop
from robosystems.operations.roboledger.views.fact_dedup import keep_most_precise
from robosystems.operations.roboledger.views.fact_query import QUARTER_LONG
from robosystems.operations.roboledger.views.fact_value import fact_number
from robosystems.operations.roboledger.views.information_blocks import (
  ReportNotFoundError,
)

_REPORT_HELD = (
  "MATCH (r:Report {identifier: $report_id}) RETURN r.identifier AS identifier LIMIT 1"
)


def _ledger_holds_report(graph_id: str, report_id: str) -> bool:
  """Whether a tenant's ledger holds ``report_id``: a report created since
  the graph was last materialized is in the ledger and not yet the graph.
  A shared repository has no ledger, and a graph without one holds none."""
  if is_shared_repository_or_subgraph(graph_id) or not env.EXTENSIONS_ENABLED:
    return False
  from robosystems.db.extensions import extensions_session
  from robosystems.models.extensions import Report

  try:
    with extensions_session(graph_id) as session:
      return session.get(Report, report_id) is not None
  except SQLAlchemyError as exc:
    logger.debug(f"No ledger to hold report {report_id} on {graph_id}: {exc}")
    return False


def build_financial_statement_query(
  *,
  statement_type: str,
  report_id: str | None = None,
  ticker: str | None = None,
  period_type: str | None = None,
  limit: int = 50,
) -> tuple[str, dict[str, Any]]:
  """The statement traversal's Cypher and parameters, for ``report_id`` or
  ``ticker`` (one required).

  Both paths anchor on the indexed Report / Entity node and reach
  ``Structure {canonical_type}`` last: canonical_type is unindexed and shared
  by one structure per filing (~53k on SEC), so leading with it times out.

  ``period_type`` of ``None`` means instant for a balance sheet and no period
  filter otherwise. A quarter is read by its length in days, as the fact grid
  reads one (``fact_query.QUARTER_LONG``): a report whose quarter runs sixteen
  or seventeen weeks states it on a period that ``duration_type`` does not
  call quarterly. The replica warmup runs this same text at boot
  (``graph_api/core/ladybug/warmup.py``), so what it pages in is what the
  statement tool reads.
  """
  if not report_id and not ticker:
    raise ValueError("Either report_id or ticker must be provided")

  parameters: dict[str, Any] = {"statement_type": statement_type}

  if period_type == "instant":
    period_props = " {period_type: 'instant'}"
  elif period_type == "annual":
    period_props = " {duration_type: 'annual'}"
  elif period_type == "quarterly":
    period_props = ""
  elif statement_type == "balance_sheet":
    period_props = " {period_type: 'instant'}"
  else:
    period_props = ""

  period_match = f"(f)-[:FACT_HAS_PERIOD]->(p:Period{period_props})"
  unit_match = "(f)-[:FACT_HAS_UNIT]->(u:Unit)"

  structure_match = (
    "(s:Structure {canonical_type: $statement_type})"
    + "-[:STRUCTURE_HAS_FACT_SET]->(fs)"
  )
  factset_match = "(fs:FactSet)-[:FACT_SET_CONTAINS_FACT]->(f)"

  if report_id:
    match_parts = [
      (
        "(r:Report {identifier: $report_id})"
        + "-[:REPORT_HAS_FACT]->(f:Fact {has_dimensions: false})"
        + "-[:FACT_HAS_ELEMENT]->(e:Element)"
      ),
      period_match,
      unit_match,
      factset_match,
      structure_match,
    ]
    parameters["report_id"] = report_id
  else:
    match_parts = [
      (
        "(ent:Entity {ticker: $ticker})"
        + "<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})"
        + "-[:FACT_HAS_ELEMENT]->(e:Element)"
      ),
      period_match,
      unit_match,
      factset_match,
      structure_match,
    ]
    parameters["ticker"] = ticker

  where_clauses = ["f.numeric_value IS NOT NULL"]
  if period_type == "quarterly":
    where_clauses.append(QUARTER_LONG)

  # Fetch extra rows so the dedup step can retain the newest filing.
  fetch_limit = min(limit * 3, 1000)
  parameters["limit"] = fetch_limit

  query = (
    f"MATCH {', '.join(match_parts)} "
    f"WHERE {' AND '.join(where_clauses)} "
    "RETURN DISTINCT e.qname AS qname, "
    "e.name AS name, f.numeric_value AS value, f.value AS raw_value, "
    "p.start_date AS start_date, p.end_date AS end_date, "
    "p.period_type AS period_type, p.duration_type AS duration_type, "
    "f.decimals AS decimals, u.value AS unit "
    "ORDER BY end_date DESC "
    "LIMIT $limit"
  )
  return query, parameters


async def query_financial_statement(
  graph_id: str,
  *,
  statement_type: str,
  report_id: str | None = None,
  ticker: str | None = None,
  period_type: str | None = None,
  limit: int = 50,
) -> list[dict[str, Any]]:
  """Run the statement traversal for ``report_id`` or ``ticker`` (one required).

  Rows come back raw; the caller runs ``deduplicate_facts`` and truncates to
  ``limit``. A ``report_id`` neither the graph nor the tenant's ledger holds
  raises ``ReportNotFoundError``; a held report with no such statement, or
  one the graph has not been materialized with yet, reads empty.

  A filing that presents one combined statement of operations and
  comprehensive income has no ``income_statement`` structure, so an empty
  income statement is read from its ``comprehensive_income`` structure.
  """
  query, parameters = build_financial_statement_query(
    statement_type=statement_type,
    report_id=report_id,
    ticker=ticker,
    period_type=period_type,
    limit=limit,
  )

  # "read" is load-bearing on shared repos (SEC): the replicas answer it, and
  # the default, "write", is refused. Tenants ignore it.
  repository = await get_universal_repository(graph_id, operation_type="read")
  rows = await repository.execute_query(query, parameters)
  if not rows and statement_type == "income_statement":
    rows = await repository.execute_query(
      query, {**parameters, "statement_type": "comprehensive_income"}
    )
  if not rows and report_id:
    held = await repository.execute_query(_REPORT_HELD, {"report_id": report_id})
    if not held and not await run_off_loop(_ledger_holds_report, graph_id, report_id):
      raise ReportNotFoundError(f"No report {report_id!r} on graph {graph_id}.")
  for row in rows:
    row["value"] = fact_number(row.pop("raw_value", None), row.get("value"))
  return rows


def deduplicate_facts(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
  """Deduplicate on the full period identity, keeping the most precise fact.

  Keyed on both period ends because an XBRL duration is identified by
  (start, end): Q4 and FY, or two stubs, can share an end date. ``start_date``
  is NULL for instants, whose identity is their end date. Unit is in the key
  too: a line tagged in two currencies is two facts, not one tagged twice.
  """
  return keep_most_precise(
    rows,
    key=lambda row: (
      row.get("qname", "") or "",
      row.get("start_date", "") or "",
      row.get("end_date", "") or "",
      row.get("period_type", "") or "",
      row.get("duration_type", "") or "",
      row.get("unit", "") or "",
    ),
  )
