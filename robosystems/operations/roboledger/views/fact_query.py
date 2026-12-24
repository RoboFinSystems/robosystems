"""Fact grid Cypher query for the roboledger XBRL hypercube, shared by the
``build-fact-grid`` REST operation and the MCP tool.

Single-element / single-ticker filters are anchored as node-pattern
properties interpolated into the query (``(el:Element {qname: '...'})``);
``_safe_str`` / ``_is_ticker`` guard that interpolation. With an entity filter
the element, period and report predicates are applied after the MATCH instead,
so the entity's facts drive every join. Dedup, sort and ``limit`` run in
Python: dedup keeps the most precise fact, which DISTINCT cannot express, and
``ORDER BY ... LIMIT`` is not a cheap top-N in LadybugDB (it materializes and
sorts every match, which times out on large anchored patterns).
"""

from __future__ import annotations

import json
import re
from typing import Any, NamedTuple

from sqlalchemy.exc import DBAPIError

from robosystems.config.shared_repositories import is_shared_repository_or_subgraph
from robosystems.logger import logger
from robosystems.middleware.graph import get_universal_repository
from robosystems.middleware.graph.utils.subgraph import is_subgraph
from robosystems.middleware.operations import run_off_loop
from robosystems.models.api.views.view_config import DEFAULT_FACT_LIMIT
from robosystems.operations.roboledger.views.concept_values import (
  FILED,
  STANDARDIZED,
  STANDARDIZED_PREFIXES,
  check_concepts,
  filed_tags,
  filed_values,
  rows_of,
  standardized_values,
  tags_of,
  unanswered,
)
from robosystems.operations.roboledger.views.fact_dedup import (
  keep_most_precise,
  keep_the_shorter_span,
  precision_rank,
)
from robosystems.operations.roboledger.views.fact_value import fact_number
from robosystems.operations.standardization.quarters import QUARTER_DAYS
from robosystems.operations.standardization.trailing import (
  TRAILING_PERIOD,
  TRAILING_PERIODS,
  YEAR_END_TRAILING,
)

_INVALID_SCHEMA_NAME = "3F000"

# How many reads ``filed_as`` may take: a total's value comes from rows whose own
# sources are another read away. One summed from totals of totals gets none.
_LINEAGE_READS = 2

# Which statement's value stands when two share a row and disagree: the cash
# flow opens on net income before noncontrolling interests, under the same row
# as the income statement's net income.
_STATEMENT_RANK = {"income": 2, "balance": 1}

# No DISTINCT / ORDER BY / LIMIT: dedup and sort run in Python (see module
# docstring). Every materialized Fact has a FACT_HAS_ENTITY edge, report-owned
# or not, so the entity join drops nothing. period_start is projected because
# the dedup key needs it.
_RETURN_CLAUSE = (
  "\n      RETURN\n"
  "        el.qname as element_id,\n"
  "        el.name as element_name,\n"
  "        p.start_date as period_start,\n"
  "        p.end_date as period_end,\n"
  "        p.duration_type as duration_type,\n"
  "        p.period_type as period_type,\n"
  "        f.numeric_value as value,\n"
  "        f.value as raw_value,\n"
  "        f.decimals as decimals,\n"
  "        u.value as unit,\n"
  "        ent.ticker as entity_ticker,\n"
  "        ent.name as entity_name,\n"
  "        ent.identifier as entity_identifier,\n"
  "        f.identifier as fact_id"
)

# The Graph API's buffered-result cap (``MAX_BUFFERED_ROWS``). A result this
# long is an arbitrary slice of the matches, cut before dedup and sort.
ENGINE_ROW_CAP = 10_000


class FactGridTooBroadError(ValueError):
  """The query matched more facts than one graph result returns."""

  def __init__(self) -> None:
    super().__init__(
      f"The query matched {ENGINE_ROW_CAP:,} or more facts before "
      "deduplication, more than one result returns, so any answer would be an "
      "arbitrary part of them. Narrow it: fewer entities or elements, or a "
      "tighter period filter."
    )


# Pre-compiled patterns for inline Cypher node filter sanitization.
_SAFE_STR_RE = re.compile(r"[\w:\-]+")
_TICKER_RE = re.compile(r"[A-Za-z][A-Za-z0-9.\-]{0,9}")


def is_ledger_graph(graph_id: str) -> bool:
  """A tenant's own graph: neither a shared repository nor a subgraph."""
  return not is_shared_repository_or_subgraph(graph_id) and not is_subgraph(graph_id)


def period_scope_hint(graph_id: str) -> str:
  """What a query must be scoped by, naming only what the graph can answer."""
  scopes = "periods or period_type"
  if not is_ledger_graph(graph_id):
    scopes = "periods, period_type, or fiscal_year"
  return f"Provide {scopes} to scope the query"


def shared_only_selectors(
  graph_id: str,
  *,
  canonical_concepts: list[str] | None = None,
  form: str | None = None,
  fiscal_year: int | None = None,
  fiscal_period: str | None = None,
) -> str | None:
  """Why a query cannot run on this graph as asked, or None when it can.

  Canonical concepts are read from tables of SEC rows and tags, and a report's
  form and fiscal period are written by the shared-repository pipeline; a
  ledger's graph carries none of them, so each would match nothing and read as
  "no data". Refused by name instead. A subgraph may hold reports with a form
  and a fiscal period, so only the concepts are refused there.
  """
  if is_shared_repository_or_subgraph(graph_id):
    return None
  selectors: dict[str, Any] = {"canonical_concepts": canonical_concepts}
  if is_ledger_graph(graph_id):
    selectors |= {
      "form": form,
      "fiscal_year": fiscal_year,
      "fiscal_period": fiscal_period,
    }
  given = [name for name, value in selectors.items() if value not in (None, "", [])]
  if not given:
    return None
  return (
    f"{', '.join(given)} "
    f"{'is' if len(given) == 1 else 'are'} only available on shared repositories "
    "(e.g. SEC): a ledger's graph has no canonical concepts, forms or fiscal "
    "periods. Select by elements (qnames such as 'rs-gaap:Assets') with periods "
    "or period_type."
  )


def _safe_str(value: str) -> str | None:
  """``value`` if safe to interpolate into an inline node filter, else ``None``
  (caller falls back to a parameterized WHERE)."""
  return value if _SAFE_STR_RE.fullmatch(value) else None


def _is_ticker(value: str) -> bool:
  """Tells a ticker from a CIK (all digits) or a company name (has spaces)."""
  return bool(_TICKER_RE.fullmatch(value))


def _build_element_match(
  elements: list[str] | None,
  parameters: dict[str, Any],
  inline: bool = True,
) -> tuple[str, list[str]]:
  """The Element node pattern and its predicates. ``inline=False`` keeps the
  pattern bare, so every filter comes back as a predicate."""
  if elements:
    safe = _safe_str(elements[0]) if inline and len(elements) == 1 else None
    if safe:
      return f"(el:Element {{qname: '{safe}'}})", []
    parameters["elements"] = elements
    return "(el:Element)", ["el.qname IN $elements"]
  return "(el:Element)", []


def _build_entity_match(
  entity_list: list[str] | None,
  parameters: dict[str, Any],
  *,
  tenant: bool = False,
) -> tuple[str | None, list[str]]:
  if not entity_list:
    return None, []

  # A tenant's entity often has no ticker, and a one-word name reads as one,
  # so there the name and the entity id are always tried too.
  if len(entity_list) == 1 and _is_ticker(entity_list[0]) and not tenant:
    safe_ticker = _safe_str(entity_list[0].upper()) or entity_list[0].upper()
    return f"(ent:Entity {{ticker: '{safe_ticker}'}})", []

  parameters["entities"] = (
    list(dict.fromkeys([*entity_list, *(value.upper() for value in entity_list)]))
    if tenant
    else entity_list
  )
  fields = ["ticker", "cik", "name", *(["identifier"] if tenant else [])]
  return (
    "(ent:Entity)",
    ["(" + " OR ".join(f"ent.{field} IN $entities" for field in fields) + ")"],
  )


async def _with_renamed_filers(
  graph_id: str, entity_list: list[str] | None
) -> list[str] | None:
  """Replace a renamed SEC filer's ticker with its CIK, which either ticker finds."""
  from robosystems.adapters.sec.mcp.report_resolver import renamed_filer_cik

  if not entity_list:
    return entity_list
  return [
    (await renamed_filer_cik(graph_id, value) if _is_ticker(value) else None) or value
    for value in entity_list
  ]


# A tenant period's value comes from the report of record: a filed report,
# then the books' own close stamps (no report), then drafts, then archived.
_REPORT_STANDING = {"filed": 3, None: 2, "draft": 1, "under_review": 1, "archived": 0}


class _Standing(NamedTuple):
  rank: int
  generated: str
  # When the close stamped the fact's set: a value kept as the month closed,
  # which a live read of the books after a reclassification can differ from.
  stamped_at: str | None = None


def _report_standing(graph_id: str, fact_ids: list[str]) -> dict[str, _Standing]:
  """``fact_id -> standing`` from the tenant's OLTP."""
  from sqlalchemy import text

  from robosystems.db.extensions import extensions_session

  with extensions_session(graph_id) as session:
    rows = session.execute(
      text("""
        SELECT f.id, r.filing_status, r.last_generated,
          CASE WHEN fs.factset_type = 'report' AND fs.report_id IS NULL
            AND fs.scenario_id IS NULL THEN fs.created_at END AS stamped_at
        FROM facts f
        LEFT JOIN fact_sets fs ON fs.id = f.fact_set_id
        LEFT JOIN reports r ON r.id = fs.report_id
        WHERE f.id = ANY(:ids)
      """),
      {"ids": fact_ids},
    ).fetchall()
  return {
    row.id: _Standing(
      _REPORT_STANDING.get(row.filing_status, 1),
      str(row.last_generated or ""),
      row.stamped_at.isoformat() if row.stamped_at else None,
    )
    for row in rows
  }


def _has_ledger_schema(graph_id: str) -> bool:
  """Whether the graph carries the roboledger schema, and so ``FactSet``."""
  from robosystems.database import SessionFactory
  from robosystems.middleware.extensions import load_graph_metadata

  session = SessionFactory()
  try:
    return "roboledger" in load_graph_metadata(graph_id, session).schema_extensions
  finally:
    session.close()


def _outside_entity_ids(graph_id: str) -> list[str]:
  """Entities on the graph that are not the group's own: the company behind a
  received report."""
  from sqlalchemy import text

  from robosystems.db.extensions import extensions_session

  with extensions_session(graph_id) as session:
    rows = session.execute(text("SELECT id FROM entities WHERE source = 'linked'"))
    return [row.id for row in rows]


def _group_labels(graph_id: str) -> dict[str, str]:
  """Entity id -> the name a grid gives its facts, where that is not the
  entity's own: the consolidation entity's facts are the group's
  consolidated totals, so they carry the group's name. The elimination
  entries are the adjustments, and never reach the grid."""
  from robosystems.db.extensions import extensions_session
  from robosystems.operations.roboledger.entity_scope import (
    find_consolidation_entity,
    find_parent_entity,
  )
  from robosystems.operations.roboledger.reads.reports import consolidated_name

  with extensions_session(graph_id) as session:
    consolidation = find_consolidation_entity(session)
    parent = find_parent_entity(session) if consolidation is not None else None
    if consolidation is None or parent is None:
      return {}
    return {str(consolidation.id): consolidated_name(parent.name)}


def _with_group_totals(
  entity_list: list[str] | None, labels: dict[str, str]
) -> list[str] | None:
  """The entities asked for, with the group's consolidated totals where they
  are asked for by the name the grid gives them. Their entity's own id,
  ticker and name match in the graph; the group's own name is the parent's
  books alone, as its ticker is. ``labels`` is :func:`_group_labels`."""
  if not entity_list or not labels:
    return entity_list
  asked = set(entity_list)
  totals = [
    entity_id
    for entity_id, label in labels.items()
    if entity_id not in asked and label in asked
  ]
  return [*entity_list, *totals]


# A schedule fact is one schedule's planned amount, never the account's value:
# two schedules on one account would dedup to one of them, and projections
# years out would crowd the actuals. Filtered in the graph because that is the
# snapshot being read; OLTP ids change on every schedule rebuild.
_NOT_A_SCHEDULE_FACT = (
  "NOT EXISTS { MATCH (sfs:FactSet)-[:FACT_SET_CONTAINS_FACT]->(f) "
  "WHERE sfs.factset_type = 'schedule' }"
)


def _deduplicate_fact_rows(
  rows: list[dict[str, Any]], standing: dict[str, _Standing] | None = None
) -> list[dict[str, Any]]:
  """Dedup on ``(element, period_start, period_end, entity, unit)``, then sort
  by ``period_end`` descending.

  Both period ends are in the key because a 10-Q reports the same element for
  the 3-month and 9-month windows ending on the same day; entity is in it so
  two filers never collapse into one row, and unit so a figure and its
  translation into another currency both survive. The most precise fact
  wins, unless ``standing`` (a tenant's report state per fact) says which
  report is of record: that decides first, and precision only breaks its ties.
  A standardized row carries its own ``reading_rank``, decided the same way.
  """

  def rank(row: dict[str, Any]) -> tuple:
    precision = precision_rank(row.get("decimals"))
    if standing is None:
      return (row.get("reading_rank", (0, 0)), precision)
    fact_id = row.get("fact_id")
    entry = standing.get(fact_id) if fact_id is not None else None
    if entry is None:
      return (_REPORT_STANDING[None], "", precision)
    return (entry.rank, entry.generated, precision)

  deduped = keep_most_precise(
    rows,
    key=lambda row: (
      row.get("element_id", ""),
      row.get("period_start", ""),
      row.get("period_end", ""),
      row.get("entity_ticker") or row.get("entity_name", ""),
      row.get("unit") or "",
    ),
    rank=rank,
  )
  deduped.sort(key=lambda r: r.get("period_end", "") or "", reverse=True)
  return deduped


def _fact_match(
  entity_filter: str | None, element_pattern: str
) -> tuple[list[str], list[str]]:
  """The MATCH parts every read of the grid shares, and the names they bind."""
  if entity_filter:
    lead = f"{entity_filter}<-[:FACT_HAS_ENTITY]-(f:Fact)-[:FACT_HAS_ELEMENT]->{element_pattern}"
  else:
    lead = f"{element_pattern}<-[:FACT_HAS_ELEMENT]-(f:Fact)-[:FACT_HAS_ENTITY]->(ent:Entity)"
  return [
    lead,
    "(f)-[:FACT_HAS_PERIOD]->(p:Period)",
    "(f)-[:FACT_HAS_UNIT]->(u:Unit)",
  ], ["el", "p", "f", "u", "ent"]


# What ``period_type: quarterly`` asks of the ``Period`` bound as ``p``, in
# every read that takes a period type: a quarter as long as the standardized
# series says one is, counted in days. ``duration_type`` names a period
# ``quarterly`` only up to a hundred days, so the quarter of sixteen or
# seventeen weeks in a year laid out in weeks, which the series labels ``Q1``
# or ``Q4``, is ``other`` there, and a read by it leaves that quarter out with
# nothing to say so.
QUARTER_LONG = "p.days_in_period >= {} AND p.days_in_period <= {}".format(*QUARTER_DAYS)


def _period_predicates(
  periods: list[str] | None, period_type: str | None, parameters: dict[str, Any]
) -> list[str]:
  predicates = []
  if periods:
    predicates.append("p.end_date IN $periods")
    parameters["periods"] = periods
  if period_type == "instant":
    predicates.append("p.period_type = 'instant'")
  elif period_type == "annual":
    predicates.append("p.duration_type = 'annual'")
  elif period_type == "quarterly":
    predicates.append(QUARTER_LONG)
  return predicates


def _fact_query(
  match_parts: list[str],
  carried: list[str],
  fact_where: list[str],
  dimension_where: list[str],
  *,
  defer: bool,
  extra_columns: str = "",
) -> str:
  """Assemble a grid read.

  The planner orders joins by its own estimates, not by the order written: a
  filtered Element, Period or Report inside the MATCH can be joined by
  scanning its edges backwards across every filer. With an entity filter
  (``defer``) those predicates wait until after the MATCH, so each edge
  extends from that entity's facts.
  """
  query = "MATCH " + ", ".join(match_parts)
  if defer and dimension_where:
    query += "\nWHERE " + "\n  AND ".join(fact_where)
    query += f"\nWITH {', '.join(carried)}"
    query += "\nWHERE " + "\n  AND ".join(dimension_where)
  else:
    query += "\nWHERE " + "\n  AND ".join([*fact_where, *dimension_where])
  return query + _RETURN_CLAUSE + extra_columns


def _provenance(value: Any) -> dict[str, Any]:
  try:
    parsed = json.loads(value) if value else {}
  except TypeError, ValueError:
    return {}
  return parsed if isinstance(parsed, dict) else {}


def _read_values(rows: list[dict[str, Any]]) -> None:
  """Read each row's number from its text, and drop an instant's start."""
  for row in rows:
    row["value"] = fact_number(row.pop("raw_value", None), row.get("value"))
    # An instant has no start, whatever its Period node carries; a start
    # would also split one balance into two facts at the dedup.
    if row.get("period_type") == "instant":
      row["period_start"] = None


async def _filings_of(
  repository: Any,
  entity_filter: str | None,
  entity_where: list[str],
  entity_parameters: dict[str, Any],
  *,
  form: str,
  fiscal_year: int | None,
  fiscal_period: str | None,
) -> set[str]:
  """Accession numbers of the entities' filings that fit the report filters."""
  parameters: dict[str, Any] = {**entity_parameters, "form": form}
  where = [*entity_where, "r.form = $form"]
  if fiscal_year is not None:
    where.append("r.fiscal_year_focus = $fiscal_year")
    parameters["fiscal_year"] = fiscal_year
  if fiscal_period:
    where.append("r.fiscal_period_focus = $fiscal_period")
    parameters["fiscal_period"] = fiscal_period
  rows = await repository.execute_query(
    f"MATCH {entity_filter or '(ent:Entity)'}-[:ENTITY_HAS_REPORT]->(r:Report)"
    "\nWHERE " + "\n  AND ".join(where) + "\nRETURN r.accession_number as accession",
    parameters,
  )
  if len(rows or []) >= ENGINE_ROW_CAP:
    raise FactGridTooBroadError
  return {row["accession"] for row in rows or [] if row.get("accession")}


async def _standardized_rows(
  repository: Any,
  elements: list[str],
  entity_filter: str | None,
  entity_where: list[str],
  entity_parameters: dict[str, Any],
  *,
  periods: list[str] | None,
  period_type: str | None,
  form: str | None,
  fiscal_year: int | None,
  fiscal_period: str | None,
) -> list[dict[str, Any]]:
  """The standardized facts of a shared repository, each with its rank.

  They are not on ``REPORT_HAS_FACT``, so the report filters reach them another
  way. A value is held twice: in its filing's own set, which names the filing
  and carries no fiscal label, and in the filer's series, which carries the
  label and no filing. So ``form`` selects by filing, and a fiscal filter
  without it reads the label on the fact. The series also holds the trailing
  twelve months at each quarter's end, which only a trailing ``fiscal_period``
  returns: ``Q1TTM`` to ``Q4TTM`` for one point of the year, ``TTM`` for all.

  ``form`` is resolved in a query of its own: joining the reports into the
  read of the facts times out on the full repository.
  """
  parameters = dict(entity_parameters)
  element_pattern, element_where = _build_element_match(
    elements, parameters, inline=entity_filter is None
  )
  match_parts, carried = _fact_match(entity_filter, element_pattern)
  match_parts.append("(fs:FactSet)-[:FACT_SET_CONTAINS_FACT]->(f)")
  carried.append("fs")

  fact_where = ["f.has_dimensions = false", *entity_where]
  label_where: list[str] = []
  accessions: set[str] | None = None
  if form:
    accessions = await _filings_of(
      repository,
      entity_filter,
      entity_where,
      entity_parameters,
      form=form,
      fiscal_year=fiscal_year,
      fiscal_period=fiscal_period,
    )
    if not accessions:
      return []
  else:
    if fiscal_year is not None:
      label_where.append("f.fiscal_year = $fiscal_year")
      parameters["fiscal_year"] = fiscal_year
    trailing = ", ".join(f"'{name}'" for name in TRAILING_PERIODS)
    # The twelve months a year ends with are the year, under its own label.
    year = "(f.fiscal_period = 'FY' AND p.period_type <> 'instant')"
    if fiscal_period == TRAILING_PERIOD:
      label_where.append(f"(f.fiscal_period IN [{trailing}] OR {year})")
    elif fiscal_period == YEAR_END_TRAILING:
      label_where.append(year)
    elif fiscal_period:
      label = "f.fiscal_period = $fiscal_period"
      if fiscal_period == "Q4":
        # The balance sheet a year ends on is labelled the year's, never Q4's.
        label = f"({label} OR (f.fiscal_period = 'FY' AND p.period_type = 'instant'))"
      label_where.append(label)
      parameters["fiscal_period"] = fiscal_period
    if fiscal_period not in (TRAILING_PERIOD, YEAR_END_TRAILING, *TRAILING_PERIODS):
      # Twelve trailing months that are not a fiscal year run as long as one,
      # and would come back as a year's figure at every quarter's end. A fact
      # with no label is kept: the build writes an empty one, never none, and
      # this must not come to rest on that.
      label_where.append(
        f"(f.fiscal_period IS NULL OR NOT f.fiscal_period IN [{trailing}])"
      )

  query = _fact_query(
    match_parts,
    carried,
    fact_where,
    [
      *element_where,
      # A corrected series is another reading of the same rows.
      "fs.factset_type = 'standardized'",
      # After the MATCH like the rest: the label is on every fact in the graph.
      *label_where,
      *_period_predicates(periods, period_type, parameters),
    ],
    defer=entity_filter is not None,
    extra_columns=(
      ",\n        f.basis as basis"
      ",\n        f.check_status as check_status"
      ",\n        f.fiscal_period as fiscal_period"
      ",\n        fs.provenance as provenance"
    ),
  )
  rows = await repository.execute_query(query, parameters) or []
  if len(rows) >= ENGINE_ROW_CAP:
    raise FactGridTooBroadError

  kept = []
  for row in rows:
    said = _provenance(row.pop("provenance", None))
    if accessions is not None and said.get("filing") not in accessions:
      continue
    row["source"] = STANDARDIZED
    row["statement"] = said.get("statement")
    row["reading_rank"] = (
      _STATEMENT_RANK.get(str(said.get("statement")), 0),
      1 if said.get("scope") == "entity" else 0,
    )
    kept.append(row)
  return kept


async def _add_filed_tags(
  repository: Any,
  facts: list[dict[str, Any]],
  entity_filter: str | None,
  entity_where: list[str],
  entity_parameters: dict[str, Any],
) -> None:
  """Put on each standardized value the filer's own tags behind it.

  A read of its own over the facts already chosen. A series value leads to its
  filing's standardized fact, and that one to the filed fact; both are on the
  same row and period, so one read finds both. A value whose tags could not all
  be read gets none: part of the list would read as the whole of it.
  """
  chosen = [fact for fact in facts if fact.get("source") == STANDARDIZED]
  ends = sorted({str(f["period_end"]) for f in chosen if f.get("period_end")})
  if not ends:
    return
  ids_of: list[list[str]] = [
    fact.get("fact_ids") or [str(fact.get("fact_id"))] for fact in chosen
  ]
  rows = {
    row for fact in chosen for row in fact.get("rows_added") or [fact["element_id"]]
  }
  sources: dict[str, list[tuple[str, str]]] = {}
  read: set[str] = set()
  for _ in range(_LINEAGE_READS):
    parameters = {**entity_parameters, "elements": sorted(rows), "periods": ends}
    query = (
      f"MATCH {entity_filter or '(ent:Entity)'}<-[:FACT_HAS_ENTITY]-(f:Fact)"
      "-[:FACT_HAS_ELEMENT]->(el:Element), (f)-[:FACT_HAS_PERIOD]->(p:Period), "
      "(fs:FactSet)-[:FACT_SET_CONTAINS_FACT]->(f), "
      "(f)-[:FACT_DERIVED_FROM_FACT]->(g:Fact)-[:FACT_HAS_ELEMENT]->(source:Element)"
      "\nWHERE " + "\n  AND ".join(["f.has_dimensions = false", *entity_where]) + "\n"
      "WITH f, el, p, fs, g, source\n"
      "WHERE el.qname IN $elements\n  AND fs.factset_type = 'standardized'"
      "\n  AND p.end_date IN $periods\n"
      "RETURN f.identifier as fact_id, g.identifier as source_id, "
      "source.qname as qname"
    )
    found = await repository.execute_query(query, parameters) or []
    if len(found) >= ENGINE_ROW_CAP:
      logger.warning("Fact grid lineage hit the row cap; filed_as left out")
      return
    for edge in found:
      sources.setdefault(edge["fact_id"], []).append((edge["source_id"], edge["qname"]))
    read |= rows
    rows = {
      row for ids in ids_of for row in filed_tags(ids, sources)[1] if row not in read
    }
    if not rows:
      break
  for fact, ids in zip(chosen, ids_of, strict=True):
    tags, stopped = filed_tags(ids, sources)
    fact["filed_as"] = tags if tags and not stopped else None


def fiscal_year_note(
  graph_id: str,
  elements: list[str] | None,
  *,
  concepts: list[str] | None = None,
  form: str | None,
  fiscal_year: int | None,
) -> str | None:
  """What ``fiscal_year`` meant for the standardized rows, where it can differ
  from the year the filing gives itself."""
  if (
    fiscal_year is None
    or form
    or not is_shared_repository_or_subgraph(graph_id)
    or not any(
      e.startswith(STANDARDIZED_PREFIXES)
      for e in [*(elements or []), *rows_of(concepts or [])]
    )
  ):
    return None
  return (
    f"For standardized values (rs-gaap elements), fiscal_year {fiscal_year} is the fiscal year that "
    f"ends in calendar {fiscal_year}. A filer whose year ends early in the "
    "calendar year may call it the year before, and a filed element is matched "
    "by the filer's own name for it, so the two can be a year apart: compare "
    "period_end. With form, both use the filer's own name."
  )


def elements_not_found(
  elements: list[str] | None, facts: list[dict[str, Any]], *, truncated: bool
) -> list[str]:
  """The elements and concepts asked for that no returned fact is on. A
  truncated result cannot say: the facts it dropped may have been on them."""
  if truncated:
    return []
  found = {fact.get(key) for fact in facts for key in ("element_id", "concept")}
  return [element for element in dict.fromkeys(elements or []) if element not in found]


async def query_fact_grid(
  graph_id: str,
  elements: list[str] | None = None,
  canonical_concepts: list[str] | None = None,
  periods: list[str] | None = None,
  entity: str | None = None,
  entities: list[str] | None = None,
  form: str | None = None,
  fiscal_year: int | None = None,
  fiscal_period: str | None = None,
  period_type: str | None = None,
  limit: int = DEFAULT_FACT_LIMIT,
) -> tuple[list[dict[str, Any]], bool]:
  """Query deduplicated facts for the roboledger XBRL hypercube.

  ``elements`` are qnames (``us-gaap:Assets``), ``canonical_concepts`` are
  canonical names (``revenue``), ``periods`` are ``YYYY-MM-DD`` end dates,
  ``entity`` accepts a ticker / CIK / name while ``entities`` takes tickers,
  and ``period_type`` is ``annual`` / ``quarterly`` / ``instant``. ``limit``
  applies after dedup + sort, so truncation keeps the most recent periods.
  On a shared repository ``rs-gaap`` elements are the standardized rows and
  are read by :func:`_standardized_rows`, beside any filed elements. A concept
  there is answered from those rows, and from the filed tags where a filer has
  no standardized value (``concept_values``); every row says which in
  ``source``, and a standardized one carries ``filed_as``. A concept the table
  does not have raises ``UnknownConceptError``.

  Returns ``(facts, truncated)``. Each fact carries ``element_id``,
  ``element_name``, ``period_end``, ``value``, ``unit``, ``entity_ticker``
  and ``entity_name`` — entity identity always comes back, since without it
  facts from different filers are indistinguishable. Rows are deduplicated
  and sorted by ``period_end`` descending; ``truncated`` is True when
  ``limit`` dropped rows. Raises ``FactGridTooBroadError`` when the graph
  result itself was cut short.
  """
  parameters: dict[str, Any] = {}
  shared = is_shared_repository_or_subgraph(graph_id)
  concepts = list(dict.fromkeys(canonical_concepts or []))
  if concepts:
    if refusal := shared_only_selectors(graph_id, canonical_concepts=concepts):
      raise ValueError(refusal)
    check_concepts(concepts)

  entity_list = await _with_renamed_filers(
    graph_id, entities if entities else ([entity] if entity else None)
  )
  tenant = is_ledger_graph(graph_id)
  ledger = tenant and await run_off_loop(_has_ledger_schema, graph_id)
  # Read once the rows need naming, or now when a filter may name the group.
  labels = (
    await run_off_loop(_group_labels, graph_id) if ledger and entity_list else None
  )
  entity_filter, entity_where = _build_entity_match(
    _with_group_totals(entity_list, labels or {}), parameters, tenant=tenant
  )
  entity_parameters = dict(parameters)
  standardized = (
    [e for e in elements or [] if e.startswith(STANDARDIZED_PREFIXES)] if shared else []
  )
  filed = [e for e in elements or [] if e not in standardized]

  # "read" routes shared repos (SEC) to the replicas; tenant graphs ignore it.
  repository = await get_universal_repository(graph_id, operation_type="read")
  fiscal = fiscal_year is not None or bool(fiscal_period)
  standardized_facts: list[dict[str, Any]] = []
  if rows := list(dict.fromkeys([*standardized, *rows_of(concepts)])):
    standardized_facts = await _standardized_rows(
      repository,
      rows,
      entity_filter,
      entity_where,
      entity_parameters,
      periods=periods,
      period_type=period_type,
      form=form,
      fiscal_year=fiscal_year,
      fiscal_period=fiscal_period,
    )
    _read_values(standardized_facts)
  concept_facts = standardized_values(concepts, standardized_facts)
  tags = tags_of(
    unanswered(
      concepts,
      concept_facts,
      filers=len(entity_list or []),
      periods=periods,
      # A filing's statement is standardized whole or not at all, so in a call
      # for one fiscal period any value of a filer answers for it.
      one_period=bool(fiscal_period)
      or (fiscal and (period_type == "annual" or (form or "").startswith("10-K"))),
    )
    if entity_list
    else concepts
  )
  element_pattern, element_where = _build_element_match(
    list(dict.fromkeys([*filed, *tags])),
    parameters,
    inline=entity_filter is None,
  )
  match_parts, carried = _fact_match(entity_filter, element_pattern)

  fact_where = ["f.has_dimensions = false", *entity_where]
  # Predicates on the nodes around the fact: its element, period and report.
  dimension_where = [
    *element_where,
    *_period_predicates(periods, period_type, parameters),
  ]

  if ledger:
    fact_where.append(_NOT_A_SCHEDULE_FACT)
    # A ledger's unscoped read is its own books. A company whose report it
    # received has facts under the same concepts and comes back only by name.
    if not entity_filter:
      outside = await run_off_loop(_outside_entity_ids, graph_id)
      if outside:
        fact_where.append("NOT ent.identifier IN $outside_entities")
        parameters["outside_entities"] = outside

  if form or fiscal_year is not None or fiscal_period:
    match_parts.append("(r:Report)-[:REPORT_HAS_FACT]->(f)")
    carried.append("r")
    if form:
      dimension_where.append("r.form = $form")
      parameters["form"] = form
    if fiscal_year is not None:
      dimension_where.append("r.fiscal_year_focus = $fiscal_year")
      parameters["fiscal_year"] = fiscal_year
    if fiscal_period:
      dimension_where.append("r.fiscal_period_focus = $fiscal_period")
      parameters["fiscal_period"] = fiscal_period

  results: list[dict[str, Any]] = []
  if filed or tags or not (standardized or concepts):
    query = _fact_query(
      match_parts,
      carried,
      fact_where,
      dimension_where,
      defer=entity_filter is not None,
    )
    results = await repository.execute_query(query, parameters) or []
    if len(results) >= ENGINE_ROW_CAP:
      raise FactGridTooBroadError
    _read_values(results)
  if shared:
    for row in results:
      row["source"] = FILED
    # A concept's rows lead, so one also asked for by its element keeps the name.
    results = [
      *concept_facts,
      *filed_values(results, tags, concept_facts, fiscal=fiscal),
      *(row for row in results if row["element_id"] in filed),
      *(row for row in standardized_facts if row["element_id"] in standardized),
    ]

  if not results:
    return [], False
  if labels is None:
    labels = await run_off_loop(_group_labels, graph_id) if ledger else {}
  for row in results:
    label = labels.get(row.pop("entity_identifier", None) or "")
    if label is not None:
      row["entity_name"] = label

  standing = None
  fact_ids = [row["fact_id"] for row in results if row.get("fact_id")]
  if fact_ids and tenant:
    try:
      standing = await run_off_loop(_report_standing, graph_id, fact_ids)
    except DBAPIError as exc:
      # Only a graph with no ledger schema keeps the precision rule; any other
      # failure would return wrong numbers as if nothing happened.
      if getattr(exc.orig, "pgcode", None) != _INVALID_SCHEMA_NAME:
        raise
      logger.warning(f"No ledger schema for {graph_id}; report standing skipped")
  deduped = _deduplicate_fact_rows(results, standing)
  if period_type == "quarterly":
    # A filer's first quarter and the span since it began can both be a
    # quarter long and end the same day. The series takes the shorter for the
    # quarter, and so does this.
    deduped = keep_the_shorter_span(
      deduped,
      line=lambda row: (
        row.get("concept") or row.get("element_id", ""),
        row.get("entity_ticker") or row.get("entity_name", ""),
        row.get("unit") or "",
        row.get("period_end", ""),
      ),
      start=lambda row: row.get("period_start"),
    )
  truncated = len(deduped) > limit
  deduped = deduped[:limit]
  if shared:
    await _add_filed_tags(
      repository, deduped, entity_filter, entity_where, entity_parameters
    )
  for row in deduped:
    for internal in ("reading_rank", "statement", "fact_ids", "fiscal_period"):
      row.pop(internal, None)
    entry = (standing or {}).get(row.pop("fact_id", None))
    if entry is not None and entry.stamped_at:
      row["presentation"] = "as_closed"
      row["stamped_at"] = entry.stamped_at
  return deduped, truncated
