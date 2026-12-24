"""build-fact-grid: MCP argument parsing and response shaping over the same
``query_fact_grid`` the REST operation uses."""

from __future__ import annotations

import time
from typing import Any

from robosystems.config.shared_repositories import is_shared_repository_or_subgraph
from robosystems.logger import logger
from robosystems.middleware.operations import run_off_loop
from robosystems.models.api.views import ViewAxisConfig, ViewConfig
from robosystems.models.api.views.view_config import (
  DEFAULT_FACT_LIMIT,
  MAX_CONCEPT_NAME_LENGTH,
  MAX_CONCEPT_NAMES,
  MAX_FACT_LIMIT,
)
from robosystems.operations.roboledger.views import (
  ConceptNamesTooLargeError,
  FactGridBuilder,
  FactGridTooBroadError,
  UnknownConceptError,
  elements_not_found,
  fiscal_year_note,
  mixed_units_note,
  period_scope_hint,
  query_fact_grid,
  resolve_concepts,
  shared_only_selectors,
  source_note,
  summarize_by_element,
  units_reported_together,
)


class BuildFactGridTool:
  """Build multidimensional fact grid from graph data."""

  def __init__(self, graph_client, *, shared_repo: bool = False):
    self.client = graph_client
    # The text and the filters differ: a shared repository holds thousands of
    # filers' reports; a tenant graph holds its own entities' facts.
    self.shared_repo = shared_repo

  def get_tool_definition(self) -> dict[str, Any]:
    shared = self.shared_repo
    if shared:
      differs = """**HOW IT DIFFERS FROM financial-statement-analysis:**
- financial-statement-analysis returns ALL line items for a standard statement of one filing
- build-fact-grid returns SPECIFIC elements you choose, across any combination of periods and entities"""
      element_hint = "For a statement line, pass canonical_concepts instead; for anything else, take the qname from the company's own financial-statement-analysis or information-block rows."
      canonical = "- canonical_concepts: START HERE for a statement line. Plain names: 'revenue', 'gross_profit', 'operating_income', 'net_income', 'eps_diluted', 'total_assets', 'cash_and_equivalents', 'long_term_debt', 'stockholders_equity', 'operating_cash_flow', 'capital_expenditures'. No qname lookup is needed. Each is answered from the standardized row, whatever tag the company used, or from the company's own tag where it has no standardized value. Another name for a concept ('sales', 'capex', 'COGS') is matched to it, and `concept_matches` in the result says what each such name was read as: check it. A name that matches no concept closely is refused with the closest concepts and the full list.\n"
      filters = """- entity/entities: Filter by ticker, CIK, or name. Use 'entities' array for multi-company.
- period_type: 'annual', 'quarterly', or 'instant'. Important for duration elements (revenue, net income).
- form: SEC filing type ('10-K', '10-Q')
- fiscal_year/fiscal_period: Filter by report fiscal context
- Standardized rows: 'rs-gaap:' elements (e.g., 'rs-gaap:Revenues', 'rs-gaap:OperatingIncomeLoss') are one row per concept across US GAAP filers, whatever tag each used. Not every filer has them. Without form, their fiscal_year is the calendar year the fiscal year ENDS in, and fiscal_period also takes 'Q4'; a filer whose year ends in January or February may call that year one lower, so read period_end
- Metrics: 'rs-metric:' and 'rs-filer-metric:' elements (e.g., 'rs-metric:ReturnOnEquity', 'rs-metric:CurrentRatio', 'rs-filer-metric:GrossProfitMargin', 'rs-filer-metric:InventoryTurnover') are computed from the standardized rows of corporate filers, for a fiscal year ('FY'), for trailing twelve months ('Q1TTM' to 'Q3TTM', or 'TTM' for all), and at each balance date for a ratio of balances. A metric a filer lacks an input for has no value: nothing is estimated"""
      stamped = ""
      notes = """entity or entities is REQUIRED: this graph hosts thousands of filers, so an unscoped query returns an arbitrary slice of arbitrary companies.
For income statement items (revenue, net income), always specify period_type='annual' or 'quarterly' to avoid mixing duration types. Companies may tag the same concept differently: for a cross-company comparison use canonical_concepts, and for a company it returns nothing for, read the line in its financial-statement-analysis and pass that qname as an element.
On each fact, `source` is 'standardized' or 'filed' (the company's own figure, which can cover more or less than the standardized row), `filed_as` lists the company's own tags behind a standardized value, and `rows_added` the rows summed into it. The 'other_...' concepts hold every line of their section that has no row of its own, often more than the line the company calls other."""
    else:
      differs = """**HOW IT DIFFERS FROM financial-statement-analysis / live-financial-statement:**
- financial-statement-analysis returns ALL line items of one report from the graph-backed XBRL hypercube
- live-financial-statement returns ALL line items for a standard statement from the live ledger
- build-fact-grid returns SPECIFIC elements you choose, across any combination of periods and entities"""
      element_hint = "Use search-library-elements to find a concept's qname."
      canonical = ""
      filters = """- entity/entities: Filter by entity id, ticker, or name. Optional: without it a ledger returns its own entities' facts.
- period_type: 'annual', 'quarterly', or 'instant'. Important for duration elements (revenue, net income)."""
      stamped = "\n- A value a period's close stamped carries `presentation: 'as_closed'` and `stamped_at`: the month as it closed, which a live read of the books (live-financial-statement) can differ from once a mapping was reclassified after the close"
      notes = """Without entity or entities a ledger returns its own entities' facts, the group parent and its subsidiaries, each row naming its entity. A company whose report the graph received (an issuer, or the sender of a shared report) is returned only when named in entity or entities.
Select by `elements` with `periods` or `period_type`. For income statement items (revenue, net income), always specify period_type='annual' or 'quarterly' to avoid mixing duration types."""

    properties: dict[str, Any] = {
      "elements": {
        "type": "array",
        "items": {"type": "string"},
        "description": "Element qnames to include in the grid (e.g., 'us-gaap:Assets', 'us-gaap:Revenues')."
        + (" Can be combined with canonical_concepts." if shared else ""),
      },
    }
    if shared:
      properties["canonical_concepts"] = {
        "type": "array",
        "maxItems": MAX_CONCEPT_NAMES,
        "items": {"type": "string", "maxLength": MAX_CONCEPT_NAME_LENGTH},
        "description": "Plain concept names (e.g., 'revenue', 'net_income', 'total_assets'), answered from the standardized rows and, where a company has none, from its own tags. A name that is not a concept's own is matched to the closest concept, or refused when none is close. Can be combined with elements.",
      }
    properties["periods"] = {
      "type": "array",
      "items": {"type": "string"},
      "description": "Period end dates (YYYY-MM-DD format) or quarters (YYYY-QN)",
    }
    properties["entity"] = {
      "type": "string",
      "description": (
        "Filter by entity ticker (e.g., 'NVDA'), CIK, or name. Matches against Entity ticker, cik, and name properties."
        if shared
        else "Filter by entity id, ticker, or name."
      ),
    }
    properties["entities"] = {
      "type": "array",
      "items": {"type": "string"},
      "description": "Filter by multiple entities (e.g., ['NVDA', 'AAPL']). Use instead of 'entity' for multi-company comparisons.",
    }
    if shared:
      properties["form"] = {
        "type": "string",
        "description": "Filter by SEC filing form type (e.g., '10-K', '10-Q')",
      }
      properties["fiscal_year"] = {
        "type": "integer",
        "description": "Filter by fiscal year (e.g., 2024). Uses Report.fiscal_year_focus; for rs-gaap elements without form, the calendar year the fiscal year ends in.",
      }
      properties["fiscal_period"] = {
        "type": "string",
        "description": "Filter by fiscal period (e.g., 'FY', 'Q1', 'Q2', 'Q3'). Uses Report.fiscal_period_focus; for rs-gaap elements without form, the fact's own period, 'Q4' included, and 'Q1TTM' to 'Q4TTM' for the trailing twelve months to that quarter's end, or 'TTM' for every quarter's end (income statement and cash flow lines; 'Q4TTM' is the fiscal year).",
      }
    properties.update(
      {
        "period_type": {
          "type": "string",
          "description": "Filter by period type: 'annual' (duration facts only), 'quarterly' (duration facts only: a fiscal quarter, 80 to 119 days, so a quarter of sixteen or seventeen weeks is one; another span of that length, such as the period since a company began, comes back with its dates unless a quarter ends the same day), 'instant' (point-in-time facts). Default depends on statement type.",
          "enum": ["annual", "quarterly", "instant"],
        },
        "rows": {
          "type": "array",
          "description": "Optional aspect scoping, e.g. [{'type': 'period', 'selected_members': ['2024-12-31']}]",
          "default": [],
        },
        "columns": {
          "type": "array",
          "description": "Optional aspect scoping; same shape as 'rows'. Rows/columns are naming conventions only — both filter.",
          "default": [],
        },
        "include_summary": {
          "type": "boolean",
          "description": "Include per-element statistics: count, min, max for every element; total and average for duration elements only (instants omit them — a balance summed across periods is not a balance). Where windows share an end date, only the narrowest counts. An element reported in more than one unit has no summary.",
          "default": False,
        },
        "limit": {
          "type": "integer",
          "description": f"Maximum facts to return (default {DEFAULT_FACT_LIMIT}, max {MAX_FACT_LIMIT}). Applied after dedup and sort, so truncation keeps the most recent periods.",
          "default": DEFAULT_FACT_LIMIT,
        },
      }
    )

    return {
      "name": "build-fact-grid",
      "description": f"""Construct multidimensional fact grid from graph data. Retrieves facts based on elements, periods, and optional dimensions. Returns structured data with element names, values, and periods. Use include_summary=true to add per-element statistics: count, min, max for every element, plus total and average for duration elements only — a balance summed or averaged across periods is not a balance, so instants (e.g. total_assets) omit both. Where facts share an end date (a quarter and the year to date ending the same day), the summary counts only the narrowest window, so a quarter is never added into its own year-to-date figure; the facts themselves keep every window.

**WHEN TO USE:**
- When the user asks to compare specific financial metrics across periods or companies
- To build custom cross-company comparisons (e.g., "compare NVDA and AAPL total assets")
- When you need precise control over which elements, periods, and entities to include
- For ad-hoc financial analysis that doesn't fit a standard statement format

{differs}

**PARAMETERS:**
- elements: XBRL qnames (e.g., 'us-gaap:Assets'). {element_hint}
{canonical}- periods: End dates in YYYY-MM-DD format
{filters}

**RETURNS:**
- Deduplicated facts with element qnames, names, values, periods, units, and entity ticker/name — one record per fact, not a pivot table
- Only consolidated totals (dimensional breakdowns excluded)
- `truncated: true` when more facts matched than `limit` allowed; the ones returned are the most recent by period
- `elements_not_found` names requested elements and concepts that no returned fact is on
- A figure reported in two units (its own currency and a US-dollar translation) comes back once per unit, and `units_note` says so — never put two units in one series{stamped}

**NOTES:**
{notes}
""",
      "inputSchema": {
        "type": "object",
        "properties": properties,
        "required": [],
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> dict[str, Any]:
    """Parse args, delegate to ops layer, format the MCP response."""
    elements = arguments.get("elements", [])
    canonical_concepts = arguments.get("canonical_concepts", [])
    periods = arguments.get("periods", [])
    entity = arguments.get("entity")
    entities = arguments.get("entities")
    form = arguments.get("form")
    fiscal_year = arguments.get("fiscal_year")
    fiscal_period = arguments.get("fiscal_period")
    period_type = arguments.get("period_type")
    rows = arguments.get("rows", [])
    columns = arguments.get("columns", [])
    include_summary = arguments.get("include_summary", False)
    limit = arguments.get("limit", DEFAULT_FACT_LIMIT)

    if not elements and not canonical_concepts:
      return {
        "error": "missing_elements",
        "message": "Provide elements (qnames) and/or canonical_concepts",
      }

    if refusal := shared_only_selectors(
      self.client.graph_id,
      canonical_concepts=canonical_concepts,
      form=form,
      fiscal_year=fiscal_year,
      fiscal_period=fiscal_period,
    ):
      return {"error": "shared_repository_selector", "message": refusal}

    if not periods and not period_type and fiscal_year is None:
      return {
        "error": "missing_period_filter",
        "message": period_scope_hint(self.client.graph_id),
      }

    # As on REST: an entity-less query on a shared repo returns an arbitrary
    # slice of thousands of filers. A tenant graph answers for its own entities.
    if (
      is_shared_repository_or_subgraph(self.client.graph_id)
      and not entity
      and not entities
    ):
      return {
        "error": "missing_entity_filter",
        "message": (
          "entity or entities is required on shared-repository graphs "
          "(e.g. SEC). Pass a ticker, CIK, or company name."
        ),
      }

    if not isinstance(limit, int) or limit < 1 or limit > MAX_FACT_LIMIT:
      return {
        "error": "invalid_limit",
        "message": f"limit must be an integer between 1 and {MAX_FACT_LIMIT}",
      }

    if rows and not isinstance(rows, list):
      return {"error": "invalid_rows", "message": "Rows must be a list"}
    if columns and not isinstance(columns, list):
      return {"error": "invalid_columns", "message": "Columns must be a list"}

    for i, row in enumerate(rows):
      if not isinstance(row, dict):
        return {
          "error": "invalid_row_config",
          "message": f"Row {i} must be a dictionary with axis configuration",
        }
    for i, col in enumerate(columns):
      if not isinstance(col, dict):
        return {
          "error": "invalid_column_config",
          "message": f"Column {i} must be a dictionary with axis configuration",
        }

    start_time = time.time()

    concept_matches: list[dict[str, Any]] = []
    try:
      if canonical_concepts:
        names = await run_off_loop(resolve_concepts, canonical_concepts)
        canonical_concepts, concept_matches = names.concepts, names.matches
      fact_data, truncated = await query_fact_grid(
        graph_id=self.client.graph_id,
        elements=elements or None,
        canonical_concepts=canonical_concepts or None,
        periods=periods or None,
        entity=entity,
        entities=entities or None,
        form=form,
        fiscal_year=fiscal_year,
        fiscal_period=fiscal_period,
        period_type=period_type,
        limit=limit,
      )
    except FactGridTooBroadError as exc:
      return {"error": "query_too_broad", "message": str(exc)}
    except UnknownConceptError as exc:
      return {"error": "unknown_concept", "message": str(exc)}
    except ConceptNamesTooLargeError as exc:
      return {"error": "invalid_concepts", "message": str(exc)}

    row_configs = [ViewAxisConfig(**r) for r in rows] if rows else []
    column_configs = [ViewAxisConfig(**c) for c in columns] if columns else []
    view_config = ViewConfig(rows=row_configs, columns=column_configs)

    builder = FactGridBuilder()
    fact_grid = builder.build(
      fact_data=fact_data, view_config=view_config, source="mcp_tool"
    )

    # start_time predates the query, which dominates the elapsed time.
    elapsed_ms = (time.time() - start_time) * 1000

    logger.info(
      f"Built fact grid with {fact_grid.metadata.fact_count} facts "
      f"across {fact_grid.metadata.dimension_count} dimensions "
      f"in {elapsed_ms:.0f}ms"
    )

    response: dict[str, Any] = {
      "success": True,
      "fact_count": fact_grid.metadata.fact_count,
      "dimension_count": fact_grid.metadata.dimension_count,
      "dimensions": [
        {
          "name": d.name,
          "type": d.type,
          "members": d.members[:10] if len(d.members) > 10 else d.members,
          "total_members": len(d.members),
        }
        for d in fact_grid.dimensions
      ],
      "data": fact_grid.facts,
      "truncated": truncated,
      "construction_time_ms": elapsed_ms,
      "message": (
        f"Built fact grid with {fact_grid.metadata.fact_count} facts"
        + (
          f" (truncated at limit={limit}; narrow the filters or raise limit)"
          if truncated
          else ""
        )
      ),
    }

    if not_found := elements_not_found(
      [*elements, *canonical_concepts], fact_data, truncated=truncated
    ):
      response["elements_not_found"] = not_found

    if concept_matches:
      response["concept_matches"] = concept_matches

    if year_note := fiscal_year_note(
      self.client.graph_id,
      elements,
      concepts=canonical_concepts,
      form=form,
      fiscal_year=fiscal_year,
    ):
      response["fiscal_year_note"] = year_note

    if mixed_sources := source_note(fact_grid.facts):
      response["source_note"] = mixed_sources

    if mixed_units := units_reported_together(
      fact_grid.facts,
      line=lambda fact: (
        fact.get("element_id"),
        fact.get("period_start"),
        fact.get("period_end"),
        fact.get("entity_ticker") or fact.get("entity_name"),
      ),
    ):
      response["units_note"] = mixed_units_note(mixed_units)

    if include_summary and fact_grid.facts:
      response["summary"] = summarize_by_element(fact_grid.facts)

    return response
