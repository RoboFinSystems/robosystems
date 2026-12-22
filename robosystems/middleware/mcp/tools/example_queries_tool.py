"""get-example-queries: Cypher examples built from the graph's actual schema."""

from typing import Any

from robosystems.logger import logger

from .base_tool import BaseTool
from .constants import (
  INVESTOR_AMOUNT_GUIDANCE,
  LEDGER_AMOUNT_GUIDANCE,
  LEDGER_ANCHOR_GUIDANCE,
  LEDGER_STATUS_GUIDANCE,
  PERIOD_TYPE_GUIDANCE,
  QUERY_PATTERN_GUIDANCE,
)


class ExampleQueriesTool(BaseTool):
  def _is_shared_financial_repo(self) -> bool:
    try:
      from robosystems.config.shared_repositories import (
        get_manifest,
        is_shared_repository_or_subgraph,
        resolve_shared_repository_parent,
      )

      if is_shared_repository_or_subgraph(self.client.graph_id):
        parent_id = resolve_shared_repository_parent(self.client.graph_id)
        manifest = get_manifest(parent_id)
        return manifest is not None and "roboledger" in (
          manifest.schema_extensions or ()
        )
    except Exception as e:
      logger.debug(f"Shared repo check failed for {self.client.graph_id}: {e}")
    return False

  def get_tool_definition(self) -> dict[str, Any]:
    return {
      "name": "get-example-queries",
      "description": """Get example Cypher queries for this graph database.

**WHEN TO USE:**
- When starting to explore a new graph
- When you need query patterns for specific node types
- When learning the relationship structure
- After getting errors to see correct syntax

**RETURNS:**
List of example queries with explanations, tailored to the actual schema present in this graph.

**NOTES:**
- The examples are real working queries for this specific graph, so they
  carry its actual property names and relationships
- Copy and modify them rather than writing a traversal from scratch

"""
      + QUERY_PATTERN_GUIDANCE
      + "\n\n"
      + PERIOD_TYPE_GUIDANCE,
      "inputSchema": {
        "type": "object",
        "properties": {
          "category": {
            "type": "string",
            "description": "Optional category filter (e.g., 'entity', 'financial', 'relationships', 'aggregations')",
          }
        },
        "additionalProperties": False,
      },
    }

  async def execute(self, arguments: dict[str, Any]) -> list[dict[str, Any]]:
    self._log_tool_execution("get-example-queries", arguments)
    category = arguments.get("category")
    return await self._get_example_queries(category)

  async def _get_example_queries(
    self, category: str | None = None
  ) -> list[dict[str, Any]]:
    examples = []
    try:
      schema = await self.client.get_schema()

      node_types = [item["label"] for item in schema if item["type"] == "node"]
      rel_types = [item["label"] for item in schema if item["type"] == "relationship"]

      if not category or category == "exploration":
        # From labels actually present; the graph may not be XBRL-shaped.
        count_labels = node_types[:4] or ["Node"]
        count_query = " UNION ALL ".join(
          f"MATCH (n:{lbl}) RETURN '{lbl}' AS node_type, count(n) AS count"
          for lbl in count_labels
        )
        examples.append(
          {
            "category": "exploration",
            "description": "Count nodes by type",
            "query": count_query,
            "explanation": "Distribution across this graph's main node types (derived from the live schema, not assumed).",
          }
        )
        examples.append(
          {
            "category": "exploration",
            "description": "Get sample nodes to understand structure",
            "query": f"MATCH (n:{node_types[0] if node_types else 'Node'}) RETURN n LIMIT 5",
            "explanation": "Returns full node objects to see all properties",
          }
        )
        examples.append(
          {
            "category": "exploration",
            "description": "Discover properties of a node type",
            "query": f"MATCH (n:{node_types[0] if node_types else 'Node'}) RETURN keys(n) as properties LIMIT 1",
            "explanation": "Use keys() to find what properties are available",
          }
        )

      # Financial reporting queries (shared repositories with roboledger schema)
      is_shared_financial = self._is_shared_financial_repo()
      if is_shared_financial and (not category or category == "financial"):
        examples.extend(
          [
            {
              "category": "financial",
              "description": "Get company information",
              "query": "MATCH (e:Entity) RETURN e.name, e.cik, e.ticker, e.industry, e.sic_description LIMIT 25",
              "explanation": "Entity nodes contain company master data. Filter by ticker (e.ticker = 'NVDA') or CIK for one company — this repo holds thousands of entities, so always LIMIT or filter. e.industry is the filer's primary industry as a path (technology/semiconductors/...); e.sic_description is the SEC's own, coarser label.",
            },
            {
              "category": "financial",
              "description": "Companies in an industry (peers)",
              "query": """MATCH (e:Entity)-[r:ENTITY_HAS_INDUSTRY]->(i:Industry)
WHERE i.identifier STARTS WITH 'health-care/biotechnology' AND r.is_primary
RETURN DISTINCT e.ticker, e.name, i.label AS industry, r.confidence
ORDER BY e.ticker LIMIT 50""",
              "explanation": "Industry nodes form a tree: sector > subsector > industry > sub-industry, and a node's identifier is its path, so STARTS WITH takes a whole branch. Find a branch with MATCH (i:Industry) WHERE i.level = 'subsector' RETURN i.identifier, i.label. One company's peers: match its primary Industry, then the other entities on the same node or its parent. r.is_primary keeps each filer once; drop it to include companies with a second industry there. r.method and r.confidence say how firmly a filer was placed.",
            },
            {
              "category": "financial",
              "description": "⭐ CONSOLIDATED Revenue for one company",
              "query": """MATCH (f:Fact {has_dimensions: false})-[:FACT_HAS_ELEMENT]->(e:Element), (f)-[:FACT_HAS_ENTITY]->(ent:Entity {ticker: 'NVDA'}), (f)-[:FACT_HAS_PERIOD]->(p:Period {duration_type: 'annual'})
WHERE e.qname IN ['us-gaap:Revenues', 'us-gaap:RevenueFromContractWithCustomerExcludingAssessedTax'] AND f.numeric_value IS NOT NULL
RETURN ent.ticker, e.qname, p.end_date, f.value AS revenue
ORDER BY p.end_date DESC LIMIT 10""",
              "explanation": "⚠️ has_dimensions=false drops segment breakdowns (consolidated totals only). Filers tag the same concept differently (us-gaap:Revenues vs us-gaap:RevenueFromContractWithCustomerExcludingAssessedTax), so name the qnames: financial-statement-analysis returns the company's own statement lines with their qnames, and filter e.qname IN [...]. To compare companies on one line, build-fact-grid with canonical_concepts needs no qname.",
            },
            {
              "category": "financial",
              "description": "From a standardized row to the tags the company filed",
              "query": """MATCH (ent:Entity {ticker: 'NVDA'})<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})-[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_PERIOD]->(p:Period), (fs:FactSet)-[:FACT_SET_CONTAINS_FACT]->(f),
      (f)-[:FACT_DERIVED_FROM_FACT]->(source:Fact)-[:FACT_HAS_ELEMENT]->(tag:Element)
WITH e, f, p, fs, tag
WHERE e.qname = 'rs-gaap:Revenues' AND fs.factset_type = 'standardized' AND p.duration_type = 'annual' AND NOT tag.qname STARTS WITH 'rs-gaap:'
RETURN DISTINCT p.end_date AS period_end, f.value AS standardized, f.basis AS basis, tag.qname AS filed_as
ORDER BY period_end DESC LIMIT 10""",
              "explanation": "rs-gaap elements are the standardized rows: one row per concept, whatever tag each company used. FACT_DERIVED_FROM_FACT leads to the facts a value was read from. A total can be derived from other rs-gaap rows, so drop the last filter to see those. build-fact-grid returns the same as filed_as, without Cypher.",
            },
            {
              "category": "financial",
              "description": "Find what a company calls something (footnote items)",
              "query": """MATCH (ent:Entity {ticker: 'AAPL'})<-[:FACT_HAS_ENTITY]-(f:Fact)-[:FACT_HAS_ELEMENT]->(e:Element)-[:ELEMENT_HAS_LABEL]->(l:Label)
WHERE lower(l.value) CONTAINS 'commercial paper'
RETURN DISTINCT e.qname AS qname, l.value AS label LIMIT 25""",
              "explanation": "Labels are capitalised as filed and CONTAINS is case-sensitive, so lower() both sides. An element is shared by every company that uses it, so a label can be another company's wording. For a disclosure, disclosures then information-block reads the section itself.",
            },
            {
              "category": "financial",
              "description": "Full income statement by ticker (fast Structure traversal)",
              "query": """MATCH (ent:Entity {ticker: 'NVDA'})<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})-[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_PERIOD]->(p:Period {duration_type: 'annual'}),
      (fs:FactSet)-[:FACT_SET_CONTAINS_FACT]->(f),
      (s:Structure {canonical_type: 'income_statement'})-[:STRUCTURE_HAS_FACT_SET]->(fs)
WHERE f.numeric_value IS NOT NULL
RETURN DISTINCT e.qname, f.value AS value, p.end_date
ORDER BY p.end_date DESC LIMIT 40""",
              "explanation": "Pull a whole statement via Structure.canonical_type (income_statement | balance_sheet | cash_flow_statement | equity_statement). ⚠️ ANCHOR ON THE ENTITY (or a Report) FIRST and reach Structure LAST — ~53k filings share canonical_type='income_statement', so leading the MATCH with the Structure node scans them all and times out. For balance sheets, filter Period {period_type: 'instant'} instead of duration_type.",
            },
            {
              "category": "financial",
              "description": "Revenue BY Segment (dimensional breakdown)",
              "query": """MATCH (f:Fact {has_dimensions: true})-[:FACT_HAS_ELEMENT]->(e:Element), (f)-[:FACT_HAS_DIMENSION]->(d:Dimension)
WHERE e.qname = 'us-gaap:Revenues'
  AND f.numeric_value IS NOT NULL
RETURN d.axis_uri, d.member_uri, f.value
LIMIT 10""",
              "explanation": "Use has_dimensions=true when you WANT segment/geography breakdowns",
            },
            {
              "category": "financial",
              "description": "Get facts for a specific period (annual only)",
              "query": """MATCH (f:Fact {has_dimensions: false})-[:FACT_HAS_PERIOD]->(p:Period)
WHERE p.end_date >= '2024-01-01'
  AND p.duration_type = 'annual'
RETURN f.identifier, f.value, p.end_date, p.duration_type
LIMIT 10""",
              "explanation": "Period.period_type: instant/duration/forever. Period.duration_type: quarterly/semi_annual/nine_months/annual/other",
            },
            {
              "category": "financial",
              "description": "Find reports by form type",
              "query": """MATCH (r:Report)
WHERE r.form = '10-K' OR r.form = '10-Q'
RETURN r.form, r.filing_date, r.identifier
LIMIT 10""",
              "explanation": "Report nodes contain SEC filing metadata",
            },
          ]
        )

      # The graph keeps voided/superseded rows, so every ledger example must
      # show the live filter. Keyed on the spine, not Event: an empty Event
      # table exists on the SEC repo too.
      has_ledger_spine = any(
        n in node_types for n in ("Entry", "Transaction", "LineItem")
      )
      if has_ledger_spine and (not category or category == "ledger"):
        examples.extend(
          [
            {
              "category": "ledger",
              "description": "⚠️ READ FIRST — where a ledger query must start",
              "info": LEDGER_ANCHOR_GUIDANCE,
              "explanation": "Transaction is a partial layer; anchoring a traversal on it silently drops every entry that has no parent transaction, which is every period-close adjusting entry.",
            },
            {
              "category": "ledger",
              "description": "⚠️ READ SECOND — ledger status filtering",
              "info": LEDGER_STATUS_GUIDANCE,
              "explanation": "The graph keeps voided/superseded/draft rows for audit; the examples below show the required live-row filters.",
            },
            {
              "category": "ledger",
              "description": "⚠️ READ THIRD — ledger amounts are dollars",
              "info": LEDGER_AMOUNT_GUIDANCE,
              "explanation": "The close and schedule tools speak integer cents; the graph does not. Dividing a graph amount by 100 reports a figure a hundred times too small with no error.",
            },
            {
              "category": "ledger",
              "description": "⭐ Account balances from LIVE entries only",
              "query": """MATCH (e:Entry)-[:ENTRY_HAS_LINE_ITEM]->(li:LineItem)-[:LINE_ITEM_RELATES_TO_ELEMENT]->(el:Element)
WHERE e.is_live
RETURN el.identifier AS account, el.qname AS qname, el.name AS name, sum(li.debit_amount) AS debits, sum(li.credit_amount) AS credits
ORDER BY debits DESC LIMIT 25""",
              "explanation": "Group by `el.identifier`: each entity keeps its own chart of accounts, so in a group of entities the same qname and name recur once per entity, and only the identifier is one entity's account. Grouping by qname or name adds the entities' accounts together. Return the qname and name beside it to say which account a balance is. CRITICAL: filter `e.is_live` (⇔ status IN ('posted','reversed')). The graph keeps drafts (entries of voided events stay 'draft'); without this filter uncommitted amounts inflate every balance. A reversed original stays live deliberately — its reversing entry offsets it, and summing only one half of that pair leaves the balance off by the entry. You can filter LineItem directly too — `li.is_live` denormalizes the parent entry's liveness.",
            },
            {
              "category": "ledger",
              "description": "Count / sum live events (excludes voided & superseded)",
              "query": """MATCH (ev:Event)
WHERE ev.is_live AND ev.event_class <> 'support'
RETURN ev.event_type, count(ev) AS count, sum(ev.amount) AS total
ORDER BY count DESC LIMIT 25""",
              "explanation": "`ev.is_live` ⇔ status NOT IN ('voided','superseded') — the graph keeps cancelled/replaced events for audit. It keeps open obligations; for a specific realized set, filter `status` explicitly (e.g. status IN ['committed','fulfilled','pending']). `event_class <> 'support'` leaves out evidence events — a `balance_observed` amount is a balance on a day, not a flow, and summing it with activity double-counts the account.",
            },
            {
              "category": "ledger",
              "description": "Transaction amounts via live entries (NOT Transaction.amount)",
              "query": """MATCH (t:Transaction)-[:TRANSACTION_HAS_ENTRY]->(e:Entry)-[:ENTRY_HAS_LINE_ITEM]->(li:LineItem)
WHERE e.is_live
RETURN t.number, t.date, sum(li.debit_amount) AS posted_debits
ORDER BY t.date DESC LIMIT 25""",
              "explanation": "A voided transaction still holds posted-looking rows; measure realized effect through its live Entry/LineItem (`e.is_live`) rather than summing Transaction.amount directly. To filter transactions themselves, use `t.is_live` (⇔ status <> 'void').",
            },
          ]
        )

      # Position exists only on roboinvestor tenant graphs.
      if "Position" in node_types and (not category or category == "investor"):
        examples.append(
          {
            "category": "investor",
            "description": "⚠️ Position amounts are dollars in the graph",
            "info": INVESTOR_AMOUNT_GUIDANCE,
            "explanation": "The RoboInvestor API and GraphQL return cost_basis and current_value in cents under the same names; the graph does not. Dividing a graph amount by 100 reports a figure a hundred times too small with no error.",
          }
        )

      if "Entity" in node_types and (not category or category == "entity"):
        examples.extend(
          [
            {
              "category": "entity",
              "description": "Find entities by name pattern",
              "query": "MATCH (e:Entity) WHERE e.name CONTAINS 'TECH' RETURN e.name, e.identifier LIMIT 25",
              "explanation": "Use CONTAINS for substring matching",
            },
            {
              "category": "entity",
              "description": "Get entity with all its properties",
              "query": "MATCH (e:Entity) WHERE e.identifier = 'some_id' RETURN e",
              "explanation": "Return full node to see all available data",
            },
          ]
        )

      if rel_types and (not category or category == "relationships"):
        examples.append(
          {
            "category": "relationships",
            "description": "Find relationships from a node type",
            "query": f"MATCH (n:{node_types[0] if node_types else 'Node'})-[r]->(m) RETURN label(r) AS rel_type, label(m) AS target_type LIMIT 25",
            "explanation": "Discover what a node type is connected to",
          }
        )

      # Anchored on one labelled set, never a `MATCH (n)` global scan, which
      # times out on a large graph.
      if not category or category == "aggregations":
        agg_label = node_types[0] if node_types else "Node"
        examples.append(
          {
            "category": "aggregations",
            "description": "Aggregate over one labelled set",
            "query": f"MATCH (n:{agg_label}) RETURN count(n) AS count",
            "explanation": "count(), sum(), avg(), min(), max() are supported. Always aggregate over ONE labelled, filtered set and anchor first (by ticker, qname, date, or id) — never sum/scan `MATCH (n)` or an unfiltered label across the whole graph.",
          }
        )

      examples.append(
        {
          "category": "reference",
          "description": "Available node types in this graph",
          "info": f"Node types: {', '.join(node_types)}",
          "explanation": "Use these labels in your MATCH patterns",
        }
      )
      if rel_types:
        examples.append(
          {
            "category": "reference",
            "description": "Available relationship types",
            "info": f"Relationships: {', '.join(rel_types)}",
            "explanation": "Use these in relationship patterns like -[:TYPE]->",
          }
        )

    except Exception as e:
      logger.warning(f"Error generating examples: {e}")
      examples = [
        {
          "category": "basic",
          "description": "Get sample data",
          "query": "MATCH (n) RETURN n LIMIT 10",
          "explanation": "Explore what's in the graph",
        },
      ]

    return examples
