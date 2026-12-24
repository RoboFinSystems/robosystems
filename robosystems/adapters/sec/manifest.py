"""SEC EDGAR shared repository manifest."""

from decimal import Decimal

from robosystems.adapters.base import SharedRepositoryManifest

SEC_MANIFEST = SharedRepositoryManifest(
  id="sec",
  name="SEC EDGAR Filings",
  description="SEC public company filings and XBRL financial data",
  data_source_type="sec_edgar",
  data_source_url="https://www.sec.gov/cgi-bin/browse-edgar",
  sync_frequency="daily",
  schema_extensions=("roboledger",),
  agent_instructions=(
    "Connected to the SEC EDGAR knowledge graph (`sec`) — a curated, READ-ONLY "
    "repository of public-company XBRL financial filings. There is no general "
    "ledger here and no writes; this surface is for financial analysis and "
    "exploration.\n"
    "\n"
    "START HERE\n"
    "- `get-example-queries` — working Cypher patterns tailored to this graph's "
    "schema. Run it before writing your first query.\n"
    "- `get-graph-schema` — node types, relationships, and properties.\n"
    "\n"
    "COMMON TASKS\n"
    "- A company's financial statements → `financial-statement-analysis` (look "
    "up by ticker or CIK, with a reporting period).\n"
    "- One line across companies or periods → `build-fact-grid` with "
    "`canonical_concepts`: revenue, gross_profit, operating_income, net_income, "
    "eps_diluted, total_assets, cash_and_equivalents, long_term_debt, "
    "stockholders_equity, operating_cash_flow, capital_expenditures. No qname "
    "lookup first; an unknown name returns the full list.\n"
    "- What a filing discloses, section by section → `disclosures` (the map: "
    "one row per note or statement, cheap), then `information-block` for one "
    "section read whole — rows, breakdowns by its own axes, calculation "
    "footing, text blocks. The expensive call; one block per call.\n"
    "- The qname a company uses for a line → its row in "
    "`financial-statement-analysis`; for a note, `disclosures` then "
    "`information-block`.\n"
    "- Which filings discuss something, across the corpus → `search-documents`.\n"
    "- One filing read whole — a 10-K, 10-Q, 20-F or 40-F from any processed "
    "year, or an 8-K earnings release with its exhibits → `search-text` for "
    "where it says something (cover page, footnotes, exhibits), then "
    "`read-text` from a hit's offset; `describe-filing` maps its Items. Each "
    "takes a `ticker`, with `form: '8-K'` for the latest release or "
    "`accession` for one filing.\n"
    "- Raw graph traversal → `read-graph-cypher`.\n"
    "\n"
    "NOTES\n"
    # `sec_historical` is retired and not advertised; the replicas serve `sec`
    # only.
    "- Raw Cypher on this graph has four rules that decide whether a number is "
    "right: `Fact {has_dimensions: false}` for consolidated totals, "
    "each filer's own element qnames (from its own statements), a pinned `Period` shape "
    "(`duration_type` for flows, `period_type: 'instant'` for balances), and "
    "`RETURN DISTINCT` anchored on the Entity. `read-graph-cypher`'s "
    "description spells them out.\n"
    "- Every tool that resolves a filing returns `resolved_report.links`: "
    "`viewer` opens the filing in the xbrlkit viewer — give the user that URL "
    "when they want to see the filing — beside `holon`, `tavi`, `as_filed` and "
    "`edgar`.\n"
    "- This is shared public data: period close, chart-of-accounts mapping, and "
    "all write operations are unavailable here.\n"
    "- Public documentation, citable by URL: "
    "https://robosystems.ai/docs/guides/sec-filings — what to ask of the "
    "filings and the rules that decide whether a number is right."
  ),
  cypher_query_guidance=(
    "**SEC DATA RULES — a query that ignores these returns a plausible wrong "
    "number:**\n"
    "- Consolidated vs dimensional: `Fact {has_dimensions: false}` is the "
    "consolidated total; `true` is a segment / geography / member breakdown. "
    "Mixing them double-counts.\n"
    "- Name each filer's elements: filers tag the same concept differently "
    "(us-gaap:Revenues vs "
    "us-gaap:RevenueFromContractWithCustomerExcludingAssessedTax), so take "
    "each company's qname from its `financial-statement-analysis` or "
    "`information-block` rows, and filter `e.qname IN [...]`. "
    "Or read the standardized row, one element per concept across US GAAP "
    "filers: `e.qname = 'rs-gaap:Revenues'` with `f.fiscal_period = 'FY'` (or "
    "'Q1' to 'Q4'), one value per statement for a company, fiscal year and "
    "period. A row on both the income statement and the cash flow statement "
    "(depreciation and amortization, share-based compensation, deferred tax) "
    "has one in each, and they can differ: pick the statement through the "
    "fact set, `(fs:FactSet)-[:FACT_SET_CONTAINS_FACT]->(f)` with "
    "`fs.factset_type = 'standardized'` and `fs.provenance CONTAINS "
    "'\"statement\":\"cashflow\"'` (or 'income'; most filers carry these "
    "rows on the cash flow statement alone). `build-fact-grid` returns the "
    "income statement's where the filer has one there, else the cash flow "
    "statement's. Not every filer has a standardized row, "
    "and a quarter outside the filer's fiscal years (a first period that "
    "began partway through a year, the months after a year end moved) has a "
    "value and no label. The label is on the standardized series only: a "
    "statement with an accepted correction also has a corrected series, "
    "reached through `FactSet {factset_type: 'corrected'}`, whose facts "
    "carry no label; read it on the labelled fact's period.\n"
    "- Period shape: income-statement and cash-flow facts are durations — pin "
    "`Period {duration_type: 'annual'}` (or 'quarterly'); balance-sheet facts "
    "are `Period {period_type: 'instant'}`. Quarterly, year-to-date and annual "
    "figures share end dates, so an unpinned period mixes them. 'quarterly' is "
    "80 to 100 days: a company whose year is three quarters of twelve weeks "
    "and one of sixteen or seventeen has that quarter under 'other', so read "
    "its quarters with `p.days_in_period >= 80 AND p.days_in_period <= 119`, "
    "or the standardized row by `f.fiscal_period`.\n"
    "- Anchor on the Entity (`{ticker: ...}` or CIK) or a Report first and reach "
    "`Structure`, `Element` or `Period` last — ~53k filings share a "
    "`Structure.canonical_type`, and leading with it scans them all. Always "
    "`LIMIT`.\n"
    "- `RETURN DISTINCT`: a fact is restated in later filings and sits in more "
    "than one FactSet, so an un-deduplicated result repeats rows.\n"
    "- Return a fact's number as `f.value` (its exact text), not "
    "`f.numeric_value`, which can read 0.0 on a filtered scan; filter on "
    "`f.numeric_value IS NOT NULL` as before.\n"
    "- Text is not a Cypher question here: string matching (`CONTAINS`, "
    "`STARTS WITH`, `ENDS WITH`, `=~`) on `Fact.value` or `Fact.uri` is "
    "refused. `search-text` searches inside one filing; `disclosures` then "
    "`information-block` reads one section whole.\n"
    "- `get-example-queries` carries these as working patterns; run it first."
  ),
  cypher_query_corpus_guidance=(
    "- To find which filings say something, across the corpus, use "
    "`search-documents`, not Cypher."
  ),
  guarded_string_properties=("Fact.value", "Fact.uri"),
  guarded_string_guidance=(
    "For text inside one filing use `search-text`; to read one disclosure "
    "whole use `disclosures`, then `information-block`."
  ),
  guarded_string_corpus_guidance=(
    "To find which filings say something use `search-documents`."
  ),
  trial_days=14,
  rate_limits={
    "trial": {
      # Raw queries are refused on a trial before these are read; the row
      # covers the other operations the category counts.
      "queries_per_minute": 5,
      "queries_per_hour": 50,
      "queries_per_day": 300,
      "mcp_queries_per_minute": 5,
      "mcp_queries_per_hour": 50,
      "mcp_queries_per_day": 300,
      "searches_per_minute": 5,
      "searches_per_hour": 25,
      "searches_per_day": 150,
      "agent_calls_per_minute": 0,
      "agent_calls_per_hour": 0,
      "agent_calls_per_day": 0,
      "downloads_per_month": 1,
    },
    "starter": {
      "queries_per_minute": 10,
      "queries_per_hour": 200,
      "queries_per_day": 2000,
      "mcp_queries_per_minute": 5,
      "mcp_queries_per_hour": 100,
      "mcp_queries_per_day": 1000,
      "searches_per_minute": 5,
      "searches_per_hour": 50,
      "searches_per_day": 500,
      "agent_calls_per_minute": 2,
      "agent_calls_per_hour": 20,
      "agent_calls_per_day": 200,
      "downloads_per_month": 1,
    },
    "advanced": {
      "queries_per_minute": 50,
      "queries_per_hour": 1000,
      "queries_per_day": 10000,
      "mcp_queries_per_minute": 25,
      "mcp_queries_per_hour": 500,
      "mcp_queries_per_day": 5000,
      "searches_per_minute": 25,
      "searches_per_hour": 250,
      "searches_per_day": 2500,
      "agent_calls_per_minute": 10,
      "agent_calls_per_hour": 100,
      "agent_calls_per_day": 1000,
      "downloads_per_month": 4,
    },
  },
  plans={
    "starter": {
      "name": "Starter",
      "price_cents": 2900,
      "price_monthly": 29.0,
      "price_display": "$29/month",
      "monthly_credits": 5000,  # ~130 agent calls/month
      "access_level": "READ",
      "description": "Full SEC data access for individuals",
      "features": [
        "MCP access from Claude, Cursor, or any MCP client",
        "API access",
        "Standard rate limits",
        "1 backup download per month",
      ],
    },
    "advanced": {
      "name": "Advanced",
      "price_cents": 9900,
      "price_monthly": 99.0,
      "price_display": "$99/month",
      "monthly_credits": 17000,  # ~450 agent calls/month
      "access_level": "READ",
      "description": "Higher throughput for production workloads",
      "features": [
        "Everything in Starter",
        "5x higher rate limits",
        "Production-ready throughput",
        "4 backup downloads per month",
      ],
    },
  },
  allowed_endpoints=(
    "query",
    "mcp",
    "agent",
    "search",
    "schema",
    "status",
    "info",
    "describe",
    "download",
  ),
  blocked_endpoints=(
    "backup",
    "restore",
    "admin",
    "delete",
    "import",
    "write",
    "update",
    "create",
  ),
  credit_costs={
    "query": Decimal("0.0"),  # Included (rate-limited only)
    "mcp": Decimal("0.0"),  # Included (rate-limited only)
    "entity_lookup": Decimal("0.0"),  # Included (rate-limited only)
    "filing_fetch": Decimal("0.0"),  # Included (rate-limited only)
    "analytics": Decimal("0.0"),  # Included (rate-limited only)
    "ai_tokens": None,  # Dynamic — calculated from actual token usage
  },
)
