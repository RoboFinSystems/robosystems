# SEC Data Model & Query Rules

This page is for integrators querying the hosted `sec` graph — the shared repository of public-company XBRL filings — with Cypher. It describes the node and relationship model, the four rules that decide whether a number read from it is right, and a set of worked queries that follow them.

**Quick Start:** Before writing Cypher, try the ready-made views: `financial-statement-analysis` returns a company's statement by ticker, and `build-fact-grid` pivots facts across companies and periods. Both already apply the rules on this page. When you do write Cypher, filter `Fact {has_dimensions: false}`, name each filer's element qnames, pin the `Period` shape, `RETURN DISTINCT` from an `Entity` anchor, and return the number as `f.value`.

> **Running your own stack?** Every example here works against a local deployment: use `http://localhost:8000` and the key from `just demo-user`. See [Local Development](Local-Development.md).

## Table of Contents

- [Before You Write Cypher](#before-you-write-cypher)
- [The Data Model](#the-data-model)
- [The Four Rules](#the-four-rules)
- [Worked Queries](#worked-queries)
- [Other Limits](#other-limits)
- [Self-hosted deployments](#self-hosted-deployments)

## Before You Write Cypher

Access to `sec` is a subscription (see [Shared Repositories](Shared-Repositories.md)). Every example authenticates with an API key in `X-API-Key`:

```bash
export ROBOSYSTEMS_API_KEY=rfs...   # Settings → API keys at robosystems.ai
```

### Ready-Made Views

Seven operations answer the common questions without Cypher. Each is an MCP tool of the same name on the `sec` connector, and a REST operation at `POST https://api.robosystems.ai/extensions/roboledger/sec/operations/{name}` that returns an `OperationEnvelope`:

| Operation | Answers | Reads |
| --- | --- | --- |
| **`financial-statement-analysis`** | One company's income statement, balance sheet, cash flow or equity statement, resolved to its latest filing by `ticker` | The graph |
| **`build-fact-grid`** | Chosen concepts across companies, periods and dimensions, deduplicated | The graph |
| **`disclosures`** | The map of a filing's sections: one row per note or statement | The filing held whole |
| **`information-block`** | One section read whole: its rows, breakdowns by its own axes, calculation footing, and text | The filing held whole |
| **`describe-filing`** | How one filing is laid out: periods, statements by role and notes by name, and its Items with their character offsets | The filing's text |
| **`search-text`** | Every place one filing's whole text says something, in document order, with the section each match falls in | The filing's text |
| **`read-text`** | One window of a filing's whole text from an offset, with `next_offset` while more follows | The filing's text |

```bash
# A company's latest annual income statement
curl -X POST "https://api.robosystems.ai/extensions/roboledger/sec/operations/financial-statement-analysis" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"statement_type": "income_statement", "ticker": "NVDA", "period_type": "annual"}'

# Revenue for two companies' 10-K filings, under either revenue tag
curl -X POST "https://api.robosystems.ai/extensions/roboledger/sec/operations/build-fact-grid" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"elements": ["us-gaap:Revenues", "us-gaap:RevenueFromContractWithCustomerExcludingAssessedTax"], "entities": ["NVDA", "AMD"], "form": "10-K", "period_type": "annual"}'

# Where the latest 10-K mentions export controls, cover page and exhibits included
curl -X POST "https://api.robosystems.ai/extensions/roboledger/sec/operations/search-text" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"ticker": "NVDA", "query": "export control*"}'
```

`statement_type` takes `income_statement`, `balance_sheet`, `cash_flow_statement` or `equity_statement`.

The three text views read the filing's own document from its public folder, not the graph: an annual report (10-K, 20-F or 40-F) back to 2015, a 10-Q since January 2024, or, with `form: "8-K"`, the latest earnings release and its exhibits. A `ticker` picks the latest annual report unless `fiscal_year`, `period_type` or `accession` say otherwise. The `search-text` query is words matched in order (`|` between alternative phrases, a trailing `*` for a stem), not a regular expression. The full request and response schemas are in the [extensions reference](https://robosystems.ai/docs/extensions) (operations `financialStatementAnalysis`, `buildFactGrid`, `disclosures`, `informationBlock`, `describeFiling`, `searchText`, `readText`).

### Where a Filing Is Served

Every view that resolves a filing on `sec` — `financial-statement-analysis`, `disclosures`, `information-block` and the three text views — returns `resolved_report` with the filing it picked (`report_id`, `form`, `filing_date`, `fiscal_year`, `fiscal_period`) and `links`, public CDN URLs that need no key. The text views add `accession`; for an 8-K the block carries `accession`, `form`, `filing_date`, the release's `items` and the filer's `recent_releases` in place of the report and fiscal fields.

| Link | What it opens |
| --- | --- |
| `viewer` | The filing in the xbrlkit viewer, over its published holon — the URL to hand a person who wants to see the filing |
| `holon` / `tavi` | The published report as holon (JSON-LD) and as Tavi |
| `as_filed` | The primary document as filed |
| `exhibits` | An 8-K's exhibits, by exhibit number (`EX-99.1`) |
| `manifest` | Every file in the filing's public folder, with its URL |
| `edgar` | The filing's folder on EDGAR |

A link is present only when the folder holds the file: an 8-K has no holon, so no `viewer`.

### Concept Lookup

You rarely need a filer's element names. `build-fact-grid` takes plain concepts (`revenue`, `operating_income`, `total_assets`) in `canonical_concepts` and lists the filer's own tags behind each value in `filed_as`. When you do need one:

- **A statement line:** each row of `financial-statement-analysis` carries the `qname` the filer used.
- **A note:** `disclosures` finds the section, and `information-block` reads its rows with their elements.
- **A phrase:** search the labels of one filer's elements. Labels are capitalised as filed and `CONTAINS` is case-sensitive, so lower both sides:

```cypher
MATCH (ent:Entity {ticker: $ticker})<-[:FACT_HAS_ENTITY]-(f:Fact)
      -[:FACT_HAS_ELEMENT]->(e:Element)-[:ELEMENT_HAS_LABEL]->(l:Label)
WHERE lower(l.value) CONTAINS 'commercial paper'
RETURN DISTINCT e.qname AS qname, l.value AS label
LIMIT 25
```

An element is shared by every company that uses it, so a label can be another company's wording. Check that the element is the line you mean.

### Raw Cypher

When no view fits, post Cypher to `POST /v1/graphs/sec/query/cypher` (or call the MCP tool `read-graph-cypher`). Always pass values as named `$parameters`:

```bash
curl -X POST "https://api.robosystems.ai/v1/graphs/sec/query/cypher" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"query": "MATCH (ent:Entity {ticker: $ticker}) RETURN ent.name AS name, ent.cik AS cik, ent.fiscal_year_end AS fiscal_year_end", "parameters": {"ticker": "NVDA"}}'
```

Request fields, response modes and limits are covered in [Querying the Analytical Graph](Querying-the-Analytical-Graph.md). The MCP tool `get-example-queries` returns working patterns that follow the rules below.

## The Data Model

The graph holds each filing as XBRL facts linked to the aspects that give them meaning — the reporting entity, the concept, the period, the unit, and any dimensional qualifiers — plus the filing's own presentation and calculation networks. The schema is the same one [xbrlkit](https://xbrlkit.com) uses for a single filing, so Cypher written against a one-filing xbrlkit build runs unchanged on `sec`. `get-graph-schema` (MCP) and `GET /v1/graphs/sec/schema` return it live.

### Node Types

**Reporting nodes** — the data:

| Node | Holds | Key properties |
| --- | --- | --- |
| **`Entity`** | A filer | `ticker`, `cik`, `name`, `industry` (its primary industry's identifier), `sic`, `sic_description`, `fiscal_year_end`, `state_of_incorporation` |
| **`Report`** | One filing | `form` (`10-K`, `10-Q`, `20-F`, `40-F`), `filing_date`, `report_date` (period end), `accession_number`, `fiscal_year_focus`, `fiscal_period_focus` (`FY`, `Q1`–`Q3`), `fiscal_year_end_month` |
| **`Fact`** | One reported value | `numeric_value`, `value`, `fact_type` (`Numeric` / `Nonnumeric`), `value_type` (`inline` / `external`), `content_type`, `decimals`, `has_dimensions`, `dimension_count` |
| **`Element`** | The concept a fact reports | `qname` (e.g. `us-gaap:Revenues`), `name`, `period_type`, `balance`, `is_numeric`, `is_textblock` |
| **`Period`** | When a fact applies | `period_type` (`instant` / `duration` / `forever`), `start_date`, `end_date`, `days_in_period`, `duration_type`, `calendar_year`, `calendar_quarter`, `calendar_period_key` |
| **`Unit`** | Unit of measure | `measure` (e.g. `iso4217:USD`, `shares`) |
| **`Dimension`** | An axis–member qualifier | `axis`, `member`, `axis_uri`, `member_uri`, `dimension_type` |

**Structural nodes** — how a filing arranges its facts:

| Node | Holds | Key properties |
| --- | --- | --- |
| **`Structure`** | One network of a filing (a statement, note, table or detail) | `name`, `definition`, `network_uri`, `canonical_type` |
| **`FactSet`** | The facts one structure produced for its filing | `factset_type`, `provenance` |
| **`Association`** | A parent–child arc within a structure | `association_type`, `weight`, `order_value`, `preferred_label` |

**Classification nodes** — where a filer sits among other companies: **`Industry`**, one node of the industry classification, a tree of sector > subsector > industry > sub-industry. `identifier` is the node's path (`health-care/biotechnology/clinical-stage`), so a branch is every identifier that starts with it; `label` is its name, `level` its depth, `parent` the node above, and `sector`, `subsector` and `industry` its ancestors' names.

**Reference nodes** — taxonomy metadata: **`Label`** (human-readable element labels), **`Reference`** (authoritative literature references), and **`Taxonomy`**.

A large value — a text block — is moved out to the CDN: its `value_type` is `external`, `value` holds the URL, and `content_type` is its MIME type. Read it with `information-block` or the text views rather than from `value`.

A `Period` places a fact on the calendar, not on the filer's fiscal calendar: `calendar_year` and `calendar_quarter` are for matching across companies. A company's own fiscal year and period are on its `Report` (`fiscal_year_focus`, `fiscal_period_focus`).

### Relationships

| Relationship | From → To |
| --- | --- |
| `ENTITY_HAS_REPORT` | `Entity` → `Report` |
| `ENTITY_HAS_INDUSTRY` | `Entity` → `Industry`, with `is_primary`, `method`, `confidence`, `review` |
| `REPORT_HAS_FACT` | `Report` → `Fact` |
| `REPORT_HAS_FACT_SET` | `Report` → `FactSet` |
| `REPORT_USES_TAXONOMY` | `Report` → `Taxonomy` |
| `FACT_HAS_ENTITY` | `Fact` → `Entity` |
| `FACT_HAS_ELEMENT` | `Fact` → `Element` |
| `FACT_HAS_PERIOD` | `Fact` → `Period` |
| `FACT_HAS_UNIT` | `Fact` → `Unit` |
| `FACT_HAS_DIMENSION` | `Fact` → `Dimension` |
| `FACT_SET_CONTAINS_FACT` | `FactSet` → `Fact` |
| `STRUCTURE_HAS_FACT_SET` | `Structure` → `FactSet` |
| `STRUCTURE_HAS_ASSOCIATION` | `Structure` → `Association` |
| `STRUCTURE_HAS_TAXONOMY` | `Structure` → `Taxonomy` |
| `ASSOCIATION_HAS_FROM_ELEMENT` / `ASSOCIATION_HAS_TO_ELEMENT` | `Association` → `Element` (parent / child) |
| `DIMENSION_HAS_AXIS_ELEMENT` / `DIMENSION_HAS_MEMBER_ELEMENT` | `Dimension` → `Element` |
| `ELEMENT_HAS_LABEL` / `ELEMENT_HAS_REFERENCE` | `Element` → `Label` / `Reference` |
| `TAXONOMY_HAS_LABEL` / `TAXONOMY_HAS_REFERENCE` | `Taxonomy` → `Label` / `Reference` |

### Key Traversal Patterns

**Fact level** — one reported value and its aspects. `Fact` links straight to its `Entity`, so a query for one company does not need to pass through `Report`:

```text
Entity ◀─[:FACT_HAS_ENTITY]─ Fact ─[:FACT_HAS_ELEMENT]─▶ Element (qname)
                              ├─[:FACT_HAS_PERIOD]─▶ Period
                              ├─[:FACT_HAS_UNIT]─▶ Unit
                              └─[:FACT_HAS_DIMENSION]─▶ Dimension   (breakdown facts only)
```

**Filing level** — the facts of one filing, when the question is "as this filing reported it":

```text
Entity ─[:ENTITY_HAS_REPORT]─▶ Report ─[:REPORT_HAS_FACT]─▶ Fact
```

**Statement level** — a whole statement, through the filing's structure. This is the path `financial-statement-analysis` takes:

```text
Report ─[:REPORT_HAS_FACT]─▶ Fact ◀─[:FACT_SET_CONTAINS_FACT]─ FactSet ◀─[:STRUCTURE_HAS_FACT_SET]─ Structure (canonical_type)
```

Every filing has its own `Structure` nodes, so tens of thousands share `canonical_type: 'income_statement'`. Anchor on the `Report` or `Entity` and reach `Structure` last; a query that leads with `Structure {canonical_type: ...}` scans them all and times out.

**Taxonomy level** — how a filing's elements roll up, through `Structure → Association → Element`. These arcs are in the graph, but a calculation check over one section is what `information-block` returns (every total with its children and a footing check), and it is the faster route.

### Enriched Properties

Three things are added during processing, beyond what the filings carry:

- **Standardized rows** — `rs-gaap` elements hold one row per concept across US GAAP filers, whatever tag each used: `rs-gaap:Revenues`, `rs-gaap:OperatingIncomeLoss`, `rs-gaap:Assets`. Filter `e.qname` on one and add `f.fiscal_period = 'FY'` (or `'Q1'` to `'Q4'`) to read the company's series, one value per period in each statement's series (below). `f.fiscal_period = 'Q1TTM'`, `'Q2TTM'` or `'Q3TTM'` reads the trailing twelve months to the end of that quarter of `f.fiscal_year`, for income statement and cash flow rows: the last fiscal year, plus the year to date, less the same span a year earlier, with `f.basis = 'trailing'` and three `FACT_DERIVED_FROM_FACT` edges to the figures it is made of. The cash a cash flow statement ends on carries the same label and period, and is the balance at that date as stated, with the basis of the fact it was read from and one edge. At a fiscal year end the trailing twelve months are the `'FY'` value. A trailing value runs as long as a year, so a query that filters on the period's length alone and not on `fiscal_period` returns both. Metrics are facts of the same kind for corporate filers, on `rs-metric` elements (the library's catalog: `rs-metric:ReturnOnEquity`, `rs-metric:CurrentRatio`) and `rs-filer-metric` elements (those tried on the filings first: `rs-filer-metric:GrossProfitMargin`, `rs-filer-metric:InventoryTurnover`), with `f.basis = 'metric'`: one for each fiscal year and each trailing twelve months, and for a ratio of balances one at each balance date. Each `FACT_DERIVED_FROM_FACT` edge of a metric leads to a standardized fact it was computed from and carries the rule in `formula`; an average is of the balance on the day before the span starts and on the day it ends, each at weight 0.5. A metric a filer lacks an input for has no fact. IFRS filers and some US filers have none. `build-fact-grid` reads the same rows under plain names (`revenue`, `total_assets`) and falls back to the filer's own tag.
- **`Entity.industry`** and the **`ENTITY_HAS_INDUSTRY`** edges — each filer placed in the industry classification. A filer has one edge with `is_primary` (and `Entity.industry` repeats that node's identifier) and may have others where it earns a material share of revenue elsewhere. The edge says how the filer was placed: `method` is `filing` (read from its annual report), `recall` or `crosswalk` (its SIC code alone), `confidence` is `high`, `medium` or `low`, and `review` marks a placement two readings disagreed on. A filer not yet placed has no edge and a null `industry`. `sic` and `sic_description` are the SEC's own, coarser assignment and are unchanged.
- **`Structure.canonical_type`** — the statement a structure is: `income_statement`, `balance_sheet`, `cash_flow_statement`, `equity_statement` or `comprehensive_income`, read from its title. One statement of operations and comprehensive income is `income_statement`. A cover page carries `DocumentInformation` or `EntityInformation`, a balance sheet roll-up in a note `AssetsRollUp` or `LiabilitiesAndEquityRollUp`; every other structure carries null.

A fiscal label names one value in a statement: for one company, one `rs-gaap` element, one statement and one `fiscal_year` and `fiscal_period`, it is on one fact, on one period. The series is written by the nightly build of the graph, so a rule below that is newer than the last build is not yet in the graph: until the first build after a release, the facts carry the labels the build before gave them.

- **A row on two statements has a value in each.** A company's series is kept by statement, and about two dozen rows of every style are on both the income statement and the cash flow statement: depreciation and amortization, share-based compensation, deferred income tax, gains and losses on disposals, impairments. Where a company's lines put a value on such a row in both, the label is on two facts, one in each statement's series, and the two can differ. Most companies carry these rows on the cash flow statement alone. `build-fact-grid` returns the income statement's where the company has one there, else the cash flow statement's. In Cypher, pick the statement through the fact set:

  ```cypher
  MATCH (ent:Entity {ticker: $ticker})-[:ENTITY_HAS_FACT_SET]->(fs:FactSet)
        -[:FACT_SET_CONTAINS_FACT]->(f:Fact {has_dimensions: false})
        -[:FACT_HAS_ELEMENT]->(e:Element),
        (f)-[:FACT_HAS_PERIOD]->(p:Period)
  WHERE e.qname = 'rs-gaap:DepreciationDepletionAndAmortization'
    AND f.fiscal_period = 'FY' AND fs.factset_type = 'standardized'
    AND fs.provenance CONTAINS '"statement":"cashflow"'
  RETURN f.fiscal_year AS fiscal_year, p.end_date AS period_end, f.value AS value
  ```

  `"statement":"income"` reads the income statement's, for a company that carries the row there. A row that is on one statement (revenue, net income, total assets) needs the label and nothing more.
- **The label is the standardized series' alone.** Where a correction to a statement was accepted, the company has a second series beside the first, in a fact set whose `factset_type` is `corrected`. It holds every period of that statement, and a period with no correction repeats the standardized figure. Its facts carry no `fiscal_year` or `fiscal_period`, so a read by label never returns both readings. Read the corrected figures through their fact set, on the period of the fact that has the label:

  ```cypher
  MATCH (ent:Entity {ticker: $ticker})<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})
        -[:FACT_HAS_ELEMENT]->(e:Element),
        (f)-[:FACT_HAS_PERIOD]->(p:Period),
        (ent)-[:ENTITY_HAS_FACT_SET]->(fs:FactSet)-[:FACT_SET_CONTAINS_FACT]->(c:Fact),
        (c)-[:FACT_HAS_ELEMENT]->(e), (c)-[:FACT_HAS_PERIOD]->(p)
  WHERE e.qname = 'rs-gaap:Revenues' AND f.fiscal_period = 'FY'
    AND fs.factset_type = 'corrected'
  RETURN DISTINCT f.fiscal_year AS fiscal_year, p.end_date AS period_end,
         f.value AS standardized, c.value AS corrected
  ```

  Read the corrected series on the labelled fact's period, as here, and never by a period's length: its fiscal years and its trailing twelve months both run a year, and with no label nothing else tells them apart.
- **A quarter outside the company's fiscal years has no label.** A quarter is placed in a fiscal year the company states, or, before that year is stated, in the year its span to date opens: one that opens the day after a fiscal year the company states ends. A company with no year behind it is placed by its fiscal year end as it gives it, the month on its report's cover page (`Report.fiscal_year_end_month`) and the month and day on `Entity.fiscal_year_end`, so it has labels from its first reports. A quarter that fits neither is in the series with its value and its dates, `fiscal_year` 0 and an empty `fiscal_period`: a quarter of a first period that began partway through a year, of a period after a fresh start, or of the months between two year ends when a year end moved, any of which would otherwise take the name of a year it is not in. Where two annual reports state years that overlap and would take the same name, as when a whole year is reported on the new calendar after a year end moved later, the one on the calendar the company moved to is its fiscal year and the other has no label. The first quarter of a year has none until the next report places it. Read any of these by `p.end_date`. No trailing twelve months are written for a span to date outside the company's fiscal years.
- **A company's quarters are read by label, or by their length in days.** `Period.duration_type` is `quarterly` from 80 to 100 days. A company whose year is three quarters of twelve weeks and one of sixteen or seventeen has that quarter on a period of 112 or 119 days, which is `other`: the series labels it `Q1` or `Q4`, and `duration_type: 'quarterly'` leaves it out. `p.days_in_period >= 80 AND p.days_in_period <= 119` keeps it, and that is what `period_type: "quarterly"` means in `build-fact-grid` and `financial-statement-analysis`. Another span of that length, such as the period since a company began, comes back with its dates; where it ends the same day as a quarter, `build-fact-grid` returns the quarter alone.

## The Four Rules

A query that ignores one of these returns a plausible wrong number, not an error. The platform's MCP server gives the same four to every client connected to `sec`, together with the rule that follows them on which property to read a number from.

### Rule 1: Consolidated Facts Only — `Fact {has_dimensions: false}`

A filer reports each figure as a consolidated total and often again broken down by segment, product line or geography. The breakdown facts carry dimensions; the total does not. Without the filter, the total and its breakdowns come back together, and summing them double-counts.

**Wrong:**

```cypher
MATCH (ent:Entity {ticker: $ticker})<-[:FACT_HAS_ENTITY]-(f:Fact)-[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_PERIOD]->(p:Period {duration_type: 'annual'})
WHERE e.qname IN $revenue_qnames AND p.end_date = $fy_end
RETURN sum(f.numeric_value) AS revenue
```

For one large filer's fiscal-year revenue, the unfiltered match returned the consolidated total plus fourteen segment and geography rows; summed, they came to about six times the reported figure.

**Right:**

```cypher
MATCH (ent:Entity {ticker: $ticker})<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})
      -[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_PERIOD]->(p:Period {duration_type: 'annual'})
WHERE e.qname IN $revenue_qnames AND p.end_date = $fy_end
RETURN DISTINCT e.qname AS qname, f.value AS revenue
```

When you want the breakdown, filter `has_dimensions: true` and return the `Dimension` beside the value — and don't add the rows back to the total.

### Rule 2: Name Each Filer's Elements — `Element.qname`

Filers tag the same concept with different elements. Revenue is `us-gaap:Revenues` for some and `us-gaap:RevenueFromContractWithCustomerExcludingAssessedTax` for others. A query on one qname silently drops every filer that chose the other.

**Wrong:**

```cypher
MATCH (ent:Entity)<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})
      -[:FACT_HAS_ELEMENT]->(e:Element {qname: 'us-gaap:Revenues'}),
      (f)-[:FACT_HAS_PERIOD]->(p:Period {duration_type: 'annual'})
WHERE ent.ticker IN $tickers
RETURN DISTINCT ent.ticker AS ticker, p.end_date AS end_date, f.value AS revenue
```

In a three-company peer group, two of the three tag revenue `RevenueFromContractWithCustomerExcludingAssessedTax`, so this returned revenue for one company and nothing for the other two.

**Right:**

```cypher
MATCH (ent:Entity)<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})
      -[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_PERIOD]->(p:Period {duration_type: 'annual'})
WHERE ent.ticker IN $tickers
  AND e.qname IN ['us-gaap:Revenues', 'us-gaap:RevenueFromContractWithCustomerExcludingAssessedTax']
RETURN DISTINCT ent.ticker AS ticker, e.qname AS qname, p.end_date AS end_date,
       f.value AS revenue
```

Get each filer's qnames from its `financial-statement-analysis` rows. Return `e.qname` beside the value: a filing can report more than one of the listed elements — a subtotal and one of its components, for instance — so check that each row is the line you mean. In the examples on this page, `$revenue_qnames` and `$qnames` are lists resolved this way.

### Rule 3: Pin the Period Shape — `duration_type` for Flows, `period_type: 'instant'` for Balances

Income-statement and cash-flow figures cover a span of time; balance-sheet figures are a point in time. A 10-Q reports a quarter and the year-to-date on the same end date, and a 10-K reports the year on the same end date as the last quarter. An unpinned `Period` mixes them.

**Wrong:**

```cypher
MATCH (ent:Entity {ticker: $ticker})<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})
      -[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_PERIOD]->(p:Period)
WHERE e.qname IN $revenue_qnames
RETURN DISTINCT p.end_date AS end_date, f.value AS revenue
ORDER BY end_date DESC
```

Rows that share an `end_date` can be a quarter, six or nine months, or a year, with nothing in the result to tell them apart.

**Right** — for a flow, pin `duration_type` (`quarterly`, `semi_annual`, `nine_months`, `annual`, or `other`):

```cypher
MATCH (ent:Entity {ticker: $ticker})<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})
      -[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_PERIOD]->(p:Period {duration_type: 'quarterly'})
WHERE e.qname IN $revenue_qnames
RETURN DISTINCT p.start_date AS start_date, p.end_date AS end_date, f.value AS revenue
ORDER BY end_date DESC
```

`quarterly` is a quarter of about thirteen weeks, 80 to 100 days. A company that lays its year out as three quarters of twelve weeks and one of sixteen or seventeen reports the long one on a period `duration_type` calls `other`; to keep it, filter on the length instead: `WHERE p.days_in_period >= 80 AND p.days_in_period <= 119`.

For a balance, pin `Period {period_type: 'instant'}` and match `end_date`, which carries the instant's date. `Element.period_type` says which shape a concept expects; it is a different property from `Period.period_type`.

### Rule 4: `RETURN DISTINCT`, Anchored on the Entity

The same fact reaches a query by more than one path: a figure sits in more than one `FactSet` of its filing, and later filings report it again as a comparative. Without `DISTINCT`, those paths come back as repeated rows. And a query must start from something selective — an `Entity` by `ticker` or `cik`, or one `Report` — so that it touches one filer's facts rather than the whole repository.

**Wrong:**

```cypher
MATCH (s:Structure {canonical_type: 'income_statement'})-[:STRUCTURE_HAS_FACT_SET]->(fs:FactSet)
      -[:FACT_SET_CONTAINS_FACT]->(f:Fact {has_dimensions: false})-[:FACT_HAS_ENTITY]->(ent:Entity {ticker: $ticker}),
      (f)-[:FACT_HAS_ELEMENT]->(e:Element)
RETURN e.qname, f.value
```

This leads with a node that tens of thousands of filings share, so it scans all of them before reaching the one company, and times out. Had it finished, it would have repeated rows.

**Right:**

```cypher
MATCH (ent:Entity {ticker: $ticker})<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})
      -[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_PERIOD]->(p:Period {duration_type: 'annual'}),
      (fs:FactSet)-[:FACT_SET_CONTAINS_FACT]->(f),
      (s:Structure {canonical_type: 'income_statement'})-[:STRUCTURE_HAS_FACT_SET]->(fs)
WHERE f.numeric_value IS NOT NULL
RETURN DISTINCT e.qname AS qname,
       p.end_date AS end_date, f.value AS value
ORDER BY end_date DESC
LIMIT 40
```

`DISTINCT` collapses identical rows. If a later filing revised a figure, both values come back; anchor on one `Report` to read a figure as that filing reported it. Write every joined pattern into a single `MATCH` separated by commas — separate `MATCH` clauses on the same node can time out — and always end with `LIMIT`. Alias returned columns (`AS value`): an unaliased expression after `DISTINCT` comes back under a column name that includes the keyword.

### Read the Number From `f.value`

Return a fact's number as `f.value`, its exact text as filed. Keep `f.numeric_value` for the filter `f.numeric_value IS NOT NULL`, which keeps the numeric facts, not for the number you read. For a sum, a difference or a ratio, return the `f.value`s and compute from them. The worked queries below follow it.

## Worked Queries

Each query below follows all four rules. Pass the values in `parameters`.

### A Statement From a Company's Latest 10-K

Find the filing first, then read its income statement through the statement path, anchored on that `Report`:

```cypher
-- 1. The latest annual filing
MATCH (ent:Entity {ticker: $ticker})-[:ENTITY_HAS_REPORT]->(r:Report)
WHERE r.form IN ['10-K', '20-F', '40-F']
RETURN r.identifier AS report_id, r.form AS form, r.filing_date AS filing_date,
       r.fiscal_year_focus AS fiscal_year
ORDER BY filing_date DESC
LIMIT 1
```

```cypher
-- 2. Its income statement lines, current and comparative years
MATCH (r:Report {identifier: $report_id})-[:REPORT_HAS_FACT]->(f:Fact {has_dimensions: false})
      -[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_PERIOD]->(p:Period {duration_type: 'annual'}),
      (fs:FactSet)-[:FACT_SET_CONTAINS_FACT]->(f),
      (s:Structure {canonical_type: 'income_statement'})-[:STRUCTURE_HAS_FACT_SET]->(fs)
WHERE f.numeric_value IS NOT NULL
RETURN DISTINCT e.qname AS qname,
       p.start_date AS start_date, p.end_date AS end_date, f.value AS value
ORDER BY end_date DESC, qname
LIMIT 60
```

For a cash flow statement, use `canonical_type: 'cash_flow_statement'`. For a balance sheet, use `'balance_sheet'` with `Period {period_type: 'instant'}`. `financial-statement-analysis` runs this same pair of steps and also keeps the most precise of duplicate facts.

### One Metric Across Eight Quarters

```cypher
MATCH (ent:Entity {ticker: $ticker})<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})
      -[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_PERIOD]->(p:Period)
WHERE e.qname IN $qnames AND f.numeric_value IS NOT NULL
  AND p.days_in_period >= 80 AND p.days_in_period <= 119
RETURN DISTINCT e.qname AS qname, p.start_date AS start_date, p.end_date AS end_date,
       f.value AS value
ORDER BY end_date DESC
LIMIT 8
```

The length is given in days so that a quarter of sixteen or seventeen weeks is kept (see Rule 3).

A fourth fiscal quarter is usually missing. A 10-K reports the year, not the quarter that ends it, so there is typically no three-month fact for Q4. Derive it as the annual figure minus the first three quarters of the same fiscal year, and say so when you report it. The eight rows above can therefore span more than two fiscal years.

### Peer Comparison

```cypher
MATCH (ent:Entity)<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})
      -[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_PERIOD]->(p:Period {duration_type: 'annual'})
WHERE ent.ticker IN $tickers
  AND e.qname IN $qnames
  AND p.end_date >= $since
  AND f.numeric_value IS NOT NULL
RETURN DISTINCT ent.ticker AS ticker, e.qname AS qname,
       p.end_date AS end_date, f.value AS value
ORDER BY ticker, end_date DESC, qname
LIMIT 50
```

To pick the peers, start from a company's industry:

```cypher
MATCH (:Entity {ticker: $ticker})-[:ENTITY_HAS_INDUSTRY {is_primary: true}]->(i:Industry),
      (peer:Entity)-[r:ENTITY_HAS_INDUSTRY]->(j:Industry)
WHERE j.identifier STARTS WITH i.parent AND r.is_primary
RETURN DISTINCT peer.ticker AS ticker, peer.name AS name, j.label AS industry
ORDER BY ticker
LIMIT 50
```

`i.parent` widens the match one level, to every company in the same branch; use `i.identifier` for the company's own industry only.

`$qnames` holds the revenue and gross-profit elements resolved for each company; the result shows which one each company reports. Fiscal years differ: compare each company's fiscal year by its own `end_date` rather than assuming the years line up on the calendar.

### Balance Sheet at a Date

```cypher
MATCH (ent:Entity {ticker: $ticker})<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})
      -[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_PERIOD]->(p:Period {period_type: 'instant'}),
      (f)-[:FACT_HAS_UNIT]->(u:Unit)
WHERE p.end_date = $as_of
  AND e.qname IN $qnames
  AND f.numeric_value IS NOT NULL
RETURN DISTINCT e.qname AS qname,
       f.value AS value, u.measure AS unit
ORDER BY qname
LIMIT 20
```

`$as_of` must be a date the company reports a balance sheet on — its fiscal quarter- or year-end — not an arbitrary calendar date. The latest filing's `report_date` is one.

### A Segment Breakdown

When the question is the breakdown itself, reverse rule 1 and return the dimension beside each value:

```cypher
MATCH (ent:Entity {ticker: $ticker})<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: true})
      -[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_PERIOD]->(p:Period {duration_type: 'annual'}),
      (f)-[:FACT_HAS_DIMENSION]->(d:Dimension)
WHERE e.qname IN $revenue_qnames AND p.end_date = $fy_end
RETURN DISTINCT e.qname AS qname, d.axis AS axis, d.member AS member,
       f.value AS value, f.dimension_count AS dimensions
ORDER BY axis, member
LIMIT 50
```

A filer usually breaks one figure down along several axes (segment, geography, product), and a fact with `dimension_count` above 1 sits on more than one axis at once. Sum within one axis only, and only over facts with `dimension_count = 1`. To read a whole note with its breakdowns and footing, `information-block` is the better tool.

## Other Limits

- **Text is not a Cypher question.** String matching (`CONTAINS`, `STARTS WITH`, `ENDS WITH`, `=~`) on `Fact.value` or `Fact.uri` is refused on `sec`. Search filing text with `search-documents` (MCP) to find which filings say something, or `search-text` to find where one filing says it; read one disclosure whole with `disclosures`, then `information-block`.
- **Read-only.** `sec` and its subgraphs refuse every write, and the staging-table SQL endpoint returns 403 for shared repositories. Query the graph with Cypher.
- **Scope.** The graph holds 10-K, 10-Q, 20-F and 40-F XBRL filings filed since January 2024, rebuilt nightly. The text views reach further back — annual reports since 2015, quarterly reports since January 2024 — and pick up a filing the day it is filed; see [Shared Repositories](Shared-Repositories.md#freshness). For one filing on your own machine, with no account, [xbrlkit](https://xbrlkit.com) reads it with the same schema.
- **Rate limits** follow your subscription plan; see [Shared Repositories](Shared-Repositories.md).

## Self-hosted deployments

On a stack you run, load the filings you want with [SEC XBRL Pipeline](SEC-XBRL-Pipeline.md) (`just sec-load NVDA 2025`) and query them through the same `sec` graph id; the rules on this page apply unchanged.

## Related Documentation

**Guides:**
- **[Querying the Analytical Graph](Querying-the-Analytical-Graph.md)** - The Cypher endpoint, response modes, parameters, and the MCP query tools
- **[Shared Repositories](Shared-Repositories.md)** - Subscribing to `sec`, plans, and access
- **[AI Operators and MCP](AI-Operators-and-MCP.md)** - The MCP tool surface, including the views
- **[Search & AI Retrieval](Search-and-AI-Retrieval.md)** - Full-text and semantic search over filing text
- **[SEC XBRL Pipeline](SEC-XBRL-Pipeline.md)** - Loading SEC filings into a local stack

**Product Guide:**
- **[Analyze SEC filings](https://robosystems.ai/docs/guides/sec-filings)** - Connecting an AI client to the SEC graph, and what to ask of it

**Codebase Documentation:**
- **[SEC Adapter](https://github.com/RoboFinSystems/robosystems/blob/main/robosystems/adapters/sec/README.md)** - The SEC pipeline, structure classification, and MCP helpers
- **[Graph Schemas](https://github.com/RoboFinSystems/robosystems/blob/main/robosystems/schemas/README.md)** - The schema definitions behind the model

## Support

- [Issues](https://github.com/RoboFinSystems/robosystems/issues)
- [Technical docs](Home.md)
- [Projects](https://github.com/orgs/RoboFinSystems/projects)
- [Discussions](https://github.com/orgs/RoboFinSystems/discussions)
