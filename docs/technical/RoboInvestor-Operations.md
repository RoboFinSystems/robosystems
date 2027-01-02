# RoboInvestor Operations

RoboInvestor's API is fifteen command operations for securities, portfolio blocks, issuers, received reports, their standardization into a framework of the fund's own and an analyst's adjustments to it, plus GraphQL reads of portfolios, positions and holdings. This page walks through creating securities, building portfolio blocks with positions, updating and disposing positions, and reading the data back. It also explains the two ways a company's report reaches the fund's graph: shared in from the company's own graph, or ingested from a file or from rows.

RoboInvestor is focused on private-company portfolio management. This page documents what the command surface exposes: fifteen operations plus a GraphQL read surface. It is an API-first walkthrough — every step is a `curl` against a graph you provision yourself.

> **Running your own stack?** Every example here works against a local deployment: use `http://localhost:8000` and the key from `just demo-user`. See [Local Development](Local-Development.md).

## Table of Contents

- [Overview](#overview)
- [Prerequisites](#prerequisites)
- [The Write Surfaces](#the-write-surfaces)
- [Core Concepts](#core-concepts)
- [Quick Start](#quick-start)
- [Walkthrough](#walkthrough)
- [Cross-Graph Issuer Linking](#cross-graph-issuer-linking)
- [Receiving a Report From a Company That Is Not on the Platform](#receiving-a-report-from-a-company-that-is-not-on-the-platform)
- [Standardizing a Received Report Into a Framework of Your Own](#standardizing-a-received-report-into-a-framework-of-your-own)
- [Adjusting a Standardized Report](#adjusting-a-standardized-report)
- [Dispositions on a Total That Does Not Foot](#dispositions-on-a-total-that-does-not-foot)
- [Reading Data Back With GraphQL](#reading-data-back-with-graphql)
- [Operations Reference](#operations-reference)
- [Gotchas](#gotchas)
- [Surface Scope](#surface-scope)
- [Self-hosted deployments](#self-hosted-deployments)
- [Related Documentation](#related-documentation)
- [Support](#support)

## Overview

RoboInvestor is the holder's view of the financial universe: what you hold, in whom, and what it is worth. It is the counterpart to RoboLedger's issuer's view (what are my books). A `Security` on the investor side and a contract on the company side are two perspectives on one real-world instrument — the same way an invoice is accounts-receivable to the seller and accounts-payable to the buyer.

The RoboInvestor command surface lives under the extensions mount and is graph-scoped at the URL level:

```text
POST /extensions/roboinvestor/{graph_id}/operations/{op_name}
```

The RoboInvestor surface follows CQRS strictly: **the operations are writes, and reads go through GraphQL.** `create-report-upload` records nothing, and three also read: `preview-report-mapping` stores nothing, and `adjust-report` and `dispose-check` return what stands when given nothing to record. There are no REST read routes here. Each write returns an `OperationEnvelope` and accepts an `Idempotency-Key` header. (RoboLedger additionally exposes a few read-shaped analytical operations on its own mount — see [Extensions Surface Overview](Extensions-Surface-Overview.md) — so the "operations are always writes" rule is a RoboInvestor property, not a corpus-wide one.)

The surface is intentionally small. Portfolios and positions are written through a single molecule — the **Portfolio Block** — rather than through atom-level CRUD. Securities are the one standalone entity with their own create / update / delete operations.

## Prerequisites

- A RoboSystems account and an API key, created in the app under **Settings → API keys**. See [Quick Start](Quick-Start.md).
- RoboInvestor enabled on the deployment. The `ROBOINVESTOR_ENABLED` flag gates both the RoboInvestor operations and the GraphQL investor fields; on robosystems.ai it is on. On a deployment where it is off, the operation routes aren't mounted, so a call is a plain HTTP 404, and the investor fields are absent from the GraphQL schema.
- A graph provisioned with the `roboinvestor` schema extension. The operations and the GraphQL investor fields only appear on graphs that carry this extension. In the app, **Create Graph** lets you select it among the graph's schema extensions. The extension is enough on its own to receive reports: an investor graph carries the reporting tables (reports, fact sets and facts), so a report an issuer shares in materializes into the graph and `Portfolio → Position → Security → Entity → Report → Fact` resolves without the `roboledger` extension. Add `roboledger` when the fund keeps its own books in the same graph.

## The Write Surfaces

RoboInvestor exposes five write surfaces plus a read surface:

| Surface | Mechanism | Operations |
| --- | --- | --- |
| **Portfolio Block** | REST command operations | `create-portfolio-block`, `update-portfolio-block`, `delete-portfolio-block` |
| **Security Master Data** | REST command operations | `create-security`, `update-security`, `delete-security` |
| **Issuers and received reports** | REST command operations | `create-issuer`, `create-report-upload`, `ingest-report` |
| **Standardization** | REST command operations | `set-report-mapping`, `preview-report-mapping`, `review-report-mapping`, `standardize-report` |
| **Adjustments and dispositions** | REST command operations | `adjust-report`, `dispose-check` |
| **Reads** | GraphQL only | `portfolios`, `securities`, `security`, `positions`, `position`, `holdings`, `portfolioBlock`, and for standardization `frameworks`, `reportMappings`, `reportMapping`, `standardization`, `adjustedReport`, `checkDispositions` |

All portfolio and position writes flow through the three Portfolio Block operations. There are no separate `create-portfolio`, `create-position`, or `update-position` endpoints — atom-level portfolio and position CRUD was retired in favor of the molecule.

## Core Concepts

**Two perspectives, one universe.** RoboInvestor is the holder's view; RoboLedger is the issuer's view. The same instrument is a `Security` you hold and a contract the issuer books.

**Two distinct entity links, deliberately named apart.** A portfolio's `entity_id` is the **owner** (the fund, trust, or person who holds the portfolio). A security's `entity_id` is the **issuer** (the company that issued the instrument). Do not conflate them — they point at entities from opposite sides of the holding relationship.

**The Portfolio Block molecule.** A portfolio plus its active positions, the securities those positions reference, and the issuer entities behind those securities are assembled into one `PortfolioBlockEnvelope`. This molecule is the primary read *and* write surface. It is the same "the molecule crosses the boundary" pattern as RoboLedger's Information Block.

**Money is stored in cents.** `cost_basis` and `current_value` are integer cents to avoid floating-point drift. The Portfolio Block envelope pre-converts these to `*_dollars` floats for display, but cents are authoritative. `"cost_basis": 1850000` means $18,500.00.

**Atomic, validate-up-front writes.** A portfolio-block create or update validates every referenced security and position before any row is written. If any reference is unknown, the whole operation is rejected and nothing is persisted.

**Cross-graph issuer linking.** A security can record the `graph_id` of the issuing company so an investor's holdings tie back to the issuer's own graph. This is covered in its own section below.

## Quick Start

Set your credentials once and drive the surface with `curl`:

```bash
export ROBOSYSTEMS_API_KEY=rfs...   # Settings → API keys at robosystems.ai
export GRAPH_ID=kg...               # from GET /v1/graphs or the app's graph selector
```

The graph must carry the `roboinvestor` extension; see [Prerequisites](#prerequisites). Pointing `GRAPH_ID` at a RoboLedger graph makes every command on this page fail with HTTP 403 ("roboinvestor is not provisioned for this graph"), and every investor GraphQL field with `EXTENSION_NOT_PROVISIONED`.

The minimal end-to-end path is: create a security, create a portfolio block that references it, then read it back via GraphQL. The walkthrough below does exactly that.

## Walkthrough

### Step 1: Create a Security

Securities are master data. They must exist before any position can reference them — `create-portfolio-block` never mints securities.

```bash
curl -X POST "https://api.robosystems.ai/extensions/roboinvestor/$GRAPH_ID/operations/create-security" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "entity_id": "ent_driftline_robotics",
    "name": "Series A Preferred Stock",
    "security_type": "preferred_stock",
    "security_subtype": "series_a",
    "authorized_shares": 4000000,
    "outstanding_shares": 3200000
  }'
```

`entity_id` here is the **issuer** entity, and it must already exist in this graph — the placeholder `ent_driftline_robotics` (a fictional private robotics company) above will return HTTP 404 (`EntityNotFoundError`) on a graph that has no such entity. Omit the field entirely to create an unlinked security, or supply a real issuer id (see [Cross-Graph Issuer Linking](#cross-graph-issuer-linking)).

The response is an `OperationEnvelope` whose `result` is a `SecurityResponse`. It carries an `id` (shaped like `sec_...`), `is_active: true`, and `terms: {}` by default. `security_type` is an open vocabulary — common values include `common_stock`, `preferred_stock`, `warrant`, `convertible_note`, `safe`, `option`, `llc_unit`, `lp_interest`, and `restricted_stock_unit`. `security_subtype` is free text.

### Step 2: Create a Portfolio Block With Positions

A portfolio block creates the portfolio and its initial positions in one atomic operation. Every `security_id` is validated up front; an unknown one rejects the whole request.

```bash
curl -X POST "https://api.robosystems.ai/extensions/roboinvestor/$GRAPH_ID/operations/create-portfolio-block" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "portfolio": {
      "name": "Q1 2026 Growth",
      "description": "Early-stage private robotics companies",
      "strategy": "growth",
      "inception_date": "2026-01-01",
      "base_currency": "USD",
      "entity_id": "ent_harborlight_fund"
    },
    "positions": [
      {
        "security_id": "sec_driftline_series_a",
        "quantity": 250000,
        "quantity_type": "shares",
        "cost_basis": 50000000,
        "currency": "USD",
        "current_value": 62500000,
        "valuation_date": "2026-04-30",
        "valuation_source": "priced_round",
        "acquisition_date": "2026-01-15"
      }
    ]
  }'
```

Here the portfolio's `entity_id` is the **owner** (a fictional fund, `ent_harborlight_fund`), while the security's `entity_id` in Step 1 was the **issuer** — the two links point at opposite sides of the holding. `cost_basis` and `current_value` are integer cents — `50000000` is $500,000.00 and `62500000` is $625,000.00. The `result` is a `PortfolioBlockEnvelope` with dollar totals computed server-side (`total_cost_basis_dollars`, `total_current_value_dollars`) and an `active_position_count`.

### Step 3: Update the Portfolio Block

Updates to a portfolio block carry the portfolio's own field changes plus position deltas in three buckets: `add`, `update`, and `dispose`. Each delta targets a position by id, and every targeted id must belong to this portfolio.

```bash
curl -X POST "https://api.robosystems.ai/extensions/roboinvestor/$GRAPH_ID/operations/update-portfolio-block" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
    "portfolio_id": "port_q1_growth_2026",
    "portfolio": {"description": "Early-stage private robotics and automation companies"},
    "positions": {
      "add": [],
      "update": [
        {"id": "pos_driftline_series_a_1", "current_value": 58000000, "valuation_date": "2026-06-30", "valuation_source": "quarterly_mark"}
      ],
      "dispose": [
        {"id": "pos_oldcorp_lot_3", "disposition_reason": "Liquidated; rotated capital"}
      ]
    }
  }'
```

The `update` bucket re-marks a position (new `current_value`, `valuation_date`, `valuation_source`). The `dispose` bucket retires a position; once disposed, it no longer counts toward the portfolio's active totals or the unique-active constraint. The `result` is the refreshed `PortfolioBlockEnvelope`.

### Step 4: Read It Back

Reads are GraphQL-only — see [Reading Data Back With GraphQL](#reading-data-back-with-graphql) below for the full query.

### Step 5: Delete a Portfolio Block

Deleting a portfolio that still has active positions requires explicit confirmation, so you do not accidentally drop a live portfolio.

```bash
curl -X POST "https://api.robosystems.ai/extensions/roboinvestor/$GRAPH_ID/operations/delete-portfolio-block" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"portfolio_id": "port_legacy_2024", "confirm_active_positions": true}'
```

Without `confirm_active_positions: true`, a portfolio with active positions returns HTTP 409 with the active-position count in the message. A portfolio whose positions are all disposed deletes without the flag. The `result` is a `DeletePortfolioBlockResponse` carrying `deleted`, `portfolio_id`, and `positions_deleted` (the cascade count).

## Cross-Graph Issuer Linking

The cross-graph link is what ties an investor's holding back to the issuing company's own graph. It hinges on two fields on `Security`: `entity_id` (the issuer entity inside *this* graph) and `source_graph_id` (the `graph_id` of the issuing company's graph).

`source_graph_id` records a public identifier — a graph id, not access. Recording it does not grant the investor any read access to the company's graph.

When you call `create-security`, the issuer link is resolved in priority order:

1. If `entity_id` is provided, that issuer entity is used directly — and it must already exist in this graph. An unknown `entity_id` is a hard **HTTP 404** (`EntityNotFoundError`, "Entity not found."), not a silent fall-through to step 2.
2. Otherwise, if `source_graph_id` is provided, the operation looks for an `Entity` already materialized in *this* graph whose metadata records a matching `source_graph_id` — that is, an issuer that has already shared a report into this graph. If found, it links the security to that entity.
3. Otherwise, the security is created with `entity_id` left NULL, to be linked later.

This is a **mutual handshake**: the investor records the company's `graph_id`, *and* the company shares a report into the investor's graph. Neither alone establishes the link. Authorization lives at the report-sharing boundary, not in the RoboInvestor OLTP layer — recording a `source_graph_id` for a company that has not shared a report simply leaves the security unlinked until that report arrives.

## Receiving a Report From a Company That Is Not on the Platform

Sharing covers a company that keeps its books in its own graph. Most companies a fund holds do not: they send a workbook or a PDF each month. Two operations bring those in.

**`create-issuer`** adds the company as an entity in the fund's graph. It is a counterparty, not a member of the fund's own reporting group, and it is what securities and reports attach to:

```bash
curl -X POST "https://api.robosystems.ai/extensions/roboinvestor/$GRAPH_ID/operations/create-issuer" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"name": "Northwind Robotics, Inc.", "tax_id": "98-7654321"}'
```

Pass the returned `id` as `entity_id` to `create-security` and to `ingest-report`. An identifier (`lei`, `cik` or `tax_id`) that another entity already carries is refused with HTTP 409.

**`ingest-report`** loads one report onto that entity (a file too large to send as text goes by reference: see [a report by reference](#a-report-by-reference) below). The entity must be an issuer: one of the graph's own entities reports from its ledger, and a report sent for it is refused with HTTP 422, in a message that names the entity and points at `create-issuer`. The fund does not need a position in the issuer. Give it one of:

- `holon`: the text of a `.holon.jsonld` report file.
- `tavi`: the text of a `.tavi.json` file.
- `report`: the report as rows, read from the PDF or the workbook. Each value carries its concept, its period, its unit and the page or cell it was read from.

Give exactly one of the three; none, or more than one, is HTTP 422. A report sent as rows takes at most 3,000 values, 750 declared concepts, 50 sections and 500 lines in a section, with 5,000 lines and sum rows in all, and a Tavi model is held to the same 3,000 values and 750 concepts and to 5,000 relationships; a `holon` or `tavi` text may be up to 25 MB. A monthly package is a few hundred values, so the limits leave room for a full annual report. A report is also held to a budget on the work of loading it: the memory and time it takes to read, and 100,000 rows written, counting each value on every section that presents it, each relationship and each concept. A large annual filing is under a fifth of that. A dry run is held to the same budget. A report past a limit or the budget is refused with HTTP 422 (`too_large`) and nothing is loaded; one report is read at a time, and a call that waits too long for its turn is refused as `busy` and can be sent again.

For a balance sheet or an income statement, rows are values only. Name the section with its `block_type` and leave out `lines`:

```json
{
  "entity_id": "ent_...",
  "require_source": true,
  "report": {
    "period_end": "2026-10-31",
    "kind": "monthly-package",
    "sections": [
      {"name": "Balance Sheet", "block_type": "balance_sheet"}
    ],
    "facts": [
      {"concept": "rs-gaap:Assets", "value": 900, "end": "2026-10-31", "unit": "USD", "decimals": 0, "source": "package.xlsx#sheet=BS&cell=B10"},
      {"concept": "rs-gaap:CashAndCashEquivalentsAtCarryingValue", "value": 600, "end": "2026-10-31", "unit": "USD", "decimals": 0, "source": "package.xlsx#sheet=BS&cell=B4"},
      {"concept": "rs-gaap:AccountsReceivableNetCurrent", "value": 300, "end": "2026-10-31", "unit": "USD", "decimals": 0, "source": "package.xlsx#sheet=BS&cell=B5"}
    ]
  }
}
```

The server lays the statement out from the library. Every value sent for a concept the statement places becomes a line under the nearest line above it that also has a value, so a subtotal the package does not print is stepped over: here cash and receivables add straight into total assets, with no current-assets line between them. Each total is then checked against the lines beneath it, which means the statement has to be sent whole. Leave out a line the document prints and the total above it will not foot.

A value carries the sign of its concept, not of the page. A contra line printed as `(179,000)` under a credit-balance concept, such as an allowance or accumulated depreciation, is sent as `179000`; the layout subtracts it.

Real packages rarely fit the library exactly, so a laid-out statement also takes `lines` of its own. Set `layout` to `library` and give only the lines the library cannot place or places differently than the document:

```json
{"name": "Balance Sheet", "block_type": "balance_sheet", "layout": "library", "lines": [
  {"concept": "acme:InventoryRawMaterials", "parent": "rs-gaap:AssetsCurrent", "weight": 1},
  {"concept": "rs-gaap:LinesOfCreditCurrent", "parent": "rs-gaap:LiabilitiesCurrent", "weight": 1}
]}
```

The first is a concept of the firm's own, declared in `concepts` with a prefix bound in `namespaces`. The second is a library concept the library files under long-term debt, moved to where this company's balance sheet shows it. A line given replaces the library's placement of that concept; everything else is still laid out and checked.

A library concept reads back with the library's label unless the rows say how the document words it. `labels` maps a concept to that wording, and the stored report keeps it:

```json
{"labels": {"rs-gaap:LaborAndRelatedExpense": "Personnel Expense"}}
```

When a total does not foot, the refusal gives its date, the reported amount and every line that was counted toward it, which is how a misplaced or unplaced line is found:

```text
rs-gaap:LongTermDebtCurrent (2026-10-31) is reported as 1,400,000 and its terms sum to 3,200,000: + rs-gaap:LinesOfCreditCurrent 3,200,000.
```

A total that fails in several periods is written out once, for its latest period, with the other periods listed after it.

A primary statement keeps the library's structure, so a line means the same thing in every report that uses it. Two rules follow:

- A concept of the firm's own on a balance sheet, an income statement or a cash flow statement must be a term of a library concept's total, directly or through another line that is: it needs a `parent` and a `weight`. One that is not is refused, as is one that has a value and no line at all. A table of metrics is not a primary statement and takes any lines.
- A report that arranges a balance sheet or an income statement differently than the library still loads, and the response says where. `conforms_to_library` is `false` and `departures` lists each difference: a library concept `moved` to another line, one `placed` on a statement the library does not put it on, an `own_subtotal` of the firm's with library concepts beneath it, or an `own_layout` when the statement came with all of its own lines. The list is kept with the report.

```json
{"section": "Income Statement", "kind": "moved", "concept": "rs-gaap:Depreciation",
 "library_parent": "rs-gaap:OperatingExpenses", "parent": "rs-gaap:OperatingIncomeLoss",
 "detail": "rs-gaap:Depreciation sits under rs-gaap:OperatingIncomeLoss with weight -1.0; the library puts it under rs-gaap:OperatingExpenses with weight 1.0."}
```

Any other section gives all of its `lines`, top to bottom: a KPI table, a cash flow statement, a statement of equity. A line names its `parent`, and a `weight` (`1` adds, `-1` subtracts) makes it a term of the parent's total. With `layout` set to `given`, a balance sheet or an income statement is taken that way too.

A flat table, where no line sits under another, needs a `head`: an abstract concept, declared in `concepts` with `abstract: true`, that its lines hang from.

```json
{"name": "Operating KPIs", "head": "kpi:KpiHead", "lines": [
  {"concept": "kpi:Headcount"},
  {"concept": "kpi:UnitsShipped"}
]}
```

A value whose concept no section places still loads, and the response names it in `unplaced_concepts`.

Rows and a Tavi model are turned into a holon on the server, so whichever is sent the graph loads a report from a serialization, and that file is kept as the record of what was received. It downloads through `reportDownloadUrl` like any published report.

Before anything is written the report is checked: every value resolves to a concept and a period, two values for one line agree, every total with a `weight` on its lines foots to them at the total's `decimals`, and total assets equal total liabilities and equity where both are present. With `require_source`, every value must name where it came from. A report that fails comes back as HTTP 422 naming each reason, and nothing is loaded. `dry_run: true` runs the same checks and reports what would load without writing. A value the report states twice (a rounded figure on a summary page and the exact one on the statement) loads once, as the more precise of the two, so `fact_count` can be lower than the number of rows sent.

A filing taken as filed often has a total in a note that differs from the terms its calculation lists, and the arithmetic is the filer's own. `record_footing_differences: true` loads such a report: a total that differs from the terms its calculation lists no longer refuses it, and every other check still does, a balance sheet that does not balance and members that do not sum included. The differences the check found come back as `footing_differences`.

Every total a loaded report states is then a rule on its section, evaluated when the report loads. `totals_checked` counts the results by status (`pass`, `fail`, `skipped`) and `totals_failed` lists each total that does not foot, with its section and, per period, the reported value, the sum of its terms and the difference. A failed total is a verification result on the section's block, read the way an authored report's checks are. Each total is allowed the rounding of its own values: half a unit at the precision stated for the total and for each term. A total stated two ways in one section is checked each way. A total with a term the report gives only by breakdown, with no figure for the whole, is `skipped` and says so; where that holds for some periods only, the result covers the others and names the periods left out.

The result says what loaded: `report_id` (null on a dry run), `fact_count` and `section_count`, `calculations_checked` (the totals compared with their terms) and `balance_checked`, `concepts_added` (the concepts new to the graph), `replaced_report_ids` and `stale_standardized_report_ids` (what the load replaced, and the standardized reports made from it; on a dry run, what a load would replace), and, described above, `unplaced_concepts`, `dimensional_facts_not_loaded`, `conforms_to_library` and `departures`. `conforms_to_library` is null for a holon or a Tavi model, which is not compared with the library.

What lands:

- A report whose `origin` is `uploaded`: read-only, never rebuilt from the rows, and listed by `reports` for the fund and by `reports(entityId:)` for the company.
- A concept the library has (`rs-gaap:…`) is the library's own, so the company's numbers sit beside every other company's and beside SEC filers'. A concept it does not have, such as a KPI, is added to the graph's **Received Reports** vocabulary, a reporting extension shared by every company the fund receives from. It changes only when a report is loaded, replaced or deleted: `update-taxonomy-block` and `delete-taxonomy-block` refuse it (422). It grows with every report held, so read it as any taxonomy block is read: `taxonomyBlocks` for its counts, `taxonomyBlock` a page at a time. Its sections carry the roll-up rules that check the report's totals and none of the structural rules an authored taxonomy block gets.
- After the next materialization, `Portfolio → Position → Security → Entity → Report → Fact` resolves to the ingested facts.

A second ingest for the same entity, period end and `kind` replaces the first, and its result names the report it replaced. With `replace_existing: false` that ingest is refused with HTTP 409 instead: the message names the earlier report, and nothing changes. It is for a caller that loads reports with nobody watching; the report-reader operator sends it unless told to replace. Deleting a received report with `delete-report` removes its facts, its sections and the concepts it brought that no other report uses; the library's concepts and the issuer stay. A replacement cleans up the same way. **Values in a column or a breakdown.** A report states some values for a part of the whole: a segment, a fund, governmental activities. In a government's statements every value is one, since each belongs to a column and none is a total. In rows, such a value names its column in `dims` (axis qname to member qname) or, for a breakdown the reporter names itself, in `typed_dims` (axis qname to a name); the axis and each member are declared in `concepts` with `abstract: true`. A budget column beside the actuals is sent the same way, as a scenario axis with a budget member; `just demo-roboinvestor` loads one and compares it with the actuals.

Each loads as a fact beside the totals, tied to the axis and member it names, and `breakdown_fact_count` says how many of `fact_count` they are. In the graph a breakdown fact has `has_dimensions` true and a `FACT_HAS_DIMENSION` edge to each `Dimension` it names, which leads on to the axis and member elements; a total has `has_dimensions` false, so a query for consolidated values filters on it, as on the SEC graph. One `Dimension` serves every report that names the same member of the same axis, so a breakdown reads across companies and periods.

```cypher
MATCH (r:Report)-[:REPORT_HAS_FACT]->(f:Fact)-[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_DIMENSION]->(d:Dimension)
WHERE e.qname = 'gasb:CashAndCashEquivalents'
RETURN r.report_date, d.axis, d.member, f.numeric_value
```

A breakdown fact is on no section of its own: a section's rows are its totals, one per line and period, which is what a statement rendered from rows reads. `disclosures` and `information-block` read the stored report. `information-block` shows a column beside the totals when the section names it: for rows, give the section the axis as a line and each member as a line under it (`{"concept": "co:ScenarioAxis"}`, `{"concept": "co:Budget", "parent": "co:ScenarioAxis"}`), with `layout: "library"` on a statement the library arranges. Without those lines the values still load and a query finds them, and the section shows its totals only. `dimensional_facts_not_loaded` counts the few left in the file: a value reported nil, or a second statement of one already loaded.

Two checks are for these reports and are off unless asked for. `check_breakdowns: true` foots every total against its terms within each column, where the default check compares totals only. `sum_member_axes` lists axes whose members add up: a member is compared with the members beneath it, and a value with no name on a typed axis with the values that have one; `members_checked` counts them. A section's `sums` give totals the lines do not nest, one row per term (`total`, `term`, `weight`), with a `group` for a second way of reaching the same total. A filing's own breakdowns often carry a total whose terms sit in another section, so neither check suits one.

### A report by reference

A filing's holon runs to megabytes, more than a call can carry as text and more than a chat can pass. Two references load one without sending it:

**A listed company's filing.** `filing` names it, and the server reads the published holon:

```json
{ "entity_id": "ent_...", "filing": { "ticker": "KHC", "fiscal_year": 2024 }, "record_footing_differences": true }
```

`ticker` alone takes the latest annual report (10-K, 20-F or 40-F); `fiscal_year` narrows it, `period_type: "quarterly"` also takes a 10-Q, and `accession` names one filing. The result's `source_filing` says which filing was loaded. Only filings the platform has published are reachable; the server never fetches an address a caller gives.

**A file on disk.** `create-report-upload` presigns a PUT for one report file: a holon (`.holon.jsonld`) or a Tavi model (`.tavi.json`), gzipped (`.gz`) or not, at most 25 MB unpacked.

```bash
# 1. Ask for an upload
curl -X POST "$API/extensions/roboinvestor/$GRAPH_ID/operations/create-report-upload" \
  -H "X-API-Key: $KEY" -H "Content-Type: application/json" \
  -d '{"file_name": "acme.holon.jsonld.gz", "local_path": "./acme.holon.jsonld.gz"}'
# 2. Run the returned upload_command (a curl PUT with the signed Content-Type)
# 3. Load it
curl -X POST "$API/extensions/roboinvestor/$GRAPH_ID/operations/ingest-report" \
  -H "X-API-Key: $KEY" -H "Content-Type: application/json" \
  -d '{"entity_id": "ent_...", "upload_id": "upl_..."}'
```

The upload records nothing by itself. `ingest-report` reads it, checks it like any other report, and removes it once the report loads; a `dry_run` leaves it in place for the load that follows, and an upload never loaded expires. Over MCP the same two tools work wherever the client can run a shell command (Claude Code, an agent); a chat with no shell uses `filing`, or sends rows.

## Standardizing a Received Report Into a Framework of Your Own

A received report keeps the company's own lines, so two companies' reports do not line up. A fund compares them in a framework of its own: its statement lines, its totals and its ratios. Four operations carry a report across, and the framework itself is a taxonomy block.

**1. The framework.** `create-taxonomy-block` with `taxonomy_type: "custom_ontology"`, on the investor graph's own id (the operation lives at the RoboLedger URL and admits an investor graph). An investor graph with no ledger can always author one; on a graph that also keeps a ledger it follows the deployment's `TAXONOMY_AUTHORING_ENABLED` setting (see [Taxonomy and Frameworks](Taxonomy-and-Frameworks.md)). Give it a `standard` and an element prefix of its own, such as `fw`; a library taxonomy's `standard` is refused. It needs:

- A structure per statement, with `block_type` `income_statement`, `balance_sheet` or `cash_flow_statement`, and `presentation` associations that list its lines in order.
- `calculation` associations for each total, from the total to its terms with a `weight`. A total is always computed from these, never mapped.
- Optionally a `metric` structure with `Derive` rules for ratios, and `metadata.identities` for sums that must come to zero: `[{"name": "Balance sheet balances", "terms": [["fw:Assets", 1], ["fw:Liabilities", -1], ["fw:Equity", -1]]}]`.
- Optionally `metadata.anchors`, for a framework that knows where some reported elements always go: `{"fw:Goodwill": ["us-gaap:Goodwill"], "fw:Revenue": ["us-gaap:Revenues", "us-gaap:SalesRevenueNet"]}`, a line or total of the framework and the elements it takes whoever reports them. The standardize operator places an anchored line itself and asks a model only about the rest. An element anchored to two lines on one statement is refused.
- Optionally `metadata.style`, for a framework that is one of rs-gaap's reporting styles held in the graph: `{"name": "CorporateFiler", "version": "…", "rows": {"balance": {"rs-gaap:Goodwill": "fw:Goodwill"}}}`, each of the style's rows with the framework element that stands for it. A report is then placed into the framework by code, the way the public SEC repository's statements are made, and not through rules: `set-report-mapping` takes no `rules` or `ties` for it, only `fixes`, each naming a statement, a line of the report and how it is read (`is` a row, `is not` what its name says, `no value`, or `answered`: a row for a line code left on its total's line for what is left, applied only where no total the report states changes). `standardize-report` refuses a style made from another version than the deployment's, and reads the period asked for only.

**2. The mapping.** `set-report-mapping` stores, for one company and one framework, how each framework line is filled:

```json
{
  "entity_id": "ent_...",
  "target_taxonomy_id": "tax_...",
  "rules": [
    { "target": "fw:Revenue", "terms": [{ "element": "co:Sales" }] },
    { "target": "fw:Costs", "terms": [
        { "element": "co:CostOfSales", "weight": -1 },
        { "element": "co:Selling", "weight": -1 } ] },
    { "target": "fw:Goodwill", "absent": "none", "note": "Not on the balance sheet" }
  ],
  "ties": [
    { "target": "fw:OperatingIncome", "reported": [{ "element": "co:OperatingProfit" }] }
  ]
}
```

A reported line feeds one framework line only, and a framework line takes one rule. A line with no terms says why: `absent: "none"` (the company has none, so it counts as zero) or `"elsewhere"` (stated somewhere not read yet, so everything that depends on it is not available). A `remainder` fills a line as what a reported total leaves once the other terms of a framework total are taken out, and is marked as a plug. `ties` name totals the company reported that the framework also computes; the two must agree. Setting a mapping again replaces the earlier one and counts `version` up; the new version has a new `mapping_id`, and the earlier id no longer names a mapping. The result lists the mapping it replaced in `replaced`, with its `status`, who reviewed it and when where it had been reviewed, and the standardized reports made through it (`standardized_report_ids`), which go on recording that version: as it is replaced, its standing (draft or reviewed, by whom and when) is written on each of them. With `replace_reviewed: false` the call is refused with HTTP 409 when the earlier mapping has been reviewed: the message names that mapping, and nothing changes. It is for a caller that drafts mappings with nobody watching; the standardization operator sends it unless told to replace. A review and a new version of the same mapping are never recorded over one another: whichever comes second waits, and a review that waited is told the version is gone. A term's `weight` applies to the value as the report states it: a block read shows a line under a negated label with its sign reversed (`negated`), so take a line's direction from the calculation weights.

**3. The review.** A mapping is a draft until a person has read it. `preview-report-mapping` returns it as a reviewer needs it and stores nothing: every framework line in statement order with the reported lines that fill it, their signs and notes, and, given a `report_id`, each value in every period the report states with the checks of a dry run. `review-report-mapping` records `reviewed` with who and when, or takes it back to `draft`. A new version starts as a draft. `standardize-report` runs on a draft too, and the stored report records the mapping's status. In these answers a line's name is given to its first 500 characters; the framework and the report keep the whole of it. A value whose unit is longer than 64 characters is read as having no unit.

**4. The standardized report.** `standardize-report` takes a `report_id` and a `mapping_id` and projects the report through the mapping:

- A framework line is the signed sum of the reported values mapped to it. A total is computed from the framework's own calculation.
- Checks run before anything is stored: no reported line is counted inside another the framework adds to it (read from the report's own calculation tree), the identities hold, each tie agrees, and every value on the face of the report is mapped, tied, part of a mapped line, or listed in `left`.
- The face is the report's primary statements: a section typed as an income statement, balance sheet or cash flow statement, or, in a filing, one whose title says so. `face_sections` names them for a report that does neither. Where none is found, `coverage` and `left` come back empty and a warning says the double-count check and the coverage were not made.
- A check allows the rounding the report states: half a unit, at the precision most of the period's values carry, for each value summed. `stated_in` overrides it (1000000 for millions).
- A framework statement counts as stated for a period when at least half of its mapped lines have a reported value. In a statement the period does not state, a line is not available unless every one of its terms has a value: never zero, and never the sum of the part stated elsewhere.

A result that fails a check or has `problems` is returned and not stored, unless `store_with_failures` is set; `dry_run` never stores. What is stored is a second report on the company, in the framework's names, replacing the earlier one for the same period and framework. The result names the report replaced in `replaced_report_ids` and, in `replaced`, with the mapping it was made through (`mapping_id`, `mapping_version`) and that version's `mapping_status`: its standing now while the version is held, and what it was when it went once it has been replaced. A dry run names there what a store would replace. With `replace_reviewed: false` the call is refused with HTTP 409 when the earlier report was made through a reviewed mapping, dry run or not: the message names the report and its mapping, and nothing changes. With `all_periods`, each earlier period the report states is standardized into the same stored report, one column per period, when the mapping fills at least one statement whole; its checks are returned in `periods` and do not stop the report being stored.

The framework's metric blocks are computed over the stored values in the same call, for each period stored, and returned in `metrics` and `metrics_skipped`. A dry run stores nothing and returns none.

**Where each number came from.** Every stored fact carries provenance: a line names the received facts summed into it with their weights, a total names its terms, a remainder names the reported total and what was taken out, and a metric names the facts it bound. After materialization these are `FACT_DERIVED_FROM_FACT` edges, and a received fact whose source was a document link has a `FACT_READ_FROM_DOCUMENT` edge with its page and box (see [Information Block Reference](Information-Block-Reference.md#lineage-in-the-graph)). A ratio therefore walks back to the printed numbers:

```cypher
MATCH (m:Fact)-[:FACT_HAS_ELEMENT]->(:Element {qname: 'fw:NetDebtToEBITDA'}),
      (m)-[:FACT_DERIVED_FROM_FACT*1..6]->(f:Fact)-[r:FACT_READ_FROM_DOCUMENT]->(d:SourceDocument)
RETURN DISTINCT d.uri, r.page, r.x0, r.y0, r.x1, r.y1, f.numeric_value
```

**Limits today.** A mapping is per company and framework, not per report. Only monetary values in the report's main currency are projected; a mapped line stated in another unit is a `problem`. One standardized report is kept per company, framework and period end: standardizing a second report that ends the same day replaces the first. The framework is told by its id, so two frameworks of one name each keep their own report (its kind then carries the framework's id after the name). A report standardized again for fewer periods takes the dropped period's metrics with it. A framework a report has been standardized into cannot be deleted until that report is; one with mappings only is deleted with them. A standardized report is not rebuilt when the report it was made from is loaded again or deleted: `ingest-report` names it in `stale_standardized_report_ids`, and `standardization` reads `sourceMissing: true` until the report is standardized again. The reads are `frameworks`, `reportMappings`, `reportMapping` and `standardization` (see [Reading Data Back With GraphQL](#reading-data-back-with-graphql)).

## Adjusting a Standardized Report

An analyst's view of a company differs from what it reported: an impairment taken out of operating income, a one-off gain, a cost that will not recur. `adjust-report` records each such adjustment as a record of its own and never edits a received or a standardized value.

```json
{
  "report_id": "<the standardized report>",
  "element": "fw:OtherOperatingItems",
  "amount": 3669000000,
  "reason": "Goodwill impairment, non-cash and not recurring",
  "category": "impairment"
}
```

- **The amount** is added to the line, signed, in the unit and scale the standardized report states it in (whole currency units where the report does, not millions). `period_end` names the period for a report that states several.
- **What moves.** The line, and each total above it in its own statement, through the framework's calculation. An adjustment carries no tax effect and nothing to another statement.
- **Where it is kept.** The adjusted values are written to the framework's adjusted view, a slice identified by `scenario_id` in the response. The framework's metrics are computed over that view in the same call, taking an adjusted value where there is one and the reported one elsewhere, so `metrics` returns each metric twice: `reported` and `adjusted`. `lines` returns each line and total moved, with the adjustments that move it and their weights.
- **Never deleted.** `supersedes` replaces an earlier adjustment on the same line, or withdraws it when no new one is given. The earlier one stays in the period's register, marked.
- **Proposed and accepted.** `suggested_by` says what proposed an adjustment when it was not the caller (an AI operator, say). `accept` records that the caller has read a standing adjustment and stands behind it, with who and when; the first acceptance is kept. An adjustment moves the adjusted values from the moment it is recorded.
- **Reading.** With no `element`, `supersedes` or `accept`, the call returns what stands and writes nothing.

An adjustment belongs to the company and the period, not to one stored report. Standardizing the report again applies it to the new values; one that no longer moves anything (the period is no longer stated, or the line has no value) is named in the `warnings` of `standardize-report` and in `not_applied` here. Where two reports state one period, the adjusted values are built on the one named in the call.

Adjusted values are not in the graph: materialization leaves out every scenario slice, so the graph holds what was reported and its standardization, and the adjusted view is read through this operation or the `adjustedReport` field.

## Dispositions on a Total That Does Not Foot

A received report whose total does not foot is loaded and shown as failing (see `totals_failed` above). Often nothing is wrong with the number: the filer's own calculation leaves out a line it prints, or mixes two bases. `dispose-check` records that judgement against the failing total: a `category` (`source_calculation`, `source_bases_mixed`, `rounding`, `reading_error`, `source_error` or `other`) and a `reason`, with who and when.

It changes no number and no result. The check still fails, and reads as looked at. A disposition is kept by company, total and calculation group, so loading the report again keeps it; it remembers the difference it was judged on, and `holds` is false once the report shows another. `supersedes` replaces or withdraws one, `suggested_by` and `accept` work as on an adjustment, and one that no longer holds is replaced, not accepted. With only a `report_id`, the call returns every failing total with what stands on it, and the counts `failing`, `disposed` and `accepted`.

## Reading Data Back With GraphQL

The read side is GraphQL only. The endpoint is graph-scoped by URL and is **not** roboinvestor-prefixed:

```text
POST /extensions/{graph_id}/graphql
```

`graph_id` comes from the URL — there is no `graphId` query argument. An introspection query over POST (allowed with or without credentials) is the way to confirm exact field names and casing on the hosted API; the in-browser GraphiQL explorer is development-only and is not mounted on `api.robosystems.ai`.

The investor query fields are:

| Field | Arguments | Returns |
| --- | --- | --- |
| `portfolios` | `limit` (default 100), `offset` (default 0) | portfolio list |
| `securities` | `entityId`, `securityType`, `isActive`, `limit`, `offset` | security list |
| `security` | `securityId` (required) | a single security |
| `positions` | `portfolioId`, `securityId`, `status`, `limit`, `offset` | position list |
| `position` | `positionId` (required) | a single position |
| `holdings` | `portfolioId` (required) | holdings list |
| `portfolioBlock` | `portfolioId` (required) | the assembled Portfolio Block molecule |
| `frameworks` | none | the graph's own frameworks: statements, metric blocks, line and total counts, companies mapped |
| `reportMappings` | `entityId`, `taxonomyId` | each company's mapping, with version and review state, without its rules; `standardizedReports` names the stored reports made with it, newest period first |
| `reportMapping` | `mappingId` (required), `reportId`, `faceSections` | one mapping as a reviewer reads it; with a report, values by period and `byPeriod` checks of a dry run |
| `standardization` | `reportId` (required) | how a standardized report was made: source, mapping and version, framework, checks, coverage; null for any other report |
| `adjustedReport` | `reportId` (required), `periodEnd` | a period's adjustments, the lines and totals they move, each metric reported and adjusted |
| `checkDispositions` | `reportId` (required) | a received report's failing totals with the disposition standing on each; null for a report on no company in this graph, such as one shared in |

The last three return exactly what `preview-report-mapping`, `adjust-report` and `dispose-check` return when given nothing to record: each read calls the same function, so a read and its operation cannot disagree, and none of them writes. A value that is a map by period end (`values`, `differences`) or a count by state (`coverage`) comes back as a JSON object. A standardized report's own lines and metrics read through `reportPackage` and `informationBlock`, like any report's. To list a framework's standardized reports, read `reportMappings(taxonomyId: ...)` and take each mapping's `standardizedReports`: a standardized report is otherwise listed among the company's reports like one loaded from a file.

```bash
curl -X POST "https://api.robosystems.ai/extensions/$GRAPH_ID/graphql" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"query": "{ adjustedReport(reportId: \"rpt_...\") { periodEnd adjustments { id element amount reason acceptedBy } lines { element reported adjusted } metrics { element reported adjusted } } }"}'
```

Argument names are camelCased (the Python `entity_id` becomes `entityId`, `portfolio_id` becomes `portfolioId`, and so on). The example below reads a Portfolio Block back; verify the exact selection-set field names through introspection, since the schema is generated from the response models:

```bash
curl -X POST "https://api.robosystems.ai/extensions/$GRAPH_ID/graphql" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"query": "{ portfolioBlock(portfolioId: \"port_q1_growth_2026\") { id name totalCostBasisDollars totalCurrentValueDollars activePositionCount positions { id quantity status security { name securityType issuer { name sourceGraphId } } } } }"}'
```

The Portfolio Block read returns **active positions only**. Its dollar totals are pre-converted from cents; `total_current_value_dollars` sums the marked positions and is null only when no active position has a mark at all. `marked_position_count` says how many positions that sum covers, and `current_value_is_partial` is true when some are marked and some are not: the value total then leaves positions out that the cost total includes, so the two are not comparable. The holdings read carries the same two fields per issuer. If you need cents-precision position values, read through the `positions` / `position` fields rather than the assembled block.

For agent-driven reads, the same GraphQL surface is reachable through the MCP `query-graphql` and `get-graphql-schema` tools; `graph_id` is taken from context, not passed as an argument. A fund's graph also serves the tools that work a received report: `search-library-elements` (with `whole_library: true` to name a line with any concept the library has, and `brief: true` for one short row per concept), `list-reports`, `disclosures` and `information-block` to read a report back, `get-report-bundle` for its file, and `delete-report`.

## Operations Reference

The full request and response schemas are published in the live OpenAPI spec — see the [RoboInvestor API reference](https://robosystems.ai/docs/extensions/roboinvestor) rather than re-tabulating every field here. The fifteen operations are:

| Operation | Request model | Result in envelope |
| --- | --- | --- |
| `create-portfolio-block` | `CreatePortfolioBlockRequest` | `PortfolioBlockEnvelope` |
| `update-portfolio-block` | `UpdatePortfolioBlockOperation` | `PortfolioBlockEnvelope` |
| `delete-portfolio-block` | `DeletePortfolioBlockOperation` | `DeletePortfolioBlockResponse` |
| `create-security` | `CreateSecurityRequest` | `SecurityResponse` |
| `update-security` | `UpdateSecurityOperation` | `SecurityResponse` |
| `delete-security` | `DeleteSecurityOperation` | `DeleteResult` |
| `create-issuer` | `CreateIssuerRequest` | `IssuerResponse` |
| `create-report-upload` | `CreateReportUploadRequest` | `CreateReportUploadResponse` |
| `ingest-report` | `IngestReportRequest` | `IngestReportResponse` |
| `set-report-mapping` | `SetReportMappingRequest` | `ReportMappingResponse` |
| `preview-report-mapping` | `PreviewReportMappingRequest` | `PreviewReportMappingResponse` |
| `review-report-mapping` | `ReviewReportMappingRequest` | `ReviewReportMappingResponse` |
| `standardize-report` | `StandardizeReportRequest` | `StandardizeReportResponse` |
| `adjust-report` | `AdjustReportRequest` | `AdjustReportResponse` |
| `dispose-check` | `DisposeCheckRequest` | `DisposeCheckResponse` |

Every response is wrapped in an `OperationEnvelope` with these wire fields: `operation` (the kebab-case op name), `operationId` (an `op_`-prefixed ULID), `status` (`completed` for these synchronous operations, HTTP 200), `result` (the domain payload), `at` (ISO-8601 UTC), `createdBy`, and `idempotentReplay`. All fifteen accept an `Idempotency-Key` header.

Common error responses:

| Condition | HTTP | Error |
| --- | --- | --- |
| Supplied `entity_id` matches no entity in this graph | 404 | `EntityNotFoundError` |
| Referenced security does not exist | 404 | `SecurityNotFoundError` |
| Referenced position does not exist | 404 | `PositionNotFoundError` |
| Position id belongs to a different portfolio | 409 | `PositionPortfolioMismatchError` |
| Second active position for same (portfolio, security) | 409 | `DuplicateActivePositionError` |
| Delete portfolio with active positions, no confirmation | 409 | `ActivePositionsRequireConfirmationError` |
| Portfolio id matches no portfolio | 404 | `PortfolioNotFoundError` |
| `create-issuer` with an `lei`, `cik` or `tax_id` another entity carries | 409 | `IssuerAlreadyExistsError` (the message names the existing entity and its id) |
| `ingest-report` for an `entity_id` not in this graph | 404 | `ReportImportEntityNotFoundError` |
| `ingest-report` with none, or more than one, of `holon`, `tavi`, `report`, `upload_id` and `filing` | 422 | `IngestRequestError` |
| `ingest-report` for an `upload_id` nothing was uploaded to, or a `filing` that is not published | 404 | `ReportSourceNotFoundError` |
| An upload that is too large, is not what its name says, or is not a report file | 422 | `ReportSourceError` |
| `ingest-report` for a report that cannot be read or does not check | 422 | `ReportImportRefusedError` (`detail` begins "The report was not loaded." and gives each reason as a sentence) |
| `ingest-report` with `replace_existing: false`, for an entity that holds a report for the same period end and kind | 409 | `ReportAlreadyHeldError` (`detail` names the report held) |
| `set-report-mapping` with `replace_reviewed: false`, for a company whose mapping into the framework has been reviewed | 409 | `ReviewedMappingError` (`detail` names the mapping, who reviewed it and when) |
| `standardize-report` with `replace_reviewed: false`, where the standardized report it would replace was made through a reviewed mapping | 409 | `ReviewedReportError` (`detail` names the report and its mapping's id, version and status) |
| A mapping or a standardization that names something not in the graph, or a framework it cannot use | 422 | `StandardizeError` (`detail` names each problem) |
| `adjust-report` on a total, a line with no value, or an adjustment that is not standing | 422 | `StandardizeError` |
| `dispose-check` on a total that is not failing, or a disposition that is not standing or no longer holds | 422 | `DispositionError` |
| The same `Idempotency-Key` sent with a different body | 409 | — |

### Errors by layer

Three conditions say the investor surface isn't there for a graph, and each layer reports them differently:

| Condition | REST operations | GraphQL investor fields |
| --- | --- | --- |
| `ROBOINVESTOR_ENABLED` is off on the deployment | HTTP 404 `Not Found`: the routes aren't mounted | Absent from the schema, so querying one is a validation error (`Cannot query field …`) |
| The graph doesn't carry the `roboinvestor` extension (a RoboLedger graph, say) | HTTP 403 "roboinvestor is not provisioned for this graph" | `EXTENSION_NOT_PROVISIONED` |
| The graph carries the extension but its extensions schema hasn't been created | HTTP 404 "Investor module not initialized." | `INVESTOR_NOT_INITIALIZED` |

Subgraph ids and shared repositories such as `sec` are refused by the REST operations with HTTP 403 as well. The usual cause of `EXTENSION_NOT_PROVISIONED` is pointing `GRAPH_ID` at a RoboLedger graph.

## Gotchas

**Money is cents, not dollars.** `"cost_basis": 1850000` means $18,500.00. This is the single most likely mistake. The envelope's `*_dollars` fields are display conveniences; the stored cents are authoritative.

**Securities are not minted by portfolio operations.** A position references an existing `security_id`. `create-portfolio-block` and `update-portfolio-block` never create securities. An unknown `security_id` returns HTTP 404 (`SecurityNotFoundError`), and because writes are atomic, the entire portfolio block is rejected.

**One active position per (portfolio, security).** A unique partial index blocks a second active position for the same security in the same portfolio. A violation returns HTTP 409 (`DuplicateActivePositionError`). Dispose the existing position first, or update it in place.

**Delete requires confirmation when active positions exist.** `delete-portfolio-block` returns HTTP 409 (`ActivePositionsRequireConfirmationError`, message includes the active count) unless you pass `confirm_active_positions: true`. Disposed-only portfolios delete without the flag.

**Position deltas must target the right portfolio.** In `update-portfolio-block`, a position id belonging to a different portfolio returns HTTP 409 (`PositionPortfolioMismatchError`); an unknown id returns HTTP 404 (`PositionNotFoundError`).

**Security delete is soft.** `delete-security` only sets `is_active=false`. Historical positions that reference the security stay valid.

**`source_graph_id` alone does not link an issuer.** It links only if the issuer has already shared a report into this graph, materializing the issuer `Entity` with a matching `source_graph_id` in its metadata. Otherwise the security is created with `entity_id` NULL and links once that report arrives.

**The GraphQL URL is not roboinvestor-prefixed.** Reads go to `/extensions/{graph_id}/graphql`, not `/extensions/roboinvestor/{graph_id}/graphql`. The graph is scoped by the URL path; there is no `graphId` query argument.

**Some vocabularies are open.** `quantity_type` (for example `shares`, `units`, `percentage`, `principal`), `valuation_source` (for example `manual`, `report_derived`, `market`, `formula`, `broker_statement`), `strategy`, and a position's `status` are treated as open vocabularies rather than fixed enums. Use the OpenAPI spec and GraphQL introspection for the values your deployment accepts.

## Surface Scope

The RoboInvestor surface covers private-company portfolio management:

- Security master data: create, update, soft-delete.
- Portfolio Block writes: create, update (with add / update / dispose position deltas), delete (with active-position confirmation).
- GraphQL reads across portfolios, securities, positions, holdings, and the assembled Portfolio Block.
- Cross-graph issuer linking via `source_graph_id` and the report-sharing handshake.
- Issuers that keep their books elsewhere, and their reports ingested from a holon, a Tavi model or rows.

Atom-level portfolio and position CRUD endpoints do not exist — all portfolio and position writes go through the Portfolio Block. The surface is deliberately narrow; the molecule is the contract.

## Self-hosted deployments

On your own stack, `just demo-roboinvestor` drives the whole surface end-to-end and is the executable proof of the [cross-graph handshake](#cross-graph-issuer-linking): it provisions the **Meridian Ventures Fund I** investor graph, with the `roboinvestor` extension alone, into the `roboinvestor_demo` slot of `.local/config.json`, provisions an issuer graph (the SaaS startup scenario) into `saas_startup`, and performs the report share that links the two. Its flags drive each half separately — `--issuer <id>` targets an existing issuer graph, `--reload-issuer` rebuilds it, `--skip-share` stops short of the share so you can watch a security sit unlinked, and `--revoke` shares, then revokes and verifies the teardown. `--dry-run` previews the portfolio without writing anything.

The `graph_id` is nested under `graphs.<slot>.graph_id` — not a top-level key. **Name the slot; do not pick one positionally:** `to_entries[0]` typically grabs a RoboLedger graph.

```bash
jq -r '.graphs | keys[]' .local/config.json
GRAPH_ID=$(jq -r '.graphs.roboinvestor_demo.graph_id' .local/config.json)
```

## Related Documentation

**Guides:**

- **[Extensions Surface Overview](Extensions-Surface-Overview.md)** - The shared `/extensions/{...}/operations/{op}` envelope, CQRS, and idempotency contract this surface inherits.
- **[GraphQL Reads](GraphQL-Reads.md)** - The typed read surface where the investor query fields live.
- **[RoboLedger Demo Walkthrough](RoboLedger-Demo-Walkthrough.md)** - The sibling issuer-side product, on the same extensions envelope contract.

**Codebase Documentation:**

- **[GraphQL README](https://github.com/RoboFinSystems/robosystems/blob/main/robosystems/graphql/README.md)** - Strawberry extensions surface, Pydantic auto-derivation, and resolver patterns.
- **[Operations README](https://github.com/RoboFinSystems/robosystems/blob/main/robosystems/operations/README.md)** - Business workflow orchestration and the operations kernel.
- **[Extensions Models README](https://github.com/RoboFinSystems/robosystems/blob/main/robosystems/models/extensions/README.md)** - The schema-per-graph OLTP models behind securities, portfolios, and positions.

**API Reference:**

- **[RoboInvestor API reference](https://robosystems.ai/docs/extensions/roboinvestor)** - Full request and response schemas for all eight operations.

## Support

- [Issues](https://github.com/RoboFinSystems/robosystems/issues)
- [Technical docs](Home.md)
- [Projects](https://github.com/orgs/RoboFinSystems/projects)
- [Discussions](https://github.com/orgs/RoboFinSystems/discussions)
