---
title: Graphs, tiers and credits
description: What a RoboSystems graph is, how tiers differ, what uses credits and what doesn't, and what happens when a graph runs out.
order: 5
section: Working with graphs
---

Everything in RoboSystems lives in a graph, and every graph runs on its own tier with its own monthly credits. This page explains what you're choosing when you create one, and what you're spending when you use it.

## Graphs

A **graph** is one reporting group's own database: its books, reports, plans, documents and memory. Most graphs hold one company; a holding company and its subsidiaries can share one, each keeping its own books. Each graph runs on a dedicated instance, so no other organization's data or workload shares it.

Graphs belong to an **organization**. Organization owners and admins create them with **Create Graph** in the app, and creating one starts a subscription on the organization's payment method. Members work on the graphs they've been given access to. An organization has a limit on how many graphs it can create; if you reach it, the app lets you ask for more.

**Create Graph** first asks for the kind of graph. An **entity graph** is built around a company, and you choose which products it runs, either, both or neither:

- **RoboLedger** for accounting: QuickBooks sync, statements, forecasts, the month-end close. See the [RoboLedger docs](https://roboledger.ai/docs).
- **RoboInvestor** for private-company portfolios, securities and positions, and for the reports portfolio companies send you: shared from RoboLedger, or loaded from a PDF or a spreadsheet. See the [RoboInvestor docs](https://roboinvestor.ai/docs).
- **Neither**, for a company graph without either product yet.

A **generic graph** is for data you model and load yourself, from files you upload. It is created on the Standard tier.

**Shared repositories** are graphs you subscribe to rather than create. The SEC filings are one: read-only, the same for every subscriber. See [Analyze SEC filings](sec-filings.md).

## Tiers

Every graph you create has a tier. The tiers are named for what you get, a dedicated instance of a given size:

| Tier | For |
|---|---|
| **Standard** | One company's books and reporting, or a small group's |
| **Large** | Heavier use, more history, more experiments alongside |
| **XLarge** | The largest graphs and workloads |

Larger tiers come with more memory, more storage, more subgraphs, longer backup retention and more monthly credits. The current figures and prices are on the [pricing page](https://robosystems.ai/pricing). The same offering is published for programs at `https://api.robosystems.ai/v1/offering`, which needs no sign-in.

Standard is self-serve. Large and XLarge may be set up on request: when **Create Graph** marks a tier **Provisioned on request**, choose **Request access** and we'll set it up. If Standard is full, it offers **Request access** in the same way.

## Subgraphs

A **subgraph** is a graph of your own beside the main one, which you or your AI client can write to directly: a copy of the main graph for a what-if, or a model you define yourself. See [Subgraphs](data-lake-and-subgraphs.md#subgraphs). It has its own data, runs on its parent's instance, shares its parent's permissions and credits, and connects to an AI client with its own address. Each tier allows a set number of subgraphs.

## Credits

Credits pay for AI that runs **inside** RoboSystems. Most work doesn't use any.

**Uses credits:**

- AI analysis run on a graph from within RoboSystems.
- AI mapping of a chart of accounts to reporting concepts, which RoboLedger runs on a company's first QuickBooks sync.

**Uses no credits:**

- Everything an AI client does through MCP: every tool call, on your graphs and on the SEC filings. The model runs in Claude or ChatGPT; RoboSystems answers with data.
- Queries, reports, statements, searches and documents.
- Syncs, uploads, imports, backups and exports.

Each graph gets its tier's credits every month, on the 1st (UTC). The balance resets rather than accumulates, so unused credits don't carry over. Subgraphs draw on their parent's credits. An SEC subscription carries its own monthly credits for AI analysis on the SEC graph.

**If a graph runs out**, AI analysis is refused with an insufficient-credits message until the next monthly refill. Everything else, MCP tools included, keeps working.

**Watching usage:** the app's **Usage** page shows each graph's balance, recent transactions and rate limits. The same is available over the API at `GET /v1/graphs/{graph_id}/credits`.

## Try asking

- "Which subgraphs does this graph have?"
- "Create a subgraph so we can try a different model without touching the main graph."

## Go deeper

- [The credit model](https://robosystems.ai/docs/technical/credits-and-billing#the-credit-model): what consumes credits, what is free, and how balances are checked.
- [Graph tiers](https://robosystems.ai/docs/technical/graphs-and-multi-tenancy#graph-tiers): what each tier provisions.
