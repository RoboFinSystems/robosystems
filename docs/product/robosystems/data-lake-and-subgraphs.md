---
title: Data lake, subgraphs and backups
description: Stage and query tables, build a graph of your own in a subgraph, and download backups. All of it lives on the graph's instance.
order: 9
section: In the app
---

These pages are for working on the graph itself: the tables it is loaded from, a graph of your own that you and your AI client can write to, and a copy you can take away. They are in the app at [robosystems.ai](https://robosystems.ai) once a graph is selected. Shared repositories hide the data lake, schema and subgraphs, and their backups are download-only.

## Data Lake

**Data Lake** holds the selected graph's staging tables, which you can query with SQL.

- **On a generic graph**, one you model yourself, upload Parquet files into a staging table you name, new or existing. **Ingest to Graph** loads them into the graph.
- **On a RoboLedger or RoboInvestor graph**, there is nothing to upload. The staging tables are built from the graph's accounting or portfolio records, and **Sync to Graph** brings the graph up to date with them. Tick **Rebuild entire graph** to start it clean.

Uploading, querying, ingesting and syncing use no credits.

## Schema

**Schema** lists the node labels in the graph with their properties, and the relationship types with the nodes they connect. The **Export Schema** tab shows it as JSON you can copy. On a generic graph this is how you see what you loaded. On a RoboLedger or RoboInvestor graph the schema is the platform's.

## Subgraphs

A **subgraph** is a graph of your own beside the main one, and the one place on the platform where you, or the AI client working for you, write a graph directly. A main graph is rebuilt from its source, your books or the files in its data lake, so nothing is written to it by hand. A subgraph has no source behind it. You decide what tables it has and what goes in them, and it stays as you left it.

A new subgraph starts one of three ways: with the parent graph's tables, either without rows or holding a copy of the parent's data; with a small set of knowledge tables (concepts, observations and sessions) for what an AI client works out; or with no tables at all, ready for a model of your own. Whichever way it starts, you can add tables later.

It has its own data, runs on the parent's instance, and shares the parent's permissions and credits. Each tier allows a set number. See [Graphs, tiers and credits](graphs-tiers-and-credits.md).

### What people put in one

- **A copy of the main graph to work on.** Ask for a subgraph that starts as a copy of the parent's data, then change it freely: try a different structure, test a query, rework figures for a what-if. The copy is taken when the subgraph is created and doesn't follow the parent afterwards.
- **A model of your own.** Customers and contracts, a cap table, a supplier network, research notes linked to the companies they are about. You name the node and relationship tables and their properties, then add the rows.
- **Data from somewhere else.** Load Parquet files straight into the subgraph's tables, a file per table, with no pipeline to set up.
- **What an AI client works out.** A client connected to all your graphs can read your books or the SEC filings and write what it finds into a subgraph as nodes and relationships, where the next conversation can query it.

### Working in one from an AI client

Connect a client and ask in plain language. In a subgraph it can:

- **Shape the schema.** Create node tables and the relationship tables that join them, add, rename or drop a property, and drop a table. Properties hold text, whole numbers, decimals or true/false.
- **Write rows.** Create, update and delete nodes and relationships with Cypher, one statement at a time or up to 1,000 rows in a call.
- **Load in bulk.** For more rows than that, or for long text, upload a Parquet file per table and import them. This needs a client that can run commands, such as Claude Code or Cursor.
- **Read it back.** Query with Cypher and read the schema, the same as on any graph.

Writing needs a role that allows it; a read-only member can still query. A row can only carry the properties its table declares, so the schema comes first.

A subgraph is a graph and nothing more. The ledger and close tools, documents and memory stay with the parent graph. Through the every-graph address they are still one call away, on the parent.

### In the app

Open **Subgraphs** to list them and create one. A subgraph created here starts with the parent graph's tables and no rows. Each one has **Connect**, which opens the **MCP** page with that subgraph's own address, so you can connect an AI client to it the same way you connect the parent. You can also back up or delete a subgraph from its row.

Developers who create subgraphs as they work can skip the separate connection: the every-graph address, `https://api.robosystems.ai/v1/mcp/graphs`, reaches a new subgraph on the next call, so a client can create one, define its tables and fill it in a single conversation. See [For developers](connect-an-mcp-client.md#for-developers).

## Backups

Every graph and subgraph is backed up automatically each night. **Backups** lists those copies and lets you make your own: create one, choose how many days to keep it (up to your tier's limit, 7 days on Standard), wait for it to finish, and download it. Backups you make yourself are limited per day by tier (two a day on Standard); the nightly ones don't count against that. Downloads are limited per month on every graph, and on a repository you can download the system-generated backups only.

There is no restore button in the app. A RoboLedger or RoboInvestor graph rebuilds from its own records with **Sync to Graph**. A generic graph rebuilds from the files still in its data lake: run **Ingest to Graph** with **Rebuild entire graph**. For anything else, contact support.

## Try asking

- "Which subgraphs does this graph have?"
- "Create a subgraph that starts as a copy of this graph, so we can try a different model without touching the main one."
- "Create a subgraph for our customer contracts: a table for customers, one for contracts, and the link between them."
- "Load these Parquet files into the subgraph's tables."
- "Create a backup of this graph."

## Go deeper

- [Subgraphs](https://robosystems.ai/docs/technical/graphs-and-multi-tenancy#subgraphs): what a subgraph shares with its parent and what it doesn't.
- [The three-layer pipeline](https://robosystems.ai/docs/technical/file-uploads#the-three-layer-pipeline): how uploaded files are staged, queried and loaded into a graph.
