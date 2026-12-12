# RoboSystems Technical Documentation

RoboSystems is the open-source knowledge graph for finance. It is the knowledge layer for finance AI: it gives your AI agents the ledger and documents you already have, and public companies' filings, as structured, traceable data, on your infrastructure, with the model you choose. Three kinds of graph run on one platform: ledger graphs ([RoboLedger](https://roboledger.ai), the general ledger built on it), the SEC shared repository, and graphs you model yourself from your own schema ([Custom Graph Schema](Custom-Graph-Schema.md)), loaded from Parquet and queried with Cypher. The ledger and the SEC repository share the RoboSystems ontology, labelled in XBRL's standard terms wherever XBRL has one; a graph you model yourself takes your own schema. All three run on LadybugDB. Ledger reports use rs-gaap, the RoboSystems reporting taxonomy ([Taxonomy & Frameworks](Taxonomy-and-Frameworks.md)), and leave as XBRL 2.1 or a holon (RDF). Subgraphs give your AI a workspace it extends over MCP. [RoboInvestor](https://roboinvestor.ai) runs on it too: equity research on public companies, a fund's positions with their terms, and the reports portfolio companies share from RoboLedger.

**Every tenant gets their own graph** — not a row-level slice of a shared table, but a dedicated graph database on its own instance with a dedicated OLTP schema behind it. Your schema, your taxonomies, and your calculation structures live in it as artifacts you can read, export, and take with you.

**Run it yourself, free.** The software is open source (Apache 2.0 and MIT). Run it [on one server](Self-Hosting-on-a-Server.md), [in your own AWS account](Bootstrap-Guide.md) with the repository's GitHub Actions CI/CD, or [with open-weight models](Self-Hosted-AI-Models.md) on your own hardware.

These pages are the technical documentation for using, operating, and building on the platform. Their examples call the hosted API at `https://api.robosystems.ai`; to run the platform yourself, start with [Local Development](Local-Development.md). They are organized by what you are doing: starting out, building on the API, connecting AI, querying the SEC repository, working with the RoboLedger and RoboInvestor extensions, the concepts underneath them, running your own stack, and hands-on demos.

**Which docs do you need?** To *use* RoboSystems, RoboLedger or RoboInvestor through Claude, ChatGPT or any MCP client, start with the product guides: [robosystems.ai/docs/guides](https://robosystems.ai/docs/guides), [roboledger.ai/docs](https://roboledger.ai/docs) and [roboinvestor.ai/docs](https://roboinvestor.ai/docs). To *build on* the platform or run it yourself, you are in the right place. For one endpoint's exact request and response, see the [API reference](https://robosystems.ai/docs/api).

## Start Here

Orientation: which docs you need, a first authenticated call, the vocabulary, and the system design.

- **[Quick Start](Quick-Start.md)** - From a new account to your first authenticated query and a connected AI client
- **[Core Concepts](Core-Concepts.md)** - The vocabulary: graphs, tiers, blocks, operators, operational vs analytical
- **[Architecture Overview](Architecture-Overview.md)** - System design and components

## Build on the API

The contracts every integration relies on, and the core graph surface.

- **[Authentication & API Keys](Authentication-and-API-Keys.md)** - The X-API-Key header for technical access, and the JWT boundary
- **[Operations Contract](Operations-Contract.md)** - The envelope, sync and async, idempotency, and the progress stream every write shares
- **[Errors & Rate Limits](Errors-and-Rate-Limits.md)** - The error body, what each status means, rate-limit headers, and insufficient credits
- **[Versioning & Compatibility](Versioning-and-Compatibility.md)** - What stays stable under /v1, and the two-tier SDK contract
- **[Graphs & Multi-Tenancy](Graphs-and-Multi-Tenancy.md)** - The graph_id model, tiers, and subgraphs
- **[Graph Operations](Graph-Operations.md)** - Backups, subgraphs, materialize, tier changes
- **[Querying the Analytical Graph](Querying-the-Analytical-Graph.md)** - Ad-hoc Cypher over the analytical (OLAP) graph
- **[File Uploads](File-Uploads.md)** - Staging tables and bulk loading for generic graphs
- **[Credits & Billing](Credits-and-Billing.md)** - The credit model: only AI operations consume credits
- **[Building Custom Integrations](Building-Custom-Integrations.md)** - The three integration lanes, and where each is documented
- **[Build a Ledger Integration](Build-a-Ledger-Integration.md)** - Tutorial: post events from an outside system into a RoboLedger graph

## Connect AI, Documents & Search

The MCP server, the operators, and the document and memory planes.

- **[AI Operators & MCP](AI-Operators-and-MCP.md)** - The MCP surface, connecting clients, and the operator endpoint
- **[The MCP Bridge](The-MCP-Bridge.md)** - The MCP endpoints for a client that only runs local servers: every graph an API key covers, or one
- **[Search & AI Retrieval](Search-and-AI-Retrieval.md)** - Index documents and retrieve them, and semantic memory
- **[Document Management](Document-Management.md)** - The document store on a graph

## Shared Repositories (SEC)

Platform-managed public datasets you subscribe to and query.

- **[Shared Repositories](Shared-Repositories.md)** - Subscribing, access, and snapshots
- **[SEC Data Model & Query Rules](SEC-Data-Model-and-Query-Rules.md)** - The SEC graph's model and the four rules that decide whether a number is right

## RoboLedger & RoboInvestor

The per-graph extensions: typed reads, command writes, and the workflows built on them.

- **[Extensions Surface Overview](Extensions-Surface-Overview.md)** - The URL topology, three sub-surfaces, and feature flags
- **[GraphQL Reads](GraphQL-Reads.md)** - Typed reads over the operational (OLTP) graph
- **[RoboLedger Operations](RoboLedger-Operations.md)** - The catalog of ledger operations and analytical views
- **[Group Consolidation](Group-Consolidation.md)** - The reporting group end to end: treatment, charts and mapping, the consolidating entries, the group close, a member's lifecycle, and the statements
- **[QuickBooks Sync & Write Policy](QuickBooks-Sync-and-Write-Policy.md)** - Sync windows, the book of record, write-back, and reconciling items
- **[Connections & Bank Feeds](Connections-and-Bank-Feeds.md)** - Connecting a bank feed over the API, routing its accounts, working its lines through the Inbox, and disconnecting
- **[Chart of Accounts Mapping](Chart-of-Accounts-Mapping.md)** - The mapping model, auto-map vs suggestions, and the closed-period lock
- **[Period Close](Period-Close.md)** - The fiscal calendar, blockers, the close and its receipt, reopening
- **[Receivables & Payables](Receivables-and-Payables.md)** - Open items, settlement document by document, aging at a date, the control-account tie-out, and intercompany pairs
- **[Forecasting & Metrics](Forecasting-and-Metrics.md)** - Forecast scenarios, the four drivers, plan history, and metrics
- **[RoboInvestor Operations](RoboInvestor-Operations.md)** - Portfolios, securities, positions, issuer linking, and receiving a report from a company that is not on the platform

## Concepts in Depth

The financial-content model underneath the products. Each concept page has a reference page behind it.

- **[Information Blocks](Information-Blocks.md)** - The envelope that ties numbers to their meaning
- **[Information Block Reference](Information-Block-Reference.md)** - Fields, per-type mechanics, the registry, rule patterns
- **[Event-Driven Ledger](Event-Driven-Ledger.md)** - Events before entries: REA, the three-level ledger, capture, classify, commit
- **[Event Block Reference](Event-Block-Reference.md)** - Fields, vocabularies, transitions, handlers, errors
- **[Taxonomy & Frameworks](Taxonomy-and-Frameworks.md)** - The rs-gaap and fac frameworks, the library, the Taxonomy Block, and the industry classification
- **[Reporting & Rendering](Reporting-and-Rendering.md)** - The calc-DAG, what the renderer derives, reporting styles, views
- **[Serialization & Export](Serialization-and-Export.md)** - Report exports (the holon, the DataBook, a compiled JSON model and XBRL 2.1), checking a holon against its format, and reading them without the platform

## Run It Yourself

Running, deploying, and operating your own stack.

- **[Local Development](Local-Development.md)** - From `just start` to your first authenticated query, and how local differs from hosted
- **[Self-Hosting on a Server](Self-Hosting-on-a-Server.md)** - The stack on one machine on your network: a name, a certificate, one port, users and keys, MCP from laptops
- **[Windows Setup (WSL2)](Windows-Setup-with-WSL2.md)** - Set up WSL2 and run the stack on Windows
- **[Self-Hosted AI Models](Self-Hosted-AI-Models.md)** - Run the operators on open-weight models through any OpenAI-compatible endpoint
- **[Connecting QuickBooks Locally](Connecting-QuickBooks-Locally.md)** - Run real QuickBooks OAuth against a local stack
- **[Connecting Bank Feeds Locally](Connecting-Bank-Feeds-Locally.md)** - Turn on the Mercury and Plaid bank feeds on a self-hosted stack
- **[Bootstrap Guide](Bootstrap-Guide.md)** - Set up AWS OIDC federation and GitHub Actions to deploy your own
- **[Enterprise SSO & SCIM](Enterprise-SSO-and-SCIM.md)** - OIDC login and SCIM 2.0 provisioning for dedicated and self-hosted deployments
- **[Security & Compliance](Security-and-Compliance.md)** - The security posture, built-in controls, and optional compliance stacks
- **[Pipeline Guide](Pipeline-Guide.md)** - Data pipelines and the Dagster architecture

## Demos

Hands-on walkthroughs against a local stack.

- **[RoboLedger Demos](RoboLedger-Demo-Walkthrough.md)** - The synthetic Cascade demo and the Driftline and Cadence showcase scenarios
- **[SEC XBRL Pipeline](SEC-XBRL-Pipeline.md)** - Load and query real SEC financial filings
- **[Custom Graph Schema](Custom-Graph-Schema.md)** - Design, build, and query a custom graph

## Reference

- **[Component READMEs](https://github.com/RoboFinSystems/robosystems?tab=readme-ov-file#documentation)** - Detailed technical docs in the codebase
- **[API reference](https://robosystems.ai/docs/api)** - API reference with machine-readable OpenAPI spec

## Support

- [Issues](https://github.com/RoboFinSystems/robosystems/issues)
- [Technical docs](Home.md)
- [Projects](https://github.com/orgs/RoboFinSystems/projects)
- [Discussions](https://github.com/orgs/RoboFinSystems/discussions)
