# Serialization & Export

A published RoboLedger report downloads as a file in five formats: the holon (JSON-LD), a DataBook (Markdown), an Excel workbook, Tavi JSON, and an XBRL 2.1 package. This page covers what each format contains, what each leaves out, how to download one, and how someone without an account can read it.

**Quick Start:** Publish a report with `create-report`, then query the `reportDownloadUrl` GraphQL field for a short-lived link to the file. With no `format`, the link is to the holon.

> **Running your own stack?** Every example here works against a local deployment: use `http://localhost:8000` and the key from `just demo-user`. See [Local Development](Local-Development.md).

## Table of Contents

- [Overview](#overview)
- [Prerequisites](#prerequisites)
- [What a Report Bundle Carries](#what-a-report-bundle-carries)
- [When a Bundle Is Made](#when-a-bundle-is-made)
- [Downloading a Bundle](#downloading-a-bundle)
- [Downloading from Code](#downloading-from-code)
- [What's Inside Each Format](#whats-inside-each-format)
- [Reading an Export Without the Platform](#reading-an-export-without-the-platform)
- [Validation](#validation)
- [Changing What a Report Contains](#changing-what-a-report-contains)
- [Troubleshooting](#troubleshooting)
- [Self-hosted deployments](#self-hosted-deployments)
- [Related Documentation](#related-documentation)
- [Support](#support)

## Overview

A published report is not a rendered document. It is a structured object: the report's facts, periods, concept declarations, presentation and calculation networks, and the [Information Block](Information-Blocks.md) for each statement. The holon, the Tavi and the XBRL 2.1 package are projections of that one assembled object, so they cannot disagree with each other; the DataBook and the workbook are written from the holon itself.

| Format | `format` value | What it is for |
| --- | --- | --- |
| **Holon JSON-LD** | `HOLON_JSONLD` | The report's anchor file, stored at publish, and the default download: JSON-LD in dataset form, as named graphs; opens in xbrlkit, and reads with any RDF library |
| **Holon JSON-LD with lineage** | `HOLON_JSONLD_LINEAGE` | The same holon with a fourth named graph, `#lineage`: the ledger lines, entries and events behind every frozen figure, so a reader with the file can trace a number to the books. For the graph's own members; built on first download. See [Lineage](#lineage) |
| **DataBook** | `DATABOOK` | The holon as a document to read: Markdown tables whose values link to their facts in the holon, the text blocks in full, and the same facts as RDF beneath each section. Written from the stored holon on first download. See [DataBook](#databook) |
| **Workbook** | `WORKBOOK` | The holon as an Excel file: a sheet per section, a row per line, a column per period, each line's breakdowns beneath it. Every number is the reported fact and no cell is a formula. Written from the stored holon on first download. See [Workbook](#workbook) |
| **Tavi** | `TAVI` | One compact JSON file in XBRL International's Project Tavi format, the form the SEC pipeline also publishes beside each filing; opens in xbrlkit |
| **XBRL 2.1** | `XBRL_2_1` | A standard XBRL 2.1 package for regulators and XBRL tooling |

## Prerequisites

- A RoboSystems account and an API key; see [Quick Start](Quick-Start.md)
- A graph with the RoboLedger extension, ledger data, a chart-of-accounts mapping, and at least one published report

## What a Report Bundle Carries

Every format is built from the same contents:

| Content | What it holds |
| --- | --- |
| Entity | The reporting entity: name, legal name, tax id, country |
| Periods | The report's period columns, and each distinct period its facts use (instant or duration) |
| Reporting style | The entity's Reporting Style, by **id** (a UUID). The four-segment code such as `BSC-CORP-IS02-CF1` belongs to the Style itself; resolve the id against it to get the code. |
| Framework pins | The framework versions the report was built against: `rs-gaap@v1` and the frameworks it depends on. |
| Concepts | A declaration for each concept the report uses: qname, label, balance type, period type, abstract or not, monetary or not |
| Networks | The presentation, calculation, and definition arcs, grouped by network |
| Units | For example `iso4217:USD` |
| Facts | Each fact with its concept, period, unit, entity, value, decimals, FactSet, and the structure it is pinned to |
| Information Blocks | One envelope per statement network, with its display order |
| Report metadata | Report id, generation number, filing status and date, the report it supersedes, and sharing provenance |

## When a Bundle Is Made

The holon is built and stored as part of publishing. `create-report` and `regenerate-report` write it inside the publish itself: if the file cannot be stored, the publish fails, so there is no published report without its file.

Each publish writes a **generation**. The first publish is generation 1, and each `regenerate-report` rewrites the report's live columns from the current ledger and writes the next one; a column whose period is closed is frozen and keeps its facts. `file-report` also stamps a new generation, so the filed record's downloads carry its filing date. A download stamps one too when the report's live columns have moved since its holon was built (an open month that took postings since), so the file matches the report as it stands; a published report whose holon was never stamped gets its first one the same way. A generation never changes once written, and earlier generations are kept. `reportDownloadUrl` returns the current generation and tells you its number.

The holon exists from the moment of publish. The Tavi, XBRL and lineage-holon files are built for a generation the first time someone asks for them, then kept, so later downloads of that generation are immediate. Because a generation is immutable, a cached file can never be stale.

```bash
export ROBOSYSTEMS_API_KEY=rfs...   # Settings → API keys at robosystems.ai
export GRAPH_ID=kg...               # from GET /v1/graphs or the app's graph selector

curl -X POST "https://api.robosystems.ai/extensions/roboledger/$GRAPH_ID/operations/create-report" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: $(uuidgen)" \
  -d '{
    "name": "FY2025 Annual Report",
    "taxonomy_id": "rs-gaap",
    "mapping_id": "struct_01K8...",
    "period_start": "2025-01-01",
    "period_end": "2025-12-31",
    "period_type": "annual",
    "comparative": true
  }'
```

`mapping_id` is the id of the graph's chart-of-accounts mapping structure, a `struct_…` id; see [Chart of Accounts Mapping](Chart-of-Accounts-Mapping.md). The `id` in the response's `result` is the `report_id` you download with.

## Downloading a Bundle

Downloads are a GraphQL read field, not a REST resource: a download is a read of stored state, so it lives with the other report reads.

```text
POST /extensions/{graph_id}/graphql
{ reportDownloadUrl(reportId:, format:, expiresIn:) { … } }
```

| Argument | Default | Notes |
| --- | --- | --- |
| `reportId` | | Required; the report's id |
| `format` | `HOLON_JSONLD` | `HOLON_JSONLD`, `HOLON_JSONLD_LINEAGE`, `DATABOOK`, `WORKBOOK`, `TAVI`, or `XBRL_2_1` |
| `expiresIn` | `300` | Lifetime of the link in seconds, 60 to 3600 |

Every format answers with the same envelope: a short-lived signed link that the client follows to fetch the file. The API never streams the bytes itself.

```bash
curl -X POST "https://api.robosystems.ai/extensions/$GRAPH_ID/graphql" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"query":"{ reportDownloadUrl(reportId: \"'"$REPORT_ID"'\") { downloadUrl expiresAt contentType format generationCount omittedContent } }"}'
```

```json
{
  "downloadUrl": "https://…",
  "expiresAt": "2026-06-11T19:05:00Z",
  "contentType": "application/ld+json",
  "format": "holon-jsonld",
  "generationCount": 1,
  "omittedContent": []
}
```

```bash
curl -L "<downloadUrl>" -o report.holon.jsonld
```

Pass `format: HOLON_JSONLD_LINEAGE` (`-o report.lineage.holon.jsonld`), `format: DATABOOK` (`-o report.databook.md`), `format: WORKBOOK` (`-o report.xlsx`), `format: TAVI` (`-o report.tavi.json`) or `format: XBRL_2_1` (`-o report.zip`) for the others; the query and the envelope are the same.

| Format | `format` in the response | `contentType` |
| --- | --- | --- |
| `HOLON_JSONLD` | `holon-jsonld` | `application/ld+json` |
| `HOLON_JSONLD_LINEAGE` | `holon-jsonld-lineage` | `application/ld+json` |
| `DATABOOK` | `databook` | `text/markdown; charset=utf-8` |
| `WORKBOOK` | `workbook` | `application/vnd.openxmlformats-officedocument.spreadsheetml.sheet` |
| `TAVI` | `tavi` | `application/json` |
| `XBRL_2_1` | `xbrl-2.1` | `application/zip` |

`omittedContent` names report content the chosen format leaves out. It is empty for the holon. The Tavi names four items, `ib_envelopes`, `definition_links`, `framework_pins` and `filing_lifecycle` (see [Tavi](#tavi)); XBRL 2.1 names `disclosure_notes`; the DataBook and the workbook each name what they leave to the holon (see [DataBook](#databook) and [Workbook](#workbook)). The holon is written from the same model as the Tavi and does not carry those four either, though its `omittedContent` is empty: what it has of each section is an `rs:InformationBlock` node naming the section's structure, FactSet and block type, and of the filing lifecycle only `rs:filingDate` on a filed report. The field returns `null` for a `reportId` that does not resolve. Error codes are listed under [Troubleshooting](#troubleshooting).

## Downloading from Code

**From an AI client.** On a graph's MCP connection, the `get-report-bundle` tool returns the same short-lived link, with the same `format` choices (`holon-jsonld` by default, `holon-jsonld-lineage`, `databook`, `workbook`, `tavi`, `xbrl-2.1`). It is meant for a reader on the same machine that loads a file by URL, such as `xbrlkit serve`. The link carries its own credential, so pass it straight to the tool that fetches it rather than into a message. The RoboLedger connector address (`/v1/mcp/roboledger`) does not offer this tool; see [AI Operators & MCP](AI-Operators-and-MCP.md).

**From Python.** The [Python SDK](https://github.com/RoboFinSystems/robosystems-python-client) resolves the link and follows it in one call:

```python
import os
from robosystems_client import RoboSystemsClientConfig, RoboSystemsClients

clients = RoboSystemsClients(
  RoboSystemsClientConfig(
    base_url="https://api.robosystems.ai",
    headers={"X-API-Key": os.environ["ROBOSYSTEMS_API_KEY"]},
  )
)
bundle = clients.ledger.download_report_bundle(
  os.environ["GRAPH_ID"], os.environ["REPORT_ID"], to="report.holon.jsonld"
)
print(bundle.filename, bundle.generation_count, len(bundle.content))
```

`format` defaults to `"holon-jsonld"`; pass `format="tavi"` or `format="xbrl-2.1"` for the others. `to` is optional: without it the bytes come back on `bundle.content`. A report with no stored bundle raises a `GraphQLError` carrying `REPORT_BUNDLE_NOT_AVAILABLE`.

## What's Inside Each Format

### Holon JSON-LD

The report as JSON-LD in **dataset form**: named graphs for the report's scene, boundary, and projection. It is the file stored at publish. It carries the statements, the disclosure notes that XBRL 2.1 leaves out, the Reporting Style, each section's structure and FactSet, and each fact's provenance kind and content hash. The rendered Information Block envelopes, the definition arcs, the framework pins and the filing status are read from the API (`reportPackage`, `report`), not from the file.

### Lineage

`HOLON_JSONLD_LINEAGE` is the holon above with one more named graph, `<report>#lineage`, and one more edge on the facts in `#scene`. A published report is an aggregation of the books; the lineage is the slice of the books that the report's frozen figures stand on, exported with them, so a reader who holds the file can trace a figure to its lines without an account. Only a figure whose column has closed carries lineage: an open column is still accruing, and a live figure has nothing frozen to stand on.

The shape, in PROV-O where PROV-O has the word and `rs:` where it does not:

```
rs:Fact  ─prov:wasDerivedFrom─▶  rs:Contribution          one per account the figure summed, per entity
                                   └─prov:hadMember─▶  rs:LineItem …   every landed line under the account in the window
rs:LineItem  ─rs:entry─▶  rs:Entry  ─rs:transaction─▶  rs:Transaction
     └─prov:wasGeneratedBy─▶  rs:Event  ─prov:wasAssociatedWith─▶  rs:Agent
rs:Event  ─rs:obligatedBy / rs:discharges / rs:replaces─▶  rs:Event         one hop
rs:LineItem / rs:Entry / rs:Transaction / rs:Event  ─rs:entity─▶  rs:LedgerEntity
rs:LineItem  ─rs:account─▶  rs:Account
```

| Node | What it carries |
| --- | --- |
| `rs:Contribution` | `substantiates` (the fact), `entity`, `account`, `amount` (the account's share of the figure, in its natural sign), `lineCount`, `describedLineCount`, `windowStart`/`windowEnd`, `frozenAt`, `hadMember` (every member line, by IRI); when the description is bounded, `describedFrom`, `priorLineCount` and `priorBalance` |
| `rs:LineItem` | `entry`, `account`, `entity`, `debit` or `credit` (dollars), `lineOrder`, `lineDescription`, `flowConcept` (the cash-flow tag as of the freeze), `dimensionMember`, `generatedBy` (its event) |
| `rs:Entry` | `entity`, `entryNumber`, `postingDate`, `postedAt`, `entryType`, `entryStatus` (`posted` or `reversed`), `recordedBy` (how it was recorded: `manual_entry`, `source_sync`, `schedule_derived`, …), `memo`, `transaction`, `generatedBy`, `reversalOf` / `reversedBy`, and on a consolidating entry `adjustmentKind` and `adjustsEntity` |
| `rs:Transaction` | `entity`, `transactionType`, `category`, `amount`, `currency`, `transactionDate`, `dueDate`, `merchantName`, `referenceNumber`, `source`, `generatedBy` |
| `rs:Event` | `entity`, `eventType`, `eventCategory`, `eventClass`, `eventAction`, `eventStatus`, `occurredAt`, `dueDate`, `amount`, `currency`, `source`, `associatedWith` (the counterparty), `obligatedBy`, `discharges`, `replaces`; `rs:Discharge` reifies a split settlement with its `amount` |
| `rs:Agent` | `prefLabel` (the counterparty's name) and `agentType`; never contact or tax details |
| `rs:LedgerEntity` | `prefLabel`, `entityRole` (`operating` or `consolidation`), `parentEntity` — a member of the reporting group; the report's own entity is the `rs:Entity` in `#scene` |
| `rs:Account` | `prefLabel`, `code`, `balance`, `periodType` — a chart-of-accounts account, distinct from the `rs:Element` concepts the report is presented in |

Three rules decide what is in the graph:

- **Members are complete; descriptions are bounded.** Every contribution lists all of its member lines, so the figure's `rs:contentHash` (a SHA-256 over the sorted member ids, the last segment of each `hadMember` IRI) can be recomputed from the file. The lines *described* as nodes, with their entry, transaction, event and counterparty, are those dated inside the report's own columns; a balance-sheet figure reaches back to the opening of the books, and its contribution states `priorBalance` and `priorLineCount` for the lines before `describedFrom`, the way a register states an opening balance.
- **Only landed rows.** `posted` and `reversed` entries, both halves of a reversal naming each other. A superseded row is outside the frozen hash and outside the graph.
- **The hash is the contract.** A figure whose reconstruction does not reproduce its frozen hash gets no `derivedFrom` edge, no contributions and none of its own lines in the file; the refusal is logged, the download's `omittedContent` names it as `lineage:<fact id>`, and such a file is rebuilt on the next request rather than cached. Nothing in the lineage is stored: it is derived from the frozen descriptors and the permanent ledger rows on first download, and a complete file is cached under the report's generation like the Tavi.

Two more things to know when reading the file. The member set and the hash are as of the freeze, and a landed row never changes what it posted, but the rows are described as they stand when the file is first built for that generation: an entry reversed later shows `reversed` and names its reversal, a memo edited later shows the edit. And the file is ledger data — memos, line descriptions and counterparty names — and should be handled as such; the "members only" rule and the download log are the controls. A report whose lineage would describe more than 25,000 lines is refused with a message to publish over a narrower span.

The lineage does not cross a graph boundary. A report shared to another graph is shared without it, and `HOLON_JSONLD_LINEAGE` is refused for a report that was shared in. A reader outside the company gets the file itself, and opens it in the xbrlkit viewer.

### DataBook

The holon as a document a person reads. It is to the holon what inline XBRL is to XBRL: a rendering with the facts in it, where the full structure lives in the other file. A [DataBook](https://github.com/kurtcagle/databook) is a Markdown file with YAML frontmatter that says what the document is and how it was made, prose and tables, and typed data blocks.

Each section of the report is one of its information blocks: a table of its consolidated values with a column for every period, then its text blocks in full, with their own headings, lists and tables. A total reads beneath the lines it sums. Every value, and every text block's label, is a link to its fact in the holon's `#scene` graph:

```markdown
| | 2025-01-01 to 2025-12-31 |
|---|---:|
| **Revenues** | [85,000.00][f20] |
| **Operating Expenses** | [79,836.65][f23] |

[f20]: <https://robosystems.ai/report/rpt_01M5…/fact/fact_01M5…>
```

Beneath each section a Turtle block gives its `rs:InformationBlock` node, which names the section's fact set and structure, and the facts in the table. The structure itself, which says how the section is arranged and adds up, stays in the holon. The blocks name `#scene` as where they come from (`xbrl:source-graph`) and never as a graph to load into, so a DataBook tool that pushes the document to a triplestore cannot replace the holon's graph with this extract.

The document adds no commentary of its own. Where the holon has more of a section than is printed, one line counts it.

The document carries the facts and points at the rest. Its frontmatter names the holon as its primary input, by IRI and by SHA-256, and lists the holon's named graphs with what the document does with each: `#scene` is projected, while `#projection`, `#boundary` and `#lineage` are referenced by IRI. So `omittedContent` on this format names what stays in the holon: `dimensional_facts` (values broken out by segment or another axis), `presentation_links`, `calculation_links`, `definition_links`, `ib_envelopes`, `framework_pins` and `filing_lifecycle`. It also carries the holon's validation verdict: each named graph against the holon format's shapes, and whether the report foots and balances.

It is written from the stored holon, never from the rows, so a received report has one whenever its holon is in storage. The first download writes it and later ones reuse it; `xbrlkit databook report.holon.jsonld` writes the same document from a holon on your own machine.

### Workbook

The holon as an Excel file, for a reader who opens a spreadsheet. A contents sheet names the holon by IRI and by SHA-256 and lists every sheet with its counts; then there is one sheet per section of the report, in the report's order.

On a section's sheet a row is a line the section presents and a column is a period. Under a line sit its breakdowns, one row per member of the section's own axes, so unlike the DataBook the workbook carries the values broken out by segment or another axis. Each row also names its unit and its concept.

What it does to the facts, all of it stated on the contents sheet:

- **Every number is the reported fact, written as a number.** No cell holds a formula, so a total is the reported total and nothing is recomputed.
- **A balance is read into the period it opens or closes**, so a roll-forward reads as it prints: the beginning balance and the ending balance sit in the period's own column.
- **A line presented with a negated label shows its value with the sign reversed**, as the statement prints it, and a `Sign` column marks the line.
- **A period only a stray fact or two is dated on has no column.** The contents sheet counts the facts each section holds beside those it shows.

`omittedContent` on this format names `sparse_period_facts` (the facts left out by that last rule), `presentation_links`, `calculation_links`, `definition_links`, `ib_envelopes`, `framework_pins` and `filing_lifecycle`.

It is written from the stored holon, never from the rows, so a received report has one whenever its holon is in storage. The first download writes it and later ones reuse it; `xbrlkit workbook report.holon.jsonld` writes the same file from a holon on your own machine.

### Tavi

The report as Tavi JSON: one compact JSON document in Project Tavi, the OIM-family format XBRL International is drafting, the same form the SEC pipeline writes beside every filing. A RoboLedger report and an SEC filing come out in one shape, and one reader handles both. The document is a `documentInfo` header and an `xbrlModel` holding the concepts, labels, networks, groups, units and facts.

Every aspect of a fact, the concept included, is a dimension of it. A fact:

```json
{
  "name": "rpt:fact_01M2…",
  "factDimensions": {
    "xbrl:concept": "rs-gaap:AccountsPayableCurrent",
    "xbrl:period": "2026-09-01T00:00:00",
    "xbrl:entity": "entity:entity_kg1a…",
    "xbrl:unit": "iso4217:USD"
  },
  "factValues": [{ "value": "0", "decimals": 2 }],
  "properties": [{ "property": "rs:structureId", "value": "struct_…" }]
}
```

Periods are written as `xs:dateTime`, where the end is exclusive: the instant above is the close of 31 August 2026, and a fiscal year reads `2025-09-01T00:00:00/2026-09-01T00:00:00`. A text fact carries `xbrl:language` in place of a unit, and its value is the text. Ledger amounts are stated to the cent, so a numeric fact carries `decimals: 2`.

Platform content that Tavi has no built-in slot for rides as **model-defined properties** in the `rs:` namespace (`https://robosystems.ai/vocab/`), each declared in `propertyTypes`:

| Property | On | Holds |
| --- | --- | --- |
| `rs:reportingStyle` | the model | The Reporting Style id |
| `rs:legalName` | the entity | The legal name, when it differs from the name |
| `rs:blockType` | a network | The statement or note kind, such as `balance_sheet` |
| `rs:structureId` | a network, a fact | The structure the network presents, and the one a fact is pinned to |
| `rs:factSetId` | a network | The FactSet the structure's facts belong to |

A section's order is the leading number of its role definition (`0001 - Statement - Balance Sheet`, `0103 - Disclosure - Inventory`), the same shape an SEC filing uses. A fact whose construction is recorded also carries `rs:sourceKind` (`pivot`, `rollup`, `derived`, `asserted`, `document`, …), `prov:wasAttributedTo`, and, once its column is frozen or its text is bound from a document, `rs:contentHash`.

Four items have no place in the file: the Information Block envelopes, the definition arcs, the framework pins, and the filing lifecycle. `omittedContent` lists them (`ib_envelopes`, `definition_links`, `framework_pins`, `filing_lifecycle`).

The Tavi is built from the same generation as the holon on its first download. The format follows XBRL International's working draft, PWD-2026-09-01, and will track it as the draft moves.

### XBRL 2.1

A zip of standard XBRL 2.1 files. Two are always present; the linkbases appear only when they have content, so a package has between two and six files:

| File | Always present | Contents |
| --- | --- | --- |
| `instance.xml` | Yes | Facts, with contexts and units derived from each fact's aspects |
| `report.xsd` | Yes | The schema declaring the report's concepts |
| `report-pre.xml` | When non-empty | Presentation linkbase |
| `report-cal.xml` | When non-empty | Calculation linkbase |
| `report-def.xml` | When non-empty | Definition linkbase |
| `report-lab.xml` | When non-empty | Label linkbase |

The package carries the statements only. Tenant-authored disclosure notes render in the app and ride the holon and Tavi formats, and the download names them in `omittedContent` as `disclosure_notes`. Like the Tavi, the package is built on its first download.

### What each format keeps

XBRL 2.1 has no standard place for the platform-specific content, so the package leaves it out; only the disclosure notes are named in its `omittedContent`. The definition arcs reach a file only in the XBRL package.

| Content | Holon | DataBook | Workbook | Tavi | XBRL 2.1 |
| --- | --- | --- | --- | --- | --- |
| Statement facts | Yes | The consolidated values, as tables and as RDF; values broken out by an axis stay in the holon | Yes, and the values broken out by an axis; not facts on a sparse period | Yes | Yes |
| Presentation and calculation networks | Yes | No (named by their graph in the holon) | No (the lines are in presentation order; the arcs stay in the holon) | Yes | Yes |
| Disclosure notes | Yes | Yes, in full | Yes, long text cut at a cell's limit | Yes | No |
| Information Block envelopes | No (each section's structure, FactSet and block type only) | No | No | No | No |
| Definition arcs | No | No | No | No | Yes, when present |
| Reporting Style, FactSets | Yes | The Reporting Style only | No | Yes | No |
| Framework pins, filing lifecycle | No (the filing date only) | No | No | No | No |
| A validation verdict | No | Yes, the holon's | No | No | No |

### Received reports

A report this graph did not author (`origin` `shared` or `uploaded`; see [Reporting & Rendering § The Report Is the Package](Reporting-and-Rendering.md#the-report-is-the-package)) downloads as the file that arrived, never as one rebuilt from its rows. A report shared in from another graph has the sender's holon and Tavi as of the share. A report loaded from a file is kept as a holon only: ask for `HOLON_JSONLD`, or for `DATABOOK` or `WORKBOOK`, which are written from that holon, and convert with xbrlkit if you need another form. Neither has lineage. A format a received report does not have answers `REPORT_BUNDLE_NOT_AVAILABLE`, with a message saying whether to ask the sender to share again or to load the file again.

## Reading an Export Without the Platform

Someone who receives a report file needs no RoboSystems account and no graph. The holon and Tavi formats open in [xbrlkit](https://xbrlkit.com), the open-source XBRL toolkit RoboSystems publishes under the MIT license. xbrlkit reads the one report it is given; questions across reports, periods held in other reports, or other entities need the graph.

- **In a browser:** [xbrlkit.com/file](https://xbrlkit.com/file) renders the statements, notes, and facts of a `.holon.jsonld` or `.tavi.json` file. The file stays on the reader's machine.
- **In an AI client:** `xbrlkit serve` is a local MCP server. Ask the client to load the file by path or URL, then ask about it. Setup for each client is at [xbrlkit.com/mcp](https://xbrlkit.com/mcp).

```bash
uvx --from "xbrlkit[mcp]@latest" xbrlkit serve
```

xbrlkit also checks a holon and turns one into a document, from the command line:

```bash
# Does the file meet the holon format? One verdict per named graph.
uvx xbrlkit@latest validate report.holon.jsonld

# Write the holon as a DataBook, the same document the DATABOOK download returns.
uvx xbrlkit@latest databook report.holon.jsonld

# Write the holon as an Excel workbook, the same file the WORKBOOK download returns.
uvx --from "xbrlkit[xlsx]@latest" xbrlkit workbook report.holon.jsonld
```

The DataBook itself needs no tool: it is Markdown, and opens in any viewer or text editor.

The holon also reads with any JSON-LD or RDF library, and the XBRL package with any XBRL 2.1 processor, such as Arelle. The RoboLedger guide [Reports and sharing](https://roboledger.ai/docs/reports-and-sharing) covers the same hand-off from the app.

## Validation

Two claims are made about the output, each checked by a tool outside the platform.

**The XBRL package is valid XBRL 2.1**, checked with Arelle.

**The holon meets the holon format**, checked with xbrlkit. The format is defined in xbrlkit ([the holon](https://github.com/RoboFinSystems/xbrlkit/blob/main/xbrlkit/holon/README.md)): each named graph has its own SHACL shapes, and a further set runs over the graphs together for references that cross them. The check answers two questions and keeps them apart:

- **Does the file meet the format?** Every node has what its graph requires, nothing sits in the wrong graph, and a reference from one graph lands on something another describes.
- **Does the report hold together?** Read back, every fact points at a concept, period and unit that exist, every calculation foots, and the balance sheet balances.

Neither says a report is complete or true. They say the file is what it claims to be and the report is consistent with itself. The platform does not run the check when a report is published; a DataBook carries the verdict for the holon it was written from. The Tavi is checked by reading it back: xbrlkit loads it into the same in-memory model the tools run on.

**Checking a download yourself.** The repository includes a small harness that runs both checks over downloaded files and writes a verdict for each; it needs a checkout of the repository but no running stack:

```bash
uv run python -m examples._common.validate \
  --zip report.zip \
  --holon report.holon.jsonld \
  --label fy2025
```

Every report demo runs it, and the verdicts sit beside the sample files under `examples/*/sample_output/`.

## Changing What a Report Contains

A report's content is the ledger's facts, mapped through the chart of accounts to framework concepts. A column for an open period follows the books on its own: the next read or download brings it up to date and, when it moved, stamps a new generation. A column whose period is closed is frozen, and neither a later posting nor a mapping change moves it; to change it, reopen the period, correct the books ([Event-Driven Ledger](Event-Driven-Ledger.md)) or the mapping ([Chart of Accounts Mapping](Chart-of-Accounts-Mapping.md)), and close again. `regenerate-report` rewrites the live columns on demand and is how you change the report's window (`period_start`, `period_end` or `periods`); it writes a new generation, and the next download returns it.

A filed report is fixed. `regenerate-report` on a report whose filing status is `filed` or `archived` is refused with `422`; to replace a filed report, archive it and create a new report for the period.

```bash
curl -X POST "https://api.robosystems.ai/extensions/roboledger/$GRAPH_ID/operations/regenerate-report" \
  -H "X-API-Key: $ROBOSYSTEMS_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"report_id": "'"$REPORT_ID"'"}'
```

## Troubleshooting

### `REPORT_BUNDLE_NOT_AVAILABLE`

The report has no bundle in that format: it was never published, its generation did not finish, or it is a received report that does not carry the format asked for (the lineage holon for any received report; the Tavi or XBRL package for one loaded from a file). (A published report whose holon was never stamped is not this case: its first download stamps one.)

**Solution:** For a report this graph authored, run `regenerate-report` to write a current generation. For a received report, download `HOLON_JSONLD`.

### `INVALID_EXPIRES_IN`

`expiresIn` is outside 60 to 3600 seconds.

### `REPORT_BUNDLE_SIGNING_FAILED`

The link could not be signed, or a format could not be built. Retry; if it persists, report it.

### An Unrecognized Format

`format` is a GraphQL enum, so an unknown name fails validation before the request runs.

**Solution:** Use `HOLON_JSONLD`, `HOLON_JSONLD_LINEAGE`, `TAVI`, or `XBRL_2_1`. The flat `JSONLD` format was retired.

### The First Download of a Format Is Slow

The first request for the Tavi, XBRL or lineage file of a generation builds it. Later requests for that generation return immediately. A `regenerate-report` or `file-report` starts a new generation, and so does a download after the report's live columns have moved, so the first download after either builds again. The holon is stored when its generation is stamped, so it needs no build of its own.

### Publish Fails on Bundle Upload

The holon is stored as part of the publish; if it cannot be stored, the publish fails with `502` rather than leave a report without its file. `file-report` stamps a generation the same way and fails the same way, and nothing is filed.

**Solution:** Re-run the publish or the filing. On a self-hosted deployment, check the object-storage configuration first.

## Self-hosted deployments

### Demos

The RoboLedger demos exercise the full publish-to-download path: each downloads its report's holon, Tavi and XBRL package through the published SDK and runs Arelle over the package.

```bash
just demo-roboledger
```

## Related Documentation

**Guides:**

- **[Information Blocks](Information-Blocks.md)** - The blocks whose envelopes the bundle carries
- **[Reporting & Rendering](Reporting-and-Rendering.md)** - How published reports are produced
- **[Chart of Accounts Mapping](Chart-of-Accounts-Mapping.md)** - The mapping a report rolls up through
- **[RoboLedger Operations](RoboLedger-Operations.md)** - The command surface, including report publishing
- **[GraphQL Reads](GraphQL-Reads.md)** - The read surface `reportDownloadUrl` lives on

**API & Codebase:**

- **[API reference](https://robosystems.ai/docs/extensions)** - Request and response schemas for the report operations
- **[Operations](https://github.com/RoboFinSystems/robosystems/blob/main/robosystems/operations/README.md)** - The operations kernel

## Support

- [Issues](https://github.com/RoboFinSystems/robosystems/issues)
- [Technical docs](Home.md)
- [Projects](https://github.com/orgs/RoboFinSystems/projects)
- [Discussions](https://github.com/orgs/RoboFinSystems/discussions)
