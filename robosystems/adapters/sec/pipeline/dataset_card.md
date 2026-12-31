---
license: cc-by-4.0
pretty_name: SEC XBRL Knowledge Graph (LadybugDB)
language:
  - en
tags:
  - finance
  - sec
  - edgar
  - xbrl
  - financial-statements
  - knowledge-graph
  - graph-database
  - cypher
  - ladybugdb
  - accounting
viewer: false
---

# SEC XBRL Knowledge Graph — one embedded LadybugDB file

The XBRL filings made with the SEC since January 2024 — annual and quarterly reports (10-K, 10-Q), foreign-filer annuals (20-F, 40-F), proxy statements (DEF 14A) and registration statements (S-1) — as a single
queryable property graph: **{{filers}} filers, {{filings}} filings, {{filed_facts_millions}} million facts as filed** and
{{standardized_facts_millions}} million more that RoboSystems derived from them, on
**{{nodes_millions}} million nodes**, in one **{{uncompressed_gib}} GiB** [LadybugDB](https://github.com/LadybugDB/ladybug)
file that ships as a **{{compressed_gib}} GiB** zstd archive, written by **LadybugDB {{engine_version}}** — open it with that release
(see *Engine version* below).

It is the same file that backs the hosted `sec` graph on [robosystems.ai](https://robosystems.ai), built
from EDGAR by the open-source [RoboSystems](https://github.com/RoboFinSystems/robosystems) pipeline. Download
it, drop it into a local RoboSystems checkout, and you have the whole corpus under Cypher, the API, and MCP
on your own machine — no server, no pipeline run.

This is not a Parquet dataset: it is a database file. The dataset viewer is disabled on purpose.

## What is in the file

| | |
|---|---|
| **Snapshot** | {{snapshot_date}} (filings through {{coverage_end}}) — see the latest commit title for the current snapshot |
| **Coverage** | filings dated {{coverage_start}} → {{coverage_end}}; prior-period comparatives inside those filings reach further back |
| **Forms** | {{forms}} |
| **Filers** | {{filers}} entities ({{filers_with_ticker}} with a ticker), with CIK, SIC code and description, legal name, fiscal year end |
| **Filed facts** | {{filed_facts_millions}} million XBRL facts, each linked to its element, entity, period, unit, dimensions, and the presentation/calculation structure it appears in |
| **Derived facts** | {{standardized_facts_millions}} million standardized facts, computed by RoboSystems and marked as such; see *What is filed and what is ours* below |
| **Graph** | {{node_types}} node types · {{relationship_types}} relationship types · {{nodes_millions}} million nodes |
| **Engine** | LadybugDB **{{engine_version}}** (storage format {{storage_format}}) — the release that wrote the file and the one to open it with; see *Engine version* below |
| **Sizes** | `sec.lbdb.zst` {{compressed_gib}} GiB ({{compressed_bytes}} bytes) → `sec.lbdb` {{uncompressed_gib}} GiB ({{uncompressed_bytes}} bytes) |
| **Cadence** | monthly; the fixed path `sec.lbdb.zst` is overwritten each snapshot, so `main` is always the latest and this URL never changes |

Node types: `Entity`, `Report`, `Fact`, `FactSet`, `Element`, `Label`, `Reference`, `Period`, `Unit`,
`Dimension`, `Structure`, `Association`, `Taxonomy`, `Industry`. The full schema — every
property and relationship — is one call away once the file is open (`CALL show_tables()`), and is
documented in [Querying the Analytical Graph](https://robosystems.ai/docs/technical/querying-the-analytical-graph).

## What is filed and what is ours

The filed facts are the filers' own, under the elements they used. Beside them the file holds a second set that
RoboSystems computed: most 10-K and 10-Q statements read onto one shared set of rows, so that companies can be
compared and a series does not break when a filer changes tags. **They are not SEC data and no company
reported them in that form.** Nothing filed is changed or replaced by them.

**How to tell them apart.** Every derived fact has `Fact.value_type = 'standardized'`, and its element's name
starts with `rs-` (`rs-gaap:Revenues`, for example). To read only what was filed:

```cypher
MATCH (f:Fact)
WHERE f.value_type <> 'standardized'
RETURN count(f)
```

A match through `(:Report)-[:REPORT_HAS_FACT]->(f)` reaches filed facts only. The fact sets that hold ours have
`FactSet.factset_type` of `'standardized'` or `'corrected'`.

**How a value came about** is on the fact, in `Fact.basis`: `stated` (the filer's own line for that row),
`placed` (one or more filed lines put on the row), `derived` (a total added up from its rows), `difference` (a
quarter read from two longer spans, such as a fourth quarter as the year less nine months) or `metric` (a ratio
or trailing figure). `Fact.check_status` says how a total compared with the one the filer states, and
`FACT_DERIVED_FROM_FACT` leads from a derived fact to the facts it was made from.

**How they are made.** Code places the lines and checks the totals. Where a filer's totals did not hold, some
statements carry a fix: a line moved to another row, or an amount added. Some of those fixes were
proposed by an AI language model. Code tests each one against the totals the filer states and applies it only
if a failing total then holds and no other breaks, but people have not reviewed every fix.

**Known problems.**
- **Metrics with a negative divisor are wrong.** They are computed when they should be left out: a company with
  negative equity and a loss shows a positive return on equity. Check the sign of the divisor before you use a
  ratio.
- Bank, insurer and REIT statements use earlier drafts of their rows than other companies' do, and more of
  their totals fail the check.
- Some filers have no standardized rows, among them utilities, funds, blank-check companies and filers that
  report under IFRS.
- A derived value can be wrong even where its totals hold. When a number matters, follow it back to the filed
  facts and the filing.

## Don't need it on your own disk?

The same graph is hosted and kept current daily at [robosystems.ai](https://robosystems.ai), read through
MCP from Claude, ChatGPT or any MCP client, or through the API. Access is a subscription; see
[Analyze SEC filings](https://robosystems.ai/docs/guides/sec-filings) for what you can ask and how to connect.
This file is the free route: the whole graph, on your machine, under CC BY 4.0.

## Download and open

You need **~{{free_gib}} GiB free** while decompressing ({{compressed_gib}} + {{uncompressed_gib}}; the archive is deleted afterwards), a machine
with **16 GB RAM or more**, and [`uv`](https://docs.astral.sh/uv/) + [`just`](https://github.com/casey/just).
Budget real time: this is {{uncompressed_gib_whole}} GiB on disk, not a laptop-minutes toy.

```bash
git clone https://github.com/RoboFinSystems/robosystems.git
cd robosystems
just sec-dump          # downloads sec.lbdb.zst (resumable), verifies it, decompresses to data/lbug-dbs/sec.lbdb
```

`just sec-dump` checks the archive's checksum and recorded size as it streams, refuses to overwrite an
existing `sec.lbdb` without `--force`, and warns if the engine that wrote the file differs from the one the
checkout pins.

Without `just` — the archive is plain zstd:

```bash
hf download robosystems/sec-xbrl-knowledge-graphs sec.lbdb.zst --repo-type dataset --local-dir .
zstd -d sec.lbdb.zst -o data/lbug-dbs/sec.lbdb      # or: python -m zstandard, 7-Zip, any zstd
```

### Engine version

The file was written by **LadybugDB {{engine_version}}** and must be opened with a release that reads that storage
format ({{storage_format}}). An older release refuses the file; a newer one may open it, but a read-write open converts the
storage format in place — a one-way change — so pin the version unless that is what you want. A RoboSystems
checkout pins it for you (`ladybug=={{engine_version}}` in `pyproject.toml`); on your own:

```bash
pip install ladybug=={{engine_version}}
```

The version that wrote each snapshot is in that snapshot's commit title (`sec.lbdb.zst: snapshot YYYY-MM-DD
(ladybug X.Y.Z)`), and it moves when the pipeline upgrades its engine — check it before opening a new
snapshot with an existing install. `just sec-dump` compares the two and warns on a mismatch.

## Query it

**Directly, no services** — the [`ladybug`](https://pypi.org/project/ladybug/) Python package
(`pip install ladybug=={{engine_version}}`) opens the file in-process:

```bash
just lbug-query sec "MATCH (e:Entity {ticker: 'NVDA'})-[:ENTITY_HAS_REPORT]->(r:Report) RETURN r.form, r.filing_date ORDER BY r.filing_date DESC"
```

```python
import ladybug as lbug

db = lbug.Database("data/lbug-dbs/sec.lbdb")
conn = lbug.Connection(db)
result = conn.execute("MATCH (e:Entity) RETURN count(e)")
while result.has_next():
  print(result.get_next())
```

**Through the API and MCP** — start the stack, mint a local key, and subscribe your local user to the
`sec` repository; the graph is then served at `http://localhost:8000` exactly as the hosted one is:

```bash
just start                 # API, Graph API, PostgreSQL, Valkey, Dagster
just demo-user             # writes an API key to .local/config.json
just demo-sec-subscribe    # grants the local user access to the sec graph (no data loading)

curl -X POST "http://localhost:8000/v1/graphs/sec/query/cypher" \
  -H "X-API-Key: $(jq -r .api_key .local/config.json)" \
  -H "Content-Type: application/json" \
  -d '{"query": "MATCH (e:Entity) RETURN count(e) AS filers"}'
```

MCP clients running on your machine (Claude Desktop, Cursor, any local MCP host) connect to `http://localhost:8000/v1/graphs/sec/mcp`
with the same key — see [AI Operators and MCP](https://robosystems.ai/docs/technical/ai-operators-and-mcp).
The MCP server carries the schema, example queries, a concept resolver, statement builders, and fact-grid pivots.

### Example queries

Consolidated annual revenue for one filer, robust across the different revenue elements filers use, with the
filing each value came from:

```cypher
MATCH (r:Report)-[:REPORT_HAS_FACT]->(f:Fact {has_dimensions: false}),
      (f)-[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_ENTITY]->(ent:Entity {ticker: 'NVDA'}),
      (f)-[:FACT_HAS_PERIOD]->(p:Period {duration_type: 'annual'})
WHERE e.qname IN ['us-gaap:Revenues', 'us-gaap:RevenueFromContractWithCustomerExcludingAssessedTax']
  AND f.numeric_value IS NOT NULL
RETURN p.end_date, f.value AS revenue, r.form, r.filing_date, r.accession_number
ORDER BY p.end_date DESC, r.filing_date LIMIT 20
```

A period usually appears more than once: each 10-K also reports the prior years as comparatives, and those
can differ from the original after a restatement or reclassification. Keep `r.filing_date` in the result and
choose deliberately — the earliest filing for a period gives the value as first reported, and the latest
filing on or before a date gives the value as it was known then, which is what a backtest needs.

A whole income statement via the presentation structure (anchor on the entity first — thousands of filings share each statement type):

```cypher
MATCH (ent:Entity {ticker: 'NVDA'})<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})-[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_PERIOD]->(p:Period {duration_type: 'annual'}),
      (fs:FactSet)-[:FACT_SET_CONTAINS_FACT]->(f),
      (s:Structure {canonical_type: 'income_statement'})-[:STRUCTURE_HAS_FACT_SET]->(fs)
WHERE f.numeric_value IS NOT NULL
RETURN DISTINCT e.qname, f.value AS value, p.end_date
ORDER BY p.end_date DESC LIMIT 40
```

Revenue by segment (dimensional breakdown):

```cypher
MATCH (f:Fact {has_dimensions: true})-[:FACT_HAS_ELEMENT]->(e:Element),
      (f)-[:FACT_HAS_DIMENSION]->(d:Dimension)
WHERE e.qname = 'us-gaap:Revenues' AND f.numeric_value IS NOT NULL
RETURN d.axis_uri, d.member_uri, f.value LIMIT 10
```

Two things every query should do: filter `Fact.has_dimensions = false` for consolidated totals (true when
you *want* segment breakdowns), and anchor on an entity, report, element, or date before reaching
`Structure` — an unanchored structure scan touches every filing. Read a fact's number from `f.value`, its exact
text, and keep `f.numeric_value` for the `IS NOT NULL` filter.

## Versioning

- `sec.lbdb.zst` is a fixed path. Each monthly snapshot overwrites it in a new commit whose title carries the
  snapshot date and engine version (`sec.lbdb.zst: snapshot YYYY-MM-DD (ladybug X.Y.Z)`). `main` is
  always the latest.
- Snapshots written before the 0.22 engine (LadybugDB 0.18.1, storage v42) were published as `sec.lbug.zst`,
  the platform's previous suffix. That path stays for one monthly cycle after the rename and is then
  removed. The suffix is only a name; the storage format moved with the engine, so open each snapshot with
  the release its commit title names.
- The engine version can move between snapshots. The commit title carries it; when it changes, install the
  matching `ladybug` before opening the new file (a RoboSystems checkout gets the new pin with the release
  that shipped it).
- Superseded snapshots are removed to keep the dataset one snapshot deep; pin a commit with
  `--revision` only while it is still listed. To reproduce a result later, keep your own copy of the
  snapshot you used.
- The hosted graph at robosystems.ai is rebuilt nightly; this file is that graph as of the snapshot date.

## Provenance and licence

This dataset — the compiled graph, its schema, and the cross-filer normalisation — is released under
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/): use it for anything, including commercially, with
attribution (citation below). The source data is SEC EDGAR XBRL, public domain. The pipeline that parses,
normalises, classifies, and materialises it is [RoboSystems](https://github.com/RoboFinSystems/robosystems),
which is open source under Apache-2.0.

We never change a filed fact. When a company restates a number, the new value appears under the later filing and
the original stays under the earlier one, so the same period can have two values. Filed facts keep the element
names the filer used (`us-gaap`, `ifrs-full`, or the filer's own extensions). The standardized facts (see *What is filed and what is ours*), the `Industry` nodes
and `Structure.canonical_type` are RoboSystems' own work on top.

```
RoboSystems. SEC XBRL Knowledge Graph (LadybugDB). Hugging Face, snapshot {{snapshot_date}}.
https://huggingface.co/datasets/robosystems/sec-xbrl-knowledge-graphs
```

Issues and questions: [github.com/RoboFinSystems/robosystems/issues](https://github.com/RoboFinSystems/robosystems/issues).
