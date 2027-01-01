---
license: cc-by-4.0
pretty_name: ESEF XBRL Knowledge Graph (LadybugDB)
language:
  - en
  - multilingual
tags:
  - finance
  - esef
  - ifrs
  - xbrl
  - financial-statements
  - europe
  - knowledge-graph
  - graph-database
  - cypher
  - ladybugdb
viewer: false
---

# ESEF XBRL Knowledge Graph: one embedded LadybugDB file

European company reports filed in the European Single Electronic Format (ESEF) and listed on
[filings.xbrl.org](https://filings.xbrl.org), as one queryable property graph: **{{companies}} companies, {{reports}} reports
and {{facts_millions}} million facts as filed**. It is a **{{uncompressed_gib}} GiB** [LadybugDB](https://github.com/LadybugDB/ladybug) file,
shipped as a **{{compressed_gib}} GiB** zstd archive.

It is built by the open-source [RoboSystems](https://github.com/RoboFinSystems/robosystems) pipeline, on the same
schema as the [SEC XBRL Knowledge Graph](https://huggingface.co/datasets/robosystems/sec-xbrl-knowledge-graphs).
This is a database file, not a Parquet dataset, so the dataset viewer is off.

## What is in the file

| | |
|---|---|
| **Snapshot** | {{snapshot_date}}, with reports listed through {{listed_through}} |
| **Reports** | {{reports}} annual, half-year and quarterly reports from {{country_count}} countries |
| **Companies** | {{companies}}, identified by LEI (`Entity.lei`) |
| **Facts** | {{facts}}, each linked to its concept, company, period and, for numbers, its unit |
| **Values** | in the currency each company reported. Nothing is converted |
| **Engine** | LadybugDB **{{engine_version}}** (storage format {{storage_format}}) |
| **Graph** | {{node_types}} node types, {{relationship_types}} relationship types, {{nodes_millions}} million nodes |
| **Sizes** | `esef.lbdb.zst` {{compressed_bytes}} bytes, `esef.lbdb` {{uncompressed_bytes}} bytes |

All facts are the companies' own. Unlike the SEC graph, this file holds no standardized or derived facts.

## Coverage is uneven

This is what the index lists, not every report filed in Europe. Do not read a country's count as the size of its
market. European countries with no report here: {{absent_countries}}.

{{country_table}}

By year of period end: {{years_line}}.

**Left out on purpose:** filings with no LEI or no report package, filings listed under Ukraine's national regime,
and second listings of an identical package.

**Could not be loaded:** a small number of filings, mostly because the company's own taxonomy file was missing from the package
and could not be fetched from its website.

## Known limits

- **One period can have several reports.** {{company_periods_repeated}} of {{company_periods}}
  company-periods have more than one. Pick one before you add anything up.
- **Some filed values are wrong at the source**, such as a total of zero or a figure at the wrong scale. We keep what
  was filed, so check a number that looks off against the report.
- **Some period ends are wrong at the source**, such as a year far in the future.
- **Some company-specific concepts have no prefix** in `Element.qname` (in {{unprefixed_reports}} reports). Use
  `Element.uri` to identify them.
- **Notes are thin before 2022**, when most reports tag little beyond the primary statements.

## Download and open

```bash
pip install ladybug=={{engine_version}}
hf download robosystems/esef-xbrl-knowledge-graphs esef.lbdb.zst --repo-type dataset --local-dir .
zstd -d esef.lbdb.zst -o esef.lbdb
```

You need about {{free_gib}} GiB free while decompressing. Open the file with the engine version above: a newer release may
convert it in place.

With a [RoboSystems](https://github.com/RoboFinSystems/robosystems) checkout, one command does the same: it checks the
archive as it decompresses, lands `data/lbug-dbs/esef.lbdb`, and warns if the checkout pins a different engine.

```bash
just esef-dump
just lbug-query esef "MATCH (e:Entity) RETURN count(e)"
```

That is a direct read of the file. The local API and MCP server do not serve this graph.

```python
import ladybug as lbug

db = lbug.Database("esef.lbdb", read_only=True)
conn = lbug.Connection(db)
result = conn.execute("MATCH (e:Entity) RETURN count(e)")
while result.has_next():
  print(result.get_next())
```

## Example queries

Annual revenue for one company, with the report each value came from:

```cypher
MATCH (ent:Entity {name: 'Pandora A/S'})<-[:FACT_HAS_ENTITY]-(f:Fact {has_dimensions: false})-[:FACT_HAS_ELEMENT]->(e:Element {qname: 'ifrs-full:Revenue'}),
      (f)-[:FACT_HAS_PERIOD]->(p:Period {duration_type: 'annual'}),
      (f)-[:FACT_HAS_UNIT]->(u:Unit),
      (r:Report)-[:REPORT_HAS_FACT]->(f)
RETURN p.end_date, f.value, u.value AS currency, r.accession_number, r.filing_date
ORDER BY p.end_date DESC, r.filing_date
```

Reports from one country (the country is part of the report's index id):

```cypher
MATCH (e:Entity)-[:ENTITY_HAS_REPORT]->(r:Report)
WHERE r.accession_number CONTAINS '-ESEF-FR-'
RETURN e.name, r.report_date, r.accession_number
ORDER BY r.report_date DESC LIMIT 20
```

Filter on `has_dimensions = false` for consolidated totals. A report repeats the prior year as a comparative, so a
period usually appears more than once: keep `r.filing_date` in the result and choose.

## Source and license

The reports come from [filings.xbrl.org](https://filings.xbrl.org), the index run by XBRL International, and belong
to the companies that filed them. The compilation is offered under CC BY 4.0. This is not an official source: for
anything that matters, check the original report, linked from `Report.uri`.
