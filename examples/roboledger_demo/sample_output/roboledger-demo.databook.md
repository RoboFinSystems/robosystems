---
id: "https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/databook"
title: "Cascade Advisory Group LLC: for the period ended 2026-10-31"
type: "databook"
version: "1.0.0"
created: "2026-12-09"
description: "Cascade Advisory Group LLC: for the period ended 2026-10-31, as a document to read: each section of the report as a table of its consolidated values, with the same facts beside it as RDF. A projection of the report's holon, which holds everything."
domain: "https://robosystems.ai/vocab/"
subject:
  - "financial report"
  - "XBRL"
  - "holon"
graph:
  namespace: "https://robosystems.ai/vocab/"
  named_graph: "https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z#scene"
  triple_count: 504
  subjects: 72
  rdf_version: "1.1"
  turtle_version: "1.1"
  reification: false
shapes:
  - "https://robosystems.ai/vocab/shapes/scene"
  - "https://robosystems.ai/vocab/shapes/projection"
  - "https://robosystems.ai/vocab/shapes/boundary"
  - "https://robosystems.ai/vocab/shapes/dataset"
process:
  transformer: "xbrlkit 0.29.2"
  transformer_type: "script"
  transformer_iri: "https://github.com/RoboFinSystems/xbrlkit"
  inputs:
    - iri: "https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z"
      role: "primary"
      description: "The report's holon (sha256:88fbd16d54a1a24e4c194517988103f067b44d37a3618f36e8cef5967d2b2699). This DataBook is a projection of it; every value here is a fact in its #scene graph."
    - {iri: "https://robosystems.ai/vocab/shapes/", role: "constraint", description: "The holon format's SHACL shapes, one set per named graph."}
  timestamp: "2026-12-09T19:17:41Z"
  note: "Written from the holon alone: nothing here was read from anywhere else, so the DataBook can be made again from the file it describes."
xbrl_holon:
  report:
    iri: "https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z"
    id: "rpt_01M9E3TS41PB60EYQ9NW8DZN5Z"
    entity: "Cascade Advisory Group LLC"
    filed: "2026-12-09"
    reporting_style: "69bee020-87d6-5e5d-8c1e-9007d8eb8d4f"
  holon:
    iri: "https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z"
    sha256: "88fbd16d54a1a24e4c194517988103f067b44d37a3618f36e8cef5967d2b2699"
    href: "rpt_01M9E3TS41PB60EYQ9NW8DZN5Z-g2.holon.jsonld"
  graphs:
    - {name: "scene", iri: "https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z#scene", disposition: "projected", triples: 1427}
    - {name: "projection", iri: "https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z#projection", disposition: "referenced", triples: 3442}
    - {name: "boundary", iri: "https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z#boundary", disposition: "referenced", triples: 770}
    - {name: "lineage", iri: "https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z#lineage", disposition: "absent"}
  sections:
    - {id: "balance-sheet", name: "Balance Sheet", facts: 28, drawn: true}
    - {id: "income-statement", name: "Income Statement", facts: 20, drawn: true}
    - {id: "cash-flow-statement", name: "Cash Flow Statement", facts: 18, drawn: true}
    - {id: "statement-of-changes-in-equity", name: "Statement of Changes in Equity", facts: 7, drawn: true}
  validation:
    conforms: true
    graphs:
      - {name: "scene", conforms: true, violations: 0, warnings: 0}
      - {name: "projection", conforms: true, violations: 0, warnings: 0}
      - {name: "boundary", conforms: true, violations: 0, warnings: 0}
      - {name: "dataset", conforms: true, violations: 0, warnings: 0}
    report:
      ok: true
      facts: 73
      calculations_checked: 30
      calculations_footed: 30
      problems: 0
---

# Cascade Advisory Group LLC: for the period ended 2026-10-31

## Overview

This is a report as a document to read. Each section below is one information block of the report: a table of its consolidated values, and beneath it the same facts as RDF. It is a **projection of the report's holon** ([`rpt_01M9E3TS41PB60EYQ9NW8DZN5Z-g2.holon.jsonld`](rpt_01M9E3TS41PB60EYQ9NW8DZN5Z-g2.holon.jsonld)), and the holon holds everything this leaves out: how each section is arranged, the roll-ups the values must obey, the breakdowns by segment or other axis, and, where the producer attached it, the ledger behind each figure.

| Section | Facts | Shown here |
|---|---:|---:|
| [Balance Sheet](#balance-sheet) | 28 | 27 |
| [Income Statement](#income-statement) | 20 | 20 |
| [Cash Flow Statement](#cash-flow-statement) | 18 | 18 |
| [Statement of Changes in Equity](#statement-of-changes-in-equity) | 7 | 7 |

<a id="balance-sheet"></a>

## Balance Sheet

| | 2026-10-31 | 2025-10-31 |
|---|---:|---:|
| **Assets** | [93,561.71][f1] | [30,651.67][f2] |
| &nbsp;&nbsp;**Assets, Current** | [89,270.00][f3] | [25,985.00][f4] |
| &nbsp;&nbsp;&nbsp;&nbsp;Cash and Cash Equivalents, at Carrying Value | [88,895.00][f5] | [25,985.00][f6] |
| &nbsp;&nbsp;&nbsp;&nbsp;Accounts Receivable, after Allowance for Credit Loss, Current | [0.00][f7] | [0.00][f8] |
| &nbsp;&nbsp;&nbsp;&nbsp;Prepaid Expense, Current | [375.00][f9] |  |
| &nbsp;&nbsp;**Assets, Noncurrent** | [4,291.71][f10] | [4,666.67][f11] |
| &nbsp;&nbsp;&nbsp;&nbsp;Property, Plant and Equipment, Net | [4,291.71][f12] | [4,666.67][f13] |
| **Liabilities and Equity** | [93,561.71][f14] | [30,651.67][f15] |
| &nbsp;&nbsp;**Liabilities** | [800.00][f16] | [800.00][f17] |
| &nbsp;&nbsp;&nbsp;&nbsp;**Liabilities, Current** | [800.00][f18] | [800.00][f19] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Accounts Payable, Current | [0.00][f20] | [0.00][f21] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Accrued Liabilities, Current | [800.00][f22] | [800.00][f23] |
| &nbsp;&nbsp;**Stockholders' Equity Attributable to Parent** | [92,761.71][f24] | [29,851.67][f25] |
| &nbsp;&nbsp;&nbsp;&nbsp;Members' Equity | [92,761.71][f26] | [29,851.67][f27] |

[f1]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4X>
[f2]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5E>
[f3]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4W>
[f4]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5D>
[f5]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYT9Z>
[f6]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAA>
[f7]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYT9X>
[f8]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA8>
[f9]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA5>
[f10]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4V>
[f11]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5C>
[f12]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAQ>
[f13]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAR>
[f14]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV50>
[f15]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5H>
[f16]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV54>
[f17]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5N>
[f18]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV55>
[f19]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5P>
[f20]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYT9W>
[f21]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA7>
[f22]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYT9Y>
[f23]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA9>
[f24]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4R>
[f25]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5A>
[f26]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA4>
[f27]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAF>

- Section role: `https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-presentation/BS-classified-LLC`

<details>
<summary>RDF: 27 facts above (189 triples)</summary>

<!-- databook:id: balance-sheet-facts -->
<!-- databook:label: Balance Sheet: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYT9W>
    a rs:Fact ;
    rs:element rs-gaap:AccountsPayableCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYT9X>
    a rs:Fact ;
    rs:element rs-gaap:AccountsReceivableNetCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYT9Y>
    a rs:Fact ;
    rs:element rs-gaap:AccruedLiabilitiesCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYT9Z>
    a rs:Fact ;
    rs:element rs-gaap:CashAndCashEquivalentsAtCarryingValue ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "88895"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA4>
    a rs:Fact ;
    rs:element rs-gaap:MembersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "92761.71"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA5>
    a rs:Fact ;
    rs:element rs-gaap:PrepaidExpenseCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "375"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA7>
    a rs:Fact ;
    rs:element rs-gaap:AccountsPayableCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA8>
    a rs:Fact ;
    rs:element rs-gaap:AccountsReceivableNetCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA9>
    a rs:Fact ;
    rs:element rs-gaap:AccruedLiabilitiesCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAA>
    a rs:Fact ;
    rs:element rs-gaap:CashAndCashEquivalentsAtCarryingValue ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "25985"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAF>
    a rs:Fact ;
    rs:element rs-gaap:MembersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "29851.67"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAQ>
    a rs:Fact ;
    rs:element rs-gaap:PropertyPlantAndEquipmentNet ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "4291.71"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAR>
    a rs:Fact ;
    rs:element rs-gaap:PropertyPlantAndEquipmentNet ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "4666.67"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4R>
    a rs:Fact ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "92761.71"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4V>
    a rs:Fact ;
    rs:element rs-gaap:AssetsNoncurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "4291.71"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4W>
    a rs:Fact ;
    rs:element rs-gaap:AssetsCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "89270"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4X>
    a rs:Fact ;
    rs:element rs-gaap:Assets ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "93561.71"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV50>
    a rs:Fact ;
    rs:element rs-gaap:LiabilitiesAndStockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "93561.71"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV54>
    a rs:Fact ;
    rs:element rs-gaap:Liabilities ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV55>
    a rs:Fact ;
    rs:element rs-gaap:LiabilitiesCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5A>
    a rs:Fact ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "29851.67"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5C>
    a rs:Fact ;
    rs:element rs-gaap:AssetsNoncurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "4666.67"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5D>
    a rs:Fact ;
    rs:element rs-gaap:AssetsCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "25985"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5E>
    a rs:Fact ;
    rs:element rs-gaap:Assets ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "30651.67"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5H>
    a rs:Fact ;
    rs:element rs-gaap:LiabilitiesAndStockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "30651.67"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5N>
    a rs:Fact ;
    rs:element rs-gaap:Liabilities ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5P>
    a rs:Fact ;
    rs:element rs-gaap:LiabilitiesCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

The element, period and unit each fact points at are described in the holon.

</details>

<a id="income-statement"></a>

## Income Statement

| | 2025-11-01 to 2026-10-31 | 2024-11-01 to 2025-10-31 |
|---|---:|---:|
| **Revenues** | [209,500.00][f28] | [21,500.00][f29] |
| &nbsp;&nbsp;Revenue from Contract with Customer, Excluding Assessed Tax | [209,500.00][f30] | [21,500.00][f31] |
| **Gross Profit** | [209,500.00][f32] | [21,500.00][f33] |
| **Operating Expenses** | [161,589.96][f34] | [26,448.33][f35] |
| &nbsp;&nbsp;General and Administrative Expense | [159,715.00][f36] | [26,315.00][f37] |
| &nbsp;&nbsp;Depreciation, Depletion and Amortization | [1,874.96][f38] | [133.33][f39] |
| **Operating Income (Loss)** | [47,910.04][f40] | [(4,948.33)][f41] |
| **Income (Loss) from Continuing Operations before Income Taxes, Noncontrolling Interest** | [47,910.04][f42] | [(4,948.33)][f43] |
| **Income (Loss) from Continuing Operations, Net of Tax, Attributable to Parent** | [47,910.04][f44] | [(4,948.33)][f45] |
| **Net Income (Loss) Attributable to Parent** | [47,910.04][f46] | [(4,948.33)][f47] |

[f28]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4Y>
[f29]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5F>
[f30]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA6>
[f31]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAG>
[f32]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4Z>
[f33]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5G>
[f34]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV57>
[f35]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5R>
[f36]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA2>
[f37]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAD>
[f38]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA0>
[f39]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAB>
[f40]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV56>
[f41]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5Q>
[f42]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV51>
[f43]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5J>
[f44]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV52>
[f45]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5K>
[f46]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAH>
[f47]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAM>

- Section role: `https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-presentation/IS-multistep`

<details>
<summary>RDF: 20 facts above (140 triples)</summary>

<!-- databook:id: income-statement-facts -->
<!-- databook:label: Income Statement: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA0>
    a rs:Fact ;
    rs:element rs-gaap:DepreciationDepletionAndAmortization ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "1874.96"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA2>
    a rs:Fact ;
    rs:element rs-gaap:GeneralAndAdministrativeExpense ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "159715"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA6>
    a rs:Fact ;
    rs:element rs-gaap:RevenueFromContractWithCustomerExcludingAssessedTax ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "209500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAB>
    a rs:Fact ;
    rs:element rs-gaap:DepreciationDepletionAndAmortization ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "133.33"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAD>
    a rs:Fact ;
    rs:element rs-gaap:GeneralAndAdministrativeExpense ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "26315"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAG>
    a rs:Fact ;
    rs:element rs-gaap:RevenueFromContractWithCustomerExcludingAssessedTax ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "21500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAH>
    a rs:Fact ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "47910.04"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAM>
    a rs:Fact ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "-4948.33"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4Y>
    a rs:Fact ;
    rs:element rs-gaap:Revenues ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "209500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4Z>
    a rs:Fact ;
    rs:element rs-gaap:GrossProfit ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "209500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV51>
    a rs:Fact ;
    rs:element rs-gaap:IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "47910.04"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV52>
    a rs:Fact ;
    rs:element rs-gaap:IncomeLossFromContinuingOperations ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "47910.04"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV56>
    a rs:Fact ;
    rs:element rs-gaap:OperatingIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "47910.04"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV57>
    a rs:Fact ;
    rs:element rs-gaap:OperatingExpenses ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "161589.96"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5F>
    a rs:Fact ;
    rs:element rs-gaap:Revenues ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "21500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5G>
    a rs:Fact ;
    rs:element rs-gaap:GrossProfit ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "21500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5J>
    a rs:Fact ;
    rs:element rs-gaap:IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "-4948.33"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5K>
    a rs:Fact ;
    rs:element rs-gaap:IncomeLossFromContinuingOperations ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "-4948.33"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5Q>
    a rs:Fact ;
    rs:element rs-gaap:OperatingIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "-4948.33"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5R>
    a rs:Fact ;
    rs:element rs-gaap:OperatingExpenses ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "26448.33"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

The element, period and unit each fact points at are described in the holon.

</details>

<a id="cash-flow-statement"></a>

## Cash Flow Statement

| | 2025-11-01 to 2026-10-31 | 2024-11-01 to 2025-10-31 |
|---|---:|---:|
| **Statement of Cash Flows [Abstract]** |  |  |
| &nbsp;&nbsp;Cash, Cash Equivalents, Restricted Cash, and Restricted Cash Equivalents, beginning of period | [25,985.00][f48] |  |
| &nbsp;&nbsp;**Cash, Cash Equivalent, Restricted Cash, and Restricted Cash Equivalent, Period Increase (Decrease), Including Exchange Rate Effect and Discontinued Operation** | [62,910.00][f49] | [25,985.00][f50] |
| &nbsp;&nbsp;&nbsp;&nbsp;Cash Provided by (Used in) Operating Activity, Including Discontinued Operation | [49,410.00][f51] | [(4,015.00)][f52] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Net Income (Loss) Attributable to Parent | [47,910.04][f53] | [(4,948.33)][f54] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Depreciation, Depletion and Amortization | [1,874.96][f55] | [133.33][f56] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;(Increase) Decrease in Prepaid Expense | [(375.00)][f57] |  |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Increase (Decrease) in Accrued Liabilities |  | [800.00][f58] |
| &nbsp;&nbsp;&nbsp;&nbsp;Cash Provided by (Used in) Investing Activity, Including Discontinued Operation | [(1,500.00)][f59] |  |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Payments to Acquire Property, Plant, and Equipment | [(1,500.00)][f60] |  |
| &nbsp;&nbsp;&nbsp;&nbsp;Cash Provided by (Used in) Financing Activity, Including Discontinued Operation | [15,000.00][f61] | [30,000.00][f62] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Proceeds from Contributed Capital | [15,000.00][f63] | [30,000.00][f64] |
| &nbsp;&nbsp;**Cash, Cash Equivalents, Restricted Cash, and Restricted Cash Equivalents, end of period** | [88,895.00][f65] | [25,985.00][f48] |

[f48]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV58>
[f49]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4S>
[f50]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5B>
[f51]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV53>
[f52]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5M>
[f53]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAJ>
[f54]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAN>
[f55]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA1>
[f56]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAC>
[f57]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4M>
[f58]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4K>
[f59]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4T>
[f60]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4N>
[f61]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4Q>
[f62]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV59>
[f63]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAS>
[f64]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAT>
[f65]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4P>

- Section role: `https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-presentation/CashFlow-indirect-LLC`

<details>
<summary>RDF: 18 facts above (126 triples)</summary>

<!-- databook:id: cash-flow-statement-facts -->
<!-- databook:label: Cash Flow Statement: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA1>
    a rs:Fact ;
    rs:element rs-gaap:DepreciationDepletionAndAmortization ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "1874.96"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAC>
    a rs:Fact ;
    rs:element rs-gaap:DepreciationDepletionAndAmortization ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "133.33"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAJ>
    a rs:Fact ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "47910.04"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAN>
    a rs:Fact ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "-4948.33"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAS>
    a rs:Fact ;
    rs:element rs-gaap:ProceedsFromContributedCapital ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "15000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAT>
    a rs:Fact ;
    rs:element rs-gaap:ProceedsFromContributedCapital ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "30000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4K>
    a rs:Fact ;
    rs:element rs-gaap:IncreaseDecreaseInAccruedLiabilities ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4M>
    a rs:Fact ;
    rs:element rs-gaap:IncreaseDecreaseInPrepaidExpense ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "375"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4N>
    a rs:Fact ;
    rs:element rs-gaap:PaymentsToAcquirePropertyPlantAndEquipment ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "-1500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4P>
    a rs:Fact ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "88895"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4Q>
    a rs:Fact ;
    rs:element rs-gaap:NetCashProvidedByUsedInFinancingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "15000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4S>
    a rs:Fact ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "62910"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV4T>
    a rs:Fact ;
    rs:element rs-gaap:NetCashProvidedByUsedInInvestingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "-1500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV53>
    a rs:Fact ;
    rs:element rs-gaap:NetCashProvidedByUsedInOperatingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "49410"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV58>
    a rs:Fact ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "25985"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV59>
    a rs:Fact ;
    rs:element rs-gaap:NetCashProvidedByUsedInFinancingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "30000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5B>
    a rs:Fact ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "25985"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5M>
    a rs:Fact ;
    rs:element rs-gaap:NetCashProvidedByUsedInOperatingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "-4015"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

The element, period and unit each fact points at are described in the holon.

</details>

<a id="statement-of-changes-in-equity"></a>

## Statement of Changes in Equity

| | 2025-11-01 to 2026-10-31 | 2024-11-01 to 2025-10-31 |
|---|---:|---:|
| Members' Equity, beginning balance | [29,851.67][f66] | [0.00][f67] |
| Net Income (Loss) Attributable to Parent | [47,910.04][f68] | [(4,948.33)][f69] |
| Capital Contributions | [15,000.00][f70] | [34,800.00][f71] |
| **Members' Equity, ending balance** | [92,761.71][f72] | [29,851.67][f66] |

[f66]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAE>
[f67]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5S>
[f68]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAK>
[f69]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAP>
[f70]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAV>
[f71]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAW>
[f72]: <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA3>

- Section role: `https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-presentation/Equity-rollforward-LLC`

<details>
<summary>RDF: 7 facts above (49 triples)</summary>

<!-- databook:id: statement-of-changes-in-equity-facts -->
<!-- databook:label: Statement of Changes in Equity: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTA3>
    a rs:Fact ;
    rs:element rs-gaap:MembersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "92761.71"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAE>
    a rs:Fact ;
    rs:element rs-gaap:MembersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "29851.67"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAK>
    a rs:Fact ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "47910.04"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAP>
    a rs:Fact ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "-4948.33"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAV>
    a rs:Fact ;
    rs:element rs-gaap:PartnersCapitalAccountContributions ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "15000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSF9TYWRQXKXZRGYYTAW>
    a rs:Fact ;
    rs:element rs-gaap:PartnersCapitalAccountContributions ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "34800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/fact/fact_01M9E3TSFA6HGJKQ4C6RPYSV5S>
    a rs:Fact ;
    rs:element rs-gaap:MembersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

The element, period and unit each fact points at are described in the holon.

</details>

## Validation

The holon this was written from **conforms to the holon format**. Each named graph is checked against its own SHACL shapes, and the graphs together for references that cross them.

| Graph | Verdict | Triples | Violations | Warnings |
|---|---|---:|---:|---:|
| `#scene` | conforms | 1,427 | 0 | 0 |
| `#projection` | conforms | 3,442 | 0 | 0 |
| `#boundary` | conforms | 770 | 0 | 0 |
| `#lineage` | absent | | | |
| the graphs together | conforms | 5,192 | 0 | 0 |

Read back, the report **holds together**: 73 facts, 30 of 30 calculations foot. This is a check that the report agrees with itself, not that it is complete or true.

## The holon

Everything in this document comes from one file, and the file has more.

- **Report**: `https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z`
- **Holon**: [`rpt_01M9E3TS41PB60EYQ9NW8DZN5Z-g2.holon.jsonld`](rpt_01M9E3TS41PB60EYQ9NW8DZN5Z-g2.holon.jsonld)
- **SHA-256**: `88fbd16d54a1a24e4c194517988103f067b44d37a3618f36e8cef5967d2b2699`

| Named graph | Holds | Triples | In this document |
|---|---|---:|---|
| `https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z#scene` | what the report states: the facts and what each points at | 1,427 | projected: the tables and Turtle blocks above |
| `https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z#projection` | how it is arranged: structures, presentation and definition arcs | 3,442 | in the holon only |
| `https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z#boundary` | the roll-ups the facts must obey: calculation arcs | 770 | in the holon only |
| `https://robosystems.ai/report/rpt_01M9E3TS41PB60EYQ9NW8DZN5Z#lineage` | the ledger behind the facts: contributions, lines, entries, events |  | not in this holon |

To read the whole report: `xbrlkit view <holon>` opens it rendered, `xbrlkit serve` puts it behind tools a model can call, and `xbrlkit validate <holon>` repeats the check above.
