---
id: "https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/databook"
title: "Cadence Labs, Inc.: for the period ended 2026-09-30"
type: "databook"
version: "1.0.0"
created: "2026-11-30"
description: "Cadence Labs, Inc.: for the period ended 2026-09-30, as a document to read: each section of the report as a table of its consolidated values, with the same facts beside it as RDF. A projection of the report's holon, which holds everything."
domain: "https://robosystems.ai/vocab/"
subject:
  - "financial report"
  - "XBRL"
  - "holon"
graph:
  namespace: "https://robosystems.ai/vocab/"
  named_graph: "https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q#scene"
  triple_count: 420
  subjects: 60
  rdf_version: "1.1"
  turtle_version: "1.1"
  reification: false
shapes:
  - "https://robosystems.ai/vocab/shapes/scene"
  - "https://robosystems.ai/vocab/shapes/projection"
  - "https://robosystems.ai/vocab/shapes/boundary"
  - "https://robosystems.ai/vocab/shapes/dataset"
process:
  transformer: "xbrlkit 0.25.5"
  transformer_type: "script"
  transformer_iri: "https://github.com/RoboFinSystems/xbrlkit"
  inputs:
    - iri: "https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q"
      role: "primary"
      description: "The report's holon (sha256:9ed6661e0104aa5df1d6d850e0db2f7e9a1ce12cbff60cdd3d345e1fd528483b). This DataBook is a projection of it; every value here is a fact in its #scene graph."
    - {iri: "https://robosystems.ai/vocab/shapes/", role: "constraint", description: "The holon format's SHACL shapes, one set per named graph."}
  timestamp: "2026-11-30T23:40:44Z"
  note: "Written from the holon alone: nothing here was read from anywhere else, so the DataBook can be made again from the file it describes."
xbrl_holon:
  report:
    iri: "https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q"
    id: "rpt_01M8QD9YVP11AMSRCYEYRTN60Q"
    entity: "Cadence Labs, Inc."
    filed: "2026-11-30"
    reporting_style: "025f5d48-12ce-5d65-b9eb-4f137a10ef06"
  holon:
    iri: "https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q"
    sha256: "9ed6661e0104aa5df1d6d850e0db2f7e9a1ce12cbff60cdd3d345e1fd528483b"
    href: "rpt_01M8QD9YVP11AMSRCYEYRTN60Q-g2.holon.jsonld"
  graphs:
    - {name: "scene", iri: "https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q#scene", disposition: "projected", triples: 1407}
    - {name: "projection", iri: "https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q#projection", disposition: "referenced", triples: 3580}
    - {name: "boundary", iri: "https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q#boundary", disposition: "referenced", triples: 800}
    - {name: "lineage", iri: "https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q#lineage", disposition: "absent"}
  sections:
    - {id: "balance-sheet", name: "Balance Sheet", facts: 30, drawn: true}
    - {id: "income-statement", name: "Income Statement", facts: 14, drawn: true}
    - {id: "cash-flow-statement", name: "Cash Flow Statement", facts: 10, drawn: true}
    - {id: "statement-of-changes-in-equity", name: "Statement of Changes in Equity", facts: 3, drawn: true}
    - {id: "significant-accounting-policies", name: "Significant Accounting Policies", facts: 2, drawn: true}
    - {id: "disaggregation-of-revenue", name: "Disaggregation of Revenue", facts: 3, drawn: true}
  validation:
    conforms: true
    graphs:
      - {name: "scene", conforms: true, violations: 0, warnings: 0}
      - {name: "projection", conforms: true, violations: 0, warnings: 0}
      - {name: "boundary", conforms: true, violations: 0, warnings: 0}
      - {name: "dataset", conforms: true, violations: 0, warnings: 0}
    report:
      ok: true
      facts: 62
      calculations_checked: 24
      calculations_footed: 24
      problems: 0
---

# Cadence Labs, Inc.: for the period ended 2026-09-30

## Overview

This is a report as a document to read. Each section below is one information block of the report: a table of its consolidated values, and beneath it the same facts as RDF. It is a **projection of the report's holon** ([`rpt_01M8QD9YVP11AMSRCYEYRTN60Q-g2.holon.jsonld`](rpt_01M8QD9YVP11AMSRCYEYRTN60Q-g2.holon.jsonld)), and the holon holds everything this leaves out: how each section is arranged, the roll-ups the values must obey, the breakdowns by segment or other axis, and, where the producer attached it, the ledger behind each figure.

| Section | Facts | Shown here |
|---|---:|---:|
| [Balance Sheet](#balance-sheet) | 30 | 30 |
| [Income Statement](#income-statement) | 14 | 14 |
| [Cash Flow Statement](#cash-flow-statement) | 10 | 10 |
| [Statement of Changes in Equity](#statement-of-changes-in-equity) | 3 | 3 |
| [Significant Accounting Policies](#significant-accounting-policies) | 2 | 2 |
| [Disaggregation of Revenue](#disaggregation-of-revenue) | 3 | 3 |

<a id="balance-sheet"></a>

## Balance Sheet

| | 2026-09-30 | 2025-09-30 |
|---|---:|---:|
| **Assets** | [2,112,526.73][f1] | [2,897,577.38][f2] |
| &nbsp;&nbsp;**Assets, Current** | [2,053,304.43][f3] | [2,847,021.82][f4] |
| &nbsp;&nbsp;&nbsp;&nbsp;Cash and Cash Equivalents, at Carrying Value | [2,007,604.43][f5] | [2,806,121.82][f6] |
| &nbsp;&nbsp;&nbsp;&nbsp;Receivables, Net, Current | [9,200.00][f7] | [4,400.00][f8] |
| &nbsp;&nbsp;&nbsp;&nbsp;Prepaid Expense, Current | [36,500.00][f9] | [36,500.00][f10] |
| &nbsp;&nbsp;**Assets, Noncurrent** | [59,222.30][f11] | [50,555.56][f12] |
| &nbsp;&nbsp;&nbsp;&nbsp;Property, Plant and Equipment, Net | [59,222.30][f13] | [50,555.56][f14] |
| **Liabilities and Equity** | [2,112,526.73][f15] | [2,897,577.38][f16] |
| &nbsp;&nbsp;**Liabilities** | [1,149,538.51][f17] | [895,255.30][f18] |
| &nbsp;&nbsp;&nbsp;&nbsp;**Liabilities, Current** | [1,149,538.51][f19] | [895,255.30][f20] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Accounts Payable, Current | [0.00][f21] | [0.00][f22] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Deferred Revenue, Current | [1,149,538.51][f23] | [895,255.30][f24] |
| &nbsp;&nbsp;**Stockholders' Equity Attributable to Parent** | [962,988.22][f25] | [2,002,322.08][f26] |
| &nbsp;&nbsp;&nbsp;&nbsp;Additional Paid in Capital | [2,835,000.00][f27] | [2,835,000.00][f28] |
| &nbsp;&nbsp;&nbsp;&nbsp;Retained Earnings (Accumulated Deficit) | [(1,872,011.78)][f29] | [(832,677.92)][f30] |

[f1]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SW>
[f2]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73TD>
[f3]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SX>
[f4]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73TE>
[f5]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RT>
[f6]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S9>
[f7]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S1>
[f8]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SC>
[f9]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S0>
[f10]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SB>
[f11]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T3>
[f12]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73TG>
[f13]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SH>
[f14]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SJ>
[f15]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T2>
[f16]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73TF>
[f17]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T7>
[f18]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73TH>
[f19]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SV>
[f20]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73TC>
[f21]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RR>
[f22]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S7>
[f23]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RW>
[f24]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SA>
[f25]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SQ>
[f26]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73TA>
[f27]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RS>
[f28]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S8>
[f29]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S3>
[f30]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SD>

- Section role: `https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-presentation/BS-classified`

<details>
<summary>RDF: 30 facts above (210 triples)</summary>

<!-- databook:id: balance-sheet-facts -->
<!-- databook:label: Balance Sheet: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RR>
    a rs:Fact ;
    rs:element rs-gaap:AccountsPayableCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RS>
    a rs:Fact ;
    rs:element rs-gaap:AdditionalPaidInCapital ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "2835000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RT>
    a rs:Fact ;
    rs:element rs-gaap:CashAndCashEquivalentsAtCarryingValue ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "2007604.43"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RW>
    a rs:Fact ;
    rs:element rs-gaap:DeferredRevenueCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "1149538.51"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S0>
    a rs:Fact ;
    rs:element rs-gaap:PrepaidExpenseCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "36500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S1>
    a rs:Fact ;
    rs:element rs-gaap:ReceivablesNetCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "9200"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S3>
    a rs:Fact ;
    rs:element rs-gaap:RetainedEarningsAccumulatedDeficit ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "-1872011.78"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S7>
    a rs:Fact ;
    rs:element rs-gaap:AccountsPayableCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S8>
    a rs:Fact ;
    rs:element rs-gaap:AdditionalPaidInCapital ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "2835000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S9>
    a rs:Fact ;
    rs:element rs-gaap:CashAndCashEquivalentsAtCarryingValue ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "2806121.82"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SA>
    a rs:Fact ;
    rs:element rs-gaap:DeferredRevenueCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "895255.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SB>
    a rs:Fact ;
    rs:element rs-gaap:PrepaidExpenseCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "36500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SC>
    a rs:Fact ;
    rs:element rs-gaap:ReceivablesNetCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "4400"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SD>
    a rs:Fact ;
    rs:element rs-gaap:RetainedEarningsAccumulatedDeficit ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "-832677.92"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SH>
    a rs:Fact ;
    rs:element rs-gaap:PropertyPlantAndEquipmentNet ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "59222.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SJ>
    a rs:Fact ;
    rs:element rs-gaap:PropertyPlantAndEquipmentNet ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "50555.56"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SQ>
    a rs:Fact ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "962988.22"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SV>
    a rs:Fact ;
    rs:element rs-gaap:LiabilitiesCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "1149538.51"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SW>
    a rs:Fact ;
    rs:element rs-gaap:Assets ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "2112526.73"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SX>
    a rs:Fact ;
    rs:element rs-gaap:AssetsCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "2053304.43"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T2>
    a rs:Fact ;
    rs:element rs-gaap:LiabilitiesAndStockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "2112526.73"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T3>
    a rs:Fact ;
    rs:element rs-gaap:AssetsNoncurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "59222.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T7>
    a rs:Fact ;
    rs:element rs-gaap:Liabilities ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "1149538.51"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73TA>
    a rs:Fact ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "2002322.08"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73TC>
    a rs:Fact ;
    rs:element rs-gaap:LiabilitiesCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "895255.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73TD>
    a rs:Fact ;
    rs:element rs-gaap:Assets ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "2897577.38"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73TE>
    a rs:Fact ;
    rs:element rs-gaap:AssetsCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "2847021.82"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73TF>
    a rs:Fact ;
    rs:element rs-gaap:LiabilitiesAndStockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "2897577.38"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73TG>
    a rs:Fact ;
    rs:element rs-gaap:AssetsNoncurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "50555.56"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73TH>
    a rs:Fact ;
    rs:element rs-gaap:Liabilities ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "895255.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

The element, period and unit each fact points at are described in the holon.

</details>

<a id="income-statement"></a>

## Income Statement

| | 2025-10-01 to 2026-09-30 |
|---|---:|
| **Revenues** | [1,181,999.40][f31] |
| &nbsp;&nbsp;Revenue from Contract with Customer, Excluding Assessed Tax | [1,181,999.40][f32] |
| **Cost of Revenue** | [252,000.00][f33] |
| &nbsp;&nbsp;Cost of Product and Service Sold | [252,000.00][f34] |
| **Gross Profit** | [929,999.40][f35] |
| **Operating Expenses** | [1,969,333.26][f36] |
| &nbsp;&nbsp;General and Administrative Expense | [480,000.00][f37] |
| &nbsp;&nbsp;Selling and Marketing Expense | [708,000.00][f38] |
| &nbsp;&nbsp;Research and Development Expense | [750,000.00][f39] |
| &nbsp;&nbsp;Depreciation, Depletion and Amortization | [31,333.26][f40] |
| **Operating Income (Loss)** | [(1,039,333.86)][f41] |
| **Income (Loss) from Continuing Operations before Income Taxes, Noncontrolling Interest** | [(1,039,333.86)][f42] |
| **Income (Loss) from Continuing Operations, Net of Tax, Attributable to Parent** | [(1,039,333.86)][f43] |
| **Net Income (Loss) Attributable to Parent** | [(1,039,333.86)][f44] |

[f31]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T1>
[f32]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S4>
[f33]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T5>
[f34]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RV>
[f35]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T4>
[f36]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T8>
[f37]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RZ>
[f38]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S6>
[f39]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S2>
[f40]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RX>
[f41]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SZ>
[f42]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73ST>
[f43]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T0>
[f44]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SE>

- Section role: `https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-presentation/IS-multistep`

<details>
<summary>RDF: 14 facts above (98 triples)</summary>

<!-- databook:id: income-statement-facts -->
<!-- databook:label: Income Statement: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RV>
    a rs:Fact ;
    rs:element rs-gaap:CostOfGoodsAndServicesSold ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "252000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RX>
    a rs:Fact ;
    rs:element rs-gaap:DepreciationDepletionAndAmortization ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "31333.26"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RZ>
    a rs:Fact ;
    rs:element rs-gaap:GeneralAndAdministrativeExpense ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "480000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S2>
    a rs:Fact ;
    rs:element rs-gaap:ResearchAndDevelopmentExpense ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "750000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S4>
    a rs:Fact ;
    rs:element rs-gaap:RevenueFromContractWithCustomerExcludingAssessedTax ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "1181999.4"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S6>
    a rs:Fact ;
    rs:element rs-gaap:SellingAndMarketingExpense ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "708000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SE>
    a rs:Fact ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "-1039333.86"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73ST>
    a rs:Fact ;
    rs:element rs-gaap:IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "-1039333.86"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SZ>
    a rs:Fact ;
    rs:element rs-gaap:OperatingIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "-1039333.86"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T0>
    a rs:Fact ;
    rs:element rs-gaap:IncomeLossFromContinuingOperations ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "-1039333.86"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T1>
    a rs:Fact ;
    rs:element rs-gaap:Revenues ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "1181999.4"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T4>
    a rs:Fact ;
    rs:element rs-gaap:GrossProfit ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "929999.4"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T5>
    a rs:Fact ;
    rs:element rs-gaap:CostOfRevenue ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "252000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T8>
    a rs:Fact ;
    rs:element rs-gaap:OperatingExpenses ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "1969333.26"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

The element, period and unit each fact points at are described in the holon.

</details>

<a id="cash-flow-statement"></a>

## Cash Flow Statement

| | 2025-10-01 to 2026-09-30 |
|---|---:|
| **Statement of Cash Flows [Abstract]** |  |
| &nbsp;&nbsp;Cash, Cash Equivalents, Restricted Cash, and Restricted Cash Equivalents, beginning of period | [2,806,121.82][f45] |
| &nbsp;&nbsp;**Cash and Cash Equivalents, Period Increase (Decrease)** | [(798,517.39)][f46] |
| &nbsp;&nbsp;&nbsp;&nbsp;Cash Provided by (Used in) Operating Activity, Including Discontinued Operation | [(758,517.39)][f47] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Net Income (Loss) Attributable to Parent | [(1,039,333.86)][f48] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Depreciation, Depletion and Amortization | [31,333.26][f49] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;(Increase) Decrease in Accounts Receivable | [(4,800.00)][f50] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Increase (Decrease) in Contract with Customer, Liability | [254,283.21][f51] |
| &nbsp;&nbsp;&nbsp;&nbsp;Cash Provided by (Used in) Investing Activity, Including Discontinued Operation | [(40,000.00)][f52] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Payments to Acquire Property, Plant, and Equipment | [(40,000.00)][f53] |
| &nbsp;&nbsp;**Cash, Cash Equivalents, Restricted Cash, and Restricted Cash Equivalents, end of period** | [2,007,604.43][f54] |

[f45]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T9>
[f46]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SS>
[f47]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T6>
[f48]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SG>
[f49]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RY>
[f50]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SM>
[f51]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SK>
[f52]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SY>
[f53]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SN>
[f54]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SP>

- Section role: `https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-presentation/CashFlow-indirect`

<details>
<summary>RDF: 10 facts above (70 triples)</summary>

<!-- databook:id: cash-flow-statement-facts -->
<!-- databook:label: Cash Flow Statement: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RY>
    a rs:Fact ;
    rs:element rs-gaap:DepreciationDepletionAndAmortization ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "31333.26"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SG>
    a rs:Fact ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "-1039333.86"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SK>
    a rs:Fact ;
    rs:element rs-gaap:IncreaseDecreaseInContractWithCustomerLiability ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "254283.21"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SM>
    a rs:Fact ;
    rs:element rs-gaap:IncreaseDecreaseInAccountsReceivable ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "4800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SN>
    a rs:Fact ;
    rs:element rs-gaap:PaymentsToAcquirePropertyPlantAndEquipment ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "-40000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SP>
    a rs:Fact ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "2007604.43"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SS>
    a rs:Fact ;
    rs:element rs-gaap:CashAndCashEquivalentsPeriodIncreaseDecrease ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "-798517.39"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SY>
    a rs:Fact ;
    rs:element rs-gaap:NetCashProvidedByUsedInInvestingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "-40000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T6>
    a rs:Fact ;
    rs:element rs-gaap:NetCashProvidedByUsedInOperatingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "-758517.39"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73T9>
    a rs:Fact ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "2806121.82"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

The element, period and unit each fact points at are described in the holon.

</details>

<a id="statement-of-changes-in-equity"></a>

## Statement of Changes in Equity

| | 2025-10-01 to 2026-09-30 |
|---|---:|
| Stockholders' Equity Attributable to Parent, beginning balance | [2,002,322.08][f55] |
| Net Income (Loss) Attributable to Parent | [(1,039,333.86)][f56] |
| **Stockholders' Equity Attributable to Parent, ending balance** | [962,988.22][f57] |

[f55]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73TB>
[f56]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SF>
[f57]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SR>

- Section role: `https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-presentation/Equity-rollforward`

<details>
<summary>RDF: 3 facts above (21 triples)</summary>

<!-- databook:id: statement-of-changes-in-equity-facts -->
<!-- databook:label: Statement of Changes in Equity: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SF>
    a rs:Fact ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "-1039333.86"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73SR>
    a rs:Fact ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "962988.22"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73TB>
    a rs:Fact ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "2002322.08"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

The element, period and unit each fact points at are described in the holon.

</details>

<a id="significant-accounting-policies"></a>

## Significant Accounting Policies

| | 2025-10-01 to 2026-09-30 |
|---|---:|
| Revenue Recognition Policy | [*text, 1,080 characters*][f58] |
| Operating Expense and Burn Policy | [*text, 1,102 characters*][f59] |

[f58]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKN9CXVQXKKHRACDREH>
[f59]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKN9CXVQXKKHRACDREJ>

**Revenue Recognition Policy**

> Revenue Recognition Policy — Cadence Labs, Inc. Standard Revenue is recognized under ASC 606 as the performance obligation is satisfied. Subscriptions (annual, prepaid) Customers sign annual contracts and pay the full year up front. Cash collected is recorded as Deferred Revenue (2300) , a current liability. Revenue is recognized ratably over the 12-month term: DR Deferred Revenue / CR Subscription Revenue (4000) each month. The deferred-revenue balance equals contracts billed but not yet delivered. It is a source of working-capital &quot;float&quot; — cash in hand that finances operations but is owed as future service. Professional Services Onboarding/implementation is billed net-30 and recognized as delivered: DR AR (1100) / CR Professional Services (4100). Why it matters for runway Because subscriptions are prepaid, cash collected can exceed revenue recognized while the business *[continues in the holon]*

**Operating Expense and Burn Policy**

> Operating Expense &amp; Burn Policy — Cadence Labs, Inc. Expense classification (by function) | Function | Account | Includes | |---|---|---| | Cost of Revenue | 5000 | Cloud hosting, customer support | | Research &amp; Development | 6000 | Engineering salaries, product development | | Sales &amp; Marketing | 6100 | Sales team, commissions, advertising | | General &amp; Administrative | 6200 / 6300 / 6400 | Admin, finance, legal, rent, software tools | R&amp;D is expensed as incurred (no internal-use software capitalization in this policy). Depreciation &amp; Prepaids Straight-line. Equipment over 36 months; the office build-out over 60 months (DR Depreciation Expense 7000 / CR Accumulated Depreciation 1350). Annual tooling and insurance are capitalized as prepaids and amortized over 12 months. Burn &amp; runway Monthly operating burn ≈ operating loss + non-cash addbacks *[continues in the holon]*

- Section role: `https://cadencelabs.example.com/roles/disclosures/AccountingPolicies`

<a id="disaggregation-of-revenue"></a>

## Disaggregation of Revenue

| | 2025-10-01 to 2026-09-30 |
|---|---:|
| **Revenue from Contract with Customer, Excluding Assessed Tax** | [1,181,999.40][f60] |
| &nbsp;&nbsp;Subscription Revenue | [1,097,999.40][f61] |
| &nbsp;&nbsp;Professional Services Revenue | [84,000.00][f62] |

[f60]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S5>
[f61]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RQ>
[f62]: <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RP>

- Section role: `https://cadencelabs.example.com/roles/disclosures/DisaggregationOfRevenue`

<details>
<summary>RDF: 3 facts above (21 triples)</summary>

<!-- databook:id: disaggregation-of-revenue-facts -->
<!-- databook:label: Disaggregation of Revenue: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q#scene -->
<!-- mode=reference -->
```turtle
@prefix cadence: <https://robosystems.ai/taxonomy/cadence/> .
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RP>
    a rs:Fact ;
    rs:element cadence:ProfessionalServicesRevenue ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "84000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73RQ>
    a rs:Fact ;
    rs:element cadence:SubscriptionRevenue ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "1097999.4"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/fact/fact_01M8QD9ZKAN07594WHAZSJ73S5>
    a rs:Fact ;
    rs:element rs-gaap:RevenueFromContractWithCustomerExcludingAssessedTax ;
    rs:period <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q/unit/u_USD> ;
    rs:numericValue "1181999.4"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

The element, period and unit each fact points at are described in the holon.

</details>

## Validation

The holon this was written from **conforms to the holon format**. Each named graph is checked against its own SHACL shapes, and the graphs together for references that cross them.

| Graph | Verdict | Triples | Violations | Warnings |
|---|---|---:|---:|---:|
| `#scene` | conforms | 1,407 | 0 | 0 |
| `#projection` | conforms | 3,580 | 0 | 0 |
| `#boundary` | conforms | 800 | 0 | 0 |
| `#lineage` | absent | | | |
| the graphs together | conforms | 5,262 | 0 | 0 |

Read back, the report **holds together**: 62 facts, 24 of 24 calculations foot. This is a check that the report agrees with itself, not that it is complete or true.

## The holon

Everything in this document comes from one file, and the file has more.

- **Report**: `https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q`
- **Holon**: [`rpt_01M8QD9YVP11AMSRCYEYRTN60Q-g2.holon.jsonld`](rpt_01M8QD9YVP11AMSRCYEYRTN60Q-g2.holon.jsonld)
- **SHA-256**: `9ed6661e0104aa5df1d6d850e0db2f7e9a1ce12cbff60cdd3d345e1fd528483b`

| Named graph | Holds | Triples | In this document |
|---|---|---:|---|
| `https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q#scene` | what the report states: the facts and what each points at | 1,407 | projected: the tables and Turtle blocks above |
| `https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q#projection` | how it is arranged: structures, presentation and definition arcs | 3,580 | in the holon only |
| `https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q#boundary` | the roll-ups the facts must obey: calculation arcs | 800 | in the holon only |
| `https://robosystems.ai/report/rpt_01M8QD9YVP11AMSRCYEYRTN60Q#lineage` | the ledger behind the facts: contributions, lines, entries, events |  | not in this holon |

To read the whole report: `xbrlkit view <holon>` opens it rendered, `xbrlkit serve` puts it behind tools a model can call, and `xbrlkit validate <holon>` repeats the check above.
