---
id: "https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/databook"
title: "Cadence Labs, Inc.: for the period ended 2026-10-31"
type: "databook"
version: "1.0.0"
created: "2026-12-08"
description: "Cadence Labs, Inc.: for the period ended 2026-10-31, as a document to read: each section of the report as a table of its consolidated values, with the same facts beside it as RDF. A projection of the report's holon, which holds everything."
domain: "https://robosystems.ai/vocab/"
subject:
  - "financial report"
  - "XBRL"
  - "holon"
graph:
  namespace: "https://robosystems.ai/vocab/"
  named_graph: "https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD#scene"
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
  transformer: "xbrlkit 0.29.1"
  transformer_type: "script"
  transformer_iri: "https://github.com/RoboFinSystems/xbrlkit"
  inputs:
    - iri: "https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD"
      role: "primary"
      description: "The report's holon (sha256:047423c311a4daa0933d0635504be93f376af29121e08ec70e6d2b7b4701633e). This DataBook is a projection of it; every value here is a fact in its #scene graph."
    - {iri: "https://robosystems.ai/vocab/shapes/", role: "constraint", description: "The holon format's SHACL shapes, one set per named graph."}
  timestamp: "2026-12-08T17:49:22Z"
  note: "Written from the holon alone: nothing here was read from anywhere else, so the DataBook can be made again from the file it describes."
xbrl_holon:
  report:
    iri: "https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD"
    id: "rpt_01M9BCCCA5WSCS6QDQC5KJSEHD"
    entity: "Cadence Labs, Inc."
    filed: "2026-12-08"
    reporting_style: "025f5d48-12ce-5d65-b9eb-4f137a10ef06"
  holon:
    iri: "https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD"
    sha256: "047423c311a4daa0933d0635504be93f376af29121e08ec70e6d2b7b4701633e"
    href: "rpt_01M9BCCCA5WSCS6QDQC5KJSEHD-g2.holon.jsonld"
  graphs:
    - {name: "scene", iri: "https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD#scene", disposition: "projected", triples: 1405}
    - {name: "projection", iri: "https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD#projection", disposition: "referenced", triples: 3764}
    - {name: "boundary", iri: "https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD#boundary", disposition: "referenced", triples: 840}
    - {name: "lineage", iri: "https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD#lineage", disposition: "absent"}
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

# Cadence Labs, Inc.: for the period ended 2026-10-31

## Overview

This is a report as a document to read. Each section below is one information block of the report: a table of its consolidated values, and beneath it the same facts as RDF. It is a **projection of the report's holon** ([`rpt_01M9BCCCA5WSCS6QDQC5KJSEHD-g2.holon.jsonld`](rpt_01M9BCCCA5WSCS6QDQC5KJSEHD-g2.holon.jsonld)), and the holon holds everything this leaves out: how each section is arranged, the roll-ups the values must obey, the breakdowns by segment or other axis, and, where the producer attached it, the ledger behind each figure.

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

| | 2026-10-31 | 2025-10-31 |
|---|---:|---:|
| **Assets** | [1,662,837.81][f1] | [2,447,621.82][f2] |
| &nbsp;&nbsp;**Assets, Current** | [1,603,304.43][f3] | [2,397,021.82][f4] |
| &nbsp;&nbsp;&nbsp;&nbsp;Cash and Cash Equivalents, at Carrying Value | [1,557,604.43][f5] | [2,356,121.82][f6] |
| &nbsp;&nbsp;&nbsp;&nbsp;Accounts Receivable, after Allowance for Credit Loss, Current | [9,200.00][f7] | [4,400.00][f8] |
| &nbsp;&nbsp;&nbsp;&nbsp;Prepaid Expense, Current | [36,500.00][f9] | [36,500.00][f10] |
| &nbsp;&nbsp;**Assets, Noncurrent** | [59,533.38][f11] | [50,600.00][f12] |
| &nbsp;&nbsp;&nbsp;&nbsp;Property, Plant and Equipment, Net | [59,533.38][f13] | [50,600.00][f14] |
| **Liabilities and Equity** | [1,662,837.81][f15] | [2,447,621.82][f16] |
| &nbsp;&nbsp;**Liabilities** | [699,538.51][f17] | [445,255.30][f18] |
| &nbsp;&nbsp;&nbsp;&nbsp;**Liabilities, Current** | [699,538.51][f19] | [445,255.30][f20] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Accounts Payable, Current | [0.00][f21] | [0.00][f22] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Contract with Customer, Liability, Current | [699,538.51][f23] | [445,255.30][f24] |
| &nbsp;&nbsp;**Stockholders' Equity Attributable to Parent** | [963,299.30][f25] | [2,002,366.52][f26] |
| &nbsp;&nbsp;&nbsp;&nbsp;Additional Paid in Capital | [2,835,000.00][f27] | [2,835,000.00][f28] |
| &nbsp;&nbsp;&nbsp;&nbsp;Retained Earnings (Accumulated Deficit) | [(1,871,700.70)][f29] | [(832,633.48)][f30] |

[f1]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPX>
[f2]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQE>
[f3]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPW>
[f4]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQD>
[f5]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNV>
[f6]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPA>
[f7]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNS>
[f8]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP8>
[f9]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP1>
[f10]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPC>
[f11]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPV>
[f12]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQC>
[f13]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPH>
[f14]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPJ>
[f15]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ1>
[f16]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQF>
[f17]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ5>
[f18]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQG>
[f19]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ6>
[f20]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQH>
[f21]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNR>
[f22]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP7>
[f23]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNW>
[f24]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPB>
[f25]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPQ>
[f26]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQA>
[f27]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNT>
[f28]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP9>
[f29]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP3>
[f30]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPD>

- Section role: `https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-presentation/BS-classified`

<details>
<summary>RDF: 30 facts above (210 triples)</summary>

<!-- databook:id: balance-sheet-facts -->
<!-- databook:label: Balance Sheet: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNR>
    a rs:Fact ;
    rs:element rs-gaap:AccountsPayableCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNS>
    a rs:Fact ;
    rs:element rs-gaap:AccountsReceivableNetCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "9200"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNT>
    a rs:Fact ;
    rs:element rs-gaap:AdditionalPaidInCapital ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "2835000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNV>
    a rs:Fact ;
    rs:element rs-gaap:CashAndCashEquivalentsAtCarryingValue ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "1557604.43"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNW>
    a rs:Fact ;
    rs:element rs-gaap:ContractWithCustomerLiabilityCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "699538.51"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP1>
    a rs:Fact ;
    rs:element rs-gaap:PrepaidExpenseCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "36500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP3>
    a rs:Fact ;
    rs:element rs-gaap:RetainedEarningsAccumulatedDeficit ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "-1871700.7"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP7>
    a rs:Fact ;
    rs:element rs-gaap:AccountsPayableCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP8>
    a rs:Fact ;
    rs:element rs-gaap:AccountsReceivableNetCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "4400"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP9>
    a rs:Fact ;
    rs:element rs-gaap:AdditionalPaidInCapital ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "2835000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPA>
    a rs:Fact ;
    rs:element rs-gaap:CashAndCashEquivalentsAtCarryingValue ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "2356121.82"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPB>
    a rs:Fact ;
    rs:element rs-gaap:ContractWithCustomerLiabilityCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "445255.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPC>
    a rs:Fact ;
    rs:element rs-gaap:PrepaidExpenseCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "36500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPD>
    a rs:Fact ;
    rs:element rs-gaap:RetainedEarningsAccumulatedDeficit ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "-832633.48"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPH>
    a rs:Fact ;
    rs:element rs-gaap:PropertyPlantAndEquipmentNet ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "59533.38"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPJ>
    a rs:Fact ;
    rs:element rs-gaap:PropertyPlantAndEquipmentNet ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "50600"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPQ>
    a rs:Fact ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "963299.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPV>
    a rs:Fact ;
    rs:element rs-gaap:AssetsNoncurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "59533.38"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPW>
    a rs:Fact ;
    rs:element rs-gaap:AssetsCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "1603304.43"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPX>
    a rs:Fact ;
    rs:element rs-gaap:Assets ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "1662837.81"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ1>
    a rs:Fact ;
    rs:element rs-gaap:LiabilitiesAndStockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "1662837.81"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ5>
    a rs:Fact ;
    rs:element rs-gaap:Liabilities ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "699538.51"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ6>
    a rs:Fact ;
    rs:element rs-gaap:LiabilitiesCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "699538.51"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQA>
    a rs:Fact ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "2002366.52"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQC>
    a rs:Fact ;
    rs:element rs-gaap:AssetsNoncurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "50600"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQD>
    a rs:Fact ;
    rs:element rs-gaap:AssetsCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "2397021.82"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQE>
    a rs:Fact ;
    rs:element rs-gaap:Assets ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "2447621.82"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQF>
    a rs:Fact ;
    rs:element rs-gaap:LiabilitiesAndStockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "2447621.82"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQG>
    a rs:Fact ;
    rs:element rs-gaap:Liabilities ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "445255.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQH>
    a rs:Fact ;
    rs:element rs-gaap:LiabilitiesCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "445255.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

The element, period and unit each fact points at are described in the holon.

</details>

<a id="income-statement"></a>

## Income Statement

| | 2025-11-01 to 2026-10-31 |
|---|---:|
| **Revenues** | [1,181,999.40][f31] |
| &nbsp;&nbsp;Revenue from Contract with Customer, Excluding Assessed Tax | [1,181,999.40][f32] |
| **Cost of Revenue** | [252,000.00][f33] |
| &nbsp;&nbsp;Cost of Product and Service Sold | [252,000.00][f34] |
| **Gross Profit** | [929,999.40][f35] |
| **Operating Expenses** | [1,969,066.62][f36] |
| &nbsp;&nbsp;General and Administrative Expense | [480,000.00][f37] |
| &nbsp;&nbsp;Selling and Marketing Expense | [708,000.00][f38] |
| &nbsp;&nbsp;Research and Development Expense | [750,000.00][f39] |
| &nbsp;&nbsp;Depreciation, Depletion and Amortization | [31,066.62][f40] |
| **Operating Income (Loss)** | [(1,039,067.22)][f41] |
| **Income (Loss) from Continuing Operations before Income Taxes, Noncontrolling Interest** | [(1,039,067.22)][f42] |
| **Income (Loss) from Continuing Operations, Net of Tax, Attributable to Parent** | [(1,039,067.22)][f43] |
| **Net Income (Loss) Attributable to Parent** | [(1,039,067.22)][f44] |

[f31]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPY>
[f32]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP5>
[f33]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ0>
[f34]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNX>
[f35]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPZ>
[f36]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ8>
[f37]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP0>
[f38]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP6>
[f39]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP2>
[f40]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNY>
[f41]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ7>
[f42]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ2>
[f43]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ3>
[f44]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPE>

- Section role: `https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-presentation/IS-multistep`

<details>
<summary>RDF: 14 facts above (98 triples)</summary>

<!-- databook:id: income-statement-facts -->
<!-- databook:label: Income Statement: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNX>
    a rs:Fact ;
    rs:element rs-gaap:CostOfGoodsAndServicesSold ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "252000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNY>
    a rs:Fact ;
    rs:element rs-gaap:DepreciationDepletionAndAmortization ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "31066.62"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP0>
    a rs:Fact ;
    rs:element rs-gaap:GeneralAndAdministrativeExpense ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "480000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP2>
    a rs:Fact ;
    rs:element rs-gaap:ResearchAndDevelopmentExpense ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "750000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP5>
    a rs:Fact ;
    rs:element rs-gaap:RevenueFromContractWithCustomerExcludingAssessedTax ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "1181999.4"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP6>
    a rs:Fact ;
    rs:element rs-gaap:SellingAndMarketingExpense ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "708000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPE>
    a rs:Fact ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "-1039067.22"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPY>
    a rs:Fact ;
    rs:element rs-gaap:Revenues ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "1181999.4"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPZ>
    a rs:Fact ;
    rs:element rs-gaap:GrossProfit ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "929999.4"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ0>
    a rs:Fact ;
    rs:element rs-gaap:CostOfRevenue ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "252000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ2>
    a rs:Fact ;
    rs:element rs-gaap:IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "-1039067.22"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ3>
    a rs:Fact ;
    rs:element rs-gaap:IncomeLossFromContinuingOperations ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "-1039067.22"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ7>
    a rs:Fact ;
    rs:element rs-gaap:OperatingIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "-1039067.22"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ8>
    a rs:Fact ;
    rs:element rs-gaap:OperatingExpenses ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "1969066.62"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

The element, period and unit each fact points at are described in the holon.

</details>

<a id="cash-flow-statement"></a>

## Cash Flow Statement

| | 2025-11-01 to 2026-10-31 |
|---|---:|
| **Statement of Cash Flows [Abstract]** |  |
| &nbsp;&nbsp;Cash, Cash Equivalents, Restricted Cash, and Restricted Cash Equivalents, beginning of period | [2,356,121.82][f45] |
| &nbsp;&nbsp;**Cash, Cash Equivalent, Restricted Cash, and Restricted Cash Equivalent, Period Increase (Decrease), Including Exchange Rate Effect and Discontinued Operation** | [(798,517.39)][f46] |
| &nbsp;&nbsp;&nbsp;&nbsp;Cash Provided by (Used in) Operating Activity, Including Discontinued Operation | [(758,517.39)][f47] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Net Income (Loss) Attributable to Parent | [(1,039,067.22)][f48] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Depreciation, Depletion and Amortization | [31,066.62][f49] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;(Increase) Decrease in Accounts Receivable | [(4,800.00)][f50] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Increase (Decrease) in Contract with Customer, Liability | [254,283.21][f51] |
| &nbsp;&nbsp;&nbsp;&nbsp;Cash Provided by (Used in) Investing Activity, Including Discontinued Operation | [(40,000.00)][f52] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Payments to Acquire Property, Plant, and Equipment | [(40,000.00)][f53] |
| &nbsp;&nbsp;**Cash, Cash Equivalents, Restricted Cash, and Restricted Cash Equivalents, end of period** | [1,557,604.43][f54] |

[f45]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ9>
[f46]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPS>
[f47]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ4>
[f48]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPG>
[f49]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNZ>
[f50]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPM>
[f51]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPK>
[f52]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPT>
[f53]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPN>
[f54]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPP>

- Section role: `https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-presentation/CashFlow-indirect`

<details>
<summary>RDF: 10 facts above (70 triples)</summary>

<!-- databook:id: cash-flow-statement-facts -->
<!-- databook:label: Cash Flow Statement: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNZ>
    a rs:Fact ;
    rs:element rs-gaap:DepreciationDepletionAndAmortization ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "31066.62"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPG>
    a rs:Fact ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "-1039067.22"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPK>
    a rs:Fact ;
    rs:element rs-gaap:IncreaseDecreaseInContractWithCustomerLiability ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "254283.21"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPM>
    a rs:Fact ;
    rs:element rs-gaap:IncreaseDecreaseInAccountsReceivable ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "4800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPN>
    a rs:Fact ;
    rs:element rs-gaap:PaymentsToAcquirePropertyPlantAndEquipment ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "-40000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPP>
    a rs:Fact ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "1557604.43"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPS>
    a rs:Fact ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "-798517.39"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPT>
    a rs:Fact ;
    rs:element rs-gaap:NetCashProvidedByUsedInInvestingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "-40000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ4>
    a rs:Fact ;
    rs:element rs-gaap:NetCashProvidedByUsedInOperatingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "-758517.39"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQ9>
    a rs:Fact ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "2356121.82"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

The element, period and unit each fact points at are described in the holon.

</details>

<a id="statement-of-changes-in-equity"></a>

## Statement of Changes in Equity

| | 2025-11-01 to 2026-10-31 |
|---|---:|
| Stockholders' Equity Attributable to Parent, beginning balance | [2,002,366.52][f55] |
| Net Income (Loss) Attributable to Parent | [(1,039,067.22)][f56] |
| **Stockholders' Equity Attributable to Parent, ending balance** | [963,299.30][f57] |

[f55]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQB>
[f56]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPF>
[f57]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPR>

- Section role: `https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-presentation/Equity-rollforward`

<details>
<summary>RDF: 3 facts above (21 triples)</summary>

<!-- databook:id: statement-of-changes-in-equity-facts -->
<!-- databook:label: Statement of Changes in Equity: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPF>
    a rs:Fact ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "-1039067.22"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QPR>
    a rs:Fact ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "963299.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QQB>
    a rs:Fact ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "2002366.52"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

The element, period and unit each fact points at are described in the holon.

</details>

<a id="significant-accounting-policies"></a>

## Significant Accounting Policies

| | 2025-11-01 to 2026-10-31 |
|---|---:|
| Revenue Recognition Policy | [*text, 1,080 characters*][f58] |
| Operating Expense and Burn Policy | [*text, 1,278 characters*][f59] |

[f58]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD2HJY3JW2HS9G4QKHAJ>
[f59]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD2HJY3JW2HS9G4QKHAH>

**Revenue Recognition Policy**

> Revenue Recognition Policy — Cadence Labs, Inc. Standard Revenue is recognized under ASC 606 as the performance obligation is satisfied. Subscriptions (annual, prepaid) Customers sign annual contracts and pay the full year up front. Cash collected is recorded as Deferred Revenue (2300) , a current liability. Revenue is recognized ratably over the 12-month term: DR Deferred Revenue / CR Subscription Revenue (4000) each month. The deferred-revenue balance equals contracts billed but not yet delivered. It is a source of working-capital &quot;float&quot; — cash in hand that finances operations but is owed as future service. Professional Services Onboarding/implementation is billed net-30 and recognized as delivered: DR AR (1100) / CR Professional Services (4100). Why it matters for runway Because subscriptions are prepaid, cash collected can exceed revenue recognized while the business *[continues in the holon]*

**Operating Expense and Burn Policy**

> Operating Expense &amp; Burn Policy — Cadence Labs, Inc. Expense classification (by function) Function Account Includes Cost of Revenue 5000 Cloud hosting, customer support Research &amp; Development 6000 Engineering salaries, product development Sales &amp; Marketing 6100 Sales team, commissions, advertising General &amp; Administrative 6200 / 6300 / 6400 Admin, finance, legal, rent, software tools R&amp;D is expensed as incurred (no internal-use software capitalization in this policy). Depreciation &amp; Prepaids Straight-line. Equipment over 36 months; the office build-out over 60 months (DR Depreciation Expense 7000 / CR Accumulated Depreciation 1350). The computer equipment bought before the opening balance carries forward at its $55,000 carrying amount and depreciates over its 25 remaining months, so its schedule starts from the opening balance rather than from original cost. *[continues in the holon]*

- Section role: `https://cadencelabs.example.com/roles/disclosures/AccountingPolicies`

<a id="disaggregation-of-revenue"></a>

## Disaggregation of Revenue

| | 2025-11-01 to 2026-10-31 |
|---|---:|
| **Revenue from Contract with Customer, Excluding Assessed Tax** | [1,181,999.40][f60] |
| &nbsp;&nbsp;Subscription Revenue | [1,097,999.40][f61] |
| &nbsp;&nbsp;Professional Services Revenue | [84,000.00][f62] |

[f60]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP4>
[f61]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNQ>
[f62]: <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNP>

- Section role: `https://cadencelabs.example.com/roles/disclosures/DisaggregationOfRevenue`

<details>
<summary>RDF: 3 facts above (21 triples)</summary>

<!-- databook:id: disaggregation-of-revenue-facts -->
<!-- databook:label: Disaggregation of Revenue: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD#scene -->
<!-- mode=reference -->
```turtle
@prefix cadence: <https://robosystems.ai/taxonomy/cadence/> .
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNP>
    a rs:Fact ;
    rs:element cadence:ProfessionalServicesRevenue ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "84000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QNQ>
    a rs:Fact ;
    rs:element cadence:SubscriptionRevenue ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
    rs:numericValue "1097999.4"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/fact/fact_01M9BCCD28MQYKEDZWSEE87QP4>
    a rs:Fact ;
    rs:element rs-gaap:RevenueFromContractWithCustomerExcludingAssessedTax ;
    rs:period <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD/unit/u_USD> ;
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
| `#scene` | conforms | 1,405 | 0 | 0 |
| `#projection` | conforms | 3,764 | 0 | 0 |
| `#boundary` | conforms | 840 | 0 | 0 |
| `#lineage` | absent | | | |
| the graphs together | conforms | 5,486 | 0 | 0 |

Read back, the report **holds together**: 62 facts, 24 of 24 calculations foot. This is a check that the report agrees with itself, not that it is complete or true.

## The holon

Everything in this document comes from one file, and the file has more.

- **Report**: `https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD`
- **Holon**: [`rpt_01M9BCCCA5WSCS6QDQC5KJSEHD-g2.holon.jsonld`](rpt_01M9BCCCA5WSCS6QDQC5KJSEHD-g2.holon.jsonld)
- **SHA-256**: `047423c311a4daa0933d0635504be93f376af29121e08ec70e6d2b7b4701633e`

| Named graph | Holds | Triples | In this document |
|---|---|---:|---|
| `https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD#scene` | what the report states: the facts and what each points at | 1,405 | projected: the tables and Turtle blocks above |
| `https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD#projection` | how it is arranged: structures, presentation and definition arcs | 3,764 | in the holon only |
| `https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD#boundary` | the roll-ups the facts must obey: calculation arcs | 840 | in the holon only |
| `https://robosystems.ai/report/rpt_01M9BCCCA5WSCS6QDQC5KJSEHD#lineage` | the ledger behind the facts: contributions, lines, entries, events |  | not in this holon |

To read the whole report: `xbrlkit view <holon>` opens it rendered, `xbrlkit serve` puts it behind tools a model can call, and `xbrlkit validate <holon>` repeats the check above.
