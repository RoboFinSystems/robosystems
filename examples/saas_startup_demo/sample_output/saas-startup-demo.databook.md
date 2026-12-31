---
id: "https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/databook"
title: "Cadence Labs, Inc.: for the period ended 2026-10-31"
type: "databook"
version: "1.0.0"
created: "2026-12-14"
description: "Cadence Labs, Inc.: for the period ended 2026-10-31, as a document to read: each section of the report as a table of its consolidated values, with the same facts beside it as RDF. A projection of the report's holon, which holds everything."
domain: "https://robosystems.ai/vocab/"
subject:
  - "financial report"
  - "XBRL"
  - "holon"
graph:
  namespace: "https://robosystems.ai/vocab/"
  triple_count: 510
  subjects: 66
  rdf_version: "1.1"
  turtle_version: "1.1"
  reification: false
shapes:
  - "https://robosystems.ai/vocab/shapes/scene"
  - "https://robosystems.ai/vocab/shapes/projection"
  - "https://robosystems.ai/vocab/shapes/boundary"
  - "https://robosystems.ai/vocab/shapes/dataset"
process:
  transformer: "xbrlkit 0.34.0"
  transformer_type: "script"
  transformer_iri: "https://github.com/RoboFinSystems/xbrlkit"
  inputs:
    - iri: "https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X"
      role: "primary"
      description: "The report's holon (sha256:8f1f3f7eb2216101088457a3042963f9a9d2c4481ea19a3d0f5705bf56eee80d). This DataBook is a projection of it; every value here is a fact in its #scene graph."
    - {iri: "https://robosystems.ai/vocab/shapes/", role: "constraint", description: "The holon format's SHACL shapes, one set per named graph."}
  timestamp: "2026-12-31T01:57:26Z"
  note: "Written from the holon alone: nothing here was read from anywhere else, so the DataBook can be made again from the file it describes."
xbrl_holon:
  report:
    iri: "https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X"
    id: "rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X"
    entity: "Cadence Labs, Inc."
    filed: "2026-12-14"
    reporting_style: "025f5d48-12ce-5d65-b9eb-4f137a10ef06"
  holon:
    iri: "https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X"
    sha256: "8f1f3f7eb2216101088457a3042963f9a9d2c4481ea19a3d0f5705bf56eee80d"
    href: "saas-startup-demo.holon.jsonld"
  graphs:
    - {name: "scene", iri: "https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X#scene", disposition: "projected", triples: 1375}
    - {name: "projection", iri: "https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X#projection", disposition: "referenced", triples: 3830}
    - {name: "boundary", iri: "https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X#boundary", disposition: "referenced", triples: 1270}
    - {name: "lineage", iri: "https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X#lineage", disposition: "absent"}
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
      calculations_checked: 25
      calculations_footed: 25
      problems: 0
---

# Cadence Labs, Inc.: for the period ended 2026-10-31

## Contents

| Section | Facts | Shown here |
|---|---:|---:|
| [Balance Sheet](#balance-sheet) | 30 | 30 |
| [Income Statement](#income-statement) | 14 | 14 |
| [Cash Flow Statement](#cash-flow-statement) | 10 | 10 |
| [Statement of Changes in Equity](#statement-of-changes-in-equity) | 3 | 3 |
| [Significant Accounting Policies](#significant-accounting-policies) | 2 | 2 |
| [Disaggregation of Revenue](#disaggregation-of-revenue) | 3 | 3 |

## Balance Sheet

| | 2026-10-31 | 2025-10-31 |
|---|---:|---:|
| &nbsp;&nbsp;&nbsp;&nbsp;Cash and Cash Equivalents, at Carrying Value | [1,557,604.43][f1] | [2,356,121.82][f2] |
| &nbsp;&nbsp;&nbsp;&nbsp;Accounts Receivable, after Allowance for Credit Loss, Current | [9,200.00][f3] | [4,400.00][f4] |
| &nbsp;&nbsp;&nbsp;&nbsp;Prepaid Expense, Current | [36,500.00][f5] | [36,500.00][f6] |
| &nbsp;&nbsp;**Assets, Current** | [1,603,304.43][f7] | [2,397,021.82][f8] |
| &nbsp;&nbsp;&nbsp;&nbsp;Property, Plant and Equipment, Net | [59,533.38][f9] | [50,600.00][f10] |
| &nbsp;&nbsp;**Assets, Noncurrent** | [59,533.38][f11] | [50,600.00][f12] |
| **Assets** | [1,662,837.81][f13] | [2,447,621.82][f14] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Accounts Payable, Current | [0.00][f15] | [0.00][f16] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Contract with Customer, Liability, Current | [699,538.51][f17] | [445,255.30][f18] |
| &nbsp;&nbsp;&nbsp;&nbsp;**Liabilities, Current** | [699,538.51][f19] | [445,255.30][f20] |
| &nbsp;&nbsp;**Liabilities** | [699,538.51][f21] | [445,255.30][f22] |
| &nbsp;&nbsp;&nbsp;&nbsp;Additional Paid in Capital | [2,835,000.00][f23] | [2,835,000.00][f24] |
| &nbsp;&nbsp;&nbsp;&nbsp;Retained Earnings (Accumulated Deficit) | [(1,871,700.70)][f25] | [(832,633.48)][f26] |
| &nbsp;&nbsp;**Stockholders' Equity Attributable to Parent** | [963,299.30][f27] | [2,002,366.52][f28] |
| **Liabilities and Equity** | [1,662,837.81][f29] | [2,447,621.82][f30] |

[f1]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1BX>
[f2]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CC>
[f3]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1BV>
[f4]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CA>
[f5]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C3>
[f6]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CE>
[f7]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CV>
[f8]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DD>
[f9]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CK>
[f10]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CM>
[f11]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CX>
[f12]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DE>
[f13]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D4>
[f14]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DG>
[f15]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1BT>
[f16]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C9>
[f17]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1BY>
[f18]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CD>
[f19]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D5>
[f20]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DH>
[f21]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CY>
[f22]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DF>
[f23]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1BW>
[f24]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CB>
[f25]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C5>
[f26]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CF>
[f27]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D7>
[f28]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DJ>
[f29]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CS>
[f30]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DC>

<details>
<summary>RDF (245 triples)</summary>

<!-- databook:id: balance-sheet-block -->
<!-- databook:label: Balance Sheet -->
<!-- xbrl:source-graph: https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/ib/b6dfb8d2-8ee9-5597-9a3b-8aeee625ff0d>
    a rs:InformationBlock ;
    skos:prefLabel "0001 - Statement - Balance Sheet" ;
    rs:blockType "balance_sheet" ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:structure <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/structure/b6dfb8d2-8ee9-5597-9a3b-8aeee625ff0d> .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1BT>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:AccountsPayableCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1BV>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:AccountsReceivableNetCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "9200"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1BW>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:AdditionalPaidInCapital ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "2835000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1BX>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:CashAndCashEquivalentsAtCarryingValue ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "1557604.43"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1BY>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:ContractWithCustomerLiabilityCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "699538.51"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C3>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:PrepaidExpenseCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "36500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C5>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:RetainedEarningsAccumulatedDeficit ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "-1871700.7"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C9>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:AccountsPayableCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CA>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:AccountsReceivableNetCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "4400"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CB>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:AdditionalPaidInCapital ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "2835000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CC>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:CashAndCashEquivalentsAtCarryingValue ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "2356121.82"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CD>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:ContractWithCustomerLiabilityCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "445255.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CE>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:PrepaidExpenseCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "36500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CF>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:RetainedEarningsAccumulatedDeficit ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "-832633.48"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CK>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:PropertyPlantAndEquipmentNet ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "59533.38"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CM>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:PropertyPlantAndEquipmentNet ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "50600"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CS>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:LiabilitiesAndStockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "1662837.81"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CV>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:AssetsCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "1603304.43"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CX>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:AssetsNoncurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "59533.38"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CY>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:Liabilities ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "699538.51"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D4>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:Assets ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "1662837.81"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D5>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:LiabilitiesCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "699538.51"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D7>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "963299.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DC>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:LiabilitiesAndStockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "2447621.82"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DD>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:AssetsCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "2397021.82"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DE>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:AssetsNoncurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "50600"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DF>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:Liabilities ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "445255.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DG>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:Assets ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "2447621.82"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DH>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:LiabilitiesCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "445255.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DJ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YR> ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "2002366.52"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

</details>

## Income Statement

| | 2025-11-01 to 2026-10-31 |
|---|---:|
| &nbsp;&nbsp;Revenue from Contract with Customer, Excluding Assessed Tax | [1,181,999.40][f31] |
| **Revenues** | [1,181,999.40][f32] |
| &nbsp;&nbsp;Cost of Product and Service Sold | [252,000.00][f33] |
| **Cost of Revenue** | [252,000.00][f34] |
| **Gross Profit** | [929,999.40][f35] |
| &nbsp;&nbsp;General and Administrative Expense | [480,000.00][f36] |
| &nbsp;&nbsp;Selling and Marketing Expense | [708,000.00][f37] |
| &nbsp;&nbsp;Research and Development Expense | [750,000.00][f38] |
| &nbsp;&nbsp;Depreciation, Depletion and Amortization | [31,066.62][f39] |
| **Operating Expenses** | [1,969,066.62][f40] |
| **Operating Income (Loss)** | [(1,039,067.22)][f41] |
| **Income (Loss) from Continuing Operations before Income Taxes, Noncontrolling Interest** | [(1,039,067.22)][f42] |
| **Income (Loss) from Continuing Operations, Net of Tax, Attributable to Parent** | [(1,039,067.22)][f43] |
| **Net Income (Loss) Attributable to Parent** | [(1,039,067.22)][f44] |

[f31]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C6>
[f32]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CT>
[f33]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1BZ>
[f34]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CW>
[f35]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D1>
[f36]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C2>
[f37]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C8>
[f38]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C4>
[f39]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C0>
[f40]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DA>
[f41]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D9>
[f42]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D0>
[f43]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D6>
[f44]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CG>

<details>
<summary>RDF (117 triples)</summary>

<!-- databook:id: income-statement-block -->
<!-- databook:label: Income Statement -->
<!-- xbrl:source-graph: https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/ib/47cd6544-03d1-5bc1-8c28-31c0cfa450f9>
    a rs:InformationBlock ;
    skos:prefLabel "0002 - Statement - Income Statement" ;
    rs:blockType "income_statement" ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YS> ;
    rs:structure <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/structure/47cd6544-03d1-5bc1-8c28-31c0cfa450f9> .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1BZ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YS> ;
    rs:element rs-gaap:CostOfGoodsAndServicesSold ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "252000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C0>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YS> ;
    rs:element rs-gaap:DepreciationDepletionAndAmortization ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "31066.62"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C2>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YS> ;
    rs:element rs-gaap:GeneralAndAdministrativeExpense ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "480000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C4>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YS> ;
    rs:element rs-gaap:ResearchAndDevelopmentExpense ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "750000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C6>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YS> ;
    rs:element rs-gaap:RevenueFromContractWithCustomerExcludingAssessedTax ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "1181999.4"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C8>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YS> ;
    rs:element rs-gaap:SellingAndMarketingExpense ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "708000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CG>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YS> ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "-1039067.22"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CT>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YS> ;
    rs:element rs-gaap:Revenues ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "1181999.4"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CW>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YS> ;
    rs:element rs-gaap:CostOfRevenue ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "252000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D0>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YS> ;
    rs:element rs-gaap:IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "-1039067.22"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D1>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YS> ;
    rs:element rs-gaap:GrossProfit ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "929999.4"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D6>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YS> ;
    rs:element rs-gaap:IncomeLossFromContinuingOperations ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "-1039067.22"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D9>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YS> ;
    rs:element rs-gaap:OperatingIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "-1039067.22"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DA>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YS> ;
    rs:element rs-gaap:OperatingExpenses ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "1969066.62"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

</details>

## Cash Flow Statement

| | 2025-11-01 to 2026-10-31 |
|---|---:|
| Cash, Cash Equivalents, Restricted Cash, and Restricted Cash Equivalents, beginning of period | [2,356,121.82][f45] |
| &nbsp;&nbsp;&nbsp;&nbsp;Net Income (Loss) Attributable to Parent | [(1,039,067.22)][f46] |
| &nbsp;&nbsp;&nbsp;&nbsp;Depreciation, Depletion and Amortization | [31,066.62][f47] |
| &nbsp;&nbsp;&nbsp;&nbsp;(Increase) Decrease in Accounts Receivable | [(4,800.00)][f48] |
| &nbsp;&nbsp;&nbsp;&nbsp;Increase (Decrease) in Contract with Customer, Liability | [254,283.21][f49] |
| &nbsp;&nbsp;Cash Provided by (Used in) Operating Activity, Including Discontinued Operation | [(758,517.39)][f50] |
| &nbsp;&nbsp;&nbsp;&nbsp;Payments to Acquire Property, Plant, and Equipment | [(40,000.00)][f51] |
| &nbsp;&nbsp;**Cash Provided by (Used in) Investing Activity, Including Discontinued Operation** | [(40,000.00)][f52] |
| **Cash, Cash Equivalent, Restricted Cash, and Restricted Cash Equivalent, Period Increase (Decrease), Including Exchange Rate Effect and Discontinued Operation** | [(798,517.39)][f53] |
| **Cash, Cash Equivalents, Restricted Cash, and Restricted Cash Equivalents, end of period** | [1,557,604.43][f54] |

[f45]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DB>
[f46]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CJ>
[f47]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C1>
[f48]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CP>
[f49]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CN>
[f50]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D2>
[f51]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CQ>
[f52]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D3>
[f53]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CZ>
[f54]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CR>

<details>
<summary>RDF (85 triples)</summary>

<!-- databook:id: cash-flow-statement-block -->
<!-- databook:label: Cash Flow Statement -->
<!-- xbrl:source-graph: https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/ib/5473639a-2dac-56a6-b9e5-38480ea38bc1>
    a rs:InformationBlock ;
    skos:prefLabel "0003 - Statement - Cash Flow Statement" ;
    rs:blockType "cash_flow_statement" ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YT> ;
    rs:structure <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/structure/5473639a-2dac-56a6-b9e5-38480ea38bc1> .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C1>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YT> ;
    rs:element rs-gaap:DepreciationDepletionAndAmortization ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "31066.62"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CJ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YT> ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "-1039067.22"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CN>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YT> ;
    rs:element rs-gaap:IncreaseDecreaseInContractWithCustomerLiability ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "254283.21"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CP>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YT> ;
    rs:element rs-gaap:IncreaseDecreaseInAccountsReceivable ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "4800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CQ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YT> ;
    rs:element rs-gaap:PaymentsToAcquirePropertyPlantAndEquipment ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "40000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CR>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YT> ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "1557604.43"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CZ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YT> ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "-798517.39"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D2>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YT> ;
    rs:element rs-gaap:NetCashProvidedByUsedInOperatingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "-758517.39"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D3>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YT> ;
    rs:element rs-gaap:NetCashProvidedByUsedInInvestingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "-40000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DB>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YT> ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "2356121.82"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

</details>

## Statement of Changes in Equity

| | 2025-11-01 to 2026-10-31 |
|---|---:|
| Stockholders' Equity Attributable to Parent, beginning balance | [2,002,366.52][f55] |
| Net Income (Loss) Attributable to Parent | [(1,039,067.22)][f56] |
| **Stockholders' Equity Attributable to Parent, ending balance** | [963,299.30][f57] |

[f55]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DK>
[f56]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CH>
[f57]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D8>

<details>
<summary>RDF (29 triples)</summary>

<!-- databook:id: statement-of-changes-in-equity-block -->
<!-- databook:label: Statement of Changes in Equity -->
<!-- xbrl:source-graph: https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/ib/0b179e5c-5f02-506d-b8d5-860cb10c7694>
    a rs:InformationBlock ;
    skos:prefLabel "0004 - Statement - Statement of Changes in Equity" ;
    rs:blockType "equity_statement" ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YV> ;
    rs:structure <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/structure/0b179e5c-5f02-506d-b8d5-860cb10c7694> .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1CH>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YV> ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "-1039067.22"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1D8>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YV> ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "963299.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1DK>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YV> ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "2002366.52"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

</details>

## Significant Accounting Policies

**[Revenue Recognition Policy][f58]**

[f58]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQFPNQ7X03WMS0G32YY>

### Revenue Recognition Policy — Cadence Labs, Inc.

#### Standard

Revenue is recognized under ASC 606 as the performance obligation is satisfied.

#### Subscriptions (annual, prepaid)

- Customers sign annual contracts and pay the full year up front.
- Cash collected is recorded as **Deferred Revenue (2300)**, a current liability.
- Revenue is recognized **ratably** over the 12-month term: DR Deferred Revenue / CR Subscription Revenue (4000) each month.
- The deferred-revenue balance equals contracts billed but not yet delivered. It is a source of working-capital "float" — cash in hand that finances operations but is owed as future service.

#### Professional Services

- Onboarding/implementation is billed net-30 and recognized as delivered: DR AR (1100) / CR Professional Services (4100).

#### Why it matters for runway

Because subscriptions are prepaid, cash collected can exceed revenue recognized while the business grows — softening the cash burn. That float is a liability, not equity. When assessing how long the company can operate, subtract deferred revenue from cash before dividing by the burn.

**[Operating Expense and Burn Policy][f59]**

[f59]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQFPNQ7X03WMS0G32YZ>

### Operating Expense & Burn Policy — Cadence Labs, Inc.

#### Expense classification (by function)

| Function | Account | Includes |
| --- | --- | --- |
| Cost of Revenue | 5000 | Cloud hosting, customer support |
| Research & Development | 6000 | Engineering salaries, product development |
| Sales & Marketing | 6100 | Sales team, commissions, advertising |
| General & Administrative | 6200 / 6300 / 6400 | Admin, finance, legal, rent, software tools |

R&D is expensed as incurred (no internal-use software capitalization in this policy).

#### Depreciation & Prepaids

Straight-line. Equipment over 36 months; the office build-out over 60 months (DR Depreciation Expense 7000 / CR Accumulated Depreciation 1350). The computer equipment bought before the opening balance carries forward at its $55,000 carrying amount and depreciates over its 25 remaining months, so its schedule starts from the opening balance rather than from original cost. Annual tooling and insurance are capitalized as prepaids and amortized over 12 months.

#### Burn & runway

- **Monthly operating burn** ≈ operating loss + non-cash addbacks (depreciation/amortization), adjusted for working-capital movements.
- **Runway** = cash ÷ net monthly burn. Report it net of deferred revenue: the prepayment float inflates the cash balance with obligations owed as service.

<details>
<summary>RDF (5 triples)</summary>

<!-- databook:id: significant-accounting-policies-block -->
<!-- databook:label: Significant Accounting Policies -->
<!-- xbrl:source-graph: https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/ib/struct_01M9SP831HT3541YCE4CS2T8FJ>
    a rs:InformationBlock ;
    skos:prefLabel "0100 - Disclosure - Significant Accounting Policies" ;
    rs:blockType "regulatory_disclosure" ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PQEC3H944DPC1DHJGE9> ;
    rs:structure <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/structure/struct_01M9SP831HT3541YCE4CS2T8FJ> .
```

</details>

## Disaggregation of Revenue

| | 2025-11-01 to 2026-10-31 |
|---|---:|
| &nbsp;&nbsp;Subscription Revenue | [1,097,999.40][f60] |
| &nbsp;&nbsp;Professional Services Revenue | [84,000.00][f61] |
| **Revenue from Contract with Customer, Excluding Assessed Tax** | [1,181,999.40][f62] |

[f60]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1BS>
[f61]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1BR>
[f62]: <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C7>

<details>
<summary>RDF (29 triples)</summary>

<!-- databook:id: disaggregation-of-revenue-block -->
<!-- databook:label: Disaggregation of Revenue -->
<!-- xbrl:source-graph: https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X#scene -->
<!-- mode=reference -->
```turtle
@prefix cadence: <https://robosystems.ai/taxonomy/cadence/> .
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/ib/struct_01M9SP7Y34Q7YH5X2H5XPQ0QFH>
    a rs:InformationBlock ;
    skos:prefLabel "0101 - Disclosure - Disaggregation of Revenue" ;
    rs:blockType "regulatory_disclosure" ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YW> ;
    rs:structure <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/structure/struct_01M9SP7Y34Q7YH5X2H5XPQ0QFH> .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1BR>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YW> ;
    rs:element cadence:ProfessionalServicesRevenue ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "84000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1BS>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YW> ;
    rs:element cadence:SubscriptionRevenue ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "1097999.4"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/fact/fact_01M9SP8PQ9XDDK9YC11PCHF1C7>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01M9SP8PPWQ9M5EFXZ297JN2YW> ;
    rs:element rs-gaap:RevenueFromContractWithCustomerExcludingAssessedTax ;
    rs:period <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X/unit/u_USD> ;
    rs:numericValue "1181999.4"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

</details>

## Validation

| Graph | Verdict | Triples | Violations | Warnings |
|---|---|---:|---:|---:|
| `#scene` | conforms | 1,375 | 0 | 0 |
| `#projection` | conforms | 3,830 | 0 | 0 |
| `#boundary` | conforms | 1,270 | 0 | 0 |
| `#lineage` | absent | | | |
| the graphs together | conforms | 5,951 | 0 | 0 |

62 facts; 25 of 25 calculations foot.

## The holon

- **Report**: `https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X`
- **Holon**: [`saas-startup-demo.holon.jsonld`](saas-startup-demo.holon.jsonld)
- **SHA-256**: `8f1f3f7eb2216101088457a3042963f9a9d2c4481ea19a3d0f5705bf56eee80d`

| Named graph | Triples | In this document |
|---|---:|---|
| `https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X#scene` | 1,375 | projected |
| `https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X#projection` | 3,830 | referenced |
| `https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X#boundary` | 1,270 | referenced |
| `https://robosystems.ai/report/rpt_01M9SP8P9DPEYMRQWG7MZ6Z04X#lineage` |  | absent |
