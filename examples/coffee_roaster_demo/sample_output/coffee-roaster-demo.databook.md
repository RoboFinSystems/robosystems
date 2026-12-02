---
id: "https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/databook"
title: "Driftline Coffee Roasters: for the period ended 2026-10-31"
type: "databook"
version: "1.0.0"
created: "2026-12-02"
description: "Driftline Coffee Roasters: for the period ended 2026-10-31, as a document to read: each section of the report as a table of its consolidated values, with the same facts beside it as RDF. A projection of the report's holon, which holds everything."
domain: "https://robosystems.ai/vocab/"
subject:
  - "financial report"
  - "XBRL"
  - "holon"
graph:
  namespace: "https://robosystems.ai/vocab/"
  named_graph: "https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8#scene"
  triple_count: 581
  subjects: 83
  rdf_version: "1.1"
  turtle_version: "1.1"
  reification: false
shapes:
  - "https://robosystems.ai/vocab/shapes/scene"
  - "https://robosystems.ai/vocab/shapes/projection"
  - "https://robosystems.ai/vocab/shapes/boundary"
  - "https://robosystems.ai/vocab/shapes/dataset"
process:
  transformer: "xbrlkit 0.26.4"
  transformer_type: "script"
  transformer_iri: "https://github.com/RoboFinSystems/xbrlkit"
  inputs:
    - iri: "https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8"
      role: "primary"
      description: "The report's holon (sha256:07025a27e8fac9b14079268337984ebdc7a7918b16daf8ebebc38f31b67d364e). This DataBook is a projection of it; every value here is a fact in its #scene graph."
    - {iri: "https://robosystems.ai/vocab/shapes/", role: "constraint", description: "The holon format's SHACL shapes, one set per named graph."}
  timestamp: "2026-12-02T07:46:30Z"
  note: "Written from the holon alone: nothing here was read from anywhere else, so the DataBook can be made again from the file it describes."
xbrl_holon:
  report:
    iri: "https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8"
    id: "rpt_01M8TVG6FY4Q8X3APRX29WBFE8"
    entity: "Driftline Coffee Roasters"
    filed: "2026-12-02"
    reporting_style: "025f5d48-12ce-5d65-b9eb-4f137a10ef06"
  holon:
    iri: "https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8"
    sha256: "07025a27e8fac9b14079268337984ebdc7a7918b16daf8ebebc38f31b67d364e"
    href: "rpt_01M8TVG6FY4Q8X3APRX29WBFE8-g2.holon.jsonld"
  graphs:
    - {name: "scene", iri: "https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8#scene", disposition: "projected", triples: 1917}
    - {name: "projection", iri: "https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8#projection", disposition: "referenced", triples: 3832}
    - {name: "boundary", iri: "https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8#boundary", disposition: "referenced", triples: 860}
    - {name: "lineage", iri: "https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8#lineage", disposition: "absent"}
  sections:
    - {id: "balance-sheet", name: "Balance Sheet", facts: 40, drawn: true}
    - {id: "income-statement", name: "Income Statement", facts: 16, drawn: true}
    - {id: "cash-flow-statement", name: "Cash Flow Statement", facts: 16, drawn: true}
    - {id: "statement-of-changes-in-equity", name: "Statement of Changes in Equity", facts: 3, drawn: true}
    - {id: "significant-accounting-policies", name: "Significant Accounting Policies", facts: 3, drawn: true}
    - {id: "inventory-components", name: "Inventory Components", facts: 8, drawn: true}
  validation:
    conforms: true
    graphs:
      - {name: "scene", conforms: true, violations: 0, warnings: 0}
      - {name: "projection", conforms: true, violations: 0, warnings: 0}
      - {name: "boundary", conforms: true, violations: 0, warnings: 0}
      - {name: "dataset", conforms: true, violations: 0, warnings: 0}
    report:
      ok: true
      facts: 86
      calculations_checked: 26
      calculations_footed: 26
      problems: 0
---

# Driftline Coffee Roasters: for the period ended 2026-10-31

## Overview

This is a report as a document to read. Each section below is one information block of the report: a table of its consolidated values, and beneath it the same facts as RDF. It is a **projection of the report's holon** ([`rpt_01M8TVG6FY4Q8X3APRX29WBFE8-g2.holon.jsonld`](rpt_01M8TVG6FY4Q8X3APRX29WBFE8-g2.holon.jsonld)), and the holon holds everything this leaves out: how each section is arranged, the roll-ups the values must obey, the breakdowns by segment or other axis, and, where the producer attached it, the ledger behind each figure.

| Section | Facts | Shown here |
|---|---:|---:|
| [Balance Sheet](#balance-sheet) | 40 | 40 |
| [Income Statement](#income-statement) | 16 | 16 |
| [Cash Flow Statement](#cash-flow-statement) | 16 | 16 |
| [Statement of Changes in Equity](#statement-of-changes-in-equity) | 3 | 3 |
| [Significant Accounting Policies](#significant-accounting-policies) | 3 | 3 |
| [Inventory Components](#inventory-components) | 8 | 8 |

<a id="balance-sheet"></a>

## Balance Sheet

| | 2026-10-31 | 2025-10-31 |
|---|---:|---:|
| **Assets** | [421,027.73][f1] | [204,844.90][f2] |
| &nbsp;&nbsp;**Assets, Current** | [320,147.61][f3] | [98,987.74][f4] |
| &nbsp;&nbsp;&nbsp;&nbsp;Cash and Cash Equivalents, at Carrying Value | [106,225.94][f5] | [50,066.07][f6] |
| &nbsp;&nbsp;&nbsp;&nbsp;Accounts Receivable, after Allowance for Credit Loss, Current | [107,666.67][f7] | [16,666.67][f8] |
| &nbsp;&nbsp;&nbsp;&nbsp;Due from Affiliate, Current | [1,255.00][f9] | [1,255.00][f10] |
| &nbsp;&nbsp;&nbsp;&nbsp;Inventory, Net | [94,000.00][f11] | [20,000.00][f12] |
| &nbsp;&nbsp;&nbsp;&nbsp;Prepaid Expense, Current | [11,000.00][f13] | [11,000.00][f14] |
| &nbsp;&nbsp;**Assets, Noncurrent** | [100,880.12][f15] | [105,857.16][f16] |
| &nbsp;&nbsp;&nbsp;&nbsp;Property, Plant and Equipment, Net | [67,000.12][f17] | [57,857.16][f18] |
| &nbsp;&nbsp;&nbsp;&nbsp;Long-Term Investments | [5,000.00][f19] | [5,000.00][f20] |
| &nbsp;&nbsp;&nbsp;&nbsp;Investments in and Advance to Affiliates, Subsidiaries, Associates, and Joint Ventures | [26,800.00][f21] | [39,000.00][f22] |
| &nbsp;&nbsp;&nbsp;&nbsp;Equity Method Investments | [2,080.00][f23] | [4,000.00][f24] |
| **Liabilities and Equity** | [421,027.73][f25] | [204,844.90][f26] |
| &nbsp;&nbsp;**Liabilities** | [51,244.43][f27] | [37,644.44][f28] |
| &nbsp;&nbsp;&nbsp;&nbsp;**Liabilities, Current** | [51,244.43][f29] | [37,644.44][f30] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Accounts Payable, Current | [0.00][f31] | [0.00][f32] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Contract with Customer, Liability, Current | [51,244.43][f33] | [37,644.44][f34] |
| &nbsp;&nbsp;**Stockholders' Equity Attributable to Parent** | [369,783.30][f35] | [167,200.46][f36] |
| &nbsp;&nbsp;&nbsp;&nbsp;Additional Paid in Capital | [124,000.00][f37] | [124,000.00][f38] |
| &nbsp;&nbsp;&nbsp;&nbsp;Retained Earnings (Accumulated Deficit) | [245,783.30][f39] | [43,200.46][f40] |

[f1]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0T>
[f2]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR19>
[f3]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0Z>
[f4]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR1C>
[f5]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ1>
[f6]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZT>
[f7]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQYZ>
[f8]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZR>
[f9]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ6>
[f10]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZW>
[f11]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZC>
[f12]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZZ>
[f13]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZG>
[f14]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR02>
[f15]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0S>
[f16]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR18>
[f17]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR07>
[f18]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR08>
[f19]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZF>
[f20]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR01>
[f21]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZE>
[f22]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR00>
[f23]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ7>
[f24]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZX>
[f25]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0N>
[f26]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR16>
[f27]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR12>
[f28]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR1D>
[f29]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0P>
[f30]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR17>
[f31]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQYY>
[f32]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZQ>
[f33]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ2>
[f34]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZV>
[f35]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0X>
[f36]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR1A>
[f37]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ0>
[f38]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZS>
[f39]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZH>
[f40]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR03>

- Section role: `https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-presentation/BS-classified`

<details>
<summary>RDF: 40 facts above (280 triples)</summary>

<!-- databook:id: balance-sheet-facts -->
<!-- databook:label: Balance Sheet: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQYY>
    a rs:Fact ;
    rs:element rs-gaap:AccountsPayableCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQYZ>
    a rs:Fact ;
    rs:element rs-gaap:AccountsReceivableNetCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "107666.67"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ0>
    a rs:Fact ;
    rs:element rs-gaap:AdditionalPaidInCapital ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "124000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ1>
    a rs:Fact ;
    rs:element rs-gaap:CashAndCashEquivalentsAtCarryingValue ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "106225.94"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ2>
    a rs:Fact ;
    rs:element rs-gaap:ContractWithCustomerLiabilityCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "51244.43"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ6>
    a rs:Fact ;
    rs:element rs-gaap:DueFromAffiliateCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "1255"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ7>
    a rs:Fact ;
    rs:element rs-gaap:EquityMethodInvestments ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "2080"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZC>
    a rs:Fact ;
    rs:element rs-gaap:InventoryNet ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "94000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZE>
    a rs:Fact ;
    rs:element rs-gaap:InvestmentsInAffiliatesSubsidiariesAssociatesAndJointVentures ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "26800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZF>
    a rs:Fact ;
    rs:element rs-gaap:LongTermInvestments ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "5000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZG>
    a rs:Fact ;
    rs:element rs-gaap:PrepaidExpenseCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "11000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZH>
    a rs:Fact ;
    rs:element rs-gaap:RetainedEarningsAccumulatedDeficit ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "245783.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZQ>
    a rs:Fact ;
    rs:element rs-gaap:AccountsPayableCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZR>
    a rs:Fact ;
    rs:element rs-gaap:AccountsReceivableNetCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "16666.67"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZS>
    a rs:Fact ;
    rs:element rs-gaap:AdditionalPaidInCapital ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "124000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZT>
    a rs:Fact ;
    rs:element rs-gaap:CashAndCashEquivalentsAtCarryingValue ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "50066.07"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZV>
    a rs:Fact ;
    rs:element rs-gaap:ContractWithCustomerLiabilityCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "37644.44"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZW>
    a rs:Fact ;
    rs:element rs-gaap:DueFromAffiliateCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "1255"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZX>
    a rs:Fact ;
    rs:element rs-gaap:EquityMethodInvestments ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "4000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZZ>
    a rs:Fact ;
    rs:element rs-gaap:InventoryNet ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "20000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR00>
    a rs:Fact ;
    rs:element rs-gaap:InvestmentsInAffiliatesSubsidiariesAssociatesAndJointVentures ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "39000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR01>
    a rs:Fact ;
    rs:element rs-gaap:LongTermInvestments ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "5000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR02>
    a rs:Fact ;
    rs:element rs-gaap:PrepaidExpenseCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "11000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR03>
    a rs:Fact ;
    rs:element rs-gaap:RetainedEarningsAccumulatedDeficit ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "43200.46"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR07>
    a rs:Fact ;
    rs:element rs-gaap:PropertyPlantAndEquipmentNet ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "67000.12"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR08>
    a rs:Fact ;
    rs:element rs-gaap:PropertyPlantAndEquipmentNet ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "57857.16"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0N>
    a rs:Fact ;
    rs:element rs-gaap:LiabilitiesAndStockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "421027.73"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0P>
    a rs:Fact ;
    rs:element rs-gaap:LiabilitiesCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "51244.43"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0S>
    a rs:Fact ;
    rs:element rs-gaap:AssetsNoncurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "100880.12"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0T>
    a rs:Fact ;
    rs:element rs-gaap:Assets ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "421027.73"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0X>
    a rs:Fact ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "369783.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0Z>
    a rs:Fact ;
    rs:element rs-gaap:AssetsCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "320147.61"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR12>
    a rs:Fact ;
    rs:element rs-gaap:Liabilities ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "51244.43"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR16>
    a rs:Fact ;
    rs:element rs-gaap:LiabilitiesAndStockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "204844.9"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR17>
    a rs:Fact ;
    rs:element rs-gaap:LiabilitiesCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "37644.44"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR18>
    a rs:Fact ;
    rs:element rs-gaap:AssetsNoncurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "105857.16"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR19>
    a rs:Fact ;
    rs:element rs-gaap:Assets ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "204844.9"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR1A>
    a rs:Fact ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "167200.46"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR1C>
    a rs:Fact ;
    rs:element rs-gaap:AssetsCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "98987.74"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR1D>
    a rs:Fact ;
    rs:element rs-gaap:Liabilities ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "37644.44"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

The element, period and unit each fact points at are described in the holon.

</details>

<a id="income-statement"></a>

## Income Statement

| | 2025-11-01 to 2026-10-31 |
|---|---:|
| **Revenues** | [1,173,239.88][f41] |
| &nbsp;&nbsp;Revenue from Contract with Customer, Excluding Assessed Tax | [1,173,239.88][f42] |
| **Cost of Revenue** | [476,000.00][f43] |
| &nbsp;&nbsp;Cost of Product and Service Sold | [476,000.00][f44] |
| **Gross Profit** | [697,239.88][f45] |
| **Operating Expenses** | [530,857.04][f46] |
| &nbsp;&nbsp;General and Administrative Expense | [356,000.00][f47] |
| &nbsp;&nbsp;Selling and Marketing Expense | [160,000.00][f48] |
| &nbsp;&nbsp;Depreciation, Depletion and Amortization | [14,857.04][f49] |
| **Operating Income (Loss)** | [166,382.84][f50] |
| **Nonoperating Income (Expense)** | [36,200.00][f51] |
| &nbsp;&nbsp;Investment Income, Interest | [300.00][f52] |
| &nbsp;&nbsp;Gain (Loss) on Disposition of Stock in Subsidiary | [35,900.00][f53] |
| **Income (Loss) from Continuing Operations before Income Taxes, Noncontrolling Interest** | [202,582.84][f54] |
| **Income (Loss) from Continuing Operations, Net of Tax, Attributable to Parent** | [202,582.84][f55] |
| **Net Income (Loss) Attributable to Parent** | [202,582.84][f56] |

[f41]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0J>
[f42]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZJ>
[f43]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR13>
[f44]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ3>
[f45]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0M>
[f46]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0V>
[f47]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZA>
[f48]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZK>
[f49]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ4>
[f50]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0R>
[f51]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR10>
[f52]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZD>
[f53]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ8>
[f54]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0W>
[f55]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0K>
[f56]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR04>

- Section role: `https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-presentation/IS-multistep`

<details>
<summary>RDF: 16 facts above (112 triples)</summary>

<!-- databook:id: income-statement-facts -->
<!-- databook:label: Income Statement: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ3>
    a rs:Fact ;
    rs:element rs-gaap:CostOfGoodsAndServicesSold ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "476000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ4>
    a rs:Fact ;
    rs:element rs-gaap:DepreciationDepletionAndAmortization ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "14857.04"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ8>
    a rs:Fact ;
    rs:element rs-gaap:GainOrLossOnSaleOfStockInSubsidiary ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "35900"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZA>
    a rs:Fact ;
    rs:element rs-gaap:GeneralAndAdministrativeExpense ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "356000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZD>
    a rs:Fact ;
    rs:element rs-gaap:InvestmentIncomeInterest ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "300"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZJ>
    a rs:Fact ;
    rs:element rs-gaap:RevenueFromContractWithCustomerExcludingAssessedTax ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "1173239.88"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZK>
    a rs:Fact ;
    rs:element rs-gaap:SellingAndMarketingExpense ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "160000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR04>
    a rs:Fact ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "202582.84"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0J>
    a rs:Fact ;
    rs:element rs-gaap:Revenues ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "1173239.88"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0K>
    a rs:Fact ;
    rs:element rs-gaap:IncomeLossFromContinuingOperations ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "202582.84"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0M>
    a rs:Fact ;
    rs:element rs-gaap:GrossProfit ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "697239.88"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0R>
    a rs:Fact ;
    rs:element rs-gaap:OperatingIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "166382.84"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0V>
    a rs:Fact ;
    rs:element rs-gaap:OperatingExpenses ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "530857.04"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0W>
    a rs:Fact ;
    rs:element rs-gaap:IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "202582.84"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR10>
    a rs:Fact ;
    rs:element rs-gaap:NonoperatingIncomeExpense ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "36200"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR13>
    a rs:Fact ;
    rs:element rs-gaap:CostOfRevenue ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "476000"^^xsd:decimal ;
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
| &nbsp;&nbsp;Cash, Cash Equivalents, Restricted Cash, and Restricted Cash Equivalents, beginning of period | [50,066.07][f57] |
| &nbsp;&nbsp;**Cash, Cash Equivalent, Restricted Cash, and Restricted Cash Equivalent, Period Increase (Decrease), Including Exchange Rate Effect and Discontinued Operation** | [56,159.87][f58] |
| &nbsp;&nbsp;&nbsp;&nbsp;Cash Provided by (Used in) Operating Activity, Including Discontinued Operation | [32,059.87][f59] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Net Income (Loss) Attributable to Parent | [202,582.84][f60] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Proceeds from Equity Method Investment, Distribution | [1,920.00][f61] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Depreciation, Depletion and Amortization | [14,857.04][f62] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;(Gain) Loss on Disposition of Stock in Subsidiary | [(35,900.00)][f63] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;(Increase) Decrease in Accounts Receivable | [(91,000.00)][f64] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;(Increase) Decrease in Inventories | [(74,000.00)][f65] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Increase (Decrease) in Contract with Customer, Liability | [13,599.99][f66] |
| &nbsp;&nbsp;&nbsp;&nbsp;Cash Provided by (Used in) Investing Activity, Including Discontinued Operation | [24,100.00][f67] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Payments to Acquire Property, Plant, and Equipment | [(24,000.00)][f68] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Payments to Acquire Businesses, Net of Cash Acquired | [(31,500.00)][f69] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Payments to Acquire Interest in Subsidiaries and Affiliates | [(4,000.00)][f70] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Proceeds from Divestiture of Interest in Subsidiaries and Affiliates | [83,600.00][f71] |
| &nbsp;&nbsp;**Cash, Cash Equivalents, Restricted Cash, and Restricted Cash Equivalents, end of period** | [106,225.94][f72] |

[f57]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR15>
[f58]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0Q>
[f59]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR14>
[f60]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR06>
[f61]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0C>
[f62]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ5>
[f63]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ9>
[f64]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0E>
[f65]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0D>
[f66]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0F>
[f67]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR11>
[f68]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0G>
[f69]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR09>
[f70]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0B>
[f71]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0A>
[f72]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0H>

- Section role: `https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-presentation/CashFlow-indirect`

<details>
<summary>RDF: 16 facts above (112 triples)</summary>

<!-- databook:id: cash-flow-statement-facts -->
<!-- databook:label: Cash Flow Statement: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ5>
    a rs:Fact ;
    rs:element rs-gaap:DepreciationDepletionAndAmortization ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "14857.04"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZ9>
    a rs:Fact ;
    rs:element rs-gaap:GainOrLossOnSaleOfStockInSubsidiary ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "35900"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR06>
    a rs:Fact ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "202582.84"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR09>
    a rs:Fact ;
    rs:element rs-gaap:PaymentsToAcquireBusinessesNetOfCashAcquired ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "-31500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0A>
    a rs:Fact ;
    rs:element rs-gaap:ProceedsFromDivestitureOfInterestInSubsidiariesAndAffiliates ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "83600"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0B>
    a rs:Fact ;
    rs:element rs-gaap:PaymentsToAcquireInterestInSubsidiariesAndAffiliates ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "-4000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0C>
    a rs:Fact ;
    rs:element rs-gaap:EquityMethodInvestmentDividendsOrDistributions ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "1920"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0D>
    a rs:Fact ;
    rs:element rs-gaap:IncreaseDecreaseInInventories ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "74000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0E>
    a rs:Fact ;
    rs:element rs-gaap:IncreaseDecreaseInAccountsReceivable ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "91000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0F>
    a rs:Fact ;
    rs:element rs-gaap:IncreaseDecreaseInContractWithCustomerLiability ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "13599.99"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0G>
    a rs:Fact ;
    rs:element rs-gaap:PaymentsToAcquirePropertyPlantAndEquipment ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "-24000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0H>
    a rs:Fact ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "106225.94"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0Q>
    a rs:Fact ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "56159.87"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR11>
    a rs:Fact ;
    rs:element rs-gaap:NetCashProvidedByUsedInInvestingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "24100"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR14>
    a rs:Fact ;
    rs:element rs-gaap:NetCashProvidedByUsedInOperatingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "32059.87"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR15>
    a rs:Fact ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "50066.07"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

The element, period and unit each fact points at are described in the holon.

</details>

<a id="statement-of-changes-in-equity"></a>

## Statement of Changes in Equity

| | 2025-11-01 to 2026-10-31 |
|---|---:|
| Stockholders' Equity Attributable to Parent, beginning balance | [167,200.46][f73] |
| Net Income (Loss) Attributable to Parent | [202,582.84][f74] |
| **Stockholders' Equity Attributable to Parent, ending balance** | [369,783.30][f75] |

[f73]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR1B>
[f74]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR05>
[f75]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0Y>

- Section role: `https://robosystems.ai/seattle/cm-roles/roles/rs-gaap-presentation/Equity-rollforward`

<details>
<summary>RDF: 3 facts above (21 triples)</summary>

<!-- databook:id: statement-of-changes-in-equity-facts -->
<!-- databook:label: Statement of Changes in Equity: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR05>
    a rs:Fact ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "202582.84"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR0Y>
    a rs:Fact ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "369783.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAR1B>
    a rs:Fact ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "167200.46"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

The element, period and unit each fact points at are described in the holon.

</details>

<a id="significant-accounting-policies"></a>

## Significant Accounting Policies

| | 2025-11-01 to 2026-10-31 |
|---|---:|
| Inventory and Cost of Goods Sold Policy | [*text, 1,091 characters*][f76] |
| Revenue Recognition Policy | [*text, 1,108 characters*][f77] |
| Depreciation and Prepaid Policy | [*text, 864 characters*][f78] |

[f76]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6WEP635K08DW3BG8YV4>
[f77]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6WEP635K08DW3BG8YV5>
[f78]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6WEP635K08DW3BG8YV6>

**Inventory and Cost of Goods Sold Policy**

> Inventory &amp; Cost of Goods Sold Policy — Driftline Coffee Roasters Method Inventory is carried at cost (FIFO). Green coffee is purchased in bulk from the importer ahead of demand, roasted, and sold through DTC and wholesale channels. Lifecycle Purchase — green coffee received from the importer: DR Inventory — Green Coffee (1400) / CR Cash or Accounts Payable (2000). Cash leaves the business when the coffee is bought, not when it is sold. Sale / consumption — when finished coffee is sold, recognize cost of goods sold: DR Cost of Goods Sold (5000) / CR Inventory — Green Coffee (1400). Watch-out: the cash trap Buying green coffee ahead of a wholesale launch or the holiday season builds the Inventory asset and drains cash before the corresponding revenue and COGS are recognized. A month can show strong gross profit while operating cash falls — the difference is sitting in inventory. *[continues in the holon]*

**Revenue Recognition Policy**

> Revenue Recognition Policy — Driftline Coffee Roasters Standard Revenue is recognized under ASC 606 as control of the coffee transfers to the customer. Channels Channel Account Recognition Timing Cash Timing DTC Subscriptions Subscription Revenue — DTC (4000) Ratably as each month's coffee ships Prepaid — billed a quarter ahead into Deferred Subscription Revenue (2300) DTC Single Orders Single-Order Revenue — DTC (4200) On shipment Immediate (card at checkout) Wholesale Wholesale Revenue (4100) On delivery to the grocer/café Net 30 — builds Accounts Receivable (1100) Deferred Subscription Revenue Subscriber prepayments are a liability until the coffee ships. Each month: DR Deferred Subscription Revenue (2300) / CR Subscription Revenue — DTC (4000) for the month earned. The deferred balance is cash already collected for future shipments — a source of working capital. Wholesale Accounts *[continues in the holon]*

**Depreciation and Prepaid Policy**

> Depreciation &amp; Prepaid Policy — Driftline Coffee Roasters Depreciation Straight-line, no salvage value unless specified. Entry: DR Depreciation Expense (7000) / CR Accumulated Depreciation (1550). Asset Cost Useful Life Monthly Roasting &amp; Packaging Equipment $90,000.00 84 months $1,071.43 Automated Packaging Line $24,000.00 60 months $400.00 Prepaid Expense Amortization Purchases with a term greater than one month are capitalized and amortized straight-line. Entry: DR expense / CR prepaid account. Item Cost Term Monthly Debit Credit Business Insurance $12,000.00 12 months $1,000.00 Insurance (6500) Prepaid Insurance (1200) Annual Platform Prepay $6,000.00 12 months $500.00 Software &amp; Subscriptions (6400) Prepaid Software (1210) During each close, review prepaid and fixed-asset accounts for new purchases that lack a schedule, and create one.

- Section role: `https://driftlinecoffee.example.com/roles/disclosures/AccountingPolicies`

<a id="inventory-components"></a>

## Inventory Components

| | 2026-10-31 | 2025-10-31 |
|---|---:|---:|
| **Inventory, Net** | [94,000.00][f79] | [20,000.00][f80] |
| &nbsp;&nbsp;Raw Materials — Green Coffee | [86,000.00][f81] | [12,000.00][f82] |
| &nbsp;&nbsp;Work in Process — Roasting | [3,000.00][f83] | [3,000.00][f84] |
| &nbsp;&nbsp;Finished Goods — Bagged Coffee | [5,000.00][f85] | [5,000.00][f86] |

[f79]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZB>
[f80]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZY>
[f81]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQYW>
[f82]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZN>
[f83]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQYX>
[f84]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZP>
[f85]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQYV>
[f86]: <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZM>

- Section role: `https://driftlinecoffee.example.com/roles/disclosures/InventoryComponents`

<details>
<summary>RDF: 8 facts above (56 triples)</summary>

<!-- databook:id: inventory-components-facts -->
<!-- databook:label: Inventory Components: the facts in the table above -->
<!-- databook:graph: https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8#scene -->
<!-- mode=reference -->
```turtle
@prefix driftline: <https://robosystems.ai/taxonomy/driftline/> .
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQYV>
    a rs:Fact ;
    rs:element driftline:InventoryFinishedGoods ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "5000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQYW>
    a rs:Fact ;
    rs:element driftline:InventoryRawMaterials ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "86000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQYX>
    a rs:Fact ;
    rs:element driftline:InventoryWorkInProcess ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "3000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZB>
    a rs:Fact ;
    rs:element rs-gaap:InventoryNet ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "94000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZM>
    a rs:Fact ;
    rs:element driftline:InventoryFinishedGoods ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "5000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZN>
    a rs:Fact ;
    rs:element driftline:InventoryRawMaterials ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "12000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZP>
    a rs:Fact ;
    rs:element driftline:InventoryWorkInProcess ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "3000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/fact/fact_01M8TVG6W6A5JJ5523099EAQZY>
    a rs:Fact ;
    rs:element rs-gaap:InventoryNet ;
    rs:period <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8/unit/u_USD> ;
    rs:numericValue "20000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

The element, period and unit each fact points at are described in the holon.

</details>

## Validation

The holon this was written from **conforms to the holon format**. Each named graph is checked against its own SHACL shapes, and the graphs together for references that cross them.

| Graph | Verdict | Triples | Violations | Warnings |
|---|---|---:|---:|---:|
| `#scene` | conforms | 1,917 | 0 | 0 |
| `#projection` | conforms | 3,832 | 0 | 0 |
| `#boundary` | conforms | 860 | 0 | 0 |
| `#lineage` | absent | | | |
| the graphs together | conforms | 5,900 | 0 | 0 |

Read back, the report **holds together**: 86 facts, 26 of 26 calculations foot. This is a check that the report agrees with itself, not that it is complete or true.

## The holon

Everything in this document comes from one file, and the file has more.

- **Report**: `https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8`
- **Holon**: [`rpt_01M8TVG6FY4Q8X3APRX29WBFE8-g2.holon.jsonld`](rpt_01M8TVG6FY4Q8X3APRX29WBFE8-g2.holon.jsonld)
- **SHA-256**: `07025a27e8fac9b14079268337984ebdc7a7918b16daf8ebebc38f31b67d364e`

| Named graph | Holds | Triples | In this document |
|---|---|---:|---|
| `https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8#scene` | what the report states: the facts and what each points at | 1,917 | projected: the tables and Turtle blocks above |
| `https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8#projection` | how it is arranged: structures, presentation and definition arcs | 3,832 | in the holon only |
| `https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8#boundary` | the roll-ups the facts must obey: calculation arcs | 860 | in the holon only |
| `https://robosystems.ai/report/rpt_01M8TVG6FY4Q8X3APRX29WBFE8#lineage` | the ledger behind the facts: contributions, lines, entries, events |  | not in this holon |

To read the whole report: `xbrlkit view <holon>` opens it rendered, `xbrlkit serve` puts it behind tools a model can call, and `xbrlkit validate <holon>` repeats the check above.
