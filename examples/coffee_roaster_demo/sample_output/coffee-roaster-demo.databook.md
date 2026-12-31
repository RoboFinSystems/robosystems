---
id: "https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/databook"
title: "Driftline Coffee Roasters: for the period ended 2026-10-31"
type: "databook"
version: "1.0.0"
created: "2026-12-31"
description: "Driftline Coffee Roasters: for the period ended 2026-10-31, as a document to read: each section of the report as a table of its consolidated values, with the same facts beside it as RDF. A projection of the report's holon, which holds everything."
domain: "https://robosystems.ai/vocab/"
subject:
  - "financial report"
  - "XBRL"
  - "holon"
graph:
  namespace: "https://robosystems.ai/vocab/"
  triple_count: 694
  subjects: 89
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
    - iri: "https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0"
      role: "primary"
      description: "The report's holon (sha256:a7f8cd0879c8b45bdc00cdae3b754cb158d749a2c55063189200e3cf237dbc5f). This DataBook is a projection of it; every value here is a fact in its #scene graph."
    - {iri: "https://robosystems.ai/vocab/shapes/", role: "constraint", description: "The holon format's SHACL shapes, one set per named graph."}
  timestamp: "2026-12-31T03:44:30Z"
  note: "Written from the holon alone: nothing here was read from anywhere else, so the DataBook can be made again from the file it describes."
xbrl_holon:
  report:
    iri: "https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0"
    id: "rpt_01MB535XSNR8Z3E5PDMC825TH0"
    entity: "Driftline Coffee Roasters"
    filed: "2026-12-31"
    reporting_style: "025f5d48-12ce-5d65-b9eb-4f137a10ef06"
  holon:
    iri: "https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0"
    sha256: "a7f8cd0879c8b45bdc00cdae3b754cb158d749a2c55063189200e3cf237dbc5f"
    href: "rpt_01MB535XSNR8Z3E5PDMC825TH0-g2.holon.jsonld"
  graphs:
    - {name: "scene", iri: "https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0#scene", disposition: "projected", triples: 1886}
    - {name: "projection", iri: "https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0#projection", disposition: "referenced", triples: 3895}
    - {name: "boundary", iri: "https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0#boundary", disposition: "referenced", triples: 1290}
    - {name: "lineage", iri: "https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0#lineage", disposition: "absent"}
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
      calculations_checked: 27
      calculations_footed: 27
      problems: 0
---

# Driftline Coffee Roasters: for the period ended 2026-10-31

## Contents

| Section | Facts | Shown here |
|---|---:|---:|
| [Balance Sheet](#balance-sheet) | 40 | 40 |
| [Income Statement](#income-statement) | 16 | 16 |
| [Cash Flow Statement](#cash-flow-statement) | 16 | 16 |
| [Statement of Changes in Equity](#statement-of-changes-in-equity) | 3 | 3 |
| [Significant Accounting Policies](#significant-accounting-policies) | 3 | 3 |
| [Inventory Components](#inventory-components) | 8 | 8 |

## Balance Sheet

| | 2026-10-31 | 2025-10-31 |
|---|---:|---:|
| &nbsp;&nbsp;&nbsp;&nbsp;Cash and Cash Equivalents, at Carrying Value | [106,225.94][f1] | [50,066.07][f2] |
| &nbsp;&nbsp;&nbsp;&nbsp;Accounts Receivable, after Allowance for Credit Loss, Current | [107,666.67][f3] | [16,666.67][f4] |
| &nbsp;&nbsp;&nbsp;&nbsp;Due from Affiliate, Current | [1,255.00][f5] | [1,255.00][f6] |
| &nbsp;&nbsp;&nbsp;&nbsp;Inventory, Net | [94,000.00][f7] | [20,000.00][f8] |
| &nbsp;&nbsp;&nbsp;&nbsp;Prepaid Expense, Current | [11,000.00][f9] | [11,000.00][f10] |
| &nbsp;&nbsp;**Assets, Current** | [320,147.61][f11] | [98,987.74][f12] |
| &nbsp;&nbsp;&nbsp;&nbsp;Property, Plant and Equipment, Net | [67,000.12][f13] | [57,857.16][f14] |
| &nbsp;&nbsp;&nbsp;&nbsp;Long-Term Investments | [5,000.00][f15] | [5,000.00][f16] |
| &nbsp;&nbsp;&nbsp;&nbsp;Investments in and Advance to Affiliates, Subsidiaries, Associates, and Joint Ventures | [26,800.00][f17] | [39,000.00][f18] |
| &nbsp;&nbsp;&nbsp;&nbsp;Equity Method Investments | [2,080.00][f19] | [4,000.00][f20] |
| &nbsp;&nbsp;**Assets, Noncurrent** | [100,880.12][f21] | [105,857.16][f22] |
| **Assets** | [421,027.73][f23] | [204,844.90][f24] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Accounts Payable, Current | [0.00][f25] | [0.00][f26] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Contract with Customer, Liability, Current | [51,244.43][f27] | [37,644.44][f28] |
| &nbsp;&nbsp;&nbsp;&nbsp;**Liabilities, Current** | [51,244.43][f29] | [37,644.44][f30] |
| &nbsp;&nbsp;**Liabilities** | [51,244.43][f31] | [37,644.44][f32] |
| &nbsp;&nbsp;&nbsp;&nbsp;Additional Paid in Capital | [124,000.00][f33] | [124,000.00][f34] |
| &nbsp;&nbsp;&nbsp;&nbsp;Retained Earnings (Accumulated Deficit) | [245,783.30][f35] | [43,200.46][f36] |
| &nbsp;&nbsp;**Stockholders' Equity Attributable to Parent** | [369,783.30][f37] | [167,200.46][f38] |
| **Liabilities and Equity** | [421,027.73][f39] | [204,844.90][f40] |

[f1]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDW>
[f2]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEN>
[f3]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDT>
[f4]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEK>
[f5]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME1>
[f6]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEQ>
[f7]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME7>
[f8]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMET>
[f9]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEB>
[f10]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEX>
[f11]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFD>
[f12]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMG1>
[f13]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF2>
[f14]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF3>
[f15]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEA>
[f16]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEW>
[f17]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME9>
[f18]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEV>
[f19]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME2>
[f20]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMER>
[f21]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFR>
[f22]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMG4>
[f23]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFS>
[f24]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMG5>
[f25]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDS>
[f26]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEJ>
[f27]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDX>
[f28]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEP>
[f29]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFZ>
[f30]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMG8>
[f31]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFQ>
[f32]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMG3>
[f33]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDV>
[f34]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEM>
[f35]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEC>
[f36]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEY>
[f37]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFX>
[f38]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMG6>
[f39]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFG>
[f40]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMG2>

<details>
<summary>RDF (325 triples)</summary>

<!-- databook:id: balance-sheet-block -->
<!-- databook:label: Balance Sheet -->
<!-- xbrl:source-graph: https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/ib/b6dfb8d2-8ee9-5597-9a3b-8aeee625ff0d>
    a rs:InformationBlock ;
    skos:prefLabel "0001 - Statement - Balance Sheet" ;
    rs:blockType "balance_sheet" ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:structure <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/structure/b6dfb8d2-8ee9-5597-9a3b-8aeee625ff0d> .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDS>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:AccountsPayableCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDT>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:AccountsReceivableNetCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "107666.67"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDV>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:AdditionalPaidInCapital ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "124000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDW>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:CashAndCashEquivalentsAtCarryingValue ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "106225.94"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDX>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:ContractWithCustomerLiabilityCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "51244.43"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME1>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:DueFromAffiliateCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "1255"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME2>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:EquityMethodInvestments ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "2080"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME7>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:InventoryNet ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "94000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME9>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:InvestmentsInAffiliatesSubsidiariesAssociatesAndJointVentures ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "26800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEA>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:LongTermInvestments ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "5000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEB>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:PrepaidExpenseCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "11000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEC>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:RetainedEarningsAccumulatedDeficit ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "245783.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEJ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:AccountsPayableCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEK>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:AccountsReceivableNetCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "16666.67"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEM>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:AdditionalPaidInCapital ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "124000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEN>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:CashAndCashEquivalentsAtCarryingValue ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "50066.07"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEP>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:ContractWithCustomerLiabilityCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "37644.44"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEQ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:DueFromAffiliateCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "1255"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMER>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:EquityMethodInvestments ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "4000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMET>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:InventoryNet ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "20000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEV>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:InvestmentsInAffiliatesSubsidiariesAssociatesAndJointVentures ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "39000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEW>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:LongTermInvestments ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "5000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEX>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:PrepaidExpenseCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "11000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEY>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:RetainedEarningsAccumulatedDeficit ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "43200.46"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF2>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:PropertyPlantAndEquipmentNet ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "67000.12"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF3>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:PropertyPlantAndEquipmentNet ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "57857.16"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFD>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:AssetsCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "320147.61"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFG>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:LiabilitiesAndStockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "421027.73"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFQ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:Liabilities ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "51244.43"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFR>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:AssetsNoncurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "100880.12"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFS>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:Assets ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "421027.73"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFX>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "369783.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFZ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:LiabilitiesCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "51244.43"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMG1>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:AssetsCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "98987.74"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMG2>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:LiabilitiesAndStockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "204844.9"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMG3>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:Liabilities ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "37644.44"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMG4>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:AssetsNoncurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "105857.16"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMG5>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:Assets ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "204844.9"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMG6>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "167200.46"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMG8>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YDZ45F8J8ASAWEEKHJK> ;
    rs:element rs-gaap:LiabilitiesCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "37644.44"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

</details>

## Income Statement

| | 2025-11-01 to 2026-10-31 |
|---|---:|
| &nbsp;&nbsp;Revenue from Contract with Customer, Excluding Assessed Tax | [1,173,239.88][f41] |
| **Revenues** | [1,173,239.88][f42] |
| &nbsp;&nbsp;Cost of Product and Service Sold | [476,000.00][f43] |
| **Cost of Revenue** | [476,000.00][f44] |
| **Gross Profit** | [697,239.88][f45] |
| &nbsp;&nbsp;General and Administrative Expense | [356,000.00][f46] |
| &nbsp;&nbsp;Selling and Marketing Expense | [160,000.00][f47] |
| &nbsp;&nbsp;Depreciation, Depletion and Amortization | [14,857.04][f48] |
| **Operating Expenses** | [530,857.04][f49] |
| **Operating Income (Loss)** | [166,382.84][f50] |
| &nbsp;&nbsp;Investment Income, Interest | [300.00][f51] |
| &nbsp;&nbsp;Gain (Loss) on Disposition of Stock in Subsidiary | [35,900.00][f52] |
| **Nonoperating Income (Expense)** | [36,200.00][f53] |
| **Income (Loss) from Continuing Operations before Income Taxes, Noncontrolling Interest** | [202,582.84][f54] |
| **Income (Loss) from Continuing Operations, Net of Tax, Attributable to Parent** | [202,582.84][f55] |
| **Net Income (Loss) Attributable to Parent** | [202,582.84][f56] |

[f41]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMED>
[f42]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFV>
[f43]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDY>
[f44]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFE>
[f45]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFT>
[f46]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME5>
[f47]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEE>
[f48]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDZ>
[f49]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFN>
[f50]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFF>
[f51]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME8>
[f52]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME3>
[f53]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFH>
[f54]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFM>
[f55]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFW>
[f56]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEZ>

<details>
<summary>RDF (133 triples)</summary>

<!-- databook:id: income-statement-block -->
<!-- databook:label: Income Statement -->
<!-- xbrl:source-graph: https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/ib/47cd6544-03d1-5bc1-8c28-31c0cfa450f9>
    a rs:InformationBlock ;
    skos:prefLabel "0002 - Statement - Income Statement" ;
    rs:blockType "income_statement" ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5RET> ;
    rs:structure <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/structure/47cd6544-03d1-5bc1-8c28-31c0cfa450f9> .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDY>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5RET> ;
    rs:element rs-gaap:CostOfGoodsAndServicesSold ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "476000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDZ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5RET> ;
    rs:element rs-gaap:DepreciationDepletionAndAmortization ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "14857.04"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME3>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5RET> ;
    rs:element rs-gaap:GainOrLossOnSaleOfStockInSubsidiary ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "35900"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME5>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5RET> ;
    rs:element rs-gaap:GeneralAndAdministrativeExpense ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "356000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME8>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5RET> ;
    rs:element rs-gaap:InvestmentIncomeInterest ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "300"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMED>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5RET> ;
    rs:element rs-gaap:RevenueFromContractWithCustomerExcludingAssessedTax ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "1173239.88"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEE>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5RET> ;
    rs:element rs-gaap:SellingAndMarketingExpense ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "160000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEZ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5RET> ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "202582.84"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFE>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5RET> ;
    rs:element rs-gaap:CostOfRevenue ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "476000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFF>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5RET> ;
    rs:element rs-gaap:OperatingIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "166382.84"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFH>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5RET> ;
    rs:element rs-gaap:NonoperatingIncomeExpense ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "36200"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFM>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5RET> ;
    rs:element rs-gaap:IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "202582.84"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFN>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5RET> ;
    rs:element rs-gaap:OperatingExpenses ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "530857.04"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFT>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5RET> ;
    rs:element rs-gaap:GrossProfit ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "697239.88"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFV>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5RET> ;
    rs:element rs-gaap:Revenues ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "1173239.88"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFW>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5RET> ;
    rs:element rs-gaap:IncomeLossFromContinuingOperations ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "202582.84"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

</details>

## Cash Flow Statement

| | 2025-11-01 to 2026-10-31 |
|---|---:|
| Cash, Cash Equivalents, Restricted Cash, and Restricted Cash Equivalents, beginning of period | [50,066.07][f57] |
| &nbsp;&nbsp;&nbsp;&nbsp;Net Income (Loss) Attributable to Parent | [202,582.84][f58] |
| &nbsp;&nbsp;&nbsp;&nbsp;Proceeds from Equity Method Investment, Distribution | [1,920.00][f59] |
| &nbsp;&nbsp;&nbsp;&nbsp;Depreciation, Depletion and Amortization | [14,857.04][f60] |
| &nbsp;&nbsp;&nbsp;&nbsp;(Gain) Loss on Disposition of Stock in Subsidiary | [(35,900.00)][f61] |
| &nbsp;&nbsp;&nbsp;&nbsp;(Increase) Decrease in Accounts Receivable | [(91,000.00)][f62] |
| &nbsp;&nbsp;&nbsp;&nbsp;(Increase) Decrease in Inventories | [(74,000.00)][f63] |
| &nbsp;&nbsp;&nbsp;&nbsp;Increase (Decrease) in Contract with Customer, Liability | [13,599.99][f64] |
| &nbsp;&nbsp;**Cash Provided by (Used in) Operating Activity, Including Discontinued Operation** | [32,059.87][f65] |
| &nbsp;&nbsp;&nbsp;&nbsp;Payments to Acquire Property, Plant, and Equipment | [(24,000.00)][f66] |
| &nbsp;&nbsp;&nbsp;&nbsp;Payments to Acquire Businesses, Net of Cash Acquired | [(31,500.00)][f67] |
| &nbsp;&nbsp;&nbsp;&nbsp;Payments to Acquire Interest in Subsidiaries and Affiliates | [(4,000.00)][f68] |
| &nbsp;&nbsp;&nbsp;&nbsp;Proceeds from Divestiture of Interest in Subsidiaries and Affiliates | [83,600.00][f69] |
| &nbsp;&nbsp;**Cash Provided by (Used in) Investing Activity, Including Discontinued Operation** | [24,100.00][f70] |
| **Cash, Cash Equivalent, Restricted Cash, and Restricted Cash Equivalent, Period Increase (Decrease), Including Exchange Rate Effect and Discontinued Operation** | [56,159.87][f71] |
| **Cash, Cash Equivalents, Restricted Cash, and Restricted Cash Equivalents, end of period** | [106,225.94][f72] |

[f57]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMG0>
[f58]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF1>
[f59]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF7>
[f60]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME0>
[f61]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME4>
[f62]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF8>
[f63]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFA>
[f64]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF9>
[f65]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFJ>
[f66]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFB>
[f67]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF4>
[f68]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF6>
[f69]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF5>
[f70]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFK>
[f71]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFP>
[f72]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFC>

<details>
<summary>RDF (133 triples)</summary>

<!-- databook:id: cash-flow-statement-block -->
<!-- databook:label: Cash Flow Statement -->
<!-- xbrl:source-graph: https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/ib/5473639a-2dac-56a6-b9e5-38480ea38bc1>
    a rs:InformationBlock ;
    skos:prefLabel "0003 - Statement - Cash Flow Statement" ;
    rs:blockType "cash_flow_statement" ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REV> ;
    rs:structure <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/structure/5473639a-2dac-56a6-b9e5-38480ea38bc1> .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME0>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REV> ;
    rs:element rs-gaap:DepreciationDepletionAndAmortization ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "14857.04"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME4>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REV> ;
    rs:element rs-gaap:GainOrLossOnSaleOfStockInSubsidiary ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "35900"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF1>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REV> ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "202582.84"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF4>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REV> ;
    rs:element rs-gaap:PaymentsToAcquireBusinessesNetOfCashAcquired ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "31500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF5>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REV> ;
    rs:element rs-gaap:ProceedsFromDivestitureOfInterestInSubsidiariesAndAffiliates ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "83600"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF6>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REV> ;
    rs:element rs-gaap:PaymentsToAcquireInterestInSubsidiariesAndAffiliates ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "4000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF7>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REV> ;
    rs:element rs-gaap:EquityMethodInvestmentDividendsOrDistributions ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "1920"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF8>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REV> ;
    rs:element rs-gaap:IncreaseDecreaseInAccountsReceivable ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "91000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF9>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REV> ;
    rs:element rs-gaap:IncreaseDecreaseInContractWithCustomerLiability ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "13599.99"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFA>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REV> ;
    rs:element rs-gaap:IncreaseDecreaseInInventories ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "74000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFB>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REV> ;
    rs:element rs-gaap:PaymentsToAcquirePropertyPlantAndEquipment ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "24000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFC>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REV> ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "106225.94"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFJ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REV> ;
    rs:element rs-gaap:NetCashProvidedByUsedInOperatingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "32059.87"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFK>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REV> ;
    rs:element rs-gaap:NetCashProvidedByUsedInInvestingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "24100"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFP>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REV> ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "56159.87"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMG0>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REV> ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "50066.07"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

</details>

## Statement of Changes in Equity

| | 2025-11-01 to 2026-10-31 |
|---|---:|
| Stockholders' Equity Attributable to Parent, beginning balance | [167,200.46][f73] |
| Net Income (Loss) Attributable to Parent | [202,582.84][f74] |
| **Stockholders' Equity Attributable to Parent, ending balance** | [369,783.30][f75] |

[f73]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMG7>
[f74]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF0>
[f75]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFY>

<details>
<summary>RDF (29 triples)</summary>

<!-- databook:id: statement-of-changes-in-equity-block -->
<!-- databook:label: Statement of Changes in Equity -->
<!-- xbrl:source-graph: https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/ib/0b179e5c-5f02-506d-b8d5-860cb10c7694>
    a rs:InformationBlock ;
    skos:prefLabel "0004 - Statement - Statement of Changes in Equity" ;
    rs:blockType "equity_statement" ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REW> ;
    rs:structure <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/structure/0b179e5c-5f02-506d-b8d5-860cb10c7694> .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMF0>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REW> ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "202582.84"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMFY>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REW> ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "369783.3"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMG7>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REW> ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "167200.46"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

</details>

## Significant Accounting Policies

**[Inventory and Cost of Goods Sold Policy][f76]**

[f76]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YF43X5S19VF0N70KV8H>

### Inventory & Cost of Goods Sold Policy — Driftline Coffee Roasters

#### Method

Inventory is carried at cost (FIFO). Green coffee is purchased in bulk from the importer ahead of demand, roasted, and sold through DTC and wholesale channels.

#### Lifecycle

1. **Purchase** — green coffee received from the importer: DR Inventory — Green Coffee (1400) / CR Cash or Accounts Payable (2000). Cash leaves the business when the coffee is bought, not when it is sold.
2. **Sale / consumption** — when finished coffee is sold, recognize cost of goods sold: DR Cost of Goods Sold (5000) / CR Inventory — Green Coffee (1400).

#### Watch-out: the cash trap

Buying green coffee ahead of a wholesale launch or the holiday season builds the Inventory asset and drains cash *before* the corresponding revenue and COGS are recognized. A month can show strong gross profit while operating cash falls — the difference is sitting in inventory. During close, compare the change in inventory to the change in cash.

#### Gross Margin

Target blended gross margin ≈ 55%. Investigate months where COGS as a share of revenue moves materially off trend.

**[Revenue Recognition Policy][f77]**

[f77]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YF43X5S19VF0N70KV8J>

### Revenue Recognition Policy — Driftline Coffee Roasters

#### Standard

Revenue is recognized under ASC 606 as control of the coffee transfers to the customer.

#### Channels

| Channel | Account | Recognition Timing | Cash Timing |
| --- | --- | --- | --- |
| DTC Subscriptions | Subscription Revenue — DTC (4000) | Ratably as each month's coffee ships | Prepaid — billed a quarter ahead into Deferred Subscription Revenue (2300) |
| DTC Single Orders | Single-Order Revenue — DTC (4200) | On shipment | Immediate (card at checkout) |
| Wholesale | Wholesale Revenue (4100) | On delivery to the grocer/café | Net 30 — builds Accounts Receivable (1100) |

#### Deferred Subscription Revenue

Subscriber prepayments are a liability until the coffee ships. Each month:

- DR Deferred Subscription Revenue (2300) / CR Subscription Revenue — DTC (4000) for the month earned.
- The deferred balance is cash already collected for future shipments — a source of working capital.

#### Wholesale Accounts Receivable

Wholesale sells on net-30 terms. Receivables that age past 60 days, or that concentrate in a single large account, are a working-capital and credit risk — review the AR aging by customer every close.

**[Depreciation and Prepaid Policy][f78]**

[f78]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YF43X5S19VF0N70KV8K>

### Depreciation & Prepaid Policy — Driftline Coffee Roasters

#### Depreciation

Straight-line, no salvage value unless specified. Entry: DR Depreciation Expense (7000) / CR Accumulated Depreciation (1550).

| Asset | Cost | Useful Life | Monthly |
| --- | --- | --- | --- |
| Roasting & Packaging Equipment | $60,000.00 carrying amount when these books opened | 56 months remaining | $1,071.43 |
| Automated Packaging Line | $24,000.00 | 60 months | $400.00 |

The roasting line was bought for $90,000.00 on an 84-month life and had 28 months ($30,000.00) of depreciation behind it when these books opened. It was brought onto them at its $60,000.00 carrying amount and depreciates over the 56 months it has left. A purchased asset is depreciated from the month after it is placed in service.

#### Prepaid Expense Amortization

Purchases with a term greater than one month are capitalized and amortized straight-line. Entry: DR expense / CR prepaid account.

| Item | Cost | Term | Monthly | Debit | Credit |
| --- | --- | --- | --- | --- | --- |
| Business Insurance | $12,000.00 | 12 months | $1,000.00 | Insurance (6500) | Prepaid Insurance (1200) |
| Annual Platform Prepay | $6,000.00 | 12 months | $500.00 | Software & Subscriptions (6400) | Prepaid Software (1210) |

During each close, review prepaid and fixed-asset accounts for new purchases that lack a schedule, and create one.

<details>
<summary>RDF (5 triples)</summary>

<!-- databook:id: significant-accounting-policies-block -->
<!-- databook:label: Significant Accounting Policies -->
<!-- xbrl:source-graph: https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/ib/struct_01MB535A64KVF8G8PJ2HW9J5DZ>
    a rs:InformationBlock ;
    skos:prefLabel "0100 - Disclosure - Significant Accounting Policies" ;
    rs:blockType "regulatory_disclosure" ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YF1KT9A43BS4W5Q0FYT> ;
    rs:structure <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/structure/struct_01MB535A64KVF8G8PJ2HW9J5DZ> .
```

</details>

## Inventory Components

| | 2026-10-31 | 2025-10-31 |
|---|---:|---:|
| &nbsp;&nbsp;Raw Materials — Green Coffee | [86,000.00][f79] | [12,000.00][f80] |
| &nbsp;&nbsp;Work in Process — Roasting | [3,000.00][f81] | [3,000.00][f82] |
| &nbsp;&nbsp;Finished Goods — Bagged Coffee | [5,000.00][f83] | [5,000.00][f84] |
| **Inventory, Net** | [94,000.00][f85] | [20,000.00][f86] |

[f79]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDQ>
[f80]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEG>
[f81]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDR>
[f82]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEH>
[f83]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDP>
[f84]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEF>
[f85]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME6>
[f86]: <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMES>

<details>
<summary>RDF (69 triples)</summary>

<!-- databook:id: inventory-components-block -->
<!-- databook:label: Inventory Components -->
<!-- xbrl:source-graph: https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0#scene -->
<!-- mode=reference -->
```turtle
@prefix driftline: <https://robosystems.ai/taxonomy/driftline/> .
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/ib/struct_01MB53343YX9NPQXM7ZP0944MX>
    a rs:InformationBlock ;
    skos:prefLabel "0101 - Disclosure - Inventory Components" ;
    rs:blockType "regulatory_disclosure" ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REX> ;
    rs:structure <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/structure/struct_01MB53343YX9NPQXM7ZP0944MX> .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDP>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REX> ;
    rs:element driftline:InventoryFinishedGoods ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "5000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDQ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REX> ;
    rs:element driftline:InventoryRawMaterials ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "86000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMDR>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REX> ;
    rs:element driftline:InventoryWorkInProcess ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "3000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSME6>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REX> ;
    rs:element rs-gaap:InventoryNet ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "94000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEF>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REX> ;
    rs:element driftline:InventoryFinishedGoods ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "5000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEG>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REX> ;
    rs:element driftline:InventoryRawMaterials ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "12000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMEH>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REX> ;
    rs:element driftline:InventoryWorkInProcess ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "3000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/fact/fact_01MB535YEPKTYCM0SB6VWWSMES>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB535YE04TVJ5FC0C34C5REX> ;
    rs:element rs-gaap:InventoryNet ;
    rs:period <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0/unit/u_USD> ;
    rs:numericValue "20000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

</details>

## Validation

| Graph | Verdict | Triples | Violations | Warnings |
|---|---|---:|---:|---:|
| `#scene` | conforms | 1,886 | 0 | 0 |
| `#projection` | conforms | 3,895 | 0 | 0 |
| `#boundary` | conforms | 1,290 | 0 | 0 |
| `#lineage` | absent | | | |
| the graphs together | conforms | 6,361 | 0 | 0 |

86 facts; 27 of 27 calculations foot.

## The holon

- **Report**: `https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0`
- **Holon**: [`rpt_01MB535XSNR8Z3E5PDMC825TH0-g2.holon.jsonld`](rpt_01MB535XSNR8Z3E5PDMC825TH0-g2.holon.jsonld)
- **SHA-256**: `a7f8cd0879c8b45bdc00cdae3b754cb158d749a2c55063189200e3cf237dbc5f`

| Named graph | Triples | In this document |
|---|---:|---|
| `https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0#scene` | 1,886 | projected |
| `https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0#projection` | 3,895 | referenced |
| `https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0#boundary` | 1,290 | referenced |
| `https://robosystems.ai/report/rpt_01MB535XSNR8Z3E5PDMC825TH0#lineage` |  | absent |
