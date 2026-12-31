---
id: "https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/databook"
title: "Cascade Advisory Group LLC: for the period ended 2026-10-31"
type: "databook"
version: "1.0.0"
created: "2026-12-31"
description: "Cascade Advisory Group LLC: for the period ended 2026-10-31, as a document to read: each section of the report as a table of its consolidated values, with the same facts beside it as RDF. A projection of the report's holon, which holds everything."
domain: "https://robosystems.ai/vocab/"
subject:
  - "financial report"
  - "XBRL"
  - "holon"
graph:
  namespace: "https://robosystems.ai/vocab/"
  triple_count: 596
  subjects: 76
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
    - iri: "https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S"
      role: "primary"
      description: "The report's holon (sha256:ca3482d727a7d2df8e43d6dfb155b2120ff96e3f74da23f8115d9412930351cd). This DataBook is a projection of it; every value here is a fact in its #scene graph."
    - {iri: "https://robosystems.ai/vocab/shapes/", role: "constraint", description: "The holon format's SHACL shapes, one set per named graph."}
  timestamp: "2026-12-31T03:42:37Z"
  note: "Written from the holon alone: nothing here was read from anywhere else, so the DataBook can be made again from the file it describes."
xbrl_holon:
  report:
    iri: "https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S"
    id: "rpt_01MB532FXQM17AQD18EJTJ4N4S"
    entity: "Cascade Advisory Group LLC"
    filed: "2026-12-31"
    reporting_style: "69bee020-87d6-5e5d-8c1e-9007d8eb8d4f"
  holon:
    iri: "https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S"
    sha256: "ca3482d727a7d2df8e43d6dfb155b2120ff96e3f74da23f8115d9412930351cd"
    href: "rpt_01MB532FXQM17AQD18EJTJ4N4S-g2.holon.jsonld"
  graphs:
    - {name: "scene", iri: "https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S#scene", disposition: "projected", triples: 1429}
    - {name: "projection", iri: "https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S#projection", disposition: "referenced", triples: 3505}
    - {name: "boundary", iri: "https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S#boundary", disposition: "referenced", triples: 1160}
    - {name: "lineage", iri: "https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S#lineage", disposition: "absent"}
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
      calculations_checked: 33
      calculations_footed: 33
      problems: 0
---

# Cascade Advisory Group LLC: for the period ended 2026-10-31

## Contents

| Section | Facts | Shown here |
|---|---:|---:|
| [Balance Sheet](#balance-sheet) | 28 | 27 |
| [Income Statement](#income-statement) | 20 | 20 |
| [Cash Flow Statement](#cash-flow-statement) | 18 | 18 |
| [Statement of Changes in Equity](#statement-of-changes-in-equity) | 7 | 7 |

## Balance Sheet

| | 2026-10-31 | 2025-10-31 |
|---|---:|---:|
| &nbsp;&nbsp;&nbsp;&nbsp;Cash and Cash Equivalents, at Carrying Value | [88,895.00][f1] | [25,985.00][f2] |
| &nbsp;&nbsp;&nbsp;&nbsp;Accounts Receivable, after Allowance for Credit Loss, Current | [0.00][f3] | [0.00][f4] |
| &nbsp;&nbsp;&nbsp;&nbsp;Prepaid Expense, Current | [375.00][f5] |  |
| &nbsp;&nbsp;**Assets, Current** | [89,270.00][f6] | [25,985.00][f7] |
| &nbsp;&nbsp;&nbsp;&nbsp;Property, Plant and Equipment, Net | [4,291.71][f8] | [4,666.67][f9] |
| &nbsp;&nbsp;**Assets, Noncurrent** | [4,291.71][f10] | [4,666.67][f11] |
| **Assets** | [93,561.71][f12] | [30,651.67][f13] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Accounts Payable, Current | [0.00][f14] | [0.00][f15] |
| &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;Accrued Liabilities, Current | [800.00][f16] | [800.00][f17] |
| &nbsp;&nbsp;&nbsp;&nbsp;**Liabilities, Current** | [800.00][f18] | [800.00][f19] |
| &nbsp;&nbsp;**Liabilities** | [800.00][f20] | [800.00][f21] |
| &nbsp;&nbsp;&nbsp;&nbsp;Members' Equity | [92,761.71][f22] | [29,851.67][f23] |
| &nbsp;&nbsp;**Stockholders' Equity Attributable to Parent** | [92,761.71][f24] | [29,851.67][f25] |
| **Liabilities and Equity** | [93,561.71][f26] | [30,651.67][f27] |

[f1]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY2>
[f2]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYD>
[f3]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY0>
[f4]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYB>
[f5]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY8>
[f6]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ4>
[f7]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZP>
[f8]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYT>
[f9]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYV>
[f10]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZE>
[f11]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZZ>
[f12]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZF>
[f13]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451J00>
[f14]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HXZ>
[f15]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYA>
[f16]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY1>
[f17]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYC>
[f18]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZM>
[f19]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451J05>
[f20]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZC>
[f21]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZX>
[f22]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY7>
[f23]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYJ>
[f24]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZK>
[f25]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451J04>
[f26]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ6>
[f27]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZR>

*In the holon: 1 more fact.*

<details>
<summary>RDF (221 triples)</summary>

<!-- databook:id: balance-sheet-block -->
<!-- databook:label: Balance Sheet -->
<!-- xbrl:source-graph: https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/ib/ec5136cf-0d90-5c65-9ef3-9afccdb98628>
    a rs:InformationBlock ;
    skos:prefLabel "0001 - Statement - Balance Sheet" ;
    rs:blockType "balance_sheet" ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:structure <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/structure/ec5136cf-0d90-5c65-9ef3-9afccdb98628> .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HXZ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:AccountsPayableCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY0>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:AccountsReceivableNetCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY1>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:AccruedLiabilitiesCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY2>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:CashAndCashEquivalentsAtCarryingValue ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "88895"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY7>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:MembersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "92761.71"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY8>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:PrepaidExpenseCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "375"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYA>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:AccountsPayableCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYB>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:AccountsReceivableNetCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYC>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:AccruedLiabilitiesCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYD>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:CashAndCashEquivalentsAtCarryingValue ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "25985"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYJ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:MembersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "29851.67"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYT>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:PropertyPlantAndEquipmentNet ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "4291.71"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYV>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:PropertyPlantAndEquipmentNet ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "4666.67"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ4>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:AssetsCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "89270"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ6>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:LiabilitiesAndStockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "93561.71"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZC>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:Liabilities ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZE>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:AssetsNoncurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "4291.71"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZF>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:Assets ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "93561.71"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZK>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "92761.71"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZM>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:LiabilitiesCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZP>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:AssetsCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "25985"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZR>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:LiabilitiesAndStockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "30651.67"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZX>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:Liabilities ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZZ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:AssetsNoncurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "4666.67"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451J00>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:Assets ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "30651.67"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451J04>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:StockholdersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "29851.67"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451J05>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K3> ;
    rs:element rs-gaap:LiabilitiesCurrent ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

</details>

## Income Statement

| | 2025-11-01 to 2026-10-31 | 2024-11-01 to 2025-10-31 |
|---|---:|---:|
| &nbsp;&nbsp;Revenue from Contract with Customer, Excluding Assessed Tax | [209,500.00][f28] | [21,500.00][f29] |
| **Revenues** | [209,500.00][f30] | [21,500.00][f31] |
| **Gross Profit** | [209,500.00][f32] | [21,500.00][f33] |
| &nbsp;&nbsp;General and Administrative Expense | [159,715.00][f34] | [26,315.00][f35] |
| &nbsp;&nbsp;Depreciation, Depletion and Amortization | [1,874.96][f36] | [133.33][f37] |
| **Operating Expenses** | [161,589.96][f38] | [26,448.33][f39] |
| **Operating Income (Loss)** | [47,910.04][f40] | [(4,948.33)][f41] |
| **Income (Loss) from Continuing Operations before Income Taxes, Noncontrolling Interest** | [47,910.04][f42] | [(4,948.33)][f43] |
| **Income (Loss) from Continuing Operations, Net of Tax, Attributable to Parent** | [47,910.04][f44] | [(4,948.33)][f45] |
| **Net Income (Loss) Attributable to Parent** | [47,910.04][f46] | [(4,948.33)][f47] |

[f28]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY9>
[f29]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYK>
[f30]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZH>
[f31]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451J02>
[f32]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZG>
[f33]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451J01>
[f34]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY5>
[f35]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYG>
[f36]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY3>
[f37]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYE>
[f38]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZA>
[f39]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZV>
[f40]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ5>
[f41]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZQ>
[f42]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ9>
[f43]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZT>
[f44]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZJ>
[f45]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451J03>
[f46]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYM>
[f47]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYQ>

<details>
<summary>RDF (165 triples)</summary>

<!-- databook:id: income-statement-block -->
<!-- databook:label: Income Statement -->
<!-- xbrl:source-graph: https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/ib/47cd6544-03d1-5bc1-8c28-31c0cfa450f9>
    a rs:InformationBlock ;
    skos:prefLabel "0002 - Statement - Income Statement" ;
    rs:blockType "income_statement" ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:structure <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/structure/47cd6544-03d1-5bc1-8c28-31c0cfa450f9> .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY3>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:DepreciationDepletionAndAmortization ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "1874.96"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY5>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:GeneralAndAdministrativeExpense ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "159715"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY9>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:RevenueFromContractWithCustomerExcludingAssessedTax ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "209500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYE>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:DepreciationDepletionAndAmortization ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "133.33"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYG>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:GeneralAndAdministrativeExpense ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "26315"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYK>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:RevenueFromContractWithCustomerExcludingAssessedTax ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "21500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYM>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "47910.04"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYQ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "-4948.33"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ5>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:OperatingIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "47910.04"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ9>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "47910.04"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZA>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:OperatingExpenses ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "161589.96"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZG>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:GrossProfit ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "209500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZH>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:Revenues ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "209500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZJ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:IncomeLossFromContinuingOperations ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "47910.04"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZQ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:OperatingIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "-4948.33"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZT>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "-4948.33"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZV>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:OperatingExpenses ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "26448.33"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451J01>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:GrossProfit ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "21500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451J02>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:Revenues ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "21500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451J03>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K4> ;
    rs:element rs-gaap:IncomeLossFromContinuingOperations ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "-4948.33"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

</details>

## Cash Flow Statement

| | 2025-11-01 to 2026-10-31 | 2024-11-01 to 2025-10-31 |
|---|---:|---:|
| Cash, Cash Equivalents, Restricted Cash, and Restricted Cash Equivalents, beginning of period | [25,985.00][f48] |  |
| &nbsp;&nbsp;&nbsp;&nbsp;Net Income (Loss) Attributable to Parent | [47,910.04][f49] | [(4,948.33)][f50] |
| &nbsp;&nbsp;&nbsp;&nbsp;Depreciation, Depletion and Amortization | [1,874.96][f51] | [133.33][f52] |
| &nbsp;&nbsp;&nbsp;&nbsp;(Increase) Decrease in Prepaid Expense | [(375.00)][f53] |  |
| &nbsp;&nbsp;&nbsp;&nbsp;Increase (Decrease) in Accrued Liabilities |  | [800.00][f54] |
| &nbsp;&nbsp;**Cash Provided by (Used in) Operating Activity, Including Discontinued Operation** | [49,410.00][f55] | [(4,015.00)][f56] |
| &nbsp;&nbsp;&nbsp;&nbsp;Payments to Acquire Property, Plant, and Equipment | [(1,500.00)][f57] |  |
| &nbsp;&nbsp;**Cash Provided by (Used in) Investing Activity, Including Discontinued Operation** | [(1,500.00)][f58] |  |
| &nbsp;&nbsp;&nbsp;&nbsp;Proceeds from Contributed Capital | [15,000.00][f59] | [30,000.00][f60] |
| &nbsp;&nbsp;**Cash Provided by (Used in) Financing Activity, Including Discontinued Operation** | [15,000.00][f61] | [30,000.00][f62] |
| **Cash, Cash Equivalent, Restricted Cash, and Restricted Cash Equivalent, Period Increase (Decrease), Including Exchange Rate Effect and Discontinued Operation** | [62,910.00][f63] | [25,985.00][f64] |
| **Cash, Cash Equivalents, Restricted Cash, and Restricted Cash Equivalents, end of period** | [88,895.00][f65] | [25,985.00][f48] |

[f48]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZN>
[f49]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYN>
[f50]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYR>
[f51]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY4>
[f52]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYF>
[f53]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ1>
[f54]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ0>
[f55]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ7>
[f56]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZS>
[f57]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ2>
[f58]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ8>
[f59]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYW>
[f60]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYX>
[f61]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZD>
[f62]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZY>
[f63]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZB>
[f64]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZW>
[f65]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ3>

<details>
<summary>RDF (149 triples)</summary>

<!-- databook:id: cash-flow-statement-block -->
<!-- databook:label: Cash Flow Statement -->
<!-- xbrl:source-graph: https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/ib/4ff1665c-1a16-575b-958c-a491c5fcb7bb>
    a rs:InformationBlock ;
    skos:prefLabel "0003 - Statement - Cash Flow Statement" ;
    rs:blockType "cash_flow_statement" ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:structure <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/structure/4ff1665c-1a16-575b-958c-a491c5fcb7bb> .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY4>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:element rs-gaap:DepreciationDepletionAndAmortization ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "1874.96"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYF>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:element rs-gaap:DepreciationDepletionAndAmortization ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "133.33"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYN>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "47910.04"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYR>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "-4948.33"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYW>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:element rs-gaap:ProceedsFromContributedCapital ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "15000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYX>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:element rs-gaap:ProceedsFromContributedCapital ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "30000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ0>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:element rs-gaap:IncreaseDecreaseInAccruedLiabilities ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ1>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:element rs-gaap:IncreaseDecreaseInPrepaidExpense ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "375"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ2>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:element rs-gaap:PaymentsToAcquirePropertyPlantAndEquipment ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "1500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ3>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "88895"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ7>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:element rs-gaap:NetCashProvidedByUsedInOperatingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "49410"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZ8>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:element rs-gaap:NetCashProvidedByUsedInInvestingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "-1500"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZB>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "62910"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZD>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:element rs-gaap:NetCashProvidedByUsedInFinancingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "15000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZN>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "25985"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZS>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:element rs-gaap:NetCashProvidedByUsedInOperatingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "-4015"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZW>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:element rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "25985"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HZY>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K5> ;
    rs:element rs-gaap:NetCashProvidedByUsedInFinancingActivities ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "30000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

</details>

## Statement of Changes in Equity

| | 2025-11-01 to 2026-10-31 | 2024-11-01 to 2025-10-31 |
|---|---:|---:|
| Members' Equity, beginning balance | [29,851.67][f66] | [0.00][f67] |
| Net Income (Loss) Attributable to Parent | [47,910.04][f68] | [(4,948.33)][f69] |
| Capital Contributions | [15,000.00][f70] | [34,800.00][f71] |
| **Members' Equity, ending balance** | [92,761.71][f72] | [29,851.67][f66] |

[f66]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYH>
[f67]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451J06>
[f68]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYP>
[f69]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYS>
[f70]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYY>
[f71]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYZ>
[f72]: <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY6>

<details>
<summary>RDF (61 triples)</summary>

<!-- databook:id: statement-of-changes-in-equity-block -->
<!-- databook:label: Statement of Changes in Equity -->
<!-- xbrl:source-graph: https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S#scene -->
<!-- mode=reference -->
```turtle
@prefix rs: <https://robosystems.ai/vocab/> .
@prefix rs-gaap: <https://robosystems.ai/taxonomy/rs-gaap/v1/> .
@prefix skos: <http://www.w3.org/2004/02/skos/core#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/ib/b98cd397-a644-5d1b-a883-d44969f4dbbd>
    a rs:InformationBlock ;
    skos:prefLabel "0004 - Statement - Statement of Changes in Equity" ;
    rs:blockType "equity_statement" ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K6> ;
    rs:structure <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/structure/b98cd397-a644-5d1b-a883-d44969f4dbbd> .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HY6>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K6> ;
    rs:element rs-gaap:MembersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_1> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "92761.71"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYH>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K6> ;
    rs:element rs-gaap:MembersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_2> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "29851.67"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYP>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K6> ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "47910.04"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYS>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K6> ;
    rs:element rs-gaap:NetIncomeLoss ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "-4948.33"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYY>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K6> ;
    rs:element rs-gaap:PartnersCapitalAccountContributions ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_4> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "15000"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451HYZ>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K6> ;
    rs:element rs-gaap:PartnersCapitalAccountContributions ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_5> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "34800"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .

<https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/fact/fact_01MB532G6XEW00XMPJK3451J06>
    a rs:Fact ;
    rs:factSet <https://robosystems.ai/factset/fs_01MB532G6K8HGAMYHPEVD2P5K6> ;
    rs:element rs-gaap:MembersEquity ;
    rs:period <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/period/p_3> ;
    rs:unit <https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S/unit/u_USD> ;
    rs:numericValue "0"^^xsd:decimal ;
    rs:decimals "2" ;
    rs:factType "numeric" .
```

</details>

## Validation

| Graph | Verdict | Triples | Violations | Warnings |
|---|---|---:|---:|---:|
| `#scene` | conforms | 1,429 | 0 | 0 |
| `#projection` | conforms | 3,505 | 0 | 0 |
| `#boundary` | conforms | 1,160 | 0 | 0 |
| `#lineage` | absent | | | |
| the graphs together | conforms | 5,645 | 0 | 0 |

73 facts; 33 of 33 calculations foot.

## The holon

- **Report**: `https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S`
- **Holon**: [`rpt_01MB532FXQM17AQD18EJTJ4N4S-g2.holon.jsonld`](rpt_01MB532FXQM17AQD18EJTJ4N4S-g2.holon.jsonld)
- **SHA-256**: `ca3482d727a7d2df8e43d6dfb155b2120ff96e3f74da23f8115d9412930351cd`

| Named graph | Triples | In this document |
|---|---:|---|
| `https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S#scene` | 1,429 | projected |
| `https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S#projection` | 3,505 | referenced |
| `https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S#boundary` | 1,160 | referenced |
| `https://robosystems.ai/report/rpt_01MB532FXQM17AQD18EJTJ4N4S#lineage` |  | absent |
