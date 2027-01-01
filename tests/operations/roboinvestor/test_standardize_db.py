"""Standardizing a received report into a framework of the fund's own: the
mapping, the projection and its checks, the stored result and its lineage,
and the framework's metrics over it."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine, event, inspect, select, text, update
from sqlalchemy.engine import Engine
from sqlalchemy.exc import OperationalError
from xbrlkit.author import (
  ConceptRow,
  EntityRow,
  FactRow,
  LineRow,
  ReportRows,
  SectionRow,
  build_report,
)
from xbrlkit.serialize import to_holon

from robosystems.config import env
from robosystems.db.extensions import extensions_session
from robosystems.models.api.extensions.investor import (
  AdjustReportRequest,
  DisposeCheckRequest,
  PreviewReportMappingRequest,
  ReviewReportMappingRequest,
  SetReportMappingRequest,
  StandardizeReportRequest,
)
from robosystems.models.api.information_block import ComputeMetricsRequest
from robosystems.models.api.taxonomy_block import (
  CreateTaxonomyBlockRequest,
  DeleteTaxonomyBlockRequest,
)
from robosystems.models.extensions import (
  Association,
  Element,
  Fact,
  FactSet,
  Report,
  Structure,
  Taxonomy,
)
from robosystems.models.extensions.entity import Entity
from robosystems.operations.information_block.metrics import cmd_compute_metrics
from robosystems.operations.roboinvestor.commands import standardize
from robosystems.operations.roboinvestor.commands.adjust import adjust_report
from robosystems.operations.roboinvestor.commands.dispositions import (
  DispositionError,
  dispose_check,
)
from robosystems.operations.roboinvestor.commands.review import (
  preview_report_mapping,
  review_report_mapping,
)
from robosystems.operations.roboinvestor.commands.standardize import (
  NO_FACE,
  StandardizeError,
  set_report_mapping,
  standardize_report,
)
from robosystems.operations.roboledger.commands.report_import import import_report
from robosystems.operations.taxonomy_block.commands import (
  create_taxonomy_block,
  delete_taxonomy_block,
)
from tests.tenant_schema import claim_provisioned_schema, release_tenant_schema

pytestmark = pytest.mark.integration

GRAPH = "kgdddddddddddddddd83"
ISSUER = "ent_issuer_northgate"
START, END = date(2026, 1, 1), date(2026, 12, 31)
_S3 = "robosystems.operations.roboledger.commands.report_import.S3Client"


@pytest.fixture()
def tenant():
  url = env.EXTENSIONS_DATABASE_URL
  if not url:
    pytest.skip("EXTENSIONS_DATABASE_URL not configured")
  db = create_engine(url)
  try:
    with db.connect() as probe:
      probe.execute(text("SELECT 1"))
  except OperationalError as exc:
    db.dispose()
    pytest.skip(f"extensions database unreachable: {exc.orig}")
  try:
    claim_provisioned_schema(GRAPH)
    with patch(_S3) as s3, extensions_session(GRAPH) as session:
      s3.return_value.upload_string.return_value = True
      session.add(
        Entity(
          id=ISSUER,
          name="Northgate Provisions Example",
          source="linked",
          is_parent=False,
          status="active",
          created_by="usr_1",
        )
      )
      session.flush()
      yield session
  finally:
    with db.begin() as conn:
      release_tenant_schema(conn, GRAPH)
    db.dispose()


PRIOR_START, PRIOR_END = date(2025, 1, 1), date(2025, 12, 31)


def _received(session, operating_profit: float = 200, prior: bool = False) -> str:
  """The company's report in its own names, costs as printed (negative). An
  ``operating_profit`` other than 200 is a total that does not foot.
  ``prior`` adds the year before for the income statement only, at half."""
  flows = {
    "co:Sales": 1000,
    "co:CostOfSales": -600,
    "co:Selling": -150,
    "co:Admin": -50,
    "co:OperatingProfit": operating_profit,
  }
  stocks = {
    "co:Cash": 300,
    "co:Stock": 200,
    "co:TotalAssets": 500,
    "co:Loans": 100,
    "co:Equity": 400,
    "co:TotalLiabilitiesAndEquity": 500,
  }
  concepts = [
    ConceptRow(qname=q, label=q.split(":")[1], period_type="duration") for q in flows
  ] + [
    ConceptRow(qname=q, label=q.split(":")[1], period_type="instant") for q in stocks
  ]
  concepts += [
    ConceptRow(qname="co:IncomeHead", label="Income statement", abstract=True),
    ConceptRow(qname="co:BalanceHead", label="Balance sheet", abstract=True),
  ]

  def under(total: str, *terms: str) -> list[LineRow]:
    return [LineRow(concept=t, parent=total, weight=1) for t in terms] + [
      LineRow(concept=total)
    ]

  model = build_report(
    ReportRows(
      report_id="northgate-2026",
      entity=EntityRow(identifier="northgate", name="Northgate Provisions Example"),
      reporting_style="authored-package",
      period_end=END,
      form="Annual report",
      namespaces={"co": "https://example.com/northgate"},
      concepts=concepts,
      sections=[
        SectionRow(
          name="Income statement",
          block_type="income_statement",
          head="co:IncomeHead",
          lines=under(
            "co:OperatingProfit", "co:Sales", "co:CostOfSales", "co:Selling", "co:Admin"
          ),
        ),
        SectionRow(
          name="Balance sheet",
          block_type="balance_sheet",
          head="co:BalanceHead",
          lines=under("co:TotalAssets", "co:Cash", "co:Stock")
          + under("co:TotalLiabilitiesAndEquity", "co:Loans", "co:Equity"),
        ),
      ],
      facts=[
        FactRow(
          concept=q,
          value=v,
          start=START,
          end=END,
          unit="EUR",
          decimals=0,
          source=f"report.pdf#page=4&box=0.1,0.{i + 1},0.2,0.{i + 2}",
        )
        for i, (q, v) in enumerate(flows.items())
      ]
      + [
        FactRow(
          concept=q,
          value=v / 2,
          start=PRIOR_START,
          end=PRIOR_END,
          unit="EUR",
          decimals=0,
          source="report.pdf#page=4",
        )
        for q, v in (flows.items() if prior else ())
      ]
      + [
        # A half-year figure beside the years: a period end no year closes on.
        FactRow(
          concept="co:Sales",
          value=250,
          start=PRIOR_START,
          end=date(2025, 6, 30),
          unit="EUR",
          decimals=0,
          source="report.pdf#page=4",
        )
        for _ in ((1,) if prior else ())
      ]
      + [
        FactRow(
          concept=q,
          value=v,
          end=END,
          unit="EUR",
          decimals=0,
          source="report.pdf#page=5",
        )
        for q, v in stocks.items()
      ],
    )
  )
  return import_report(
    session,
    GRAPH,
    holon_text=to_holon(model),
    entity_id=ISSUER,
    created_by="usr_1",
    record_footing_differences=operating_profit != 200,
  ).report_id


def _year(session, year: int, operating_profit: float = 200, scale: float = 1.0) -> str:
  """One annual report of the company for ``year`` only."""
  start, end = date(year, 1, 1), date(year, 12, 31)
  flows = {
    "co:Sales": 1000 * scale,
    "co:CostOfSales": -600 * scale,
    "co:Selling": -150 * scale,
    "co:Admin": -50 * scale,
    "co:OperatingProfit": operating_profit * scale,
  }
  stocks = {
    "co:Cash": 300 * scale,
    "co:Stock": 200 * scale,
    "co:TotalAssets": 500 * scale,
    "co:Loans": 100 * scale,
    "co:Equity": 400 * scale,
    "co:TotalLiabilitiesAndEquity": 500 * scale,
  }
  concepts = (
    [ConceptRow(qname=q, label=q.split(":")[1], period_type="duration") for q in flows]
    + [
      ConceptRow(qname=q, label=q.split(":")[1], period_type="instant") for q in stocks
    ]
    + [
      ConceptRow(qname="co:IncomeHead", label="Income statement", abstract=True),
      ConceptRow(qname="co:BalanceHead", label="Balance sheet", abstract=True),
    ]
  )

  def under(total: str, *terms: str) -> list[LineRow]:
    return [LineRow(concept=t, parent=total, weight=1) for t in terms] + [
      LineRow(concept=total)
    ]

  model = build_report(
    ReportRows(
      report_id=f"northgate-{year}",
      entity=EntityRow(identifier="northgate", name="Northgate Provisions Example"),
      reporting_style="authored-package",
      period_end=end,
      form="Annual report",
      namespaces={"co": "https://example.com/northgate"},
      concepts=concepts,
      sections=[
        SectionRow(
          name="Income statement",
          block_type="income_statement",
          head="co:IncomeHead",
          lines=under(
            "co:OperatingProfit", "co:Sales", "co:CostOfSales", "co:Selling", "co:Admin"
          ),
        ),
        SectionRow(
          name="Balance sheet",
          block_type="balance_sheet",
          head="co:BalanceHead",
          lines=under("co:TotalAssets", "co:Cash", "co:Stock")
          + under("co:TotalLiabilitiesAndEquity", "co:Loans", "co:Equity"),
        ),
      ],
      facts=[
        FactRow(
          concept=q,
          value=v,
          start=start,
          end=end,
          unit="EUR",
          decimals=0,
          source="report.pdf#page=4",
        )
        for q, v in flows.items()
      ]
      + [
        FactRow(
          concept=q,
          value=v,
          end=end,
          unit="EUR",
          decimals=0,
          source="report.pdf#page=5",
        )
        for q, v in stocks.items()
      ],
    )
  )
  return import_report(
    session,
    GRAPH,
    holon_text=to_holon(model),
    entity_id=ISSUER,
    created_by="usr_1",
    record_footing_differences=operating_profit != 200,
  ).report_id


def _framework(
  session, identities: list | None = None, twice: bool = False, ebitda: bool = False
) -> tuple[str, str]:
  """A framework of two statements and two metrics. Returns its taxonomy id
  and its metric block's id. ``twice`` adds a third statement that lists the
  income lines again, with operating income's terms stated a second time."""

  def element(name: str, period: str = "duration", **more) -> dict:
    return {"qname": f"fw:{name}", "name": name, "period_type": period, **more}

  def listed(block: str, head: str, *names: str) -> list[dict]:
    return [
      {
        "structure_ref": block,
        "from_ref": f"fw:{head}",
        "to_ref": f"fw:{name}",
        "association_type": "presentation",
        "order_value": float(i),
      }
      for i, name in enumerate(names)
    ]

  def term(block: str, total: str, name: str, weight: float) -> dict:
    return {
      "structure_ref": block,
      "from_ref": f"fw:{total}",
      "to_ref": f"fw:{name}",
      "association_type": "calculation",
      "weight": weight,
    }

  def derive(name: str, expression: str, *operands: str) -> dict:
    return {
      "name": f"Derive {name}",
      "rule_category": "ReportingSystemSpecificRule",
      "rule_pattern": "Derive",
      "expression": expression,
      "variables": [
        {"variable_name": n, "variable_qname": f"fw:{n}"} for n in (name, *operands)
      ],
      "target_element_qname": f"fw:{name}",
    }

  envelope = create_taxonomy_block(
    session,
    CreateTaxonomyBlockRequest.model_validate(
      {
        "name": "House framework 1",
        "taxonomy_type": "custom_ontology",
        "version": "1",
        "standard": "fw",
        "namespace_uri": "https://example.com/framework",
        "elements": [
          element("IncomeHead", element_type="abstract", is_monetary=False),
          element("BalanceHead", element_type="abstract", is_monetary=False),
          element("MeasuresHead", element_type="abstract", is_monetary=False),
          element("Revenue"),
          element("Costs"),
          element("OperatingIncome"),
          element("Cash", "instant"),
          element("OtherAssets", "instant"),
          element("Assets", "instant"),
          element("Debt", "instant"),
          element("Equity", "instant"),
          element("Margin", is_monetary=False, item_type="percent"),
          element("Leverage", is_monetary=False, item_type="multiple"),
          *(
            [
              element("FlowHead", element_type="abstract", is_monetary=False),
              element("Depreciation"),
              element("EBITDA"),
            ]
            if ebitda
            else []
          ),
        ],
        "structures": [
          {"name": "Income", "block_type": "income_statement"},
          {"name": "Balance", "block_type": "balance_sheet"},
          {"name": "Measures", "block_type": "metric"},
          *(
            [{"name": "Flows", "block_type": "cash_flow_statement"}]
            if twice or ebitda
            else []
          ),
        ],
        "associations": [
          *listed("Income", "IncomeHead", "Revenue", "Costs", "OperatingIncome"),
          term("Income", "OperatingIncome", "Revenue", 1),
          term("Income", "OperatingIncome", "Costs", -1),
          *listed(
            "Balance", "BalanceHead", "Cash", "OtherAssets", "Assets", "Debt", "Equity"
          ),
          term("Balance", "Assets", "Cash", 1),
          term("Balance", "Assets", "OtherAssets", 1),
          *listed("Measures", "MeasuresHead", "Margin", "Leverage"),
          *(
            [
              *listed("Flows", "IncomeHead", "OperatingIncome", "Revenue", "Costs"),
              term("Flows", "OperatingIncome", "Revenue", 1),
              term("Flows", "OperatingIncome", "Costs", -1),
            ]
            if twice
            else []
          ),
          *(
            # A total on the income statement with a term listed only on the
            # cash flow statement.
            [
              *listed("Flows", "FlowHead", "Depreciation"),
              {
                "structure_ref": "Income",
                "from_ref": "fw:IncomeHead",
                "to_ref": "fw:EBITDA",
                "association_type": "presentation",
                "order_value": 9.0,
              },
              term("Income", "EBITDA", "OperatingIncome", 1),
              term("Income", "EBITDA", "Depreciation", 1),
            ]
            if ebitda
            else []
          ),
        ],
        "rules": [
          derive(
            "Margin",
            "$Margin = ($OperatingIncome / $Revenue)",
            "OperatingIncome",
            "Revenue",
          ),
          derive(
            "Leverage",
            "$Leverage = ($Debt / $OperatingIncome)",
            "Debt",
            "OperatingIncome",
          ),
        ],
        "metadata": {
          "identities": identities
          if identities is not None
          else [
            {
              "name": "Assets equal debt and equity",
              "terms": [["fw:Assets", 1], ["fw:Debt", -1], ["fw:Equity", -1]],
            }
          ]
        },
      }
    ),
    "usr_1",
  )
  metric = next(s.id for s in envelope.structures if s.block_type == "metric")
  return envelope.id, metric


def _rules(**changes) -> list[dict]:
  rules = {
    "fw:Revenue": {"terms": [{"element": "co:Sales"}]},
    "fw:Costs": {
      "terms": [
        {"element": "co:CostOfSales", "weight": -1},
        {"element": "co:Selling", "weight": -1},
        {"element": "co:Admin", "weight": -1},
      ]
    },
    "fw:Cash": {"terms": [{"element": "co:Cash"}]},
    "fw:OtherAssets": {"terms": [{"element": "co:Stock"}]},
    "fw:Debt": {"terms": [{"element": "co:Loans"}]},
    "fw:Equity": {"terms": [{"element": "co:Equity"}]},
  }
  rules.update(changes)
  return [{"target": target, **rule} for target, rule in rules.items()]


TIES = [
  {"target": "fw:OperatingIncome", "reported": [{"element": "co:OperatingProfit"}]},
  {"target": "fw:Assets", "reported": [{"element": "co:TotalAssets"}]},
]


def _map(session, taxonomy_id: str, rules: list[dict] | None = None):
  return set_report_mapping(
    session,
    SetReportMappingRequest.model_validate(
      {
        "entity_id": ISSUER,
        "target_taxonomy_id": taxonomy_id,
        "rules": rules or _rules(),
        "ties": TIES,
      }
    ),
    "usr_1",
  )


def _period(sheet, end: date) -> dict:
  return next(p for p in sheet.by_period if p["period_end"] == end.isoformat())


def _plain(response):
  """A response as the wire carries it: rows as plain dicts, dates kept."""
  return SimpleNamespace(**response.model_dump())


def _standardize(session, report_id: str, mapping_id: str, **more):
  return _plain(_standardize_typed(session, report_id, mapping_id, **more))


def _standardize_typed(session, report_id: str, mapping_id: str, **more):
  return standardize_report(
    session,
    StandardizeReportRequest(
      report_id=report_id, mapping_id=mapping_id, stated_in=1, **more
    ),
    "usr_1",
    GRAPH,
  )


def _facts(session, report_id: str) -> dict[str, Fact]:
  rows = session.execute(
    select(Fact, Element.qname)
    .join(Element, Element.id == Fact.element_id)
    .join(FactSet, FactSet.id == Fact.fact_set_id)
    .where(FactSet.report_id == report_id)
  ).all()
  return {qname: fact for fact, qname in rows}


def test_a_report_is_standardized_and_each_fact_says_what_it_was_made_from(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  mapping = _map(tenant, taxonomy_id)
  assert (mapping.version, mapping.rule_count, mapping.arc_count) == (1, 6, 8)

  result = _standardize(tenant, received, mapping.mapping_id)
  assert result.problems == []
  assert [c["check"] for c in result.checks if not c["ok"]] == []
  assert {c["check"] for c in result.checks} == {
    "no double count",
    "footing",
    "tie-back",
  }
  # Every value on the face is mapped, tied, or the total of mapped lines.
  assert result.coverage == {"mapped": 8, "tied": 2, "made of mapped lines": 1}
  assert result.left == []

  facts = _facts(tenant, result.report_id)
  assert {q: float(f.value) for q, f in facts.items()} == {
    "fw:Revenue": 1000,
    "fw:Costs": 800,
    "fw:OperatingIncome": 200,
    "fw:Cash": 300,
    "fw:OtherAssets": 200,
    "fw:Assets": 500,
    "fw:Debt": 100,
    "fw:Equity": 400,
  }
  # Three reported lines became one fact, which names the three.
  costs = facts["fw:Costs"].provenance
  source = _facts(tenant, received)
  assert costs["origin"] == "derived"
  assert costs["source_concepts"] == ["co:CostOfSales", "co:Selling", "co:Admin"]
  assert costs["source_fact_ids"] == [
    source[q].id for q in ("co:CostOfSales", "co:Selling", "co:Admin")
  ]
  assert costs["source_weights"] == [-1.0, -1.0, -1.0]
  # A total names its terms, and the facts they are.
  assert facts["fw:OperatingIncome"].provenance == {
    "origin": "rollup",
    "rule": "calculation",
    "children": [
      {"qname": "fw:Revenue", "weight": 1.0},
      {"qname": "fw:Costs", "weight": -1.0},
    ],
    "source_fact_ids": [facts["fw:Revenue"].id, facts["fw:Costs"].id],
    "source_weights": [1.0, -1.0],
  }
  stored = tenant.get(Report, result.report_id)
  assert stored.metadata_["standardization"]["source_report_id"] == received
  assert stored.metadata_["standardization"]["mapping_version"] == 1
  # The received report is untouched beside it.
  assert len(_facts(tenant, received)) == 11


def test_the_standardized_report_is_built_under_the_reports_budget(tenant):
  """Refused by the budget, nothing is built here and nothing is stored."""
  from robosystems.operations.roboledger.report_work import ReportImportRefusedError

  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  mapping = _map(tenant, taxonomy_id)
  refusal = ReportImportRefusedError([{"code": "too_large", "message": "x"}])
  commands = "robosystems.operations.roboinvestor.commands.standardize"

  with (
    patch(f"{commands}.rehearse", side_effect=refusal) as rehearse,
    pytest.raises(ReportImportRefusedError),
  ):
    _standardize(tenant, received, mapping.mapping_id)

  assert rehearse.call_args.kwargs["rows"]["sections"]


def test_the_frameworks_metrics_run_over_the_result_and_record_their_inputs(tenant):
  received = _received(tenant)
  taxonomy_id, metric_block = _framework(tenant)
  result = _standardize(tenant, received, _map(tenant, taxonomy_id).mapping_id)
  # Standardizing computes them: no second call.
  assert result.metrics_skipped == []
  assert {m["element"]: m["value"] for m in result.metrics} == {
    "fw:Margin": 0.2,
    "fw:Leverage": 0.5,
  }
  # Asking again by hand gives the same, over the same facts.
  metrics = cmd_compute_metrics(
    tenant,
    ComputeMetricsRequest(
      structure_id=metric_block, entity_id=ISSUER, period_start=START, period_end=END
    ),
    "usr_1",
  )
  assert metrics.skipped == []
  assert {m.element_qname: m.value for m in metrics.computed} == {
    "fw:Margin": 0.2,
    "fw:Leverage": 0.5,
  }
  standardized = _facts(tenant, result.report_id)
  margin = tenant.execute(
    select(Fact)
    .join(Element, Element.id == Fact.element_id)
    .where(Element.qname == "fw:Margin")
  ).scalar_one()
  assert margin.provenance["formula"] == "$Margin = ($OperatingIncome / $Revenue)"
  assert sorted(margin.provenance["source_fact_ids"]) == sorted(
    [standardized["fw:OperatingIncome"].id, standardized["fw:Revenue"].id]
  )


def test_a_line_counted_inside_another_is_caught_and_nothing_is_stored(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  # Operating profit already holds sales: adding both to revenue counts it twice.
  rules = _rules(
    **{
      "fw:Revenue": {
        "terms": [{"element": "co:Sales"}, {"element": "co:OperatingProfit"}]
      }
    }
  )
  mapping = set_report_mapping(
    tenant,
    SetReportMappingRequest.model_validate(
      {"entity_id": ISSUER, "target_taxonomy_id": taxonomy_id, "rules": rules}
    ),
    "usr_1",
  )
  result = _standardize(tenant, received, mapping.mapping_id)
  failed = [c for c in result.checks if not c["ok"]]
  assert {c["check"] for c in failed} >= {"no double count"}
  assert any(
    c["detail"].startswith("co:Sales (to fw:Revenue) is inside co:OperatingProfit")
    for c in failed
  )
  assert result.report_id is None
  assert tenant.execute(select(Report.id)).scalars().all() == [received]


def _as_filed(session, titles: dict[str, str | None]) -> None:
  """The received statements as a filing's arrive: typed as disclosures, and
  known, if at all, by the title in their network's definition."""
  changed = 0
  for structure in session.execute(select(Structure)).scalars():
    section = structure.name.rsplit(": ", 1)[-1]
    if section in titles and structure.name != section:
      structure.block_type = "regulatory_disclosure"
      structure.description = titles[section]
      changed += 1
  session.flush()
  assert changed == len(titles)


FILED_TITLES = {
  "Income Statement": "0000002 - Statement - Consolidated Statements of Income",
  "Balance Sheet": "0000004 - Statement - Consolidated Balance Sheets",
}


def test_a_filings_statements_are_found_by_their_titles(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  mapping = _map(tenant, taxonomy_id)
  typed = _standardize(tenant, received, mapping.mapping_id, dry_run=True)
  assert typed.coverage

  _as_filed(tenant, FILED_TITLES)
  titled = _standardize(tenant, received, mapping.mapping_id, dry_run=True)
  assert (titled.coverage, titled.left) == (typed.coverage, typed.left)
  assert NO_FACE not in titled.warnings

  # The report's own tree is read too, so a line counted twice is still caught.
  twice = set_report_mapping(
    tenant,
    SetReportMappingRequest.model_validate(
      {
        "entity_id": ISSUER,
        "target_taxonomy_id": taxonomy_id,
        "rules": _rules(
          **{
            "fw:Revenue": {
              "terms": [{"element": "co:Sales"}, {"element": "co:OperatingProfit"}]
            }
          }
        ),
      }
    ),
    "usr_1",
  )
  result = _standardize(tenant, received, twice.mapping_id, dry_run=True)
  assert "no double count" in {c["check"] for c in result.checks if not c["ok"]}


def test_a_report_with_no_statement_found_says_nothing_was_checked(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  mapping = _map(tenant, taxonomy_id)
  typed = _standardize(tenant, received, mapping.mapping_id, dry_run=True)

  _as_filed(tenant, dict.fromkeys(FILED_TITLES))
  blind = _standardize(tenant, received, mapping.mapping_id, dry_run=True)
  assert (blind.coverage, blind.left) == ({}, [])
  assert NO_FACE in blind.warnings

  named = _standardize(
    tenant,
    received,
    mapping.mapping_id,
    dry_run=True,
    face_sections=list(FILED_TITLES),
  )
  assert named.coverage == typed.coverage
  assert NO_FACE not in named.warnings


def test_a_total_that_does_not_tie_to_the_one_reported_fails(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  # Admin costs left out: operating income computes to 250, reported 200.
  rules = _rules(
    **{
      "fw:Costs": {
        "terms": [
          {"element": "co:CostOfSales", "weight": -1},
          {"element": "co:Selling", "weight": -1},
        ]
      }
    }
  )
  result = _standardize(tenant, received, _map(tenant, taxonomy_id, rules).mapping_id)
  tie = next(c for c in result.checks if c["detail"].startswith("fw:OperatingIncome"))
  assert (tie["ok"], tie["difference"]) == (False, 50)
  assert [x["element"] for x in result.left] == ["co:Admin"]
  assert result.report_id is None


def test_a_line_stated_elsewhere_leaves_what_depends_on_it_unavailable(tenant):
  received = _received(tenant)
  taxonomy_id, metric_block = _framework(tenant)
  rules = _rules(**{"fw:Debt": {"terms": [], "absent": "elsewhere"}})
  result = _standardize(
    tenant,
    received,
    _map(tenant, taxonomy_id, rules).mapping_id,
    store_with_failures=True,
  )
  by_line = {x["element"]: x for x in result.lines}
  assert by_line["fw:Debt"]["value"] is None
  assert by_line["fw:Debt"]["status"] == "not read yet"
  assert "fw:Debt" not in _facts(tenant, result.report_id)
  metrics = cmd_compute_metrics(
    tenant,
    ComputeMetricsRequest(
      structure_id=metric_block, entity_id=ISSUER, period_start=START, period_end=END
    ),
    "usr_1",
  )
  assert [m.element_qname for m in metrics.computed] == ["fw:Margin"]
  assert [(m.element_qname, m.missing) for m in metrics.skipped] == [
    ("fw:Leverage", ["fw:Debt"])
  ]


def test_a_remainder_fills_a_line_from_a_reported_total(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  rules = _rules(
    **{
      "fw:OtherAssets": {
        "remainder": {"reported": "co:TotalAssets", "of": "fw:Assets"},
      }
    }
  )
  result = _standardize(tenant, received, _map(tenant, taxonomy_id, rules).mapping_id)
  by_line = {x["element"]: x for x in result.lines}
  assert (by_line["fw:OtherAssets"]["value"], by_line["fw:OtherAssets"]["status"]) == (
    200,
    "remainder",
  )
  assert [c for c in result.checks if not c["ok"]] == []
  # A plug says it is one: the reported total, less the other terms.
  made = _facts(tenant, result.report_id)
  plug = made["fw:OtherAssets"].provenance
  assert plug["computation"] == "report-standardization-remainder"
  assert plug["formula"] == "co:TotalAssets less fw:Cash"
  assert plug["source_fact_ids"] == [
    str(_facts(tenant, received)["co:TotalAssets"].id),
    str(made["fw:Cash"].id),
  ]
  assert "source_weights" not in plug


def test_setting_a_mapping_again_replaces_it_and_counts_the_version_up(tenant):
  _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  first = _map(tenant, taxonomy_id)
  second = _map(tenant, taxonomy_id)
  assert (first.version, second.version) == (1, 2)
  mappings = [
    s
    for s in tenant.execute(
      select(Structure).where(Structure.taxonomy_id == taxonomy_id)
    ).scalars()
    if (s.metadata_ or {}).get("kind") == "report_mapping"
  ]
  assert [s.id for s in mappings] == [second.mapping_id]


def test_a_mapping_that_names_what_is_not_there_is_refused(tenant):
  _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  with pytest.raises(StandardizeError) as refused:
    _map(
      tenant,
      taxonomy_id,
      _rules(
        **{
          "fw:Revenue": {"terms": [{"element": "co:Turnover"}]},
          "fw:Costs": {"terms": [{"element": "co:Sales", "weight": -1}]},
          "fw:Goodwill": {"terms": []},
        }
      ),
    )
  message = str(refused.value)
  assert "no element 'co:Turnover'" in message
  assert "'fw:Goodwill' is not a line" in message

  with pytest.raises(StandardizeError) as refused:
    _map(
      tenant,
      taxonomy_id,
      [
        *_rules(),
        {"target": "fw:Revenue", "terms": [{"element": "co:OperatingProfit"}]},
        {
          "target": "fw:Costs",
          "terms": [{"element": "co:TotalAssets"}],
          "remainder": {"reported": "co:TotalAssets", "of": "fw:Assets"},
        },
      ],
    )
  message = str(refused.value)
  assert "'fw:Revenue' has 2 rules" in message
  assert "'fw:Costs' is a remainder and takes no terms" in message
  assert "'fw:Costs' is not a term of fw:Assets" in message

  # A weight of zero is not a sign.
  with pytest.raises(ValueError, match="weight of 0"):
    _map(
      tenant,
      taxonomy_id,
      _rules(**{"fw:Revenue": {"terms": [{"element": "co:Sales", "weight": 0}]}}),
    )


def test_a_period_the_report_does_not_state_is_never_filled_with_zeros(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  mapping_id = _map(tenant, taxonomy_id).mapping_id

  # No value at all for the period asked for.
  with pytest.raises(
    StandardizeError, match="states no monetary value for the period to 2020-12-31"
  ):
    _standardize(tenant, received, mapping_id, period_end=date(2020, 12, 31))

  # A window the report gives no flows for: the income statement is not
  # stated, so its lines are not available, and nothing is stored.
  result = _standardize(tenant, received, mapping_id, period_start=date(2026, 7, 1))
  by_line = {x["element"]: x for x in result.lines}
  assert (by_line["fw:Revenue"]["value"], by_line["fw:Revenue"]["status"]) == (
    None,
    "not stated",
  )
  assert by_line["fw:OperatingIncome"]["value"] is None
  assert by_line["fw:Assets"]["value"] == 500
  assert result.report_id is None


def test_a_check_allows_the_rounding_the_report_states_and_no_more(tenant):
  # Operating profit is printed 10 above its terms; values are stated to the unit.
  received = _received(tenant, operating_profit=210)
  taxonomy_id, _ = _framework(tenant)
  mapping_id = _map(tenant, taxonomy_id).mapping_id

  def tie(**more) -> dict:
    result = _plain(
      standardize_report(
        tenant,
        StandardizeReportRequest(report_id=received, mapping_id=mapping_id, **more),
        "usr_1",
        GRAPH,
      )
    )
    return next(
      c for c in result.checks if c["detail"].startswith("fw:OperatingIncome")
    )

  assert tie(dry_run=True)["ok"] is False
  assert tie(dry_run=True, stated_in=1000)["ok"] is True


def test_rounding_is_read_from_the_precision_the_values_state():
  from types import SimpleNamespace

  from robosystems.operations.roboinvestor.commands.standardize import _rounding

  def stated(*decimals) -> float:
    return _rounding([SimpleNamespace(decimals=d) for d in decimals])

  assert stated("-6", "-6", "-3") == 1_000_000
  assert stated("2", "2") == 0.01
  # As many in thousands as in millions: the coarser, whatever the order.
  assert stated("-3", "-6") == stated("-6", "-3") == 1_000_000
  # A value that states no precision does not count; with none, the unit.
  assert stated("INF", None, "-3") == 1000
  assert stated("INF", None) == 1


def test_a_line_on_two_statements_is_stored_once_and_its_total_computed_once(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant, twice=True)
  result = _standardize(tenant, received, _map(tenant, taxonomy_id).mapping_id)
  by_line = [x for x in result.lines if x["element"] == "fw:OperatingIncome"]
  assert [x["value"] for x in by_line] == [200, 200]
  stored = tenant.execute(
    select(Element.qname, Fact.value)
    .join(Fact, Fact.element_id == Element.id)
    .join(FactSet, FactSet.id == Fact.fact_set_id)
    .where(FactSet.report_id == result.report_id, Element.qname == "fw:OperatingIncome")
  ).all()
  assert {value for _, value in stored} == {200}


def test_a_framework_whose_identities_are_malformed_is_refused(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant, identities=[{"name": "no terms"}])
  mapping_id = _map(tenant, taxonomy_id).mapping_id
  with pytest.raises(StandardizeError, match="`identities` must be a list"):
    _standardize(tenant, received, mapping_id)


# ── adjustments ──────────────────────────────────────────────────────────


def _adjust(session, report_id: str, **more):
  return _plain(
    adjust_report(
      session, AdjustReportRequest(report_id=report_id, **more), "usr_analyst"
    )
  )


def _metrics(session, metric_block: str, scenario_id: str | None = None) -> dict:
  result = cmd_compute_metrics(
    session,
    ComputeMetricsRequest(
      structure_id=metric_block,
      entity_id=ISSUER,
      period_start=START,
      period_end=END,
      scenario_id=scenario_id,
    ),
    "usr_1",
  )
  assert result.skipped == []
  return {m.element_qname: m.value for m in result.computed}


def test_an_adjustment_moves_its_line_and_totals_and_leaves_what_was_reported(tenant):
  received = _received(tenant)
  taxonomy_id, metric_block = _framework(tenant)
  result = _standardize(tenant, received, _map(tenant, taxonomy_id).mapping_id)
  before = {q: float(f.value) for q, f in _facts(tenant, result.report_id).items()}
  assert _metrics(tenant, metric_block) == {"fw:Margin": 0.2, "fw:Leverage": 0.5}

  adjusted = _adjust(
    tenant,
    result.report_id,
    element="fw:Costs",
    amount=-100,
    reason="Impairment of a brand, taken out of costs",
    category="impairment",
  )
  # The line, and the total above it in its own statement; nothing else.
  assert [
    (r["element"], r["kind"], r["reported"], r["adjustment"], r["adjusted"])
    for r in adjusted.lines
  ] == [
    ("fw:Costs", "line", 800.0, -100.0, 700.0),
    ("fw:OperatingIncome", "total", 200.0, 100.0, 300.0),
  ]
  assert [(r["adjustment_ids"], r["weights"]) for r in adjusted.lines] == [
    ([adjusted.adjustment_id], [1.0]),
    ([adjusted.adjustment_id], [-1.0]),
  ]
  (entry,) = adjusted.adjustments
  assert entry["id"] == adjusted.adjustment_id
  assert (entry["element"], entry["amount"], entry["category"]) == (
    "fw:Costs",
    -100.0,
    "impairment",
  )
  assert entry["created_by"] == "usr_analyst"
  # What was standardized is as it was.
  assert {
    q: float(f.value) for q, f in _facts(tenant, result.report_id).items()
  } == before

  # An adjusted value names the reported fact and the adjustment it is made of.
  standardized = _facts(tenant, result.report_id)
  kept = {
    qname: fact
    for fact, qname in tenant.execute(
      select(Fact, Element.qname)
      .join(Element, Element.id == Fact.element_id)
      .join(FactSet, FactSet.id == Fact.fact_set_id)
      .where(
        FactSet.scenario_id == adjusted.scenario_id, FactSet.factset_type == "report"
      )
    ).all()
  }
  assert {q: float(f.value) for q, f in kept.items()} == {
    "fw:Costs": 700.0,
    "fw:OperatingIncome": 300.0,
  }
  assert {r["element"]: r["fact_id"] for r in adjusted.lines} == {
    q: f.id for q, f in kept.items()
  }
  # Asking what stands writes nothing new: the facts keep their ids.
  assert [r["fact_id"] for r in _adjust(tenant, result.report_id).lines] == [
    r["fact_id"] for r in adjusted.lines
  ]
  total = kept["fw:OperatingIncome"].provenance
  assert total["origin"] == "derived"
  assert total["source_fact_ids"] == [
    standardized["fw:OperatingIncome"].id,
    adjusted.adjustment_id,
  ]
  assert total["source_weights"] == [1.0, -1.0]
  note = tenant.get(Fact, adjusted.adjustment_id)
  assert float(note.value) == -100.0
  assert note.provenance["basis_note"] == "Impairment of a brand, taken out of costs"

  # The metrics, twice: reported, and over the adjusted view.
  assert {
    m["element"]: (m["reported"], pytest.approx(m["adjusted"]))
    for m in adjusted.metrics
  } == {"fw:Margin": (0.2, 0.3), "fw:Leverage": (0.5, 100 / 300)}
  margin = next(m for m in adjusted.metrics if m["element"] == "fw:Margin")
  assert kept["fw:OperatingIncome"].id in margin["source_fact_ids"]
  assert standardized["fw:Revenue"].id in margin["source_fact_ids"]
  # The reported ones still stand beside them.
  reported_margin = tenant.execute(
    select(Fact.value)
    .join(Element, Element.id == Fact.element_id)
    .join(FactSet, FactSet.id == Fact.fact_set_id)
    .where(Element.qname == "fw:Margin", FactSet.scenario_id.is_(None))
  ).scalar_one()
  assert float(reported_margin) == 0.2


def test_an_adjustment_is_replaced_or_withdrawn_and_never_deleted(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  result = _standardize(tenant, received, _map(tenant, taxonomy_id).mapping_id)
  first = _adjust(
    tenant, result.report_id, element="fw:Costs", amount=-100, reason="Impairment"
  )
  second = _adjust(
    tenant,
    result.report_id,
    element="fw:Costs",
    amount=-80,
    reason="Impairment, as the note gives it",
    supersedes=first.adjustment_id,
  )
  assert [r["adjusted"] for r in second.lines] == [720.0, 280.0]
  old, new = second.adjustments
  assert old["superseded_by"] == new["id"] == second.adjustment_id
  assert new["supersedes"] == first.adjustment_id

  # One that was replaced cannot be replaced again.
  with pytest.raises(StandardizeError, match="not an adjustment standing"):
    _adjust(tenant, result.report_id, supersedes=first.adjustment_id)

  assert [m["element"] for m in second.metrics] == ["fw:Margin", "fw:Leverage"]
  withdrawn = _adjust(tenant, result.report_id, supersedes=second.adjustment_id)
  assert withdrawn.lines == []
  assert withdrawn.metrics == []
  assert len(withdrawn.adjustments) == 2
  assert withdrawn.adjustments[1]["withdrawn_by"] == "usr_analyst"
  # Both amounts are still there to read.
  assert float(tenant.get(Fact, first.adjustment_id).value) == -100.0
  left = tenant.execute(
    select(Fact)
    .join(FactSet, FactSet.id == Fact.fact_set_id)
    .where(
      FactSet.scenario_id == withdrawn.scenario_id, FactSet.factset_type == "report"
    )
  ).all()
  assert left == []


def test_an_adjustment_is_on_a_line_with_a_value_and_needs_a_reason(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  result = _standardize(tenant, received, _map(tenant, taxonomy_id).mapping_id)
  with pytest.raises(StandardizeError, match="is a total"):
    _adjust(
      tenant, result.report_id, element="fw:OperatingIncome", amount=1, reason="x"
    )
  with pytest.raises(StandardizeError, match="not a standardized report"):
    _adjust(tenant, received, element="fw:Costs", amount=1, reason="x")
  with pytest.raises(ValueError, match="needs an `amount` and a `reason`"):
    AdjustReportRequest(report_id=result.report_id, element="fw:Costs", amount=1)


def test_adjustments_stand_over_a_report_standardized_again(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  mapping = _map(tenant, taxonomy_id)
  first = _standardize(tenant, received, mapping.mapping_id)
  adjusted = _adjust(
    tenant, first.report_id, element="fw:Costs", amount=-100, reason="Impairment"
  )
  again = _standardize(tenant, received, mapping.mapping_id)
  standing = _adjust(tenant, again.report_id)
  assert [e["id"] for e in standing.adjustments] == [adjusted.adjustment_id]
  assert [(r["element"], r["adjusted"]) for r in standing.lines] == [
    ("fw:Costs", 700.0),
    ("fw:OperatingIncome", 300.0),
  ]
  # The adjusted values name the new report's facts.
  new = _facts(tenant, again.report_id)
  kept = tenant.execute(
    select(Fact)
    .join(Element, Element.id == Fact.element_id)
    .join(FactSet, FactSet.id == Fact.fact_set_id)
    .where(
      FactSet.scenario_id == standing.scenario_id,
      FactSet.factset_type == "report",
      Element.qname == "fw:Costs",
    )
  ).scalar_one()
  assert kept.provenance["source_fact_ids"][0] == new["fw:Costs"].id


# ── dispositions ─────────────────────────────────────────────────────────


def _dispose(session, report_id: str, **more):
  return _plain(
    dispose_check(
      session, DisposeCheckRequest(report_id=report_id, **more), "usr_reviewer"
    )
  )


def test_a_failing_check_takes_a_disposition_and_still_fails(tenant):
  received = _received(tenant, operating_profit=210)
  listed = _dispose(tenant, received)
  (check,) = listed.checks
  assert check["total"] == "co:OperatingProfit"
  assert check["differences"] == {END.isoformat(): 10.0}
  assert (check["disposition"], check["holds"]) == (None, None)
  assert (listed.failing, listed.disposed) == (1, 0)

  done = _dispose(
    tenant,
    received,
    total="co:OperatingProfit",
    category="source_calculation",
    reason="The printed table has a line of 10 the calculation leaves out.",
  )
  (check,) = done.checks
  assert check["disposition"]["id"] == done.disposition_id
  assert check["disposition"]["created_by"] == "usr_reviewer"
  assert check["holds"] is True
  assert (done.failing, done.disposed) == (1, 1)
  # A second one on the same check has to replace the first.
  with pytest.raises(DispositionError, match="already has a disposition"):
    _dispose(
      tenant, received, total="co:OperatingProfit", category="rounding", reason="x"
    )
  replaced = _dispose(
    tenant,
    received,
    total="co:OperatingProfit",
    category="source_error",
    reason="The total is misprinted.",
    supersedes=done.disposition_id,
  )
  old, new = replaced.dispositions
  assert old["superseded_by"] == new["id"] == replaced.checks[0]["disposition"]["id"]
  withdrawn = _dispose(tenant, received, supersedes=replaced.disposition_id)
  assert (withdrawn.failing, withdrawn.disposed) == (1, 0)
  assert len(withdrawn.dispositions) == 2


def test_a_disposition_is_kept_when_the_report_is_loaded_again(tenant):
  received = _received(tenant, operating_profit=210)
  done = _dispose(
    tenant,
    received,
    total="co:OperatingProfit",
    category="other",
    reason="Looked at; the difference is 10.",
  )
  # The same report again: the disposition stands, on the same difference.
  again = _received(tenant, operating_profit=210)
  (check,) = _dispose(tenant, again).checks
  assert check["disposition"]["id"] == done.disposition_id
  assert check["holds"] is True
  # A different difference: it is still shown, and no longer holds.
  changed = _received(tenant, operating_profit=230)
  listed = _dispose(tenant, changed)
  (check,) = listed.checks
  assert check["differences"] == {END.isoformat(): 30.0}
  assert check["disposition"]["id"] == done.disposition_id
  assert check["holds"] is False
  assert (listed.failing, listed.disposed) == (1, 0)
  # What was judged on another difference is replaced, not accepted.
  with pytest.raises(DispositionError, match="judged on a difference"):
    _dispose(tenant, changed, accept=done.disposition_id)


def test_a_disposition_is_on_a_check_that_fails(tenant):
  received = _received(tenant)
  assert _dispose(tenant, received).checks == []
  with pytest.raises(DispositionError, match="not a failing check"):
    _dispose(
      tenant, received, total="co:OperatingProfit", category="rounding", reason="x"
    )
  with pytest.raises(ValueError, match="needs a `category` and a `reason`"):
    DisposeCheckRequest(report_id=received, total="co:OperatingProfit")


# ── several periods ──────────────────────────────────────────────────────


def test_a_totals_terms_keep_the_order_the_framework_gives_them(tenant):
  received = _received(tenant, prior=True)
  taxonomy_id, _ = _framework(tenant)
  mapping = _map(tenant, taxonomy_id)
  # The database returns rows that tie in the order it stores them, and a
  # rewritten row is stored last: here the first of the total's two terms.
  tenant.execute(
    text(
      "UPDATE associations SET weight = weight WHERE association_type = 'calculation' "
      "AND to_element_id = (SELECT id FROM elements WHERE qname = 'fw:Cash')"
    )
  )
  tenant.expire_all()

  result = _standardize(tenant, received, mapping.mapping_id, all_periods=True)
  (earlier,) = result.periods
  status = {line["element"]: line["status"] for line in earlier["lines"]}
  assert status["fw:Assets"] == "not available: needs fw:Cash, fw:OtherAssets"


def test_every_period_the_report_states_is_standardized_into_one_report(tenant):
  received = _received(tenant, prior=True)
  taxonomy_id, metric_block = _framework(tenant)
  mapping = _map(tenant, taxonomy_id)
  # Asked for one period, the result is as before.
  one = _standardize(tenant, received, mapping.mapping_id, dry_run=True)
  assert one.periods == []

  result = _standardize(tenant, received, mapping.mapping_id, all_periods=True)
  assert [c["check"] for c in result.checks if not c["ok"]] == []
  # The year before has an income statement and no balance sheet: it is kept
  # for the statement it fills whole, and says what it lacks.
  (earlier,) = result.periods
  assert (earlier["period_start"], earlier["period_end"]) == (PRIOR_START, PRIOR_END)
  assert {
    line["element"]: line["value"] for line in earlier["lines"] if line["value"]
  } == {"fw:Revenue": 500.0, "fw:Costs": 400.0, "fw:OperatingIncome": 100.0}
  assert {
    line["element"]: line["status"] for line in earlier["lines"] if not line["value"]
  } == {
    "fw:Cash": "not stated",
    "fw:OtherAssets": "not stated",
    "fw:Assets": "not available: needs fw:Cash, fw:OtherAssets",
    "fw:Debt": "not stated",
    "fw:Equity": "not stated",
  }
  # A statement the period does not state is not checked, and nothing fails.
  assert [c["check"] for c in earlier["checks"]] == ["no double count", "tie-back"]
  assert earlier["problems"] == []
  # Each period has its own metrics: the earlier year has a margin, and no
  # leverage, since it states no debt.
  assert {m["element"]: m["value"] for m in earlier["metrics"]} == {"fw:Margin": 0.2}
  assert [m["element_qname"] for m in earlier["metrics_skipped"]] == ["fw:Leverage"]
  assert {m["element"] for m in result.metrics} == {"fw:Margin", "fw:Leverage"}

  rows = tenant.execute(
    select(Fact, Element.qname)
    .join(Element, Element.id == Fact.element_id)
    .join(FactSet, FactSet.id == Fact.fact_set_id)
    .where(FactSet.report_id == result.report_id)
  ).all()
  by_period = {(q, f.period_end): f for f, q in rows}
  assert len(by_period) == 8 + 3
  # Each period's facts name that period's own sources.
  source = {
    (q, f.period_end): f
    for f, q in tenant.execute(
      select(Fact, Element.qname)
      .join(Element, Element.id == Fact.element_id)
      .join(FactSet, FactSet.id == Fact.fact_set_id)
      .where(FactSet.report_id == received)
    ).all()
  }
  assert by_period[("fw:Revenue", PRIOR_END)].provenance["source_fact_ids"] == [
    source[("co:Sales", PRIOR_END)].id
  ]
  assert by_period[("fw:OperatingIncome", PRIOR_END)].provenance["source_fact_ids"] == [
    by_period[("fw:Revenue", PRIOR_END)].id,
    by_period[("fw:Costs", PRIOR_END)].id,
  ]

  # An adjustment is on one period, and moves that period only.
  adjusted = _adjust(
    tenant,
    result.report_id,
    period_end=PRIOR_END,
    element="fw:Costs",
    amount=-40,
    reason="A one-off cost in the earlier year",
  )
  assert adjusted.period_end == PRIOR_END
  assert [(r["element"], r["reported"], r["adjusted"]) for r in adjusted.lines] == [
    ("fw:Costs", 400.0, 360.0),
    ("fw:OperatingIncome", 100.0, 140.0),
  ]
  assert {m["element"]: pytest.approx(m["adjusted"]) for m in adjusted.metrics} == {
    "fw:Margin": 0.28
  }
  assert _adjust(tenant, result.report_id).lines == []
  with pytest.raises(StandardizeError, match="states no period to 2024-12-31"):
    _adjust(tenant, result.report_id, period_end=date(2024, 12, 31))


# ── review ───────────────────────────────────────────────────────────────


def test_a_mapping_is_read_whole_then_marked_reviewed_by_a_person(tenant):
  received = _received(tenant, prior=True)
  taxonomy_id, _ = _framework(tenant)
  mapping = _map(tenant, taxonomy_id)

  sheet = _plain(
    preview_report_mapping(
      tenant,
      PreviewReportMappingRequest(
        mapping_id=mapping.mapping_id, report_id=received, stated_in=1
      ),
      "usr_reviewer",
      GRAPH,
    )
  )
  assert (sheet.version, sheet.status, sheet.reviewed_by) == (1, "draft", None)
  assert sheet.periods == [END.isoformat(), PRIOR_END.isoformat()]
  rules = {r["target"]: r for r in sheet.rules}
  # A line: what fills it, each term with its sign and its own values.
  costs = rules["fw:Costs"]
  assert costs["values"] == {END.isoformat(): 800.0, PRIOR_END.isoformat(): 400.0}
  assert [(t["element"], t["weight"]) for t in costs["terms"]] == [
    ("co:CostOfSales", -1.0),
    ("co:Selling", -1.0),
    ("co:Admin", -1.0),
  ]
  assert costs["terms"][0]["values"] == {
    END.isoformat(): -600.0,
    PRIOR_END.isoformat(): -300.0,
  }
  # A total: what the framework computes it from.
  total = rules["fw:OperatingIncome"]
  assert total["kind"] == "total"
  assert total["computed_from"] == [
    {"element": "fw:Revenue", "weight": 1.0},
    {"element": "fw:Costs", "weight": -1.0},
  ]
  assert [c["check"] for c in _period(sheet, END)["checks"] if not c["ok"]] == []
  # Reading it stores nothing.
  assert tenant.execute(select(Report)).scalars().all() == [
    tenant.get(Report, received)
  ]

  done = review_report_mapping(
    tenant,
    ReviewReportMappingRequest(
      mapping_id=mapping.mapping_id, note="Selling and admin kept in costs."
    ),
    "usr_reviewer",
  )
  assert (done.status, done.reviewed_by) == ("reviewed", "usr_reviewer")
  assert done.reviewed_at is not None
  again = _plain(
    preview_report_mapping(
      tenant, PreviewReportMappingRequest(mapping_id=mapping.mapping_id), "usr_1", GRAPH
    )
  )
  assert (again.status, again.reviewed_by, again.review_note) == (
    "reviewed",
    "usr_reviewer",
    "Selling and admin kept in costs.",
  )
  assert again.periods == []
  # A new version of the mapping starts unreviewed.
  second = _map(tenant, taxonomy_id)
  fresh = _plain(
    preview_report_mapping(
      tenant, PreviewReportMappingRequest(mapping_id=second.mapping_id), "usr_1", GRAPH
    )
  )
  assert (fresh.version, fresh.status, fresh.reviewed_by) == (2, "draft", None)


def test_a_disposition_an_operator_drafted_is_accepted_by_a_person(tenant):
  received = _received(tenant, operating_profit=210)
  drafted = _plain(
    dispose_check(
      tenant,
      DisposeCheckRequest(
        report_id=received,
        total="co:OperatingProfit",
        category="source_calculation",
        reason="The printed table has a line of 10 the calculation leaves out.",
        suggested_by="ai",
      ),
      "usr_operator",
    )
  )
  assert (drafted.disposed, drafted.accepted) == (1, 0)
  accepted = _dispose(tenant, received, accept=drafted.disposition_id)
  entry = accepted.checks[0]["disposition"]
  assert (entry["suggested_by"], entry["created_by"]) == ("ai", "usr_operator")
  assert entry["accepted_by"] == "usr_reviewer"
  assert (accepted.disposed, accepted.accepted) == (1, 1)
  with pytest.raises(DispositionError, match="not a disposition standing"):
    _dispose(tenant, received, accept="disp_nothing")


def test_an_adjustment_an_operator_proposed_is_accepted_by_a_person(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  result = _standardize(tenant, received, _map(tenant, taxonomy_id).mapping_id)
  proposed = _plain(
    adjust_report(
      tenant,
      AdjustReportRequest(
        report_id=result.report_id,
        element="fw:Costs",
        amount=-100,
        reason="Impairment of a brand",
        suggested_by="ai",
      ),
      "usr_operator",
    )
  )
  (entry,) = proposed.adjustments
  assert (entry["suggested_by"], entry.get("accepted_by")) == ("ai", None)
  accepted = _adjust(tenant, result.report_id, accept=proposed.adjustment_id)
  (entry,) = accepted.adjustments
  assert (entry["created_by"], entry["accepted_by"]) == ("usr_operator", "usr_analyst")
  assert entry["accepted_at"] is not None
  # Accepting changes no amount, and no fact's id.
  assert [(r["fact_id"], r["adjusted"]) for r in accepted.lines] == [
    (r["fact_id"], r["adjusted"]) for r in proposed.lines
  ]
  with pytest.raises(StandardizeError, match="not an adjustment standing"):
    _adjust(tenant, result.report_id, accept="fact_nothing")
  # The first acceptance is kept.
  again = _plain(
    adjust_report(
      tenant,
      AdjustReportRequest(report_id=result.report_id, accept=proposed.adjustment_id),
      "usr_other",
    )
  )
  assert again.adjustments[0]["accepted_by"] == "usr_analyst"


def test_reading_what_stands_writes_nothing(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  result = _standardize(tenant, received, _map(tenant, taxonomy_id).mapping_id)

  def views() -> int:
    return sum(
      1
      for s in tenant.execute(
        select(Structure).where(Structure.taxonomy_id == taxonomy_id)
      ).scalars()
      if (s.metadata_ or {}).get("kind") == "adjusted_view"
    )

  nothing = _adjust(tenant, result.report_id)
  assert (nothing.scenario_id, nothing.lines, nothing.adjustments) == (None, [], [])
  assert views() == 0

  made = _adjust(
    tenant, result.report_id, element="fw:Costs", amount=-100, reason="One-off"
  )
  read = _adjust(tenant, result.report_id)
  assert views() == 1
  assert [(r["fact_id"], r["adjusted"]) for r in read.lines] == [
    (r["fact_id"], r["adjusted"]) for r in made.lines
  ]
  assert read.not_applied == []


def test_an_adjustment_replaces_one_on_its_own_line_only(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  result = _standardize(tenant, received, _map(tenant, taxonomy_id).mapping_id)
  first = _adjust(
    tenant, result.report_id, element="fw:Costs", amount=-100, reason="One-off"
  )
  with pytest.raises(StandardizeError, match="replaces one on its own line"):
    _adjust(
      tenant,
      result.report_id,
      element="fw:Revenue",
      amount=5,
      reason="Another line",
      supersedes=first.adjustment_id,
    )


def test_a_line_on_two_statements_is_adjusted_once(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant, twice=True)
  result = _standardize(tenant, received, _map(tenant, taxonomy_id).mapping_id)
  for _ in range(2):
    moved = _adjust(
      tenant, result.report_id, element="fw:Costs", amount=-100, reason="One-off"
    )
  # Two adjustments stand, and each line and total moves once.
  assert [(r["element"], r["adjusted"]) for r in moved.lines] == [
    ("fw:Costs", 600.0),
    ("fw:OperatingIncome", 400.0),
  ]
  written = tenant.execute(
    select(Fact)
    .join(FactSet, FactSet.id == Fact.fact_set_id)
    .where(FactSet.scenario_id == moved.scenario_id, FactSet.factset_type == "report")
  ).scalars()
  assert len(list(written)) == 2


def test_an_adjustment_on_a_period_no_longer_stated_is_named_and_cleared(tenant):
  received = _received(tenant, prior=True)
  taxonomy_id, _ = _framework(tenant)
  mapping_id = _map(tenant, taxonomy_id).mapping_id
  result = _standardize(tenant, received, mapping_id, all_periods=True)
  moved = _adjust(
    tenant,
    result.report_id,
    period_end=PRIOR_END,
    element="fw:Costs",
    amount=-40,
    reason="A one-off cost in the earlier year",
  )
  assert moved.lines

  # The same report again, the latest period only.
  again = _standardize(tenant, received, mapping_id)
  assert any("the report no longer states it" in w for w in again.warnings)
  left = tenant.execute(
    select(Fact)
    .join(FactSet, FactSet.id == Fact.fact_set_id)
    .where(
      FactSet.scenario_id == moved.scenario_id,
      FactSet.factset_type.in_(("report", "metric")),
      FactSet.period_end == PRIOR_END,
    )
  ).scalars()
  assert list(left) == []


def test_standardizing_another_year_leaves_an_adjusted_year_as_it_was(tenant):
  """Adjustments belong to the company and the period. A report for another
  year does not state that period, and another report still does."""
  earlier = _year(tenant, 2025)
  taxonomy_id, _ = _framework(tenant)
  mapping_id = _map(tenant, taxonomy_id).mapping_id
  first = _standardize(tenant, earlier, mapping_id)
  moved = _adjust(
    tenant, first.report_id, element="fw:Costs", amount=-40, reason="One-off"
  )
  assert moved.metrics

  later = _standardize(tenant, _year(tenant, 2026, scale=2.0), mapping_id)

  assert later.warnings == []
  read = _adjust(tenant, first.report_id)

  def figures(metrics):
    return [(m["element"], m["reported"], m["adjusted"]) for m in metrics]

  assert figures(read.metrics) == figures(moved.metrics)
  assert [(r["element"], r["adjusted"]) for r in read.lines] == [
    (r["element"], r["adjusted"]) for r in moved.lines
  ]
  assert all(r["fact_id"] for r in read.lines)

  # And the other way round: the earlier year standardized again leaves the
  # later year's adjusted view.
  second = _adjust(
    tenant, later.report_id, element="fw:Costs", amount=-10, reason="One-off"
  )
  again = _standardize(tenant, earlier, mapping_id)
  assert again.warnings == []
  assert figures(_adjust(tenant, later.report_id).metrics) == figures(second.metrics)


def test_a_line_part_stated_in_a_statement_the_period_lacks_is_not_available(
  tenant, monkeypatch
):
  """The prior year states its income statement and no balance sheet, but one
  term of a two-term balance line is there (opening cash). The line is not
  the sum of the part that happens to be stated."""
  import sys

  build = build_report

  def with_opening_cash(rows):
    rows.facts.append(
      FactRow(
        concept="co:Cash",
        value=120,
        end=PRIOR_END,
        unit="EUR",
        decimals=0,
        source="report.pdf#page=6",
      )
    )
    return build(rows)

  monkeypatch.setattr(sys.modules[__name__], "build_report", with_opening_cash)
  received = _received(tenant, prior=True)
  taxonomy_id, _ = _framework(tenant)
  rules = _rules(
    **{
      "fw:Cash": {"terms": [{"element": "co:Cash"}, {"element": "co:Stock"}]},
      "fw:OtherAssets": {"absent": "none"},
    }
  )
  mapping_id = _map(tenant, taxonomy_id, rules).mapping_id

  out = _standardize(
    tenant, received, mapping_id, all_periods=True, store_with_failures=True
  )

  # The year the balance sheet is stated for has the whole line.
  assert next(r["value"] for r in out.lines if r["element"] == "fw:Cash") == 500
  (prior,) = out.periods
  line = next(r for r in prior["lines"] if r["element"] == "fw:Cash")
  assert (line["value"], line["status"]) == (None, "not stated")
  stored = tenant.execute(
    select(Element.qname)
    .join(Fact, Fact.element_id == Element.id)
    .join(FactSet, FactSet.id == Fact.fact_set_id)
    .where(FactSet.report_id == out.report_id, Fact.period_end == PRIOR_END)
  ).scalars()
  assert "fw:Cash" not in set(stored)


def test_a_total_with_a_term_on_another_statement_is_stored(tenant):
  """EBITDA sits on the income statement and adds depreciation, which is
  listed on the cash flow statement only. What a dry run shows is stored."""
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant, ebitda=True)
  rules = _rules(
    **{
      "fw:Depreciation": {"terms": [{"element": "co:Admin", "weight": -1}]},
      "fw:Costs": {
        "terms": [
          {"element": "co:CostOfSales", "weight": -1},
          {"element": "co:Selling", "weight": -1},
        ]
      },
    }
  )
  mapping_id = _map(tenant, taxonomy_id, rules).mapping_id

  dry = _standardize(tenant, received, mapping_id, dry_run=True)
  shown = next(r["value"] for r in dry.lines if r["element"] == "fw:EBITDA")
  out = _standardize(tenant, received, mapping_id, store_with_failures=True)

  assert out.report_id
  facts = _facts(tenant, out.report_id)
  assert float(facts["fw:EBITDA"].value) == shown == 300
  # The trail still names both terms.
  assert len(facts["fw:EBITDA"].provenance["source_fact_ids"]) == 2


def test_a_standardized_report_says_when_its_source_is_gone(tenant):
  from robosystems.operations.roboinvestor.commands.reports import standardized_from
  from robosystems.operations.roboinvestor.reads import standardization as reads

  source = _year(tenant, 2026)
  taxonomy_id, _ = _framework(tenant)
  mapping_id = _map(tenant, taxonomy_id).mapping_id
  made = _standardize(tenant, source, mapping_id)
  assert reads.get_standardization(tenant, made.report_id).source_missing is False

  # The company restates: the same period and kind, loaded again.
  again = _year(tenant, 2026, scale=3.0)

  assert again != source and tenant.get(Report, source) is None
  assert standardized_from(tenant, [source]) == [made.report_id]
  assert standardized_from(tenant, []) == []
  record = reads.get_standardization(tenant, made.report_id)
  assert (record.source_report_id, record.source_missing) == (source, True)
  # Standardized again from the new report, it is current.
  fresh = _standardize(tenant, again, mapping_id)
  assert reads.get_standardization(tenant, fresh.report_id).source_missing is False


def _adjusted_view(session, end: date) -> list[tuple[str, float, list[str], dict]]:
  """The adjusted values stored for a period: element, value, the facts each
  names as its source, and its set's metadata."""
  rows = session.execute(
    select(Fact, Element.qname, FactSet.metadata_)
    .join(Element, Element.id == Fact.element_id)
    .join(FactSet, FactSet.id == Fact.fact_set_id)
    .where(
      FactSet.scenario_id.is_not(None),
      FactSet.factset_type == "report",
      Fact.period_end == end,
    )
  ).all()
  return [
    (q, float(f.value), (f.provenance or {}).get("source_fact_ids") or [], m or {})
    for f, q, m in rows
  ]


def _reported_metrics(
  session, end: date, adjusted: bool = False
) -> dict[str, tuple[float, list[bool]]]:
  """Each reported metric of a period (or each adjusted one) with whether
  each source it names is still a fact."""
  rows = session.execute(
    select(Fact, Element.qname)
    .join(Element, Element.id == Fact.element_id)
    .join(FactSet, FactSet.id == Fact.fact_set_id)
    .where(
      FactSet.factset_type == "metric",
      FactSet.scenario_id.is_not(None) if adjusted else FactSet.scenario_id.is_(None),
      Fact.period_end == end,
      Fact.value.is_not(None),
    )
  ).all()
  live = {str(i) for i in session.execute(select(Fact.id)).scalars()}
  return {
    q: (
      round(float(f.value), 6),
      [s in live for s in (f.provenance or {}).get("source_fact_ids", [])],
    )
    for f, q in rows
  }


def test_an_adjusted_year_is_rebuilt_on_the_report_that_still_states_it(tenant):
  """2025 is stated by its own report and by the next year's comparative
  column, and its adjusted view is built on the later report. That report is
  then standardized again without the column: the view stands on the report
  that still states 2025, not on values that are gone."""
  earlier = _year(tenant, 2025)
  taxonomy_id, _ = _framework(tenant)
  mapping_id = _map(tenant, taxonomy_id).mapping_id
  first = _standardize(tenant, earlier, mapping_id)
  later = _received(tenant, prior=True)
  both = _standardize(tenant, later, mapping_id, all_periods=True)
  _adjust(
    tenant,
    both.report_id,
    period_end=PRIOR_END,
    element="fw:Costs",
    amount=-40,
    reason="One-off",
  )

  again = _standardize(tenant, later, mapping_id)

  assert again.warnings == []
  tenant.expire_all()
  held = _adjusted_view(tenant, PRIOR_END)
  live = {str(i) for i in tenant.execute(select(Fact.id)).scalars()}
  read = _adjust(tenant, first.report_id, period_end=PRIOR_END)
  stored = {q: v for q, v, _, _ in held}
  assert read.lines and all(stored[r["element"]] == r["adjusted"] for r in read.lines)
  assert stored["fw:Costs"] == 760
  assert all(sources and sources[0] in live for _, _, sources, _ in held)
  assert {m["report_id"] for _, _, _, m in held} == {first.report_id}


def test_adjusted_metrics_follow_when_the_view_itself_is_left_alone(tenant):
  """2025's adjusted view stands on its own report while the next year's
  comparative column also states 2025, so its adjusted metrics read that
  column for what was not adjusted. The column is then dropped: the lines
  stay, and the metrics are computed again over what still stands."""
  earlier = _year(tenant, 2025)
  taxonomy_id, _ = _framework(tenant)
  mapping_id = _map(tenant, taxonomy_id).mapping_id
  first = _standardize(tenant, earlier, mapping_id)
  later = _received(tenant, prior=True)
  _standardize(tenant, later, mapping_id, all_periods=True)
  _adjust(
    tenant,
    first.report_id,
    period_end=PRIOR_END,
    element="fw:Costs",
    amount=-40,
    reason="One-off",
  )

  _standardize(tenant, later, mapping_id)

  tenant.expire_all()
  # The one report stating 2025: adjusted operating income 240 on revenue 1000.
  assert _reported_metrics(tenant, PRIOR_END, adjusted=True)["fw:Margin"] == (
    0.24,
    [True, True],
  )


def test_a_years_metrics_follow_the_report_that_still_states_it(tenant):
  """No adjustment. 2025's metrics are computed over the later report's
  comparative column; when that column is dropped they are computed again
  over the report that still states the year."""
  earlier = _year(tenant, 2025)
  taxonomy_id, _ = _framework(tenant)
  mapping_id = _map(tenant, taxonomy_id).mapping_id
  _standardize(tenant, earlier, mapping_id)
  assert _reported_metrics(tenant, PRIOR_END)["fw:Leverage"][0] == 0.5
  later = _received(tenant, prior=True)
  _standardize(tenant, later, mapping_id, all_periods=True)

  _standardize(tenant, later, mapping_id)

  tenant.expire_all()
  after = _reported_metrics(tenant, PRIOR_END)
  assert after["fw:Leverage"] == (0.5, [True, True])
  assert all(after["fw:Margin"][1])


def test_metrics_for_a_period_no_longer_stated_go_with_it(tenant):
  received = _received(tenant, prior=True)
  taxonomy_id, metric_block = _framework(tenant)
  mapping_id = _map(tenant, taxonomy_id).mapping_id

  def metric_ends() -> set[date]:
    return set(
      tenant.execute(
        select(FactSet.period_end)
        .join(Fact, Fact.fact_set_id == FactSet.id)
        .where(FactSet.structure_id == metric_block, FactSet.scenario_id.is_(None))
      ).scalars()
    )

  _standardize(tenant, received, mapping_id, all_periods=True)
  assert metric_ends() == {PRIOR_END, END}

  # The same report again, the latest period only.
  _standardize(tenant, received, mapping_id)
  assert metric_ends() == {END}


# ── reads ────────────────────────────────────────────────────────────────


def test_the_reads_return_what_the_operations_left(tenant):
  from robosystems.operations.roboinvestor.reads import standardization as reads

  received = _received(tenant, operating_profit=210)
  taxonomy_id, _ = _framework(tenant)
  mapping = _map(tenant, taxonomy_id)
  result = _standardize(tenant, received, mapping.mapping_id, store_with_failures=True)
  _adjust(tenant, result.report_id, element="fw:Costs", amount=-100, reason="One-off")
  _dispose(
    tenant,
    received,
    total="co:OperatingProfit",
    category="rounding",
    reason="Looked at.",
  )

  (framework,) = reads.list_frameworks(tenant).frameworks
  assert (framework.id, framework.name) == (taxonomy_id, "House framework 1")
  assert [(s.name, s.block_type, s.element_count) for s in framework.statements] == [
    ("Income", "income_statement", 3),
    ("Balance", "balance_sheet", 5),
  ]
  assert [(b.name, b.element_count) for b in framework.metric_blocks] == [
    ("Measures", 2)
  ]
  assert (framework.line_count, framework.total_count, framework.mapping_count) == (
    6,
    2,
    1,
  )

  (listed,) = reads.list_report_mappings(tenant).mappings
  assert (listed.mapping_id, listed.entity_name, listed.status, listed.rule_count) == (
    mapping.mapping_id,
    "Northgate Provisions Example",
    "draft",
    6,
  )
  assert reads.list_report_mappings(tenant, entity_id="ent_other").mappings == []
  # The mapping names the report standardized with it.
  assert [
    (r.report_id, r.source_report_id, r.period_end, r.mapping_version)
    for r in listed.standardized_reports
  ] == [(result.report_id, received, END, 1)]

  sheet = reads.get_report_mapping(tenant, mapping.mapping_id, received, "usr_1", GRAPH)
  assert sheet.periods == [END.isoformat()]
  assert [p.period_end for p in sheet.by_period] == [END.isoformat()]

  record = reads.get_standardization(tenant, result.report_id)
  assert record is not None
  assert (record.source_report_id, record.mapping_id, record.mapping_status) == (
    received,
    mapping.mapping_id,
    "draft",
  )
  assert [c.check for c in record.checks if not c.ok] == ["tie-back"]
  assert record.coverage
  # A received report is not a standardized one.
  assert reads.get_standardization(tenant, received) is None

  adjusted = reads.get_adjusted_report(tenant, result.report_id, None, "usr_1")
  assert [(r.element, r.adjusted) for r in adjusted.lines] == [
    ("fw:Costs", 700.0),
    ("fw:OperatingIncome", 300.0),
  ]
  assert {m.element for m in adjusted.metrics} == {"fw:Margin", "fw:Leverage"}

  failing = reads.get_check_dispositions(tenant, received, "usr_1")
  assert (failing.failing, failing.disposed) == (1, 1)
  assert failing.checks[0].disposition is not None


def test_a_mapping_nothing_was_standardized_with_lists_no_report(tenant):
  from robosystems.operations.roboinvestor.reads import standardization as reads

  _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  _map(tenant, taxonomy_id)

  (listed,) = reads.list_report_mappings(tenant).mappings
  assert listed.standardized_reports == []


def test_a_report_on_no_company_here_has_no_dispositions_to_read(tenant):
  """A report shared in from another graph is on no entity of this one: the
  read answers with nothing, where recording a disposition is refused."""
  from robosystems.operations.roboinvestor.commands.dispositions import (
    DispositionError,
  )
  from robosystems.operations.roboinvestor.reads import standardization as reads

  received = _received(tenant, operating_profit=210)
  report = tenant.get(Report, received)
  report.entity_id = None
  tenant.flush()

  assert reads.get_check_dispositions(tenant, received, "usr_1") is None
  with pytest.raises(DispositionError):
    _dispose(
      tenant, received, total="co:OperatingProfit", category="rounding", reason="x"
    )
  with pytest.raises(DispositionError):
    reads.get_check_dispositions(tenant, "rpt_missing", "usr_1")


def test_the_reads_write_nothing(tenant):
  from robosystems.operations.roboinvestor.reads import standardization as reads

  received = _received(tenant, operating_profit=210, prior=True)
  taxonomy_id, _ = _framework(tenant)
  mapping = _map(tenant, taxonomy_id)
  result = _standardize(
    tenant, received, mapping.mapping_id, all_periods=True, store_with_failures=True
  )
  _adjust(tenant, result.report_id, element="fw:Costs", amount=-100, reason="One-off")
  tenant.flush()

  def rows() -> tuple[int, int, int]:
    count = "SELECT count(*) FROM {}"
    return tuple(
      tenant.execute(text(count.format(table))).scalar_one()
      for table in ("facts", "fact_sets", "structures")
    )

  before = rows()
  reads.list_frameworks(tenant)
  reads.list_report_mappings(tenant)
  reads.get_report_mapping(tenant, mapping.mapping_id, received, "usr_1", GRAPH)
  record = reads.get_standardization(tenant, result.report_id)
  reads.get_adjusted_report(tenant, result.report_id, None, "usr_1")
  reads.get_adjusted_report(tenant, result.report_id, PRIOR_END, "usr_1")
  reads.get_check_dispositions(tenant, received, "usr_1")
  assert not tenant.new and not tenant.dirty and not tenant.deleted
  tenant.flush()
  assert rows() == before
  # An earlier period's checks come back from the stored record.
  assert record is not None
  (earlier,) = record.earlier_periods
  assert earlier.period_end == PRIOR_END
  assert [c.check for c in earlier.checks] == ["no double count", "tie-back"]


# ── a framework in use ───────────────────────────────────────────────────────


def _delete_framework(session, taxonomy_id: str, cascade_facts: bool = False):
  return delete_taxonomy_block(
    session,
    DeleteTaxonomyBlockRequest(
      taxonomy_id=taxonomy_id, cascade_facts=cascade_facts, reason="No longer used"
    ),
    "usr_1",
  )


def test_a_framework_nothing_was_standardized_into_goes_with_its_mappings(tenant):
  _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  mapping_id = _map(tenant, taxonomy_id).mapping_id
  _delete_framework(tenant, taxonomy_id)
  tenant.flush()
  assert tenant.get(Structure, mapping_id) is None


def test_a_framework_a_report_was_standardized_into_is_not_deleted(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  result = _standardize(tenant, received, _map(tenant, taxonomy_id).mapping_id)
  _adjust(
    tenant,
    result.report_id,
    period_end=END,
    element="fw:Costs",
    amount=-40,
    reason="A one-off cost",
  )
  for cascade_facts in (False, True):
    with pytest.raises(ValueError, match="clear"):
      _delete_framework(tenant, taxonomy_id, cascade_facts=cascade_facts)
  assert tenant.get(Report, result.report_id) is not None


# ── what a read holds ────────────────────────────────────────────────────


@contextmanager
def _row_objects(*kinds):
  """The row objects of these kinds that the session builds meanwhile."""
  built: list[str] = []

  def record(target, _context) -> None:
    built.append(type(target).__name__)

  for kind in kinds:
    event.listen(kind, "load", record)
  try:
    yield built
  finally:
    for kind in kinds:
      event.remove(kind, "load", record)


@contextmanager
def _statements():
  """The SQL sent meanwhile."""
  sent: list[str] = []

  def record(_conn, _cursor, statement, *_rest) -> None:
    sent.append(statement)

  event.listen(Engine, "before_cursor_execute", record)
  try:
    yield sent
  finally:
    event.remove(Engine, "before_cursor_execute", record)


def _stated_sets(session, report_id: str) -> list[str]:
  return list(
    session.execute(
      select(FactSet.id).where(
        FactSet.report_id == report_id, FactSet.structure_id.is_not(None)
      )
    ).scalars()
  )


def test_a_read_builds_no_row_object_for_what_grows_with_a_report_or_a_framework(
  tenant,
):
  received = _received(tenant, prior=True)
  taxonomy_id, _ = _framework(tenant)
  mapping = _map(tenant, taxonomy_id)
  tenant.flush()
  tenant.expunge_all()
  with _row_objects(Fact, Element, Association, Structure) as built:
    with _statements() as sent:
      result = _standardize(tenant, received, mapping.mapping_id, dry_run=True)
      sheet = preview_report_mapping(
        tenant,
        PreviewReportMappingRequest(mapping_id=mapping.mapping_id, report_id=received),
        "usr_1",
        GRAPH,
      )
  assert result.lines and sheet.rules
  # The mapping is the one row each of the two reads takes whole; not a
  # section, a statement, a value, an element or a relationship.
  assert built == ["Structure", "Structure"]
  # An element's text is read for the element, never joined onto the rows of
  # its values or its relationships, where it would be read once for each.
  texts = ("elements.qname", "elements.name", "elements.description")
  joined = [
    sql
    for sql in sent
    if " JOIN " in sql and any(t in sql.split("FROM")[0] for t in texts)
  ]
  assert joined == []


def test_a_name_is_read_once_for_its_concept_and_to_a_length(tenant):
  received = _received(tenant, prior=True)
  taxonomy_id, _ = _framework(tenant)
  mapping = _map(tenant, taxonomy_id)
  # Text as long as its owner cared to make it, on a line stated twice.
  tenant.execute(
    update(Element).where(Element.qname == "co:Sales").values(name="s" * 50_000)
  )
  tenant.execute(
    update(Element)
    .where(Element.qname == "fw:Revenue")
    .values(name="r" * 50_000, description="d" * 50_000)
  )
  tenant.flush()
  cut = standardize.MAX_NAME_LENGTH
  sales = [
    name
    for _, qname, name in standardize._stated(tenant, _stated_sets(tenant, received))
    if qname == "co:Sales"
  ]
  assert len(sales) > 1
  assert all(name is sales[0] for name in sales)
  assert sales[0] == "s" * cut
  result = _standardize(tenant, received, mapping.mapping_id, dry_run=True)
  assert next(x for x in result.lines if x["element"] == "fw:Revenue")["name"] == (
    "r" * cut
  )
  sheet = _plain(
    preview_report_mapping(
      tenant,
      PreviewReportMappingRequest(mapping_id=mapping.mapping_id, report_id=received),
      "usr_1",
      GRAPH,
    )
  )
  assert next(r for r in sheet.rules if r["target"] == "fw:Revenue")["name"] == (
    "r" * cut
  )
  terms = [t for rule in sheet.rules for t in rule["terms"]]
  assert next(t for t in terms if t["element"] == "co:Sales")["name"] == "s" * cut
  revenue = standardize._target(tenant, tenant.get(Taxonomy, taxonomy_id)).elements[
    "fw:Revenue"
  ]
  assert revenue.description == "d" * standardize.MAX_DESCRIPTION_LENGTH
  # The framework's own text is as it was written.
  assert (
    tenant.execute(
      select(Element.name).where(Element.qname == "fw:Revenue")
    ).scalar_one()
    == "r" * 50_000
  )


def test_a_unit_or_a_precision_past_a_length_is_read_as_not_given(tenant):
  received = _received(tenant)
  sets = _stated_sets(tenant, received)
  sales = tenant.execute(
    select(Fact.id)
    .join(Element, Element.id == Fact.element_id)
    .where(Fact.fact_set_id.in_(sets), Element.qname == "co:Sales")
  ).scalar_one()
  tenant.execute(
    update(Fact).where(Fact.id == sales).values(unit="U" * 5_000, decimals="9" * 5_000)
  )
  tenant.flush()
  cut = standardize.MAX_UNIT_LENGTH

  def read():
    rows = standardize._stated(tenant, sets)
    # In the order of the values' ids, the same on every read.
    assert [fact.id for fact, _, _ in rows] == sorted(fact.id for fact, _, _ in rows)
    return next(fact for fact, qname, _ in rows if qname == "co:Sales")

  # Longer than any real unit or precision: read as not given, never cut to
  # something that could pass for another.
  fact = read()
  assert (fact.id, fact.unit, fact.decimals) == (sales, None, None)
  assert float(fact.value) == 1000
  tenant.execute(
    update(Fact).where(Fact.id == sales).values(unit="U" * cut, decimals="9" * cut)
  )
  tenant.flush()
  fact = read()
  assert (fact.unit, fact.decimals) == ("U" * cut, "9" * cut)
  # A value that is text has no amount, and is not one a mapping reads.
  tenant.execute(
    update(Fact)
    .where(Fact.id == sales)
    .values(
      value=None,
      string_value="a note",
      fact_type="Nonnumeric",
      unit=None,
      decimals=None,
    )
  )
  tenant.flush()
  assert sales not in {fact.id for fact, _, _ in standardize._stated(tenant, sets)}


def test_a_preview_with_a_report_reads_the_framework_once(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  mapping = _map(tenant, taxonomy_id)
  with patch.object(standardize, "_target", wraps=standardize._target) as read:
    with patch("robosystems.operations.roboinvestor.commands.review._target", read):
      sheet = preview_report_mapping(
        tenant,
        PreviewReportMappingRequest(mapping_id=mapping.mapping_id, report_id=received),
        "usr_1",
        GRAPH,
      )
  assert sheet.periods
  assert read.call_count == 1


def test_a_framework_read_for_another_mapping_is_not_used(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  mapping = _map(tenant, taxonomy_id)
  expected = _standardize(tenant, received, mapping.mapping_id, dry_run=True)
  another = standardize._Target(taxonomy=SimpleNamespace(id="tax_another"))
  result = standardize_report(
    tenant,
    StandardizeReportRequest(
      report_id=received, mapping_id=mapping.mapping_id, stated_in=1, dry_run=True
    ),
    "usr_1",
    GRAPH,
    target=another,
  )
  assert result.model_dump()["lines"] == expected.lines
  assert expected.lines


def test_a_total_that_does_not_foot_and_the_unit_asked_for_reach_the_read(tenant):
  # Operating profit is printed 10 under its terms, so the report's own total
  # does not foot; the mapping ties to it.
  received = _received(tenant, operating_profit=190)
  taxonomy_id, _ = _framework(tenant)
  mapping = _map(tenant, taxonomy_id)
  result = _standardize(tenant, received, mapping.mapping_id, dry_run=True)
  assert (
    "co:OperatingProfit does not foot in the report as received; it is what a "
    "total here ties to"
  ) in result.warnings
  # The report is in euros: asked for in dollars, it states nothing.
  with pytest.raises(StandardizeError, match="states no value in USD"):
    _standardize(tenant, received, mapping.mapping_id, dry_run=True, unit="USD")


def test_a_line_stated_twice_is_read_from_the_value_with_the_first_id(tenant):
  received = _received(tenant)
  taxonomy_id, _ = _framework(tenant)
  mapping = _map(tenant, taxonomy_id)
  sales = tenant.execute(
    select(Fact)
    .join(Element, Element.id == Fact.element_id)
    .where(
      Fact.fact_set_id.in_(_stated_sets(tenant, received)),
      Element.qname == "co:Sales",
    )
  ).scalar_one()
  # The same line for the same period at another amount, written last and
  # with the id that sorts first: the read's order is the id's, not the
  # table's, so it is the same value on every read and in the sheet.
  columns = {a.key: getattr(sales, a.key) for a in inspect(Fact).mapper.column_attrs}
  tenant.add(Fact(**{**columns, "id": "fact_" + "0" * 26, "value": 1234.0}))
  tenant.flush()
  result = _standardize(tenant, received, mapping.mapping_id, dry_run=True)
  assert next(x for x in result.lines if x["element"] == "fw:Revenue")["value"] == 1234
  sheet = _plain(
    preview_report_mapping(
      tenant,
      PreviewReportMappingRequest(mapping_id=mapping.mapping_id, report_id=received),
      "usr_1",
      GRAPH,
    )
  )
  revenue = next(r for r in sheet.rules if r["target"] == "fw:Revenue")
  at = END.isoformat()
  assert revenue["values"][at] == 1234
  assert next(t for t in revenue["terms"] if t["element"] == "co:Sales")["values"] == {
    at: 1234
  }


# A framework that is an rs-gaap reporting style: code places the report's
# lines, and the mapping holds only fixes.

US_GAAP = "us-gaap"


def _style_framework(session) -> str:
  from benchmarks.investor.fixture import style_block

  block = style_block("CorporateFiler")
  return create_taxonomy_block(
    session, CreateTaxonomyBlockRequest.model_validate(block), "usr_1"
  ).id


def _filed(session):
  """A balance sheet in standard names, with one line of the company's own
  among the current assets. Returns the report's id and its model."""
  stocks = {
    "us-gaap:CashAndCashEquivalentsAtCarryingValue": 250,
    "co:DepositsWithSuppliers": 50,
    "us-gaap:InventoryNet": 200,
    "us-gaap:AssetsCurrent": 500,
    "us-gaap:Assets": 500,
    "us-gaap:LongTermDebtNoncurrent": 100,
    "us-gaap:Liabilities": 100,
    "us-gaap:StockholdersEquity": 400,
    "us-gaap:LiabilitiesAndStockholdersEquity": 500,
  }

  def line(concept: str, parent: str | None = None) -> LineRow:
    return LineRow(concept=concept, parent=parent, weight=1 if parent else None)

  model = build_report(
    ReportRows(
      report_id="northgate-filed-2026",
      entity=EntityRow(identifier="northgate", name="Northgate Provisions Example"),
      reporting_style="authored-package",
      period_end=END,
      form="Annual report",
      namespaces={
        "co": "https://example.com/northgate",
        US_GAAP: "http://fasb.org/us-gaap/2026",
      },
      concepts=[
        ConceptRow(qname=q, label=q.split(":")[1], period_type="instant")
        for q in stocks
      ]
      + [ConceptRow(qname="co:BalanceHead", label="Balance sheet", abstract=True)],
      sections=[
        SectionRow(
          name="Balance sheet",
          block_type="balance_sheet",
          head="co:BalanceHead",
          lines=[
            line(
              "us-gaap:CashAndCashEquivalentsAtCarryingValue", "us-gaap:AssetsCurrent"
            ),
            line("co:DepositsWithSuppliers", "us-gaap:AssetsCurrent"),
            line("us-gaap:InventoryNet", "us-gaap:AssetsCurrent"),
            line("us-gaap:AssetsCurrent", "us-gaap:Assets"),
            line("us-gaap:Assets"),
            line("us-gaap:LongTermDebtNoncurrent", "us-gaap:Liabilities"),
            line("us-gaap:Liabilities", "us-gaap:LiabilitiesAndStockholdersEquity"),
            line(
              "us-gaap:StockholdersEquity", "us-gaap:LiabilitiesAndStockholdersEquity"
            ),
            line("us-gaap:LiabilitiesAndStockholdersEquity"),
          ],
        )
      ],
      facts=[
        FactRow(concept=q, value=v, end=END, unit="USD", decimals=0, source="filed.htm")
        for q, v in stocks.items()
      ],
    )
  )
  report_id = import_report(
    session, GRAPH, holon_text=to_holon(model), entity_id=ISSUER, created_by="usr_1"
  ).report_id
  return report_id, model


def _style_map(session, taxonomy_id: str, **more):
  return set_report_mapping(
    session,
    SetReportMappingRequest.model_validate(
      {"entity_id": ISSUER, "target_taxonomy_id": taxonomy_id, **more}
    ),
    "usr_1",
  )


_MODEL = (
  "robosystems.operations.roboledger.views.information_blocks.tenant_report_model"
)


def test_a_report_is_placed_into_a_reporting_style_by_code(tenant):
  taxonomy_id = _style_framework(tenant)
  report_id, model = _filed(tenant)
  mapping = _style_map(tenant, taxonomy_id)
  assert (mapping.rule_count, mapping.arc_count) == (0, 0)
  with patch(_MODEL, return_value=model):
    result = _standardize(tenant, report_id, mapping.mapping_id)
  assert result.problems == [] and result.left == []
  assert [c for c in result.checks if not c["ok"]] == []
  facts = {q: float(f.value) for q, f in _facts(tenant, result.report_id).items()}
  assert facts["fs:CashAndCashEquivalentsAtCarryingValue"] == 250
  assert facts["fs:InventoryNet"] == 200
  # A line of the company's own goes to the row for what its total's named
  # rows do not take.
  assert facts["fs:OtherAssetsCurrent"] == 50
  assert facts["fs:AssetsCurrent"] == 500 and facts["fs:Assets"] == 500
  assert facts["fs:LiabilitiesAndStockholdersEquity"] == 500
  cash = _facts(tenant, result.report_id)[
    "fs:CashAndCashEquivalentsAtCarryingValue"
  ].provenance
  assert cash["source_concepts"] == ["us-gaap:CashAndCashEquivalentsAtCarryingValue"]


@pytest.mark.parametrize("move", ["is", "answered"])
def test_a_fix_moves_a_line_to_the_row_it_names(tenant, move):
  taxonomy_id = _style_framework(tenant)
  report_id, model = _filed(tenant)
  mapping = _style_map(
    tenant,
    taxonomy_id,
    fixes=[
      {
        "statement": "balance",
        "line": "co:DepositsWithSuppliers",
        "move": move,
        "row": "fs:PrepaidExpenseCurrent",
      }
    ],
  )
  with patch(_MODEL, return_value=model):
    result = _standardize(tenant, report_id, mapping.mapping_id)
  facts = {q: float(f.value) for q, f in _facts(tenant, result.report_id).items()}
  assert facts["fs:PrepaidExpenseCurrent"] == 50
  assert "fs:OtherAssetsCurrent" not in facts
  assert facts["fs:AssetsCurrent"] == 500


def test_a_style_takes_fixes_and_a_firms_framework_takes_rules(tenant):
  style_id = _style_framework(tenant)
  with pytest.raises(StandardizeError, match="reporting style"):
    _style_map(tenant, style_id, rules=_rules())
  with pytest.raises(StandardizeError, match="not a row"):
    _style_map(
      tenant,
      style_id,
      fixes=[{"statement": "balance", "line": "co:X", "move": "is", "row": "fs:Nope"}],
    )
  firm_id, _ = _framework(tenant)
  with pytest.raises(StandardizeError, match="at least one rule"):
    _style_map(tenant, firm_id)
  with pytest.raises(StandardizeError, match="takes no fixes"):
    _style_map(
      tenant,
      firm_id,
      rules=_rules(),
      fixes=[{"statement": "balance", "line": "co:Cash", "move": "no value"}],
    )


def test_a_style_loaded_from_another_version_is_refused(tenant):
  taxonomy_id = _style_framework(tenant)
  taxonomy = tenant.get(Taxonomy, taxonomy_id)
  taxonomy.metadata_ = {
    **taxonomy.metadata_,
    "style": {**taxonomy.metadata_["style"], "version": "an-older-one"},
  }
  tenant.flush()
  report_id, model = _filed(tenant)
  mapping = _style_map(tenant, taxonomy_id)
  with (
    patch(_MODEL, return_value=model),
    pytest.raises(StandardizeError, match="load the style again"),
  ):
    _standardize(tenant, report_id, mapping.mapping_id)
