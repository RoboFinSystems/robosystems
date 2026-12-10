"""Standardizing a received report into a framework of the fund's own: the
mapping, the projection and its checks, the stored result and its lineage,
and the framework's metrics over it."""

from __future__ import annotations

from datetime import date
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine, select, text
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
  PreviewReportMappingRequest,
  ReviewReportMappingRequest,
  SetReportMappingRequest,
  StandardizeReportRequest,
)
from robosystems.models.api.information_block import ComputeMetricsRequest
from robosystems.models.api.taxonomy_block import CreateTaxonomyBlockRequest
from robosystems.models.extensions import Element, Fact, FactSet, Report, Structure
from robosystems.models.extensions.entity import Entity
from robosystems.operations.information_block.metrics import cmd_compute_metrics
from robosystems.operations.roboinvestor.commands.review import (
  preview_report_mapping,
  review_report_mapping,
)
from robosystems.operations.roboinvestor.commands.standardize import (
  StandardizeError,
  set_report_mapping,
  standardize_report,
)
from robosystems.operations.roboledger.commands.report_import import import_report
from robosystems.operations.taxonomy_block.commands import create_taxonomy_block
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


def _framework(
  session, identities: list | None = None, twice: bool = False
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
        ],
        "structures": [
          {"name": "Income", "block_type": "income_statement"},
          {"name": "Balance", "block_type": "balance_sheet"},
          {"name": "Measures", "block_type": "metric"},
          *([{"name": "Flows", "block_type": "cash_flow_statement"}] if twice else []),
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


def _standardize(session, report_id: str, mapping_id: str, **more):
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
    result = standardize_report(
      tenant,
      StandardizeReportRequest(report_id=received, mapping_id=mapping_id, **more),
      "usr_1",
      GRAPH,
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


# ── several periods ──────────────────────────────────────────────────────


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


# ── review ───────────────────────────────────────────────────────────────


def test_a_mapping_is_read_whole_then_marked_reviewed_by_a_person(tenant):
  received = _received(tenant, prior=True)
  taxonomy_id, _ = _framework(tenant)
  mapping = _map(tenant, taxonomy_id)

  sheet = preview_report_mapping(
    tenant,
    PreviewReportMappingRequest(
      mapping_id=mapping.mapping_id, report_id=received, stated_in=1
    ),
    "usr_reviewer",
    GRAPH,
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
  assert [c["check"] for c in sheet.checks[END.isoformat()] if not c["ok"]] == []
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
  again = preview_report_mapping(
    tenant, PreviewReportMappingRequest(mapping_id=mapping.mapping_id), "usr_1", GRAPH
  )
  assert (again.status, again.reviewed_by, again.review_note) == (
    "reviewed",
    "usr_reviewer",
    "Selling and admin kept in costs.",
  )
  assert again.periods == []
  # A new version of the mapping starts unreviewed.
  second = _map(tenant, taxonomy_id)
  fresh = preview_report_mapping(
    tenant, PreviewReportMappingRequest(mapping_id=second.mapping_id), "usr_1", GRAPH
  )
  assert (fresh.version, fresh.status, fresh.reviewed_by) == (2, "draft", None)
