"""A report arrives as a holon and lands as rows, in the database.

Runs against the real extensions database with a provisioned throwaway
tenant, so the library, the reporting-extension command and every constraint
are the real ones. The holon is written by xbrlkit from rows, the way the
rows door will write it.
"""

from __future__ import annotations

import json
from datetime import date
from unittest.mock import patch

import pytest
from sqlalchemy import create_engine, func, select, text
from sqlalchemy.exc import OperationalError
from xbrlkit.author import (
  ConceptRow,
  EntityRow,
  FactRow,
  LineRow,
  ReportRows,
  SectionRow,
  SumRow,
  build_report,
)
from xbrlkit.serialize import to_holon

from robosystems.config import env
from robosystems.db.extensions import extensions_session
from robosystems.models.extensions import (
  Association,
  Element,
  Fact,
  Report,
  Rule,
  Structure,
  Taxonomy,
  VerificationResult,
)
from robosystems.models.extensions.dimension import Dimension
from robosystems.models.extensions.entity import Entity
from robosystems.models.extensions.roboledger.dimension_junctions import (
  fact_dimensions,
)
from robosystems.models.extensions.roboledger.fact_set import FactSet
from robosystems.operations.roboledger.commands.report_import import (
  ReportImportEntityNotFoundError,
  ReportImportRefusedError,
  _total_rules,
  import_report,
  remove_unused_concepts,
)
from robosystems.operations.roboledger.commands.reports import delete_report
from robosystems.operations.roboledger.reads.dimensions import list_dimensions
from robosystems.operations.roboledger.reports.calc_dag import (
  load_rs_gaap_calculations,
)
from tests.tenant_schema import claim_provisioned_schema, release_tenant_schema

pytestmark = pytest.mark.integration

GRAPH = "kgdddddddddddddddd71"
ISSUER = "ent_issuer_acme"
OCT = date(2026, 10, 31)
OCT_1 = date(2026, 10, 1)
_S3 = "robosystems.operations.roboledger.commands.report_import.S3Client"
_DELETE_ARTIFACTS = (
  "robosystems.operations.roboledger.commands.reports.delete_report_artifacts"
)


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
    with (
      patch(_S3) as s3,
      patch(_DELETE_ARTIFACTS) as delete_artifacts,
      extensions_session(GRAPH) as session,
    ):
      s3.return_value.upload_string.return_value = True
      session.add(
        Entity(
          id=ISSUER,
          name="Acme Co",
          source="linked",
          is_parent=False,
          status="active",
          created_by="usr_1",
        )
      )
      session.flush()
      yield {
        "session": session,
        "s3": s3.return_value,
        "delete_artifacts": delete_artifacts,
      }
  finally:
    with db.begin() as conn:
      release_tenant_schema(conn, GRAPH)
    db.dispose()


def _holon(
  *,
  cash: float = 600,
  headcount: float = 42,
  drop_expenses: bool = False,
  net_income_on_kpis: bool = False,
  with_breakdown: bool = False,
):
  """October's package: a balance sheet, an income statement and one KPI the
  library does not have."""

  def money(qname: str, label: str, period: str, balance: str) -> ConceptRow:
    return ConceptRow.model_validate(
      {"qname": qname, "label": label, "period_type": period, "balance": balance}
    )

  def bs(concept: str, value: float, cell: str) -> FactRow:
    return FactRow(
      concept=concept,
      value=value,
      end=OCT,
      unit="USD",
      decimals=0,
      source=f"package.xlsx#sheet=BS&cell={cell}",
    )

  def pl(concept: str, value: float, cell: str) -> FactRow:
    return FactRow(
      concept=concept,
      value=value,
      start=OCT_1,
      end=OCT,
      unit="USD",
      decimals=0,
      source=f"package.xlsx#sheet=PL&cell={cell}",
    )

  facts = [
    bs("rs-gaap:Assets", 1000, "B10"),
    bs("rs-gaap:Cash", cash, "B4"),
    bs("rs-gaap:AccountsReceivableNetCurrent", 400, "B5"),
    bs("rs-gaap:LiabilitiesAndStockholdersEquity", 1000, "B20"),
    bs("rs-gaap:Liabilities", 300, "B14"),
    bs("rs-gaap:StockholdersEquity", 700, "B18"),
    pl("rs-gaap:NetIncomeLoss", 50, "B9"),
    pl("rs-gaap:Revenues", 250, "B3"),
    FactRow(
      concept="kpi:Headcount",
      value=headcount,
      end=OCT,
      unit="pure",
      decimals=0,
      source="package.pdf#page=3",
    ),
  ]
  if not drop_expenses:
    facts.append(pl("rs-gaap:CostsAndExpenses", 200, "B7"))
  if with_breakdown:
    east = bs("rs-gaap:Assets", 700, "D10")
    east.dims = {"kpi:RegionAxis": "kpi:East"}
    facts.append(east)
  model = build_report(
    ReportRows(
      report_id="pkg-acme-2026-10",
      entity=EntityRow(identifier="acme-co", name="Acme Co"),
      reporting_style="authored-package",
      period_end=OCT,
      form="monthly-package",
      attributed_to="package-reader",
      namespaces={"kpi": "https://example.com/taxonomy/kpi/v1/"},
      concepts=[
        ConceptRow(qname="kpi:BalanceSheetHead", label="Balance Sheet", abstract=True),
        *(
          [
            ConceptRow(qname="kpi:RegionAxis", label="Region", abstract=True),
            ConceptRow(qname="kpi:East", label="East", abstract=True),
          ]
          if with_breakdown
          else []
        ),
        money("rs-gaap:Assets", "Total assets", "instant", "debit"),
        money("rs-gaap:Cash", "Cash", "instant", "debit"),
        money(
          "rs-gaap:AccountsReceivableNetCurrent", "Receivables", "instant", "debit"
        ),
        money(
          "rs-gaap:LiabilitiesAndStockholdersEquity",
          "Total liabilities and equity",
          "instant",
          "credit",
        ),
        money("rs-gaap:Liabilities", "Liabilities", "instant", "credit"),
        money("rs-gaap:StockholdersEquity", "Equity", "instant", "credit"),
        money("rs-gaap:NetIncomeLoss", "Net income", "duration", "credit"),
        money("rs-gaap:Revenues", "Revenue", "duration", "credit"),
        money("rs-gaap:CostsAndExpenses", "Expenses", "duration", "debit"),
        ConceptRow(qname="kpi:KpiHead", label="KPIs", abstract=True),
        ConceptRow(
          qname="kpi:Headcount",
          label="Headcount",
          kind="integer",
          period_type="instant",
        ),
      ],
      sections=[
        SectionRow(
          name="Balance Sheet",
          block_type="balance_sheet",
          head="kpi:BalanceSheetHead",
          lines=[
            LineRow(concept="rs-gaap:Assets"),
            LineRow(concept="rs-gaap:Cash", parent="rs-gaap:Assets", weight=1),
            LineRow(
              concept="rs-gaap:AccountsReceivableNetCurrent",
              parent="rs-gaap:Assets",
              weight=1,
            ),
            LineRow(concept="rs-gaap:LiabilitiesAndStockholdersEquity"),
            LineRow(
              concept="rs-gaap:Liabilities",
              parent="rs-gaap:LiabilitiesAndStockholdersEquity",
              weight=1,
            ),
            LineRow(
              concept="rs-gaap:StockholdersEquity",
              parent="rs-gaap:LiabilitiesAndStockholdersEquity",
              weight=1,
            ),
          ],
        ),
        SectionRow(
          name="Income Statement",
          block_type="income_statement",
          lines=[
            LineRow(concept="rs-gaap:NetIncomeLoss"),
            LineRow(
              concept="rs-gaap:Revenues", parent="rs-gaap:NetIncomeLoss", weight=1
            ),
            LineRow(
              concept="rs-gaap:CostsAndExpenses",
              parent="rs-gaap:NetIncomeLoss",
              weight=-1,
            ),
          ],
        ),
        SectionRow(
          name="KPIs",
          head="kpi:KpiHead",
          lines=[LineRow(concept="kpi:Headcount")]
          + ([LineRow(concept="rs-gaap:NetIncomeLoss")] if net_income_on_kpis else []),
        ),
      ],
      facts=facts,
    )
  )
  return to_holon(model)


def _values(session, report_id: str) -> dict[str, float | None]:
  rows = session.execute(
    select(Element.qname, Fact.value)
    .join(Fact, Fact.element_id == Element.id)
    .join(FactSet, FactSet.id == Fact.fact_set_id)
    .where(FactSet.report_id == report_id)
  ).all()
  return {str(qname): value for qname, value in rows}


def test_a_package_lands_as_an_uploaded_report_on_its_entity(tenant):
  session = tenant["session"]
  holon = _holon()
  result = import_report(
    session,
    GRAPH,
    holon_text=holon,
    entity_id=ISSUER,
    created_by="usr_1",
    expected_facts=10,
    require_source=True,
  )

  report = session.get(Report, result.report_id)
  assert (report.origin, report.is_received, report.entity_id) == (
    "uploaded",
    True,
    ISSUER,
  )
  assert (report.generation_status, report.period_end, report.period_type) == (
    "published",
    OCT,
    "monthly",
  )
  assert report.source_graph_id is None

  # The file is kept exactly as it arrived, under the report's own key.
  upload = tenant["s3"].upload_string.call_args.kwargs
  assert upload["content"] == holon
  assert upload["key"] == f"report-bundles/{GRAPH}/{report.id}/g1.holon.jsonld"
  assert report.bundle_url.endswith(upload["key"])

  values = _values(session, result.report_id)
  assert result.fact_count == len(values) == 10
  assert values["rs-gaap:Assets"] == 1000
  assert values["rs-gaap:CostsAndExpenses"] == 200
  assert values["kpi:Headcount"] == 42

  # Three sections, each a structure of the received-reports extension with
  # its own fact set; every fact names the entity and its source cell.
  sets = (
    session.execute(select(FactSet).where(FactSet.report_id == result.report_id))
    .scalars()
    .all()
  )
  assert result.structure_count == len(sets) == 3
  assert all(s.structure_id and s.entity_id == ISSUER for s in sets)
  facts = (
    session.execute(select(Fact).where(Fact.fact_set_id.in_([s.id for s in sets])))
    .scalars()
    .all()
  )
  assert {f.entity_id for f in facts} == {ISSUER}
  cash = next(f for f in facts if f.value == 600)
  assert cash.provenance["origin"] == "asserted"
  assert cash.provenance["source_system"] == "report_upload"
  assert cash.provenance["basis_note"] == "package.xlsx#sheet=BS&cell=B4"

  # The library's own concept is used where it has one, pulled in when the
  # tenant's curated copy left it out; only the package's own are added.
  assert result.concepts_added == [
    "kpi:BalanceSheetHead",
    "kpi:Headcount",
    "kpi:KpiHead",
  ]
  # A received concept is not one of this graph's accounts.
  session.expire_all()
  assert set(
    session.execute(
      select(Element.source).where(Element.qname.in_(result.concepts_added))
    ).scalars()
  ) == {"linked"}
  library = session.execute(
    select(Taxonomy).where(Taxonomy.standard == "rs-gaap")
  ).scalar_one()
  expenses = session.execute(
    select(Element).where(Element.qname == "rs-gaap:CostsAndExpenses")
  ).scalar_one()
  assert expenses.taxonomy_id == library.id
  extension = session.get(Taxonomy, report.taxonomy_id)
  assert extension.taxonomy_type == "reporting_extension"
  assert extension.parent_taxonomy_id == library.id

  # The balance sheet's totals are calculation arcs, as the file stated them.
  balance_sheet = session.execute(
    select(Structure).where(
      Structure.taxonomy_id == extension.id, Structure.block_type == "balance_sheet"
    )
  ).scalar_one()
  calc = (
    session.execute(
      select(Association).where(
        Association.structure_id == balance_sheet.id,
        Association.association_type == "calculation",
      )
    )
    .scalars()
    .all()
  )
  assert len(calc) == 4 and {a.weight for a in calc} == {1.0}


def test_a_section_with_no_statement_type_renders_as_a_disclosure(tenant):
  """A report package shows only block types it can render; the KPIs section
  names none, so it is read as a disclosure rather than dropped."""
  from robosystems.operations.roboledger.reads.reports import get_report_package

  session = tenant["session"]
  result = import_report(
    session, GRAPH, holon_text=_holon(), entity_id=ISSUER, created_by="usr_1"
  )
  kinds = dict(
    session.execute(
      select(Structure.name, Structure.block_type).where(
        Structure.id.in_(
          select(FactSet.structure_id).where(FactSet.report_id == result.report_id)
        )
      )
    ).all()
  )
  assert sorted(kinds.values()) == [
    "balance_sheet",
    "income_statement",
    "regulatory_disclosure",
  ]
  package = get_report_package(session, result.report_id)
  assert package is not None and len(package.items) == 3


def test_a_note_of_text_blocks_renders_as_narrative(tenant):
  """A note whose lines are all text blocks is read by the text-block reader;
  read as a grid it shows nothing. Its facts are XBRL's escaped HTML."""
  from robosystems.operations.roboledger.reads.reports import get_report_package

  session = tenant["session"]
  holon = to_holon(
    build_report(
      ReportRows(
        report_id="pkg-acme-policies",
        entity=EntityRow(identifier="acme-co", name="Acme Co"),
        reporting_style="authored-package",
        period_end=OCT,
        form="policies",
        attributed_to="package-reader",
        namespaces={"acme": "https://example.com/taxonomy/acme/v1/"},
        concepts=[
          ConceptRow(qname="acme:PoliciesHead", label="Policies", abstract=True),
          ConceptRow(
            qname="acme:RevenuePolicyTextBlock",
            label="Revenue recognition",
            kind="text_block",
            period_type="duration",
          ),
        ],
        sections=[
          SectionRow(
            name="Accounting Policies",
            head="acme:PoliciesHead",
            lines=[LineRow(concept="acme:RevenuePolicyTextBlock")],
          )
        ],
        facts=[
          FactRow(
            concept="acme:RevenuePolicyTextBlock",
            value="<p>Revenue is recognized when control transfers.</p>",
            start=OCT_1,
            end=OCT,
          )
        ],
      )
    )
  )
  result = import_report(
    session, GRAPH, holon_text=holon, entity_id=ISSUER, created_by="usr_1"
  )

  structure = session.execute(
    select(Structure).where(
      Structure.id.in_(
        select(FactSet.structure_id).where(FactSet.report_id == result.report_id)
      )
    )
  ).scalar_one()
  assert (structure.block_type, structure.concept_arrangement) == (
    "regulatory_disclosure",
    "text_block",
  )
  [item] = get_report_package(session, result.report_id).items
  assert len(item.block.view.rendering.rows) == 1
  fact = session.execute(
    select(Fact).join(FactSet).where(FactSet.report_id == result.report_id)
  ).scalar_one()
  assert fact.content_type == "text/html"


def test_received_concepts_keep_their_item_type_and_abstract_flag(tenant):
  """The first import creates the received vocabulary and the second adds to
  it; both keep what each concept is: an abstract head, an integer, a text
  block, and a monetary concept with its balance."""
  session = tenant["session"]
  import_report(
    session, GRAPH, holon_text=_holon(), entity_id=ISSUER, created_by="usr_1"
  )
  holon = to_holon(
    build_report(
      ReportRows(
        report_id="pkg-acme-revenue-note",
        entity=EntityRow(identifier="acme-co", name="Acme Co"),
        reporting_style="authored-package",
        period_end=OCT,
        form="revenue-note",
        attributed_to="package-reader",
        namespaces={"acme": "https://example.com/taxonomy/acme/v1/"},
        concepts=[
          ConceptRow(qname="acme:RevenueHead", label="Revenue", abstract=True),
          ConceptRow.model_validate(
            {
              "qname": "acme:SubscriptionRevenue",
              "label": "Subscription revenue",
              "period_type": "duration",
              "balance": "credit",
            }
          ),
          ConceptRow(
            qname="acme:RevenuePolicyTextBlock",
            label="Revenue recognition",
            kind="text_block",
            period_type="duration",
          ),
        ],
        sections=[
          SectionRow(
            name="Revenue",
            head="acme:RevenueHead",
            lines=[
              LineRow(concept="acme:SubscriptionRevenue"),
              LineRow(concept="acme:RevenuePolicyTextBlock"),
            ],
          )
        ],
        facts=[
          FactRow(
            concept="acme:SubscriptionRevenue",
            value=120,
            start=OCT_1,
            end=OCT,
            unit="USD",
            decimals=0,
          ),
          FactRow(
            concept="acme:RevenuePolicyTextBlock",
            value="<p>Revenue is recognized when control transfers.</p>",
            start=OCT_1,
            end=OCT,
          ),
        ],
      )
    )
  )
  import_report(session, GRAPH, holon_text=holon, entity_id=ISSUER, created_by="usr_1")
  session.expire_all()

  stored = {
    str(e.qname): (e.element_type, e.is_abstract, e.item_type, e.is_monetary)
    for e in session.execute(
      select(Element).where(
        Element.qname.in_(
          [
            "kpi:KpiHead",
            "kpi:Headcount",
            "acme:RevenueHead",
            "acme:SubscriptionRevenue",
            "acme:RevenuePolicyTextBlock",
          ]
        )
      )
    ).scalars()
  }
  assert stored == {
    "kpi:KpiHead": ("abstract", True, None, False),
    "kpi:Headcount": ("concept", False, "integer", False),
    "acme:RevenueHead": ("abstract", True, None, False),
    "acme:SubscriptionRevenue": ("concept", False, "monetary", True),
    "acme:RevenuePolicyTextBlock": ("concept", False, "text_block", False),
  }
  revenue = session.execute(
    select(Element).where(Element.qname == "acme:SubscriptionRevenue")
  ).scalar_one()
  assert revenue.balance_type == "credit"


def test_a_line_flagged_as_a_member_is_stored_as_what_it_is(tenant):
  """A published filing's holon flags its lines, headings and members alike as
  members; only the one a fact names as a member is one."""
  session = tenant["session"]
  holon = json.loads(_holon(with_breakdown=True))

  def flag(node) -> None:
    if isinstance(node, dict):
      if node.get("elementType") in ("concept", "abstract"):
        node["elementType"] = "member"
      for value in node.values():
        flag(value)
    elif isinstance(node, list):
      for value in node:
        flag(value)

  flag(holon)
  import_report(
    session,
    GRAPH,
    holon_text=json.dumps(holon),
    entity_id=ISSUER,
    created_by="usr_1",
  )
  session.expire_all()
  stored = {
    str(e.qname): (e.element_type, e.is_abstract, e.item_type)
    for e in session.execute(
      select(Element).where(Element.qname.like("kpi:%"))
    ).scalars()
  }
  assert stored["kpi:Headcount"] == ("concept", False, "integer")
  assert stored["kpi:KpiHead"] == ("abstract", True, None)
  assert stored["kpi:East"][0] == "member"


def test_a_fact_on_two_sections_lands_on_both(tenant):
  """As a report the ledger writes holds it: one row per section, so neither
  section loses the line."""
  session = tenant["session"]
  result = import_report(
    session,
    GRAPH,
    holon_text=_holon(net_income_on_kpis=True),
    entity_id=ISSUER,
    created_by="usr_1",
  )
  placed = session.execute(
    select(Structure.block_type)
    .join(FactSet, FactSet.structure_id == Structure.id)
    .join(Fact, Fact.fact_set_id == FactSet.id)
    .join(Element, Element.id == Fact.element_id)
    .where(
      FactSet.report_id == result.report_id,
      Element.qname == "rs-gaap:NetIncomeLoss",
    )
  ).scalars()
  assert sorted(placed) == ["income_statement", "regulatory_disclosure"]
  # The count is of facts the report states, not of the rows that place them.
  assert result.fact_count == 10


def test_a_second_import_for_the_period_replaces_the_first(tenant):
  session = tenant["session"]
  first = import_report(
    session, GRAPH, holon_text=_holon(), entity_id=ISSUER, created_by="usr_1"
  )
  second = import_report(
    session,
    GRAPH,
    holon_text=_holon(headcount=45),
    entity_id=ISSUER,
    created_by="usr_1",
  )

  assert second.replaced_report_ids == [first.report_id]
  assert second.concepts_added == []
  reports = session.execute(select(Report.id)).scalars().all()
  assert reports == [second.report_id]
  assert _values(session, second.report_id)["kpi:Headcount"] == 45
  # The first report's sections went with it; one set of three remains.
  extension = session.get(Taxonomy, session.get(Report, second.report_id).taxonomy_id)
  structures = (
    session.execute(select(Structure.id).where(Structure.taxonomy_id == extension.id))
    .scalars()
    .all()
  )
  assert len(structures) == 3
  assert session.execute(select(FactSet.id)).scalars().all().__len__() == 3


def test_deleting_an_uploaded_report_takes_what_it_brought_and_nothing_else(tenant):
  session = tenant["session"]
  library_before = set(
    session.execute(select(Element.qname).where(Element.qname.like("rs-gaap:%")))
    .scalars()
    .all()
  )
  result = import_report(
    session, GRAPH, holon_text=_holon(), entity_id=ISSUER, created_by="usr_1"
  )
  extension_id = session.get(Report, result.report_id).taxonomy_id

  assert delete_report(session, result.report_id, acting_user_id="usr_1") is True

  assert session.execute(select(Report.id)).scalars().all() == []
  assert session.execute(select(Fact.id)).scalars().all() == []
  assert (
    session.execute(select(Structure.id).where(Structure.taxonomy_id == extension_id))
    .scalars()
    .all()
    == []
  )
  # The concepts it brought go with it; the library's stay.
  assert (
    session.execute(select(Element.id).where(Element.taxonomy_id == extension_id))
    .scalars()
    .all()
    == []
  )
  library_after = set(
    session.execute(select(Element.qname).where(Element.qname.like("rs-gaap:%")))
    .scalars()
    .all()
  )
  assert library_before <= library_after


def test_a_concept_a_report_still_uses_is_not_removed(tenant):
  session = tenant["session"]
  import_report(
    session, GRAPH, holon_text=_holon(), entity_id=ISSUER, created_by="usr_1"
  )

  assert remove_unused_concepts(session, "usr_1") == []
  assert session.execute(
    select(Element.id).where(Element.qname == "kpi:Headcount")
  ).scalar_one()


def test_a_concept_the_graph_holds_in_another_vocabulary_is_linked_not_copied(
  tenant,
):
  """A firm's own extension, or one a share brought, already names the KPI:
  the report's section links to that element rather than adding a second."""
  session = tenant["session"]
  library = session.execute(
    select(Taxonomy).where(Taxonomy.standard == "rs-gaap")
  ).scalar_one()
  firm = Taxonomy(
    name="Firm KPIs",
    taxonomy_type="reporting_extension",
    parent_taxonomy_id=library.id,
    created_by="usr_1",
  )
  session.add(firm)
  session.flush()
  headcount = Element(
    qname="kpi:Headcount",
    name="Headcount",
    period_type="instant",
    is_monetary=False,
    taxonomy_id=firm.id,
    source="linked",
    created_by="usr_1",
  )
  session.add(headcount)
  session.flush()

  result = import_report(
    session, GRAPH, holon_text=_holon(), entity_id=ISSUER, created_by="usr_1"
  )

  assert result.concepts_added == ["kpi:BalanceSheetHead", "kpi:KpiHead"]
  assert _values(session, result.report_id)["kpi:Headcount"] == 42
  linked = (
    session.execute(
      select(Association).where(Association.to_element_id == headcount.id)
    )
    .scalars()
    .all()
  )
  assert [a.association_type for a in linked] == ["presentation"]

  # A later report still loads: the vocabulary's update does not trip over
  # the arc to a concept it does not hold.
  later = import_report(
    session,
    GRAPH,
    holon_text=_holon().replace("2026-10-31", "2026-11-30"),
    entity_id=ISSUER,
    created_by="usr_1",
  )
  assert later.report_id != result.report_id
  assert _values(session, later.report_id)["kpi:Headcount"] == 42


def test_a_line_shown_twice_under_one_parent_is_one_association(tenant):
  """A ledger's own roll-forward presents a balance at its start and its end
  under one parent; the pair is unique in the graph."""
  session = tenant["session"]
  document = json.loads(_holon())
  arcs = [
    node
    for graph in document["@graph"]
    for node in graph.get("@graph", [])
    if "rs:Association" in str(node.get("@type")) and "RollUp" not in str(node)
  ]
  twin = dict(arcs[0])
  twin["@id"] = twin["@id"] + "-again"
  next(graph for graph in document["@graph"] if arcs[0] in graph.get("@graph", []))[
    "@graph"
  ].append(twin)

  result = import_report(
    session,
    GRAPH,
    holon_text=json.dumps(document),
    entity_id=ISSUER,
    created_by="usr_1",
  )
  assert result.fact_count == 10 and result.structure_count == 3


def test_the_stored_files_follow_the_transaction(tenant):
  """A replaced report's file goes only once the replacement commits, and a
  report whose transaction is undone takes its own file with it."""
  session, deleted = tenant["session"], tenant["delete_artifacts"]

  def run(**kwargs):
    return import_report(
      session,
      GRAPH,
      holon_text=_holon(**kwargs),
      entity_id=ISSUER,
      created_by="usr_1",
    )

  first = run()
  session.commit()
  deleted.assert_not_called()

  second = run(headcount=45)
  deleted.assert_not_called()
  session.commit()
  deleted.assert_called_once_with(GRAPH, [first.report_id])

  deleted.reset_mock()
  third = run(headcount=50)
  session.rollback()
  deleted.assert_called_once_with(GRAPH, [third.report_id])
  assert session.execute(select(Report.id)).scalars().all() == [second.report_id]


def test_a_package_that_does_not_foot_is_refused_and_nothing_is_written(tenant):
  session = tenant["session"]
  with pytest.raises(ReportImportRefusedError) as refused:
    import_report(
      session,
      GRAPH,
      holon_text=_holon(cash=500),
      entity_id=ISSUER,
      created_by="usr_1",
    )
  assert [p["code"] for p in refused.value.problems] == ["does_not_foot"]
  assert refused.value.problems[0]["concept"] == "rs-gaap:Assets"
  assert session.execute(select(Report.id)).scalars().all() == []
  assert session.execute(select(Fact.id)).scalars().all() == []
  tenant["s3"].upload_string.assert_not_called()


def test_a_total_that_does_not_foot_is_kept_with_the_report_when_asked(tenant):
  session = tenant["session"]
  result = import_report(
    session,
    GRAPH,
    holon_text=_holon(cash=500),
    entity_id=ISSUER,
    created_by="usr_1",
    record_footing_differences=True,
  )
  assert [(d["code"], d["concept"]) for d in result.footing_differences] == [
    ("does_not_foot", "rs-gaap:Assets")
  ]
  assert result.fact_count == len(session.execute(select(Fact.id)).scalars().all())
  # The report loads, and the total that does not foot is a failed check on
  # the section it is in.
  assert result.totals_checked["fail"] == 1
  (broken,) = result.totals_failed
  assert (broken["total"], broken["block_type"]) == ("rs-gaap:Assets", "balance_sheet")
  (period,) = broken["periods"]
  assert period["reported"] - period["children_sum"] == period["residual"] != 0
  stored = (
    session.execute(
      select(VerificationResult).where(VerificationResult.status == "fail")
    )
    .scalars()
    .all()
  )
  # One result for the total: the section's own rule, not also the library
  # concept's, which is written for a ledger's precision.
  assert [r.detail.get("parent") for r in stored] == ["rs-gaap:Assets"]


def test_a_package_that_foots_has_every_total_checked_and_passing(tenant):
  session = tenant["session"]
  result = import_report(
    session, GRAPH, holon_text=_holon(), entity_id=ISSUER, created_by="usr_1"
  )
  assert result.totals_failed == []
  assert result.totals_checked.get("pass", 0) >= 2
  assert "fail" not in result.totals_checked


def test_the_calculation_network_is_read_once_for_the_whole_load(tenant):
  """Two sections state a total; the library's network is loaded for the first
  and handed to the second, not read again for each."""
  session = tenant["session"]
  target = (
    "robosystems.operations.roboledger.reports.calc_dag.load_rs_gaap_calculations"
  )
  with patch(target, wraps=load_rs_gaap_calculations) as loaded:
    result = import_report(
      session, GRAPH, holon_text=_holon(), entity_id=ISSUER, created_by="usr_1"
    )
  assert result.totals_checked.get("pass", 0) >= 2
  assert loaded.call_count == 1


def test_listing_reports_reads_the_same_whether_one_is_held_or_many(tenant):
  """The list names each report's company without a read per report."""
  from sqlalchemy import event

  from robosystems.models.api.extensions.reports import ReportLifecycle
  from robosystems.operations.roboledger.reads.reports import list_reports

  session = tenant["session"]

  def listed() -> tuple[int, dict[str, str | None]]:
    session.flush()
    session.expire_all()
    sent: list[str] = []

    def record(conn, cursor, statement, parameters, context, executemany):
      sent.append(statement)

    bind = session.get_bind()
    event.listen(bind, "before_cursor_execute", record)
    try:
      response = list_reports(session, ReportLifecycle.ALL)
    finally:
      event.remove(bind, "before_cursor_execute", record)
    return len(sent), {r.id: r.entity_name for r in response.reports}

  first = import_report(
    session, GRAPH, holon_text=_holon(), entity_id=ISSUER, created_by="usr_1"
  )
  statements_for_one, names = listed()
  assert names == {first.report_id: "Acme Co"}

  expected = dict(names)
  for number in range(2, 6):
    issuer = f"ent_issuer_{number}"
    session.add(
      Entity(
        id=issuer,
        name=f"Company {number}",
        source="linked",
        is_parent=False,
        status="active",
        created_by="usr_1",
      )
    )
    session.flush()
    loaded = import_report(
      session, GRAPH, holon_text=_holon(), entity_id=issuer, created_by="usr_1"
    )
    expected[loaded.report_id] = f"Company {number}"

  statements_for_five, names = listed()
  assert names == expected
  assert statements_for_five == statements_for_one


def test_a_list_without_sections_reads_none(tenant):
  """A caller that does not show a report's sections does not pay for them."""
  from sqlalchemy import event

  from robosystems.models.api.extensions.reports import ReportLifecycle
  from robosystems.operations.roboledger.reads.reports import list_reports

  session = tenant["session"]
  loaded = import_report(
    session, GRAPH, holon_text=_holon(), entity_id=ISSUER, created_by="usr_1"
  )
  session.flush()

  with_sections = list_reports(session, ReportLifecycle.ALL)
  assert len(with_sections.reports[0].structures) == 3

  sent: list[str] = []

  def record(conn, cursor, statement, parameters, context, executemany):
    sent.append(statement.lower())

  bind = session.get_bind()
  event.listen(bind, "before_cursor_execute", record)
  try:
    bare = list_reports(session, ReportLifecycle.ALL, sections=False)
  finally:
    event.remove(bind, "before_cursor_execute", record)

  assert [report.id for report in bare.reports] == [loaded.report_id]
  assert bare.reports[0].structures == []
  assert bare.reports[0].entity_name == "Acme Co"
  assert not [statement for statement in sent if "from structures" in statement]
  # Everything but the sections is the same answer.
  assert bare.reports[0].model_dump(exclude={"structures"}) == with_sections.reports[
    0
  ].model_dump(exclude={"structures"})


def test_a_received_reports_sums_stay_out_of_the_librarys_network(tenant):
  """The library's calculation network is the library's arcs and those of the
  networks that extend it. A received section's own sums foot that section
  only, so the network reads the same before and after a report arrives."""
  session = tenant["session"]
  before = load_rs_gaap_calculations(session)
  assert before
  import_report(
    session, GRAPH, holon_text=_holon(), entity_id=ISSUER, created_by="usr_1"
  )
  received = session.execute(
    select(func.count())
    .select_from(Association)
    .join(Structure, Structure.id == Association.structure_id)
    .where(
      Association.association_type == "calculation",
      Structure.name.like("%: Balance Sheet"),
    )
  ).scalar_one()
  assert received >= 2
  assert load_rs_gaap_calculations(session) == before


def test_recording_differences_still_refuses_every_other_failure(tenant):
  with pytest.raises(ReportImportRefusedError) as refused:
    import_report(
      tenant["session"],
      GRAPH,
      holon_text=_holon(cash=500),
      entity_id=ISSUER,
      created_by="usr_1",
      expected_facts=999,
      record_footing_differences=True,
    )
  assert [p["code"] for p in refused.value.problems] == ["fact_count"]


GOV = "https://example.com/taxonomy/gov/v1/"
UNIT_AXIS = "gov:UnitAxis"
FUND_AXIS = "gov:FundAxis"


def _columns_holon(*, business_cash: float = 20, with_funds: bool = True) -> str:
  """A statement stated wholly in columns, as a government's is: every value
  belongs to a member of an axis, and none is a total with no breakdown."""

  def money(name: str) -> ConceptRow:
    return ConceptRow(qname=f"gov:{name}", period_type="instant", balance="debit")

  def cell(concept: str, value: float, member: str, **typed: str) -> FactRow:
    return FactRow(
      concept=f"gov:{concept}",
      value=value,
      end=OCT,
      unit="USD",
      decimals=0,
      source="acfr.pdf#page=3",
      dims={UNIT_AXIS: f"gov:{member}"},
      typed_dims={FUND_AXIS: typed["fund"]} if typed else {},
    )

  rows = ReportRows(
    report_id="city-2026-10",
    entity=EntityRow(identifier="city", name="The City"),
    reporting_style="authored-package",
    period_end=OCT,
    form="annual-report",
    namespaces={"gov": GOV},
    concepts=[
      ConceptRow(qname="gov:Statement", abstract=True),
      ConceptRow(qname=UNIT_AXIS, abstract=True),
      ConceptRow(qname=FUND_AXIS, abstract=True),
      ConceptRow(qname="gov:Governmental", abstract=True),
      ConceptRow(qname="gov:Business", abstract=True),
      money("Assets"),
      money("Cash"),
      money("Receivables"),
    ],
    sections=[
      SectionRow(
        name="Statement of Net Position",
        head="gov:Statement",
        lines=[
          # The statement shows its columns, which is what makes a value in
          # one of them a value of this section.
          LineRow(concept=UNIT_AXIS),
          LineRow(concept="gov:Governmental", parent=UNIT_AXIS),
          LineRow(concept="gov:Business", parent=UNIT_AXIS),
          LineRow(concept=FUND_AXIS),
          LineRow(concept="gov:Assets"),
          LineRow(concept="gov:Cash", parent="gov:Assets", weight=1),
          LineRow(concept="gov:Receivables", parent="gov:Assets", weight=1),
        ],
      )
    ],
    facts=[
      cell("Cash", 100, "Governmental"),
      cell("Receivables", 40, "Governmental"),
      cell("Assets", 140, "Governmental"),
      cell("Cash", business_cash, "Business"),
      cell("Receivables", 10, "Business"),
      cell("Assets", 30, "Business"),
      *(
        [
          cell("Cash", 70, "Governmental", fund="General"),
          cell("Cash", 30, "Governmental", fund="Capital"),
        ]
        if with_funds
        else []
      ),
    ],
  )
  return to_holon(build_report(rows))


def _breakdown_rows(session, report_id: str) -> list[tuple]:
  """(concept, value, the members it names) for each breakdown fact."""
  rows = session.execute(
    text("""
      SELECT e.qname, f.value, array_agg(d.value ORDER BY d.value) AS members,
             bool_or(fs.structure_id IS NOT NULL) AS on_a_section
      FROM facts f
      JOIN fact_sets fs ON fs.id = f.fact_set_id
      JOIN elements e ON e.id = f.element_id
      JOIN fact_dimensions fd ON fd.fact_id = f.id
      JOIN dimensions d ON d.id = fd.dimension_id
      WHERE fs.report_id = :report_id
      GROUP BY f.id, e.qname, f.value
      ORDER BY e.qname, f.value
    """),
    {"report_id": report_id},
  ).all()
  return [(r.qname, r.value, tuple(r.members), r.on_a_section) for r in rows]


def test_a_report_stated_wholly_in_columns_loads_each_value_with_its_column(tenant):
  session = tenant["session"]
  holon = _columns_holon()
  result = import_report(
    session, GRAPH, holon_text=holon, entity_id=ISSUER, created_by="usr_1"
  )

  report = session.get(Report, result.report_id)
  assert (report.origin, report.period_end) == ("uploaded", OCT)
  assert tenant["s3"].upload_string.call_args.kwargs["content"] == holon
  assert (result.fact_count, result.breakdown_fact_count) == (8, 8)
  assert result.dimensional_facts_not_loaded == 0

  rows = _breakdown_rows(session, result.report_id)
  governmental = f"{UNIT_AXIS}=gov:Governmental"
  assert ("gov:Assets", 140.0, (governmental,), False) in rows
  assert ("gov:Cash", 20.0, (f"{UNIT_AXIS}=gov:Business",), False) in rows
  # A fund the report names itself, within the column it belongs to.
  assert ("gov:Cash", 70.0, (f"{FUND_AXIS}=General", governmental), False) in rows
  assert len(rows) == 8
  # No breakdown sits on a section: a section's rows are its totals.
  assert not any(on_a_section for *_, on_a_section in rows)

  # One row per member of an axis, however many facts name it, and none that
  # the ledger's own dimension tools list or let a line carry.
  dimensions = session.execute(
    select(Dimension.dimension_type, Dimension.value).order_by(Dimension.value)
  ).all()
  assert [tuple(d) for d in dimensions] == [
    ("xbrl_typed", f"{FUND_AXIS}=Capital"),
    ("xbrl_typed", f"{FUND_AXIS}=General"),
    ("xbrl_explicit", f"{UNIT_AXIS}=gov:Business"),
    ("xbrl_explicit", governmental),
  ]
  assert list_dimensions(session, include_inactive=True).dimensions == []

  # The section is there, with its lines, and holds no fact of its own.
  section = session.execute(
    select(Structure).where(
      Structure.id.in_(report.metadata_["import"]["structure_ids"])
    )
  ).scalar_one()
  assert section.name.endswith("Statement of Net Position")
  assert "gov:UnitAxis" in result.concepts_added


def test_two_reporters_naming_one_member_share_its_row(tenant):
  session = tenant["session"]
  session.add(
    Entity(
      id="ent_issuer_town",
      name="The Town",
      source="linked",
      is_parent=False,
      status="active",
      created_by="usr_1",
    )
  )
  session.flush()
  for entity_id in (ISSUER, "ent_issuer_town"):
    import_report(
      session,
      GRAPH,
      holon_text=_columns_holon(),
      entity_id=entity_id,
      created_by="usr_1",
    )
  # Eight facts each, on the same four rows: a breakdown reads across them.
  assert session.execute(select(func.count(Dimension.id))).scalar() == 4
  by_member = session.execute(
    select(Dimension.value, func.count(fact_dimensions.c.fact_id))
    .join(fact_dimensions, fact_dimensions.c.dimension_id == Dimension.id)
    .where(Dimension.value == f"{UNIT_AXIS}=gov:Business")
    .group_by(Dimension.value)
  ).one()
  assert by_member[1] == 6


def test_a_breakdown_is_not_read_as_a_second_value_for_its_line(tenant):
  session = tenant["session"]
  result = import_report(
    session,
    GRAPH,
    holon_text=_holon(with_breakdown=True),
    entity_id=ISSUER,
    created_by="usr_1",
  )
  assert (result.fact_count, result.breakdown_fact_count) == (11, 1)
  # The section's rows are still one per line: the total, without the part.
  on_sections = (
    select(FactSet.id)
    .where(FactSet.report_id == result.report_id, FactSet.structure_id.isnot(None))
    .scalar_subquery()
  )
  assets = session.execute(
    select(Fact.value)
    .join(Element, Element.id == Fact.element_id)
    .where(Fact.fact_set_id.in_(on_sections), Element.qname == "rs-gaap:Assets")
  ).scalars()
  assert list(assets) == [1000]
  held = session.execute(
    select(func.count(Fact.id)).where(Fact.fact_set_id.in_(on_sections))
  ).scalar()
  assert held == 10


def test_deleting_a_report_takes_its_breakdowns_and_what_only_they_used(tenant):
  session = tenant["session"]
  first = import_report(
    session, GRAPH, holon_text=_columns_holon(), entity_id=ISSUER, created_by="usr_1"
  )
  assert session.execute(select(func.count(Dimension.id))).scalar() == 4

  # A second ingest for the period replaces the first, breakdowns and all.
  second = import_report(
    session,
    GRAPH,
    holon_text=_columns_holon(with_funds=False),
    entity_id=ISSUER,
    created_by="usr_1",
  )
  assert second.replaced_report_ids == [first.report_id]
  assert (second.fact_count, len(_breakdown_rows(session, second.report_id))) == (6, 6)
  assert session.execute(select(func.count(Dimension.id))).scalar() == 2

  delete_report(session, second.report_id, acting_user_id="usr_1")
  session.flush()
  assert session.execute(select(func.count(Fact.id))).scalar() == 0
  assert session.execute(select(func.count(Dimension.id))).scalar() == 0
  assert session.execute(select(func.count(fact_dimensions.c.fact_id))).scalar() == 0
  left = session.execute(
    select(Element.qname).where(Element.qname.like("gov:%"))
  ).scalars()
  assert list(left) == []


def test_the_columns_are_footed_and_added_up_when_asked(tenant):
  session = tenant["session"]
  result = import_report(
    session,
    GRAPH,
    holon_text=_columns_holon(),
    entity_id=ISSUER,
    created_by="usr_1",
    check_breakdowns=True,
    sum_member_axes=[FUND_AXIS],
    dry_run=True,
  )
  # Total assets in each column, and governmental cash against its funds.
  assert (result.calculations_checked, result.members_checked) == (2, 1)
  assert (result.fact_count, result.breakdown_fact_count) == (8, 8)

  with pytest.raises(ReportImportRefusedError) as refused:
    import_report(
      session,
      GRAPH,
      holon_text=_columns_holon(business_cash=25),
      entity_id=ISSUER,
      created_by="usr_1",
      check_breakdowns=True,
    )
  problem = refused.value.problems[0]
  assert (problem["code"], problem["concept"]) == ("does_not_foot", "gov:Assets")
  assert problem["breakdown"] == {UNIT_AXIS: "gov:Business"}
  assert session.execute(select(Report.id)).scalars().all() == []


def test_a_fact_the_sender_counted_and_the_file_lacks_is_refused(tenant):
  with pytest.raises(ReportImportRefusedError) as refused:
    import_report(
      tenant["session"],
      GRAPH,
      holon_text=_holon(drop_expenses=True),
      entity_id=ISSUER,
      created_by="usr_1",
      expected_facts=10,
    )
  assert "fact_count" in [p["code"] for p in refused.value.problems]


def test_a_file_that_is_not_a_holon_is_refused(tenant):
  with pytest.raises(ReportImportRefusedError) as refused:
    import_report(
      tenant["session"],
      GRAPH,
      holon_text='{"hello": "world"}',
      entity_id=ISSUER,
      created_by="usr_1",
    )
  assert refused.value.problems[0]["code"] == "unreadable"


def test_an_entity_outside_the_graph_is_named(tenant):
  with pytest.raises(ReportImportEntityNotFoundError):
    import_report(
      tenant["session"],
      GRAPH,
      holon_text=_holon(),
      entity_id="ent_nobody",
      created_by="usr_1",
    )


def test_a_total_stated_two_ways_is_checked_each_way(tenant):
  """A lease note gives payments due by year, and again as the liability plus
  the interest still to accrue. Each is its own sum; added together they
  would be twice the total."""
  session = tenant["session"]
  values = {
    "co:PaymentsDue": 100,
    "co:DueYearOne": 60,
    "co:DueLater": 40,
    "co:LeaseLiability": 70,
    "co:InterestToAccrue": 30,
  }
  model = build_report(
    ReportRows(
      report_id="leases-2026",
      entity=EntityRow(identifier="acme", name="Acme Co"),
      reporting_style="authored-package",
      period_end=OCT,
      form="note",
      namespaces={"co": "https://example.com/co"},
      concepts=[
        ConceptRow(qname=q, label=q.split(":")[1], period_type="instant")
        for q in values
      ]
      + [ConceptRow(qname="co:LeasesHead", label="Leases", abstract=True)],
      sections=[
        SectionRow(
          name="Lease maturities",
          head="co:LeasesHead",
          lines=[
            LineRow(concept="co:DueYearOne", parent="co:PaymentsDue", weight=1),
            LineRow(concept="co:DueLater", parent="co:PaymentsDue", weight=1),
            LineRow(concept="co:PaymentsDue"),
            LineRow(concept="co:LeaseLiability"),
            LineRow(concept="co:InterestToAccrue"),
          ],
          sums=[
            SumRow(
              total="co:PaymentsDue", term="co:LeaseLiability", group="as discounted"
            ),
            SumRow(
              total="co:PaymentsDue", term="co:InterestToAccrue", group="as discounted"
            ),
          ],
        )
      ],
      facts=[
        FactRow(
          concept=q, value=v, end=OCT, unit="USD", decimals=0, source="note.pdf#page=3"
        )
        for q, v in values.items()
      ],
    )
  )
  result = import_report(
    session, GRAPH, holon_text=to_holon(model), entity_id=ISSUER, created_by="usr_1"
  )
  # Never the two ways added together, which would be 200 against 100.
  assert result.totals_failed == []
  assert result.totals_checked.get("pass", 0) >= 1


SEP = date(2026, 9, 30)


def _equity_holon(*, whole_in_september: bool = False) -> str:
  """An equity note where common stock is stated by class in October, with
  no figure for the whole; September, when asked for, states the whole."""
  axis = "co:ClassOfStockAxis"

  def fact(concept: str, value: float, end: date = OCT, **dims: str) -> FactRow:
    return FactRow(
      concept=concept,
      value=value,
      end=end,
      unit="USD",
      decimals=0,
      source="report.pdf#page=4",
      dims=dims and {axis: dims["stock_class"]},
    )

  model = build_report(
    ReportRows(
      report_id="equity-2026",
      entity=EntityRow(identifier="acme", name="Acme Co"),
      reporting_style="authored-package",
      period_end=OCT,
      form="note",
      namespaces={"co": "https://example.com/co"},
      concepts=[
        ConceptRow(qname="co:EquityHead", label="Equity", abstract=True),
        ConceptRow(qname=axis, abstract=True),
        ConceptRow(qname="co:ClassA", abstract=True),
        ConceptRow(qname="co:ClassB", abstract=True),
        *(
          ConceptRow(qname=q, label=q.split(":")[1], period_type="instant")
          for q in ("co:Equity", "co:CommonStock", "co:RetainedEarnings")
        ),
      ],
      sections=[
        SectionRow(
          name="Equity",
          head="co:EquityHead",
          lines=[
            LineRow(concept=axis),
            LineRow(concept="co:ClassA", parent=axis),
            LineRow(concept="co:ClassB", parent=axis),
            LineRow(concept="co:Equity"),
            LineRow(concept="co:CommonStock", parent="co:Equity", weight=1),
            LineRow(concept="co:RetainedEarnings", parent="co:Equity", weight=1),
          ],
        )
      ],
      facts=[
        fact("co:Equity", 100),
        fact("co:RetainedEarnings", 60),
        fact("co:CommonStock", 30, stock_class="co:ClassA"),
        fact("co:CommonStock", 10, stock_class="co:ClassB"),
        *(
          [
            fact("co:Equity", 90, SEP),
            fact("co:RetainedEarnings", 55, SEP),
            fact("co:CommonStock", 35, SEP),
          ]
          if whole_in_september
          else []
        ),
      ],
    )
  )
  return to_holon(model)


def test_a_total_with_a_term_given_only_by_breakdown_is_not_checked(tenant):
  """Common stock is stated by class, with no figure for the whole. Its
  classes are not added up for it: the total is not checked, and says so."""
  session = tenant["session"]
  result = import_report(
    session,
    GRAPH,
    holon_text=_equity_holon(),
    entity_id=ISSUER,
    created_by="usr_1",
    record_footing_differences=True,
  )
  assert result.totals_failed == []
  assert result.totals_checked == {"skipped": 1}
  (stored,) = session.execute(select(VerificationResult)).scalars().all()
  assert stored.message.startswith("not checked: a term is stated only by breakdown")


def test_a_pass_names_the_periods_it_could_not_check(tenant):
  session = tenant["session"]
  result = import_report(
    session,
    GRAPH,
    holon_text=_equity_holon(whole_in_september=True),
    entity_id=ISSUER,
    created_by="usr_1",
    record_footing_differences=True,
  )
  assert result.totals_checked == {"pass": 1}
  (stored,) = session.execute(select(VerificationResult)).scalars().all()
  assert [p["period_end"] for p in stored.detail["periods"]] == [str(SEP)]
  assert stored.detail["periods_not_checked"] == [str(OCT)]


def test_a_sections_rules_are_brought_up_to_date_not_added_again(tenant):
  """A section an earlier report used keeps its rules. The next report's
  terms and precision replace what the rule held; no second rule is made."""
  session = tenant["session"]
  import_report(
    session, GRAPH, holon_text=_holon(), entity_id=ISSUER, created_by="usr_1"
  )
  rule = next(
    r
    for r in session.execute(select(Rule)).scalars()
    if (r.metadata_ or {}).get("received")
  )
  structure = session.get(Structure, rule.target_structure_id)
  fact_sets = [
    str(i)
    for i in session.execute(
      select(FactSet.id).where(FactSet.structure_id == structure.id)
    ).scalars()
  ]
  held = {
    str(r.id)
    for r in session.execute(
      select(Rule).where(Rule.target_structure_id == structure.id)
    ).scalars()
    if (r.metadata_ or {}).get("received")
  }
  assert rule.metadata_["tolerance"] > 0

  # The same section, its values now stated as exact: no rounding room.
  session.execute(
    text("UPDATE facts SET decimals = 'INF' WHERE fact_set_id = ANY(:ids)"),
    {"ids": fact_sets},
  )
  again = _total_rules(session, structure, fact_sets, "usr_1")
  assert {str(r.id) for r in again} == held
  assert all("tolerance" not in r.metadata_ for r in again)


def _tables(count: int, *, report_id: str = "tables", total: float = 100) -> str:
  """A report of ``count`` small tables, each a total of two lines."""
  values = {"co:Total": total, "co:A": 60, "co:B": total - 60}
  return to_holon(
    build_report(
      ReportRows(
        report_id=report_id,
        entity=EntityRow(identifier="acme", name="Acme Co"),
        reporting_style="authored-package",
        period_end=OCT,
        form=report_id,
        namespaces={"co": "https://example.com/co"},
        concepts=[
          ConceptRow(qname=q, label=q.split(":")[1], period_type="instant")
          for q in values
        ]
        + [ConceptRow(qname="co:Head", label="Head", abstract=True)],
        sections=[
          SectionRow(
            name=f"{report_id} table {i}",
            head="co:Head",
            lines=[
              LineRow(concept="co:A", parent="co:Total", weight=1),
              LineRow(concept="co:B", parent="co:Total", weight=1),
              LineRow(concept="co:Total"),
            ],
          )
          for i in range(count)
        ],
        facts=[
          FactRow(concept=q, value=v, end=OCT, unit="USD", decimals=0)
          for q, v in values.items()
        ],
      )
    )
  )


def test_a_filing_can_be_the_first_report_a_graph_receives(tenant):
  """A report brings more sections than a taxonomy authored whole may hold.
  The first one a graph receives loads the way every later one does, and a
  dry run says what the load will do."""
  holon = _tables(103)

  dry = import_report(
    tenant["session"],
    GRAPH,
    holon_text=holon,
    entity_id=ISSUER,
    created_by="usr_1",
    dry_run=True,
  )
  loaded = import_report(
    tenant["session"], GRAPH, holon_text=holon, entity_id=ISSUER, created_by="usr_1"
  )

  assert dry.structure_count == loaded.structure_count == 103
  assert loaded.report_id


def test_a_report_lands_only_on_sections_it_brought_or_the_library_arranges(tenant):
  """A file that names a section another report brought gets its own: the
  first report's totals, and its values, are not the second's to change."""
  session = tenant["session"]
  first = import_report(
    session, GRAPH, holon_text=_tables(1), entity_id=ISSUER, created_by="usr_1"
  )
  theirs = set(
    session.get(Report, first.report_id).metadata_["import"]["structure_ids"]
  )
  document = json.loads(_tables(1, report_id="second", total=1000))

  def name_it(node) -> None:
    if isinstance(node, dict):
      if "roleUri" in node:
        node["internalId"] = next(iter(theirs))
      for value in node.values():
        name_it(value)
    elif isinstance(node, list):
      for value in node:
        name_it(value)

  name_it(document)
  second = import_report(
    session,
    GRAPH,
    holon_text=json.dumps(document),
    entity_id=ISSUER,
    created_by="usr_1",
  )

  own = set(session.get(Report, second.report_id).metadata_["import"]["structure_ids"])
  assert own and not own & theirs
  delete_report(session, first.report_id, "usr_1")
  session.flush()
  assert _values(session, second.report_id)["co:Total"] == 1000


def test_an_amount_per_share_keeps_its_divided_unit(tenant):
  """A filing states earnings per share in dollars per share. Stored as
  ``shares`` it reads as a count of shares, on the same unit as one."""
  from robosystems.operations.roboledger.commands.report_import import _stored_unit

  assert _stored_unit("iso4217:USD/xbrli:shares", False) == "USD/shares"
  assert _stored_unit("iso4217:EUR", True) == "EUR"
  assert _stored_unit("xbrli:shares", False) == "shares"
  # A filer's own measure keeps its prefix, so it leaves with its namespace.
  assert _stored_unit("acme:Store", False) == "acme:Store"
  assert _stored_unit("iso4217:USD/acme:Store", False) == "USD/acme:Store"
  assert (_stored_unit(None, True), _stored_unit(None, False)) == ("USD", "pure")

  session = tenant["session"]
  holon = to_holon(
    build_report(
      ReportRows(
        report_id="per-share",
        entity=EntityRow(identifier="acme", name="Acme Co"),
        reporting_style="authored-package",
        period_end=OCT,
        form="per-share",
        namespaces={"co": "https://example.com/co"},
        concepts=[
          ConceptRow(qname="co:Head", label="Per share", abstract=True),
          ConceptRow(
            qname="co:EarningsPerShare",
            label="Earnings per share",
            kind="decimal",
            period_type="duration",
          ),
          ConceptRow(
            qname="co:SharesOutstanding",
            label="Shares outstanding",
            kind="shares",
            period_type="instant",
          ),
        ],
        sections=[
          SectionRow(
            name="Per share",
            head="co:Head",
            lines=[
              LineRow(concept="co:EarningsPerShare"),
              LineRow(concept="co:SharesOutstanding"),
            ],
          )
        ],
        facts=[
          FactRow(
            concept="co:EarningsPerShare",
            value=3.44,
            start=OCT_1,
            end=OCT,
            unit="pure",
            decimals=2,
          ),
          FactRow(
            concept="co:SharesOutstanding",
            value=1200,
            end=OCT,
            unit="shares",
            decimals=0,
          ),
        ],
      )
    )
  )
  # The row builder writes no divided unit; a filing's own holon states one.
  assert holon.count('"measure": "xbrli:pure"') == 1
  holon = holon.replace(
    '"measure": "xbrli:pure"', '"measure": "iso4217:USD/xbrli:shares"'
  )

  loaded = import_report(
    session, GRAPH, holon_text=holon, entity_id=ISSUER, created_by="usr_1"
  )

  units = dict(
    session.execute(
      select(Element.qname, Fact.unit)
      .join(Fact, Fact.element_id == Element.id)
      .join(FactSet, FactSet.id == Fact.fact_set_id)
      .where(FactSet.report_id == loaded.report_id)
    ).all()
  )
  assert units == {
    "co:EarningsPerShare": "USD/shares",
    "co:SharesOutstanding": "shares",
  }

  # A published filing binds the instance namespace as it likes (``i`` is
  # common). The measure is the same one, so it is stored the same way.
  respelled = json.loads(
    holon.replace(
      '"measure": "iso4217:USD/xbrli:shares"', '"measure": "iso4217:USD/i:shares"'
    )
    .replace('"measure": "xbrli:shares"', '"measure": "i:shares"')
    .replace('"per-share"', '"per-share-i"')
  )
  respelled["@context"]["i"] = "http://www.xbrl.org/2003/instance#"
  again = import_report(
    session,
    GRAPH,
    holon_text=json.dumps(respelled),
    entity_id=ISSUER,
    created_by="usr_1",
  )
  respelled_units = dict(
    session.execute(
      select(Element.qname, Fact.unit)
      .join(Fact, Fact.element_id == Element.id)
      .join(FactSet, FactSet.id == Fact.fact_set_id)
      .where(FactSet.report_id == again.report_id)
    ).all()
  )
  assert respelled_units == units


def _two_ways(third: float) -> str:
  """A total stated as A + B, and again, as a named group, as A + C: the two
  ways share the term A."""
  values = {"co:Total": 100, "co:A": 60, "co:B": 40, "co:C": third}
  return to_holon(
    build_report(
      ReportRows(
        report_id="two-ways",
        entity=EntityRow(identifier="acme", name="Acme Co"),
        reporting_style="authored-package",
        period_end=OCT,
        form="two-ways",
        namespaces={"co": "https://example.com/co"},
        concepts=[
          ConceptRow(qname=q, label=q.split(":")[1], period_type="instant")
          for q in values
        ]
        + [ConceptRow(qname="co:Head", label="Head", abstract=True)],
        sections=[
          SectionRow(
            name="Two ways",
            head="co:Head",
            lines=[
              LineRow(concept="co:A", parent="co:Total", weight=1),
              LineRow(concept="co:B", parent="co:Total", weight=1),
              LineRow(concept="co:Total"),
              LineRow(concept="co:C"),
            ],
            sums=[
              SumRow(total="co:Total", term="co:A", group="another way"),
              SumRow(total="co:Total", term="co:C", group="another way"),
            ],
          )
        ],
        facts=[
          FactRow(concept=q, value=v, end=OCT, unit="USD", decimals=0)
          for q, v in values.items()
        ],
      )
    )
  )


def _received_rules(session) -> list[list[str]]:
  from robosystems.models.extensions import Rule

  return sorted(
    sorted(v["variable_qname"] for v in rule.rule_variables)
    for rule in session.execute(select(Rule)).scalars()
    if (rule.metadata_ or {}).get("received")
  )


def test_two_ways_that_share_a_term_are_each_a_whole_sum(tenant):
  """Each way of reaching a total is its own rule with all of its terms,
  the shared one included, and a total that foots both ways passes twice."""
  session = tenant["session"]

  loaded = import_report(
    session, GRAPH, holon_text=_two_ways(40), entity_id=ISSUER, created_by="usr_1"
  )

  assert _received_rules(session) == [
    ["co:A", "co:B", "co:Total"],
    ["co:A", "co:C", "co:Total"],
  ]
  assert (loaded.totals_checked, loaded.totals_failed) == ({"pass": 2}, [])


def test_a_second_way_that_does_not_foot_is_a_failed_total_not_a_pass(tenant):
  session = tenant["session"]

  loaded = import_report(
    session,
    GRAPH,
    holon_text=_two_ways(30),
    entity_id=ISSUER,
    created_by="usr_1",
    record_footing_differences=True,
  )

  assert loaded.totals_checked == {"pass": 1, "fail": 1}
  (failed,) = loaded.totals_failed
  assert failed["total"] == "co:Total"


def test_one_load_at_a_time_writes_the_received_vocabulary(tenant):
  """A load holds the graph's vocabulary until it commits, so a load for
  another company waits instead of colliding on a concept both bring, and
  two first loads cannot each make a vocabulary."""
  from robosystems.operations.roboledger.commands.report_import import (
    _VOCABULARY_LOCK,
  )

  session = tenant["session"]
  free = text("SELECT pg_try_advisory_xact_lock(hashtext(current_schema() || :what))")

  import_report(
    session, GRAPH, holon_text=_holon(), entity_id=ISSUER, created_by="usr_1"
  )

  with extensions_session(GRAPH) as other:
    assert other.execute(free, {"what": _VOCABULARY_LOCK}).scalar() is False
  session.commit()
  with extensions_session(GRAPH) as other:
    assert other.execute(free, {"what": _VOCABULARY_LOCK}).scalar() is True


def test_deleting_a_received_report_takes_its_turn_on_the_vocabulary(tenant):
  """A delete drops what a report brought from the vocabulary a load adds
  to, so it waits for a load and a load waits for it."""
  from robosystems.operations.roboledger.commands.report_import import (
    _VOCABULARY_LOCK,
    delete_received_reports,
  )

  session = tenant["session"]
  free = text("SELECT pg_try_advisory_xact_lock(hashtext(current_schema() || :what))")
  loaded = import_report(
    session, GRAPH, holon_text=_holon(), entity_id=ISSUER, created_by="usr_1"
  )
  session.commit()

  # The step every delete of a received report goes through; it does not
  # commit, so the lock is still held when it returns.
  delete_received_reports(session, [loaded.report_id], "usr_1")

  with extensions_session(GRAPH) as other:
    assert other.execute(free, {"what": _VOCABULARY_LOCK}).scalar() is False
  session.commit()
  with extensions_session(GRAPH) as other:
    assert other.execute(free, {"what": _VOCABULARY_LOCK}).scalar() is True
