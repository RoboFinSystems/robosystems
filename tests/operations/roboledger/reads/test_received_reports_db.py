"""A received report read where it lands, in the database.

Both doors run for real: a holon written by xbrlkit is loaded as an upload
(``import_report``) or as a share (``receive_shared_report``), and the reads
render it the way the apps and tools call them. A received file states a
balance on its date alone; an authored report stores it on its column.
"""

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
from robosystems.config.constants import ReportingStyleConstants
from robosystems.db.extensions import extensions_session
from robosystems.models.extensions import Report, Structure
from robosystems.models.extensions.entity import Entity
from robosystems.models.extensions.roboledger.fact_set import FactSet
from robosystems.operations.information_block.reads import (
  get_information_block,
  list_information_blocks,
)
from robosystems.operations.roboledger.commands.report_import import (
  import_report,
  receive_shared_report,
)
from robosystems.operations.roboledger.reads import reports as report_reads
from robosystems.operations.roboledger.reports.facts import (
  FactRow as GridRow,
)
from robosystems.operations.roboledger.reports.facts import (
  PeriodSpec,
  ReportFact,
)
from robosystems.operations.roboledger.reports.guard_rails import validate_report
from tests.tenant_schema import claim_provisioned_schema, release_tenant_schema

pytestmark = pytest.mark.integration

GRAPH = "kgdddddddddddddddd73"
ISSUER = "ent_issuer_birch"
LINKED = "ent_linked_birch"
SENDER_GRAPH = "kg_birch"
SENDER_ENTITY = "entity_kg_birch"
CURRENT = (date(2025, 11, 1), date(2026, 10, 31))
PRIOR = (date(2024, 11, 1), date(2025, 10, 31))
LLC = ReportingStyleConstants.LLC_STYLE_ID
PARTNERSHIP = ReportingStyleConstants.PARTNERSHIP_STYLE_ID
DEFAULT = ReportingStyleConstants.DEFAULT_STYLE_ID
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
      # The receiving graph is a fund: its own Style is the partnership's.
      session.add(
        Entity(
          id="ent_fund",
          name="Fund I, LP",
          entity_type="partnership",
          reporting_style_id=PARTNERSHIP,
          is_parent=True,
          created_by="usr_1",
        )
      )
      session.add_all(
        [
          Entity(
            id=ISSUER,
            name="Birch Co",
            source="linked",
            is_parent=False,
            status="active",
            created_by="usr_1",
          ),
          Entity(
            id=LINKED,
            name="Birch Co",
            source="linked",
            is_parent=False,
            status="active",
            created_by="usr_1",
            metadata_={
              "source_graph_id": SENDER_GRAPH,
              "source_entity_id": SENDER_ENTITY,
            },
          ),
        ]
      )
      session.flush()
      yield session
  finally:
    with db.begin() as conn:
      release_tenant_schema(conn, GRAPH)
    db.dispose()


def _holon(*, reporting_style: str = LLC) -> str:
  """A year compared with the one before, as an LLC states it: the balance
  sheet on each year's last day, the income statement over the year."""

  def money(qname: str, label: str, period: str, balance: str) -> ConceptRow:
    return ConceptRow.model_validate(
      {"qname": qname, "label": label, "period_type": period, "balance": balance}
    )

  def at(concept: str, current: float, prior: float) -> list[FactRow]:
    return [
      FactRow(concept=concept, value=current, end=CURRENT[1], unit="USD", decimals=0),
      FactRow(concept=concept, value=prior, end=PRIOR[1], unit="USD", decimals=0),
    ]

  def over(concept: str, value: float) -> FactRow:
    return FactRow(
      concept=concept,
      value=value,
      start=CURRENT[0],
      end=CURRENT[1],
      unit="USD",
      decimals=0,
    )

  cash = "rs-gaap:CashAndCashEquivalentsAtCarryingValue"
  facts = [
    *at(cash, 600, 500),
    *at("rs-gaap:AccountsReceivableNetCurrent", 400, 300),
    *at("rs-gaap:Assets", 1000, 800),
    *at("rs-gaap:Liabilities", 300, 150),
    *at("rs-gaap:MembersEquity", 700, 650),
    *at("rs-gaap:LiabilitiesAndStockholdersEquity", 1000, 800),
    over("rs-gaap:Revenues", 250),
    over("rs-gaap:CostsAndExpenses", 200),
    over("rs-gaap:NetIncomeLoss", 50),
  ]
  model = build_report(
    ReportRows(
      report_id="birch-fy2026",
      entity=EntityRow(identifier="birch-co", name="Birch Co"),
      reporting_style=reporting_style,
      period_end=CURRENT[1],
      form="annual",
      attributed_to="birch-ledger",
      namespaces={"birch": "https://example.com/taxonomy/birch/v1/"},
      concepts=[
        ConceptRow(
          qname="birch:BalanceSheetHead", label="Balance Sheet", abstract=True
        ),
        money(cash, "Cash", "instant", "debit"),
        money(
          "rs-gaap:AccountsReceivableNetCurrent", "Receivables", "instant", "debit"
        ),
        money("rs-gaap:Assets", "Total assets", "instant", "debit"),
        money("rs-gaap:Liabilities", "Liabilities", "instant", "credit"),
        money("rs-gaap:MembersEquity", "Members' equity", "instant", "credit"),
        money(
          "rs-gaap:LiabilitiesAndStockholdersEquity",
          "Total liabilities and equity",
          "instant",
          "credit",
        ),
        money("rs-gaap:Revenues", "Revenue", "duration", "credit"),
        money("rs-gaap:CostsAndExpenses", "Expenses", "duration", "debit"),
        money("rs-gaap:NetIncomeLoss", "Net income", "duration", "credit"),
      ],
      sections=[
        SectionRow(
          name="Balance Sheet",
          block_type="balance_sheet",
          head="birch:BalanceSheetHead",
          lines=[
            LineRow(concept="rs-gaap:Assets"),
            LineRow(concept=cash, parent="rs-gaap:Assets", weight=1),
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
              concept="rs-gaap:MembersEquity",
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
      ],
      facts=facts,
    )
  )
  return to_holon(model)


def _uploaded(session, **holon) -> Report:
  result = import_report(
    session, GRAPH, holon_text=_holon(**holon), entity_id=ISSUER, created_by="usr_1"
  )
  report = session.get(Report, result.report_id)
  assert report is not None
  # As the app uploads an annual package: the year beside the one before.
  report.periods = [
    {
      "start": CURRENT[0].isoformat(),
      "end": CURRENT[1].isoformat(),
      "label": "Current",
    },
    {"start": PRIOR[0].isoformat(), "end": PRIOR[1].isoformat(), "label": "Prior"},
  ]
  session.flush()
  return report


def _shared(session, **holon) -> Report:
  """A share as ``share_report`` lands it: the sender's report row, then its
  holon read onto it with the sender's entity id on the facts."""
  report = Report(
    name="Birch Co FY2026",
    taxonomy_id="tax_sender_reporting_extension",
    period_type="annual",
    period_start=CURRENT[0],
    period_end=CURRENT[1],
    comparative=True,
    periods=[
      {
        "start": CURRENT[0].isoformat(),
        "end": CURRENT[1].isoformat(),
        "label": "Current",
      },
      {"start": PRIOR[0].isoformat(), "end": PRIOR[1].isoformat(), "label": "Prior"},
    ],
    generation_status="published",
    filing_status="filed",
    created_by="usr_1",
    origin="shared",
    source_graph_id=SENDER_GRAPH,
    source_report_id="rpt_sender_fy2026",
  )
  session.add(report)
  session.flush()
  receive_shared_report(
    session,
    _holon(**holon),
    report=report,
    entity_id=SENDER_ENTITY,
    created_by="usr_1",
  )
  session.flush()
  return report


def _by_qname(statement) -> dict[str, list[float | None]]:
  return {r.element_qname: r.values for r in statement.rows}


@pytest.mark.parametrize("door", [_uploaded, _shared], ids=["uploaded", "shared"])
def test_a_received_balance_sheet_reads_each_balance_on_its_column(tenant, door):
  """The file states a balance on its date alone; it belongs to the column
  ending that day, as the sender's own copy has it."""
  report = door(tenant)

  statement = report_reads.get_statement(tenant, GRAPH, report.id, "balance_sheet")

  assert statement is not None
  values = _by_qname(statement)
  assert values["rs-gaap:Assets"] == [1000.0, 800.0]
  assert values["rs-gaap:LiabilitiesAndStockholdersEquity"] == [1000.0, 800.0]
  assert statement.validation is not None
  assert statement.validation.status == "passed", statement.validation.failures

  # The year before ends on a balance and states no activity: named, not
  # failed, and not mistaken for a ledger whose books start later.
  income = report_reads.get_statement(tenant, GRAPH, report.id, "income_statement")
  assert income is not None and income.validation is not None
  assert not [f for f in income.validation.failures if f.startswith("[Prior]")]
  assert any(
    "'Prior' has no activity in the report as received" in w
    for w in income.validation.warnings
  )


@pytest.mark.parametrize("door", [_uploaded, _shared], ids=["uploaded", "shared"])
def test_a_received_report_shows_only_what_it_states(tenant, door):
  """A received report is the artifact that arrived: a total the sender
  never stated is not computed from its lines, a line it does not state is
  not shown, and a column with no fact reads null, not zero."""
  report = door(tenant)
  stated = {
    "rs-gaap:CashAndCashEquivalentsAtCarryingValue",
    "rs-gaap:AccountsReceivableNetCurrent",
    "rs-gaap:Assets",
    "rs-gaap:Liabilities",
    "rs-gaap:MembersEquity",
    "rs-gaap:LiabilitiesAndStockholdersEquity",
    "rs-gaap:Revenues",
    "rs-gaap:CostsAndExpenses",
    "rs-gaap:NetIncomeLoss",
  }

  for block_type in ("balance_sheet", "income_statement"):
    statement = report_reads.get_statement(tenant, GRAPH, report.id, block_type)
    assert statement is not None
    for row in statement.rows:
      if row.element_qname not in stated:
        # A heading over stated lines at most, with nothing of its own.
        assert row.values == [None, None], (block_type, row.element_qname)

  income = _by_qname(
    report_reads.get_statement(tenant, GRAPH, report.id, "income_statement")
  )
  assert income["rs-gaap:Revenues"] == [250.0, None]
  assert income["rs-gaap:NetIncomeLoss"] == [50.0, None]
  assert "rs-gaap:OperatingIncomeLoss" not in income


@pytest.mark.parametrize("door", [_uploaded, _shared], ids=["uploaded", "shared"])
def test_a_received_report_renders_under_the_senders_style(tenant, door):
  """An LLC's report reads as an LLC's, not under the corporate Default and
  not under the receiving fund's own partnership Style."""
  report = door(tenant)

  with patch.object(
    report_reads,
    "render_structure_view",
    wraps=report_reads.render_structure_view,
  ) as render:
    report_reads.get_statement(tenant, GRAPH, report.id, "balance_sheet")

  assert render.call_args.kwargs["reporting_style_id"] == LLC


def _style(session, report: Report) -> str:
  with patch.object(
    report_reads,
    "render_structure_view",
    wraps=report_reads.render_structure_view,
  ) as render:
    report_reads.get_statement(session, GRAPH, report.id, "balance_sheet")
  return render.call_args.kwargs["reporting_style_id"]


def test_a_style_this_graph_does_not_hold_falls_back_to_the_companys_form(tenant):
  """A sender's own authored Style does not travel; the company's legal form
  picks the Style, and with none known, the corporate Default, never the
  receiving fund's own partnership Style."""
  report = _uploaded(tenant, reporting_style="authored-package")
  issuer = tenant.get(Entity, ISSUER)
  assert issuer is not None

  def style() -> str:
    return _style(tenant, report)

  assert style() == DEFAULT
  issuer.entity_type = "llc"
  tenant.flush()
  assert style() == LLC


def test_a_recorded_style_that_cannot_render_is_not_used(tenant):
  """The file names a Style this graph holds with no statement composed for
  it: rendering under it would fail, so the company's form decides."""
  library = tenant.get(Structure, LLC)
  assert library is not None
  tenant.add(
    Structure(
      id="style_half_built",
      name="Half-built Style",
      block_type="reporting_style",
      taxonomy_id=library.taxonomy_id,
    )
  )
  tenant.flush()
  report = _uploaded(tenant, reporting_style="style_half_built")

  assert _style(tenant, report) == DEFAULT


def test_a_shared_in_companys_blocks_carry_its_facts(tenant):
  """The facts shared in keep the sender's entity id; reading the company
  through its row here finds them, as its block summaries count them."""
  report = _shared(tenant)
  balance_sheet = tenant.execute(
    select(Structure.id)
    .join(FactSet, FactSet.structure_id == Structure.id)
    .where(FactSet.report_id == report.id, Structure.block_type == "balance_sheet")
  ).scalar_one()

  envelope = get_information_block(tenant, balance_sheet, entity_id=LINKED)

  assert envelope is not None
  assert envelope.entity_id == LINKED
  assert envelope.fact_set is not None and envelope.fact_set.entity_id == LINKED
  assert len(envelope.facts) == 12
  listed = list_information_blocks(tenant, entity_id=LINKED, limit=200)
  assert balance_sheet in {e.id for e in listed if e.facts}


def _flow(start: date, end: date) -> ReportFact:
  return ReportFact(
    element_id="el_rev",
    element_qname="rs-gaap:Revenues",
    element_name="Revenues",
    classification="revenue",
    balance_type="credit",
    value=1.0,
    period_start=start,
    period_end=end,
    period_type="duration",
  )


_COLUMNS = [
  PeriodSpec(start=CURRENT[0], end=CURRENT[1], label="Current"),
  PeriodSpec(start=PRIOR[0], end=PRIOR[1], label="Prior"),
]


@pytest.mark.unit
class TestColumnsNotStated:
  def test_a_comparative_with_no_activity_is_set_aside(self):
    facts = [_flow(*CURRENT)]
    assert report_reads._columns_not_stated("cash_flow_statement", facts, _COLUMNS) == {
      1
    }

  def test_the_current_column_is_always_checked(self):
    """A report whose current year states balances and no flows is wrong,
    not partial: its roll-forward is checked and fails."""
    facts = [_flow(*PRIOR)]
    assert (
      report_reads._columns_not_stated("cash_flow_statement", facts, _COLUMNS) == set()
    )

  def test_the_current_column_is_the_latest_whatever_the_order(self):
    facts = [_flow(*PRIOR)]
    assert (
      report_reads._columns_not_stated(
        "cash_flow_statement", facts, list(reversed(_COLUMNS))
      )
      == set()
    )


@pytest.mark.unit
def test_an_income_statement_column_set_aside_names_no_balance():
  rows = [
    GridRow(
      element_id="el_rev",
      element_qname="rs-gaap:Revenues",
      element_name="Revenues",
      classification="revenue",
      balance_type="credit",
      values=[100.0, None],
    )
  ]
  result = validate_report(
    "income_statement", rows, period_labels=["Current", "Prior"], not_stated={1}
  )
  [said] = [w for w in result.warnings if "'Prior'" in w]
  assert "balance" not in said
  assert "has no activity in the report as received" in said
