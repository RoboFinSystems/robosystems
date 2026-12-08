"""Books that start from a balance sheet: one ``opening`` entry, dated the eve
of the first fiscal month, read as the books' starting balances and never as
activity. Runs against a tenant provisioned the way a graph's is, with a
services chart, so the statements are the real pivot through its mapping."""

from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.exc import OperationalError

from robosystems.config import env
from robosystems.db.extensions import extensions_session
from robosystems.models.api.extensions.chart_of_accounts import (
  InitializeChartOfAccountsRequest,
)
from robosystems.models.api.extensions.journal_entries import (
  CreateJournalEntryRequest,
  JournalEntryLineItemInput,
  OpeningBalanceInput,
  RecordOpeningBalanceRequest,
  ReverseJournalEntryRequest,
)
from robosystems.models.api.extensions.reports import CreateReportRequest
from robosystems.models.extensions import Element, Entity
from robosystems.models.extensions.roboledger.entry import Entry
from robosystems.models.extensions.roboledger.line_item import LineItem
from robosystems.operations.roboledger.commands.chart_of_accounts import (
  initialize_chart_of_accounts,
)
from robosystems.operations.roboledger.commands.fiscal_calendar import close_period
from robosystems.operations.roboledger.commands.journal_entries import (
  create_journal_entry,
  reverse_journal_entry,
)
from robosystems.operations.roboledger.commands.opening_balances import (
  OpeningBalanceError,
  OpeningBalanceLockedError,
  record_opening_balance,
)
from robosystems.operations.roboledger.commands.reports import create_report
from robosystems.operations.roboledger.fiscal_calendar import (
  FiscalCalendarService,
  PeriodCloseService,
)
from robosystems.operations.roboledger.reads.reports import (
  get_live_financial_statement,
  get_report_package,
  get_statement,
)
from robosystems.operations.roboledger.reports.fact_grid import (
  generate_report_facts,
)
from robosystems.operations.roboledger.reports.facts import (
  PeriodSpec,
)
from robosystems.operations.taxonomy_block.coa_mappings import (
  BOOK_FRAMEWORK,
  find_entity_mapping,
)
from tests.tenant_schema import claim_provisioned_schema, release_tenant_schema

pytestmark = pytest.mark.integration

GRAPH = "kgdddddddddddddddd49"
PARENT = "ent_cedar"
EVE = date(2026, 6, 30)
JULY = (date(2026, 7, 1), date(2026, 7, 31))
_COMMANDS = "robosystems.operations.roboledger.commands.fiscal_calendar"
CASH = "rs-gaap:CashAndCashEquivalentsAtCarryingValue"


@pytest.fixture()
def tenant():
  url = env.EXTENSIONS_DATABASE_URL
  if not url:
    pytest.skip("EXTENSIONS_DATABASE_URL not configured")
  engine = create_engine(url)
  try:
    with engine.connect() as probe:
      probe.execute(text("SELECT 1"))
  except OperationalError as exc:
    engine.dispose()
    pytest.skip(f"extensions database unreachable: {exc.orig}")
  try:
    claim_provisioned_schema(GRAPH)
    with extensions_session(GRAPH) as session:
      session.add(
        Entity(
          id=PARENT,
          name="Cedar Advisory LLC",
          entity_type="llc",
          is_parent=True,
          created_by="usr_1",
        )
      )
      session.flush()
      chart = initialize_chart_of_accounts(
        session, InitializeChartOfAccountsRequest(template="services"), "usr_1"
      ).taxonomy_id
      service = FiscalCalendarService()
      service.initialize(session, GRAPH, actor_id="usr_1", entity_id=PARENT)
      service.ensure_fiscal_periods(
        session,
        GRAPH,
        start_period="2026-07",
        end_period="2026-08",
        entity_id=PARENT,
      )
      session.commit()
    yield chart
  finally:
    with engine.begin() as conn:
      release_tenant_schema(conn, GRAPH)
    engine.dispose()


@pytest.fixture(autouse=True)
def _no_platform():
  with (
    patch(f"{_COMMANDS}.exclusive_period_fence"),
    patch("robosystems.operations.extensions.staleness.mark_graph_stale"),
    patch(
      "robosystems.operations.roboledger.reads.fiscal_calendar.keeper_sync_state",
      return_value=(False, None),
    ),
  ):
    yield


def _account(session, chart_id: str, code: str) -> str:
  return str(
    session.execute(
      select(Element.id).where(Element.taxonomy_id == chart_id, Element.code == code)
    ).scalar_one()
  )


def _opening(session, chart, **over) -> RecordOpeningBalanceRequest:
  """Cash 60,000, equipment 90,000 less 30,000 depreciated, against owner's
  equity 100,000 and retained earnings 20,000."""
  a = lambda code: _account(session, chart, code)  # noqa: E731
  body = {
    "balances": [
      OpeningBalanceInput(element_id=a("1000"), debit_amount=6_000_000),
      OpeningBalanceInput(element_id=a("1300"), debit_amount=9_000_000),
      OpeningBalanceInput(element_id=a("1350"), credit_amount=3_000_000),
      OpeningBalanceInput(element_id=a("3000"), credit_amount=10_000_000),
      OpeningBalanceInput(element_id=a("3100"), credit_amount=2_000_000),
    ],
    **over,
  }
  return RecordOpeningBalanceRequest(**body)


def _july_revenue(session, chart) -> None:
  create_journal_entry(
    session,
    CreateJournalEntryRequest(
      posting_date=date(2026, 7, 15),
      memo="Advisory fee received",
      status="posted",
      line_items=[
        JournalEntryLineItemInput(
          element_id=_account(session, chart, "1000"), debit_amount=500_000
        ),
        JournalEntryLineItemInput(
          element_id=_account(session, chart, "4000"), credit_amount=500_000
        ),
      ],
    ),
    "usr_1",
  )


def _statement(session, statement_type: str):
  return get_live_financial_statement(
    session,
    graph_id=GRAPH,
    statement_type=statement_type,
    period_start=JULY[0],
    period_end=JULY[1],
  )


def _values(response) -> dict[str, list[float | None]]:
  return {f.qname: f.values for f in response.facts}


def test_the_opening_is_the_books_starting_balance_not_activity(tenant):
  """Dated the eve of July, the opening is June 30's balance sheet. July's
  cash flow moves only July's cash, with no capex or stock issued out of
  the opening; June's flows reach back before the books, so their column is
  left out; and the equity statement opens on the opening's equity."""
  with extensions_session(GRAPH) as session:
    entry = record_opening_balance(session, _opening(session, tenant), "usr_1")
    _july_revenue(session, tenant)
    session.commit()

    assert (entry.posting_date, entry.type) == (EVE, "opening")

    balance_sheet = _statement(session, "balance_sheet")
    assert [p.end for p in balance_sheet.periods] == [JULY[1], EVE]
    assert _values(balance_sheet)[CASH] == [65_000.0, 60_000.0]

    cash_flow = _statement(session, "cash_flow_statement")
    assert [p.start for p in cash_flow.omitted_periods] == [date(2026, 6, 1)]
    flows = _values(cash_flow)
    assert (
      flows[
        "rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect"
      ][0]
      == 5_000.0
    )
    assert "rs-gaap:PaymentsToAcquirePropertyPlantAndEquipment" not in flows
    assert cash_flow.validation.warnings == []

    equity = _statement(session, "equity_statement")
    opening = next(f for f in equity.facts if f.period_role == "start")
    closing = next(f for f in equity.facts if f.period_role == "end")
    assert (opening.values[0], closing.values[0]) == (120_000.0, 125_000.0)
    assert equity.validation.status == "passed"


def test_a_difference_needs_an_equity_account_and_income_is_refused(tenant):
  with extensions_session(GRAPH) as session:
    a = lambda code: _account(session, tenant, code)  # noqa: E731
    short = [OpeningBalanceInput(element_id=a("1000"), debit_amount=1_000)]
    with pytest.raises(OpeningBalanceError, match="name the equity"):
      record_opening_balance(
        session, RecordOpeningBalanceRequest(balances=short), "usr_1"
      )
    with pytest.raises(OpeningBalanceError, match="income or expense"):
      record_opening_balance(
        session,
        RecordOpeningBalanceRequest(
          balances=[
            OpeningBalanceInput(element_id=a("1000"), debit_amount=1_000),
            OpeningBalanceInput(element_id=a("4000"), credit_amount=1_000),
          ]
        ),
        "usr_1",
      )
    absorbed = record_opening_balance(
      session,
      RecordOpeningBalanceRequest(balances=short, equity_element_id=a("3000")),
      "usr_1",
    )
    assert sorted(
      (li.debit_amount, li.credit_amount) for li in absorbed.line_items
    ) == [(0, 1_000), (1_000, 0)]


def test_recording_again_replaces_it_until_the_first_close(tenant):
  service = FiscalCalendarService()
  with extensions_session(GRAPH) as session:
    record_opening_balance(session, _opening(session, tenant), "usr_1")
    record_opening_balance(
      session, _opening(session, tenant, memo="Opening balances, corrected"), "usr_1"
    )
    session.commit()
    openings = dict(
      session.execute(
        select(Entry.memo, Entry.status).where(
          Entry.entity_id == PARENT, Entry.type == "opening"
        )
      ).all()
    )
    # The first is kept, out of the books; the second is the opening.
    assert openings == {
      "Opening balances": "superseded",
      "Opening balances, corrected": "posted",
    }

    close_period(
      session,
      MagicMock(),
      GRAPH,
      "2026-07",
      actor_id="usr_1",
      allow_stale_sync=False,
      note=None,
      service=service,
      close_service=PeriodCloseService(service),
      entity_id=PARENT,
    )
    with pytest.raises(OpeningBalanceLockedError):
      record_opening_balance(session, _opening(session, tenant), "usr_1")


def test_moving_the_calendar_start_moves_the_opening(tenant):
  with extensions_session(GRAPH) as session:
    record_opening_balance(session, _opening(session, tenant), "usr_1")
    FiscalCalendarService().change_start(
      session, GRAPH, "2026-06", actor_id="usr_1", entity_id=PARENT
    )
    session.commit()
    openings = session.execute(
      select(Entry.id, Entry.posting_date, Entry.status, Entry.supersession).where(
        Entry.type == "opening"
      )
    ).all()
    live = [o for o in openings if o.status == "posted"]
    moved = [o for o in openings if o.status == "superseded"]
    assert [o.posting_date for o in live] == [date(2026, 5, 31)]
    # The old one is kept on its old date, naming the entry that replaced it.
    assert [o.posting_date for o in moved] == [date(2026, 6, 30)]
    assert moved[0].supersession["op"] == "opening_moved"
    assert moved[0].supersession["replacement_entry_ids"] == [live[0].id]

    def lines(entry_id):
      return sorted(
        session.execute(
          select(
            LineItem.element_id, LineItem.debit_amount, LineItem.credit_amount
          ).where(LineItem.entry_id == entry_id)
        ).all()
      )

    assert lines(live[0].id) == lines(moved[0].id)


def test_the_opening_cannot_be_reversed(tenant):
  with extensions_session(GRAPH) as session:
    entry = record_opening_balance(session, _opening(session, tenant), "usr_1")
    with pytest.raises(ValueError, match="opening balance"):
      reverse_journal_entry(
        session,
        ReverseJournalEntryRequest(entry_id=entry.id, posting_date=date(2026, 7, 1)),
        "usr_1",
      )


def test_an_opening_that_is_not_posted_is_never_replaced(tenant):
  """Only a posted opening is superseded; anything else is refused, never
  left in the books beside a second opening."""
  with extensions_session(GRAPH) as session:
    entry = record_opening_balance(session, _opening(session, tenant), "usr_1")
    session.execute(
      text("UPDATE entries SET status = 'reversed' WHERE id = :e"), {"e": entry.id}
    )
    with pytest.raises(OpeningBalanceError, match="reversed"):
      record_opening_balance(session, _opening(session, tenant), "usr_1")


def test_the_database_holds_an_entity_to_one_opening(tenant):
  """Two records that race past the read still leave one: the second
  opening entry for the entity is refused at insert."""
  from sqlalchemy.exc import IntegrityError

  with extensions_session(GRAPH) as session:
    entry = record_opening_balance(session, _opening(session, tenant), "usr_1")
    session.commit()
    with pytest.raises(IntegrityError):
      session.add(
        Entry(
          entity_id=PARENT,
          transaction_id=None,
          type="opening",
          status="posted",
          posting_date=entry.posting_date,
          memo="a second opening",
          created_by="usr_1",
        )
      )
      session.flush()
    session.rollback()


def test_a_window_entirely_before_the_books_is_inconclusive(tenant):
  """June reaches back before July's books in every column, so nothing is
  rendered and the statement says why rather than passing vacuously."""
  with extensions_session(GRAPH) as session:
    record_opening_balance(session, _opening(session, tenant), "usr_1")
    session.commit()
    response = get_live_financial_statement(
      session,
      graph_id=GRAPH,
      statement_type="income_statement",
      period_start=date(2026, 6, 1),
      period_end=date(2026, 6, 30),
    )
    assert response.periods == []
    assert len(response.omitted_periods) == 2
    assert response.validation is not None
    assert (response.validation.passed, response.validation.status) == (
      False,
      "inconclusive",
    )


def test_a_report_column_reaching_before_the_books_carries_no_flows(tenant):
  """A saved report's comparison column starting before the books keeps the
  opening balance sheet but no flows: no partial activity, and no plug for
  the opening's cash appearing out of nothing. July's column is unchanged."""
  with extensions_session(GRAPH) as session:
    record_opening_balance(session, _opening(session, tenant), "usr_1")
    _july_revenue(session, tenant)
    session.commit()
    mapping = find_entity_mapping(session, PARENT, BOOK_FRAMEWORK)
    assert mapping is not None
    taxonomy_id = session.execute(
      text(
        "SELECT id FROM taxonomies WHERE standard = 'rs-gaap-presentation' "
        "ORDER BY version DESC LIMIT 1"
      )
    ).scalar_one()
    june = PeriodSpec(start=date(2026, 6, 1), end=EVE, label="Prior")
    july = PeriodSpec(start=JULY[0], end=JULY[1], label="Current")
    facts = generate_report_facts(
      session, str(taxonomy_id), str(mapping.id), [july, june], entity_id=PARENT
    ).facts

  assert not [
    f.element_qname
    for f in facts
    if f.period_type == "duration" and f.period_start == june.start
  ]
  assert not [
    f
    for f in facts
    if f.element_qname == "rs-gaap:IncreaseDecreaseInOtherOperatingCapitalNet"
  ]
  cash = {f.period_end: f.value for f in facts if f.element_qname == CASH}
  assert cash == {EVE: 60_000.0, JULY[1]: 65_000.0}
  net_change = [
    f.value
    for f in facts
    if f.element_qname
    == "rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalentsPeriodIncreaseDecreaseIncludingExchangeRateEffect"
  ]
  assert net_change == [5_000.0]


def test_a_column_straddling_the_books_start_carries_only_its_balances(tenant):
  """June 1 to July 31 ends inside the books, but its flows would be July's
  labelled as two months: the column keeps its balance sheet only."""
  with extensions_session(GRAPH) as session:
    record_opening_balance(session, _opening(session, tenant), "usr_1")
    _july_revenue(session, tenant)
    session.commit()
    mapping = find_entity_mapping(session, PARENT, BOOK_FRAMEWORK)
    assert mapping is not None
    taxonomy_id = session.execute(
      text(
        "SELECT id FROM taxonomies WHERE standard = 'rs-gaap-presentation' "
        "ORDER BY version DESC LIMIT 1"
      )
    ).scalar_one()
    straddling = PeriodSpec(start=date(2026, 6, 1), end=JULY[1], label="Current")
    facts = generate_report_facts(
      session, str(taxonomy_id), str(mapping.id), [straddling], entity_id=PARENT
    ).facts

  assert {f.period_type for f in facts} == {"instant"}
  cash = {f.period_end: f.value for f in facts if f.element_qname == CASH}
  assert cash[JULY[1]] == 65_000.0


def test_a_saved_report_checks_only_the_columns_its_books_cover(tenant):
  """July's report compared with June: June starts before the books, so
  each statement names it once and checks July alone, and the equity
  statement rolls July forward from the opening, as a statement or a block."""
  with extensions_session(GRAPH) as session:
    record_opening_balance(session, _opening(session, tenant), "usr_1")
    _july_revenue(session, tenant)
    session.commit()
    mapping = find_entity_mapping(session, PARENT, BOOK_FRAMEWORK)
    assert mapping is not None
    with patch(
      "robosystems.operations.roboledger.commands.reports._stamp_report_bundle"
    ):
      report = create_report(
        session,
        CreateReportRequest(
          name="July",
          taxonomy_id="rs-gaap",
          mapping_id=str(mapping.id),
          period_start=JULY[0],
          period_end=JULY[1],
          period_type="monthly",
          comparative=True,
        ),
        graph_id=GRAPH,
        created_by="usr_1",
      )
    statements = {
      block_type: get_statement(session, GRAPH, report.id, block_type)
      for block_type in ("income_statement", "cash_flow_statement", "equity_statement")
    }
    package = get_report_package(session, report.id)

  for block_type, statement in statements.items():
    assert statement is not None and statement.validation is not None, block_type
    assert statement.validation.status == "passed", (
      block_type,
      statement.validation.failures,
    )
    assert any("starts before the books" in w for w in statement.validation.warnings)
  # June holds no fact: its column reads null, not a zero the books never
  # stated.
  income = {r.element_qname: r.values for r in statements["income_statement"].rows}
  assert income["rs-gaap:Revenues"] == [5000.0, None]
  assert income["rs-gaap:NetIncomeLoss"] == [5000.0, None]
  equity = next(
    i.block for i in package.items if i.block.block_type == "equity_statement"
  )
  rendering = equity.view.rendering
  assert rendering.validation.status == "passed", rendering.validation.failures
  balances = {
    r.element_name.rsplit(", ", 1)[-1]: r.values[-1]
    for r in rendering.rows
    if r.element_name.endswith(" balance")
  }
  assert balances == {"beginning balance": 120_000.0, "ending balance": 125_000.0}
