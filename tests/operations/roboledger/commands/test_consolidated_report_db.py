"""A report made for the consolidation entity is the group's consolidated
statements, on a provisioned tenant with the taxonomy library: a parent with a
seventy-percent member it funded in June and the group's consolidation entity,
the group closed through July. The report sums the members and the
consolidating entries as the live consolidated statement does, is named for
the group, is listed on the parent, and stays consolidated on regenerate."""

from __future__ import annotations

from datetime import UTC, date, datetime
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.exc import OperationalError

from robosystems.config import env
from robosystems.db.extensions import extensions_session
from robosystems.models.api.extensions.chart_of_accounts import (
  InitializeChartOfAccountsRequest,
)
from robosystems.models.api.extensions.consolidation import (
  ProposeConsolidationEntriesRequest,
  RecordDeconsolidationRequest,
)
from robosystems.models.api.extensions.entity import CreateEntityRequest
from robosystems.models.api.extensions.reports import CreateReportRequest
from robosystems.models.api.extensions.taxonomies import (
  CreateMappingAssociationOperation,
)
from robosystems.models.api.taxonomy_block import (
  TaxonomyBlockElementRequest,
  UpdateTaxonomyBlockRequest,
)
from robosystems.models.extensions import Element, Entity, Fact
from robosystems.models.extensions.roboledger import Entry, LineItem
from robosystems.models.extensions.roboledger.agent import Agent
from robosystems.models.extensions.roboledger.event import Event
from robosystems.models.extensions.roboledger.fact_set import FactSet
from robosystems.operations.roboledger.commands.chart_of_accounts import (
  initialize_chart_of_accounts,
)
from robosystems.operations.roboledger.commands.consolidation import (
  propose_consolidation_entries,
  record_deconsolidation,
)
from robosystems.operations.roboledger.commands.entity import create_entity
from robosystems.operations.roboledger.commands.fiscal_calendar import close_period
from robosystems.operations.roboledger.commands.reports import (
  create_report,
  regenerate_report,
)
from robosystems.operations.roboledger.commands.taxonomies import (
  create_mapping_association,
)
from robosystems.operations.roboledger.fiscal_calendar import (
  FiscalCalendarService,
  PeriodCloseService,
)
from robosystems.operations.roboledger.reads import consolidation as engine
from robosystems.operations.roboledger.reads.reports import (
  get_consolidation_worksheet,
  get_live_financial_statement,
  list_reports,
)
from robosystems.operations.roboledger.reports.statement_sets import (
  ConsolidatedPeriodSpansMembershipError,
)
from robosystems.operations.taxonomy_block.coa_mappings import (
  BOOK_FRAMEWORK,
  find_entity_mapping,
)
from robosystems.operations.taxonomy_block.commands import update_taxonomy_block
from robosystems.routers.extensions.roboledger.operations.reports import (
  RegenerateReportOperation,
)
from tests.tenant_schema import claim_provisioned_schema, release_tenant_schema

pytestmark = pytest.mark.integration

GRAPH = "kgdddddddddddddddd62"
_COMMANDS = "robosystems.operations.roboledger.commands.fiscal_calendar"
_BUNDLE = "robosystems.operations.roboledger.commands.reports._stamp_report_bundle"
JUNE_20 = date(2026, 6, 20)
JULY = (date(2026, 7, 1), date(2026, 7, 31))
AUGUST = (date(2026, 8, 1), date(2026, 8, 31))
NCI = "rs-gaap:MinorityInterest"


@pytest.fixture()
def group():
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
      patch(f"{_COMMANDS}.exclusive_period_fence"),
      patch("robosystems.operations.extensions.staleness.mark_graph_stale"),
      patch(
        "robosystems.operations.roboledger.reads.fiscal_calendar.keeper_sync_state",
        return_value=(False, None),
      ),
      patch(_BUNDLE),
      extensions_session(GRAPH) as session,
    ):
      g = _seed(session)
      _books(g)
      yield g
  finally:
    with db.begin() as conn:
      release_tenant_schema(conn, GRAPH)
    db.dispose()


def _seed(session) -> dict:
  service = FiscalCalendarService()
  ids = {}
  for key, body in (
    ("parent", CreateEntityRequest(name="Harbor Holdings", entity_type="llc")),
    (
      "member",
      CreateEntityRequest(name="Maple Court LLC", entity_type="llc", ownership_pct=70),
    ),
    (
      "adjustments",
      CreateEntityRequest(
        name="Consolidation Adjustments", entity_role="consolidation"
      ),
    ),
  ):
    ids[key] = create_entity(session, body, "usr_1").id
  charts = {}
  for key, template in (
    ("parent", "services"),
    ("member", "services"),
    ("adjustments", "consolidation"),
  ):
    charts[key] = initialize_chart_of_accounts(
      session,
      InitializeChartOfAccountsRequest(template=template, entity_id=ids[key]),
      "usr_1",
    ).taxonomy_id
  _add_investment_account(session, ids["parent"], charts["parent"])
  for key in ("parent", "member"):
    service.initialize(
      session, GRAPH, closed_through="2026-05", actor_id="usr_1", entity_id=ids[key]
    )
    service.ensure_fiscal_periods(
      session,
      GRAPH,
      start_period="2026-05",
      end_period="2026-08",
      closed_through="2026-05",
      entity_id=ids[key],
    )
  # The group's first month is July; June's history is its opening.
  service.initialize(
    session, GRAPH, closed_through=None, actor_id="usr_1", entity_id=ids["adjustments"]
  )
  service.ensure_fiscal_periods(
    session,
    GRAPH,
    start_period="2026-07",
    end_period="2026-08",
    closed_through=None,
    entity_id=ids["adjustments"],
  )
  session.commit()
  return {"ids": ids, "charts": charts, "service": service, "session": session}


def _add_investment_account(session, entity_id: str, chart_id: str) -> None:
  cash = session.execute(
    select(Element).where(Element.taxonomy_id == chart_id, Element.code == "1000")
  ).scalar_one()
  namespace = cash.qname.split(":")[0]
  update_taxonomy_block(
    session,
    UpdateTaxonomyBlockRequest(
      taxonomy_id=chart_id,
      elements_to_add=[
        TaxonomyBlockElementRequest(
          qname=f"{namespace}:1600",
          name="Investment in Maple Court",
          trait="asset",
          balance_type="debit",
          code="1600",
          sub_classification="other_noncurrent_assets",
        )
      ],
    ),
    "usr_1",
  )
  account = session.execute(
    select(Element.id).where(Element.taxonomy_id == chart_id, Element.code == "1600")
  ).scalar_one()
  target = session.execute(
    select(Element.id).where(Element.qname == engine.INVESTMENT_IN_SUBSIDIARIES)
  ).scalar_one()
  mapping = find_entity_mapping(session, entity_id, BOOK_FRAMEWORK)
  create_mapping_association(
    session,
    CreateMappingAssociationOperation(
      mapping_id=str(mapping.id),
      from_element_id=str(account),
      to_element_id=str(target),
    ),
    "usr_1",
  )


def _post(g, key: str, on: date, lines: list[tuple[str, int]], agent: str | None):
  session, entity_id = g["session"], g["ids"][key]
  agent_id = (
    session.execute(
      select(Agent.id).where(
        Agent.agent_type == "self", Agent.external_id == g["ids"][agent]
      )
    ).scalar_one()
    if agent
    else None
  )
  event = Event(
    entity_id=entity_id,
    event_type="journal_entry_recorded",
    event_category="adjustment",
    occurred_at=datetime(on.year, on.month, on.day, tzinfo=UTC),
    status="fulfilled",
    source="manual",
    agent_id=agent_id,
    created_by="test",
  )
  session.add(event)
  session.flush()
  entry = Entry(
    entity_id=entity_id,
    status="posted",
    posting_date=on,
    triggered_by_event_id=event.id,
    created_by="test",
  )
  session.add(entry)
  session.flush()
  for order, (code, amount) in enumerate(lines, 1):
    account = session.execute(
      select(Element.id).where(
        Element.taxonomy_id == g["charts"][key], Element.code == code
      )
    ).scalar_one()
    session.add(
      LineItem(
        entry_id=entry.id,
        element_id=account,
        debit_amount=max(amount, 0),
        credit_amount=max(-amount, 0),
        line_order=order,
      )
    )
  session.commit()


def _close(g, key: str, period: str):
  return close_period(
    g["session"],
    MagicMock(),
    GRAPH,
    period,
    actor_id="usr_1",
    allow_stale_sync=False,
    note=None,
    service=g["service"],
    close_service=PeriodCloseService(g["service"]),
    entity_id=g["ids"][key],
  )


def _books(g) -> None:
  """June: the parent puts 7,000 into the member and an outside owner 3,000.
  July: the member earns 1,000. The companies close June and July, the
  group July."""
  _post(g, "parent", JUNE_20, [("1600", 700_000), ("1000", -700_000)], "member")
  _post(g, "member", JUNE_20, [("1000", 700_000), ("3000", -700_000)], "parent")
  _post(g, "member", JUNE_20, [("1000", 300_000), ("3000", -300_000)], None)
  _post(g, "member", date(2026, 7, 15), [("1000", 100_000), ("4000", -100_000)], None)
  for period in ("2026-06", "2026-07"):
    _close(g, "member", period)
    _close(g, "parent", period)
  propose_consolidation_entries(
    g["session"], ProposeConsolidationEntriesRequest(period="2026-07"), "usr_1"
  )
  assert _close(g, "adjustments", "2026-07").statements_stamped


def _report(g, key: str, start: date = JULY[0]):
  mapping = find_entity_mapping(g["session"], g["ids"][key], BOOK_FRAMEWORK)
  return create_report(
    g["session"],
    CreateReportRequest(
      name="July",
      mapping_id=str(mapping.id),
      period_start=start,
      period_end=JULY[1],
      period_type="monthly",
      comparative=False,
    ),
    graph_id=GRAPH,
    created_by="usr_1",
  )


def _facts(g, report_id: str) -> dict[str, float]:
  rows = g["session"].execute(
    select(Element.qname, Fact.value)
    .join(Element, Element.id == Fact.element_id)
    .join(FactSet, FactSet.id == Fact.fact_set_id)
    .where(FactSet.report_id == report_id, Fact.period_end == JULY[1])
    .distinct()
  )
  return {qname: float(value) for qname, value in rows}


def _consolidated(g, statement_type: str) -> dict[str, float]:
  live = get_live_financial_statement(
    g["session"],
    graph_id=GRAPH,
    statement_type=statement_type,
    period_start=JULY[0],
    period_end=JULY[1],
    entity_id=g["ids"]["parent"],
    scope="consolidated",
  )
  july = next(i for i, p in enumerate(live.periods) if p.end == JULY[1])
  return {f.qname: f.values[july] for f in live.facts if not f.is_subtotal}


def test_the_consolidation_entitys_report_is_the_consolidated_group(group):
  report = _report(group, "adjustments")

  assert report.entity_name == "Harbor Holdings (consolidated)"
  facts = _facts(group, report.id)
  # The members' books, not the eliminations alone: the member's revenue is
  # the group's, and the investment in it is eliminated.
  for qname, value in _consolidated(group, "balance_sheet").items():
    assert facts.get(qname, 0.0) * 100 == pytest.approx(value * 100), qname
  assert facts.get(NCI, 0.0) != 0.0
  assert facts.get(engine.INVESTMENT_IN_SUBSIDIARIES, 0.0) == 0.0


def test_the_parent_lists_the_groups_consolidated_reports(group):
  consolidated = _report(group, "adjustments")
  own = _report(group, "parent")

  listed = {
    r.id
    for r in list_reports(group["session"], entity_id=group["ids"]["parent"]).reports
  }
  assert {consolidated.id, own.id} <= listed
  member_listed = {
    r.id
    for r in list_reports(group["session"], entity_id=group["ids"]["member"]).reports
  }
  assert consolidated.id not in member_listed


def test_regenerating_keeps_it_consolidated(group):
  report = _report(group, "adjustments")
  before = _facts(group, report.id)

  regenerated = regenerate_report(
    group["session"],
    RegenerateReportOperation(report_id=report.id),
    graph_id=GRAPH,
    created_by="usr_1",
  )

  assert regenerated.entity_name == "Harbor Holdings (consolidated)"
  assert _facts(group, report.id) == before


def test_a_consolidated_read_warns_of_consolidating_entries_still_drafts(group):
  """A draft elimination is not in the figures, which still foot: the read
  passes with a warning that names the drafts, the worksheet too."""
  session = group["session"]
  session.add(
    Entry(
      entity_id=group["ids"]["adjustments"],
      status="draft",
      posting_date=JULY[1],
      created_by="test",
    )
  )
  session.commit()

  live = get_live_financial_statement(
    session,
    graph_id=GRAPH,
    statement_type="income_statement",
    period_start=JULY[0],
    period_end=JULY[1],
    entity_id=group["ids"]["parent"],
    scope="consolidated",
  )
  worksheet = get_consolidation_worksheet(
    session,
    graph_id=GRAPH,
    statement_type="income_statement",
    period_start=JULY[0],
    period_end=JULY[1],
  )

  for validation in (live.validation, worksheet.validation):
    assert validation.status == "passed"
    assert any("1 consolidating entry is a draft" in w for w in validation.warnings)


def test_a_column_spanning_a_member_joining_is_refused(group):
  """Joined in July, the member is summed for July; a June-to-July column
  would hold part of its time, which a consolidated column cannot state."""
  member = group["session"].get(Entity, group["ids"]["member"])
  member.joined_on = date(2026, 7, 1)
  group["session"].commit()

  with pytest.raises(ConsolidatedPeriodSpansMembershipError):
    _report(group, "adjustments", start=date(2026, 6, 1))


def test_a_consolidated_figure_opens_on_each_entitys_own_accounts(group):
  ids = group["ids"]
  live = get_live_financial_statement(
    group["session"],
    graph_id=GRAPH,
    statement_type="balance_sheet",
    period_start=JULY[0],
    period_end=JULY[1],
    entity_id=ids["parent"],
    scope="consolidated",
    include_sources=True,
  )
  rows = {f.qname: f for f in live.facts}
  july = next(i for i, p in enumerate(live.periods) if p.end == JULY[1])

  cash = rows["rs-gaap:CashAndCashEquivalentsAtCarryingValue"]
  assert cash.origin == "accounts"
  assert [(s.entity_id, s.code, s.value) for s in cash.sources[july]] == [
    (ids["member"], "1000", 11_000.0),
    (ids["parent"], "1000", -7_000.0),
  ]
  [nci] = rows[NCI].sources[july]
  assert (nci.entity_id, nci.value) == (ids["adjustments"], 3_300.0)
  assert rows["rs-gaap:Assets"].origin == "subtotal"


def test_a_member_lists_sources_only_in_the_columns_it_is_summed_into(group):
  """Joined in July, the member's cash is in July's balance sheet and not
  June's, and so are its accounts."""
  ids = group["ids"]
  member = group["session"].get(Entity, ids["member"])
  member.joined_on = date(2026, 7, 1)
  group["session"].commit()

  live = get_live_financial_statement(
    group["session"],
    graph_id=GRAPH,
    statement_type="balance_sheet",
    period_start=JULY[0],
    period_end=JULY[1],
    entity_id=ids["parent"],
    scope="combined",
    include_sources=True,
  )
  cash = next(
    f for f in live.facts if f.qname == "rs-gaap:CashAndCashEquivalentsAtCarryingValue"
  )

  july, june = (
    [(s.entity_id, s.value) for s in cash.sources[i]] for i in range(len(cash.values))
  )
  assert cash.values == [4_000.0, -7_000.0]
  assert july == [(ids["member"], 11_000.0), (ids["parent"], -7_000.0)]
  assert june == [(ids["parent"], -7_000.0)]


def _open_the_member_on(g, eve: date, lines: list[tuple[str, int]]) -> None:
  """An opening balance in the member's books, as record-opening-balance
  writes one: its balance sheet when the group acquired it."""
  session = g["session"]
  entry = Entry(
    entity_id=g["ids"]["member"],
    type="opening",
    status="posted",
    posting_date=eve,
    created_by="test",
  )
  session.add(entry)
  session.flush()
  for order, (code, amount) in enumerate(lines, 1):
    account = session.execute(
      select(Element.id).where(
        Element.taxonomy_id == g["charts"]["member"], Element.code == code
      )
    ).scalar_one()
    session.add(
      LineItem(
        entry_id=entry.id,
        element_id=account,
        debit_amount=max(amount, 0),
        credit_amount=max(-amount, 0),
        line_order=order,
      )
    )
  session.commit()


def test_an_acquired_members_cash_arrives_as_cash_acquired(group):
  """Acquired on 1 July with its books opening on 30 June, the member's cash
  then is the group's cash acquired, an investing inflow, and July opens on
  the group's own June close: 15,000 on the member's books, the 10,000 its
  June entries left and the 5,000 its opening adds."""
  ids = group["ids"]
  member = group["session"].get(Entity, ids["member"])
  member.joined_on = date(2026, 7, 1)
  _open_the_member_on(group, date(2026, 6, 30), [("1000", 500_000), ("3000", -500_000)])

  acquired = "rs-gaap:PaymentsToAcquireBusinessesNetOfCashAcquired"
  cash = "rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents"
  for scope in ("combined", "consolidated"):
    live = get_live_financial_statement(
      group["session"],
      graph_id=GRAPH,
      statement_type="cash_flow_statement",
      period_start=JULY[0],
      period_end=JULY[1],
      entity_id=ids["parent"],
      scope=scope,
    )
    rows = {(f.qname, f.period_role): f.values[0] for f in live.facts}
    assert rows[(cash, "start")] == -7_000.0, scope
    assert rows[(acquired, None)] == 15_000.0, scope
    assert rows[(cash, "end")] == 9_000.0, scope
    assert live.validation.status == "passed", live.validation.failures
  # The group's report reads it the same way. Its fact states the concept:
  # cash acquired is a payment for the business of less than none.
  assert _facts(group, _report(group, "adjustments").id)[acquired] == -15_000.0


def test_a_member_formed_in_the_group_opens_on_its_own_cash(group):
  """Joined on 1 July with no opening balance, the member's June entries are
  balances it brought, not an acquisition the books record: no cash acquired."""
  ids = group["ids"]
  member = group["session"].get(Entity, ids["member"])
  member.joined_on = date(2026, 7, 1)
  group["session"].commit()

  live = get_live_financial_statement(
    group["session"],
    graph_id=GRAPH,
    statement_type="cash_flow_statement",
    period_start=JULY[0],
    period_end=JULY[1],
    entity_id=ids["parent"],
    scope="combined",
  )
  assert "rs-gaap:PaymentsToAcquireBusinessesNetOfCashAcquired" not in {
    f.qname for f in live.facts
  }


def test_balances_acquired_beside_cash_move_no_flow_in_the_joining_month(group):
  """Receivables, equipment and payables in the opening are where the month's
  changes are measured from: only the cash is a flow on joining."""
  ids = group["ids"]
  member = group["session"].get(Entity, ids["member"])
  member.joined_on = date(2026, 7, 1)
  _open_the_member_on(
    group,
    date(2026, 6, 30),
    [
      ("1000", 500_000),
      ("1100", 200_000),
      ("1300", 300_000),
      ("2000", -100_000),
      ("3000", -900_000),
    ],
  )

  live = get_live_financial_statement(
    group["session"],
    graph_id=GRAPH,
    statement_type="cash_flow_statement",
    period_start=JULY[0],
    period_end=JULY[1],
    entity_id=ids["parent"],
    scope="combined",
  )
  rows = {(f.qname, f.period_role): f.values[0] for f in live.facts}
  assert rows[("rs-gaap:NetCashProvidedByUsedInOperatingActivities", None)] == 1_000.0
  assert rows[("rs-gaap:NetCashProvidedByUsedInInvestingActivities", None)] == 15_000.0
  assert live.validation.status == "passed", live.validation.failures


def test_a_members_cash_leaves_with_it_as_cash_divested(group):
  """The member leaves at the end of July. August's group cash flow opens
  on July's close — 4,000, the member's 11,000 in it — carries the
  member's cash on the divestiture row as cash divested, and closes on the
  parent's own -7,000. Its deconsolidation then takes off the outside
  owners' 300 of July's result, puts the member's 1,000 back into the
  group's equity, and adjusts the parent's gain by its 700 of those
  results; August's group close stamps statements that tie."""
  ids = group["ids"]
  session = group["session"]
  session.get(Entity, ids["member"]).left_on = JULY[1]
  session.commit()

  divested = "rs-gaap:ProceedsFromDivestitureOfInterestInSubsidiariesAndAffiliates"
  cash = "rs-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents"
  for scope in ("combined", "consolidated"):
    live = get_live_financial_statement(
      session,
      graph_id=GRAPH,
      statement_type="cash_flow_statement",
      period_start=AUGUST[0],
      period_end=AUGUST[1],
      entity_id=ids["parent"],
      scope=scope,
    )
    rows = {(f.qname, f.period_role): f.values[0] for f in live.facts}
    assert rows[(cash, "start")] == 4_000.0, scope
    assert rows[(divested, None)] == -11_000.0, scope
    assert rows[(cash, "end")] == -7_000.0, scope
    assert live.validation.status == "passed", live.validation.failures

  _close(group, "parent", "2026-08")
  recorded = record_deconsolidation(
    session,
    RecordDeconsolidationRequest(
      entity_id=ids["member"], consideration=1_200_000, basis="Sale agreement"
    ),
    "usr_1",
  )
  assert {d.concept: d.amount for d in recorded.derecognized} == {NCI: -30_000}
  assert (recorded.earnings_restored, recorded.gain_loss) == (100_000, -70_000)
  propose_consolidation_entries(
    session, ProposeConsolidationEntriesRequest(period="2026-08"), "usr_1"
  )
  assert engine.group_close_status(session, GRAPH, "2026-08").not_footing == []
  assert _close(group, "adjustments", "2026-08").statements_stamped

  # With the entries posted, the month's consolidated cash flow still opens
  # on July's close and moves only by the cash divested: the deconsolidation
  # moves no cash, so nothing of it reaches operating or financing.
  live = get_live_financial_statement(
    session,
    graph_id=GRAPH,
    statement_type="cash_flow_statement",
    period_start=AUGUST[0],
    period_end=AUGUST[1],
    entity_id=ids["parent"],
    scope="consolidated",
  )
  rows = {(f.qname, f.period_role): f.values[0] for f in live.facts}
  assert rows[(cash, "start")] == 4_000.0
  assert rows[(cash, "end")] == -7_000.0
  assert rows[(divested, None)] == -11_000.0
  sections = {
    kind: rows.get((f"rs-gaap:NetCashProvidedByUsedIn{kind}Activities", None), 0.0)
    for kind in ("Operating", "Investing", "Financing")
  }
  assert sections == {"Operating": 0.0, "Investing": -11_000.0, "Financing": 0.0}
  assert live.validation.status == "passed", live.validation.failures
