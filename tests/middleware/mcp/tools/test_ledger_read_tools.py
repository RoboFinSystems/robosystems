"""The typed ledger reads: each GraphQL field a tool text names, as an MCP tool
of its own. Each test runs the field and the tool over the same operations
fixture and checks the tool answers what the field answers."""

from __future__ import annotations

import re
from contextlib import contextmanager
from datetime import UTC, date, datetime
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from graphql import get_named_type, is_object_type

from robosystems.graphql.schema import schema
from robosystems.middleware.mcp.tools.annotations import tool_annotations
from robosystems.middleware.mcp.tools.ledger_read_tools import (
  GetAccountRegisterTool,
  GetClassificationStatsTool,
  GetMappedTrialBalanceTool,
  GetTransactionTool,
  GetTrialBalanceTool,
  ListAccountsTool,
  ListAllocationOverridesTool,
  ListBankAccountsTool,
  ListDischargeCandidatesTool,
  ListEntitiesTool,
  ListFlowCandidatesTool,
  ListIndustriesTool,
  ListJournalEntriesTool,
  ListReconciliationsTool,
  ListTransactionsTool,
)
from robosystems.middleware.mcp.tools.report_tools import (
  ListReportSharesTool,
  ListReportsTool,
)
from robosystems.middleware.mcp.tools.taxonomy_tools import (
  GetTaxonomyBlockTool,
  ListElementArcsTool,
  ListTaxonomyBlocksTool,
  SearchLibraryElementsTool,
)
from robosystems.models.api.common import PaginationInfo
from robosystems.models.api.extensions.account_register import (
  AccountRegisterResponse,
  RegisterAccount,
  RegisterLine,
)
from robosystems.models.api.extensions.accounts import (
  AccountListResponse,
  AccountResponse,
)
from robosystems.models.api.extensions.agent import (
  ClassificationSourceStats,
  ClassificationStatsResponse,
)
from robosystems.models.api.extensions.ar_ap import DischargeCandidates, OpenItem
from robosystems.models.api.extensions.bank_accounts import (
  BankAccountListResponse,
  BankAccountResponse,
)
from robosystems.models.api.extensions.consolidation import (
  AllocationOverrideListResponse,
  AllocationOverrideRecord,
  AllocationShareResponse,
)
from robosystems.models.api.extensions.dimensions import LineDimension
from robosystems.models.api.extensions.entity import (
  IndustryResponse,
  LedgerEntityResponse,
)
from robosystems.models.api.extensions.reconciliations import (
  ReconciliationListResponse,
  ReconciliationSummary,
)
from robosystems.models.api.extensions.report_shares import (
  ReportShareListResponse,
  ReportShareResponse,
)
from robosystems.models.api.extensions.reports import (
  PeriodSpec,
  ReportListResponse,
  ReportResponse,
  StructureSummary,
)
from robosystems.models.api.extensions.taxonomies import (
  FlowCandidate,
  MappedTrialBalanceResponse,
  MappedTrialBalanceRow,
)
from robosystems.models.api.extensions.transactions import (
  LedgerEntryResponse,
  LedgerJournalEntryListResponse,
  LedgerJournalEntryResponse,
  LedgerLineItemResponse,
  LedgerTransactionDetailResponse,
  LedgerTransactionListResponse,
  LedgerTransactionSummaryResponse,
)
from robosystems.models.api.extensions.trial_balance import (
  TrialBalanceResponse,
  TrialBalanceRow,
)
from robosystems.models.api.library import (
  LibraryElementArcResponse,
  LibraryElementResponse,
)
from robosystems.models.api.taxonomy_block import (
  TaxonomyBlockElement,
  TaxonomyBlockEnvelope,
  TaxonomyBlockStructure,
  TaxonomyBlockSummary,
)
from robosystems.operations.roboledger.entity_scope import EntityNotInGraphError

GRAPH_ID = "kg01234567890abcdef"
_READS = "robosystems.operations.roboledger.reads"
_TOOLS = "robosystems.middleware.mcp.tools"


@contextmanager
def _sessions():
  """One mock session behind both surfaces' `extensions_session`."""
  session = MagicMock()
  cm = MagicMock()
  cm.__enter__ = MagicMock(return_value=session)
  cm.__exit__ = MagicMock(return_value=False)
  with (
    patch("robosystems.db.extensions.extensions_session", return_value=cm),
    patch(f"{_TOOLS}.ledger_read_tools.extensions_session", return_value=cm),
    patch(f"{_TOOLS}.report_tools.extensions_session", return_value=cm),
    patch(f"{_TOOLS}.taxonomy_tools.extensions_session", return_value=cm),
  ):
    yield session


def _graphql(query: str) -> Any:
  user = MagicMock()
  user.id = "usr_test"
  result = schema.execute_sync(
    query,
    context_value={
      "request": MagicMock(),
      "user": user,
      "graph_id": GRAPH_ID,
      "schema_extensions": ("roboledger",),
      "graph_type": "entity",
    },
  )
  assert result.errors is None, result.errors
  assert result.data is not None
  return result.data


def _selection(type_name: str, skip: frozenset[str] = frozenset(), depth: int = 0):
  """Every field of a GraphQL type, nested object types included."""
  gql_type = schema._schema.type_map[type_name]
  parts = []
  for name, field in gql_type.fields.items():
    if name in skip:
      continue
    inner = get_named_type(field.type)
    if is_object_type(inner):
      if depth < 3:
        parts.append(f"{name} {{ {_selection(inner.name, skip, depth + 1)} }}")
    else:
      parts.append(name)
  return " ".join(parts)


def _snake(value: Any) -> Any:
  if isinstance(value, dict):
    return {
      re.sub(r"(?<!^)(?=[A-Z])", "_", key).lower(): _snake(item)
      for key, item in value.items()
    }
  if isinstance(value, list):
    return [_snake(item) for item in value]
  return value


def _same_instant(left: Any, right: Any) -> bool:
  try:
    return datetime.fromisoformat(left) == datetime.fromisoformat(right)
  except TypeError, ValueError:
    return False


def _assert_answers(field: Any, tool: Any, path: str = "") -> None:
  """Everything the GraphQL field answered, the tool answered alike."""
  if isinstance(field, dict):
    assert isinstance(tool, dict), path
    for key, value in field.items():
      assert key in tool, f"{path}.{key} missing from the tool's answer"
      _assert_answers(value, tool[key], f"{path}.{key}")
  elif isinstance(field, list):
    assert isinstance(tool, list), path
    assert len(field) == len(tool), path
    for index, (left, right) in enumerate(zip(field, tool, strict=True)):
      _assert_answers(left, right, f"{path}[{index}]")
  elif field != tool:
    assert isinstance(field, str) and _same_instant(field, tool), (
      f"{path}: GraphQL {field!r} != tool {tool!r}"
    )


def _client() -> MagicMock:
  client = MagicMock()
  client.graph_id = GRAPH_ID
  return client


def _line(line_id: str, day: int, debit: float, balance: float) -> RegisterLine:
  return RegisterLine(
    line_id=line_id,
    entry_id=f"je_{line_id}",
    entry_number=f"JE-{day}",
    posting_date=date(2026, 9, day),
    entry_type="standard",
    provenance="native",
    status="posted",
    memo="Rent",
    description="September rent",
    debit=debit,
    credit=0.0,
    balance=balance,
    triggered_by_event_id=f"evt_{line_id}",
    triggered_by_event_type="bill_received",
    agent_id="agt_landlord",
    agent_name="Harbor Properties",
    dimensions=[LineDimension(id="dim_ops", dimension_type="department", name="Ops")],
  )


_REGISTER = AccountRegisterResponse(
  account=RegisterAccount(
    id="el_rent",
    code="6100",
    name="Rent",
    balance_type="debit",
    trait="expense",
    temporary=True,
  ),
  entity_id="ent_parent",
  start_date=date(2026, 9, 1),
  end_date=date(2026, 9, 30),
  opening_from=date(2026, 1, 1),
  opening_balance=16000.0,
  total_debits=2000.0,
  total_credits=0.0,
  closing_balance=18000.0,
  line_count=1,
  page_opening_balance=16000.0,
  lines=[_line("li_1", 1, 2000.0, 18000.0)],
  next_cursor="cur_2",
)


@pytest.mark.unit
class TestGetAccountRegister:
  def test_answers_what_the_field_answers(self):
    with (
      _sessions() as session,
      patch(
        f"{_READS}.account_register.get_account_register", return_value=_REGISTER
      ) as read,
    ):
      field = _graphql(
        '{ accountRegister(accountId: "el_rent", startDate: "2026-09-01", '
        'endDate: "2026-09-30", entityId: "ent_parent") '
        f"{{ {_selection('AccountRegister')} }} }}"
      )["accountRegister"]
      from_field = read.call_args
      tool = GetAccountRegisterTool(_client())._execute_sync(
        {
          "account_id": "el_rent",
          "start_date": "2026-09-01",
          "end_date": "2026-09-30",
          "entity_id": "ent_parent",
        }
      )
      from_tool = read.call_args

    _assert_answers(_snake(field), tool)
    assert from_tool.args == (session, "el_rent")
    assert from_tool.kwargs == from_field.kwargs
    assert from_tool.kwargs["start_date"] == date(2026, 9, 1)
    assert from_tool.kwargs["entity_id"] == "ent_parent"

  def test_a_member_slice_reads_the_members_lines(self):
    with (
      _sessions(),
      patch(
        f"{_READS}.account_register.get_account_register", return_value=_REGISTER
      ) as read,
    ):
      GetAccountRegisterTool(_client())._execute_sync(
        {
          "account_id": "el_rent",
          "dimension_type": "department",
          "dimension_member_id": "unallocated",
        }
      )
    line_slice = read.call_args.kwargs["line_slice"]
    assert line_slice.dimension_type == "department"
    assert line_slice.member_id is None

  @pytest.mark.parametrize(
    ("arguments", "message"),
    [
      ({}, "account_id is required"),
      ({"account_id": "el_rent", "start_date": "Sept"}, "start_date"),
      ({"account_id": "el_rent", "dimension_type": "department"}, "go together"),
    ],
  )
  def test_bad_arguments_are_named(self, arguments, message):
    result = GetAccountRegisterTool(_client())._execute_sync(arguments)
    assert result["error"] == "invalid_arguments"
    assert message in result["message"]

  def test_an_unknown_account_is_not_found(self):
    from robosystems.operations.roboledger.reads.account_register import (
      AccountNotFoundError,
    )

    with (
      _sessions(),
      patch(
        f"{_READS}.account_register.get_account_register",
        side_effect=AccountNotFoundError("Account 'x' not found in this graph."),
      ),
    ):
      result = GetAccountRegisterTool(_client())._execute_sync({"account_id": "x"})
    assert result["error"] == "not_found"


_FLOWS = [
  FlowCandidate(
    element_id="el_ppe",
    qname="rs-gaap:PaymentsToAcquirePropertyPlantAndEquipment",
    name="Purchases of property and equipment",
    activity="investing",
  ),
  FlowCandidate(
    element_id="el_debt",
    qname="rs-gaap:ProceedsFromIssuanceOfLongTermDebt",
    name="Proceeds from long-term debt",
    activity="financing",
  ),
]


@pytest.mark.unit
class TestListFlowCandidates:
  def test_answers_what_the_field_answers(self):
    with (
      _sessions() as session,
      patch(
        f"{_READS}.taxonomies.list_entity_flow_candidates", return_value=_FLOWS
      ) as read,
    ):
      field = _graphql(
        f'{{ flowCandidates(entityId: "ent_sub") {{ {_selection("FlowCandidate")} }} }}'
      )["flowCandidates"]
      tool = ListFlowCandidatesTool(_client())._execute_sync({"entity_id": "ent_sub"})

    _assert_answers(_snake(field), tool["flows"])
    assert read.call_args_list[0].args == read.call_args_list[1].args
    assert read.call_args.args == (session, "ent_sub")

  def test_an_entity_outside_the_graph_is_named(self):
    with (
      _sessions(),
      patch(
        f"{_READS}.taxonomies.list_entity_flow_candidates",
        side_effect=EntityNotInGraphError("Entity 'x' not found in this graph."),
      ),
    ):
      result = ListFlowCandidatesTool(_client())._execute_sync({"entity_id": "x"})
    assert result["error"] == "entity_not_found"


_STATS = ClassificationStatsResponse(
  period="2026-09",
  entity_id="ent_parent",
  lines=10,
  accepted=7,
  overridden=2,
  unsuggested=1,
  split=0,
  unstamped=3,
  human_choice_share=0.3,
  open_lines=4,
  by_source=[
    ClassificationSourceStats(
      source="agent_default",
      lines=8,
      accepted=7,
      overridden=1,
      unsuggested=0,
      split=0,
    ),
    ClassificationSourceStats(
      source="none", lines=2, accepted=0, overridden=1, unsuggested=1, split=0
    ),
  ],
)


@pytest.mark.unit
class TestGetClassificationStats:
  def test_answers_what_the_field_answers(self):
    with (
      _sessions() as session,
      patch(
        f"{_READS}.classification.classification_stats", return_value=_STATS
      ) as read,
    ):
      field = _graphql(
        '{ classificationStats(period: "2026-09") '
        f"{{ {_selection('ClassificationStats')} }} }}"
      )["classificationStats"]
      tool = GetClassificationStatsTool(_client())._execute_sync({"period": "2026-09"})

    _assert_answers(_snake(field), tool)
    assert read.call_args_list[0].args == read.call_args_list[1].args
    assert read.call_args.args == (session, "2026-09", None)

  @pytest.mark.parametrize("period", [None, "", "2026-9", "September"])
  def test_a_bad_period_is_refused_before_the_read(self, period):
    with patch(f"{_READS}.classification.classification_stats") as read:
      result = GetClassificationStatsTool(_client())._execute_sync({"period": period})
    assert result["error"] == "invalid_arguments"
    read.assert_not_called()


_DISCHARGE = DischargeCandidates(
  event_id="evt_payment",
  kind="payables",
  amount_cents=250000,
  classified_to_control=True,
  candidates=[
    OpenItem(
      event_id="evt_bill",
      entity_id="ent_parent",
      agent_id="agt_landlord",
      occurred_on=date(2026, 8, 1),
      document_number="INV-8",
      description="August rent",
      original_cents=250000,
      settled_cents=0,
      open_cents=250000,
      due_date=date(2026, 8, 31),
      due_date_basis="stated",
      days_past_due=15,
      bucket="1-30",
    )
  ],
)


@pytest.mark.unit
class TestListDischargeCandidates:
  def test_answers_what_the_field_answers(self):
    with (
      _sessions() as session,
      patch(
        f"{_READS}.ar_ap.list_discharge_candidates", return_value=_DISCHARGE
      ) as read,
    ):
      field = _graphql(
        '{ dischargeCandidates(eventId: "evt_payment") '
        f"{{ {_selection('DischargeCandidates')} }} }}"
      )["dischargeCandidates"]
      tool = ListDischargeCandidatesTool(_client())._execute_sync(
        {"event_id": "evt_payment"}
      )

    _assert_answers(_snake(field), tool)
    assert read.call_args.args == (session, "evt_payment")

  def test_an_unknown_event_is_not_found(self):
    with (
      _sessions(),
      patch(f"{_READS}.ar_ap.list_discharge_candidates", return_value=None),
    ):
      result = ListDischargeCandidatesTool(_client())._execute_sync(
        {"event_id": "evt_missing"}
      )
    assert result["error"] == "not_found"


_BANK_ACCOUNTS = BankAccountListResponse(
  accounts=[
    BankAccountResponse(
      id="el_checking",
      code="1010",
      name="Operating checking",
      kind="bank",
      balance_type="debit",
      is_active=True,
      entity_id="ent_parent",
      entity_name="Harbor Holdings",
      source="mercury",
      connection_id="conn_1",
      institution="Mercury",
      feed_account_id="acct_9",
      feed_account_name="Checking ••4421",
      feed_account_kind="checking",
      connection_status="active",
      last_sync_at=datetime(2026, 11, 15, 8, 30, tzinfo=UTC),
      last_sync_status="success",
    )
  ],
  total=1,
)


@pytest.mark.unit
class TestListBankAccounts:
  def test_answers_what_the_field_answers(self):
    health = {"conn_1": MagicMock()}
    with (
      _sessions() as session,
      patch(
        f"{_READS}.bank_accounts.load_connection_health", return_value=health
      ) as load,
      patch(
        f"{_READS}.bank_accounts.list_bank_accounts", return_value=_BANK_ACCOUNTS
      ) as read,
    ):
      field = _graphql(f"{{ bankAccounts {{ {_selection('BankAccountList')} }} }}")[
        "bankAccounts"
      ]
      tool = ListBankAccountsTool(_client())._execute_sync({})

    _assert_answers(_snake(field), tool)
    assert [c.args for c in load.call_args_list] == [(GRAPH_ID,), (GRAPH_ID,)]
    assert read.call_args.args == (session,)
    assert read.call_args.kwargs == {"entity_id": None, "connections": health}


_REPORTS = ReportListResponse(
  reports=[
    ReportResponse(
      id="rpt_q3",
      name="Q3 2026",
      taxonomy_id="tax_rs_gaap",
      generation_status="published",
      period_type="quarterly",
      period_start=date(2026, 7, 1),
      period_end=date(2026, 9, 30),
      comparative=True,
      periods=[
        PeriodSpec(start=date(2026, 7, 1), end=date(2026, 9, 30), label="Q3 2026")
      ],
      mapping_id="map_1",
      created_at=datetime(2026, 10, 5, 12, 0, tzinfo=UTC),
      last_generated=datetime(2026, 10, 6, 9, 15, tzinfo=UTC),
      structures=[
        StructureSummary(id="str_bs", name="Balance Sheet", block_type="statement")
      ],
      entity_id="ent_parent",
      entity_name="Harbor Holdings",
      filing_status="draft",
    )
  ]
)


@pytest.mark.unit
class TestListReports:
  def test_answers_what_the_field_answers_but_the_structures(self):
    with (
      _sessions() as session,
      patch(f"{_READS}.reports.list_reports", return_value=_REPORTS) as read,
    ):
      field = _graphql(
        "{ reports(lifecycle: ALL) "
        f"{{ {_selection('ReportList', skip=frozenset({'structures'}))} }} }}"
      )["reports"]
      tool = ListReportsTool(_client())._execute_sync({"lifecycle": "all"})

    _assert_answers(_snake(field), tool)
    assert "structures" not in tool["reports"][0]
    assert read.call_args_list[0].kwargs == read.call_args_list[1].kwargs
    assert read.call_args.args == (session,)

  def test_an_unknown_lifecycle_is_refused(self):
    result = ListReportsTool(_client())._execute_sync({"lifecycle": "filed"})
    assert result["error"] == "invalid_input"


_SHARES = ReportShareListResponse(
  report_shares=[
    ReportShareResponse(
      id="rsh_2",
      report_id="rpt_q3",
      target_graph_id="kg0fund0000000000a",
      target_graph_name="Harbor Fund",
      shared_by="usr_1",
      shared_at=datetime(2026, 10, 14, 9, 30, tzinfo=UTC),
      revoked_at=None,
      fact_count=412,
    ),
    ReportShareResponse(
      id="rsh_1",
      report_id="rpt_q3",
      target_graph_id="kg0bank0000000000b",
      target_graph_name=None,
      shared_by="usr_1",
      shared_at=datetime(2026, 10, 2, 16, 0, tzinfo=UTC),
      revoked_at=datetime(2026, 10, 9, 8, 0, tzinfo=UTC),
      fact_count=398,
    ),
  ],
  pagination=PaginationInfo(total=2, limit=100, offset=0, has_more=False),
)


@pytest.mark.unit
class TestListReportShares:
  def test_answers_what_the_field_answers(self):
    with (
      _sessions() as session,
      patch(f"{_READS}.report_shares.list_report_shares", return_value=_SHARES) as read,
    ):
      field = _graphql(
        '{ reportShares(reportId: "rpt_q3", includeRevoked: true) '
        f"{{ {_selection('ReportShareList')} }} }}"
      )["reportShares"]
      tool = ListReportSharesTool(_client())._execute_sync(
        {"report_id": "rpt_q3", "include_revoked": True}
      )

    _assert_answers(_snake(field), tool)
    assert read.call_args_list[0].kwargs == read.call_args_list[1].kwargs
    assert read.call_args.args == (session,)
    assert read.call_args.kwargs == {
      "report_id": "rpt_q3",
      "include_revoked": True,
      "limit": 100,
      "offset": 0,
    }

  def test_names_each_recipient_and_when(self):
    with (
      _sessions(),
      patch(f"{_READS}.report_shares.list_report_shares", return_value=_SHARES),
    ):
      result = ListReportSharesTool(_client())._execute_sync({})
    first, revoked = result["report_shares"]
    assert first["target_graph_id"] == "kg0fund0000000000a"
    assert first["target_graph_name"] == "Harbor Fund"
    assert first["shared_at"].startswith("2026-10-14")
    assert first["revoked_at"] is None
    assert first["fact_count"] == 412
    assert revoked["revoked_at"].startswith("2026-10-09")
    assert result["pagination"]["total"] == 2

  def test_defaults_to_the_live_copies_of_every_report(self):
    with (
      _sessions(),
      patch(f"{_READS}.report_shares.list_report_shares", return_value=_SHARES) as read,
    ):
      ListReportSharesTool(_client())._execute_sync({})
    assert read.call_args.kwargs == {
      "report_id": None,
      "include_revoked": False,
      "limit": 100,
      "offset": 0,
    }

  @pytest.mark.parametrize("value", ["true", 1, "yes"])
  def test_include_revoked_must_be_a_boolean(self, value):
    with patch(f"{_READS}.report_shares.list_report_shares") as read:
      result = ListReportSharesTool(_client())._execute_sync({"include_revoked": value})
    assert result == {
      "error": "invalid_arguments",
      "message": "include_revoked must be true or false",
    }
    read.assert_not_called()


_ARCS = [
  LibraryElementArcResponse(
    id="asc_rent",
    direction="outgoing",
    association_type="mapping",
    arcrole="coa-mapping",
    taxonomy_id="tax_coa",
    taxonomy_standard="coa",
    taxonomy_name="Chart of accounts",
    structure_id="map_1",
    structure_name="CoA mapping",
    peer=LibraryElementResponse(
      id="el_rsgaap_rent",
      qname="rs-gaap:OperatingLeaseExpense",
      name="Operating lease expense",
      trait="expense",
      balance_type="debit",
      period_type="duration",
      element_type="concept",
      source="rs-gaap",
    ),
  )
]


@pytest.mark.unit
class TestListElementArcs:
  def test_answers_what_the_field_answers(self):
    with (
      _sessions() as session,
      patch(
        "robosystems.graphql.resolvers.library.get_element_arcs", return_value=_ARCS
      ) as field_read,
      patch(
        "robosystems.operations.library.reads.get_element_arcs", return_value=_ARCS
      ) as tool_read,
    ):
      field = _graphql(
        '{ libraryElementArcs(id: "el_rent") '
        f"{{ {_selection('LibraryElementArc')} }} }}"
      )["libraryElementArcs"]
      tool = ListElementArcsTool(_client())._execute_sync({"element_id": "el_rent"})

    _assert_answers(_snake(field), tool["arcs"])
    assert field_read.call_args.kwargs == tool_read.call_args.kwargs
    assert tool_read.call_args.args == (session,)


_PAGE = PaginationInfo(total=1, limit=100, offset=0, has_more=False)

_ACCOUNTS = AccountListResponse(
  accounts=[
    AccountResponse(
      id="el_rent",
      code="6100",
      name="Rent",
      description="Office rent",
      trait="expense",
      balance_type="debit",
      parent_id="el_opex",
      depth=2,
      currency="USD",
      is_active=True,
      is_placeholder=False,
      account_type="Expense",
      external_id="qb_58",
      external_source="quickbooks",
    )
  ],
  pagination=_PAGE,
)

_JOURNAL = LedgerJournalEntryListResponse(
  entries=[
    LedgerJournalEntryResponse(
      id="je_1",
      number="JE-9",
      transaction_id=None,
      type="adjusting",
      status="draft",
      posting_date=date(2026, 9, 30),
      memo="September depreciation",
      provenance="schedule_derived",
      source_structure_id="str_dep",
      source_structure_name="Laptops",
      triggered_by_event_id="evt_due",
      triggered_by_event_type="schedule_entry_due",
      line_items=[
        LedgerLineItemResponse(
          id="li_1",
          account_id="el_dep",
          account_name="Depreciation",
          account_code="6500",
          debit_amount=125.0,
          credit_amount=0.0,
          line_order=0,
          dimensions=[
            LineDimension(id="dim_ops", dimension_type="department", name="Ops")
          ],
        ),
        LedgerLineItemResponse(
          id="li_2",
          account_id="el_acc_dep",
          debit_amount=0.0,
          credit_amount=125.0,
          line_order=1,
        ),
      ],
      total_debit=125.0,
      total_credit=125.0,
      balanced=True,
    )
  ],
  pagination=_PAGE,
)

_TRANSACTIONS = LedgerTransactionListResponse(
  transactions=[
    LedgerTransactionSummaryResponse(
      id="txn_1",
      number="1042",
      type="Invoice",
      amount=2500.0,
      currency="USD",
      date=date(2026, 9, 12),
      due_date=date(2026, 10, 12),
      reference_number="INV-1042",
      description="September retainer",
      source="quickbooks",
      status="posted",
    )
  ],
  pagination=_PAGE,
)

_TRIAL_BALANCE = TrialBalanceResponse(
  rows=[
    TrialBalanceRow(
      account_id="el_cash",
      account_code="1010",
      account_name="Checking",
      trait="asset",
      account_type="Bank",
      total_debits=9000.0,
      total_credits=1500.0,
      net_balance=7500.0,
    )
  ],
  total_debits=9000.0,
  total_credits=9000.0,
)

_MAPPED = MappedTrialBalanceResponse(
  mapping_id="map_1",
  rows=[
    MappedTrialBalanceRow(
      reporting_element_id="el_rs_cash",
      qname="rs-gaap:CashAndCashEquivalents",
      reporting_name="Cash and cash equivalents",
      trait="asset",
      balance_type="debit",
      total_debits=9000.0,
      total_credits=1500.0,
      net_balance=7500.0,
    )
  ],
)

_RECONCILIATIONS = ReconciliationListResponse(
  period="2026-09",
  as_of=date(2026, 9, 30),
  reconciliations=[
    ReconciliationSummary(
      structure_id="str_rec_bank",
      name="Checking to statement",
      scope="account",
      method="statement",
      element_id="el_cash",
      required_for_close=True,
      materiality=1.0,
      statement_cycle="monthly",
      period="2026-09",
      as_of=date(2026, 9, 30),
      status="unreconciled",
      unreconciled_difference=42.5,
      ledger_balance=7500.0,
      independent_balance=7457.5,
      review_required=True,
      separate_reviewer=False,
    )
  ],
)

_ELEMENTS = [
  LibraryElementResponse(
    id="el_rs_debt",
    qname="rs-gaap:ProceedsFromIssuanceOfLongTermDebt",
    name="Proceeds from long-term debt",
    trait=None,
    balance_type="debit",
    period_type="duration",
    element_type="concept",
    source="rs-gaap",
    taxonomy_id="tax_rs_gaap",
  )
]


@pytest.mark.unit
class TestTheLedgerAsItStands:
  """Each read answers what its GraphQL field answers, from one fixture."""

  def test_list_accounts(self):
    with (
      _sessions() as session,
      patch(f"{_READS}.accounts.list_accounts", return_value=_ACCOUNTS) as read,
    ):
      field = _graphql(
        '{ accounts(classification: "expense", isActive: true, limit: 20) '
        f"{{ {_selection('AccountList')} }} }}"
      )["accounts"]
      tool = ListAccountsTool(_client())._execute_sync(
        {"classification": "expense", "is_active": True, "limit": 20}
      )
    _assert_answers(_snake(field), tool)
    assert read.call_args_list[0].kwargs == read.call_args_list[1].kwargs
    assert read.call_args.args == (session,)
    assert read.call_args.kwargs["trait"] == "expense"

  def test_list_journal_entries(self):
    with (
      _sessions(),
      patch(
        f"{_READS}.journal_entries.list_journal_entries", return_value=_JOURNAL
      ) as read,
    ):
      field = _graphql(
        '{ journalEntries(startDate: "2026-09-01", endDate: "2026-09-30", '
        'status: "draft", provenance: "schedule_derived", limit: 20) '
        f"{{ {_selection('LedgerJournalEntryList')} }} }}"
      )["journalEntries"]
      tool = ListJournalEntriesTool(_client())._execute_sync(
        {
          "start_date": "2026-09-01",
          "end_date": "2026-09-30",
          "status": "draft",
          "provenance": "schedule_derived",
          "limit": 20,
        }
      )
    _assert_answers(_snake(field), tool)
    assert read.call_args_list[0].kwargs == read.call_args_list[1].kwargs

  def test_list_transactions(self):
    with (
      _sessions(),
      patch(
        f"{_READS}.transactions.list_transactions", return_value=_TRANSACTIONS
      ) as read,
    ):
      field = _graphql(
        '{ transactions(type: "Invoice", startDate: "2026-09-01") '
        f"{{ {_selection('LedgerTransactionList')} }} }}"
      )["transactions"]
      tool = ListTransactionsTool(_client())._execute_sync(
        {"type": "Invoice", "start_date": "2026-09-01"}
      )
    _assert_answers(_snake(field), tool)
    assert read.call_args_list[0].kwargs == read.call_args_list[1].kwargs

  def test_get_trial_balance(self):
    with (
      _sessions(),
      patch(
        f"{_READS}.trial_balance.get_trial_balance", return_value=_TRIAL_BALANCE
      ) as read,
    ):
      field = _graphql(
        '{ trialBalance(endDate: "2026-09-30", entityId: "ent_sub", '
        'dimensionType: "department", dimensionMemberId: "unallocated") '
        f"{{ {_selection('TrialBalance')} }} }}"
      )["trialBalance"]
      tool = GetTrialBalanceTool(_client())._execute_sync(
        {
          "end_date": "2026-09-30",
          "entity_id": "ent_sub",
          "dimension_type": "department",
          "dimension_member_id": "unallocated",
        }
      )
    _assert_answers(_snake(field), tool)
    assert read.call_args_list[0].kwargs == read.call_args_list[1].kwargs
    assert read.call_args.kwargs["line_slice"].member_id is None

  def test_get_mapped_trial_balance(self):
    with (
      _sessions() as session,
      patch(f"{_READS}.taxonomies.mapping_exists", return_value=True),
      patch(
        f"{_READS}.taxonomies.get_mapped_trial_balance", return_value=_MAPPED
      ) as read,
    ):
      field = _graphql(
        '{ mappedTrialBalance(mappingId: "map_1", endDate: "2026-09-30") '
        f"{{ {_selection('MappedTrialBalance')} }} }}"
      )["mappedTrialBalance"]
      tool = GetMappedTrialBalanceTool(_client())._execute_sync(
        {"mapping_id": "map_1", "end_date": "2026-09-30"}
      )
    _assert_answers(_snake(field), tool)
    assert read.call_args_list[0] == read.call_args_list[1]
    assert read.call_args.args == (session, "map_1")

  def test_list_reconciliations(self):
    with (
      _sessions(),
      patch(
        f"{_READS}.reconciliations.list_reconciliations",
        return_value=_RECONCILIATIONS,
      ) as read,
    ):
      field = _graphql(
        '{ reconciliations(period: "2026-09") '
        f"{{ {_selection('ReconciliationList')} }} }}"
      )["reconciliations"]
      tool = ListReconciliationsTool(_client())._execute_sync({"period": "2026-09"})
    _assert_answers(_snake(field), tool)
    assert read.call_args_list[0] == read.call_args_list[1]

  def test_search_library_elements(self):
    with (
      _sessions() as session,
      patch(
        "robosystems.graphql.resolvers.library.search_elements",
        return_value=_ELEMENTS,
      ) as field_read,
      patch(
        "robosystems.operations.library.reads.search_elements",
        return_value=_ELEMENTS,
      ) as tool_read,
    ):
      field = _graphql(
        '{ searchLibraryElements(query: "IssuanceOfLongTermDebt", '
        'source: "rs-gaap", limit: 10) '
        f"{{ {_selection('LibraryElement')} }} }}"
      )["searchLibraryElements"]
      tool = SearchLibraryElementsTool(_client())._execute_sync(
        {"query": "IssuanceOfLongTermDebt", "source": "rs-gaap", "limit": 10}
      )
    _assert_answers(_snake(field), tool["elements"])
    assert field_read.call_args.kwargs == tool_read.call_args.kwargs
    assert tool_read.call_args.args == (session,)

  def test_a_whole_library_search_reads_the_library_not_the_graph(self):
    with (
      patch(f"{_TOOLS}.taxonomy_tools.extensions_session") as opened,
      patch(
        "robosystems.operations.library.reads.search_elements",
        return_value=_ELEMENTS,
      ),
    ):
      client = _client()
      SearchLibraryElementsTool(client)._execute_sync({"query": "cash"})
      own = opened.call_args.args
      SearchLibraryElementsTool(client)._execute_sync(
        {"query": "cash", "whole_library": True}
      )
      whole = opened.call_args.args
      refused = SearchLibraryElementsTool(client)._execute_sync(
        {"query": "cash", "whole_library": "yes"}
      )
    assert own == (client.graph_id,)
    assert whole == ("library",)
    assert "whole_library" in refused["message"]

  def test_a_brief_search_returns_one_short_row_per_concept(self):
    with (
      _sessions(),
      patch(
        "robosystems.operations.library.reads.search_elements",
        return_value=_ELEMENTS,
      ),
    ):
      result = SearchLibraryElementsTool(_client())._execute_sync(
        {"query": "debt", "brief": True}
      )
    assert set(result["elements"][0]) == {
      "id",
      "qname",
      "label",
      "balance_type",
      "period_type",
      "trait",
      "is_abstract",
    }
    assert result["elements"][0]["qname"] == _ELEMENTS[0].qname

  def test_an_unknown_mapping_is_not_found(self):
    with (
      _sessions() as session,
      patch(f"{_READS}.taxonomies.mapping_exists", return_value=False) as exists,
      patch(f"{_READS}.taxonomies.get_mapped_trial_balance") as read,
    ):
      result = GetMappedTrialBalanceTool(_client())._execute_sync(
        {"mapping_id": "str_missing"}
      )
    assert result["error"] == "not_found"
    assert "'str_missing'" in result["message"]
    exists.assert_called_once_with(session, "str_missing")
    read.assert_not_called()

  def test_a_journal_page_defaults_to_fifty_entries(self):
    tool = ListJournalEntriesTool(_client())
    assert tool.get_tool_definition()["inputSchema"]["properties"]["limit"] == {
      "type": "integer",
      "minimum": 1,
      "maximum": 1000,
      "default": 50,
    }
    with (
      _sessions(),
      patch(
        f"{_READS}.journal_entries.list_journal_entries", return_value=_JOURNAL
      ) as read,
    ):
      tool._execute_sync({})
    assert read.call_args.kwargs["limit"] == 50

  def test_a_transaction_page_keeps_its_default(self):
    """Transactions answer headers only, so the page stays at 100."""
    with (
      _sessions(),
      patch(
        f"{_READS}.transactions.list_transactions", return_value=_TRANSACTIONS
      ) as read,
    ):
      ListTransactionsTool(_client())._execute_sync({})
    assert read.call_args.kwargs["limit"] == 100

  @pytest.mark.parametrize(
    ("tool_class", "target", "arguments"),
    [
      (
        GetTrialBalanceTool,
        f"{_READS}.trial_balance.get_trial_balance",
        {"start_date": "2026-09-30", "end_date": "2026-09-01"},
      ),
      (
        GetMappedTrialBalanceTool,
        f"{_READS}.taxonomies.get_mapped_trial_balance",
        {"mapping_id": "map_1", "start_date": "2026-09-30", "end_date": "2026-09-01"},
      ),
    ],
  )
  def test_an_inverted_window_is_passed_on(self, tool_class, target, arguments):
    """The reads answer it with no balance (`test_trial_balance_window_db`);
    the tools do not refuse it first."""
    empty = (
      TrialBalanceResponse(rows=[], total_debits=0.0, total_credits=0.0)
      if tool_class is GetTrialBalanceTool
      else MappedTrialBalanceResponse(mapping_id="map_1", rows=[])
    )
    with (
      _sessions(),
      patch(f"{_READS}.taxonomies.mapping_exists", return_value=True),
      patch(target, return_value=empty) as read,
    ):
      result = tool_class(_client())._execute_sync(arguments)
    assert "error" not in result
    assert result["rows"] == []
    assert read.call_args.kwargs["start_date"] == date(2026, 9, 30)

  @pytest.mark.parametrize(
    ("tool_class", "arguments"),
    [
      (ListAccountsTool, {"is_active": "false"}),
      (ListAccountsTool, {"is_active": 0}),
      (GetAccountRegisterTool, {"account_id": "el_rent", "include_drafts": "false"}),
    ],
  )
  def test_a_flag_that_is_not_a_boolean_is_refused(self, tool_class, arguments):
    flag = next(k for k in arguments if k in ("is_active", "include_drafts"))
    with patch(f"{_READS}.accounts.list_accounts") as read:
      result = tool_class(_client())._execute_sync(arguments)
    assert result == {
      "error": "invalid_arguments",
      "message": f"{flag} must be true or false",
    }
    read.assert_not_called()

  def test_a_boolean_flag_is_passed_as_given(self):
    with (
      _sessions(),
      patch(f"{_READS}.accounts.list_accounts", return_value=_ACCOUNTS) as read,
    ):
      ListAccountsTool(_client())._execute_sync({"is_active": False})
    assert read.call_args.kwargs["is_active"] is False

  @pytest.mark.parametrize(
    ("tool_class", "arguments", "message"),
    [
      (ListAccountsTool, {"limit": 0}, "limit must be between 1 and 1000"),
      (ListJournalEntriesTool, {"offset": -1}, "offset must be between 0"),
      (ListTransactionsTool, {"start_date": "Sept"}, "start_date must be YYYY-MM-DD"),
      (GetTrialBalanceTool, {"dimension_type": "department"}, "go together"),
      (GetMappedTrialBalanceTool, {}, "mapping_id is required"),
      (ListReconciliationsTool, {"period": "2026-9"}, "Invalid period format"),
      (SearchLibraryElementsTool, {"query": "cash", "limit": 501}, "between 1 and 500"),
      (SearchLibraryElementsTool, {"query": "  "}, "query is required"),
      (GetTransactionTool, {}, "transaction_id is required"),
      (ListAllocationOverridesTool, {}, "entity_id is required"),
      (
        ListAllocationOverridesTool,
        {"entity_id": "ent_s", "period": "2026-9"},
        "Invalid period format",
      ),
      (ListIndustriesTool, {"all": "yes"}, "all must be true or false"),
      (ListTaxonomyBlocksTool, {"limit": 201}, "limit must be between 1 and 200"),
      (GetTaxonomyBlockTool, {}, "id is required"),
      (GetTaxonomyBlockTool, {"id": "tax_coa", "sections": ["facts"]}, "sections"),
    ],
  )
  def test_bad_arguments_are_named(self, tool_class, arguments, message):
    result = tool_class(_client())._execute_sync(arguments)
    assert result["error"] == "invalid_arguments"
    assert message in result["message"]


_BLOCK_READS = "robosystems.operations.taxonomy_block.reads"
_BLOCK_FIELDS = "robosystems.graphql.resolvers.taxonomy_block"

_ENTITIES = [
  LedgerEntityResponse(
    id="ent_p",
    name="Driftline Holdings",
    legal_name="Driftline Holdings LLC",
    industry="consumer/food-and-beverage",
    is_parent=True,
    source="native",
  ),
  LedgerEntityResponse(
    id="ent_s",
    name="Driftline Cafe",
    parent_entity_id="ent_p",
    ownership_pct=80.0,
    consolidation_method="full",
    source="quickbooks",
  ),
]


@pytest.mark.unit
class TestListEntities:
  def test_answers_what_the_field_answers(self):
    with (
      _sessions() as session,
      patch(f"{_READS}.entity.list_entities", return_value=_ENTITIES) as read,
    ):
      field = _graphql(f"{{ entities {{ {_selection('LedgerEntity')} }} }}")["entities"]
      tool = ListEntitiesTool(_client())._execute_sync({})

    _assert_answers(_snake(field), tool["entities"])
    assert tool["total"] == 2
    assert read.call_args.args == (session,)
    assert read.call_args.kwargs == {"source": None}

  def test_one_entity_by_id(self):
    with (
      _sessions() as session,
      patch(f"{_READS}.entity.get_entity", return_value=_ENTITIES[1]) as read,
    ):
      tool = ListEntitiesTool(_client())._execute_sync({"entity_id": "ent_s"})

    assert [row["id"] for row in tool["entities"]] == ["ent_s"]
    assert read.call_args.args == (session, "ent_s")

  def test_an_entity_of_another_graph_is_named(self):
    with (
      _sessions(),
      patch(
        f"{_READS}.entity.get_entity",
        side_effect=EntityNotInGraphError("ent_x is not an entity of this graph"),
      ),
    ):
      tool = ListEntitiesTool(_client())._execute_sync({"entity_id": "ent_x"})
    assert tool["error"] == "entity_not_found"


_INDUSTRIES = [
  IndustryResponse(
    id="technology",
    parent_id=None,
    level="sector",
    carried=False,
    label="Technology",
    path=["Technology"],
  ),
  IndustryResponse(
    id="technology/software",
    parent_id="technology",
    level="subsector",
    carried=False,
    label="Software",
    path=["Technology", "Software"],
  ),
  IndustryResponse(
    id="health-care",
    parent_id=None,
    level="sector",
    carried=False,
    label="Health Care",
    path=["Health Care"],
  ),
]


@pytest.mark.unit
class TestListIndustries:
  def _run(self, arguments):
    with (
      _sessions(),
      patch(f"{_READS}.industries.list_industries", return_value=_INDUSTRIES),
    ):
      return ListIndustriesTool(_client())._execute_sync(arguments)

  def test_all_answers_what_the_field_answers(self):
    with (
      _sessions(),
      patch(f"{_READS}.industries.list_industries", return_value=_INDUSTRIES),
    ):
      field = _graphql(f"{{ industries {{ {_selection('Industry')} }} }}")["industries"]
      tool = ListIndustriesTool(_client())._execute_sync({"all": True})
    _assert_answers(_snake(field), tool["industries"])

  def test_the_default_is_the_sectors(self):
    tool = self._run({})
    assert [row["id"] for row in tool["industries"]] == ["technology", "health-care"]

  def test_an_unknown_under_is_refused(self):
    tool = self._run({"under": "technology/sofware"})
    assert tool["error"] == "invalid_arguments"
    assert "technology/sofware" in tool["message"]

  def test_under_and_all_together_are_refused(self):
    tool = self._run({"under": "technology", "all": True})
    assert tool == {
      "error": "invalid_arguments",
      "message": "give under or all, not both",
    }

  def test_under_takes_a_node_and_what_is_below_it(self):
    tool = self._run({"under": "technology"})
    assert [row["id"] for row in tool["industries"]] == [
      "technology",
      "technology/software",
    ]


_TRANSACTION = LedgerTransactionDetailResponse(
  id="txn_1",
  number="INV-1001",
  type="invoice",
  amount=1200.0,
  currency="USD",
  date=date(2026, 9, 3),
  merchant_name="Harbor Roasters",
  source="quickbooks",
  status="posted",
  entries=[
    LedgerEntryResponse(
      id="je_1",
      type="standard",
      posting_date=date(2026, 9, 3),
      status="posted",
      line_items=[
        LedgerLineItemResponse(
          id="li_1",
          account_id="el_ar",
          account_name="Accounts Receivable",
          account_code="1200",
          debit_amount=1200.0,
          credit_amount=0.0,
          line_order=0,
        ),
        LedgerLineItemResponse(
          id="li_2",
          account_id="el_rev",
          account_name="Sales",
          account_code="4000",
          debit_amount=0.0,
          credit_amount=1200.0,
          line_order=1,
        ),
      ],
    )
  ],
)


@pytest.mark.unit
class TestGetTransaction:
  def test_answers_what_the_field_answers(self):
    with (
      _sessions() as session,
      patch(
        f"{_READS}.transactions.get_transaction", return_value=_TRANSACTION
      ) as read,
    ):
      field = _graphql(
        '{ transaction(transactionId: "txn_1") '
        f"{{ {_selection('LedgerTransactionDetail')} }} }}"
      )["transaction"]
      tool = GetTransactionTool(_client())._execute_sync({"transaction_id": "txn_1"})

    _assert_answers(_snake(field), tool)
    assert read.call_args.args == (session, "txn_1")

  def test_a_missing_transaction_is_not_found(self):
    with (
      _sessions(),
      patch(f"{_READS}.transactions.get_transaction", return_value=None),
    ):
      tool = GetTransactionTool(_client())._execute_sync({"transaction_id": "txn_x"})
    assert tool["error"] == "not_found"


_OVERRIDES = AllocationOverrideListResponse(
  entity_id="ent_s",
  overrides=[
    AllocationOverrideRecord(
      period="2026-08", percentage=25.0, basis="Preferred return", set_by="usr_1"
    )
  ],
)
_SHARE = AllocationShareResponse(
  entity_id="ent_s",
  entity_name="Driftline Cafe",
  period="2026-08",
  consolidation_method="full",
  ownership_pct=80.0,
  outside_pct=20.0,
  month_result=100_000,
  pro_rata_amount=20_000,
  override=_OVERRIDES.overrides[0],
  effective_amount=25_000,
)


@pytest.mark.unit
class TestListAllocationOverrides:
  def test_answers_what_the_fields_answer(self):
    with (
      _sessions() as session,
      patch(
        f"{_READS}.consolidation.allocation_overrides", return_value=_OVERRIDES
      ) as overrides,
      patch(f"{_READS}.consolidation.allocation_share", return_value=_SHARE) as share,
    ):
      field = _graphql(
        '{ allocationOverrides(entityId: "ent_s") '
        f"{{ {_selection('AllocationOverrideList')} }} "
        'allocationShare(entityId: "ent_s", period: "2026-08") '
        f"{{ {_selection('AllocationShare')} }} }}"
      )
      tool = ListAllocationOverridesTool(_client())._execute_sync(
        {"entity_id": "ent_s", "period": "2026-08"}
      )

    _assert_answers(_snake(field["allocationOverrides"]), tool)
    _assert_answers(_snake(field["allocationShare"]), tool["share"])
    assert overrides.call_args.args == (session,)
    assert share.call_args.kwargs == {"entity_id": "ent_s", "period": "2026-08"}

  def test_without_a_period_no_share_is_read(self):
    with (
      _sessions(),
      patch(f"{_READS}.consolidation.allocation_overrides", return_value=_OVERRIDES),
      patch(f"{_READS}.consolidation.allocation_share") as share,
    ):
      tool = ListAllocationOverridesTool(_client())._execute_sync(
        {"entity_id": "ent_s"}
      )
    assert "share" not in tool
    share.assert_not_called()


def _block(elements: int = 3, held: int | None = None) -> TaxonomyBlockEnvelope:
  """A chart with ``elements`` rows on this page of the ``held`` it holds."""
  return TaxonomyBlockEnvelope(
    id="tax_coa",
    name="Driftline chart",
    taxonomy_type="chart_of_accounts",
    display_name="Chart of Accounts",
    category="Chart",
    elements=[
      TaxonomyBlockElement(id=f"el_{n}", name=f"Account {n}", origin="tenant")
      for n in range(elements)
    ],
    structures=[
      TaxonomyBlockStructure(id="str_1", name="Chart", block_type="chart_of_accounts")
    ],
    element_count=elements if held is None else held,
    structure_count=1,
  )


def _summary() -> TaxonomyBlockSummary:
  return TaxonomyBlockSummary(
    id="tax_coa",
    name="Driftline chart",
    taxonomy_type="chart_of_accounts",
    display_name="Chart of Accounts",
    category="Chart",
    element_count=3,
    structure_count=1,
    rule_count=2,
  )


@pytest.mark.unit
class TestTaxonomyBlocks:
  def test_the_list_answers_the_field(self):
    with (
      _sessions() as session,
      patch(f"{_BLOCK_FIELDS}.list_taxonomy_blocks", return_value=[_summary()]),
      patch(f"{_BLOCK_READS}.list_taxonomy_blocks", return_value=[_summary()]) as read,
    ):
      field = _graphql(
        f"{{ taxonomyBlocks {{ {_selection('TaxonomyBlockSummary')} }} }}"
      )["taxonomyBlocks"]
      tool = ListTaxonomyBlocksTool(_client())._execute_sync(
        {"taxonomy_type": "chart_of_accounts"}
      )

    _assert_answers(_snake(field), tool["blocks"])
    assert tool["blocks"][0]["rule_count"] == 2
    assert "elements" not in tool["blocks"][0]
    assert read.call_args.args == (session,)
    assert read.call_args.kwargs == {
      "taxonomy_type": "chart_of_accounts",
      "parent_taxonomy_id": None,
      "category": None,
      "limit": 50,
      "offset": 0,
    }

  def test_one_block_answers_the_field(self):
    with (
      _sessions() as session,
      patch(f"{_BLOCK_FIELDS}.get_taxonomy_block", return_value=_block()) as field_read,
      patch(f"{_BLOCK_READS}.get_taxonomy_block", return_value=_block()) as read,
    ):
      field = _graphql(
        f'{{ taxonomyBlock(id: "tax_coa") {{ {_selection("TaxonomyBlock")} }} }}'
      )["taxonomyBlock"]
      tool = GetTaxonomyBlockTool(_client())._execute_sync({"id": "tax_coa"})

    _assert_answers(_snake(field), tool)
    assert tool["truncated"] == []
    assert read.call_args.args == (session, "tax_coa")
    assert read.call_args.kwargs == {
      "sections": ["elements", "structures", "associations", "rules"],
      "limit": 200,
      "offset": 0,
    }
    assert field_read.call_args.kwargs == {
      "sections": frozenset({"elements", "structures", "associations", "rules"}),
      "limit": 1000,
      "offset": 0,
      "counts": frozenset(
        {"element_count", "structure_count", "association_count", "rule_count"}
      ),
    }

  def test_a_long_section_comes_a_page_at_a_time(self):
    with (
      _sessions() as session,
      patch(
        f"{_BLOCK_READS}.get_taxonomy_block", return_value=_block(elements=2, held=5)
      ) as read,
    ):
      tool = GetTaxonomyBlockTool(_client())._execute_sync(
        {"id": "tax_coa", "sections": ["elements"], "limit": 2, "offset": 2}
      )

    # The read cuts the page; the tool passes it through and names what is left.
    assert read.call_args.args == (session, "tax_coa")
    assert read.call_args.kwargs == {"sections": ["elements"], "limit": 2, "offset": 2}
    assert [row["id"] for row in tool["elements"]] == ["el_0", "el_1"]
    assert tool["truncated"] == ["elements"]
    assert tool["element_count"] == 5
    assert "structures" not in tool

  def test_the_last_page_of_a_section_is_not_truncated(self):
    with (
      _sessions(),
      patch(
        f"{_BLOCK_READS}.get_taxonomy_block", return_value=_block(elements=1, held=5)
      ),
    ):
      tool = GetTaxonomyBlockTool(_client())._execute_sync(
        {"id": "tax_coa", "sections": ["elements"], "limit": 2, "offset": 4}
      )
    assert tool["truncated"] == []

  def test_a_page_that_ends_on_the_last_row_is_not_truncated(self):
    with (
      _sessions(),
      patch(
        f"{_BLOCK_READS}.get_taxonomy_block", return_value=_block(elements=2, held=4)
      ),
    ):
      tool = GetTaxonomyBlockTool(_client())._execute_sync(
        {"id": "tax_coa", "sections": ["elements"], "limit": 2, "offset": 2}
      )
    assert tool["truncated"] == []

  def test_a_section_longer_than_a_million_rows_is_read_to_its_end(self):
    """Whatever a count names can be paged to: the offset has no ceiling
    below the count's own type."""
    with (
      _sessions(),
      patch(
        f"{_BLOCK_READS}.get_taxonomy_block",
        return_value=_block(elements=2, held=1_444_852),
      ) as read,
    ):
      tool = GetTaxonomyBlockTool(_client())._execute_sync(
        {"id": "tax_coa", "sections": ["elements"], "limit": 2, "offset": 1_444_000}
      )
    assert "error" not in tool
    assert read.call_args.kwargs["offset"] == 1_444_000
    assert tool["truncated"] == ["elements"]

  def test_a_container_that_lists_no_rows_has_no_next_page(self):
    container = TaxonomyBlockEnvelope(
      id="tax_sched",
      name="Schedules",
      taxonomy_type="schedule",
      display_name="Schedule Container",
      category="Close",
      structure_count=6,
    )
    with (
      _sessions(),
      patch(f"{_BLOCK_READS}.get_taxonomy_block", return_value=container),
    ):
      tool = GetTaxonomyBlockTool(_client())._execute_sync(
        {"id": "tax_sched", "limit": 2}
      )
    assert tool["structures"] == []
    assert tool["structure_count"] == 6
    assert tool["truncated"] == []

  def test_a_missing_block_is_not_found(self):
    with (
      _sessions(),
      patch(f"{_BLOCK_READS}.get_taxonomy_block", return_value=None),
    ):
      tool = GetTaxonomyBlockTool(_client())._execute_sync({"id": "tax_x"})
    assert tool["error"] == "not_found"


_TOOLS_UNDER_TEST = (
  ListAccountsTool,
  ListJournalEntriesTool,
  ListTransactionsTool,
  GetTrialBalanceTool,
  GetMappedTrialBalanceTool,
  ListReconciliationsTool,
  SearchLibraryElementsTool,
  GetAccountRegisterTool,
  ListFlowCandidatesTool,
  GetClassificationStatsTool,
  ListDischargeCandidatesTool,
  ListBankAccountsTool,
  ListReportsTool,
  ListReportSharesTool,
  ListElementArcsTool,
  ListEntitiesTool,
  ListIndustriesTool,
  GetTransactionTool,
  ListAllocationOverridesTool,
  ListTaxonomyBlocksTool,
  GetTaxonomyBlockTool,
)


@pytest.mark.unit
@pytest.mark.parametrize("tool_class", _TOOLS_UNDER_TEST)
def test_each_is_an_explicit_read(tool_class):
  definition = tool_class(_client()).get_tool_definition()
  assert definition["inputSchema"]["type"] == "object"
  assert "graphql" not in definition["description"].lower()
  assert tool_annotations(definition["name"], "T") == {
    "title": "T",
    "readOnlyHint": True,
    "destructiveHint": False,
    "idempotentHint": True,
    "openWorldHint": False,
  }


@pytest.mark.unit
class TestFaultsAndBounds:
  @pytest.mark.parametrize("limit", [0, -5, 1001, "many", True, 2.5, 2.5e9])
  def test_a_limit_outside_the_schema_is_refused(self, limit):
    with patch(f"{_READS}.account_register.get_account_register") as read:
      result = GetAccountRegisterTool(_client())._execute_sync(
        {"account_id": "el_rent", "limit": limit}
      )
    assert result == {
      "error": "invalid_arguments",
      "message": "limit must be between 1 and 1000",
    }
    read.assert_not_called()

  @pytest.mark.parametrize("limit", [1, 1000, "50"])
  def test_a_limit_inside_it_is_passed_on(self, limit):
    with (
      _sessions(),
      patch(
        f"{_READS}.account_register.get_account_register", return_value=_REGISTER
      ) as read,
    ):
      GetAccountRegisterTool(_client())._execute_sync(
        {"account_id": "el_rent", "limit": limit}
      )
    assert read.call_args.kwargs["limit"] == int(limit)

  def test_a_window_that_ends_before_it_starts_is_passed_on(self):
    """The read answers an inverted window as an empty one (see
    `test_account_register_db`); the tool does not refuse it first."""
    with (
      _sessions(),
      patch(
        f"{_READS}.account_register.get_account_register", return_value=_REGISTER
      ) as read,
    ):
      result = GetAccountRegisterTool(_client())._execute_sync(
        {
          "account_id": "el_rent",
          "start_date": "2026-09-30",
          "end_date": "2026-09-01",
        }
      )
    assert "error" not in result
    assert read.call_args.kwargs["start_date"] == date(2026, 9, 30)
    assert read.call_args.kwargs["end_date"] == date(2026, 9, 1)

  @pytest.mark.parametrize(
    ("tool_class", "target", "arguments"),
    [
      (
        GetAccountRegisterTool,
        f"{_READS}.account_register.get_account_register",
        {"account_id": "el_rent"},
      ),
      (ListBankAccountsTool, f"{_READS}.bank_accounts.list_bank_accounts", {}),
      (ListFlowCandidatesTool, f"{_READS}.taxonomies.list_entity_flow_candidates", {}),
      (
        GetClassificationStatsTool,
        f"{_READS}.classification.classification_stats",
        {"period": "2026-09"},
      ),
      (
        ListDischargeCandidatesTool,
        f"{_READS}.ar_ap.list_discharge_candidates",
        {"event_id": "evt_1"},
      ),
      (ListReportsTool, f"{_READS}.reports.list_reports", {}),
      (ListReportSharesTool, f"{_READS}.report_shares.list_report_shares", {}),
      (
        ListElementArcsTool,
        "robosystems.operations.library.reads.get_element_arcs",
        {"element_id": "el_rent"},
      ),
      (ListAccountsTool, f"{_READS}.accounts.list_accounts", {}),
      (
        ListJournalEntriesTool,
        f"{_READS}.journal_entries.list_journal_entries",
        {},
      ),
      (ListTransactionsTool, f"{_READS}.transactions.list_transactions", {}),
      (GetTrialBalanceTool, f"{_READS}.trial_balance.get_trial_balance", {}),
      (
        GetMappedTrialBalanceTool,
        f"{_READS}.taxonomies.get_mapped_trial_balance",
        {"mapping_id": "map_1"},
      ),
      (
        ListReconciliationsTool,
        f"{_READS}.reconciliations.list_reconciliations",
        {"period": "2026-09"},
      ),
      (
        SearchLibraryElementsTool,
        "robosystems.operations.library.reads.search_elements",
        {"query": "cash"},
      ),
      (ListEntitiesTool, f"{_READS}.entity.list_entities", {}),
      (ListIndustriesTool, f"{_READS}.industries.list_industries", {}),
      (
        GetTransactionTool,
        f"{_READS}.transactions.get_transaction",
        {"transaction_id": "txn_1"},
      ),
      (
        ListAllocationOverridesTool,
        f"{_READS}.consolidation.allocation_overrides",
        {"entity_id": "ent_s"},
      ),
      (ListTaxonomyBlocksTool, f"{_BLOCK_READS}.list_taxonomy_blocks", {}),
      (GetTaxonomyBlockTool, f"{_BLOCK_READS}.get_taxonomy_block", {"id": "tax_coa"}),
    ],
  )
  def test_an_unexpected_fault_answers_a_fixed_message(
    self, tool_class, target, arguments
  ):
    secret = "connection to 10.0.0.12:5432 refused for role tenant_kg01"
    with (
      _sessions(),
      patch(f"{_READS}.bank_accounts.load_connection_health", return_value={}),
      patch(target, side_effect=RuntimeError(secret)),
    ):
      tool = tool_class(_client())
      result = tool._execute_sync(arguments)
    name = tool.get_tool_definition()["name"]
    assert result == {"error": "command_failed", "message": f"{name} failed"}
