"""Strawberry types for roboledger queries, derived from the REST Pydantic
models. Recursive types (`AccountTreeNode`) are hand-written because the
pydantic decorator cannot resolve self-references.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date, datetime
from enum import Enum
from typing import cast

import strawberry
from sqlalchemy.orm import Session
from strawberry.dataloader import DataLoader
from strawberry.scalars import JSON

from robosystems.graphql.scalars import BigInt
from robosystems.graphql.types._pydantic import pydantic_type

# Must import first: the pydantic decorator fails on types referencing an
# unregistered PaginationInfo.
from robosystems.graphql.types.common import PaginationInfo  # noqa: F401
from robosystems.models.api.event_block import (
  EventBlockEnvelope as PydanticEventBlockEnvelope,
)
from robosystems.models.api.event_handler import (
  EventHandlerListResponse as PydanticEventHandlerListResponse,
)
from robosystems.models.api.event_handler import (
  EventHandlerResponse as PydanticEventHandlerResponse,
)
from robosystems.models.api.extensions.account_register import (
  AccountRegisterResponse as PydanticAccountRegisterResponse,
)
from robosystems.models.api.extensions.account_register import (
  RegisterAccount as PydanticRegisterAccount,
)
from robosystems.models.api.extensions.account_register import (
  RegisterLine as PydanticRegisterLine,
)
from robosystems.models.api.extensions.account_rollups import (
  AccountRollupGroup as PydanticAccountRollupGroup,
)
from robosystems.models.api.extensions.account_rollups import (
  AccountRollupRow as PydanticAccountRollupRow,
)
from robosystems.models.api.extensions.account_rollups import (
  AccountRollupsResponse as PydanticAccountRollupsResponse,
)
from robosystems.models.api.extensions.accounts import (
  AccountListResponse as PydanticAccountListResponse,
)
from robosystems.models.api.extensions.accounts import (
  AccountResponse as PydanticAccountResponse,
)
from robosystems.models.api.extensions.accounts import (
  AccountTreeNode as PydanticAccountTreeNode,
)
from robosystems.models.api.extensions.agent import (
  AgentClassification as PydanticAgentClassification,
)
from robosystems.models.api.extensions.agent import (
  ClassificationSourceStats as PydanticClassificationSourceStats,
)
from robosystems.models.api.extensions.agent import (
  ClassificationStatsResponse as PydanticClassificationStatsResponse,
)
from robosystems.models.api.extensions.agent import (
  LedgerAgentResponse as PydanticAgentResponse,
)
from robosystems.models.api.extensions.ar_ap import (
  AgedAgentRow as PydanticAgedAgentRow,
)
from robosystems.models.api.extensions.ar_ap import (
  AgedBalances as PydanticAgedBalances,
)
from robosystems.models.api.extensions.ar_ap import (
  AgingBuckets as PydanticAgingBuckets,
)
from robosystems.models.api.extensions.ar_ap import (
  ControlAccount as PydanticControlAccount,
)
from robosystems.models.api.extensions.ar_ap import (
  ControlTieOut as PydanticControlTieOut,
)
from robosystems.models.api.extensions.ar_ap import (
  DischargeCandidates as PydanticDischargeCandidates,
)
from robosystems.models.api.extensions.ar_ap import (
  IntercompanyPair as PydanticIntercompanyPair,
)
from robosystems.models.api.extensions.ar_ap import (
  OpenBalanceAggregate as PydanticOpenBalanceAggregate,
)
from robosystems.models.api.extensions.ar_ap import (
  OpenBalanceByAgent as PydanticOpenBalanceByAgent,
)
from robosystems.models.api.extensions.ar_ap import (
  OpenItem as PydanticOpenItem,
)
from robosystems.models.api.extensions.bank_accounts import (
  BankAccountListResponse as PydanticBankAccountListResponse,
)
from robosystems.models.api.extensions.bank_accounts import (
  BankAccountResponse as PydanticBankAccountResponse,
)
from robosystems.models.api.extensions.blocked_source_graphs import (
  BlockedSourceGraphListResponse as PydanticBlockedSourceGraphListResponse,
)
from robosystems.models.api.extensions.blocked_source_graphs import (
  BlockedSourceGraphResponse as PydanticBlockedSourceGraphResponse,
)
from robosystems.models.api.extensions.closing_book import (
  ClosingBookCategory as PydanticClosingBookCategory,
)
from robosystems.models.api.extensions.closing_book import (
  ClosingBookItem as PydanticClosingBookItem,
)
from robosystems.models.api.extensions.closing_book import (
  ClosingBookStructuresResponse as PydanticClosingBookStructuresResponse,
)
from robosystems.models.api.extensions.consolidation import (
  AllocationOverrideListResponse as PydanticAllocationOverrideListResponse,
)
from robosystems.models.api.extensions.consolidation import (
  AllocationOverrideRecord as PydanticAllocationOverrideRecord,
)
from robosystems.models.api.extensions.consolidation import (
  AllocationShareResponse as PydanticAllocationShareResponse,
)
from robosystems.models.api.extensions.dimensions import (
  DimensionListResponse as PydanticDimensionListResponse,
)
from robosystems.models.api.extensions.dimensions import (
  DimensionResponse as PydanticDimensionResponse,
)
from robosystems.models.api.extensions.dimensions import (
  LineDimension as PydanticLineDimension,
)
from robosystems.models.api.extensions.entity import (
  IndustryResponse as PydanticIndustry,
)
from robosystems.models.api.extensions.entity import (
  LedgerEntityResponse as PydanticLedgerEntity,
)
from robosystems.models.api.extensions.fiscal_calendar import (
  DraftEntryResponse as PydanticDraftEntryResponse,
)
from robosystems.models.api.extensions.fiscal_calendar import (
  DraftLineItem as PydanticDraftLineItem,
)
from robosystems.models.api.extensions.fiscal_calendar import (
  FiscalCalendarResponse as PydanticFiscalCalendarResponse,
)
from robosystems.models.api.extensions.fiscal_calendar import (
  FiscalPeriodSummary as PydanticFiscalPeriodSummary,
)
from robosystems.models.api.extensions.fiscal_calendar import (
  PendingObligationDetailResponse as PydanticPendingObligationDetailResponse,
)
from robosystems.models.api.extensions.fiscal_calendar import (
  PeriodDraftsResponse as PydanticPeriodDraftsResponse,
)
from robosystems.models.api.extensions.publish_lists import (
  PublishListDetailResponse as PydanticPublishListDetailResponse,
)
from robosystems.models.api.extensions.publish_lists import (
  PublishListListResponse as PydanticPublishListListResponse,
)
from robosystems.models.api.extensions.publish_lists import (
  PublishListMemberResponse as PydanticPublishListMemberResponse,
)
from robosystems.models.api.extensions.publish_lists import (
  PublishListResponse as PydanticPublishListResponse,
)
from robosystems.models.api.extensions.reconciliations import (
  ReconciliationComponent as PydanticReconciliationComponent,
)
from robosystems.models.api.extensions.reconciliations import (
  ReconciliationListResponse as PydanticReconciliationListResponse,
)
from robosystems.models.api.extensions.reconciliations import (
  ReconciliationRollForward as PydanticReconciliationRollForward,
)
from robosystems.models.api.extensions.reconciliations import (
  ReconciliationRow as PydanticReconciliationRow,
)
from robosystems.models.api.extensions.reconciliations import (
  ReconciliationSummary as PydanticReconciliationSummary,
)
from robosystems.models.api.extensions.report_shares import (
  ReportShareListResponse as PydanticReportShareListResponse,
)
from robosystems.models.api.extensions.report_shares import (
  ReportShareResponse as PydanticReportShareResponse,
)
from robosystems.models.api.extensions.reports import (
  FactRowResponse as PydanticFactRowResponse,
)
from robosystems.models.api.extensions.reports import (
  PeriodSpec as PydanticPeriodSpec,
)
from robosystems.models.api.extensions.reports import (
  ReportBundleDownloadResponse as PydanticReportBundleDownloadResponse,
)
from robosystems.models.api.extensions.reports import (
  ReportListResponse as PydanticReportListResponse,
)
from robosystems.models.api.extensions.reports import (
  ReportResponse as PydanticReportResponse,
)
from robosystems.models.api.extensions.reports import (
  StatementResponse as PydanticStatementResponse,
)
from robosystems.models.api.extensions.reports import (
  StructureSummary as PydanticStructureSummary,
)
from robosystems.models.api.extensions.reports import (
  ValidationCheckResponse as PydanticValidationCheckResponse,
)
from robosystems.models.api.extensions.schedules import (
  CloseReceiptResponse as PydanticCloseReceiptResponse,
)
from robosystems.models.api.extensions.schedules import (
  PeriodCloseItemResponse as PydanticPeriodCloseItemResponse,
)
from robosystems.models.api.extensions.schedules import (
  PeriodCloseStatusResponse as PydanticPeriodCloseStatusResponse,
)
from robosystems.models.api.extensions.summary import (
  LedgerSummaryResponse as PydanticLedgerSummaryResponse,
)
from robosystems.models.api.extensions.taxonomies import (
  AssociationResponse as PydanticAssociationResponse,
)
from robosystems.models.api.extensions.taxonomies import (
  ElementListResponse as PydanticElementListResponse,
)
from robosystems.models.api.extensions.taxonomies import (
  ElementResponse as PydanticElementResponse,
)
from robosystems.models.api.extensions.taxonomies import (
  FlowCandidate as PydanticFlowCandidate,
)
from robosystems.models.api.extensions.taxonomies import (
  MappedTrialBalanceResponse as PydanticMappedTrialBalanceResponse,
)
from robosystems.models.api.extensions.taxonomies import (
  MappedTrialBalanceRow as PydanticMappedTrialBalanceRow,
)
from robosystems.models.api.extensions.taxonomies import (
  MappingCoverageResponse as PydanticMappingCoverageResponse,
)
from robosystems.models.api.extensions.taxonomies import (
  MappingDetailResponse as PydanticMappingDetailResponse,
)
from robosystems.models.api.extensions.taxonomies import (
  StructureListResponse as PydanticStructureListResponse,
)
from robosystems.models.api.extensions.taxonomies import (
  StructureResponse as PydanticStructureResponse,
)
from robosystems.models.api.extensions.taxonomies import (
  SuggestedTarget as PydanticSuggestedTarget,
)
from robosystems.models.api.extensions.taxonomies import (
  TaxonomyListResponse as PydanticTaxonomyListResponse,
)
from robosystems.models.api.extensions.taxonomies import (
  TaxonomyResponse as PydanticTaxonomyResponse,
)
from robosystems.models.api.extensions.taxonomies import (
  UnmappedElementResponse as PydanticUnmappedElementResponse,
)
from robosystems.models.api.extensions.taxonomies import (
  UnreachableMapping as PydanticUnreachableMapping,
)
from robosystems.models.api.extensions.transactions import (
  LedgerEntryResponse as PydanticLedgerEntryResponse,
)
from robosystems.models.api.extensions.transactions import (
  LedgerJournalEntryListResponse as PydanticLedgerJournalEntryListResponse,
)
from robosystems.models.api.extensions.transactions import (
  LedgerJournalEntryResponse as PydanticLedgerJournalEntryResponse,
)
from robosystems.models.api.extensions.transactions import (
  LedgerLineItemResponse as PydanticLedgerLineItemResponse,
)
from robosystems.models.api.extensions.transactions import (
  LedgerTransactionDetailResponse as PydanticLedgerTransactionDetailResponse,
)
from robosystems.models.api.extensions.transactions import (
  LedgerTransactionListResponse as PydanticLedgerTransactionListResponse,
)
from robosystems.models.api.extensions.transactions import (
  LedgerTransactionSummaryResponse as PydanticLedgerTransactionSummaryResponse,
)
from robosystems.models.api.extensions.trial_balance import (
  TrialBalanceResponse as PydanticTrialBalanceResponse,
)
from robosystems.models.api.extensions.trial_balance import (
  TrialBalanceRow as PydanticTrialBalanceRow,
)

# ── Entity ────────────────────────────────────────────────────────────────


@pydantic_type(model=PydanticLedgerEntity, all_fields=True)
class LedgerEntity:
  """The top-level ledger entity (company/organization) for a graph."""


@pydantic_type(model=PydanticIndustry, all_fields=True)
class Industry:
  """One node of the industry classification an entity's `industry` names."""


# ── Agents ────────────────────────────────────────────────────────────────


@pydantic_type(model=PydanticAgentClassification, all_fields=True)
class AgentClassification:
  """A counterparty's default account, learned from committed lines or set by
  hand."""


@strawberry.type
class Agent:
  """A counterparty (customer, vendor, employee, etc.) referenced by events.

  Hand-written because `address: dict` needs the JSON scalar — Strawberry's
  pydantic decorator cannot map an untyped dict field.
  """

  id: str
  agent_type: str
  name: str
  legal_name: str | None
  tax_id_value: strawberry.Private[str | None]
  registration_number: str | None
  duns: str | None
  lei: str | None
  email: str | None
  phone: str | None
  address: JSON | None
  source: str
  external_id: str | None
  is_active: bool
  is_1099_recipient: bool
  classification: AgentClassification | None
  classifications: list[AgentClassification]
  created_at: datetime | None
  updated_at: datetime | None
  created_by: str | None

  @classmethod
  def from_pydantic(cls, row: PydanticAgentResponse) -> Agent:
    return cls(
      id=row.id,
      agent_type=row.agent_type,
      name=row.name,
      legal_name=row.legal_name,
      tax_id_value=row.tax_id,
      registration_number=row.registration_number,
      duns=row.duns,
      lei=row.lei,
      email=row.email,
      phone=row.phone,
      address=cast("JSON | None", row.address),
      source=row.source,
      external_id=row.external_id,
      is_active=row.is_active,
      is_1099_recipient=row.is_1099_recipient,
      classification=(
        AgentClassification.from_pydantic(row.classification)
        if row.classification is not None
        else None
      ),
      classifications=[
        AgentClassification.from_pydantic(c) for c in row.classifications
      ],
      created_at=row.created_at,
      updated_at=row.updated_at,
      created_by=row.created_by,
    )

  @strawberry.field(name="taxId")
  def tax_id(self, info: strawberry.Info) -> str | None:
    # Resolved per field, not masked by response key, so an alias or fragment
    # cannot read the full value through the MCP surface.
    value = self.tax_id_value
    if not value:
      return value
    ctx = info.context
    surface = (
      ctx.get("surface") if isinstance(ctx, dict) else getattr(ctx, "surface", None)
    )
    if surface == "mcp":
      return "***" + value[-4:]
    return value

  @strawberry.field
  async def open_receivable(self, info: strawberry.Info) -> OpenBalanceByAgent | None:
    """This agent's open AR balance, or null when fully settled."""
    from robosystems.operations.roboledger.reads import ar_ap as reads_ar_ap

    return await _open_balance(
      info, "open_receivables", reads_ar_ap.list_open_receivables_by_agent, self.id
    )

  @strawberry.field
  async def open_payable(self, info: strawberry.Info) -> OpenBalanceByAgent | None:
    """This agent's open AP balance, or null when fully settled."""
    from robosystems.operations.roboledger.reads import ar_ap as reads_ar_ap

    return await _open_balance(
      info, "open_payables", reads_ar_ap.list_open_payables_by_agent, self.id
    )


async def _open_balance(
  info: strawberry.Info,
  key: str,
  list_by_agent: Callable[[Session], list[PydanticOpenBalanceByAgent]],
  agent_id: str,
) -> OpenBalanceByAgent | None:
  """One agent's row from the graph's per-agent balances, loaded once per
  request however many agents (or aliases) ask."""
  from robosystems.graphql.resolvers._common import load_once

  balances = await load_once(
    info,
    "roboledger",
    key,
    lambda session: {row.agent_id: row for row in list_by_agent(session)},
  )
  row = balances.get(agent_id)
  return None if row is None else OpenBalanceByAgent.from_pydantic(row)


# ── AR / AP open balances ─────────────────────────────────────────────────


@pydantic_type(model=PydanticOpenBalanceAggregate, all_fields=True)
class OpenBalanceAggregate:
  """Graph-wide open AR or AP totals."""


@pydantic_type(model=PydanticOpenBalanceByAgent, all_fields=True)
class OpenBalanceByAgent:
  """Per-counterparty open balance row."""


@pydantic_type(model=PydanticOpenItem, all_fields=True)
class OpenItem:
  """One open invoice or bill as of a date."""


@pydantic_type(model=PydanticIntercompanyPair, all_fields=True)
class IntercompanyPair:
  """Both sides of what two group members owe each other."""


@pydantic_type(model=PydanticAgingBuckets, all_fields=True)
class AgingBuckets:
  """Open amounts by how far past due they are."""


@pydantic_type(model=PydanticAgedAgentRow, all_fields=True)
class AgedAgentRow:
  """One counterparty's open items, bucketed."""


@pydantic_type(model=PydanticControlAccount, all_fields=True)
class ControlAccount:
  """An account open items are tied out against."""


@pydantic_type(model=PydanticControlTieOut, all_fields=True)
class ControlTieOut:
  """One entity's open items against its control accounts."""


@pydantic_type(model=PydanticAgedBalances, all_fields=True)
class AgedBalances:
  """Receivables or payables aged at a date."""


@pydantic_type(model=PydanticDischargeCandidates, all_fields=True)
class DischargeCandidates:
  """The open invoices or bills a payment may settle."""


# ── Event blocks (inbox) ──────────────────────────────────────────────────


@strawberry.type
class EventBlock:
  """An REA event in the ledger inbox.

  Hand-written because `metadata: dict[str, Any]` needs the JSON scalar —
  Strawberry's pydantic decorator cannot map an untyped dict field. The
  envelope is the canonical "something happened" record; GL rows live
  downstream behind a handler.
  """

  id: str
  event_type: str
  event_category: str
  event_class: str
  status: str
  occurred_at: datetime
  effective_at: datetime | None
  # When an obligation (an invoice issued, a bill received) falls due.
  due_date: date | None
  source: str
  external_id: str | None
  external_url: str | None
  amount: BigInt | None
  currency: str
  description: str | None
  metadata: JSON
  is_reconciling_item: bool
  dimension_ids: list[str]
  agent_id: str | None
  resource_type: str | None
  resource_element_id: str | None
  replaced_by_event_id: str | None
  replaces_event_id: str | None
  obligated_by_event_id: str | None
  discharges_event_id: str | None
  # The stored document this event rests on: a bill, a receipt, a statement.
  document_id: str | None
  created_at: datetime
  created_by: str

  @classmethod
  def from_pydantic(cls, row: PydanticEventBlockEnvelope) -> EventBlock:
    return cls(
      id=row.id,
      event_type=row.event_type,
      event_category=row.event_category,
      event_class=row.event_class,
      status=row.status,
      occurred_at=row.occurred_at,
      effective_at=row.effective_at,
      due_date=row.due_date,
      source=row.source,
      external_id=row.external_id,
      external_url=row.external_url,
      amount=cast("BigInt | None", row.amount),
      currency=row.currency,
      description=row.description,
      metadata=cast("JSON", row.metadata),
      is_reconciling_item=row.is_reconciling_item,
      dimension_ids=list(row.dimension_ids),
      agent_id=row.agent_id,
      resource_type=row.resource_type,
      resource_element_id=row.resource_element_id,
      replaced_by_event_id=row.replaced_by_event_id,
      replaces_event_id=row.replaces_event_id,
      obligated_by_event_id=row.obligated_by_event_id,
      discharges_event_id=row.discharges_event_id,
      document_id=row.document_id,
      created_at=row.created_at,
      created_by=row.created_by,
    )

  @strawberry.field
  async def triggered_entries(self, info: strawberry.Info) -> list[LedgerJournalEntry]:
    """The journal entries this event's handler wrote, oldest first.

    What did post, where `previewEventBlock` is what would. Empty for an event
    still in the inbox; an entry a restatement superseded is left out.
    """
    rows = await _event_entries_loader(info).load(self.id)
    return [LedgerJournalEntry.from_pydantic(row) for row in rows]


def _event_entries_loader(
  info: strawberry.Info,
) -> DataLoader[str, list[PydanticLedgerJournalEntryResponse]]:
  """One query per request for every event's entries, however many events a
  list returns."""
  loaders = info.context.setdefault("dataloaders", {})
  if "event_entries" not in loaders:

    async def load(
      event_ids: list[str],
    ) -> list[list[PydanticLedgerJournalEntryResponse]]:
      from robosystems.graphql.resolvers._common import open_extensions_session
      from robosystems.middleware.operations import run_off_loop
      from robosystems.operations.roboledger.reads.journal_entries import (
        entries_by_event,
      )

      def run() -> dict[str, list[PydanticLedgerJournalEntryResponse]]:
        with open_extensions_session(info, "roboledger") as session:
          return entries_by_event(session, list(event_ids))

      found = await run_off_loop(run)
      return [found.get(event_id, []) for event_id in event_ids]

    loaders["event_entries"] = DataLoader(load_fn=load)
  return loaders["event_entries"]


# ── Summary ───────────────────────────────────────────────────────────────


@pydantic_type(model=PydanticLedgerSummaryResponse, all_fields=True)
class LedgerSummary:
  """Counts + date range + connection metadata for a ledger graph."""


# ── Accounts ──────────────────────────────────────────────────────────────


@pydantic_type(model=PydanticAccountResponse, all_fields=True)
class Account:
  """A single Chart of Accounts element."""


@pydantic_type(model=PydanticAccountListResponse, all_fields=True)
class AccountList:
  """Paginated list of Chart of Accounts elements."""


@pydantic_type(model=PydanticBankAccountResponse, all_fields=True)
class BankAccount:
  """A bank or card account on an entity's chart, and what writes to it."""


@pydantic_type(model=PydanticBankAccountListResponse, all_fields=True)
class BankAccountList:
  """The group's bank and card accounts."""


@strawberry.type
class AccountTreeNode:
  """Recursive Chart of Accounts tree node.

  Hand-written because `children: list[AccountTreeNode]` is a
  self-reference — Strawberry's `experimental.pydantic.type` decorator
  cannot resolve that automatically. Use `from_pydantic` to convert a
  `PydanticAccountTreeNode` (which `operations/roboledger/reads/accounts.py`
  returns) into this type.
  """

  id: strawberry.ID
  code: str | None
  name: str
  trait: str | None
  account_type: str | None
  balance_type: str
  depth: int
  is_active: bool
  children: list[AccountTreeNode]

  @classmethod
  def from_pydantic(cls, node: PydanticAccountTreeNode) -> AccountTreeNode:
    return cls(
      id=strawberry.ID(node.id),
      code=node.code,
      name=node.name,
      trait=node.trait,
      account_type=node.account_type,
      balance_type=node.balance_type,
      depth=node.depth,
      is_active=node.is_active,
      children=[cls.from_pydantic(c) for c in node.children],
    )


@strawberry.type
class AccountTree:
  """Chart of Accounts rendered as a parent/child tree."""

  roots: list[AccountTreeNode]
  total_accounts: int


# ── Account rollups ───────────────────────────────────────────────────────


@pydantic_type(model=PydanticAccountRollupRow, all_fields=True)
class AccountRollupRow:
  """Single CoA account row within an account rollup group."""


@pydantic_type(model=PydanticAccountRollupGroup, all_fields=True)
class AccountRollupGroup:
  """Reporting-element-keyed group of CoA accounts rolled into it."""


@pydantic_type(model=PydanticAccountRollupsResponse, all_fields=True)
class AccountRollups:
  """Account rollups — CoA accounts grouped by reporting element with balances."""


# ── Reconciliations ───────────────────────────────────────────────────────


@pydantic_type(model=PydanticReconciliationComponent, all_fields=True)
class ReconciliationComponent:
  """One part of an account's independent balance: a schedule, a statement,
  or a line the bank had not cleared."""


@pydantic_type(model=PydanticReconciliationRollForward, all_fields=True)
class ReconciliationRollForward:
  """A statement carried to the period end by the bank feed's own lines."""


@pydantic_type(model=PydanticReconciliationRow, all_fields=True)
class ReconciliationRow:
  """One account: the ledger's balance, the independent balance, the difference."""


@pydantic_type(model=PydanticReconciliationSummary, all_fields=True)
class ReconciliationSummary:
  """One reconciliation's standing for a period."""


@pydantic_type(model=PydanticReconciliationListResponse, all_fields=True)
class ReconciliationList:
  """Every reconciliation's standing for one period."""


# ── Trial balance ─────────────────────────────────────────────────────────


@pydantic_type(model=PydanticTrialBalanceRow, all_fields=True)
class TrialBalanceRow:
  """Single row of the trial balance (one per account)."""


@pydantic_type(model=PydanticTrialBalanceResponse, all_fields=True)
class TrialBalance:
  """Trial balance for posted entries in a date range."""


# ── Transactions ──────────────────────────────────────────────────────────


@pydantic_type(model=PydanticLedgerTransactionSummaryResponse, all_fields=True)
class LedgerTransactionSummary:
  """Transaction header — used in list views."""


@pydantic_type(model=PydanticLedgerTransactionListResponse, all_fields=True)
class LedgerTransactionList:
  """Paginated list of transactions."""


@pydantic_type(model=PydanticLineDimension, all_fields=True)
class LineDimension:
  """A management dimension member a ledger line carries."""


# ── Account register ──────────────────────────────────────────────────────


@pydantic_type(model=PydanticRegisterAccount, all_fields=True)
class RegisterAccount:
  """The account a register reads."""


@pydantic_type(model=PydanticRegisterLine, all_fields=True)
class RegisterLine:
  """One line of an account register, with the balance it leaves."""


@pydantic_type(model=PydanticAccountRegisterResponse, all_fields=True)
class AccountRegister:
  """One account's landed lines over a window, oldest first, with a running
  balance."""


@pydantic_type(model=PydanticDimensionResponse, all_fields=True)
class Dimension:
  """One member of a management dimension (department, class, location,
  project)."""


@pydantic_type(model=PydanticDimensionListResponse, all_fields=True)
class DimensionList:
  """The graph's management dimension members, by axis then name."""


@pydantic_type(model=PydanticLedgerLineItemResponse, all_fields=True)
class LedgerLineItem:
  """Single debit/credit line item within an entry."""


@pydantic_type(model=PydanticLedgerEntryResponse, all_fields=True)
class LedgerEntry:
  """A single journal entry with all line items."""


@pydantic_type(model=PydanticLedgerTransactionDetailResponse, all_fields=True)
class LedgerTransactionDetail:
  """Transaction with all entries and line items fully expanded."""


# ── Journal entries ───────────────────────────────────────────────────────


@pydantic_type(model=PydanticLedgerJournalEntryResponse, all_fields=True)
class LedgerJournalEntry:
  """A journal entry read on its own terms, parent transaction or not."""


@pydantic_type(model=PydanticLedgerJournalEntryListResponse, all_fields=True)
class LedgerJournalEntryList:
  """Paginated journal listing."""


# ── Taxonomies / elements / structures / mappings ────────────────────────


@pydantic_type(model=PydanticTaxonomyResponse, all_fields=True)
class Taxonomy:
  """A taxonomy definition (CoA, reporting, mapping, or schedule)."""


@pydantic_type(model=PydanticTaxonomyListResponse, all_fields=True)
class TaxonomyList:
  """List of taxonomies."""


@pydantic_type(model=PydanticElementResponse, all_fields=True)
class Element:
  """Element with taxonomy context."""


@pydantic_type(model=PydanticElementListResponse, all_fields=True)
class ElementList:
  """Paginated list of elements."""


@pydantic_type(model=PydanticSuggestedTarget, all_fields=True)
class SuggestedTarget:
  """A suggested mapping target from the reporting taxonomy."""


@pydantic_type(model=PydanticFlowCandidate, all_fields=True)
class FlowCandidate:
  """A cash flow row a line may be tagged with: the flow that overrides the
  account's default on the cash flow and equity statements."""


@pydantic_type(model=PydanticUnmappedElementResponse, all_fields=True)
class UnmappedElement:
  """An element not yet mapped to the reporting taxonomy."""


@pydantic_type(model=PydanticStructureResponse, all_fields=True)
class Structure:
  """A structure (statement, mapping, schedule, etc.)."""


@pydantic_type(model=PydanticStructureListResponse, all_fields=True)
class StructureList:
  """List of structures."""


@pydantic_type(model=PydanticAssociationResponse, all_fields=True)
class Association:
  """A single element-to-element association within a mapping."""


@pydantic_type(model=PydanticMappingDetailResponse, all_fields=True)
class MappingDetail:
  """A mapping structure with all its associations expanded."""


@pydantic_type(model=PydanticUnreachableMapping, all_fields=True)
class UnreachableMappingType:
  """A CoA→rs-gaap mapping whose target doesn't reach a Network root."""


@pydantic_type(model=PydanticMappingCoverageResponse, all_fields=True)
class MappingCoverage:
  """Coverage stats for a mapping (mapped / unmapped / confidence bands)."""


@pydantic_type(model=PydanticClassificationSourceStats, all_fields=True)
class ClassificationSourceStats:
  """One suggestion source's share of a month's committed bank lines."""


@pydantic_type(model=PydanticClassificationStatsResponse, all_fields=True)
class ClassificationStats:
  """How a month's bank lines were classified: taken as suggested, overridden,
  split, or chosen with no suggestion, and the share that needed a person."""


# ── Fiscal calendar ───────────────────────────────────────────────────────


@pydantic_type(model=PydanticFiscalPeriodSummary, all_fields=True)
class FiscalPeriodSummary:
  """Single fiscal period row."""


@pydantic_type(model=PydanticPendingObligationDetailResponse, all_fields=True)
class PendingObligationDetail:
  """One pending schedule-derived obligation blocking close."""


@pydantic_type(model=PydanticFiscalCalendarResponse, all_fields=True)
class FiscalCalendar:
  """Current fiscal calendar state for a graph — pointers, gap, closeable."""


# ── Period drafts (close review) ──────────────────────────────────────────


@pydantic_type(model=PydanticDraftLineItem, all_fields=True)
class DraftLineItem:
  """Single line item within a draft entry."""


@pydantic_type(model=PydanticDraftEntryResponse, all_fields=True)
class DraftEntry:
  """A draft entry awaiting review before period close."""


@pydantic_type(model=PydanticPeriodDraftsResponse, all_fields=True)
class PeriodDrafts:
  """All draft entries for a fiscal period."""


# ── Schedules ─────────────────────────────────────────────────────────────


@pydantic_type(model=PydanticPeriodCloseItemResponse, all_fields=True)
class PeriodCloseItem:
  """Single schedule's close state within a fiscal period."""


@pydantic_type(model=PydanticCloseReceiptResponse, all_fields=True)
class CloseReceipt:
  """What a close did, stamped on the period it locked."""

  # dict-typed fields need the JSON scalar; the pydantic derivation can't map them.
  rule_summary: strawberry.scalars.JSON | None
  stamped_statement_sets: strawberry.scalars.JSON
  statement_rule_summary: strawberry.scalars.JSON | None
  gate_finding_counts: strawberry.scalars.JSON | None


@pydantic_type(model=PydanticPeriodCloseStatusResponse, all_fields=True)
class PeriodCloseStatus:
  """Close status for all schedules in a fiscal period."""


# ── Closing book ──────────────────────────────────────────────────────────


@pydantic_type(model=PydanticClosingBookItem, all_fields=True)
class ClosingBookItem:
  """Single sidebar item in the closing book viewer."""


@pydantic_type(model=PydanticClosingBookCategory, all_fields=True)
class ClosingBookCategory:
  """Sidebar category grouping multiple closing book items."""


@pydantic_type(model=PydanticClosingBookStructuresResponse, all_fields=True)
class ClosingBookStructures:
  """Closing book sidebar navigation — categories + items."""


# ── Reports ───────────────────────────────────────────────────────────────


@pydantic_type(model=PydanticPeriodSpec, all_fields=True)
class PeriodSpec:
  """A single reporting period column."""


@pydantic_type(model=PydanticStructureSummary, all_fields=True)
class StructureSummary:
  """Structure available within a report's taxonomy."""


@pydantic_type(model=PydanticReportResponse, all_fields=True)
class Report:
  """Report definition summary — structures + entity + sharing provenance."""

  # dict[str, int] needs the JSON scalar.
  rule_summary: strawberry.scalars.JSON | None


@pydantic_type(model=PydanticReportListResponse, all_fields=True)
class ReportList:
  """List of reports for a graph."""


@strawberry.enum
class ReportLifecycle(Enum):
  """Which reports a list returns, by filing status.

  `CURRENT` leaves out archived reports, `ARCHIVED` returns only those, and
  `ALL` returns every report. A filed report is archived rather than deleted
  when it should leave the current list, and can be unarchived.
  """

  CURRENT = "current"
  ARCHIVED = "archived"
  ALL = "all"


@strawberry.enum
class ReportDownloadFormat(Enum):
  """Serialization flavor for a Report bundle download.

  Names map to the operations-layer `RdfFlavor` / `XbrlFlavor`
  string values (`tavi`, `holon-jsonld`, `xbrl-2.1`).
  The hyphenated values aren't valid GraphQL enum *names*, so the wire
  names are `HOLON_JSONLD` / `XBRL_2_1` while the resolver forwards
  the `.value` to the ops read.

  `HOLON_JSONLD` is the dataset-form named-graph holon (scene / boundary /
  projection), stamped at publish; `HOLON_JSONLD_LINEAGE` is the same holon with its fourth graph,
  `#lineage`: the ledger lines, entries and events behind every frozen
  figure, for this graph's own members and never carried by a report shared
  in from another graph; `TAVI` is the report as Tavi JSON, the XBRL
  International standards form the SEC pipeline also publishes per filing,
  and `XBRL_2_1` the XBRL 2.1 package. The last three are materialized on first download
  off the same bundle. `DATABOOK` is the holon as a document to read: Markdown
  in which each section is a table whose values link to their facts in the
  holon, with the same facts as RDF beneath it. It is to the holon what
  inline XBRL is to XBRL, a rendering with the facts in it, so it leaves the
  arrangement, the roll-ups and the breakdowns by axis to the holon, which it
  names by digest. Written from the stored holon on first download.
  `WORKBOOK` is the holon as an Excel file: a sheet per section, a row per
  line, a column per period and each line's breakdowns beneath it. Every
  number is the reported fact and no cell is a formula. Also written from the
  stored holon on first download.
  """

  HOLON_JSONLD = "holon-jsonld"
  HOLON_JSONLD_LINEAGE = "holon-jsonld-lineage"
  DATABOOK = "databook"
  WORKBOOK = "workbook"
  XBRL_2_1 = "xbrl-2.1"
  TAVI = "tavi"


@pydantic_type(model=PydanticReportBundleDownloadResponse, all_fields=True)
class ReportBundleDownload:
  """Presigned-URL envelope for a published Report's serialization bundle."""


@pydantic_type(model=PydanticFactRowResponse, all_fields=True)
class FactRow:
  """Single row in a rendered financial statement."""


@pydantic_type(model=PydanticValidationCheckResponse, all_fields=True)
class ValidationCheck:
  """Validation result for a rendered statement."""


@pydantic_type(model=PydanticStatementResponse, all_fields=True)
class Statement:
  """Rendered financial statement — facts viewed through a structure."""


# ── Publish lists ─────────────────────────────────────────────────────────


@pydantic_type(model=PydanticPublishListMemberResponse, all_fields=True)
class PublishListMember:
  """Target graph membership in a publish list."""


@pydantic_type(model=PydanticPublishListResponse, all_fields=True)
class PublishList:
  """Publish list summary (without full member details)."""


@pydantic_type(model=PydanticPublishListDetailResponse, all_fields=True)
class PublishListDetail:
  """Full publish list with enriched members."""


@pydantic_type(model=PydanticPublishListListResponse, all_fields=True)
class PublishListList:
  """Paginated list of publish lists."""


# ── Report shares ─────────────────────────────────────────────────────────


@pydantic_type(model=PydanticReportShareResponse, all_fields=True)
class ReportShare:
  """One delivery of a report to a recipient graph, with its revocation state."""


@pydantic_type(model=PydanticReportShareListResponse, all_fields=True)
class ReportShareList:
  """Paginated list of a report's shares, newest first."""


# ── Event handlers ────────────────────────────────────────────────────────


@pydantic_type(model=PydanticEventHandlerResponse, all_fields=True)
class EventHandler:
  """A rule that turns a matching event into GL rows."""

  # dict-typed fields need the JSON scalar; the pydantic derivation can't map them.
  match_metadata_expression: strawberry.scalars.JSON | None
  transaction_template: strawberry.scalars.JSON


@pydantic_type(model=PydanticEventHandlerListResponse, all_fields=True)
class EventHandlerList:
  """A page of event handlers, highest priority first."""


# ── Consolidation allocations ─────────────────────────────────────────────


@pydantic_type(model=PydanticAllocationOverrideRecord, all_fields=True)
class AllocationOverrideRecord:
  """A member's allocation override for one month."""


@pydantic_type(model=PydanticAllocationShareResponse, all_fields=True)
class AllocationShare:
  """The outside owners' share of a member's result for one month."""


@pydantic_type(model=PydanticAllocationOverrideListResponse, all_fields=True)
class AllocationOverrideList:
  """Every month a member's allocation override is set for."""


# ── Blocked source graphs ─────────────────────────────────────────────────


@pydantic_type(model=PydanticBlockedSourceGraphResponse, all_fields=True)
class BlockedSourceGraph:
  """A source graph barred from sharing reports into this graph."""


@pydantic_type(model=PydanticBlockedSourceGraphListResponse, all_fields=True)
class BlockedSourceGraphList:
  """Paginated list of blocked source graphs."""


# ── Mapped trial balance ──────────────────────────────────────────────────


@pydantic_type(model=PydanticMappedTrialBalanceRow, all_fields=True)
class MappedTrialBalanceRow:
  """Single reporting-concept row in the mapped trial balance."""


@pydantic_type(model=PydanticMappedTrialBalanceResponse, all_fields=True)
class MappedTrialBalance:
  """Trial balance rolled up to reporting concepts via mapping associations."""


# ── Chart templates ───────────────────────────────────────────────────────


@strawberry.type(
  description=(
    "A shipped chart-of-accounts template for `initialize-chart-of-accounts` "
    "— the fresh-company path to native books."
  )
)
class ChartTemplate:
  key: str
  display_name: str
  description: str
  account_count: int
