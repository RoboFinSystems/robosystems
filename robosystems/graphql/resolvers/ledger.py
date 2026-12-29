"""Ledger (roboledger) GraphQL resolvers.

Auth and graph access are checked in `get_context`; each field opens an
extensions session and delegates to `operations/roboledger/reads/`.
"""

from __future__ import annotations

from datetime import date
from typing import NoReturn

import strawberry
import strawberry.exceptions
from sqlalchemy.exc import ProgrammingError
from strawberry.types import Info

from robosystems.graphql.context import (
  GraphQLContext,
  require_graph_id,
  require_user,
)
from robosystems.graphql.execution import log_masked_fault
from robosystems.graphql.resolvers._common import (
  open_extensions_session as _open_session,
)
from robosystems.graphql.resolvers._common import (
  open_extensions_session_for_any as _open_session_for_any,
)
from robosystems.graphql.resolvers._common import (
  resolve_pagination as _resolve_pagination,
)
from robosystems.graphql.resolvers._common import selects
from robosystems.graphql.types.ledger import (
  AccountList,
  AccountRegister,
  AccountRollups,
  AccountTree,
  AccountTreeNode,
  AgedBalances,
  Agent,
  AllocationOverrideList,
  AllocationShare,
  BankAccountList,
  BlockedSourceGraphList,
  ChartTemplate,
  ClassificationStats,
  ClosingBookStructures,
  DimensionList,
  DischargeCandidates,
  Element,
  ElementList,
  EventBlock,
  EventHandler,
  EventHandlerList,
  FiscalCalendar,
  FlowCandidate,
  Industry,
  LedgerEntity,
  LedgerJournalEntryList,
  LedgerSummary,
  LedgerTransactionDetail,
  LedgerTransactionList,
  MappedTrialBalance,
  MappingCoverage,
  MappingDetail,
  OpenBalanceAggregate,
  OpenBalanceByAgent,
  OpenItem,
  PeriodCloseStatus,
  PeriodDrafts,
  PublishListDetail,
  PublishListList,
  ReconciliationList,
  Report,
  ReportBundleDownload,
  ReportDownloadFormat,
  ReportLifecycle,
  ReportList,
  ReportShareList,
  Statement,
  StructureList,
  Taxonomy,
  TaxonomyList,
  TrialBalance,
  UnmappedElement,
)
from robosystems.graphql.types.report_package import ReportPackage
from robosystems.models.api.extensions.dimensions import UNALLOCATED
from robosystems.models.api.extensions.reports import (
  ReportLifecycle as PydanticReportLifecycle,
)
from robosystems.operations.roboledger.entity_scope import (
  EntityNotInGraphError,
  NoEntityError,
  resolve_entity_id,
)
from robosystems.operations.roboledger.fiscal_calendar import (
  FiscalCalendarService,
  parse_period,
)
from robosystems.operations.roboledger.line_dimensions import LineSlice
from robosystems.operations.roboledger.reads import (
  account_register as reads_account_register,
)
from robosystems.operations.roboledger.reads import (
  account_rollups as reads_account_rollups,
)
from robosystems.operations.roboledger.reads import (
  accounts as reads_accounts,
)
from robosystems.operations.roboledger.reads import (
  agent as reads_agent,
)
from robosystems.operations.roboledger.reads import (
  ar_ap as reads_ar_ap,
)
from robosystems.operations.roboledger.reads import (
  bank_accounts as reads_bank_accounts,
)
from robosystems.operations.roboledger.reads import (
  blocked_source_graphs as reads_blocked_source_graphs,
)
from robosystems.operations.roboledger.reads import (
  classification as reads_classification,
)
from robosystems.operations.roboledger.reads import (
  closing_book as reads_closing_book,
)
from robosystems.operations.roboledger.reads import (
  consolidation as reads_consolidation,
)
from robosystems.operations.roboledger.reads import (
  dimensions as reads_dimensions,
)
from robosystems.operations.roboledger.reads import (
  entity as reads_entity,
)
from robosystems.operations.roboledger.reads import (
  event_block as reads_event_block,
)
from robosystems.operations.roboledger.reads import (
  event_handler as reads_event_handler,
)
from robosystems.operations.roboledger.reads import (
  fiscal_calendar as reads_fiscal_calendar,
)
from robosystems.operations.roboledger.reads import (
  industries as reads_industries,
)
from robosystems.operations.roboledger.reads import (
  journal_entries as reads_journal_entries,
)
from robosystems.operations.roboledger.reads import (
  period_drafts as reads_period_drafts,
)
from robosystems.operations.roboledger.reads import (
  publish_lists as reads_publish_lists,
)
from robosystems.operations.roboledger.reads import (
  reconciliations as reads_reconciliations,
)
from robosystems.operations.roboledger.reads import (
  report_shares as reads_report_shares,
)
from robosystems.operations.roboledger.reads import (
  reports as reads_reports,
)
from robosystems.operations.roboledger.reads import (
  schedules as reads_schedules,
)
from robosystems.operations.roboledger.reads import (
  summary as reads_summary,
)
from robosystems.operations.roboledger.reads import (
  taxonomies as reads_taxonomies,
)
from robosystems.operations.roboledger.reads import (
  transactions as reads_transactions,
)
from robosystems.operations.roboledger.reads import (
  trial_balance as reads_trial_balance,
)
from robosystems.operations.roboledger.reports.network_picker import (
  load_entity_reporting_style,
)
from robosystems.operations.roboledger.schedules import ScheduleService
from robosystems.operations.taxonomy_block.chart_templates import (
  list_templates as list_chart_templates,
)

_fiscal_svc = FiscalCalendarService()
_schedule_svc = ScheduleService()

# A cross-graph share writes reports (and the sender's entity) into a graph
# that may never have provisioned `roboledger`, and an investor-only graph has
# its own entity row, so report and entity reads accept either extension.
# Everything else here stays `roboledger`-only.
_REPORT_EXTENSIONS = ("roboledger", "roboinvestor")
_ENTITY_EXTENSIONS = _REPORT_EXTENSIONS


def _raise_ledger_not_initialized() -> NoReturn:
  """Raise `LEDGER_NOT_INITIALIZED`.

  `from None` drops the chained driver exception, which Strawberry would
  otherwise surface in the client-facing `extensions`.
  """
  log_masked_fault("LEDGER_NOT_INITIALIZED")
  raise strawberry.exceptions.StrawberryGraphQLError(
    message="Ledger not initialized. Connect a data source first.",
    extensions={"code": "LEDGER_NOT_INITIALIZED"},
  ) from None


def _aged(
  info: Info[GraphQLContext, None],
  kind: reads_ar_ap.OpenItemKind,
  as_of: date | None,
  entity_id: str | None,
  scope: str,
) -> AgedBalances:
  if scope not in ("entity", "group"):
    raise strawberry.exceptions.StrawberryGraphQLError(
      "scope must be 'entity' or 'group'."
    )
  try:
    with _open_session(info, "roboledger") as session:
      response = reads_ar_ap.get_aged_balances(
        session,
        kind,
        as_of=as_of or date.today(),
        entity_id=entity_id,
        scope="group" if scope == "group" else "entity",
      )
  except EntityNotInGraphError as exc:
    raise strawberry.exceptions.StrawberryGraphQLError(str(exc)) from exc
  except ValueError, ProgrammingError:
    _raise_ledger_not_initialized()
  return AgedBalances.from_pydantic(response)


def _line_slice(
  dimension_type: str | None, dimension_member_id: str | None
) -> LineSlice | None:
  """The management slice a read takes from its dimension pair."""
  if (dimension_type is None) != (dimension_member_id is None):
    raise strawberry.exceptions.StrawberryGraphQLError(
      "dimensionType and dimensionMemberId go together: the axis, and the "
      "member (or `unallocated`) whose lines to read.",
      extensions={"code": "BAD_USER_INPUT"},
    )
  if dimension_type is None:
    return None
  return LineSlice(
    dimension_type,
    None if dimension_member_id == UNALLOCATED else dimension_member_id,
  )


@strawberry.type
class LedgerQuery:
  """Read-only fields for the roboledger domain.

  Composed into the top-level `Query` root via multiple inheritance in
  `graphql/schema.py`. Every field calls into `operations/roboledger/reads/*`.
  """

  # ── Entity ──────────────────────────────────────────────────────────────

  @strawberry.field
  def entity(
    self,
    info: Info[GraphQLContext, None],
    entity_id: str | None = None,
  ) -> LedgerEntity | None:
    """One entity of the graph: the named one, any row `entities` lists (a
    company received with a shared report included), else the group parent.
    Null on a graph with no entity yet.

    Args:
      entity_id: The entity's id. Omit for the group parent.
    """
    try:
      with _open_session_for_any(info, _ENTITY_EXTENSIONS) as session:
        response = reads_entity.get_entity(session, entity_id)
    except EntityNotInGraphError as exc:
      raise strawberry.exceptions.StrawberryGraphQLError(str(exc)) from exc
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    if response is None:
      return None
    return LedgerEntity.from_pydantic(response)

  @strawberry.field
  def industries(self, info: Info[GraphQLContext, None]) -> list[Industry]:
    """The industry classification: every node an entity's `industry` can name,
    parents before children. One list for every graph."""
    try:
      with _open_session_for_any(info, _ENTITY_EXTENSIONS) as session:
        rows = reads_industries.list_industries(session)
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return [Industry.from_pydantic(row) for row in rows]

  @strawberry.field
  def entities(
    self,
    info: Info[GraphQLContext, None],
    source: str | None = None,
  ) -> list[LedgerEntity]:
    """List entities for a graph, optionally filtered by source.

    Args:
      source: Filter by the system an entity came from, e.g. `quickbooks`.
    """
    try:
      with _open_session_for_any(info, _ENTITY_EXTENSIONS) as session:
        responses = reads_entity.list_entities(session, source=source)
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return [LedgerEntity.from_pydantic(r) for r in responses]

  # ── Agents ───────────────────────────────────────────────────────────────

  @strawberry.field
  def agent(
    self,
    info: Info[GraphQLContext, None],
    id: str,
  ) -> Agent | None:
    """Fetch a single counterparty agent by id.

    Args:
      id: The agent's id (`agt_`-prefixed).
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_agent.get_agent(session, id)
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    if response is None:
      return None
    return Agent.from_pydantic(response)

  @strawberry.field
  def agents(
    self,
    info: Info[GraphQLContext, None],
    agent_type: str | None = None,
    source: str | None = None,
    is_active: bool | None = True,
    limit: int | None = None,
    offset: int | None = None,
  ) -> list[Agent]:
    """List counterparty agents with optional filters.

    Args:
      agent_type: Filter by counterparty role, e.g. `customer` or `vendor`.
      source: Filter by originating system, e.g. `quickbooks`.
      is_active: Filter on active status. Defaults to active only; pass null for both.
    """
    limit, offset = _resolve_pagination(limit, offset, default_limit=50)
    try:
      with _open_session(info, "roboledger") as session:
        responses = reads_agent.list_agents(
          session,
          agent_type=agent_type,
          source=source,
          is_active=is_active,
          limit=limit,
          offset=offset,
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return [Agent.from_pydantic(r) for r in responses]

  # ── AR / AP open balances ───────────────────────────────────────────────

  @strawberry.field
  def open_receivables(
    self, info: Info[GraphQLContext, None], entity_id: str | None = None
  ) -> OpenBalanceAggregate:
    """One entity's open AR — total + counterparty count + open invoice count.

    Derived from the event duality chain: unsettled `invoice_issued`
    amounts less the discharges pointed at them.

    Args:
      entity_id: The entity whose books to read. Omit for the group parent.
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_ar_ap.compute_open_receivables(session, entity_id)
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return OpenBalanceAggregate.from_pydantic(response)

  @strawberry.field
  def open_payables(
    self, info: Info[GraphQLContext, None], entity_id: str | None = None
  ) -> OpenBalanceAggregate:
    """One entity's open AP — symmetric to `open_receivables`.

    Args:
      entity_id: The entity whose books to read. Omit for the group parent.
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_ar_ap.compute_open_payables(session, entity_id)
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return OpenBalanceAggregate.from_pydantic(response)

  @strawberry.field
  def open_receivables_by_agent(
    self, info: Info[GraphQLContext, None], entity_id: str | None = None
  ) -> list[OpenBalanceByAgent]:
    """Per-counterparty open AR rows, ordered by absolute balance descending.

    Args:
      entity_id: The entity whose books to read. Omit for the group parent.
    """
    try:
      with _open_session(info, "roboledger") as session:
        responses = reads_ar_ap.list_open_receivables_by_agent(session, entity_id)
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return [OpenBalanceByAgent.from_pydantic(r) for r in responses]

  @strawberry.field
  def open_payables_by_agent(
    self, info: Info[GraphQLContext, None], entity_id: str | None = None
  ) -> list[OpenBalanceByAgent]:
    """Per-counterparty open AP rows, ordered by absolute balance descending.

    Args:
      entity_id: The entity whose books to read. Omit for the group parent.
    """
    try:
      with _open_session(info, "roboledger") as session:
        responses = reads_ar_ap.list_open_payables_by_agent(session, entity_id)
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return [OpenBalanceByAgent.from_pydantic(r) for r in responses]

  @strawberry.field
  def aged_receivables(
    self,
    info: Info[GraphQLContext, None],
    as_of: date | None = None,
    entity_id: str | None = None,
    scope: str = "entity",
  ) -> AgedBalances:
    """Receivables aged at a date: bucket totals, a row per customer, and each
    entity's tie-out to its receivables accounts.

    Args:
      as_of: The date to age at. Omit for today.
      entity_id: The entity whose books to read, or the group parent for a
        group. Omit for the group parent.
      scope: `entity` for one entity's books, `group` for the parent and the
        members consolidated in full, intercompany items set apart.
    """
    return _aged(info, "receivables", as_of, entity_id, scope)

  @strawberry.field
  def aged_payables(
    self,
    info: Info[GraphQLContext, None],
    as_of: date | None = None,
    entity_id: str | None = None,
    scope: str = "entity",
  ) -> AgedBalances:
    """Payables aged at a date — symmetric to `aged_receivables`.

    Args:
      as_of: The date to age at. Omit for today.
      entity_id: The entity whose books to read, or the group parent for a
        group. Omit for the group parent.
      scope: `entity` or `group`.
    """
    return _aged(info, "payables", as_of, entity_id, scope)

  @strawberry.field
  def open_items_for_agent(
    self,
    info: Info[GraphQLContext, None],
    agent_id: str,
    kind: str,
    as_of: date | None = None,
    entity_id: str | None = None,
  ) -> list[OpenItem]:
    """One counterparty's open invoices or bills at a date, oldest first,
    each with its due date, age and bucket.

    Args:
      agent_id: The counterparty.
      kind: `receivables` or `payables`.
      as_of: The date the items are open at. Omit for today.
      entity_id: The entity whose books to read. Omit for the group parent.
    """
    if kind not in ("receivables", "payables"):
      raise strawberry.exceptions.StrawberryGraphQLError(
        "kind must be 'receivables' or 'payables'."
      )
    try:
      with _open_session(info, "roboledger") as session:
        items = reads_ar_ap.list_open_items(
          session,
          kind,
          as_of=as_of or date.today(),
          entity_id=entity_id,
          agent_id=agent_id,
        )
    except EntityNotInGraphError as exc:
      raise strawberry.exceptions.StrawberryGraphQLError(str(exc)) from exc
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return [OpenItem.from_pydantic(item) for item in items]

  @strawberry.field
  def discharge_candidates(
    self, info: Info[GraphQLContext, None], event_id: str
  ) -> DischargeCandidates | None:
    """The open invoices or bills a payment or bank line may settle.

    Its own entity's and counterparty's, open at its date: an exact amount
    match first, then the oldest due date. A person picks; the commit records
    the choice with `discharge_allocations`. Null when there is no such event.

    Args:
      event_id: The payment or bank line.
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_ar_ap.list_discharge_candidates(session, event_id)
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return None if response is None else DischargeCandidates.from_pydantic(response)

  # ── Event blocks (inbox) ────────────────────────────────────────────────

  @strawberry.field
  def event_block(
    self,
    info: Info[GraphQLContext, None],
    id: str,
  ) -> EventBlock | None:
    """Fetch a single event block by id.

    Args:
      id: The event block's id.
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_event_block.get_event_block(session, id)
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    if response is None:
      return None
    return EventBlock.from_pydantic(response)

  @strawberry.field
  def event_blocks(
    self,
    info: Info[GraphQLContext, None],
    event_type: str | None = None,
    event_category: str | None = None,
    event_class: str | None = None,
    status: str | None = None,
    agent_id: str | None = None,
    source: str | None = None,
    external_id: str | None = None,
    is_reconciling_item: bool | None = None,
    limit: int | None = None,
    offset: int | None = None,
    entity_id: str | None = None,
  ) -> list[EventBlock]:
    """List one entity's event blocks with optional filters.

    Recent events first (`occurred_at` descending). Filter by `status`
    (`captured` is the unposted queue, `committed` the audit trail),
    `source` (`quickbooks` / `schedule` / `manual`), `eventType`,
    and `isReconcilingItem` — `true` returns the post-sync
    reconciliation worklist, committed events whose upstream payload
    changed after they were posted.

    Args:
      event_type: Filter to one event type, e.g. `invoice_issued`.
      event_category: Filter on the event's category label.
      event_class: `economic` for business activity, `support` for evidence about
        it (balance readings, reconciliation sign-offs), `operational` for schedule
        obligations. A balance reading's amount is a balance, not a flow.
      status: Filter by lifecycle state: `captured` is the unposted queue, `committed`
        the audit trail.
      agent_id: Filter to events involving one counterparty.
      source: Filter by originating system: `quickbooks`, `schedule`, `manual`, or
        a source name registered by an external connection.
      external_id: Filter to the event a source sent under this id of its own.
        With `source` it names at most one event, which is how an integration
        finds the event for a record it sent earlier.
      is_reconciling_item: True returns the post-sync reconciliation worklist -
        committed events whose upstream payload changed after posting.
      entity_id: The entity whose books to read. Omit for the group parent.
    """
    limit, offset = _resolve_pagination(limit, offset, default_limit=50)
    try:
      with _open_session(info, "roboledger") as session:
        responses = reads_event_block.list_event_blocks(
          session,
          event_type=event_type,
          event_category=event_category,
          event_class=event_class,
          status=status,
          agent_id=agent_id,
          source=source,
          external_id=external_id,
          is_reconciling_item=is_reconciling_item,
          limit=limit,
          offset=offset,
          entity_id=entity_id,
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return [EventBlock.from_pydantic(r) for r in responses]

  # ── Summary ─────────────────────────────────────────────────────────────

  @strawberry.field
  def summary(
    self, info: Info[GraphQLContext, None], entity_id: str | None = None
  ) -> LedgerSummary | None:
    """One entity's ledger counts + date range, with the graph's connection
    metadata.

    Counts and dates come from the ledger itself; the connection fields
    describe the source system feeding it. If connection metadata cannot be
    read the field still resolves, reporting a zero count and a null
    timestamp rather than failing the whole query.

    Args:
      entity_id: The entity whose books to count. Omit for the group parent.
    """
    # Merges extensions counts with platform-DB connection metadata.
    import logging

    from sqlalchemy import func, select

    from robosystems.db.platform import platform_session
    from robosystems.models.api.extensions.summary import LedgerSummaryResponse
    from robosystems.models.core.connection.connection import Connection

    graph_id = require_graph_id(info)

    try:
      with _open_session(info, "roboledger") as session:
        counts = reads_summary.get_ledger_counts(session, entity_id)
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()

    connection_count = 0
    last_sync_at = None
    try:
      with platform_session() as platform_db:
        conn_result = platform_db.execute(
          select(func.count(), func.max(Connection.last_sync)).where(
            Connection.graph_id == graph_id
          )
        ).one()
        connection_count = conn_result[0] or 0
        last_sync_at = conn_result[1]
    except Exception:
      logging.getLogger(__name__).warning(
        "Failed to fetch connection metadata for %s",
        graph_id,
        exc_info=True,
      )

    response = LedgerSummaryResponse(
      graph_id=graph_id,
      entity_id=counts.entity_id,
      account_count=counts.account_count,
      transaction_count=counts.transaction_count,
      entry_count=counts.entry_count,
      line_item_count=counts.line_item_count,
      earliest_transaction_date=counts.earliest_transaction_date,
      latest_transaction_date=counts.latest_transaction_date,
      connection_count=connection_count,
      last_sync_at=last_sync_at,
    )
    return LedgerSummary.from_pydantic(response)

  # ── Accounts ────────────────────────────────────────────────────────────

  @strawberry.field
  def accounts(
    self,
    info: Info[GraphQLContext, None],
    classification: str | None = None,
    is_active: bool | None = None,
    limit: int | None = None,
    offset: int | None = None,
    entity_id: str | None = None,
  ) -> AccountList | None:
    """Paginated Chart of Accounts listing, one entity's chart.

    Args:
      classification: Filter on the account's statement classification, e.g. `asset` or
        `revenue`.
      is_active: Filter on active status. Omit for both.
      entity_id: The entity whose chart to read. Omit for the group parent.
    """
    limit, offset = _resolve_pagination(limit, offset, default_limit=100)
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_accounts.list_accounts(
          session,
          trait=classification,
          is_active=is_active,
          limit=limit,
          offset=offset,
          entity_id=entity_id,
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return AccountList.from_pydantic(response)

  @strawberry.field
  def account_tree(
    self,
    info: Info[GraphQLContext, None],
    include_inactive: bool | None = None,
    entity_id: str | None = None,
  ) -> AccountTree | None:
    """One entity's Chart of Accounts as a recursive tree.

    `include_inactive` defaults to `False` so deleted source-system
    accounts (still kept in OLTP for historical journal-line FK integrity)
    don't clutter the standard CoA view. Set `True` for admin / cleanup
    contexts.

    Args:
      include_inactive: Include accounts deleted upstream but retained for journal-line
        integrity. Defaults to false.
      entity_id: The entity whose chart to read. Omit for the group parent.
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_accounts.get_account_tree(
          session, include_inactive=bool(include_inactive), entity_id=entity_id
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return AccountTree(
      roots=[AccountTreeNode.from_pydantic(n) for n in response.roots],
      total_accounts=response.total_accounts,
    )

  @strawberry.field
  def bank_accounts(
    self,
    info: Info[GraphQLContext, None],
    entity_id: str | None = None,
  ) -> BankAccountList | None:
    """The group's bank and card accounts, with what writes to each.

    Every chart account a feed books to, or that a source system types as a
    bank or card account, with the entity whose chart it is in and the
    health of the connection that writes to it.

    Args:
      entity_id: One entity's accounts. Omit for every entity in the group.
    """
    health = reads_bank_accounts.load_connection_health(require_graph_id(info))
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_bank_accounts.list_bank_accounts(
          session, entity_id=entity_id, connections=health
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return BankAccountList.from_pydantic(response)

  @strawberry.field
  def account_rollups(
    self,
    info: Info[GraphQLContext, None],
    mapping_id: str | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    entity_id: str | None = None,
  ) -> AccountRollups | None:
    """CoA accounts grouped by reporting element with balances.

    Args:
      mapping_id: The mapping whose associations group the accounts. Omit for the
        entity's active mapping.
      start_date: Start of the balance window (inclusive).
      end_date: End of the balance window (inclusive).
      entity_id: The entity whose books to read. Omit for the group parent.
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_account_rollups.get_account_rollups(
          session,
          mapping_id=mapping_id,
          start_date=start_date,
          end_date=end_date,
          entity_id=entity_id,
        )
    except reads_account_rollups.MappingNotFoundError:
      return None
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return AccountRollups.from_pydantic(response)

  # ── Reconciliations ─────────────────────────────────────────────────────

  @strawberry.field
  def reconciliations(
    self,
    info: Info[GraphQLContext, None],
    period: str,
    entity_id: str | None = None,
  ) -> ReconciliationList | None:
    """Every reconciliation's standing at a period end, for one entity.

    A reconciliation not yet compared for the period is `not_started`.
    Comparisons are recorded by the `refresh-reconciliations` operation.

    Args:
      period: The period, as YYYY-MM.
      entity_id: The entity whose books to read. Omit for the group parent.
    """
    try:
      parse_period(period)
    except ValueError as exc:
      raise strawberry.exceptions.StrawberryGraphQLError(
        message=str(exc), extensions={"code": "INVALID_PERIOD"}
      ) from exc
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_reconciliations.list_reconciliations(
          session, period, entity_id=entity_id
        )
    except ProgrammingError:
      # Only a missing schema means the ledger is not there. A ValueError
      # here is a fault in saved data and must not be reported as that.
      _raise_ledger_not_initialized()
    return ReconciliationList.from_pydantic(response)

  # ── Trial balance ───────────────────────────────────────────────────────

  @strawberry.field
  def trial_balance(
    self,
    info: Info[GraphQLContext, None],
    start_date: date | None = None,
    end_date: date | None = None,
    entity_id: str | None = None,
    dimension_type: str | None = None,
    dimension_member_id: str | None = None,
  ) -> TrialBalance | None:
    """One entity's trial balance for posted entries in a date range.

    Args:
      start_date: Start of the posting window (inclusive).
      end_date: End of the posting window (inclusive).
      entity_id: The entity whose books to read. Omit for the group parent.
      dimension_type: A management dimension axis (department, class,
        location, project) to slice by, with dimension_member_id.
      dimension_member_id: The one member whose lines to sum, or
        `unallocated` for the lines no member of the axis tags.
    """
    line_slice = _line_slice(dimension_type, dimension_member_id)
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_trial_balance.get_trial_balance(
          session,
          start_date=start_date,
          end_date=end_date,
          entity_id=entity_id,
          line_slice=line_slice,
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return TrialBalance.from_pydantic(response)

  # ── Account register ────────────────────────────────────────────────────

  @strawberry.field
  def account_register(
    self,
    info: Info[GraphQLContext, None],
    account_id: str,
    start_date: date | None = None,
    end_date: date | None = None,
    entity_id: str | None = None,
    dimension_type: str | None = None,
    dimension_member_id: str | None = None,
    flow_element_id: str | None = None,
    include_drafts: bool = False,
    after: str | None = None,
    limit: int | None = None,
  ) -> AccountRegister | None:
    """One entity's posted lines on one account, oldest first, each with the
    balance it leaves.

    The lines run from an opening balance to a closing one, which is the
    trial balance's for the same window added to the opening. An income or
    expense account's opening counts from the fiscal year's start.

    Args:
      account_id: The account.
      start_date: Start of the window (inclusive). Omit from the first line.
      end_date: End of the window (inclusive). Omit through the last line.
      entity_id: The entity whose books to read. Omit for the group parent.
      dimension_type: A management dimension axis to slice by, with
        dimension_member_id.
      dimension_member_id: The one member whose lines to read, or
        `unallocated` for the lines no member of the axis tags.
      flow_element_id: Only the lines tagged to this cash flow or equity
        movement row.
      include_drafts: Also return the window's draft lines, outside every
        balance.
      after: The `nextCursor` of the page before.
    """
    page_size, _ = _resolve_pagination(
      limit, 0, default_limit=reads_account_register.DEFAULT_PAGE_SIZE
    )
    line_slice = _line_slice(dimension_type, dimension_member_id)
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_account_register.get_account_register(
          session,
          account_id,
          start_date=start_date,
          end_date=end_date,
          entity_id=entity_id,
          line_slice=line_slice,
          flow_element_id=flow_element_id,
          include_drafts=include_drafts,
          after=after,
          limit=page_size,
        )
    except (
      EntityNotInGraphError,
      reads_account_register.AccountNotFoundError,
      reads_account_register.InvalidCursorError,
    ) as exc:
      raise strawberry.exceptions.StrawberryGraphQLError(
        str(exc), extensions={"code": "BAD_USER_INPUT"}
      ) from exc
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return AccountRegister.from_pydantic(response)

  # ── Management dimensions ───────────────────────────────────────────────

  @strawberry.field
  def dimensions(
    self,
    info: Info[GraphQLContext, None],
    dimension_type: str | None = None,
    include_inactive: bool = False,
  ) -> DimensionList | None:
    """The graph's management dimension members (departments, classes,
    locations, projects), by axis then name, each with how many lines carry
    it.

    Args:
      dimension_type: One axis; omit for all.
      include_inactive: Also list retired members.
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_dimensions.list_dimensions(
          session,
          dimension_type=dimension_type,
          include_inactive=include_inactive,
        )
    except ProgrammingError:
      _raise_ledger_not_initialized()
    return DimensionList.from_pydantic(response)

  # ── Transactions ────────────────────────────────────────────────────────

  @strawberry.field
  def transactions(
    self,
    info: Info[GraphQLContext, None],
    type: str | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    limit: int | None = None,
    offset: int | None = None,
    entity_id: str | None = None,
  ) -> LedgerTransactionList | None:
    """Paginated list of one entity's transactions.

    Args:
      type: Filter by transaction type.
      start_date: Start of the transaction-date window (inclusive).
      end_date: End of the transaction-date window (inclusive).
      entity_id: The entity whose books to read. Omit for the group parent.
    """
    limit, offset = _resolve_pagination(limit, offset, default_limit=100)
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_transactions.list_transactions(
          session,
          type=type,
          start_date=start_date,
          end_date=end_date,
          limit=limit,
          offset=offset,
          entity_id=entity_id,
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return LedgerTransactionList.from_pydantic(response)

  @strawberry.field
  def transaction(
    self,
    info: Info[GraphQLContext, None],
    transaction_id: str,
  ) -> LedgerTransactionDetail | None:
    """Single transaction with all entries and line items.

    Args:
      transaction_id: The transaction's id.
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_transactions.get_transaction(session, transaction_id)
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    if response is None:
      return None
    return LedgerTransactionDetail.from_pydantic(response)

  # ── Journal entries ─────────────────────────────────────────────────────

  @strawberry.field
  def journal_entries(
    self,
    info: Info[GraphQLContext, None],
    start_date: date | None = None,
    end_date: date | None = None,
    status: str | None = None,
    type: str | None = None,
    provenance: str | None = None,
    transaction_id: str | None = None,
    limit: int | None = None,
    offset: int | None = None,
    entity_id: str | None = None,
  ) -> LedgerJournalEntryList | None:
    """Paginated journal — one entity's entries with their line items,
    newest first.

    The entry-centric read. `transactions` lists transactions and hangs
    entries off them, so it cannot show an entry with no parent; the
    schedule engine and event handlers create exactly those, which is
    why everything the close posts is absent from that list. Here an
    entry stands on its own and `transactionId` is projected, null for a
    standalone one.

    Filter by `provenance` (`schedule_derived` for what the close
    posted), `type` (`adjusting` / `closing`), `status`, or a parent
    `transactionId`.

    Args:
      start_date: Start of the entry-date window (inclusive).
      end_date: End of the entry-date window (inclusive).
      status: Filter by entry status, e.g. `draft` or `posted`.
      type: Filter by entry type: `adjusting` or `closing`.
      provenance: Filter by what created the entry; `schedule_derived` is what the close
        posted.
      transaction_id: Filter to entries under one parent transaction.
      entity_id: The entity whose books to read. Omit for the group parent.
    """
    limit, offset = _resolve_pagination(limit, offset, default_limit=100)
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_journal_entries.list_journal_entries(
          session,
          start_date=start_date,
          end_date=end_date,
          status=status,
          type=type,
          provenance=provenance,
          transaction_id=transaction_id,
          limit=limit,
          offset=offset,
          entity_id=entity_id,
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return LedgerJournalEntryList.from_pydantic(response)

  # ── Taxonomies ──────────────────────────────────────────────────────────

  @strawberry.field
  def taxonomies(
    self,
    info: Info[GraphQLContext, None],
    taxonomy_type: str | None = None,
  ) -> TaxonomyList | None:
    """List all active taxonomies, optionally filtered by type.

    Args:
      taxonomy_type: Filter by taxonomy type.
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_taxonomies.list_taxonomies(
          session, taxonomy_type=taxonomy_type
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return TaxonomyList.from_pydantic(response)

  @strawberry.field
  def reporting_taxonomy(self, info: Info[GraphQLContext, None]) -> Taxonomy | None:
    """The locked US GAAP reporting taxonomy, or null."""
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_taxonomies.get_reporting_taxonomy(session)
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    if response is None:
      return None
    return Taxonomy.from_pydantic(response)

  # ── Elements ────────────────────────────────────────────────────────────

  @strawberry.field
  def elements(
    self,
    info: Info[GraphQLContext, None],
    taxonomy_id: str | None = None,
    source: str | None = None,
    classification: str | None = None,
    is_abstract: bool | None = None,
    include_inactive: bool = False,
    limit: int | None = None,
    offset: int | None = None,
  ) -> ElementList | None:
    """Paginated list of taxonomy elements.

    Args:
      taxonomy_id: Filter to elements of one taxonomy.
      source: Filter by the element's originating system.
      classification: Filter on the element's statement classification.
      is_abstract: True for abstract presentation nodes only, false for concrete
        elements, omit for both.
      include_inactive: Include retired accounts (`isActive: false`), so one
        can be found and reactivated. Omit for active elements only.
    """
    limit, offset = _resolve_pagination(limit, offset, default_limit=100)
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_taxonomies.list_elements(
          session,
          taxonomy_id=taxonomy_id,
          source=source,
          trait=classification,
          is_abstract=is_abstract,
          include_inactive=include_inactive,
          limit=limit,
          offset=offset,
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return ElementList.from_pydantic(response)

  @strawberry.field
  def mapping_candidates(
    self,
    info: Info[GraphQLContext, None],
    classification: str,
    entity_id: str | None = None,
  ) -> list[Element]:
    """The rs-gaap concepts a chart-of-accounts element may map to.

    Limited to concepts that actually render under the entity's Reporting
    Style — falling back to the rs-gaap-presentation set when no Style is
    seeded — with statement-level subtotals excluded. It is the same candidate
    set the mapping operator picks from, so a target that would land a fact on
    an unreachable branch is never offered.

    Args:
      classification: The CoA element's EFS classification - asset, liability, equity,
        revenue, expense, gain or loss - whose eligible rs-gaap targets to return.
      entity_id: The entity whose chart is being mapped. Omit for the group parent.
    """
    # Narrow to what the entity's Reporting Style renders, so the picker matches
    # the renderer; with no entity, the rs-gaap-presentation set is used.
    try:
      with _open_session(info, "roboledger") as session:
        try:
          reporting_style_id = load_entity_reporting_style(
            session, resolve_entity_id(session, entity_id)
          )
        except NoEntityError:
          reporting_style_id = None
        rows = reads_taxonomies.suggest_mapping_candidates(
          session,
          trait=classification,
          reporting_style_id=reporting_style_id,
        )
    except EntityNotInGraphError as exc:
      raise strawberry.exceptions.StrawberryGraphQLError(str(exc)) from exc
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return [Element.from_pydantic(r) for r in rows]

  @strawberry.field
  def flow_candidates(
    self,
    info: Info[GraphQLContext, None],
    entity_id: str | None = None,
  ) -> list[FlowCandidate]:
    """The cash flow rows a line may be tagged with.

    A flow is a second classification beside the account: it overrides the
    account's default flow on the cash flow and equity statements (a bank
    line's `classified_flow_qname`, a journal-entry line's `flow_qname`).
    These are the leaf investing and financing rows of the entity's cash
    flow statement under its Reporting
    Style - the set the write path accepts - so a picker built from them
    never offers a row the statement cannot present. By section, investing
    then financing, and by name within each.

    Args:
      entity_id: The entity whose statement the rows come from. Omit for the group parent.
    """
    try:
      with _open_session(info, "roboledger") as session:
        rows = reads_taxonomies.list_entity_flow_candidates(session, entity_id)
    except EntityNotInGraphError as exc:
      raise strawberry.exceptions.StrawberryGraphQLError(str(exc)) from exc
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return [FlowCandidate.from_pydantic(r) for r in rows]

  @strawberry.field
  def unmapped_elements(
    self,
    info: Info[GraphQLContext, None],
    mapping_id: str | None = None,
  ) -> list[UnmappedElement]:
    """CoA elements not yet mapped to the reporting taxonomy.

    Args:
      mapping_id: The mapping to measure against. Omit for the active mapping.
    """
    try:
      with _open_session(info, "roboledger") as session:
        responses = reads_taxonomies.list_unmapped_elements(
          session, mapping_id=mapping_id
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return [UnmappedElement.from_pydantic(r) for r in responses]

  # ── Structures / mappings ──────────────────────────────────────────────

  @strawberry.field
  def structures(
    self,
    info: Info[GraphQLContext, None],
    taxonomy_id: str | None = None,
    block_type: str | None = None,
  ) -> StructureList | None:
    """List active structures.

    Args:
      taxonomy_id: Filter to structures of one taxonomy.
      block_type: Filter to one block type.
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_taxonomies.list_structures(
          session, taxonomy_id=taxonomy_id, block_type=block_type
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return StructureList.from_pydantic(response)

  @strawberry.field
  def mappings(
    self, info: Info[GraphQLContext, None], entity_id: str | None = None
  ) -> StructureList | None:
    """List the active mapping structures, each naming the entity whose chart
    it maps from.

    Args:
      entity_id: Keep only this entity's mappings. Omit for every entity's.
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_taxonomies.list_mappings(session, entity_id)
    except EntityNotInGraphError as exc:
      raise strawberry.exceptions.StrawberryGraphQLError(str(exc)) from exc
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return StructureList.from_pydantic(response)

  @strawberry.field
  def mapping(
    self,
    info: Info[GraphQLContext, None],
    mapping_id: str,
  ) -> MappingDetail | None:
    """Single mapping structure with all associations.

    Args:
      mapping_id: The mapping structure's id.
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_taxonomies.get_mapping_detail(session, mapping_id)
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    if response is None:
      return None
    return MappingDetail.from_pydantic(response)

  @strawberry.field
  def classification_stats(
    self,
    info: Info[GraphQLContext, None],
    period: str,
    entity_id: str | None = None,
  ) -> ClassificationStats | None:
    """How one month's bank lines were classified, per suggestion source.

    Taken as suggested, overridden, split, or chosen with no suggestion to
    take, and the share that needed a person's choice. Counted from the
    lines committed in the month; lines posted before outcomes were recorded
    are `unstamped` and outside the share.

    Args:
      period: The month, `YYYY-MM`, over the lines' own dates.
      entity_id: The entity whose lines to count. Omit for the group parent.
    """
    try:
      parse_period(period)
    except ValueError as exc:
      raise strawberry.exceptions.StrawberryGraphQLError(str(exc)) from exc
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_classification.classification_stats(session, period, entity_id)
    except EntityNotInGraphError as exc:
      raise strawberry.exceptions.StrawberryGraphQLError(str(exc)) from exc
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return ClassificationStats.from_pydantic(response)

  @strawberry.field
  def mapping_coverage(
    self,
    info: Info[GraphQLContext, None],
    mapping_id: str,
  ) -> MappingCoverage | None:
    """Coverage stats for a mapping.

    Args:
      mapping_id: The mapping structure to report coverage for.
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_taxonomies.get_mapping_coverage(session, mapping_id)
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return MappingCoverage.from_pydantic(response)

  @strawberry.field
  def mapped_trial_balance(
    self,
    info: Info[GraphQLContext, None],
    mapping_id: str,
    start_date: date | None = None,
    end_date: date | None = None,
  ) -> MappedTrialBalance | None:
    """Trial balance rolled up to reporting concepts via mapping associations.

    Args:
      mapping_id: The mapping whose associations roll accounts up to reporting concepts.
        Omit for the active mapping.
      start_date: Start of the posting window (inclusive).
      end_date: End of the posting window (inclusive).
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_taxonomies.get_mapped_trial_balance(
          session, mapping_id, start_date=start_date, end_date=end_date
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return MappedTrialBalance.from_pydantic(response)

  # ── Period close ────────────────────────────────────────────────────────

  @strawberry.field
  def period_close_status(
    self,
    info: Info[GraphQLContext, None],
    period_start: date,
    period_end: date,
    entity_id: str | None = None,
  ) -> PeriodCloseStatus | None:
    """Close status for an entity's schedules in a fiscal period.

    Args:
      period_start: First day of the fiscal period, as `YYYY-MM-DD`.
      period_end: Last day of the fiscal period, as `YYYY-MM-DD`.
      entity_id: The entity whose schedules to read. Omit for the group parent.
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_schedules.get_period_close_status(
          session, _schedule_svc, period_start, period_end, entity_id=entity_id
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return PeriodCloseStatus.from_pydantic(response)

  # ── Chart templates ─────────────────────────────────────────────────────

  @strawberry.field
  def chart_templates(self, info: Info[GraphQLContext, None]) -> list[ChartTemplate]:
    """Shipped chart-of-accounts templates for `initialize-chart-of-accounts`."""
    require_graph_id(info)
    return [
      ChartTemplate(
        key=template.key,
        display_name=template.display_name,
        description=template.description,
        account_count=template.account_count,
      )
      for template in list_chart_templates()
    ]

  # ── Fiscal calendar ─────────────────────────────────────────────────────

  @strawberry.field
  def fiscal_calendar(
    self,
    info: Info[GraphQLContext, None],
    entity_id: str | None = None,
  ) -> FiscalCalendar | None:
    """An entity's fiscal calendar — pointers, gap, closeable status.

    Args:
      entity_id: The entity whose calendar to read. Omit for the group parent.
    """
    from robosystems.db.platform import platform_session

    graph_id = require_graph_id(info)

    try:
      with _open_session(info, "roboledger") as session:
        calendar = _fiscal_svc.get(session, graph_id, entity_id=entity_id)
        if calendar is None:
          return None
        with platform_session() as platform_db:
          has_sync, last_sync_at = reads_fiscal_calendar.entity_sync_state(
            session, platform_db, graph_id, str(calendar.entity_id)
          )
        response = reads_fiscal_calendar.build_fiscal_calendar_response(
          session,
          graph_id,
          calendar,
          has_sync,
          last_sync_at,
          _fiscal_svc,
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return FiscalCalendar.from_pydantic(response)

  # ── Period drafts (close review) ────────────────────────────────────────

  @strawberry.field
  def period_drafts(
    self,
    info: Info[GraphQLContext, None],
    period: str,
    entity_id: str | None = None,
  ) -> PeriodDrafts | None:
    """An entity's draft entries for a fiscal period, ready for review
    before close.

    The close-review *outbox*: each draft is annotated with its QB
    write-back disposition (`willPublishToQb`) and the response carries
    a publish summary — which drafts `close-period` will push to
    QuickBooks vs. post locally only.

    Args:
      period: The fiscal period, as `YYYY-MM`.
      entity_id: The entity whose drafts to list. Omit for the group parent.
    """
    from robosystems.db.platform import platform_session
    from robosystems.operations.roboledger.entity_scope import find_entity_id
    from robosystems.operations.roboledger.fiscal_calendar.qb_writeback import (
      publish_posture,
    )

    graph_id = require_graph_id(info)
    try:
      with _open_session(info, "roboledger") as session:
        # The entity first: its keeper, not the graph's, decides the outbox.
        entity_id = find_entity_id(session, entity_id)
        with platform_session() as platform_db:
          writeback, shadow = publish_posture(platform_db, graph_id, entity_id)
        response = reads_period_drafts.list_period_drafts(
          session, period, writeback=writeback, entity_id=entity_id, shadow=shadow
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return PeriodDrafts.from_pydantic(response)

  # ── Closing book ────────────────────────────────────────────────────────

  @strawberry.field
  def closing_book_structures(
    self, info: Info[GraphQLContext, None], entity_id: str | None = None
  ) -> ClosingBookStructures | None:
    """One entity's closing book sidebar navigation (statements, schedules,
    rollups, etc.).

    Args:
      entity_id: The entity whose books to read. Omit for the group parent.
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_closing_book.get_closing_book_structures(
          session, entity_id=entity_id
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return ClosingBookStructures.from_pydantic(response)

  # ── Reports ─────────────────────────────────────────────────────────────
  # Reads gate on `_REPORT_EXTENSIONS` (see its definition).

  @strawberry.field
  def reports(
    self,
    info: Info[GraphQLContext, None],
    lifecycle: ReportLifecycle = ReportLifecycle.CURRENT,
    entity_id: str | None = None,
  ) -> ReportList | None:
    """List one entity's report definitions, newest first.

    Each report's `structures` (its sections) are read only when the query
    selects them. A received report brings about a hundred, so a list that
    does not show them is much lighter without the field; one report's
    sections come from `report`.

    Args:
      lifecycle: `CURRENT` (the default) leaves out archived reports,
        `ARCHIVED` returns only those, `ALL` returns every report.
      entity_id: The entity whose reports to list. Omit for the group parent,
        whose list also carries reports shared in from other graphs.
    """
    try:
      with _open_session_for_any(info, _REPORT_EXTENSIONS) as session:
        response = reads_reports.list_reports(
          session,
          lifecycle=PydanticReportLifecycle(lifecycle.value),
          entity_id=entity_id,
          sections=selects(info, "reports", "structures"),
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return ReportList.from_pydantic(response)

  @strawberry.field
  def report(
    self,
    info: Info[GraphQLContext, None],
    report_id: str,
  ) -> Report | None:
    """Single report definition with structures + entity name.

    Args:
      report_id: The report's id.
    """
    try:
      with _open_session_for_any(info, _REPORT_EXTENSIONS) as session:
        response = reads_reports.get_report(session, report_id)
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    if response is None:
      return None
    return Report.from_pydantic(response)

  @strawberry.field
  def report_package(
    self,
    info: Info[GraphQLContext, None],
    report_id: str,
  ) -> ReportPackage | None:
    """Rehydrate a Report as a package.

    Report metadata plus one rendered Information Block envelope per
    attached FactSet, so a whole published report is read in a single
    round trip rather than one `statement` call per block.

    Args:
      report_id: The report to rehydrate.
    """
    try:
      with _open_session_for_any(info, _REPORT_EXTENSIONS) as session:
        response = reads_reports.get_report_package(session, report_id)
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    if response is None:
      return None
    return ReportPackage.from_pydantic(response)

  @strawberry.field
  def report_download_url(
    self,
    info: Info[GraphQLContext, None],
    report_id: str,
    format: ReportDownloadFormat | None = None,
    expires_in: int | None = None,
  ) -> ReportBundleDownload | None:
    """Presigned download URL for a published Report's serialization bundle.

    The only way to download a report's bundle. Every format resolves to a
    short-lived presigned S3 URL which the client follows directly — the
    field returns the URL, never the bytes. The holon is stamped at
    publish time; the Tavi, the XBRL, the DataBook, the workbook and the holon
    with lineage are materialized and cached on first request. `DATABOOK` is
    the report as Markdown a person reads, written from the holon and pointing
    back at it. `WORKBOOK` is the report as an Excel file, a sheet per section.
    `HOLON_JSONLD_LINEAGE` carries the books behind the report's frozen
    figures, so it is for this graph's members only: a report shared in from
    another graph raises `REPORT_BUNDLE_NOT_AVAILABLE` for it. `expiresIn` is
    the URL's lifetime in seconds, bounded 60-3600.

    Returns null when the report doesn't exist; raises
    `REPORT_BUNDLE_NOT_AVAILABLE` when it exists but has no published
    bundle yet.

    Args:
      report_id: The published report whose bundle to link.
      format: Serialization flavor. Defaults to the holon.
      expires_in: URL lifetime in seconds, 60-3600. Out of range raises
        `INVALID_EXPIRES_IN`.
    """
    if format is None:
      format = ReportDownloadFormat.HOLON_JSONLD
    if expires_in is None:
      expires_in = reads_reports.PRESIGN_DEFAULT_SECONDS
    if not (60 <= expires_in <= reads_reports.PRESIGN_MAX_SECONDS):
      raise strawberry.exceptions.StrawberryGraphQLError(
        message=(
          f"expiresIn must be between 60 and "
          f"{reads_reports.PRESIGN_MAX_SECONDS} seconds"
        ),
        extensions={"code": "INVALID_EXPIRES_IN"},
      )
    graph_id = require_graph_id(info)
    actor_id = str(require_user(info).id)
    try:
      with _open_session_for_any(info, _REPORT_EXTENSIONS) as session:
        response = reads_reports.get_report_download_url(
          session,
          graph_id,
          report_id,
          flavor=format.value,
          expires_in=expires_in,
          actor_id=actor_id,
        )
    except reads_reports.ReportBundleNotAvailableError as exc:
      raise strawberry.exceptions.StrawberryGraphQLError(
        message=str(exc),
        extensions={"code": "REPORT_BUNDLE_NOT_AVAILABLE"},
      )
    except reads_reports.BundleSigningError as exc:
      raise strawberry.exceptions.StrawberryGraphQLError(
        message=str(exc),
        extensions={"code": "REPORT_BUNDLE_SIGNING_FAILED"},
      )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    if response is None:
      return None
    return ReportBundleDownload.from_pydantic(response)

  @strawberry.field
  def statement(
    self,
    info: Info[GraphQLContext, None],
    report_id: str,
    block_type: str,
  ) -> Statement | None:
    """Rendered financial statement for a report + block_type.

    Args:
      report_id: The report the statement belongs to.
      block_type: Which statement to render, e.g. `income_statement`.
    """
    graph_id = require_graph_id(info)
    try:
      with _open_session_for_any(info, _REPORT_EXTENSIONS) as session:
        # get_statement resolves the report entity's Reporting Style from
        # this same session — no hop to the platform DB.
        response = reads_reports.get_statement(
          session,
          graph_id,
          report_id,
          block_type,
        )
    except reads_reports.StatementStructureNotFoundError:
      return None
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    if response is None:
      return None
    return Statement.from_pydantic(response)

  # ── Publish lists ───────────────────────────────────────────────────────

  @strawberry.field
  def publish_lists(
    self,
    info: Info[GraphQLContext, None],
    limit: int | None = None,
    offset: int | None = None,
  ) -> PublishListList | None:
    """Paginated list of publish lists for this graph."""
    limit, offset = _resolve_pagination(limit, offset, default_limit=100)
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_publish_lists.list_publish_lists(
          session, limit=limit, offset=offset
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return PublishListList.from_pydantic(response)

  @strawberry.field
  def publish_list(
    self,
    info: Info[GraphQLContext, None],
    list_id: str,
  ) -> PublishListDetail | None:
    """Single publish list with enriched members, or null.

    Args:
      list_id: The publish list's id.
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_publish_lists.get_publish_list(session, list_id)
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    if response is None:
      return None
    return PublishListDetail.from_pydantic(response)

  # ── Consolidation allocations ────────────────────────────────────────────

  @strawberry.field
  def allocation_share(
    self,
    info: Info[GraphQLContext, None],
    entity_id: str,
    period: str,
  ) -> AllocationShare | None:
    """The outside owners' share of a member's result for one month.

    The pro-rata figure its ownership gives, the override set with
    `set-allocation-override` if any, and the share the consolidating entries
    use. Null for an entity that is not a member consolidated in full that
    month: its outside owners have no share the engine allocates.

    Args:
      entity_id: The member.
      period: The month, as YYYY-MM.
    """
    try:
      parse_period(period)
    except ValueError as exc:
      raise strawberry.exceptions.StrawberryGraphQLError(
        message=str(exc), extensions={"code": "INVALID_PERIOD"}
      ) from exc
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_consolidation.allocation_share(
          session, entity_id=entity_id, period=period
        )
    except EntityNotInGraphError as exc:
      raise strawberry.exceptions.StrawberryGraphQLError(str(exc)) from exc
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return AllocationShare.from_pydantic(response) if response else None

  @strawberry.field
  def allocation_overrides(
    self,
    info: Info[GraphQLContext, None],
    entity_id: str,
  ) -> AllocationOverrideList | None:
    """Every month a member's allocation override is set for, oldest first.

    Args:
      entity_id: The member.
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_consolidation.allocation_overrides(
          session, entity_id=entity_id
        )
    except EntityNotInGraphError as exc:
      raise strawberry.exceptions.StrawberryGraphQLError(str(exc)) from exc
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return AllocationOverrideList.from_pydantic(response)

  # ── Event handlers ──────────────────────────────────────────────────────

  @strawberry.field
  def event_handlers(
    self,
    info: Info[GraphQLContext, None],
    event_type: str | None = None,
    is_active: bool | None = None,
    awaiting_approval: bool | None = None,
    limit: int | None = None,
    offset: int | None = None,
  ) -> EventHandlerList | None:
    """The graph's event handlers — the rules that turn a matching event into
    GL rows — highest priority first, active or not.

    A handler an AI client created, or whose match or template an AI client
    last changed, is a suggestion (`awaitingApproval`): it takes no part in
    matching until a person approves it with `update-event-handler`.

    Args:
      event_type: Only handlers for this event type.
      is_active: Only active (true) or inactive (false) handlers. Omit for both.
      awaiting_approval: Only the AI's unapproved suggestions (true), or
        everything else (false). Omit for both.
    """
    limit, offset = _resolve_pagination(limit, offset, default_limit=100)
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_event_handler.list_event_handlers_page(
          session,
          event_type=event_type,
          is_active=is_active,
          awaiting_approval=awaiting_approval,
          limit=limit,
          offset=offset,
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return EventHandlerList.from_pydantic(response)

  @strawberry.field
  def event_handler(
    self, info: Info[GraphQLContext, None], id: str
  ) -> EventHandler | None:
    """One event handler, or null.

    Args:
      id: The handler's id (`hdl_`-prefixed).
    """
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_event_handler.get_event_handler(session, id)
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return EventHandler.from_pydantic(response) if response else None

  # ── Report shares ───────────────────────────────────────────────────────

  @strawberry.field
  def report_shares(
    self,
    info: Info[GraphQLContext, None],
    report_id: str | None = None,
    include_revoked: bool = False,
    limit: int | None = None,
    offset: int | None = None,
  ) -> ReportShareList | None:
    """Where this graph's reports have been shared: each recipient graph, when,
    by whom, how many facts it received, and whether the share was revoked.

    The sender's record behind `share-report` and `revoke-report-share`.
    Revoked shares are history: a recipient shared to, revoked, and shared to
    again has two rows, one revoked and one live.

    Args:
      report_id: One report's shares. Omit for the graph's whole distribution log.
      include_revoked: Also list revoked shares. Off by default, so the list is
        the copies recipients still hold.
    """
    limit, offset = _resolve_pagination(limit, offset, default_limit=100)
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_report_shares.list_report_shares(
          session,
          report_id=report_id,
          include_revoked=include_revoked,
          limit=limit,
          offset=offset,
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return ReportShareList.from_pydantic(response)

  # ── Blocked source graphs ───────────────────────────────────────────────

  @strawberry.field
  def blocked_source_graphs(
    self,
    info: Info[GraphQLContext, None],
    limit: int | None = None,
    offset: int | None = None,
  ) -> BlockedSourceGraphList | None:
    """Source graphs barred from sharing reports into this graph.

    The read side of the recipient's exit from cross-graph sharing; manage the
    list with the `block-source-graph` / `unblock-source-graph` operations.
    """
    limit, offset = _resolve_pagination(limit, offset, default_limit=100)
    try:
      with _open_session(info, "roboledger") as session:
        response = reads_blocked_source_graphs.list_blocked_source_graphs(
          session, limit=limit, offset=offset
        )
    except ValueError, ProgrammingError:
      _raise_ledger_not_initialized()
    return BlockedSourceGraphList.from_pydantic(response)
