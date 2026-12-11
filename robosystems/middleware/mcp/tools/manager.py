"""`GraphMCPTools` — the per-graph MCP tool surface.

Core tools are always present, extension tools follow `schema_extensions`,
and infrastructure tools are feature-flagged. Registrar-generated tools are
dispatched before the hand-written tools, so they win on a name clash.
"""

import json
import time
from typing import TYPE_CHECKING, Any, NamedTuple, Protocol

import pydantic

from robosystems.config import env
from robosystems.logger import logger
from robosystems.middleware.mcp.query_validator import GraphQueryValidator
from robosystems.middleware.operations import run_off_loop
from robosystems.operations.extensions.staleness import graph_freshness
from robosystems.security.operation_audit import build_tool_record, write_record

from ..exceptions import (
  GraphAPIError,
  GraphQueryComplexityError,
  GraphQueryTimeoutError,
  GraphValidationError,
)
from .classification import is_mutating_tool
from .cypher_tool import CypherTool
from .example_queries_tool import ExampleQueriesTool
from .graph_tools import (
  CreateBackupTool,
  CreateSubgraphTool,
  DeleteSubgraphTool,
  GetGraphSyncStatusTool,
  ListSubgraphsTool,
  MaterializeTool,
  SetWritePolicyTool,
  SyncConnectionTool,
)
from .graphql_tool import GraphqlQueryTool, GraphqlSchemaTool
from .schema_tool import SchemaTool
from .sensitive import drop_withheld_arguments
from .subgraph_write_tools import (
  AlterSubgraphTableTool,
  CreateSubgraphImportTool,
  CreateSubgraphNodeTableTool,
  CreateSubgraphRelationshipTableTool,
  DropSubgraphTableTool,
  RunSubgraphImportTool,
  WriteCypherTool,
)

if TYPE_CHECKING:
  from robosystems.middleware.extensions import GraphExtensionContext

  from .registrar import _RegistrarMCPTool


# The tool surface a tenant subgraph advertises. A static subgraph carries its
# parent's `schema_extensions`, but no subgraph has an extensions OLTP schema,
# connections or materialization, so every other tool would fail or answer
# about machinery that isn't there. It is schema plus Cypher.
SUBGRAPH_SCHEMA_TOOLS = (
  "create-subgraph-node-table",
  "create-subgraph-relationship-table",
  "alter-subgraph-table",
  "drop-subgraph-table",
)

# Served on a subgraph only: a main graph is written through its own tools.
SUBGRAPH_WRITE_TOOL_NAMES = frozenset(
  {
    "write-graph-cypher",
    *SUBGRAPH_SCHEMA_TOOLS,
    "create-subgraph-import",
    "run-subgraph-import",
  }
)

SUBGRAPH_TOOL_PROFILE = frozenset(
  {
    # Schema DDL — the point of a subgraph
    "create-subgraph-node-table",
    "create-subgraph-relationship-table",
    "alter-subgraph-table",
    "drop-subgraph-table",
    "get-graph-schema",
    # Registered outside this manager (routers/graphs/mcp); listed so the
    # call_tool guard allows it.
    "get-graph-info",
    # Cypher, both directions
    "read-graph-cypher",
    "write-graph-cypher",
    "get-example-queries",
    # Bulk rows by file, appended without the rebuild the staging pipeline does
    "create-subgraph-import",
    "run-subgraph-import",
    # No semantic memory: a subgraph has no memory store; memory lives on the
    # parent.
    # Navigation back out
    "list-subgraphs",
  }
)


# Reads answered from the graph, which trails a ledger's books until the next
# rebuild; on a stale ledger graph they carry `graph_freshness`.
GRAPH_BACKED_READ_TOOLS = frozenset(
  {"read-graph-cypher", "build-fact-grid", "financial-statement-analysis"}
)

# Tools the `/v1/mcp/roboledger` route withholds: it serves directory listings
# that freeze one tool list per URL, so it drops what a chat client cannot use
# or should not drive. An exclusion list, so new ledger tools appear by
# default. Applied in `routers/graphs/mcp/remote.py`.
ROBOLEDGER_ROUTE_TOOL_EXCLUSIONS = frozenset(
  {
    # A directory lists named operations; the route's reads are the typed
    # tools. Free-form GraphQL stays on the per-graph and universal routes.
    "query-graphql",
    "get-graphql-schema",
    # Subgraph-only. A main graph does not serve them and the route reaches
    # no subgraph (consent refuses one); listed as a backstop all the same.
    *SUBGRAPH_WRITE_TOOL_NAMES,
    # Workspace administration — a new subgraph needs its own connector.
    "create-subgraph",
    "delete-subgraph",
    "list-subgraphs",
    # `materialize` already runs on staleness, can clear the graph
    # (`rebuild=true`), and answers with a stream URL a chat client can't follow.
    "create-backup",
    "materialize",
    # Answers with a credentialed link, which a chat client has nowhere to hand
    # but the transcript; it is for a local reader that fetches by URL.
    "get-report-bundle",
    # QuickBooks write-back is an owner decision in the app, not a chat action.
    "set-write-policy",
    # Maintenance and onboarding repair, not the close.
    "rebuild-schedule",
    "backfill-plan-history",
    # The most destructive tool on the surface (`cascade_facts=true`).
    "delete-taxonomy-block",
    # Kept off while the route's directory listings are in review: a listing
    # freezes the route's tool set, so a new read joins it with the next one.
    "list-report-shares",
  }
)


# Named ledger reads, each a tool of its own, so the common reads need no
# GraphQL. Registration and dispatch both read this.
TYPED_READ_TOOL_NAMES: tuple[str, ...] = (
  "list-accounts",
  "list-journal-entries",
  "list-transactions",
  "get-trial-balance",
  "get-mapped-trial-balance",
  "get-account-register",
  "list-reconciliations",
  "list-flow-candidates",
  "get-classification-stats",
  "list-discharge-candidates",
  "list-bank-accounts",
  "list-reports",
  "list-report-shares",
  "list-element-arcs",
  "search-library-elements",
  "list-entities",
  "list-industries",
  "get-transaction",
  "list-allocation-overrides",
  "list-taxonomy-blocks",
  "get-taxonomy-block",
)


# ValueErrors that are never the caller's: a response model rejecting a row,
# or a body that will not decode. Argument validation catches its own.
_FAULT_VALUE_ERRORS = (pydantic.ValidationError, json.JSONDecodeError, UnicodeError)


class _Executable(Protocol):
  async def execute(self, arguments: dict[str, Any], /) -> Any: ...


class _Route(NamedTuple):
  """A hand-written tool, and what to say on a graph that does not have it."""

  tool: _Executable | None
  # Follows the tool's name in the message; empty means `flag` names the
  # feature flag that would enable the tool.
  why: str = ""
  flag: str = ""
  stamps_freshness: bool = False


_NO_LEDGER_SCHEMA = (
  "tool is not available. This graph does not have the roboledger schema extension."
)
_NEEDS_LEDGER = (
  "tool is not available. Requires roboledger extension and ROBOLEDGER_ENABLED=true."
)
_NO_LIVE_LEDGER = (
  "tool is not available. This graph is either a shared repository, read-only, "
  "or missing the roboledger schema extension."
)
_FILED_TEXT_ONLY = (
  "tool is not available. It reads a filing as filed, which only a shared "
  "repository (SEC) holds; a ledger's report reads through disclosures and "
  "information-block."
)
_NO_LEDGER_CONNECTION = (
  "tool is not available. It acts on a ledger's connection, and this graph is "
  "read-only, a shared repository, or has no roboledger schema extension."
)
_SUBGRAPH_ONLY = (
  "tool is not available. It writes to a subgraph, and this graph is not one."
)
_NEEDS_WRITABLE_LEDGER = (
  "requires a writable roboledger graph "
  "(not available on shared repositories or read-only access)"
)


def resolve_schema_extensions(graph_id: str) -> list[str]:
  """Shared repositories read the manifest; user graphs read the graphs table."""
  try:
    from robosystems.config.shared_repositories import (
      get_manifest,
      is_shared_repository_or_subgraph,
      resolve_shared_repository_parent,
    )

    if is_shared_repository_or_subgraph(graph_id):
      parent_id = resolve_shared_repository_parent(graph_id)
      manifest = get_manifest(parent_id)
      if manifest and manifest.schema_extensions:
        return list(manifest.schema_extensions)
      return []
  except Exception:
    logger.warning(f"Manifest lookup failed for {graph_id}, trying PostgreSQL")

  try:
    from robosystems.database import SessionFactory
    from robosystems.models.core import Graph

    # Independent session (see platform_session docs).
    db = SessionFactory()
    try:
      graph = Graph.get_by_id(graph_id, db)
      if graph and graph.schema_extensions:
        return list(graph.schema_extensions)
    finally:
      db.close()
  except Exception:
    logger.warning(f"Could not resolve schema extensions for {graph_id}")

  return []


async def _stale_notice(graph_id: str) -> dict[str, Any] | None:
  freshness = await run_off_loop(graph_freshness, graph_id)
  if freshness is None or not freshness.stale:
    return None
  return freshness.model_dump()


async def stale_graph_notice_for(graph_id: str) -> dict[str, Any] | None:
  """``GraphMCPTools.stale_graph_notice`` for a read run without a tools
  manager (the queued ``read-graph-cypher`` path), behind the same gate: a
  RoboLedger graph, which ``graph_freshness`` already limits to user graphs."""
  if not env.ROBOLEDGER_ENABLED:
    return None
  extensions = await run_off_loop(resolve_schema_extensions, graph_id)
  if "roboledger" not in extensions:
    return None
  return await _stale_notice(graph_id)


class GraphMCPTools:
  """Per-graph MCP tools.

  Layer 1 (core) is always present, layer 2 needs the "roboledger" schema
  extension, layer 3 (infrastructure) is feature-flagged.
  """

  def __init__(
    self,
    graph_client,
    schema_extensions: list[str] | tuple[str, ...] = (),
    read_only: bool = False,
  ):
    from ..client import GraphMCPClient

    self.client: GraphMCPClient = graph_client
    self.schema_extensions: tuple[str, ...] = tuple(schema_extensions)
    self.read_only: bool = read_only

    self.validator = GraphQueryValidator()

    # What a tool's text may name depends on the graph: a shared repository,
    # a tenant ledger, a graph holding received reports. The flags below are
    # passed to the tools whose descriptions vary with them.
    shared_repo = self._is_shared_repository()
    tenant_ledger = (
      self._has_extension("roboledger")
      and env.ROBOLEDGER_ENABLED
      and not shared_repo
      and not self._is_subgraph()
    )
    receives_reports = (
      self._has_extension("roboinvestor")
      and env.ROBOINVESTOR_ENABLED
      and not shared_repo
      and not self._is_subgraph()
      and not read_only
    )

    # Layer 1: core
    self.cypher_tool = CypherTool(
      graph_client, schema_extensions=self.schema_extensions
    )
    self.schema_tool = SchemaTool(graph_client)

    # Layer 1: GraphQL. MCP_GRAPHQL_ENABLED is a runtime kill switch checked
    # at dispatch. Only where an extension's fields resolve: a shared repo has
    # no extensions OLTP schema, and on a graph with neither extension every
    # field but the `hello` probe is refused.
    self.graphql_schema_tool: GraphqlSchemaTool | None = None
    self.graphql_query_tool: GraphqlQueryTool | None = None
    graphql_domains = self._graphql_domains()
    if (
      env.EXTENSIONS_GRAPHQL_ENABLED
      and graphql_domains
      and not self._is_shared_repository()
    ):
      self.graphql_schema_tool = GraphqlSchemaTool(
        graph_client, schema_extensions=graphql_domains
      )
      self.graphql_query_tool = GraphqlQueryTool(
        graph_client, schema_extensions=self.schema_extensions
      )

    # Layer 2: schema extension
    self.example_queries_tool = None
    self.live_financial_statement_tool = None
    self.consolidation_worksheet_tool = None
    self.preview_consolidation_entries_tool = None
    self.financial_statement_analysis_tool = None
    self.disclosures_tool = None
    self.information_block_tool = None
    self.describe_filing_tool = None
    self.search_text_tool = None
    self.read_text_tool = None
    self.resolve_element_tool = None
    self.resolve_structure_tool = None

    if self._has_extension("roboledger"):
      self.example_queries_tool = ExampleQueriesTool(graph_client)

      from .financial_statement_tools import (
        ConsolidationWorksheetTool,
        FinancialStatementAnalysisTool,
        LiveFinancialStatementTool,
        PreviewConsolidationEntriesTool,
      )

      # Graph-backed: shared repos and materialized tenants alike.
      self.financial_statement_analysis_tool = FinancialStatementAnalysisTool(
        graph_client, shared_repo=shared_repo
      )
      # xbrlkit over the report held whole (the published filing on a shared
      # repo, the ledger's report on a tenant); the graph is not in the path.
      from .disclosure_tools import DisclosuresTool, InformationBlockTool

      self.disclosures_tool = DisclosuresTool(
        graph_client, shared_repo=shared_repo, ledger=tenant_ledger
      )
      self.information_block_tool = InformationBlockTool(
        graph_client, shared_repo=shared_repo, ledger=tenant_ledger
      )
      # xbrlkit's text tools over the filing as filed. Shared repositories
      # only: a ledger files no document, and its sections are the pair above.
      if self._is_shared_repository():
        from .filing_text_tools import DescribeFilingTool, ReadTextTool, SearchTextTool

        self.describe_filing_tool = DescribeFilingTool(graph_client)
        self.search_text_tool = SearchTextTool(graph_client)
        self.read_text_tool = ReadTextTool(graph_client)
      # OLTP-backed, so tenant graphs only.
      if not self._is_shared_repository():
        self.live_financial_statement_tool = LiveFinancialStatementTool(graph_client)
        self.consolidation_worksheet_tool = ConsolidationWorksheetTool(graph_client)
        self.preview_consolidation_entries_tool = PreviewConsolidationEntriesTool(
          graph_client
        )

      if self._should_include_semantic_tools():
        from .resolve_element_tool import ResolveElementTool

        self.resolve_element_tool = ResolveElementTool(graph_client)

    # Layer 3: graph lifecycle, a subset of `/v1/graphs/{g}/operations/*`.
    # `change-tier` stays REST-only: a destructive, billed EBS migration.
    # Restore has no customer surface at all; it is operator-run.
    self.create_subgraph_tool = None
    self.delete_subgraph_tool = None
    self.list_subgraphs_tool = None
    self.create_backup_tool = None
    if env.MCP_WORKSPACE_ENABLED:
      self.list_subgraphs_tool = ListSubgraphsTool(graph_client)
      if not read_only:
        self.create_subgraph_tool = CreateSubgraphTool(graph_client)
        self.delete_subgraph_tool = DeleteSubgraphTool(graph_client)
        self.create_backup_tool = CreateBackupTool(graph_client)

    # Subgraphs only: a main graph is read-only to raw statements, and these
    # refuse there, so serving them would offer a call that cannot succeed.
    self.write_cypher_tool = None
    self.schema_tools: dict[str, Any] = {}
    self.create_subgraph_import_tool = None
    self.run_subgraph_import_tool = None
    if env.MCP_SUBGRAPH_OPS_ENABLED and not read_only and self._is_tenant_subgraph():
      self.write_cypher_tool = WriteCypherTool(graph_client)
      self.schema_tools = {
        tool.get_tool_definition()["name"]: tool
        for tool in (
          CreateSubgraphNodeTableTool(graph_client),
          CreateSubgraphRelationshipTableTool(graph_client),
          AlterSubgraphTableTool(graph_client),
          DropSubgraphTableTool(graph_client),
        )
      }
      self.create_subgraph_import_tool = CreateSubgraphImportTool(graph_client)
      self.run_subgraph_import_tool = RunSubgraphImportTool(graph_client)

    self.build_fact_grid_tool = None
    if env.FACT_GRID_ENABLED:
      from .fact_grid_tool import BuildFactGridTool

      self.build_fact_grid_tool = BuildFactGridTool(
        graph_client, shared_repo=shared_repo
      )

    # Layer 2: materialization. User entity graphs only: shared repos use
    # their own pipeline and don't track staleness.
    self.get_graph_sync_status_tool = None
    self.materialize_tool = None
    if (
      self._has_extension("roboledger")
      and env.ROBOLEDGER_ENABLED
      and not self._is_shared_repository()
      and not self._is_subgraph()
    ):
      self.get_graph_sync_status_tool = GetGraphSyncStatusTool(graph_client)
      if not read_only:
        self.materialize_tool = MaterializeTool(graph_client)

    # A ledger's connections: a write policy belongs to the connection that
    # keeps an entity's books, and a pull sync fills a ledger. Another graph's
    # connections are pushed to (a sync answers `no_op`), so neither applies.
    # Not on subgraphs: connections belong to the parent.
    # Gated like the ledger's other tools, plus writable.
    keeps_ledger_connections = tenant_ledger and not read_only
    self.set_write_policy_tool = None
    if keeps_ledger_connections:
      self.set_write_policy_tool = SetWritePolicyTool(graph_client)

    self.sync_connection_tool = None
    if keeps_ledger_connections:
      self.sync_connection_tool = SyncConnectionTool(graph_client)

    # Layer 2: period workflow and fiscal calendar
    self.get_period_close_status_tool = None
    self.list_period_drafts_tool = None
    self.get_fiscal_calendar_tool = None
    self.initialize_fiscal_calendar_tool = None
    self.change_calendar_start_tool = None
    self.get_report_bundle_tool = None
    self.close_period_tool = None
    self.reopen_period_tool = None
    self.backfill_plan_history_tool = None
    self.get_information_block_tool = None
    self.list_information_blocks_tool = None
    if (
      self._has_extension("roboledger")
      and env.ROBOLEDGER_ENABLED
      and not self._is_shared_repository()
    ):
      from .fiscal_calendar_tools import (
        BackfillPlanHistoryTool,
        ChangeCalendarStartTool,
        ClosePeriodTool,
        GetFiscalCalendarTool,
        InitializeFiscalCalendarTool,
        ReopenPeriodTool,
      )
      from .schedule_tools import (
        GetPeriodCloseStatusTool,
        ListPeriodDraftsTool,
      )

      self.get_period_close_status_tool = GetPeriodCloseStatusTool(graph_client)
      self.list_period_drafts_tool = ListPeriodDraftsTool(graph_client)
      self.get_fiscal_calendar_tool = GetFiscalCalendarTool(graph_client)
      from .report_tools import GetReportBundleTool

      self.get_report_bundle_tool = GetReportBundleTool(graph_client, ledger=True)
      if not read_only:
        self.initialize_fiscal_calendar_tool = InitializeFiscalCalendarTool(
          graph_client
        )
        self.change_calendar_start_tool = ChangeCalendarStartTool(graph_client)
        self.close_period_tool = ClosePeriodTool(graph_client)
        self.reopen_period_tool = ReopenPeriodTool(graph_client)
        self.backfill_plan_history_tool = BackfillPlanHistoryTool(graph_client)

    # The extensions OLTP reads below all skip shared repos, which have no
    # per-graph OLTP schema.
    self.get_information_block_tool = None
    self.list_information_blocks_tool = None
    if (
      self._has_extension("roboledger")
      and env.ROBOLEDGER_ENABLED
      and not self._is_shared_repository()
    ):
      from .information_block_tools import (
        GetInformationBlockTool,
        ListInformationBlocksTool,
      )

      self.get_information_block_tool = GetInformationBlockTool(graph_client)
      self.list_information_blocks_tool = ListInformationBlocksTool(graph_client)

    # No DB access; skipped on shared repos, where a close means nothing.
    self.get_close_playbook_tool = None
    if (
      self._has_extension("roboledger")
      and env.ROBOLEDGER_ENABLED
      and not self._is_shared_repository()
    ):
      from .playbook_tools import GetClosePlaybookTool

      self.get_close_playbook_tool = GetClosePlaybookTool(graph_client)

    self.get_agent_tool = None
    self.list_agents_tool = None
    self.agent_activity_tool = None
    self.aged_balances_tool = None
    self.list_dimensions_tool = None
    if (
      self._has_extension("roboledger")
      and env.ROBOLEDGER_ENABLED
      and not self._is_shared_repository()
    ):
      from .agent_tools import AgentActivityTool, GetAgentTool, ListAgentsTool
      from .aging_tools import AgedBalancesTool
      from .dimension_tools import ListDimensionsTool

      self.get_agent_tool = GetAgentTool(graph_client)
      self.list_agents_tool = ListAgentsTool(graph_client)
      self.agent_activity_tool = AgentActivityTool(graph_client)
      self.aged_balances_tool = AgedBalancesTool(graph_client)
      self.list_dimensions_tool = ListDimensionsTool(graph_client)

    self.get_event_handler_tool = None
    self.list_event_handlers_tool = None
    if (
      self._has_extension("roboledger")
      and env.ROBOLEDGER_ENABLED
      and not self._is_shared_repository()
    ):
      from .event_handler_tools import GetEventHandlerTool, ListEventHandlersTool

      self.get_event_handler_tool = GetEventHandlerTool(graph_client)
      self.list_event_handlers_tool = ListEventHandlersTool(graph_client)

    self.get_event_block_tool = None
    self.list_event_blocks_tool = None
    if (
      self._has_extension("roboledger")
      and env.ROBOLEDGER_ENABLED
      and not self._is_shared_repository()
    ):
      from .event_block_tools import GetEventBlockTool, ListEventBlocksTool

      self.get_event_block_tool = GetEventBlockTool(graph_client)
      self.list_event_blocks_tool = ListEventBlocksTool(graph_client)

    # Named ledger reads, each its own tool, dispatched by name.
    self._typed_read_tools: dict[str, Any] = {}
    if (
      self._has_extension("roboledger")
      and env.ROBOLEDGER_ENABLED
      and not self._is_shared_repository()
    ):
      from .ledger_read_tools import (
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
      from .report_tools import ListReportSharesTool, ListReportsTool
      from .taxonomy_tools import (
        GetTaxonomyBlockTool,
        ListElementArcsTool,
        ListTaxonomyBlocksTool,
        SearchLibraryElementsTool,
      )

      built = {
        tool.get_tool_definition()["name"]: tool
        for tool in (
          ListAccountsTool(graph_client),
          ListJournalEntriesTool(graph_client),
          ListTransactionsTool(graph_client),
          GetTrialBalanceTool(graph_client),
          GetMappedTrialBalanceTool(graph_client),
          ListReconciliationsTool(graph_client),
          SearchLibraryElementsTool(
            graph_client, ledger=True, receives_reports=receives_reports
          ),
          GetAccountRegisterTool(graph_client),
          ListFlowCandidatesTool(graph_client),
          GetClassificationStatsTool(graph_client),
          ListDischargeCandidatesTool(graph_client),
          ListBankAccountsTool(graph_client),
          ListReportsTool(graph_client, ledger=True),
          ListReportSharesTool(graph_client),
          ListElementArcsTool(graph_client),
          ListEntitiesTool(graph_client),
          ListIndustriesTool(graph_client),
          GetTransactionTool(graph_client),
          ListAllocationOverridesTool(graph_client),
          ListTaxonomyBlocksTool(graph_client),
          GetTaxonomyBlockTool(graph_client),
        )
      }
      # A name missing from either side fails here, not on a client's call.
      self._typed_read_tools = {name: built[name] for name in TYPED_READ_TOOL_NAMES}

    # Layer 2: taxonomy mapping reads; the writes are registrar-generated.
    self.list_mapping_structures_tool = None
    self.get_unmapped_elements_tool = None
    self.suggest_mapping_tool = None
    self.get_mapping_summary_tool = None
    if (
      self._has_extension("roboledger")
      and env.ROBOLEDGER_ENABLED
      and not self._is_shared_repository()
    ):
      from .taxonomy_tools import (
        GetMappingSummaryTool,
        GetUnmappedElementsTool,
        ListMappingStructuresTool,
        SuggestMappingTool,
      )

      # suggest-mapping is heuristic: no writes, no AI.
      self.list_mapping_structures_tool = ListMappingStructuresTool(graph_client)
      self.get_unmapped_elements_tool = GetUnmappedElementsTool(graph_client)
      self.suggest_mapping_tool = SuggestMappingTool(graph_client)
      self.get_mapping_summary_tool = GetMappingSummaryTool(graph_client)

    self.search_documents_tool = None
    self.get_document_section_tool = None
    if env.SEMANTIC_SEARCH_ENABLED:
      from .search_tools import GetDocumentSectionTool, SearchDocumentsTool

      self.search_documents_tool = SearchDocumentsTool(
        graph_client, shared_repo=shared_repo
      )
      self.get_document_section_tool = GetDocumentSectionTool(
        graph_client, shared_repo=shared_repo
      )

    # Semantic memory (LanceDB)
    self.semantic_remember_tool = None
    self.semantic_recall_tool = None
    self.semantic_update_memory_tool = None
    self.semantic_forget_tool = None
    # A subgraph has no memory store, so it gets none of the four.
    if (
      env.SEMANTIC_MEMORY_ENABLED
      and env.MCP_SEMANTIC_MEMORY_ENABLED
      and not self._is_shared_repository()
      and not self._is_subgraph()
    ):
      from .semantic_memory_tools import (
        SemanticForgetTool,
        SemanticRecallTool,
        SemanticRememberTool,
        SemanticUpdateMemoryTool,
      )

      self.semantic_recall_tool = SemanticRecallTool(graph_client)
      if not read_only:
        self.semantic_remember_tool = SemanticRememberTool(graph_client)
        self.semantic_update_memory_tool = SemanticUpdateMemoryTool(graph_client)
        self.semantic_forget_tool = SemanticForgetTool(graph_client)

    # Documents: shared repos use OpenSearch directly and have no PG rows.
    self.create_document_tool = None
    self.update_document_tool = None
    self.delete_document_tool = None
    self.get_document_tool = None
    self.list_documents_tool = None
    self.read_document_file_tool = None
    self.create_document_upload_tool = None
    self.complete_document_upload_tool = None
    if env.SEMANTIC_SEARCH_ENABLED and not self._is_shared_repository():
      from .document_tools import (
        CompleteDocumentUploadTool,
        CreateDocumentTool,
        CreateDocumentUploadTool,
        DeleteDocumentTool,
        GetDocumentTool,
        ListDocumentsTool,
        ReadDocumentFileTool,
        UpdateDocumentTool,
      )

      # Evidence for a ledger's events is written only where it is writable.
      ledger_evidence = tenant_ledger and not read_only
      self.get_document_tool = GetDocumentTool(graph_client, ledger=tenant_ledger)
      self.list_documents_tool = ListDocumentsTool(graph_client)
      self.read_document_file_tool = ReadDocumentFileTool(
        graph_client, ledger=ledger_evidence
      )

      if not read_only:
        self.create_document_tool = CreateDocumentTool(
          graph_client, ledger=tenant_ledger
        )
        self.update_document_tool = UpdateDocumentTool(graph_client)
        self.delete_document_tool = DeleteDocumentTool(graph_client)
        self.create_document_upload_tool = CreateDocumentUploadTool(
          graph_client, ledger=ledger_evidence
        )
        self.complete_document_upload_tool = CompleteDocumentUploadTool(
          graph_client, ledger=ledger_evidence
        )

    # Hand-written: needs both the platform and the tenant extensions session,
    # which the registrar runner doesn't pass.
    self.bind_text_block_tool = None
    if (
      not read_only
      and not self._is_shared_repository()
      and "roboledger" in self.schema_extensions
    ):
      from .text_block_tools import BindTextBlockTool

      self.bind_text_block_tool = BindTextBlockTool(graph_client)

    # Hand-written: removes the report's published artifacts after the rows
    # commit, which the registrar runner doesn't do.
    self.delete_report_tool = None
    if (
      not read_only
      and not self._is_shared_repository()
      and "roboledger" in self.schema_extensions
    ):
      from .report_tools import DeleteReportTool

      self.delete_report_tool = DeleteReportTool(graph_client)

    # A fund's graph with no ledger of its own still holds the reports it
    # receives: the tools that find, read back and remove one, and the
    # library search that names its concepts.
    if self._receives_reports_only():
      from .disclosure_tools import DisclosuresTool, InformationBlockTool
      from .report_tools import DeleteReportTool, GetReportBundleTool, ListReportsTool
      from .taxonomy_tools import (
        GetTaxonomyBlockTool,
        ListTaxonomyBlocksTool,
        SearchLibraryElementsTool,
      )

      self.disclosures_tool = DisclosuresTool(graph_client)
      self.information_block_tool = InformationBlockTool(graph_client)
      self.get_report_bundle_tool = GetReportBundleTool(graph_client, ledger=False)
      self._typed_read_tools = {
        tool.get_tool_definition()["name"]: tool
        for tool in (
          SearchLibraryElementsTool(
            graph_client, ledger=False, receives_reports=receives_reports
          ),
          ListReportsTool(graph_client, ledger=False),
          # A framework of the fund's own is a taxonomy block.
          ListTaxonomyBlocksTool(graph_client),
          GetTaxonomyBlockTool(graph_client),
        )
      }
      if not read_only:
        self.delete_report_tool = DeleteReportTool(graph_client, ledger=False)

    self._cache_hits = 0
    self._cache_misses = 0

    # ── Registrar-generated tools ──────────────────────────────────────
    self._cached_meta: GraphExtensionContext | None = None
    self._registrar_dispatch: dict[str, _RegistrarMCPTool] = {}
    if not read_only:
      from .registrar import build_tools_for_extension

      for ext in self.schema_extensions:
        self._registrar_dispatch.update(
          build_tools_for_extension(
            extension=ext,
            client=self.client,
            meta_getter=self._get_cached_meta,
          )
        )

    logger.info(
      f"Initialized Graph MCP tools (extensions={list(self.schema_extensions)}, "
      f"read_only={self.read_only}, registrar_tools={len(self._registrar_dispatch)})"
    )

  def _get_cached_meta(self) -> GraphExtensionContext | None:
    """Graph metadata, loaded once per handler; None on failure (the gate reloads)."""
    if self._cached_meta is not None:
      return self._cached_meta
    try:
      # Independent session (see platform_session docs): the scoped session
      # would resolve to the request's own and closing it here would close it.
      from robosystems.database import SessionFactory
      from robosystems.middleware.extensions import load_graph_metadata

      session = SessionFactory()
      try:
        self._cached_meta = load_graph_metadata(self.client.graph_id, session)
      finally:
        session.close()
    except Exception:
      logger.debug(
        "Graph metadata preload failed for %s; registrar tools will fall back to per-call load",
        getattr(self.client, "graph_id", "unknown"),
      )
    return self._cached_meta

  def _has_extension(self, extension: str) -> bool:
    return extension in self.schema_extensions

  def _receives_reports_only(self) -> bool:
    """An investor graph without the ledger, whose reports are all received."""
    return (
      self._has_extension("roboinvestor")
      and not self._has_extension("roboledger")
      and env.ROBOINVESTOR_ENABLED
      and not self._is_shared_repository()
      and not self._is_subgraph()
    )

  def _is_shared_repository(self) -> bool:
    try:
      from robosystems.config.shared_repositories import (
        is_shared_repository_or_subgraph,
      )

      return is_shared_repository_or_subgraph(self.client.graph_id)
    except Exception:
      return False

  def _is_subgraph(self) -> bool:
    """Subgraph writes are exclusive with materialization, which would discard
    them. MCP bypasses FastAPI DI, so the REST gate is mirrored here."""
    try:
      from robosystems.middleware.graph.utils import is_subgraph

      return is_subgraph(self.client.graph_id)
    except Exception:
      return False

  def _is_tenant_subgraph(self) -> bool:
    """Excludes shared-repo subgraphs, which take the `_is_shared_repository` cut."""
    if self._is_shared_repository():
      return False
    try:
      from robosystems.middleware.graph.utils import is_subgraph

      return is_subgraph(self.client.graph_id)
    except Exception:
      return False

  def _should_include_semantic_tools(self) -> bool:
    """True when the (parent) manifest declares has_semantic_enrichment."""
    try:
      from robosystems.config.shared_repositories import (
        get_manifest,
        is_shared_repository_or_subgraph,
        resolve_shared_repository_parent,
      )

      graph_id = self.client.graph_id
      if is_shared_repository_or_subgraph(graph_id):
        graph_id = resolve_shared_repository_parent(graph_id)
      manifest = get_manifest(graph_id)
      if manifest and manifest.has_semantic_enrichment:
        return True
    except Exception as exc:
      graph_id = getattr(self.client, "graph_id", "unknown")
      logger.debug(f"Semantic enrichment check failed for {graph_id}: {exc}")
    return False

  def _get_semantic_tool_definitions(self) -> list[dict[str, Any]]:
    if self.resolve_element_tool is None:
      return []
    return [
      self.resolve_element_tool.get_tool_definition(),
    ]

  def _get_navigation_tool_definitions(self) -> list[dict[str, Any]]:
    tools = []
    if self.list_subgraphs_tool is not None:
      tools.append(self.list_subgraphs_tool.get_tool_definition())
    if self.create_subgraph_tool is not None:
      tools.append(self.create_subgraph_tool.get_tool_definition())
    if self.delete_subgraph_tool is not None:
      tools.append(self.delete_subgraph_tool.get_tool_definition())
    if self.create_backup_tool is not None:
      tools.append(self.create_backup_tool.get_tool_definition())
    return tools

  def _get_subgraph_write_tool_definitions(self) -> list[dict[str, Any]]:
    if (
      self.write_cypher_tool is None
      or self.create_subgraph_import_tool is None
      or self.run_subgraph_import_tool is None
    ):
      return []
    return [
      self.write_cypher_tool.get_tool_definition(),
      *(tool.get_tool_definition() for tool in self.schema_tools.values()),
      self.create_subgraph_import_tool.get_tool_definition(),
      self.run_subgraph_import_tool.get_tool_definition(),
    ]

  def _get_semantic_memory_tool_definitions(self) -> list[dict[str, Any]]:
    tools = []
    if self.semantic_recall_tool is not None:
      tools.append(self.semantic_recall_tool.get_tool_definition())
    if self.semantic_remember_tool is not None:
      tools.append(self.semantic_remember_tool.get_tool_definition())
    if self.semantic_update_memory_tool is not None:
      tools.append(self.semantic_update_memory_tool.get_tool_definition())
    if self.semantic_forget_tool is not None:
      tools.append(self.semantic_forget_tool.get_tool_definition())
    return tools

  def _get_fact_grid_tool_definitions(self) -> list[dict[str, Any]]:
    tools = []
    if self.build_fact_grid_tool is not None:
      tools.append(self.build_fact_grid_tool.get_tool_definition())
    return tools

  def _get_materialization_tool_definitions(self) -> list[dict[str, Any]]:
    tools = []
    if self.get_graph_sync_status_tool is not None:
      tools.append(self.get_graph_sync_status_tool.get_tool_definition())
    if self.materialize_tool is not None:
      tools.append(self.materialize_tool.get_tool_definition())
    return tools

  def _get_schedule_tool_definitions(self) -> list[dict[str, Any]]:
    tools = []
    # Playbook first: it tells the agent how the rest compose.
    if self.get_close_playbook_tool is not None:
      tools.append(self.get_close_playbook_tool.get_tool_definition())
    if self.get_period_close_status_tool is not None:
      tools.append(self.get_period_close_status_tool.get_tool_definition())
    if self.list_period_drafts_tool is not None:
      tools.append(self.list_period_drafts_tool.get_tool_definition())
    if self.get_fiscal_calendar_tool is not None:
      tools.append(self.get_fiscal_calendar_tool.get_tool_definition())
    if self.get_report_bundle_tool is not None:
      tools.append(self.get_report_bundle_tool.get_tool_definition())
    if self.initialize_fiscal_calendar_tool is not None:
      tools.append(self.initialize_fiscal_calendar_tool.get_tool_definition())
    if self.change_calendar_start_tool is not None:
      tools.append(self.change_calendar_start_tool.get_tool_definition())
    if self.close_period_tool is not None:
      tools.append(self.close_period_tool.get_tool_definition())
    if self.reopen_period_tool is not None:
      tools.append(self.reopen_period_tool.get_tool_definition())
    if self.backfill_plan_history_tool is not None:
      tools.append(self.backfill_plan_history_tool.get_tool_definition())
    return tools

  def _get_taxonomy_tool_definitions(self) -> list[dict[str, Any]]:
    tools = []
    if self.list_mapping_structures_tool is not None:
      tools.append(self.list_mapping_structures_tool.get_tool_definition())
    if self.get_unmapped_elements_tool is not None:
      tools.append(self.get_unmapped_elements_tool.get_tool_definition())
    if self.suggest_mapping_tool is not None:
      tools.append(self.suggest_mapping_tool.get_tool_definition())
    if self.get_mapping_summary_tool is not None:
      tools.append(self.get_mapping_summary_tool.get_tool_definition())
    return tools

  def _get_information_block_tool_definitions(self) -> list[dict[str, Any]]:
    tools = []
    if self.get_information_block_tool is not None:
      tools.append(self.get_information_block_tool.get_tool_definition())
    if self.list_information_blocks_tool is not None:
      tools.append(self.list_information_blocks_tool.get_tool_definition())
    return tools

  def _get_agent_tool_definitions(self) -> list[dict[str, Any]]:
    tools = []
    if self.get_agent_tool is not None:
      tools.append(self.get_agent_tool.get_tool_definition())
    if self.list_agents_tool is not None:
      tools.append(self.list_agents_tool.get_tool_definition())
    if self.agent_activity_tool is not None:
      tools.append(self.agent_activity_tool.get_tool_definition())
    if self.aged_balances_tool is not None:
      tools.append(self.aged_balances_tool.get_tool_definition())
    if self.list_dimensions_tool is not None:
      tools.append(self.list_dimensions_tool.get_tool_definition())
    return tools

  def _get_event_handler_tool_definitions(self) -> list[dict[str, Any]]:
    tools = []
    if self.get_event_handler_tool is not None:
      tools.append(self.get_event_handler_tool.get_tool_definition())
    if self.list_event_handlers_tool is not None:
      tools.append(self.list_event_handlers_tool.get_tool_definition())
    return tools

  def _get_event_block_tool_definitions(self) -> list[dict[str, Any]]:
    tools = []
    if self.get_event_block_tool is not None:
      tools.append(self.get_event_block_tool.get_tool_definition())
    if self.list_event_blocks_tool is not None:
      tools.append(self.list_event_blocks_tool.get_tool_definition())
    return tools

  def _get_search_tool_definitions(self) -> list[dict[str, Any]]:
    tools = []
    if self.search_documents_tool is not None:
      tools.append(self.search_documents_tool.get_tool_definition())
    if self.get_document_section_tool is not None:
      tools.append(self.get_document_section_tool.get_tool_definition())
    return tools

  def _get_curated_tool_definitions(self) -> list[dict[str, Any]]:
    tools: list[dict[str, Any]] = []
    if self.financial_statement_analysis_tool is not None:
      tools.append(self.financial_statement_analysis_tool.get_tool_definition())
    if self.live_financial_statement_tool is not None:
      tools.append(self.live_financial_statement_tool.get_tool_definition())
    if self.consolidation_worksheet_tool is not None:
      tools.append(self.consolidation_worksheet_tool.get_tool_definition())
    if self.preview_consolidation_entries_tool is not None:
      tools.append(self.preview_consolidation_entries_tool.get_tool_definition())
    if self.disclosures_tool is not None:
      tools.append(self.disclosures_tool.get_tool_definition())
    if self.information_block_tool is not None:
      tools.append(self.information_block_tool.get_tool_definition())
    if self.describe_filing_tool is not None:
      tools.append(self.describe_filing_tool.get_tool_definition())
    if self.search_text_tool is not None:
      tools.append(self.search_text_tool.get_tool_definition())
    if self.read_text_tool is not None:
      tools.append(self.read_text_tool.get_tool_definition())
    return tools

  def _subgraph_write_unavailable_reason(self) -> str:
    """Why a subgraph write tool is absent when the graph is not a writable
    subgraph; empty when only the feature flag withholds it."""
    if self.read_only or self._is_tenant_subgraph():
      return ""
    return _SUBGRAPH_ONLY

  def _tool_unavailable_reason(self, tool_name: str, feature_flag: str) -> str:
    if self.read_only:
      return f"{tool_name} is not available on this read-only graph."
    return f"{tool_name} tool is not available. Set {feature_flag}=true to enable this feature."

  def get_tool_definitions_as_dict(self) -> list[dict[str, Any]]:
    tools = [
      self.cypher_tool.get_tool_definition(),
      self.schema_tool.get_tool_definition(),
    ]

    if self.graphql_schema_tool is not None and env.MCP_GRAPHQL_ENABLED:
      tools.append(self.graphql_schema_tool.get_tool_definition())
    if self.graphql_query_tool is not None and env.MCP_GRAPHQL_ENABLED:
      tools.append(self.graphql_query_tool.get_tool_definition())

    if self._has_extension("roboledger") and self.example_queries_tool is not None:
      tools.append(self.example_queries_tool.get_tool_definition())
      tools.extend(self._get_semantic_tool_definitions())
      tools.extend(self._get_curated_tool_definitions())
      tools.extend(self._get_fact_grid_tool_definitions())
      tools.extend(self._get_materialization_tool_definitions())
      tools.extend(self._get_schedule_tool_definitions())
      tools.extend(self._get_taxonomy_tool_definitions())
      tools.extend(self._get_information_block_tool_definitions())
      tools.extend(self._get_agent_tool_definitions())
      tools.extend(self._get_event_handler_tool_definitions())
      tools.extend(self._get_event_block_tool_definitions())
      tools.extend(t.get_tool_definition() for t in self._typed_read_tools.values())
    elif self._receives_reports_only():
      tools.extend(t.get_tool_definition() for t in self._typed_read_tools.values())
      for tool in (
        self.disclosures_tool,
        self.information_block_tool,
        self.get_report_bundle_tool,
      ):
        if tool is not None:
          tools.append(tool.get_tool_definition())

    tools.extend(self._get_navigation_tool_definitions())
    if self.set_write_policy_tool is not None:
      tools.append(self.set_write_policy_tool.get_tool_definition())
    if self.sync_connection_tool is not None:
      tools.append(self.sync_connection_tool.get_tool_definition())
    tools.extend(self._get_subgraph_write_tool_definitions())
    tools.extend(self._get_semantic_memory_tool_definitions())
    tools.extend(self._get_search_tool_definitions())
    tools.extend(self._get_document_tool_definitions())

    for tool in self._registrar_dispatch.values():
      tools.append(tool.get_tool_definition())

    # Filtered over the assembled list so a tool added later is excluded
    # by default.
    if self._is_tenant_subgraph():
      tools = [t for t in tools if t.get("name") in SUBGRAPH_TOOL_PROFILE]

    if self.read_only:
      tools = self._without_write_references(tools)

    return tools

  @staticmethod
  def _without_write_references(tools: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """A read-only connection serves a writable graph's reads, whose text
    points at its writes; drop the list items that do."""
    from .annotations import WRITE_TOOL_HINTS
    from .unserved_references import drop_unserved_references

    served = {t.get("name") for t in tools}
    unserved = frozenset(name for name in WRITE_TOOL_HINTS if name not in served)
    return [
      {**t, "description": drop_unserved_references(t["description"], unserved)}
      if isinstance(t.get("description"), str)
      else t
      for t in tools
    ]

  def _get_document_tool_definitions(self) -> list[dict[str, Any]]:
    tools = []
    if self.create_document_tool is not None:
      tools.append(self.create_document_tool.get_tool_definition())
    if self.update_document_tool is not None:
      tools.append(self.update_document_tool.get_tool_definition())
    if self.delete_document_tool is not None:
      tools.append(self.delete_document_tool.get_tool_definition())
    if self.get_document_tool is not None:
      tools.append(self.get_document_tool.get_tool_definition())
    if self.list_documents_tool is not None:
      tools.append(self.list_documents_tool.get_tool_definition())
    if self.read_document_file_tool is not None:
      tools.append(self.read_document_file_tool.get_tool_definition())
    if self.create_document_upload_tool is not None:
      tools.append(self.create_document_upload_tool.get_tool_definition())
    if self.complete_document_upload_tool is not None:
      tools.append(self.complete_document_upload_tool.get_tool_definition())
    if self.bind_text_block_tool is not None:
      tools.append(self.bind_text_block_tool.get_tool_definition())
    if self.delete_report_tool is not None:
      tools.append(self.delete_report_tool.get_tool_definition())
    return tools

  async def call_tool(
    self, name: str, arguments: dict[str, Any], return_raw: bool = False
  ) -> Any:
    """Dispatch by name; `return_raw` returns the native result, not JSON.

    A mutating call, from an external client or an in-app operator, is
    recorded in `operation_mutation_audit` whatever its outcome.
    """
    if not is_mutating_tool(name):
      return await self._dispatch_tool(name, arguments, return_raw)

    started = time.monotonic()
    result: Any = None
    error: BaseException | None = None
    try:
      result = await self._dispatch_tool(name, arguments, return_raw)
      return result
    except BaseException as exc:
      error = exc
      raise
    finally:
      await self._record_mutation(
        name, arguments, result, error, (time.monotonic() - started) * 1000
      )

  async def stale_graph_notice(self, name: str) -> dict[str, Any] | None:
    """The graph's freshness when ``name`` read a ledger's graph that is
    behind its books; ``None`` when current or not a ledger's graph.

    `read-graph-cypher` returns rows, not an object, so its callers attach
    this beside the rows rather than inside them.
    """
    if name not in GRAPH_BACKED_READ_TOOLS or self.get_graph_sync_status_tool is None:
      return None
    return await _stale_notice(self.client.graph_id)

  async def _with_freshness(self, name: str, result: Any) -> Any:
    """``result`` with ``graph_freshness`` added when the graph is behind."""
    if isinstance(result, dict) and "error" not in result:
      if notice := await self.stale_graph_notice(name):
        result["graph_freshness"] = notice
    return result

  async def _record_mutation(
    self,
    name: str,
    arguments: dict[str, Any],
    result: Any,
    error: BaseException | None,
    duration_ms: float,
  ) -> None:
    # Auditing never breaks the call it describes.
    try:
      if isinstance(result, str):
        # A JSON-rendered result: read it back for status and object ids.
        try:
          result = json.loads(result)
        except ValueError:
          pass
      record = build_tool_record(
        graph_id=self.client.graph_id,
        tool_name=name,
        arguments=drop_withheld_arguments(arguments or {}),
        result=result,
        error=error,
        duration_ms=duration_ms,
        user_id=getattr(self.client, "user_id", None),
        caller=getattr(self.client, "audit_caller", None),
      )
    except Exception:
      logger.error(
        "operation_mutation_audit.unrecorded",
        extra={"audit": {"tool_name": name, "reason": "record_build_failed"}},
        exc_info=True,
      )
      return
    await run_off_loop(write_record, record)

  def _tool_routes(self) -> dict[str, _Route]:
    """Each hand-written tool by name, with what to say where it is absent.

    Built per call, so a tool swapped on the instance is the one that runs.
    `test_operation_exposure` reads the keys of the one dict literal here as
    the dispatchable tool names; keep it the only one in this function.
    """
    workspace = "MCP_WORKSPACE_ENABLED"
    subgraph_ops = "MCP_SUBGRAPH_OPS_ENABLED"
    memory = "MCP_SEMANTIC_MEMORY_ENABLED"
    search = "SEMANTIC_SEARCH_ENABLED"
    subgraph_write = self._subgraph_write_unavailable_reason()
    return {
      # Always built; the reason is there so the row reads like the rest.
      "read-graph-cypher": _Route(self.cypher_tool, "tool is not available."),
      "get-example-queries": _Route(self.example_queries_tool, _NO_LEDGER_SCHEMA),
      "resolve-element": _Route(
        self.resolve_element_tool,
        "tool is not available. This graph does not have semantic enrichment enabled.",
      ),
      "financial-statement-analysis": _Route(
        self.financial_statement_analysis_tool,
        _NO_LEDGER_SCHEMA,
        stamps_freshness=True,
      ),
      "disclosures": _Route(self.disclosures_tool, _NO_LEDGER_SCHEMA),
      "information-block": _Route(self.information_block_tool, _NO_LEDGER_SCHEMA),
      "describe-filing": _Route(self.describe_filing_tool, _FILED_TEXT_ONLY),
      "search-text": _Route(self.search_text_tool, _FILED_TEXT_ONLY),
      "read-text": _Route(self.read_text_tool, _FILED_TEXT_ONLY),
      "live-financial-statement": _Route(
        self.live_financial_statement_tool, _NO_LIVE_LEDGER
      ),
      "consolidation-worksheet": _Route(
        self.consolidation_worksheet_tool, _NO_LIVE_LEDGER
      ),
      "preview-consolidation-entries": _Route(
        self.preview_consolidation_entries_tool, _NO_LIVE_LEDGER
      ),
      "create-subgraph": _Route(self.create_subgraph_tool, flag=workspace),
      "delete-subgraph": _Route(self.delete_subgraph_tool, flag=workspace),
      "list-subgraphs": _Route(
        self.list_subgraphs_tool,
        "tool is not available. Set MCP_WORKSPACE_ENABLED=true to enable this feature.",
      ),
      "create-backup": _Route(self.create_backup_tool, flag=workspace),
      "set-write-policy": _Route(self.set_write_policy_tool, _NO_LEDGER_CONNECTION),
      "sync-connection": _Route(self.sync_connection_tool, _NO_LEDGER_CONNECTION),
      "write-graph-cypher": _Route(
        self.write_cypher_tool, subgraph_write, flag=subgraph_ops
      ),
      "create-subgraph-import": _Route(
        self.create_subgraph_import_tool, subgraph_write, flag=subgraph_ops
      ),
      "run-subgraph-import": _Route(
        self.run_subgraph_import_tool, subgraph_write, flag=subgraph_ops
      ),
      "remember": _Route(self.semantic_remember_tool, flag=memory),
      "recall": _Route(self.semantic_recall_tool, flag=memory),
      "update-memory": _Route(self.semantic_update_memory_tool, flag=memory),
      "forget": _Route(self.semantic_forget_tool, flag=memory),
      "build-fact-grid": _Route(
        self.build_fact_grid_tool,
        "tool is not available. Set FACT_GRID_ENABLED=true to enable this feature.",
        stamps_freshness=True,
      ),
      "get-graph-sync-status": _Route(self.get_graph_sync_status_tool, _NEEDS_LEDGER),
      "materialize": _Route(self.materialize_tool, flag="ROBOLEDGER_ENABLED"),
      "get-period-close-status": _Route(
        self.get_period_close_status_tool, _NEEDS_LEDGER
      ),
      "list-period-drafts": _Route(self.list_period_drafts_tool, _NEEDS_LEDGER),
      "get-close-playbook": _Route(self.get_close_playbook_tool, _NEEDS_LEDGER),
      "get-information-block": _Route(self.get_information_block_tool, _NEEDS_LEDGER),
      "list-information-blocks": _Route(
        self.list_information_blocks_tool, _NEEDS_LEDGER
      ),
      "get-agent": _Route(self.get_agent_tool, _NEEDS_LEDGER),
      "list-agents": _Route(self.list_agents_tool, _NEEDS_LEDGER),
      "agent-activity": _Route(self.agent_activity_tool, _NEEDS_LEDGER),
      "aged-balances": _Route(self.aged_balances_tool, _NEEDS_LEDGER),
      "list-dimensions": _Route(self.list_dimensions_tool, _NEEDS_LEDGER),
      "get-event-handler": _Route(self.get_event_handler_tool, _NEEDS_LEDGER),
      "list-event-handlers": _Route(self.list_event_handlers_tool, _NEEDS_LEDGER),
      "get-event-block": _Route(self.get_event_block_tool, _NEEDS_LEDGER),
      "list-event-blocks": _Route(self.list_event_blocks_tool, _NEEDS_LEDGER),
      "get-fiscal-calendar": _Route(self.get_fiscal_calendar_tool, _NEEDS_LEDGER),
      "get-report-bundle": _Route(self.get_report_bundle_tool, _NEEDS_LEDGER),
      "initialize-fiscal-calendar": _Route(
        self.initialize_fiscal_calendar_tool, _NEEDS_LEDGER
      ),
      "change-calendar-start": _Route(self.change_calendar_start_tool, _NEEDS_LEDGER),
      "close-period": _Route(self.close_period_tool, _NEEDS_LEDGER),
      "reopen-period": _Route(self.reopen_period_tool, _NEEDS_LEDGER),
      "backfill-plan-history": _Route(self.backfill_plan_history_tool, _NEEDS_LEDGER),
      "get-unmapped-elements": _Route(self.get_unmapped_elements_tool, _NEEDS_LEDGER),
      "suggest-mapping": _Route(self.suggest_mapping_tool, _NEEDS_LEDGER),
      "get-mapping-summary": _Route(self.get_mapping_summary_tool, _NEEDS_LEDGER),
      "list-mapping-structures": _Route(
        self.list_mapping_structures_tool, _NEEDS_LEDGER
      ),
      "search-documents": _Route(self.search_documents_tool, flag=search),
      "get-document-section": _Route(self.get_document_section_tool, flag=search),
      "bind-text-block": _Route(self.bind_text_block_tool, _NEEDS_WRITABLE_LEDGER),
      "delete-report": _Route(self.delete_report_tool, _NEEDS_WRITABLE_LEDGER),
      "create-document": _Route(self.create_document_tool, flag=search),
      "update-document": _Route(self.update_document_tool, flag=search),
      "delete-document": _Route(self.delete_document_tool, flag=search),
      "get-document": _Route(self.get_document_tool, flag=search),
      "list-documents": _Route(self.list_documents_tool, flag=search),
      "read-document-file": _Route(self.read_document_file_tool, flag=search),
      "create-document-upload": _Route(self.create_document_upload_tool, flag=search),
      "complete-document-upload": _Route(
        self.complete_document_upload_tool, flag=search
      ),
    }

  async def _run_schema_tool(self, arguments: dict[str, Any], return_raw: bool) -> Any:
    result = await self.schema_tool.execute(arguments)

    schema_stats = self.schema_tool.get_cache_stats()
    self._cache_hits = schema_stats["cache_hits"]
    self._cache_misses = schema_stats["cache_misses"]

    if return_raw:
      return result
    return {
      "_cache_metadata": {
        "cached": schema_stats["is_cached"],
        "cache_age_seconds": schema_stats.get("cache_age_seconds"),
        "cache_hit_rate": f"{schema_stats['hit_rate_percent']:.1f}%",
      },
      "schema": result,
    }

  def _graphql_domains(self) -> tuple[str, ...]:
    """The extensions whose GraphQL fields this graph answers."""
    enabled = {
      "roboledger": env.ROBOLEDGER_ENABLED,
      "roboinvestor": env.ROBOINVESTOR_ENABLED,
    }
    return tuple(
      domain for domain, on in enabled.items() if on and self._has_extension(domain)
    )

  async def _run_graphql_tool(self, name: str, arguments: dict[str, Any]) -> Any:
    tool = (
      self.graphql_schema_tool
      if name == "get-graphql-schema"
      else self.graphql_query_tool
    )
    if tool is None:
      if not env.EXTENSIONS_GRAPHQL_ENABLED:
        raise ValueError(
          f"{name} is not available. "
          "Set EXTENSIONS_GRAPHQL_ENABLED=true to enable this feature."
        )
      why = (
        "a shared repository has no extensions data"
        if self._is_shared_repository()
        else "this graph has neither the roboledger nor the roboinvestor "
        "extension its fields read"
      )
      raise ValueError(
        f"{name} is not available: {why}. Read the graph with read-graph-cypher."
      )
    if not env.MCP_GRAPHQL_ENABLED:
      raise ValueError(
        f"{name} is temporarily disabled. Set MCP_GRAPHQL_ENABLED=true to re-enable."
      )
    return await tool.execute(arguments)

  async def _run_subgraph_schema_tool(
    self, name: str, arguments: dict[str, Any]
  ) -> Any:
    tool = self.schema_tools.get(name)
    if tool is None:
      why = self._subgraph_write_unavailable_reason()
      raise ValueError(
        f"{name} {why}"
        if why
        else self._tool_unavailable_reason(name, "MCP_SUBGRAPH_OPS_ENABLED")
      )
    result = await tool.execute(arguments)
    if isinstance(result, dict) and result.get("success"):
      self.clear_schema_cache()
    return result

  async def _run_tool(
    self, name: str, arguments: dict[str, Any], return_raw: bool
  ) -> Any:
    """The named tool's own result; ``ValueError`` where the graph lacks it."""
    # Registrar tools first; they carry their own extension gate.
    registrar_tool = self._registrar_dispatch.get(name)
    if registrar_tool is not None:
      return await registrar_tool.execute(arguments)

    if name in TYPED_READ_TOOL_NAMES:
      typed_read_tool = self._typed_read_tools.get(name)
      if typed_read_tool is None:
        raise ValueError(
          f"{name} tool is not available on this graph. A ledger read "
          "needs the roboledger extension and ROBOLEDGER_ENABLED=true."
        )
      return await typed_read_tool.execute(arguments)

    if name == "get-graph-schema":
      return await self._run_schema_tool(arguments, return_raw)
    if name in ("get-graphql-schema", "query-graphql"):
      return await self._run_graphql_tool(name, arguments)
    if name in SUBGRAPH_SCHEMA_TOOLS:
      return await self._run_subgraph_schema_tool(name, arguments)

    route = self._tool_routes().get(name)
    if route is None:
      raise ValueError(f"Unknown tool: {name}")
    if route.tool is None:
      raise ValueError(
        f"{name} {route.why}"
        if route.why
        else self._tool_unavailable_reason(name, route.flag)
      )
    result = await route.tool.execute(arguments)
    if route.stamps_freshness:
      result = await self._with_freshness(name, result)
    return result

  async def _dispatch_tool(
    self, name: str, arguments: dict[str, Any], return_raw: bool = False
  ) -> Any:
    # A client with a stale tool list can still call a tool this graph no
    # longer advertises; answer it instead of failing in the OLTP validator.
    if self._is_tenant_subgraph() and name not in SUBGRAPH_TOOL_PROFILE:
      from robosystems.middleware.graph.utils.subgraph import parse_subgraph_id

      subgraph = parse_subgraph_id(self.client.graph_id)
      parent = f" `{subgraph.parent_graph_id}`" if subgraph else ""
      result = {
        "error": "not_applicable_on_subgraph",
        "message": (
          f"'{name}' is not served on this subgraph, which serves its own "
          f"schema and Cypher tools (`available_tools`). Run it on the parent "
          f"graph{parent}."
        ),
        "graph_id": self.client.graph_id,
        # What this subgraph lists, and the handler's own `get-graph-info`.
        "available_tools": sorted(
          {t["name"] for t in self.get_tool_definitions_as_dict()} | {"get-graph-info"}
        ),
      }
      return result if return_raw else json.dumps(result, indent=2)

    try:
      result = await self._run_tool(name, arguments, return_raw)
      return result if return_raw else json.dumps(result, indent=2)

    except GraphQueryTimeoutError as e:
      error_context = self._build_error_context(name, arguments, e)
      error_msg = str(e)

      if name == "read-graph-cypher" and "query" in arguments:
        query = arguments["query"]
        if len(query) > 1000:
          error_msg += (
            "\n💡 Large query detected. Consider breaking into smaller parts."
          )
        if "LIMIT" not in query.upper():
          error_msg += "\n💡 Add LIMIT clause to reduce result size."

      logger.error(
        f"Query timeout in tool '{name}': {error_msg}",
        extra={"error_context": error_context},
      )
      if return_raw:
        raise
      return f"Timeout: {error_msg}"

    except GraphQueryComplexityError as e:
      error_context = self._build_error_context(name, arguments, e)
      error_msg = str(e)

      if hasattr(e, "details") and "complexity_score" in e.details:
        score = e.details["complexity_score"]
        error_msg += f"\n💡 Complexity score: {score}. Consider simplifying the query."

      logger.warning(
        f"Query complexity error in tool '{name}': {error_msg}",
        extra={"error_context": error_context},
      )
      if return_raw:
        raise
      return f"Complexity Error: {error_msg}"

    except GraphAPIError as e:
      error_msg = str(e)
      error_context = self._build_error_context(name, arguments, e)
      # A query the engine rejected is the caller's mistake, not a fault.
      log = logger.warning if isinstance(e, GraphValidationError) else logger.error
      log(
        f"Graph API error in tool '{name}': {error_msg}",
        extra={"error_context": error_context},
      )

      enhanced_msg = self._enhance_error_message(error_msg, name, arguments)

      if return_raw:
        e.args = (enhanced_msg, *e.args[1:]) if len(e.args) > 1 else (enhanced_msg,)
        if hasattr(e, "details"):
          e.details = {**e.details, **error_context}
        raise
      return f"Error: {enhanced_msg}"

    except ValueError as e:
      if isinstance(e, _FAULT_VALUE_ERRORS):
        return self._tool_failed(name, arguments, e, return_raw=return_raw)
      error_msg = str(e)
      if "Query parameter" in error_msg or "argument" in error_msg.lower():
        error_msg = f"Invalid argument in tool '{name}': {error_msg}"
        if arguments:
          error_msg += f"\nProvided arguments: {list(arguments.keys())}"

      logger.warning(f"Argument validation error in tool '{name}': {error_msg}")
      if return_raw:
        raise GraphValidationError(error_msg, validation_errors=[error_msg])
      return f"Validation Error: {error_msg}"

    except Exception as e:
      return self._tool_failed(name, arguments, e, return_raw=return_raw)

  def _tool_failed(
    self,
    name: str,
    arguments: dict[str, Any],
    e: Exception,
    *,
    return_raw: bool,
  ) -> str:
    """A fault of ours: logged at ERROR with the cause."""
    error_context = self._build_error_context(name, arguments, e)
    error_msg = self._sanitize_error_message(str(e))

    # The caller gets the sanitized message; the server log keeps the cause.
    logger.error(
      f"Tool execution failed for '{name}': {error_msg}",
      extra={"error_context": error_context, "exception_type": type(e).__name__},
      exc_info=e,
    )

    if return_raw:
      raise GraphAPIError(f"Tool execution failed: {error_msg}") from e
    return f"Error: {error_msg}"

  def _build_error_context(
    self, tool_name: str, arguments: dict[str, Any], exception: Exception
  ) -> dict[str, Any]:
    context: dict[str, Any] = {
      "tool_name": tool_name,
      "graph_id": self.client.graph_id,
      "exception_type": type(exception).__name__,
    }

    if arguments:
      # Query metadata only, never its content.
      arg_context: dict[str, Any] = {}
      for key, value in arguments.items():
        if key == "query" and isinstance(value, str):
          arg_context[key] = {
            "length": len(value),
            "has_limit": "LIMIT" in value.upper(),
            "has_where": "WHERE" in value.upper(),
            "has_match": "MATCH" in value.upper(),
          }
        elif key == "parameters":
          arg_context[key] = {"param_count": len(value) if value else 0}
        else:
          arg_context[key] = type(value).__name__

      context["arguments"] = arg_context

    if hasattr(exception, "error_code"):
      context["error_code"] = getattr(exception, "error_code", None)
    if hasattr(exception, "details"):
      context["exception_details"] = getattr(exception, "details", None)

    return context

  def _enhance_error_message(
    self, error_msg: str, tool_name: str, arguments: dict[str, Any]
  ) -> str:
    enhanced_msg = error_msg

    if tool_name == "read-graph-cypher":
      if "Parser exception" in error_msg:
        enhanced_msg += "\n\n🔧 Query Syntax Help:"
        enhanced_msg += "\n- Check node labels exist: Use get-graph-schema first"
        enhanced_msg += (
          "\n- Property access: n.property_name (CALL table_info('Label') lists "
          "a table's properties)"
        )
        enhanced_msg += "\n- Ensure proper Cypher syntax for graph database"

      elif "property" in error_msg.lower() and "not found" in error_msg.lower():
        enhanced_msg += "\n\n🔧 Property Help:"
        enhanced_msg += "\n- Use keys(node) to list available properties"
        enhanced_msg += "\n- Common properties: identifier, name, value, uri"
        enhanced_msg += "\n- Properties vary by node type - check schema first"

      elif "connection" in error_msg.lower():
        enhanced_msg += "\n\n🔧 Connection Help:"
        enhanced_msg += "\n- Check if Graph API service is running"
        enhanced_msg += "\n- Verify network connectivity and firewall settings"
        enhanced_msg += "\n- Ensure correct API endpoint configuration"

    elif tool_name == "get-graph-schema" and "timeout" in error_msg.lower():
      enhanced_msg += "\n\n💡 Large schema detected. Consider using read-graph-cypher with CALL SHOW_TABLES() for specific node types."

    if "unauthorized" in error_msg.lower() or "forbidden" in error_msg.lower():
      enhanced_msg += "\n\n🔐 Check API permissions and authentication credentials."

    elif "rate limit" in error_msg.lower():
      enhanced_msg += (
        "\n\n⏱️ API rate limit exceeded. Wait before retrying or reduce query frequency."
      )

    return enhanced_msg

  def _sanitize_error_message(self, error_msg: str) -> str:
    """Strip file paths and credentials out of an error message."""
    sensitive_patterns = [
      r"/[^\s]+\.db",  # Database file paths
      r"password[=:][^\s]+",  # Password patterns
      r"token[=:][^\s]+",  # Token patterns
      r"key[=:][^\s]+",  # Key patterns
    ]

    sanitized = error_msg
    for pattern in sensitive_patterns:
      import re

      sanitized = re.sub(pattern, "[REDACTED]", sanitized, flags=re.IGNORECASE)

    error_mappings = {
      "connection": "Database connection failed",
      "timeout": "Query execution timed out",
      "syntax": "Query syntax error",
      "permission": "Insufficient permissions",
    }

    for key, friendly_msg in error_mappings.items():
      if key.lower() in sanitized.lower():
        return friendly_msg

    return sanitized

  def clear_schema_cache(self):
    """Clear the schema cache to force refresh on next call."""
    self.schema_tool.clear_schema_cache()
    logger.debug("Schema cache cleared")

  def get_cache_stats(self) -> dict[str, Any]:
    """Get cache performance statistics."""
    return self.schema_tool.get_cache_stats()

  async def close(self):
    """Log final cache statistics."""
    stats = self.get_cache_stats()
    logger.info(
      f"MCP Tools cache stats - Hits: {stats['cache_hits']}, "
      f"Misses: {stats['cache_misses']}, Hit Rate: {stats['hit_rate_percent']:.1f}%"
    )
