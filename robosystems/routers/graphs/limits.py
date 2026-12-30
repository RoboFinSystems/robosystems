"""Graph database operational limits endpoint."""

import asyncio

from fastapi import APIRouter, Depends, HTTPException, Path, status
from sqlalchemy.orm import Session

from robosystems.config.constants import (
  MAX_COLUMNS_PER_FILE,
  MAX_FOOTER_MB,
  MAX_ROWS_PER_QUERY,
  STAGING_QUERY_MAX_ROWS,
  STAGING_QUERY_TIMEOUT_SECONDS,
  SUPPORTED_UPLOAD_FORMATS,
)
from robosystems.database import get_async_db_session
from robosystems.graph_api.client import GraphClient
from robosystems.logger import logger
from robosystems.middleware.auth.dependencies import get_current_user_with_graph
from robosystems.middleware.graph import get_universal_repository
from robosystems.middleware.graph.types import GRAPH_OR_SUBGRAPH_ID_PATTERN
from robosystems.middleware.otel.metrics import endpoint_metrics_decorator
from robosystems.middleware.rate_limits import (
  subscription_aware_rate_limit_dependency,
)
from robosystems.middleware.robustness import (
  CircuitBreakerManager,
  TimeoutCoordinator,
)
from robosystems.models.api.common import RESOURCE_ERROR_RESPONSES
from robosystems.models.api.graphs.limits import (
  BackupLimits,
  ContentLimits,
  CopyOperationLimits,
  CreditLimits,
  DatabaseStorageEntry,
  DocumentLimits,
  GraphLimitsResponse,
  InstanceUsage,
  QueryLimits,
  QuerySurfaceLimits,
  RateLimits,
  StorageItem,
  StorageLimits,
  SubgraphLimits,
  SurfaceLimits,
)
from robosystems.models.core import User

router = APIRouter(tags=["Graph Limits"])

circuit_breaker = CircuitBreakerManager()
timeout_coordinator = TimeoutCoordinator()


async def _get_graph_client(graph_id: str) -> GraphClient:
  from robosystems.config.shared_repositories import is_shared_repository_or_subgraph
  from robosystems.graph_api.client.factory import GraphClientFactory

  # Shared repositories and their subgraphs are read-only.
  operation_type = "read" if is_shared_repository_or_subgraph(graph_id) else "write"

  client = await GraphClientFactory.create_client(
    graph_id=graph_id, operation_type=operation_type
  )

  return client


@router.get(
  "/limits",
  response_model=GraphLimitsResponse,
  summary="Get Graph Operational Limits",
  description="Limits vary by subscription tier (ladybug-standard, ladybug-large, ladybug-xlarge). Includes storage, query, backup, rate, credit, document, and instance usage limits.",
  operation_id="getGraphLimits",
  responses={**RESOURCE_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  endpoint_name="/v1/graphs/{graph_id}/limits",
  business_event_type="graph_limits_retrieved",
)
async def get_graph_limits(
  graph_id: str = Path(
    ...,
    description="Graph database identifier (user graph or shared repository)",
    pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN,
  ),
  current_user: User = Depends(get_current_user_with_graph),
  session: Session = Depends(get_async_db_session),
  _: None = Depends(subscription_aware_rate_limit_dependency),
) -> GraphLimitsResponse:
  circuit_breaker.check_circuit(graph_id, "graph_limits")

  try:
    await get_universal_repository(graph_id, "read")

    from robosystems.config.graph_tier import (
      GraphTierConfig,
      get_tier_backup_limits,
      get_tier_copy_operation_limits,
    )
    from robosystems.middleware.graph.utils import MultiTenantUtils
    from robosystems.models.core.graph import Graph
    from robosystems.models.core.graph.graph_credits import GraphCredits

    graph = session.query(Graph).filter(Graph.graph_id == graph_id).first()

    # ladybug-standard fallback shouldn't occur in practice.
    if graph:
      graph_tier = str(graph.graph_tier)
    elif MultiTenantUtils.is_shared_repository_or_subgraph(graph_id):
      graph_tier = "ladybug-shared"
    else:
      graph_tier = "ladybug-standard"

    # Subgraph-aware, so a shared repository's subgraph also skips the storage
    # walks below.
    is_shared = MultiTenantUtils.is_shared_repository_or_subgraph(graph_id)

    # The tier whose rate-limit table the limiter enforces here. Shared repos
    # and tiers without a table floor to FALLBACK_TIER; otherwise the lookup
    # falls through to the anonymous "base" table (20/min for a graph served 60).
    from ...config.rate_limits import EndpointCategory, RateLimitConfig
    from ...middleware.rate_limits.graph_tier_resolver import FALLBACK_TIER

    enforced_tier = (
      graph_tier
      if not is_shared and graph_tier in RateLimitConfig.SUBSCRIPTION_RATE_LIMITS
      else FALLBACK_TIER
    )

    # From the itemized breakdown, so it agrees with `instance_usage` and cap
    # enforcement.
    max_storage_gb = GraphTierConfig.get_instance_storage_limit_gb(graph_tier)
    storage_limits = {
      "current_usage_gb": None,
      "max_storage_gb": max_storage_gb,
      "approaching_limit": False,
    }

    # Shared repositories report only their tier limit: the tenant can't act
    # on their size, a read replica serves them over S3 ATTACH (local disk is a
    # cache, so the number would be wrong), and a recursive walk of a ~110 GB
    # repository per request is a latency hazard on shared infrastructure.
    if not is_shared:
      try:
        graph_client = await _get_graph_client(graph_id)
        breakdown = await asyncio.wait_for(
          graph_client.get_storage_breakdown(graph_id), timeout=10
        )
        await graph_client.close()

        current_storage_gb = breakdown.get("total_bytes", 0) / (1024**3)

        # Durable bytes only, matching cap enforcement: a blue-green `-wip`
        # copy would trip the flag on every rebuild past ~40% usage.
        from robosystems.graph_api.core.storage_breakdown import TYPE_TRANSIENT

        transient_bytes = sum(
          item.get("bytes", 0)
          for item in breakdown.get("items", [])
          if item.get("type") == TYPE_TRANSIENT
        )
        durable_storage_gb = (breakdown.get("total_bytes", 0) - transient_bytes) / (
          1024**3
        )

        storage_limits = {
          # Byte precision: 0.01 GB rounding (~10.7 MB) destroys small graphs'
          # figures and contradicts the itemized breakdown.
          "current_usage_gb": round(current_storage_gb, 9),
          "max_storage_gb": max_storage_gb,
          "approaching_limit": durable_storage_gb > (max_storage_gb * 0.8),
        }
      except Exception as e:
        logger.warning(f"Could not get storage info for {graph_id}: {e}")

    copy_limits = get_tier_copy_operation_limits(graph_tier)

    from robosystems.config import env
    from robosystems.config.tuning import TuningConfig

    # The Graph API stops a query at the first and the engine at the second, so
    # the lower one is what a caller gets (same for every tier).
    query_timeout = min(
      TuningConfig.get_graph_query_timeout(),
      TuningConfig.get_graph_engine_query_timeout(),
    )

    query_limits = {
      "max_timeout_seconds": query_timeout,
      "chunk_size": GraphTierConfig.get_chunk_size(graph_tier),
      "max_rows_per_query": MAX_ROWS_PER_QUERY,
    }

    from robosystems.middleware.rate_limits.download_limits import (
      DownloadRateLimiter,
    )

    backup_limits = {
      **get_tier_backup_limits(graph_tier),
      "max_downloads_per_month": DownloadRateLimiter.get_graph_tier_monthly_limit(
        graph_tier
      ),
    }

    # Read from the limiter's own table; deriving from api_rate_multiplier
    # would advertise a ceiling no tier is granted.
    query_limit = RateLimitConfig.get_rate_limit(
      enforced_tier, EndpointCategory.GRAPH_QUERY
    )
    requests_per_minute = query_limit[0] if query_limit else 60

    rate_limits = {
      "requests_per_minute": requests_per_minute,
      # Same budget over a longer span, not independent ceilings: the limiter
      # uses fixed-window per-minute buckets.
      "requests_per_hour": requests_per_minute * 60,
      "burst_capacity": requests_per_minute,
    }

    def surface_limits(
      category: EndpointCategory, max_rows: int, timeout_seconds: int
    ) -> SurfaceLimits:
      # Indexed, so a category missing from the table fails instead of
      # reporting another surface's budget.
      limit, _ = RateLimitConfig.SUBSCRIPTION_RATE_LIMITS[enforced_tier][category]
      # The limiter's own bucketing rule: per graph only on a tenant's own
      # instance.
      per_graph = (
        not is_shared and category in RateLimitConfig.DEDICATED_RESOURCE_CATEGORIES
      )
      return SurfaceLimits(
        requests_per_minute=limit,
        counted_per="graph" if per_graph else "user",
        max_rows=max_rows,
        timeout_seconds=timeout_seconds,
      )

    mcp_max_rows = MAX_ROWS_PER_QUERY
    if env.MCP_AUTO_LIMIT_ENABLED:
      mcp_max_rows = min(mcp_max_rows, TuningConfig.get_mcp_max_result_rows())

    query_surfaces = QuerySurfaceLimits(
      cypher=surface_limits(
        EndpointCategory.GRAPH_QUERY, MAX_ROWS_PER_QUERY, query_timeout
      ),
      mcp=surface_limits(EndpointCategory.GRAPH_MCP, mcp_max_rows, query_timeout),
      # Shared repositories have no staging tables to query.
      sql=None
      if is_shared
      else surface_limits(
        EndpointCategory.TABLE_QUERY,
        STAGING_QUERY_MAX_ROWS,
        STAGING_QUERY_TIMEOUT_SECONDS,
      ),
    )

    credit_limits = {}
    if not is_shared:
      try:
        graph_credits = (
          session.query(GraphCredits).filter(GraphCredits.graph_id == graph_id).first()
        )
        if graph_credits:
          credit_limits = {
            "monthly_ai_credits": int(graph_credits.monthly_allocation),
            "current_balance": int(graph_credits.current_balance),
          }
      except Exception as e:
        # Credits are optional in the response, but the failure must be visible.
        logger.warning(f"Could not get credit limits for {graph_id}: {e}")

    # Mirrors DocumentService._check_tier_limit: text documents and the stored
    # files indexed for search count.
    document_limits = None
    if not is_shared:
      try:
        from robosystems.config.billing.core import get_tier_max_documents
        from robosystems.models.core import Document

        max_documents = get_tier_max_documents(graph_tier)
        document_count = Document.count_toward_limit(graph_id, session)
        document_limits = DocumentLimits(
          current_count=document_count,
          max_documents=max_documents,
          approaching_limit=(
            max_documents is not None and document_count > max_documents * 0.8
          ),
        )
      except Exception as e:
        logger.warning(f"Could not get document limits for {graph_id}: {e}")

    # A count axis, not storage: creation is refused at the cap however small
    # the subgraphs are. Parent graphs only (subgraphs don't nest).
    subgraph_limits = None
    if not is_shared and graph is not None and not bool(graph.is_subgraph):
      try:
        from robosystems.config.graph_tier import get_tier_max_subgraphs

        max_subgraphs = get_tier_max_subgraphs(graph_tier)
        subgraph_count = len(Graph.get_subgraphs(graph_id, session))
        subgraph_limits = SubgraphLimits(
          current_count=subgraph_count,
          max_allowed=max_subgraphs,
          remaining=(
            max(0, max_subgraphs - subgraph_count)
            if max_subgraphs is not None
            else None
          ),
          approaching_limit=(
            max_subgraphs is not None and subgraph_count > max_subgraphs * 0.8
          ),
        )
      except Exception as e:
        logger.warning(f"Could not get subgraph limits for {graph_id}: {e}")

    # One check_instance_storage call covers the whole instance: subgraphs live
    # on the parent's box.
    content_limits = None
    instance_usage = None
    if not is_shared:
      graph_limits_config = GraphTierConfig.get_graph_limits(graph_tier)

      # Informational only; cheap, tracked internally by LadybugDB.
      node_count = None
      try:
        graph_client = await _get_graph_client(graph_id)
        db_info = await asyncio.wait_for(
          graph_client.get_database_info(graph_id), timeout=10
        )
        await graph_client.close()
        node_count = db_info.get("node_count")
      except Exception as e:
        logger.debug(f"Could not fetch node count for {graph_id}: {e}")

      content_limits = ContentLimits(
        max_rows_per_copy=graph_limits_config["max_rows_per_copy"],
        max_single_table_rows=graph_limits_config["max_single_table_rows"],
        chunk_size_rows=graph_limits_config["chunk_size_rows"],
      )

      try:
        from robosystems.middleware.graph.ingestion_limits import IngestionLimitChecker

        parent_graph_id = graph_id
        if graph and graph.parent_graph_id:
          parent_graph_id = graph.parent_graph_id

        storage_check = await IngestionLimitChecker.check_instance_storage(
          db=session,
          graph_id=parent_graph_id,
          tier=graph_tier,
        )

        instance_usage = InstanceUsage(
          node_count=node_count,
          total_storage_gb=storage_check["total_storage_gb"],
          limit_gb=storage_check["limit_gb"],
          usage_percentage=storage_check["usage_percentage"],
          status=storage_check["status"],
          databases=[
            DatabaseStorageEntry(**db_entry) for db_entry in storage_check["databases"]
          ],
          items=[StorageItem(**item) for item in storage_check.get("items", [])],
        )
      except Exception as e:
        logger.warning(f"Could not get instance usage for {graph_id}: {e}")

    response = GraphLimitsResponse(
      graph_id=graph_id,
      # Subscriptions are per graph, not per user: report the tier this graph's
      # requests are actually held to.
      subscription_tier=enforced_tier,
      graph_tier=graph_tier,
      is_shared_repository=is_shared,
      # A shared repository is read-only: no storage, upload or backup of
      # the tenant's own applies to it.
      storage=None if is_shared else StorageLimits(**storage_limits),
      queries=QueryLimits(**query_limits),
      copy_operations=None
      if is_shared
      else CopyOperationLimits(
        max_file_size_gb=copy_limits["max_file_size_gb"],
        supported_formats=list(SUPPORTED_UPLOAD_FORMATS),
        max_columns_per_file=MAX_COLUMNS_PER_FILE,
        max_footer_mb=MAX_FOOTER_MB,
      ),
      backups=None if is_shared else BackupLimits(**backup_limits),
      rate_limits=RateLimits(**rate_limits),
      query_surfaces=query_surfaces,
      credits=CreditLimits(**credit_limits) if credit_limits else None,
      documents=document_limits,
      subgraphs=subgraph_limits,
      content=content_limits,
      instance=instance_usage,
    )

    circuit_breaker.record_success(graph_id, "graph_limits")

    return response

  except HTTPException:
    raise
  except Exception as e:
    circuit_breaker.record_failure(graph_id, "graph_limits", error=e)
    logger.error(f"Failed to get limits for graph {graph_id}: {e!s}")
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to retrieve graph limits",
    )
