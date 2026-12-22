"""Full-text search router for graph-scoped document search."""

import asyncio
import logging

from fastapi import APIRouter, Depends, HTTPException
from starlette import status as http_status

from robosystems.middleware.auth.dependencies import get_current_user_with_graph
from robosystems.middleware.rate_limits import subscription_aware_rate_limit_dependency
from robosystems.models.api.common import RESOURCE_ERROR_RESPONSES
from robosystems.models.api.search import (
  DocumentSection,
  SearchRequest,
  SearchResponse,
)
from robosystems.models.core import User
from robosystems.operations.search import get_search_service

logger = logging.getLogger(__name__)

# Per-tier burst limiting applies to all graphs (the search stores are shared); the
# shared-repo per-plan caps in _check_search_rate_limit run on top.
router = APIRouter(
  prefix="/search",
  tags=["Search"],
  dependencies=[Depends(subscription_aware_rate_limit_dependency)],
)


def _require_search_service(graph_id: str):
  """The search this graph reads, or a 503 when it has none."""
  service = get_search_service(graph_id)
  if service is None:
    raise HTTPException(
      status_code=503,
      detail="Text search is not available",
    )
  return service


async def _check_search_rate_limit(
  graph_id: str, current_user: User, endpoint: str
) -> None:
  """Apply dual-layer rate limiting for search on shared repositories."""
  from robosystems.config import env
  from robosystems.config.shared_repositories import (
    is_shared_repository_or_subgraph,
    resolve_shared_repository_parent,
  )

  if not is_shared_repository_or_subgraph(graph_id):
    return

  if not env.RATE_LIMIT_ENABLED:
    return

  from robosystems.config.valkey_registry import (
    ValkeyDatabase,
    create_async_redis_client,
  )

  # Subscriptions live on the parent repository.
  from robosystems.database import SessionFactory
  from robosystems.middleware.rate_limits import DualLayerRateLimiter
  from robosystems.models.core.user.user_repository import UserRepository

  parent_repo_id = resolve_shared_repository_parent(graph_id)
  session = SessionFactory()
  try:
    repo_access = UserRepository.get_by_user_and_repository(
      current_user.id, parent_repo_id, session
    )
  finally:
    session.close()

  if not repo_access:
    raise HTTPException(
      status_code=http_status.HTTP_403_FORBIDDEN,
      detail=f"Access to {graph_id.upper()} repository requires a subscription. "
      f"Visit {env.ROBOSYSTEMS_URL}/repositories/browse",
    )

  from robosystems.middleware.rate_limits.repository_rate_limits import (
    limit_message,
  )

  redis_client = create_async_redis_client(ValkeyDatabase.RATE_LIMITS)

  try:
    limiter = DualLayerRateLimiter(redis_client)

    limit_check = await limiter.check_limits(
      user_id=str(current_user.id),
      graph_id=graph_id,
      operation="search",
      endpoint=endpoint,
      repository_plan=repo_access.limits_plan,
    )

    if not limit_check["allowed"]:
      reason = limit_check.get("reason", "unknown")
      message = limit_check.get("message", "Rate limit exceeded")

      if reason == "no_access" or reason == "endpoint_not_allowed":
        raise HTTPException(
          status_code=http_status.HTTP_403_FORBIDDEN,
          detail=message,
        )
      else:
        detail = limit_check.get("detail", {})
        if reason == "repository_limit":
          message = limit_message(
            resolve_shared_repository_parent(graph_id),
            "search",
            detail,
            repo_access.repository_plan,
            trial=repo_access.is_trial,
            user_id=str(current_user.id),
          )
        raise HTTPException(
          status_code=http_status.HTTP_429_TOO_MANY_REQUESTS,
          detail=message,
          headers={"Retry-After": str(detail.get("reset_in", 60))},
        )
  finally:
    await redis_client.aclose()


@router.post(
  "",
  summary="Search Graph Documents",
  description="Shared repositories require a subscription; subscription plan determines search rate limits.",
  operation_id="searchDocuments",
  responses={
    **RESOURCE_ERROR_RESPONSES,
    503: {"description": "Text search not available"},
  },
)
async def search_documents(
  graph_id: str,
  request: SearchRequest,
  current_user: User = Depends(get_current_user_with_graph),
) -> SearchResponse:
  from robosystems.database import SessionFactory
  from robosystems.middleware.billing.enforcement import require_graph_access

  session = SessionFactory()
  try:
    require_graph_access(graph_id, session)
  finally:
    session.close()
  await _check_search_rate_limit(graph_id, current_user, "search")
  service = _require_search_service(graph_id)
  return await asyncio.to_thread(service.search_documents, graph_id, request)


@router.get(
  "/{document_id}",
  summary="Get Document Section",
  operation_id="getDocumentSection",
  responses={
    **RESOURCE_ERROR_RESPONSES,
    503: {"description": "Text search not available"},
  },
)
async def get_document_section(
  graph_id: str,
  document_id: str,
  current_user: User = Depends(get_current_user_with_graph),
) -> DocumentSection:
  from robosystems.database import SessionFactory
  from robosystems.middleware.billing.enforcement import require_graph_access

  session = SessionFactory()
  try:
    require_graph_access(graph_id, session)
  finally:
    session.close()
  await _check_search_rate_limit(graph_id, current_user, "search")
  service = _require_search_service(graph_id)
  result = await asyncio.to_thread(service.get_document_section, graph_id, document_id)
  if result is None:
    raise HTTPException(status_code=404, detail="Document not found")
  return result
