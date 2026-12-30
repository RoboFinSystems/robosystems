"""Connection management endpoints (create, list, get, delete)."""

import asyncio
from typing import Literal

from fastapi import APIRouter, Body, Depends, HTTPException, Path, Query, status
from sqlalchemy.orm import Session

from robosystems.database import get_db_session
from robosystems.logger import logger
from robosystems.middleware.auth.dependencies import (
  get_current_user_with_graph,
  require_graph_write_role,
)
from robosystems.middleware.graph.types import GRAPH_OR_SUBGRAPH_ID_PATTERN
from robosystems.middleware.rate_limits import subscription_aware_rate_limit_dependency
from robosystems.models.api.common import (
  RESOURCE_ERROR_RESPONSES,
  ErrorCode,
  SuccessResponse,
  create_error_response,
)
from robosystems.models.api.graphs.connections import (
  ConnectionResponse,
  CreateConnectionRequest,
  ProviderType,
  ReportSyncRequest,
  SetWritePolicyRequest,
)
from robosystems.models.core import GraphUser, User
from robosystems.models.core.connection.connection import ConnectionStatus
from robosystems.operations.connection_service import (
  SYNCED_LEDGER_PROVIDERS,
  ConnectionService,
  ProviderConflictError,
  SeverNotSupportedError,
  SyncInProgressError,
  assert_provider_compatible,
  report_external_sync,
  sync_fence,
)
from robosystems.operations.locking import RowLockedError
from robosystems.security.audit_logger import SecurityAuditLogger, SecurityEventType

from .utils import (
  create_robustness_components,
  provider_registry,
  record_operation_failure,
  record_operation_start,
  record_operation_success,
)

router = APIRouter()


@router.post(
  "",
  response_model=ConnectionResponse,
  status_code=status.HTTP_201_CREATED,
  operation_id="createConnection",
  summary="Create Connection",
  description="QuickBooks and Mercury: returns a pending connection — complete the OAuth flow to activate (Mercury may instead connect at once with a personal API token where the deployment allows it). External: registers a source namespace for an integration that writes through the public API; with `ledger` it is the general ledger that keeps an entity's books, mirrored read-only (the entries it sends land posted, nothing else posts to those books, and the close stamps the period without posting), and is refused (409) when another ledger keeps that entity's books or the entity has books of its own. One connection allowed per provider per graph, except 'external' which allows one per source_name and 'plaid' which allows one per bank login (a connection still waiting on Link is returned instead of a second). Plaid: returns a pending connection — `POST /oauth/init` returns a `link_token` for Plaid Link. A bank feed (Mercury, Plaid) names the entity its accounts book to (`entity_id`, the group parent when omitted) and is refused (409) when that entity has no chart of accounts or is the one QuickBooks keeps. QuickBooks keeps the group parent's books only: `entity_id` may be omitted, and naming a subsidiary is refused (409 PARENT_ONLY); it is refused (409) too when the group parent's books are already native. Every connection's `entity_id` is the entity whose books it keeps.",
  responses={
    **RESOURCE_ERROR_RESPONSES,
    409: {"description": "Connection already exists for this provider"},
  },
)
async def create_connection(
  graph_id: str = Path(
    ..., description="Graph database identifier", pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN
  ),
  request: CreateConnectionRequest = Body(...),
  current_user: User = Depends(get_current_user_with_graph),
  db: Session = Depends(get_db_session),
  _rate_limit: None = Depends(subscription_aware_rate_limit_dependency),
) -> ConnectionResponse:
  # Registering a source seeds sync, the fiscal calendar and the mapping
  # operator: a graph write.
  require_graph_write_role(str(current_user.id), graph_id)

  components = create_robustness_components()

  record_operation_start(
    operation_name="create_connection",
    endpoint="/v1/graphs/{graph_id}/connections",
    graph_id=graph_id,
    user_id=current_user.id,
    metadata={
      "provider": request.provider,
      "entity_id": request.entity_id or "",
    },
  )

  operation_timeout = 30.0

  try:
    components["circuit_breaker"].check_circuit(graph_id, "create_connection")

    operation_timeout = components["timeout_coordinator"].calculate_timeout(
      operation_type="external_service",
      complexity_factors={
        "provider": request.provider,
        "operation": "create_connection",
        "expected_complexity": "medium",
      },
    )

    components["operation_logger"].log_external_service_call(
      endpoint="/v1/graphs/{graph_id}/connections",
      service_name="connection_service",
      operation="create_connection",
      duration_ms=0.0,  # Will be updated on completion
      status="processing",
      graph_id=graph_id,
      user_id=current_user.id,
      metadata={
        "provider": request.provider,
        "entity_id": request.entity_id or "",
      },
    )

    config = None
    if request.provider == "quickbooks":
      config = request.quickbooks_config
    elif request.provider == "external":
      config = request.external_config
    elif request.provider == "mercury":
      config = request.mercury_config
    elif request.provider == "plaid":
      config = request.plaid_config
    elif request.provider == "netsuite":
      config = request.netsuite_config
    # Validates the provider is enabled before any database work.
    provider_registry.get_provider(request.provider)

    # Native and synced ledgers never mix — per entity: a feed names the
    # entity its accounts land on, default the group parent. QuickBooks names
    # it on the request, where the graph id is the parent's older alias.
    books_entity = getattr(config, "entity_id", None) or None
    if request.provider in SYNCED_LEDGER_PROVIDERS and request.entity_id != graph_id:
      books_entity = request.entity_id or None
    try:
      assert_provider_compatible(
        graph_id,
        request.provider,
        db,
        entity_id=books_entity,
        # A NetSuite account id is its company, as a QuickBooks realm is.
        realm_id=(
          getattr(config, "realm_id", None) or getattr(config, "account_id", None)
        )
        or None,
        ledger_source=(
          request.external_config.source_name
          if request.external_config is not None and request.external_config.ledger
          else None
        ),
      )
    except ProviderConflictError as conflict:
      raise create_error_response(
        status_code=conflict.http_status,
        detail=conflict.message,
        code=conflict.code,
      )

    # One connection per provider per graph, except 'external' (identity is
    # source_name; a repeat source_name returns the existing registration).
    existing_connections = await ConnectionService.list_connections(
      user_id=str(current_user.id),
      graph_id=graph_id,
      provider=request.provider,
    )
    if request.provider == "external" and request.external_config is not None:
      existing_connections = [
        c
        for c in existing_connections
        if c.get("source_name") == request.external_config.source_name
      ]
    # Plaid: one connection per bank login, so a graph holds several. Only a
    # connection still waiting on Link is resumed, never a connected one.
    if request.provider == "plaid":
      existing_connections = [
        c for c in existing_connections if c.get("status") == "pending_oauth"
      ]
    if existing_connections:
      existing = existing_connections[0]
      # A sign-in that was started and left: the newer request is the one
      # the sign-in must complete.
      if existing.get("status") == ConnectionStatus.PENDING_OAUTH.value:
        existing = {
          **existing,
          **(
            provider_registry.repark_connection(
              request.provider, existing["connection_id"], config, db
            )
            or {}
          ),
        }
      return ConnectionResponse(
        connection_id=existing["connection_id"],
        provider=existing["provider"],
        entity_id=existing.get("entity_id"),
        keeps_books=bool(existing.get("keeps_books")),
        status=existing["status"],
        created_at=existing["created_at"],
        updated_at=existing.get("updated_at"),
        last_sync=existing.get("metadata", {}).get("last_sync"),
        write_policy=existing.get("write_policy"),
        source_name=existing.get("source_name"),
        metadata=existing.get("metadata", {}),
      )

    connection_id = await asyncio.wait_for(
      provider_registry.create_connection(
        request.provider,
        request.entity_id or "",
        config,
        current_user.id,
        graph_id,
        db,
      ),
      timeout=operation_timeout,
    )

    connection = await ConnectionService.get_connection(
      connection_id, current_user.id, graph_id=graph_id
    )

    if not connection:
      raise create_error_response(
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
        detail="Failed to retrieve created connection",
        code=ErrorCode.INTERNAL_ERROR,
      )

    record_operation_success(
      components=components,
      operation_name="create_connection",
      endpoint="/v1/graphs/{graph_id}/connections",
      graph_id=graph_id,
      user_id=current_user.id,
      metadata={
        "provider": request.provider,
        "entity_id": request.entity_id or "",
        "connection_id": connection_id,
      },
    )

    return ConnectionResponse(
      connection_id=connection["connection_id"],
      provider=connection["provider"].lower(),
      entity_id=connection.get("entity_id"),
      keeps_books=bool(connection.get("keeps_books")),
      status=connection["status"],
      created_at=connection["created_at"],
      updated_at=connection.get("updated_at"),
      last_sync=connection["metadata"].get("last_sync"),
      write_policy=connection.get("write_policy"),
      source_name=connection.get("source_name"),
      metadata=connection["metadata"],
    )

  except TimeoutError:
    record_operation_failure(
      components=components,
      operation_name="create_connection",
      endpoint="/v1/graphs/{graph_id}/connections",
      graph_id=graph_id,
      user_id=current_user.id,
      error_type="timeout",
      timeout_seconds=operation_timeout if "operation_timeout" in locals() else None,
    )

    logger.error(
      f"Connection creation timeout after {operation_timeout}s for user {current_user.id}"
    )
    raise create_error_response(
      status_code=status.HTTP_504_GATEWAY_TIMEOUT,
      detail="Connection creation timed out",
      code=ErrorCode.OPERATION_FAILED,
    )
  except HTTPException as e:
    record_operation_failure(
      components=components,
      operation_name="create_connection",
      endpoint="/v1/graphs/{graph_id}/connections",
      graph_id=graph_id,
      user_id=current_user.id,
      error_type="http_exception",
      error=e,
    )
    raise
  except ValueError as e:
    record_operation_failure(
      components=components,
      operation_name="create_connection",
      endpoint="/v1/graphs/{graph_id}/connections",
      graph_id=graph_id,
      user_id=current_user.id,
      error_type="provider_disabled",
      error_message=str(e),
      counts_toward_breaker=False,
    )

    logger.warning(f"Provider not available for connection: {e}")
    raise create_error_response(
      status_code=status.HTTP_403_FORBIDDEN,
      detail="The requested provider is not available.",
      code=ErrorCode.FORBIDDEN,
    )
  except Exception as e:
    record_operation_failure(
      components=components,
      operation_name="create_connection",
      endpoint="/v1/graphs/{graph_id}/connections",
      graph_id=graph_id,
      user_id=current_user.id,
      error_type=type(e).__name__,
      error_message=str(e),
      error=e,
    )

    logger.error("Failed to create connection", exc_info=True)
    raise create_error_response(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to create connection",
      code=ErrorCode.INTERNAL_ERROR,
    )


@router.get(
  "",
  response_model=list[ConnectionResponse],
  summary="List Connections",
  operation_id="listConnections",
  responses={**RESOURCE_ERROR_RESPONSES},
)
async def list_connections(
  graph_id: str = Path(
    ..., description="Graph database identifier", pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN
  ),
  entity_id: str | None = Query(
    None, description="Only the connections that keep this entity's books"
  ),
  provider: ProviderType | None = Query(None, description="Filter by provider type"),
  current_user: User = Depends(get_current_user_with_graph),
  db: Session = Depends(get_db_session),
  _rate_limit: None = Depends(subscription_aware_rate_limit_dependency),
) -> list[ConnectionResponse]:
  try:
    connections = await ConnectionService.list_connections(
      entity_id=entity_id or None,
      provider=provider or None,
      user_id=current_user.id,
      graph_id=graph_id,
    )

    response_connections = []
    for conn in connections:
      response_connections.append(
        ConnectionResponse(
          connection_id=conn["connection_id"],
          provider=conn["provider"].lower(),
          entity_id=conn.get("entity_id"),
          keeps_books=bool(conn.get("keeps_books")),
          status=conn["status"],
          created_at=conn["created_at"],
          updated_at=conn.get("updated_at"),
          last_sync=conn["metadata"].get("last_sync"),
          write_policy=conn.get("write_policy"),
          source_name=conn.get("source_name"),
          metadata=conn["metadata"],
        )
      )

    return response_connections

  except Exception:
    logger.error("Failed to list connections", exc_info=True)
    raise create_error_response(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to list connections",
      code=ErrorCode.INTERNAL_ERROR,
    )


@router.get(
  "/{connection_id}",
  response_model=ConnectionResponse,
  summary="Get Connection",
  operation_id="getConnection",
  responses={**RESOURCE_ERROR_RESPONSES},
)
async def get_connection(
  graph_id: str = Path(
    ..., description="Graph database identifier", pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN
  ),
  connection_id: str = Path(..., description="Unique connection identifier"),
  current_user: User = Depends(get_current_user_with_graph),
  db: Session = Depends(get_db_session),
  _rate_limit: None = Depends(subscription_aware_rate_limit_dependency),
) -> ConnectionResponse:
  try:
    connection = await ConnectionService.get_connection(
      connection_id, current_user.id, graph_id=graph_id
    )

    if not connection:
      raise create_error_response(
        status_code=status.HTTP_404_NOT_FOUND,
        detail="Connection not found",
        code=ErrorCode.NOT_FOUND,
      )

    return ConnectionResponse(
      connection_id=connection["connection_id"],
      provider=connection["provider"].lower(),
      entity_id=connection.get("entity_id"),
      keeps_books=bool(connection.get("keeps_books")),
      status=connection["status"],
      created_at=connection["created_at"],
      updated_at=connection.get("updated_at"),
      last_sync=connection["metadata"].get("last_sync"),
      write_policy=connection.get("write_policy"),
      source_name=connection.get("source_name"),
      metadata=connection["metadata"],
    )

  except HTTPException:
    raise
  except Exception:
    logger.error("Failed to get connection", exc_info=True)
    raise create_error_response(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to get connection",
      code=ErrorCode.INTERNAL_ERROR,
    )


@router.put(
  "/{connection_id}/write-policy",
  response_model=ConnectionResponse,
  summary="Set Connection Write Policy",
  operation_id="setConnectionWritePolicy",
  description=(
    "Choose how a live connection and RoboSystems share the books. "
    "'qb_authoritative', the default, makes QuickBooks the book of record: "
    "RoboSystems-originated entries (manual JEs, schedule drafts) publish "
    "to QuickBooks when executed or at close. 'shadow' keeps QuickBooks the "
    "book of record and writes nothing to it: the close posts nothing locally "
    "either, its drafts become shadowed expectations compared with what "
    "QuickBooks holds, and its gates are recorded as findings. 'native' is "
    "not a choice here: it is what severing leaves, books "
    "kept in RoboSystems with no connection to write to. This is the explicit "
    "operator opt-in for writing to your books of record."
  ),
  responses={**RESOURCE_ERROR_RESPONSES},
)
async def set_connection_write_policy(
  graph_id: str = Path(
    ..., description="Graph database identifier", pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN
  ),
  connection_id: str = Path(..., description="Unique connection identifier"),
  request: SetWritePolicyRequest = Body(...),
  current_user: User = Depends(get_current_user_with_graph),
  db: Session = Depends(get_db_session),
  _rate_limit: None = Depends(subscription_aware_rate_limit_dependency),
) -> ConnectionResponse:
  # Opting into outbound write-back is privileged: member/admin, not viewer.
  require_graph_write_role(str(current_user.id), graph_id)

  try:
    connection = await ConnectionService.set_write_policy(
      connection_id=connection_id,
      write_policy=request.write_policy,
      user_id=current_user.id,
      graph_id=graph_id,
    )

    if not connection:
      raise create_error_response(
        status_code=status.HTTP_404_NOT_FOUND,
        detail="Connection not found",
        code=ErrorCode.NOT_FOUND,
      )

    logger.info(
      "Set write_policy=%s on connection %s (graph %s)",
      request.write_policy,
      connection_id,
      graph_id,
    )

    return ConnectionResponse(
      connection_id=connection["connection_id"],
      provider=connection["provider"].lower(),
      entity_id=connection.get("entity_id"),
      keeps_books=bool(connection.get("keeps_books")),
      status=connection["status"],
      created_at=connection["created_at"],
      updated_at=connection.get("updated_at"),
      last_sync=connection["metadata"].get("last_sync"),
      write_policy=connection.get("write_policy"),
      source_name=connection.get("source_name"),
      metadata=connection["metadata"],
    )

  except HTTPException:
    raise
  except ValueError as exc:
    raise create_error_response(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail=str(exc),
      code=ErrorCode.INVALID_INPUT,
    )
  except Exception:
    logger.error("Failed to set connection write policy", exc_info=True)
    raise create_error_response(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to set connection write policy",
      code=ErrorCode.INTERNAL_ERROR,
    )


@router.post(
  "/{connection_id}/sync-report",
  response_model=ConnectionResponse,
  summary="Report an External Sync",
  operation_id="reportConnectionSync",
  description=(
    "For an external connection: the integration reports a run it just "
    "finished. The platform runs no sync for an external source, so this is "
    "how the connection's `last_sync` moves. A 'succeeded' report sets it to "
    "now; a 'failed' one records the outcome and leaves it. For an external "
    "ledger that keeps an entity's books, a period close reads `last_sync` "
    "to tell whether the books it mirrors are current. Refused (400) for a "
    "connection the platform syncs itself."
  ),
  responses={**RESOURCE_ERROR_RESPONSES},
)
async def report_connection_sync(
  graph_id: str = Path(
    ..., description="Graph database identifier", pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN
  ),
  connection_id: str = Path(..., description="Unique connection identifier"),
  request: ReportSyncRequest = Body(...),
  current_user: User = Depends(get_current_user_with_graph),
  db: Session = Depends(get_db_session),
  _rate_limit: None = Depends(subscription_aware_rate_limit_dependency),
) -> ConnectionResponse:
  # It moves what the close reads as the books' freshness: a graph write.
  require_graph_write_role(str(current_user.id), graph_id)

  try:
    connection = await report_external_sync(
      connection_id,
      graph_id,
      succeeded=request.status == "succeeded",
      counts=request.counts,
      message=request.message,
      db_session=db,
    )
  except ValueError as exc:
    raise create_error_response(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail=str(exc),
      code=ErrorCode.INVALID_INPUT,
    )
  if not connection:
    raise create_error_response(
      status_code=status.HTTP_404_NOT_FOUND,
      detail="Connection not found",
      code=ErrorCode.NOT_FOUND,
    )

  return ConnectionResponse(
    connection_id=connection["connection_id"],
    provider=connection["provider"].lower(),
    entity_id=connection.get("entity_id"),
    keeps_books=bool(connection.get("keeps_books")),
    status=connection["status"],
    created_at=connection["created_at"],
    updated_at=connection.get("updated_at"),
    last_sync=connection["metadata"].get("last_sync"),
    write_policy=connection.get("write_policy"),
    source_name=connection.get("source_name"),
    metadata=connection["metadata"],
  )


@router.delete(
  "/{connection_id}",
  response_model=SuccessResponse,
  summary="Delete Connection",
  description=(
    "Removes the connection and revokes credentials. Imported data is "
    "preserved in the graph. Requires admin role. `disposition=sever` "
    "(QuickBooks only) is the cutover to native books: the chart QuickBooks "
    "created becomes the tenant's own and QuickBooks can never resume over "
    "it; the default `disconnect` keeps the connection reconnectable."
  ),
  operation_id="deleteConnection",
  responses={**RESOURCE_ERROR_RESPONSES},
)
async def delete_connection(
  graph_id: str = Path(
    ..., description="Graph database identifier", pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN
  ),
  connection_id: str = Path(..., description="Connection identifier"),
  disposition: Literal["disconnect", "sever"] = Query(
    "disconnect",
    description=(
      "`disconnect` (default): soft-delete; a later re-OAuth to the same "
      "realm revives the connection. `sever`: the native-accounting "
      "cutover — QuickBooks only; the chart it created is stamped native-"
      "owned, write_policy drops to native, and the connection is never "
      "revived."
    ),
  ),
  current_user: User = Depends(get_current_user_with_graph),
  db: Session = Depends(get_db_session),
  _rate_limit: None = Depends(subscription_aware_rate_limit_dependency),
):
  try:
    if not GraphUser.user_has_admin_access(str(current_user.id), graph_id, db):
      raise create_error_response(
        status_code=status.HTTP_403_FORBIDDEN,
        detail="Admin access to the graph is required to delete connections",
        code=ErrorCode.FORBIDDEN,
      )

    connection = await ConnectionService.get_connection(
      connection_id, current_user.id, graph_id=graph_id
    )

    if not connection:
      raise create_error_response(
        status_code=status.HTTP_404_NOT_FOUND,
        detail="Connection not found",
        code=ErrorCode.NOT_FOUND,
      )

    provider = connection["provider"].lower()

    # No sync may run beside the cleanup, nor start before the row is gone:
    # it would write back what the cleanup removes.
    try:
      with sync_fence(connection_id):
        # Sever first: stamping the chart is the one step that must not be lost
        # if a later step fails. Nothing below it is destructive to the books.
        elements_severed: int | None = None
        if disposition == "sever":
          try:
            severed = await ConnectionService.sever_connection(
              connection_id, current_user.id, graph_id
            )
          except SeverNotSupportedError as exc:
            raise create_error_response(
              status_code=status.HTTP_400_BAD_REQUEST,
              detail=str(exc),
              code=ErrorCode.INVALID_INPUT,
            )
          elements_severed = int(severed["elements_severed"])
          SecurityAuditLogger.log_security_event(
            event_type=SecurityEventType.CONNECTION_SEVERED,
            user_id=str(current_user.id),
            endpoint="/v1/graphs/{graph_id}/connections/{connection_id}",
            details={
              "graph_id": graph_id,
              "connection_id": connection_id,
              "provider": provider,
              "elements_severed": elements_severed,
            },
            risk_level="medium",
          )

        # Provider cleanup (e.g. revoking OAuth tokens) before deletion.
        try:
          provider_registry.get_provider(provider)
          await provider_registry.cleanup_connection(provider, connection, graph_id)
        except ValueError:
          # Provider disabled — skip cleanup, still allow deletion
          logger.warning(
            "Provider %s disabled, skipping cleanup for connection %s",
            provider,
            connection_id,
          )

        success = await ConnectionService.delete_connection(
          connection_id, current_user.id, graph_id
        )

        if not success:
          raise create_error_response(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to delete connection",
            code=ErrorCode.INTERNAL_ERROR,
          )
    except SyncInProgressError:
      raise create_error_response(
        status_code=status.HTTP_409_CONFLICT,
        detail=(
          "A sync is running for this connection. Disconnect it once the sync finishes."
        ),
        code=ErrorCode.OPERATION_FAILED,
      )
    except RowLockedError:
      raise create_error_response(
        status_code=status.HTTP_409_CONFLICT,
        detail=("The feed's lines are being written. Disconnect again in a moment."),
        code=ErrorCode.OPERATION_FAILED,
      )

    logger.info(f"Connection {connection_id} deleted successfully")

    return SuccessResponse(
      success=True,
      message=f"Connection {connection_id} deleted successfully",
      data={
        "connection_id": connection_id,
        "provider": provider,
        "disposition": disposition,
        "elements_severed": elements_severed,
      },
    )

  except HTTPException:
    raise
  except ValueError as e:
    logger.warning(f"Provider not available for connection cleanup: {e}")
    raise create_error_response(
      status_code=status.HTTP_403_FORBIDDEN,
      detail="The requested provider is not available.",
      code=ErrorCode.FORBIDDEN,
    )
  except Exception as e:
    logger.error(f"Failed to delete connection {connection_id}: {e}", exc_info=True)
    raise create_error_response(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to delete connection.",
      code=ErrorCode.INTERNAL_ERROR,
    )
