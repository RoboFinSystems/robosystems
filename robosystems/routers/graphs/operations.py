"""Graph lifecycle operations — CQRS command surface at
``POST /v1/graphs/{graph_id}/operations/{op_name}``.

All handlers return ``OperationEnvelope`` with idempotency + audit. Sync
operations use ``execute_operation``; async ones use ``wrap_pending`` +
``log_operation_audit`` directly.
"""

from __future__ import annotations

from fastapi import (
  APIRouter,
  Depends,
  Header,
  HTTPException,
  Path,
  status,
)
from sqlalchemy.orm import Session

from robosystems.database import get_async_db_session
from robosystems.logger import get_logger
from robosystems.middleware.auth.dependencies import (
  get_current_user_with_graph,
  require_graph_write_role,
)
from robosystems.middleware.graph.types import GRAPH_OR_SUBGRAPH_ID_PATTERN
from robosystems.middleware.operations import (
  IdempotencyCache,
  IdempotencyKeyConflictError,
  OperationContext,
  OperationEnvelope,
  execute_operation,
  fingerprint_body,
  generate_operation_id,
  get_idempotency_cache,
  idempotent_dispatch,
  log_operation_audit,
  wrap_completed,
  wrap_pending,
)
from robosystems.middleware.otel.metrics import endpoint_metrics_decorator
from robosystems.middleware.rate_limits import subscription_aware_rate_limit_dependency
from robosystems.models.api.common import OPERATION_ERROR_RESPONSES
from robosystems.models.api.graphs.backups import BackupCreateRequest
from robosystems.models.api.graphs.operations import (
  ChangeTierOp,
  DeleteGraphOp,
  DeleteSubgraphOp,
  GraphMetadataResult,
  MaterializeOp,
  UpdateGraphMetadataOp,
)
from robosystems.models.api.graphs.subgraphs import CreateSubgraphRequest
from robosystems.models.core import User

logger = get_logger(__name__)

router = APIRouter()

_OP_TAG = "Graph Operations"
_RATE_LIMIT = Depends(subscription_aware_rate_limit_dependency)
_GRAPH_OPS_PATH = "/v1/graphs/{graph_id}/operations"
_AUDIT_EVENT = "graph.operation"

# Surfaces refused on subgraphs. A subgraph is written to directly (raw Cypher,
# schema extension); staging rebuilds the database into a `-wip` copy and swaps
# it over the active one, which would silently discard those direct writes.
_SUBGRAPH_NO_STAGING = (
  "The file staging pipeline is not available on subgraphs. Staging rebuilds "
  "the database and swaps it into place, which would discard the direct writes "
  "a subgraph exists for. Upload to the parent graph, or load the subgraph "
  "with create-subgraph-import and run-subgraph-import, which append to its tables."
)

_SUBGRAPH_NO_DOCUMENT_FILES = (
  "Document files are not available on subgraphs. A subgraph keeps no ledger, "
  "so there is no balance for a file to evidence; upload to the parent graph."
)

# A subgraph is cheap and disposable, and what is written to it is deleted with
# it. A document or a memory stored there would be lost with the subgraph and
# is not visible from the parent, so both are kept on the parent.
_SUBGRAPH_NO_DOCUMENTS = (
  "Documents cannot be written on subgraphs. A subgraph is deleted with "
  "everything stored on it, and its documents are not visible from the parent; "
  "store the document on the parent graph."
)

_SUBGRAPH_NO_MEMORY = (
  "Semantic memory is not available on subgraphs. Store memories on the parent "
  "graph, or keep the data in the subgraph itself as nodes."
)


def _block_subgraph(graph_id: str, detail: str) -> None:
  """Refuse a surface that a subgraph must not have.

  Distinct from `_block_shared_repo`, which is about ownership — this is about
  two write models that cannot share one database.
  """
  from robosystems.middleware.graph.utils import is_subgraph

  if is_subgraph(graph_id):
    raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=detail)


def _ctx(
  *,
  graph_id: str,
  user_id: str,
  op: str,
  idempotency_key: str | None,
  body: object,
) -> OperationContext:
  return OperationContext(
    domain="graph",
    operation_name=op,
    graph_id=graph_id,
    user_id=user_id,
    idempotency_key=idempotency_key,
    body_fingerprint=fingerprint_body(body),
  )


async def _dispatch(ctx, runner, cache, on_fresh_success=None):
  try:
    return await execute_operation(
      ctx, runner, idempotency_cache=cache, on_fresh_success=on_fresh_success
    )
  except IdempotencyKeyConflictError as exc:
    raise HTTPException(status_code=409, detail=str(exc))


@router.post(
  "/update-graph-metadata",
  response_model=OperationEnvelope[GraphMetadataResult],
  operation_id="updateGraphMetadata",
  summary="Update Graph Metadata",
  description=(
    "Edit the graph's platform-level label: display name, description, and "
    'tags. Partial — only supplied (non-null) fields change; pass `""` to '
    "clear the description and `[]` to clear the tags. Requires admin on the "
    "graph. This is not the entity name that appears on financial statements "
    "— change that through the roboledger `update-entity` operation."
  ),
  tags=[_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/update-graph-metadata",
  method="POST",
  business_event_type="graph_update_metadata",
)
async def update_graph_metadata_op(
  body: UpdateGraphMetadataOp,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
  db: Session = Depends(get_async_db_session),
) -> OperationEnvelope:
  from robosystems.operations.graph.commands.metadata import update_graph_metadata_cmd

  ctx = _ctx(
    graph_id=graph_id,
    user_id=str(user.id),
    op="update-graph-metadata",
    idempotency_key=idempotency_key,
    body=body,
  )

  def _runner():
    if body.graph_name is None and body.description is None and body.tags is None:
      raise HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST,
        detail="No fields provided for update.",
      )
    return update_graph_metadata_cmd(
      graph_id,
      graph_name=body.graph_name,
      description=body.description,
      tags=body.tags,
      user_id=str(user.id),
      db=db,
    )

  return await _dispatch(ctx, _runner, cache)


@router.post(
  "/change-tier",
  response_model=OperationEnvelope,
  status_code=status.HTTP_202_ACCEPTED,
  operation_id="changeTier",
  summary="Change Tier",
  description="Async EBS migration (3-5 min). Valid tiers: `ladybug-standard`, `ladybug-large`, `ladybug-xlarge`.",
  tags=[_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/change-tier",
  method="POST",
  business_event_type="graph_change_tier",
)
async def change_tier_op(
  body: ChangeTierOp,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
  db: Session = Depends(get_async_db_session),
) -> OperationEnvelope:
  from robosystems.config.shared_repositories import is_shared_repository_or_subgraph
  from robosystems.operations.graph.commands.tier import (
    change_graph_tier_cmd,
    require_org_owner,
  )

  # Shared repos have no user-owned subscription; reject up front so the error
  # names the real reason rather than "subscription not found".
  if is_shared_repository_or_subgraph(graph_id):
    raise HTTPException(
      status_code=status.HTTP_403_FORBIDDEN,
      detail=(f"Tier changes are not allowed on shared repository '{graph_id}'."),
    )

  op_name = "change-tier"
  user_id = str(user.id)
  body_fp = fingerprint_body(body)

  require_org_owner(user, db)

  async with idempotent_dispatch(
    cache, user_id, graph_id, op_name, idempotency_key, body_fp
  ) as idem:
    if idem.replay is not None:
      return idem.replay

    operation_id = await change_graph_tier_cmd(graph_id, body.new_tier, user, db)

    envelope = wrap_pending(
      op_name,
      operation_id=operation_id,
      partial_result={
        "new_tier": body.new_tier,
      },
      created_by=user_id,
    )

    await idem.record(envelope)

    log_operation_audit(
      operation_name=op_name,
      operation_id=operation_id,
      user_id=user_id,
      graph_id=graph_id,
      duration_ms=0.0,
      status="pending",
      idempotency_key=idempotency_key,
      event=_AUDIT_EVENT,
    )
    return envelope


@router.post(
  "/materialize",
  response_model=OperationEnvelope,
  status_code=status.HTTP_202_ACCEPTED,
  operation_id="materialize",
  summary="Materialize Graph",
  description="Rebuilds LadybugDB from staging tables (file uploads) or extensions OLTP data. Set `dry_run=true` to preview without changes.",
  tags=[_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/materialize",
  method="POST",
  business_event_type="graph_materialize",
)
async def materialize_op(
  body: MaterializeOp,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
  db: Session = Depends(get_async_db_session),
) -> OperationEnvelope:
  from robosystems.operations.graph.commands.materialize import materialize_cmd

  op_name = "materialize"
  user_id = str(user.id)

  _block_subgraph(graph_id, _SUBGRAPH_NO_STAGING)

  # `get_current_user_with_graph` proves graph membership only; a read-only
  # `viewer` would otherwise reach this write. Enforce member/admin, fail-closed.
  require_graph_write_role(user_id, graph_id)

  body_fp = fingerprint_body(body)

  async with idempotent_dispatch(
    cache, user_id, graph_id, op_name, idempotency_key, body_fp
  ) as idem:
    if idem.replay is not None:
      return idem.replay

    result = await materialize_cmd(graph_id, body, user, db)

    if body.dry_run:
      envelope = wrap_completed(op_name, result=result, created_by=user_id)
    else:
      operation_id = (
        result.get("operation_id", generate_operation_id())
        if isinstance(result, dict)
        else result.operation_id
      )
      envelope = wrap_pending(
        op_name,
        operation_id=operation_id,
        partial_result=result
        if isinstance(result, dict)
        else result.model_dump(mode="json"),
        created_by=user_id,
      )

    await idem.record(envelope)

    log_operation_audit(
      operation_name=op_name,
      operation_id=envelope.operation_id,
      user_id=user_id,
      graph_id=graph_id,
      duration_ms=0.0,
      status=envelope.status,
      idempotency_key=idempotency_key,
      event=_AUDIT_EVENT,
    )
    return envelope


def _reserve_backup_slot(
  *,
  graph_id: str,
  user_id: str,
  max_per_day: int | None,
  backup_tier: str,
  retention_days: int,
  db: Session,
) -> str:
  """Take a slot against the graph's daily backup quota, returning its row id.

  The row is inserted here (and adopted by the job) so concurrent requests
  can't all pass on the same count; locking the graph row serializes count +
  insert per graph. Raises 429 when the allowance is spent; a negative limit
  means unlimited.
  """
  from datetime import UTC, datetime, timedelta

  from sqlalchemy import select

  from robosystems.models.core import BackupInitiator, Graph, GraphBackup

  if max_per_day is not None and max_per_day >= 0:
    db.execute(select(Graph).where(Graph.graph_id == graph_id).with_for_update())

    taken_today = GraphBackup.count_user_initiated_today(graph_id, db)
    if taken_today >= max_per_day:
      raise HTTPException(
        status_code=status.HTTP_429_TOO_MANY_REQUESTS,
        detail=(
          f"Daily backup limit reached for this graph "
          f"({taken_today}/{max_per_day} on the {backup_tier} tier). "
          f"Scheduled backups do not count against this limit."
        ),
      )

  reservation = GraphBackup.create(
    graph_id=graph_id,
    database_name=graph_id,
    backup_type="full",
    initiated_by=BackupInitiator.USER.value,
    s3_bucket="",
    s3_key="",
    session=db,
    created_by_user_id=user_id,
    expires_at=datetime.now(UTC) + timedelta(days=retention_days),
  )
  return str(reservation.id)


def _release_backup_slot(backup_id: str, db: Session) -> None:
  """Fail a reservation whose job never got enqueued, freeing the slot."""
  from robosystems.models.core import GraphBackup

  try:
    reservation = GraphBackup.get_by_id(backup_id, db)
    if reservation is not None:
      reservation.fail_backup(db, "Backup job could not be enqueued")
  except Exception as e:
    logger.error(f"Could not release backup reservation {backup_id}: {e}")


@router.post(
  "/create-backup",
  response_model=OperationEnvelope,
  status_code=status.HTTP_202_ACCEPTED,
  operation_id="createBackup",
  summary="Create Backup",
  description="Not allowed on shared repositories. Only `full_dump` format supported. Retention capped at tier maximum. Monitor progress via SSE at `/v1/operations/{operation_id}/stream`.",
  tags=[_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/create-backup",
  method="POST",
  business_event_type="graph_create_backup",
)
async def create_backup_op(
  body: BackupCreateRequest,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
  db: Session = Depends(get_async_db_session),
) -> OperationEnvelope:
  from robosystems.config import env
  from robosystems.config.graph_tier import GraphTierConfig
  from robosystems.config.shared_repositories import is_shared_repository_or_subgraph
  from robosystems.middleware.sse import build_graph_job_config
  from robosystems.models.core import Graph
  from robosystems.routers.graphs.backups.utils import verify_admin_access
  from robosystems.worker.client import enqueue_task

  op_name = "create-backup"
  user_id = str(user.id)
  body_fp = fingerprint_body(body)

  verify_admin_access(user, graph_id, db)

  async with idempotent_dispatch(
    cache, user_id, graph_id, op_name, idempotency_key, body_fp
  ) as idem:
    if idem.replay is not None:
      return idem.replay

    if is_shared_repository_or_subgraph(graph_id):
      raise HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail=f"Creating backups is not allowed on shared repository '{graph_id}'.",
      )

    if not env.BACKUP_CREATION_ENABLED:
      raise HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail="Backup creation is currently disabled.",
      )

    from robosystems.middleware.billing.enforcement import require_graph_access

    require_graph_access(graph_id, db, export=True)

    if body.backup_format != "full_dump":
      raise HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST,
        detail="Only 'full_dump' backup format is currently supported",
      )

    # Unconditional clamp to the tier's retention cap (smallest tier when
    # unresolvable): an uncapped value would be destroyed by the 90-day S3
    # lifecycle rule, leaving a COMPLETED record pointing at a deleted object.
    graph_record = Graph.get_by_id(graph_id, db)
    backup_tier = (
      str(graph_record.graph_tier)
      if graph_record and graph_record.graph_tier
      else "ladybug-standard"
    )
    backup_limits = GraphTierConfig.get_backup_limits(backup_tier)
    tier_max = backup_limits.get("backup_retention_days", 7)
    effective_retention_days = min(body.retention_days, tier_max)

    # Same fail-small posture: an unresolvable tier gets the smallest
    # allowance. A negative limit means unlimited.
    max_per_day = backup_limits.get("max_backups_per_day", 2)
    reservation_id = _reserve_backup_slot(
      graph_id=graph_id,
      user_id=user_id,
      max_per_day=max_per_day,
      backup_tier=backup_tier,
      retention_days=effective_retention_days,
      db=db,
    )

    run_config = build_graph_job_config(
      "backup_graph_job",
      graph_id=graph_id,
      user_id=user_id,
      backup_type="full",
      backup_format=body.backup_format,
      retention_days=effective_retention_days,
      compression=True,
      initiated_by="user",
      backup_id=reservation_id,
    )

    try:
      response = await enqueue_task(
        task_type="dagster_job_monitor",
        graph_id=graph_id,
        user_id=user_id,
        params={"job_name": "backup_graph_job", "run_config": run_config},
      )
    except Exception:
      # Free the quota slot; FAILED rows are excluded from the count.
      _release_backup_slot(reservation_id, db)
      raise
    operation_id = response["operation_id"]

    envelope = wrap_pending(
      op_name,
      operation_id=operation_id,
      partial_result={
        "status": "accepted",
        "message": (
          "Backup creation started"
          if effective_retention_days == body.retention_days
          else (
            f"Backup creation started (retention capped to "
            f"{effective_retention_days} days, the {backup_tier} maximum)"
          )
        ),
        "retention_days": effective_retention_days,
        "monitoring": {
          "sse_endpoint": f"/v1/operations/{operation_id}/stream",
        },
      },
      created_by=user_id,
    )

    await idem.record(envelope)

    log_operation_audit(
      operation_name=op_name,
      operation_id=operation_id,
      user_id=user_id,
      graph_id=graph_id,
      duration_ms=0.0,
      status="pending",
      idempotency_key=idempotency_key,
      event=_AUDIT_EVENT,
    )
    return envelope


@router.post(
  "/create-subgraph",
  response_model=OperationEnvelope,
  operation_id="createSubgraph",
  summary="Create Subgraph",
  description="Set `fork_parent=true` to clone parent graph data into the new subgraph (async, returns a pending `OperationEnvelope`). Without `fork_parent`, creates an empty subgraph synchronously.",
  tags=[_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/create-subgraph",
  method="POST",
  business_event_type="graph_create_subgraph",
)
async def create_subgraph_op(
  body: CreateSubgraphRequest,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
  db: Session = Depends(get_async_db_session),
) -> OperationEnvelope:
  from robosystems.routers.graphs.subgraphs.main import create_subgraph

  op_name = "create-subgraph"
  user_id = str(user.id)

  # `get_current_user_with_graph` proves graph membership only; a read-only
  # `viewer` would otherwise reach this write. Enforce member/admin, fail-closed.
  require_graph_write_role(user_id, graph_id)

  if body.fork_parent:
    # Async path: enqueue a worker task and return a pending envelope.
    async with idempotent_dispatch(
      cache, user_id, graph_id, op_name, idempotency_key, fingerprint_body(body)
    ) as idem:
      if idem.replay is not None:
        return idem.replay

      result = await create_subgraph(
        request=body, graph_id=graph_id, current_user=user, db=db
      )
      operation_id = (
        result.get("operation_id", generate_operation_id())
        if isinstance(result, dict)
        else generate_operation_id()
      )

      envelope = wrap_pending(
        op_name,
        operation_id=operation_id,
        partial_result=result,
        created_by=user_id,
      )
      await idem.record(envelope)
      log_operation_audit(
        operation_name=op_name,
        operation_id=envelope.operation_id,
        user_id=user_id,
        graph_id=graph_id,
        duration_ms=0.0,
        status="pending",
        idempotency_key=idempotency_key,
        event=_AUDIT_EVENT,
      )
      return envelope

  ctx = _ctx(
    graph_id=graph_id,
    user_id=user_id,
    op=op_name,
    idempotency_key=idempotency_key,
    body=body,
  )

  async def _runner():
    result = await create_subgraph(
      request=body, graph_id=graph_id, current_user=user, db=db
    )
    return result

  return await _dispatch(ctx, _runner, cache)


@router.post(
  "/delete-subgraph",
  response_model=OperationEnvelope,
  operation_id="deleteSubgraph",
  summary="Delete Subgraph",
  description="Set `backup_first=true` to create a safety backup before deletion. Requires admin role on the parent graph.",
  tags=[_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/delete-subgraph",
  method="POST",
  business_event_type="graph_delete_subgraph",
)
async def delete_subgraph_op(
  body: DeleteSubgraphOp,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
  db: Session = Depends(get_async_db_session),
) -> OperationEnvelope:
  from robosystems.config.shared_repositories import is_shared_repository_or_subgraph
  from robosystems.models.core.graph.graph_user import GraphUser
  from robosystems.routers.graphs.subgraphs.utils import (
    get_subgraph_by_name,
    get_subgraph_service,
  )
  from robosystems.security import SecurityAuditLogger, SecurityEventType

  # The admin-role check below would block this too; kept explicit so a change
  # to repo access grants can't silently expose it.
  if is_shared_repository_or_subgraph(graph_id):
    raise HTTPException(
      status_code=status.HTTP_403_FORBIDDEN,
      detail=(f"Deleting subgraphs is not allowed on shared repository '{graph_id}'."),
    )

  ctx = _ctx(
    graph_id=graph_id,
    user_id=str(user.id),
    op="delete-subgraph",
    idempotency_key=idempotency_key,
    body=body,
  )

  async def _runner():
    subgraph = get_subgraph_by_name(graph_id, body.subgraph_name, db, user)

    if not GraphUser.user_has_admin_access(user.id, subgraph.parent_graph_id or "", db):
      raise HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail="Admin access to parent graph required to delete subgraphs",
      )

    subgraph_id = subgraph.graph_id
    from robosystems.middleware.billing.enforcement import require_graph_access

    require_graph_access(subgraph_id, db, require_write=True)
    subgraph_service = get_subgraph_service()
    deletion_result = await subgraph_service.delete_subgraph_database(
      subgraph_id=subgraph_id, force=body.force, create_backup=body.backup_first
    )
    backup_location = deletion_result.get("backup_location")

    from robosystems.config import env
    from robosystems.operations.graph.deprovision_service import (
      GraphDeprovisionService,
    )

    await GraphDeprovisionService(env.STACK_ENVIRONMENT).release_subgraph_records(
      subgraph_id, db
    )
    subgraph.delete(db)

    SecurityAuditLogger.log_security_event(
      event_type=SecurityEventType.SUBGRAPH_DELETED,
      details={
        "action": "subgraph_deleted",
        "subgraph_id": subgraph_id,
        "parent_graph_id": subgraph.parent_graph_id,
        "user_id": user.id,
        "forced": body.force,
        # Whether the pre-delete backup was actually taken, not whether asked.
        "backup_created": bool(deletion_result.get("backup_created")),
        "backup_id": deletion_result.get("backup_id"),
      },
      risk_level="medium",
    )

    return {
      "graph_id": subgraph_id,
      "status": "deleted",
      "backup_created": bool(deletion_result.get("backup_created")),
      "backup_location": backup_location,
      "backup_id": deletion_result.get("backup_id"),
    }

  return await _dispatch(ctx, _runner, cache)


@router.post(
  "/delete-graph",
  response_model=OperationEnvelope,
  status_code=status.HTTP_202_ACCEPTED,
  operation_id="deleteGraph",
  summary="Delete Graph",
  description=(
    "Permanently destroys a user graph and cancels its subscription. Two "
    "modes via the `at_period_end` body flag: omit it (or pass `false`) to "
    "tear down immediately (~10 min); pass `true` to keep the graph usable "
    "through the current billing period and tear it down at the period "
    "boundary via the existing suspend → deprovision pipeline. An immediate "
    "delete credits the unused part of the billed period; it is not refunded. "
    "A period buys time and AI credits, so the credit is the smaller unused "
    "share of the two: credits used ahead of the time elapsed reduce it. "
    "On a card-billed plan the credit lands on the organization's account "
    "balance at once and is applied to its next invoice, so a graph created "
    "right after is charged the difference; on an invoiced plan it is a "
    "credit line on that period's invoice, or a separate credit invoice if "
    "that one is already paid. Requires "
    "`confirm` to equal the URL `graph_id`. Caller must be both org owner "
    "(billing authority) and admin on the graph (operational authority). "
    "Not allowed on shared repositories."
  ),
  tags=[_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/delete-graph",
  method="POST",
  business_event_type="graph_delete_graph",
)
async def delete_graph_op(
  body: DeleteGraphOp,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
  db: Session = Depends(get_async_db_session),
) -> OperationEnvelope:
  from robosystems.config.shared_repositories import is_shared_repository_or_subgraph
  from robosystems.models.core import OrgRole, OrgUser
  from robosystems.models.core.billing import (
    BillingAuditLog,
    BillingEventType,
    BillingSubscription,
    SubscriptionStatus,
  )
  from robosystems.models.core.graph import Graph, GraphStatus
  from robosystems.models.core.graph.graph_user import GraphUser
  from robosystems.operations.billing.invoice_credits import (
    apply_unused_time_credit,
    plan_credit_clawback,
    snapshot_credit_consumption,
  )
  from robosystems.operations.providers.payment_provider import get_payment_provider
  from robosystems.security import SecurityAuditLogger, SecurityEventType

  if is_shared_repository_or_subgraph(graph_id):
    raise HTTPException(
      status_code=status.HTTP_403_FORBIDDEN,
      detail=f"Deleting a shared repository '{graph_id}' is not allowed.",
    )

  if body.confirm != graph_id:
    raise HTTPException(
      status_code=status.HTTP_400_BAD_REQUEST,
      detail=(
        "`confirm` must equal the graph_id in the URL to authorize permanent deletion."
      ),
    )

  ctx = _ctx(
    graph_id=graph_id,
    user_id=str(user.id),
    op="delete-graph",
    idempotency_key=idempotency_key,
    body=body,
  )

  async def _runner():
    if not GraphUser.user_has_admin_access(user.id, graph_id, db):
      raise HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail="Admin access to the graph required to delete it.",
      )

    subscription = BillingSubscription.get_by_resource(
      resource_type="graph", resource_id=graph_id, session=db
    )
    if not subscription:
      raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND,
        detail=f"No active subscription found for graph {graph_id}.",
      )

    # A billing event: require org owner, as every other cancel path does.
    # Graph admin alone is operational authority only.
    org_user = OrgUser.get_by_org_and_user(subscription.org_id, user.id, db)
    if not org_user or org_user.role != OrgRole.OWNER:
      raise HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail="Only organization owners can delete a graph.",
      )

    if subscription.status in ("canceled", "canceling"):
      raise HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST,
        detail="Subscription is already canceled — graph teardown is in progress.",
      )

    if subscription.status == "upgrading":
      raise HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST,
        detail=(
          "Cannot delete graph during tier upgrade. Wait for upgrade to "
          "complete and retry."
        ),
      )

    # Only active subs reliably have `current_period_end`; without it
    # `ends_at` stays None and the deprovision sensor skips the graph forever.
    if body.at_period_end and subscription.status != SubscriptionStatus.ACTIVE.value:
      raise HTTPException(
        status_code=status.HTTP_400_BAD_REQUEST,
        detail=(
          f"Cannot defer teardown to period end: subscription is "
          f"'{subscription.status}', not 'active'. Retry without "
          "`at_period_end=true` to delete immediately."
        ),
      )

    immediate = not body.at_period_end
    # An immediate delete credits the unused period to the customer's balance
    # (never a refund). Only an active sub has a paid period to credit: a
    # past_due one would be credited for time it never paid for.
    credit_unused_time = (
      immediate
      and bool(subscription.stripe_subscription_id)
      and subscription.status == SubscriptionStatus.ACTIVE.value
    )
    # The period bought time and AI credits; the credit refunds the smaller
    # unused share. Read the pool now, before teardown deletes it.
    consumption = None
    if immediate and subscription.status == SubscriptionStatus.ACTIVE.value:
      consumption = plan_credit_clawback(subscription, db)

    if subscription.stripe_subscription_id:
      try:
        provider = get_payment_provider("stripe")
        if immediate:
          provider.cancel_subscription(
            subscription.stripe_subscription_id,
            credit_unused_time=credit_unused_time,
            clawback_cents=consumption.clawback_cents if consumption else 0,
            clawback_description=consumption.description if consumption else None,
          )
        else:
          provider.stripe.Subscription.modify(
            subscription.stripe_subscription_id,
            cancel_at_period_end=True,
          )
      except Exception as exc:
        # Fail closed: cancelling locally while Stripe still bills would end
        # access while charges continue, and nothing replays the provider
        # cancel. Same contract as the repository cancel path (502, local
        # state untouched); the customer retries.
        logger.error(
          f"Failed to cancel Stripe subscription "
          f"{subscription.stripe_subscription_id} during delete-graph "
          f"for {graph_id}: {exc}",
          extra={
            "graph_id": graph_id,
            "subscription_id": subscription.id,
            "at_period_end": body.at_period_end,
          },
          exc_info=True,
        )
        SecurityAuditLogger.log_security_event(
          event_type=SecurityEventType.OPERATION_FAILED,
          details={
            "action": "stripe_cancel_failed_during_delete_graph",
            "graph_id": graph_id,
            "subscription_id": subscription.id,
            "at_period_end": body.at_period_end,
            "error": str(exc),
            "local_state": "unchanged",
          },
          risk_level="medium",
        )
        raise HTTPException(
          status_code=status.HTTP_502_BAD_GATEWAY,
          detail=(
            "The payment provider could not cancel this graph's subscription, "
            "so nothing was changed. Retry in a moment; if it persists, contact "
            "support before deleting the graph."
          ),
        )

    # Kept on the row so a later pass (the admin backfill) reaches the same
    # credit after the pool is gone. Written only once Stripe has canceled, so
    # a 502 above leaves the row untouched.
    if consumption is not None:
      snapshot_credit_consumption(subscription, consumption)
    subscription.cancel(db, immediate=immediate)

    mode = "immediate" if immediate else "period_end"
    BillingAuditLog.log_event(
      session=db,
      event_type=BillingEventType.SUBSCRIPTION_CANCELED,
      description=(
        f"Subscription {subscription.id} canceled via delete-graph op "
        f"for {graph_id} ({mode})"
      ),
      actor_type="user",
      actor_user_id=str(user.id),
      org_id=subscription.org_id,
      subscription_id=subscription.id,
      event_data={
        "immediate": immediate,
        "credited_unused_time": credit_unused_time,
        "credits_consumed_fraction": (
          consumption.consumed_fraction if consumption else None
        ),
        "clawback_cents": consumption.clawback_cents if consumption else 0,
        "via": "graph_ops.delete_graph",
        "resource_type": "graph",
        "resource_id": graph_id,
      },
    )

    # The invoice-billed twin of the Stripe credit above. The cancel is
    # committed and irreversible by now, so a failure here must not fail the
    # delete: it is logged, and the backfill picks the subscription up later.
    if immediate and not subscription.stripe_subscription_id:
      try:
        apply_unused_time_credit(
          subscription, db, actor_type="user", actor_user_id=str(user.id)
        )
      except Exception as exc:
        db.rollback()
        logger.error(
          f"Failed to credit unused time on {subscription.id} during "
          f"delete-graph for {graph_id}: {exc}",
          extra={"graph_id": graph_id, "subscription_id": subscription.id},
          exc_info=True,
        )

    SecurityAuditLogger.log_security_event(
      event_type=SecurityEventType.GRAPH_DELETED,
      details={
        "action": "graph_delete_requested",
        "graph_id": graph_id,
        "user_id": str(user.id),
        "subscription_id": subscription.id,
        "at_period_end": body.at_period_end,
      },
      risk_level="medium",
    )

    if immediate:
      # Suspend now rather than waiting for expired_graph_subscription_sensor:
      # Graph.status is reconciled on a 300s tick, so until then a graph that
      # is irreversibly gone still reports active and answers queries. The
      # sensor remains the backstop (period-end expiry, payment failures,
      # provider-originated cancels, a run that dies before this write) and
      # stops matching once status leaves ACTIVE. Guarded on ACTIVE because
      # transition_status rejects suspended -> suspended.
      graph_row = Graph.get_by_id(graph_id, db)
      if graph_row and graph_row.status == GraphStatus.ACTIVE.value:
        graph_row.transition_status(GraphStatus.SUSPENDED, db)

      return {
        "graph_id": graph_id,
        "subscription_id": subscription.id,
        "status": "deprovisioning_queued",
        "message": (
          "Subscription canceled. Deprovisioning is queued and typically "
          "completes within ~10 minutes. Poll graph status to verify."
        ),
      }

    return {
      "graph_id": graph_id,
      "subscription_id": subscription.id,
      "status": "scheduled_for_deprovision",
      "ends_at": subscription.ends_at.isoformat() if subscription.ends_at else None,
      "message": (
        "Subscription canceled at period end. Graph remains usable until "
        "the period closes, then transitions through suspend → deprovision."
      ),
    }

  return await _dispatch(ctx, _runner, cache)
