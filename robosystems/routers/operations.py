"""Unified operations endpoint for Server-Sent Events monitoring."""

from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request
from fastapi import status as http_status
from sse_starlette.sse import EventSourceResponse

from robosystems.logger import logger
from robosystems.middleware.auth.dependencies import (
  get_current_user,
  get_current_user_sse,
)
from robosystems.middleware.otel.metrics import (
  endpoint_metrics_decorator,
  get_endpoint_metrics,
)
from robosystems.middleware.rate_limits import (
  sse_connection_rate_limit_dependency,
  subscription_aware_rate_limit_dependency,
)
from robosystems.middleware.sse.event_storage import OperationStatus, get_event_storage
from robosystems.middleware.sse.operation_manager import get_operation_manager
from robosystems.middleware.sse.streaming import create_sse_response_starlette
from robosystems.models.api.common import RESOURCE_ERROR_RESPONSES
from robosystems.models.api.operations import OperationResumeRequest
from robosystems.models.core import User
from robosystems.worker.client import (
  get_queue_position,
  paused_task_is_sealed,
  requeue_task,
)

OPERATION_ID_PATTERN = (
  "^(op_[0-9A-Z]{26}|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})$"
)

router = APIRouter()


@router.get(
  "/operations/{operation_id}/stream",
  summary="Stream Operation Events",
  description="Server-Sent Events stream for real-time operation progress. Use `from_sequence` to replay missed events on reconnect. Max 5 concurrent SSE connections per user. Consumes no credits.",
  operation_id="streamOperationEvents",
  responses={
    200: {"description": "SSE stream — Content-Type: text/event-stream"},
    **RESOURCE_ERROR_RESPONSES,
  },
)
@endpoint_metrics_decorator(
  "/v1/operations/{operation_id}/stream",
  business_event_type="operation_stream_connected",
)
async def stream_operation_events(
  operation_id: str = Path(
    ...,
    description="Operation identifier from initial submission",
    pattern="^(op_[0-9A-Z]{26}|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})$",
  ),
  from_sequence: int = Query(
    0,
    description=(
      "Replay stored events from this sequence number, then stream live ones. "
      "A running operation replays nothing at 0 (live events only); a settled "
      "one replays its history from here (0 = all) and closes."
    ),
    ge=0,
  ),
  current_user: User = Depends(get_current_user_sse),
  # FastAPI injects the request by its type; an Optional annotation would
  # turn it into a query parameter.
  request: Request = None,  # pyright: ignore[reportArgumentType]
  _rate_limit: None = Depends(sse_connection_rate_limit_dependency),
) -> EventSourceResponse:
  try:
    event_storage = get_event_storage()
    metadata = await event_storage.get_operation_metadata(operation_id)

    if not metadata:
      metrics_instance = get_endpoint_metrics()
      metrics_instance.record_business_event(
        endpoint="/v1/operations/{operation_id}/stream",
        method="GET",
        event_type="operation_not_found",
        event_data={
          "operation_id": operation_id,
          "from_sequence": from_sequence,
        },
        user_id=current_user.id,
      )

      raise HTTPException(
        status_code=http_status.HTTP_404_NOT_FOUND,
        detail="Operation not found. It may have expired or been cancelled.",
      )

    if metadata.user_id != current_user.id:
      metrics_instance = get_endpoint_metrics()
      metrics_instance.record_business_event(
        endpoint="/v1/operations/{operation_id}/stream",
        method="GET",
        event_type="operation_access_denied",
        event_data={
          "operation_id": operation_id,
          "operation_user_id": metadata.user_id,
          "requesting_user_id": current_user.id,
        },
        user_id=current_user.id,
      )

      raise HTTPException(
        status_code=http_status.HTTP_403_FORBIDDEN,
        detail="Access denied to operation.",
      )

    metrics_instance = get_endpoint_metrics()
    metrics_instance.record_business_event(
      endpoint="/v1/operations/{operation_id}/stream",
      method="GET",
      event_type="operation_stream_connected_details",
      event_data={
        "operation_id": operation_id,
        "operation_type": metadata.operation_type,
        "operation_status": metadata.status,
        "graph_id": metadata.graph_id,
        "from_sequence": from_sequence,
      },
      user_id=current_user.id,
    )

    logger.info(
      f"User {current_user.id} connected to SSE stream for operation {operation_id}"
    )

    return create_sse_response_starlette(
      operation_id=operation_id,
      user_id=current_user.id,
      from_sequence=from_sequence,
      request=request,
    )

  except HTTPException:
    raise

  except Exception as e:
    logger.error(f"Unexpected error in operation stream endpoint: {e}")

    metrics_instance = get_endpoint_metrics()
    metrics_instance.record_business_event(
      endpoint="/v1/operations/{operation_id}/stream",
      method="GET",
      event_type="operation_stream_error",
      event_data={
        "operation_id": operation_id,
        "error_type": type(e).__name__,
        "error_message": str(e),
      },
      user_id=current_user.id,
    )

    raise HTTPException(
      status_code=http_status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to create operation event stream",
    )


@router.get(
  "/operations/{operation_id}/status",
  summary="Get Operation Status",
  description="Point-in-time status check. Use `/stream` for real-time updates. Consumes no credits.",
  operation_id="getOperationStatus",
  responses={**RESOURCE_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  "/v1/operations/{operation_id}/status",
  business_event_type="operation_status_checked",
)
async def get_operation_status(
  operation_id: str = Path(
    ...,
    description="Operation identifier",
    pattern="^(op_[0-9A-Z]{26}|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})$",
  ),
  current_user: User = Depends(get_current_user),
  _rate_limit: None = Depends(subscription_aware_rate_limit_dependency),
) -> dict[str, Any]:
  try:
    event_storage = get_event_storage()
    metadata = await event_storage.get_operation_metadata(operation_id)

    if not metadata:
      metrics_instance = get_endpoint_metrics()
      metrics_instance.record_business_event(
        endpoint="/v1/operations/{operation_id}/status",
        method="GET",
        event_type="operation_status_not_found",
        event_data={
          "operation_id": operation_id,
        },
        user_id=current_user.id,
      )

      raise HTTPException(
        status_code=http_status.HTTP_404_NOT_FOUND,
        detail="Operation not found. It may have expired or been cancelled.",
      )

    if metadata.user_id != current_user.id:
      metrics_instance = get_endpoint_metrics()
      metrics_instance.record_business_event(
        endpoint="/v1/operations/{operation_id}/status",
        method="GET",
        event_type="operation_status_access_denied",
        event_data={
          "operation_id": operation_id,
          "operation_user_id": metadata.user_id,
          "requesting_user_id": current_user.id,
        },
        user_id=current_user.id,
      )

      raise HTTPException(
        status_code=http_status.HTTP_403_FORBIDDEN,
        detail="Access denied to operation.",
      )

    response = {
      "operation_id": metadata.operation_id,
      "operation_type": metadata.operation_type,
      "status": metadata.status,
      "created_at": metadata.created_at,
      "updated_at": metadata.updated_at,
      "graph_id": metadata.graph_id,
    }

    if metadata.status == OperationStatus.COMPLETED and metadata.result_data:
      response["result"] = metadata.result_data
    elif metadata.status == OperationStatus.FAILED and metadata.error_message:
      response["error"] = metadata.error_message
      if metadata.error_details and metadata.error_details.get("writes"):
        response["writes"] = metadata.error_details["writes"]
    elif metadata.status == OperationStatus.CANCELLED and metadata.result_data:
      response["result"] = metadata.result_data

    links = {
      "stream": f"/v1/operations/{operation_id}/stream",
    }

    if metadata.status in [
      OperationStatus.PENDING,
      OperationStatus.RUNNING,
      OperationStatus.AWAITING_INPUT,
    ]:
      links["cancel"] = f"/v1/operations/{operation_id}"
    if metadata.status == OperationStatus.AWAITING_INPUT:
      links["resume"] = f"/v1/operations/{operation_id}/resume"

    response["_links"] = links

    if metadata.status == OperationStatus.PENDING:
      # Queue position lets a client tell "behind a long task" from "about to run".
      position, depth = await get_queue_position(operation_id)
      response["queue_position"] = position
      response["queue_depth"] = depth
      if position is None:
        response["message"] = "Operation is pending execution"
      elif position == 1:
        response["message"] = "Operation is next in the worker queue"
      else:
        response["message"] = (
          f"Operation is queued — {position - 1} ahead of it in the worker queue"
        )
    elif metadata.status == OperationStatus.RUNNING:
      response["message"] = "Operation is currently executing"
    elif metadata.status == OperationStatus.AWAITING_INPUT:
      # The checkpoint and queue payload behind the prompt stay server-side.
      request = metadata.input_request or {}
      response["message"] = "Operation is paused and waiting for input"
      response["input_request"] = {
        "prompt": request.get("prompt"),
        "details": request.get("details") or {},
        "requested_at": request.get("requested_at"),
      }
    elif metadata.status == OperationStatus.COMPLETED:
      response["message"] = "Operation completed successfully"
    elif metadata.status == OperationStatus.FAILED:
      response["message"] = "Operation execution failed"
    elif metadata.status == OperationStatus.CANCELLED:
      response["message"] = "Operation was cancelled"

    metrics_instance = get_endpoint_metrics()
    metrics_instance.record_business_event(
      endpoint="/v1/operations/{operation_id}/status",
      method="GET",
      event_type="operation_status_checked_details",
      event_data={
        "operation_id": operation_id,
        "operation_type": metadata.operation_type,
        "operation_status": metadata.status,
        "graph_id": metadata.graph_id,
      },
      user_id=current_user.id,
    )

    return response

  except HTTPException:
    raise

  except Exception as e:
    logger.error(f"Unexpected error in operation status endpoint: {e}")

    metrics_instance = get_endpoint_metrics()
    metrics_instance.record_business_event(
      endpoint="/v1/operations/{operation_id}/status",
      method="GET",
      event_type="operation_status_error",
      event_data={
        "operation_id": operation_id,
        "error_type": type(e).__name__,
        "error_message": str(e),
      },
      user_id=current_user.id,
    )

    raise HTTPException(
      status_code=http_status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to retrieve operation status",
    )


# Worker tasks that do not stop on a cancel once they are running.
_RUNS_TO_COMPLETION = frozenset(
  {
    "graph_tier_upgrade",
    "graph_creation",
    "subgraph_creation",
    "graph_materialization",
    "extensions_materialize",
    "period_close",
    "plan_history_backfill",
  }
)


@router.delete(
  "/operations/{operation_id}",
  summary="Cancel Operation",
  description="Cancels a pending or running operation. Emits a cancellation event to any active SSE connections. Cannot cancel completed or failed operations, or a running operation that cannot be stopped (graph creation, tier changes, materialization, period close), which returns 409.",
  operation_id="cancelOperation",
  responses={
    **RESOURCE_ERROR_RESPONSES,
    409: {"description": "Operation already completed or failed — cannot cancel"},
  },
)
@endpoint_metrics_decorator(
  "/v1/operations/{operation_id}",
  business_event_type="operation_cancelled",
)
async def cancel_operation(
  operation_id: str = Path(
    ...,
    description="Operation identifier",
    pattern="^(op_[0-9A-Z]{26}|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})$",
  ),
  current_user: User = Depends(get_current_user),
  _rate_limit: None = Depends(subscription_aware_rate_limit_dependency),
) -> dict[str, Any]:
  try:
    event_storage = get_event_storage()
    metadata = await event_storage.get_operation_metadata(operation_id)

    if not metadata:
      raise HTTPException(
        status_code=http_status.HTTP_404_NOT_FOUND,
        detail="Operation not found. It may have expired or been cancelled.",
      )

    if metadata.user_id != current_user.id:
      raise HTTPException(
        status_code=http_status.HTTP_403_FORBIDDEN,
        detail="Access denied to operation.",
      )

    if metadata.status in [
      OperationStatus.COMPLETED,
      OperationStatus.FAILED,
      OperationStatus.CANCELLED,
    ]:
      raise HTTPException(
        status_code=http_status.HTTP_409_CONFLICT,
        detail=f"Operation cannot be cancelled - current status is {metadata.status}",
      )

    # These run to the end once started. Recording CANCELLED would misreport
    # an operation that then finishes, and refuse its real outcome.
    if (
      metadata.status == OperationStatus.RUNNING
      and metadata.operation_type in _RUNS_TO_COMPLETION
    ):
      raise HTTPException(
        status_code=http_status.HTTP_409_CONFLICT,
        detail="This operation cannot be stopped once running; it will finish on its own.",
      )

    await event_storage.cancel_operation(
      operation_id, reason="Cancelled by user request"
    )

    metrics_instance = get_endpoint_metrics()
    metrics_instance.record_business_event(
      endpoint="/v1/operations/{operation_id}",
      method="DELETE",
      event_type="operation_cancelled_details",
      event_data={
        "operation_id": operation_id,
        "operation_type": metadata.operation_type,
        "previous_status": metadata.status,
        "graph_id": metadata.graph_id,
      },
      user_id=current_user.id,
    )

    logger.info(f"User {current_user.id} cancelled operation {operation_id}")

    return {
      "operation_id": operation_id,
      "status": "cancelled",
      "message": "Operation has been cancelled",
    }

  except HTTPException:
    raise

  except Exception as e:
    logger.error(f"Unexpected error in cancel operation endpoint: {e}")

    metrics_instance = get_endpoint_metrics()
    metrics_instance.record_business_event(
      endpoint="/v1/operations/{operation_id}",
      method="DELETE",
      event_type="operation_cancel_error",
      event_data={
        "operation_id": operation_id,
        "error_type": type(e).__name__,
        "error_message": str(e),
      },
      user_id=current_user.id,
    )

    raise HTTPException(
      status_code=http_status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Failed to cancel operation",
    )


@router.post(
  "/operations/{operation_id}/resume",
  summary="Resume Operation",
  description=(
    "Answers an operation that paused at a checkpoint (status "
    "`awaiting_input`) and puts it back on the worker queue with the answer. "
    "The operation keeps its id, so the stream, status and cancel links stay "
    "valid; reconnect to `/stream` to follow the resumed run. Consumes no "
    "credits."
  ),
  operation_id="resumeOperation",
  status_code=http_status.HTTP_202_ACCEPTED,
  responses={
    **RESOURCE_ERROR_RESPONSES,
    409: {"description": "Operation is not waiting for input"},
  },
)
@endpoint_metrics_decorator(
  "/v1/operations/{operation_id}/resume",
  business_event_type="operation_resumed",
)
async def resume_operation(
  body: OperationResumeRequest,
  operation_id: str = Path(
    ..., description="Operation identifier", pattern=OPERATION_ID_PATTERN
  ),
  current_user: User = Depends(get_current_user),
  _rate_limit: None = Depends(subscription_aware_rate_limit_dependency),
) -> dict[str, Any]:
  event_storage = get_event_storage()
  metadata = await event_storage.get_operation_metadata(operation_id)

  if not metadata:
    raise HTTPException(
      status_code=http_status.HTTP_404_NOT_FOUND,
      detail="Operation not found. It may have expired or been cancelled.",
    )

  if metadata.user_id != current_user.id:
    raise HTTPException(
      status_code=http_status.HTTP_403_FORBIDDEN,
      detail="Access denied to operation.",
    )

  if metadata.status != OperationStatus.AWAITING_INPUT:
    raise HTTPException(
      status_code=http_status.HTTP_409_CONFLICT,
      detail=f"Operation is not waiting for input - current status is {metadata.status}",
    )

  request = metadata.input_request or {}
  task = request.get("task")
  if not task:
    # Only a store that lost the request mid-write produces this.
    raise HTTPException(
      status_code=http_status.HTTP_409_CONFLICT,
      detail="Operation cannot be resumed: its checkpoint was not recorded.",
    )
  if (
    not paused_task_is_sealed(operation_id, task)
    or task.get("user_id") != current_user.id
  ):
    logger.warning(f"Refused to resume operation {operation_id}: unsealed checkpoint")
    raise HTTPException(
      status_code=http_status.HTTP_409_CONFLICT,
      detail="Operation cannot be resumed: its checkpoint could not be verified.",
    )

  # Queue first: if the push fails the operation stays awaiting_input with its
  # resume link, and the caller can retry. The reverse could strand it RUNNING.
  await requeue_task(
    operation_id,
    task,
    resume={"checkpoint": request.get("checkpoint") or {}, "input": body.input},
  )
  await get_operation_manager().resume_operation(operation_id, body.input)

  logger.info(f"User {current_user.id} resumed operation {operation_id}")

  return {
    "operation_id": operation_id,
    "status": OperationStatus.RUNNING,
    "message": "Operation resumed and queued for the worker",
    "_links": {
      "stream": f"/v1/operations/{operation_id}/stream",
      "status": f"/v1/operations/{operation_id}/status",
      "cancel": f"/v1/operations/{operation_id}",
    },
  }
