"""Shared utilities for connection operations."""

import time
from typing import Any

from robosystems.middleware.robustness import (
  CircuitBreakerManager,
  OperationStatus,
  OperationType,
  TimeoutCoordinator,
  get_operation_logger,
  record_operation_metric,
)
from robosystems.operations.providers.registry import ProviderRegistry

provider_registry = ProviderRegistry()
circuit_breaker = CircuitBreakerManager()


def create_robustness_components():
  """Create robustness components for connection operations."""
  return {
    "circuit_breaker": circuit_breaker,
    "timeout_coordinator": TimeoutCoordinator(),
    "operation_logger": get_operation_logger(),
    "operation_start_time": time.time(),
  }


def record_operation_start(
  operation_name: str,
  endpoint: str,
  graph_id: str,
  user_id: str,
  metadata: dict | None = None,
):
  """Record the start of an operation for metrics."""
  return record_operation_metric(
    operation_type=OperationType.CONNECTION_OPERATION,
    status=OperationStatus.SUCCESS,  # Will be updated on completion
    duration_ms=0.0,  # Will be updated on completion
    endpoint=endpoint,
    graph_id=graph_id,
    user_id=user_id,
    operation_name=operation_name,
    metadata=metadata or {},
  )


def record_operation_success(
  components: dict,
  operation_name: str,
  endpoint: str,
  graph_id: str,
  user_id: str,
  metadata: dict | None = None,
):
  """Record successful operation completion."""
  operation_duration_ms = (time.time() - components["operation_start_time"]) * 1000
  components["circuit_breaker"].record_success(graph_id, operation_name)

  record_operation_metric(
    operation_type=OperationType.CONNECTION_OPERATION,
    status=OperationStatus.SUCCESS,
    duration_ms=operation_duration_ms,
    endpoint=endpoint,
    graph_id=graph_id,
    user_id=user_id,
    operation_name=operation_name,
    metadata=metadata or {},
  )


def record_operation_failure(
  components: dict,
  operation_name: str,
  endpoint: str,
  graph_id: str,
  user_id: str,
  error_type: str | None = None,
  error_message: str | None = None,
  timeout_seconds: float | None = None,
  error: Exception | None = None,
  counts_toward_breaker: bool = True,
):
  """Record operation failure. A disabled or unknown provider is a caller
  error, not a failing dependency: pass ``counts_toward_breaker=False``."""
  operation_duration_ms = (time.time() - components["operation_start_time"]) * 1000
  if counts_toward_breaker:
    components["circuit_breaker"].record_failure(graph_id, operation_name, error=error)

  metadata: dict[str, Any] = {"error_type": error_type} if error_type else {}
  if error_message:
    metadata["error_message"] = error_message
  if timeout_seconds:
    metadata["timeout_seconds"] = timeout_seconds

  record_operation_metric(
    operation_type=OperationType.CONNECTION_OPERATION,
    status=OperationStatus.FAILURE,
    duration_ms=operation_duration_ms,
    endpoint=endpoint,
    graph_id=graph_id,
    user_id=user_id,
    operation_name=operation_name,
    metadata=metadata,
  )
