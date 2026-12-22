"""Memory boost and release endpoints for orchestrated staging and
materialization runs. /release closes connections, which frees the memory.
"""

from typing import Literal

from fastapi import APIRouter, Body, Path
from pydantic import BaseModel

from robosystems.graph_api.core.memory_manager import (
  ensure_duckdb_memory_boosted,
  ensure_ladybug_memory_boosted,
  is_duckdb_memory_boosted,
  is_ladybug_memory_boosted,
  release_duckdb_memory,
  release_ladybug_memory,
)
from robosystems.logger import logger

router = APIRouter(prefix="/databases/{graph_id}/memory", tags=["Memory"])


class MemoryBoostRequest(BaseModel):
  """Request to boost memory for a specific target."""

  target: Literal["duckdb", "ladybug", "both"] = "both"


class MemoryBoostResponse(BaseModel):
  """Response from memory boost operation."""

  graph_id: str
  target: str
  duckdb_boosted: bool
  duckdb_boost_mb: int | None
  ladybug_boosted: bool
  ladybug_boost_mb: int | None
  message: str


class MemoryReleaseRequest(BaseModel):
  """Request to release memory for a specific target."""

  target: Literal["duckdb", "ladybug", "both"] = "both"
  aggressive: bool = True  # For LadybugDB: run GC and malloc_trim


class MemoryReleaseResponse(BaseModel):
  """Response from memory release operation."""

  graph_id: str
  target: str
  duckdb_connections_closed: int
  duckdb_released: bool
  ladybug_released: bool
  message: str


@router.post("/boost", response_model=MemoryBoostResponse)
async def boost_memory(
  graph_id: str = Path(..., description="Graph database identifier"),
  request: MemoryBoostRequest = Body(default=MemoryBoostRequest()),
) -> MemoryBoostResponse:
  """
  Boost memory for staging (DuckDB) or materialization (LadybugDB) operations.

  Call this before starting a batch of staging or materialization operations.
  The boost will remain active until release_memory is called.

  Args:
      graph_id: Graph database identifier
      request: Specifies which system to boost (duckdb, ladybug, or both)

  Returns:
      MemoryBoostResponse with boost status and amounts
  """
  logger.info(f"Boosting {request.target} memory for graph {graph_id}")

  duckdb_boosted = False
  duckdb_boost_mb: int | None = None
  ladybug_boosted = False
  ladybug_boost_mb: int | None = None

  if request.target in ("duckdb", "both"):
    result = ensure_duckdb_memory_boosted(graph_id)
    if result:
      duckdb_boosted = True
      # Boost values arrive as strings like "55GB"; the response reports MB.
      try:
        if result.endswith("GB"):
          duckdb_boost_mb = int(result[:-2]) * 1024
        elif result.endswith("MB"):
          duckdb_boost_mb = int(result[:-2])
      except (ValueError, AttributeError) as e:
        logger.warning(f"Could not parse DuckDB boost value '{result}': {e}")
      logger.info(f"DuckDB memory boosted to {result} for {graph_id}")
    else:
      # Already boosted or no boost configured — look up current override
      duckdb_boosted = is_duckdb_memory_boosted(graph_id)
      if duckdb_boosted:
        from robosystems.graph_api.core.duckdb.pool import get_duckdb_memory_override

        current = get_duckdb_memory_override(graph_id)
        if current:
          try:
            if current.endswith("GB"):
              duckdb_boost_mb = int(current[:-2]) * 1024
            elif current.endswith("MB"):
              duckdb_boost_mb = int(current[:-2])
          except (ValueError, AttributeError) as e:
            logger.warning(f"Could not parse DuckDB override value '{current}': {e}")

  if request.target in ("ladybug", "both"):
    result = ensure_ladybug_memory_boosted(graph_id)
    if result:
      ladybug_boosted = True
      ladybug_boost_mb = result
      logger.info(f"LadybugDB memory boosted to {result}MB for {graph_id}")
    else:
      # Already boosted or no boost configured — look up current override
      ladybug_boosted = is_ladybug_memory_boosted(graph_id)
      if ladybug_boosted:
        from robosystems.graph_api.core.ladybug.config import (
          get_ladybug_memory_override,
        )

        current = get_ladybug_memory_override(graph_id)
        if current:
          ladybug_boost_mb = current

  parts = []
  if duckdb_boosted:
    parts.append(f"DuckDB ({duckdb_boost_mb}MB)" if duckdb_boost_mb else "DuckDB")
  if ladybug_boosted:
    parts.append(
      f"LadybugDB ({ladybug_boost_mb}MB)" if ladybug_boost_mb else "LadybugDB"
    )

  if parts:
    message = f"Memory boosted for: {', '.join(parts)}"
  else:
    message = "No boost applied (already boosted or not configured for this tier)"

  return MemoryBoostResponse(
    graph_id=graph_id,
    target=request.target,
    duckdb_boosted=duckdb_boosted,
    duckdb_boost_mb=duckdb_boost_mb,
    ladybug_boosted=ladybug_boosted,
    ladybug_boost_mb=ladybug_boost_mb,
    message=message,
  )


@router.post("/release", response_model=MemoryReleaseResponse)
async def release_memory(
  graph_id: str = Path(..., description="Graph database identifier"),
  request: MemoryReleaseRequest = Body(default=MemoryReleaseRequest()),
) -> MemoryReleaseResponse:
  """
  Release memory by closing connections and freeing buffers.

  Closes connections to force the database engines to release their buffer
  memory back to the OS; lowering a limit alone would not free it.

  Call this after staging or materialization operations complete to
  free memory that would otherwise remain allocated until connection timeout.

  Args:
      graph_id: Graph database identifier
      request: Specifies which system to release (duckdb, ladybug, or both)
               and whether to use aggressive cleanup for LadybugDB

  Returns:
      MemoryReleaseResponse with release statistics
  """
  logger.info(f"Releasing {request.target} memory for graph {graph_id}")

  duckdb_connections_closed = 0
  duckdb_released = False
  ladybug_released = False

  if request.target in ("duckdb", "both"):
    result = release_duckdb_memory(graph_id)
    duckdb_connections_closed = int(result.get("connections_closed", 0))
    duckdb_released = bool(result.get("success", False))
    if duckdb_released:
      logger.info(
        f"DuckDB memory released: {duckdb_connections_closed} connections closed"
      )

  if request.target in ("ladybug", "both"):
    result = release_ladybug_memory(graph_id, aggressive=request.aggressive)
    ladybug_released = bool(result.get("success", False))
    if ladybug_released:
      logger.info(f"LadybugDB memory released (aggressive={request.aggressive})")

  parts = []
  if duckdb_released:
    parts.append(f"DuckDB ({duckdb_connections_closed} connections)")
  if ladybug_released:
    parts.append(f"LadybugDB (aggressive={request.aggressive})")

  if parts:
    message = f"Memory released for: {', '.join(parts)}"
  else:
    message = "No memory released (connections may not exist)"

  logger.info(f"Memory release complete for {graph_id}: {message}")

  return MemoryReleaseResponse(
    graph_id=graph_id,
    target=request.target,
    duckdb_connections_closed=duckdb_connections_closed,
    duckdb_released=duckdb_released,
    ladybug_released=ladybug_released,
    message=message,
  )
