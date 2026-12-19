"""Vector index endpoints: a LadybugDB HNSW index on a materialized table.

The index is built here and searched in Cypher (``CALL QUERY_VECTOR_INDEX``)
through ``/query``, where it composes with the rest of the traversal.
"""

import asyncio
import os
import re
import time
from typing import Literal

from fastapi import APIRouter, HTTPException, Query, status
from pydantic import BaseModel, Field

from robosystems.graph_api.core.ladybug.results import result_rows

router = APIRouter(prefix="/databases", tags=["Vector Index"])


class VectorBuildRequest(BaseModel):
  """Request to build a vector index."""

  backend: Literal["hnsw"] = Field(
    default="hnsw",
    description="Vector backend: a LadybugDB HNSW index on the materialized table.",
  )
  column: str = Field(default="embedding", description="Embedding column name.")

  class Config:
    extra = "forbid"


class VectorBuildResponse(BaseModel):
  """Response from vector index build."""

  graph_id: str
  table_name: str
  row_count: int
  duration_ms: float
  backend: str = "hnsw"


class VectorIndexInfo(BaseModel):
  """Metadata about an existing vector index."""

  graph_id: str
  table_name: str
  row_count: int
  size_mb: float
  path: str


def _get_ladybug_service():
  from robosystems.graph_api.core.ladybug import get_ladybug_service

  return get_ladybug_service()


def _require_writer():
  """Raise 501 if called on a read-only replica."""
  if os.getenv("LBUG_ROLE") == "replica":
    raise HTTPException(
      status_code=status.HTTP_501_NOT_IMPLEMENTED,
      detail="Vector build/export not available on read-only replicas",
    )


_SAFE_IDENTIFIER = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")


def _validate_identifier(value: str, label: str = "identifier") -> None:
  """Validate a value is a safe identifier before Cypher interpolation."""
  if not _SAFE_IDENTIFIER.match(value):
    raise ValueError(f"Invalid {label}: {value!r}")


def _build_hnsw_index(
  graph_id: str, table_name: str, column: str = "embedding"
) -> dict:
  """Build/rebuild HNSW vector index on a materialized LadybugDB table."""
  _validate_identifier(table_name, "table_name")
  _validate_identifier(column, "column")
  ladybug_service = _get_ladybug_service()
  start = time.time()

  with ladybug_service.db_manager.connection_pool.get_connection(graph_id) as conn:
    success = ladybug_service.db_manager.rebuild_vector_index(conn, table_name, column)
    if not success:
      raise RuntimeError(
        f"Failed to build HNSW index on {table_name}.{column} — "
        f"table may not exist or have no embedding column"
      )

    try:
      result = conn.execute(f"MATCH (n:{table_name}) RETURN COUNT(n)")
      rows = result_rows(result)
      first = list(rows[0]) if rows else []
      row_count = int(first[0]) if first else 0
    except Exception:
      row_count = 0

    conn.execute("CHECKPOINT")

  # A connection opened before the index existed can keep binding against the
  # catalog it opened with; every pooled connection reopens on its next use.
  ladybug_service.db_manager.connection_pool.close_database_connections(graph_id)

  duration_ms = (time.time() - start) * 1000
  return {
    "graph_id": graph_id,
    "table_name": table_name,
    "row_count": row_count,
    "duration_ms": duration_ms,
  }


@router.get(
  "/{graph_id}/tables/{table_name}/vector",
  response_model=VectorIndexInfo | None,
  summary="Get vector index metadata",
)
async def vector_info(
  graph_id: str,
  table_name: str,
  backend: Literal["hnsw"] = Query(default="hnsw", description="Vector backend"),
) -> VectorIndexInfo | None:
  """Get metadata about an existing vector index (row count)."""
  _validate_identifier(table_name, "table_name")
  try:
    ladybug_service = _get_ladybug_service()
    index_name = f"{table_name.lower()}_vec_index"
    with ladybug_service.db_manager.connection_pool.get_connection(graph_id) as conn:
      try:
        conn.execute("LOAD EXTENSION vector")
      except Exception:
        conn.execute("INSTALL vector")
        conn.execute("LOAD EXTENSION vector")

      # No non-destructive probe for an HNSW index exists, so an embedding
      # column is taken to mean an index.
      try:
        info_result = conn.execute(f"CALL TABLE_INFO('{table_name}') RETURN *")
        info_rows = result_rows(info_result)
        col_names = set()
        for row in info_rows:
          r = list(row) if not isinstance(row, (list, tuple)) else row
          if len(r) >= 2:
            col_names.add(r[1])
        if "embedding" not in col_names:
          return None
      except Exception:
        return None

      result = conn.execute(f"MATCH (n:{table_name}) RETURN COUNT(n)")
      rows = result_rows(result)
      first = list(rows[0]) if rows else []
      row_count = int(first[0]) if first else 0

    return VectorIndexInfo(
      graph_id=graph_id,
      table_name=table_name,
      row_count=row_count,
      size_mb=0.0,
      path=f"hnsw://{graph_id}/{index_name}",
    )
  except Exception:
    return None


@router.delete(
  "/{graph_id}/tables/{table_name}/vector",
  summary="Delete vector index",
)
async def vector_delete(
  graph_id: str,
  table_name: str,
  backend: Literal["hnsw"] = Query(default="hnsw", description="Vector backend"),
) -> dict:
  """Delete the vector index for a specific table."""
  _require_writer()

  _validate_identifier(table_name, "table_name")
  ladybug_service = _get_ladybug_service()
  index_name = f"{table_name.lower()}_vec_index"
  try:
    with ladybug_service.db_manager.connection_pool.get_connection(graph_id) as conn:
      try:
        conn.execute("LOAD EXTENSION vector")
      except Exception:
        conn.execute("INSTALL vector")
        conn.execute("LOAD EXTENSION vector")
      conn.execute(f"CALL DROP_VECTOR_INDEX('{table_name}', '{index_name}')")
      conn.execute("CHECKPOINT")
    return {"status": "deleted", "graph_id": graph_id, "table_name": table_name}
  except Exception as e:
    if "doesn't have an index" in str(e):
      return {"status": "not_found", "graph_id": graph_id, "table_name": table_name}
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail=f"Failed to delete HNSW index: {e}",
    ) from e


@router.post(
  "/{graph_id}/tables/{table_name}/vector/build",
  response_model=VectorBuildResponse,
  summary="Build vector index",
)
async def vector_build(
  graph_id: str,
  table_name: str,
  request: VectorBuildRequest,
) -> VectorBuildResponse:
  """Build or rebuild a LadybugDB HNSW index on the materialized table.

  Only available on writer/master instances.
  """
  _require_writer()

  try:
    result = await asyncio.to_thread(
      _build_hnsw_index,
      graph_id=graph_id,
      table_name=table_name,
      column=request.column,
    )
  except RuntimeError as e:
    raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(e)) from e

  return VectorBuildResponse(
    graph_id=result["graph_id"],
    table_name=result["table_name"],
    row_count=result["row_count"],
    duration_ms=result["duration_ms"],
    backend="hnsw",
  )
