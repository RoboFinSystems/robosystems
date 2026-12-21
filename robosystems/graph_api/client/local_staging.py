"""The staging calls of ``GraphClient``, run in this process on a local file.

A staging database is built off the graph instance and handed to it whole (the
Graph API's staging restore), so the builder needs no instance to talk to.
This runs the same table manager the Graph API's table routes run, against a
DuckDB file under a local folder, and answers in the shapes ``GraphClient``
returns, so a caller written for one works with the other.

Only the staging half of the client is here: nothing reaches LadybugDB.
"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any

from robosystems.config import env
from robosystems.logger import logger

if TYPE_CHECKING:
  from robosystems.graph_api.models.tables import TableCreateRequest


class LocalStagingClient:
  """Create, load, query and drop staging tables in a DuckDB file on this disk.

  The file is ``{base_path}/{graph_id}.duckdb``, ``base_path`` defaulting to
  ``DUCKDB_STAGING_PATH``. One process owns the file while it writes: DuckDB
  allows a single writing process, so a Graph API serving the same folder
  must release its connections first (``GraphClient.release_memory``).
  """

  def __init__(self, base_path: str | None = None):
    from robosystems.graph_api.core.duckdb.manager import DuckDBTableManager
    from robosystems.graph_api.core.duckdb.pool import (
      get_duckdb_pool,
      initialize_duckdb_pool,
    )

    wanted = Path(base_path or env.DUCKDB_STAGING_PATH)
    try:
      pool = get_duckdb_pool()
    except RuntimeError:
      pool = initialize_duckdb_pool(base_path=str(wanted))
    if pool.base_path.resolve() != wanted.resolve():
      raise RuntimeError(
        f"This process already stages under {pool.base_path}, not {wanted}"
      )
    self.pool = pool
    self.tables = DuckDBTableManager()

  def database_path(self, graph_id: str) -> Path:
    """Where ``graph_id``'s staging file is, whether or not it exists yet."""
    from robosystems.utils.path_validation import get_duckdb_staging_path

    return get_duckdb_staging_path(graph_id, base_path=str(self.pool.base_path))

  async def create_table(
    self,
    graph_id: str,
    table_name: str,
    s3_pattern: str | list[str],
    file_id_map: dict[str, str] | None = None,
    null_columns: list[str] | None = None,
    timeout: int = 1800,
  ) -> dict[str, Any]:
    """Create a staging table from S3 files. Never raises, like the client."""
    return await self._load(
      "create_table",
      graph_id,
      table_name,
      s3_pattern,
      timeout,
      file_id_map=file_id_map,
      null_columns=null_columns,
    )

  async def insert_into_table(
    self,
    graph_id: str,
    table_name: str,
    s3_pattern: str | list[str],
    timeout: int = 1800,
    deduplicate: bool = True,
    null_columns: list[str] | None = None,
    file_id_map: dict[str, str] | None = None,
  ) -> dict[str, Any]:
    """Append S3 files to a staging table. Never raises, like the client."""
    return await self._load(
      "insert_into_table",
      graph_id,
      table_name,
      s3_pattern,
      timeout,
      file_id_map=file_id_map,
      null_columns=null_columns,
      deduplicate=deduplicate,
    )

  async def _load(
    self,
    method: str,
    graph_id: str,
    table_name: str,
    s3_pattern: str | list[str],
    timeout: int,
    **fields: Any,
  ) -> dict[str, Any]:
    started = time.time()
    try:
      request = self._table_request(
        graph_id=graph_id,
        table_name=table_name,
        s3_pattern=s3_pattern,
        timeout_seconds=timeout,
        **{name: value for name, value in fields.items() if value is not None},
      )
      work = asyncio.create_task(
        asyncio.to_thread(getattr(self.tables, method), request)
      )
      done, _ = await asyncio.wait({work}, timeout=timeout)
      if not done:
        # Stop the query, then wait for its thread to let go of the table:
        # the caller's next step may drop or recreate it.
        self.pool.interrupt_connections(graph_id)
        await asyncio.wait({work}, timeout=60)
        raise TimeoutError(f"{method} on {table_name} timed out after {timeout}s")
      result = work.result()
    except Exception as e:
      error = str(getattr(e, "detail", None) or e)
      if "No files found" not in error:
        logger.error(f"Local staging {method} failed for {table_name}: {error}")
      return {"status": "failed", "error": error}

    duration = time.time() - started
    return {
      "status": "completed",
      "records_loaded": 0,
      "duration_seconds": duration,
      "result": {
        "status": result.status,
        "table_name": result.table_name,
        "execution_time_ms": result.execution_time_ms,
        "row_count": result.row_count,
        "duration_seconds": duration,
      },
    }

  @staticmethod
  def _table_request(**fields: Any) -> TableCreateRequest:
    """The request the table routes take, validated as they validate it."""
    from robosystems.graph_api.models.tables import TableCreateRequest

    return TableCreateRequest(**fields)

  async def list_tables(self, graph_id: str) -> list[dict[str, Any]]:
    """List the graph's staging tables."""
    tables = await asyncio.to_thread(self.tables.list_tables, graph_id)
    return [table.model_dump() for table in tables]

  async def query_table(
    self,
    graph_id: str,
    sql: str,
    parameters: list[Any] | dict[str, Any] | None = None,
    timeout: float | None = None,
  ) -> dict[str, Any]:
    """Run a read-only query against the staging file."""
    from robosystems.graph_api.models.tables import TableQueryRequest

    request = TableQueryRequest(graph_id=graph_id, sql=sql, parameters=parameters)
    result = await asyncio.to_thread(self.tables.query_table, request)
    return result.model_dump()

  async def execute_write(
    self,
    graph_id: str,
    sql: str,
    parameters: list[Any] | None = None,
    timeout: float | None = None,
  ) -> dict[str, Any]:
    """Execute a write or DDL statement on the staging file."""
    from robosystems.graph_api.models.tables import TableQueryRequest

    request = TableQueryRequest(graph_id=graph_id, sql=sql, parameters=parameters)
    result = await asyncio.to_thread(self.tables.execute_write, request)
    return result.model_dump()

  async def delete_table(self, graph_id: str, table_name: str) -> dict[str, Any]:
    """Drop a staging table."""
    return await asyncio.to_thread(self.tables.delete_table, graph_id, table_name)

  async def delete_database(
    self, graph_id: str, staging_only: bool = True, **_: Any
  ) -> dict[str, Any]:
    """Delete the staging file. There is no graph database here to delete."""
    if not staging_only:
      raise ValueError("A local staging client holds no graph database to delete")
    await asyncio.to_thread(self.pool.force_database_cleanup, graph_id)
    return {
      "status": "success",
      "message": f"DuckDB staging for {graph_id} deleted successfully",
    }

  async def boost_memory(self, graph_id: str, target: str = "duckdb") -> dict[str, Any]:
    """Raise DuckDB's memory limit where this machine's tier configures one.

    Elsewhere the limit is ``DUCKDB_MEMORY_LIMIT`` throughout and nothing is
    boosted.
    """
    from robosystems.graph_api.core.memory_manager import ensure_duckdb_memory_boosted

    if target != "duckdb":
      logger.warning(f"Local staging boosts DuckDB only; asked for {target}")
    boosted = ensure_duckdb_memory_boosted(graph_id)
    return {"graph_id": graph_id, "duckdb_boosted": bool(boosted)}

  async def restore_memory(self, graph_id: str) -> dict[str, Any]:
    """Put DuckDB's memory limit back after a boost."""
    from robosystems.graph_api.core.memory_manager import restore_duckdb_memory

    restore_duckdb_memory(graph_id)
    return {"graph_id": graph_id, "duckdb_restored": True}

  async def checkpoint(self, graph_id: str) -> Path:
    """Fold the write-ahead log into the file and close it, ready to copy.

    Returns the file's path. A file copied or uploaded while a connection
    holds it open may be missing what is still in the log.
    """

    def _checkpoint() -> Path:
      with self.pool.get_connection(graph_id) as conn:
        conn.execute("CHECKPOINT")
      self.pool.close_database_connections(graph_id)
      return self.database_path(graph_id)

    return await asyncio.to_thread(_checkpoint)

  async def close(self) -> None:
    """Close every connection this process holds on staging files."""
    await asyncio.to_thread(self.pool.close_all_connections)
