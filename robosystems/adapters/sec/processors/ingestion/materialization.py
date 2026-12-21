"""Ingestion stage 2: materialize DuckDB staging tables into the LadybugDB graph."""

import time
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
  from robosystems.graph_api.client.client import GraphClient

from robosystems.config import env
from robosystems.graph_api.client.factory import get_graph_client
from robosystems.logger import logger
from robosystems.operations.aws.s3 import S3Client
from robosystems.schemas.extensions.roboledger import RoboLedgerContext

from .models import (
  CHUNKED_MATERIALIZATION_TIMEOUT,
  LARGE_STAGING_TABLES,
  MATERIALIZATION_BATCH_SIZE,
  MaterializeResult,
  ProgressCallback,
  get_materialization_timeout,
  make_progress_logger,
)


class LadybugMaterializer:
  """Copies DuckDB staging tables into LadybugDB; the graph's only write path."""

  def __init__(self, graph_id: str = "sec", source_prefix: str | None = None):
    """`source_prefix` is the S3 prefix for source files ("sec/processed")."""
    self.graph_id = graph_id
    self.s3_client = S3Client()
    self.bucket = env.SHARED_PROCESSED_BUCKET
    self.source_prefix = source_prefix or "sec/processed"

  async def materialize_from_duckdb(
    self,
    table_names: list[str] | None = None,
    rebuild: bool = False,
    batch_materialization: bool = True,
    batch_size: int = MATERIALIZATION_BATCH_SIZE,
    progress_callback: ProgressCallback | None = None,
    materialize_mode: str = "full",
    graph_client: GraphClient | None = None,
  ) -> MaterializeResult:
    """Materialize the graph from existing DuckDB staging (tables default to the schema's).

    "full" mode COPYs every table assuming an empty target (pair it with
    `rebuild=True`); "incremental" never rebuilds and COPYs only rows not
    already present, via a keyset anti-join in the Graph API.
    `batch_materialization` splits tables over `batch_size` rows into hash
    batches to stay under the OOM ceiling. `graph_client` builds a new graph on
    the server it is on, in place of the instance the graph is served from; such
    a build is whole or of no use, so it stops at the first table that fails.
    """
    start_time = time.time()
    log_progress = make_progress_logger(progress_callback)

    incremental = materialize_mode == "incremental"
    do_rebuild = rebuild and not incremental

    log_progress(
      f"Starting materialization from DuckDB for graph {self.graph_id} "
      f"(mode={materialize_mode})"
    )

    try:
      if table_names is None:
        logger.info("Step 1: Getting table names from schema...")
        tables_by_type = RoboLedgerContext.get_all_table_names_for_context(
          RoboLedgerContext.SEC_REPOSITORY
        )
        table_names = list(tables_by_type.keys())
        logger.info(f"Schema defines {len(table_names)} tables to materialize")

      if not table_names:
        logger.warning("No tables to materialize")
        return MaterializeResult(
          status="no_data",
          error="No tables found in schema",
        )

      logger.info(f"Materializing {len(table_names)} tables...")

      try:
        client = graph_client or await get_graph_client(
          graph_id=self.graph_id, operation_type="write"
        )
      except Exception as client_err:
        logger.error(
          f"Failed to initialize graph client for {self.graph_id}: {client_err}",
          exc_info=True,
        )
        return MaterializeResult(
          status="error",
          error=f"Graph client initialization failed: {client_err!s}",
        )

      if graph_client is not None:
        # A server of the caller's own, on an empty folder: there is no graph
        # to delete, and what the platform records of the graph in service is
        # not this one's to change.
        logger.info("Step 3: Creating the graph on the given server...")
        await self.create_graph(client)
        # A load at the serving size runs for hours and may not finish, so one
        # that was not given its memory does not start.
        boost = await client.boost_memory(self.graph_id, target="ladybug")
        if not boost.get("ladybug_boosted"):
          raise RuntimeError(f"The engine was not given its memory: {boost}")
        log_progress(f"Memory: {boost.get('message')}")
      elif do_rebuild:
        logger.info(
          "Step 3: Rebuilding LadybugDB database (DuckDB staging preserved)..."
        )
        await self._rebuild_ladybug_database(client, reset_staging=False)
        logger.info("LadybugDB database rebuilt with roboledger SEC schema")
      else:
        logger.info("Step 3: Ensuring LadybugDB database exists with schema...")
        from robosystems.operations.graph.shared_repository_service import (
          ensure_shared_repository_exists,
        )

        repo_result = await ensure_shared_repository_exists(
          repository_name=self.graph_id,
          created_by="system",
          instance_id="local-dev"
          if env.STACK_ENVIRONMENT == "dev"
          else "ladybug-shared-prod",
        )
        logger.info(f"Repository ensure result: {repo_result.get('status', 'unknown')}")

      log_progress(f"Step 4: Materializing {len(table_names)} tables to LadybugDB...")
      ingestion_results = await self._trigger_ingestion(
        table_names,
        client,
        batch_materialization=batch_materialization,
        batch_size=batch_size,
        progress_callback=log_progress,
        incremental=incremental,
        stop_at_failure=graph_client is not None,
      )

      duration = time.time() - start_time
      failed_count = ingestion_results.get("failed_count", 0)
      status = "partial" if failed_count > 0 else "success"

      log_progress(
        f"Materialization complete in {duration:.2f}s: "
        f"{ingestion_results.get('total_rows_ingested', 0):,} rows ingested"
      )
      table_results = ingestion_results.get("tables", [])
      total_rows = ingestion_results.get("total_rows_ingested", 0)
      return MaterializeResult(
        status=status,
        table_names=[
          r["table_name"] for r in table_results if r.get("status") != "error"
        ],
        failed_tables=[r for r in table_results if r.get("status") == "error"],
        total_rows_ingested=total_rows,
        total_rows=total_rows,
        duration_ms=ingestion_results.get("duration_ms", 0),
        tables=table_results,
      )

    except Exception as e:
      logger.error(f"Materialization failed: {e}", exc_info=True)
      return MaterializeResult(
        status="error",
        error=str(e),
      )

  async def _rebuild_ladybug_database(
    self, client: GraphClient, reset_staging: bool = False
  ) -> None:
    """Delete the LadybugDB database and recreate it with the same schema.

    `reset_staging=True` also drops the DuckDB staging tables.
    """
    from robosystems.database import SessionFactory
    from robosystems.graph_api.client.exceptions import GraphClientError
    from robosystems.models.core import GraphSchema

    logger.info(
      f"Rebuild requested - regenerating entire LadybugDB database for {self.graph_id}"
    )

    db = SessionFactory()
    try:
      preserve_duckdb = not reset_staging
      try:
        await client.delete_database(self.graph_id, preserve_duckdb=preserve_duckdb)
        if reset_staging:
          logger.info(
            f"Deleted LadybugDB and DuckDB staging: {self.graph_id} (fresh start)"
          )
        else:
          logger.info(
            f"Deleted LadybugDB database: {self.graph_id} (DuckDB staging preserved)"
          )
      except GraphClientError as e:
        if "not found" in str(e).lower():
          logger.info(f"Database {self.graph_id} does not exist, will create fresh")
        else:
          raise

      schema_ddl = self._schema_ddl()
      schema_type = "shared"

      existing_schema = GraphSchema.get_active_schema(self.graph_id, db)
      if existing_schema:
        existing_schema.schema_ddl = schema_ddl
        db.commit()
        logger.info(f"Updated stored GraphSchema for {self.graph_id}")
      else:
        GraphSchema.create(
          graph_id=self.graph_id,
          schema_type=schema_type,
          schema_ddl=schema_ddl,
          session=db,
        )
        logger.info(f"Created new GraphSchema record for {self.graph_id}")

      await self.create_graph(client, schema_ddl)
    finally:
      db.close()

  def _schema_ddl(self) -> str:
    """The graph's schema compiled from code; the stored one can be stale."""
    from robosystems.middleware.graph.utils.subgraph import parse_subgraph_id
    from robosystems.schemas.loader import compile_repository_schema

    subgraph_info = parse_subgraph_id(self.graph_id)
    repo_name = subgraph_info.parent_graph_id if subgraph_info else self.graph_id
    compiled = compile_repository_schema(repo_name)
    logger.info(
      f"Loaded schema from codebase for {self.graph_id} "
      f"({len(compiled.nodes)} nodes, {len(compiled.relationships)} relationships)"
    )
    return compiled.to_cypher()

  async def create_graph(
    self, client: GraphClient, schema_ddl: str | None = None
  ) -> None:
    """Create the empty graph with its schema on the server ``client`` is on."""
    from robosystems.middleware.graph.utils.subgraph import is_subgraph

    await client.create_database(
      graph_id=self.graph_id,
      schema_type="shared",
      is_subgraph=is_subgraph(self.graph_id),
      repository_name=self.graph_id,
    )
    # create_database skips schema for subgraphs, so install it explicitly.
    result = await client.install_schema(
      graph_id=self.graph_id, custom_ddl=schema_ddl or self._schema_ddl()
    )
    logger.info(f"Created graph {self.graph_id}; schema installed: {result}")

  async def _trigger_ingestion(
    self,
    table_names: list[str],
    graph_client: GraphClient,
    batch_materialization: bool = True,
    batch_size: int = MATERIALIZATION_BATCH_SIZE,
    progress_callback: ProgressCallback | None = None,
    incremental: bool = False,
    stop_at_failure: bool = False,
  ) -> dict[str, Any]:
    """Materialize each table via the Graph API; large tables over `batch_size`
    rows go in hash batches. `incremental` anti-joins against the existing graph.
    `stop_at_failure` leaves the tables after a failed one unloaded."""
    log_progress = make_progress_logger(progress_callback)

    total_rows = 0
    total_time_ms = 0.0
    results = []
    total_tables = len(table_names)

    for i, table_name in enumerate(table_names, 1):
      is_large = table_name in LARGE_STAGING_TABLES
      timeout = get_materialization_timeout(table_name)

      try:
        row_count = 0
        if is_large:
          try:
            count_response = await graph_client.query_table(
              graph_id=self.graph_id,
              sql=f"SELECT COUNT(*) FROM {table_name}",
            )
            if count_response.get("rows") and count_response["rows"][0]:
              row_count = count_response["rows"][0][0]
          except Exception as count_err:
            logger.warning(f"Could not get row count for {table_name}: {count_err}")
            row_count = 0

        if batch_materialization and row_count > batch_size:
          num_batches = (row_count + batch_size - 1) // batch_size
          log_progress(
            f"[{i}/{total_tables}] Materializing {table_name} in {num_batches} batches "
            f"({row_count:,} rows, hash-based)..."
          )

          table_rows = 0
          table_time_ms = 0.0

          for batch_num in range(num_batches):
            log_progress(
              f"  [{table_name}] Batch {batch_num + 1}/{num_batches} (hash-based)..."
            )

            response = await graph_client.materialize_table(
              graph_id=self.graph_id,
              table_name=table_name,
              batch_num=batch_num,
              num_batches=num_batches,
              timeout=CHUNKED_MATERIALIZATION_TIMEOUT,
              incremental=incremental,
            )

            batch_rows = response.get("rows_ingested", 0)
            batch_time = response.get("execution_time_ms", 0)
            table_rows += batch_rows
            table_time_ms += batch_time

            log_progress(
              f"  [{table_name}] Batch {batch_num + 1}/{num_batches}: "
              f"{batch_rows:,} rows in {batch_time / 1000:.1f}s"
            )

          total_rows += table_rows
          total_time_ms += table_time_ms

          results.append(
            {
              "table_name": table_name,
              "rows_ingested": table_rows,
              "status": "success",
              "batches": num_batches,
            }
          )

          log_progress(
            f"[{i}/{total_tables}] Materialized {table_name}: "
            f"{table_rows:,} rows in {table_time_ms / 1000:.1f}s ({num_batches} batches)"
          )

        else:
          size_hint = f" (large table, timeout={timeout:.0f}s)" if is_large else ""
          log_progress(f"[{i}/{total_tables}] Materializing {table_name}{size_hint}...")

          response = await graph_client.materialize_table(
            graph_id=self.graph_id,
            table_name=table_name,
            timeout=timeout,
            incremental=incremental,
          )

          rows_ingested = response.get("rows_ingested", 0)
          exec_time_ms = response.get("execution_time_ms", 0)
          total_rows += rows_ingested
          total_time_ms += exec_time_ms

          results.append(
            {
              "table_name": table_name,
              "rows_ingested": rows_ingested,
              "status": response.get("status", "success"),
            }
          )

          log_progress(
            f"[{i}/{total_tables}] Materialized {table_name}: "
            f"{rows_ingested:,} rows in {exec_time_ms / 1000:.1f}s"
          )

      except Exception as e:
        # A timeout's own message is empty: say what kind of error it was.
        reason = str(e) or type(e).__name__
        log_progress(f"[{i}/{total_tables}] FAILED {table_name}: {reason}")
        results.append(
          {
            "table_name": table_name,
            "status": "error",
            "error": reason,
          }
        )
        if stop_at_failure:
          log_progress(f"Stopping: {total_tables - i} tables left unloaded")
          break

    failed = [r for r in results if r.get("status") == "error"]
    succeeded = [r for r in results if r.get("status") != "error"]

    if failed:
      failed_names = [r["table_name"] for r in failed]
      log_progress(
        f"MATERIALIZATION SUMMARY: {len(succeeded)}/{total_tables} tables succeeded, "
        f"{len(failed)} FAILED: {failed_names}"
      )
      for r in failed:
        log_progress(f"  FAILED: {r['table_name']} — {r.get('error', 'unknown error')}")
    else:
      log_progress(
        f"MATERIALIZATION SUMMARY: All {total_tables}/{total_tables} tables succeeded"
      )

    return {
      "total_rows_ingested": total_rows,
      "duration_ms": total_time_ms,
      "tables": results,
      "failed_count": len(failed),
    }
