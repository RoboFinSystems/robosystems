"""Ingestion stage 1: stage processed Parquet from S3 into DuckDB tables.

Table names come from the RoboLedgerContext schema; materialization to
LadybugDB is a separate stage.
"""

import asyncio
import json
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
  from robosystems.graph_api.client.client import GraphClient
  from robosystems.graph_api.client.local_staging import LocalStagingClient

  StagingClient = GraphClient | LocalStagingClient

from robosystems.config import env
from robosystems.config.storage.shared import (
  FILING_CATALOG_INDEX_KEY,
  get_staging_duckdb_path,
)
from robosystems.graph_api.client.factory import get_graph_client
from robosystems.logger import logger
from robosystems.operations.aws.s3 import S3Client
from robosystems.schemas.extensions.roboledger import RoboLedgerContext

from .models import (
  LARGE_STAGING_TABLES,
  LARGE_TABLE_STAGING_TIMEOUT,
  STAGING_MAX_RETRIES,
  STAGING_RETRY_BACKOFF_BASE,
  ProgressCallback,
  StagingResult,
  TableInfo,
  get_staging_timeout,
  make_progress_logger,
  s3_get_table_patterns,
)

# The scheme of a filer's own rows; other schemes can carry a numeric identifier.
CIK_SCHEME = "http://www.sec.gov/CIK"


def entity_identities(
  index: dict[str, Any],
) -> tuple[list[tuple[str, str, str | None]], list[tuple[str, str]]]:
  """What a catalog index says about Entity rows: ``(cik, ticker, name)`` for
  each listed filer and, under the filer's ticker with no name, each of its
  predecessors; and ``(cik, ticker)`` for each filer released from a ticker."""
  identities: list[tuple[str, str, str | None]] = []
  for row in index.get("companies") or []:
    if not (row.get("cik") and row.get("ticker")):
      continue
    identities.append((row["cik"], row["ticker"], row.get("name")))
    identities.extend(
      (predecessor, row["ticker"], None)
      for predecessor in row.get("predecessors") or []
    )
  released = [
    (row["cik"], str(row["ticker"]).upper())
    for row in index.get("released") or []
    if row.get("cik") and row.get("ticker")
  ]
  return identities, released


class DuckDBStager:
  """Stages S3 Parquet into DuckDB.

  By default through the Graph API, which owns the instance's DuckDB pool.
  Given a ``staging_client`` it stages into that client's file instead: a
  ``LocalStagingClient`` builds the staging database in this process, with no
  graph instance involved.
  """

  def __init__(
    self,
    graph_id: str = "sec",
    source_prefix: str | None = None,
    staging_client: StagingClient | None = None,
  ):
    """`source_prefix` is the S3 prefix for source files ("sec/processed")."""
    self.graph_id = graph_id
    self.s3_client = S3Client()
    self.bucket = env.SHARED_PROCESSED_BUCKET
    # Layout: {source_prefix}/filed=YYYY-QN/nodes/TABLE/*.parquet
    self.source_prefix = source_prefix or "sec/processed"
    self.staging_client = staging_client

  async def _staging_client(self) -> StagingClient:
    """The client every staging step goes through."""
    if self.staging_client is not None:
      return self.staging_client
    return await get_graph_client(graph_id=self.graph_id, operation_type="write")

  def _staging_path(self) -> str:
    """Where the staging database is: this client's file, or the instance's."""
    database_path = getattr(self.staging_client, "database_path", None)
    if database_path is not None:
      return str(database_path(self.graph_id))
    return get_staging_duckdb_path(self.graph_id)

  async def stage_to_duckdb(
    self,
    year: int | None = None,
    start_year: int | None = None,
    end_year: int | None = None,
    reset_staging: bool = False,
    duckdb_memory_mb: int | None = None,
    progress_callback: ProgressCallback | None = None,
  ) -> StagingResult:
    """Full rebuild: recreate every schema table in DuckDB from S3 parquet.

    Large tables whose S3 data exceeds the memory threshold are staged in
    per-quarter chunks. Pass `year`, or `start_year`/`end_year` (inclusive).
    `reset_staging=True` deletes the DuckDB staging database first.
    """
    start_time = time.time()
    log_progress = make_progress_logger(progress_callback)

    if year:
      date_filter = f"{year}-*"
    elif start_year or end_year:
      date_filter = f"{start_year or '?'}-{end_year or '?'}"
    else:
      date_filter = "all"
    logger.info(
      f"Starting DuckDB staging for graph {self.graph_id} "
      f"(filed={date_filter}, reset_staging={reset_staging})"
    )

    duckdb_path = self._staging_path()

    try:
      try:
        client = await self._staging_client()
      except Exception as client_err:
        logger.error(
          f"Failed to initialize graph client for {self.graph_id}: {client_err}",
          exc_info=True,
        )
        return StagingResult(
          status="error",
          table_names=[],
          error=f"Graph client initialization failed: {client_err!s}",
          duration_ms=(time.time() - start_time) * 1000,
        )

      if reset_staging:
        log_progress("Resetting DuckDB staging - deleting staging database...")
        try:
          await client.delete_database(self.graph_id, staging_only=True)
          log_progress("DuckDB staging database deleted successfully")
        except Exception as reset_err:
          # Non-fatal: the staging database may not exist yet.
          logger.warning(f"Could not reset staging database: {reset_err}")
          log_progress(f"Reset skipped (staging may not exist): {reset_err}")

      try:
        client = await self._staging_client()
      except Exception as client_err:
        logger.error(
          f"Failed to initialize graph client for {self.graph_id}: {client_err}",
          exc_info=True,
        )
        return StagingResult(
          status="error",
          table_names=[],
          error=f"Graph client initialization failed: {client_err!s}",
          duration_ms=(time.time() - start_time) * 1000,
        )

      logger.info("Step 1: Getting table names from schema...")
      tables_by_type = RoboLedgerContext.get_all_table_names_for_context(
        RoboLedgerContext.SEC_REPOSITORY
      )
      logger.info(f"Schema defines {len(tables_by_type)} tables to stage")

      total_files = 0

      log_progress(f"Step 2: Creating {len(tables_by_type)} DuckDB staging tables...")
      successful_tables, table_infos = await self._create_tables_with_glob(
        tables_by_type,
        client,
        year=year,
        start_year=start_year,
        end_year=end_year,
        duckdb_memory_mb=duckdb_memory_mb,
        progress_callback=log_progress,
      )

      if "Element" in successful_tables:
        await self.stamp_canonical_concepts(client, log_progress)
      if "Entity" in successful_tables:
        await self.stamp_entity_identity(client, log_progress)
        await self.stamp_entity_industry(client, log_progress)

      expected_table_count = len(tables_by_type)
      status = (
        "success" if len(successful_tables) == expected_table_count else "partial"
      )

      logger.info(
        f"Staging status: {status} ({len(successful_tables)}/{expected_table_count} tables)"
      )

      total_rows = sum(info.row_count for info in table_infos.values())
      duration = time.time() - start_time

      logger.info(
        f"DuckDB staging complete in {duration:.2f}s: "
        f"{len(successful_tables)} tables from {total_files} files"
      )

      return StagingResult(
        status=status,
        table_names=successful_tables,
        tables=table_infos,
        total_files=total_files,
        total_rows=total_rows,
        duration_ms=duration * 1000,
        duckdb_path=duckdb_path,
      )

    except Exception as e:
      logger.error(f"DuckDB staging failed: {e}", exc_info=True)
      return StagingResult(
        status="error",
        table_names=[],
        error=str(e),
        duration_ms=(time.time() - start_time) * 1000,
      )

  async def stage_incremental_to_duckdb(
    self,
    year: int | None = None,
    quarter: int | None = None,
    progress_callback: ProgressCallback | None = None,
  ) -> StagingResult:
    """Insert one quarter's files into existing DuckDB tables, deduplicated.

    Idempotent, so it re-reads the whole quarter on every run. Requires a prior
    full staging. `year`/`quarter` default to the current Eastern-time quarter;
    reported row counts are net new rows.
    """
    from robosystems.adapters.sec import get_current_quarter

    start_time = time.time()
    log_progress = make_progress_logger(progress_callback)

    if year is None or quarter is None:
      year, quarter = get_current_quarter()

    quarters_to_scan: list[tuple[int, int]] = [(year, quarter)]

    quarters_str = ", ".join(f"{y}-Q{q}" for y, q in quarters_to_scan)
    logger.info(
      f"Starting incremental DuckDB staging for graph {self.graph_id} "
      f"(quarters: {quarters_str})"
    )

    try:
      client = await self._staging_client()

      existing_tables = await client.list_tables(self.graph_id)
      if not existing_tables:
        return StagingResult(
          status="error",
          table_names=[],
          error=(
            "No existing DuckDB tables found for incremental staging. "
            "Run full staging first via the sec_duckdb_staged asset."
          ),
          duration_ms=(time.time() - start_time) * 1000,
        )

      existing_table_names = {
        t.get("table_name", t) if isinstance(t, dict) else t for t in existing_tables
      }
      log_progress(f"Found {len(existing_table_names)} existing tables in DuckDB")

      tables_by_type = RoboLedgerContext.get_all_table_names_for_context(
        RoboLedgerContext.SEC_REPOSITORY
      )

      successful_tables: list[str] = []
      table_infos: dict[str, TableInfo] = {}
      failed_tables: list[tuple[str, str]] = []
      quarter_has_files = False

      total_tables = len(tables_by_type)
      for i, (table_name, entity_type) in enumerate(tables_by_type.items(), 1):
        if table_name not in existing_table_names:
          log_progress(
            f"[{i}/{total_tables}] Skipped {table_name}: not in DuckDB (no data)"
          )
          successful_tables.append(table_name)
          table_infos[table_name] = TableInfo(
            name=table_name,
            row_count=0,
            file_count=0,
            staged_at=datetime.now(UTC).isoformat(),
            skipped=True,
          )
          continue

        # Only patterns that exist: DuckDB errors on a literal path missing from S3.
        s3_patterns: list[str] = []
        for y, q in quarters_to_scan:
          filed_pattern = f"filed={y}-Q{q}"
          s3_patterns.extend(
            s3_get_table_patterns(
              self.s3_client,
              self.bucket,
              self.source_prefix,
              filed_pattern,
              entity_type,
              table_name,
            )
          )

        if not s3_patterns:
          log_progress(
            f"[{i}/{total_tables}] Skipped {table_name}: no files for any quarter"
          )
          successful_tables.append(table_name)
          table_infos[table_name] = TableInfo(
            name=table_name,
            row_count=0,
            file_count=0,
            staged_at=datetime.now(UTC).isoformat(),
            skipped=True,
          )
          continue

        quarter_has_files = True
        s3_pattern: str | list[str] = (
          s3_patterns[0] if len(s3_patterns) == 1 else s3_patterns
        )

        timeout = get_staging_timeout(table_name)
        is_entity = table_name == "Entity"

        if is_entity:
          # Entity attributes are mutable, so it upserts (DELETE+INSERT); other
          # tables are immutable and insert only new rows.
          log_progress(
            f"[{i}/{total_tables}] UPSERT {table_name} (Q{quarter} {year})..."
          )

          async def entity_upsert_fn() -> tuple[bool, TableInfo | None, str | None]:
            temp_name = f"_entity_upsert_{int(time.monotonic_ns())}"
            try:
              create_resp = await client.create_table(
                graph_id=self.graph_id,
                table_name=temp_name,
                s3_pattern=s3_pattern,
                timeout=timeout,
              )

              if create_resp.get("status") == "failed":
                error = create_resp.get("error", "Unknown error")
                if "No files found" in error:
                  return (
                    True,
                    TableInfo(
                      name=table_name,
                      row_count=0,
                      file_count=0,
                      staged_at=datetime.now(UTC).isoformat(),
                      skipped=True,
                    ),
                    None,
                  )
                try:
                  await client.delete_table(self.graph_id, temp_name)
                except Exception as cleanup_err:
                  logger.debug(
                    f"Could not clean up temp table {temp_name}: {cleanup_err}"
                  )
                return False, None, error

              # Not atomic: rows deleted before an interruption come back on
              # retry, which rebuilds the temp table from S3.
              await client.execute_write(
                graph_id=self.graph_id,
                sql=(
                  f'DELETE FROM "{table_name}" WHERE identifier IN '
                  f'(SELECT identifier FROM "{temp_name}")'
                ),
                timeout=timeout,
              )

              await client.execute_write(
                graph_id=self.graph_id,
                sql=f'INSERT INTO "{table_name}" BY NAME SELECT * FROM "{temp_name}"',
                timeout=timeout,
              )

              count_resp = await client.query_table(
                graph_id=self.graph_id,
                sql=f'SELECT COUNT(*) AS cnt FROM "{temp_name}"',
                timeout=30.0,
              )
              row_count = 0
              rows = count_resp.get("rows", [])
              if rows:
                row_count = rows[0][0]

              try:
                await client.delete_table(self.graph_id, temp_name)
              except Exception as cleanup_err:
                logger.debug(
                  f"Could not clean up temp table {temp_name}: {cleanup_err}"
                )

              log_progress(
                f"[{i}/{total_tables}] Upserted {table_name}: "
                f"{row_count:,} rows (DELETE+INSERT)"
              )

              return (
                True,
                TableInfo(
                  name=table_name,
                  row_count=row_count,
                  file_count=0,
                  staged_at=datetime.now(UTC).isoformat(),
                ),
                None,
              )

            except Exception as e:
              try:
                await client.delete_table(self.graph_id, temp_name)
              except Exception as cleanup_err:
                logger.debug(
                  f"Could not clean up temp table {temp_name}: {cleanup_err}"
                )
              error_str = str(e)
              if "No files found" in error_str:
                return (
                  True,
                  TableInfo(
                    name=table_name,
                    row_count=0,
                    file_count=0,
                    staged_at=datetime.now(UTC).isoformat(),
                    skipped=True,
                  ),
                  None,
                )
              return False, None, error_str

          stage_fn = entity_upsert_fn
        else:
          log_progress(
            f"[{i}/{total_tables}] INSERT {table_name} (Q{quarter} {year})..."
          )

          async def incremental_insert_fn() -> tuple[
            bool, TableInfo | None, str | None
          ]:
            try:
              response = await client.insert_into_table(
                graph_id=self.graph_id,
                table_name=table_name,
                s3_pattern=s3_pattern,
                timeout=timeout,
              )

              if response.get("status") == "failed":
                error = response.get("error", "Unknown error")
                if "No files found" in error:
                  return (
                    True,
                    TableInfo(
                      name=table_name,
                      row_count=0,
                      file_count=0,
                      staged_at=datetime.now(UTC).isoformat(),
                      skipped=True,
                    ),
                    None,
                  )
                return False, None, error

              result_data = response.get("result", {})
              row_count = result_data.get("row_count", 0)
              duration = response.get("duration_seconds", 0)

              log_progress(
                f"[{i}/{total_tables}] Inserted {table_name}: "
                f"{row_count:,} net new rows in {duration:.1f}s"
              )

              return (
                True,
                TableInfo(
                  name=table_name,
                  row_count=row_count,
                  file_count=0,
                  staged_at=datetime.now(UTC).isoformat(),
                ),
                None,
              )

            except Exception as e:
              error_str = str(e)
              if "No files found" in error_str:
                return (
                  True,
                  TableInfo(
                    name=table_name,
                    row_count=0,
                    file_count=0,
                    staged_at=datetime.now(UTC).isoformat(),
                    skipped=True,
                  ),
                  None,
                )
              return False, None, error_str

          stage_fn = incremental_insert_fn

        success, table_info, error = await self._stage_table_with_retry(
          table_name=table_name,
          stage_fn=stage_fn,
          graph_client=client,
          log_progress=log_progress,
          table_index=i,
          total_tables=total_tables,
          drop_on_retry=False,
        )

        if success and table_info:
          successful_tables.append(table_name)
          table_infos[table_name] = table_info
        else:
          failed_tables.append((table_name, error or "Unknown error"))

      if "Element" in existing_table_names:
        await self.stamp_canonical_concepts(client, log_progress)
      # After the Entity upsert above, which writes back the rows' frozen values.
      if "Entity" in existing_table_names:
        await self.stamp_entity_identity(client, log_progress)
        await self.stamp_entity_industry(client, log_progress)

      if not quarter_has_files:
        logger.warning(
          f"Incremental staging for {self.graph_id} found no files for "
          f"{quarters_str}; nothing was staged"
        )

      status = "success" if len(successful_tables) == total_tables else "partial"
      total_rows = sum(info.row_count for info in table_infos.values())
      duration = time.time() - start_time

      logger.info(
        f"Incremental staging complete in {duration:.2f}s: "
        f"{len(successful_tables)}/{total_tables} tables, {total_rows:,} net new rows"
      )

      return StagingResult(
        status=status,
        table_names=successful_tables,
        tables=table_infos,
        total_rows=total_rows,
        duration_ms=duration * 1000,
        duckdb_path=self._staging_path(),
        error=f"failed tables: {failed_tables}" if failed_tables else None,
      )

    except Exception as e:
      logger.error(f"Incremental staging failed: {e}", exc_info=True)
      return StagingResult(
        status="error",
        table_names=[],
        error=str(e),
        duration_ms=(time.time() - start_time) * 1000,
      )

  async def stamp_canonical_concepts(
    self,
    client: StagingClient,
    log_progress: ProgressCallback | None = None,
  ) -> tuple[int, int]:
    """Set Element.canonical_concept from the curated qname table, every row.

    Runs after every stage, full or incremental, so a table edit reaches rows
    staged before it. Rows whose qname is not in the table are cleared.
    Returns (rows stamped, rows cleared).
    """
    from robosystems.adapters.sec.taxonomy import canonical_element_map

    mapping = canonical_element_map()
    qnames = list(mapping)
    concepts = [mapping[q] for q in qnames]
    # A table edit can rewrite most of the 8M+ rows, so it gets the large-table
    # budget: a timeout here fails the stage and stops the nightly chain.
    timeout = LARGE_TABLE_STAGING_TIMEOUT
    started = time.time()

    stamped = await client.execute_write(
      graph_id=self.graph_id,
      sql=(
        'UPDATE "Element" SET canonical_concept = m.concept, '
        "canonical_confidence = 1.0 "
        "FROM (SELECT unnest(?::VARCHAR[]) AS qname, "
        "unnest(?::VARCHAR[]) AS concept) AS m "
        'WHERE "Element".qname = m.qname '
        'AND ("Element".canonical_concept IS DISTINCT FROM m.concept '
        'OR "Element".canonical_confidence IS DISTINCT FROM 1.0)'
      ),
      parameters=[qnames, concepts],
      timeout=timeout,
    )
    cleared = await client.execute_write(
      graph_id=self.graph_id,
      sql=(
        'UPDATE "Element" SET canonical_concept = NULL, '
        "canonical_confidence = NULL "
        "WHERE canonical_concept IS NOT NULL "
        "AND qname NOT IN (SELECT unnest(?::VARCHAR[]))"
      ),
      parameters=[qnames],
      timeout=timeout,
    )

    def _count(response: dict) -> int:
      rows = response.get("rows") or []
      return int(rows[0][0]) if rows and rows[0] else 0

    counts = (_count(stamped), _count(cleared))
    message = (
      f"Canonical concepts: {counts[0]:,} Element rows stamped, "
      f"{counts[1]:,} cleared ({len(qnames)} qnames) "
      f"in {time.time() - started:.1f}s"
    )
    logger.info(message)
    if log_progress:
      log_progress(message)
    return counts

  async def stamp_entity_identity(
    self,
    client: StagingClient,
    log_progress: ProgressCallback | None = None,
  ) -> int:
    """Set each listed filer's ticker and name on Entity from the catalog index.

    The catalog decides a filer's current ticker; staging follows it, so the two
    cannot disagree. A filer's predecessors take its ticker too, so a lookup by
    ticker spans the registrants one company has filed under, and a filer the
    catalog released from a ticker gives it up. Runs after every stage. A
    catalog that cannot be read skips the stamp: the rows stay as they were,
    and a missing stamp must not stop the nightly chain. Returns rows stamped.
    """
    try:
      text = await asyncio.to_thread(
        S3Client().read_string, env.PUBLIC_DATA_BUCKET, FILING_CATALOG_INDEX_KEY
      )
      index = json.loads(text) if text else {}
    except Exception as e:
      logger.warning(f"Catalog index unavailable, Entity stamp skipped: {e}")
      return 0
    identities, released = entity_identities(index)
    if not identities:
      return 0

    started = time.time()
    response = await client.execute_write(
      graph_id=self.graph_id,
      sql=(
        'UPDATE "Entity" SET ticker = m.ticker, name = COALESCE(m.name, "Entity".name) '
        "FROM (SELECT unnest(?::VARCHAR[]) AS cik, unnest(?::VARCHAR[]) AS ticker, "
        "unnest(?::VARCHAR[]) AS name) AS m "
        'WHERE "Entity".cik = m.cik AND "Entity".scheme = ? '
        'AND ("Entity".ticker IS DISTINCT FROM m.ticker '
        'OR "Entity".name IS DISTINCT FROM COALESCE(m.name, "Entity".name))'
      ),
      parameters=[
        [cik for cik, _, _ in identities],
        [ticker for _, ticker, _ in identities],
        [name for _, _, name in identities],
        CIK_SCHEME,
      ],
      timeout=get_staging_timeout("Entity"),
    )
    result_rows = response.get("rows") or []
    stamped = int(result_rows[0][0]) if result_rows and result_rows[0] else 0
    cleared = 0
    if released:
      response = await client.execute_write(
        graph_id=self.graph_id,
        sql=(
          'UPDATE "Entity" SET ticker = NULL '
          "FROM (SELECT unnest(?::VARCHAR[]) AS cik, "
          "unnest(?::VARCHAR[]) AS ticker) AS m "
          'WHERE "Entity".cik = m.cik AND "Entity".scheme = ? '
          'AND upper("Entity".ticker) = m.ticker'
        ),
        parameters=[
          [cik for cik, _ in released],
          [ticker for _, ticker in released],
          CIK_SCHEME,
        ],
        timeout=get_staging_timeout("Entity"),
      )
      result_rows = response.get("rows") or []
      cleared = int(result_rows[0][0]) if result_rows and result_rows[0] else 0
    message = (
      f"Entity identity: {stamped:,} rows stamped from {len(identities):,} catalog "
      f"filers and predecessors, {cleared:,} released from a ticker "
      f"in {time.time() - started:.1f}s"
    )
    logger.info(message)
    if log_progress:
      log_progress(message)
    return stamped

  async def stamp_entity_industry(
    self,
    client: StagingClient,
    log_progress: ProgressCallback | None = None,
  ) -> tuple[int, int]:
    """Place the filers in the industry classification, from its curated tables.

    Rebuilds the ``Industry`` nodes and the ``ENTITY_HAS_INDUSTRY`` edges, and sets
    ``Entity.industry`` to each filer's primary industry. The join is on the CIK:
    the tables' ticker and name only record who a row was written about. A filer
    the tables do not place is cleared, so the column never holds the SIC
    description the filing's projection wrote. Runs after every stage, so an edit
    to the tables reaches every row. Four writes, not one transaction: a failure
    between them fails the stage, and the next run rebuilds all of it. Returns
    (edges written, Entity rows changed), so an unchanged rerun reports 0 changed.
    """
    from robosystems.taxonomy import industries as vocabulary

    by_id = vocabulary.load_industries()
    nodes = [n for n in by_id.values() if not n["replaced_by"]]
    placements = vocabulary.load_companies()

    # The tables' checker holds every node's parents to exist.
    def ancestor(node_id: str, depth: int) -> str | None:
      lineage = vocabulary.lineage(node_id)
      return by_id[lineage[depth]]["label"] if len(lineage) > depth else None

    timeout = get_staging_timeout("Entity")
    started = time.time()

    await client.execute_write(
      graph_id=self.graph_id,
      sql=(
        'CREATE OR REPLACE TABLE "Industry" AS SELECT '
        "unnest(?::VARCHAR[]) AS identifier, unnest(?::VARCHAR[]) AS label, "
        "unnest(?::VARCHAR[]) AS level, unnest(?::VARCHAR[]) AS parent, "
        "unnest(?::VARCHAR[]) AS sector, unnest(?::VARCHAR[]) AS subsector, "
        "unnest(?::VARCHAR[]) AS industry, unnest(?::BOOLEAN[]) AS carried"
      ),
      parameters=[
        [n["id"] for n in nodes],
        [n["label"] for n in nodes],
        [n["level"] for n in nodes],
        [n["parent"] or None for n in nodes],
        [ancestor(n["id"], 0) for n in nodes],
        [ancestor(n["id"], 1) for n in nodes],
        [ancestor(n["id"], 2) for n in nodes],
        [n["carried"] == "yes" for n in nodes],
      ],
      timeout=timeout,
    )
    edges = await client.execute_write(
      graph_id=self.graph_id,
      sql=(
        'CREATE OR REPLACE TABLE "ENTITY_HAS_INDUSTRY" AS '
        "SELECT DISTINCT e.identifier AS src, m.industry AS dst, m.is_primary, "
        "m.method, m.confidence, m.review "
        "FROM (SELECT unnest(?::VARCHAR[]) AS cik, unnest(?::VARCHAR[]) AS industry, "
        "unnest(?::BOOLEAN[]) AS is_primary, unnest(?::VARCHAR[]) AS method, "
        "unnest(?::VARCHAR[]) AS confidence, unnest(?::BOOLEAN[]) AS review) AS m "
        'JOIN "Entity" e ON e.cik = m.cik AND e.scheme = ?'
      ),
      parameters=[
        [p["cik"] for p in placements],
        [p["industry"] for p in placements],
        [p["primary"] == "yes" for p in placements],
        [p["method"] for p in placements],
        [p["confidence"] for p in placements],
        [p["review"] == "yes" for p in placements],
        CIK_SCHEME,
      ],
      timeout=timeout,
    )
    primaries = [p for p in placements if p["primary"] == "yes"]
    ciks = [p["cik"] for p in primaries]
    stamped = await client.execute_write(
      graph_id=self.graph_id,
      sql=(
        'UPDATE "Entity" SET industry = m.industry '
        "FROM (SELECT unnest(?::VARCHAR[]) AS cik, "
        "unnest(?::VARCHAR[]) AS industry) AS m "
        'WHERE "Entity".cik = m.cik AND "Entity".scheme = ? '
        'AND "Entity".industry IS DISTINCT FROM m.industry'
      ),
      parameters=[ciks, [p["industry"] for p in primaries], CIK_SCHEME],
      timeout=timeout,
    )
    await client.execute_write(
      graph_id=self.graph_id,
      sql=(
        'UPDATE "Entity" SET industry = NULL WHERE industry IS NOT NULL '
        "AND (scheme IS DISTINCT FROM ? OR cik IS NULL "
        "OR cik NOT IN (SELECT unnest(?::VARCHAR[])))"
      ),
      parameters=[CIK_SCHEME, ciks],
      timeout=timeout,
    )

    def _count(response: dict) -> int:
      rows = response.get("rows") or []
      return int(rows[0][0]) if rows and rows[0] else 0

    counts = (_count(edges), _count(stamped))
    message = (
      f"Industry: {len(nodes)} nodes, {counts[0]:,} filer edges, "
      f"{counts[1]:,} Entity rows changed, {len(primaries):,} filers placed "
      f"in {time.time() - started:.1f}s"
    )
    logger.info(message)
    if log_progress:
      log_progress(message)
    return counts

  # Chunking threshold when the DuckDB memory limit is unknown.
  DEFAULT_CHUNKING_THRESHOLD_BYTES = 15 * 1024 * 1024 * 1024  # 15 GiB

  # A single-shot CREATE TABLE from S3 must fit in DuckDB memory to decompress.
  CHUNKING_MEMORY_FRACTION = 0.50

  def _get_chunking_threshold_bytes(self, duckdb_memory_mb: int | None) -> int:
    """Byte size above which a table is staged in per-quarter chunks."""
    if duckdb_memory_mb and duckdb_memory_mb > 0:
      threshold = int(duckdb_memory_mb * 1024 * 1024 * self.CHUNKING_MEMORY_FRACTION)
      logger.info(
        f"Chunking threshold: {threshold / (1024**3):.1f} GiB "
        f"({int(self.CHUNKING_MEMORY_FRACTION * 100)}% of {duckdb_memory_mb}MB DuckDB memory)"
      )
      return threshold
    logger.info(
      f"Chunking threshold: {self.DEFAULT_CHUNKING_THRESHOLD_BYTES / (1024**3):.0f} GiB (default)"
    )
    return self.DEFAULT_CHUNKING_THRESHOLD_BYTES

  def _get_table_s3_size_bytes(
    self,
    entity_type: str,
    table_name: str,
    start_year: int,
    end_year: int,
  ) -> int:
    """Total S3 parquet bytes for a table over the years (inclusive), per quarter prefix."""
    total_bytes = 0
    boto_client = self.s3_client.s3_client

    for y in range(start_year, end_year + 1):
      for q in range(1, 5):
        prefix = f"{self.source_prefix}/filed={y}-Q{q}/{entity_type}/{table_name}/"
        try:
          paginator = boto_client.get_paginator("list_objects_v2")
          for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
              total_bytes += obj.get("Size", 0)
        except Exception:
          continue

    return total_bytes

  def _years_with_files(
    self, entity_type: str, table_name: str, start_year: int, end_year: int
  ) -> list[int]:
    """The years of the range that hold a file for the table.

    A year that cannot be listed is kept, and so is the whole range when no
    year holds a file: the read then says so itself.
    """
    boto_client = self.s3_client.s3_client
    years = list(range(start_year, end_year + 1))
    found: list[int] = []
    for y in years:
      try:
        holds = any(
          boto_client.list_objects_v2(
            Bucket=self.bucket,
            Prefix=f"{self.source_prefix}/filed={y}-Q{q}/{entity_type}/{table_name}/",
            MaxKeys=1,
          ).get("KeyCount", 0)
          for q in range(1, 5)
        )
      except Exception:
        holds = True
      if holds:
        found.append(y)
    return found or years

  async def _stage_table_with_retry(
    self,
    table_name: str,
    stage_fn,
    graph_client: StagingClient,
    log_progress: ProgressCallback,
    table_index: int,
    total_tables: int,
    drop_on_retry: bool = True,
  ) -> tuple[bool, TableInfo | None, str | None]:
    """Retry `stage_fn` with linear backoff, dropping the partial table between tries.

    Pass `drop_on_retry=False` when `stage_fn` manages its own temp tables (the
    Entity upsert, incremental inserts): dropping the main table there destroys data.
    """
    last_error: str | None = None

    for attempt in range(STAGING_MAX_RETRIES):
      success, table_info, error = await stage_fn()

      if success:
        return success, table_info, error

      last_error = error

      if attempt < STAGING_MAX_RETRIES - 1:
        backoff = STAGING_RETRY_BACKOFF_BASE * (attempt + 1)
        log_progress(
          f"[{table_index}/{total_tables}] {table_name} failed: {error}. "
          f"Retry {attempt + 2}/{STAGING_MAX_RETRIES} in {backoff}s..."
        )

        if drop_on_retry:
          try:
            await graph_client.delete_table(self.graph_id, table_name)
            logger.debug(f"Dropped partial table {table_name} before retry")
          except Exception as drop_err:
            logger.debug(f"Could not drop table {table_name} before retry: {drop_err}")

        # The boost lives in Graph API memory and is lost if the container
        # restarted (e.g. OOM); re-applying is idempotent.
        try:
          await graph_client.boost_memory(self.graph_id, target="duckdb")
          logger.info(
            f"Re-verified DuckDB memory boost for {self.graph_id} before retry"
          )
        except Exception as boost_err:
          logger.warning(f"Could not re-verify memory boost before retry: {boost_err}")

        await asyncio.sleep(backoff)
      else:
        log_progress(
          f"[{table_index}/{total_tables}] {table_name} failed after "
          f"{STAGING_MAX_RETRIES} attempts: {error}"
        )

    return False, None, f"Failed after {STAGING_MAX_RETRIES} attempts: {last_error}"

  async def _stage_table_chunked(
    self,
    table_name: str,
    entity_type: str,
    chunk_start_year: int,
    chunk_end_year: int,
    graph_client: StagingClient,
    log_progress: ProgressCallback | None = None,
    table_index: int = 0,
    total_tables: int = 0,
  ) -> tuple[bool, TableInfo | None, str | None]:
    """Stage a large table quarter by quarter into a deduplicating accumulator.

    The first quarter becomes the accumulator; each later quarter inserts rows
    WHERE NOT EXISTS on the dedup key; the accumulator then replaces the table.
    NOT EXISTS rather than GROUP BY: DuckDB's hash aggregate cannot spill large
    state and OOMs at 10M+ groups, while the anti-join's key set spills fine.
    """
    if log_progress is None:
      log_progress = make_progress_logger(None)
    timeout = get_staging_timeout(table_name)
    total_raw_rows = 0
    accumulator_name = f"{table_name}__acc"
    columns: list[str] | None = None
    accumulator_rows = 0
    current_temp: str | None = None

    # A previous table's OOM may have restarted the Graph API and dropped the boost.
    try:
      await graph_client.boost_memory(self.graph_id, target="duckdb")
    except Exception as boost_err:
      logger.warning(
        f"Could not re-verify memory boost for chunked staging: {boost_err}"
      )

    quarters: list[tuple[int, int]] = []
    for y in range(chunk_start_year, chunk_end_year + 1):
      for q in range(1, 5):
        quarters.append((y, q))

    try:
      for year_val, q in quarters:
        quarter_pattern = (
          f"s3://{self.bucket}/{self.source_prefix}/"
          f"filed={year_val}-Q{q}/{entity_type}/{table_name}/*.parquet"
        )
        temp_name = f"{table_name}__{year_val}_Q{q}"
        current_temp = temp_name

        try:
          response = await graph_client.create_table(
            graph_id=self.graph_id,
            table_name=temp_name,
            s3_pattern=quarter_pattern,
            timeout=timeout,
          )

          if response.get("status") == "failed":
            error = response.get("error", "Unknown error")
            if "No files found" in error:
              continue
            await self._cleanup_temp_tables(graph_client, [accumulator_name, temp_name])
            return False, None, f"{table_name} {year_val}-Q{q}: {error}"

        except Exception as e:
          if "No files found" in str(e):
            continue
          await self._cleanup_temp_tables(graph_client, [accumulator_name, temp_name])
          return False, None, f"{table_name} {year_val}-Q{q}: {e}"

        result = response.get("result", {})
        rows = result.get("row_count", 0)
        dl_duration = response.get(
          "duration_seconds", result.get("duration_seconds", 0)
        )
        total_raw_rows += rows

        if columns is None:
          try:
            probe_result = await graph_client.query_table(
              graph_id=self.graph_id,
              sql=f'SELECT * FROM "{temp_name}" LIMIT 0',
              timeout=30.0,
            )
            columns = probe_result.get("columns", [])
          except Exception as e:
            await self._cleanup_temp_tables(graph_client, [temp_name])
            return False, None, f"{table_name} schema probe failed: {e}"

          rename_sql = f'ALTER TABLE "{temp_name}" RENAME TO "{accumulator_name}"'
          await graph_client.execute_write(
            graph_id=self.graph_id, sql=rename_sql, timeout=30.0
          )
          current_temp = None
          accumulator_rows = rows
          log_progress(
            f"  {table_name} {year_val}-Q{q}: {rows:,} rows in {dl_duration:.1f}s "
            f"(accumulator initialized)"
          )
          continue

        if "identifier" in columns:
          dedup_where = (
            f'WHERE NOT EXISTS (SELECT 1 FROM "{accumulator_name}" a '
            f'WHERE a."identifier" = t."identifier")'
          )
        elif "src" in columns and "dst" in columns:
          dedup_where = (
            f'WHERE NOT EXISTS (SELECT 1 FROM "{accumulator_name}" a '
            f'WHERE a."src" = t."src" AND a."dst" = t."dst")'
          )
        else:
          dedup_where = ""

        # By name, never by position: a quarter's files can carry columns an
        # earlier quarter's did not (a table that gained columns since those
        # files were written). The accumulator takes any it lacks, and a
        # column this quarter lacks is null.
        try:
          described = await graph_client.query_table(
            graph_id=self.graph_id,
            sql=(
              "SELECT column_name, data_type FROM information_schema.columns "
              f"WHERE table_schema = 'main' AND table_name = '{temp_name}' "
              "ORDER BY ordinal_position"
            ),
            timeout=30.0,
          )
          for name, kind in described.get("rows", []):
            if name not in columns:
              await graph_client.execute_write(
                graph_id=self.graph_id,
                sql=f'ALTER TABLE "{accumulator_name}" ADD COLUMN "{name}" {kind}',
                timeout=30.0,
              )
              columns.append(name)
        except Exception as e:
          await self._cleanup_temp_tables(graph_client, [accumulator_name, temp_name])
          return False, None, f"{table_name} {year_val}-Q{q} columns not taken: {e}"

        insert_sql = (
          f'INSERT INTO "{accumulator_name}" BY NAME '
          f'SELECT t.* FROM "{temp_name}" t {dedup_where}'
        )

        merge_start = time.monotonic()
        await graph_client.execute_write(
          graph_id=self.graph_id, sql=insert_sql, timeout=float(timeout)
        )
        merge_elapsed = time.monotonic() - merge_start

        count_result = await graph_client.query_table(
          graph_id=self.graph_id,
          sql=f'SELECT COUNT(*) as cnt FROM "{accumulator_name}"',
          timeout=30.0,
        )
        new_acc_rows = count_result.get("rows", [[0]])[0][0]
        added = new_acc_rows - accumulator_rows

        log_progress(
          f"  {table_name} {year_val}-Q{q}: +{rows:,} raw, "
          f"+{added:,} new -> {new_acc_rows:,} total "
          f"(dl {dl_duration:.1f}s, dedup {merge_elapsed:.1f}s)"
        )

        accumulator_rows = new_acc_rows

        try:
          await graph_client.delete_table(self.graph_id, temp_name)
          current_temp = None
        except Exception:
          pass

      if columns is None:
        return (
          True,
          TableInfo(
            name=table_name,
            row_count=0,
            file_count=0,
            staged_at=datetime.now(UTC).isoformat(),
            skipped=True,
          ),
          None,
        )

      drop_sql = f'DROP TABLE IF EXISTS "{table_name}"'
      await graph_client.execute_write(
        graph_id=self.graph_id, sql=drop_sql, timeout=30.0
      )

      rename_sql = f'ALTER TABLE "{accumulator_name}" RENAME TO "{table_name}"'
      await graph_client.execute_write(
        graph_id=self.graph_id, sql=rename_sql, timeout=30.0
      )

      log_progress(
        f"[{table_index}/{total_tables}] Staged {table_name}: "
        f"{accumulator_rows:,} rows (from {total_raw_rows:,} raw across "
        f"{chunk_end_year - chunk_start_year + 1} years)"
      )

      return (
        True,
        TableInfo(
          name=table_name,
          row_count=accumulator_rows,
          file_count=0,
          staged_at=datetime.now(UTC).isoformat(),
        ),
        None,
      )

    except Exception as e:
      cleanup = [accumulator_name]
      if current_temp:
        cleanup.append(current_temp)
      await self._cleanup_temp_tables(graph_client, cleanup)
      return False, None, f"{table_name} failed: {e}"

  async def _cleanup_temp_tables(
    self, graph_client: StagingClient, temp_tables: list[str]
  ) -> None:
    for temp_name in temp_tables:
      try:
        await graph_client.delete_table(self.graph_id, temp_name)
      except Exception as e:
        logger.warning(f"Could not drop temp table {temp_name}: {e}")

  async def _create_tables_with_glob(
    self,
    tables: dict[str, str],
    graph_client: StagingClient,
    year: int | None = None,
    start_year: int | None = None,
    end_year: int | None = None,
    duckdb_memory_mb: int | None = None,
    progress_callback: ProgressCallback | None = None,
  ) -> tuple[list[str], dict[str, TableInfo]]:
    """Create DuckDB tables from S3 globs; `tables` maps table name → entity type.

    LARGE_STAGING_TABLES over the memory threshold are chunked by quarter.
    Raises RuntimeError if any table fails.
    """
    successful_tables: list[str] = []
    table_infos: dict[str, TableInfo] = {}
    failed_tables: list[tuple[str, str]] = []
    skipped_tables: list[str] = []

    year_range_patterns: bool = False
    filed_pattern: str = "filed=*-Q*"
    range_start: int = 2009
    range_end: int = datetime.now(UTC).year
    if year:
      filed_pattern = f"filed={year}-Q*"
    elif start_year is not None or end_year is not None:
      range_start = start_year or 2009
      range_end = end_year or datetime.now(UTC).year
      year_range_patterns = True

    log_progress = make_progress_logger(progress_callback)

    chunking_threshold = self._get_chunking_threshold_bytes(duckdb_memory_mb)

    total_tables = len(tables)
    for i, (table_name, entity_type) in enumerate(tables.items(), 1):
      is_large = table_name in LARGE_STAGING_TABLES

      timeout = get_staging_timeout(table_name)

      needs_chunking = False
      chunk_start = year if year else range_start
      chunk_end = year if year else range_end
      if is_large:
        s3_size = self._get_table_s3_size_bytes(
          entity_type, table_name, chunk_start, chunk_end
        )
        s3_size_gib = s3_size / (1024**3)
        threshold_gib = chunking_threshold / (1024**3)
        if s3_size > chunking_threshold:
          needs_chunking = True
          log_progress(
            f"[{i}/{total_tables}] Staging {table_name} "
            f"({s3_size_gib:.1f} GiB > {threshold_gib:.1f} GiB threshold, chunked by quarter) "
            f"(timeout={timeout}s)..."
          )
        else:
          log_progress(
            f"[{i}/{total_tables}] Staging {table_name} (large table, "
            f"{s3_size_gib:.1f} GiB) (timeout={timeout}s)..."
          )

      if needs_chunking:
        # No retries: a retry re-downloads everything and compounds disk use.
        success, table_info, error = await self._stage_table_chunked(
          table_name=table_name,
          entity_type=entity_type,
          chunk_start_year=chunk_start,
          chunk_end_year=chunk_end,
          graph_client=graph_client,
          log_progress=log_progress,
          table_index=i,
          total_tables=total_tables,
        )
      else:
        if year_range_patterns:
          # DuckDB refuses the whole read when one glob of a list matches
          # nothing, so a year with no files would pass the table over.
          s3_pattern_list: list[str] = []
          for y in self._years_with_files(
            entity_type, table_name, range_start, range_end
          ):
            base = (
              f"s3://{self.bucket}/{self.source_prefix}/"
              f"filed={y}-Q*/{entity_type}/{table_name}"
            )
            s3_pattern_list.append(f"{base}/*.parquet")
          s3_pattern: str | list[str] = s3_pattern_list
        else:
          base = (
            f"s3://{self.bucket}/{self.source_prefix}/"
            f"{filed_pattern}/{entity_type}/{table_name}"
          )
          s3_pattern = f"{base}/*.parquet"

        if not is_large:
          log_progress(
            f"[{i}/{total_tables}] Staging {table_name} (timeout={timeout}s)..."
          )

        async def standard_stage_fn() -> tuple[bool, TableInfo | None, str | None]:
          try:
            response = await graph_client.create_table(
              graph_id=self.graph_id,
              table_name=table_name,
              s3_pattern=s3_pattern,
              timeout=timeout,
            )

            if response.get("status") == "failed":
              error = response.get("error", "Unknown error")
              if "No files found" in error:
                return (
                  True,
                  TableInfo(
                    name=table_name,
                    row_count=0,
                    file_count=0,
                    staged_at=datetime.now(UTC).isoformat(),
                    skipped=True,
                  ),
                  None,
                )
              return False, None, error

            result = response.get("result", {})
            duration = response.get(
              "duration_seconds", result.get("duration_seconds", 0)
            )
            row_count = result.get("row_count", 0)

            log_progress(
              f"[{i}/{total_tables}] Staged {table_name}: {row_count:,} rows in {duration:.1f}s"
            )

            return (
              True,
              TableInfo(
                name=table_name,
                row_count=row_count,
                file_count=0,
                staged_at=datetime.now(UTC).isoformat(),
              ),
              None,
            )

          except Exception as e:
            error_str = str(e)
            if "No files found" in error_str:
              return (
                True,
                TableInfo(
                  name=table_name,
                  row_count=0,
                  file_count=0,
                  staged_at=datetime.now(UTC).isoformat(),
                  skipped=True,
                ),
                None,
              )
            return False, None, error_str

        success, table_info, error = await self._stage_table_with_retry(
          table_name=table_name,
          stage_fn=standard_stage_fn,
          graph_client=graph_client,
          log_progress=log_progress,
          table_index=i,
          total_tables=total_tables,
        )

      if success and table_info:
        if table_info.skipped:
          log_progress(
            f"[{i}/{total_tables}] Skipped {table_name}: no files (optional)"
          )
          skipped_tables.append(table_name)
        successful_tables.append(table_name)
        table_infos[table_name] = table_info
      else:
        logger.error(f"Failed to create DuckDB table {table_name}: {error}")
        if progress_callback:
          progress_callback(f"[{i}/{total_tables}] FAILED {table_name}: {error}")
        failed_tables.append((table_name, error or "Unknown error"))

    if skipped_tables:
      logger.info(
        f"Skipped {len(skipped_tables)} tables with no files: {skipped_tables}"
      )

    if failed_tables:
      logger.warning(
        f"DuckDB table creation: {len(successful_tables)} succeeded, "
        f"{len(failed_tables)} failed"
      )
      for tbl_name, error in failed_tables:
        logger.error(f"  Failed: {tbl_name} - {error}")

      raise RuntimeError(
        f"Failed to create {len(failed_tables)} DuckDB tables: "
        f"{[t[0] for t in failed_tables]}"
      )

    return successful_tables, table_infos
