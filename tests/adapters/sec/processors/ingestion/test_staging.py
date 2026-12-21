"""Tests for DuckDB staging operations.

Tests DuckDBStager initialization, stage_to_duckdb, stage_incremental_to_duckdb,
retry logic, and error handling.
"""

import json
from unittest.mock import AsyncMock, patch

import pytest

from robosystems.adapters.sec.processors.ingestion.models import (
  LARGE_TABLE_STAGING_TIMEOUT,
  STAGING_MAX_RETRIES,
  TableInfo,
)


@pytest.fixture(autouse=True)
def _industry_stamp_off(request):
  """The industry stamp runs after every stage and has its own tests below; the
  staging tests here drive a mocked client it cannot read a count from."""
  if request.node.get_closest_marker("industry_stamp"):
    yield
    return
  with patch(
    "robosystems.adapters.sec.processors.ingestion.staging.DuckDBStager"
    ".stamp_entity_industry",
    AsyncMock(return_value=(0, 0)),
  ):
    yield


def _make_stager():
  """Create a DuckDBStager with mocked dependencies."""
  with (
    patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client"),
    patch("robosystems.adapters.sec.processors.ingestion.staging.env") as mock_env,
  ):
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"
    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager(graph_id="sec", source_prefix="sec/processed")
  return stager


@pytest.mark.unit
class TestDuckDBStagerInit:
  """Tests for DuckDBStager initialization."""

  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  def test_default_init(self, mock_env, mock_s3_client):
    """Default initialization sets expected attributes."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"
    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    assert stager.graph_id == "sec"
    assert stager.source_prefix == "sec/processed"
    assert stager.bucket == "test-bucket"

  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  def test_custom_init(self, mock_env, mock_s3_client):
    """Custom initialization overrides defaults."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"
    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager(graph_id="custom_db", source_prefix="custom/prefix")
    assert stager.graph_id == "custom_db"
    assert stager.source_prefix == "custom/prefix"


@pytest.mark.unit
class TestStageToDuckDBGraphClientError:
  """Tests for stage_to_duckdb when graph client fails."""

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_graph_client_init_failure(
    self, mock_env, mock_s3_client, mock_get_client
  ):
    """Returns error when graph client fails to initialize."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"
    mock_get_client.side_effect = RuntimeError("Connection refused")

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    result = await stager.stage_to_duckdb()

    assert result.status == "error"
    assert "Graph client initialization failed" in result.error


@pytest.mark.unit
class TestStageToDuckDBGlobMode:
  """Tests for stage_to_duckdb in glob mode."""

  @pytest.mark.asyncio
  @patch(
    "robosystems.adapters.sec.processors.ingestion.staging.get_staging_duckdb_path"
  )
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.RoboLedgerContext")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_successful_glob_staging(
    self,
    mock_env,
    mock_s3_client,
    mock_context,
    mock_get_client,
    mock_duckdb_path,
  ):
    """Successful glob staging returns success with table info."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"
    mock_duckdb_path.return_value = "/data/staging/sec.duckdb"

    # Schema returns 2 tables
    mock_context.get_all_table_names_for_context.return_value = {
      "Entity": "nodes",
      "Report": "nodes",
    }
    mock_context.SEC_REPOSITORY = "sec"

    # Graph client mock
    mock_client = AsyncMock()
    mock_get_client.return_value = mock_client

    # create_table returns success for each table
    mock_client.create_table.return_value = {
      "status": "success",
      "result": {"row_count": 100, "duration_seconds": 1.5},
      "duration_seconds": 1.5,
    }

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    result = await stager.stage_to_duckdb()

    assert result.status == "success"
    assert len(result.table_names) == 2
    assert "Entity" in result.table_names
    assert "Report" in result.table_names
    assert result.total_rows == 200  # 100 per table

  @pytest.mark.asyncio
  @patch(
    "robosystems.adapters.sec.processors.ingestion.staging.get_staging_duckdb_path"
  )
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.RoboLedgerContext")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_no_files_found_skips_table(
    self,
    mock_env,
    mock_s3_client,
    mock_context,
    mock_get_client,
    mock_duckdb_path,
  ):
    """Tables with no files are skipped successfully."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"
    mock_duckdb_path.return_value = "/data/staging/sec.duckdb"

    mock_context.get_all_table_names_for_context.return_value = {
      "Entity": "nodes",
    }
    mock_context.SEC_REPOSITORY = "sec"

    mock_client = AsyncMock()
    mock_get_client.return_value = mock_client
    mock_client.create_table.return_value = {
      "status": "failed",
      "error": "No files found matching pattern",
    }

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    result = await stager.stage_to_duckdb()

    assert result.status == "success"
    assert "Entity" in result.table_names

  @pytest.mark.asyncio
  @patch(
    "robosystems.adapters.sec.processors.ingestion.staging.get_staging_duckdb_path"
  )
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.RoboLedgerContext")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_year_filter(
    self,
    mock_env,
    mock_s3_client,
    mock_context,
    mock_get_client,
    mock_duckdb_path,
  ):
    """Year parameter filters S3 patterns correctly."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"
    mock_duckdb_path.return_value = "/data/staging/sec.duckdb"

    mock_context.get_all_table_names_for_context.return_value = {
      "Entity": "nodes",
    }
    mock_context.SEC_REPOSITORY = "sec"

    mock_client = AsyncMock()
    mock_get_client.return_value = mock_client
    mock_client.create_table.return_value = {
      "status": "success",
      "result": {"row_count": 50},
      "duration_seconds": 1.0,
    }

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    result = await stager.stage_to_duckdb(year=2024)

    assert result.status == "success"
    # Verify the S3 pattern uses the year filter
    create_call = mock_client.create_table.call_args
    s3_pattern = create_call.kwargs["s3_pattern"]
    assert "filed=2024-Q*" in s3_pattern


@pytest.mark.unit
class TestStageTableWithRetry:
  """Tests for _stage_table_with_retry retry logic."""

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.asyncio.sleep")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_retry_on_failure(self, mock_env, mock_s3_client, mock_sleep):
    """Retries with exponential backoff on failure."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    mock_client = AsyncMock()

    call_count = 0

    async def stage_fn():
      nonlocal call_count
      call_count += 1
      if call_count < 3:
        return False, None, f"Error attempt {call_count}"
      return (
        True,
        TableInfo(name="Entity", row_count=100, file_count=1, staged_at="now"),
        None,
      )

    success, info, error = await stager._stage_table_with_retry(
      table_name="Entity",
      stage_fn=stage_fn,
      graph_client=mock_client,
      log_progress=lambda msg: None,
      table_index=1,
      total_tables=1,
    )

    assert success is True
    assert info.row_count == 100
    assert call_count == 3

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.asyncio.sleep")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_all_retries_exhausted(self, mock_env, mock_s3_client, mock_sleep):
    """Returns failure after all retries are exhausted."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    mock_client = AsyncMock()

    async def always_fail():
      return False, None, "Persistent error"

    success, info, error = await stager._stage_table_with_retry(
      table_name="Entity",
      stage_fn=always_fail,
      graph_client=mock_client,
      log_progress=lambda msg: None,
      table_index=1,
      total_tables=1,
    )

    assert success is False
    assert info is None
    assert f"Failed after {STAGING_MAX_RETRIES} attempts" in error

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.asyncio.sleep")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_retry_drops_partial_table(self, mock_env, mock_s3_client, mock_sleep):
    """Drops partial table before each retry attempt."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    mock_client = AsyncMock()

    call_count = 0

    async def fail_then_succeed():
      nonlocal call_count
      call_count += 1
      if call_count == 1:
        return False, None, "First attempt failed"
      return (
        True,
        TableInfo(name="Entity", row_count=50, file_count=1, staged_at="now"),
        None,
      )

    await stager._stage_table_with_retry(
      table_name="Entity",
      stage_fn=fail_then_succeed,
      graph_client=mock_client,
      log_progress=lambda msg: None,
      table_index=1,
      total_tables=1,
    )

    # delete_table should be called once before the retry
    mock_client.delete_table.assert_called_once_with("sec", "Entity")

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.asyncio.sleep")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_first_attempt_success_no_retry(
    self, mock_env, mock_s3_client, mock_sleep
  ):
    """No retries needed when first attempt succeeds."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    mock_client = AsyncMock()

    async def succeed_immediately():
      return (
        True,
        TableInfo(name="Entity", row_count=100, file_count=1, staged_at="now"),
        None,
      )

    success, info, error = await stager._stage_table_with_retry(
      table_name="Entity",
      stage_fn=succeed_immediately,
      graph_client=mock_client,
      log_progress=lambda msg: None,
      table_index=1,
      total_tables=1,
    )

    assert success is True
    mock_sleep.assert_not_called()


@pytest.mark.unit
class TestStageIncrementalToDuckDB:
  """Tests for stage_incremental_to_duckdb."""

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_no_existing_tables_returns_error(
    self, mock_env, mock_s3_client, mock_get_client
  ):
    """Returns error when no DuckDB tables exist for incremental staging."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"

    mock_client = AsyncMock()
    mock_client.list_tables.return_value = []
    mock_get_client.return_value = mock_client

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    result = await stager.stage_incremental_to_duckdb(year=2024, quarter=1)

    assert result.status == "error"
    assert "No existing DuckDB tables" in result.error

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.asyncio.sleep")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.s3_get_table_patterns")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.RoboLedgerContext")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_incremental_insert_success(
    self,
    mock_env,
    mock_s3_client,
    mock_get_client,
    mock_context,
    mock_patterns,
    mock_sleep,
  ):
    """Successful incremental Entity upsert uses DELETE+INSERT strategy."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"

    mock_context.get_all_table_names_for_context.return_value = {
      "Entity": "nodes",
    }
    mock_context.SEC_REPOSITORY = "sec"

    mock_client = AsyncMock()
    mock_client.list_tables.return_value = [{"table_name": "Entity"}]
    mock_client.create_table.return_value = {
      "status": "success",
      "result": {"row_count": 50},
    }
    mock_client.query_table.return_value = {"rows": [[50]]}
    mock_client.delete_table.return_value = None
    mock_get_client.return_value = mock_client

    mock_patterns.return_value = [
      "s3://test-bucket/sec/processed/filed=2024-Q1/nodes/Entity/*.parquet"
    ]

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    result = await stager.stage_incremental_to_duckdb(year=2024, quarter=1)

    assert result.status == "success"
    assert "Entity" in result.table_names
    assert result.total_rows == 50

    # Entity should use create_table (temp), execute_write (DELETE+INSERT),
    # query_table (COUNT), and delete_table (cleanup) — NOT insert_into_table.
    # DELETE/INSERT go through the write endpoint; the hardened read-only
    # query_table only carries the COUNT.
    mock_client.create_table.assert_called_once()
    mock_client.insert_into_table.assert_not_called()
    assert mock_client.execute_write.call_count == 2  # DELETE, INSERT
    assert mock_client.query_table.call_count == 1  # COUNT
    # Columns are matched by name: the temp table takes the upload's order.
    insert_sql = mock_client.execute_write.call_args_list[1].kwargs["sql"]
    assert 'INSERT INTO "Entity" BY NAME SELECT' in insert_sql

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.asyncio.sleep")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.s3_get_table_patterns")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.RoboLedgerContext")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_incremental_no_files_for_table(
    self,
    mock_env,
    mock_s3_client,
    mock_get_client,
    mock_context,
    mock_patterns,
    mock_sleep,
  ):
    """Table with no S3 files is skipped successfully."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"

    mock_context.get_all_table_names_for_context.return_value = {
      "Entity": "nodes",
    }
    mock_context.SEC_REPOSITORY = "sec"

    mock_client = AsyncMock()
    mock_client.list_tables.return_value = [{"table_name": "Entity"}]
    mock_get_client.return_value = mock_client

    # No S3 patterns found
    mock_patterns.return_value = []

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    with patch(
      "robosystems.adapters.sec.processors.ingestion.staging.logger"
    ) as mock_logger:
      result = await stager.stage_incremental_to_duckdb(year=2024, quarter=1)

    assert result.status == "success"
    assert "Entity" in result.table_names
    assert result.tables["Entity"].skipped is True
    # An empty quarter is not silent.
    warning = mock_logger.warning.call_args.args[0]
    assert "no files for 2024-Q1" in warning

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.asyncio.sleep")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.s3_get_table_patterns")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.RoboLedgerContext")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_incremental_skips_nonexistent_tables(
    self,
    mock_env,
    mock_s3_client,
    mock_get_client,
    mock_context,
    mock_patterns,
    mock_sleep,
  ):
    """Tables not in DuckDB are skipped with zero rows."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"

    mock_context.get_all_table_names_for_context.return_value = {
      "Entity": "nodes",
      "NewTable": "nodes",
    }
    mock_context.SEC_REPOSITORY = "sec"

    mock_client = AsyncMock()
    # Only Entity exists in DuckDB
    mock_client.list_tables.return_value = [{"table_name": "Entity"}]
    mock_client.create_table.return_value = {
      "status": "success",
      "result": {"row_count": 10},
    }
    mock_client.query_table.return_value = {"rows": [[10]]}
    mock_client.delete_table.return_value = None
    mock_get_client.return_value = mock_client

    mock_patterns.return_value = [
      "s3://test-bucket/sec/processed/filed=2024-Q1/nodes/Entity/*.parquet"
    ]

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    result = await stager.stage_incremental_to_duckdb(year=2024, quarter=1)

    assert result.status == "success"
    assert "Entity" in result.table_names
    assert "NewTable" in result.table_names
    assert result.tables["NewTable"].skipped is True

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.asyncio.sleep")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.s3_get_table_patterns")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.RoboLedgerContext")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_entity_upsert_no_files_skips(
    self,
    mock_env,
    mock_s3_client,
    mock_get_client,
    mock_context,
    mock_patterns,
    mock_sleep,
  ):
    """Entity upsert with no files found is skipped."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"
    mock_context.get_all_table_names_for_context.return_value = {"Entity": "nodes"}
    mock_context.SEC_REPOSITORY = "sec"

    mock_client = AsyncMock()
    mock_client.list_tables.return_value = [{"table_name": "Entity"}]
    mock_client.create_table.return_value = {
      "status": "failed",
      "error": "No files found",
    }
    mock_get_client.return_value = mock_client

    mock_patterns.return_value = [
      "s3://test-bucket/sec/processed/filed=2024-Q1/nodes/Entity/*.parquet"
    ]

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    result = await stager.stage_incremental_to_duckdb(year=2024, quarter=1)

    assert result.status == "success"
    assert result.tables["Entity"].skipped is True

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.asyncio.sleep")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.s3_get_table_patterns")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.RoboLedgerContext")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_entity_upsert_cleanup_on_error(
    self,
    mock_env,
    mock_s3_client,
    mock_get_client,
    mock_context,
    mock_patterns,
    mock_sleep,
  ):
    """Entity upsert cleans up temp table on error."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"
    mock_context.get_all_table_names_for_context.return_value = {"Entity": "nodes"}
    mock_context.SEC_REPOSITORY = "sec"

    mock_client = AsyncMock()
    mock_client.list_tables.return_value = [{"table_name": "Entity"}]
    mock_client.create_table.return_value = {
      "status": "success",
      "result": {"row_count": 50},
    }
    # DELETE query fails
    mock_client.query_table.side_effect = Exception("DuckDB connection error")
    mock_client.delete_table.return_value = None
    mock_get_client.return_value = mock_client

    mock_patterns.return_value = [
      "s3://test-bucket/sec/processed/filed=2024-Q1/nodes/Entity/*.parquet"
    ]

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    result = await stager.stage_incremental_to_duckdb(year=2024, quarter=1)

    # Should fail but temp table should be cleaned up
    assert result.status == "partial"
    assert result.error is not None
    assert "Entity" in result.error
    # delete_table is called at least once for temp cleanup
    mock_client.delete_table.assert_called()

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.asyncio.sleep")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.s3_get_table_patterns")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.RoboLedgerContext")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_non_entity_uses_insert_into_table(
    self,
    mock_env,
    mock_s3_client,
    mock_get_client,
    mock_context,
    mock_patterns,
    mock_sleep,
  ):
    """Non-Entity tables still use insert_into_table (not upsert)."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"
    mock_context.get_all_table_names_for_context.return_value = {"Fact": "nodes"}
    mock_context.SEC_REPOSITORY = "sec"

    mock_client = AsyncMock()
    mock_client.list_tables.return_value = [{"table_name": "Fact"}]
    mock_client.insert_into_table.return_value = {
      "status": "success",
      "result": {"row_count": 100},
      "duration_seconds": 1.0,
    }
    mock_get_client.return_value = mock_client

    mock_patterns.return_value = [
      "s3://test-bucket/sec/processed/filed=2024-Q1/nodes/Fact/*.parquet"
    ]

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    result = await stager.stage_incremental_to_duckdb(year=2024, quarter=1)

    assert result.status == "success"
    assert result.total_rows == 100
    mock_client.insert_into_table.assert_called_once()
    mock_client.create_table.assert_not_called()

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.asyncio.sleep")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.s3_get_table_patterns")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.RoboLedgerContext")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_entity_retry_does_not_drop_entity_table(
    self,
    mock_env,
    mock_s3_client,
    mock_get_client,
    mock_context,
    mock_patterns,
    mock_sleep,
  ):
    """On retry, Entity table is NOT dropped (drop_on_retry=False)."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"
    mock_context.get_all_table_names_for_context.return_value = {"Entity": "nodes"}
    mock_context.SEC_REPOSITORY = "sec"

    call_count = 0

    async def create_table_side_effect(**kwargs):
      nonlocal call_count
      call_count += 1
      if call_count == 1:
        return {"status": "failed", "error": "Timeout error"}
      return {"status": "success", "result": {"row_count": 50}}

    mock_client = AsyncMock()
    mock_client.list_tables.return_value = [{"table_name": "Entity"}]
    mock_client.create_table.side_effect = create_table_side_effect
    mock_client.query_table.return_value = {"rows": [[50]]}
    mock_client.delete_table.return_value = None
    mock_client.boost_memory.return_value = None
    mock_get_client.return_value = mock_client

    mock_patterns.return_value = [
      "s3://test-bucket/sec/processed/filed=2024-Q1/nodes/Entity/*.parquet"
    ]

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    result = await stager.stage_incremental_to_duckdb(year=2024, quarter=1)

    assert result.status == "success"
    # delete_table should only be called for temp cleanup, never for "Entity" itself
    for call in mock_client.delete_table.call_args_list:
      args, kwargs = call
      table_arg = args[1] if len(args) > 1 else kwargs.get("table_name")
      assert table_arg != "Entity", "Entity table should never be dropped on retry"


@pytest.mark.unit
class TestStageToDuckDBResetStaging:
  """Tests for stage_to_duckdb with reset_staging flag."""

  @pytest.mark.asyncio
  @patch(
    "robosystems.adapters.sec.processors.ingestion.staging.get_staging_duckdb_path"
  )
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.RoboLedgerContext")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_reset_staging_deletes_database(
    self,
    mock_env,
    mock_s3_client,
    mock_context,
    mock_get_client,
    mock_duckdb_path,
  ):
    """reset_staging=True triggers delete_database with staging_only=True."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"
    mock_duckdb_path.return_value = "/data/staging/sec.duckdb"

    mock_context.get_all_table_names_for_context.return_value = {}
    mock_context.SEC_REPOSITORY = "sec"

    mock_client = AsyncMock()
    mock_get_client.return_value = mock_client

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    await stager.stage_to_duckdb(reset_staging=True)

    mock_client.delete_database.assert_called_once_with("sec", staging_only=True)

  @pytest.mark.asyncio
  @patch(
    "robosystems.adapters.sec.processors.ingestion.staging.get_staging_duckdb_path"
  )
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.RoboLedgerContext")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_reset_staging_non_fatal_on_failure(
    self,
    mock_env,
    mock_s3_client,
    mock_context,
    mock_get_client,
    mock_duckdb_path,
  ):
    """Reset failure is non-fatal (database might not exist yet)."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"
    mock_duckdb_path.return_value = "/data/staging/sec.duckdb"

    mock_context.get_all_table_names_for_context.return_value = {}
    mock_context.SEC_REPOSITORY = "sec"

    mock_client = AsyncMock()
    mock_client.delete_database.side_effect = RuntimeError("DB not found")
    mock_get_client.return_value = mock_client

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    # Should NOT raise despite reset failure
    result = await stager.stage_to_duckdb(reset_staging=True)
    assert result.status == "success"


@pytest.mark.unit
class TestStageToDuckDBExceptionHandling:
  """Tests for exception handling in stage_to_duckdb."""

  @pytest.mark.asyncio
  @patch(
    "robosystems.adapters.sec.processors.ingestion.staging.get_staging_duckdb_path"
  )
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.RoboLedgerContext")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_unexpected_exception_returns_error(
    self,
    mock_env,
    mock_s3_client,
    mock_context,
    mock_get_client,
    mock_duckdb_path,
  ):
    """Unexpected exceptions are caught and returned as error result."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"
    mock_duckdb_path.return_value = "/data/staging/sec.duckdb"

    mock_context.get_all_table_names_for_context.side_effect = RuntimeError(
      "Schema error"
    )
    mock_context.SEC_REPOSITORY = "sec"

    mock_client = AsyncMock()
    mock_get_client.return_value = mock_client

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    result = await stager.stage_to_duckdb()

    assert result.status == "error"
    assert "Schema error" in result.error


@pytest.mark.unit
class TestStampCanonicalConcepts:
  """The curated qname table is stamped onto Element after every stage."""

  @pytest.mark.asyncio
  async def test_stamps_mapped_rows_and_clears_the_rest(self):
    from robosystems.adapters.sec.taxonomy import canonical_element_map

    stager = _make_stager()
    client = AsyncMock()
    client.execute_write.side_effect = [{"rows": [[12]]}, {"rows": [[340]]}]

    counts = await stager.stamp_canonical_concepts(client)

    assert counts == (12, 340)
    stamp_call, clear_call = client.execute_write.call_args_list
    mapping = canonical_element_map()
    qnames, concepts = stamp_call.kwargs["parameters"]
    assert dict(zip(qnames, concepts, strict=True)) == mapping
    assert stamp_call.kwargs["sql"].startswith('UPDATE "Element" SET canonical_concept')
    assert clear_call.kwargs["parameters"] == [qnames]
    assert "canonical_concept = NULL" in clear_call.kwargs["sql"]
    assert {c.kwargs["timeout"] for c in (stamp_call, clear_call)} == {
      LARGE_TABLE_STAGING_TIMEOUT
    }

  @pytest.mark.asyncio
  @patch(
    "robosystems.adapters.sec.processors.ingestion.staging.get_staging_duckdb_path"
  )
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.RoboLedgerContext")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_full_staging_stamps_once_element_is_staged(
    self, mock_env, mock_s3_client, mock_context, mock_get_client, mock_duckdb_path
  ):
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"
    mock_duckdb_path.return_value = "/data/staging/sec.duckdb"
    mock_context.get_all_table_names_for_context.return_value = {"Element": "nodes"}
    mock_context.SEC_REPOSITORY = "sec"
    mock_client = AsyncMock()
    mock_client.create_table.return_value = {
      "status": "success",
      "result": {"row_count": 10, "duration_seconds": 1.0},
      "duration_seconds": 1.0,
    }
    mock_get_client.return_value = mock_client

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    with patch.object(
      stager, "stamp_canonical_concepts", AsyncMock(return_value=(1, 0))
    ) as stamp:
      result = await stager.stage_to_duckdb()

    assert result.status == "success"
    stamp.assert_awaited_once()

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  async def test_entity_identity_stamps_the_catalogs_tickers(self, mock_s3):
    index = {
      "companies": [
        {"cik": "0001390777", "ticker": "BNY", "name": "Bank of New York"},
        {"cik": "0000000002", "ticker": None, "name": "No ticker"},
        {"ticker": "NOCIK", "name": "No CIK"},
      ]
    }
    mock_s3.return_value.read_string.return_value = json.dumps(index)
    client = AsyncMock()
    client.execute_write.return_value = {"rows": [[7]]}

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stamped = await DuckDBStager().stamp_entity_identity(client)

    assert stamped == 7
    call = client.execute_write.call_args.kwargs
    assert call["sql"].startswith('UPDATE "Entity" SET ticker = m.ticker')
    assert call["parameters"] == [
      ["0001390777"],
      ["BNY"],
      ["Bank of New York"],
      "http://www.sec.gov/CIK",
    ]

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  async def test_entity_identity_follows_successions_and_releases(self, mock_s3):
    """A predecessor takes its successor's ticker and keeps its own name, so a
    lookup by ticker spans both registrants; a filer the catalog released
    gives the ticker up, and only that ticker."""
    import duckdb

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    cik_scheme = "http://www.sec.gov/CIK"
    index = {
      "companies": [
        {
          "cik": "0000000002",
          "ticker": "XOM",
          "name": "Holdings",
          "predecessors": ["0000000001"],
        },
        {"cik": "0000000004", "ticker": "MTAL", "name": "New Shell"},
      ],
      "released": [
        {"cik": "0000000003", "ticker": "MTAL"},
        {"cik": "0000000005", "ticker": "GONE"},
      ],
    }
    mock_s3.return_value.read_string.return_value = json.dumps(index)
    conn = duckdb.connect()
    conn.execute(
      'CREATE TABLE "Entity" (identifier VARCHAR, cik VARCHAR, ticker VARCHAR, '
      "name VARCHAR, scheme VARCHAR)"
    )
    conn.executemany(
      'INSERT INTO "Entity" VALUES (?, ?, ?, ?, ?)',
      [
        ("old", "0000000001", None, "Exxon Mobil Corp", cik_scheme),
        ("new", "0000000002", "XOM", "Holdings", cik_scheme),
        ("former", "0000000003", "MTAL", "MAC Copper", cik_scheme),
        ("holder", "0000000004", "MTAL", "New Shell", cik_scheme),
        # Released from a ticker it no longer carries: left alone.
        ("moved", "0000000005", "ELSE", "Moved On", cik_scheme),
      ],
    )

    async def execute_write(graph_id, sql, parameters, timeout):
      return {"rows": conn.execute(sql, parameters).fetchall()}

    client = AsyncMock()
    client.execute_write.side_effect = execute_write

    await DuckDBStager().stamp_entity_identity(client)

    rows = {
      identifier: (ticker, name)
      for identifier, ticker, name in conn.execute(
        'SELECT identifier, ticker, name FROM "Entity"'
      ).fetchall()
    }
    assert rows == {
      "old": ("XOM", "Exxon Mobil Corp"),
      "new": ("XOM", "Holdings"),
      "former": (None, "MAC Copper"),
      "holder": ("MTAL", "New Shell"),
      "moved": ("ELSE", "Moved On"),
    }

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  async def test_entity_identity_runs_on_real_duckdb(self, mock_s3):
    import duckdb

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    cik_scheme = "http://www.sec.gov/CIK"
    index = {
      "companies": [
        {"cik": "0000000001", "ticker": "BNY", "name": "New Name"},
        {"cik": "0000000002", "ticker": "UNT", "name": None},
        {"cik": "0000000003", "ticker": "PLC", "name": "Placeholder Filer"},
        {"cik": "0000000004", "ticker": "SAME", "name": "Same"},
        {"cik": "0000000005", "ticker": "OTH", "name": "Other Scheme"},
      ]
    }
    mock_s3.return_value.read_string.return_value = json.dumps(index)
    conn = duckdb.connect()
    conn.execute(
      'CREATE TABLE "Entity" (identifier VARCHAR, cik VARCHAR, ticker VARCHAR, '
      "name VARCHAR, scheme VARCHAR, exchange VARCHAR)"
    )
    conn.executemany(
      'INSERT INTO "Entity" VALUES (?, ?, ?, ?, ?, ?)',
      [
        ("a", "0000000001", "BK", "Old Name", cik_scheme, "NYSE"),
        ("b", "0000000002", "OLD", "Kept Name", cik_scheme, "NYSE"),
        ("c", "0000000003", "", "0000000003", cik_scheme, ""),
        ("d", "0000000004", "SAME", "Same", cik_scheme, "NYSE"),
        ("e", "0000000005", None, "Elsewhere", "http://other", ""),
        ("f", "0000000006", "XOM", "Not in the index", cik_scheme, "NYSE"),
      ],
    )

    async def execute_write(graph_id, sql, parameters, timeout):
      return {"rows": conn.execute(sql, parameters).fetchall()}

    client = AsyncMock()
    client.execute_write.side_effect = execute_write

    stamped = await DuckDBStager().stamp_entity_identity(client)

    assert stamped == 3
    rows = dict(
      conn.execute(
        "SELECT identifier, ticker || '|' || name FROM \"Entity\" WHERE ticker IS NOT NULL"
      ).fetchall()
    )
    assert rows == {
      "a": "BNY|New Name",
      "b": "UNT|Kept Name",
      "c": "PLC|Placeholder Filer",
      "d": "SAME|Same",
      "f": "XOM|Not in the index",
    }
    assert conn.execute(
      "SELECT ticker, exchange FROM \"Entity\" WHERE identifier = 'a'"
    ).fetchone() == ("BNY", "NYSE")

  @pytest.mark.asyncio
  @pytest.mark.parametrize(
    "read",
    [
      {"return_value": None},
      {"return_value": "not json"},
      {"side_effect": RuntimeError("AccessDenied")},
      {"return_value": '{"companies": []}'},
    ],
    ids=["missing", "corrupt", "unreadable", "empty"],
  )
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  async def test_entity_identity_without_a_catalog_changes_nothing(self, mock_s3, read):
    mock_s3.return_value.read_string.configure_mock(**read)
    client = AsyncMock()

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    assert await DuckDBStager().stamp_entity_identity(client) == 0
    client.execute_write.assert_not_called()

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.s3_get_table_patterns")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.RoboLedgerContext")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_incremental_stamps_entity_after_the_upsert(
    self, mock_env, mock_s3_client, mock_get_client, mock_context, mock_patterns
  ):
    """The upsert writes back the rows' frozen tickers, so the stamp follows it."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"
    mock_context.get_all_table_names_for_context.return_value = {"Entity": "nodes"}
    mock_context.SEC_REPOSITORY = "sec"
    mock_patterns.return_value = ["s3://test-bucket/Entity/*.parquet"]
    order: list[str] = []

    async def write(**kwargs):
      order.append(kwargs["sql"].split()[0])
      return {"rows": []}

    mock_client = AsyncMock()
    mock_client.list_tables.return_value = [{"table_name": "Entity"}]
    mock_client.create_table.return_value = {"status": "created"}
    mock_client.query_table.return_value = {"rows": [[1]]}
    mock_client.execute_write.side_effect = write
    mock_get_client.return_value = mock_client

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()

    async def stamp(*_):
      order.append("stamp")
      return 0

    with patch.object(stager, "stamp_entity_identity", stamp):
      await stager.stage_incremental_to_duckdb(year=2026, quarter=4)

    assert order[-3:] == ["DELETE", "INSERT", "stamp"]

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.s3_get_table_patterns")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.RoboLedgerContext")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_incremental_stamps_even_when_the_quarter_has_no_files(
    self, mock_env, mock_s3_client, mock_get_client, mock_context, mock_patterns
  ):
    """A table edit reaches existing rows on the next nightly run."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"
    mock_context.get_all_table_names_for_context.return_value = {"Element": "nodes"}
    mock_context.SEC_REPOSITORY = "sec"
    mock_client = AsyncMock()
    mock_client.list_tables.return_value = [{"table_name": "Element"}]
    mock_get_client.return_value = mock_client
    mock_patterns.return_value = []

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    with patch.object(
      stager, "stamp_canonical_concepts", AsyncMock(return_value=(0, 0))
    ) as stamp:
      result = await stager.stage_incremental_to_duckdb(year=2026, quarter=4)

    assert result.status == "success"
    stamp.assert_awaited_once()

  @pytest.mark.asyncio
  @patch("robosystems.adapters.sec.processors.ingestion.staging.s3_get_table_patterns")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.RoboLedgerContext")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.get_graph_client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.S3Client")
  @patch("robosystems.adapters.sec.processors.ingestion.staging.env")
  async def test_a_failed_stamp_fails_incremental_staging(
    self, mock_env, mock_s3_client, mock_get_client, mock_context, mock_patterns
  ):
    """Materialization never proceeds on labels the stamp did not write."""
    mock_env.SHARED_PROCESSED_BUCKET = "test-bucket"
    mock_context.get_all_table_names_for_context.return_value = {"Element": "nodes"}
    mock_context.SEC_REPOSITORY = "sec"
    mock_client = AsyncMock()
    mock_client.list_tables.return_value = [{"table_name": "Element"}]
    mock_get_client.return_value = mock_client
    mock_patterns.return_value = []

    from robosystems.adapters.sec.processors.ingestion.staging import DuckDBStager

    stager = DuckDBStager()
    with patch.object(
      stager,
      "stamp_canonical_concepts",
      AsyncMock(side_effect=RuntimeError("Write failed")),
    ):
      result = await stager.stage_incremental_to_duckdb(year=2026, quarter=4)

    assert result.status == "error"
    assert "Write failed" in result.error


class _DuckClient:
  """Runs the stager's staging SQL on an in-memory DuckDB, as the Graph API does."""

  def __init__(self, conn):
    self.conn = conn
    self.statements: list[str] = []

  async def execute_write(self, graph_id, sql, parameters=None, timeout=None):
    self.statements.append(sql)
    return {"rows": [list(r) for r in self.conn.execute(sql, parameters).fetchall()]}


# A small classification, so editing the curated tables never moves these tests.
_NODES = {
  r["id"]: r
  for r in (
    {"id": "tech", "parent": "", "level": "sector", "label": "Technology"},
    {"id": "tech/chips", "parent": "tech", "level": "subsector", "label": "Chips"},
    {
      "id": "tech/chips/memory",
      "parent": "tech/chips",
      "level": "industry",
      "label": "Memory",
    },
    {"id": "tech/tools", "parent": "tech", "level": "subsector", "label": "Tools"},
    {
      "id": "tech/tools/tools",
      "parent": "tech/tools",
      "level": "industry",
      "label": "Tools",
      "carried": "yes",
    },
    {
      "id": "tech/chips/old",
      "parent": "tech/chips",
      "level": "industry",
      "label": "Old",
      "replaced_by": "tech/chips/memory",
    },
  )
}
for _node in _NODES.values():
  _node.setdefault("carried", "")
  _node.setdefault("replaced_by", "")


def _placement(cik, industry, primary="yes", method="filing", review=""):
  return {
    "key": f"T{cik[-1]}",
    "cik": cik,
    "name": f"Filer {cik[-1]}",
    "industry": industry,
    "primary": primary,
    "method": method,
    "confidence": "high",
    "review": review,
  }


_ONE, _TWO = "0000000001", "0000000002"
_PLACEMENTS = (
  _placement(_ONE, "tech/chips/memory"),
  _placement(_TWO, "tech/tools/tools", method="recall", review="yes"),
  _placement(_TWO, "tech/chips/memory", primary=""),
)


@pytest.fixture
def small_classification():
  with (
    patch("robosystems.taxonomy.industries.load_industries", return_value=_NODES),
    patch("robosystems.taxonomy.industries.load_companies", return_value=_PLACEMENTS),
  ):
    yield


@pytest.mark.industry_stamp
@pytest.mark.usefixtures("small_classification")
class TestStampEntityIndustry:
  """The curated industry tables become nodes, edges and Entity.industry."""

  CIK = "http://www.sec.gov/CIK"

  def _staged(self, *rows):
    import duckdb

    conn = duckdb.connect()
    conn.execute(
      'CREATE TABLE "Entity" (identifier VARCHAR, scheme VARCHAR, cik VARCHAR, '
      "name VARCHAR, industry VARCHAR, sic_description VARCHAR)"
    )
    if rows:
      conn.executemany('INSERT INTO "Entity" VALUES (?, ?, ?, ?, ?, ?)', list(rows))
    return conn

  @pytest.mark.asyncio
  async def test_places_filers_by_cik_and_clears_the_rest(self):
    conn = self._staged(
      ("e-one", self.CIK, _ONE, "Renamed Since", "Old SIC text", "Old SIC text"),
      ("e-two", self.CIK, _TWO, "Two", None, None),
      ("e-unplaced", self.CIK, "9999999999", "Unplaced", "Blank Checks", "Blank"),
      ("e-other-scheme", "http://example.test", _ONE, "Other", "Text", "Text"),
    )

    edges, changed = await _make_stager().stamp_entity_industry(_DuckClient(conn))

    assert (edges, changed) == (3, 2)
    assert dict(
      conn.execute('SELECT identifier, industry FROM "Entity"').fetchall()
    ) == {
      "e-one": "tech/chips/memory",
      "e-two": "tech/tools/tools",
      "e-unplaced": None,
      "e-other-scheme": None,
    }
    # The SIC description is the SEC's and is left alone.
    assert conn.execute(
      "SELECT sic_description FROM \"Entity\" WHERE identifier = 'e-one'"
    ).fetchone() == ("Old SIC text",)
    assert conn.execute(
      "SELECT src, dst, is_primary, method, confidence, review "
      'FROM "ENTITY_HAS_INDUSTRY" ORDER BY src, is_primary DESC'
    ).fetchall() == [
      ("e-one", "tech/chips/memory", True, "filing", "high", False),
      ("e-two", "tech/tools/tools", True, "recall", "high", True),
      ("e-two", "tech/chips/memory", False, "filing", "high", False),
    ]

  @pytest.mark.asyncio
  async def test_a_node_carries_its_ancestors_names_and_a_retired_one_is_left_out(
    self,
  ):
    conn = self._staged()
    await _make_stager().stamp_entity_industry(_DuckClient(conn))

    rows = {
      r[0]: r[1:]
      for r in conn.execute(
        "SELECT identifier, label, level, parent, sector, subsector, industry, "
        'carried FROM "Industry"'
      ).fetchall()
    }
    assert set(rows) == set(_NODES) - {"tech/chips/old"}
    assert rows["tech/chips/memory"] == (
      "Memory",
      "industry",
      "tech/chips",
      "Technology",
      "Chips",
      "Memory",
      False,
    )
    assert rows["tech"] == (
      "Technology",
      "sector",
      None,
      "Technology",
      None,
      None,
      False,
    )
    assert rows["tech/tools/tools"][-1] is True

  @pytest.mark.asyncio
  async def test_a_second_run_changes_nothing(self):
    conn = self._staged(("e-one", self.CIK, _ONE, "One", None, None))
    stager = _make_stager()
    assert await stager.stamp_entity_industry(_DuckClient(conn)) == (1, 1)
    assert await stager.stamp_entity_industry(_DuckClient(conn)) == (1, 0)


@pytest.mark.unit
class TestStagingClientChoice:
  """A stager given a staging client never reaches for the graph instance."""

  @pytest.mark.asyncio
  async def test_a_given_client_takes_every_step(self):
    stager = _make_stager()
    local = AsyncMock()
    local.list_tables.return_value = []
    stager.staging_client = local

    with patch(
      "robosystems.adapters.sec.processors.ingestion.staging.get_graph_client",
      AsyncMock(side_effect=AssertionError("the graph instance was asked")),
    ):
      result = await stager.stage_incremental_to_duckdb(year=2026, quarter=4)

    local.list_tables.assert_awaited_once_with("sec")
    assert result.status == "error" and "No existing DuckDB tables" in result.error

  @pytest.mark.asyncio
  async def test_without_one_the_graph_instance_is_used(self):
    stager = _make_stager()
    remote = AsyncMock()
    remote.list_tables.return_value = []

    with patch(
      "robosystems.adapters.sec.processors.ingestion.staging.get_graph_client",
      AsyncMock(return_value=remote),
    ) as factory:
      await stager.stage_incremental_to_duckdb(year=2026, quarter=4)

    factory.assert_awaited_once_with(graph_id="sec", operation_type="write")
    remote.list_tables.assert_awaited_once_with("sec")

  def test_the_result_names_the_local_file(self, tmp_path):
    stager = _make_stager()
    stager.staging_client = type(
      "Local",
      (),
      {"database_path": lambda self, graph_id: tmp_path / f"{graph_id}.duckdb"},
    )()

    assert stager._staging_path() == str(tmp_path / "sec.duckdb")


@pytest.mark.unit
class TestYearsWithFiles:
  """A year with no files is left out of a table's read: DuckDB refuses a
  list of globs when one of them matches nothing."""

  def _stager(self, holding: set[int]):
    stager = _make_stager()

    def listed(Bucket, Prefix, MaxKeys):
      year = int(Prefix.split("filed=")[1][:4])
      return {"KeyCount": 1 if year in holding and "-Q2/" in Prefix else 0}

    stager.s3_client.s3_client.list_objects_v2.side_effect = listed
    return stager

  def test_only_years_that_hold_a_file_are_read(self):
    stager = self._stager({2024, 2026})
    assert stager._years_with_files("nodes", "Label", 2024, 2026) == [2024, 2026]

  def test_a_table_with_no_files_keeps_the_range(self):
    stager = self._stager(set())
    assert stager._years_with_files("nodes", "Label", 2024, 2025) == [2024, 2025]

  def test_a_year_that_cannot_be_listed_is_kept(self):
    stager = self._stager({2024})
    stager.s3_client.s3_client.list_objects_v2.side_effect = RuntimeError("denied")
    assert stager._years_with_files("nodes", "Label", 2024, 2025) == [2024, 2025]


class _DuckDBClient:
  """The staging calls a chunked table makes, on one DuckDB database, with a
  folder standing in for the bucket."""

  def __init__(self, folder):
    import duckdb

    self.folder = folder
    self.con = duckdb.connect()

  async def boost_memory(self, graph_id, target="duckdb"):
    return {}

  async def create_table(self, graph_id, table_name, s3_pattern, timeout=None):
    local = s3_pattern.replace("s3://test-bucket", str(self.folder))
    try:
      self.con.execute(
        f'CREATE OR REPLACE TABLE "{table_name}" AS '
        f"SELECT * FROM read_parquet('{local}', union_by_name = true)"
      )
    except Exception as e:
      if "No files found" in str(e):
        return {"status": "failed", "error": str(e)}
      raise
    (rows,) = self.con.execute(f'SELECT count(*) FROM "{table_name}"').fetchone()
    return {"status": "completed", "result": {"row_count": rows}}

  async def query_table(self, graph_id, sql, timeout=None):
    found = self.con.execute(sql)
    return {
      "columns": [column[0] for column in found.description],
      "rows": [list(row) for row in found.fetchall()],
    }

  async def execute_write(self, graph_id, sql, parameters=None, timeout=None):
    self.con.execute(sql)
    return {}

  async def delete_table(self, graph_id, table_name):
    self.con.execute(f'DROP TABLE IF EXISTS "{table_name}"')
    return {}


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_quarter_with_columns_an_earlier_one_lacks_is_staged_by_name(tmp_path):
  import duckdb

  def quarter(name, select):
    folder = tmp_path / "sec/processed" / f"filed={name}" / "nodes" / "Fact"
    folder.mkdir(parents=True)
    duckdb.connect().execute(
      f"COPY ({select}) TO '{folder}/part.parquet' (FORMAT parquet)"
    )

  # Files written before the table gained two columns, and after: the later
  # quarter repeats one fact, and its columns are not in the first's order.
  quarter("2024-Q1", "SELECT 'a' AS identifier, 1.0 AS numeric_value")
  quarter(
    "2024-Q2",
    "SELECT * FROM (VALUES ('stated', 'a', 1.0, 2025), ('placed', 'b', 2.0, 2025)) "
    "AS t(basis, identifier, numeric_value, fiscal_year)",
  )
  stager = _make_stager()
  client = _DuckDBClient(tmp_path)

  ok, info, error = await stager._stage_table_chunked(
    table_name="Fact",
    entity_type="nodes",
    chunk_start_year=2024,
    chunk_end_year=2024,
    graph_client=client,
  )

  assert ok and error is None and info.row_count == 2
  staged = client.con.execute(
    'SELECT identifier, numeric_value, basis, fiscal_year FROM "Fact" ORDER BY 1'
  ).fetchall()
  # The fact both quarters hold is kept once, as first staged; the new one
  # has its figures under their own names.
  assert staged == [("a", 1.0, None, None), ("b", 2.0, "placed", 2025)]
