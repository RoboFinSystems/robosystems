"""The local staging client: GraphClient's staging calls on a file in this
process, through the table manager the Graph API's own routes use."""

import duckdb
import pytest

from robosystems.graph_api.client.local_staging import LocalStagingClient
from robosystems.graph_api.core.duckdb import pool as pool_module
from robosystems.graph_api.models.tables import TableCreateRequest


@pytest.fixture
def local(tmp_path, monkeypatch):
  """A client on its own folder, with no pool left over from another test."""
  monkeypatch.setattr(pool_module, "_duckdb_pool", None)
  # The request refuses a source that is not on S3; these tests read Parquet
  # from disk, so they build it unvalidated.
  monkeypatch.setattr(
    LocalStagingClient,
    "_table_request",
    staticmethod(lambda **fields: TableCreateRequest.model_construct(**fields)),
  )
  client = LocalStagingClient(base_path=str(tmp_path / "staging"))
  yield client
  client.pool.close_all_connections()


def _parquet(path, sql):
  path.parent.mkdir(parents=True, exist_ok=True)
  duckdb.connect().execute(f"COPY ({sql}) TO '{path}' (FORMAT PARQUET)")
  return str(path)


@pytest.fixture
def source(tmp_path):
  """Two nights of an Entity table and one relationship, a row repeated."""
  first = _parquet(
    tmp_path / "src" / "filed=2026-Q3" / "Entity" / "a.parquet",
    "SELECT * FROM (VALUES ('e1', 'Alpha'), ('e2', 'Beta'), ('e2', 'Beta')) "
    "t(identifier, name)",
  )
  second = _parquet(
    tmp_path / "src" / "filed=2026-Q4" / "Entity" / "b.parquet",
    "SELECT * FROM (VALUES ('e2', 'Beta'), ('e3', 'Gamma')) t(identifier, name)",
  )
  edges = _parquet(
    tmp_path / "src" / "filed=2026-Q3" / "ENTITY_HAS_REPORT" / "a.parquet",
    "SELECT * FROM (VALUES ('e1', 'r1'), ('e1', 'r1'), ('e2', 'r2')) "
    't("from", "to")',
  )
  return first, second, edges


async def _count(local, table):
  result = await local.query_table("sec", f'SELECT count(*) FROM "{table}"')
  return result["rows"][0][0]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_table_is_created_deduplicated_in_the_local_file(local, source):
  first, _, edges = source

  created = await local.create_table("sec", "Entity", first)
  await local.create_table("sec", "ENTITY_HAS_REPORT", edges)

  assert created["status"] == "completed"
  assert created["result"]["table_name"] == "Entity"
  assert await _count(local, "Entity") == 2
  assert await _count(local, "ENTITY_HAS_REPORT") == 2
  assert local.database_path("sec").exists()
  assert {table["table_name"] for table in await local.list_tables("sec")} == {
    "Entity",
    "ENTITY_HAS_REPORT",
  }


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_later_night_adds_only_the_rows_not_yet_held(local, source):
  first, second, _ = source
  await local.create_table("sec", "Entity", first)

  inserted = await local.insert_into_table("sec", "Entity", second)

  assert inserted["status"] == "completed"
  names = await local.query_table(
    "sec", 'SELECT identifier FROM "Entity" ORDER BY identifier'
  )
  assert [row[0] for row in names["rows"]] == ["e1", "e2", "e3"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_writes_and_drops_go_to_the_local_file(local, source):
  first, _, _ = source
  await local.create_table("sec", "Entity", first)

  await local.execute_write(
    "sec", "UPDATE \"Entity\" SET name = 'Renamed' WHERE identifier = ?", ["e1"]
  )
  renamed = await local.query_table(
    "sec", "SELECT name FROM \"Entity\" WHERE identifier = 'e1'"
  )
  assert renamed["rows"] == [["Renamed"]]

  await local.delete_table("sec", "Entity")
  assert await local.list_tables("sec") == []


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_failed_load_is_reported_not_raised(local, tmp_path):
  result = await local.create_table(
    "sec", "Entity", str(tmp_path / "none" / "*.parquet")
  )

  assert result["status"] == "failed" and result["error"]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_checkpointed_file_is_whole_and_closed(local, source):
  first, _, _ = source
  await local.create_table("sec", "Entity", first)

  path = await local.checkpoint("sec")

  assert not path.with_suffix(".duckdb.wal").exists()
  assert not local.pool.has_active_connections("sec")
  copy = duckdb.connect(str(path), read_only=True)
  assert copy.execute('SELECT count(*) FROM "Entity"').fetchone() == (2,)
  copy.close()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_resetting_staging_deletes_the_file_and_nothing_else(local, source):
  first, _, _ = source
  await local.create_table("sec", "Entity", first)

  await local.delete_database("sec", staging_only=True)

  assert not local.database_path("sec").exists()
  with pytest.raises(ValueError):
    await local.delete_database("sec", staging_only=False)


@pytest.mark.unit
def test_a_second_folder_in_one_process_is_refused(local, tmp_path):
  with pytest.raises(RuntimeError, match="already stages under"):
    LocalStagingClient(base_path=str(tmp_path / "elsewhere"))

  assert LocalStagingClient(base_path=str(local.pool.base_path)).pool is local.pool


@pytest.mark.unit
@pytest.mark.asyncio
async def test_memory_calls_answer_without_a_tier(local, monkeypatch):
  monkeypatch.setattr("robosystems.graph_api.core.memory_manager.env.CLUSTER_TIER", "")

  assert (await local.boost_memory("sec"))["duckdb_boosted"] is False
  assert (await local.restore_memory("sec"))["duckdb_restored"] is True


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_source_that_is_not_on_s3_is_refused(tmp_path, monkeypatch):
  monkeypatch.setattr(pool_module, "_duckdb_pool", None)
  client = LocalStagingClient(base_path=str(tmp_path / "staging"))

  result = await client.create_table("sec", "Entity", str(tmp_path / "a.parquet"))

  assert result["status"] == "failed" and "s3://" in result["error"]
  client.pool.close_all_connections()


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_load_that_runs_past_its_time_is_stopped_and_reported(
  local, monkeypatch
):
  import threading

  stopped = threading.Event()
  interrupted: list[str] = []

  def slow(request):
    stopped.wait(5)
    raise RuntimeError("interrupted")

  def interrupt(graph_id):
    interrupted.append(graph_id)
    stopped.set()
    return 1

  monkeypatch.setattr(local.tables, "create_table", slow)
  monkeypatch.setattr(local.pool, "interrupt_connections", interrupt)

  result = await local.create_table("sec", "Entity", "s3://b/x/*.parquet", timeout=0)

  assert result["status"] == "failed" and "timed out" in result["error"]
  assert interrupted == ["sec"] and stopped.is_set()
