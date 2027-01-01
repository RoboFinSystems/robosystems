"""Deleting a table file takes its rows, and only its rows, out of staging.

These run the real staging manager on a local DuckDB file with parquet on
disk, so the rules under test are the ones uploads use: one row per
identifier, owned by the first file that brought it, and a later upload
skipping any identifier the table already holds.
"""

from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import duckdb
import pytest

from robosystems.graph_api.core.duckdb.manager import DuckDBTableManager
from robosystems.graph_api.models.tables import TableCreateRequest, TableQueryRequest
from robosystems.operations.graph.engine import table_restage
from robosystems.operations.graph.engine.table_restage import (
  DROPPED,
  REBUILT,
  UNTOUCHED,
  RestageError,
  restage_until_settled,
  restage_without_file,
)

GRAPH = "kg_test"
BUCKET = "bucket"


class _Pool:
  def __init__(self, conn):
    self.conn = conn

  @contextmanager
  def get_connection(self, graph_id):
    yield self.conn

  @contextmanager
  def get_readonly_connection(self, graph_id):
    yield self.conn


class _Staging:
  """The graph client's staging calls, answered by the real manager."""

  def __init__(self, tmp_path):
    self.tmp_path = tmp_path
    self.conn = duckdb.connect()
    self.manager = DuckDBTableManager()
    self.fail_create = False

  def _local(self, s3_pattern):
    return [p.replace(f"s3://{BUCKET}/", f"{self.tmp_path}/") for p in s3_pattern]

  def _request(self, table_name, s3_pattern, file_id_map):
    local = self._local(s3_pattern)
    # Built without validation: the model admits only s3:// paths, and these
    # are the same files on disk.
    return TableCreateRequest.model_construct(
      graph_id=GRAPH,
      table_name=table_name,
      s3_pattern=local,
      file_id_map=dict(zip(local, file_id_map.values(), strict=True)),
      deduplicate=False,
      null_columns=None,
    )

  async def list_tables(self, graph_id):
    return [t.model_dump() for t in self.manager.list_tables(graph_id)]

  async def query_table(self, graph_id, sql, parameters=None, timeout=None):
    return self.manager.query_table(
      TableQueryRequest(graph_id=graph_id, sql=sql, parameters=parameters)
    ).model_dump()

  async def create_table(self, graph_id, table_name, s3_pattern, file_id_map=None):
    if self.fail_create:
      return {"status": "failed", "error": "instance unreachable"}
    self.manager.create_table(self._request(table_name, s3_pattern, file_id_map))
    return {"status": "completed"}

  async def insert_into_table(self, graph_id, table_name, s3_pattern, file_id_map):
    request = self._request(table_name, s3_pattern, file_id_map)
    request.deduplicate = True
    self.manager.insert_into_table(request)
    return {"status": "completed"}

  async def delete_table(self, graph_id, table_name):
    return self.manager.delete_table(graph_id, table_name)

  def rows(self, table="Item"):
    return self.conn.execute(
      f'SELECT identifier, name FROM "{table}" ORDER BY identifier'
    ).fetchall()


def _file(staging, file_id, select_sql):
  key = f"{file_id}.parquet"
  staging.conn.execute(
    f"COPY ({select_sql}) TO '{staging.tmp_path / key}' (FORMAT PARQUET)"
  )
  return SimpleNamespace(id=file_id, s3_key=key)


def _s3(*files):
  return [f"s3://{BUCKET}/{f.s3_key}" for f in files]


def _ids(*files):
  return {f"s3://{BUCKET}/{f.s3_key}": f.id for f in files}


@pytest.fixture
def staging(tmp_path):
  s = _Staging(tmp_path)
  with (
    patch(
      "robosystems.graph_api.core.duckdb.manager.get_duckdb_pool",
      return_value=_Pool(s.conn),
    ),
    patch.object(table_restage.env, "USER_DATA_BUCKET", BUCKET),
  ):
    yield s


BAD = "SELECT * FROM (VALUES ('a', 'wrong a'), ('b', 'wrong b')) t(identifier, name)"
FIXED = (
  "SELECT * FROM (VALUES ('a', 'right a'), ('b', 'right b'), ('c', 'right c')) "
  "t(identifier, name)"
)


@pytest.mark.unit
async def test_corrected_upload_loads_after_the_bad_file_is_deleted(staging):
  """The reported case: delete the bad file, upload the fix, get the fix."""
  bad = _file(staging, "gf_bad", BAD)
  await staging.create_table(GRAPH, "Item", _s3(bad), _ids(bad))

  assert await restage_without_file(staging, GRAPH, "Item", []) == DROPPED

  fixed = _file(staging, "gf_fixed", FIXED)
  await staging.create_table(GRAPH, "Item", _s3(fixed), _ids(fixed))
  assert staging.rows() == [("a", "right a"), ("b", "right b"), ("c", "right c")]


@pytest.mark.unit
async def test_rows_a_kept_file_also_carries_survive(staging):
  """Both files staged, then the first is deleted: the second's rows all stay."""
  bad = _file(staging, "gf_bad", BAD)
  fixed = _file(staging, "gf_fixed", FIXED)
  await staging.create_table(GRAPH, "Item", _s3(bad), _ids(bad))
  await staging.insert_into_table(GRAPH, "Item", _s3(fixed), _ids(fixed))
  # The upload skipped a and b: the first file owns them.
  assert staging.rows() == [("a", "wrong a"), ("b", "wrong b"), ("c", "right c")]

  assert await restage_without_file(staging, GRAPH, "Item", [fixed]) == REBUILT

  assert staging.rows() == [("a", "right a"), ("b", "right b"), ("c", "right c")]
  owners = staging.conn.execute('SELECT DISTINCT file_id FROM "Item"').fetchall()
  assert owners == [("gf_fixed",)]


@pytest.mark.unit
async def test_rows_left_by_an_earlier_delete_go_too(staging):
  """Rows whose file record is already gone do not outlive the next delete."""
  orphan = _file(staging, "gf_gone", BAD)
  other = _file(staging, "gf_other", "SELECT 'z' AS identifier, 'zed' AS name")
  kept = _file(staging, "gf_kept", "SELECT 'k' AS identifier, 'kay' AS name")
  await staging.create_table(
    GRAPH, "Item", _s3(orphan, other, kept), _ids(orphan, other, kept)
  )

  assert await restage_without_file(staging, GRAPH, "Item", [kept]) == REBUILT
  assert staging.rows() == [("k", "kay")]


@pytest.mark.unit
async def test_an_emptied_table_does_not_keep_its_column_types(staging):
  """The only file had a number where text belongs; the corrected file loads."""
  numeric = _file(staging, "gf_num", "SELECT 'a' AS identifier, 42 AS name")
  await staging.create_table(GRAPH, "Item", _s3(numeric), _ids(numeric))

  assert await restage_without_file(staging, GRAPH, "Item", []) == DROPPED
  assert await staging.list_tables(GRAPH) == []

  text = _file(staging, "gf_text", "SELECT 'a' AS identifier, 'forty-two' AS name")
  await staging.create_table(GRAPH, "Item", _s3(text), _ids(text))
  assert staging.rows() == [("a", "forty-two")]


@pytest.mark.unit
async def test_a_failed_rebuild_raises_and_leaves_the_table(staging):
  bad = _file(staging, "gf_bad", BAD)
  fixed = _file(staging, "gf_fixed", FIXED)
  await staging.create_table(GRAPH, "Item", _s3(bad, fixed), _ids(bad, fixed))
  before = staging.rows()

  staging.fail_create = True
  with pytest.raises(RestageError):
    await restage_without_file(staging, GRAPH, "Item", [fixed])
  assert staging.rows() == before


@pytest.mark.unit
async def test_a_table_not_built_from_files_is_left_alone(staging):
  staging.conn.execute("CREATE TABLE \"Item\" AS SELECT 'a' AS identifier, 'x' AS name")

  assert await restage_without_file(staging, GRAPH, "Item", []) == UNTOUCHED
  assert staging.rows() == [("a", "x")]


@pytest.mark.unit
async def test_a_table_that_was_never_staged_is_untouched(staging):
  assert await restage_without_file(staging, GRAPH, "Item", []) == UNTOUCHED


async def _settle(staging, answers):
  """Run the settling rebuild with a file list that changes between reads."""
  reads = iter(answers)
  table = SimpleNamespace(id="gt_1", table_name="Item")
  with patch.object(table_restage, "files_still_staged", lambda *_: next(reads)):
    return await restage_until_settled(staging, GRAPH, table, "gf_bad", MagicMock())


@pytest.mark.unit
async def test_a_file_staged_during_the_rebuild_is_not_lost(staging):
  """An upload that lands mid-rebuild is in the table when the delete answers."""
  bad = _file(staging, "gf_bad", BAD)
  fixed = _file(staging, "gf_fixed", FIXED)
  late = _file(staging, "gf_late", "SELECT 'z' AS identifier, 'late' AS name")
  await staging.create_table(GRAPH, "Item", _s3(bad, fixed), _ids(bad, fixed))

  # Read before the rebuild: only `fixed`. Read after it: `late` has arrived.
  outcome = await _settle(staging, [[fixed], [fixed, late], [fixed, late]])

  assert outcome == REBUILT
  assert staging.rows() == [
    ("a", "right a"),
    ("b", "right b"),
    ("c", "right c"),
    ("z", "late"),
  ]


@pytest.mark.unit
async def test_a_quiet_table_is_rebuilt_once(staging):
  bad = _file(staging, "gf_bad", BAD)
  fixed = _file(staging, "gf_fixed", FIXED)
  await staging.create_table(GRAPH, "Item", _s3(bad, fixed), _ids(bad, fixed))
  builds = []
  create = staging.create_table

  async def counting(*args, **kwargs):
    builds.append(1)
    return await create(*args, **kwargs)

  staging.create_table = counting
  assert await _settle(staging, [[fixed], [fixed]]) == REBUILT
  assert len(builds) == 1


@pytest.mark.unit
async def test_files_that_never_stop_arriving_fail_the_delete(staging):
  bad = _file(staging, "gf_bad", BAD)
  await staging.create_table(GRAPH, "Item", _s3(bad), _ids(bad))
  arrivals = [
    [_file(staging, f"gf_{n}", f"SELECT '{n}' AS identifier, 'n' AS name")]
    for n in "pqrs"
  ]

  with pytest.raises(RestageError, match="kept arriving"):
    await _settle(staging, arrivals)
