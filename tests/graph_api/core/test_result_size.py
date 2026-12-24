"""The size limit on buffered results, alone and in both engines."""

from unittest.mock import MagicMock, patch

import pytest
from fastapi import HTTPException

from robosystems.graph_api.core import result_size
from robosystems.graph_api.core.duckdb.manager import DuckDBTableManager
from robosystems.graph_api.core.duckdb.pool import DuckDBConnectionPool
from robosystems.graph_api.core.ladybug import LadybugService
from robosystems.graph_api.core.result_size import (
  MAX_BUFFERED_RESULT_BYTES,
  ResultSizeLimit,
  approximate_size,
)
from robosystems.graph_api.models.database import QueryRequest
from robosystems.graph_api.models.tables import TableQueryRequest
from robosystems.middleware.graph.types import NodeType, RepositoryType

pytestmark = pytest.mark.unit

MB = 1024 * 1024


def test_nested_values_and_keys_are_counted():
  flat = approximate_size(["x" * 1000])
  nested = approximate_size([{"k" * 100: [{"a": "x" * 1000}]}])
  assert 1000 < flat < 1100
  assert 1100 < nested < 1200


def test_limit_refuses_once_past():
  size = ResultSizeLimit(limit=1 * MB)
  size.add(["x" * (MB // 2)])
  with pytest.raises(HTTPException) as exc:
    size.add(["x" * (MB // 2)])
  assert exc.value.status_code == 400
  assert "larger than 1 MB" in exc.value.detail


class TestStagingSql:
  @pytest.fixture
  def query(self, tmp_path):
    pool = DuckDBConnectionPool(base_path=str(tmp_path))
    with patch.object(pool, "_configure_connection"):
      with pool.get_connection("kgsize") as conn:
        conn.execute("CREATE TABLE T AS SELECT range AS id FROM range(20000)")
    with patch(
      "robosystems.graph_api.core.duckdb.manager.get_duckdb_pool", return_value=pool
    ):
      yield lambda sql: DuckDBTableManager().query_table(
        TableQueryRequest(graph_id="kgsize", sql=sql)
      )

  def test_wide_rows_are_refused(self, query):
    with pytest.raises(HTTPException) as exc:
      query("SELECT repeat('x', 10000) FROM T")
    assert exc.value.status_code == 400
    assert "larger than" in exc.value.detail

  def test_ordinary_rows_still_reach_the_row_cap(self, query):
    response = query("SELECT id, 'a label' AS label FROM T")
    assert response.row_count == 10_000


class TestCypher:
  @pytest.fixture
  def run(self, tmp_path):
    with patch(
      "robosystems.graph_api.core.ladybug.service.LadybugDatabaseManager"
    ) as manager:
      manager.return_value.list_databases.return_value = ["kgsize"]
      service = LadybugService(
        base_path=str(tmp_path),
        node_type=NodeType.WRITER,
        repository_type=RepositoryType.ENTITY,
      )

    def _result(row, count):
      result = MagicMock()
      result.has_next.side_effect = [True] * count + [False]
      result.get_next.return_value = row
      result.get_schema.return_value = {"v": "STRING"}
      conn = manager.return_value.get_connection.return_value.__enter__.return_value
      conn.execute.return_value = result
      return result

    request = QueryRequest(database="kgsize", cypher="MATCH (n) RETURN n.v AS v")
    return service, request, _result

  def test_wide_rows_are_refused_and_the_result_closed(self, run):
    service, request, respond = run
    result = respond(["x" * MB], 100)
    with pytest.raises(HTTPException) as exc:
      service.execute_query(request)
    assert exc.value.status_code == 400
    result.close.assert_called_once()

  def test_ordinary_rows_pass(self, run):
    service, request, respond = run
    respond(["x" * 100], 50)
    assert service.execute_query(request).row_count == 50

  def test_streaming_splits_wide_rows_into_more_chunks(self, run):
    service, request, respond = run
    respond(["x" * MB], 60)
    chunks = list(service.execute_query_streaming(request, chunk_size=1000))
    assert sum(c["row_count"] for c in chunks) == 60
    assert all(
      approximate_size(c["data"]) <= MAX_BUFFERED_RESULT_BYTES + 2 * MB for c in chunks
    )
    assert chunks[-1]["is_last_chunk"]


@pytest.mark.parametrize(
  "row",
  [
    [1, "two", None, 3.5, True],
    [[1, 2, 3], ["a", "bb"], [], [None, 1, "x"], [[1], [2, [3, "four"]]]],
    [{"_ID": {"offset": 1, "table": 0}, "_LABEL": "T", "name": "n", "tags": ["a"]}],
    [b"raw", ("t", 1), {"k": {"nested": [1, {"deep": "x" * 50}]}}],
  ],
)
def test_measuring_a_row_counts_what_approximate_size_counts(row):
  assert result_size.measure(row)[0] == approximate_size(row)


def test_measuring_a_row_counts_its_values():
  assert result_size.measure([1, "two", None])[1] == 4
  assert result_size.measure([[1, 2, 3], {"a": 1, "b": ["x", "y"]}])[1] == 10
  assert result_size.measure([list(range(5000))])[1] == 5002


def test_the_values_of_the_row_being_read_are_charged_for_that_row_only():
  row = [list(range(1000))]
  nbytes, values = result_size.measure(row)
  limit = nbytes + values * result_size.ROW_VALUE_CHARGE

  size = ResultSizeLimit(limit=limit)
  size.charge(nbytes, values)
  assert size.size == nbytes

  with pytest.raises(HTTPException) as refused:
    ResultSizeLimit(limit=limit - 1).charge(nbytes, values)
  assert refused.value.status_code == 400

  ResultSizeLimit(limit=limit - 1).charge(nbytes)


def test_a_refusal_after_a_write_says_the_write_stands():
  assert result_size.result_too_large_detail().startswith(
    "The result is larger than 25 MB."
  )
  applied = result_size.result_too_large_detail(applied=True)
  assert applied.startswith("The statement was applied")
  assert "25 MB" in applied
