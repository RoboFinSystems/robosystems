"""Tests for the HNSW vector backend in the vector-search router.

The LadybugDB/HNSW path interpolates table and column names straight into
Cypher and therefore leans entirely on `_validate_identifier` to stay safe.

Only the build half of that path lives here. HNSW indexes are searched in
Cypher via CALL QUERY_VECTOR_INDEX, so there is no search route.
"""

from unittest.mock import MagicMock, patch

import pytest
from fastapi import HTTPException

from robosystems.graph_api.routers.databases.vector_search import (
  _build_hnsw_index,
  _require_writer,
  _validate_identifier,
)
from tests.graph_api.conftest import FakeQueryResult

MODULE = "robosystems.graph_api.routers.databases.vector_search"


def _service_with(conn):
  service = MagicMock()
  service.db_manager.connection_pool.get_connection.return_value.__enter__.return_value = conn
  service.db_manager.rebuild_vector_index.return_value = True
  return service


@pytest.mark.unit
class TestIdentifierValidation:
  """These values are interpolated into Cypher without parameterization."""

  @pytest.mark.parametrize("value", ["Fact", "_private", "Table_1", "a"])
  def test_accepts_plain_identifiers(self, value):
    _validate_identifier(value)  # must not raise

  @pytest.mark.parametrize(
    "value",
    [
      "Fact; MATCH (n) DETACH DELETE n",
      "Fact) RETURN 1 //",
      "1Fact",
      "Fact-1",
      "Fact Name",
      "",
      "'; DROP",
      "Fact\nMATCH",
      "../etc",
    ],
  )
  def test_rejects_injection_shaped_values(self, value):
    with pytest.raises(ValueError, match="Invalid"):
      _validate_identifier(value)

  def test_error_names_the_offending_label(self):
    with pytest.raises(ValueError, match="Invalid column"):
      _validate_identifier("bad-col", "column")


@pytest.mark.unit
class TestRequireWriter:
  def test_allows_writer(self, monkeypatch):
    monkeypatch.delenv("LBUG_ROLE", raising=False)
    _require_writer()  # must not raise

  def test_blocks_replica_with_501(self, monkeypatch):
    """Replicas have no writable graph -- building there would corrupt the
    read path or silently no-op."""
    monkeypatch.setenv("LBUG_ROLE", "replica")

    with pytest.raises(HTTPException) as exc:
      _require_writer()

    assert exc.value.status_code == 501


@pytest.mark.unit
class TestBuildHnswIndex:
  def test_builds_and_reports_row_count(self):
    conn = MagicMock()
    conn.execute.return_value = FakeQueryResult([[1500]])
    service = _service_with(conn)

    with patch(f"{MODULE}._get_ladybug_service", return_value=service):
      out = _build_hnsw_index("kg1", "Fact")

    assert out["row_count"] == 1500
    assert out["table_name"] == "Fact"
    service.db_manager.rebuild_vector_index.assert_called_once_with(
      conn, "Fact", "embedding"
    )

  def test_checkpoints_after_building(self):
    """Without the CHECKPOINT the index lives only in the WAL and is lost on
    the next engine restart."""
    conn = MagicMock()
    conn.execute.return_value = FakeQueryResult([[0]])
    service = _service_with(conn)

    with patch(f"{MODULE}._get_ladybug_service", return_value=service):
      _build_hnsw_index("kg1", "Fact")

    assert any(c.args[0] == "CHECKPOINT" for c in conn.execute.call_args_list), (
      "index build must be checkpointed"
    )

  def test_reopens_the_pooled_connections_after_building(self):
    """A pooled connection opened before the index existed kept answering
    from the catalog it opened with (prod, 2026-10-30); the build closes the
    graph's connections so the next request opens a fresh one."""
    conn = MagicMock()
    conn.execute.return_value = FakeQueryResult([[0]])
    service = _service_with(conn)

    with patch(f"{MODULE}._get_ladybug_service", return_value=service):
      _build_hnsw_index("kg1", "Fact")

    pool = service.db_manager.connection_pool
    pool.close_database_connections.assert_called_once_with("kg1")
    assert pool.get_connection.return_value.__exit__.called, (
      "the build's own connection is released before the pool is recycled"
    )

  def test_leaves_the_pool_alone_when_the_build_fails(self):
    conn = MagicMock()
    service = _service_with(conn)
    service.db_manager.rebuild_vector_index.return_value = False

    with patch(f"{MODULE}._get_ladybug_service", return_value=service):
      with pytest.raises(RuntimeError):
        _build_hnsw_index("kg1", "Fact")

    service.db_manager.connection_pool.close_database_connections.assert_not_called()

  def test_raises_when_rebuild_reports_failure(self):
    conn = MagicMock()
    service = _service_with(conn)
    service.db_manager.rebuild_vector_index.return_value = False

    with patch(f"{MODULE}._get_ladybug_service", return_value=service):
      with pytest.raises(RuntimeError, match="Failed to build HNSW index"):
        _build_hnsw_index("kg1", "Fact")

  def test_row_count_failure_degrades_to_zero(self):
    conn = MagicMock()

    def execute(sql):
      if sql.startswith("MATCH"):
        raise RuntimeError("count failed")
      return FakeQueryResult()

    conn.execute.side_effect = execute
    service = _service_with(conn)

    with patch(f"{MODULE}._get_ladybug_service", return_value=service):
      out = _build_hnsw_index("kg1", "Fact")

    assert out["row_count"] == 0, "a failed count must not fail the build"

  @pytest.mark.parametrize("bad", ["Fact; DELETE", "1Fact", "Fact-x"])
  def test_rejects_unsafe_table_name_before_touching_the_graph(self, bad):
    with patch(f"{MODULE}._get_ladybug_service") as mock_service:
      with pytest.raises(ValueError, match="Invalid table_name"):
        _build_hnsw_index("kg1", bad)

    mock_service.assert_not_called()

  def test_rejects_unsafe_column(self):
    with patch(f"{MODULE}._get_ladybug_service") as mock_service:
      with pytest.raises(ValueError, match="Invalid column"):
        _build_hnsw_index("kg1", "Fact", column="embedding; DROP")

    mock_service.assert_not_called()
