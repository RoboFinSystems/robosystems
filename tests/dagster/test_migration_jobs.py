"""Tests for the LadybugDB migration jobs — cleanup job + import cleanup gate."""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from dagster import JobDefinition, build_op_context

from robosystems.dagster.jobs.migration import (
  MigrationCleanupConfig,
  MigrationImportConfig,
  SemanticMemorySyncConfig,
  _cleanup_instance,
  _import_instance,
  _read_instance_memory,
  cleanup_all_instances,
  ladybug_migration_cleanup_job,
  semantic_memory_migration_job,
  sync_semantic_memory,
)

MIGRATION = "robosystems.dagster.jobs.migration"


def _fake_client(**methods):
  client = MagicMock()
  for name, retval in methods.items():
    setattr(client, name, AsyncMock(return_value=retval))
  return client


class TestCleanupJobDefinition:
  @pytest.mark.unit
  def test_job_is_defined_with_single_op(self):
    assert isinstance(ladybug_migration_cleanup_job, JobDefinition)
    op_names = {op.name for op in ladybug_migration_cleanup_job.all_node_defs}
    assert op_names == {"cleanup_all_instances"}

  @pytest.mark.unit
  def test_job_priority_tag(self):
    assert ladybug_migration_cleanup_job.tags.get("dagster/priority") == "1"

  @pytest.mark.unit
  def test_registered_in_definitions(self):
    from robosystems.dagster.definitions import all_jobs

    assert ladybug_migration_cleanup_job in all_jobs


class TestCleanupInstance:
  @pytest.mark.unit
  async def test_calls_migration_cleanup(self):
    client = _fake_client(migration_cleanup={"removed_files": 3})
    with patch(f"{MIGRATION}._get_client", new=AsyncMock(return_value=client)):
      result = await _cleanup_instance("i-1", "10.0.0.1")

    client.migration_cleanup.assert_awaited_once()
    assert result["instance_id"] == "i-1"
    assert result["status"] == "success"
    assert result["cleanup"] == {"removed_files": 3}


class TestImportCleanupGate:
  """The A-fix: cleanup=True must fire even when no migration is pending."""

  @pytest.mark.unit
  async def test_cleanup_runs_when_not_pending(self):
    client = _fake_client(
      migration_status={"migration_pending": False},
      migration_cleanup={"removed_files": 2},
    )
    with patch(f"{MIGRATION}._get_client", new=AsyncMock(return_value=client)):
      result = await _import_instance("i-1", "10.0.0.1", cleanup=True)

    client.migration_cleanup.assert_awaited_once()
    assert result["status"] == "no_migration_pending"
    assert result["cleanup"] == {"removed_files": 2}

  @pytest.mark.unit
  async def test_no_cleanup_when_not_pending_and_flag_off(self):
    client = _fake_client(
      migration_status={"migration_pending": False},
      migration_cleanup={"removed_files": 0},
    )
    with patch(f"{MIGRATION}._get_client", new=AsyncMock(return_value=client)):
      result = await _import_instance("i-1", "10.0.0.1", cleanup=False)

    client.migration_cleanup.assert_not_awaited()
    assert result["status"] == "no_migration_pending"
    assert "cleanup" not in result


class TestCleanupAllInstancesOp:
  @pytest.mark.unit
  def test_fans_out_over_writers(self):
    instances = [
      {"instance_id": "i-1", "private_ip": "10.0.0.1", "node_type": "shared_master"},
      {"instance_id": "i-2", "private_ip": "10.0.0.2", "node_type": "standard"},
    ]
    client = _fake_client(migration_cleanup={"removed_files": 1})
    with (
      patch(f"{MIGRATION}._get_writer_instances", return_value=instances),
      patch(f"{MIGRATION}._get_client", new=AsyncMock(return_value=client)),
    ):
      out = cleanup_all_instances(
        build_op_context(), MigrationCleanupConfig(include_shared_master=True)
      )

    assert out["summary"] == {"succeeded": 2, "failed": 0, "skipped": 0}
    assert client.migration_cleanup.await_count == 2

  @pytest.mark.unit
  def test_skips_listed_instances(self):
    instances = [
      {"instance_id": "i-1", "private_ip": "10.0.0.1", "node_type": "standard"},
      {"instance_id": "i-2", "private_ip": "10.0.0.2", "node_type": "standard"},
    ]
    client = _fake_client(migration_cleanup={"removed_files": 0})
    with (
      patch(f"{MIGRATION}._get_writer_instances", return_value=instances),
      patch(f"{MIGRATION}._get_client", new=AsyncMock(return_value=client)),
    ):
      out = cleanup_all_instances(
        build_op_context(), MigrationCleanupConfig(skip_instances=["i-1"])
      )

    assert out["summary"]["skipped"] == 1
    assert out["summary"]["succeeded"] == 1
    assert client.migration_cleanup.await_count == 1

  @pytest.mark.unit
  def test_raises_on_instance_failure(self):
    instances = [
      {"instance_id": "i-1", "private_ip": "10.0.0.1", "node_type": "standard"},
    ]
    client = MagicMock()
    client.migration_cleanup = AsyncMock(side_effect=RuntimeError("boom"))
    with (
      patch(f"{MIGRATION}._get_writer_instances", return_value=instances),
      patch(f"{MIGRATION}._get_client", new=AsyncMock(return_value=client)),
    ):
      with pytest.raises(RuntimeError, match="Cleanup failed on 1 instance"):
        cleanup_all_instances(build_op_context(), MigrationCleanupConfig())


@pytest.mark.unit
def test_import_config_still_has_cleanup_flag():
  """The import job keeps its cleanup flag (A-fix is behavioral, not schema)."""
  assert MigrationImportConfig().cleanup is False


def _memory_row(memory_id: str) -> dict:
  vector = [0.0] * 384
  vector[0] = 1.0
  return {"id": memory_id, "vector": vector, "text": memory_id}


def _memory_client(graphs: dict[str, list[dict]]):
  """A Graph API whose instance holds these graphs' memory rows."""
  client = MagicMock()
  client.migration_memory_graphs = AsyncMock(
    return_value=[{"graph_id": g, "rows": len(rows)} for g, rows in graphs.items()]
  )

  async def rows(graph_id, after=None, limit=500):
    held = sorted(graphs[graph_id], key=lambda r: r["id"])
    later = [r for r in held if after is None or r["id"] > after]
    return {"rows": later[:limit], "total": len(held)}

  client.migration_memory_rows = AsyncMock(side_effect=rows)
  return client


class TestSemanticMemoryJobDefinition:
  @pytest.mark.unit
  def test_job_is_defined_and_registered(self):
    from robosystems.dagster.definitions import all_jobs

    assert isinstance(semantic_memory_migration_job, JobDefinition)
    op_names = {op.name for op in semantic_memory_migration_job.all_node_defs}
    assert op_names == {"sync_semantic_memory"}
    assert semantic_memory_migration_job in all_jobs


class TestReadInstanceMemory:
  @pytest.mark.unit
  async def test_reads_every_page_of_every_graph(self):
    held = {
      "kga": [_memory_row(f"mem_{i:032x}") for i in range(5)],
      "kgb": [],
    }
    client = _memory_client(held)
    with (
      patch(f"{MIGRATION}._get_client", new=AsyncMock(return_value=client)),
      patch(f"{MIGRATION}.MEMORY_EXPORT_PAGE", 2),
    ):
      result = await _read_instance_memory("i-1", "10.0.0.1", [], False)

    assert result["status"] == "success"
    assert [g["graph_id"] for g in result["graphs"]] == ["kga", "kgb"]
    assert result["graphs"][0]["rows"] == held["kga"]
    assert result["graphs"][1]["rows"] == []
    assert client.migration_memory_rows.await_count == 4

  @pytest.mark.unit
  async def test_a_memory_forgotten_between_pages_skips_no_other(self):
    """The store is live while it is read. Paged by position, forgetting the
    first row after page one would shift page two past a row that is still
    there, and the sync would then delete it from Postgres."""
    held = {"kga": [_memory_row(f"mem_{i:032x}") for i in range(4)]}
    client = _memory_client(held)
    paged = client.migration_memory_rows.side_effect

    async def forget_after_first_page(graph_id, after=None, limit=2):
      page = await paged(graph_id, after=after, limit=limit)
      if after is None:
        held["kga"] = held["kga"][1:]
      return page

    client.migration_memory_rows = AsyncMock(side_effect=forget_after_first_page)
    with (
      patch(f"{MIGRATION}._get_client", new=AsyncMock(return_value=client)),
      patch(f"{MIGRATION}.MEMORY_EXPORT_PAGE", 2),
    ):
      result = await _read_instance_memory("i-1", "10.0.0.1", [], False)

    read = {row["id"] for row in result["graphs"][0]["rows"]}
    assert {row["id"] for row in held["kga"]} <= read

  @pytest.mark.unit
  async def test_a_subset_reads_only_its_graphs(self):
    client = _memory_client({"kga": [_memory_row("mem_" + "a" * 32)], "kgb": []})
    with patch(f"{MIGRATION}._get_client", new=AsyncMock(return_value=client)):
      result = await _read_instance_memory("i-1", "10.0.0.1", ["kgb"], False)

    assert [g["graph_id"] for g in result["graphs"]] == ["kgb"]

  @pytest.mark.unit
  async def test_a_dry_run_reads_counts_only(self):
    client = _memory_client({"kga": [_memory_row("mem_" + "a" * 32)]})
    with patch(f"{MIGRATION}._get_client", new=AsyncMock(return_value=client)):
      result = await _read_instance_memory("i-1", "10.0.0.1", [], True)

    assert result["graphs"] == [{"graph_id": "kga", "lancedb_rows": 1}]
    client.migration_memory_rows.assert_not_awaited()


@pytest.mark.integration
class TestSyncSemanticMemoryOp:
  """The op against the test database, with the writer's Graph API faked."""

  INSTANCES = [{"instance_id": "i-1", "private_ip": "10.0.0.1"}]

  def _run(self, test_db, client, **config):
    factory = MagicMock(return_value=test_db)
    with (
      patch(f"{MIGRATION}._get_writer_instances", return_value=self.INSTANCES),
      patch(f"{MIGRATION}._get_client", new=AsyncMock(return_value=client)),
      patch("robosystems.database.session", factory),
    ):
      return sync_semantic_memory(
        build_op_context(), SemanticMemorySyncConfig(**config)
      )

  def _count(self, test_db, graph_id):
    from robosystems.operations.memory.migration import postgres_counts

    return postgres_counts(test_db).get(graph_id, 0)

  def test_syncs_and_reports_each_graph(self, test_db, sample_graph):
    graph_id = sample_graph.graph_id
    rows = [_memory_row(f"mem_{i:032x}") for i in range(3)]

    result = self._run(test_db, _memory_client({graph_id: rows}), graph_ids=[graph_id])

    assert result["graphs"] == [
      {
        "graph_id": graph_id,
        "lancedb_rows": 3,
        "postgres_rows": 3,
        "copied": 3,
        "deleted": 0,
        "status": "synced",
        "detail": None,
      }
    ]
    assert self._count(test_db, graph_id) == 3

  def test_a_dry_run_writes_nothing(self, test_db, sample_graph):
    graph_id = sample_graph.graph_id
    client = _memory_client({graph_id: [_memory_row("mem_" + "b" * 32)]})

    result = self._run(test_db, client, graph_ids=[graph_id], dry_run=True)

    assert result["dry_run"] is True
    assert result["graphs"][0]["status"] == "differs"
    assert self._count(test_db, graph_id) == 0

  def test_a_mismatch_fails_the_run(self, test_db, sample_graph):
    row = _memory_row("mem_" + "c" * 32)
    client = _memory_client({sample_graph.graph_id: [row, dict(row)]})

    with pytest.raises(RuntimeError, match="Counts differ after the sync"):
      self._run(test_db, client, graph_ids=[sample_graph.graph_id])

  def test_an_unreadable_instance_fails_the_run(self, test_db):
    client = MagicMock()
    client.migration_memory_graphs = AsyncMock(side_effect=RuntimeError("refused"))

    with pytest.raises(RuntimeError, match="Memory read failed on 1 instance"):
      self._run(test_db, client)

  def test_rows_no_writer_lists_fail_a_whole_fleet_run(self, test_db, sample_graph):
    graph_id = sample_graph.graph_id
    self._run(
      test_db,
      _memory_client({graph_id: [_memory_row("mem_" + "d" * 32)]}),
      graph_ids=[graph_id],
    )

    with pytest.raises(RuntimeError, match=graph_id):
      self._run(test_db, _memory_client({}))

  def test_a_deprovisioned_graphs_rows_are_removed_not_failed(
    self, test_db, sample_graph
  ):
    """A graph torn down after its memories were copied leaves rows no writer
    can account for. The sync removes them; it does not fail on them."""
    from robosystems.models.core.graph.graph import GraphStatus

    graph_id = sample_graph.graph_id
    self._run(
      test_db,
      _memory_client({graph_id: [_memory_row("mem_" + "e" * 32)]}),
      graph_ids=[graph_id],
    )
    sample_graph.status = GraphStatus.DEPROVISIONED.value
    test_db.commit()

    dry = self._run(test_db, _memory_client({}), dry_run=True)
    assert [
      (g["graph_id"], g["status"], g["postgres_rows"]) for g in dry["graphs"]
    ] == [(graph_id, "differs", 1)]
    assert self._count(test_db, graph_id) == 1

    result = self._run(test_db, _memory_client({}))

    assert [(g["graph_id"], g["status"], g["deleted"]) for g in result["graphs"]] == [
      (graph_id, "removed", 1)
    ]
    assert self._count(test_db, graph_id) == 0

  def test_a_skipped_instance_is_not_read(self, test_db):
    client = _memory_client({})

    result = self._run(test_db, client, skip_instances=["i-1"])

    assert result["summary"] == {
      "graphs": 0,
      "instances_read": 0,
      "instances_skipped": 1,
    }
    client.migration_memory_graphs.assert_not_awaited()
