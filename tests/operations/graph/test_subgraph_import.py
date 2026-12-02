"""Tests for the append-only bulk import into a subgraph's tables."""

import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from robosystems.operations.graph import subgraph_import
from robosystems.operations.graph.subgraph_import import (
  SubgraphImportError,
  SubgraphImportRefused,
  begin_import,
  import_key,
  run_import,
)

GRAPH = "kg1234567890abcdef_scratch"
USER = "user_1"
SCHEMA = [
  {"name": "Person", "type": "NODE"},
  {"name": "Company", "type": "NODE"},
  {"name": "PERSON_WORKS_AT_COMPANY", "type": "REL"},
]


@pytest.fixture
def graph_client():
  client = MagicMock()
  client.graph_id = None

  async def get_schema():
    # The real client reads the graph it is bound to, and `sec` when unbound.
    assert client.graph_id == GRAPH, f"schema read from {client.graph_id or 'sec'}"
    return SCHEMA

  client.get_schema = AsyncMock(side_effect=get_schema)
  client.create_table = AsyncMock(return_value={"status": "completed"})
  client.materialize_table = AsyncMock(return_value={"rows_ingested": 7})
  client.delete_table = AsyncMock(return_value={})
  client.close = AsyncMock()
  return client


MB = 1024 * 1024


class Gate:
  """What run_import's opening gate and file measurement return."""

  def __init__(self):
    self.lock = MagicMock()
    self.lock.release = AsyncMock(return_value=True)
    self.lock.aclose = AsyncMock()
    self.headroom = 10_000 * MB
    self.tier = "ladybug-standard"
    self.files: dict[str, tuple[int, int | None, str | None]] = {}
    self.refusal: Exception | None = None

  async def open_import(self, graph_id):
    if self.refusal is not None:
      raise self.refusal
    return self.lock, self.headroom, self.tier

  def file_facts(self, s3, bucket, key, row_cap):
    table = key.rsplit("/", 1)[-1].removesuffix(".parquet")
    return self.files.get(table, (1 * MB, 10, None))


@pytest.fixture
def gate():
  return Gate()


@pytest.fixture
def wired(graph_client, gate):
  """run_import with the Graph API client, S3 and the limit gate replaced."""
  s3 = MagicMock()
  s3.object_exists.return_value = True
  with (
    patch(
      "robosystems.graph_api.client.factory.GraphClientFactory.create_client",
      AsyncMock(return_value=graph_client),
    ),
    patch("robosystems.operations.aws.s3.S3Client", return_value=s3),
    patch.object(subgraph_import, "_open_import", gate.open_import),
    patch.object(subgraph_import, "_file_facts", gate.file_facts),
  ):
    yield graph_client, s3


class TestBeginImport:
  @pytest.mark.unit
  def test_one_presigned_upload_per_table_under_the_import(self):
    with patch(
      "robosystems.operations.uploads.presign_upload", return_value="https://put"
    ) as presign:
      result = begin_import(
        graph_id=GRAPH,
        user_id=USER,
        tables=["Person", "Company"],
        existing_tables={"Person", "Company", "PERSON_WORKS_AT_COMPANY"},
      )

    uuid.UUID(result["import_id"])
    assert [u["table_name"] for u in result["uploads"]] == ["Person", "Company"]
    assert presign.call_args_list[0].args[0] == import_key(
      USER, GRAPH, result["import_id"], "Person"
    )
    assert result["content_type"] == "application/x-parquet"

  @pytest.mark.unit
  @pytest.mark.parametrize(
    "tables",
    [[], ["Bad Name"], ["../Person"], ["Person", "Person"], ["1Person"], [None]],
  )
  def test_bad_table_lists_are_refused(self, tables):
    with pytest.raises(SubgraphImportError):
      begin_import(graph_id=GRAPH, user_id=USER, tables=tables, existing_tables=set())

  @pytest.mark.unit
  def test_too_many_tables_is_refused(self):
    tables = [f"T{i}" for i in range(subgraph_import.MAX_IMPORT_TABLES + 1)]
    with pytest.raises(SubgraphImportError):
      begin_import(
        graph_id=GRAPH, user_id=USER, tables=tables, existing_tables=set(tables)
      )

  @pytest.mark.unit
  def test_a_table_the_graph_lacks_is_refused_before_any_upload(self):
    with (
      patch("robosystems.operations.uploads.presign_upload") as presign,
      pytest.raises(SubgraphImportError, match="Widget"),
    ):
      begin_import(
        graph_id=GRAPH,
        user_id=USER,
        tables=["Person", "Widget"],
        existing_tables={"Person"},
      )
    presign.assert_not_called()


class TestStartImport:
  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_reads_the_bound_graphs_tables(self, graph_client):
    with (
      patch(
        "robosystems.graph_api.client.factory.GraphClientFactory.create_client",
        AsyncMock(return_value=graph_client),
      ),
      patch("robosystems.operations.uploads.presign_upload", return_value="u"),
    ):
      result = await subgraph_import.start_import(
        graph_id=GRAPH, user_id=USER, tables=["Person"]
      )

    assert [u["table_name"] for u in result["uploads"]] == ["Person"]
    graph_client.close.assert_awaited_once()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_bad_name_is_refused_before_the_graph_is_read(self):
    factory = AsyncMock()
    with (
      patch(
        "robosystems.graph_api.client.factory.GraphClientFactory.create_client",
        factory,
      ),
      pytest.raises(SubgraphImportError),
    ):
      await subgraph_import.start_import(
        graph_id=GRAPH, user_id=USER, tables=["bad name"]
      )
    factory.assert_not_awaited()


class TestRunImport:
  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_nodes_are_copied_before_relationships(self, wired):
    client, _ = wired
    result = await run_import(
      graph_id=GRAPH,
      user_id=USER,
      import_id=str(uuid.uuid4()),
      tables=["PERSON_WORKS_AT_COMPANY", "Person", "Company"],
    )

    copied = [c.kwargs["table_name"] for c in client.materialize_table.call_args_list]
    assert copied == ["Person", "Company", "PERSON_WORKS_AT_COMPANY"]
    assert result["done"] is True
    assert result["rows_ingested"] == 21

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_the_copy_appends_and_never_rebuilds(self, wired):
    client, _ = wired
    await run_import(
      graph_id=GRAPH, user_id=USER, import_id=str(uuid.uuid4()), tables=["Person"]
    )

    assert client.materialize_table.call_args.kwargs["incremental"] is True
    client.delete_table.assert_awaited_once_with(GRAPH, "Person")

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_the_file_is_read_from_the_callers_own_import_prefix(self, wired):
    client, _ = wired
    import_id = str(uuid.uuid4())
    await run_import(
      graph_id=GRAPH, user_id=USER, import_id=import_id, tables=["Person"]
    )

    (pattern,) = client.create_table.call_args.kwargs["s3_pattern"]
    assert pattern.endswith(import_key(USER, GRAPH, import_id, "Person"))

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_an_unknown_table_and_a_missing_file_are_reported_not_raised(
    self, wired
  ):
    client, s3 = wired
    s3.object_exists.side_effect = lambda bucket, key: "Company" not in key
    result = await run_import(
      graph_id=GRAPH,
      user_id=USER,
      import_id=str(uuid.uuid4()),
      tables=["Person", "Company", "Nope"],
    )

    status = {t["table_name"]: t["status"] for t in result["tables"]}
    assert status == {
      "Nope": "no_such_table",
      "Person": "imported",
      "Company": "not_uploaded",
    }

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_values_stored_as_empty_come_back_as_a_warning(self, wired):
    client, _ = wired
    client.materialize_table.return_value = {
      "rows_ingested": 2,
      "values_nulled": {"hours": 2},
    }
    result = await run_import(
      graph_id=GRAPH, user_id=USER, import_id=str(uuid.uuid4()), tables=["Person"]
    )

    (table,) = result["tables"]
    assert table["status"] == "imported"
    assert table["values_nulled"] == {"hours": 2}
    assert "hours" in table["warning"]

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_clean_copy_carries_no_warning(self, wired):
    result = await run_import(
      graph_id=GRAPH, user_id=USER, import_id=str(uuid.uuid4()), tables=["Person"]
    )

    assert "warning" not in result["tables"][0]
    assert "values_nulled" not in result["tables"][0]

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_failed_copy_still_drops_the_staging_table(self, wired):
    client, _ = wired
    client.materialize_table.side_effect = RuntimeError("copy refused")
    result = await run_import(
      graph_id=GRAPH, user_id=USER, import_id=str(uuid.uuid4()), tables=["Person"]
    )

    assert result["tables"][0]["status"] == "failed"
    assert result["tables"][0]["stage"] == "copy"
    client.delete_table.assert_awaited_once()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_file_that_cannot_be_staged_is_not_copied(self, wired):
    client, _ = wired
    client.create_table.return_value = {"status": "failed", "error": "bad parquet"}
    result = await run_import(
      graph_id=GRAPH, user_id=USER, import_id=str(uuid.uuid4()), tables=["Person"]
    )

    assert result["tables"][0]["stage"] == "staging"
    client.materialize_table.assert_not_awaited()
    client.delete_table.assert_awaited_once_with(GRAPH, "Person")

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_spent_budget_hands_back_what_is_left(self, wired):
    client, _ = wired
    result = await run_import(
      graph_id=GRAPH,
      user_id=USER,
      import_id=str(uuid.uuid4()),
      tables=["Person", "Company", "PERSON_WORKS_AT_COMPANY"],
      budget_seconds=-1,
    )

    assert [t["table_name"] for t in result["tables"]] == ["Person"]
    assert result["remaining"] == ["Company", "PERSON_WORKS_AT_COMPANY"]
    assert result["done"] is False

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_an_import_id_this_server_did_not_issue_is_refused(self, wired):
    with pytest.raises(SubgraphImportError):
      await run_import(
        graph_id=GRAPH, user_id=USER, import_id="../other", tables=["Person"]
      )


class TestImportLimits:
  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_file_over_the_size_cap_is_refused_before_staging(self, wired, gate):
    client, _ = wired
    gate.files["Person"] = ((subgraph_import.MAX_FILE_SIZE_MB + 1) * MB, 10, None)
    result = await run_import(
      graph_id=GRAPH,
      user_id=USER,
      import_id=str(uuid.uuid4()),
      tables=["Person", "Company"],
    )

    by_table = {t["table_name"]: t for t in result["tables"]}
    assert by_table["Person"]["status"] == "failed"
    assert by_table["Person"]["stage"] == "limits"
    assert by_table["Company"]["status"] == "imported"
    staged = [c.kwargs["table_name"] for c in client.create_table.call_args_list]
    assert staged == ["Company"]

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_file_over_the_row_cap_is_refused(self, wired, gate):
    client, _ = wired
    gate.files["Person"] = (1 * MB, 3_000_000, None)
    result = await run_import(
      graph_id=GRAPH, user_id=USER, import_id=str(uuid.uuid4()), tables=["Person"]
    )

    assert result["tables"][0]["stage"] == "limits"
    client.create_table.assert_not_awaited()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_an_empty_file_is_refused(self, wired, gate):
    gate.files["Person"] = (0, 0, None)
    result = await run_import(
      graph_id=GRAPH, user_id=USER, import_id=str(uuid.uuid4()), tables=["Person"]
    )

    assert result["tables"][0]["stage"] == "limits"

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_files_spend_the_storage_headroom_in_turn(self, wired, gate):
    client, _ = wired
    gate.headroom = 15 * MB
    gate.files = {"Person": (10 * MB, 10, None), "Company": (10 * MB, 10, None)}
    result = await run_import(
      graph_id=GRAPH,
      user_id=USER,
      import_id=str(uuid.uuid4()),
      tables=["Person", "Company"],
    )

    status = {t["table_name"]: t.get("stage", t["status"]) for t in result["tables"]}
    assert status == {"Person": "imported", "Company": "limits"}

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_the_lock_is_released_when_the_copy_fails(self, wired, gate):
    client, _ = wired
    client.get_schema.side_effect = RuntimeError("graph down")
    with pytest.raises(RuntimeError):
      await run_import(
        graph_id=GRAPH, user_id=USER, import_id=str(uuid.uuid4()), tables=["Person"]
      )

    gate.lock.release.assert_awaited_once()
    gate.lock.aclose.assert_awaited_once()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_refused_file_is_reported_and_the_run_goes_on(self, wired, gate):
    client, _ = wired
    gate.files["Person"] = (1 * MB, None, "Column 'unit-price' cannot be")
    result = await run_import(
      graph_id=GRAPH,
      user_id=USER,
      import_id=str(uuid.uuid4()),
      tables=["Person", "Company"],
    )

    by_table = {t["table_name"]: t for t in result["tables"]}
    assert by_table["Person"]["stage"] == "limits"
    assert "unit-price" in by_table["Person"]["message"]
    assert by_table["Company"]["status"] == "imported"

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_the_per_copy_cap_binds_the_row_cap(self, wired, gate):
    from robosystems.config.graph_tier import GraphTierConfig

    limits = GraphTierConfig.get_graph_limits("ladybug-standard")
    per_copy = int(limits["max_rows_per_copy"])
    assert per_copy < int(limits["max_single_table_rows"])
    seen: list[int] = []
    gate.file_facts = lambda s3, bucket, key, row_cap: (
      seen.append(row_cap) or (1 * MB, per_copy + 1, None)
    )
    with patch.object(subgraph_import, "_file_facts", gate.file_facts):
      result = await run_import(
        graph_id=GRAPH, user_id=USER, import_id=str(uuid.uuid4()), tables=["Person"]
      )

    assert seen == [per_copy]
    assert result["tables"][0]["stage"] == "limits"

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_call_cut_off_mid_copy_leaves_the_lock_to_lapse(self, wired, gate):
    import asyncio

    client, _ = wired
    started = asyncio.Event()

    async def slow_copy(**_kwargs):
      started.set()
      await asyncio.sleep(60)

    client.materialize_table.side_effect = slow_copy
    task = asyncio.create_task(
      run_import(
        graph_id=GRAPH, user_id=USER, import_id=str(uuid.uuid4()), tables=["Person"]
      )
    )
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
      await task

    gate.lock.release.assert_not_awaited()
    gate.lock.aclose.assert_awaited_once()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_copy_with_no_answer_stops_the_run_and_holds_the_lock(
    self, wired, gate
  ):
    from robosystems.graph_api.client.exceptions import GraphTimeoutError

    client, _ = wired
    client.materialize_table.side_effect = GraphTimeoutError("read timed out")
    result = await run_import(
      graph_id=GRAPH,
      user_id=USER,
      import_id=str(uuid.uuid4()),
      tables=["Person", "Company"],
    )

    assert result["tables"][0]["stage"] == "copy"
    assert result["remaining"] == ["Person", "Company"]
    assert result["done"] is False
    assert result["retry_after_seconds"] == subgraph_import.IMPORT_LOCK_TTL_SECONDS
    client.delete_table.assert_not_awaited()
    gate.lock.release.assert_not_awaited()
    gate.lock.aclose.assert_awaited_once()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_dropped_connection_mid_copy_is_unsettled_too(self, wired, gate):
    from robosystems.graph_api.client.exceptions import GraphTransientError

    client, _ = wired
    client.materialize_table.side_effect = GraphTransientError(
      "connection reset", cause=ConnectionResetError()
    )
    await run_import(
      graph_id=GRAPH, user_id=USER, import_id=str(uuid.uuid4()), tables=["Person"]
    )

    gate.lock.release.assert_not_awaited()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_copy_refused_with_an_answer_is_settled(self, wired, gate):
    from robosystems.graph_api.client.exceptions import GraphTransientError

    client, _ = wired
    client.materialize_table.side_effect = GraphTransientError("busy", 503)
    result = await run_import(
      graph_id=GRAPH,
      user_id=USER,
      import_id=str(uuid.uuid4()),
      tables=["Person", "Company"],
    )

    assert [t["stage"] for t in result["tables"]] == ["copy", "copy"]
    assert result["done"] is True
    assert "retry_after_seconds" not in result
    assert client.delete_table.await_count == 2
    gate.lock.release.assert_awaited_once()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_the_lock_is_released_after_a_clean_run(self, wired, gate):
    await run_import(
      graph_id=GRAPH, user_id=USER, import_id=str(uuid.uuid4()), tables=["Person"]
    )

    gate.lock.release.assert_awaited_once()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_refused_gate_stages_nothing(self, wired, gate):
    client, _ = wired
    gate.refusal = SubgraphImportRefused("import_in_progress", "busy")
    with pytest.raises(SubgraphImportRefused):
      await run_import(
        graph_id=GRAPH, user_id=USER, import_id=str(uuid.uuid4()), tables=["Person"]
      )

    client.create_table.assert_not_awaited()


class TestOpenImport:
  """The gate itself, against its real collaborators' contracts."""

  @staticmethod
  def _graph(parent=None, tier="ladybug-standard"):
    graph = MagicMock()
    graph.parent_graph_id = parent
    graph.graph_tier = tier
    return graph

  @pytest.fixture
  def collaborators(self):
    lock = MagicMock()
    lock.release = AsyncMock(return_value=True)
    lock.aclose = AsyncMock()
    db = MagicMock()

    from contextlib import contextmanager

    @contextmanager
    def sessions():
      yield db

    storage = {
      "allowed": True,
      "retryable": False,
      "limit_gb": 10,
      "enforced_storage_gb": 4,
    }
    with (
      patch(
        "robosystems.middleware.graph.write_pause.refuse_while_writes_paused",
        AsyncMock(),
      ) as paused,
      patch(
        "robosystems.operations.graph.commands.materialize.acquire_materialize_lock",
        AsyncMock(return_value=lock),
      ) as acquire,
      patch("robosystems.db.platform.platform_session", sessions),
      patch(
        "robosystems.models.core.graph.Graph.get_by_id",
        return_value=self._graph(parent="kg1234567890abcdef"),
      ),
      patch(
        "robosystems.middleware.graph.ingestion_limits.IngestionLimitChecker.check_instance_storage",
        AsyncMock(return_value=storage),
      ) as check,
    ):
      yield {
        "lock": lock,
        "paused": paused,
        "acquire": acquire,
        "check": check,
        "storage": storage,
      }

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_headroom_is_measured_on_the_parents_instance(self, collaborators):
    lock, headroom, tier = await subgraph_import._open_import(GRAPH)

    assert lock is collaborators["lock"]
    assert headroom == 6 * 1024**3
    assert tier == "ladybug-standard"
    assert collaborators["check"].await_args.args[1] == "kg1234567890abcdef"
    collaborators["acquire"].assert_awaited_once_with(
      GRAPH, subgraph_import.IMPORT_LOCK_TTL_SECONDS
    )

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_write_pause_refuses_before_the_lock(self, collaborators):
    from fastapi import HTTPException

    collaborators["paused"].side_effect = HTTPException(
      status_code=503, detail={"error": "paused"}, headers={"Retry-After": "120"}
    )
    with pytest.raises(SubgraphImportRefused) as exc:
      await subgraph_import._open_import(GRAPH)

    assert exc.value.code == "writes_paused"
    assert exc.value.retry_after_seconds == 120
    collaborators["acquire"].assert_not_awaited()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_a_held_lock_is_an_import_in_progress(self, collaborators):
    from fastapi import HTTPException

    collaborators["acquire"].side_effect = HTTPException(status_code=409)
    with pytest.raises(SubgraphImportRefused) as exc:
      await subgraph_import._open_import(GRAPH)

    assert exc.value.code == "import_in_progress"
    assert exc.value.retry_after_seconds == 60

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_unverifiable_storage_refuses_and_lets_the_lock_go(self, collaborators):
    collaborators["storage"].update(retryable=True, allowed=False)
    with pytest.raises(SubgraphImportRefused) as exc:
      await subgraph_import._open_import(GRAPH)

    assert exc.value.code == "storage_unverified"
    collaborators["lock"].release.assert_awaited_once()

  @pytest.mark.unit
  @pytest.mark.asyncio
  async def test_storage_over_the_cap_leaves_no_headroom(self, collaborators):
    collaborators["storage"].update(allowed=False, enforced_storage_gb=11)
    _, headroom, _ = await subgraph_import._open_import(GRAPH)

    assert headroom == 0


class TestImportTimeout:
  @pytest.mark.unit
  def test_the_tool_outlasts_its_budget_inside_the_load_balancer(self):
    from robosystems.middleware.robustness.timeout_coordinator import (
      TimeoutCoordinator,
    )

    coordinator = TimeoutCoordinator()
    tool_timeout = coordinator.get_tool_timeout("run-subgraph-import")
    assert tool_timeout >= subgraph_import.DEFAULT_BUDGET_SECONDS + 30
    assert coordinator.get_timeout_config("run-subgraph-import").endpoint_timeout < 60
    assert coordinator.validate_timeout_hierarchy("run-subgraph-import")


class TestFileFacts:
  @pytest.mark.unit
  def test_size_and_rows_come_from_the_head_and_the_footer(self):
    import io

    import pyarrow as pa
    import pyarrow.parquet as pq

    buffer = io.BytesIO()
    pq.write_table(pa.table({"identifier": [f"p{i}" for i in range(1234)]}), buffer)
    body = buffer.getvalue()

    class FakeS3:
      def head_object(self, Bucket, Key):
        return {"ContentLength": len(body)}

      def get_object(self, Bucket, Key, Range=None):
        start, end = (int(x) for x in Range.removeprefix("bytes=").split("-"))
        return {"Body": io.BytesIO(body[start : end + 1])}

    assert subgraph_import._file_facts(FakeS3(), "b", "k", 2_500_000) == (
      len(body),
      1234,
      None,
    )

  @pytest.mark.unit
  def test_a_column_staging_cannot_take_is_a_refusal_not_an_error(self):
    import io

    import pyarrow as pa
    import pyarrow.parquet as pq

    buffer = io.BytesIO()
    pq.write_table(pa.table({"unit-price": [1, 2]}), buffer)
    body = buffer.getvalue()

    class FakeS3:
      def head_object(self, Bucket, Key):
        return {"ContentLength": len(body)}

      def get_object(self, Bucket, Key, Range=None):
        start, end = (int(x) for x in Range.removeprefix("bytes=").split("-"))
        return {"Body": io.BytesIO(body[start : end + 1])}

    size, rows, refusal = subgraph_import._file_facts(FakeS3(), "b", "k", 100)
    assert size == len(body)
    assert rows is None
    assert refusal and "unit-price" in refusal
