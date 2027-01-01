"""delete-file: staging is put right before the record and the object go.

The staging rules themselves are tested on a real DuckDB file in
``tests/operations/graph/engine/test_table_restage.py``; here the command's
own decisions are: when it refuses, when it stops, and what it answers.
"""

from contextlib import ExitStack
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import BackgroundTasks, HTTPException

from robosystems.config.constants import SMALL_FILE_STAGING_THRESHOLD_MB
from robosystems.operations.graph.commands import delete_file as module
from robosystems.operations.graph.commands.delete_file import delete_file_cmd
from robosystems.operations.graph.engine import table_restage
from robosystems.operations.graph.engine.table_restage import (
  DROPPED,
  REBUILT,
  UNTOUCHED,
  AlreadyDeleted,
  RestageError,
  finish_file_delete,
)

GRAPH = "kg_test"
FACTORY = "robosystems.graph_api.client.factory.get_graph_client"
STORAGE = "robosystems.middleware.sse.event_storage.get_event_storage"


def _file(**overrides):
  values = {
    "id": "gf_1",
    "graph_id": GRAPH,
    "table_id": "gt_1",
    "file_name": "items.parquet",
    "file_size_bytes": 1024,
    "s3_key": "user-staging/u/kg_test/Item/gf_1/items.parquet",
    "upload_status": "uploaded",
    "duckdb_status": "staged",
    "operation_id": None,
    "row_count": 2,
  }
  values.update(overrides)
  return SimpleNamespace(**values)


def _table():
  table = MagicMock()
  table.id = "gt_1"
  table.table_name = "Item"
  return table


class _Harness:
  """Patches the command's collaborators and records what it did."""

  def __init__(self, file, *, remaining=(), outcome=DROPPED, restage_error=None):
    self.file = file
    self.table = _table()
    self.graph = MagicMock()
    self.db = MagicMock()
    self.finish = MagicMock()
    self.restage = AsyncMock(return_value=outcome, side_effect=restage_error)
    self.remaining = list(remaining)
    self._stack = ExitStack()

  def __enter__(self):
    enter = self._stack.enter_context
    enter(patch.object(module, "get_universal_repository", AsyncMock()))
    enter(patch.object(module, "get_endpoint_metrics"))
    enter(patch.object(module.GraphFile, "get_by_id", return_value=self.file))
    enter(patch.object(module.GraphTable, "get_by_id", return_value=self.table))
    enter(patch.object(module.Graph, "get_by_id", return_value=self.graph))
    enter(patch.object(module, "files_still_staged", return_value=self.remaining))
    enter(patch.object(module, "restage_until_settled", self.restage))
    enter(patch.object(module, "finish_file_delete", self.finish))
    enter(patch(FACTORY, AsyncMock(return_value=MagicMock())))
    return self

  def __exit__(self, *exc):
    return self._stack.__exit__(*exc)

  async def run(self, cascade=False, background_tasks=None):
    return await delete_file_cmd(
      graph_id=GRAPH,
      file_id=self.file.id,
      cascade=cascade,
      current_user=SimpleNamespace(id="usr_1"),
      db=self.db,
      background_tasks=background_tasks,
    )


def _operation(status):
  storage = MagicMock()
  storage.get_operation_metadata = AsyncMock(
    return_value=None if status is None else SimpleNamespace(status=status)
  )
  storage.create_operation = AsyncMock()
  return storage


@pytest.mark.unit
@pytest.mark.parametrize("cascade", [False, True])
async def test_a_delete_always_takes_the_rows_out_of_staging(cascade):
  """`cascade` no longer decides anything: the plain delete was the defect."""
  with _Harness(_file()) as h:
    result = await h.run(cascade=cascade)

  h.restage.assert_awaited_once()
  assert h.restage.await_args.args[1:] == (GRAPH, h.table, "gf_1", h.db)
  h.graph.mark_stale.assert_called_once()
  h.finish.assert_called_once_with(h.db, h.file, h.table)
  assert result.status == "deleted"
  assert result.cascade_deleted is True
  assert result.tables_affected == ["Item"]
  assert result.graph_marked_stale is True
  assert "automatically exclude" not in result.message


@pytest.mark.unit
async def test_a_rebuilt_table_is_reported_and_marks_the_graph_stale():
  with _Harness(_file(), remaining=[_file(id="gf_2")], outcome=REBUILT) as h:
    result = await h.run()

  assert result.tables_affected == ["Item"]
  h.graph.mark_stale.assert_called_once()


@pytest.mark.unit
async def test_a_record_another_request_removed_first_answers_404():
  with _Harness(_file()) as h:
    h.finish.side_effect = AlreadyDeleted("gone")
    with pytest.raises(HTTPException) as refused:
      await h.run()

  assert refused.value.status_code == 404


@pytest.mark.unit
async def test_a_failed_staging_change_keeps_the_file():
  """A 200 means staging is right; otherwise nothing is removed."""
  with _Harness(_file(), restage_error=RestageError("instance unreachable")) as h:
    with pytest.raises(HTTPException) as refused:
      await h.run()

  assert refused.value.status_code == 503
  assert "not deleted" in refused.value.detail
  h.finish.assert_not_called()
  h.graph.mark_stale.assert_not_called()


@pytest.mark.unit
async def test_a_file_never_staged_leaves_the_graph_fresh():
  with _Harness(_file(duckdb_status="failed"), outcome=UNTOUCHED) as h:
    result = await h.run()

  h.graph.mark_stale.assert_not_called()
  h.finish.assert_called_once()
  assert result.tables_affected == []
  assert result.cascade_deleted is False


@pytest.mark.unit
@pytest.mark.parametrize("status", ["pending", "running"])
async def test_a_file_still_loading_is_refused(status):
  file = _file(duckdb_status="pending", operation_id="op_1")
  with _Harness(file) as h, patch(STORAGE, return_value=_operation(status)):
    with pytest.raises(HTTPException) as refused:
      await h.run()

  assert refused.value.status_code == 409
  h.restage.assert_not_awaited()
  h.finish.assert_not_called()


@pytest.mark.unit
@pytest.mark.parametrize("status", ["failed", "completed", None])
async def test_a_file_whose_load_ended_or_was_lost_can_be_deleted(status):
  """A job that died must not leave a file that can never be removed."""
  file = _file(duckdb_status="pending", operation_id="op_1")
  with _Harness(file) as h, patch(STORAGE, return_value=_operation(status)):
    result = await h.run()

  assert result.status == "deleted"
  h.finish.assert_called_once()


@pytest.mark.unit
async def test_a_large_rebuild_is_handed_to_a_job():
  big = _file(id="gf_2", file_size_bytes=SMALL_FILE_STAGING_THRESHOLD_MB * 1024 * 1024)
  tasks = BackgroundTasks()
  storage = _operation(None)
  with (
    _Harness(_file(), remaining=[big]) as h,
    patch(STORAGE, return_value=storage),
  ):
    result = await h.run(background_tasks=tasks)

  assert result.status == "deleting"
  claim = h.db.query.return_value.filter.return_value.update
  (values,), _ = claim.call_args
  assert values[module.GraphFile.upload_status] == "deleting"
  assert values[module.GraphFile.operation_id] == result.operation_id
  h.db.commit.assert_called_once()
  h.restage.assert_not_awaited()
  h.finish.assert_not_called()
  (task,) = tasks.tasks
  assert task.kwargs["job_name"] == "restage_table_job"
  config = task.kwargs["run_config"]["ops"]["restage_table_after_delete"]["config"]
  assert config == {"file_id": "gf_1", "graph_id": GRAPH, "table_id": "gt_1"}


@pytest.mark.unit
async def test_a_second_request_for_the_same_large_delete_is_refused():
  """The claim is one statement: whoever changes the row first has the job."""
  big = _file(id="gf_2", file_size_bytes=SMALL_FILE_STAGING_THRESHOLD_MB * 1024 * 1024)
  tasks = BackgroundTasks()
  storage = _operation(None)
  with (
    _Harness(_file(), remaining=[big]) as h,
    patch(STORAGE, return_value=storage),
  ):
    h.db.query.return_value.filter.return_value.update.return_value = 0
    with pytest.raises(HTTPException) as refused:
      await h.run(background_tasks=tasks)

  assert refused.value.status_code == 409
  assert tasks.tasks == []
  storage.create_operation.assert_not_awaited()


@pytest.mark.unit
async def test_a_delete_already_under_way_is_refused():
  file = _file(upload_status="deleting", operation_id="op_1")
  with _Harness(file) as h, patch(STORAGE, return_value=_operation("running")):
    with pytest.raises(HTTPException) as refused:
      await h.run()

  assert refused.value.status_code == 409


@pytest.mark.unit
def test_the_record_goes_before_the_stored_object():
  """A record whose object is gone could never be staged again."""
  order = []
  db = MagicMock()
  db.commit.side_effect = lambda: order.append("record")
  s3 = MagicMock()
  s3.s3_client.delete_object.side_effect = lambda **_: order.append("object")
  table = _table()
  kept = _file(id="gf_2", file_size_bytes=10, row_count=3)
  file = _file()

  with (
    patch("robosystems.operations.aws.s3.S3Client", return_value=s3),
    patch(
      "robosystems.models.core.GraphFile.get_all_for_table", return_value=[file, kept]
    ),
    patch.object(table_restage.env, "USER_DATA_BUCKET", "bucket"),
  ):
    finish_file_delete(db, file, table)

  assert order == ["record", "object"]
  db.delete.assert_called_once_with(file)
  table.update_stats.assert_called_once_with(
    session=db, file_count=1, total_size_bytes=10, row_count=3
  )
  s3.s3_client.delete_object.assert_called_once_with(Bucket="bucket", Key=file.s3_key)


@pytest.mark.unit
def test_an_object_that_will_not_delete_does_not_undo_the_delete():
  db = MagicMock()
  s3 = MagicMock()
  s3.s3_client.delete_object.side_effect = RuntimeError("s3 down")

  with (
    patch("robosystems.operations.aws.s3.S3Client", return_value=s3),
    patch.object(table_restage.env, "USER_DATA_BUCKET", "bucket"),
  ):
    finish_file_delete(db, _file(), None)

  db.commit.assert_called_once()


@pytest.mark.unit
def test_a_record_that_is_already_gone_is_reported_not_raised_as_a_fault():
  from sqlalchemy.orm.exc import StaleDataError

  db = MagicMock()
  db.commit.side_effect = StaleDataError("0 rows matched")
  s3 = MagicMock()

  with (
    patch("robosystems.operations.aws.s3.S3Client", return_value=s3),
    pytest.raises(AlreadyDeleted),
  ):
    finish_file_delete(db, _file(), None)

  db.rollback.assert_called_once()
  s3.s3_client.delete_object.assert_not_called()
