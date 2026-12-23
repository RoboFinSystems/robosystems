"""The worker task that reads a stored file for search, and its queueing."""

from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from robosystems.models.core.document import FILE_INDEX_FAILED, FILE_INDEXING
from robosystems.operations import document_service
from robosystems.operations.document_service import (
  FILE_INDEX_TASK,
  FileIndexOutcome,
  index_stored_file,
  queue_file_index,
)
from robosystems.operations.document_tasks import DocumentFileIndexTask
from robosystems.worker.constants import TASK_TIMEOUTS
from robosystems.worker.tasks import TASK_REGISTRY

pytestmark = pytest.mark.unit

_SERVICE = "robosystems.operations.document_service"
_GRAPH = "kg0123456789abcdef"


def _task(params) -> DocumentFileIndexTask:
  manager = AsyncMock()
  return DocumentFileIndexTask(
    task_id="op_01TEST",
    graph_id=_GRAPH,
    user_id="user_1",
    params=params,
    manager=manager,
  )


def test_the_task_is_registered_under_the_name_the_service_queues():
  assert TASK_REGISTRY[FILE_INDEX_TASK] is DocumentFileIndexTask
  assert DocumentFileIndexTask.task_type == FILE_INDEX_TASK
  # A member with write access, re-checked when the task is taken up.
  assert (DocumentFileIndexTask.required_role, DocumentFileIndexTask.require_write) == (
    "member",
    True,
  )


def test_the_budget_covers_the_longest_file_the_ceiling_allows():
  from robosystems.config.constants import (
    DOCUMENT_INDEX_PAGE_CEILING,
    DOCUMENT_READ_CHARS_PER_CALL,
    DOCUMENT_READ_CHARS_PER_PAGE,
    DOCUMENT_READ_TIMEOUT_SECONDS,
  )

  # Every page at its longest: this many whole pages a read (the one the
  # budget cuts is read again), and every read at its time limit.
  pages_a_read = DOCUMENT_READ_CHARS_PER_CALL // DOCUMENT_READ_CHARS_PER_PAGE - 1
  reads = -(-DOCUMENT_INDEX_PAGE_CEILING // pages_a_read)
  worst_reading = reads * DOCUMENT_READ_TIMEOUT_SECONDS
  # Embedding at the slowest rate measured, 1.28 s a section.
  worst_embedding = DOCUMENT_INDEX_PAGE_CEILING * 1.28
  budget = TASK_TIMEOUTS[FILE_INDEX_TASK]
  for_reads = budget * document_service._INDEX_READ_SHARE

  assert worst_reading <= for_reads
  assert worst_embedding <= budget - for_reads


async def test_the_task_reads_the_file_and_reports_where_it_ended():
  task = _task({"document_id": "doc_1"})
  outcome = FileIndexOutcome("doc_1", "indexed", pages_indexed=3, page_count=3)

  with patch(
    "robosystems.operations.document_tasks.index_stored_file", return_value=outcome
  ) as index:
    result = await task.execute()

  index.assert_called_once_with(_GRAPH, "doc_1", float(TASK_TIMEOUTS[FILE_INDEX_TASK]))
  assert result == {
    "graph_id": _GRAPH,
    "document_id": "doc_1",
    "status": "indexed",
    "pages_indexed": 3,
    "page_count": 3,
  }


async def test_a_file_that_could_not_be_read_completes_the_task():
  task = _task({"document_id": "doc_1"})

  with patch(
    "robosystems.operations.document_tasks.index_stored_file",
    return_value=FileIndexOutcome("doc_1", "failed"),
  ):
    result = await task.execute()

  assert (result["status"], result["pages_indexed"]) == ("failed", 0)


def test_the_reads_get_their_share_of_the_budget_and_the_session_is_closed():
  session = MagicMock()
  with (
    patch("robosystems.database.SessionFactory", return_value=session),
    patch.object(
      document_service.DocumentService,
      "index_file",
      return_value=FileIndexOutcome("doc_1", "indexed", 2, 2),
    ) as index,
  ):
    outcome = index_stored_file(_GRAPH, "doc_1", 1000.0)

  assert outcome.status == "indexed"
  assert index.call_args.kwargs == {
    "budget_seconds": 1000.0 * document_service._INDEX_READ_SHARE
  }
  session.close.assert_called_once()


def test_a_document_deleted_before_its_task_ran_is_not_an_error():
  session = MagicMock()
  with (
    patch("robosystems.database.SessionFactory", return_value=session),
    patch.object(
      document_service.DocumentService, "index_file", side_effect=KeyError("gone")
    ),
  ):
    outcome = index_stored_file(_GRAPH, "doc_1", 1000.0)

  assert (outcome.status, outcome.pages_indexed) == ("deleted", 0)
  session.close.assert_called_once()


async def test_queueing_names_the_document_and_who_asked():
  with patch(
    "robosystems.worker.client.enqueue_task", new_callable=AsyncMock
  ) as enqueue:
    await queue_file_index(_GRAPH, "doc_1", "user_1")

  enqueue.assert_awaited_once_with(
    FILE_INDEX_TASK, _GRAPH, "user_1", {"document_id": "doc_1"}
  )


async def test_a_file_that_cannot_be_queued_is_marked_failed():
  doc = MagicMock(file_status=FILE_INDEXING)
  session = MagicMock()
  with (
    patch(
      "robosystems.worker.client.enqueue_task",
      new_callable=AsyncMock,
      side_effect=ConnectionError("queue down"),
    ),
    patch("robosystems.database.SessionFactory", return_value=session),
    patch.object(
      document_service.Document, "get_by_id_and_graph", return_value=doc
    ) as get,
  ):
    await queue_file_index(_GRAPH, "doc_1", "user_1")

  get.assert_called_once_with("doc_1", _GRAPH, session)
  assert doc.file_status == FILE_INDEX_FAILED
  session.commit.assert_called_once()
  session.close.assert_called_once()


@pytest.mark.parametrize("error", [RuntimeError("database down"), TimeoutError()])
async def test_a_task_that_breaks_does_not_leave_the_file_waiting(error):
  task = _task({"document_id": "doc_1"})

  with (
    patch("robosystems.operations.document_tasks.index_stored_file", side_effect=error),
    patch("robosystems.operations.document_tasks.fail_file_index") as fail,
    pytest.raises(type(error)),
  ):
    await task.execute()

  fail.assert_called_once_with(_GRAPH, "doc_1")
