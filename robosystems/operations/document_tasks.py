"""Worker task that reads a stored document file for search.

Completing an upload that asks for search, or turning a stored file's search
on, queues one of these. The reading and embedding live in
``operations/document_service``; the worker supplies the queue, the budget and
a process whose read slots are not the API's, so indexing a file never makes
``read-document-file`` answer busy on the same graph.
"""

from __future__ import annotations

import asyncio
from typing import Any

from robosystems.logger import get_logger
from robosystems.operations.document_service import (
  FILE_INDEX_TASK,
  fail_file_index,
  index_stored_file,
)
from robosystems.worker.tasks import register_task
from robosystems.worker.tasks.base import BaseTask

logger = get_logger(__name__)


@register_task(FILE_INDEX_TASK)
class DocumentFileIndexTask(BaseTask):
  """Read one stored PDF's pages, embed them and store them as sections."""

  async def execute(self) -> dict[str, Any]:
    graph_id = self.require_graph_id()
    document_id = str(self.params["document_id"])

    await self.report_progress("Reading the file for search...", percent=10)
    # A file that cannot be read is an outcome, not a task failure: its state
    # says so on the document, and the operation completes.
    try:
      outcome = await self.run_blocking(
        index_stored_file, graph_id, document_id, float(self.budget_seconds)
      )
    except BaseException:
      # Out of budget, cancelled or broken: a file left `indexing` would hold
      # its place in the document limit with nothing reading it. A read that
      # still lands afterwards writes its pages over this.
      await asyncio.shield(asyncio.to_thread(fail_file_index, graph_id, document_id))
      raise
    logger.info(
      f"Document {document_id} read for search on {graph_id}: {outcome.status}, "
      f"{outcome.pages_indexed} of {outcome.page_count} pages indexed"
    )
    return {
      "graph_id": graph_id,
      "document_id": document_id,
      "status": outcome.status,
      "pages_indexed": outcome.pages_indexed,
      "page_count": outcome.page_count,
    }
