"""Rebuild the searchable sections of user graphs' documents.

PostgreSQL holds every uploaded document as the source of truth; its sections
(``document_sections``) are derived from it. This job walks every ``Document``
row through the same section → embed → store path a save takes. Run it to
fill the sections of documents saved before the table existed (an upgrade
from a release that kept them in OpenSearch does this), or to repair a graph.

A stored file is rebuilt too when it is indexed for search: its PDF is read
again and its pages re-embedded. A file that is only stored has no sections
and is passed over, as it is by ``only_missing``, which looks for text
documents alone.

SEC content is not rebuilt here; that is the SEC text-index pipeline.
"""

from typing import Any

from dagster import Config, OpExecutionContext, job, op

from robosystems.dagster.resources import DatabaseResource


class RebuildDocumentsConfig(Config):
  """One graph, or — left unset — every graph that has documents.

  ``only_missing`` skips a document that already has sections, so the job
  can run after every upgrade and do nothing where nothing is missing.
  """

  graph_id: str | None = None
  only_missing: bool = False


@op
def rebuild_documents(
  context: OpExecutionContext,
  config: RebuildDocumentsConfig,
  db: DatabaseResource,
) -> dict[str, Any]:
  """Re-section every document row, graph by graph, continuing past failures.

  A document that fails stays in PostgreSQL, so the recovery is a re-run for
  its graph; one bad row must not strand every other tenant's search. A graph
  is walked by id and one document is loaded at a time, so a graph at its
  tier's limit never has all its content in memory.
  """
  from robosystems.models.core import Document
  from robosystems.operations.document_service import DocumentService

  totals = {"graphs": 0, "documents": 0, "sections": 0, "failed": 0}

  with db.get_session() as session:
    graph_ids = [config.graph_id] if config.graph_id else Document.graph_ids(session)
    service = DocumentService(session)

    for graph_id in graph_ids:
      indexed = sections = failed = 0
      doc_ids = Document.ids_by_graph(
        graph_id, session, without_sections=config.only_missing
      )
      if config.only_missing and not doc_ids:
        continue
      for doc_id in doc_ids:
        try:
          doc = Document.get_by_id_and_graph(doc_id, graph_id, session)
          if doc is None:
            continue
          response = service.resync_document(doc)
        except Exception as e:
          # Leaves the session usable for the next document.
          session.rollback()
          failed += 1
          context.log.error(f"{graph_id}: document {doc_id} failed to index: {e}")
          continue
        indexed += 1
        sections += response.sections_indexed
        session.expunge(doc)

      context.log.info(
        f"{graph_id}: {indexed} documents, {sections} sections indexed"
        + (f", {failed} failed" if failed else "")
      )
      totals["graphs"] += 1
      totals["documents"] += indexed
      totals["sections"] += sections
      totals["failed"] += failed

  if totals["failed"]:
    context.log.warning(
      f"{totals['failed']} documents failed to index; re-run their graphs"
    )
  context.log.info(
    f"Rebuilt {totals['documents']} documents ({totals['sections']} sections) "
    f"across {totals['graphs']} graphs"
  )
  return totals


@job(
  tags={"dagster/priority": "1", "dagster/max_retries": 3},
  description=(
    "Rebuild the searchable sections of user graphs' documents from their rows"
  ),
)
def rebuild_documents_job():
  """Launched by an upgrade for documents without sections, and by hand to
  rebuild every document or repair one graph."""
  rebuild_documents()
