"""Rebuild the searchable sections of user graphs' documents.

PostgreSQL holds every uploaded document as the source of truth; its sections
(``document_sections``, and the copy in OpenSearch where the deployment runs
one) are derived from it. This job walks every ``Document`` row through the
same section → embed → store path a save takes. Run it to fill the sections
of documents saved before the table existed, and after the OpenSearch index is
recreated (``just admin <env> search recreate-index``) or otherwise lost.

SEC content is not rebuilt here; that is the SEC text-index pipeline.
"""

from typing import Any

from dagster import Config, OpExecutionContext, job, op

from robosystems.dagster.resources import DatabaseResource


class RebuildDocumentsConfig(Config):
  """One graph, or — left unset — every graph that has documents."""

  graph_id: str | None = None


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
      for doc_id in Document.ids_by_graph(graph_id, session):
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
  """Manually triggered: to backfill, after ``search recreate-index``, or to
  repair one graph."""
  rebuild_documents()


class CompareDocumentSearchConfig(Config):
  """One graph and the queries to run through both stores; with no graph,
  every graph that has documents, counts only."""

  graph_id: str | None = None
  queries: list[str] = []
  size: int = 5


@op
def compare_document_search(
  context: OpExecutionContext,
  config: CompareDocumentSearchConfig,
  db: DatabaseResource,
) -> dict[str, Any]:
  """Section counts in PostgreSQL and OpenSearch, and each query's two
  rankings, logged side by side for a person to read.

  Reads only. It needs a deployment that runs OpenSearch: without one there
  is nothing to compare against.
  """
  from robosystems.models.core import Document
  from robosystems.operations.search import (
    get_opensearch_service,
    get_postgres_search_service,
  )
  from robosystems.operations.search.compare import compare_graph, format_comparison

  opensearch = get_opensearch_service()
  postgres = get_postgres_search_service()
  if opensearch is None or postgres is None:
    raise RuntimeError(
      "Both stores are needed: search must be on and OpenSearch running."
    )

  with db.get_session() as session:
    graph_ids = [config.graph_id] if config.graph_id else Document.graph_ids(session)

  mismatched: list[str] = []
  different_first = 0
  compared = 0
  for graph_id in graph_ids:
    result = compare_graph(
      graph_id,
      config.queries if config.graph_id else [],
      opensearch=opensearch,
      postgres=postgres,
      size=config.size,
    )
    context.log.info(
      f"{graph_id}: {result.postgres_sections} sections in postgres, "
      f"{result.opensearch_sections} in opensearch"
      + ("" if result.counts_match else "  <-- DIFFERENT")
    )
    if not result.counts_match:
      mismatched.append(graph_id)
    for comparison in result.queries:
      compared += 1
      different_first += not comparison.same_first
      context.log.info(format_comparison(comparison))

  if mismatched:
    context.log.warning(
      f"Section counts differ on {len(mismatched)} graphs; run "
      f"rebuild_documents_job for them: {', '.join(mismatched)}"
    )
  return {
    "graphs": len(graph_ids),
    "count_mismatches": mismatched,
    "queries_compared": compared,
    "first_hit_differs": different_first,
  }


@job(
  tags={"dagster/priority": "1"},
  description=(
    "Compare user graphs' document search in PostgreSQL and OpenSearch: section "
    "counts, and the two rankings of each query"
  ),
)
def compare_document_search_job():
  """Manually triggered, before user graphs' search is read from PostgreSQL."""
  compare_document_search()
