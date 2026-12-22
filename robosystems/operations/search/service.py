"""Graph-scoped search and retrieval, returning Pydantic models: OpenSearch
here, and the choice of store for a graph."""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Protocol

from robosystems.config import env
from robosystems.logger import logger
from robosystems.models.api.search import (
  DocumentSection,
  SearchHit,
  SearchRequest,
  SearchResponse,
)

from .client import HYBRID_CANDIDATE_DEPTH, OpenSearchClient
from .postgres import PostgresSearchService, SectionInput

if TYPE_CHECKING:
  from .embeddings import EmbeddingService

# Snippet fallback length when no highlights available
SNIPPET_FALLBACK_LENGTH = 300

# A grouped search over-fetches so a page still fills once repeats fold, from
# a window no deeper than the hybrid candidate pool. Over-fetching leaves the
# ranking unchanged only because that pool is fixed.
GROUP_FETCH_FACTOR = 4
GROUP_FETCH_WINDOW = HYBRID_CANDIDATE_DEPTH

# (entity_cik, section_id, part): the same disclosure, or the same part of a
# long section, from a filer's successive filings.
GroupKey = tuple[str, str, int]


def group_successive_filings(
  hits: list[SearchHit], keys: list[GroupKey | None]
) -> list[SearchHit]:
  """Fold hits that share a group key into one, in ranked order.

  The group sits where its best-ranked member ranked. Its lead is that
  member, or the newest filing among members tied with it — identical
  boilerplate scores identically — and carries how many others it folded.
  A hit without a key (an uploaded document has no filer) is never folded.
  """
  groups: dict[GroupKey, list[SearchHit]] = {}
  order: list[SearchHit | GroupKey] = []
  for hit, key in zip(hits, keys, strict=True):
    if key is None:
      order.append(hit)
      continue
    if key not in groups:
      groups[key] = []
      order.append(key)
    groups[key].append(hit)

  grouped: list[SearchHit] = []
  for item in order:
    if isinstance(item, SearchHit):
      grouped.append(item)
      continue
    members = groups[item]
    best = members[0].score
    lead = max(
      (m for m in members if m.score == best), key=lambda m: m.filing_date or ""
    )
    if len(members) > 1:
      lead = lead.model_copy(update={"also_in_filings": len(members) - 1})
    grouped.append(lead)
  return grouped


class SearchService:
  """Search service scoped by graph_id. BM25 default, hybrid opt-in."""

  def __init__(self, client: OpenSearchClient) -> None:
    self.client = client
    self._embedding_service: EmbeddingService | None = None

  @property
  def embedding_service(self) -> EmbeddingService:
    """Lazy-load the platform embedding service."""
    if self._embedding_service is None:
      from .embeddings import get_embedding_service

      self._embedding_service = get_embedding_service()
      logger.info("Loaded EmbeddingService for search")
    return self._embedding_service

  @staticmethod
  def _entity_filter(graph_id: str, entity: str) -> str:
    """A renamed SEC filer by CIK: indexed sections keep the ticker they were
    written with, and every section carries the CIK."""
    from robosystems.adapters.sec.mcp.report_resolver import (
      SEC_GRAPH_ID,
      renamed_filer_cik_sync,
    )

    if graph_id != SEC_GRAPH_ID:
      return entity
    return renamed_filer_cik_sync(entity) or entity

  def search_documents(self, graph_id: str, request: SearchRequest) -> SearchResponse:
    """Search documents with graph_id isolation.

    BM25 by default; hybrid BM25 + KNN when request.semantic is True.

    With request.group, hits from a filer's successive filings of the same
    section fold into one (group_successive_filings); the page is drawn from
    an over-fetched window. An entity filter turns grouping off.
    """
    grouping = request.group and not request.entity
    if grouping:
      fetch_size = min(
        GROUP_FETCH_WINDOW, (request.offset + request.size) * GROUP_FETCH_FACTOR
      )
      fetch_offset = 0
    else:
      fetch_size, fetch_offset = request.size, request.offset

    filters: dict[str, Any] = {}
    if request.entity:
      filters["entity"] = self._entity_filter(graph_id, request.entity)
    if request.form_type:
      filters["form_type"] = request.form_type
    if request.section:
      filters["section"] = request.section
    if request.element:
      filters["element"] = request.element
    if request.source_type:
      filters["source_type"] = request.source_type
    if request.fiscal_year:
      filters["fiscal_year"] = request.fiscal_year
    if request.date_from:
      filters["date_from"] = request.date_from
    if request.date_to:
      filters["date_to"] = request.date_to

    if request.semantic:
      query_embedding = self.embedding_service.embed_single(request.query)
      result = self.client.search_hybrid(
        query=request.query,
        query_embedding=query_embedding,
        graph_id=graph_id,
        filters=filters if filters else None,
        size=fetch_size,
        offset=fetch_offset,
        snippet_chars=request.snippet_chars,
      )
    else:
      result = self.client.search(
        query=request.query,
        graph_id=graph_id,
        filters=filters if filters else None,
        size=fetch_size,
        offset=fetch_offset,
        snippet_chars=request.snippet_chars,
      )

    hits: list[SearchHit] = []
    keys: list[GroupKey | None] = []
    for hit in result.get("hits", {}).get("hits", []):
      source = hit.get("_source", {})
      highlight = hit.get("highlight", {})

      content_fragments = highlight.get("content", [])
      if content_fragments:
        snippet = " ... ".join(content_fragments)
      else:
        # The search excludes content from _source, so with no highlight
        # section_label is the only context available.
        snippet = source.get("section_label", "")

      doc_id = hit.get("_id", source.get("document_id", ""))
      # A part of a long SEC section carries the id its parts share; a user
      # doc's section is "udoc_{pg_doc_id}_{idx}" and its parent is the PG doc
      parent_doc_id = source.get("parent_document_id")
      if parent_doc_id is None and doc_id.startswith("udoc_"):
        parent_doc_id = doc_id.rsplit("_", 1)[0].removeprefix("udoc_") or None

      hits.append(
        SearchHit(
          document_id=doc_id,
          score=hit.get("_score", 0.0),
          source_type=source.get("source_type", ""),
          parent_document_id=parent_doc_id,
          part=source.get("part") or 1,
          part_count=source.get("part_count") or 1,
          next_document_id=source.get("next_document_id"),
          entity_ticker=source.get("entity_ticker"),
          entity_name=source.get("entity_name"),
          section_label=source.get("section_label"),
          section_id=source.get("section_id"),
          element_qname=source.get("element_qname"),
          xbrl_elements=source.get("xbrl_elements"),
          filing_date=source.get("filing_date"),
          fiscal_year=source.get("fiscal_year") or None,
          form_type=source.get("form_type"),
          accession_number=source.get("accession_number"),
          snippet=snippet,
          content_length=source.get("content_length", 0),
          content_url=source.get("content_url"),
          document_title=source.get("document_title"),
          tags=source.get("tags"),
          folder=source.get("folder"),
        )
      )
      cik, section_id = source.get("entity_cik"), source.get("section_id")
      keys.append(
        (cik, section_id, source.get("part") or 1) if cik and section_id else None
      )

    if grouping:
      hits = group_successive_filings(hits, keys)
      hits = hits[request.offset : request.offset + request.size]

    total = result.get("hits", {}).get("total", {})
    total_count = total.get("value", 0) if isinstance(total, dict) else total

    return SearchResponse(
      total=total_count,
      hits=hits,
      query=request.query,
      graph_id=graph_id,
    )

  def get_document_section(
    self, graph_id: str, document_id: str
  ) -> DocumentSection | None:
    """Retrieve full document section by ID with graph_id verification."""
    doc = self.client.get_document(document_id, graph_id)
    if doc is None:
      return None

    return DocumentSection(
      document_id=document_id,
      graph_id=doc.get("graph_id", graph_id),
      source_type=doc.get("source_type", ""),
      parent_document_id=doc.get("parent_document_id"),
      part=doc.get("part") or 1,
      part_count=doc.get("part_count") or 1,
      next_document_id=doc.get("next_document_id"),
      entity_ticker=doc.get("entity_ticker"),
      entity_name=doc.get("entity_name"),
      entity_cik=doc.get("entity_cik"),
      section_label=doc.get("section_label"),
      section_id=doc.get("section_id"),
      element_qname=doc.get("element_qname"),
      filing_date=doc.get("filing_date"),
      fiscal_year=doc.get("fiscal_year") or None,
      fiscal_period=doc.get("fiscal_period"),
      form_type=doc.get("form_type"),
      accession_number=doc.get("accession_number"),
      content=doc.get("content", ""),
      content_url=doc.get("content_url"),
      content_length=doc.get("content_length", 0),
      document_title=doc.get("document_title"),
      tags=doc.get("tags"),
      folder=doc.get("folder"),
    )

  def index_sections(
    self,
    graph_id: str,
    base_id: str,
    sections: Sequence[SectionInput],
    *,
    title: str,
    tags: list[str] | None,
    folder: str | None,
  ) -> None:
    """Index a user document's sections, replacing the ones it had.

    The sections arrive already embedded: they were written to PostgreSQL
    first, and this is the second write of the same rows.
    """
    from .embeddings import EMBEDDING_MODEL_ID

    self.client.delete_by_document_prefix(graph_id, base_id)
    self.client.bulk_index(
      [
        {
          "graph_id": graph_id,
          "document_id": f"{base_id}_{position}",
          "source_type": "uploaded_doc",
          "document_title": title,
          "section_id": section.section_id,
          "section_label": section.section_label,
          "content": section.content,
          "content_length": len(section.content),
          "tags": tags,
          "folder": folder,
          "embedding": section.embedding,
          "embedding_model": EMBEDDING_MODEL_ID,
        }
        for position, section in enumerate(sections)
      ]
    )

  def delete_document(self, graph_id: str, document_id: str) -> bool:
    """Delete a document and all its sections.

    Tries an exact id match first, then falls back to a prefix match that
    sweeps every section of a multi-section document.
    """
    if self.client.delete_document(document_id, graph_id):
      return True
    deleted = self.client.delete_by_document_prefix(graph_id, document_id)
    return deleted > 0

  def index_documents(
    self, graph_id: str, documents: list[dict[str, Any]]
  ) -> dict[str, int]:
    """Index documents for a graph_id (used by SEC pipeline)."""
    for doc in documents:
      doc["graph_id"] = graph_id
    return self.client.bulk_index(documents)

  def health(self) -> dict[str, Any]:
    """Check search service health."""
    return self.client.health()


class DocumentSearch(Protocol):
  """What a caller reads search through, whichever store answers."""

  def search_documents(
    self, graph_id: str, request: SearchRequest
  ) -> SearchResponse: ...

  def get_document_section(
    self, graph_id: str, document_id: str
  ) -> DocumentSection | None: ...


_service: SearchService | None = None
_postgres_service: PostgresSearchService | None = None


def get_opensearch_service() -> SearchService | None:
  """The OpenSearch service singleton: the corpus of a shared repository, and
  the second copy of user documents while both stores are written.

  None when search is off, when this deployment runs no OpenSearch
  (``OPENSEARCH_ENABLED``), or when OpenSearch cannot be reached.
  """
  global _service
  if _service is not None:
    return _service

  if not env.SEMANTIC_SEARCH_ENABLED or not env.OPENSEARCH_ENABLED:
    return None

  try:
    client = OpenSearchClient(env.OPENSEARCH_URL, env.OPENSEARCH_INDEX)
    client.create_index_if_not_exists()
    _service = SearchService(client)
    logger.info("Search service initialized")
    return _service
  except Exception as e:
    logger.warning(f"Failed to initialize search service: {e}")
    return None


def get_postgres_search_service() -> PostgresSearchService | None:
  """Search over user graphs' sections in the platform database. None when
  search is off."""
  global _postgres_service
  if not env.SEMANTIC_SEARCH_ENABLED:
    return None
  if _postgres_service is None:
    _postgres_service = PostgresSearchService()
  return _postgres_service


def get_search_service(graph_id: str) -> DocumentSearch | None:
  """The search a graph reads, or None when it has none.

  A shared repository is searched in OpenSearch. A user graph's sections are
  in both stores; it reads OpenSearch where this deployment runs one, and
  PostgreSQL where it does not.
  """
  from robosystems.config.shared_repositories import (
    is_shared_repository_or_subgraph,
  )

  if is_shared_repository_or_subgraph(graph_id) or env.OPENSEARCH_ENABLED:
    return get_opensearch_service()
  return get_postgres_search_service()
