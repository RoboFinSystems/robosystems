"""Full-text search over unstructured text, scoped by graph_id.

A shared repository's filing text is searched in OpenSearch; a user graph's
documents are sectioned into the platform database (``postgres``).
"""

from .client import OpenSearchClient
from .embeddings import EmbeddingService, get_embedding_service
from .postgres import PostgresSearchService, SectionInput
from .service import (
  DocumentSearch,
  SearchService,
  get_opensearch_service,
  get_postgres_search_service,
  get_search_service,
)

__all__ = [
  "DocumentSearch",
  "EmbeddingService",
  "OpenSearchClient",
  "PostgresSearchService",
  "SearchService",
  "SectionInput",
  "get_embedding_service",
  "get_opensearch_service",
  "get_postgres_search_service",
  "get_search_service",
]
