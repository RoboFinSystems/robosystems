"""The same search through both stores, side by side.

User graphs' sections are written to PostgreSQL and to OpenSearch while the
move between them is under way. This is how the two are compared before a
graph's search is read from PostgreSQL: section counts, and for each query the
two rankings. It goes when OpenSearch stops holding user documents.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from robosystems.models.api.search import SearchHit, SearchRequest

from .postgres import USER_SOURCE_TYPE, PostgresSearchService
from .service import SearchService


@dataclass(frozen=True)
class RankedHit:
  document_id: str
  score: float
  title: str | None
  section: str | None
  snippet: str


@dataclass(frozen=True)
class QueryComparison:
  """One query in one mode: what each store ranked, and where they agree."""

  query: str
  semantic: bool
  opensearch: list[RankedHit]
  postgres: list[RankedHit]
  opensearch_total: int
  postgres_total: int

  @property
  def shared(self) -> int:
    """Sections both stores returned."""
    return len(
      {hit.document_id for hit in self.opensearch}
      & {hit.document_id for hit in self.postgres}
    )

  @property
  def same_first(self) -> bool:
    """Both lead with the same section, or both found nothing."""
    first = [
      hits[0].document_id if hits else None for hits in (self.opensearch, self.postgres)
    ]
    return first[0] == first[1]


@dataclass(frozen=True)
class GraphComparison:
  graph_id: str
  opensearch_sections: int
  postgres_sections: int
  queries: list[QueryComparison] = field(default_factory=list)

  @property
  def counts_match(self) -> bool:
    return self.opensearch_sections == self.postgres_sections


def compare_graph(
  graph_id: str,
  queries: list[str],
  *,
  opensearch: SearchService,
  postgres: PostgresSearchService,
  size: int = 5,
) -> GraphComparison:
  """Section counts in both stores, and each query run keyword-only and
  hybrid through both."""
  comparisons = []
  for query in queries:
    for semantic in (False, True):
      request = SearchRequest(query=query, semantic=semantic, size=size)
      from_opensearch = opensearch.search_documents(graph_id, request)
      from_postgres = postgres.search_documents(graph_id, request)
      comparisons.append(
        QueryComparison(
          query=query,
          semantic=semantic,
          opensearch=[_ranked(hit) for hit in from_opensearch.hits],
          postgres=[_ranked(hit) for hit in from_postgres.hits],
          opensearch_total=from_opensearch.total,
          postgres_total=from_postgres.total,
        )
      )
  return GraphComparison(
    graph_id=graph_id,
    opensearch_sections=opensearch.client.count_by_source_type(
      graph_id, USER_SOURCE_TYPE
    ),
    postgres_sections=postgres.store.count(graph_id),
    queries=comparisons,
  )


def format_comparison(comparison: QueryComparison) -> str:
  """The two rankings as text, one store above the other."""
  mode = "hybrid" if comparison.semantic else "keyword"
  lines = [
    f'"{comparison.query}" ({mode}): {comparison.shared} shared, '
    f"first {'agrees' if comparison.same_first else 'DIFFERS'}; totals "
    f"opensearch {comparison.opensearch_total}, postgres {comparison.postgres_total}"
  ]
  for name, hits in (
    ("opensearch", comparison.opensearch),
    ("postgres", comparison.postgres),
  ):
    lines.append(f"  {name}:")
    if not hits:
      lines.append("    (nothing)")
    for rank, hit in enumerate(hits, 1):
      lines.append(
        f"    {rank}. [{hit.score:.3f}] {hit.title} / {hit.section}  "
        f"({hit.document_id})"
      )
  return "\n".join(lines)


def _ranked(hit: SearchHit) -> RankedHit:
  return RankedHit(
    document_id=hit.document_id,
    score=hit.score,
    title=hit.document_title,
    section=hit.section_label,
    snippet=hit.snippet,
  )
