"""User graphs' document search in the platform database (``document_sections``).

Every statement filters on ``graph_id``: tenancy is the mandatory filter, as it
is for documents and memory. Keyword search is Postgres full-text over a stored
``tsvector``; the vector half of a hybrid search is an exact cosine scan over
one graph's rows, so its ranking has no index to drift from. Each read opens
and closes its own session and runs under a statement timeout; callers run them
off the event loop.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from sqlalchemy import (
  case,
  cast,
  delete,
  func,
  literal,
  literal_column,
  select,
  text,
)
from sqlalchemy.dialects.postgresql import TSQUERY
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session

from robosystems.logger import logger
from robosystems.models.api.search import (
  DocumentSection,
  SearchHit,
  SearchRequest,
  SearchResponse,
)
from robosystems.models.core.document import (
  FILE_SOURCE_TYPE,
  ORIGIN_FILE_PAGE,
  ORIGIN_MARKDOWN,
  TEXT_SEARCH_CONFIG,
  TEXT_SOURCE_TYPE,
  Document,
  DocumentSectionRow,
  to_tsvector_sql,
)

from .client import HIGHLIGHT_FRAGMENT_SIZE, HIGHLIGHT_FRAGMENTS, HYBRID_CANDIDATE_DEPTH

if TYPE_CHECKING:
  from .embeddings import EmbeddingService

USER_SOURCE_TYPE = TEXT_SOURCE_TYPE
# What a hit says it came from, by the origin of its row: a section of a text
# document, or a page of a stored file.
_SOURCE_TYPE_OF = {
  ORIGIN_MARKDOWN: TEXT_SOURCE_TYPE,
  ORIGIN_FILE_PAGE: FILE_SOURCE_TYPE,
}
_ORIGIN_OF = {source: origin for origin, source in _SOURCE_TYPE_OF.items()}

# A search shares the platform database with authentication and billing.
SEARCH_STATEMENT_TIMEOUT_MS = 5_000

# [keyword, vector]: the weights the OpenSearch hybrid pipeline uses.
HYBRID_WEIGHTS = (0.4, 0.6)
# The lowest candidate of a half keeps a trace of its match, as it does in
# OpenSearch's min-max normalization.
HYBRID_FLOOR = 0.001

# A keyword search counts its matches up to here, as OpenSearch does.
MAX_COUNTED_MATCHES = 10_000

# Up to this many sections, the vector half scans a graph whole and is exact.
EXACT_SCAN_MAX_SECTIONS = 10_000
# Above it the HNSW index answers. The index holds every graph's sections, so
# it keeps scanning until enough of this graph's are found (iterative scan).
# ef_search 400 measured 99.8% of the exact top 100 (the worst query 98%) and
# all of the top 10 on 17,825 real filing sections, in 3 ms; the default 40
# gave 98.6% and a worst query of 93%.
_APPROXIMATE_SCAN_SQL = text(
  "SELECT set_config('hnsw.iterative_scan', 'relaxed_order', true), "
  "set_config('hnsw.ef_search', '400', true)"
)

# ts_rank weights for {D, C, B, A}: the label (A) counts twice the body (B).
_RANK_WEIGHTS = literal_column("'{0.1, 0.2, 0.5, 1.0}'::real[]")
_BODY_ONLY = literal_column("'{0, 0, 1, 0}'::real[]")
# Divide a rank by 1 + log(length), so a long section does not win on bulk.
_RANK_NORMALIZATION = 1

# Any term may match, as in OpenSearch's multi_match; the rank orders them.
# plainto_tsquery and websearch_to_tsquery require every term.
_OR_QUERY_SQL = text(
  "SELECT (SELECT string_agg("
  "'''' || replace(replace(lexeme, '\\', '\\\\'), '''', '''''') || '''', ' | ') "
  f"FROM unnest({to_tsvector_sql(':query')}))::tsquery::text"
)

# About this many characters to a word, for a fragment sized in characters.
_CHARS_PER_WORD = 7

# The filing filters describe SEC filings. A user's section carries none of
# them, so asking for one matches nothing.
_FILING_FILTERS = (
  "entity",
  "form_type",
  "element",
  "fiscal_year",
  "date_from",
  "date_to",
)


@dataclass(frozen=True)
class SectionInput:
  """One section to store: what the markdown parser returns, and its vector.

  ``position`` is where the section sits in its document. Left unset, sections
  are numbered in the order given; a stored file's pages give their page
  number, so a page with no text leaves a gap and a row's id names its page.
  """

  section_id: str | None
  section_label: str | None
  content: str
  embedding: list[float] | None
  position: int | None = None


def section_row_id(document_id: str, position: int) -> str:
  """``udoc_<document id>_<position>``: the id a hit has always carried."""
  return f"udoc_{document_id}_{position}"


def replace_sections(
  session: Session,
  document: Document,
  sections: Sequence[SectionInput],
  *,
  origin: str = ORIGIN_MARKDOWN,
) -> list[str]:
  """Replace a document's sections inside the caller's transaction.

  Nothing is committed here: the caller commits the document and its sections
  together, so a search never sees one without the other. The document row is
  locked first: two saves of one document would otherwise both delete and
  then insert the same section ids, and the second would fail.
  """
  session.execute(
    select(Document.id)
    .where(Document.id == document.id, Document.graph_id == document.graph_id)
    .with_for_update()
  )
  session.execute(
    delete(DocumentSectionRow).where(
      DocumentSectionRow.graph_id == document.graph_id,
      DocumentSectionRow.document_id == document.id,
    )
  )
  ids: list[str] = []
  for index, section in enumerate(sections):
    position = index if section.position is None else section.position
    row_id = section_row_id(document.id, position)
    ids.append(row_id)
    session.add(
      DocumentSectionRow(
        id=row_id,
        document_id=document.id,
        graph_id=document.graph_id,
        position=position,
        section_id=section.section_id,
        section_label=section.section_label,
        content=section.content,
        content_length=len(section.content),
        origin=origin,
        embedding=section.embedding,
      )
    )
  return ids


def blend_hybrid(
  keyword: Sequence[tuple[str, float]], vector: Sequence[tuple[str, float]]
) -> list[tuple[str, float]]:
  """Blend two candidate lists into one ranking, best first.

  Each half is min-max normalized over its own candidates, then the two are
  averaged by ``HYBRID_WEIGHTS``; a section missing from a half scores zero
  there. Ties fall in id order, so paging is stable.
  """
  blended: dict[str, float] = {}
  for weight, candidates in zip(HYBRID_WEIGHTS, (keyword, vector), strict=True):
    for row_id, score in _min_max(candidates).items():
      blended[row_id] = blended.get(row_id, 0.0) + weight * score
  return sorted(blended.items(), key=lambda item: (-item[1], item[0]))


def _min_max(candidates: Sequence[tuple[str, float]]) -> dict[str, float]:
  if not candidates:
    return {}
  scores = [score for _, score in candidates]
  low, high = min(scores), max(scores)
  if high == low:
    return dict.fromkeys((row_id for row_id, _ in candidates), 1.0)
  return {
    row_id: max((score - low) / (high - low), HYBRID_FLOOR)
    for row_id, score in candidates
  }


@dataclass(frozen=True)
class _Scope:
  """The sections one search may read: a graph's, narrowed by what was asked."""

  graph_id: str
  section: str | None = None
  origin: str | None = None

  def of(self, statement):
    statement = statement.where(DocumentSectionRow.graph_id == self.graph_id)
    if self.section:
      # Ids are slugs in lower case; a qname asked for keeps its case.
      statement = statement.where(
        DocumentSectionRow.section_id.in_(sorted({self.section, self.section.lower()}))
      )
    if self.origin:
      statement = statement.where(DocumentSectionRow.origin == self.origin)
    return statement


def _page_of(row: dict[str, Any]) -> int | None:
  """The page a stored file's row holds; None for a text document's section."""
  return row["position"] if row["origin"] == ORIGIN_FILE_PAGE else None


def _headline_options(snippet_chars: int | None) -> str:
  """ts_headline options for the snippet budget OpenSearch highlighting takes:
  fragments of about the standard size, and as many as the budget holds."""
  fragment_size = HIGHLIGHT_FRAGMENT_SIZE
  fragments = HIGHLIGHT_FRAGMENTS
  if snippet_chars is not None:
    fragment_size = min(fragment_size, snippet_chars)
    fragments = max(1, snippet_chars // fragment_size)
  max_words = max(6, fragment_size // _CHARS_PER_WORD)
  min_words = max(3, max_words // 3)
  return (
    f'StartSel="", StopSel="", MaxFragments={fragments}, MaxWords={max_words}, '
    f'MinWords={min_words}, FragmentDelimiter=" ... "'
  )


class PostgresSectionStore:
  """Keyword and vector reads over one graph's document sections."""

  def __init__(self, session_factory: Callable[[], Session] | None = None) -> None:
    if session_factory is None:
      from robosystems.database import SessionFactory

      session_factory = SessionFactory
    self._session_factory = session_factory

  @contextmanager
  def _session(self):
    session = self._session_factory()
    try:
      session.execute(
        text("SELECT set_config('statement_timeout', :ms, true)"),
        {"ms": str(SEARCH_STATEMENT_TIMEOUT_MS)},
      )
      yield session
    finally:
      # Ends the transaction the timeout was set for.
      session.rollback()
      session.close()

  def search(
    self,
    graph_id: str,
    query: str,
    *,
    embedding: list[float] | None = None,
    section: str | None = None,
    origin: str | None = None,
    size: int = 10,
    offset: int = 0,
    snippet_chars: int | None = None,
  ) -> tuple[int, list[dict[str, Any]]]:
    """A page of hits, best first, and how many sections matched. ``origin``
    keeps the sections of one kind (a text document's, or a stored file's).

    Keyword only without ``embedding``; with one, the keyword and vector
    candidates are blended (``blend_hybrid``) from a fixed pool a side, so a
    page is a prefix of a longer page and the count is the pool's.
    """
    with self._session() as session:
      tsquery = self._or_query(session, query)
      scope = _Scope(graph_id, section, origin)
      if embedding is None:
        total, page = self._keyword_page(session, scope, tsquery, size, offset)
      else:
        ranked = blend_hybrid(
          self._keyword_candidates(session, scope, tsquery),
          self._vector_candidates(session, scope, embedding),
        )
        total, page = len(ranked), ranked[offset : offset + size]
      rows = self._hydrate(
        session, graph_id, [row_id for row_id, _ in page], tsquery, snippet_chars
      )
      return total, [
        {**rows[row_id], "score": score} for row_id, score in page if row_id in rows
      ]

  def get(self, graph_id: str, row_id: str) -> dict[str, Any] | None:
    """One section whole, with its document's title, tags and folder."""
    with self._session() as session:
      row = session.execute(
        select(
          DocumentSectionRow.id,
          DocumentSectionRow.document_id,
          DocumentSectionRow.section_id,
          DocumentSectionRow.section_label,
          DocumentSectionRow.content,
          DocumentSectionRow.content_length,
          DocumentSectionRow.origin,
          DocumentSectionRow.position,
          Document.title,
          Document.tags,
          Document.folder,
        )
        .join(Document, Document.id == DocumentSectionRow.document_id)
        .where(DocumentSectionRow.graph_id == graph_id, DocumentSectionRow.id == row_id)
      ).one_or_none()
      return dict(row._mapping) if row is not None else None

  def count(self, graph_id: str) -> int:
    """Sections stored for a graph."""
    with self._session() as session:
      return (
        session.execute(
          select(func.count())
          .select_from(DocumentSectionRow)
          .where(DocumentSectionRow.graph_id == graph_id)
        ).scalar()
        or 0
      )

  @staticmethod
  def _or_query(session: Session, query: str) -> str | None:
    """The query as tsquery text matching any of its terms; None when it holds
    nothing but stopwords."""
    return session.execute(_OR_QUERY_SQL, {"query": query}).scalar()

  @staticmethod
  def _keyword_statement(scope: _Scope, tsquery: str):
    parsed = cast(literal(tsquery), TSQUERY)
    rank = func.ts_rank(
      _RANK_WEIGHTS, DocumentSectionRow.search_vector, parsed, _RANK_NORMALIZATION
    ).label("score")
    return scope.of(select(DocumentSectionRow.id, rank)).where(
      DocumentSectionRow.search_vector.op("@@")(parsed)
    ), rank

  def _keyword_page(
    self,
    session: Session,
    scope: _Scope,
    tsquery: str | None,
    size: int,
    offset: int,
  ) -> tuple[int, list[tuple[str, float]]]:
    if tsquery is None:
      return 0, []
    statement, rank = self._keyword_statement(scope, tsquery)
    # Counted without ranking, and no further than OpenSearch counts: on a
    # large graph an exact count of a common word cost as much as the search.
    matches = (
      scope.of(select(literal(1)))
      .where(DocumentSectionRow.search_vector.op("@@")(cast(literal(tsquery), TSQUERY)))
      .limit(MAX_COUNTED_MATCHES)
    )
    total = (
      session.execute(select(func.count()).select_from(matches.subquery())).scalar()
      or 0
    )
    rows = session.execute(
      statement.order_by(rank.desc(), DocumentSectionRow.id).limit(size).offset(offset)
    ).all()
    return total, [(row.id, float(row.score)) for row in rows]

  def _keyword_candidates(
    self, session: Session, scope: _Scope, tsquery: str | None
  ) -> list[tuple[str, float]]:
    if tsquery is None:
      return []
    statement, rank = self._keyword_statement(scope, tsquery)
    rows = session.execute(
      statement.order_by(rank.desc(), DocumentSectionRow.id).limit(
        HYBRID_CANDIDATE_DEPTH
      )
    ).all()
    return [(row.id, float(row.score)) for row in rows]

  def _vector_candidates(
    self, session: Session, scope: _Scope, embedding: list[float]
  ) -> list[tuple[str, float]]:
    """The nearest sections by cosine distance. A row without an embedding is
    never a candidate: it is found by keyword only.

    A graph up to ``EXACT_SCAN_MAX_SECTIONS`` is scanned whole, so its nearest
    sections are the true ones. A larger graph is read through the HNSW
    index, which is approximate and does not slow down as the graph grows.
    """
    distance = DocumentSectionRow.embedding.cosine_distance(embedding)
    graph_id = scope.graph_id
    statement = scope.of(select(DocumentSectionRow.id, distance)).where(
      DocumentSectionRow.embedding.is_not(None)
    )
    # The id as a second key keeps ties stable, and keeps the planner off the
    # vector index: an exact scan must not be answered approximately.
    exact = statement.order_by(distance, DocumentSectionRow.id).limit(
      HYBRID_CANDIDATE_DEPTH
    )
    rows = None
    if scope.section is None and self._is_large(session, graph_id):
      try:
        # A savepoint, so a server that refuses the settings (a pgvector
        # older than 0.8 has no iterative scan) leaves the session usable
        # and the search falls back to the scan.
        with session.begin_nested():
          session.execute(_APPROXIMATE_SCAN_SQL)
          # Distance alone: the only ordering the index can serve.
          rows = session.execute(
            statement.order_by(distance).limit(HYBRID_CANDIDATE_DEPTH)
          ).all()
      except DBAPIError as exc:
        logger.warning(f"Vector index unavailable, scanning {graph_id} exactly: {exc}")
        rows = None
      if rows is not None and len(rows) < HYBRID_CANDIDATE_DEPTH:
        # The index gave up before it found enough of this graph's sections
        # (few of them carry an embedding, or the graph is a small part of
        # the table). The scan finds whatever there is.
        rows = None
    if rows is None:
      rows = session.execute(exact).all()
    return [(row[0], 1.0 - float(row[1])) for row in rows]

  @staticmethod
  def _is_large(session: Session, graph_id: str) -> bool:
    """Whether a graph holds more sections than an exact scan should read.
    Reads at most that many index entries, never the whole graph."""
    return (
      session.execute(
        select(literal(1))
        .select_from(DocumentSectionRow)
        .where(DocumentSectionRow.graph_id == graph_id)
        .offset(EXACT_SCAN_MAX_SECTIONS)
        .limit(1)
      ).first()
      is not None
    )

  @staticmethod
  def _hydrate(
    session: Session,
    graph_id: str,
    row_ids: list[str],
    tsquery: str | None,
    snippet_chars: int | None,
  ) -> dict[str, dict[str, Any]]:
    """What a hit shows, for the rows of one page. ts_headline parses the
    text again, so it runs here and never over the candidates."""
    if not row_ids:
      return {}
    if tsquery is None:
      snippet = DocumentSectionRow.section_label
    else:
      parsed = cast(literal(tsquery), TSQUERY)
      # No match in the body (a label or a vector hit): the label is the
      # context there is, as it is when OpenSearch has no highlight.
      body_matched = (
        func.ts_rank(_BODY_ONLY, DocumentSectionRow.search_vector, parsed) > 0
      )
      snippet = case(
        (
          body_matched,
          func.ts_headline(
            literal_column(f"'{TEXT_SEARCH_CONFIG}'::regconfig"),
            DocumentSectionRow.content,
            parsed,
            _headline_options(snippet_chars),
          ),
        ),
        else_=DocumentSectionRow.section_label,
      )
    rows = session.execute(
      select(
        DocumentSectionRow.id,
        DocumentSectionRow.document_id,
        DocumentSectionRow.section_id,
        DocumentSectionRow.section_label,
        DocumentSectionRow.content_length,
        DocumentSectionRow.origin,
        DocumentSectionRow.position,
        snippet.label("snippet"),
        Document.title,
        Document.tags,
        Document.folder,
      )
      .join(Document, Document.id == DocumentSectionRow.document_id)
      .where(
        DocumentSectionRow.graph_id == graph_id,
        DocumentSectionRow.id.in_(row_ids),
      )
    ).all()
    return {row.id: dict(row._mapping) for row in rows}


class PostgresSearchService:
  """Search over a user graph's documents, answering as ``SearchService``
  does: the same request, the same response."""

  def __init__(self, store: PostgresSectionStore | None = None) -> None:
    self.store = store or PostgresSectionStore()
    self._embedding_service: EmbeddingService | None = None

  @property
  def embedding_service(self) -> EmbeddingService:
    if self._embedding_service is None:
      from .embeddings import get_embedding_service

      self._embedding_service = get_embedding_service()
    return self._embedding_service

  def search_documents(self, graph_id: str, request: SearchRequest) -> SearchResponse:
    """Keyword search by default; keyword and vector blended when
    ``request.semantic`` is set. ``group`` folds successive filings and a
    user's documents have none, so it changes nothing here."""
    if not self._can_match(request):
      return SearchResponse(total=0, hits=[], query=request.query, graph_id=graph_id)

    # Embedded before the store opens a session: no connection is held
    # while the model runs.
    embedding = (
      self.embedding_service.embed_single(request.query) if request.semantic else None
    )
    total, rows = self.store.search(
      graph_id,
      request.query,
      embedding=embedding,
      section=request.section,
      origin=_ORIGIN_OF.get(request.source_type or ""),
      size=request.size,
      offset=request.offset,
      snippet_chars=request.snippet_chars,
    )
    hits = [
      SearchHit(
        document_id=row["id"],
        score=row["score"],
        source_type=_SOURCE_TYPE_OF.get(row["origin"], USER_SOURCE_TYPE),
        parent_document_id=row["document_id"],
        page=_page_of(row),
        section_label=row["section_label"],
        section_id=row["section_id"],
        snippet=row["snippet"] or "",
        content_length=row["content_length"],
        document_title=row["title"],
        tags=row["tags"],
        folder=row["folder"],
      )
      for row in rows
    ]
    return SearchResponse(
      total=total, hits=hits, query=request.query, graph_id=graph_id
    )

  def get_document_section(
    self, graph_id: str, document_id: str
  ) -> DocumentSection | None:
    row = self.store.get(graph_id, document_id)
    if row is None:
      return None
    return DocumentSection(
      document_id=row["id"],
      graph_id=graph_id,
      source_type=_SOURCE_TYPE_OF.get(row["origin"], USER_SOURCE_TYPE),
      parent_document_id=row["document_id"],
      page=_page_of(row),
      section_label=row["section_label"],
      section_id=row["section_id"],
      content=row["content"],
      content_length=row["content_length"],
      document_title=row["title"],
      tags=row["tags"],
      folder=row["folder"],
    )

  @staticmethod
  def _can_match(request: SearchRequest) -> bool:
    if request.source_type and request.source_type not in _ORIGIN_OF:
      return False
    return not any(getattr(request, name) for name in _FILING_FILTERS)
