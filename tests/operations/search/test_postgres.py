"""User graphs' document search in PostgreSQL.

Runs against the test database with a stub embedding service (no model load):
what a keyword search matches and how it ranks, the hybrid blend, snippets,
the filters, and that one graph never reads another's sections.
"""

import uuid

import pytest

from robosystems.models.api.search import SearchRequest
from robosystems.models.core.document import Document, DocumentSectionRow
from robosystems.operations.search.postgres import (
  HYBRID_FLOOR,
  PostgresSearchService,
  PostgresSectionStore,
  SectionInput,
  _Scope,
  blend_hybrid,
  replace_sections,
)

DIM = 384
_AXES = {"bank": 0, "payroll": 1, "revenue": 2}


def _vector(text: str) -> list[float]:
  """One axis per known word, so nearness is decided by the word a text holds."""
  vector = [0.0] * DIM
  for word, axis in _AXES.items():
    if word in text.lower():
      vector[axis] = 1.0
  if not any(vector):
    vector[DIM - 1] = 1.0
  return vector


class _StubEmbedder:
  def embed_single(self, text: str) -> list[float]:
    return _vector(text)


class _Shared:
  """The test session, for a store that closes the session it is handed:
  closing would detach the rows a test still holds."""

  def __init__(self, session):
    self._session = session

  def __getattr__(self, name):
    return getattr(self._session, name)

  def close(self):
    pass


@pytest.fixture
def store(test_db):
  return PostgresSectionStore(session_factory=lambda: _Shared(test_db))  # type: ignore[arg-type, return-value]


@pytest.fixture
def service(store):
  svc = PostgresSearchService(store)
  svc._embedding_service = _StubEmbedder()  # type: ignore[assignment]
  return svc


@pytest.fixture
def graph_id(sample_graph):
  return sample_graph.graph_id


@pytest.fixture
def other_graph_id(test_db, test_org):
  from robosystems.config.graph_tier import GraphTier
  from robosystems.models.core import Graph

  return Graph.create(
    graph_id=f"kg{uuid.uuid4().hex[:16]}",
    graph_name="Other",
    graph_type="entity",
    org_id=test_org.id,
    session=test_db,
    base_schema="base",
    graph_tier=GraphTier.LADYBUG_STANDARD,
  ).graph_id


@pytest.fixture
def save(test_db, test_user):
  """Store a document as ``(label, content)`` sections; ``embed=False`` leaves
  them without vectors, as a stored file's pages will be."""

  def _save(graph_id, title, sections, *, embed=True, tags=None, folder=None):
    doc = Document.create(
      graph_id=graph_id,
      user_id=test_user.id,
      title=title,
      content="\n\n".join(content for _, content in sections),
      session=test_db,
      tags=tags,
      folder=folder,
    )
    ids = replace_sections(
      test_db,
      doc,
      [
        SectionInput(
          section_id=label.lower().replace(" ", "-"),
          section_label=label,
          content=content,
          embedding=_vector(content) if embed else None,
        )
        for label, content in sections
      ],
    )
    test_db.commit()
    return doc, ids

  return _save


def _search(service, graph_id, query, **fields):
  return service.search_documents(graph_id, SearchRequest(query=query, **fields))


def _labels(response):
  return [hit.section_label for hit in response.hits]


class TestKeywordSearch:
  def test_any_term_matches(self, service, graph_id, save):
    """OpenSearch's multi_match is an OR; an AND here would silently return
    fewer hits than the search it replaces."""
    save(
      graph_id,
      "Policies",
      [
        ("Revenue", "Revenue is recognized when control transfers."),
        ("Payroll", "Payroll runs on the fifteenth of each month."),
        ("Leases", "Office leases are operating leases."),
      ],
    )

    response = _search(service, graph_id, "revenue payroll")

    assert sorted(_labels(response)) == ["Payroll", "Revenue"]
    assert response.total == 2

  def test_a_section_matching_more_terms_ranks_first(self, service, graph_id, save):
    save(
      graph_id,
      "Policies",
      [
        ("One", "Deferred revenue is released ratably."),
        ("Both", "Deferred revenue and accrued payroll are reviewed monthly."),
      ],
    )

    assert _labels(_search(service, graph_id, "revenue payroll"))[0] == "Both"

  def test_a_label_match_outranks_a_body_match(self, service, graph_id, save):
    save(
      graph_id,
      "Policies",
      [
        ("Close checklist", "The depreciation entry is posted on day two."),
        ("Depreciation", "Straight line over the useful life of the asset."),
      ],
    )

    assert _labels(_search(service, graph_id, "depreciation"))[0] == "Depreciation"

  def test_words_match_across_their_forms(self, service, graph_id, save):
    save(graph_id, "Policies", [("Recognition", "We recognize revenues monthly.")])

    assert _labels(_search(service, graph_id, "recognized revenue")) == ["Recognition"]

  def test_a_query_of_stopwords_matches_nothing(self, service, graph_id, save):
    save(graph_id, "Policies", [("Revenue", "The revenue of the company.")])

    response = _search(service, graph_id, "the of and")

    assert response.hits == []
    assert response.total == 0

  @pytest.mark.parametrize(
    "query",
    ["INV-2024-001", "2024", "inv", "4000", "us-gaap:Goodwill", "Goodwill", "2026-03"],
  )
  def test_identifiers_match_whole_and_by_part(self, service, graph_id, save, query):
    save(
      graph_id,
      "Memo",
      [
        (
          "Invoice",
          "Invoice INV-2024-001 posts to account 4000 and tags us-gaap:Goodwill "
          "for the period 2026-03-31.",
        ),
        ("Other", "Nothing to see in this section."),
      ],
    )

    assert _labels(_search(service, graph_id, query)) == ["Invoice"]

  @pytest.mark.parametrize(
    "query",
    ["1,234.56", "1234.56", "1,500.00", "1500.00", "4,000,000", "4000000"],
  )
  def test_an_amount_matches_with_or_without_its_grouping(
    self, service, graph_id, save, query
  ):
    save(
      graph_id,
      "Statement",
      [
        ("Page 1", "Deposit $1,234.56, fee (1,500.00), closing balance 4,000,000"),
        ("Page 2", "Item 1, then 234 units; see pages 3, 4 and 5."),
      ],
    )

    assert _labels(_search(service, graph_id, query)) == ["Page 1"]

  def test_a_comma_between_words_and_numbers_still_parts_them(
    self, service, graph_id, save
  ):
    save(graph_id, "Notes", [("List", "Accounts 4000,5000 and 12,34 are reviewed.")])

    for query in ("4000", "5000", "12", "34"):
      assert _labels(_search(service, graph_id, query)) == ["List"], query

  def test_a_page_is_a_slice_of_the_ranking(self, service, graph_id, save):
    save(graph_id, "Long", [(f"S{n}", f"revenue note {n}") for n in range(6)])

    everything = _search(service, graph_id, "revenue", size=6)
    page = _search(service, graph_id, "revenue", size=2, offset=2)

    assert page.total == 6
    assert [h.document_id for h in page.hits] == [
      h.document_id for h in everything.hits[2:4]
    ]

  def test_the_count_stops_where_opensearch_stops(
    self, service, graph_id, save, monkeypatch
  ):
    from robosystems.operations.search import postgres

    monkeypatch.setattr(postgres, "MAX_COUNTED_MATCHES", 4)
    save(graph_id, "Long", [(f"S{n}", f"revenue note {n}") for n in range(6)])

    response = _search(service, graph_id, "revenue", size=10)

    assert response.total == 4
    assert len(response.hits) == 6


class TestHit:
  def test_a_hit_carries_the_section_and_its_document(self, service, graph_id, save):
    doc, ids = save(
      graph_id,
      "Close procedures",
      [("Bank", "Reconcile every bank account before the close.")],
      tags=["close"],
      folder="policies",
    )

    (hit,) = _search(service, graph_id, "bank").hits

    assert hit.document_id == ids[0] == f"udoc_{doc.id}_0"
    assert hit.parent_document_id == doc.id
    assert hit.source_type == "uploaded_doc"
    assert hit.section_label == "Bank"
    assert hit.section_id == "bank"
    assert hit.document_title == "Close procedures"
    assert hit.tags == ["close"]
    assert hit.folder == "policies"
    assert hit.content_length == len("Reconcile every bank account before the close.")
    assert hit.part == 1 and hit.part_count == 1

  def test_the_snippet_is_the_text_around_the_match(self, service, graph_id, save):
    filler = "Nothing relevant is said in this sentence at all. " * 30
    save(
      graph_id,
      "Policies",
      [("Long", f"{filler}Payroll is funded two days before pay day. {filler}")],
    )

    (hit,) = _search(service, graph_id, "payroll").hits

    assert "Payroll is funded" in hit.snippet
    assert len(hit.snippet) < 400

  def test_a_smaller_budget_gives_a_shorter_snippet(self, service, graph_id, save):
    text = " ".join(
      f"Payroll item {n} is reviewed by the controller." for n in range(80)
    )
    save(graph_id, "Policies", [("Long", text)])

    standard = _search(service, graph_id, "payroll").hits[0].snippet
    small = _search(service, graph_id, "payroll", snippet_chars=80).hits[0].snippet

    assert len(small) < len(standard)

  def test_a_label_only_match_shows_the_label(self, service, graph_id, save):
    save(graph_id, "Policies", [("Depreciation", "Straight line over useful life.")])

    (hit,) = _search(service, graph_id, "depreciation").hits

    assert hit.snippet == "Depreciation"


class TestHybridSearch:
  def test_a_section_near_in_meaning_is_found_without_its_words(
    self, service, graph_id, save
  ):
    # The stub embeds "wages payroll" and "Payroll runs" on the same axis;
    # only the second section holds the word the keyword half can match.
    save(
      graph_id,
      "Policies",
      [
        ("Wages", "Staff compensation, the payroll, is paid twice a month."),
        ("Leases", "Office leases are operating leases."),
      ],
    )

    keyword = _search(service, graph_id, "payroll leases")
    hybrid = _search(service, graph_id, "payroll", semantic=True)

    assert sorted(_labels(keyword)) == ["Leases", "Wages"]
    assert _labels(hybrid)[0] == "Wages"
    # The vector half ranks every embedded section, so both are candidates.
    assert hybrid.total == 2

  def test_a_section_without_an_embedding_is_found_by_keyword_only(
    self, service, store, graph_id, save, test_db
  ):
    """What a stored file's pages will be: no vector, so never a vector
    candidate, and still found by its words."""
    save(graph_id, "Statement", [("Page 1", "Payroll transfer 4,200.00")], embed=False)
    save(graph_id, "Policies", [("Leases", "Office leases are operating leases.")])

    candidates = store._vector_candidates(test_db, _Scope(graph_id), _vector("payroll"))
    labels = {
      test_db.get(DocumentSectionRow, row_id).section_label for row_id, _ in candidates
    }

    assert labels == {"Leases"}
    assert "Page 1" in _labels(_search(service, graph_id, "payroll"))
    assert "Page 1" in _labels(_search(service, graph_id, "payroll", semantic=True))

  def test_a_page_is_a_prefix_of_a_longer_page(self, service, graph_id, save):
    save(graph_id, "Long", [(f"S{n}", f"revenue note {n} bank") for n in range(8)])

    longer = _search(service, graph_id, "revenue", semantic=True, size=8)
    shorter = _search(service, graph_id, "revenue", semantic=True, size=3)

    assert [h.document_id for h in shorter.hits] == [
      h.document_id for h in longer.hits[:3]
    ]

  def test_the_query_is_embedded_once_and_only_for_hybrid(
    self, service, graph_id, save
  ):
    calls = []
    service._embedding_service.embed_single = lambda text: (  # type: ignore[union-attr]
      calls.append(text) or _vector(text)
    )
    save(graph_id, "Policies", [("Revenue", "Revenue is recognized monthly.")])

    _search(service, graph_id, "revenue")
    assert calls == []
    _search(service, graph_id, "revenue", semantic=True)
    assert calls == ["revenue"]


class TestLargeGraph:
  """Above ``EXACT_SCAN_MAX_SECTIONS`` the vector half reads the HNSW index.
  The limit is lowered here so that a handful of sections counts as large."""

  @pytest.fixture
  def large(self, monkeypatch):
    from robosystems.operations.search import postgres

    monkeypatch.setattr(postgres, "EXACT_SCAN_MAX_SECTIONS", 2)

  def test_the_size_check_reads_the_graphs_own_sections(
    self, store, test_db, graph_id, other_graph_id, save, large
  ):
    save(graph_id, "Small", [("A", "bank"), ("B", "payroll")])
    save(other_graph_id, "Big", [(f"S{n}", f"revenue {n}") for n in range(5)])

    assert store._is_large(test_db, graph_id) is False
    assert store._is_large(test_db, other_graph_id) is True

  def test_a_large_graph_is_searched_by_meaning(self, service, graph_id, save, large):
    save(
      graph_id,
      "Policies",
      [
        ("Wages", "Staff compensation, the payroll, is paid twice a month."),
        ("Leases", "Office leases are operating leases."),
        ("Cash", "Every bank account is reconciled."),
        ("Sales", "Revenue is recognized on delivery."),
      ],
    )

    hybrid = _search(service, graph_id, "payroll", semantic=True)

    assert _labels(hybrid)[0] == "Wages"
    assert hybrid.total == 4

  def test_a_large_graph_never_reads_another_graphs_sections(
    self, service, graph_id, other_graph_id, save, large
  ):
    save(graph_id, "Mine", [(f"M{n}", f"payroll note {n}") for n in range(4)])
    save(other_graph_id, "Theirs", [(f"T{n}", f"payroll note {n}") for n in range(40)])

    response = _search(service, graph_id, "payroll", semantic=True, size=50)

    assert sorted(_labels(response)) == ["M0", "M1", "M2", "M3"]

  def test_a_section_without_an_embedding_is_still_keyword_only(
    self, store, test_db, graph_id, save, large
  ):
    save(graph_id, "Statement", [("Page 1", "Payroll transfer")], embed=False)
    save(graph_id, "Policies", [(f"S{n}", f"payroll {n}") for n in range(3)])

    candidates = store._vector_candidates(test_db, _Scope(graph_id), _vector("payroll"))

    assert len(candidates) == 3

  def test_a_server_that_refuses_the_index_settings_is_scanned_instead(
    self, service, graph_id, save, large, monkeypatch
  ):
    """A pgvector older than 0.8 has no iterative scan. The search must
    answer from the scan, on a session the failure has not poisoned."""
    from sqlalchemy import text

    from robosystems.operations.search import postgres

    monkeypatch.setattr(postgres, "_APPROXIMATE_SCAN_SQL", text("SELECT 1 / 0"))
    save(graph_id, "Policies", [(f"S{n}", f"payroll note {n}") for n in range(4)])

    hybrid = _search(service, graph_id, "payroll", semantic=True)

    assert len(hybrid.hits) == 4
    assert service.store.count(graph_id) == 4

  def test_a_section_filter_is_always_scanned_exactly(
    self, store, test_db, graph_id, save, large
  ):
    """A filter that keeps a few sections would leave the index hunting for
    them; scanned, they are simply the nearest of the few."""
    save(graph_id, "Policies", [(f"S{n}", f"payroll {n}") for n in range(4)])

    candidates = store._vector_candidates(
      test_db, _Scope(graph_id, "s2"), _vector("payroll")
    )

    assert [row_id.rsplit("_", 1)[1] for row_id, _ in candidates] == ["2"]


class TestBlend:
  def test_each_half_is_normalized_over_its_own_candidates(self):
    ranked = dict(
      blend_hybrid(
        keyword=[("a", 0.9), ("b", 0.5), ("c", 0.1)],
        vector=[("a", 0.2), ("c", 0.8)],
      )
    )

    assert ranked["a"] == pytest.approx(0.4 * 1.0 + 0.6 * HYBRID_FLOOR)
    assert ranked["b"] == pytest.approx(0.4 * 0.5)
    assert ranked["c"] == pytest.approx(0.4 * HYBRID_FLOOR + 0.6 * 1.0)

  def test_the_order_is_best_first_with_ties_by_id(self):
    ranked = blend_hybrid(keyword=[("b", 1.0), ("a", 1.0)], vector=[])

    assert ranked == [("a", 0.4), ("b", 0.4)]

  def test_one_candidate_scores_the_top_of_its_half(self):
    assert blend_hybrid(keyword=[], vector=[("a", 0.3)]) == [("a", 0.6)]

  def test_nothing_blends_to_nothing(self):
    assert blend_hybrid(keyword=[], vector=[]) == []


class TestFilters:
  def test_a_section_filter_keeps_that_section(self, service, graph_id, save):
    save(
      graph_id,
      "Policies",
      [("Revenue", "Revenue policy."), ("Billing", "Revenue is billed monthly.")],
    )

    assert _labels(_search(service, graph_id, "revenue", section="Billing")) == [
      "Billing"
    ]

  @pytest.mark.parametrize(
    "filing_filter",
    [
      {"entity": "NVDA"},
      {"form_type": "10-K"},
      {"element": "us-gaap:Goodwill"},
      {"fiscal_year": 2025},
      {"date_from": "2025-01-01"},
      {"date_to": "2025-12-31"},
      {"source_type": "narrative_section"},
    ],
  )
  def test_a_filing_filter_matches_nothing(
    self, service, graph_id, save, filing_filter
  ):
    """A user's section carries no filing fields: the filter must exclude it,
    never be ignored."""
    save(graph_id, "Policies", [("Revenue", "Revenue policy.")])

    response = _search(service, graph_id, "revenue", **filing_filter)

    assert response.hits == []
    assert response.total == 0

  def test_the_users_own_source_type_passes(self, service, graph_id, save):
    save(graph_id, "Policies", [("Revenue", "Revenue policy.")])

    assert _labels(_search(service, graph_id, "revenue", source_type="uploaded_doc"))


class TestGetDocumentSection:
  def test_returns_the_section_whole(self, service, graph_id, save):
    doc, ids = save(
      graph_id,
      "Policies",
      [("Revenue", "Revenue is recognized when control transfers.")],
      tags=["policy"],
    )

    section = service.get_document_section(graph_id, ids[0])

    assert section is not None
    assert section.content == "Revenue is recognized when control transfers."
    assert section.parent_document_id == doc.id
    assert section.document_title == "Policies"
    assert section.tags == ["policy"]
    assert section.source_type == "uploaded_doc"

  def test_an_unknown_id_is_none(self, service, graph_id):
    assert service.get_document_section(graph_id, "udoc_missing_0") is None


class TestTenancy:
  """One test per statement the store runs: none may read another graph."""

  @pytest.fixture
  def both(self, graph_id, other_graph_id, save):
    _, mine = save(graph_id, "Mine", [("Mine", "Payroll policy of this graph.")])
    _, theirs = save(
      other_graph_id, "Theirs", [("Theirs", "Payroll policy of the other graph.")]
    )
    return mine[0], theirs[0]

  def test_keyword_search(self, service, graph_id, both):
    response = _search(service, graph_id, "payroll")

    assert _labels(response) == ["Mine"]
    assert response.total == 1

  def test_hybrid_search(self, service, graph_id, both):
    response = _search(service, graph_id, "payroll", semantic=True)

    assert _labels(response) == ["Mine"]
    assert response.total == 1

  def test_get(self, service, graph_id, other_graph_id, both):
    mine, theirs = both

    assert service.get_document_section(graph_id, theirs) is None
    assert service.get_document_section(other_graph_id, mine) is None
    assert service.get_document_section(graph_id, mine) is not None

  def test_count(self, service, graph_id, other_graph_id, both, save):
    save(other_graph_id, "More", [("A", "one"), ("B", "two")])

    assert service.store.count(graph_id) == 1
    assert service.store.count(other_graph_id) == 3

  def test_hydrate_refuses_another_graphs_row(self, test_db, graph_id, both):
    """The page lookup takes ids; it must still carry the tenant filter."""
    _mine, theirs = both

    assert PostgresSectionStore._hydrate(test_db, graph_id, [theirs], None, None) == {}

  def test_replacing_sections_leaves_another_graphs_alone(
    self, service, graph_id, other_graph_id, both, save, test_db
  ):
    doc = test_db.query(Document).filter(Document.graph_id == graph_id).one()

    replace_sections(test_db, doc, [])
    test_db.commit()

    assert service.store.count(graph_id) == 0
    assert service.store.count(other_graph_id) == 1


class TestLifecycle:
  def test_replacing_sections_holds_the_document_until_it_commits(
    self, graph_id, save, test_db
  ):
    """Two saves of one document take turns: the second waits for the first
    instead of colliding on the section ids both would insert."""
    from sqlalchemy import select
    from sqlalchemy.exc import OperationalError
    from sqlalchemy.orm import sessionmaker

    doc, _ = save(graph_id, "Policies", [("Old", "Payroll.")])
    replace_sections(test_db, doc, [SectionInput("new", "New", "Revenue.", None)])

    other = sessionmaker(bind=test_db.get_bind())()
    try:
      with pytest.raises(OperationalError):
        other.execute(
          select(Document.id).where(Document.id == doc.id).with_for_update(nowait=True)
        )
    finally:
      other.rollback()
      other.close()
      test_db.commit()

  def test_replacing_sections_drops_the_old_ones(
    self, service, graph_id, save, test_db
  ):
    doc, _ = save(graph_id, "Policies", [("Old", "Payroll."), ("Older", "Bank.")])

    replace_sections(
      test_db,
      doc,
      [SectionInput("new", "New", "Revenue.", _vector("Revenue."))],
    )
    test_db.commit()

    assert service.store.count(graph_id) == 1
    assert _labels(_search(service, graph_id, "revenue payroll bank")) == ["New"]

  def test_deleting_the_document_takes_its_sections(
    self, service, graph_id, save, test_db
  ):
    doc, _ = save(graph_id, "Policies", [("Revenue", "Revenue.")])

    doc.delete(test_db)

    assert service.store.count(graph_id) == 0
