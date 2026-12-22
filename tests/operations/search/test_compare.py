"""The two-store comparison: what it reports for a person to read."""

from unittest.mock import MagicMock

import pytest

from robosystems.models.api.search import SearchHit, SearchResponse
from robosystems.operations.search.compare import compare_graph, format_comparison


def _response(*ids: str, total: int | None = None) -> SearchResponse:
  return SearchResponse(
    total=len(ids) if total is None else total,
    hits=[
      SearchHit(
        document_id=doc_id,
        score=1.0 - n / 10,
        source_type="uploaded_doc",
        snippet="",
        document_title="Policies",
        section_label=doc_id.upper(),
      )
      for n, doc_id in enumerate(ids)
    ],
    query="q",
    graph_id="kg_a",
  )


def _stores(opensearch_hits, postgres_hits, counts=(3, 3)):
  opensearch, postgres = MagicMock(), MagicMock()
  opensearch.search_documents.return_value = _response(*opensearch_hits)
  postgres.search_documents.return_value = _response(*postgres_hits)
  opensearch.client.count_by_source_type.return_value = counts[0]
  postgres.store.count.return_value = counts[1]
  return opensearch, postgres


@pytest.mark.unit
class TestCompareGraph:
  def test_each_query_runs_in_both_modes_through_both_stores(self):
    opensearch, postgres = _stores(["a", "b"], ["a", "c"])

    result = compare_graph(
      "kg_a", ["revenue", "payroll"], opensearch=opensearch, postgres=postgres
    )

    assert [(q.query, q.semantic) for q in result.queries] == [
      ("revenue", False),
      ("revenue", True),
      ("payroll", False),
      ("payroll", True),
    ]
    assert opensearch.search_documents.call_count == 4
    assert postgres.search_documents.call_count == 4

  def test_it_reports_what_the_two_rankings_share(self):
    opensearch, postgres = _stores(["a", "b", "c"], ["b", "a", "d"])

    (keyword, _hybrid) = compare_graph(
      "kg_a", ["revenue"], opensearch=opensearch, postgres=postgres
    ).queries

    assert keyword.shared == 2
    assert keyword.same_first is False

  def test_two_empty_rankings_agree(self):
    opensearch, postgres = _stores([], [])

    (keyword, _hybrid) = compare_graph(
      "kg_a", ["zzz"], opensearch=opensearch, postgres=postgres
    ).queries

    assert keyword.same_first is True

  def test_counts_are_compared_for_the_users_documents_only(self):
    opensearch, postgres = _stores([], [], counts=(4, 5))

    result = compare_graph("kg_a", [], opensearch=opensearch, postgres=postgres)

    opensearch.client.count_by_source_type.assert_called_once_with(
      "kg_a", "uploaded_doc"
    )
    assert result.counts_match is False
    assert (result.opensearch_sections, result.postgres_sections) == (4, 5)


@pytest.mark.unit
def test_the_text_puts_one_ranking_above_the_other():
  opensearch, postgres = _stores(["a"], [])
  (keyword, _) = compare_graph(
    "kg_a", ["revenue"], opensearch=opensearch, postgres=postgres
  ).queries

  text = format_comparison(keyword)

  assert '"revenue" (keyword): 0 shared, first DIFFERS' in text
  assert "  opensearch:\n    1. [1.000] Policies / A  (a)" in text
  assert "  postgres:\n    (nothing)" in text
