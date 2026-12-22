"""Which store a graph's search reads.

A shared repository's text is in OpenSearch and nowhere else. A user graph's
sections are in both stores while both are written: it reads OpenSearch where
the deployment runs one, and PostgreSQL where it does not.
"""

from unittest.mock import MagicMock, patch

import pytest

from robosystems.operations.search import service as search_service
from robosystems.operations.search.postgres import PostgresSearchService

ENV = "robosystems.operations.search.service.env"
USER_GRAPH = "kg1a2b3c4d5e6f7a8b"


@pytest.fixture(autouse=True)
def fresh_singletons(monkeypatch):
  monkeypatch.setattr(search_service, "_service", None)
  monkeypatch.setattr(search_service, "_postgres_service", None)


@pytest.fixture
def opensearch_client():
  with patch.object(search_service, "OpenSearchClient") as client:
    yield client


def _env(*, search=True, opensearch=True):
  env = MagicMock()
  env.SEMANTIC_SEARCH_ENABLED = search
  env.OPENSEARCH_ENABLED = opensearch
  return patch(ENV, env)


@pytest.mark.unit
class TestWithOpenSearch:
  def test_a_shared_repository_reads_opensearch(self, opensearch_client):
    with _env():
      service = search_service.get_search_service("sec")

    assert isinstance(service, search_service.SearchService)

  def test_a_user_graph_still_reads_opensearch(self, opensearch_client):
    with _env():
      service = search_service.get_search_service(USER_GRAPH)

    assert isinstance(service, search_service.SearchService)

  def test_an_unreachable_opensearch_is_no_search(self, opensearch_client):
    opensearch_client.return_value.create_index_if_not_exists.side_effect = OSError()

    with _env():
      assert search_service.get_search_service(USER_GRAPH) is None
      assert search_service.get_search_service("sec") is None


@pytest.mark.unit
class TestWithoutOpenSearch:
  def test_a_user_graph_reads_postgres(self, opensearch_client):
    with _env(opensearch=False):
      service = search_service.get_search_service(USER_GRAPH)

    assert isinstance(service, PostgresSearchService)
    opensearch_client.assert_not_called()

  def test_a_subgraph_of_a_user_graph_reads_postgres(self, opensearch_client):
    with _env(opensearch=False):
      service = search_service.get_search_service(f"{USER_GRAPH}_dev")

    assert isinstance(service, PostgresSearchService)

  @pytest.mark.parametrize("graph_id", ["sec", "sec_historical"])
  def test_a_shared_repository_has_no_search(self, opensearch_client, graph_id):
    """Its text is nowhere else, and nothing may go looking for a server
    this deployment does not run."""
    with _env(opensearch=False):
      assert search_service.get_search_service(graph_id) is None

    opensearch_client.assert_not_called()

  def test_there_is_no_second_write(self, opensearch_client):
    with _env(opensearch=False):
      assert search_service.get_opensearch_service() is None

    opensearch_client.assert_not_called()


@pytest.mark.unit
class TestSearchOff:
  @pytest.mark.parametrize("opensearch", [True, False])
  def test_no_graph_has_search(self, opensearch_client, opensearch):
    with _env(search=False, opensearch=opensearch):
      assert search_service.get_search_service(USER_GRAPH) is None
      assert search_service.get_search_service("sec") is None
      assert search_service.get_postgres_search_service() is None

    opensearch_client.assert_not_called()
