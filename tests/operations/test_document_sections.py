"""A document and the sections search reads, saved together.

Runs DocumentService against the test database with a stub embedding service:
the row and its sections land in one commit, an edit replaces them, a delete
takes them, and nothing is written to OpenSearch: a delete only removes what
the index still holds from before.
"""

from unittest.mock import MagicMock, patch

import pytest

from robosystems.models.api.search import DocumentUploadRequest
from robosystems.models.core.document import Document, DocumentSectionRow
from robosystems.operations.document_service import DocumentService

DIM = 384
_BODY = "This sentence gives the section enough words to stand as one of its own. " * 2
# Each section clears the parser's minimum, so neither merges into the other.
TWO_SECTIONS = f"# Revenue\n\nRecognized when control transfers. {_BODY}\n\n# Payroll\n\nPaid on the fifteenth. {_BODY}\n"
ONE_SECTION = f"# Leases\n\nOffice leases are operating leases. {_BODY}\n"


class _StubEmbedder:
  def __init__(self):
    self.batches: list[list[str]] = []

  def embed_batch(self, texts: list[str]) -> list[list[float]]:
    self.batches.append(texts)
    return [[1.0] + [0.0] * (DIM - 1) for _ in texts]


@pytest.fixture(autouse=True)
def embedder():
  stub = _StubEmbedder()
  with patch("robosystems.operations.search.get_embedding_service", return_value=stub):
    yield stub


@pytest.fixture
def opensearch():
  """The deployment runs OpenSearch, for its shared repositories."""
  service = MagicMock()
  with patch(
    "robosystems.operations.search.get_opensearch_service", return_value=service
  ):
    yield service


@pytest.fixture
def no_opensearch():
  with patch("robosystems.operations.search.get_opensearch_service", return_value=None):
    yield


@pytest.fixture
def service(test_db):
  return DocumentService(test_db)


@pytest.fixture
def graph_id(sample_graph):
  return sample_graph.graph_id


def _sections(test_db, document_id):
  return (
    test_db.query(DocumentSectionRow)
    .filter(DocumentSectionRow.document_id == document_id)
    .order_by(DocumentSectionRow.position)
    .all()
  )


def _request(content=TWO_SECTIONS, **fields):
  return DocumentUploadRequest(title="Policies", content=content, **fields)


class TestCreate:
  def test_the_row_and_its_sections_are_saved_together(
    self, service, graph_id, test_user, test_db, no_opensearch
  ):
    doc, response = service.create_document(graph_id, test_user.id, _request())

    rows = _sections(test_db, doc.id)
    assert [row.id for row in rows] == [f"udoc_{doc.id}_0", f"udoc_{doc.id}_1"]
    assert [row.section_label for row in rows] == ["Revenue", "Payroll"]
    assert all(row.graph_id == graph_id for row in rows)
    assert all(row.embedding is not None for row in rows)
    assert all(row.content_length == len(row.content) for row in rows)
    assert doc.sections_indexed == 2
    assert response.id == doc.id
    assert response.document_id == f"udoc_{doc.id}"
    assert response.sections_indexed == 2
    assert response.section_ids == [row.id for row in rows]
    assert response.total_content_length == sum(len(row.content) for row in rows)

  def test_a_document_is_searchable_without_opensearch(
    self, service, graph_id, test_user, test_db, no_opensearch
  ):
    """A deployment with no OpenSearch saved documents with no sections."""
    doc, _ = service.create_document(graph_id, test_user.id, _request())

    assert doc.sections_indexed == 2
    assert len(_sections(test_db, doc.id)) == 2

  def test_content_with_no_sections_saves_nothing(
    self, service, graph_id, test_user, test_db, no_opensearch
  ):
    with patch(
      "robosystems.operations.search.markdown_parser.parse_document",
      return_value=({}, []),
    ):
      with pytest.raises(ValueError, match="no indexable sections"):
        service.create_document(graph_id, test_user.id, _request())

    assert test_db.query(Document).filter(Document.graph_id == graph_id).count() == 0

  def test_the_sections_are_embedded_once_and_opensearch_is_not_written(
    self, service, graph_id, test_user, test_db, opensearch, embedder
  ):
    doc, _ = service.create_document(
      graph_id, test_user.id, _request(tags=["policy"], folder="close")
    )

    assert len(embedder.batches) == 1
    assert len(_sections(test_db, doc.id)) == 2
    assert opensearch.mock_calls == []

  def test_an_external_id_upserts(
    self, service, graph_id, test_user, test_db, no_opensearch
  ):
    first, _ = service.create_document(
      graph_id, test_user.id, _request(external_id="drive-1")
    )
    second, response = service.create_document(
      graph_id,
      test_user.id,
      _request(content=ONE_SECTION, external_id="drive-1"),
    )

    assert second.id == first.id
    assert response.sections_indexed == 1
    assert [row.section_label for row in _sections(test_db, first.id)] == ["Leases"]


class TestUpdate:
  def test_new_content_replaces_the_sections(
    self, service, graph_id, test_user, test_db, no_opensearch
  ):
    doc, _ = service.create_document(graph_id, test_user.id, _request())

    _, response = service.update_document(graph_id, doc.id, content=ONE_SECTION)

    rows = _sections(test_db, doc.id)
    assert [row.section_label for row in rows] == ["Leases"]
    assert [row.id for row in rows] == [f"udoc_{doc.id}_0"]
    assert response.sections_indexed == 1
    assert doc.sections_indexed == 1

  def test_a_title_change_keeps_the_content_sectioned(
    self, service, graph_id, test_user, test_db, no_opensearch
  ):
    doc, _ = service.create_document(graph_id, test_user.id, _request())

    updated, response = service.update_document(graph_id, doc.id, title="Renamed")

    assert updated.title == "Renamed"
    assert response.sections_indexed == 2
    assert len(_sections(test_db, doc.id)) == 2

  def test_content_with_no_sections_changes_nothing(
    self, service, graph_id, test_user, test_db, no_opensearch
  ):
    doc, _ = service.create_document(graph_id, test_user.id, _request())

    with patch(
      "robosystems.operations.search.markdown_parser.parse_document",
      return_value=({}, []),
    ):
      with pytest.raises(ValueError, match="no indexable sections"):
        service.update_document(graph_id, doc.id, content="# Gone\n")

    test_db.refresh(doc)
    assert doc.content == TWO_SECTIONS
    assert len(_sections(test_db, doc.id)) == 2

  def test_an_update_does_not_write_opensearch(
    self, service, graph_id, test_user, opensearch
  ):
    doc, _ = service.create_document(graph_id, test_user.id, _request())

    service.update_document(graph_id, doc.id, title="Renamed")

    assert opensearch.mock_calls == []


class TestDelete:
  def test_the_sections_go_with_the_document(
    self, service, graph_id, test_user, test_db, no_opensearch
  ):
    doc, _ = service.create_document(graph_id, test_user.id, _request())
    document_id = doc.id

    assert service.delete_document(graph_id, document_id) is True

    assert _sections(test_db, document_id) == []

  def test_the_copy_in_opensearch_goes_too(
    self, service, graph_id, test_user, opensearch
  ):
    doc, _ = service.create_document(graph_id, test_user.id, _request())
    document_id = doc.id

    service.delete_document(graph_id, document_id)

    opensearch.delete_document.assert_called_once_with(graph_id, f"udoc_{document_id}")


class TestResync:
  """The row→sections primitive the rebuild job walks every document through."""

  def test_it_fills_a_document_saved_before_the_table_existed(
    self, service, graph_id, test_user, test_db, no_opensearch
  ):
    doc = Document.create(
      graph_id=graph_id,
      user_id=test_user.id,
      title="Old",
      content=TWO_SECTIONS,
      session=test_db,
    )
    assert _sections(test_db, doc.id) == []

    response = service.resync_document(doc)

    assert response.sections_indexed == 2
    assert doc.sections_indexed == 2
    assert len(_sections(test_db, doc.id)) == 2

  def test_running_it_again_changes_nothing(
    self, service, graph_id, test_user, test_db, no_opensearch
  ):
    doc, _ = service.create_document(graph_id, test_user.id, _request())
    before = [(row.id, row.content) for row in _sections(test_db, doc.id)]

    service.resync_document(doc)

    assert [(row.id, row.content) for row in _sections(test_db, doc.id)] == before

  def test_it_does_not_write_opensearch(self, service, graph_id, test_user, opensearch):
    doc, _ = service.create_document(graph_id, test_user.id, _request())

    service.resync_document(doc)

    assert opensearch.mock_calls == []


class TestDocumentsWithoutSections:
  """What an upgrade rebuilds: the text documents search cannot find."""

  def test_a_document_with_sections_is_left_out(
    self, service, graph_id, test_user, test_db, no_opensearch
  ):
    found, _ = service.create_document(graph_id, test_user.id, _request())
    lost, _ = service.create_document(graph_id, test_user.id, _request(ONE_SECTION))
    test_db.query(DocumentSectionRow).filter(
      DocumentSectionRow.document_id == lost.id
    ).delete()
    test_db.commit()

    assert Document.ids_by_graph(graph_id, test_db, without_sections=True) == [lost.id]
    assert sorted(Document.ids_by_graph(graph_id, test_db)) == sorted(
      [found.id, lost.id]
    )

  def test_a_stored_file_is_never_missing_sections(self, graph_id, test_user, test_db):
    from robosystems.models.core.document import FILE_SOURCE_TYPE

    Document.create(
      session=test_db,
      graph_id=graph_id,
      user_id=test_user.id,
      title="Statement",
      content="",
      source_type=FILE_SOURCE_TYPE,
    )

    assert Document.ids_by_graph(graph_id, test_db, without_sections=True) == []
