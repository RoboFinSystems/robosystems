"""Search inside stored document files, against the platform database, a
mocked bucket and the real PDF reader: a file is searched only when its
uploader asks, its pages are read and stored one section a page, and an
indexed file is what counts toward the plan's document limit.
"""

# The fixtures come from the stored-file tests; naming one as a test's
# argument is what ruff reads as redefining the import.
# ruff: noqa: F811

from __future__ import annotations

import threading
from unittest.mock import patch

import pytest

from robosystems.models.api.graphs.operations import (
  CompleteDocumentUploadOp,
  CreateDocumentUploadOp,
)
from robosystems.models.api.search import DocumentUploadRequest, SearchRequest
from robosystems.models.core.document import (
  FILE_INDEX_FAILED,
  FILE_INDEXED,
  FILE_INDEXED_PARTIAL,
  FILE_INDEXING,
  FILE_LIMIT_REACHED,
  FILE_NO_TEXT,
  FILE_STORED,
  ORIGIN_FILE_PAGE,
  Document,
  DocumentSectionRow,
)
from robosystems.operations.document_service import (
  _READ_SLOTS,
  DocumentFileError,
  file_info,
  file_search_state,
)
from robosystems.operations.search.postgres import (
  PostgresSearchService,
  PostgresSectionStore,
)
from tests.operations.test_document_files import (  # noqa: F401
  _begin,
  _graph,
  _pdf,
  _upload,
  bucket,
  files,
  no_memory_limit,
)

pytestmark = pytest.mark.unit

_SERVICE = "robosystems.operations.document_service"
_TIER = "ladybug-standard"
_MAX_DOCUMENTS = "robosystems.config.billing.core.get_tier_max_documents"
_BUDGET = 60.0
PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 32

DIM = 384
_AXES = {"payroll": 0, "wages": 0, "lease": 1, "rent": 1}

STATEMENT = _pdf(
  "Acme Holdings operating account, invoice INV-2024-001",
  "Payroll transfer 1,234.56 on 12/31/2026",
  "Office lease payment 4,000,000",
)


def _vector(text: str) -> list[float]:
  """One axis per meaning, so two words that mean the same are near."""
  vector = [0.0] * DIM
  for word, axis in _AXES.items():
    if word in text.lower():
      vector[axis] = 1.0
  if not any(vector):
    vector[DIM - 1] = 1.0
  return vector


class _Embedder:
  def embed_batch(self, texts: list[str]) -> list[list[float]]:
    return [_vector(text) for text in texts]

  def embed_single(self, text: str) -> list[float]:
    return _vector(text)


@pytest.fixture(autouse=True)
def embedder():
  with patch(
    "robosystems.operations.search.get_embedding_service", return_value=_Embedder()
  ):
    yield


class _Shared:
  """The test session, for a store that closes the session it is handed."""

  def __init__(self, session):
    self._session = session

  def __getattr__(self, name):
    return getattr(self._session, name)

  def close(self):
    pass


@pytest.fixture()
def search(db_session):
  service = PostgresSearchService(
    PostgresSectionStore(session_factory=lambda: _Shared(db_session))  # type: ignore[arg-type, return-value]
  )
  service._embedding_service = _Embedder()  # type: ignore[assignment]

  def _search(graph_id: str, query: str, **fields):
    return service.search_documents(graph_id, SearchRequest(query=query, **fields))

  _search.service = service  # type: ignore[attr-defined]
  return _search


def _store(
  service,
  graph_id,
  user_id,
  s3,
  *,
  name="sep-2026.pdf",
  body=STATEMENT,
  search=True,
  tier: str | None = _TIER,
) -> Document:
  upload_id, _url = _begin(service, graph_id, name=name, size=len(body))
  _upload(s3, graph_id, upload_id, name=name, body=body)
  return service.complete_file_upload(
    graph_id,
    user_id,
    CompleteDocumentUploadOp(
      upload_id=upload_id, title=f"Statement {name}", search=search
    ),
    tier,
  )


def _index(service, graph_id, doc, *, budget=_BUDGET):
  return service.index_file(graph_id, str(doc.id), budget_seconds=budget)


def _rows(service, doc) -> list[DocumentSectionRow]:
  return (
    service.session.query(DocumentSectionRow)
    .filter(DocumentSectionRow.document_id == doc.id)
    .order_by(DocumentSectionRow.position)
    .all()
  )


def _counted(service, graph_id) -> int:
  return Document.count_toward_limit(graph_id, service.session)


def _pages(response) -> list[int | None]:
  return [hit.page for hit in response.hits]


# ── The lane ───────────────────────────────────────────────────────────────


def test_a_file_is_only_stored_unless_search_is_asked_for(files, search):
  service, graph_id, user_id, s3 = files

  doc = _store(service, graph_id, user_id, s3, search=False)
  outcome = _index(service, graph_id, doc)

  assert (doc.file_status, outcome.status) == (FILE_STORED, FILE_STORED)
  assert _rows(service, doc) == []
  assert _counted(service, graph_id) == 0
  assert search(graph_id, "acme").total == 0
  assert file_search_state(doc) == {
    "search": "off",
    "page_count": None,
    "pages_indexed": 0,
    "search_note": None,
  }


def test_a_file_asked_to_be_searched_waits_to_be_read_and_counts(files):
  service, graph_id, user_id, s3 = files

  doc = _store(service, graph_id, user_id, s3)

  assert doc.file_status == FILE_INDEXING
  assert _rows(service, doc) == []
  assert _counted(service, graph_id) == 1
  info = file_info(doc)
  assert info is not None
  assert info.search == "indexing"
  assert info.search_note is not None and "being read" in info.search_note


def test_an_indexed_file_is_one_document_however_many_pages(files):
  service, graph_id, user_id, s3 = files
  doc = _store(service, graph_id, user_id, s3)

  outcome = _index(service, graph_id, doc)

  assert (outcome.status, outcome.pages_indexed, outcome.page_count) == (
    FILE_INDEXED,
    3,
    3,
  )
  assert (doc.file_status, doc.sections_indexed, doc.file_page_count) == (
    FILE_INDEXED,
    3,
    3,
  )
  assert _counted(service, graph_id) == 1


def test_text_documents_and_indexed_files_share_the_limit(files):
  service, graph_id, user_id, s3 = files
  service.create_document(
    graph_id, user_id, DocumentUploadRequest(title="Policy", content="# Policy")
  )
  _store(service, graph_id, user_id, s3, search=False)
  _store(service, graph_id, user_id, s3, name="oct-2026.pdf")

  assert _counted(service, graph_id) == 2
  with (
    patch(_MAX_DOCUMENTS, return_value=2),
    pytest.raises(ValueError, match=r"Document limit reached \(2/2\)"),
  ):
    service.create_document(
      graph_id,
      user_id,
      DocumentUploadRequest(title="One more", content="# More"),
      tier=_TIER,
    )


def test_at_the_limit_a_file_is_stored_and_not_indexed(files):
  service, graph_id, user_id, s3 = files

  with patch(_MAX_DOCUMENTS, return_value=0):
    doc = _store(service, graph_id, user_id, s3)
  outcome = _index(service, graph_id, doc)

  assert doc.file_status == FILE_LIMIT_REACHED
  assert outcome.status == FILE_LIMIT_REACHED
  assert doc.file_s3_key is not None
  assert _rows(service, doc) == []
  assert _counted(service, graph_id) == 0
  state = file_search_state(doc)
  assert state["search"] == "limit_reached"
  assert "document limit" in str(state["search_note"])


def test_at_the_limit_a_file_not_asking_for_search_is_stored_as_ever(files):
  service, graph_id, user_id, s3 = files

  with patch(_MAX_DOCUMENTS, return_value=0):
    doc = _store(service, graph_id, user_id, s3, search=False)

  assert doc.file_status == FILE_STORED


def test_turning_search_off_takes_the_pages_out_and_frees_the_place(files, search):
  service, graph_id, user_id, s3 = files
  doc = _store(service, graph_id, user_id, s3)
  _index(service, graph_id, doc)
  assert search(graph_id, "payroll").total == 1

  doc, response = service.update_document(graph_id, str(doc.id), search=False)

  assert doc.file_status == FILE_STORED
  assert (doc.sections_indexed, response.sections_indexed) == (0, 0)
  assert response.file is not None and response.file.search == "off"
  assert _rows(service, doc) == []
  assert _counted(service, graph_id) == 0
  assert search(graph_id, "payroll").total == 0


def test_turning_search_on_later_starts_the_file_like_an_upload(files, search):
  service, graph_id, user_id, s3 = files
  doc = _store(service, graph_id, user_id, s3, search=False)

  with patch(_MAX_DOCUMENTS, return_value=0):
    full, _ = service.update_document(graph_id, str(doc.id), search=True, tier=_TIER)
    assert full.file_status == FILE_LIMIT_REACHED
  doc, response = service.update_document(
    graph_id, str(doc.id), search=True, tier=_TIER
  )

  assert doc.file_status == FILE_INDEXING
  assert response.file is not None and response.file.search == "indexing"
  _index(service, graph_id, doc)
  assert search(graph_id, "payroll").total == 1


def test_turning_search_on_again_leaves_an_indexed_file_alone(files):
  service, graph_id, user_id, s3 = files
  doc = _store(service, graph_id, user_id, s3)
  _index(service, graph_id, doc)

  with patch(_MAX_DOCUMENTS, return_value=0):
    doc, _ = service.update_document(graph_id, str(doc.id), search=True, tier=_TIER)

  assert doc.file_status == FILE_INDEXED
  assert len(_rows(service, doc)) == 3


def test_only_a_stored_files_search_is_turned_on_or_off(files):
  service, graph_id, user_id, _s3 = files
  doc, _ = service.create_document(
    graph_id, user_id, DocumentUploadRequest(title="Policy", content="# Policy")
  )

  with pytest.raises(DocumentFileError, match="always searched"):
    service.update_document(graph_id, str(doc.id), search=False)


# ── What is found ──────────────────────────────────────────────────────────


@pytest.mark.parametrize(
  ("query", "page"),
  [
    ("acme", 1),
    ("INV-2024-001", 1),
    ("1,234.56", 2),
    ("1234.56", 2),
    ("12/31/2026", 2),
    ("4000000", 3),
  ],
)
def test_an_indexed_pdf_is_found_by_name_identifier_and_amount(
  files, search, query, page
):
  service, graph_id, user_id, s3 = files
  doc = _store(service, graph_id, user_id, s3)
  _index(service, graph_id, doc)

  response = search(graph_id, query)

  assert _pages(response) == [page]
  hit = response.hits[0]
  assert hit.source_type == "uploaded_file"
  assert hit.parent_document_id == doc.id
  assert hit.document_id == f"udoc_{doc.id}_{page}"
  assert hit.section_label == f"Page {page}"
  assert hit.document_title == doc.title


def test_an_indexed_pdf_is_found_by_meaning(files, search):
  service, graph_id, user_id, s3 = files
  doc = _store(service, graph_id, user_id, s3)
  _index(service, graph_id, doc)

  keyword = search(graph_id, "wages")
  hybrid = search(graph_id, "wages", semantic=True)

  assert keyword.total == 0
  assert _pages(hybrid)[0] == 2
  assert all(row.embedding is not None for row in _rows(service, doc))


def test_a_page_with_no_text_gets_no_section_and_the_rest_keep_their_numbers(
  files, search
):
  service, graph_id, user_id, s3 = files
  doc = _store(service, graph_id, user_id, s3, body=_pdf("Cover", "", "Rent due"))

  outcome = _index(service, graph_id, doc)

  rows = _rows(service, doc)
  assert (outcome.pages_indexed, outcome.page_count) == (2, 3)
  assert [(row.position, row.section_label, row.origin) for row in rows] == [
    (1, "Page 1", ORIGIN_FILE_PAGE),
    (3, "Page 3", ORIGIN_FILE_PAGE),
  ]
  assert _pages(search(graph_id, "rent")) == [3]


def test_a_file_page_is_read_whole_from_its_section(files, search):
  service, graph_id, user_id, s3 = files
  doc = _store(service, graph_id, user_id, s3)
  _index(service, graph_id, doc)

  section = search.service.get_document_section(graph_id, f"udoc_{doc.id}_2")

  assert section is not None
  assert section.content == "Payroll transfer 1,234.56 on 12/31/2026"
  assert (section.source_type, section.page) == ("uploaded_file", 2)
  assert section.parent_document_id == doc.id


def test_a_search_can_keep_to_files_or_to_text_documents(files, search):
  service, graph_id, user_id, s3 = files
  service.create_document(
    graph_id,
    user_id,
    DocumentUploadRequest(
      title="Policy", content="## Payroll\n\nPayroll runs monthly."
    ),
  )
  doc = _store(service, graph_id, user_id, s3)
  _index(service, graph_id, doc)

  both = search(graph_id, "payroll")
  in_files = search(graph_id, "payroll", source_type="uploaded_file")
  in_text = search(graph_id, "payroll", source_type="uploaded_doc")

  assert sorted(hit.source_type for hit in both.hits) == [
    "uploaded_doc",
    "uploaded_file",
  ]
  assert [(hit.source_type, hit.page) for hit in in_files.hits] == [
    ("uploaded_file", 2)
  ]
  assert [(hit.source_type, hit.page) for hit in in_text.hits] == [
    ("uploaded_doc", None)
  ]
  assert search(graph_id, "payroll", source_type="connection_doc").total == 0


def test_a_graph_never_finds_another_graphs_file(files, search, test_org):
  service, graph_id, user_id, s3 = files
  other = _graph(service.session, test_org)
  doc = _store(service, graph_id, user_id, s3)
  _index(service, graph_id, doc)

  assert search(other, "acme").total == 0
  assert search(other, "wages", semantic=True).total == 0
  assert search.service.get_document_section(other, f"udoc_{doc.id}_1") is None
  with pytest.raises(KeyError):
    service.index_file(other, str(doc.id), budget_seconds=_BUDGET)


def test_deleting_the_file_takes_its_pages(files, search):
  service, graph_id, user_id, s3 = files
  doc = _store(service, graph_id, user_id, s3)
  _index(service, graph_id, doc)
  document_id = str(doc.id)

  assert service.delete_document(graph_id, document_id) is True

  assert (
    service.session.query(DocumentSectionRow)
    .filter(DocumentSectionRow.document_id == document_id)
    .count()
    == 0
  )
  assert search(graph_id, "acme").total == 0
  assert _counted(service, graph_id) == 0


# ── The page cap ───────────────────────────────────────────────────────────


def test_a_file_past_the_page_cap_is_indexed_to_the_cap_and_says_so(
  files, search, monkeypatch
):
  service, graph_id, user_id, s3 = files
  monkeypatch.setenv("TUNING_DOCUMENTS_INDEX_MAX_PAGES", "2")
  doc = _store(service, graph_id, user_id, s3)

  outcome = _index(service, graph_id, doc)

  assert (outcome.status, outcome.pages_indexed, outcome.page_count) == (
    FILE_INDEXED_PARTIAL,
    2,
    3,
  )
  assert [row.position for row in _rows(service, doc)] == [1, 2]
  assert search(graph_id, "lease").total == 0
  assert _counted(service, graph_id) == 1
  state = file_search_state(doc)
  assert (state["search"], state["page_count"], state["pages_indexed"]) == (
    "indexed_partial",
    3,
    2,
  )
  assert "first pages" in str(state["search_note"])
  # The pages past the cap are still read.
  rest = service.read_file_text(graph_id, str(doc.id), first_page=3, max_pages=1)
  assert "lease" in rest.pages[0][1]


def test_the_page_cap_defaults_to_100_and_is_held_to_its_ceiling(monkeypatch):
  from robosystems.config.constants import DOCUMENT_INDEX_PAGE_CEILING
  from robosystems.config.tuning import TuningConfig

  monkeypatch.delenv("TUNING_DOCUMENTS_INDEX_MAX_PAGES", raising=False)
  with patch("robosystems.config.tuning._get_parameter_manager", return_value=None):
    assert TuningConfig.get_document_index_max_pages() == 100
    monkeypatch.setenv("TUNING_DOCUMENTS_INDEX_MAX_PAGES", "250")
    assert TuningConfig.get_document_index_max_pages() == 250
    monkeypatch.setenv("TUNING_DOCUMENTS_INDEX_MAX_PAGES", "100000")
    assert TuningConfig.get_document_index_max_pages() == DOCUMENT_INDEX_PAGE_CEILING
    monkeypatch.setenv("TUNING_DOCUMENTS_INDEX_MAX_PAGES", "0")
    assert TuningConfig.get_document_index_max_pages() == 1


# ── Reading the file ───────────────────────────────────────────────────────


def test_a_long_file_is_read_in_several_reads_and_no_page_is_cut(files):
  service, graph_id, user_id, s3 = files
  lines = [f"Line {n} " + "x" * 40 for n in range(1, 7)]
  doc = _store(service, graph_id, user_id, s3, body=_pdf(*lines))

  from robosystems.operations import document_service

  real_read = document_service._read_pdf_pages
  reads: list[tuple[int, int]] = []

  def read(document_id, pdf, *, first_page, max_pages):
    reads.append((first_page, max_pages))
    return real_read(document_id, pdf, first_page=first_page, max_pages=max_pages)

  # Two pages fit a read; the third is cut by the budget and read again.
  with (
    patch(f"{_SERVICE}.DOCUMENT_READ_CHARS_PER_CALL", 110),
    patch.object(document_service, "_read_pdf_pages", read),
  ):
    outcome = _index(service, graph_id, doc)

  assert outcome.pages_indexed == 6
  assert len(reads) > 1
  assert [row.content for row in _rows(service, doc)] == lines


def test_a_read_that_runs_out_of_time_is_tried_on_fewer_pages(files):
  from robosystems.operations import document_service
  from robosystems.operations.document_service import DocumentReadBusyError

  service, graph_id, user_id, s3 = files
  doc = _store(service, graph_id, user_id, s3, body=_pdf(*"abcdefgh"))
  real_read = document_service._read_pdf_pages
  asked: list[int] = []

  def read(document_id, pdf, *, first_page, max_pages):
    asked.append(max_pages)
    if max_pages > 2:
      raise DocumentReadBusyError("took too long")
    return real_read(document_id, pdf, first_page=first_page, max_pages=max_pages)

  with patch.object(document_service, "_read_pdf_pages", read):
    outcome = _index(service, graph_id, doc)

  assert (outcome.status, outcome.pages_indexed) == (FILE_INDEXED, 8)
  assert asked[0] == 100 and max(asked[1:]) <= 25


def test_a_scan_gets_no_sections_does_not_count_and_says_so(files, search):
  service, graph_id, user_id, s3 = files
  doc = _store(service, graph_id, user_id, s3, body=_pdf("", ""))
  assert _counted(service, graph_id) == 1

  outcome = _index(service, graph_id, doc)

  assert (outcome.status, outcome.pages_indexed, outcome.page_count) == (
    FILE_NO_TEXT,
    0,
    2,
  )
  assert _rows(service, doc) == []
  assert _counted(service, graph_id) == 0
  state = file_search_state(doc)
  assert state["search"] == "no_text"
  assert "no text layer" in str(state["search_note"])


def test_a_photo_asked_to_be_searched_is_stored_with_no_text(files):
  service, graph_id, user_id, s3 = files

  upload_id, _url = service.begin_file_upload(
    graph_id,
    CreateDocumentUploadOp(file_name="receipt.png", content_type="image/png"),
  )
  _upload(s3, graph_id, upload_id, name="receipt.png", body=PNG)
  doc = service.complete_file_upload(
    graph_id,
    user_id,
    CompleteDocumentUploadOp(upload_id=upload_id, title="Receipt", search=True),
    _TIER,
  )

  assert doc.file_status == FILE_NO_TEXT
  assert _counted(service, graph_id) == 0
  assert _index(service, graph_id, doc).status == FILE_NO_TEXT


def test_a_pdf_that_cannot_be_read_fails_and_does_not_count(files):
  service, graph_id, user_id, s3 = files
  doc = _store(service, graph_id, user_id, s3, body=b"%PDF-1.4\nnot a pdf")

  outcome = _index(service, graph_id, doc)

  assert outcome.status == FILE_INDEX_FAILED
  assert doc.file_status == FILE_INDEX_FAILED
  assert _rows(service, doc) == []
  assert _counted(service, graph_id) == 0
  assert "could not be read" in str(file_search_state(doc)["search_note"])


def test_a_failed_file_is_read_again_when_search_is_turned_on_again(files):
  service, graph_id, user_id, s3 = files
  doc = _store(service, graph_id, user_id, s3)
  with patch(f"{_SERVICE}.DOCUMENT_READ_TIMEOUT_SECONDS", 0.001):
    assert _index(service, graph_id, doc, budget=0.2).status == FILE_INDEX_FAILED

  doc, _ = service.update_document(graph_id, str(doc.id), search=True, tier=_TIER)
  assert doc.file_status == FILE_INDEXING

  assert _index(service, graph_id, doc).status == FILE_INDEXED


def test_indexing_waits_for_the_graphs_read_slot(files, monkeypatch):
  """A second file on a graph, queued while the first is being read."""
  service, graph_id, user_id, s3 = files
  doc = _store(service, graph_id, user_id, s3)
  monkeypatch.setattr(f"{_SERVICE}.DOCUMENT_INDEX_SLOT_WAIT_SECONDS", 0.05)
  taken = threading.Event()
  release = threading.Event()

  def hold():
    with _READ_SLOTS.take(graph_id):
      taken.set()
      release.wait(10)

  holder = threading.Thread(target=hold)
  holder.start()
  try:
    assert taken.wait(5)
    threading.Timer(0.3, release.set).start()
    outcome = _index(service, graph_id, doc)
  finally:
    release.set()
    holder.join()

  assert outcome.status == FILE_INDEXED


def test_a_file_that_never_gets_a_read_slot_fails_and_one_read_before_keeps_its_pages(
  files, monkeypatch
):
  service, graph_id, user_id, s3 = files
  read_before = _store(service, graph_id, user_id, s3)
  _index(service, graph_id, read_before)
  waiting = _store(service, graph_id, user_id, s3, name="oct-2026.pdf")
  monkeypatch.setattr(f"{_SERVICE}.DOCUMENT_INDEX_SLOT_WAIT_SECONDS", 0.05)

  with _READ_SLOTS.take(graph_id):
    again = _index(service, graph_id, read_before, budget=0.2)
    never = _index(service, graph_id, waiting, budget=0.2)

  assert again.status == FILE_INDEXED
  assert len(_rows(service, read_before)) == 3
  assert never.status == FILE_INDEX_FAILED
  assert waiting.file_status == FILE_INDEX_FAILED


def test_search_turned_off_while_the_file_is_read_writes_nothing(files):
  from robosystems.operations import document_service

  service, graph_id, user_id, s3 = files
  doc = _store(service, graph_id, user_id, s3)
  real_read = document_service._read_pdf_pages

  def read(document_id, pdf, **kwargs):
    service.set_file_search(graph_id, document_id, False)
    return real_read(document_id, pdf, **kwargs)

  with patch.object(document_service, "_read_pdf_pages", read):
    outcome = _index(service, graph_id, doc)

  assert outcome.status == FILE_STORED
  assert outcome.pages_indexed == 0
  assert _rows(service, doc) == []
  assert doc.file_status == FILE_STORED


def test_a_file_deleted_while_it_is_read_writes_nothing(files):
  from robosystems.operations import document_service

  service, graph_id, user_id, s3 = files
  doc = _store(service, graph_id, user_id, s3)
  document_id = str(doc.id)
  real_read = document_service._read_pdf_pages

  def read(doc_id, pdf, **kwargs):
    result = real_read(doc_id, pdf, **kwargs)
    service.delete_document(graph_id, doc_id)
    return result

  with patch.object(document_service, "_read_pdf_pages", read):
    outcome = service.index_file(graph_id, document_id, budget_seconds=_BUDGET)

  assert outcome.status == "deleted"
  assert (
    service.session.query(DocumentSectionRow)
    .filter(DocumentSectionRow.document_id == document_id)
    .count()
    == 0
  )


def test_no_database_connection_is_held_while_the_file_is_read(files):
  from robosystems.operations import document_service

  service, graph_id, user_id, s3 = files
  doc = _store(service, graph_id, user_id, s3)
  real_read = document_service._read_pdf_pages
  in_transaction: list[bool] = []

  def read(document_id, pdf, **kwargs):
    in_transaction.append(service.session.in_transaction())
    return real_read(document_id, pdf, **kwargs)

  with patch.object(document_service, "_read_pdf_pages", read):
    _index(service, graph_id, doc)

  assert in_transaction == [False]


# ── The rebuild ────────────────────────────────────────────────────────────


def test_a_rebuild_reads_an_indexed_file_again_and_leaves_a_stored_one(files):
  service, graph_id, user_id, s3 = files
  indexed = _store(service, graph_id, user_id, s3)
  _index(service, graph_id, indexed)
  stored = _store(service, graph_id, user_id, s3, name="oct-2026.pdf", search=False)
  service.session.query(DocumentSectionRow).filter(
    DocumentSectionRow.document_id == indexed.id, DocumentSectionRow.position > 1
  ).delete()
  service.session.commit()

  rebuilt = service.resync_document(indexed)
  untouched = service.resync_document(stored)

  assert (rebuilt.sections_indexed, untouched.sections_indexed) == (3, 0)
  assert [row.position for row in _rows(service, indexed)] == [1, 2, 3]
  assert _rows(service, stored) == []
  assert stored.file_status == FILE_STORED


def test_a_rebuild_of_what_is_missing_passes_files_over(files):
  service, graph_id, user_id, s3 = files
  _store(service, graph_id, user_id, s3)

  assert Document.ids_by_graph(graph_id, service.session, without_sections=True) == []
