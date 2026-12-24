"""What a reader takes from a stored PDF beyond its searchable text: the page
count, the text layer, pages as a file of their own and where values sit, each
read in the reader's own process and held to the same bounds.
"""

from __future__ import annotations

import io
import json
import signal
import subprocess
import sys
import threading
import time
from unittest.mock import patch

import pytest

from robosystems.config.constants import (
  DOCUMENT_READ_CHARS_PER_PAGE,
  DOCUMENT_READ_MEMORY_MB,
  DOCUMENT_READ_STREAM_MB,
  DOCUMENT_READ_TIMEOUT_SECONDS,
)
from robosystems.operations import document_service
from robosystems.operations.document_service import (
  _READ_SLOTS,
  DocumentFileError,
  DocumentReadBusyError,
  DocumentReadLimitError,
  StoredPdfReader,
)
from tests.operations.test_document_files import _FULL, PDF, _cgroup, _PeakRss
from tests.pdf_files import REPORT, STATEMENT_TEXT, pdf_of, printed, text_of

pytestmark = pytest.mark.unit

_SERVICE = "robosystems.operations.document_service"
_MiB = 1024 * 1024
GRAPH = "kg1a2b3c4d5e6f7a8b"
ROWS = [("Sales", [100.0]), ("Costs", [-60.0]), ("Profit", [40.0])]


@pytest.fixture(autouse=True)
def no_memory_limit(tmp_path, monkeypatch):
  monkeypatch.setattr(f"{_SERVICE}._CGROUP", tmp_path / "no-cgroup")


@pytest.fixture
def stored(tmp_path):
  def store(body: bytes, **options) -> StoredPdfReader:
    path = tmp_path / "document.pdf"
    path.write_bytes(body)
    return StoredPdfReader(GRAPH, "doc_1", path, **options)

  return store


READS = {
  "text layer": lambda pdf: pdf.page_texts([1], seconds=60),
  "page subset": lambda pdf: pdf.subset([1]),
  "value places": lambda pdf: pdf.places([(1, ROWS)]),
}


# ── An ordinary file ───────────────────────────────────────────────────────


def test_the_pages_are_counted_without_reading_one(stored):
  assert stored(REPORT).page_count() == 5


def test_the_text_layer_reads_as_the_page_prints_it(stored):
  import pypdfium2

  pdf = stored(REPORT)

  texts = pdf.page_texts([4, 1], seconds=60)

  document = pypdfium2.PdfDocument(REPORT)
  printed_by_page = [page.get_textpage().get_text_range() for page in document]
  assert texts == {4: printed_by_page[3], 1: printed_by_page[0]}
  assert texts[4] == STATEMENT_TEXT


def test_pages_are_cut_into_a_file_of_their_own_in_the_order_asked(stored):
  from pypdf import PdfReader

  subset = stored(REPORT).subset([4, 2])

  pages = PdfReader(io.BytesIO(subset)).pages
  assert [page.extract_text().splitlines()[0] for page in pages] == [
    "Consolidated income statement",
    "Contents",
  ]


def test_values_are_placed_where_the_locator_itself_puts_them(stored, tmp_path):
  from xbrlkit.locate import locate

  pdf = stored(REPORT)

  statement, cover = pdf.places([(4, ROWS), (1, [("Sales", [100.0])])])

  direct = locate(pdf.path, 4, [(label, list(values)) for label, values in ROWS])
  assert statement.boxes == direct.boxes and len(statement.boxes) == 3
  assert statement.unplaced == {}
  assert cover.boxes == {} and cover.unplaced == {(1, 1): "not printed on this page"}


def test_a_long_text_layer_is_read_whole_in_several_reads(stored):
  lines = [f"Line {n} of the page" for n in range(30)]
  pdf = stored(pdf_of([printed(*lines)] * 6))

  with (
    patch(f"{_SERVICE}.DOCUMENT_READ_CHARS_PER_CALL", 1500),
    patch.object(
      document_service, "_run_reader", wraps=document_service._run_reader
    ) as reads,
  ):
    texts = pdf.page_texts(list(range(1, 7)), seconds=60)

  assert reads.call_count > 1
  assert sorted(texts) == [1, 2, 3, 4, 5, 6]
  assert len(set(texts.values())) == 1
  assert texts[6].splitlines()[-1] == "Line 29 of the page"


def test_a_page_of_text_is_held_to_its_character_budget(stored):
  pdf = stored(pdf_of([text_of(64 * 1024)]))

  (text,) = pdf.page_texts([1], seconds=60).values()

  assert len(text) == DOCUMENT_READ_CHARS_PER_PAGE


def test_a_page_whose_content_is_stored_uncompressed_reads_like_any_other(stored):
  texts = stored(PDF).page_texts([1, 2], seconds=60)

  assert "ending balance 3,204.88" in str(texts[1])
  assert str(texts[2]).strip() == "Page two"


# ── Past a bound ───────────────────────────────────────────────────────────


@pytest.mark.parametrize("read", list(READS.values()), ids=list(READS))
def test_every_read_refuses_a_page_past_the_decoded_size(stored, read):
  pdf = stored(pdf_of([text_of(3 * _MiB)]))

  started = time.monotonic()
  with _PeakRss() as rss, pytest.raises(DocumentReadLimitError) as refused:
    read(pdf)

  assert refused.value.limit == "size"
  assert f"more than {DOCUMENT_READ_STREAM_MB} MB on page 1" in str(refused.value)
  assert time.monotonic() - started < DOCUMENT_READ_TIMEOUT_SECONDS
  assert rss.growth < 64 * _MiB


def test_a_page_past_the_decoded_size_can_be_left_unread_and_the_rest_read(stored):
  pdf = stored(pdf_of([text_of(3 * _MiB), printed("Contents")]))

  texts = pdf.page_texts([1, 2], seconds=60, leave_large=True)

  assert texts == {1: None, 2: "Contents"}


@pytest.mark.parametrize("read", ["text layer", "value places"])
def test_a_read_that_outgrows_its_memory_is_refused(stored, read):
  pdf = stored(pdf_of([text_of(3 * _MiB // 2)]))

  started = time.monotonic()
  with _PeakRss() as rss, pytest.raises(DocumentReadLimitError) as refused:
    READS[read](pdf)

  assert refused.value.limit == "memory"
  assert f"within {DOCUMENT_READ_MEMORY_MB} MB of memory" in str(refused.value)
  assert time.monotonic() - started < DOCUMENT_READ_TIMEOUT_SECONDS
  assert rss.growth < 64 * _MiB


@pytest.mark.parametrize(
  "read", [lambda pdf: pdf.page_count(), *READS.values()], ids=["count", *READS]
)
def test_every_read_is_held_to_its_time(stored, read):
  pdf = stored(REPORT)

  with (
    patch(f"{_SERVICE}.DOCUMENT_READ_TIMEOUT_SECONDS", 0.001),
    pytest.raises(DocumentReadLimitError) as refused,
  ):
    read(pdf)

  assert refused.value.limit == "time"


def test_a_text_layer_that_takes_too_many_reads_runs_out_of_time(stored):
  pdf = stored(REPORT)

  with pytest.raises(DocumentReadLimitError) as refused:
    pdf.page_texts([1, 2, 3], seconds=0)

  assert refused.value.limit == "time"


def test_a_read_ends_itself_at_its_time_when_nothing_else_stops_it():
  request = {"read": "count", "memory_bytes": 512 * _MiB, "seconds": 0}
  reader = subprocess.Popen(
    [sys.executable, "-I", str(document_service._PDF_TEXT_READER), json.dumps(request)],
    stdin=subprocess.PIPE,
    stdout=subprocess.DEVNULL,
    stderr=subprocess.DEVNULL,
  )
  try:
    # Its stdin stays open, so the read never gets its file.
    assert reader.wait(timeout=30) == -signal.SIGALRM
  finally:
    reader.kill()
    reader.wait()


def test_a_read_ended_at_its_bound_can_leave_no_core_file():
  shown = (
    "import importlib.util, resource, sys\n"
    "spec = importlib.util.spec_from_file_location('reader', sys.argv[1])\n"
    "reader = importlib.util.module_from_spec(spec)\n"
    "spec.loader.exec_module(reader)\n"
    "soft, hard = resource.getrlimit(resource.RLIMIT_CORE)\n"
    "resource.setrlimit(resource.RLIMIT_CORE, (hard, hard))\n"
    "before = resource.getrlimit(resource.RLIMIT_CORE)[0]\n"
    "reader.cap_memory(1 << 30)\n"
    "print(before, resource.getrlimit(resource.RLIMIT_CORE)[0])\n"
  )

  done = subprocess.run(
    [sys.executable, "-I", "-c", shown, str(document_service._PDF_TEXT_READER)],
    capture_output=True,
    text=True,
    check=True,
  )

  before, after = done.stdout.split()
  if before == "0":
    pytest.skip("core files cannot be turned on here, so there is nothing to turn off")
  assert after == "0"


def _ended(code: int) -> subprocess.CompletedProcess[bytes]:
  return subprocess.CompletedProcess([], code, b"", b"")


@pytest.mark.parametrize(
  ("how", "limit"),
  [
    (_ended(-signal.SIGABRT), "memory"),
    (_ended(-signal.SIGSEGV), "memory"),
    (_ended(5), "memory"),
    (_ended(-signal.SIGALRM), "time"),
    (subprocess.TimeoutExpired([], 15), "time"),
  ],
  ids=["aborted", "faulted", "ended itself", "its own alarm", "its caller's time"],
)
def test_a_read_ended_at_a_bound_is_a_refusal_for_that_bound(stored, how, limit):
  with (
    patch.object(document_service, "_run_reader", side_effect=[how]),
    pytest.raises(DocumentReadLimitError) as refused,
  ):
    stored(REPORT).page_count()

  assert refused.value.limit == limit


@pytest.mark.parametrize(
  "how",
  [_ended(-signal.SIGKILL), OSError("no process could be started")],
  ids=["ended from outside", "never started"],
)
def test_a_read_that_was_not_made_says_to_try_again_and_nothing_of_the_file(
  stored, how
):
  with (
    patch.object(document_service, "_run_reader", side_effect=[how]),
    pytest.raises(DocumentReadBusyError, match="try again"),
  ):
    stored(REPORT).page_count()


@pytest.mark.parametrize(
  "read",
  [
    lambda pdf: pdf.page_texts([2, 6], seconds=60),
    lambda pdf: pdf.subset([6]),
    lambda pdf: pdf.places([(6, ROWS)]),
  ],
  ids=list(READS),
)
def test_a_page_past_the_end_is_refused_before_any_page_is_read(stored, read):
  with pytest.raises(DocumentReadLimitError, match="has 5 pages") as refused:
    read(stored(REPORT))

  assert refused.value.limit == "past_end"


def test_pages_cut_from_a_file_are_held_to_the_size_of_a_stored_file(stored):
  pdf = stored(REPORT)

  with (
    patch(f"{_SERVICE}._MAX_FILE_BYTES", 100),
    pytest.raises(DocumentReadLimitError) as refused,
  ):
    pdf.subset([4])

  assert refused.value.limit == "file_size"


def test_a_file_that_is_not_a_pdf_is_unreadable_to_every_read(stored):
  pdf = stored(b"%PDF-1.4\nnot a pdf")

  for read in [lambda pdf: pdf.page_count(), *READS.values()]:
    with pytest.raises(DocumentFileError, match="could not be read as a PDF") as error:
      read(pdf)
    assert not isinstance(error.value, DocumentReadLimitError)


# ── The read slot ──────────────────────────────────────────────────────────


@pytest.mark.parametrize(
  "read", [lambda pdf: pdf.page_count(), *READS.values()], ids=["count", *READS]
)
def test_every_read_takes_the_graphs_read_slot(stored, read):
  pdf = stored(REPORT)

  with (
    _READ_SLOTS.take(GRAPH),
    patch(f"{_SERVICE}.subprocess.run") as spawn,
    pytest.raises(DocumentReadBusyError),
  ):
    read(pdf)

  assert not spawn.called


def test_a_read_waits_for_the_slot_as_long_as_it_was_told_to(stored, monkeypatch):
  monkeypatch.setattr(f"{_SERVICE}.DOCUMENT_INDEX_SLOT_WAIT_SECONDS", 0.05)
  pdf = stored(REPORT, slot_wait_seconds=10)
  taken = threading.Event()
  release = threading.Event()

  def hold():
    with _READ_SLOTS.take(GRAPH):
      taken.set()
      release.wait(10)

  holder = threading.Thread(target=hold)
  holder.start()
  try:
    assert taken.wait(5)
    threading.Timer(0.3, release.set).start()
    count = pdf.page_count()
  finally:
    release.set()
    holder.join()

  assert count == 5


def test_no_read_starts_without_memory_to_spare(stored, tmp_path, monkeypatch):
  pdf = stored(REPORT)
  monkeypatch.setattr(
    f"{_SERVICE}._CGROUP", _cgroup(tmp_path / "cg", _FULL["cgroup v2"])
  )

  with (
    patch(f"{_SERVICE}.subprocess.run") as spawn,
    pytest.raises(DocumentReadBusyError),
  ):
    pdf.page_count()

  assert not spawn.called


def test_the_slot_is_free_again_after_a_refused_read(stored):
  pdf = stored(pdf_of([text_of(3 * _MiB)]))

  with pytest.raises(DocumentReadLimitError):
    pdf.page_texts([1], seconds=60)

  with _READ_SLOTS.take(GRAPH):
    pass
