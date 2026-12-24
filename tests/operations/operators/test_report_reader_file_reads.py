"""The report reader reads a stored file within bounds: its pages are counted
before any is read, every read runs in the stored-file reader's own process,
and a file past a bound fails the run before the model is asked anything."""

from __future__ import annotations

import io
import time
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

import robosystems.operations.document_service  # noqa: F401  (loaded before memory is measured)
from robosystems.config.constants import (
  DOCUMENT_READ_MEMORY_MB,
  DOCUMENT_READ_STREAM_MB,
  DOCUMENT_READ_TIMEOUT_SECONDS,
)
from robosystems.operations.operators.implementations.report_reader import (
  operator as module,
)
from robosystems.operations.operators.implementations.report_reader.operator import (
  MAX_DOCUMENT_PAGES,
  PAGES_TOOL,
  READING_TOOL,
  ReportReaderOperator,
)
from tests.operations.operators.test_report_reader_operator import (
  READING,
  FakeAI,
  FakeTools,
  call,
  context,
)
from tests.operations.test_document_files import _PeakRss
from tests.pdf_files import (
  REPORT,
  STATEMENT_LINES,
  STATEMENT_TEXT,
  pdf_of,
  printed,
  text_of,
)

pytestmark = pytest.mark.unit

_MiB = 1024 * 1024


class NoModel:
  """A model client that must not be reached."""

  total_credits = 0.0

  def __init__(self) -> None:
    self.calls: list[dict[str, Any]] = []

  async def create_message(self, **kwargs: Any):
    self.calls.append(kwargs)
    raise RuntimeError("the model was asked")


@pytest.fixture(autouse=True)
def no_memory_limit(tmp_path, monkeypatch):
  monkeypatch.setattr(
    "robosystems.operations.document_service._CGROUP", tmp_path / "no-cgroup"
  )


@pytest.fixture
def stored(monkeypatch):
  """Stand in for the bucket: the run's stored file holds the bytes given."""

  def store(body: bytes, name: str = "report-2024.pdf") -> None:
    def fetch(graph_id: str, document_id: str, into: Path) -> str:
      into.write_bytes(body)
      return name

    monkeypatch.setattr(module, "_fetch", fetch)

  monkeypatch.setattr(module, "_issuer", lambda graph, company: None)
  return store


@pytest.mark.parametrize(
  ("decoded_bytes", "limit"),
  [
    (3 * _MiB, f"more than {DOCUMENT_READ_STREAM_MB} MB"),
    (3 * _MiB // 2, f"within {DOCUMENT_READ_MEMORY_MB} MB of memory"),
  ],
  ids=["decoded size", "memory"],
)
async def test_a_file_past_a_read_limit_fails_the_run_before_any_model_call(
  stored, decoded_bytes, limit
):
  stored(pdf_of([text_of(decoded_bytes)]))
  ai, tools = NoModel(), FakeTools()

  started = time.monotonic()
  with _PeakRss() as rss, pytest.raises(ValueError, match=limit):
    await ReportReaderOperator().run(context(ai, tools, pages=[1]))

  assert ai.calls == [] and tools.calls == []
  assert time.monotonic() - started < DOCUMENT_READ_TIMEOUT_SECONDS
  assert rss.growth < 64 * _MiB


async def test_a_file_longer_than_the_page_limit_is_refused_before_a_page_is_read(
  stored,
):
  blank = b" " * (DOCUMENT_READ_STREAM_MB * _MiB + 1024)
  stored(pdf_of([blank], pages=[0] * (MAX_DOCUMENT_PAGES + 1)))
  ai = NoModel()

  started = time.monotonic()
  with pytest.raises(ValueError, match=f"{MAX_DOCUMENT_PAGES + 1} pages; give `pages`"):
    await ReportReaderOperator().run(context(ai, FakeTools()))

  assert ai.calls == []
  assert time.monotonic() - started < DOCUMENT_READ_TIMEOUT_SECONDS


async def test_a_page_too_large_to_read_is_left_out_when_the_statements_are_looked_for(
  stored,
):
  stored(
    pdf_of(
      [
        text_of(3 * _MiB),
        printed("Contents"),
        printed("Review of the year"),
        printed(*STATEMENT_LINES),
      ]
    )
  )
  ai = FakeAI([call(PAGES_TOOL, {"pages": [4]}), call(READING_TOOL, READING)])

  result = await ReportReaderOperator().run(context(ai, FakeTools(), store=False))

  asked = ai.calls[0]["messages"][0].content
  assert "--- page 1 ---\n\n--- page 2 ---\nContents\n" in asked
  assert result.metadata["outcome"] == "read" and result.metadata["boxed"] == 3


async def test_a_file_with_nothing_but_pages_too_large_to_read_is_refused_for_it(
  stored,
):
  stored(pdf_of([text_of(3 * _MiB)]))
  ai = NoModel()

  with pytest.raises(ValueError, match=f"more than {DOCUMENT_READ_STREAM_MB} MB"):
    await ReportReaderOperator().run(context(ai, FakeTools()))

  assert ai.calls == []


@pytest.mark.parametrize(
  "opener", ["pypdfium2.PdfDocument", "pypdf.PdfReader", "xbrlkit.locate.locate"]
)
async def test_a_run_opens_the_stored_file_only_in_the_readers_own_process(
  stored, opener
):
  stored(REPORT)
  ai = FakeAI([call(READING_TOOL, READING)])

  with patch(opener, side_effect=AssertionError("opened in the calling process")):
    result = await ReportReaderOperator().run(
      context(ai, FakeTools(), pages=[4], store=False)
    )

  assert result.metadata["outcome"] == "read"
  assert result.metadata["document_pages"] == 5
  assert (result.metadata["values"], result.metadata["boxed"]) == (3, 3)
  assert result.metadata["totals_checked"] == 1
  assert result.metadata["scale_named_on_pages"] == [1000000.0]


async def test_an_ordinary_report_reads_to_the_same_result(stored, tmp_path):
  from pypdf import PdfReader
  from xbrlkit.locate import fragment, locate

  stored(REPORT)
  ai = FakeAI([call(PAGES_TOOL, {"pages": [4]}), call(READING_TOOL, READING)])
  tools = FakeTools()

  result = await ReportReaderOperator().run(context(ai, tools))

  asked = ai.calls[0]["messages"][0].content
  assert "--- page 1 ---\nCover\n--- page 2 ---\nContents\n" in asked
  assert f"--- page 4 ---\n{' '.join(STATEMENT_TEXT.split())}\n" in asked
  sent = ai.calls[1]["messages"][0].content[0]["document"]["source"]["bytes"]
  (page,) = PdfReader(io.BytesIO(sent)).pages
  assert "Sales" in page.extract_text()
  assert result.metadata["outcome"] == "loaded"
  assert result.metadata["pages"] == [4] and result.metadata["document_pages"] == 5
  assert (result.metadata["values"], result.metadata["boxed"]) == (3, 3)
  # Each value's place is where the locator, run here on the same file, puts it.
  (tmp_path / "report.pdf").write_bytes(REPORT)
  lines = READING["statements"][0]["pages"][0]["lines"]
  found = locate(
    tmp_path / "report.pdf", 4, [(line["label"], line["values"]) for line in lines]
  )
  holon = dict(tools.calls)["ingest-report"]["holon"]
  assert len(found.boxes) == 3
  assert all(
    f"report-2024.pdf#{fragment(4, box)}" in holon for box in found.boxes.values()
  )
