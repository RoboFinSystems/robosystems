"""A table file's schema is read within limits: its footer is parsed in the
stored-file reader's own process, a footer that declares more than a table
file may carry is refused before the file is staged, a table at the limit
still reads, and a read that has to wait holds up nothing else."""

from __future__ import annotations

import asyncio
import io
import json
import subprocess
import sys
import threading
import time
from collections import Counter
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi import HTTPException

from robosystems.config.constants import (
  DOCUMENT_READ_MEMORY_MARGIN_MB,
  DOCUMENT_READ_MEMORY_MB,
  DOCUMENT_READ_TIMEOUT_SECONDS,
  TABLE_FOOTER_READ_MEMORY_MB,
)
from robosystems.middleware import operations
from robosystems.operations import document_service
from robosystems.operations.document_service import _READ_SLOTS
from robosystems.operations.graph import subgraph_import
from robosystems.operations.graph.commands import ingest_file as module
from robosystems.operations.graph.commands.ingest_file import _measure_row_count
from tests.operations.graph.commands.test_ingest_file_row_count import (
  _cmd_mocks,
  _RangeS3,
  _run,
)
from tests.operations.test_document_files import _FULL, _cgroup
from tests.parquet_files import footer_only

pytestmark = pytest.mark.unit

_MiB = 1024 * 1024
_REPOSITORY = Path(__file__).resolve().parents[4]
GRAPH = "kg1234567890abcdef_scratch"

# The row count of the file named in argv, measured in a process of its own
# that ends itself if the read makes it grow past the bytes given.
_COUNT_IN_A_PROCESS = """
import io, json, os, resource, sys, threading, time
from robosystems.operations.graph.commands import ingest_file

data = open(sys.argv[1], "rb").read()
unit = 1 if sys.platform == "darwin" else 1024
start = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * unit


def watch():
  while True:
    if resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * unit - start > int(sys.argv[2]):
      os._exit(99)
    time.sleep(0.01)


class S3:
  def get_object(self, Bucket, Key, Range):
    first, last = (int(part) for part in Range.removeprefix("bytes=").split("-"))
    return {"Body": io.BytesIO(data[first : last + 1])}


threading.Thread(target=watch, daemon=True).start()
began = time.monotonic()
try:
  outcome = {
    "counted": ingest_file._measure_row_count(S3(), "bucket", "t.parquet", len(data))
  }
except Exception as refusal:
  outcome = {"refused": type(refusal).__name__, "message": str(refusal)}
grew = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * unit - start
print(json.dumps({**outcome, "seconds": time.monotonic() - began, "grew": grew}))
"""


def _table(columns: int, rows: int = 3) -> bytes:
  table = pa.table({f"c{i}": list(range(rows)) for i in range(columns)})
  buffer = io.BytesIO()
  pq.write_table(table, buffer)
  return buffer.getvalue()


def _long_table(rows: int) -> bytes:
  table = pa.table({f"c{i}": list(range(rows)) for i in range(60)})
  buffer = io.BytesIO()
  pq.write_table(table, buffer, row_group_size=50)
  return buffer.getvalue()


@pytest.fixture(autouse=True)
def a_process_of_its_own(tmp_path, monkeypatch):
  """No memory limit to read, and the pools as a fresh process has them."""
  monkeypatch.setattr(document_service, "_CGROUP", tmp_path / "no-cgroup")
  monkeypatch.setattr(document_service, "_table_footers_running", 0, raising=False)
  monkeypatch.setattr(operations, "_runner_limiter", None)


@pytest.mark.parametrize(
  ("file", "said"),
  [
    (footer_only(columns=5_000), "has 5,000 columns"),
    (footer_only(columns=300_000), "list of more than"),
    (footer_only(columns=450_000), "footer is at most"),
    (footer_only(columns=550, row_groups=600), "MB of memory"),
  ],
  ids=["columns", "entries in a list", "footer size", "column chunks"],
)
def test_a_footer_past_a_limit_is_refused_within_the_reads_bounds(tmp_path, file, said):
  path = tmp_path / "t.parquet"
  path.write_bytes(file)

  done = subprocess.run(
    [sys.executable, "-c", _COUNT_IN_A_PROCESS, str(path), str(256 * _MiB)],
    cwd=_REPOSITORY,
    capture_output=True,
    text=True,
    timeout=120,
    check=False,
  )

  assert done.returncode == 0, "the read outgrew the memory it was given"
  result = json.loads(done.stdout.splitlines()[-1])
  assert result.get("refused") == "_OutsideLimits", result
  assert said in result["message"]
  assert result["seconds"] < DOCUMENT_READ_TIMEOUT_SECONDS
  assert result["grew"] < 64 * _MiB


@pytest.mark.parametrize(
  "opener", ["pyarrow.parquet.read_metadata", "pyarrow.parquet.ParquetFile"]
)
def test_the_footer_is_parsed_only_in_the_readers_own_process(opener):
  data = _table(columns=24, rows=1_234)

  with patch(opener, side_effect=AssertionError("parsed in the calling process")):
    counted = _measure_row_count(_RangeS3(data), "bucket", "t.parquet", len(data))

  assert counted == 1_234


def test_a_table_at_the_column_limit_still_reads_and_one_past_it_does_not():
  from robosystems.config.constants import MAX_COLUMNS_PER_FILE
  from robosystems.operations.graph.commands.ingest_file import _OutsideLimits

  widest = _table(columns=MAX_COLUMNS_PER_FILE)
  wider = _table(columns=MAX_COLUMNS_PER_FILE + 1)

  assert _measure_row_count(_RangeS3(widest), "bucket", "t.parquet", len(widest)) == 3
  with pytest.raises(_OutsideLimits, match=f"at most {MAX_COLUMNS_PER_FILE:,}"):
    _measure_row_count(_RangeS3(wider), "bucket", "t.parquet", len(wider))


def test_the_column_limit_counts_names_that_hold_no_column():
  from robosystems.operations.graph.commands.ingest_file import _OutsideLimits

  data = footer_only(columns=900, empty_groups=9_000)

  with pytest.raises(_OutsideLimits, match="has 9,900 columns"):
    _measure_row_count(_RangeS3(data), "bucket", "t.parquet", len(data))


def test_a_long_table_of_many_row_groups_still_reads():
  data = _long_table(rows=20_000)

  assert pq.read_metadata(io.BytesIO(data)).num_row_groups == 400
  assert _measure_row_count(_RangeS3(data), "bucket", "t.parquet", len(data)) == 20_000


def test_an_ordinary_footer_just_under_the_size_limit_still_reads():
  from robosystems.config.constants import MAX_FOOTER_MB

  data = _long_table(rows=31_500)

  footer = int.from_bytes(data[-8:-4], "little")
  assert 0.95 * MAX_FOOTER_MB * _MiB < footer < MAX_FOOTER_MB * _MiB
  assert _measure_row_count(_RangeS3(data), "bucket", "t.parquet", len(data)) == 31_500


@pytest.mark.parametrize(
  ("file", "said"),
  [
    (lambda: _long_table(rows=40_000), "footer is at most"),
    (lambda: footer_only(columns=1, row_groups=10_001), "list of more than"),
  ],
  ids=["footer size", "entries in a list"],
)
def test_a_refusal_for_the_footers_shape_says_how_to_write_the_file(file, said):
  from robosystems.operations.graph.commands.ingest_file import _OutsideLimits

  data = file()

  with pytest.raises(_OutsideLimits, match="larger row groups") as refused:
    _measure_row_count(_RangeS3(data), "bucket", "t.parquet", len(data))
  assert said in str(refused.value)


def test_a_footer_read_is_held_to_its_time():
  from robosystems.operations.graph.commands.ingest_file import _OutsideLimits

  data = _table(columns=3)

  with (
    patch.object(document_service, "DOCUMENT_READ_TIMEOUT_SECONDS", 0.001),
    pytest.raises(_OutsideLimits, match="took longer to read"),
  ):
    _measure_row_count(_RangeS3(data), "bucket", "t.parquet", len(data))


NOT_PARQUET = {
  "no trailer": b"rows,as,text\n" * 400,
  "a footer that is not one": b"PAR1"
  + b"\x00" * 400
  + (400).to_bytes(4, "little")
  + b"PAR1",
  "a footer longer than the file": b"x" * 100 + (10**6).to_bytes(4, "little") + b"PAR1",
}


@pytest.mark.parametrize("data", list(NOT_PARQUET.values()), ids=list(NOT_PARQUET))
def test_bytes_that_are_not_parquet_are_refused_not_counted_by_estimate(data):
  from robosystems.operations.graph.commands.ingest_file import _NotParquet

  with pytest.raises(_NotParquet):
    _measure_row_count(_RangeS3(data), "bucket", "t.parquet", len(data))


# ── Every caller ───────────────────────────────────────────────────────────


class _Uploads:
  """``ingest-file`` for one uploaded file, as often as asked: how each call
  ends, and whether any of them staged the file."""

  def __init__(self, data: bytes) -> None:
    self._data = data
    self._stack = ExitStack()
    self._staging = AsyncMock(return_value={"status": "success"})

  def __enter__(self) -> _Uploads:
    s3, files, s3_patch, graph, storage = _cmd_mocks("parquet", len(self._data))
    s3.s3_client.get_object.side_effect = _RangeS3(self._data).get_object
    self._file = self._stack.enter_context(files).return_value
    for each in (s3_patch, graph, storage):
      self._stack.enter_context(each)
    self._stack.enter_context(
      patch(
        "robosystems.operations.graph.engine.direct_staging.stage_file_directly",
        self._staging,
      )
    )
    return self

  def __exit__(self, *exc) -> None:
    self._stack.close()

  async def ingest(self) -> str:
    try:
      await _run()
      return "accepted"
    except HTTPException as refusal:
      return f"{refusal.status_code}: {refusal.detail}"

  @property
  def staged(self) -> bool:
    return self._staging.await_count > 0 or self._file.upload_status == "uploaded"


async def _ingest_file(data: bytes) -> tuple[str, bool]:
  with _Uploads(data) as uploads:
    return await uploads.ingest(), uploads.staged


async def _run_import(data: bytes) -> tuple[dict, MagicMock]:
  """One table's file through the subgraph import, which the REST operation
  and the MCP tool both run: its result, and the Graph API client it used."""
  client = MagicMock()
  client.get_schema = AsyncMock(return_value=[{"name": "Person", "type": "NODE"}])
  client.create_table = AsyncMock(return_value={"status": "completed"})
  client.materialize_table = AsyncMock(return_value={"rows_ingested": 3})
  client.delete_table = AsyncMock(return_value={})
  client.close = AsyncMock()
  lock = MagicMock(release=AsyncMock(return_value=True), aclose=AsyncMock())
  s3 = MagicMock()
  s3.object_exists.return_value = True
  s3.s3_client.head_object.return_value = {"ContentLength": len(data)}
  s3.s3_client.get_object.side_effect = _RangeS3(data).get_object
  with (
    patch(
      "robosystems.graph_api.client.factory.GraphClientFactory.create_client",
      AsyncMock(return_value=client),
    ),
    patch("robosystems.operations.aws.s3.S3Client", return_value=s3),
    patch.object(
      subgraph_import,
      "_open_import",
      AsyncMock(return_value=(lock, 10_000 * _MiB, "ladybug-standard")),
    ),
  ):
    result = await subgraph_import.run_import(
      graph_id=GRAPH,
      user_id="user_1",
      import_id="0b9a4a52-0c5e-4d3a-9a57-1f0e3c1f6f10",
      tables=["Person"],
    )
  return result, client


async def _import_into_subgraph(data: bytes) -> tuple[str, bool]:
  result, client = await _run_import(data)
  (table,) = result["tables"]
  outcome = "accepted" if table["status"] == "imported" else table["message"]
  return outcome, client.create_table.await_count > 0


CALLERS = {"ingest-file": _ingest_file, "subgraph import": _import_into_subgraph}


@pytest.mark.parametrize("caller", list(CALLERS.values()), ids=list(CALLERS))
async def test_every_caller_refuses_a_file_past_the_limits_before_it_is_staged(caller):
  outcome, staged = await caller(footer_only(columns=5_000))

  assert "has 5,000 columns; a table file has at most 1,000" in outcome
  assert not staged


@pytest.mark.parametrize("caller", list(CALLERS.values()), ids=list(CALLERS))
@pytest.mark.parametrize("data", list(NOT_PARQUET.values()), ids=list(NOT_PARQUET))
async def test_every_caller_refuses_bytes_that_are_not_parquet_before_staging(
  caller, data
):
  outcome, staged = await caller(data)

  assert "not a Parquet file that can be read" in outcome
  assert not staged


@pytest.mark.parametrize("caller", list(CALLERS.values()), ids=list(CALLERS))
async def test_every_caller_takes_a_table_at_the_column_limit(caller):
  from robosystems.config.constants import MAX_COLUMNS_PER_FILE

  outcome, staged = await caller(_table(columns=MAX_COLUMNS_PER_FILE))

  assert outcome == "accepted"
  assert staged


async def test_ingest_file_answers_each_refusal_with_its_own_status():
  wide, _ = await _ingest_file(footer_only(columns=5_000))
  text, _ = await _ingest_file(NOT_PARQUET["no trailer"])

  assert wide.startswith("413: file.parquet is outside the limits for a table file.")
  assert text.startswith("400: file.parquet is not a Parquet file that can be read")


def test_the_import_does_not_read_a_file_over_the_size_limit():
  s3 = MagicMock()
  s3.head_object.return_value = {"ContentLength": 101 * _MiB}

  assert subgraph_import._file_facts(s3, "bucket", "key", 1_000) == (
    101 * _MiB,
    None,
    None,
  )
  s3.get_object.assert_not_called()


# ── A read that has to wait ────────────────────────────────────────────────


async def test_an_upload_is_not_held_by_reads_of_stored_pdfs():
  began = time.monotonic()
  with _READ_SLOTS.take("kg123"), _READ_SLOTS.take("kg456"):
    outcome, staged = await _ingest_file(_table(columns=3))

  assert (outcome, staged) == ("accepted", True)
  assert time.monotonic() - began < 5


async def test_uploads_waiting_for_a_footer_read_hold_up_no_other_work(monkeypatch):
  monkeypatch.setattr(document_service, "TABLE_FOOTER_WAIT_SECONDS", 1, raising=False)
  release = threading.Event()

  def held(*args):
    release.wait(30)
    return 3

  monkeypatch.setattr(module, "_measure_row_count", held)

  with _Uploads(_table(columns=3)) as uploads:
    waiting = [asyncio.ensure_future(uploads.ingest()) for _ in range(15)]
    await asyncio.sleep(0.3)
    began = time.monotonic()
    try:
      answer = await asyncio.wait_for(operations.run_off_loop(lambda: 1), 5)
      waited = time.monotonic() - began
      turned_away = [upload for upload in waiting if upload.done()]
      early = [upload.result() for upload in turned_away]
      await asyncio.sleep(1)
      turned_away = [upload for upload in waiting if upload.done()]
    finally:
      release.set()
    outcomes = await asyncio.gather(*waiting)

  assert (answer, early) == (1, [])
  assert waited < 0.5
  # Those with no place in the pool were told to retry while the others ran.
  assert len(turned_away) == 11
  assert Counter(outcome[:3] for outcome in outcomes) == {"acc": 4, "503": 11}


async def test_no_footer_read_starts_without_memory_to_spare(tmp_path, monkeypatch):
  monkeypatch.setattr(
    document_service, "_CGROUP", _cgroup(tmp_path / "cg", _FULL["cgroup v2"])
  )
  monkeypatch.setattr(document_service, "TABLE_FOOTER_WAIT_SECONDS", 0.3)

  with patch.object(document_service.subprocess, "run") as spawn:
    outcome, staged = await _ingest_file(_table(columns=3))

  assert outcome.startswith("503:") and not staged
  assert not spawn.called


def test_a_footer_read_is_given_its_own_memory():
  data = _table(columns=3)

  with patch.object(document_service.subprocess, "run", wraps=subprocess.run) as spawn:
    _measure_row_count(_RangeS3(data), "bucket", "t.parquet", len(data))

  request = json.loads(spawn.call_args.args[0][-1])
  assert request["memory_bytes"] == TABLE_FOOTER_READ_MEMORY_MB * 1024 * 1024


@pytest.mark.parametrize(("short_by", "room"), [(0, True), (1, False)])
def test_room_for_a_read_counts_each_kind_at_its_own_memory(
  monkeypatch, short_by, room
):
  needed = (
    (
      DOCUMENT_READ_MEMORY_MB
      + 2 * TABLE_FOOTER_READ_MEMORY_MB
      + DOCUMENT_READ_MEMORY_MARGIN_MB
    )
    * 1024
    * 1024
  )
  monkeypatch.setattr(document_service, "_memory_to_spare", lambda: needed - short_by)

  assert document_service._has_room_for(1, 2) is room


async def test_a_library_that_did_not_load_says_to_try_again_and_nothing_of_the_file(
  monkeypatch, tmp_path
):
  reader = tmp_path / "reader.py"
  source = Path(document_service._PDF_TEXT_READER).read_text()
  reader.write_text(
    source.replace(
      "import pyarrow.parquet as pq", "raise ImportError('failed to map segment')"
    )
  )
  monkeypatch.setattr(document_service, "_PDF_TEXT_READER", reader)

  outcome, staged = await _ingest_file(_table(columns=3))

  assert outcome.startswith("503:") and not staged


async def test_a_table_the_import_could_not_read_just_then_is_left_for_the_next_call(
  tmp_path, monkeypatch
):
  monkeypatch.setattr(
    document_service, "_CGROUP", _cgroup(tmp_path / "cg", _FULL["cgroup v2"])
  )
  monkeypatch.setattr(document_service, "TABLE_FOOTER_WAIT_SECONDS", 0.3)

  result, client = await _run_import(_table(columns=3))

  assert (result["tables"], result["remaining"], result["done"]) == (
    [],
    ["Person"],
    False,
  )
  client.create_table.assert_not_awaited()
