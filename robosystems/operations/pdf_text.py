"""A stored or uploaded file, read for `document_service`: the one place such
a file is parsed. Most reads are of a stored PDF; one is of an uploaded table
file's footer.

Runs as its own process (``python -I pdf_text.py <request>``): the request as
JSON in argv and the answer on stdout. The file is on stdin, or at the
request's ``path`` for a caller that holds it on disk. It imports nothing from
robosystems, so it runs without the application on its path.

The request's ``read`` names what is wanted:

- ``text`` (the default): pages of text for search and for a reader of the
  file, from ``first_page``.
- ``count``: how many pages the file has, and nothing else.
- ``layer``: the text layer of the ``pages`` named, as the page prints it.
  With ``leave_large``, a page past the decoded size is left unread (its text
  is null) and the rest are read.
- ``subset``: the ``pages`` named as a PDF of their own, written as bytes.
- ``places``: where on its page each printed value sits. The tables to find
  are JSON on stdin, and the file is at ``path``.
- ``footer``: a Parquet file's row count and top-level column names, from the
  footer bytes on stdin. No list in the footer may be longer than
  ``max_entries``, and the file may have no more than ``max_columns`` columns,
  counted as its leaf columns, as its top-level names and as the fields of
  its schema that hold no other field.

Every PDF read but ``text`` counts the pages before it reads any, so a page past
the file's end is refused with nothing read, and measures each page before it
reads it, so a page past the decoded size is refused unread: exit `REFUSED`,
with the reason as JSON.
"""

from __future__ import annotations

import io
import json
import logging
import os
import resource
import signal
import sys
import threading
import time
import warnings
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, BinaryIO, TextIO

UNREADABLE = 3
REFUSED = 4
OUT_OF_MEMORY = 5
NOT_LOADED = 6

_MEMORY_CHECK_SECONDS = 0.01
# Resident memory is reported in bytes on macOS and in kilobytes elsewhere.
_RSS_UNIT = 1 if sys.platform == "darwin" else 1024
# The bound `cap_memory` watches where the address-space limit is not enforced.
_memory_bound: int | None = None


class Refused(Exception):
  """The file is past a bound the request states; ``detail`` says which."""

  def __init__(self, reason: str, **detail: Any) -> None:
    super().__init__(reason)
    self.detail = {"refused": reason, **detail}


class NotLoaded(Exception):
  """The library that reads the file could not be loaded, which says nothing
  of the file."""


def cap_memory(memory_bytes: int) -> None:
  """Bound this process's memory. Linux enforces the address-space limit;
  elsewhere a thread ends the process once it holds more than its bound, and
  `serve` refuses an answer that took more. A read ended at its bound leaves
  no core file."""
  global _memory_bound
  for limit, value in ((resource.RLIMIT_CORE, 0), (resource.RLIMIT_AS, memory_bytes)):
    try:
      resource.setrlimit(limit, (value, value))
    except ValueError, OSError:
      pass
  if sys.platform == "linux":
    return
  _memory_bound = memory_bytes

  def watch() -> None:
    while True:
      if past_memory():
        os._exit(OUT_OF_MEMORY)
      time.sleep(_MEMORY_CHECK_SECONDS)

  threading.Thread(target=watch, daemon=True).start()


def past_memory() -> bool:
  """Whether this process has held more memory than the bound it watches."""
  if _memory_bound is None:
    return False
  held = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * _RSS_UNIT
  return held > _memory_bound


def end_after(seconds: float) -> None:
  """End this process at its time limit even if nothing is left to stop it."""
  signal.alarm(int(seconds) + 2)


def lower_priority() -> None:
  """Yield the CPU to the process that started this one."""
  try:
    os.nice(10)
  except OSError:
    pass


@contextmanager
def decode_limits(stream: int) -> Iterator[None]:
  from pypdf import apply_configuration

  with apply_configuration(
    zlib_maximum_output_length=stream,
    lzw_maximum_output_length=stream,
    run_length_maximum_output_length=stream,
    brotli_maximum_output_length=stream,
    jbig2_maximum_output_length=stream,
    array_based_stream_maximum_output_length=stream,
    image_maximum_buffer_size=stream,
    stream_decoding_work_maximum_length=4 * stream,
  ):
    yield


def read_pages(data: bytes, request: dict[str, Any]) -> dict[str, Any]:
  from pypdf import PdfReader

  with decode_limits(request["stream_bytes"]):
    reader = PdfReader(io.BytesIO(data))
    page_count = len(reader.pages)
    first = request["first_page"]
    last = min(page_count, first + request["max_pages"] - 1)
    budget = request["chars_per_read"]
    pages: list[tuple[int, str]] = []
    for number in range(first, last + 1):
      if budget <= 0:
        break
      text = reader.pages[number - 1].extract_text() or ""
      text = text[: min(request["chars_per_page"], budget)]
      budget -= len(text)
      pages.append((number, text))
  return {"page_count": page_count, "pages": pages}


def counted(reader: Any, pages: list[int]) -> int:
  """The file's page count, once every page asked for is known to be in the
  file. Nothing of a page is read before this."""
  page_count = len(reader.pages)
  past_end = [number for number in pages if not 1 <= number <= page_count]
  if past_end:
    raise Refused("past_end", page_count=page_count, pages=past_end)
  return page_count


def measure(reader: Any, number: int, request: dict[str, Any]) -> None:
  """Refuse a page whose content is past the decoded size, before it is read.
  A stream that cannot be decoded here is left to the read itself, which is
  held to its memory and its time."""
  from pypdf.errors import LimitReachedError, PyPdfError
  from pypdf.filters import decode_stream_data
  from pypdf.generic import StreamObject

  contents = reader.pages[number - 1].get("/Contents")
  contents = contents.get_object() if contents is not None else None
  decoded = 0
  for part in contents if isinstance(contents, list) else [contents]:
    stream = part.get_object() if part is not None else None
    if not isinstance(stream, StreamObject):
      continue
    try:
      data = decode_stream_data(stream) if "/Filter" in stream else stream.get_data()
    except LimitReachedError as exc:
      raise Refused("size", page=number) from exc
    except NotImplementedError, PyPdfError:
      continue
    decoded += len(data)
    if decoded > request["stream_bytes"]:
      raise Refused("size", page=number)


def same_count(document: Any, page_count: int) -> None:
  if len(document) != page_count:
    raise ValueError("the file's pages do not count the same twice")


def count_pages(data: bytes, request: dict[str, Any]) -> dict[str, Any]:
  from pypdf import PdfReader

  with decode_limits(request["stream_bytes"]):
    return {"page_count": counted(PdfReader(io.BytesIO(data)), [])}


def read_layer(data: bytes, request: dict[str, Any]) -> dict[str, Any]:
  import pypdfium2
  from pypdf import PdfReader

  with decode_limits(request["stream_bytes"]):
    reader = PdfReader(io.BytesIO(data))
    page_count = counted(reader, request["pages"])
    document = pypdfium2.PdfDocument(data)
    try:
      same_count(document, page_count)
      budget = request["chars_per_read"]
      pages: list[tuple[int, str | None]] = []
      for number in request["pages"]:
        if budget <= 0:
          break
        try:
          measure(reader, number, request)
        except Refused:
          if not request.get("leave_large"):
            raise
          pages.append((number, None))
          continue
        page = document[number - 1]
        textpage = page.get_textpage()
        try:
          text = textpage.get_text_range()
        finally:
          textpage.close()
          page.close()
        text = text[: min(request["chars_per_page"], budget)]
        budget -= len(text)
        pages.append((number, text))
    finally:
      document.close()
  return {"page_count": page_count, "pages": pages}


def cut_pages(data: bytes, request: dict[str, Any]) -> bytes:
  from pypdf import PdfReader, PdfWriter

  with decode_limits(request["stream_bytes"]):
    reader = PdfReader(io.BytesIO(data))
    counted(reader, request["pages"])
    writer = PdfWriter()
    for number in request["pages"]:
      measure(reader, number, request)
      writer.add_page(reader.pages[number - 1])
    buffer = io.BytesIO()
    writer.write(buffer)
  if buffer.tell() > request["file_bytes"]:
    raise Refused("file_size")
  return buffer.getvalue()


def find_places(
  data: bytes, request: dict[str, Any], tables: list[Any]
) -> dict[str, Any]:
  import pypdfium2
  from pypdf import PdfReader
  from xbrlkit.locate import locate

  pages = sorted({page for page, _rows in tables})
  with decode_limits(request["stream_bytes"]):
    reader = PdfReader(io.BytesIO(data))
    page_count = counted(reader, pages)
    for number in pages:
      measure(reader, number, request)
  document = pypdfium2.PdfDocument(data)
  try:
    same_count(document, page_count)
  finally:
    document.close()
  found = []
  for page, rows in tables:
    located = locate(request["path"], page, [(label, values) for label, values in rows])
    found.append(
      {
        "boxes": [[*cell, *box] for cell, box in located.boxes.items()],
        "unplaced": [[*cell, why] for cell, why in located.unplaced.items()],
      }
    )
  return {"page_count": page_count, "tables": found}


def read_footer(data: bytes, request: dict[str, Any]) -> dict[str, Any]:
  # One thread and the system allocator: the defaults reserve more address
  # space at import than this process is given.
  os.environ.update(
    OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1", ARROW_DEFAULT_MEMORY_POOL="system"
  )
  # A footer is read without the array library: pyarrow loads it when it is
  # there, and its numeric backend reserves memory this read has no use for.
  sys.modules.setdefault("numpy", None)  # pyright: ignore[reportArgumentType]
  try:
    import pyarrow.parquet as pq
  except ImportError as exc:
    raise NotLoaded(str(exc)) from exc

  try:
    metadata = pq.ParquetFile(
      io.BytesIO(data),
      thrift_container_size_limit=request["max_entries"],
      thrift_string_size_limit=len(data),
    ).metadata
  except OSError as exc:
    if "bad_alloc" in str(exc):
      raise MemoryError(str(exc)) from exc
    if "size limit" in str(exc):
      raise Refused("entries") from exc
    raise
  if metadata.num_columns > request["max_columns"]:
    raise Refused("columns", columns=metadata.num_columns)
  # Top-level names, as staging sees them: a list column is one name here and
  # several leaf paths in the Parquet schema.
  schema = metadata.schema.to_arrow_schema()
  names = list(schema.names)
  columns = max(len(names), innermost_fields(schema))
  if columns > request["max_columns"]:
    raise Refused("columns", columns=columns)
  return {"rows": metadata.num_rows, "columns": names}


def innermost_fields(schema: Any) -> int:
  """How many fields of the schema hold no other field: its leaf columns, and
  any group with nothing in it."""
  count = 0
  pending = [schema.field(i).type for i in range(len(schema.names))]
  while pending:
    kind = pending.pop()
    if kind.num_fields == 0:
      count += 1
    pending.extend(kind.field(i).type for i in range(kind.num_fields))
  return count


def answer(request: dict[str, Any], stdin: BinaryIO) -> dict[str, Any] | bytes:
  read = request.get("read", "text")
  path = request.get("path")
  if read == "places":
    tables = json.loads(stdin.read())
    return find_places(Path(request["path"]).read_bytes(), request, tables)
  data = Path(path).read_bytes() if path else stdin.read()
  if read == "text":
    return read_pages(data, request)
  if read == "count":
    return count_pages(data, request)
  if read == "layer":
    return read_layer(data, request)
  if read == "subset":
    return cut_pages(data, request)
  if read == "footer":
    return read_footer(data, request)
  raise ValueError(f"no such read: {read}")


def serve(request: dict[str, Any], stdin: BinaryIO, stdout: TextIO) -> int:
  # A malformed file fails in many ways (a bad xref, a cyclic object, a stream
  # past its limit); every one means the file is unreadable.
  try:
    result = answer(request, stdin)
  except Refused as refusal:
    json.dump(refusal.detail, stdout)
    return REFUSED
  except NotLoaded as exc:
    sys.stderr.write(repr(exc)[:500])
    return NOT_LOADED
  except MemoryError as exc:
    sys.stderr.write(repr(exc)[:500])
    return OUT_OF_MEMORY
  except Exception as exc:
    sys.stderr.write(repr(exc)[:500])
    return UNREADABLE
  if past_memory():
    return OUT_OF_MEMORY
  if isinstance(result, bytes):
    stdout.flush()
    stdout.buffer.write(result)
  else:
    json.dump(result, stdout)
  return 0


if __name__ == "__main__":
  logging.disable(logging.CRITICAL)
  warnings.simplefilter("ignore")
  _request = json.loads(sys.argv[1])
  cap_memory(_request["memory_bytes"])
  end_after(_request["seconds"])
  lower_priority()
  sys.exit(serve(_request, sys.stdin.buffer, sys.stdout))
