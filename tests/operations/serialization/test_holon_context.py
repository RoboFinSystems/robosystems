"""A holon is read from its own text: every context it uses is in the file.

The sample holon in ``examples/`` is what the platform writes, so it stands for
every report the platform stores itself. The other cases are the same file with
a context it does not carry.
"""

from __future__ import annotations

import http.server
import json
import threading
from pathlib import Path
from typing import Any

import pytest
from xbrlkit.deserialize import from_holon_report

from robosystems.operations.roboledger.report_work import (
  HolonContextError,
  ReportImportRefusedError,
  read_holon,
  require_inline_context,
)
from robosystems.operations.serialization.rdf.databook import (
  serialize_holon_to_databook,
)
from robosystems.operations.serialization.rdf.workbook import (
  serialize_holon_to_workbook,
)

_SAMPLE = (
  Path(__file__).resolve().parents[3]
  / "examples/roboledger_demo/sample_output/roboledger-demo.holon.jsonld"
)
_ELSEWHERE = "https://context.invalid/terms"


def _sample() -> dict[str, Any]:
  return json.loads(_SAMPLE.read_text(encoding="utf-8"))


def _with_context(context: Any) -> str:
  return json.dumps({**_sample(), "@context": context})


def _not_carried(address: str = _ELSEWHERE) -> dict[str, str]:
  """The sample holon, each way a context can be named without being carried."""
  sample = _sample()
  inline = sample["@context"]
  first_graph = sample["@graph"][0]
  node = {**first_graph["@graph"][0], "@context": address}
  nested = {
    **sample,
    "@graph": [
      {**first_graph, "@graph": [node, *first_graph["@graph"][1:]]},
      *sample["@graph"][1:],
    ],
  }
  return {
    "by address": _with_context(address),
    "an address beside the inline one": _with_context([address, inline]),
    "the inline one, then an address": _with_context([inline, address]),
    "on a node inside a graph": json.dumps(nested),
    "imported into the inline one": _with_context({**inline, "@import": address}),
    "scoped to one term": _with_context(
      {**inline, "scoped": {"@id": "urn:scoped", "@context": address}}
    ),
    "under an escaped key": _with_context(inline)
    .replace('"@context"', '"\\u0040context"', 1)
    .replace(json.dumps(inline), json.dumps(address), 1),
  }


@pytest.mark.unit
@pytest.mark.parametrize("case", sorted(_not_carried()))
def test_a_context_the_file_does_not_carry_is_refused(case: str) -> None:
  with pytest.raises(HolonContextError):
    require_inline_context(_not_carried()[case])


@pytest.mark.unit
def test_what_is_not_json_is_refused() -> None:
  with pytest.raises(HolonContextError):
    require_inline_context("not json at all")


@pytest.mark.unit
def test_a_holon_that_carries_its_context_passes() -> None:
  sample = _sample()
  require_inline_context(_SAMPLE.read_text(encoding="utf-8"))
  # A list of inline objects, or none at all, is still the file's own text.
  require_inline_context(_with_context([sample["@context"], {"extra": "urn:extra"}]))
  require_inline_context(_with_context([None, sample["@context"]]))
  require_inline_context(json.dumps({"@context": None, "@graph": []}))


@pytest.mark.unit
def test_the_import_door_reads_the_sample_and_refuses_the_rest() -> None:
  model = read_holon(_SAMPLE.read_text(encoding="utf-8"))
  assert model.facts
  for case, text in _not_carried().items():
    with pytest.raises(ReportImportRefusedError) as refused:
      read_holon(text)
    assert refused.value.problems[0]["code"] == "unreadable", case


class _Counting(http.server.BaseHTTPRequestHandler):
  seen: list[str] = []

  def do_GET(self) -> None:
    type(self).seen.append(self.path)
    body = b'{"@context": {}}'
    self.send_response(200)
    self.send_header("Content-Type", "application/ld+json")
    self.send_header("Content-Length", str(len(body)))
    self.end_headers()
    self.wfile.write(body)

  def log_message(self, format: str, *args: Any) -> None:
    pass


@pytest.fixture
def listener():
  """A server on this machine that records every request it is sent."""
  _Counting.seen = []
  server = http.server.HTTPServer(("127.0.0.1", 0), _Counting)
  thread = threading.Thread(target=server.serve_forever, daemon=True)
  thread.start()
  try:
    yield f"http://127.0.0.1:{server.server_address[1]}/terms", _Counting.seen
  finally:
    server.shutdown()
    server.server_close()
    thread.join(timeout=5)


@pytest.mark.unit
@pytest.mark.parametrize(
  "write",
  [
    lambda holon: serialize_holon_to_databook(holon, holon_filename="r.holon.jsonld"),
    lambda holon: serialize_holon_to_workbook(holon, holon_filename="r.holon.jsonld"),
  ],
  ids=["databook", "workbook"],
)
def test_writing_from_a_stored_holon_never_asks_anyone_for_its_context(
  write, listener
) -> None:
  address, seen = listener
  for case, text in _not_carried(address).items():
    with pytest.raises(HolonContextError):
      write(text)
    assert seen == [], case
  # The platform's own holon is still written, and still asks nobody.
  assert write(_SAMPLE.read_text(encoding="utf-8"))
  assert seen == []


@pytest.mark.unit
def test_the_import_door_never_asks_anyone_for_a_context(listener) -> None:
  address, seen = listener
  for case, text in _not_carried(address).items():
    with pytest.raises(ReportImportRefusedError):
      read_holon(text)
    assert seen == [], case
  assert read_holon(_SAMPLE.read_text(encoding="utf-8")).facts
  assert seen == []


@pytest.mark.unit
def test_the_json_reader_asks_nobody_whatever_a_context_names(listener) -> None:
  """Why a view that reads a stored holon with this reader needs no check of its own."""
  address, seen = listener
  for case, text in _not_carried(address).items():
    model, _gaps = from_holon_report(text)
    assert model.facts, case
    assert seen == [], case
