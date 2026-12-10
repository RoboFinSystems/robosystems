"""Where a received report's file comes from: an upload, or a published filing."""

from __future__ import annotations

import gzip
import io
import json
from unittest.mock import MagicMock, patch

import pytest

from robosystems.models.api.extensions.investor import (
  CreateReportUploadRequest,
  FilingSelector,
)
from robosystems.operations.roboinvestor.commands import report_sources
from robosystems.operations.roboinvestor.commands.report_sources import (
  ReportSourceError,
  ReportSourceNotFoundError,
  begin_report_upload,
  published_filing_holon,
  read_report_upload,
)

GRAPH = "kg0123456789abcdef"
_S3 = "robosystems.operations.roboinvestor.commands.report_sources.S3Client"


def _begin(**body) -> object:
  with patch.object(report_sources, "presign_upload", return_value="https://put") as p:
    out = begin_report_upload(
      MagicMock(), CreateReportUploadRequest(**body), "usr_1", GRAPH
    )
  return out, p


def test_an_upload_is_signed_for_one_key_and_one_type():
  out, presign = _begin(file_name="khc.holon.jsonld.gz", local_path="/tmp/k.gz")
  key = presign.call_args.args[0]
  assert key == f"documents-incoming/{GRAPH}/{out.upload_id}/khc.holon.jsonld.gz"
  assert presign.call_args.kwargs["content_type"] == "application/gzip"
  assert out.content_type == "application/gzip"
  assert out.upload_command == (
    "curl -fsS -X PUT -H 'Content-Type: application/gzip' "
    "--upload-file /tmp/k.gz https://put"
  )
  plain, presign = _begin(file_name="report.tavi.json")
  assert presign.call_args.kwargs["content_type"] == "application/json"


def test_the_upload_command_is_one_command_whatever_the_names_hold():
  import shlex

  name = "a'; touch pwned; '.holon.jsonld"
  path = "/tmp/it's $(here) `x`/a b.holon.jsonld"
  out, _ = _begin(file_name=name, local_path=path)
  # The shell reads back exactly the arguments given: nothing breaks out.
  assert shlex.split(out.upload_command) == [
    "curl",
    "-fsS",
    "-X",
    "PUT",
    "-H",
    "Content-Type: application/json",
    "--upload-file",
    path,
    "https://put",
  ]
  named, _ = _begin(file_name=name)
  assert shlex.split(named.upload_command)[-2] == name


@pytest.mark.parametrize(
  "name",
  [
    "statement.pdf",
    "report.xlsx",
    "model.json",
    "../x.holon.jsonld",
    ".holon.jsonld",
    "a",
  ],
)
def test_a_name_that_is_not_a_report_files_is_refused(name):
  with pytest.raises(ReportSourceError):
    _begin(file_name=name)


def test_a_file_declared_past_the_limit_is_refused_before_signing():
  with pytest.raises(ReportSourceError, match="larger than 25 MB"):
    _begin(file_name="big.holon.jsonld", file_size_bytes=26 * 1024 * 1024)


def _stored(name: str, data: bytes, keys: list[str] | None = None) -> MagicMock:
  client = MagicMock()
  prefix = f"documents-incoming/{GRAPH}/upl_1/"
  client.iter_object_keys.return_value = (
    keys if keys is not None else [f"{prefix}{name}"]
  )
  client.s3_client.get_object.return_value = {
    "ContentLength": len(data),
    "Body": io.BytesIO(data),
  }
  return client


def test_an_upload_reads_back_as_its_kind_gzipped_or_not():
  text = json.dumps({"@graph": []})
  with patch(_S3, return_value=_stored("r.holon.jsonld", text.encode())):
    kind, read, key = read_report_upload(GRAPH, "upl_1")
  assert (kind, read) == ("holon", text)
  assert key.endswith("/upl_1/r.holon.jsonld")
  with patch(_S3, return_value=_stored("r.tavi.json.gz", gzip.compress(text.encode()))):
    assert read_report_upload(GRAPH, "upl_1")[:2] == ("tavi", text)
  # Gzipped bytes under a plain name are read by what they are.
  with patch(_S3, return_value=_stored("r.jsonld", gzip.compress(text.encode()))):
    assert read_report_upload(GRAPH, "upl_1")[:2] == ("holon", text)


def test_an_upload_that_is_missing_doubled_or_not_text_is_refused():
  with patch(_S3, return_value=_stored("x", b"", keys=[])):
    with pytest.raises(ReportSourceNotFoundError, match="Nothing has been uploaded"):
      read_report_upload(GRAPH, "upl_1")
  two = [f"documents-incoming/{GRAPH}/upl_1/{n}.holon.jsonld" for n in "ab"]
  with patch(_S3, return_value=_stored("x", b"", keys=two)):
    with pytest.raises(ReportSourceError, match="more than one file"):
      read_report_upload(GRAPH, "upl_1")
  with patch(_S3, return_value=_stored("r.holon.jsonld", b"\xff\xfe\x00bad")):
    with pytest.raises(ReportSourceError, match="not a text file"):
      read_report_upload(GRAPH, "upl_1")
  with patch(_S3, return_value=_stored("r.holon.jsonld.gz", b"not gzip at all")):
    with pytest.raises(ReportSourceError, match="not a gzip file"):
      read_report_upload(GRAPH, "upl_1")
  whole = gzip.compress(b'{"@graph": []}' * 200)
  with patch(_S3, return_value=_stored("r.holon.jsonld.gz", whole[: len(whole) // 2])):
    with pytest.raises(ReportSourceError, match="not one complete gzip file"):
      read_report_upload(GRAPH, "upl_1")
  with patch(_S3, return_value=_stored("r.holon.jsonld.gz", whole + b"trailing")):
    with pytest.raises(ReportSourceError, match="not one complete gzip file"):
      read_report_upload(GRAPH, "upl_1")


def test_a_small_file_cannot_unpack_into_a_large_one(monkeypatch):
  monkeypatch.setattr(report_sources, "MAX_HOLON_BYTES", 1000)
  bomb = gzip.compress(b"0" * 50_000)
  assert len(bomb) < 1000
  with patch(_S3, return_value=_stored("r.holon.jsonld.gz", bomb)):
    with pytest.raises(ReportSourceError, match="unpacked"):
      read_report_upload(GRAPH, "upl_1")
  with patch(_S3, return_value=_stored("r.holon.jsonld", b"0" * 2000)):
    with pytest.raises(ReportSourceError, match="larger than"):
      read_report_upload(GRAPH, "upl_1")


def _catalog() -> dict:
  def filing(accession, form, year, date, holon=True, **more):
    return {
      "accession": accession,
      "form": form,
      "fiscal_year": year,
      "filing_date": date,
      "representations": [{"kind": "holon"}] if holon else [],
      **more,
    }

  return {
    "cik": "0000000042",
    "filings": [
      filing("0000000042-26-000009", "10-K", 2026, "2026-02-20", holon=False),
      filing("0000000042-25-000030", "10-Q", 2025, "2025-10-30"),
      filing("0000000042-25-000007", "10-K", 2025, "2025-02-21"),
      filing("0000000007-24-000003", "10-K", 2024, "2024-02-22", cik="0000000007"),
    ],
  }


def _public(catalog: dict | None, holon: str | None = "HOLON") -> MagicMock:
  client = MagicMock()

  def read(bucket: str, key: str) -> str | None:
    if key.startswith("companies/"):
      return json.dumps(catalog) if catalog else None
    if key.endswith("manifest.json"):
      return json.dumps({"representations": [{"kind": "holon", "bytes": 10}]})
    return holon

  client.read_string.side_effect = read
  return client


def test_a_filing_is_found_by_ticker_year_and_accession():
  with patch(_S3, return_value=_public(_catalog())) as s3:
    # The latest annual report that is published: 2026's has no holon yet.
    text, which = published_filing_holon(FilingSelector(ticker="bolt"))
    assert (text, which["accession"], which["ticker"]) == (
      "HOLON",
      "0000000042-25-000007",
      "BOLT",
    )
    quarterly = published_filing_holon(
      FilingSelector(ticker="BOLT", period_type="quarterly")
    )[1]
    assert quarterly["form"] == "10-Q"
    # A predecessor's filing is read from the predecessor's own folder.
    published_filing_holon(
      FilingSelector(ticker="BOLT", accession="0000000007-24-000003")
    )
  assert any(
    "0000000007" in call.args[1] for call in s3.return_value.read_string.mock_calls
  )


def test_a_filer_or_filing_that_is_not_published_is_refused():
  with patch(_S3, return_value=_public(None)):
    with pytest.raises(ReportSourceNotFoundError, match="No filer NOPE"):
      published_filing_holon(FilingSelector(ticker="nope"))
  with patch(_S3, return_value=_public(_catalog())):
    with pytest.raises(ReportSourceNotFoundError, match="fiscal year 2019"):
      published_filing_holon(FilingSelector(ticker="BOLT", fiscal_year=2019))
  with patch(_S3, return_value=_public(_catalog(), holon=None)):
    with pytest.raises(ReportSourceNotFoundError, match="no published holon"):
      published_filing_holon(FilingSelector(ticker="BOLT"))


def test_a_filing_is_held_to_the_size_cap_on_what_was_read(monkeypatch):
  # The manifest says 10 bytes; what comes back is larger than a report may be.
  monkeypatch.setattr(report_sources, "MAX_HOLON_BYTES", 100)
  with patch(_S3, return_value=_public(_catalog(), holon="x" * 500)):
    with pytest.raises(ReportSourceError, match="larger than"):
      published_filing_holon(FilingSelector(ticker="BOLT"))


def test_the_latest_filing_is_by_date_whatever_order_the_catalog_lists():
  catalog = _catalog()
  catalog["filings"].reverse()
  with patch(_S3, return_value=_public(catalog)):
    which = published_filing_holon(FilingSelector(ticker="BOLT"))[1]
  assert which["accession"] == "0000000042-25-000007"
