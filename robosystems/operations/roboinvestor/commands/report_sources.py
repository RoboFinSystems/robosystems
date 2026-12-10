"""Where a received report's file comes from, when it is not text in the call.

A filing's holon runs to megabytes, which no chat passes as an argument. Two
references reach one instead:

An **upload**: ``begin_report_upload`` presigns a PUT for one report file
(a holon or a Tavi model, gzipped or not), and ``read_report_upload`` reads
what landed. The file waits under the same incoming prefix a document upload
uses, which storage expires on its own.

A **filing**: ``published_filing_holon`` reads a listed company's filing from
the platform's own public folder, by ticker or accession. Nothing is fetched
from an address the caller gives.
"""

from __future__ import annotations

import json
import shlex
import zlib
from typing import Any

from sqlalchemy.orm import Session

from robosystems.adapters.sec.mcp.report_resolver import ANNUAL_FORMS, QUARTERLY_FORMS
from robosystems.config import env
from robosystems.config.constants import PRESIGNED_URL_EXPIRY_SECONDS
from robosystems.config.storage.graph import (
  get_document_upload_key,
  get_document_upload_prefix,
)
from robosystems.config.storage.shared import (
  FILING_ARTIFACT_HOLON,
  FILING_ARTIFACT_MANIFEST,
  get_filing_artifact_key,
  get_filing_catalog_key,
)
from robosystems.models.api.extensions.investor import (
  CreateReportUploadRequest,
  CreateReportUploadResponse,
  FilingSelector,
)
from robosystems.operations.aws.s3 import S3Client
from robosystems.operations.roboledger.commands.report_import import MAX_HOLON_BYTES
from robosystems.operations.uploads import (
  UploadNameError,
  check_upload_file_name,
  presign_upload,
)
from robosystems.utils.ulid import generate_prefixed_ulid

GZIP_MAGIC = b"\x1f\x8b"
GZIP_TYPE = "application/gzip"
JSON_TYPE = "application/json"
# What a report file is named, most specific first: its kind, then whether it
# is gzipped.
_KINDS: tuple[tuple[str, str], ...] = (
  (".tavi.json", "tavi"),
  (".holon.jsonld", "holon"),
  (".jsonld", "holon"),
)
_READ_CHUNK = 1024 * 1024


class ReportSourceError(ValueError):
  """The upload or the filing named cannot be used as a report."""


class ReportSourceNotFoundError(Exception):
  """Nothing was uploaded for the upload, or no such filing is published."""


def _kind_of(file_name: str) -> tuple[str, bool]:
  """A report file's kind (``holon`` or ``tavi``) and whether it is gzipped."""
  name = file_name.lower()
  gzipped = name.endswith(".gz")
  if gzipped:
    name = name[:-3]
  for suffix, kind in _KINDS:
    if name.endswith(suffix):
      return kind, gzipped
  raise ReportSourceError(
    "A report file is a holon (.holon.jsonld) or a Tavi model (.tavi.json), "
    "gzipped (.gz) or not."
  )


def begin_report_upload(
  session: Session,
  body: CreateReportUploadRequest,
  created_by: str,
  graph_id: str,
) -> CreateReportUploadResponse:
  """An upload id and the presigned URL to PUT one report file to.

  Nothing is recorded (``session`` is the operation runner's, unused). The
  file is read by ``ingest-report`` when it names the upload, and an upload
  never used expires. Raises ``ReportSourceError`` for a name that is not a
  report file's.
  """
  try:
    check_upload_file_name(body.file_name)
  except UploadNameError as exc:
    raise ReportSourceError(str(exc)) from exc
  _, gzipped = _kind_of(body.file_name)
  if body.file_size_bytes is not None and body.file_size_bytes > MAX_HOLON_BYTES:
    raise ReportSourceError(_too_large("The file"))
  content_type = GZIP_TYPE if gzipped else JSON_TYPE
  upload_id = generate_prefixed_ulid("upl")
  url = presign_upload(
    get_document_upload_key(graph_id, upload_id, body.file_name),
    content_type=content_type,
    size_bytes=body.file_size_bytes,
    expires_in=PRESIGNED_URL_EXPIRY_SECONDS,
  )
  return CreateReportUploadResponse(
    upload_id=upload_id,
    upload_url=url,
    content_type=content_type,
    expires_in=PRESIGNED_URL_EXPIRY_SECONDS,
    # Run as given by whoever asked, so every part is quoted for the shell: a
    # file name or a path is the caller's text.
    upload_command=shlex.join(
      [
        "curl",
        "-fsS",
        "-X",
        "PUT",
        "-H",
        f"Content-Type: {content_type}",
        "--upload-file",
        body.local_path or body.file_name,
        url,
      ]
    ),
  )


def _too_large(what: str) -> str:
  return f"{what} is larger than {MAX_HOLON_BYTES // (1024 * 1024)} MB."


def _inflate(data: bytes) -> bytes:
  """Gunzip, refusing a file that unpacks past the size a report may be: the
  cap is on what is read, so a small file cannot unpack into a large one."""
  unpacker = zlib.decompressobj(wbits=zlib.MAX_WBITS | 16)
  try:
    out = unpacker.decompress(data, MAX_HOLON_BYTES + 1)
  except zlib.error as exc:
    raise ReportSourceError("The upload is not a gzip file.") from exc
  if len(out) > MAX_HOLON_BYTES or unpacker.unconsumed_tail:
    raise ReportSourceError(_too_large("The file, unpacked,"))
  if not unpacker.eof or unpacker.unused_data:
    # Cut short by an interrupted upload, or more than one file's worth.
    raise ReportSourceError("The upload is not one complete gzip file.")
  return out


def read_report_upload(graph_id: str, upload_id: str) -> tuple[str, str, str]:
  """The uploaded report file: its kind (``holon`` or ``tavi``), its text,
  and the key it sits at (see ``discard_report_upload``).

  Raises ``ReportSourceNotFoundError`` when nothing has been uploaded, and
  ``ReportSourceError`` for a file that is too large, is not what its name
  says, or is not text.
  """
  client = S3Client()
  s3 = client.s3_client
  bucket = env.USER_DATA_BUCKET
  prefix = get_document_upload_prefix(graph_id, upload_id)
  # The URL was signed for one key, so a PUT can land nowhere else.
  keys = list(client.iter_object_keys(bucket, prefix=prefix))
  if not keys:
    raise ReportSourceNotFoundError(
      f"Nothing has been uploaded for {upload_id}: run the upload command "
      "`create-report-upload` returned, then call this again."
    )
  if len(keys) > 1:
    raise ReportSourceError(f"The upload {upload_id} holds more than one file.")
  (key,) = keys
  kind, gzipped = _kind_of(key.removeprefix(prefix))
  try:
    obj = s3.get_object(Bucket=bucket, Key=key)
  except s3.exceptions.NoSuchKey as exc:
    raise ReportSourceNotFoundError(
      f"The upload {upload_id} is gone; upload the file again."
    ) from exc
  try:
    if obj["ContentLength"] > MAX_HOLON_BYTES:
      raise ReportSourceError(_too_large("The upload"))
    data = obj["Body"].read(MAX_HOLON_BYTES + 1)
  finally:
    obj["Body"].close()
  if gzipped or data.startswith(GZIP_MAGIC):
    data = _inflate(data)
  try:
    text = data.decode("utf-8")
  except UnicodeDecodeError as exc:
    raise ReportSourceError("The upload is not a text file.") from exc
  return kind, text, key


def discard_report_upload(key: str) -> None:
  """Remove an upload that has been loaded. One left behind expires anyway."""
  S3Client().delete_object(env.USER_DATA_BUCKET, key)


# ── a published filing ─────────────────────────────────────────────────────


def _public_json(s3: S3Client, key: str) -> dict[str, Any] | None:
  text = s3.read_string(env.PUBLIC_DATA_BUCKET, key)
  return json.loads(text) if text else None


def _catalog_entry(s3: S3Client, filing: FilingSelector) -> tuple[str, dict[str, Any]]:
  """The filer's CIK and the catalog's entry for the filing asked for."""
  symbol = filing.ticker.strip().upper()
  catalog = _public_json(s3, get_filing_catalog_key(symbol))
  if not catalog or not catalog.get("cik"):
    raise ReportSourceNotFoundError(f"No filer {symbol} in the SEC catalog.")
  forms = QUARTERLY_FORMS if filing.period_type == "quarterly" else ANNUAL_FORMS
  # Latest first, whatever order the catalog lists them in.
  listed = sorted(
    catalog.get("filings") or [],
    key=lambda entry: str(entry.get("filing_date") or ""),
    reverse=True,
  )
  for entry in listed:
    if filing.accession is not None:
      if entry.get("accession") != filing.accession:
        continue
    else:
      if entry.get("form") not in forms:
        continue
      if filing.fiscal_year is not None and entry.get("fiscal_year") != (
        filing.fiscal_year
      ):
        continue
    if any(r.get("kind") == "holon" for r in entry.get("representations") or []):
      # A ticker's file can carry a predecessor registrant's filings, each in
      # that registrant's own folder.
      return str(entry.get("cik") or catalog["cik"]), entry
  which = filing.accession or f"{filing.period_type} filing" + (
    f" for fiscal year {filing.fiscal_year}" if filing.fiscal_year else ""
  )
  raise ReportSourceNotFoundError(f"No published {which} for {symbol}.")


def published_filing_holon(filing: FilingSelector) -> tuple[str, dict[str, Any]]:
  """A listed company's filing as its published holon, and which filing it
  is (accession, form, filing date, fiscal year).

  Read from the platform's public folder for the filing. Raises
  ``ReportSourceNotFoundError`` for a filer or a filing that is not
  published, and ``ReportSourceError`` for one too large to load.
  """
  s3 = S3Client()
  cik, entry = _catalog_entry(s3, filing)
  accession = str(entry.get("accession") or "")
  filing_date = str(entry.get("filing_date") or "")
  year = filing_date[:4]
  if not accession or len(year) != 4:
    raise ReportSourceNotFoundError(
      f"{filing.ticker.upper()}'s filing is not published."
    )
  manifest = (
    _public_json(
      s3, get_filing_artifact_key(year, cik, accession, FILING_ARTIFACT_MANIFEST)
    )
    or {}
  )
  rep = next(
    (r for r in manifest.get("representations") or [] if r.get("kind") == "holon"),
    None,
  )
  if rep and int(rep.get("bytes") or 0) > MAX_HOLON_BYTES:
    raise ReportSourceError(_too_large(f"{accession}'s holon"))
  name = str((rep or {}).get("name") or FILING_ARTIFACT_HOLON)
  text = s3.read_string(
    env.PUBLIC_DATA_BUCKET, get_filing_artifact_key(year, cik, accession, name)
  )
  if text is None:
    raise ReportSourceNotFoundError(f"{accession} has no published holon.")
  # The manifest's size is what was stored; the cap is on what was read.
  if len(text.encode("utf-8")) > MAX_HOLON_BYTES:
    raise ReportSourceError(_too_large(f"{accession}'s holon"))
  return text, {
    "ticker": filing.ticker.strip().upper(),
    "accession": accession,
    "form": entry.get("form"),
    "filing_date": filing_date,
    "fiscal_year": entry.get("fiscal_year"),
  }


__all__ = [
  "ReportSourceError",
  "ReportSourceNotFoundError",
  "begin_report_upload",
  "discard_report_upload",
  "published_filing_holon",
  "read_report_upload",
]
