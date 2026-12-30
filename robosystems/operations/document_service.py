"""Document CRUD: PostgreSQL holds a document and the sections search reads.

A document and its sections are written in one commit, so a saved document is
searchable at once. A stored file is searched only when its uploader asks:
its pages are then read and embedded in the background (``index_file``, run
by the worker) and written the same way, one section a page.

Every parse of a stored or uploaded file runs from here, in a child process
held to the read bounds (``pdf_text.py``) and under a read slot: a stored
PDF's text and pages, and an uploaded table file's footer.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import AbstractContextManager, ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from types import EllipsisType
from typing import IO, Any
from urllib.parse import quote

import anyio
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session

from robosystems.config.constants import (
  DOCUMENT_DOWNLOAD_EXPIRY_SECONDS,
  DOCUMENT_INDEX_SLOT_WAIT_SECONDS,
  DOCUMENT_READ_CHARS_PER_CALL,
  DOCUMENT_READ_CHARS_PER_PAGE,
  DOCUMENT_READ_MEMORY_MARGIN_MB,
  DOCUMENT_READ_MEMORY_MB,
  DOCUMENT_READ_STREAM_MB,
  DOCUMENT_READ_TIMEOUT_SECONDS,
  DOCUMENT_READS_PER_PROCESS,
  MAX_DOCUMENT_FILE_MB,
  MAX_DOCUMENT_FILES_PER_GRAPH,
  PRESIGNED_URL_EXPIRY_SECONDS,
  TABLE_FOOTER_READ_MEMORY_MB,
  TABLE_FOOTER_READS_PER_PROCESS,
  TABLE_FOOTER_WAIT_SECONDS,
)
from robosystems.models.api.graphs.operations import (
  CompleteDocumentUploadOp,
  CreateDocumentUploadOp,
)
from robosystems.models.api.search import (
  DocumentFileInfo,
  DocumentUploadRequest,
  DocumentUploadResponse,
)
from robosystems.models.core.document import (
  FILE_COUNTED_STATES,
  FILE_INDEX_FAILED,
  FILE_INDEXABLE_STATES,
  FILE_INDEXED,
  FILE_INDEXED_PARTIAL,
  FILE_INDEXING,
  FILE_LIMIT_REACHED,
  FILE_NO_TEXT,
  FILE_SOURCE_TYPE,
  FILE_STORED,
  ORIGIN_FILE_PAGE,
  Document,
)
from robosystems.operations.pdf_text import NOT_LOADED, OUT_OF_MEMORY, REFUSED
from robosystems.operations.search.postgres import (
  SectionInput,
  replace_sections,
  section_row_id,
)
from robosystems.operations.uploads import (
  UploadNameError,
  check_upload_file_name,
  presign_upload,
)
from robosystems.utils.ulid import generate_prefixed_ulid

logger = logging.getLogger(__name__)

# Media type -> (its extensions, the bytes every such file starts with).
# Statements arrive as PDFs; receipts and invoices as PDFs or photos.
_FILE_TYPES: dict[str, tuple[tuple[str, ...], bytes]] = {
  "application/pdf": ((".pdf",), b"%PDF-"),
  "image/png": ((".png",), b"\x89PNG\r\n\x1a\n"),
  "image/jpeg": ((".jpg", ".jpeg"), b"\xff\xd8\xff"),
}
PDF = "application/pdf"
_MAX_FILE_BYTES = MAX_DOCUMENT_FILE_MB * 1024 * 1024
_PDF_TEXT_READER = Path(__file__).with_name("pdf_text.py")
_DOWNLOAD_CHUNK_BYTES = 1024 * 1024
_CGROUP = Path("/sys/fs/cgroup")
_NO_LIMIT = 1 << 60

# The worker task that reads a stored file for search.
FILE_INDEX_TASK = "document_file_index"
# The share of that task's budget its reads may take; embedding and the write
# take the rest.
_INDEX_READ_SHARE = 0.65
# A read that runs out of time is tried again on this fraction of its pages.
_INDEX_SMALLER_READ = 4
# A table file's footer is read in a fraction of a second, so a read waiting
# for a place among the footer reads asks again this often.
_TABLE_FOOTER_POLL_SECONDS = 0.1


class DocumentFileError(ValueError):
  """The file cannot be stored as given."""


class DocumentFileNotUploadedError(Exception):
  """Nothing has been uploaded for the upload yet, or it changed while being
  checked."""


class DocumentInUseError(Exception):
  """The document is evidence for a recorded balance."""


class DocumentReadBusyError(Exception):
  """Every read of a stored file is taken, or this graph's is; try again."""


class DocumentReadLimitError(DocumentFileError):
  """The file is past a bound its reader is held to; ``limit`` names which:
  ``size`` (a page's decoded content), ``memory``, ``time``, ``past_end`` (a
  page asked for is not in the file) or ``file_size`` (pages cut from it)."""

  def __init__(self, message: str, limit: str) -> None:
    super().__init__(message)
    self.limit = limit


class _ReadSlots:
  """Reads of stored files running in this process: at most ``total``, one
  per graph (a subgraph shares its parent's), and only while the container
  has memory to spare for every read running plus this one."""

  def __init__(self, total: int) -> None:
    self._total = total
    self._lock = threading.Lock()
    self._graphs: set[str] = set()

  @property
  def held(self) -> int:
    return len(self._graphs)

  @contextmanager
  def take(self, graph_id: str) -> Iterator[None]:
    from robosystems.middleware.graph.utils import parse_subgraph_id

    subgraph = parse_subgraph_id(graph_id)
    key = subgraph.parent_graph_id if subgraph else graph_id
    with self._lock:
      if (
        key in self._graphs
        or len(self._graphs) >= self._total
        or not _has_room_for(len(self._graphs) + 1, _table_footers_running)
      ):
        raise DocumentReadBusyError(
          "No document read can start now; try again in a few seconds."
        )
      self._graphs.add(key)
    try:
      yield
    finally:
      with self._lock:
        self._graphs.discard(key)


def _has_room_for(document_reads: int, footer_reads: int) -> bool:
  """Whether the container can hold this many reads of each kind at once."""
  spare = _memory_to_spare()
  if spare is None:
    return True
  needed = (
    document_reads * DOCUMENT_READ_MEMORY_MB
    + footer_reads * TABLE_FOOTER_READ_MEMORY_MB
    + DOCUMENT_READ_MEMORY_MARGIN_MB
  )
  return spare >= needed * 1024 * 1024


def _memory_to_spare() -> int | None:
  """Bytes this container can still take before its memory limit, not
  counting file cache the kernel reclaims; None when it has no limit we can
  read."""
  usage = _cgroup_value(_CGROUP / "memory.current")
  if usage is not None:
    limit = _cgroup_value(_CGROUP / "memory.max")
    reclaimable = _cgroup_stat(_CGROUP / "memory.stat").get("inactive_file", 0)
  else:
    v1 = _CGROUP / "memory"
    usage = _cgroup_value(v1 / "memory.usage_in_bytes")
    stat = _cgroup_stat(v1 / "memory.stat")
    limits = [_cgroup_value(v1 / "memory.limit_in_bytes")]
    # The limit set above this cgroup, which is where the binding one sits
    # when only the enclosing group is sized.
    limits.append(stat.get("hierarchical_memory_limit"))
    limit = min((value for value in limits if value), default=None)
    reclaimable = stat.get("total_inactive_file", 0)
  if usage is None or limit is None or limit >= _NO_LIMIT:
    return None
  return limit - (usage - reclaimable)


def _cgroup_value(path: Path) -> int | None:
  try:
    value = path.read_text().strip()
  except OSError:
    return None
  if value == "max":
    return _NO_LIMIT
  try:
    return int(value)
  except ValueError:
    return None


def _cgroup_stat(path: Path) -> dict[str, int]:
  try:
    lines = path.read_text().splitlines()
  except OSError:
    return {}
  stat: dict[str, int] = {}
  for line in lines:
    name, _, value = line.partition(" ")
    if value.strip().isdigit():
      stat[name] = int(value)
  return stat


_READ_SLOTS = _ReadSlots(DOCUMENT_READS_PER_PROCESS)


def _apply_frontmatter[
  TitleT: str | None,
  TagsT: list[str] | EllipsisType | None,
  FolderT: str | EllipsisType | None,
](
  content: str,
  title: TitleT,
  tags: TagsT,
  folder: FolderT,
) -> tuple[str, TitleT | str, TagsT | list[str], FolderT | str]:
  """Strip YAML frontmatter from content and let it fill unset fields.

  "Unset" is Ellipsis (update_document's not-provided sentinel) or None;
  explicit request values always win over frontmatter.
  """
  if content is None:
    return content, title, tags, folder

  from robosystems.operations.search.markdown_parser import (
    frontmatter_folder,
    frontmatter_tags,
    frontmatter_title,
    parse_frontmatter,
  )

  metadata, body = parse_frontmatter(content)
  if not metadata:
    return content, title, tags, folder

  resolved_title = title if title else frontmatter_title(metadata.get("title")) or title

  resolved_tags = tags
  if resolved_tags is ... or resolved_tags is None:
    parsed = frontmatter_tags(metadata.get("tags"))
    if parsed:
      resolved_tags = parsed

  resolved_folder = folder
  if resolved_folder is ... or resolved_folder is None:
    fm_folder = frontmatter_folder(metadata.get("folder"))
    if fm_folder:
      resolved_folder = fm_folder

  return body, resolved_title, resolved_tags, resolved_folder


class DocumentService:
  """Document management: the row, its searchable sections, its stored file."""

  def __init__(self, session: Session) -> None:
    self.session = session

  def create_document(
    self,
    graph_id: str,
    user_id: str,
    request: DocumentUploadRequest,
    tier: str | None = None,
  ) -> tuple[Document, DocumentUploadResponse]:
    """Create a document and index it, returning ``(Document, response)``.

    Upserts on ``external_id`` when one is supplied. Raises ValueError when the
    tier's document limit is reached or the content yields no indexable
    sections.
    """
    content, title, tags, folder = _apply_frontmatter(
      request.content, request.title, request.tags, request.folder
    )

    # Upserts skip the tier limit.
    if request.external_id:
      existing = Document.get_by_external_id(
        graph_id, request.external_id, self.session
      )
      if existing:
        return self.update_document(
          graph_id=graph_id,
          document_id=existing.id,
          title=title,
          content=content,
          tags=tags,
          folder=folder,
        )

    if tier:
      self._check_tier_limit(graph_id, tier)

    sections = self._prepare_sections(title, content)
    doc = Document(
      id=generate_prefixed_ulid("doc"),
      graph_id=graph_id,
      user_id=user_id,
      title=title,
      content=content,
      tags=tags,
      folder=folder,
      external_id=request.external_id,
      sections_indexed=len(sections),
    )
    self.session.add(doc)
    try:
      # The row first: its sections reference it.
      self.session.flush()
      replace_sections(self.session, doc, sections)
      self.session.commit()
      self.session.refresh(doc)
    except SQLAlchemyError:
      self.session.rollback()
      raise

    return doc, _saved(doc, sections)

  def get_document(self, graph_id: str, document_id: str) -> Document | None:
    return Document.get_by_id_and_graph(document_id, graph_id, self.session)

  def list_documents(
    self,
    graph_id: str,
    source_type: str | None = None,
    folder: str | None = None,
  ) -> Sequence[Document]:
    """List documents for a graph, optionally filtered by source type and/or folder."""
    return Document.get_by_graph(graph_id, self.session, source_type, folder)

  def count_documents(
    self,
    graph_id: str,
    source_type: str | None = None,
    folder: str | None = None,
  ) -> int:
    """Count documents for a graph, optionally filtered by source type and/or folder."""
    return Document.count_by_graph(graph_id, self.session, source_type, folder)

  def begin_file_upload(
    self, graph_id: str, request: CreateDocumentUploadOp
  ) -> tuple[str, str]:
    """An upload id and the presigned URL to PUT a file's bytes to.

    Nothing is recorded: the document is created when the upload completes,
    and an upload never completed expires with its storage prefix. The URL
    reaches an upload key, never a stored file's. Raises `DocumentFileError`
    for a name or type that cannot be stored, or a graph at its file limit.
    """
    from robosystems.config.storage.graph import get_document_upload_key

    _check_file_name(request.file_name, request.content_type)
    self._check_file_limit(graph_id)
    upload_id = generate_prefixed_ulid("upl")
    url = presign_upload(
      get_document_upload_key(graph_id, upload_id, request.file_name),
      content_type=request.content_type,
      size_bytes=request.file_size_bytes,
      expires_in=PRESIGNED_URL_EXPIRY_SECONDS,
    )
    return upload_id, url

  def complete_file_upload(
    self,
    graph_id: str,
    user_id: str,
    request: CompleteDocumentUploadOp,
    tier: str | None = None,
  ) -> Document:
    """Check an uploaded file and store it as a document.

    The upload is read whole: it must fit the size cap and start with its
    type's bytes, and its SHA-256 is taken from it. The checked bytes are
    copied to the stored file's key, on the condition that the upload has not
    changed since it was read, and the upload is removed. A file that fails
    the check is discarded. Completing the same upload again returns its
    document.

    Nothing is indexed unless ``request.search`` asks for it, and the plan's
    document limit does not apply to a file that is only stored: that limit
    counts the sections a search index pays for, and such a file has none;
    files have a count of their own. With search asked for, the file's
    ``file_status`` says where it stands: ``indexing`` when its pages are to
    be read (the caller queues ``FILE_INDEX_TASK``), and it then counts toward
    the limit of ``tier``; ``limit_reached`` when the graph is at that limit,
    or ``no_text`` for a photo, and it is stored all the same.

    Raises `DocumentFileNotUploadedError` before anything has been uploaded
    or when the upload changed while being checked, and `DocumentFileError`
    for bytes that are not the file named or a graph at its file limit.
    """
    from botocore.exceptions import ClientError

    from robosystems.config import env
    from robosystems.config.storage.graph import (
      get_document_file_key,
      get_document_upload_prefix,
    )
    from robosystems.operations.aws.s3 import S3Client

    done = self._completed(graph_id, request.upload_id)
    if done is not None:
      return done

    client = S3Client()
    s3 = client.s3_client
    bucket = env.USER_DATA_BUCKET
    prefix = get_document_upload_prefix(graph_id, request.upload_id)
    # The URL was signed for one key, so a PUT can land nowhere else.
    keys = list(client.iter_object_keys(bucket, prefix=prefix))
    if not keys:
      return self._completed_or_not_uploaded(graph_id, request.upload_id)
    if len(keys) > 1:
      raise DocumentFileError(
        f"The upload {request.upload_id} holds more than one file."
      )
    (upload_key,) = keys
    file_name = upload_key.removeprefix(prefix)
    content_type, magic = _file_type_of(file_name)

    # From here, a missing upload means a concurrent completion of the same
    # upload finished first and removed it.
    try:
      obj = s3.get_object(Bucket=bucket, Key=upload_key)
    except s3.exceptions.NoSuchKey:
      return self._completed_or_not_uploaded(graph_id, request.upload_id)
    problem = None
    body = b""
    try:
      if obj["ContentLength"] > _MAX_FILE_BYTES:
        problem = f"The upload is larger than {MAX_DOCUMENT_FILE_MB} MB."
      else:
        body = obj["Body"].read(_MAX_FILE_BYTES + 1)
        if len(body) != obj["ContentLength"]:
          problem = "The upload could not be read whole."
        elif not body.startswith(magic):
          problem = f"The upload is not a {content_type} file."
    finally:
      obj["Body"].close()
    if problem is not None:
      s3.delete_object(Bucket=bucket, Key=upload_key)
      raise DocumentFileError(f"{problem} It was discarded; upload it again.")
    self._check_file_limit(graph_id)

    document_id = generate_prefixed_ulid("doc")
    stored_key = get_document_file_key(graph_id, document_id, file_name)
    try:
      s3.copy_object(
        Bucket=bucket,
        Key=stored_key,
        CopySource={"Bucket": bucket, "Key": upload_key},
        CopySourceIfMatch=obj["ETag"],
      )
    except ClientError as exc:
      code = exc.response.get("Error", {}).get("Code")
      if code in ("NoSuchKey", "404"):
        return self._completed_or_not_uploaded(graph_id, request.upload_id)
      if code != "PreconditionFailed":
        raise
      raise DocumentFileNotUploadedError(
        f"The upload {request.upload_id} changed while it was being checked. "
        "Complete the upload again."
      ) from exc

    doc = Document(
      id=document_id,
      graph_id=graph_id,
      user_id=user_id,
      title=request.title,
      content="",
      tags=request.tags,
      folder=request.folder,
      # The upload it came from: completing that upload again finds it.
      external_id=request.upload_id,
      source_type=FILE_SOURCE_TYPE,
      sections_indexed=0,
      file_s3_key=stored_key,
      file_name=file_name,
      file_content_type=content_type,
      file_size_bytes=len(body),
      file_sha256=hashlib.sha256(body).hexdigest(),
      file_status=(
        self._search_lane(graph_id, content_type, tier)
        if request.search
        else FILE_STORED
      ),
    )
    self.session.add(doc)
    try:
      self.session.commit()
    except IntegrityError:
      # Another completion of the same upload stored it first.
      self.session.rollback()
      s3.delete_object(Bucket=bucket, Key=stored_key)
      done = self._completed(graph_id, request.upload_id)
      if done is None:
        raise
      return done
    s3.delete_object(Bucket=bucket, Key=upload_key)
    return doc

  def file_download_url(self, graph_id: str, document_id: str) -> tuple[Document, str]:
    """A short-lived link to a stored file.

    Raises KeyError when the document is not in this graph, and
    `DocumentFileError` when it is not a stored file.
    """
    from robosystems.config import env
    from robosystems.operations.aws.s3 import S3Client

    doc = self._stored_file(graph_id, document_id)
    url = S3Client().generate_presigned_url(
      bucket=env.USER_DATA_BUCKET,
      key=str(doc.file_s3_key),
      expires_in=DOCUMENT_DOWNLOAD_EXPIRY_SECONDS,
      response_content_type=str(doc.file_content_type),
      response_content_disposition=_attachment(str(doc.file_name)),
    )
    if url is None:
      raise RuntimeError(f"The file behind document {document_id} could not be signed.")
    return doc, url

  def read_file_text(
    self, graph_id: str, document_id: str, *, first_page: int, max_pages: int
  ) -> FileText:
    """The text of a stored PDF's pages, from ``first_page`` (1-based).

    The text layer only: a statement a bank generates carries one, a scan
    does not, and its pages come back empty. A photo has no text layer at
    all; reading one is the extraction step's (OCR), not this. Raises
    KeyError when the document is not in this graph, `DocumentFileError`
    when it is not a stored PDF or cannot be read as one, and
    `DocumentReadBusyError` when no read can start or finish now.

    Closes the session once the document is found: the read holds no
    database connection.
    """
    doc = self._stored_file(graph_id, document_id)
    if doc.file_content_type != PDF:
      raise DocumentFileError(
        f"Document {document_id} is a {doc.file_content_type} image, which has "
        "no text layer to read."
      )
    key = str(doc.file_s3_key)
    self.session.close()
    with _READ_SLOTS.take(graph_id), tempfile.TemporaryFile() as pdf:
      _download(key, pdf)
      page_count, pages = _read_pdf_pages(
        document_id, pdf, first_page=first_page, max_pages=max_pages
      )
    return FileText(document=doc, page_count=page_count, pages=pages)

  def download_pdf(self, graph_id: str, document_id: str, into: IO[bytes]) -> Document:
    """A stored PDF's bytes written to ``into``, for a reader that needs the
    file itself and not its text. The caller holds ``into`` open for as long
    as it reads the file.

    Raises KeyError when the document is not in this graph, and
    `DocumentFileError` when it has no stored file or the file is not a PDF.
    Closes the session once the document is found.
    """
    doc = self._stored_file(graph_id, document_id)
    if doc.file_content_type != PDF:
      raise DocumentFileError(
        f"Document {document_id} is a {doc.file_content_type} file, not a PDF."
      )
    key = str(doc.file_s3_key)
    self.session.expunge(doc)
    self.session.close()
    _download(key, into)
    return doc

  def _stored_file(self, graph_id: str, document_id: str) -> Document:
    doc = Document.get_by_id_and_graph(document_id, graph_id, self.session)
    if doc is None:
      raise KeyError(f"Document {document_id} not found in graph {graph_id}")
    if not doc.is_file:
      raise DocumentFileError(f"Document {document_id} has no stored file.")
    return doc

  def _completed(self, graph_id: str, upload_id: str) -> Document | None:
    """The document an upload already became, if it did."""
    done = Document.get_by_external_id(graph_id, upload_id, self.session)
    return done if done is not None and done.is_file else None

  def _completed_or_not_uploaded(self, graph_id: str, upload_id: str) -> Document:
    done = self._completed(graph_id, upload_id)
    if done is not None:
      return done
    raise DocumentFileNotUploadedError(
      f"Nothing has been uploaded for {upload_id} yet. PUT the file to the "
      "upload URL, then complete the upload."
    )

  def _check_file_limit(self, graph_id: str) -> None:
    # Advisory: concurrent completions can pass it together and overshoot
    # by a few files, which a storage bound tolerates.
    stored = Document.count_by_graph(graph_id, self.session, FILE_SOURCE_TYPE)
    if stored >= MAX_DOCUMENT_FILES_PER_GRAPH:
      raise DocumentFileError(
        f"This graph holds {stored} document files, the most it can. Delete "
        "files no longer needed first."
      )

  def update_document(
    self,
    graph_id: str,
    document_id: str,
    title: str | None = None,
    content: str | None = None,
    tags: list[str] | EllipsisType | None = ...,
    folder: str | EllipsisType | None = ...,
    search: bool | None = None,
    tier: str | None = None,
  ) -> tuple[Document, DocumentUploadResponse]:
    """Update a document and re-index it, returning ``(Document, response)``.

    ``search`` turns a stored file's search on or off (``set_file_search``);
    ``tier`` is the plan whose document limit turning it on is held to.

    Raises KeyError when the document is not in this graph, ValueError when the
    new content yields no indexable sections.
    """
    doc = Document.get_by_id_and_graph(document_id, graph_id, self.session)
    if doc is None:
      raise KeyError(f"Document {document_id} not found in graph {graph_id}")
    if doc.is_file and content is not None:
      raise DocumentFileError(
        "A stored file cannot be edited. Upload the new file as a new document."
      )
    if search is not None and not doc.is_file:
      raise DocumentFileError(
        "Only a stored file's search is turned on or off; a text document is "
        "always searched."
      )

    # The MCP `update-document` tool bypasses the Pydantic cap, so enforce it here.
    if content is not None and len(content) > 500_000:
      raise ValueError(
        f"Content exceeds 500,000 character limit ({len(content):,} chars)"
      )

    if content is not None:
      content, title, tags, folder = _apply_frontmatter(content, title, tags, folder)

    if doc.is_file:
      doc.update(self.session, title=title, tags=tags, folder=folder)
      if search is not None:
        doc = self.set_file_search(graph_id, document_id, search, tier=tier)
      return doc, _no_sections(doc)

    sections = self._prepare_sections(
      title if title is not None else doc.title,
      content if content is not None else doc.content,
    )
    replace_sections(self.session, doc, sections)
    doc.update(
      self.session,
      title=title,
      content=content,
      tags=tags,
      folder=folder,
      sections_indexed=len(sections),
    )

    return doc, _saved(doc, sections)

  def delete_document(self, graph_id: str, document_id: str) -> bool:
    """Delete a document, its sections, and a stored file's bytes.

    Raises `DocumentInUseError` for a document a live event names as its
    evidence (an invoice, a bill, a statement balance): the event would be
    left pointing at nothing.
    """
    doc = Document.get_by_id_and_graph(document_id, graph_id, self.session)
    if doc is None:
      return False

    citing = events_citing(graph_id, str(doc.id), limit=1)
    if citing:
      raise DocumentInUseError(
        f"Document {document_id} is the evidence for live event "
        f"{citing[0].event_id} ({citing[0].event_type}), among any others "
        "get-document lists. Point the event at another document, or void "
        "it, first."
      )
    if not doc.is_file:
      self._delete_from_opensearch(graph_id, doc.id)
    doc.delete(self.session)
    # After the row: a failure here leaves bytes nothing points at, which
    # teardown's prefix purge removes, never a stored document with none.
    if doc.is_file:
      self._delete_file(doc)
    return True

  def _delete_file(self, doc: Document) -> None:
    """The stored file. Best effort: the row is already gone."""
    from robosystems.config import env
    from robosystems.operations.aws.s3 import S3Client

    if not S3Client().delete_object(env.USER_DATA_BUCKET, str(doc.file_s3_key)):
      logger.warning(f"Left the file behind deleted document {doc.id}")

  def _check_tier_limit(self, graph_id: str, tier: str) -> None:
    from robosystems.config.billing.core import get_tier_max_documents

    max_docs = get_tier_max_documents(tier)
    if max_docs is not None:
      # Text documents and the stored files indexed for search.
      current_count = Document.count_toward_limit(graph_id, self.session)
      if current_count >= max_docs:
        raise ValueError(
          f"Document limit reached ({current_count}/{max_docs}). "
          f"Upgrade your plan for more capacity."
        )

  def _search_lane(self, graph_id: str, content_type: str, tier: str | None) -> str:
    """Where a file whose search was asked for starts: ``indexing`` for a PDF
    the plan has room for. Advisory, as the file limit is: concurrent uploads
    can pass it together and overshoot by a few."""
    if content_type != PDF:
      return FILE_NO_TEXT
    if tier:
      try:
        self._check_tier_limit(graph_id, tier)
      except ValueError:
        return FILE_LIMIT_REACHED
    return FILE_INDEXING

  def set_file_search(
    self, graph_id: str, document_id: str, search: bool, tier: str | None = None
  ) -> Document:
    """Turn a stored file's search on or off.

    On, a file not already indexed starts where an upload asking for search
    does (``_search_lane``); the caller queues ``FILE_INDEX_TASK`` when that
    is ``indexing``. Off, its pages leave the search and it stops counting
    toward the document limit. Raises KeyError when the document is not in
    this graph, and `DocumentFileError` when it is not a stored file.
    """
    doc = self._stored_file(graph_id, document_id)
    if search and doc.file_status in FILE_COUNTED_STATES:
      return doc
    try:
      if search:
        doc.file_status = self._search_lane(graph_id, str(doc.file_content_type), tier)
      else:
        replace_sections(self.session, doc, [])
        doc.file_status = FILE_STORED
        doc.sections_indexed = 0
      self.session.commit()
      self.session.refresh(doc)
    except SQLAlchemyError:
      self.session.rollback()
      raise
    return doc

  def index_file(
    self, graph_id: str, document_id: str, *, budget_seconds: float
  ) -> FileIndexOutcome:
    """Read a stored PDF's pages, embed them and store one section a page.

    Only for a file whose search was asked for (``FILE_INDEXABLE_STATES``);
    any other is left as it is. Pages are read up to the page cap
    (``documents/INDEX_MAX_PAGES``); a page with no text gets no section, and
    a file with none at all (a scan) ends ``no_text``. The reads may take
    ``budget_seconds`` between them. The sections and the file's state are
    written in one commit, and nothing is written if search was turned off
    or the document deleted while the file was read.

    A file that cannot be read as a PDF ends ``failed`` with no sections. One
    whose read could not start or finish in time ends ``failed`` only if it
    had never been read; a file indexed before keeps what it had.

    Raises KeyError when the document is not in this graph, and
    `DocumentFileError` when it is not a stored file. No database connection
    is held while the file is read and embedded.
    """
    from robosystems.config.tuning import TuningConfig
    from robosystems.operations.search import get_embedding_service

    doc = self._stored_file(graph_id, document_id)
    before = str(doc.file_status)
    if before not in FILE_INDEXABLE_STATES:
      return FileIndexOutcome(document_id, before, doc.sections_indexed)
    if doc.file_content_type != PDF:
      return self._store_file_pages(graph_id, document_id, FILE_NO_TEXT, [], None)
    key = str(doc.file_s3_key)
    max_pages = TuningConfig.get_document_index_max_pages()
    self.session.commit()

    try:
      page_count, pages = _read_pages_to_index(
        graph_id,
        document_id,
        key,
        max_pages=max_pages,
        deadline=time.monotonic() + budget_seconds,
      )
    except DocumentReadBusyError as exc:
      logger.warning(f"Document {document_id} was not read for search: {exc}")
      if before != FILE_INDEXING:
        return FileIndexOutcome(document_id, before)
      return self._store_file_pages(graph_id, document_id, FILE_INDEX_FAILED, [], None)
    except DocumentFileError:
      return self._store_file_pages(graph_id, document_id, FILE_INDEX_FAILED, [], None)

    # PostgreSQL text holds no NUL, which a PDF's text layer can.
    texts = [(number, body.replace("\x00", "").strip()) for number, body in pages]
    texts = [(number, body) for number, body in texts if body]
    if not texts:
      return self._store_file_pages(graph_id, document_id, FILE_NO_TEXT, [], page_count)
    embeddings = get_embedding_service().embed_batch([body for _, body in texts])
    sections = [
      SectionInput(
        section_id=f"page-{number}",
        section_label=f"Page {number}",
        content=body,
        embedding=embedding,
        position=number,
      )
      for (number, body), embedding in zip(texts, embeddings, strict=True)
    ]
    status = FILE_INDEXED_PARTIAL if page_count > max_pages else FILE_INDEXED
    return self._store_file_pages(graph_id, document_id, status, sections, page_count)

  def _store_file_pages(
    self,
    graph_id: str,
    document_id: str,
    status: str,
    sections: list[SectionInput],
    page_count: int | None,
  ) -> FileIndexOutcome:
    """Write what reading a file for search came to, unless its search was
    turned off or it was deleted meanwhile."""
    try:
      doc = self.session.execute(
        select(Document)
        .where(Document.id == document_id, Document.graph_id == graph_id)
        .with_for_update()
        .execution_options(populate_existing=True)
      ).scalar_one_or_none()
      if doc is None or doc.file_status not in FILE_INDEXABLE_STATES:
        self.session.rollback()
        return FileIndexOutcome(
          document_id, str(doc.file_status) if doc is not None else "deleted"
        )
      replace_sections(self.session, doc, sections, origin=ORIGIN_FILE_PAGE)
      doc.file_status = status
      doc.sections_indexed = len(sections)
      if page_count is not None:
        doc.file_page_count = page_count
      self.session.commit()
    except SQLAlchemyError:
      self.session.rollback()
      raise
    return FileIndexOutcome(document_id, status, len(sections), page_count)

  def resync_document(self, doc: Document) -> DocumentUploadResponse:
    """Re-section, re-embed and re-store one document from its row.

    The primitive behind ``rebuild_documents_job``. A stored file is read
    again when it is indexed for search, and has nothing to index otherwise.
    """
    if doc.is_file:
      if doc.file_status not in FILE_INDEXABLE_STATES:
        return _no_sections(doc)
      from robosystems.worker.constants import TASK_TIMEOUTS

      outcome = self.index_file(
        str(doc.graph_id),
        str(doc.id),
        budget_seconds=TASK_TIMEOUTS[FILE_INDEX_TASK] * _INDEX_READ_SHARE,
      )
      response = _no_sections(doc)
      response.sections_indexed = outcome.pages_indexed
      return response
    sections = self._prepare_sections(doc.title, doc.content)
    replace_sections(self.session, doc, sections)
    doc.update(self.session, sections_indexed=len(sections))
    return _saved(doc, sections)

  def _prepare_sections(self, title: str, content: str) -> list[SectionInput]:
    """Section and embed a document's text, before anything is written.

    Raises ValueError for content that yields no sections. Ends the session's
    open transaction first: embedding is seconds of CPU on a long document,
    and no connection should be held through it.
    """
    from robosystems.operations.search import get_embedding_service
    from robosystems.operations.search.markdown_parser import parse_document

    _metadata, parsed = parse_document(content, title)
    if not parsed:
      raise ValueError("Document produced no indexable sections")

    self.session.commit()
    embeddings = get_embedding_service().embed_batch(
      [section["content"] for section in parsed]
    )
    return [
      SectionInput(
        section_id=section["section_id"],
        section_label=section["section_label"],
        content=section["content"],
        embedding=embedding,
      )
      for section, embedding in zip(parsed, embeddings, strict=True)
    ]

  def _delete_from_opensearch(self, graph_id: str, document_id: str) -> None:
    """Delete what OpenSearch still holds of a document.

    User graphs are searched in PostgreSQL and nothing writes their sections
    to OpenSearch any more, but a document saved before that change is still
    in the index. Deleting it there keeps a deleted document from being
    found again if the deployment is taken back to the release that read
    OpenSearch.
    """
    from robosystems.operations.search import get_opensearch_service

    service = get_opensearch_service()
    if service is None:
      return

    os_doc_id = f"udoc_{document_id}"
    service.delete_document(graph_id, os_doc_id)


def _saved(doc: Document, sections: list[SectionInput]) -> DocumentUploadResponse:
  """What saving a text document answers with."""
  return DocumentUploadResponse(
    id=doc.id,
    document_id=f"udoc_{doc.id}",
    sections_indexed=len(sections),
    total_content_length=sum(len(section.content) for section in sections),
    section_ids=[section_row_id(doc.id, n) for n in range(len(sections))],
  )


def _no_sections(doc: Document) -> DocumentUploadResponse:
  """What saving a stored file answers with: it has no text to section."""
  return DocumentUploadResponse(
    id=doc.id,
    document_id=f"udoc_{doc.id}",
    sections_indexed=0,
    total_content_length=0,
    section_ids=[],
    file=file_info(doc),
  )


def _download(key: str, into: IO[bytes]) -> None:
  """A stored file's bytes, up to one past the size cap, written to ``into``."""
  from robosystems.config import env
  from robosystems.operations.aws.s3 import S3Client

  obj = S3Client().s3_client.get_object(Bucket=env.USER_DATA_BUCKET, Key=key)
  remaining = _MAX_FILE_BYTES + 1
  try:
    while remaining > 0:
      chunk = obj["Body"].read(min(_DOWNLOAD_CHUNK_BYTES, remaining))
      if not chunk:
        break
      into.write(chunk)
      remaining -= len(chunk)
  finally:
    obj["Body"].close()
  into.seek(0)


# A read is one thread of work. The numeric libraries a reader loads size their
# pools by the machine's processors unless told, and the read's memory is its
# own, whatever the machine.
_ONE_THREAD = dict.fromkeys(
  ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS", "NUMEXPR_NUM_THREADS"),
  "1",
)


def _run_reader(
  request: dict[str, Any],
  *,
  pdf: IO[bytes] | None = None,
  payload: bytes = b"",
  memory_mb: int = DOCUMENT_READ_MEMORY_MB,
) -> subprocess.CompletedProcess[bytes]:
  """One read of a PDF in a child process held to the read bounds: its
  memory, the decoded size of a stream and its time. The file is ``pdf`` on
  the child's stdin, or at the request's ``path`` with ``payload`` on stdin.

  Raises `subprocess.TimeoutExpired` when the read runs out of time.
  """
  bounds = {
    "memory_bytes": memory_mb * 1024 * 1024,
    "stream_bytes": DOCUMENT_READ_STREAM_MB * 1024 * 1024,
    "seconds": DOCUMENT_READ_TIMEOUT_SECONDS,
  }
  feed: dict[str, Any] = {"input": payload} if pdf is None else {"stdin": pdf}
  return subprocess.run(
    [sys.executable, "-I", str(_PDF_TEXT_READER), json.dumps(request | bounds)],
    capture_output=True,
    env=os.environ | _ONE_THREAD,
    timeout=DOCUMENT_READ_TIMEOUT_SECONDS,
    check=False,
    **feed,
  )


def _read_pdf_pages(
  document_id: str, pdf: IO[bytes], *, first_page: int, max_pages: int
) -> tuple[int, list[tuple[int, str]]]:
  """Pages of a PDF's text, read in a child process held to the read bounds.

  Raises `DocumentFileError` when the PDF cannot be read within them, and
  `DocumentReadBusyError` when the read runs out of time.
  """
  request = {
    "first_page": first_page,
    "max_pages": max_pages,
    "chars_per_page": DOCUMENT_READ_CHARS_PER_PAGE,
    "chars_per_read": DOCUMENT_READ_CHARS_PER_CALL,
  }
  unreadable = DocumentFileError(f"Document {document_id} could not be read as a PDF.")
  try:
    done = _run_reader(request, pdf=pdf)
  except subprocess.TimeoutExpired as exc:
    logger.warning(f"Document {document_id} timed out being read as a PDF")
    raise DocumentReadBusyError(
      f"Document {document_id} took too long to read; try again in a few seconds."
    ) from exc
  if done.returncode != 0:
    logger.warning(
      f"Document {document_id} could not be read as a PDF "
      f"(exit {done.returncode}): {done.stderr[:500]!r}"
    )
    raise unreadable
  try:
    result = json.loads(done.stdout)
    return result["page_count"], [(number, text) for number, text in result["pages"]]
  except (ValueError, KeyError, TypeError) as exc:
    logger.warning(f"Document {document_id} read back malformed text: {exc!r}")
    raise unreadable from exc


@contextmanager
def _read_slot(graph_id: str, deadline: float) -> Iterator[None]:
  """The graph's read slot, waited for until ``deadline``; raises
  `DocumentReadBusyError` when none came free by then."""
  with ExitStack() as stack:
    while True:
      try:
        stack.enter_context(_READ_SLOTS.take(graph_id))
        break
      except DocumentReadBusyError:
        if time.monotonic() + DOCUMENT_INDEX_SLOT_WAIT_SECONDS >= deadline:
          raise
        time.sleep(DOCUMENT_INDEX_SLOT_WAIT_SECONDS)
    yield


class _PastLimit(Exception):
  """A bounded read ended at one of its limits; ``limit`` names which."""

  def __init__(self, limit: str, **detail: Any) -> None:
    super().__init__(limit)
    self.limit = limit
    self.detail = detail


def _bounded_answer(
  request: dict[str, Any],
  *,
  payload: bytes,
  name: str,
  unreadable: str,
  memory_mb: int = DOCUMENT_READ_MEMORY_MB,
) -> bytes:
  """What one bounded read answered. ``name`` is the file in log lines.

  Raises `_PastLimit` for a read that ended at a limit, its own or one the
  request states, `DocumentFileError` with ``unreadable`` for a file that
  cannot be read at all, and `DocumentReadBusyError` for a read that could
  not be started or was ended from outside, which says nothing of the file.
  """
  try:
    done = _run_reader(request, payload=payload, memory_mb=memory_mb)
  except subprocess.TimeoutExpired as exc:
    logger.warning(f"{name} timed out being read")
    raise _PastLimit("time") from exc
  except OSError as exc:
    logger.warning(f"The read of {name} could not be started: {exc!r}")
    raise DocumentReadBusyError(_READ_NOT_RUN) from exc
  code = done.returncode
  if code == 0:
    return done.stdout
  if code == REFUSED:
    try:
      detail = json.loads(done.stdout)
      limit = str(detail.pop("refused"))
    except (json.JSONDecodeError, KeyError, AttributeError, TypeError) as exc:
      raise DocumentFileError(unreadable) from exc
    raise _PastLimit(limit, **detail)
  logger.warning(f"{name} could not be read (exit {code}): {done.stderr[:500]!r}")
  if code == -signal.SIGALRM:
    raise _PastLimit("time")
  if code in (NOT_LOADED, -signal.SIGKILL):
    raise DocumentReadBusyError(_READ_NOT_RUN)
  # A read that outgrows its memory is ended by a signal where the limit is
  # the address space, and ends itself where it is not.
  if code == OUT_OF_MEMORY or code < 0:
    raise _PastLimit("memory")
  raise DocumentFileError(unreadable)


_READ_NOT_RUN = "The file could not be read just now; try again in a few seconds."


@dataclass(frozen=True)
class TableFooter:
  """What an uploaded table file's footer says: its row count and the names
  of its top-level columns."""

  rows: int
  columns: list[str]


def read_table_footer(
  footer: bytes, *, max_columns: int, max_entries: int
) -> TableFooter:
  """An uploaded Parquet file's row count and column names, from its footer
  bytes alone, parsed in the child process held to the read bounds.

  What an uploaded table file's footer may declare is limited: its lists to
  ``max_entries`` each and its columns to ``max_columns``. Sync, and it takes
  no place among the footer reads itself: run it through
  `run_table_footer_read`. Raises `DocumentReadLimitError` for a footer past a
  limit (``columns``, ``entries``, ``memory`` or ``time``), `DocumentFileError`
  for one that cannot be read as Parquet, and `DocumentReadBusyError` for a
  read that could not be made.
  """
  request = {"read": "footer", "max_columns": max_columns, "max_entries": max_entries}
  unreadable = "The file's footer could not be read as Parquet."
  try:
    answer = json.loads(
      _bounded_answer(
        request,
        payload=footer,
        name="A table file's footer",
        unreadable=unreadable,
        memory_mb=TABLE_FOOTER_READ_MEMORY_MB,
      )
    )
    return TableFooter(int(answer["rows"]), [str(c) for c in answer["columns"]])
  except _PastLimit as past:
    raise DocumentReadLimitError(
      _table_footer_limit(past, max_columns, max_entries), past.limit
    ) from past
  except (json.JSONDecodeError, KeyError, TypeError) as exc:
    raise DocumentFileError(unreadable) from exc


# Footer reads running in this process. Counted on the event loop, where a
# place is taken and given back; the threads have a limiter of their own.
_table_footers_running = 0
_table_footer_threads: anyio.CapacityLimiter | None = None


def _table_footer_limiter() -> anyio.CapacityLimiter:
  global _table_footer_threads
  if _table_footer_threads is None:
    _table_footer_threads = anyio.CapacityLimiter(TABLE_FOOTER_READS_PER_PROCESS)
  return _table_footer_threads


async def run_table_footer_read[T](read: Callable[..., T], *args: Any) -> T:
  """Run a read of an uploaded table file's footer in a thread of the footer
  reads' own pool: a few a process, apart from the stored-PDF reads' slots
  and from every other pool of the process.

  A read that finds the pool full, or the container without memory to spare
  for every read running plus this one, asks again from the event loop for
  `TABLE_FOOTER_WAIT_SECONDS` and then raises `DocumentReadBusyError`. No
  thread is held while it waits.
  """
  global _table_footers_running
  deadline = time.monotonic() + TABLE_FOOTER_WAIT_SECONDS
  while _table_footers_running >= TABLE_FOOTER_READS_PER_PROCESS or not _has_room_for(
    _READ_SLOTS.held, _table_footers_running + 1
  ):
    if time.monotonic() + _TABLE_FOOTER_POLL_SECONDS > deadline:
      raise DocumentReadBusyError(_READ_NOT_RUN)
    await asyncio.sleep(_TABLE_FOOTER_POLL_SECONDS)
  _table_footers_running += 1
  try:
    return await anyio.to_thread.run_sync(read, *args, limiter=_table_footer_limiter())
  finally:
    _table_footers_running -= 1


def _table_footer_limit(past: _PastLimit, max_columns: int, max_entries: int) -> str:
  if past.limit == "columns":
    return (
      f"The file has {int(past.detail.get('columns', 0)):,} columns; a table "
      f"file has at most {max_columns:,}."
    )
  if past.limit == "entries":
    return (
      f"The file's footer holds a list of more than {max_entries:,} entries "
      "(its columns, its row groups or its metadata keys), the most a table "
      "file may carry. Write the file with fewer columns or larger row groups."
    )
  if past.limit == "memory":
    return (
      f"The file's footer could not be read within {TABLE_FOOTER_READ_MEMORY_MB} MB "
      "of memory, the most a read of an uploaded file is given. Write the "
      "file with larger row groups."
    )
  return (
    "The file's footer took longer to read than an uploaded file is given: "
    f"{DOCUMENT_READ_TIMEOUT_SECONDS} seconds."
  )


ValueRows = Sequence[tuple[str | None, Sequence[float | None]]]


@dataclass(frozen=True)
class ValuePlaces:
  """Where a table's values sit on their page. A cell is ``(row, column)``,
  both from 1; a box is ``(x0, y0, x1, y1)`` as fractions of the page from its
  top-left corner. ``unplaced`` says why for each value given no box."""

  boxes: dict[tuple[int, int], tuple[float, float, float, float]]
  unplaced: dict[tuple[int, int], str]


class StoredPdfReader:
  """Reads of one stored PDF that its caller holds on disk, for a reader that
  needs more of the file than `DocumentService.read_file_text` gives: its
  page count, the text layer as the pages print it, pages as a PDF of their
  own, and where printed values sit on a page.

  Every read runs in the child process held to the read bounds, under the
  graph's read slot, which is waited for up to ``slot_wait_seconds``. Pages
  are counted before any is read, and a page is measured before it is read.
  Raises `DocumentReadLimitError` for a file past a bound, `DocumentFileError`
  for one that cannot be read as a PDF, and `DocumentReadBusyError` when no
  read could start in time.
  """

  def __init__(
    self,
    graph_id: str,
    document_id: str,
    path: Path,
    *,
    slot_wait_seconds: float = 0.0,
  ) -> None:
    self.graph_id = graph_id
    self.document_id = document_id
    self.path = path
    self.slot_wait_seconds = slot_wait_seconds

  def page_count(self) -> int:
    """How many pages the file has. No page is read."""
    with self._slot():
      return int(self._answer({"read": "count"})["page_count"])

  def page_texts(
    self, pages: Sequence[int], *, seconds: float, leave_large: bool = False
  ) -> dict[int, str | None]:
    """The text layer of each page named (from 1), up to the reader's
    characters a page; a page with no text layer is empty. The file is read
    in as many bounded reads as its text takes, within ``seconds`` in all.

    A page past the decoded size refuses the read, unless ``leave_large``:
    then that page is left unread, its text is None, and the rest are read.
    """
    deadline = time.monotonic() + seconds
    texts: dict[int, str | None] = {}
    remaining = list(pages)
    with self._slot():
      while remaining:
        if time.monotonic() >= deadline:
          raise self._past("time")
        answer = self._answer(
          {
            "read": "layer",
            "pages": remaining,
            "leave_large": leave_large,
            "chars_per_page": DOCUMENT_READ_CHARS_PER_PAGE,
            "chars_per_read": DOCUMENT_READ_CHARS_PER_CALL,
          }
        )
        batch = [
          (int(number), None if text is None else str(text))
          for number, text in answer["pages"]
        ]
        read = sum(len(text or "") for _, text in batch)
        if len(batch) > 1 and read >= DOCUMENT_READ_CHARS_PER_CALL:
          # The call's budget ran out inside its last page; read it again whole.
          batch = batch[:-1]
        if not batch:
          raise self._unreadable()
        texts.update(batch)
        remaining = remaining[len(batch) :]
    return texts

  def subset(self, pages: Sequence[int]) -> bytes:
    """The pages named (from 1), in that order, as a PDF of their own, no
    larger than a stored file may be."""
    request = {"read": "subset", "pages": list(pages), "file_bytes": _MAX_FILE_BYTES}
    with self._slot():
      return self._run(request)

  def places(self, tables: Sequence[tuple[int, ValueRows]]) -> list[ValuePlaces]:
    """Where each table's values are printed. A table is its page (from 1)
    and its rows as printed: a label and the values in column order. One
    answer a table, in order."""
    payload = json.dumps(
      [
        [page, [[label, list(values)] for label, values in rows]]
        for page, rows in tables
      ]
    ).encode()
    with self._slot():
      found = self._answer({"read": "places"}, payload)["tables"]
    return [
      ValuePlaces(
        boxes={(row, column): tuple(box) for row, column, *box in table["boxes"]},
        unplaced={(row, column): why for row, column, why in table["unplaced"]},
      )
      for table in found
    ]

  def _slot(self) -> AbstractContextManager[None]:
    return _read_slot(self.graph_id, time.monotonic() + self.slot_wait_seconds)

  def _answer(self, request: dict[str, Any], payload: bytes = b"") -> dict[str, Any]:
    try:
      answer = json.loads(self._run(request, payload))
    except json.JSONDecodeError as exc:
      raise self._unreadable() from exc
    if not isinstance(answer, dict):
      raise self._unreadable()
    return answer

  def _run(self, request: dict[str, Any], payload: bytes = b"") -> bytes:
    try:
      return _bounded_answer(
        request | {"path": str(self.path)},
        payload=payload,
        name=f"Document {self.document_id}",
        unreadable=f"Document {self.document_id} could not be read as a PDF.",
      )
    except _PastLimit as past:
      raise self._past(past.limit, **past.detail) from past

  def _unreadable(self) -> DocumentFileError:
    return DocumentFileError(f"Document {self.document_id} could not be read as a PDF.")

  def _past(self, limit: str, **detail: Any) -> DocumentReadLimitError:
    name = f"Document {self.document_id}"
    messages = {
      "size": (
        f"{name} holds more than {DOCUMENT_READ_STREAM_MB} MB on page "
        f"{detail.get('page')} once unpacked, the most a read of a stored file "
        "takes from one page."
      ),
      "memory": (
        f"{name} could not be read within {DOCUMENT_READ_MEMORY_MB} MB of "
        "memory, the most a read of a stored file is given."
      ),
      "time": (
        f"{name} took longer to read than a stored file is given: "
        f"{DOCUMENT_READ_TIMEOUT_SECONDS} seconds a read."
      ),
      "past_end": (
        f"{name} has {detail.get('page_count')} pages; {detail.get('pages')} "
        "is past its end."
      ),
      "file_size": (
        f"The pages asked of document {self.document_id} come to more than "
        f"{MAX_DOCUMENT_FILE_MB} MB as a file of their own."
      ),
    }
    return DocumentReadLimitError(
      messages.get(limit, f"{name} could not be read as a PDF."), limit
    )


def _read_pages_to_index(
  graph_id: str, document_id: str, key: str, *, max_pages: int, deadline: float
) -> tuple[int, list[tuple[int, str]]]:
  """A stored PDF's page count and the text of its first ``max_pages`` pages.

  The file is downloaded once and read in as many bounded reads as its text
  takes, under one read slot, which is waited for until ``deadline``. Raises
  what ``_read_pdf_pages`` does, and `DocumentReadBusyError` when the slot or
  the reads do not fit before the deadline.
  """
  with _read_slot(graph_id, deadline), tempfile.TemporaryFile() as pdf:
    _download(key, pdf)

    pages: list[tuple[int, str]] = []
    page_count = 0
    first = 1
    at_most = max_pages
    while first <= max_pages:
      if time.monotonic() >= deadline:
        raise DocumentReadBusyError(
          f"Document {document_id} was not read within its time."
        )
      pdf.seek(0)
      asked = min(at_most, max_pages - first + 1)
      try:
        page_count, batch = _read_pdf_pages(
          document_id, pdf, first_page=first, max_pages=asked
        )
      except DocumentReadBusyError:
        # The read ran out of its own time: fewer pages a read, down to one.
        if asked == 1:
          raise
        at_most = max(1, asked // _INDEX_SMALLER_READ)
        continue
      read = sum(len(body) for _, body in batch)
      if len(batch) > 1 and read >= DOCUMENT_READ_CHARS_PER_CALL:
        # The call's budget ran out inside its last page; read it again whole.
        batch = batch[:-1]
      if not batch:
        break
      pages.extend(batch)
      first = batch[-1][0] + 1
      if first > page_count:
        break
  return page_count, pages


@dataclass(frozen=True)
class FileIndexOutcome:
  """What reading a stored file for search came to: the file's state, the
  pages that got a section, and the pages the file has when it was read."""

  document_id: str
  status: str
  pages_indexed: int = 0
  page_count: int | None = None


# What a file's `file_status` reads as outside the service.
_SEARCH_STATE = {FILE_STORED: "off"}
_SEARCH_NOTES = {
  FILE_INDEXING: (
    "The file is being read for search; its pages appear in search results "
    "when that finishes."
  ),
  FILE_INDEXED_PARTIAL: (
    "Search covers the first pages of this file only. Later pages can still "
    "be read with read-document-file."
  ),
  FILE_NO_TEXT: (
    "The file has no text layer (a scan or a photo), so there is nothing to "
    "search and it does not count toward the document limit."
  ),
  FILE_LIMIT_REACHED: (
    "Search was asked for with the graph at its plan's document limit: the "
    "file is stored and is not searched. Make room, then turn its search on "
    "again."
  ),
  FILE_INDEX_FAILED: (
    "The file could not be read for search. It is stored and can be "
    "downloaded; turn its search on again to retry."
  ),
}


def file_search_state(doc: Document) -> dict[str, str | int | None]:
  """Where a stored file stands with search: ``search`` is ``off`` for a file
  that is only stored, else its state; ``page_count`` is known once the file
  has been read; ``pages_indexed`` are the pages search can find; and
  ``search_note`` says, in a sentence, what a state other than off or indexed
  means for the reader."""
  status = str(doc.file_status or FILE_STORED)
  return {
    "search": _SEARCH_STATE.get(status, status),
    "page_count": doc.file_page_count,
    "pages_indexed": doc.sections_indexed if status in FILE_COUNTED_STATES else 0,
    "search_note": _SEARCH_NOTES.get(status),
  }


def file_info(doc: Document) -> DocumentFileInfo | None:
  """The stored file behind a document, and where it stands with search;
  None for a text document."""
  if not doc.is_file:
    return None
  return DocumentFileInfo.model_validate(
    {
      "file_name": str(doc.file_name),
      "content_type": str(doc.file_content_type),
      "size_bytes": int(doc.file_size_bytes or 0),
      "sha256": str(doc.file_sha256),
      **file_search_state(doc),
    }
  )


def index_stored_file(
  graph_id: str, document_id: str, budget_seconds: float
) -> FileIndexOutcome:
  """Read one stored file for search on a session of its own: what the worker
  task runs. A document deleted since it was queued is not an error."""
  from robosystems.database import SessionFactory

  session = SessionFactory()
  try:
    return DocumentService(session).index_file(
      graph_id, document_id, budget_seconds=budget_seconds * _INDEX_READ_SHARE
    )
  except KeyError:
    return FileIndexOutcome(document_id, "deleted")
  finally:
    session.close()


def fail_file_index(graph_id: str, document_id: str) -> None:
  """Mark a file still waiting to be read as failed; any other state stands."""
  from robosystems.database import SessionFactory

  session = SessionFactory()
  try:
    doc = Document.get_by_id_and_graph(document_id, graph_id, session)
    if doc is not None and doc.file_status == FILE_INDEXING:
      doc.file_status = FILE_INDEX_FAILED
      session.commit()
  finally:
    session.close()


async def queue_file_index(graph_id: str, document_id: str, user_id: str) -> None:
  """Queue the reading of a file whose search was just asked for (its
  ``file_status`` is ``indexing``). A file that cannot be queued is marked
  failed, so it never waits on a task that does not exist."""
  import asyncio

  from robosystems.worker.client import enqueue_task

  try:
    await enqueue_task(FILE_INDEX_TASK, graph_id, user_id, {"document_id": document_id})
  except Exception:
    logger.exception(f"Could not queue document {document_id} to be read for search")
    await asyncio.to_thread(fail_file_index, graph_id, document_id)


@dataclass(frozen=True)
class FileText:
  """Pages of a stored file's text, numbered from 1."""

  document: Document
  page_count: int
  pages: list[tuple[int, str]]


def _check_file_name(file_name: str, content_type: str) -> None:
  """A plain name ending in its type's extension. Raises `DocumentFileError`."""
  try:
    check_upload_file_name(file_name)
  except UploadNameError as exc:
    raise DocumentFileError(str(exc)) from exc
  extensions, _magic = _FILE_TYPES[content_type]
  if not file_name.lower().endswith(extensions):
    raise DocumentFileError(
      f"A {content_type} file's name must end in {' or '.join(extensions)}."
    )


def document_content_type(file_name: str) -> str:
  """The media type a file of this name is stored as. Raises
  `DocumentFileError` for a name no stored type has."""
  for content_type, (extensions, _magic) in _FILE_TYPES.items():
    if file_name.lower().endswith(extensions):
      return content_type
  kinds = ", ".join(e for extensions, _ in _FILE_TYPES.values() for e in extensions)
  raise DocumentFileError(f"{file_name!r} is not a file that can be stored ({kinds}).")


def _file_type_of(file_name: str) -> tuple[str, bytes]:
  """The media type an uploaded file was signed for, and its leading bytes."""
  content_type = document_content_type(file_name)
  return content_type, _FILE_TYPES[content_type][1]


def _attachment(file_name: str) -> str:
  """A Content-Disposition naming the file: plain when the name is ASCII,
  with an ASCII fallback beside the UTF-8 form when it is not."""
  if file_name.isascii():
    return f'attachment; filename="{file_name}"'
  fallback = file_name.encode("ascii", "replace").decode().replace("?", "_")
  return f"attachment; filename=\"{fallback}\"; filename*=UTF-8''{quote(file_name)}"


# An event that still stands. A voided or superseded one no longer rests on
# anything, so its document can go.
_LIVE_EVENT_SQL = "status NOT IN ('voided', 'superseded')"
# What get-document lists of the events a document backs.
_MAX_CITATIONS = 50


@dataclass(frozen=True)
class DocumentCitation:
  """A live event that names a document as its evidence."""

  event_id: str
  event_type: str
  status: str
  occurred_at: str


def document_exists(graph_id: str, document_id: str) -> bool:
  """Whether the document is one of this graph's. The check a ledger write
  makes before naming a document: the two live in different databases, so
  nothing else holds the reference."""
  from robosystems.database import SessionFactory

  with SessionFactory() as platform_session:
    return (
      Document.get_by_id_and_graph(document_id, graph_id, platform_session) is not None
    )


def events_citing(
  graph_id: str, document_id: str, *, limit: int = _MAX_CITATIONS
) -> list[DocumentCitation]:
  """The live events on the graph's books that name the document, newest
  first; none on a graph with no ledger."""
  from robosystems.db.extensions import extensions_session, tenant_schema_exists

  if not tenant_schema_exists(graph_id):
    return []
  with extensions_session(graph_id) as session:
    rows = session.execute(
      text(
        "SELECT id, event_type, status, occurred_at FROM events "
        f"WHERE document_id = :doc AND {_LIVE_EVENT_SQL} "
        "ORDER BY occurred_at DESC, id DESC LIMIT :limit"
      ),
      {"doc": document_id, "limit": limit},
    ).all()
  return [
    DocumentCitation(
      event_id=str(row.id),
      event_type=str(row.event_type),
      status=str(row.status),
      occurred_at=row.occurred_at.isoformat(),
    )
    for row in rows
  ]
