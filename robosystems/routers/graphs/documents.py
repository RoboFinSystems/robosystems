"""Document reads for user graph documents: list, detail, and a stored
document file's download link.

Source of truth is PostgreSQL, which also holds the sections search reads; a
stored file lives in the user-data bucket and is indexed only when its
uploader asks for search.
"""

import logging

from fastapi import APIRouter, Depends, HTTPException
from starlette import status as http_status

from robosystems.database import SessionFactory
from robosystems.middleware.auth.dependencies import get_current_user_with_graph
from robosystems.middleware.rate_limits import subscription_aware_rate_limit_dependency
from robosystems.models.api.common import RESOURCE_ERROR_RESPONSES
from robosystems.models.api.search import (
  DocumentDetailResponse,
  DocumentEvidence,
  DocumentFileDownloadResponse,
  DocumentFileInfo,
  DocumentListItem,
  DocumentListResponse,
)
from robosystems.models.core import User
from robosystems.models.core.document import Document
from robosystems.operations.document_service import DocumentService

logger = logging.getLogger(__name__)

router = APIRouter(
  prefix="/documents",
  tags=["Documents"],
  dependencies=[Depends(subscription_aware_rate_limit_dependency)],
)


def _block_shared_repository(graph_id: str) -> None:
  """Block document operations on shared repository graphs."""
  from robosystems.config.shared_repositories import (
    is_shared_repository_or_subgraph,
  )

  if is_shared_repository_or_subgraph(graph_id):
    raise HTTPException(
      status_code=http_status.HTTP_403_FORBIDDEN,
      detail="Document operations are not allowed on shared repository graphs",
    )


def _enforce_graph_access(graph_id: str, require_write: bool = False) -> None:
  """require_graph_access on a fresh session."""
  from robosystems.middleware.billing.enforcement import require_graph_access

  session = SessionFactory()
  try:
    require_graph_access(graph_id, session, require_write=require_write)
  finally:
    session.close()


def _file_info(doc: Document) -> DocumentFileInfo | None:
  from robosystems.operations.document_service import file_info

  return file_info(doc)


def _stored_file(doc: Document) -> DocumentFileInfo:
  info = _file_info(doc)
  if info is None:
    raise ValueError(f"Document {doc.id} has no stored file")
  return info


def _document_to_list_item(doc: Document) -> DocumentListItem:
  """Convert a Document model to a DocumentListItem."""
  return DocumentListItem(
    id=doc.id,
    document_title=doc.title,
    section_count=doc.sections_indexed,
    source_type=doc.source_type,
    folder=doc.folder,
    tags=doc.tags,
    file=_file_info(doc),
    created_at=doc.created_at.isoformat() if doc.created_at else "",
    updated_at=doc.updated_at.isoformat() if doc.updated_at else "",
  )


def document_to_detail(
  doc: Document, evidence_for: list[DocumentEvidence] | None = None
) -> DocumentDetailResponse:
  """Convert a Document model to a DocumentDetailResponse."""
  return DocumentDetailResponse(
    id=doc.id,
    graph_id=doc.graph_id,
    user_id=doc.user_id,
    title=doc.title,
    content=doc.content,
    tags=doc.tags,
    folder=doc.folder,
    external_id=doc.external_id,
    source_type=doc.source_type,
    source_provider=doc.source_provider,
    sections_indexed=doc.sections_indexed,
    file=_file_info(doc),
    evidence_for=evidence_for or [],
    created_at=doc.created_at.isoformat() if doc.created_at else "",
    updated_at=doc.updated_at.isoformat() if doc.updated_at else "",
  )


def _evidence_for(graph_id: str, document_id: str) -> list[DocumentEvidence]:
  from robosystems.operations.document_service import events_citing

  return [
    DocumentEvidence(**citation.__dict__)
    for citation in events_citing(graph_id, document_id)
  ]


@router.get(
  "",
  summary="List Documents",
  operation_id="listDocuments",
  responses={**RESOURCE_ERROR_RESPONSES},
)
async def list_documents(
  graph_id: str,
  source_type: str | None = None,
  current_user: User = Depends(get_current_user_with_graph),
) -> DocumentListResponse:
  _block_shared_repository(graph_id)
  _enforce_graph_access(graph_id)
  session = SessionFactory()
  try:
    service = DocumentService(session)
    docs = service.list_documents(graph_id, source_type)
    return DocumentListResponse(
      total=len(docs),
      documents=[_document_to_list_item(d) for d in docs],
      graph_id=graph_id,
    )
  finally:
    session.close()


@router.get(
  "/{document_id}",
  summary="Get Document",
  operation_id="getDocument",
  responses={**RESOURCE_ERROR_RESPONSES},
)
async def get_document(
  graph_id: str,
  document_id: str,
  current_user: User = Depends(get_current_user_with_graph),
) -> DocumentDetailResponse:
  _block_shared_repository(graph_id)
  _enforce_graph_access(graph_id)
  session = SessionFactory()
  try:
    service = DocumentService(session)
    doc = service.get_document(graph_id, document_id)
    if doc is None:
      raise HTTPException(status_code=404, detail="Document not found")
    return document_to_detail(doc, _evidence_for(graph_id, str(doc.id)))
  finally:
    session.close()


@router.get(
  "/{document_id}/file",
  summary="Download Document File",
  operation_id="getDocumentFile",
  description="A short-lived link to a document's stored file, such as the "
  "statement PDF behind a recorded balance.",
  responses={**RESOURCE_ERROR_RESPONSES},
)
async def get_document_file(
  graph_id: str,
  document_id: str,
  current_user: User = Depends(get_current_user_with_graph),
) -> DocumentFileDownloadResponse:
  from robosystems.config.constants import DOCUMENT_DOWNLOAD_EXPIRY_SECONDS
  from robosystems.operations.document_service import DocumentFileError

  _block_shared_repository(graph_id)
  _enforce_graph_access(graph_id)
  session = SessionFactory()
  try:
    doc, url = DocumentService(session).file_download_url(graph_id, document_id)
    return DocumentFileDownloadResponse(
      document_id=str(doc.id),
      download_url=url,
      expires_in=DOCUMENT_DOWNLOAD_EXPIRY_SECONDS,
      file=_stored_file(doc),
    )
  except KeyError:
    raise HTTPException(status_code=404, detail="Document not found")
  except DocumentFileError as e:
    raise HTTPException(status_code=404, detail=str(e))
  finally:
    session.close()
