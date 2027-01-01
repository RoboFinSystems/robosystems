"""Content operations (memory, corpus documents, file staging, and a
subgraph's tables and imports) at
``POST /v1/graphs/{graph_id}/operations/{op_name}``.

Same envelope machinery as ``operations.py`` (graph lifecycle), under its own
"Content Operations" tag. Handlers delegate to the operations kernel.
"""

from __future__ import annotations

from fastapi import (
  APIRouter,
  BackgroundTasks,
  Depends,
  Header,
  HTTPException,
  Path,
  status,
)
from sqlalchemy.orm import Session

from robosystems.database import get_async_db_session
from robosystems.middleware.auth.dependencies import get_current_user_with_graph
from robosystems.middleware.graph.types import GRAPH_OR_SUBGRAPH_ID_PATTERN
from robosystems.middleware.operations import (
  IdempotencyCache,
  OperationEnvelope,
  fingerprint_body,
  get_idempotency_cache,
  idempotent_dispatch,
  log_operation_audit,
  wrap_completed,
  wrap_pending,
)
from robosystems.middleware.otel.metrics import endpoint_metrics_decorator
from robosystems.models.api.common import OPERATION_ERROR_RESPONSES
from robosystems.models.api.graphs.operations import (
  AlterSubgraphTableOp,
  CompleteDocumentUploadOp,
  CreateDocumentUploadOp,
  CreateSubgraphImportOp,
  CreateSubgraphNodeTableOp,
  CreateSubgraphRelationshipTableOp,
  DeleteDocumentOp,
  DeleteFileOp,
  DropSubgraphTableOp,
  ForgetOp,
  IndexDocumentOp,
  IngestFileOp,
  RememberOp,
  RunSubgraphImportOp,
  UpdateMemoryOp,
)
from robosystems.models.api.graphs.tables import FileUploadRequest
from robosystems.models.core import User

# One-way import: operations.py never imports this module.
from robosystems.routers.graphs.operations import (
  _AUDIT_EVENT,
  _GRAPH_OPS_PATH,
  _RATE_LIMIT,
  _SUBGRAPH_NO_DOCUMENT_FILES,
  _SUBGRAPH_NO_DOCUMENTS,
  _SUBGRAPH_NO_MEMORY,
  _SUBGRAPH_NO_STAGING,
  _block_subgraph,
  _ctx,
  _dispatch,
)

router = APIRouter()

_CONTENT_OP_TAG = "Content Operations"


def _require_memory_enabled() -> None:
  from robosystems.config import env

  if not env.SEMANTIC_MEMORY_ENABLED:
    raise HTTPException(
      status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
      detail="Semantic memory is not enabled",
    )


def _block_shared_repo(graph_id: str) -> None:
  from robosystems.config.shared_repositories import is_shared_repository_or_subgraph

  if is_shared_repository_or_subgraph(graph_id.lower()):
    raise HTTPException(
      status_code=status.HTTP_403_FORBIDDEN,
      detail="Content operations are not available on shared repositories",
    )


def _require_graph_write_access(graph_id: str, user_id: str) -> None:
  """Require the member/admin write role and a writable subscription state.

  ``get_current_user_with_graph`` lets a viewer through, and
  ``require_graph_access`` checks billing/lifecycle only (no user), so both
  checks are needed.
  """
  from robosystems.database import SessionFactory
  from robosystems.middleware.auth.dependencies import require_graph_write_role
  from robosystems.middleware.billing.enforcement import require_graph_access

  require_graph_write_role(user_id, graph_id)

  session = SessionFactory()
  try:
    require_graph_access(graph_id, session, require_write=True)
  finally:
    session.close()


def _require_search_enabled() -> None:
  from robosystems.config import env

  if not env.SEMANTIC_SEARCH_ENABLED:
    raise HTTPException(
      status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
      detail="Document search is not enabled",
    )


def _resolve_graph_tier(graph_id: str, session) -> str:
  from robosystems.models.core.graph import Graph

  graph = Graph.get_by_id(graph_id, session)
  if graph is None or graph.graph_tier is None:
    raise HTTPException(
      status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
      detail="Unable to determine subscription tier",
    )
  return graph.graph_tier


def _block_main_graph(graph_id: str, detail: str) -> None:
  """Refuse a surface that only a subgraph has (the reverse of `_block_subgraph`)."""
  from robosystems.middleware.graph.utils import is_subgraph

  if not is_subgraph(graph_id):
    raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=detail)


@router.post(
  "/remember",
  response_model=OperationEnvelope,
  operation_id="remember",
  summary="Store a Semantic Memory",
  description="Store a semantic memory in the graph's per-graph memory store. "
  "The text is embedded locally; recall it later via `POST /memory/recall`.",
  tags=[_CONTENT_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/remember",
  method="POST",
  business_event_type="graph_remember",
)
async def remember_op(
  body: RememberOp,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
) -> OperationEnvelope:
  from robosystems.models.api.memory import MemoryCreateRequest
  from robosystems.operations.memory import get_memory_service

  _require_memory_enabled()
  _block_shared_repo(graph_id)
  _block_subgraph(graph_id, _SUBGRAPH_NO_MEMORY)
  _require_graph_write_access(graph_id, str(user.id))

  op_name = "remember"
  user_id = str(user.id)
  ctx = _ctx(
    graph_id=graph_id,
    user_id=user_id,
    op=op_name,
    idempotency_key=idempotency_key,
    body=body,
  )

  async def _runner():
    service = get_memory_service()
    if service is None:  # pragma: no cover - gated above
      raise HTTPException(status_code=503, detail="Semantic memory is not enabled")
    record = await service.remember(
      graph_id,
      MemoryCreateRequest(**body.model_dump()),
      created_by=user_id,
    )
    return record.model_dump(mode="json")

  return await _dispatch(ctx, _runner, cache)


@router.post(
  "/update-memory",
  response_model=OperationEnvelope,
  operation_id="updateMemory",
  summary="Update a Semantic Memory",
  description="Partially update a stored memory by its server-generated id. "
  "Only supplied fields change; the memory is re-embedded when `text` changes.",
  tags=[_CONTENT_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/update-memory",
  method="POST",
  business_event_type="graph_update_memory",
)
async def update_memory_op(
  body: UpdateMemoryOp,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
) -> OperationEnvelope:
  from robosystems.models.api.memory import MemoryUpdateRequest
  from robosystems.operations.memory import get_memory_service

  _require_memory_enabled()
  _block_shared_repo(graph_id)
  _block_subgraph(graph_id, _SUBGRAPH_NO_MEMORY)
  _require_graph_write_access(graph_id, str(user.id))

  op_name = "update-memory"
  user_id = str(user.id)
  ctx = _ctx(
    graph_id=graph_id,
    user_id=user_id,
    op=op_name,
    idempotency_key=idempotency_key,
    body=body,
  )

  async def _runner():
    service = get_memory_service()
    if service is None:  # pragma: no cover - gated above
      raise HTTPException(status_code=503, detail="Semantic memory is not enabled")
    # exclude_unset: the service keys on model_fields_set, so dumping unset
    # fields as None would wipe them.
    record = await service.update_memory(
      graph_id,
      body.memory_id,
      MemoryUpdateRequest(**body.model_dump(exclude={"memory_id"}, exclude_unset=True)),
    )
    if record is None:
      raise HTTPException(status_code=404, detail="Memory not found")
    return record.model_dump(mode="json")

  return await _dispatch(ctx, _runner, cache)


@router.post(
  "/forget",
  response_model=OperationEnvelope,
  operation_id="forget",
  summary="Delete a Semantic Memory",
  description="Delete a semantic memory by its server-generated id.",
  tags=[_CONTENT_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/forget",
  method="POST",
  business_event_type="graph_forget",
)
async def forget_op(
  body: ForgetOp,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
) -> OperationEnvelope:
  from robosystems.operations.memory import get_memory_service

  _require_memory_enabled()
  _block_shared_repo(graph_id)
  # Deliberately not `_block_subgraph`: data a subgraph stored before
  # `remember` was closed must stay removable.
  _require_graph_write_access(graph_id, str(user.id))

  op_name = "forget"
  user_id = str(user.id)
  ctx = _ctx(
    graph_id=graph_id,
    user_id=user_id,
    op=op_name,
    idempotency_key=idempotency_key,
    body=body,
  )

  async def _runner():
    service = get_memory_service()
    if service is None:  # pragma: no cover - gated above
      raise HTTPException(status_code=503, detail="Semantic memory is not enabled")
    result = await service.forget(graph_id, body.memory_id)
    return result.model_dump(mode="json")

  return await _dispatch(ctx, _runner, cache)


@router.post(
  "/index-document",
  response_model=OperationEnvelope,
  operation_id="indexDocument",
  summary="Index a Document",
  description="Create a document (omit `document_id`) or update one (provide it). "
  "Stored in PostgreSQL with the sections search reads. For a stored file, "
  "`search` turns its search on or off: on, its pages are read in the "
  "background and the file counts as one document toward the plan's document "
  "limit; off, its pages leave the search and it stops counting. Not "
  "available on a subgraph: store the document on the parent graph.",
  tags=[_CONTENT_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/index-document",
  method="POST",
  business_event_type="graph_index_document",
)
async def index_document_op(
  body: IndexDocumentOp,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
) -> OperationEnvelope:
  from robosystems.database import SessionFactory
  from robosystems.middleware.operations import run_off_loop
  from robosystems.models.api.search import DocumentUploadRequest
  from robosystems.models.core.document import FILE_INDEXING
  from robosystems.operations.document_service import (
    DocumentService,
    queue_file_index,
  )

  _require_search_enabled()
  _block_shared_repo(graph_id)
  # Reads and `delete-document` stay open on a subgraph, so a document stored
  # there before this was refused can still be read and removed.
  _block_subgraph(graph_id, _SUBGRAPH_NO_DOCUMENTS)
  _require_graph_write_access(graph_id, str(user.id))

  op_name = "index-document"
  user_id = str(user.id)
  ctx = _ctx(
    graph_id=graph_id,
    user_id=user_id,
    op=op_name,
    idempotency_key=idempotency_key,
    body=body,
  )

  # Off the event loop: the service blocks (it embeds and indexes), and the
  # API has one loop.
  def _save():
    session = SessionFactory()
    try:
      service = DocumentService(session)
      if body.document_id:
        kwargs = {
          f: getattr(body, f)
          for f in ("title", "content", "tags", "folder")
          if f in body.model_fields_set
        }
        if body.search is not None:
          kwargs["search"] = body.search
          kwargs["tier"] = _resolve_graph_tier(graph_id, session)
        _doc, response = service.update_document(
          graph_id=graph_id, document_id=body.document_id, **kwargs
        )
      else:
        if body.search is not None:
          raise HTTPException(
            status_code=422,
            detail="search is set on a stored file; a text document is always "
            "searched. Ask for a file's search when completing its upload.",
          )
        if not body.title or body.content is None:
          raise HTTPException(
            status_code=422,
            detail="title and content are required to create a document",
          )
        tier = _resolve_graph_tier(graph_id, session)
        request = DocumentUploadRequest(
          title=body.title,
          content=body.content,
          tags=body.tags,
          folder=body.folder,
          external_id=body.external_id,
        )
        _doc, response = service.create_document(
          graph_id=graph_id, user_id=user.id, request=request, tier=tier
        )
      return response
    except HTTPException:
      raise
    except KeyError as e:
      raise HTTPException(status_code=404, detail=str(e))
    except ValueError as e:
      raise HTTPException(status_code=422, detail=str(e))
    finally:
      session.close()

  async def _runner():
    response = await run_off_loop(_save)
    if body.search and response.file and response.file.search == FILE_INDEXING:
      await queue_file_index(graph_id, response.id, user_id)
    return response.model_dump(mode="json")

  return await _dispatch(ctx, _runner, cache)


@router.post(
  "/create-document-upload",
  response_model=OperationEnvelope,
  operation_id="createDocumentUpload",
  summary="Presign a Document File Upload",
  description="Start uploading a document file: a PDF (a bank statement kept as "
  "evidence for a recorded balance, an invoice) or a PNG or JPEG photo (a "
  "receipt). Returns an upload id and a "
  "presigned URL: PUT the file there with the same Content-Type (and "
  "Content-Length, if declared), then call `complete-document-upload`, which "
  "creates the document. Nothing is recorded until then, and an upload never "
  "completed expires. A stored file never changes once stored. By default it "
  "is not indexed for search and does not count toward the plan's document "
  "limit; `complete-document-upload` takes `search` to index it, which is "
  "what makes it count.",
  tags=[_CONTENT_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/create-document-upload",
  method="POST",
  business_event_type="graph_create_document_upload",
)
async def create_document_upload_op(
  body: CreateDocumentUploadOp,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
) -> OperationEnvelope:
  from robosystems.config.constants import PRESIGNED_URL_EXPIRY_SECONDS
  from robosystems.database import SessionFactory
  from robosystems.models.api.search import DocumentFileUploadResponse
  from robosystems.operations.document_service import (
    DocumentFileError,
    DocumentService,
  )

  # Files are read, listed and deleted through the document surface, which
  # the search flag mounts; a file it could not reach must not be stored.
  _require_search_enabled()
  _block_shared_repo(graph_id)
  _block_subgraph(graph_id, _SUBGRAPH_NO_DOCUMENT_FILES)
  _require_graph_write_access(graph_id, str(user.id))

  ctx = _ctx(
    graph_id=graph_id,
    user_id=str(user.id),
    op="create-document-upload",
    idempotency_key=idempotency_key,
    body=body,
  )

  def _runner():
    session = SessionFactory()
    try:
      upload_id, upload_url = DocumentService(session).begin_file_upload(
        graph_id=graph_id, request=body
      )
    except DocumentFileError as e:
      raise HTTPException(status_code=422, detail=str(e))
    finally:
      session.close()
    return DocumentFileUploadResponse(
      upload_id=upload_id,
      upload_url=upload_url,
      expires_in=PRESIGNED_URL_EXPIRY_SECONDS,
    ).model_dump(mode="json")

  return await _dispatch(ctx, _runner, cache)


@router.post(
  "/complete-document-upload",
  response_model=OperationEnvelope,
  operation_id="completeDocumentUpload",
  summary="Complete a Document File Upload",
  description="Store an uploaded file as a document. The uploaded bytes are "
  "checked against the file's type and size cap and hashed (SHA-256); a file "
  "that fails the check is discarded. Completing the same upload again "
  "returns the document it created. Returns the document.\n\n"
  "With `search` set, the file is also indexed: a PDF's text is read in the "
  "background, each page becomes searchable (`file.search` goes from "
  "`indexing` to `indexed`), and the file counts as one document toward the "
  "plan's document limit. Left unset, the file is stored and read, not "
  "searched, and does not count. At the limit the file is still stored and "
  "`file.search` reads `limit_reached`; a scan or a photo has no text to "
  "index and reads `no_text`, and neither counts.",
  tags=[_CONTENT_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/complete-document-upload",
  method="POST",
  business_event_type="graph_complete_document_upload",
)
async def complete_document_upload_op(
  body: CompleteDocumentUploadOp,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
) -> OperationEnvelope:
  from robosystems.database import SessionFactory
  from robosystems.middleware.operations import run_off_loop
  from robosystems.models.core.document import FILE_INDEXING
  from robosystems.operations.document_service import (
    DocumentFileError,
    DocumentFileNotUploadedError,
    DocumentService,
    queue_file_index,
  )
  from robosystems.routers.graphs.documents import document_to_detail

  _require_search_enabled()
  _block_shared_repo(graph_id)
  _block_subgraph(graph_id, _SUBGRAPH_NO_DOCUMENT_FILES)
  _require_graph_write_access(graph_id, str(user.id))

  ctx = _ctx(
    graph_id=graph_id,
    user_id=str(user.id),
    op="complete-document-upload",
    idempotency_key=idempotency_key,
    body=body,
  )

  async def _runner():
    session = SessionFactory()
    try:
      # Reads and hashes up to the file cap, so not on the event loop.
      tier = _resolve_graph_tier(graph_id, session) if body.search else None
      doc = await run_off_loop(
        DocumentService(session).complete_file_upload,
        graph_id,
        str(user.id),
        body,
        tier,
      )
      detail = document_to_detail(doc)
      if doc.file_status == FILE_INDEXING:
        await queue_file_index(graph_id, str(doc.id), str(user.id))
      return detail.model_dump(mode="json")
    except DocumentFileNotUploadedError as e:
      raise HTTPException(status_code=409, detail=str(e))
    except DocumentFileError as e:
      raise HTTPException(status_code=422, detail=str(e))
    finally:
      session.close()

  return await _dispatch(ctx, _runner, cache)


@router.post(
  "/delete-document",
  response_model=OperationEnvelope,
  operation_id="deleteDocument",
  summary="Delete a Document",
  description="Delete a document and its searchable sections by id.",
  tags=[_CONTENT_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/delete-document",
  method="POST",
  business_event_type="graph_delete_document",
)
async def delete_document_op(
  body: DeleteDocumentOp,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
) -> OperationEnvelope:
  from robosystems.database import SessionFactory
  from robosystems.operations.document_service import (
    DocumentInUseError,
    DocumentService,
  )

  _require_search_enabled()
  _block_shared_repo(graph_id)
  _require_graph_write_access(graph_id, str(user.id))

  op_name = "delete-document"
  user_id = str(user.id)
  ctx = _ctx(
    graph_id=graph_id,
    user_id=user_id,
    op=op_name,
    idempotency_key=idempotency_key,
    body=body,
  )

  def _runner():
    session = SessionFactory()
    try:
      service = DocumentService(session)
      try:
        deleted = service.delete_document(graph_id, body.document_id)
      except DocumentInUseError as e:
        raise HTTPException(status_code=409, detail=str(e))
      if not deleted:
        raise HTTPException(status_code=404, detail="Document not found")
      return {"document_id": body.document_id, "deleted": True}
    finally:
      session.close()

  return await _dispatch(ctx, _runner, cache)


@router.post(
  "/create-file-upload",
  response_model=OperationEnvelope,
  operation_id="createFileUpload",
  summary="Presign a File Upload",
  description="Presign an S3 URL for direct upload and register the file. After "
  "uploading to the returned URL, call `POST /operations/ingest-file` to stage it "
  "into DuckDB. The staging table is auto-created if missing. Not allowed on "
  "entity graphs or shared repositories.",
  tags=[_CONTENT_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/create-file-upload",
  method="POST",
  business_event_type="graph_create_file_upload",
)
async def create_file_upload_op(
  body: FileUploadRequest,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
  db: Session = Depends(get_async_db_session),
) -> OperationEnvelope:
  from robosystems.operations.graph.commands.create_file_upload import (
    create_file_upload_cmd,
  )

  _block_shared_repo(graph_id)
  _block_subgraph(graph_id, _SUBGRAPH_NO_STAGING)
  _require_graph_write_access(graph_id, str(user.id))

  op_name = "create-file-upload"
  user_id = str(user.id)
  ctx = _ctx(
    graph_id=graph_id,
    user_id=user_id,
    op=op_name,
    idempotency_key=idempotency_key,
    body=body,
  )

  async def _runner():
    result = await create_file_upload_cmd(
      graph_id=graph_id, request=body, current_user=user, db=db
    )
    return result.model_dump(mode="json")

  return await _dispatch(ctx, _runner, cache)


@router.post(
  "/ingest-file",
  response_model=OperationEnvelope,
  operation_id="ingestFile",
  summary="Stage an Uploaded File",
  description="Mark an uploaded file ready and stage it into DuckDB. Small files "
  "stage directly (sync); large files stage via a background job (returns a "
  "pending envelope with an `operation_id` to monitor). Set `ingest_to_graph` to "
  "auto-materialize into the graph after staging; that write takes the graph's "
  "materialize lock, so it returns 409 while another materialization of the "
  "graph is running.",
  tags=[_CONTENT_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/ingest-file",
  method="POST",
  business_event_type="graph_ingest_file",
)
async def ingest_file_op(
  body: IngestFileOp,
  background_tasks: BackgroundTasks,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
  db: Session = Depends(get_async_db_session),
) -> OperationEnvelope:
  from robosystems.operations.graph.commands.ingest_file import ingest_file_cmd

  _block_shared_repo(graph_id)
  _block_subgraph(graph_id, _SUBGRAPH_NO_STAGING)
  _require_graph_write_access(graph_id, str(user.id))

  op_name = "ingest-file"
  user_id = str(user.id)
  body_fp = fingerprint_body(body)

  async with idempotent_dispatch(
    cache, user_id, graph_id, op_name, idempotency_key, body_fp
  ) as idem:
    if idem.replay is not None:
      return idem.replay

    result = await ingest_file_cmd(
      graph_id=graph_id,
      file_id=body.file_id,
      ingest_to_graph=body.ingest_to_graph,
      current_user=user,
      db=db,
      background_tasks=background_tasks,
    )

    # Async staging returns an operation_id (pending); direct staging with no
    # follow-on ingest completes inline.
    if result.get("operation_id"):
      envelope = wrap_pending(
        op_name,
        operation_id=result["operation_id"],
        partial_result=result,
        created_by=user_id,
      )
    else:
      envelope = wrap_completed(op_name, result=result, created_by=user_id)

    await idem.record(envelope)

    log_operation_audit(
      operation_name=op_name,
      operation_id=envelope.operation_id,
      user_id=user_id,
      graph_id=graph_id,
      duration_ms=0.0,
      status=envelope.status,
      idempotency_key=idempotency_key,
      event=_AUDIT_EVENT,
    )
    return envelope


@router.post(
  "/delete-file",
  response_model=OperationEnvelope,
  operation_id="deleteFile",
  summary="Delete a File",
  description="Delete an uploaded file and take its rows out of staging: the "
  "file's staging table is rebuilt from the files that remain, or dropped when "
  "none do, and the graph is marked stale. The graph itself keeps the rows "
  "until it is rebuilt. A file that is still being loaded is refused with 409. "
  "When the remaining files are large the rebuild runs in the background and "
  "the result's `status` is `deleting` with an `operation_id` to follow.",
  tags=[_CONTENT_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/delete-file",
  method="POST",
  business_event_type="graph_delete_file",
)
async def delete_file_op(
  body: DeleteFileOp,
  background_tasks: BackgroundTasks,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
  db: Session = Depends(get_async_db_session),
) -> OperationEnvelope:
  from robosystems.operations.graph.commands.delete_file import delete_file_cmd

  _block_shared_repo(graph_id)
  # Deliberately not `_block_subgraph`: files staged before uploads were
  # closed must stay removable.
  _require_graph_write_access(graph_id, str(user.id))

  op_name = "delete-file"
  user_id = str(user.id)
  ctx = _ctx(
    graph_id=graph_id,
    user_id=user_id,
    op=op_name,
    idempotency_key=idempotency_key,
    body=body,
  )

  async def _runner():
    result = await delete_file_cmd(
      graph_id=graph_id,
      file_id=body.file_id,
      cascade=body.cascade,
      current_user=user,
      db=db,
      background_tasks=background_tasks,
    )
    return result.model_dump(mode="json")

  return await _dispatch(ctx, _runner, cache)


# ── A subgraph's tables ─────────────────────────────────────────────────────
#
# Create, change and drop the tables a subgraph's rows go into. Subgraphs only:
# a main graph's schema is rebuilt from its sources.

_SUBGRAPH_SCHEMA_ONLY = (
  "Tables can be created, changed and dropped on subgraphs only. A main "
  "graph's schema is set when the graph is created."
)

_SCHEMA_ERROR_STATUS = {
  "subgraph_required": status.HTTP_403_FORBIDDEN,
  "read_only": status.HTTP_403_FORBIDDEN,
  "no_such_table": status.HTTP_404_NOT_FOUND,
  "no_such_property": status.HTTP_404_NOT_FOUND,
  "table_exists": status.HTTP_409_CONFLICT,
  "property_exists": status.HTTP_409_CONFLICT,
  "primary_key_fixed": status.HTTP_409_CONFLICT,
  "graph_busy": status.HTTP_409_CONFLICT,
  "writes_paused": status.HTTP_503_SERVICE_UNAVAILABLE,
  "lock_unavailable": status.HTTP_503_SERVICE_UNAVAILABLE,
  "graph_tier_outdated": status.HTTP_503_SERVICE_UNAVAILABLE,
}


def _schema_http_error(exc) -> HTTPException:
  headers = (
    {"Retry-After": str(exc.retry_after_seconds)} if exc.retry_after_seconds else None
  )
  return HTTPException(
    status_code=_SCHEMA_ERROR_STATUS.get(exc.code, status.HTTP_400_BAD_REQUEST),
    detail=str(exc),
    headers=headers,
  )


async def _subgraph_schema_op(
  op_name: str,
  body,
  graph_id: str,
  user: User,
  idempotency_key: str | None,
  cache: IdempotencyCache,
  run,
) -> OperationEnvelope:
  from robosystems.operations.graph.subgraph_schema import SubgraphSchemaError

  _block_shared_repo(graph_id)
  _block_main_graph(graph_id, _SUBGRAPH_SCHEMA_ONLY)
  _require_graph_write_access(graph_id, str(user.id))

  ctx = _ctx(
    graph_id=graph_id,
    user_id=str(user.id),
    op=op_name,
    idempotency_key=idempotency_key,
    body=body,
  )

  async def _runner():
    try:
      return await run()
    except SubgraphSchemaError as exc:
      raise _schema_http_error(exc) from exc

  return await _dispatch(ctx, _runner, cache)


@router.post(
  "/create-subgraph-node-table",
  response_model=OperationEnvelope,
  operation_id="createSubgraphNodeTable",
  summary="Create a Subgraph Node Table",
  description="Subgraphs only: refused with 403 on a main graph. Creates a node "
  "table in the subgraph's schema; mark one property `is_primary_key`. A table "
  "that already exists with every requested property answers `created: false`; "
  "one missing any is refused with 409 (add them with `alter-subgraph-table`). "
  "DOUBLE is binary floating point, so keep money as INT64 in minor units.",
  tags=[_CONTENT_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/create-subgraph-node-table",
  method="POST",
  business_event_type="graph_create_subgraph_node_table",
)
async def create_subgraph_node_table_op(
  body: CreateSubgraphNodeTableOp,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
) -> OperationEnvelope:
  from robosystems.operations.graph.subgraph_schema import create_node_table

  return await _subgraph_schema_op(
    "create-subgraph-node-table",
    body,
    graph_id,
    user,
    idempotency_key,
    cache,
    lambda: create_node_table(
      graph_id=graph_id,
      table_name=body.table_name,
      properties=[p.model_dump() for p in body.properties],
    ),
  )


@router.post(
  "/create-subgraph-relationship-table",
  response_model=OperationEnvelope,
  operation_id="createSubgraphRelationshipTable",
  summary="Create a Subgraph Relationship Table",
  description="Subgraphs only: refused with 403 on a main graph. Creates a "
  "relationship table joining `from_node` to `to_node`, in that direction; both "
  "node tables must exist. A table that already exists with the same endpoints "
  "and properties answers `created: false`; other endpoints or new properties "
  "are refused with 409.",
  tags=[_CONTENT_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/create-subgraph-relationship-table",
  method="POST",
  business_event_type="graph_create_subgraph_relationship_table",
)
async def create_subgraph_relationship_table_op(
  body: CreateSubgraphRelationshipTableOp,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
) -> OperationEnvelope:
  from robosystems.operations.graph.subgraph_schema import (
    create_relationship_table,
  )

  return await _subgraph_schema_op(
    "create-subgraph-relationship-table",
    body,
    graph_id,
    user,
    idempotency_key,
    cache,
    lambda: create_relationship_table(
      graph_id=graph_id,
      table_name=body.table_name,
      from_node=body.from_node,
      to_node=body.to_node,
      properties=[p.model_dump() for p in body.properties],
    ),
  )


@router.post(
  "/alter-subgraph-table",
  response_model=OperationEnvelope,
  operation_id="alterSubgraphTable",
  summary="Alter a Subgraph Table",
  description="Subgraphs only: refused with 403 on a main graph. Adds, drops or "
  "renames one property of a subgraph table. An added property is empty on "
  "existing rows; a dropped one takes its values with it. A node table's "
  "primary key cannot be dropped or renamed (409). Returns 409 with "
  "`Retry-After` while an import into the subgraph is running.",
  tags=[_CONTENT_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/alter-subgraph-table",
  method="POST",
  business_event_type="graph_alter_subgraph_table",
)
async def alter_subgraph_table_op(
  body: AlterSubgraphTableOp,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
) -> OperationEnvelope:
  from robosystems.operations.graph.subgraph_schema import alter_table

  return await _subgraph_schema_op(
    "alter-subgraph-table",
    body,
    graph_id,
    user,
    idempotency_key,
    cache,
    lambda: alter_table(
      graph_id=graph_id,
      table_name=body.table_name,
      action=body.action,
      property_name=body.property_name,
      property_type=body.property_type,
      new_property_name=body.new_property_name,
    ),
  )


@router.post(
  "/drop-subgraph-table",
  response_model=OperationEnvelope,
  operation_id="dropSubgraphTable",
  summary="Drop a Subgraph Table",
  description="Subgraphs only: refused with 403 on a main graph. Drops a table "
  "from the subgraph with every row in it; this cannot be undone. A node table "
  "that a relationship table still joins is refused (drop the relationship "
  "table first). Returns 409 with `Retry-After` while an import into the "
  "subgraph is running.",
  tags=[_CONTENT_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/drop-subgraph-table",
  method="POST",
  business_event_type="graph_drop_subgraph_table",
)
async def drop_subgraph_table_op(
  body: DropSubgraphTableOp,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
) -> OperationEnvelope:
  from robosystems.operations.graph.subgraph_schema import drop_table

  return await _subgraph_schema_op(
    "drop-subgraph-table",
    body,
    graph_id,
    user,
    idempotency_key,
    cache,
    lambda: drop_table(graph_id=graph_id, table_name=body.table_name),
  )


# ── Bulk import into a subgraph's tables ────────────────────────────────────
#
# The reverse of the staging gate: a subgraph is written to in place, so its
# import appends to the live tables, and a main graph keeps the staging
# pipeline, whose rebuild would discard an append.

_SUBGRAPH_IMPORT_ONLY = (
  "Subgraph imports are available on subgraphs only. A main graph is loaded "
  "through the staging pipeline: create-file-upload, then ingest-file."
)


def _import_http_error(exc: Exception) -> HTTPException:
  from robosystems.operations.graph.subgraph_import import SubgraphImportRefused

  if not isinstance(exc, SubgraphImportRefused):
    return HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=str(exc))
  code = (
    status.HTTP_409_CONFLICT
    if exc.code == "import_in_progress"
    else status.HTTP_503_SERVICE_UNAVAILABLE
  )
  headers = (
    {"Retry-After": str(exc.retry_after_seconds)} if exc.retry_after_seconds else None
  )
  return HTTPException(status_code=code, detail=str(exc), headers=headers)


@router.post(
  "/create-subgraph-import",
  response_model=OperationEnvelope,
  operation_id="createSubgraphImport",
  summary="Start a Subgraph Import",
  description="Subgraphs only: refused with 403 on a main graph, which loads "
  "through `create-file-upload` and `ingest-file`. Starts a bulk load of rows "
  "into the subgraph's own tables: one presigned Parquet upload per table, under "
  "one `import_id`. PUT each file with the returned `content_type`, then call "
  "`POST /operations/run-subgraph-import`. A node table's file carries "
  "`identifier` and its properties; a relationship table's carries `from` and "
  "`to` (the two nodes' identifiers), then its properties. Every table named "
  "must already exist in the subgraph.",
  tags=[_CONTENT_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/create-subgraph-import",
  method="POST",
  business_event_type="graph_create_subgraph_import",
)
async def create_subgraph_import_op(
  body: CreateSubgraphImportOp,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
) -> OperationEnvelope:
  from robosystems.operations.graph.subgraph_import import (
    SubgraphImportError,
    start_import,
  )

  _block_shared_repo(graph_id)
  _block_main_graph(graph_id, _SUBGRAPH_IMPORT_ONLY)
  _require_graph_write_access(graph_id, str(user.id))

  op_name = "create-subgraph-import"
  user_id = str(user.id)
  ctx = _ctx(
    graph_id=graph_id,
    user_id=user_id,
    op=op_name,
    idempotency_key=idempotency_key,
    body=body,
  )

  async def _runner():
    try:
      return await start_import(graph_id=graph_id, user_id=user_id, tables=body.tables)
    except SubgraphImportError as exc:
      raise _import_http_error(exc) from exc

  return await _dispatch(ctx, _runner, cache)


@router.post(
  "/run-subgraph-import",
  response_model=OperationEnvelope,
  operation_id="runSubgraphImport",
  summary="Run a Subgraph Import",
  description="Subgraphs only: refused with 403 on a main graph. Appends each "
  "file uploaded for a `create-subgraph-import` to its table in the subgraph, "
  "node tables before relationship tables. Rows are added, never replaced: a node whose "
  "key is already present is skipped, and so is a relationship between "
  "two nodes that already have one in that table, so repeating a table is safe. "
  "Each table's result has a `status` (`imported`, `not_uploaded`, "
  "`no_such_table` or `failed`) and `rows_ingested`, plus `values_nulled` and a "
  "`warning` when values could not be read as their column's type and were "
  "stored as empty. The call stops between tables after about "
  "20 seconds; while `done` is false, call again with `tables` set to "
  "`remaining`. Returns 409 while another import or materialization of the "
  "subgraph is running.",
  tags=[_CONTENT_OP_TAG],
  dependencies=[_RATE_LIMIT],
  responses={**OPERATION_ERROR_RESPONSES},
)
@endpoint_metrics_decorator(
  f"{_GRAPH_OPS_PATH}/run-subgraph-import",
  method="POST",
  business_event_type="graph_run_subgraph_import",
)
async def run_subgraph_import_op(
  body: RunSubgraphImportOp,
  graph_id: str = Path(..., pattern=GRAPH_OR_SUBGRAPH_ID_PATTERN),
  user: User = Depends(get_current_user_with_graph),
  idempotency_key: str | None = Header(None, alias="Idempotency-Key"),
  cache: IdempotencyCache = Depends(get_idempotency_cache),
) -> OperationEnvelope:
  from robosystems.operations.graph.subgraph_import import (
    SubgraphImportError,
    SubgraphImportRefused,
    run_import,
  )

  _block_shared_repo(graph_id)
  _block_main_graph(graph_id, _SUBGRAPH_IMPORT_ONLY)
  _require_graph_write_access(graph_id, str(user.id))

  op_name = "run-subgraph-import"
  user_id = str(user.id)
  ctx = _ctx(
    graph_id=graph_id,
    user_id=user_id,
    op=op_name,
    idempotency_key=idempotency_key,
    body=body,
  )

  async def _runner():
    try:
      return await run_import(
        graph_id=graph_id,
        user_id=user_id,
        import_id=body.import_id,
        tables=body.tables,
      )
    except (SubgraphImportError, SubgraphImportRefused) as exc:
      raise _import_http_error(exc) from exc

  return await _dispatch(ctx, _runner, cache)
