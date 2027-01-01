"""Tests for the document content-ops (index-document / delete-document).

These moved off the bespoke `/documents` write routes onto the operation
envelope; they mirror the memory remember/forget op shape.
"""

import threading
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException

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
  IndexDocumentOp,
  IngestFileOp,
  RunSubgraphImportOp,
  UpdateMemoryOp,
)
from robosystems.models.api.graphs.tables import (
  DeleteFileResponse,
  FileUploadRequest,
  FileUploadResponse,
)
from robosystems.models.api.search import DocumentUploadResponse
from robosystems.routers.graphs.content_ops import (
  alter_subgraph_table_op,
  complete_document_upload_op,
  create_document_upload_op,
  create_file_upload_op,
  create_subgraph_import_op,
  create_subgraph_node_table_op,
  create_subgraph_relationship_table_op,
  delete_document_op,
  delete_file_op,
  drop_subgraph_table_op,
  index_document_op,
  ingest_file_op,
  run_subgraph_import_op,
  update_memory_op,
)

MODULE = "robosystems.routers.graphs.content_ops"
INGEST_CMD = "robosystems.operations.graph.commands.ingest_file.ingest_file_cmd"
DELETE_FILE_CMD = "robosystems.operations.graph.commands.delete_file.delete_file_cmd"
CREATE_UPLOAD_CMD = (
  "robosystems.operations.graph.commands.create_file_upload.create_file_upload_cmd"
)


def _user():
  u = MagicMock()
  u.id = "usr_1"
  return u


def _upload_response():
  return DocumentUploadResponse(
    id="doc_1",
    document_id="udoc_1",
    sections_indexed=1,
    total_content_length=10,
    section_ids=["udoc_1_0"],
  )


def _guards():
  return (
    patch(f"{MODULE}._require_search_enabled"),
    patch(f"{MODULE}._block_shared_repo"),
    patch(f"{MODULE}._require_graph_write_access"),
  )


async def test_index_document_create():
  body = IndexDocumentOp(title="T", content="C", tags=["a"])
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch(f"{MODULE}._resolve_graph_tier", return_value="ladybug-standard"),
    patch("robosystems.database.SessionFactory", return_value=MagicMock()),
    patch("robosystems.operations.document_service.DocumentService") as svc,
  ):
    svc.return_value.create_document.return_value = (MagicMock(), _upload_response())
    env = await index_document_op(
      body, graph_id="kg_test", user=_user(), idempotency_key=None, cache=MagicMock()
    )
  assert env.status == "completed"
  assert env.result["document_id"] == "udoc_1"
  svc.return_value.create_document.assert_called_once()
  svc.return_value.update_document.assert_not_called()


async def test_index_document_update_when_id_present():
  body = IndexDocumentOp(document_id="doc_1", title="new title")
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch("robosystems.database.SessionFactory", return_value=MagicMock()),
    patch("robosystems.operations.document_service.DocumentService") as svc,
  ):
    svc.return_value.update_document.return_value = (MagicMock(), _upload_response())
    env = await index_document_op(
      body, graph_id="kg_test", user=_user(), idempotency_key=None, cache=MagicMock()
    )
  assert env.status == "completed"
  # only the provided field is forwarded (partial update), scoped to the graph
  _, kwargs = svc.return_value.update_document.call_args
  assert kwargs == {
    "graph_id": "kg_test",
    "document_id": "doc_1",
    "title": "new title",
  }
  svc.return_value.create_document.assert_not_called()


async def test_index_document_create_requires_title_and_content():
  body = IndexDocumentOp(title="only title")  # no content
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch("robosystems.database.SessionFactory", return_value=MagicMock()),
    patch("robosystems.operations.document_service.DocumentService"),
  ):
    with pytest.raises(HTTPException) as e:
      await index_document_op(
        body, graph_id="kg_test", user=_user(), idempotency_key=None, cache=MagicMock()
      )
  assert e.value.status_code == 422


async def test_delete_document():
  body = DeleteDocumentOp(document_id="doc_1")
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch("robosystems.database.SessionFactory", return_value=MagicMock()),
    patch("robosystems.operations.document_service.DocumentService") as svc,
  ):
    svc.return_value.delete_document.return_value = True
    env = await delete_document_op(
      body, graph_id="kg_test", user=_user(), idempotency_key=None, cache=MagicMock()
    )
  assert env.status == "completed"
  assert env.result == {"document_id": "doc_1", "deleted": True}


async def test_delete_document_404_when_missing():
  body = DeleteDocumentOp(document_id="doc_missing")
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch("robosystems.database.SessionFactory", return_value=MagicMock()),
    patch("robosystems.operations.document_service.DocumentService") as svc,
  ):
    svc.return_value.delete_document.return_value = False
    with pytest.raises(HTTPException) as e:
      await delete_document_op(
        body, graph_id="kg_test", user=_user(), idempotency_key=None, cache=MagicMock()
      )
  assert e.value.status_code == 404


def test_index_document_title_capped_at_500():
  # matches the documents.title String(500) DB column — over-long titles must
  # fail validation (clean 422), not slip through to a DB-layer error.
  from pydantic import ValidationError

  IndexDocumentOp(title="x" * 500, content="c")  # ok
  with pytest.raises(ValidationError):
    IndexDocumentOp(title="x" * 501, content="c")


async def test_ingest_file_async_when_operation_id():
  body = IngestFileOp(file_id="gf_1", ingest_to_graph=True)
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch(
      INGEST_CMD,
      new=AsyncMock(
        return_value={"status": "queued", "operation_id": "op_x", "file_id": "gf_1"}
      ),
    ),
  ):
    env = await ingest_file_op(
      body,
      background_tasks=MagicMock(),
      graph_id="kg_test",
      user=_user(),
      idempotency_key=None,
      cache=MagicMock(),
      db=MagicMock(),
    )
  assert env.status == "pending"
  assert env.operation_id == "op_x"


async def test_ingest_file_completed_when_no_operation_id():
  body = IngestFileOp(file_id="gf_1")
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch(
      INGEST_CMD,
      new=AsyncMock(
        return_value={"status": "success", "staged": True, "file_id": "gf_1"}
      ),
    ),
  ):
    env = await ingest_file_op(
      body,
      background_tasks=MagicMock(),
      graph_id="kg_test",
      user=_user(),
      idempotency_key=None,
      cache=MagicMock(),
      db=MagicMock(),
    )
  assert env.status == "completed"
  assert env.result["staged"] is True


async def test_delete_file():
  body = DeleteFileOp(file_id="gf_1", cascade=True)
  resp = DeleteFileResponse(
    status="deleted",
    file_id="gf_1",
    file_name="x.parquet",
    message="ok",
    cascade_deleted=True,
    tables_affected=["T"],
    graph_marked_stale=True,
  )
  g1, g2, g3 = _guards()
  with g1, g2, g3, patch(DELETE_FILE_CMD, new=AsyncMock(return_value=resp)):
    env = await delete_file_op(
      body,
      background_tasks=MagicMock(),
      graph_id="kg_test",
      user=_user(),
      idempotency_key=None,
      cache=MagicMock(),
      db=MagicMock(),
    )
  assert env.status == "completed"
  assert env.result["file_id"] == "gf_1"
  assert env.result["cascade_deleted"] is True


async def test_update_memory_op():
  body = UpdateMemoryOp(memory_id="mem_" + "0" * 32, text="revised note")
  record = MagicMock()
  record.model_dump.return_value = {
    "memory_id": "mem_" + "0" * 32,
    "text": "revised note",
  }
  client = MagicMock()
  client.close = AsyncMock()
  service = MagicMock()
  service.update_memory = AsyncMock(return_value=record)
  with (
    patch(f"{MODULE}._require_memory_enabled"),
    patch(f"{MODULE}._block_shared_repo"),
    patch(f"{MODULE}._require_graph_write_access"),
    patch(
      "robosystems.graph_api.client.factory.get_graph_client",
      new=AsyncMock(return_value=client),
    ),
    patch("robosystems.operations.memory.get_memory_service", return_value=service),
  ):
    env = await update_memory_op(
      body, graph_id="kg_test", user=_user(), idempotency_key=None, cache=MagicMock()
    )
  assert env.status == "completed"
  assert env.result["text"] == "revised note"
  service.update_memory.assert_awaited_once()
  # Partial update: only the field the caller set is forwarded — unset fields
  # must NOT be sent (else the service wipes memory_type/tags/... to NULL).
  forwarded = service.update_memory.call_args.args[2]
  assert forwarded.model_fields_set == {"text"}


async def test_update_memory_op_404_when_missing():
  body = UpdateMemoryOp(memory_id="mem_" + "0" * 32, text="x")
  client = MagicMock()
  client.close = AsyncMock()
  service = MagicMock()
  service.update_memory = AsyncMock(return_value=None)
  with (
    patch(f"{MODULE}._require_memory_enabled"),
    patch(f"{MODULE}._block_shared_repo"),
    patch(f"{MODULE}._require_graph_write_access"),
    patch(
      "robosystems.graph_api.client.factory.get_graph_client",
      new=AsyncMock(return_value=client),
    ),
    patch("robosystems.operations.memory.get_memory_service", return_value=service),
  ):
    with pytest.raises(HTTPException) as e:
      await update_memory_op(
        body, graph_id="kg_test", user=_user(), idempotency_key=None, cache=MagicMock()
      )
  assert e.value.status_code == 404


async def test_create_file_upload_op():
  body = FileUploadRequest(
    file_name="x.parquet", table_name="t", content_type="application/x-parquet"
  )
  resp = FileUploadResponse(
    upload_url="https://s3.example/presigned",
    expires_in=3600,
    file_id="gf_1",
    s3_key="user-staging/u/kg_test/t/gf_1/x.parquet",
  )
  with (
    patch(f"{MODULE}._block_shared_repo"),
    patch(f"{MODULE}._require_graph_write_access"),
    patch(CREATE_UPLOAD_CMD, new=AsyncMock(return_value=resp)),
  ):
    env = await create_file_upload_op(
      body,
      graph_id="kg_test",
      user=_user(),
      idempotency_key=None,
      cache=MagicMock(),
      db=MagicMock(),
    )
  assert env.status == "completed"
  assert env.result == {
    "upload_url": "https://s3.example/presigned",
    "expires_in": 3600,
    "file_id": "gf_1",
    "s3_key": "user-staging/u/kg_test/t/gf_1/x.parquet",
  }


async def test_create_file_upload_op_enforces_write_role():
  # A read-only viewer must be rejected by the write-role gate BEFORE the
  # command runs — create-file-upload previously skipped this gate.
  body = FileUploadRequest(
    file_name="x.parquet", table_name="t", content_type="application/x-parquet"
  )
  cmd = AsyncMock()
  with (
    patch(f"{MODULE}._block_shared_repo"),
    patch(
      f"{MODULE}._require_graph_write_access",
      side_effect=HTTPException(status_code=403, detail="read-only"),
    ),
    patch(CREATE_UPLOAD_CMD, new=cmd),
  ):
    with pytest.raises(HTTPException) as e:
      await create_file_upload_op(
        body,
        graph_id="kg_test",
        user=_user(),
        idempotency_key=None,
        cache=MagicMock(),
        db=MagicMock(),
      )
  assert e.value.status_code == 403
  cmd.assert_not_awaited()


# ── Subgraph gates ─────────────────────────────────────────────────────────
#
# A subgraph is the direct-write surface: raw Cypher and schema extension,
# which the parent graph refuses. The staging pipeline is the parent's write
# path and rebuilds the database into a `-wip` copy that it renames over the
# active one — so pointing both at one database means the swap silently
# discards every direct write made since staging. These assert the gate fires
# before any command runs, on REST and on the MCP mirror.

SUBGRAPH_ID = "kg19ed34f81c37ba3f31fa_entities"
PARENT_ID = "kg19ed34f81c37ba3f31fa"


async def test_ingest_file_blocked_on_subgraph():
  cmd = AsyncMock()
  with (
    patch(f"{MODULE}._block_shared_repo"),
    patch(f"{MODULE}._require_graph_write_access"),
    patch(INGEST_CMD, new=cmd),
  ):
    with pytest.raises(HTTPException) as e:
      await ingest_file_op(
        IngestFileOp(file_id="gf_1"),
        background_tasks=MagicMock(),
        graph_id=SUBGRAPH_ID,
        user=_user(),
        idempotency_key=None,
        cache=MagicMock(),
        db=MagicMock(),
      )
  assert e.value.status_code == 403
  assert "staging" in e.value.detail.lower()
  cmd.assert_not_awaited()


async def test_create_file_upload_blocked_on_subgraph():
  cmd = AsyncMock()
  body = FileUploadRequest(
    file_name="x.parquet", table_name="t", content_type="application/x-parquet"
  )
  with (
    patch(f"{MODULE}._block_shared_repo"),
    patch(f"{MODULE}._require_graph_write_access"),
    patch(CREATE_UPLOAD_CMD, new=cmd),
  ):
    with pytest.raises(HTTPException) as e:
      await create_file_upload_op(
        body,
        graph_id=SUBGRAPH_ID,
        user=_user(),
        idempotency_key=None,
        cache=MagicMock(),
        db=MagicMock(),
      )
  assert e.value.status_code == 403
  cmd.assert_not_awaited()


async def test_update_memory_blocked_on_subgraph():
  with (
    patch(f"{MODULE}._require_memory_enabled"),
    patch(f"{MODULE}._block_shared_repo"),
    patch(f"{MODULE}._require_graph_write_access"),
  ):
    with pytest.raises(HTTPException) as e:
      await update_memory_op(
        UpdateMemoryOp(memory_id="mem_" + "0" * 32, text="hi"),
        graph_id=SUBGRAPH_ID,
        user=_user(),
        idempotency_key=None,
        cache=MagicMock(),
      )
  assert e.value.status_code == 403
  assert "memory" in e.value.detail.lower()


@pytest.mark.parametrize(
  "body",
  [
    IndexDocumentOp(title="T", content="C"),
    IndexDocumentOp(document_id="doc_1", title="new title"),
  ],
  ids=["create", "update"],
)
async def test_index_document_blocked_on_subgraph(body):
  with (
    patch(f"{MODULE}._require_search_enabled"),
    patch(f"{MODULE}._block_shared_repo"),
    patch(f"{MODULE}._require_graph_write_access"),
    patch("robosystems.operations.document_service.DocumentService") as service,
  ):
    with pytest.raises(HTTPException) as e:
      await index_document_op(
        body,
        graph_id=SUBGRAPH_ID,
        user=_user(),
        idempotency_key=None,
        cache=MagicMock(),
      )
  assert e.value.status_code == 403
  assert "parent graph" in e.value.detail
  service.assert_not_called()


async def test_delete_document_still_allowed_on_subgraph():
  """A document stored on a subgraph before writes were refused can go."""
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch("robosystems.database.SessionFactory", return_value=MagicMock()),
    patch("robosystems.operations.document_service.DocumentService") as svc,
  ):
    svc.return_value.delete_document.return_value = True
    env = await delete_document_op(
      DeleteDocumentOp(document_id="doc_1"),
      graph_id=SUBGRAPH_ID,
      user=_user(),
      idempotency_key=None,
      cache=MagicMock(),
    )
  assert env.status == "completed"
  svc.return_value.delete_document.assert_called_once()


async def test_delete_file_still_allowed_on_subgraph():
  """The way out stays open — closing it would strand data already staged."""
  resp = DeleteFileResponse(
    status="deleted",
    file_id="gf_1",
    file_name="x.parquet",
    message="ok",
    cascade_deleted=False,
    tables_affected=[],
    graph_marked_stale=False,
  )
  with (
    patch(f"{MODULE}._block_shared_repo"),
    patch(f"{MODULE}._require_graph_write_access"),
    patch(DELETE_FILE_CMD, new=AsyncMock(return_value=resp)),
  ):
    env = await delete_file_op(
      DeleteFileOp(file_id="gf_1", cascade=False),
      background_tasks=MagicMock(),
      graph_id=SUBGRAPH_ID,
      user=_user(),
      idempotency_key=None,
      cache=MagicMock(),
      db=MagicMock(),
    )
  assert env.status == "completed"


async def test_parent_graph_is_unaffected():
  """The gate keys on subgraph-ness, not on the id merely containing `_`."""
  resp = FileUploadResponse(
    upload_url="https://s3.example/presigned",
    expires_in=3600,
    file_id="gf_1",
    s3_key="user-staging/u/kg/t/gf_1/x.parquet",
  )
  body = FileUploadRequest(
    file_name="x.parquet", table_name="t", content_type="application/x-parquet"
  )
  with (
    patch(f"{MODULE}._block_shared_repo"),
    patch(f"{MODULE}._require_graph_write_access"),
    patch(CREATE_UPLOAD_CMD, new=AsyncMock(return_value=resp)),
  ):
    env = await create_file_upload_op(
      body,
      graph_id=PARENT_ID,
      user=_user(),
      idempotency_key=None,
      cache=MagicMock(),
      db=MagicMock(),
    )
  assert env.status == "completed"


# ── Document files ─────────────────────────────────────────────────────────

_SERVICE = "robosystems.operations.document_service.DocumentService"
_QUEUE = "robosystems.operations.document_service.queue_file_index"


def _stored_file():
  from datetime import UTC, datetime

  from robosystems.models.core.document import Document

  doc = MagicMock(spec=Document)
  for k, v in {
    "id": "doc_1",
    "graph_id": "kg_test",
    "user_id": "usr_1",
    "title": "Checking, Sept",
    "content": "",
    "tags": None,
    "folder": "statements",
    "external_id": None,
    "source_type": "uploaded_file",
    "source_provider": None,
    "sections_indexed": 0,
    "is_file": True,
    "file_name": "sep.pdf",
    "file_content_type": "application/pdf",
    "file_size_bytes": 2048,
    "file_sha256": "cd" * 32,
    "file_status": "stored",
    "file_page_count": None,
    "created_at": datetime(2026, 10, 9, tzinfo=UTC),
    "updated_at": datetime(2026, 10, 9, tzinfo=UTC),
  }.items():
    setattr(doc, k, v)
  return doc


async def _run(op, body):
  return await op(
    body, graph_id="kg_test", user=_user(), idempotency_key=None, cache=MagicMock()
  )


def _upload_body():
  return CreateDocumentUploadOp(file_name="sep.pdf", file_size_bytes=2048)


_UPLOAD_ID = "upl_01M4HXRVFZ66AF7CYHHF85AFRR"


def _complete_body():
  return CompleteDocumentUploadOp(upload_id=_UPLOAD_ID, title="Checking, Sept")


async def test_create_document_upload_returns_the_url_to_put_to():
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch("robosystems.database.SessionFactory", return_value=MagicMock()),
    patch(_SERVICE) as svc,
  ):
    svc.return_value.begin_file_upload.return_value = (
      _UPLOAD_ID,
      "https://s3.example/put",
    )
    env = await _run(create_document_upload_op, _upload_body())

  assert env.status == "completed"
  assert env.result == {
    "upload_id": _UPLOAD_ID,
    "upload_url": "https://s3.example/put",
    "expires_in": 3600,
  }


async def test_create_document_upload_is_gated_on_the_document_surface():
  """Files are read and deleted through the document routes the search flag
  mounts, so the same flag gates storing one."""
  with (
    patch(
      f"{MODULE}._require_search_enabled",
      side_effect=HTTPException(status_code=503, detail="off"),
    ),
    patch(_SERVICE) as svc,
  ):
    with pytest.raises(HTTPException) as e:
      await _run(create_document_upload_op, _upload_body())
  assert e.value.status_code == 503
  svc.return_value.begin_file_upload.assert_not_called()


async def test_create_document_upload_is_refused_on_a_subgraph():
  g1, g2, g3 = _guards()
  with g1, g2, g3, patch(_SERVICE) as svc:
    with pytest.raises(HTTPException) as e:
      await create_document_upload_op(
        _upload_body(),
        graph_id="kg1234567890abcdef_dev",
        user=_user(),
        idempotency_key=None,
        cache=MagicMock(),
      )
  assert e.value.status_code == 403
  svc.return_value.begin_file_upload.assert_not_called()


async def test_create_document_upload_needs_write_access():
  with (
    patch(f"{MODULE}._require_search_enabled"),
    patch(f"{MODULE}._block_shared_repo"),
    patch(
      f"{MODULE}._require_graph_write_access",
      side_effect=HTTPException(status_code=403, detail="read only"),
    ),
    patch(_SERVICE) as svc,
  ):
    with pytest.raises(HTTPException) as e:
      await _run(create_document_upload_op, _upload_body())

  assert e.value.status_code == 403
  svc.return_value.begin_file_upload.assert_not_called()


def test_an_upload_larger_than_the_cap_is_refused_before_any_url():
  from pydantic import ValidationError

  with pytest.raises(ValidationError):
    CreateDocumentUploadOp(file_name="big.pdf", file_size_bytes=26 * 1024 * 1024)
  with pytest.raises(ValidationError):
    CreateDocumentUploadOp(
      file_name="x.pdf", file_size_bytes=10, content_type="text/html"
    )
  # The upload id is the server's, so a key outside the graph cannot be named.
  with pytest.raises(ValidationError):
    CompleteDocumentUploadOp(upload_id="../kgOther/upl_x", title="T")


async def test_complete_document_upload_returns_the_stored_document():
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch("robosystems.database.SessionFactory", return_value=MagicMock()),
    patch(_SERVICE) as svc,
  ):
    svc.return_value.complete_file_upload.return_value = _stored_file()
    env = await _run(complete_document_upload_op, _complete_body())

  assert env.result["file"] == {
    "file_name": "sep.pdf",
    "content_type": "application/pdf",
    "size_bytes": 2048,
    "sha256": "cd" * 32,
    "search": "off",
    "page_count": None,
    "pages_indexed": 0,
    "search_note": None,
  }


async def test_a_stored_upload_resolves_no_tier_and_queues_nothing():
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch("robosystems.database.SessionFactory", return_value=MagicMock()),
    patch(f"{MODULE}._resolve_graph_tier") as tier,
    patch(_QUEUE) as queue,
    patch(_SERVICE) as svc,
  ):
    svc.return_value.complete_file_upload.return_value = _stored_file()
    await _run(complete_document_upload_op, _complete_body())

  tier.assert_not_called()
  queue.assert_not_called()
  assert svc.return_value.complete_file_upload.call_args.args[-1] is None


async def test_an_upload_asking_for_search_is_held_to_the_tier_and_queued():
  body = CompleteDocumentUploadOp(upload_id=_UPLOAD_ID, title="Report", search=True)
  doc = _stored_file()
  doc.file_status = "indexing"
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch("robosystems.database.SessionFactory", return_value=MagicMock()),
    patch(f"{MODULE}._resolve_graph_tier", return_value="ladybug-standard"),
    patch(_QUEUE) as queue,
    patch(_SERVICE) as svc,
  ):
    svc.return_value.complete_file_upload.return_value = doc
    env = await _run(complete_document_upload_op, body)

  assert svc.return_value.complete_file_upload.call_args.args[-1] == "ladybug-standard"
  queue.assert_awaited_once_with("kg_test", "doc_1", "usr_1")
  assert env.result["file"]["search"] == "indexing"


@pytest.mark.parametrize("status", ["limit_reached", "no_text"])
async def test_an_upload_that_cannot_be_indexed_is_stored_and_not_queued(status):
  body = CompleteDocumentUploadOp(upload_id=_UPLOAD_ID, title="Report", search=True)
  doc = _stored_file()
  doc.file_status = status
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch("robosystems.database.SessionFactory", return_value=MagicMock()),
    patch(f"{MODULE}._resolve_graph_tier", return_value="ladybug-standard"),
    patch(_QUEUE) as queue,
    patch(_SERVICE) as svc,
  ):
    svc.return_value.complete_file_upload.return_value = doc
    env = await _run(complete_document_upload_op, body)

  queue.assert_not_called()
  assert env.status == "completed"
  assert env.result["file"]["search"] == status
  assert env.result["file"]["search_note"]


@pytest.mark.parametrize(
  ("search", "state", "queued"),
  [(True, "indexing", True), (True, "limit_reached", False), (False, "off", False)],
)
async def test_index_document_turns_a_files_search_on_or_off(search, state, queued):
  from robosystems.models.api.search import DocumentFileInfo

  body = IndexDocumentOp(document_id="doc_1", search=search)
  response = _upload_response()
  response.file = DocumentFileInfo(
    file_name="r.pdf",
    content_type="application/pdf",
    size_bytes=1,
    sha256="ab" * 32,
    search=state,
  )
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch("robosystems.database.SessionFactory", return_value=MagicMock()),
    patch(f"{MODULE}._resolve_graph_tier", return_value="ladybug-standard"),
    patch(_QUEUE) as queue,
    patch(_SERVICE) as svc,
  ):
    svc.return_value.update_document.return_value = (MagicMock(), response)
    env = await index_document_op(
      body, graph_id="kg_test", user=_user(), idempotency_key=None, cache=MagicMock()
    )

  _, kwargs = svc.return_value.update_document.call_args
  assert kwargs == {
    "graph_id": "kg_test",
    "document_id": "doc_1",
    "search": search,
    "tier": "ladybug-standard",
  }
  assert queue.await_count == (1 if queued else 0)
  assert env.result["file"]["search"] == state


async def test_index_document_refuses_search_on_a_new_text_document():
  body = IndexDocumentOp(title="T", content="C", search=True)
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch("robosystems.database.SessionFactory", return_value=MagicMock()),
    patch(_SERVICE) as svc,
  ):
    with pytest.raises(HTTPException) as e:
      await index_document_op(
        body, graph_id="kg_test", user=_user(), idempotency_key=None, cache=MagicMock()
      )

  assert e.value.status_code == 422
  svc.return_value.create_document.assert_not_called()


@pytest.mark.parametrize(
  ("raised", "status"),
  [("not-uploaded", 409), ("bad-file", 422)],
)
async def test_complete_document_upload_errors(raised, status):
  from robosystems.operations.document_service import (
    DocumentFileError,
    DocumentFileNotUploadedError,
  )

  error = {
    "not-uploaded": DocumentFileNotUploadedError("not yet"),
    "bad-file": DocumentFileError("not a pdf"),
  }[raised]
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch("robosystems.database.SessionFactory", return_value=MagicMock()),
    patch(_SERVICE) as svc,
  ):
    svc.return_value.complete_file_upload.side_effect = error
    with pytest.raises(HTTPException) as e:
      await _run(complete_document_upload_op, _complete_body())

  assert e.value.status_code == status


async def test_delete_document_409_when_a_balance_cites_it():
  from robosystems.operations.document_service import DocumentInUseError

  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch("robosystems.database.SessionFactory", return_value=MagicMock()),
    patch(_SERVICE) as svc,
  ):
    svc.return_value.delete_document.side_effect = DocumentInUseError("cited")
    with pytest.raises(HTTPException) as e:
      await _run(delete_document_op, DeleteDocumentOp(document_id="doc_1"))

  assert e.value.status_code == 409


# ── The document service blocks, so it runs off the event loop ────────────


def _thread_recorder(seen: list, result):
  def record(*args, **kwargs):
    seen.append(threading.get_ident())
    return result

  return record


async def test_indexing_a_document_does_not_hold_the_event_loop():
  seen: list[int] = []
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch(f"{MODULE}._resolve_graph_tier", return_value="ladybug-standard"),
    patch("robosystems.database.SessionFactory", return_value=MagicMock()),
    patch(_SERVICE) as svc,
  ):
    svc.return_value.create_document.side_effect = _thread_recorder(
      seen, (MagicMock(), _upload_response())
    )
    await _run(index_document_op, IndexDocumentOp(title="T", content="C"))

  assert seen and seen[0] != threading.get_ident()


async def test_deleting_a_document_does_not_hold_the_event_loop():
  seen: list[int] = []
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch("robosystems.database.SessionFactory", return_value=MagicMock()),
    patch(_SERVICE) as svc,
  ):
    svc.return_value.delete_document.side_effect = _thread_recorder(seen, True)
    await _run(delete_document_op, DeleteDocumentOp(document_id="doc_1"))

  assert seen and seen[0] != threading.get_ident()


async def test_starting_a_document_upload_does_not_hold_the_event_loop():
  seen: list[int] = []
  g1, g2, g3 = _guards()
  with (
    g1,
    g2,
    g3,
    patch("robosystems.database.SessionFactory", return_value=MagicMock()),
    patch(_SERVICE) as svc,
  ):
    svc.return_value.begin_file_upload.side_effect = _thread_recorder(
      seen, (_UPLOAD_ID, "https://s3.example/put")
    )
    await _run(create_document_upload_op, _upload_body())

  assert seen and seen[0] != threading.get_ident()


# ── Table imports: subgraphs only ──────────────────────────────────────────
#
# The reverse of the staging gate above: the import appends to a subgraph's
# live tables, and a main graph keeps the staging pipeline.

START_IMPORT = "robosystems.operations.graph.subgraph_import.start_import"
RUN_IMPORT = "robosystems.operations.graph.subgraph_import.run_import"


def _import_guards():
  return (
    patch(f"{MODULE}._block_shared_repo"),
    patch(f"{MODULE}._require_graph_write_access"),
  )


async def _create_import(graph_id, start):
  shared, access = _import_guards()
  with shared, access, patch(START_IMPORT, new=start):
    return await create_subgraph_import_op(
      CreateSubgraphImportOp(tables=["Person"]),
      graph_id=graph_id,
      user=_user(),
      idempotency_key=None,
      cache=MagicMock(),
    )


async def _run_import(graph_id, run):
  shared, access = _import_guards()
  with shared, access, patch(RUN_IMPORT, new=run):
    return await run_subgraph_import_op(
      RunSubgraphImportOp(import_id="imp_1", tables=["Person"]),
      graph_id=graph_id,
      user=_user(),
      idempotency_key=None,
      cache=MagicMock(),
    )


async def test_create_subgraph_import_refused_on_a_main_graph():
  start = AsyncMock()
  with pytest.raises(HTTPException) as e:
    await _create_import(PARENT_ID, start)
  assert e.value.status_code == 403
  assert "ingest-file" in e.value.detail
  start.assert_not_awaited()


async def test_run_subgraph_import_refused_on_a_main_graph():
  run = AsyncMock()
  with pytest.raises(HTTPException) as e:
    await _run_import(PARENT_ID, run)
  assert e.value.status_code == 403
  run.assert_not_awaited()


async def test_create_subgraph_import_returns_the_uploads():
  uploads = {"import_id": "imp_1", "uploads": [{"table_name": "Person"}]}
  env = await _create_import(SUBGRAPH_ID, AsyncMock(return_value=uploads))
  assert env.status == "completed"
  assert env.result == uploads


async def test_an_unknown_table_is_a_bad_request():
  from robosystems.operations.graph.subgraph_import import SubgraphImportError

  start = AsyncMock(side_effect=SubgraphImportError("No table named Widget"))
  with pytest.raises(HTTPException) as e:
    await _create_import(SUBGRAPH_ID, start)
  assert e.value.status_code == 400
  assert "Widget" in e.value.detail


async def test_run_subgraph_import_returns_the_per_table_results():
  result = {"tables": [{"table_name": "Person", "status": "imported"}], "done": True}
  env = await _run_import(SUBGRAPH_ID, AsyncMock(return_value=result))
  assert env.status == "completed"
  assert env.result == result


async def test_a_running_import_is_a_conflict_with_retry_after():
  from robosystems.operations.graph.subgraph_import import SubgraphImportRefused

  refusal = SubgraphImportRefused("import_in_progress", "running", 60)
  with pytest.raises(HTTPException) as e:
    await _run_import(SUBGRAPH_ID, AsyncMock(side_effect=refusal))
  assert e.value.status_code == 409
  assert e.value.headers == {"Retry-After": "60"}


async def test_paused_writes_are_service_unavailable():
  from robosystems.operations.graph.subgraph_import import SubgraphImportRefused

  refusal = SubgraphImportRefused("writes_paused", "paused")
  with pytest.raises(HTTPException) as e:
    await _run_import(SUBGRAPH_ID, AsyncMock(side_effect=refusal))
  assert e.value.status_code == 503
  assert e.value.headers is None


# ── A subgraph's tables: subgraphs only ────────────────────────────────────

SCHEMA_OPS = "robosystems.operations.graph.subgraph_schema"

_SCHEMA_OP_CASES = [
  (
    create_subgraph_node_table_op,
    "create_node_table",
    CreateSubgraphNodeTableOp(
      table_name="Person",
      properties=[{"name": "identifier", "type": "STRING", "is_primary_key": True}],
    ),
  ),
  (
    create_subgraph_relationship_table_op,
    "create_relationship_table",
    CreateSubgraphRelationshipTableOp(
      table_name="KNOWS", from_node="Person", to_node="Person"
    ),
  ),
  (
    alter_subgraph_table_op,
    "alter_table",
    AlterSubgraphTableOp(
      table_name="Person",
      action="add_property",
      property_name="age",
      property_type="INT64",
    ),
  ),
  (drop_subgraph_table_op, "drop_table", DropSubgraphTableOp(table_name="Person")),
]


async def _schema_op(handler, op, body, graph_id, run):
  shared, access = _import_guards()
  with shared, access, patch(f"{SCHEMA_OPS}.{op}", new=run):
    return await handler(
      body,
      graph_id=graph_id,
      user=_user(),
      idempotency_key=None,
      cache=MagicMock(),
    )


@pytest.mark.parametrize(("handler", "op", "body"), _SCHEMA_OP_CASES)
async def test_schema_ops_are_refused_on_a_main_graph(handler, op, body):
  run = AsyncMock()
  with pytest.raises(HTTPException) as e:
    await _schema_op(handler, op, body, PARENT_ID, run)
  assert e.value.status_code == 403
  assert "subgraphs only" in e.value.detail
  run.assert_not_awaited()


@pytest.mark.parametrize(("handler", "op", "body"), _SCHEMA_OP_CASES)
async def test_schema_ops_return_the_operation_result(handler, op, body):
  done = {"success": True, "table_name": body.table_name}
  run = AsyncMock(return_value=done)
  env = await _schema_op(handler, op, body, SUBGRAPH_ID, run)
  assert env.status == "completed"
  assert env.result == done
  assert run.await_args.kwargs["graph_id"] == SUBGRAPH_ID


async def test_node_table_properties_reach_the_operation_as_dicts():
  run = AsyncMock(return_value={"success": True})
  handler, op, body = _SCHEMA_OP_CASES[0]
  await _schema_op(handler, op, body, SUBGRAPH_ID, run)
  assert run.await_args.kwargs["properties"] == [
    {"name": "identifier", "type": "STRING", "is_primary_key": True}
  ]


@pytest.mark.parametrize(
  ("code", "status", "retry"),
  [
    ("no_such_table", 404, None),
    ("table_exists", 409, None),
    ("primary_key_fixed", 409, None),
    ("graph_busy", 409, 30),
    ("writes_paused", 503, None),
    ("graph_tier_outdated", 503, None),
    ("invalid_property_name", 400, None),
    ("schema_change_failed", 400, None),
  ],
)
async def test_schema_refusals_map_to_http(code, status, retry):
  from robosystems.operations.graph.subgraph_schema import SubgraphSchemaError

  run = AsyncMock(side_effect=SubgraphSchemaError(code, "why", retry))
  handler, op, body = _SCHEMA_OP_CASES[3]
  with pytest.raises(HTTPException) as e:
    await _schema_op(handler, op, body, SUBGRAPH_ID, run)
  assert e.value.status_code == status
  assert e.value.detail == "why"
  assert e.value.headers == ({"Retry-After": str(retry)} if retry else None)


def test_schema_bodies_reject_names_outside_the_patterns():
  from pydantic import ValidationError

  with pytest.raises(ValidationError):
    DropSubgraphTableOp(table_name="Person; DROP")
  with pytest.raises(ValidationError):
    AlterSubgraphTableOp(
      table_name="Person", action="drop_property", property_name="Bad Name"
    )
  with pytest.raises(ValidationError):
    CreateSubgraphNodeTableOp(
      table_name="Person", properties=[{"name": "x", "type": "FLOAT"}]
    )
