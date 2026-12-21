"""Comprehensive unit tests for the file upload router."""

import re
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest
from fastapi import HTTPException

from robosystems.models.api.graphs.tables import (
  FileUploadRequest,
)
from robosystems.operations.graph.commands import create_file_upload as upload_module


def _make_mock_user(user_id="user-123"):
  user = Mock()
  user.id = user_id
  return user


def _make_upload_request(
  file_name="data.parquet",
  content_type="application/x-parquet",
  table_name="Entity",
):
  return FileUploadRequest(
    file_name=file_name,
    content_type=content_type,
    table_name=table_name,
  )


def _patch_require_graph_access():
  mock_graph = MagicMock()
  mock_graph.graph_type = "generic"
  return patch(
    "robosystems.middleware.billing.enforcement.require_graph_access",
    lambda *args, **kwargs: mock_graph,
  )


_SENTINEL = object()


def _patch_universal_repo(return_value=_SENTINEL):
  if return_value is _SENTINEL:
    return_value = Mock()
  return patch.object(
    upload_module,
    "get_universal_repository",
    new_callable=AsyncMock,
    return_value=return_value,
  )


def _patch_s3_client(presigned_url="https://s3.example.com/presigned"):
  presign = Mock(return_value=presigned_url)
  return patch.object(upload_module, "presign_upload", presign), presign


@pytest.mark.unit
class TestCreateFileUploadFormatValidation:
  """Test file format validation in create_file_upload."""

  @pytest.mark.asyncio
  async def test_accepts_parquet_content_type(self):
    request = _make_upload_request(
      file_name="data.parquet", content_type="application/x-parquet"
    )
    mock_table = Mock(id="table-1", table_name="Entity")
    mock_file = Mock(id="file-1")

    with (
      _patch_require_graph_access(),
      _patch_universal_repo(),
      patch.object(
        upload_module.GraphTable,
        "get_by_name",
        return_value=mock_table,
      ),
      patch.object(upload_module.GraphFile, "create", return_value=mock_file),
    ):
      p, _ = _patch_s3_client()
      with p:
        result = await upload_module.create_file_upload_cmd(
          graph_id="kg01234567890abcdef",
          request=request,
          current_user=_make_mock_user(),
          db=Mock(),
        )
        assert result.file_id == "file-1"

  @pytest.mark.asyncio
  async def test_accepts_csv_content_type(self):
    request = _make_upload_request(file_name="data.csv", content_type="text/csv")
    mock_table = Mock(id="table-1", table_name="Entity")
    mock_file = Mock(id="file-1")

    with (
      _patch_require_graph_access(),
      _patch_universal_repo(),
      patch.object(
        upload_module.GraphTable,
        "get_by_name",
        return_value=mock_table,
      ),
      patch.object(upload_module.GraphFile, "create", return_value=mock_file),
    ):
      p, _ = _patch_s3_client()
      with p:
        result = await upload_module.create_file_upload_cmd(
          graph_id="kg01234567890abcdef",
          request=request,
          current_user=_make_mock_user(),
          db=Mock(),
        )
        assert result.file_id == "file-1"

  @pytest.mark.asyncio
  async def test_accepts_json_content_type(self):
    request = _make_upload_request(
      file_name="data.json", content_type="application/json"
    )
    mock_table = Mock(id="table-1", table_name="Entity")
    mock_file = Mock(id="file-1")

    with (
      _patch_require_graph_access(),
      _patch_universal_repo(),
      patch.object(
        upload_module.GraphTable,
        "get_by_name",
        return_value=mock_table,
      ),
      patch.object(upload_module.GraphFile, "create", return_value=mock_file),
    ):
      p, _ = _patch_s3_client()
      with p:
        result = await upload_module.create_file_upload_cmd(
          graph_id="kg01234567890abcdef",
          request=request,
          current_user=_make_mock_user(),
          db=Mock(),
        )
        assert result.file_id == "file-1"

  @pytest.mark.asyncio
  async def test_rejects_unsupported_content_type(self):
    request = _make_upload_request(
      file_name="data.xlsx",
      content_type="application/vnd.openxmlformats",
    )
    mock_table = Mock(id="table-1", table_name="Entity")

    with (
      _patch_require_graph_access(),
      _patch_universal_repo(),
      patch.object(
        upload_module.GraphTable,
        "get_by_name",
        return_value=mock_table,
      ),
    ):
      with pytest.raises(HTTPException) as exc_info:
        await upload_module.create_file_upload_cmd(
          graph_id="kg01234567890abcdef",
          request=request,
          current_user=_make_mock_user(),
          db=Mock(),
        )
      assert exc_info.value.status_code == 400
      assert "Unsupported file format" in exc_info.value.detail


@pytest.mark.unit
class TestCreateFileUploadExtensionMatching:
  """Test file extension matching with content type."""

  @pytest.mark.asyncio
  async def test_rejects_mismatched_extension_parquet(self):
    request = _make_upload_request(
      file_name="data.csv", content_type="application/x-parquet"
    )
    mock_table = Mock(id="table-1", table_name="Entity")

    with (
      _patch_require_graph_access(),
      _patch_universal_repo(),
      patch.object(
        upload_module.GraphTable,
        "get_by_name",
        return_value=mock_table,
      ),
    ):
      with pytest.raises(HTTPException) as exc_info:
        await upload_module.create_file_upload_cmd(
          graph_id="kg01234567890abcdef",
          request=request,
          current_user=_make_mock_user(),
          db=Mock(),
        )
      assert exc_info.value.status_code == 400
      assert "does not match content type" in exc_info.value.detail

  @pytest.mark.asyncio
  async def test_rejects_mismatched_extension_csv(self):
    request = _make_upload_request(file_name="data.json", content_type="text/csv")
    mock_table = Mock(id="table-1", table_name="Entity")

    with (
      _patch_require_graph_access(),
      _patch_universal_repo(),
      patch.object(
        upload_module.GraphTable,
        "get_by_name",
        return_value=mock_table,
      ),
    ):
      with pytest.raises(HTTPException) as exc_info:
        await upload_module.create_file_upload_cmd(
          graph_id="kg01234567890abcdef",
          request=request,
          current_user=_make_mock_user(),
          db=Mock(),
        )
      assert exc_info.value.status_code == 400
      assert "does not match content type" in exc_info.value.detail


@pytest.mark.unit
class TestCreateFileUploadFileNameValidation:
  """Test file name validation in create_file_upload."""

  @pytest.mark.asyncio
  async def test_rejects_path_traversal_double_dot(self):
    # Use a csv extension so extension check passes, then path traversal fires
    request = _make_upload_request(
      file_name="..data..csv.csv",  # contains ".." but also passes extension
      content_type="text/csv",
    )
    mock_table = Mock(id="table-1", table_name="Entity")

    with (
      _patch_require_graph_access(),
      _patch_universal_repo(),
      patch.object(
        upload_module.GraphTable,
        "get_by_name",
        return_value=mock_table,
      ),
    ):
      with pytest.raises(HTTPException) as exc_info:
        await upload_module.create_file_upload_cmd(
          graph_id="kg01234567890abcdef",
          request=request,
          current_user=_make_mock_user(),
          db=Mock(),
        )
      assert exc_info.value.status_code == 400
      assert "invalid characters" in exc_info.value.detail

  @pytest.mark.asyncio
  async def test_rejects_forward_slash_in_name(self):
    # The extension check on "subdir/data.parquet" sees extension "parquet", which matches.
    # Then the path traversal check fires on "/".
    request = _make_upload_request(
      file_name="subdir/data.parquet",
      content_type="application/x-parquet",
    )
    mock_table = Mock(id="table-1", table_name="Entity")

    with (
      _patch_require_graph_access(),
      _patch_universal_repo(),
      patch.object(
        upload_module.GraphTable,
        "get_by_name",
        return_value=mock_table,
      ),
    ):
      with pytest.raises(HTTPException) as exc_info:
        await upload_module.create_file_upload_cmd(
          graph_id="kg01234567890abcdef",
          request=request,
          current_user=_make_mock_user(),
          db=Mock(),
        )
      assert exc_info.value.status_code == 400
      assert "invalid characters" in exc_info.value.detail

  @pytest.mark.asyncio
  async def test_rejects_backslash_in_name(self):
    request = _make_upload_request(
      file_name="subdir\\data.parquet",
      content_type="application/x-parquet",
    )
    mock_table = Mock(id="table-1", table_name="Entity")

    with (
      _patch_require_graph_access(),
      _patch_universal_repo(),
      patch.object(
        upload_module.GraphTable,
        "get_by_name",
        return_value=mock_table,
      ),
    ):
      with pytest.raises(HTTPException) as exc_info:
        await upload_module.create_file_upload_cmd(
          graph_id="kg01234567890abcdef",
          request=request,
          current_user=_make_mock_user(),
          db=Mock(),
        )
      assert exc_info.value.status_code == 400
      assert "invalid characters" in exc_info.value.detail

  @pytest.mark.asyncio
  async def test_rejects_too_long_file_name(self):
    long_name = "a" * 252 + ".csv"  # 256 chars total
    request = _make_upload_request(
      file_name=long_name,
      content_type="text/csv",
    )
    mock_table = Mock(id="table-1", table_name="Entity")

    with (
      _patch_require_graph_access(),
      _patch_universal_repo(),
      patch.object(
        upload_module.GraphTable,
        "get_by_name",
        return_value=mock_table,
      ),
    ):
      with pytest.raises(HTTPException) as exc_info:
        await upload_module.create_file_upload_cmd(
          graph_id="kg01234567890abcdef",
          request=request,
          current_user=_make_mock_user(),
          db=Mock(),
        )
      assert exc_info.value.status_code == 400
      assert "255 characters" in exc_info.value.detail


@pytest.mark.unit
class TestCreateFileUploadPresignedURL:
  """Test presigned URL generation and S3 key construction."""

  @pytest.mark.asyncio
  async def test_generates_presigned_url(self):
    request = _make_upload_request()
    mock_table = Mock(id="table-1", table_name="Entity")
    mock_file = Mock(id="file-1")

    with (
      _patch_require_graph_access(),
      _patch_universal_repo(),
      patch.object(
        upload_module.GraphTable,
        "get_by_name",
        return_value=mock_table,
      ),
      patch.object(upload_module.GraphFile, "create", return_value=mock_file),
    ):
      p, presign = _patch_s3_client("https://bucket.s3.aws.com/signed")
      with p:
        result = await upload_module.create_file_upload_cmd(
          graph_id="kg01234567890abcdef",
          request=request,
          current_user=_make_mock_user(),
          db=Mock(),
        )
        assert result.upload_url == "https://bucket.s3.aws.com/signed"
        presign.assert_called_once()

  @pytest.mark.asyncio
  @pytest.mark.parametrize("file_name", ["data.parquet", "Q1 100% a?b=c#d*.parquet"])
  async def test_s3_key_is_built_without_the_callers_file_name(self, file_name):
    request = _make_upload_request(file_name=file_name, table_name="Transaction")
    mock_table = Mock(id="table-1", table_name="Transaction")
    mock_file = Mock(id="file-1")

    with (
      _patch_require_graph_access(),
      _patch_universal_repo(),
      patch.object(
        upload_module.GraphTable,
        "get_by_name",
        return_value=mock_table,
      ),
      patch.object(upload_module.GraphFile, "create", return_value=mock_file) as create,
    ):
      p, _ = _patch_s3_client()
      with p:
        result = await upload_module.create_file_upload_cmd(
          graph_id="kg01234567890abcdef",
          request=request,
          current_user=_make_mock_user("user-456"),
          db=Mock(),
        )
        # user-staging/{user_id}/{graph_id}/{table_name}/{file_id}/{file_id}.{ext}
        assert re.fullmatch(
          r"user-staging/user-456/kg01234567890abcdef/Transaction/"
          r"([0-9a-f-]{36})/\1\.parquet",
          result.s3_key,
        )
        assert create.call_args.kwargs["file_name"] == file_name
        assert create.call_args.kwargs["s3_key"] == result.s3_key


@pytest.mark.unit
class TestCreateFileUploadTableAutoCreation:
  """Test table auto-creation on first file upload."""

  @pytest.mark.asyncio
  async def test_auto_creates_table_when_not_exists(self):
    request = _make_upload_request(table_name="NewTable")
    mock_created_table = Mock(id="table-new", table_name="NewTable")
    mock_file = Mock(id="file-1")

    with (
      _patch_require_graph_access(),
      _patch_universal_repo(),
      patch.object(upload_module.GraphTable, "get_by_name", return_value=None),
      patch.object(
        upload_module.GraphTable,
        "create",
        return_value=mock_created_table,
      ) as mock_create,
    ):
      p, _ = _patch_s3_client()
      with p:
        with patch.object(
          upload_module.GraphFile,
          "create",
          return_value=mock_file,
        ):
          await upload_module.create_file_upload_cmd(
            graph_id="kg01234567890abcdef",
            request=request,
            current_user=_make_mock_user(),
            db=Mock(),
          )
          mock_create.assert_called_once()

  @pytest.mark.asyncio
  async def test_skips_table_creation_when_exists(self):
    request = _make_upload_request(table_name="Entity")
    existing_table = Mock(id="table-1", table_name="Entity")
    mock_file = Mock(id="file-1")

    with (
      _patch_require_graph_access(),
      _patch_universal_repo(),
      patch.object(
        upload_module.GraphTable,
        "get_by_name",
        return_value=existing_table,
      ),
      patch.object(upload_module.GraphTable, "create") as mock_create,
    ):
      p, _ = _patch_s3_client()
      with p:
        with patch.object(
          upload_module.GraphFile,
          "create",
          return_value=mock_file,
        ):
          await upload_module.create_file_upload_cmd(
            graph_id="kg01234567890abcdef",
            request=request,
            current_user=_make_mock_user(),
            db=Mock(),
          )
          mock_create.assert_not_called()


@pytest.mark.unit
class TestCreateFileUploadSharedRepoAccess:
  """Test shared repository write protection."""

  @pytest.mark.asyncio
  async def test_rejects_upload_to_shared_repository(self):
    request = _make_upload_request()

    with (
      _patch_require_graph_access(),
      patch.object(
        upload_module,
        "is_shared_repository_or_subgraph",
        return_value=True,
      ),
    ):
      with pytest.raises(HTTPException) as exc_info:
        await upload_module.create_file_upload_cmd(
          graph_id="sec",
          request=request,
          current_user=_make_mock_user(),
          db=Mock(),
        )
      assert exc_info.value.status_code == 403

  @pytest.mark.asyncio
  async def test_requires_table_name(self):
    request = FileUploadRequest(
      file_name="data.parquet",
      content_type="application/x-parquet",
    )

    with _patch_require_graph_access():
      with pytest.raises(HTTPException) as exc_info:
        await upload_module.create_file_upload_cmd(
          graph_id="kg01234567890abcdef",
          request=request,
          current_user=_make_mock_user(),
          db=Mock(),
        )
      assert exc_info.value.status_code == 400
      assert "table_name is required" in exc_info.value.detail


@pytest.mark.unit
class TestCreateFileUploadGraphNotFound:
  """Test graph not found behavior."""

  @pytest.mark.asyncio
  async def test_returns_404_when_graph_not_found(self):
    request = _make_upload_request()

    with (
      _patch_require_graph_access(),
      patch.object(
        upload_module, "is_shared_repository_or_subgraph", return_value=False
      ),
      _patch_universal_repo(return_value=None),
    ):
      with pytest.raises(HTTPException) as exc_info:
        await upload_module.create_file_upload_cmd(
          graph_id="kg01234567890abcdef",
          request=request,
          current_user=_make_mock_user(),
          db=Mock(),
        )
      assert exc_info.value.status_code == 404
