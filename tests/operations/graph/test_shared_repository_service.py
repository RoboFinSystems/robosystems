"""
Tests for SharedRepositoryService.

Tests the shared repository service that manages shared graph repositories
like SEC. These repositories contain public data and are accessible
across multiple users via subscriptions.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from robosystems.operations.graph.shared_repository_service import (
  SharedRepositoryService,
  ensure_shared_repository_exists,
  register_shared_repository,
)


class TestSharedRepositoryService:
  """Tests for SharedRepositoryService class."""

  @pytest.fixture
  def service(self):
    """Create a SharedRepositoryService instance."""
    return SharedRepositoryService()

  @pytest.fixture
  def mock_lbug_client(self):
    """Create a mock LadybugDB client."""
    client = AsyncMock()

    # Create a proper 404 exception with status_code
    not_found = Exception("Database not found")
    not_found.status_code = 404

    client.get_database = AsyncMock(side_effect=not_found)
    client.create_database = AsyncMock(return_value={"status": "created"})
    client.install_schema = AsyncMock(return_value={"status": "success"})
    client.get_database_info = AsyncMock(
      return_value={
        "is_healthy": True,
        "node_count": 10,
        "relationship_count": 20,
        "size_mb": 1.5,
        "tables": [],
      }
    )
    client.close = AsyncMock()
    return client

  @pytest.mark.asyncio
  async def test_create_shared_repository_sec(self, service, mock_lbug_client):
    """Test successful creation of SEC shared repository."""
    with patch(
      "robosystems.graph_api.client.factory.GraphClientFactory.create_client"
    ) as mock_factory:
      mock_factory.return_value = mock_lbug_client

      with patch(
        "robosystems.operations.graph.shared_repository_service"
        ".register_shared_repository"
      ) as mock_register:
        result = await service.create_shared_repository("sec", "user123")

        assert result["repository_name"] == "sec"
        assert result["graph_id"] == "sec"
        assert result["status"] == "created"
        assert result["created_by"] == "user123"
        assert "created_at" in result
        assert "database_info" in result
        assert result["manifest_id"] == "sec"

        mock_register.assert_called_once_with("sec")
        mock_factory.assert_called_once_with(graph_id="sec", operation_type="write")
        mock_lbug_client.close.assert_called_once()

  @pytest.mark.asyncio
  async def test_create_shared_repository_invalid_name(self, service):
    """Test creation with invalid repository name."""
    with pytest.raises(ValueError) as exc_info:
      await service.create_shared_repository("invalid_repo")

    assert "Invalid repository name" in str(exc_info.value)
    assert "Must be one of" in str(exc_info.value)


class TestEnsureSharedRepositoryExists:
  """Tests for ensure_shared_repository_exists function."""

  @pytest.fixture
  def mock_client(self):
    """Create a mock LadybugDB client."""
    client = AsyncMock()
    client.get_database_info = AsyncMock()
    client.close = AsyncMock()
    return client

  @pytest.mark.asyncio
  async def test_repository_already_exists(self, mock_client):
    """Test when repository already exists and is healthy."""
    mock_client.get_database_info.return_value = {
      "is_healthy": True,
      "node_count": 100,
      "relationship_count": 500,
    }

    # Mock PostgreSQL check - both Graph and GraphSchema must exist
    mock_graph = MagicMock()
    mock_schema = MagicMock()

    with (
      patch(
        "robosystems.graph_api.client.factory.GraphClientFactory.create_client"
      ) as mock_factory,
      patch("robosystems.database.get_db_session") as mock_db_session,
      patch("robosystems.models.core.Graph"),
      patch("robosystems.models.core.GraphSchema") as mock_schema_model,
    ):
      mock_factory.return_value = mock_client

      # Setup PostgreSQL mocks
      mock_db = MagicMock()
      mock_db_session.return_value = iter([mock_db])
      mock_db.query.return_value.filter.return_value.first.return_value = mock_graph
      mock_schema_model.get_active_schema.return_value = mock_schema

      result = await ensure_shared_repository_exists("sec")

      assert result["status"] == "exists"
      assert result["repository_name"] == "sec"
      assert result["graph_id"] == "sec"

      mock_factory.assert_called_once_with(graph_id="sec", operation_type="read")
      mock_client.close.assert_called_once()

  @pytest.mark.asyncio
  async def test_repository_does_not_exist_creates_it(self, mock_client):
    """Test when repository doesn't exist and needs to be created."""
    mock_client.get_database_info.side_effect = Exception("Database not found")

    with patch(
      "robosystems.graph_api.client.factory.GraphClientFactory.create_client"
    ) as mock_factory:
      mock_factory.return_value = mock_client

      with patch(
        "robosystems.operations.graph.shared_repository_service.SharedRepositoryService.create_shared_repository"
      ) as mock_create:
        mock_create.return_value = {
          "status": "created",
          "repository_name": "sec",
          "graph_id": "sec",
        }

        result = await ensure_shared_repository_exists("sec")

        assert result["status"] == "created"
        assert result["repository_name"] == "sec"

        mock_create.assert_called_once()
        mock_client.close.assert_called_once()

  @pytest.mark.asyncio
  async def test_repository_exists_but_unhealthy(self, mock_client):
    """Test when repository exists but is not healthy."""
    mock_client.get_database_info.return_value = {
      "is_healthy": False,
      "error": "Database corrupted",
    }

    with patch(
      "robosystems.graph_api.client.factory.GraphClientFactory.create_client"
    ) as mock_factory:
      mock_factory.return_value = mock_client

      with patch(
        "robosystems.operations.graph.shared_repository_service.SharedRepositoryService.create_shared_repository"
      ) as mock_create:
        mock_create.return_value = {
          "status": "created",
          "repository_name": "sec",
        }

        result = await ensure_shared_repository_exists("sec")

        assert result["status"] == "created"
        mock_create.assert_called_once()


class TestRegisterSharedRepository:
  """The platform database's record of a repository, written with no graph
  instance to talk to."""

  @pytest.fixture
  def register(self, test_db):
    def run(name="sec"):
      with patch(
        "robosystems.database.get_db_session", side_effect=lambda: iter([test_db])
      ):
        register_shared_repository(name)

    return run

  @pytest.mark.integration
  def test_the_record_is_made_once_and_its_schema_follows_the_code(
    self, register, test_db
  ):
    from robosystems.models.core import Graph, GraphSchema

    register()
    schema = GraphSchema.get_active_schema("sec", test_db)
    current = schema.schema_ddl
    assert "CREATE NODE TABLE" in current
    schema.schema_ddl = "an older schema"
    test_db.commit()

    register()

    assert GraphSchema.get_active_schema("sec", test_db).schema_ddl == current
    assert test_db.query(Graph).filter(Graph.graph_id == "sec").count() == 1
    assert test_db.query(GraphSchema).filter_by(graph_id="sec").count() == 1

  def test_an_unregistered_name_is_refused(self):
    with pytest.raises(ValueError, match="Invalid repository name"):
      register_shared_repository("invalid_repo")
