"""
Comprehensive tests for SubgraphService.

Tests the critical subgraph service that manages subgraph operations for
Large and XLarge tier graphs, including creation, deletion, and management.
"""

from unittest.mock import AsyncMock, Mock, patch

import pytest

from robosystems.exceptions import GraphAllocationError
from robosystems.operations.graph.subgraph_service import SubgraphService


class TestSubgraphService:
  """Tests for SubgraphService class."""

  @pytest.fixture
  def valid_parent_graph_id(self):
    """A valid parent graph ID for testing."""
    # This matches the pattern kg[a-f0-9]{16,} used throughout tests
    return "kg5f2e5e0da65d45d69645"

  @pytest.fixture
  def service(self):
    """Create a SubgraphService instance."""
    with patch(
      "robosystems.operations.graph.subgraph_service.LadybugAllocationManager"
    ) as mock_alloc:
      service = SubgraphService()
      service.allocation_manager = mock_alloc(environment="test")
      return service

  @pytest.fixture
  def mock_allocation_manager(self, service):
    """Mock allocation manager."""
    mock = AsyncMock()
    mock.find_database_location = AsyncMock()
    service.allocation_manager = mock
    return mock

  @pytest.fixture
  def mock_lbug_client(self):
    """Create a mock LadybugDB client."""
    from robosystems.graph_api.client import GraphClient

    # Spec'd, so a call to a method the real client lacks fails here too.
    client = AsyncMock(spec=GraphClient)
    client.list_databases.return_value = {"databases": []}
    client.query.return_value = {"data": [{"node_count": 0}]}
    return client

  @pytest.fixture
  def mock_parent_location(self):
    """Mock parent location object."""
    location = Mock()
    location.instance_id = "i-1234567890abcdef0"
    location.private_ip = "10.0.1.100"
    return location

  @pytest.mark.asyncio
  async def test_create_in_local_dev_targets_the_local_writer(
    self, service, mock_allocation_manager, mock_lbug_client, db_session
  ):
    """Local dev has the one writer behind GRAPH_API_URL. The environment
    decides that, not anything stored on the parent's row."""
    from robosystems.config.graph_tier import GraphTier
    from robosystems.models.core.graph import Graph

    parent_id = "kg5f2e5e0da65d45d69699"
    if not db_session.query(Graph).filter(Graph.graph_id == parent_id).first():
      db_session.add(
        Graph(
          graph_id=parent_id,
          graph_name="Parent Graph",
          graph_type="generic",
          graph_tier=GraphTier.LADYBUG_LARGE.value,
        )
      )
      db_session.commit()

    with (
      patch(
        "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance",
        return_value=mock_lbug_client,
      ) as get_client,
      patch("robosystems.operations.graph.subgraph_service.env") as mock_env,
    ):
      mock_env.is_single_node.return_value = True
      mock_env.GRAPH_API_URL = "http://graph-api:8001"

      result = await service.create_subgraph_database(
        parent_graph_id=parent_id, subgraph_name="analysis", schema_extensions=None
      )

    assert result["status"] == "created"
    assert result["instance_id"] == "local-lbug-writer"
    # The tier-limit check lists subgraphs first; the create itself goes to
    # the local writer, at GRAPH_API_URL's host.
    assert get_client.call_args.args == ("graph-api",)

  @pytest.mark.asyncio
  async def test_create_from_the_host_uses_the_host_graph_api(
    self, service, mock_allocation_manager, mock_lbug_client, db_session
  ):
    """Run on the host, GRAPH_API_URL is localhost, not the compose name."""
    from robosystems.config.graph_tier import GraphTier
    from robosystems.models.core.graph import Graph

    parent_id = "kg5f2e5e0da65d45d69698"
    if not db_session.query(Graph).filter(Graph.graph_id == parent_id).first():
      db_session.add(
        Graph(
          graph_id=parent_id,
          graph_name="Parent Graph",
          graph_type="generic",
          graph_tier=GraphTier.LADYBUG_LARGE.value,
        )
      )
      db_session.commit()

    with (
      patch(
        "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance",
        return_value=mock_lbug_client,
      ) as get_client,
      patch("robosystems.operations.graph.subgraph_service.env") as mock_env,
    ):
      mock_env.is_single_node.return_value = True
      mock_env.GRAPH_API_URL = "http://localhost:8001"

      await service.create_subgraph_database(
        parent_graph_id=parent_id, subgraph_name="analysis", schema_extensions=None
      )

    assert get_client.call_args.args == ("localhost",)

  @pytest.mark.asyncio
  async def test_create_subgraph_success(
    self,
    service,
    mock_allocation_manager,
    mock_lbug_client,
    mock_parent_location,
    valid_parent_graph_id,
    db_session,
  ):
    """Test successful subgraph creation."""
    from robosystems.config.graph_tier import GraphTier
    from robosystems.models.core.graph import Graph

    existing_graph = (
      db_session.query(Graph).filter(Graph.graph_id == valid_parent_graph_id).first()
    )
    if not existing_graph:
      parent_graph = Graph(
        graph_id=valid_parent_graph_id,
        graph_name="Parent Graph",
        graph_type="generic",
        graph_tier=GraphTier.LADYBUG_LARGE.value,
      )
      db_session.add(parent_graph)
      db_session.commit()

    mock_allocation_manager.find_database_location.return_value = mock_parent_location

    with patch(
      "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance"
    ) as mock_get_client:
      mock_get_client.return_value = mock_lbug_client

      result = await service.create_subgraph_database(
        parent_graph_id=valid_parent_graph_id,
        subgraph_name="analysis",
        schema_extensions=None,
      )

      assert result["status"] == "created"
      assert result["graph_id"] == "kg5f2e5e0da65d45d69645_analysis"
      assert result["database_name"] == "kg5f2e5e0da65d45d69645_analysis"
      assert result["parent_graph_id"] == "kg5f2e5e0da65d45d69645"
      assert result["instance_id"] == "i-1234567890abcdef0"
      assert result["instance_ip"] == "10.0.1.100"
      assert "created_at" in result

      # Verify calls - Both find_database_location and get_graph_client_for_instance
      # are called twice:
      # 1. During tier limit enforcement (listing existing subgraphs)
      # 2. During actual subgraph creation
      assert mock_allocation_manager.find_database_location.call_count == 2
      mock_allocation_manager.find_database_location.assert_called_with(
        "kg5f2e5e0da65d45d69645"
      )
      assert mock_get_client.call_count == 2
      mock_get_client.assert_called_with("10.0.1.100")
      mock_lbug_client.create_database.assert_called_once_with(
        graph_id="kg5f2e5e0da65d45d69645_analysis",
        schema_type="custom",
        custom_schema_ddl=None,
        is_subgraph=True,
      )
      mock_lbug_client.install_schema.assert_called_once()

  @pytest.mark.asyncio
  async def test_create_subgraph_already_exists(
    self,
    service,
    mock_allocation_manager,
    mock_lbug_client,
    mock_parent_location,
    db_session,
    valid_parent_graph_id,
  ):
    """Test creating a subgraph that already exists."""
    from robosystems.config.graph_tier import GraphTier
    from robosystems.models.core.graph import Graph

    # Check if parent graph already exists (from previous test)
    existing_graph = (
      db_session.query(Graph).filter(Graph.graph_id == valid_parent_graph_id).first()
    )
    if not existing_graph:
      parent_graph = Graph(
        graph_id=valid_parent_graph_id,
        graph_name="Parent Graph",
        graph_type="generic",
        graph_tier=GraphTier.LADYBUG_LARGE.value,
      )
      db_session.add(parent_graph)
      db_session.commit()

    mock_allocation_manager.find_database_location.return_value = mock_parent_location
    mock_lbug_client.list_databases.return_value = {
      "databases": [{"graph_id": f"{valid_parent_graph_id}_analysis"}]
    }

    with patch(
      "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance"
    ) as mock_get_client:
      mock_get_client.return_value = mock_lbug_client

      result = await service.create_subgraph_database(
        parent_graph_id=valid_parent_graph_id, subgraph_name="analysis"
      )

      assert result["status"] == "exists"
      assert result["message"] == "Subgraph database already exists"
      # Should not attempt to create
      mock_lbug_client.create_database.assert_not_called()

  @pytest.mark.asyncio
  async def test_create_subgraph_with_extensions(
    self,
    service,
    mock_allocation_manager,
    mock_lbug_client,
    mock_parent_location,
    db_session,
    valid_parent_graph_id,
  ):
    """Test creating a subgraph with schema extensions."""
    from robosystems.config.graph_tier import GraphTier
    from robosystems.models.core.graph import Graph

    existing_graph = (
      db_session.query(Graph).filter(Graph.graph_id == valid_parent_graph_id).first()
    )
    if not existing_graph:
      parent_graph = Graph(
        graph_id=valid_parent_graph_id,
        graph_name="Parent Graph",
        graph_type="generic",
        graph_tier=GraphTier.LADYBUG_LARGE.value,
      )
      db_session.add(parent_graph)
      db_session.commit()

    mock_allocation_manager.find_database_location.return_value = mock_parent_location

    with patch(
      "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance"
    ) as mock_get_client:
      mock_get_client.return_value = mock_lbug_client

      # Mock the DDL generation to avoid needing real schema extensions
      with patch.object(
        service, "_generate_schema_ddl", AsyncMock(return_value="CREATE (n:Node)")
      ):
        result = await service.create_subgraph_database(
          parent_graph_id=valid_parent_graph_id,
          subgraph_name="extended",
          schema_extensions=["analytics", "ml"],
        )

        assert result["status"] == "created"
        # Should install schema once with combined DDL
        mock_lbug_client.install_schema.assert_called_once()

  @pytest.mark.asyncio
  async def test_create_subgraph_invalid_parent(self, service):
    """Test creating a subgraph with invalid parent ID."""
    with pytest.raises(ValueError) as exc_info:
      await service.create_subgraph_database(
        parent_graph_id="invalid!@#", subgraph_name="test"
      )

    assert "Invalid parent graph ID" in str(exc_info.value)

  @pytest.mark.asyncio
  async def test_create_subgraph_shared_repository_parent(self, service):
    """Test that shared repos require platform_managed=True for subgraphs."""
    # Without platform_managed, shared repos are blocked
    with pytest.raises(ValueError) as exc_info:
      await service.create_subgraph_database(
        parent_graph_id="sec", subgraph_name="test"
      )

    assert "platform-managed" in str(exc_info.value)

  @pytest.mark.asyncio
  async def test_create_subgraph_invalid_name(self, service):
    """Test creating a subgraph with invalid name."""
    with pytest.raises(ValueError) as exc_info:
      await service.create_subgraph_database(
        parent_graph_id="kg5f2e5e0da65d45d69645", subgraph_name="invalid-name!"
      )

    assert "Invalid subgraph name" in str(exc_info.value)
    assert "Must be alphanumeric" in str(exc_info.value)

  @pytest.mark.asyncio
  async def test_create_subgraph_parent_not_found(
    self, service, mock_allocation_manager
  ):
    """Test creating a subgraph when parent doesn't exist."""
    mock_allocation_manager.find_database_location.return_value = None

    with pytest.raises(GraphAllocationError) as exc_info:
      await service.create_subgraph_database(
        parent_graph_id="kg5f2e5e0da65d45d69645", subgraph_name="orphan"
      )

    assert "Parent graph kg5f2e5e0da65d45d69645 not found" in str(exc_info.value)

  @pytest.mark.asyncio
  async def test_create_subgraph_creation_failure(
    self,
    service,
    mock_allocation_manager,
    mock_lbug_client,
    mock_parent_location,
    db_session,
    valid_parent_graph_id,
  ):
    """Test handling of database creation failure."""
    from robosystems.config.graph_tier import GraphTier
    from robosystems.models.core.graph import Graph

    existing_graph = (
      db_session.query(Graph).filter(Graph.graph_id == valid_parent_graph_id).first()
    )
    if not existing_graph:
      parent_graph = Graph(
        graph_id=valid_parent_graph_id,
        graph_name="Parent Graph",
        graph_type="generic",
        graph_tier=GraphTier.LADYBUG_LARGE.value,
      )
      db_session.add(parent_graph)
      db_session.commit()

    mock_allocation_manager.find_database_location.return_value = mock_parent_location
    mock_lbug_client.create_database.side_effect = Exception("Database creation failed")

    with patch(
      "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance"
    ) as mock_get_client:
      mock_get_client.return_value = mock_lbug_client

      with pytest.raises(GraphAllocationError) as exc_info:
        await service.create_subgraph_database(
          parent_graph_id=valid_parent_graph_id, subgraph_name="failed"
        )

      assert "Failed to create subgraph" in str(exc_info.value)

  @pytest.mark.asyncio
  async def test_delete_subgraph_success(
    self, service, mock_allocation_manager, mock_lbug_client, mock_parent_location
  ):
    """Test successful subgraph deletion."""
    mock_allocation_manager.find_database_location.return_value = mock_parent_location
    mock_lbug_client.list_databases.return_value = {
      "databases": [{"graph_id": "kg5f2e5e0da65d45d69645_analysis"}]
    }
    mock_lbug_client.query.return_value = {"data": [{"node_count": 0}]}  # No data

    with patch(
      "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance"
    ) as mock_get_client:
      with patch("robosystems.graph_api.client.GraphClient") as mock_graph_client_class:
        mock_graph_client_class.return_value = mock_lbug_client
        mock_get_client.return_value = mock_lbug_client

        result = await service.delete_subgraph_database(
          "kg5f2e5e0da65d45d69645_analysis"
        )

        assert result["status"] == "deleted"
        assert result["graph_id"] == "kg5f2e5e0da65d45d69645_analysis"
        assert "deleted_at" in result

        mock_lbug_client.delete_database.assert_called_once_with(
          "kg5f2e5e0da65d45d69645_analysis"
        )

  @pytest.mark.asyncio
  async def test_delete_subgraph_not_found(
    self, service, mock_allocation_manager, mock_lbug_client, mock_parent_location
  ):
    """Test deleting a non-existent subgraph."""
    mock_allocation_manager.find_database_location.return_value = mock_parent_location
    mock_lbug_client.list_databases.return_value = {
      "databases": []
    }  # Database doesn't exist

    with patch(
      "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance"
    ) as mock_get_client:
      with patch("robosystems.graph_api.client.GraphClient") as mock_graph_client_class:
        mock_graph_client_class.return_value = mock_lbug_client
        mock_get_client.return_value = mock_lbug_client

        result = await service.delete_subgraph_database(
          "kg5f2e5e0da65d45d69645_missing"
        )

        assert result["status"] == "not_found"
        assert result["message"] == "Subgraph database does not exist"
        mock_lbug_client.delete_database.assert_not_called()

  @pytest.mark.asyncio
  async def test_delete_subgraph_with_data_no_force(
    self, service, mock_allocation_manager, mock_lbug_client, mock_parent_location
  ):
    """Test deletion fails when subgraph has data and force=False."""
    mock_allocation_manager.find_database_location.return_value = mock_parent_location
    mock_lbug_client.list_databases.return_value = {
      "databases": [{"graph_id": "kg5f2e5e0da65d45d69645_analysis"}]
    }
    mock_lbug_client.query.return_value = {"data": [{"node_count": 100}]}  # Has data

    with patch(
      "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance"
    ) as mock_get_client:
      with patch("robosystems.graph_api.client.GraphClient") as mock_graph_client_class:
        mock_graph_client_class.return_value = mock_lbug_client
        mock_get_client.return_value = mock_lbug_client

        with pytest.raises(GraphAllocationError) as exc_info:
          await service.delete_subgraph_database(
            "kg5f2e5e0da65d45d69645_analysis", force=False
          )

        assert "contains data" in str(exc_info.value)
        assert "force=True" in str(exc_info.value)
        mock_lbug_client.delete_database.assert_not_called()

  @pytest.mark.asyncio
  async def test_delete_subgraph_with_data_force(
    self, service, mock_allocation_manager, mock_lbug_client, mock_parent_location
  ):
    """Test forced deletion of subgraph with data."""
    mock_allocation_manager.find_database_location.return_value = mock_parent_location
    mock_lbug_client.list_databases.return_value = {
      "databases": [{"graph_id": "kg5f2e5e0da65d45d69645_analysis"}]
    }
    mock_lbug_client.query.return_value = {"data": [{"node_count": 100}]}  # Has data

    with patch(
      "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance"
    ) as mock_get_client:
      with patch("robosystems.graph_api.client.GraphClient") as mock_graph_client_class:
        mock_graph_client_class.return_value = mock_lbug_client
        mock_get_client.return_value = mock_lbug_client

        result = await service.delete_subgraph_database(
          "kg5f2e5e0da65d45d69645_analysis", force=True
        )

        assert result["status"] == "deleted"
        mock_lbug_client.delete_database.assert_called_once()

  def _backup_metadata(self):
    metadata = Mock()
    metadata.s3_key = "graph-backups/kg5f2e5e0da65d45d69645/analysis.lbug.zip"
    metadata.s3_metadata_key = f"{metadata.s3_key}.metadata.json"
    metadata.original_size = 2048
    metadata.compressed_size = 512
    metadata.compression_ratio = 0.75
    metadata.node_count = 12
    metadata.relationship_count = 7
    metadata.database_version = "1.0"
    metadata.backup_duration_seconds = 1.5
    metadata.checksum = "abc123"
    metadata.backup_format = "full_dump"
    from datetime import UTC, datetime

    metadata.timestamp = datetime(2026, 8, 25, tzinfo=UTC)
    metadata.memory = None
    metadata.payload_delta = None
    return metadata

  @pytest.mark.asyncio
  async def test_delete_with_backup_takes_it_before_deleting_and_registers_on_parent(
    self, service, mock_allocation_manager, mock_lbug_client, mock_parent_location
  ):
    """`create_backup` used to be accepted and ignored. It now takes a full
    backup first, registers it on the parent graph's backup list (the row the
    customer still has after the subgraph is gone), and only then deletes."""
    mock_allocation_manager.find_database_location.return_value = mock_parent_location
    mock_lbug_client.list_databases.return_value = {
      "databases": [{"graph_id": "kg5f2e5e0da65d45d69645_analysis"}]
    }
    mock_lbug_client.query.return_value = {"data": [{"node_count": 100}]}

    calls: list[str] = []
    metadata = self._backup_metadata()

    async def _backup(job):
      calls.append(("backup", job.graph_id))
      return metadata

    async def _delete(name):
      calls.append(("delete", name))

    mock_lbug_client.delete_database = AsyncMock(side_effect=_delete)
    manager = Mock()
    manager.create_backup = AsyncMock(side_effect=_backup)
    manager.s3_adapter.bucket_name = "robosystems-test"

    parent = Mock()
    parent.graph_tier = "ladybug-standard"
    session = Mock()
    session.query.return_value.filter.return_value.first.return_value = parent

    with (
      patch(
        "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance",
        return_value=mock_lbug_client,
      ),
      patch("robosystems.graph_api.client.GraphClient", return_value=mock_lbug_client),
      patch(
        "robosystems.operations.graph.engine.backup_manager.BackupManager",
        return_value=manager,
      ),
      patch("robosystems.database.SessionFactory", return_value=session),
    ):
      result = await service.delete_subgraph_database(
        "kg5f2e5e0da65d45d69645_analysis", force=True, create_backup=True
      )

    assert calls == [
      ("backup", "kg5f2e5e0da65d45d69645_analysis"),
      ("delete", "kg5f2e5e0da65d45d69645_analysis"),
    ]
    assert result["status"] == "deleted"
    assert result["backup_created"] is True
    assert result["backup_location"] == metadata.s3_key

    from robosystems.models.core.graph.graph_backup import BackupInitiator, GraphBackup

    session.add.assert_called_once()
    row = session.add.call_args.args[0]
    assert isinstance(row, GraphBackup)
    assert row.graph_id == "kg5f2e5e0da65d45d69645"
    assert row.database_name == "kg5f2e5e0da65d45d69645_analysis"
    assert row.initiated_by == BackupInitiator.FINAL.value
    assert row.s3_key == metadata.s3_key
    session.commit.assert_called_once()
    session.close.assert_called_once()

  @pytest.mark.asyncio
  async def test_delete_with_backup_fails_closed_when_the_backup_fails(
    self, service, mock_allocation_manager, mock_lbug_client, mock_parent_location
  ):
    mock_allocation_manager.find_database_location.return_value = mock_parent_location
    mock_lbug_client.list_databases.return_value = {
      "databases": [{"graph_id": "kg5f2e5e0da65d45d69645_analysis"}]
    }
    mock_lbug_client.query.return_value = {"data": [{"node_count": 100}]}

    manager = Mock()
    manager.create_backup = AsyncMock(side_effect=RuntimeError("s3 is down"))
    session = Mock()
    session.query.return_value.filter.return_value.first.return_value = None

    with (
      patch(
        "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance",
        return_value=mock_lbug_client,
      ),
      patch("robosystems.graph_api.client.GraphClient", return_value=mock_lbug_client),
      patch(
        "robosystems.operations.graph.engine.backup_manager.BackupManager",
        return_value=manager,
      ),
      patch("robosystems.database.SessionFactory", return_value=session),
    ):
      with pytest.raises(GraphAllocationError, match="was not deleted"):
        await service.delete_subgraph_database(
          "kg5f2e5e0da65d45d69645_analysis", force=True, create_backup=True
        )

    mock_lbug_client.delete_database.assert_not_called()
    session.add.assert_not_called()
    session.close.assert_called_once()

  @pytest.mark.asyncio
  async def test_delete_without_backup_reports_none_taken(
    self, service, mock_allocation_manager, mock_lbug_client, mock_parent_location
  ):
    mock_allocation_manager.find_database_location.return_value = mock_parent_location
    mock_lbug_client.list_databases.return_value = {
      "databases": [{"graph_id": "kg5f2e5e0da65d45d69645_analysis"}]
    }
    mock_lbug_client.query.return_value = {"data": [{"node_count": 0}]}

    with (
      patch(
        "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance",
        return_value=mock_lbug_client,
      ),
      patch("robosystems.graph_api.client.GraphClient", return_value=mock_lbug_client),
      patch(
        "robosystems.operations.graph.engine.backup_manager.BackupManager"
      ) as manager_cls,
    ):
      result = await service.delete_subgraph_database(
        "kg5f2e5e0da65d45d69645_analysis", create_backup=False
      )

    assert result["status"] == "deleted"
    assert result["backup_created"] is False
    assert result["backup_location"] is None
    manager_cls.assert_not_called()

  # NOTE: test_delete_subgraph_with_backup removed - create_backup capability
  # was removed from subgraph_service.py as part of S3 bucket restructure

  @pytest.mark.asyncio
  async def test_delete_purges_the_subgraph_from_the_shared_search_index(
    self, service, mock_allocation_manager, mock_lbug_client, mock_parent_location
  ):
    """Documents are indexed under the subgraph id in a tenant-shared index.
    A standalone delete-subgraph used to leave them there permanently (the
    parent's teardown purges by iterating rows this path has already removed),
    and a recreated subgraph of the same reusable name would resurface them.
    The delete now purges the index, off the event loop."""
    mock_allocation_manager.find_database_location.return_value = mock_parent_location
    mock_lbug_client.list_databases.return_value = {
      "databases": [{"graph_id": "kg5f2e5e0da65d45d69645_analysis"}]
    }
    mock_lbug_client.query.return_value = {"data": [{"node_count": 0}]}

    mock_os_client = Mock()
    with (
      patch(
        "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance",
        return_value=mock_lbug_client,
      ),
      patch("robosystems.graph_api.client.GraphClient", return_value=mock_lbug_client),
      patch("robosystems.operations.graph.subgraph_service.env") as mock_env,
      patch(
        "robosystems.operations.search.client.OpenSearchClient",
        return_value=mock_os_client,
      ) as os_cls,
    ):
      mock_env.SEMANTIC_SEARCH_ENABLED = True
      mock_env.OPENSEARCH_URL = "http://os:9200"
      mock_env.OPENSEARCH_INDEX = "documents"
      mock_env.GRAPH_API_URL = "http://localhost:8001"

      result = await service.delete_subgraph_database(
        "kg5f2e5e0da65d45d69645_analysis", force=True
      )

    assert result["status"] == "deleted"
    assert result["search_purged"] is True
    os_cls.assert_called_once_with("http://os:9200", "documents")
    mock_os_client.delete_by_graph_id.assert_called_once_with(
      "kg5f2e5e0da65d45d69645_analysis"
    )

  @pytest.mark.asyncio
  async def test_delete_is_a_clean_noop_when_search_disabled(
    self, service, mock_allocation_manager, mock_lbug_client, mock_parent_location
  ):
    mock_allocation_manager.find_database_location.return_value = mock_parent_location
    mock_lbug_client.list_databases.return_value = {
      "databases": [{"graph_id": "kg5f2e5e0da65d45d69645_analysis"}]
    }
    mock_lbug_client.query.return_value = {"data": [{"node_count": 0}]}

    with (
      patch(
        "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance",
        return_value=mock_lbug_client,
      ),
      patch("robosystems.graph_api.client.GraphClient", return_value=mock_lbug_client),
      patch("robosystems.operations.graph.subgraph_service.env") as mock_env,
    ):
      mock_env.SEMANTIC_SEARCH_ENABLED = False
      mock_env.GRAPH_API_URL = "http://localhost:8001"

      result = await service.delete_subgraph_database(
        "kg5f2e5e0da65d45d69645_analysis", force=True
      )

    assert result["status"] == "deleted"
    assert result["search_purged"] is False

  @pytest.mark.asyncio
  async def test_delete_outside_dev_routes_to_parent_instance(
    self, service, mock_allocation_manager, mock_lbug_client, mock_parent_location
  ):
    """Production leaves GRAPH_API_URL at its localhost default; delete must still
    resolve the parent's instance rather than call that default."""
    mock_allocation_manager.find_database_location.return_value = mock_parent_location
    mock_lbug_client.list_databases.return_value = {
      "databases": [{"graph_id": "kg5f2e5e0da65d45d69645_analysis"}]
    }
    mock_lbug_client.query.return_value = {"data": [{"node_count": 0}]}

    with (
      patch(
        "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance",
        return_value=mock_lbug_client,
      ) as instance_client,
      patch("robosystems.graph_api.client.GraphClient") as local_client,
      patch("robosystems.operations.graph.subgraph_service.env") as mock_env,
    ):
      mock_env.SEMANTIC_SEARCH_ENABLED = False
      mock_env.GRAPH_API_URL = "http://localhost:8001"
      mock_env.is_single_node.return_value = False

      result = await service.delete_subgraph_database(
        "kg5f2e5e0da65d45d69645_analysis", force=True
      )

    assert result["status"] == "deleted"
    local_client.assert_not_called()
    instance_client.assert_called_once_with(mock_parent_location.private_ip)

  @pytest.mark.asyncio
  async def test_delete_invalid_subgraph_id(self, service):
    """Test deletion with invalid subgraph ID."""
    with pytest.raises(ValueError) as exc_info:
      await service.delete_subgraph_database("not_a_subgraph")

    assert "Invalid subgraph ID" in str(exc_info.value)

  @pytest.mark.asyncio
  async def test_list_subgraphs_success(
    self, service, mock_allocation_manager, mock_lbug_client, mock_parent_location
  ):
    """Test listing subgraphs for a parent."""
    mock_allocation_manager.find_database_location.return_value = mock_parent_location
    mock_lbug_client.list_databases.return_value = {
      "databases": [
        {"graph_id": "kg5f2e5e0da65d45d69645"},  # Parent itself
        {"graph_id": "kg5f2e5e0da65d45d69645_analysis"},  # Subgraph
        {"graph_id": "kg5f2e5e0da65d45d69645_reporting"},  # Subgraph
        {"graph_id": "other_database"},  # Unrelated
      ]
    }

    with patch(
      "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance"
    ) as mock_get_client:
      with patch("robosystems.graph_api.client.GraphClient") as mock_graph_client_class:
        mock_graph_client_class.return_value = mock_lbug_client
        mock_get_client.return_value = mock_lbug_client

        result = await service.list_subgraph_databases("kg5f2e5e0da65d45d69645")

        assert len(result) == 2
        assert result[0]["graph_id"] == "kg5f2e5e0da65d45d69645_analysis"
        assert result[0]["subgraph_name"] == "analysis"
        assert result[1]["graph_id"] == "kg5f2e5e0da65d45d69645_reporting"
        assert result[1]["subgraph_name"] == "reporting"

  @pytest.mark.asyncio
  async def test_list_subgraphs_parent_not_found(
    self, service, mock_allocation_manager
  ):
    """Test listing subgraphs when parent doesn't exist."""
    mock_allocation_manager.find_database_location.return_value = None

    result = await service.list_subgraph_databases("nonexistent")

    assert result == []

  @pytest.mark.asyncio
  async def test_list_subgraphs_error_handling(
    self, service, mock_allocation_manager, mock_parent_location
  ):
    """Test error handling in list_subgraphs."""
    mock_allocation_manager.find_database_location.return_value = mock_parent_location

    with patch(
      "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance"
    ) as mock_get_client:
      mock_get_client.side_effect = Exception("Connection failed")

      result = await service.list_subgraph_databases("kg5f2e5e0da65d45d69645")

      assert result == []  # Returns empty list on error

  @pytest.mark.asyncio
  async def test_get_subgraph_info_success(
    self, service, mock_allocation_manager, mock_lbug_client, mock_parent_location
  ):
    """Test getting detailed subgraph information."""
    mock_allocation_manager.find_database_location.return_value = mock_parent_location
    mock_lbug_client.list_databases.return_value = {
      "databases": [{"graph_id": "kg5f2e5e0da65d45d69645_analysis"}]
    }
    mock_lbug_client.query.side_effect = [
      {"data": [{"count": 100}]},  # Node count
      {"data": [{"count": 50}]},  # Edge count
    ]
    mock_lbug_client.get_database.return_value = {
      "size_mb": 10.5,
      "last_modified": "2024-01-01T00:00:00Z",
    }

    with patch(
      "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance"
    ) as mock_get_client:
      with patch("robosystems.graph_api.client.GraphClient") as mock_graph_client_class:
        mock_graph_client_class.return_value = mock_lbug_client
        mock_get_client.return_value = mock_lbug_client

        result = await service.get_subgraph_info("kg5f2e5e0da65d45d69645_analysis")

        assert result is not None
        assert result["graph_id"] == "kg5f2e5e0da65d45d69645_analysis"
        assert result["subgraph_name"] == "analysis"
        assert result["statistics"]["node_count"] == 100
        assert result["statistics"]["edge_count"] == 50
        assert result["statistics"]["size_mb"] == 10.5

  @pytest.mark.asyncio
  async def test_get_subgraph_info_not_found(
    self, service, mock_allocation_manager, mock_lbug_client, mock_parent_location
  ):
    """Test getting info for non-existent subgraph."""
    mock_allocation_manager.find_database_location.return_value = mock_parent_location
    mock_lbug_client.list_databases.return_value = {
      "databases": []
    }  # Subgraph doesn't exist

    with patch(
      "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance"
    ) as mock_get_client:
      with patch("robosystems.graph_api.client.GraphClient") as mock_graph_client_class:
        mock_graph_client_class.return_value = mock_lbug_client
        mock_get_client.return_value = mock_lbug_client

        result = await service.get_subgraph_info("kg5f2e5e0da65d45d69645_missing")

        assert result is None

  @pytest.mark.asyncio
  async def test_get_subgraph_info_invalid_id(self, service):
    """Test getting info with invalid subgraph ID."""
    result = await service.get_subgraph_info("not_a_subgraph")

    assert result is None

  @pytest.mark.asyncio
  async def test_private_check_database_has_data(self, service, mock_lbug_client):
    """Test private method _check_database_has_data."""
    mock_lbug_client.query.return_value = {"data": [{"node_count": 50}]}

    result = await service._check_database_has_data(mock_lbug_client, "test_db")

    assert result is True

    # Test with no data
    mock_lbug_client.query.return_value = {"data": [{"node_count": 0}]}

    result = await service._check_database_has_data(mock_lbug_client, "test_db")

    assert result is False

  @pytest.mark.asyncio
  async def test_private_check_database_has_data_fails_closed(
    self, service, mock_lbug_client
  ):
    """A count that can't be read refuses the delete rather than allowing it."""
    mock_lbug_client.query.side_effect = Exception("instance unreachable")

    with pytest.raises(GraphAllocationError, match="force=True"):
      await service._check_database_has_data(mock_lbug_client, "test_db")

  # NOTE: test_private_create_backup and test_private_create_backup_not_implemented
  # removed - _create_backup method was removed from subgraph_service.py as part
  # of S3 bucket restructure (graph-sync bucket was unused)

  @pytest.mark.asyncio
  async def test_private_get_database_stats(self, service, mock_lbug_client):
    """Test private method _get_database_stats."""
    mock_lbug_client.query.side_effect = [
      {"data": [{"count": 100}]},  # Node count
      {"data": [{"count": 50}]},  # Edge count
    ]
    mock_lbug_client.get_database.return_value = {
      "size_mb": 25.5,
      "last_modified": "2024-01-01T00:00:00Z",
    }

    result = await service._get_database_stats(mock_lbug_client, "test_db")

    assert result["node_count"] == 100
    assert result["edge_count"] == 50
    assert result["size_mb"] == 25.5
    assert result["last_modified"] == "2024-01-01T00:00:00Z"

  @pytest.mark.asyncio
  async def test_private_get_database_stats_error(self, service, mock_lbug_client):
    """Test stats retrieval with errors."""
    mock_lbug_client.query.side_effect = Exception("Query failed")

    result = await service._get_database_stats(mock_lbug_client, "test_db")

    assert result["node_count"] is None
    assert result["edge_count"] is None


class TestSubgraphServiceIntegration:
  """Integration tests for SubgraphService."""

  @pytest.mark.asyncio
  @pytest.mark.integration
  async def test_full_subgraph_lifecycle(self, db_session):
    """Test complete subgraph lifecycle: create, list, get info, delete."""
    from robosystems.config.graph_tier import GraphTier
    from robosystems.models.core.graph import Graph

    parent_graph_id = "kg5f2e5e0da65d45d69645"

    # Create parent graph in database
    existing_graph = (
      db_session.query(Graph).filter(Graph.graph_id == parent_graph_id).first()
    )
    if not existing_graph:
      parent_graph = Graph(
        graph_id=parent_graph_id,
        graph_name="Parent Graph",
        graph_type="generic",
        graph_tier=GraphTier.LADYBUG_LARGE.value,
      )
      db_session.add(parent_graph)
      db_session.commit()

    service = SubgraphService()

    # Mock the dependencies
    mock_location = Mock()
    mock_location.instance_id = "i-test123"
    mock_location.private_ip = "10.0.1.100"

    from robosystems.graph_api.client import GraphClient

    mock_client = AsyncMock(spec=GraphClient)

    # Set up mock returns for lifecycle - need more calls now due to tier limit enforcement
    mock_client.list_databases.side_effect = [
      {"databases": []},  # Tier limit check - empty
      {"databases": []},  # Creation check - empty
      {
        "databases": [{"graph_id": f"{parent_graph_id}_test"}]
      },  # List check - has subgraph
      {
        "databases": [{"graph_id": f"{parent_graph_id}_test"}]
      },  # Get info check - exists
      {"databases": [{"graph_id": f"{parent_graph_id}_test"}]},  # Delete check - exists
    ]
    mock_client.query.return_value = {"data": [{"node_count": 0}]}

    with patch.object(
      service.allocation_manager, "find_database_location"
    ) as mock_find:
      mock_find.return_value = mock_location

      with (
        patch(
          "robosystems.operations.graph.subgraph_service.get_graph_client_for_instance"
        ) as mock_get_client,
        patch("robosystems.graph_api.client.GraphClient") as mock_graph_client_class,
      ):
        mock_graph_client_class.return_value = mock_client
        mock_get_client.return_value = mock_client

        # Create
        create_result = await service.create_subgraph_database(parent_graph_id, "test")
        assert create_result["status"] == "created"

        # List
        list_result = await service.list_subgraph_databases(parent_graph_id)
        assert len(list_result) == 1

        # Get Info
        info_result = await service.get_subgraph_info(f"{parent_graph_id}_test")
        assert info_result is not None

        # Delete
        delete_result = await service.delete_subgraph_database(
          f"{parent_graph_id}_test"
        )
        assert delete_result["status"] == "deleted"


class _NoClose:
  """Keeps the fixture session alive past the service's close."""

  def __init__(self, session):
    self._session = session

  def __getattr__(self, name):
    return getattr(self._session, name)

  def close(self):
    pass


class TestCreateSubgraphNaming:
  """A subgraph is listed under its display name, or its short name; a
  description is kept as the description, never shown as the name."""

  async def _create(self, test_db, test_user, test_org, **kwargs):
    from uuid import uuid4

    from robosystems.models.core import Graph

    parent = Graph.create(
      graph_id=f"kg{uuid4().hex[:16]}",
      org_id=test_org.id,
      graph_name="Parent",
      graph_type="generic",
      session=test_db,
    )
    service = SubgraphService()
    with (
      patch.object(
        service,
        "create_subgraph_database",
        new=AsyncMock(return_value={"status": "created", "instance_id": "i-test"}),
      ),
      patch(
        "robosystems.database.get_db_session",
        return_value=iter([_NoClose(test_db)]),
      ),
    ):
      result = await service.create_subgraph(
        parent_graph=parent,
        user=test_user,
        name="capstone",
        subgraph_type="empty",
        **kwargs,
      )
    return Graph.get_by_id(result["graph_id"], test_db)

  @pytest.mark.asyncio
  async def test_description_is_not_the_name(self, test_db, test_user, test_org):
    long_description = "Capstone knowledge graph: " + "x" * 200
    subgraph = await self._create(
      test_db, test_user, test_org, description=long_description
    )
    assert subgraph.graph_name == "capstone"
    assert subgraph.subgraph_metadata["description"] == long_description

  @pytest.mark.asyncio
  async def test_display_name_is_the_name(self, test_db, test_user, test_org):
    subgraph = await self._create(
      test_db, test_user, test_org, display_name="Capstone", description="d"
    )
    assert subgraph.graph_name == "Capstone"
    assert subgraph.subgraph_metadata["description"] == "d"


class TestCreateSubgraphSchemaStart:
  """The row records the schema the subgraph was given, and only a subgraph
  with the parent's tables can be forked."""

  async def _create(self, test_db, test_user, test_org, subgraph_type):
    from uuid import uuid4

    from robosystems.models.core import Graph

    parent = Graph.create(
      graph_id=f"kg{uuid4().hex[:16]}",
      org_id=test_org.id,
      graph_name="Parent",
      graph_type="entity",
      schema_extensions=["roboledger"],
      session=test_db,
    )
    service = SubgraphService()
    create_database = AsyncMock(
      return_value={"status": "created", "instance_id": "i-test"}
    )
    with (
      patch.object(service, "create_subgraph_database", new=create_database),
      patch(
        "robosystems.database.get_db_session",
        return_value=iter([_NoClose(test_db)]),
      ),
    ):
      result = await service.create_subgraph(
        parent_graph=parent,
        user=test_user,
        name="work",
        subgraph_type=subgraph_type,
      )
    return parent, Graph.get_by_id(result["graph_id"], test_db), create_database

  @pytest.mark.asyncio
  async def test_static_records_the_parents_schema(self, test_db, test_user, test_org):
    parent, subgraph, create_database = await self._create(
      test_db, test_user, test_org, "static"
    )
    assert subgraph.schema_extensions == ["roboledger"]
    assert subgraph.base_schema == parent.base_schema
    assert create_database.call_args.kwargs["include_base"] is True

  @pytest.mark.asyncio
  async def test_knowledge_records_knowledge_only(self, test_db, test_user, test_org):
    _, subgraph, create_database = await self._create(
      test_db, test_user, test_org, "knowledge"
    )
    assert subgraph.schema_extensions == ["knowledge"]
    assert subgraph.base_schema is None
    assert create_database.call_args.kwargs["include_base"] is False

  @pytest.mark.asyncio
  async def test_empty_records_no_schema(self, test_db, test_user, test_org):
    _, subgraph, create_database = await self._create(
      test_db, test_user, test_org, "empty"
    )
    assert subgraph.schema_extensions == []
    assert subgraph.base_schema is None
    assert create_database.call_args.kwargs["schema_extensions"] == []

  @pytest.mark.asyncio
  @pytest.mark.parametrize("subgraph_type", ["knowledge", "empty"])
  async def test_fork_refused_before_anything_is_created(self, subgraph_type):
    service = SubgraphService()
    create_database = AsyncMock()
    with (
      patch.object(service, "create_subgraph_database", new=create_database),
      pytest.raises(ValueError, match="fork_parent"),
    ):
      await service.create_subgraph(
        parent_graph=Mock(),
        user=Mock(),
        name="work",
        subgraph_type=subgraph_type,
        fork_parent=True,
      )
    create_database.assert_not_called()
