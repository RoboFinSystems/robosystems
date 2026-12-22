"""Comprehensive unit tests for GraphClientFactory.

Covers cache key generation, shared repository vs user graph routing, and
subgraph parsing.
"""

import json
import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from robosystems.config.graph_tier import GraphTier
from robosystems.graph_api.client.factory import (
  GraphClientFactory,
  RouteError,
  RouteTarget,
  ServiceUnavailableError,
  get_graph_client,
  get_graph_client_for_instance,
)
from robosystems.security.sealed_records import seal

FACTORY_MODULE = "robosystems.graph_api.client.factory"


# ---------------------------------------------------------------------------
# Cache keys
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestGraphClientFactoryCacheKey:
  """Tests for _get_cache_key method."""

  def test_cache_key_with_identifier(self):
    """Cache key includes env prefix, type, and identifier."""
    with patch(f"{FACTORY_MODULE}.env") as mock_env:
      mock_env.ENVIRONMENT = "prod"
      mock_env.STACK_ENVIRONMENT = "prod"
      key = GraphClientFactory._get_cache_key("location", "kg123")
    assert key == "graph:prod:location:kg123"

  def test_cache_key_without_identifier(self):
    """Cache key without identifier omits trailing component."""
    with patch(f"{FACTORY_MODULE}.env") as mock_env:
      mock_env.ENVIRONMENT = "staging"
      mock_env.STACK_ENVIRONMENT = "staging"
      key = GraphClientFactory._get_cache_key("location")
    assert key == "graph:staging:location"

  def test_cache_key_fallback_env(self):
    """Falls back to 'dev' when no environment is set."""
    with patch(f"{FACTORY_MODULE}.env") as mock_env:
      mock_env.ENVIRONMENT = None
      mock_env.STACK_ENVIRONMENT = None
      key = GraphClientFactory._get_cache_key("alb", "sec")
    assert key == "graph:dev:alb:sec"


# ---------------------------------------------------------------------------
# _determine_read_target
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestCreateSharedRepositoryClient:
  """Tests for _create_shared_repository_client routing."""

  @pytest.mark.asyncio
  async def test_dev_routes_to_local_graph(self):
    """In dev, shared repos route to local graph instance."""
    with patch(f"{FACTORY_MODULE}.env") as mock_env:
      mock_env.is_single_node.return_value = True
      mock_env.is_test.return_value = False
      mock_env.GRAPH_API_URL = "http://localhost:8001"
      mock_env.GRAPH_API_KEY = "dev-key"
      mock_env.ENVIRONMENT = "dev"
      mock_env.STACK_ENVIRONMENT = "dev"

      with patch(f"{FACTORY_MODULE}.GraphClient") as MockClient:
        mock_client = MagicMock()
        MockClient.return_value = mock_client

        await GraphClientFactory._create_shared_repository_client("sec", "read")

        MockClient.assert_called_once_with(
          base_url="http://localhost:8001", api_key="dev-key"
        )
        assert mock_client._route_target == RouteTarget.SHARED_LOCAL.value
        assert mock_client._graph_id == "sec"

  @pytest.mark.asyncio
  async def test_a_write_outside_dev_is_refused(self):
    """No instance holds a copy a write would survive on."""
    with (
      patch(f"{FACTORY_MODULE}.env") as mock_env,
      patch(f"{FACTORY_MODULE}.GraphClient") as MockClient,
    ):
      mock_env.is_single_node.return_value = False
      mock_env.STACK_ENVIRONMENT = "prod"
      # Neither is a place to write to, whatever they are set to.
      mock_env.GRAPH_API_URL = "http://localhost:8001"
      mock_env.SHARED_REPLICA_ALB_URL = "http://alb.example.com"

      with pytest.raises(RouteError, match="read-only"):
        await GraphClientFactory.create_client("sec", "write")
      MockClient.assert_not_called()

  @pytest.mark.asyncio
  @pytest.mark.parametrize("api_key", ["prod-key", None])
  async def test_a_read_outside_dev_goes_to_the_replicas(self, api_key):
    with (
      patch(f"{FACTORY_MODULE}.env") as mock_env,
      patch(f"{FACTORY_MODULE}.GraphClient") as MockClient,
    ):
      mock_env.is_single_node.return_value = False
      mock_env.is_test.return_value = False
      mock_env.GRAPH_API_KEY = api_key
      mock_env.SHARED_REPLICA_ALB_URL = "http://alb.example.com"

      client = await GraphClientFactory._create_shared_repository_client("sec", "read")

      MockClient.assert_called_once_with(
        base_url="http://alb.example.com", api_key=api_key
      )
      assert client._route_target == RouteTarget.SHARED_REPLICA.value

  @pytest.mark.asyncio
  async def test_a_read_with_no_replicas_is_unavailable(self):
    """GRAPH_API_URL defaults to localhost, so it is no fallback here."""
    with patch(f"{FACTORY_MODULE}.env") as mock_env:
      mock_env.is_single_node.return_value = False
      mock_env.GRAPH_API_URL = "http://localhost:8001"
      mock_env.SHARED_REPLICA_ALB_URL = ""

      with pytest.raises(ServiceUnavailableError, match="No read endpoint available"):
        await GraphClientFactory._create_shared_repository_client("sec", "read")


# ---------------------------------------------------------------------------
# create_client top-level routing
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestCreateClient:
  """Tests for the top-level create_client routing."""

  @pytest.mark.asyncio
  async def test_shared_repo_routes_to_shared_client(self):
    """Shared repository IDs route to _create_shared_repository_client."""
    with (
      patch(f"{FACTORY_MODULE}.env") as mock_env,
      patch(f"{FACTORY_MODULE}.is_shared_repository", return_value=True),
      patch.object(
        GraphClientFactory,
        "_create_shared_repository_client",
        new_callable=AsyncMock,
      ) as mock_create,
    ):
      mock_env.ENVIRONMENT = "dev"
      mock_env.STACK_ENVIRONMENT = "dev"
      mock_client = MagicMock()
      mock_create.return_value = mock_client

      result = await GraphClientFactory.create_client("sec", "read")

      mock_create.assert_called_once_with("sec", "read")
      assert result is mock_client

  @pytest.mark.asyncio
  async def test_shared_repo_subgraph_routes_to_shared_client(self):
    """Subgraphs of shared repos route to _create_shared_repository_client."""
    mock_subgraph_info = MagicMock()
    mock_subgraph_info.parent_graph_id = "sec"

    with (
      patch(f"{FACTORY_MODULE}.env") as mock_env,
      patch(f"{FACTORY_MODULE}.is_shared_repository", side_effect=[False, True]),
      patch(f"{FACTORY_MODULE}.parse_subgraph_id", return_value=mock_subgraph_info),
      patch.object(
        GraphClientFactory,
        "_create_shared_repository_client",
        new_callable=AsyncMock,
      ) as mock_create,
    ):
      mock_env.ENVIRONMENT = "dev"
      mock_env.STACK_ENVIRONMENT = "dev"
      mock_client = MagicMock()
      mock_create.return_value = mock_client

      await GraphClientFactory.create_client("sec_historical", "read")

      mock_create.assert_called_once_with("sec_historical", "read")

  @pytest.mark.asyncio
  async def test_user_graph_routes_to_user_client(self):
    """Non-shared graphs route to _create_user_graph_client."""
    with (
      patch(f"{FACTORY_MODULE}.env") as mock_env,
      patch(f"{FACTORY_MODULE}.is_shared_repository", return_value=False),
      patch(f"{FACTORY_MODULE}.parse_subgraph_id", return_value=None),
      patch.object(
        GraphClientFactory,
        "_create_user_graph_client",
        new_callable=AsyncMock,
      ) as mock_create,
    ):
      mock_env.ENVIRONMENT = "dev"
      mock_env.STACK_ENVIRONMENT = "dev"
      mock_client = MagicMock()
      mock_create.return_value = mock_client

      await GraphClientFactory.create_client("kg123456", "write")

      mock_create.assert_called_once_with("kg123456", "dev", None)

  @pytest.mark.asyncio
  async def test_service_unavailable_wraps_with_context(self):
    """ServiceUnavailableError is re-raised with context."""
    with (
      patch(f"{FACTORY_MODULE}.env") as mock_env,
      patch(f"{FACTORY_MODULE}.is_shared_repository", return_value=False),
      patch(f"{FACTORY_MODULE}.parse_subgraph_id", return_value=None),
      patch.object(
        GraphClientFactory,
        "_create_user_graph_client",
        side_effect=ServiceUnavailableError("no instance"),
      ),
    ):
      mock_env.ENVIRONMENT = "dev"
      mock_env.STACK_ENVIRONMENT = "dev"

      with pytest.raises(ServiceUnavailableError, match="kg123456"):
        await GraphClientFactory.create_client("kg123456", "read")


# ---------------------------------------------------------------------------
# User graph client creation
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestCreateUserGraphClient:
  """Tests for _create_user_graph_client routing."""

  @pytest.mark.asyncio
  async def test_dev_routes_to_local(self):
    """In dev, user graphs route to local graph instance."""
    with patch(f"{FACTORY_MODULE}.env") as mock_env:
      mock_env.is_single_node.return_value = True
      mock_env.GRAPH_API_URL = "http://localhost:8001"
      mock_env.GRAPH_API_KEY = "dev-key"

      with (
        patch(f"{FACTORY_MODULE}.parse_subgraph_id", return_value=None),
        patch(f"{FACTORY_MODULE}.GraphClient") as MockClient,
      ):
        mock_client = MagicMock()
        MockClient.return_value = mock_client

        await GraphClientFactory._create_user_graph_client("kg123", "dev", None)

        MockClient.assert_called_once_with(
          base_url="http://localhost:8001", api_key="dev-key"
        )
        assert mock_client._route_target == RouteTarget.USER_GRAPH.value
        assert mock_client._graph_id == "kg123"
        assert mock_client._database_name == "kg123"

  @pytest.mark.asyncio
  async def test_dev_subgraph_uses_parent_routing(self):
    """In dev, subgraph routes to local but uses subgraph database name."""
    mock_subgraph_info = MagicMock()
    mock_subgraph_info.parent_graph_id = "kg123"
    mock_subgraph_info.database_name = "kg123_dev"

    with patch(f"{FACTORY_MODULE}.env") as mock_env:
      mock_env.is_single_node.return_value = True
      mock_env.GRAPH_API_URL = "http://localhost:8001"
      mock_env.GRAPH_API_KEY = "dev-key"

      with (
        patch(
          f"{FACTORY_MODULE}.parse_subgraph_id",
          return_value=mock_subgraph_info,
        ),
        patch(f"{FACTORY_MODULE}.GraphClient") as MockClient,
      ):
        mock_client = MagicMock()
        MockClient.return_value = mock_client

        await GraphClientFactory._create_user_graph_client("kg123_dev", "dev", None)

        assert mock_client._graph_id == "kg123_dev"
        assert mock_client._database_name == "kg123_dev"

  @pytest.mark.asyncio
  async def test_prod_raises_route_error_when_no_location(self):
    """In prod, RouteError when allocation manager returns None."""
    with patch(f"{FACTORY_MODULE}.env") as mock_env:
      mock_env.is_single_node.return_value = False
      mock_env.ENVIRONMENT = "prod"
      mock_env.STACK_ENVIRONMENT = "prod"
      mock_env.GRAPH_API_KEY = "prod-key"
      mock_env.GRAPH_REDIS_CACHE_ENABLED = False

      with (
        patch(f"{FACTORY_MODULE}.parse_subgraph_id", return_value=None),
        patch(f"{FACTORY_MODULE}.LadybugAllocationManager") as MockAllocManager,
      ):
        mock_manager = AsyncMock()
        MockAllocManager.return_value = mock_manager
        mock_manager.find_database_location.return_value = None

        with pytest.raises(RouteError, match="not found"):
          await GraphClientFactory._create_user_graph_client("kg999", "prod", None)

  @pytest.mark.asyncio
  async def test_prod_subgraph_error_message_references_parent(self):
    """RouteError for subgraph mentions parent graph."""
    mock_subgraph_info = MagicMock()
    mock_subgraph_info.parent_graph_id = "kg123"
    mock_subgraph_info.database_name = "kg123_dev"

    with patch(f"{FACTORY_MODULE}.env") as mock_env:
      mock_env.is_single_node.return_value = False
      mock_env.ENVIRONMENT = "prod"
      mock_env.STACK_ENVIRONMENT = "prod"
      mock_env.GRAPH_API_KEY = "prod-key"
      mock_env.GRAPH_REDIS_CACHE_ENABLED = False

      with (
        patch(
          f"{FACTORY_MODULE}.parse_subgraph_id",
          return_value=mock_subgraph_info,
        ),
        patch(f"{FACTORY_MODULE}.LadybugAllocationManager") as MockAllocManager,
      ):
        mock_manager = AsyncMock()
        MockAllocManager.return_value = mock_manager
        mock_manager.find_database_location.return_value = None

        with pytest.raises(RouteError, match="Parent graph kg123 not found"):
          await GraphClientFactory._create_user_graph_client("kg123_dev", "prod", None)


class _FakeRedis:
  """Minimal stateful async Redis stand-in for routing-cache round-trips."""

  def __init__(self):
    self.store: dict[str, str] = {}

  async def get(self, key):
    return self.store.get(key)

  async def setex(self, key, _ttl, value):
    self.store[key] = value


@pytest.mark.unit
class TestUserGraphLocationCache:
  """Regression coverage for the prod/staging routing location cache (#758).

  The write path stored {instance_id, private_ip, database_name} scalars while
  the read path tried to reconstruct a DatabaseLocation dataclass — which has
  required fields the payload never carried, so every read raised and the cache
  was effectively dead. Routing only needs private_ip + instance_id, so both
  paths now exchange those scalars directly.
  """

  @pytest.mark.asyncio
  async def test_location_cache_round_trips(self):
    """Write then read of the routing cache must round-trip (no second lookup)."""
    fake_redis = _FakeRedis()

    mock_location = MagicMock()
    mock_location.private_ip = "10.0.7.7"
    mock_location.instance_id = "i-roundtrip"

    with patch(f"{FACTORY_MODULE}.env") as mock_env:
      mock_env.is_single_node.return_value = False
      mock_env.ENVIRONMENT = "prod"
      mock_env.STACK_ENVIRONMENT = "prod"
      mock_env.GRAPH_API_KEY = "prod-key"

      with (
        patch(f"{FACTORY_MODULE}.parse_subgraph_id", return_value=None),
        patch.object(
          GraphClientFactory,
          "_get_redis",
          new_callable=AsyncMock,
          return_value=fake_redis,
        ),
        patch(f"{FACTORY_MODULE}.LadybugAllocationManager") as MockAllocManager,
        patch(f"{FACTORY_MODULE}.GraphClient") as MockClient,
      ):
        mock_manager = AsyncMock()
        MockAllocManager.return_value = mock_manager
        mock_manager.find_database_location.return_value = mock_location
        MockClient.return_value = MagicMock()

        # First call misses → allocation lookup + cache write.
        await GraphClientFactory._create_user_graph_client("kg123", "prod", None)
        # Second call hits the cache → no second allocation lookup.
        await GraphClientFactory._create_user_graph_client("kg123", "prod", None)

      assert mock_manager.find_database_location.call_count == 1
      # Both calls routed to the cached instance IP.
      assert MockClient.call_args_list[-1].kwargs["base_url"] == "http://10.0.7.7:8001"

  @pytest.mark.asyncio
  async def test_cache_write_stores_routing_scalars(self):
    """Cached payload carries only the scalars the read path consumes."""
    mock_redis = AsyncMock()
    mock_redis.get.return_value = None  # force a miss

    mock_location = MagicMock()
    mock_location.private_ip = "10.0.9.9"
    mock_location.instance_id = "i-fresh"

    with patch(f"{FACTORY_MODULE}.env") as mock_env:
      mock_env.is_single_node.return_value = False
      mock_env.ENVIRONMENT = "prod"
      mock_env.STACK_ENVIRONMENT = "prod"
      mock_env.GRAPH_API_KEY = "prod-key"

      with (
        patch(f"{FACTORY_MODULE}.parse_subgraph_id", return_value=None),
        patch.object(
          GraphClientFactory,
          "_get_redis",
          new_callable=AsyncMock,
          return_value=mock_redis,
        ),
        patch(f"{FACTORY_MODULE}.LadybugAllocationManager") as MockAllocManager,
        patch(f"{FACTORY_MODULE}.GraphClient") as MockClient,
      ):
        mock_manager = AsyncMock()
        MockAllocManager.return_value = mock_manager
        mock_manager.find_database_location.return_value = mock_location
        MockClient.return_value = MagicMock()

        await GraphClientFactory._create_user_graph_client("kg123", "prod", None)

    mock_redis.setex.assert_called_once()
    cached = json.loads(mock_redis.setex.call_args.args[2])
    assert cached["location"] == {"instance_id": "i-fresh", "private_ip": "10.0.9.9"}
    assert "database_name" not in cached["location"]

  @pytest.mark.asyncio
  async def test_cache_hit_skips_allocation_lookup(self):
    """A fresh cached location routes without touching the allocation manager."""
    mock_redis = AsyncMock()
    mock_redis.get.return_value = json.dumps(
      seal(
        "graph-location",
        {
          "graph_id": "kg123",
          "location": {"instance_id": "i-cached", "private_ip": "10.0.5.5"},
          "timestamp": time.time(),
        },
      )
    )

    with patch(f"{FACTORY_MODULE}.env") as mock_env:
      mock_env.is_single_node.return_value = False
      mock_env.ENVIRONMENT = "prod"
      mock_env.STACK_ENVIRONMENT = "prod"
      mock_env.GRAPH_API_KEY = "prod-key"

      with (
        patch(f"{FACTORY_MODULE}.parse_subgraph_id", return_value=None),
        patch.object(
          GraphClientFactory,
          "_get_redis",
          new_callable=AsyncMock,
          return_value=mock_redis,
        ),
        patch(f"{FACTORY_MODULE}.LadybugAllocationManager") as MockAllocManager,
        patch(f"{FACTORY_MODULE}.GraphClient") as MockClient,
      ):
        mock_client = MagicMock()
        MockClient.return_value = mock_client

        await GraphClientFactory._create_user_graph_client("kg123", "prod", None)

      MockAllocManager.assert_not_called()
      MockClient.assert_called_once_with(
        base_url="http://10.0.5.5:8001", api_key="prod-key"
      )
      assert mock_client._instance_id == "i-cached"

  @pytest.mark.parametrize(
    "cached",
    [
      {
        "graph_id": "kg123",
        "location": {"instance_id": "i-forged", "private_ip": "10.0.9.9"},
        "timestamp": "now",
      },
      seal(
        "graph-location",
        {
          "graph_id": "kgother",
          "location": {"instance_id": "i-other", "private_ip": "10.0.9.9"},
          "timestamp": time.time(),
        },
      ),
    ],
    ids=["unsealed", "sealed-for-another-graph"],
  )
  @pytest.mark.asyncio
  async def test_a_cached_location_the_platform_did_not_seal_for_this_graph_is_ignored(
    self, cached
  ):
    """Graph instances hold the Valkey token; a route they could write is not
    followed."""
    if cached.get("timestamp") == "now":
      cached["timestamp"] = time.time()
    mock_redis = AsyncMock()
    mock_redis.get.return_value = json.dumps(cached)

    with patch(f"{FACTORY_MODULE}.env") as mock_env:
      mock_env.is_single_node.return_value = False
      mock_env.ENVIRONMENT = "prod"
      mock_env.STACK_ENVIRONMENT = "prod"
      mock_env.GRAPH_API_KEY = "prod-key"

      with (
        patch(f"{FACTORY_MODULE}.parse_subgraph_id", return_value=None),
        patch.object(
          GraphClientFactory,
          "_get_redis",
          new_callable=AsyncMock,
          return_value=mock_redis,
        ),
        patch(f"{FACTORY_MODULE}.LadybugAllocationManager") as MockAllocManager,
        patch(f"{FACTORY_MODULE}.GraphClient") as MockClient,
      ):
        location = MagicMock(private_ip="10.0.1.1", instance_id="i-real")
        MockAllocManager.return_value.find_database_location = AsyncMock(
          return_value=location
        )
        await GraphClientFactory._create_user_graph_client("kg123", "prod", None)

      MockClient.assert_called_once_with(
        base_url="http://10.0.1.1:8001", api_key="prod-key"
      )


# ---------------------------------------------------------------------------
# Convenience functions
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestConvenienceFunctions:
  """Tests for module-level convenience functions."""

  @pytest.mark.asyncio
  async def test_get_graph_client_delegates_to_factory(self):
    """get_graph_client calls GraphClientFactory.create_client."""
    with patch.object(
      GraphClientFactory, "create_client", new_callable=AsyncMock
    ) as mock_create:
      mock_client = MagicMock()
      mock_create.return_value = mock_client

      result = await get_graph_client("sec", "write", "dev", GraphTier.LADYBUG_STANDARD)

      mock_create.assert_called_once_with(
        "sec", "write", "dev", GraphTier.LADYBUG_STANDARD
      )
      assert result is mock_client

  @pytest.mark.asyncio
  async def test_get_graph_client_for_instance_creates_direct_client(self):
    """get_graph_client_for_instance creates client for direct IP access."""
    with patch(f"{FACTORY_MODULE}.GraphClient") as MockClient:
      mock_client = MagicMock()
      MockClient.return_value = mock_client

      result = await get_graph_client_for_instance("10.0.1.123", "my-key")

      MockClient.assert_called_once_with(
        base_url="http://10.0.1.123:8001", api_key="my-key"
      )
      assert result is mock_client

  @pytest.mark.asyncio
  async def test_get_graph_client_for_instance_default_key(self):
    """get_graph_client_for_instance uses env key when none provided."""
    with (
      patch(f"{FACTORY_MODULE}.env") as mock_env,
      patch(f"{FACTORY_MODULE}.GraphClient") as MockClient,
    ):
      mock_env.GRAPH_API_KEY = "env-key"
      mock_client = MagicMock()
      MockClient.return_value = mock_client

      await get_graph_client_for_instance("10.0.1.123")

      MockClient.assert_called_once_with(
        base_url="http://10.0.1.123:8001", api_key="env-key"
      )


# ---------------------------------------------------------------------------
# Exception classes
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestFactoryExceptions:
  """Tests for factory exception hierarchy."""

  def test_graph_client_error_is_base(self):
    """GraphClientError is the base exception."""
    from robosystems.graph_api.client.factory import GraphClientError

    error = GraphClientError("test")
    assert isinstance(error, Exception)

  def test_service_unavailable_is_graph_client_error(self):
    """ServiceUnavailableError inherits from GraphClientError."""
    error = ServiceUnavailableError("unavailable")
    from robosystems.graph_api.client.factory import GraphClientError

    assert isinstance(error, GraphClientError)

  def test_route_error_is_graph_client_error(self):
    """RouteError inherits from GraphClientError."""
    error = RouteError("no route")
    from robosystems.graph_api.client.factory import GraphClientError

    assert isinstance(error, GraphClientError)


# ---------------------------------------------------------------------------
# RouteTarget enum
# ---------------------------------------------------------------------------


@pytest.mark.unit
class TestRouteTarget:
  """Tests for RouteTarget enum."""

  def test_user_graph_value(self):
    assert RouteTarget.USER_GRAPH.value == "user_graph"

  def test_shared_replica_value(self):
    assert RouteTarget.SHARED_REPLICA.value == "shared_replica"


@pytest.mark.unit
class TestMemoryHelpersCloseClient:
  """The boost/release helpers must close the client they open."""

  @pytest.mark.asyncio
  @pytest.mark.parametrize(
    ("helper", "method"),
    [
      ("boost_graph_memory", "boost_memory"),
      ("release_graph_memory", "release_memory"),
    ],
  )
  async def test_client_closed_when_call_raises(self, helper, method):
    import robosystems.graph_api.client.factory as factory_module

    client = MagicMock()
    setattr(client, method, AsyncMock(side_effect=RuntimeError("down")))
    client.close = AsyncMock()

    with patch(f"{FACTORY_MODULE}.get_graph_client", AsyncMock(return_value=client)):
      result = await getattr(factory_module, helper)("kg_test")

    assert "failed" in result["message"].lower()
    client.close.assert_awaited_once()
