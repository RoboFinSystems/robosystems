"""Graph client factory — routes a graph ID to the instance that holds it.

Two targets: a user graph's allocated instance (via the allocation manager,
cached in Valkey), and the shared replica ALB, which serves shared repositories
and only reads. Nothing writes to a shared repository through here: its file is
built whole by its own pipeline and the replicas boot from it. In development
both are the one local instance.
"""

import json
import time
from enum import Enum
from typing import Any

import redis.asyncio as redis

from robosystems.config import env
from robosystems.config.constants import (
  GRAPH_CONNECT_TIMEOUT,
  GRAPH_INSTANCE_CACHE_TTL,
  GRAPH_READ_TIMEOUT,
)
from robosystems.config.graph_tier import GraphTier
from robosystems.config.shared_repositories import is_shared_repository
from robosystems.config.valkey_registry import ValkeyDatabase
from robosystems.graph_api.client import GraphClient
from robosystems.logger import logger
from robosystems.middleware.graph.allocation_manager import LadybugAllocationManager
from robosystems.middleware.graph.utils import parse_subgraph_id
from robosystems.security.sealed_records import seal, unseal

# Graph instances hold the Valkey token, so cached routes are sealed: a
# forged entry could otherwise steer graph traffic to any address.
_LOCATION_SEAL = "graph-location"


def _unseal_cached(purpose: str, cached: Any) -> dict[str, Any] | None:
  """A sealed cache entry's record; None if absent or unsealed."""
  if not cached:
    return None
  try:
    record = unseal(purpose, json.loads(cached))
  except ValueError:
    return None
  if record is None:
    logger.warning(f"Ignored an unsealed {purpose} cache entry")
    return None
  return record


class GraphClientError(Exception):
  """Base exception for graph client errors."""

  pass


class ServiceUnavailableError(GraphClientError):
  """Raised when a required service is not available."""

  pass


class RouteError(GraphClientError):
  """Raised when a graph has no instance the operation can be routed to."""

  pass


class RouteTarget(Enum):
  """Routing target types."""

  USER_GRAPH = "user_graph"
  SHARED_REPLICA = "shared_replica"  # Read replicas via ALB
  SHARED_LOCAL = "shared_local"  # Development: the one local instance


class GraphClientFactory:
  """Creates graph clients routed to the backend that holds the graph."""

  _instance_cache_ttl = GRAPH_INSTANCE_CACHE_TTL

  _connect_timeout = GRAPH_CONNECT_TIMEOUT
  _read_timeout = GRAPH_READ_TIMEOUT

  @classmethod
  def _get_cache_key(cls, key_type: str, identifier: str = "") -> str:
    """Build a cache key, prefixed by environment so envs never share entries."""
    env_prefix = env.STACK_ENVIRONMENT or "dev"
    if identifier:
      return f"graph:{env_prefix}:{key_type}:{identifier}"
    return f"graph:{env_prefix}:{key_type}"

  @classmethod
  async def forget_location(cls, cache_key: str) -> None:
    """Delete a cached graph location. Best effort: the entry expires anyway."""
    redis_client = await cls._get_redis()
    if not redis_client:
      return
    try:
      await redis_client.delete(cache_key)
      logger.info(f"Dropped cached graph location {cache_key} after a connection error")
    except Exception as e:
      logger.warning(f"Could not drop cached graph location {cache_key}: {e}")
    finally:
      try:
        await redis_client.aclose()
      except Exception:
        pass

  @classmethod
  async def _get_redis(cls) -> redis.Redis | None:
    """Get a Redis client for route caching, or None when caching is unavailable.

    A fresh client is built per call rather than reused: background tasks run
    on their own event loops, and a client bound to a closed loop raises. Every
    failure path returns None so routing degrades to uncached lookups instead
    of failing.
    """
    if not env.GRAPH_REDIS_CACHE_ENABLED:
      return None

    try:
      import socket

      from robosystems.config.valkey_registry import create_async_redis_client

      # Constants are looked up on `socket` rather than hardcoded; they are
      # Linux-only and absent on macOS.
      keepalive_options = {}
      if env.ENVIRONMENT in ["prod", "staging"]:
        if hasattr(socket, "TCP_KEEPIDLE"):
          keepalive_options[socket.TCP_KEEPIDLE] = 30
        if hasattr(socket, "TCP_KEEPINTVL"):
          keepalive_options[socket.TCP_KEEPINTVL] = 10
        if hasattr(socket, "TCP_KEEPCNT"):
          keepalive_options[socket.TCP_KEEPCNT] = 6

      client = create_async_redis_client(
        ValkeyDatabase.GRAPH_ROUTING,
        decode_responses=True,
        max_connections=10,
        socket_keepalive=True,
        socket_keepalive_options=keepalive_options if keepalive_options else None,
      )

      try:
        await client.ping()
        return client
      except AttributeError as ae:
        # A changed event-loop context surfaces as an AttributeError on the
        # parser rather than a connection error.
        logger.debug(f"Redis connection state issue, skipping cache: {ae}")
        return None

    except Exception as e:
      logger.warning(f"Redis not available for caching: {e}")
      return None

  @classmethod
  async def create_client(
    cls,
    graph_id: str,
    operation_type: str = "read",
    environment: str | None = None,
    tier: GraphTier | None = None,
  ) -> GraphClient:
    """Create a graph client routed to whichever backend holds ``graph_id``.

    Shared repositories, and subgraphs of them, go to the replicas and are
    read-only outside development; everything else routes to the user graph's
    allocated instance.

    Raises ``ServiceUnavailableError`` when no endpoint can be resolved, and
    ``RouteError`` when the graph is not allocated to any instance or a write
    names a shared repository.
    """
    if environment is None:
      environment = env.STACK_ENVIRONMENT or "dev"

    logger.info(
      f"Creating graph client for graph={graph_id}, "
      f"operation={operation_type}, tier={tier}, env={environment}"
    )

    try:
      if is_shared_repository(graph_id.lower()):
        return await cls._create_shared_repository_client(graph_id, operation_type)

      subgraph_info = parse_subgraph_id(graph_id)
      if subgraph_info and is_shared_repository(subgraph_info.parent_graph_id.lower()):
        return await cls._create_shared_repository_client(graph_id, operation_type)

      return await cls._create_user_graph_client(graph_id, environment, tier)
    except ServiceUnavailableError as e:
      raise ServiceUnavailableError(
        f"Failed to create client for {graph_id} ({operation_type} operation): {e}. "
        f"Environment={environment}, Tier={tier}"
      )
    except Exception as e:
      logger.error(
        f"Unexpected error creating client for {graph_id}: {e}",
        extra={
          "graph_id": graph_id,
          "operation_type": operation_type,
          "environment": environment,
          "tier": tier,
        },
      )
      raise

  @classmethod
  async def _create_shared_repository_client(
    cls, graph_id: str, operation_type: str
  ) -> GraphClient:
    """Create a client for a shared repository.

    Development uses the single local instance for everything. Elsewhere the
    replicas answer reads, and a write is refused: they boot from the published
    file, so there is no instance a write could be kept on.
    """

    if env.is_single_node():
      target = RouteTarget.SHARED_LOCAL
      api_url = env.GRAPH_API_URL or "http://localhost:8001"
      logger.info(
        f"Dev environment: Routing {graph_id} {operation_type} to LadybugDB at {api_url}"
      )

    elif operation_type == "write":
      raise RouteError(
        f"{graph_id} is a shared repository and is read-only here: its file is "
        "built and published by its own pipeline"
      )

    else:
      target = RouteTarget.SHARED_REPLICA
      api_url = env.SHARED_REPLICA_ALB_URL
      if not api_url:
        raise ServiceUnavailableError(
          f"No read endpoint available for shared repository {graph_id}. "
          "Configure SHARED_REPLICA_ALB_URL."
        )
      logger.info(f"Routing {graph_id} READ to shared replica ALB")

    api_key = env.GRAPH_API_KEY

    if not api_key and not env.is_single_node() and not env.is_test():
      logger.warning(f"No API key configured for {target.value}")

    client = GraphClient(base_url=api_url, api_key=api_key)

    client._route_target = target.value
    client._graph_id = graph_id

    return client

  @classmethod
  async def _create_user_graph_client(
    cls, graph_id: str, environment: str | None, tier: GraphTier | None
  ) -> GraphClient:
    """Create a client for a user graph, resolving its allocated instance.

    Dev routes to the single local instance. Prod/staging asks the allocation
    manager which instance holds the graph. A subgraph routes to its *parent's*
    instance but targets the subgraph's own database, which is why
    ``_database_name`` is set separately from ``_graph_id``.
    """

    subgraph_info = parse_subgraph_id(graph_id)
    actual_graph_id = subgraph_info.parent_graph_id if subgraph_info else graph_id
    database_name = subgraph_info.database_name if subgraph_info else graph_id

    if subgraph_info:
      logger.info(
        f"Detected subgraph {graph_id} - routing via parent {actual_graph_id}, "
        f"database: {database_name}"
      )

    if env.is_single_node():
      api_url = env.GRAPH_API_URL or "http://localhost:8001"
      api_key = env.GRAPH_API_KEY

      logger.info(
        f"Dev environment: Routing user graph {graph_id} to local graph at {api_url}"
      )

      client = GraphClient(base_url=api_url, api_key=api_key)
      client._route_target = RouteTarget.USER_GRAPH.value
      client._graph_id = graph_id
      client._database_name = database_name

      return client

    # Keyed on actual_graph_id, so a parent and its subgraphs share one entry.
    cache_key = cls._get_cache_key("location", actual_graph_id)
    redis_client = await cls._get_redis()

    # Cache plain scalars only: a DatabaseLocation cannot be rebuilt from what
    # is stored here.
    private_ip: str | None = None
    instance_id: str | None = None
    if redis_client:
      try:
        cached = await redis_client.get(cache_key)
        location_data = _unseal_cached(_LOCATION_SEAL, cached)
        # The seal binds the entry to its graph, so one graph's location
        # cannot be copied under another's key.
        if (
          location_data
          and location_data.get("graph_id") == actual_graph_id
          and time.time() - location_data.get("timestamp", 0) < cls._instance_cache_ttl
        ):
          location = location_data["location"]
          private_ip = location["private_ip"]
          instance_id = location["instance_id"]
          logger.debug(f"Using cached location for {graph_id}")
      except Exception as e:
        logger.warning(f"Redis cache read failed for location: {e}")

    if private_ip is None:
      allocation_manager = LadybugAllocationManager(
        environment=environment or env.STACK_ENVIRONMENT
      )
      db_location = await allocation_manager.find_database_location(actual_graph_id)

      if not db_location:
        error_msg = (
          f"Database {actual_graph_id} not found in any instance. "
          f"It may need to be created first."
        )
        if subgraph_info:
          error_msg = (
            f"Parent graph {actual_graph_id} not found for subgraph {graph_id}. "
            f"The parent graph must be created before creating subgraphs."
          )
        raise RouteError(error_msg)

      private_ip = db_location.private_ip
      instance_id = db_location.instance_id

      if redis_client:
        try:
          location_data = {
            "graph_id": actual_graph_id,
            "location": {
              "instance_id": instance_id,
              "private_ip": private_ip,
            },
            "timestamp": time.time(),
          }
          await redis_client.setex(
            cache_key,
            cls._instance_cache_ttl,
            json.dumps(seal(_LOCATION_SEAL, location_data)),
          )
        except Exception as e:
          logger.warning(f"Redis cache write failed for location: {e}")

    api_url = f"http://{private_ip}:8001"
    api_key = env.GRAPH_API_KEY

    logger.info(f"Routing user graph {graph_id} to instance {instance_id} at {api_url}")

    if not api_key:
      logger.error("GRAPH_API_KEY is not set in environment!")

    client = GraphClient(base_url=api_url, api_key=api_key)

    client._route_target = RouteTarget.USER_GRAPH.value
    client._graph_id = graph_id
    # Differs from _graph_id for subgraphs — the client targets this database.
    client._database_name = database_name
    client._instance_id = instance_id
    client._location_cache_key = cache_key

    return client


async def get_graph_client(
  graph_id: str,
  operation_type: str = "read",
  environment: str | None = None,
  tier: GraphTier | None = None,
) -> GraphClient:
  """Get a routed graph client. Preferred entry point in async contexts."""
  return await GraphClientFactory.create_client(
    graph_id, operation_type, environment, tier
  )


async def get_graph_client_for_instance(
  instance_ip: str, api_key: str | None = None
) -> GraphClient:
  """Get a client pinned to one instance IP, bypassing routing entirely.

  Used by allocation, where the target instance is chosen before any database
  exists on it for the router to find.
  """
  if api_key is None:
    api_key = env.GRAPH_API_KEY

  api_url = f"http://{instance_ip}:8001"
  logger.info(f"Creating direct graph client for instance at {api_url}")

  return GraphClient(base_url=api_url, api_key=api_key)


async def boost_graph_memory(graph_id: str, target: str = "both") -> dict[str, Any]:
  """Raise memory limits for staging (``duckdb``) or materialization (``ladybug``).

  The boost stays active until :func:`release_graph_memory`. Never raises — a
  failed boost degrades to default limits rather than blocking the operation.
  """
  client = await get_graph_client(graph_id, operation_type="write")

  try:
    result = await client.boost_memory(graph_id, target=target)
    logger.info(f"Memory boost for {graph_id}: {result.get('message', 'done')}")
    return result
  except Exception as e:
    logger.warning(f"Failed to boost memory for {graph_id}: {e}")
    return {
      "graph_id": graph_id,
      "target": target,
      "duckdb_boosted": False,
      "ladybug_boosted": False,
      "message": f"Boost failed: {e}",
    }
  finally:
    await client.close()


async def release_graph_memory(
  graph_id: str, target: str = "both", aggressive: bool = True
) -> dict[str, Any]:
  """Close connections and return buffer memory to the OS.

  Unlike :meth:`GraphClient.restore_memory`, which only lowers the ceiling,
  this frees the buffers. ``aggressive`` adds GC and ``malloc_trim`` on the
  LadybugDB side. Never raises.
  """
  client = await get_graph_client(graph_id, operation_type="write")

  try:
    result = await client.release_memory(graph_id, target=target, aggressive=aggressive)
    logger.info(f"Memory release for {graph_id}: {result.get('message', 'done')}")
    return result
  except Exception as e:
    logger.warning(f"Failed to release memory for {graph_id}: {e}")
    return {
      "graph_id": graph_id,
      "target": target,
      "duckdb_connections_closed": 0,
      "duckdb_released": False,
      "ladybug_released": False,
      "message": f"Release failed: {e}",
    }
  finally:
    await client.close()
