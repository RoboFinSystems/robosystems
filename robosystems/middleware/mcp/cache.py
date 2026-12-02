"""The MCP result cache (Valkey ``MCP_CACHE``): its client and key, and the
invalidation a schema change needs."""

from typing import Any

from robosystems.logger import logger

_client: Any = None

# The cached results that list a graph's tables.
SCHEMA_LISTING_TOOLS = ("get-graph-schema", "get-graph-info")


def get_mcp_cache_client() -> Any:
  """The shared async client for MCP_CACHE, created on first call (not at
  import, so the URL resolves at runtime)."""
  global _client
  if _client is None:
    from robosystems.config.valkey_registry import (
      ValkeyDatabase,
      create_async_redis_client,
    )

    _client = create_async_redis_client(ValkeyDatabase.MCP_CACHE)
  return _client


def mcp_cache_key(graph_id: str, tool_name: str) -> str:
  """Only argument-free tools are cached, so graph_id + tool_name is unique."""
  return f"mcp:{graph_id}:{tool_name}"


async def invalidate_schema_cache(graph_id: str) -> None:
  """Drop the graph's cached schema and info so the next read shows a table
  just created, changed or dropped. A failure is logged, never raised: the
  schema change itself already happened."""
  try:
    await get_mcp_cache_client().delete(
      *(mcp_cache_key(graph_id, name) for name in SCHEMA_LISTING_TOOLS)
    )
  except Exception as e:
    logger.warning(f"MCP schema cache invalidation failed on {graph_id}: {e}")
