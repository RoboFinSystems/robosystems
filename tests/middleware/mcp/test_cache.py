"""Tests for the MCP result cache helpers."""

from unittest.mock import AsyncMock, Mock, patch

import pytest

from robosystems.middleware.mcp import cache


@pytest.mark.unit
@pytest.mark.asyncio
async def test_invalidation_drops_the_schema_and_info_of_one_graph():
  redis = Mock()
  redis.delete = AsyncMock()
  with patch.object(cache, "get_mcp_cache_client", return_value=redis):
    await cache.invalidate_schema_cache("kg1_scratch")
  redis.delete.assert_awaited_once_with(
    "mcp:kg1_scratch:get-graph-schema", "mcp:kg1_scratch:get-graph-info"
  )


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_cache_failure_never_raises():
  redis = Mock()
  redis.delete = AsyncMock(side_effect=ConnectionError("valkey down"))
  with patch.object(cache, "get_mcp_cache_client", return_value=redis):
    await cache.invalidate_schema_cache("kg1_scratch")
