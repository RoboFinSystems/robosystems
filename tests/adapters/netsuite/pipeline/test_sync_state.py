"""A failed sync's bookkeeping."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest
from dagster import build_asset_context

from robosystems.adapters.netsuite.pipeline.configs import NetSuiteSyncConfig
from robosystems.adapters.netsuite.pipeline.sync_state import (
  end_failed_sync,
  release_sync_lock,
)

_PATCH_REDIS = "robosystems.config.valkey_registry.create_redis_client"
_PATCH_RELEASE = "robosystems.middleware.auth.distributed_lock.release_lock_by_id"
_PATCH_SESSION = "robosystems.database.SessionFactory"
_PATCH_GET = "robosystems.models.core.connection.connection.Connection.get_by_id"


def _config(**overrides) -> NetSuiteSyncConfig:
  return NetSuiteSyncConfig(
    graph_id="kg_test123", connection_id="conn_ns", user_id="user_xyz", **overrides
  )


@pytest.mark.unit
class TestSyncState:
  def test_no_lock_id_releases_nothing(self):
    with patch(_PATCH_RELEASE) as release:
      release_sync_lock(build_asset_context(), _config())
    release.assert_not_called()

  def test_the_lock_is_the_dispatchers_per_connection_key(self):
    with patch(_PATCH_REDIS), patch(_PATCH_RELEASE, return_value=True) as release:
      release_sync_lock(build_asset_context(), _config(sync_lock_id="lock-1"))
    assert release.call_args.kwargs["lock_key"] == "qb_sync:conn_ns"
    assert release.call_args.kwargs["lock_id"] == "lock-1"

  def test_a_lock_failure_is_not_raised(self):
    with patch(_PATCH_REDIS, side_effect=RuntimeError("valkey down")):
      release_sync_lock(build_asset_context(), _config(sync_lock_id="lock-1"))

  def test_end_failed_sync_records_the_failure_and_releases(self):
    connection = MagicMock()
    with (
      patch(_PATCH_SESSION, return_value=MagicMock()),
      patch(_PATCH_GET, return_value=connection),
      patch(_PATCH_REDIS),
      patch(_PATCH_RELEASE, return_value=True) as release,
    ):
      end_failed_sync(
        build_asset_context(),
        _config(sync_lock_id="lock-1", since_date="2026-01-01"),
        ValueError("boom"),
      )
    result = connection.record_sync_result.call_args.args[1]
    assert result["status"] == "failed"
    assert result["error"] == {"code": "ValueError", "message": "boom"}
    assert result["window"] == {"since_date": "2026-01-01", "full_rebuild": False}
    release.assert_called_once()
