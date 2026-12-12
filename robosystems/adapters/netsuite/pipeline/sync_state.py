"""A failed sync's bookkeeping: the failure recorded on the connection, and
the per-connection sync lock released."""

from __future__ import annotations

from datetime import UTC, datetime

from dagster import AssetExecutionContext

from .configs import NetSuiteSyncConfig

# The dispatcher keys every provider's sync lock this way, NetSuite included
# (connection_service and bank_feed.sync acquire it under this name).
SYNC_LOCK_PREFIX = "qb_sync"


def end_failed_sync(
  context: AssetExecutionContext, config: NetSuiteSyncConfig, exc: BaseException
) -> None:
  """For a stage before the load: its failure skips the load, so record the
  failed attempt and release the lock here."""
  record_failed_sync_result(context, config, exc)
  release_sync_lock(context, config)


def release_sync_lock(
  context: AssetExecutionContext, config: NetSuiteSyncConfig
) -> None:
  """Best-effort; the lock's TTL is the fallback. An empty ``sync_lock_id``
  means Valkey was unavailable at acquire time."""
  if not config.sync_lock_id:
    return
  try:
    from robosystems.config.valkey_registry import ValkeyDatabase, create_redis_client
    from robosystems.middleware.auth.distributed_lock import release_lock_by_id

    redis_client = create_redis_client(ValkeyDatabase.LOCKS)
    released = release_lock_by_id(
      redis_client,
      lock_key=f"{SYNC_LOCK_PREFIX}:{config.connection_id}",
      lock_id=config.sync_lock_id,
    )
    if released:
      context.log.info(
        f"Released the per-connection sync lock for connection {config.connection_id}"
      )
    else:
      context.log.info(
        f"Sync lock release no-op for connection {config.connection_id} "
        f"(lock already expired or held by someone else)"
      )
  except Exception as e:
    context.log.warning(
      f"Failed to release the sync lock for connection {config.connection_id} "
      f"(non-fatal; TTL is the fallback): {e}"
    )


def record_failed_sync_result(
  context: AssetExecutionContext, config: NetSuiteSyncConfig, exc: BaseException
) -> None:
  """Persist a failed-attempt outcome without advancing last_sync."""
  from robosystems.database import SessionFactory
  from robosystems.models.core.connection.connection import Connection

  try:
    session = SessionFactory()
    try:
      conn = Connection.get_by_id(config.connection_id, session)
      if conn:
        conn.record_sync_result(
          session,
          {
            "status": "failed",
            "synced_at": datetime.now(UTC).isoformat(),
            "window": {
              "since_date": config.since_date or None,
              "full_rebuild": bool(config.full_rebuild),
            },
            "error": {"code": type(exc).__name__, "message": str(exc)[:500]},
          },
        )
        context.log.info("Recorded failed sync result on connection")
    finally:
      session.close()
  except Exception as e:
    context.log.warning(f"Failed to record sync failure (non-fatal): {e}")
