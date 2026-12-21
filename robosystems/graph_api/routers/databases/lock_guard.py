"""Hold a graph's materialization lock for a Graph API request, or for the
background task one starts."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from fastapi import HTTPException
from fastapi import status as http_status

from robosystems.logger import logger

if TYPE_CHECKING:
  from robosystems.graph_api.core.ladybug.materialization_lock import (
    MaterializationLock,
  )


def _lock_unavailable() -> HTTPException:
  return HTTPException(
    status_code=http_status.HTTP_503_SERVICE_UNAVAILABLE,
    detail="Materialization lock service unavailable; retry shortly",
    headers={"Retry-After": "30"},
  )


@dataclass
class HeldLock:
  """A graph's materialization lock, held for a request or the task it starts.

  ``owned`` says this side acquired it, and so releases it; a lock adopted
  from the caller's token stays the caller's.
  """

  lock: MaterializationLock
  owned: bool
  redis_client: Any

  async def done(self) -> None:
    """Release the lock if it is ours and close its client. Never raises."""
    if self.owned:
      await self.lock.release()
    try:
      await self.redis_client.aclose()
    except Exception as e:
      logger.debug(f"Closing the materialization lock client failed: {e}")


async def take_materialization_lock(
  graph_id: str, token: str | None, conflict_detail: str
) -> HeldLock:
  """Hold ``graph_id``'s materialization lock, failing closed.

  With ``token`` the caller already holds the lock, and the token must be the
  stored one; without, the lock is acquired here. The caller ends the hold
  with ``done``. A held or unverified lock is a 409, and an unreachable
  Valkey a 503.
  """
  from robosystems.config.valkey_registry import (
    ValkeyDatabase,
    create_async_redis_client,
  )
  from robosystems.graph_api.core.ladybug.materialization_lock import (
    MaterializationLock,
  )

  try:
    redis_client = create_async_redis_client(ValkeyDatabase.LOCKS)
  except Exception as e:
    logger.warning(f"Materialization lock unavailable for {graph_id}: {e}")
    raise _lock_unavailable() from e

  async def _close() -> None:
    try:
      await redis_client.aclose()
    except Exception as e:
      logger.debug(f"Closing the materialization lock client failed: {e}")

  try:
    if token:
      adopted = await MaterializationLock.adopt(redis_client, graph_id, token)
      if adopted is None:
        raise HTTPException(
          status_code=http_status.HTTP_409_CONFLICT, detail=conflict_detail
        )
      return HeldLock(adopted, False, redis_client)
    owned = MaterializationLock(redis_client, graph_id)
    if not await owned.acquire(timeout_seconds=5):
      if owned.last_backend_error:
        raise _lock_unavailable()
      raise HTTPException(
        status_code=http_status.HTTP_409_CONFLICT, detail=conflict_detail
      )
    return HeldLock(owned, True, redis_client)
  except HTTPException:
    await _close()
    raise
  except Exception as e:
    logger.warning(f"Materialization lock unavailable for {graph_id}: {e}")
    await _close()
    raise _lock_unavailable() from e


@asynccontextmanager
async def materialization_lock_held(
  graph_id: str, token: str | None, conflict_detail: str
) -> AsyncIterator[None]:
  """Run the block under ``graph_id``'s materialization lock, failing closed.

  With ``token`` the caller already holds the lock, and the token must be the
  stored one; without, the lock is acquired here and released after. Either
  way a held or unverified lock is a 409, and an unreachable Valkey a 503.
  """
  held = await take_materialization_lock(graph_id, token, conflict_detail)
  try:
    yield
  finally:
    await held.done()
