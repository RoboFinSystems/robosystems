"""The Graph API's hold on a graph's materialization lock."""

from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from robosystems.graph_api.core.ladybug import materialization_lock
from robosystems.graph_api.routers.databases import lock_guard


class FakeRedis:
  """One key, as Valkey keeps it."""

  def __init__(self, holder: str | None = None):
    self.holder = holder
    self.closed = False

  async def set(self, key, value, nx=False, ex=None):
    if self.holder is not None:
      return None
    self.holder = value
    return True

  async def eval(self, script, _keys, key, token, *args):
    if self.holder != token:
      return 0
    if script == materialization_lock._RELEASE_SCRIPT:
      self.holder = None
    return 1

  async def aclose(self):
    self.closed = True


@pytest.fixture
def valkey(monkeypatch):
  def _install(redis):
    monkeypatch.setattr(
      "robosystems.config.valkey_registry.create_async_redis_client",
      lambda _db: redis,
    )
    monkeypatch.setattr(
      materialization_lock.MaterializationLock,
      "acquire",
      _acquire_once,
    )
    return redis

  return _install


async def _acquire_once(self, timeout_seconds=5):
  self._acquired = bool(
    await self.redis.set(self.lock_key, self.token, nx=True, ex=self.ttl_seconds)
  )
  return self._acquired


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_free_lock_is_taken_and_is_the_callers_to_release(valkey):
  redis = valkey(FakeRedis())

  held = await lock_guard.take_materialization_lock("sec", None, "busy")

  assert held.owned and redis.holder == held.lock.token and not redis.closed
  await held.done()
  assert redis.holder is None and redis.closed


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_callers_token_is_adopted_and_not_the_guards_to_release(valkey):
  redis = valkey(FakeRedis(holder="tok-1"))

  held = await lock_guard.take_materialization_lock("sec", "tok-1", "busy")

  assert not held.owned and held.lock.token == "tok-1"
  await held.done()
  assert redis.holder == "tok-1" and redis.closed


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_held_lock_is_a_conflict_and_the_client_is_closed(valkey):
  redis = valkey(FakeRedis(holder="another-run"))

  with pytest.raises(HTTPException) as refused:
    await lock_guard.take_materialization_lock("sec", None, "busy")

  assert refused.value.status_code == 409 and refused.value.detail == "busy"
  assert redis.closed and redis.holder == "another-run"


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_token_that_is_not_the_holders_is_a_conflict(valkey):
  redis = valkey(FakeRedis(holder="another-run"))

  with pytest.raises(HTTPException) as refused:
    await lock_guard.take_materialization_lock("sec", "stale", "busy")

  assert refused.value.status_code == 409 and redis.closed


@pytest.mark.unit
@pytest.mark.asyncio
async def test_an_unreachable_lock_service_is_a_503(valkey):
  redis = valkey(FakeRedis(holder="tok-1"))
  redis.eval = AsyncMock(side_effect=ConnectionError("valkey down"))

  with pytest.raises(HTTPException) as refused:
    await lock_guard.take_materialization_lock("sec", "tok-1", "busy")

  assert refused.value.status_code == 503 and redis.closed


@pytest.mark.unit
@pytest.mark.asyncio
async def test_the_request_guard_releases_a_lock_it_took_and_keeps_an_adopted_one(
  valkey,
):
  redis = valkey(FakeRedis())
  async with lock_guard.materialization_lock_held("sec", None, "busy"):
    assert redis.holder is not None
  assert redis.holder is None and redis.closed

  redis = valkey(FakeRedis(holder="tok-1"))
  async with lock_guard.materialization_lock_held("sec", "tok-1", "busy"):
    pass
  assert redis.holder == "tok-1" and redis.closed
