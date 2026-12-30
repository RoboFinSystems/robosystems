"""An operation's stream reports its end whenever the operation ends.

Against real Valkey, on a spare database: the storage, the pub/sub relay and
the connection manager are the real ones. An event reaches a stream live only
once it is listening, so an operation that settles before that, or while the
relay is not heard, has to be found in storage.
"""

from __future__ import annotations

import asyncio
import json
import uuid

import pytest
import redis
import redis.asyncio as redis_async

from robosystems.config.valkey_registry import ValkeyDatabase, ValkeyURLBuilder
from robosystems.middleware.sse import event_storage as event_storage_mod
from robosystems.middleware.sse import redis_subscriber as subscriber_mod
from robosystems.middleware.sse import streaming as streaming_mod
from robosystems.middleware.sse.event_storage import (
  EventType,
  OperationStatus,
  SSEEventStorage,
)
from robosystems.middleware.sse.streaming import create_sse_stream_starlette

pytestmark = pytest.mark.integration

_SCRATCH_DB = 13
_USER = "usr_stream_test"


def _scratch_url():
  url = ValkeyURLBuilder.build_authenticated_url(
    ValkeyDatabase.SSE, include_ssl_params=False
  )
  return f"{url.rsplit('/', 1)[0]}/{_SCRATCH_DB}"


def _scratch_client(*args, **kwargs):
  return redis_async.from_url(_scratch_url(), decode_responses=True)


@pytest.fixture
async def storage(monkeypatch):
  async def no_eviction(operation_id):
    return None

  client = _scratch_client()
  store = SSEEventStorage(redis_client=client)
  store._sync_redis = redis.from_url(_scratch_url(), decode_responses=True)
  monkeypatch.setattr(streaming_mod, "_connection_manager", None)
  monkeypatch.setattr(streaming_mod, "get_event_storage", lambda: store)
  monkeypatch.setattr(streaming_mod.SSEDefaults, "KEEPALIVE_INTERVAL", 0.2)
  monkeypatch.setattr(event_storage_mod, "_invalidate_idempotency", no_eviction)
  monkeypatch.setattr(
    event_storage_mod, "_invalidate_idempotency_sync", lambda operation_id: None
  )
  monkeypatch.setattr(subscriber_mod, "create_async_redis_client", _scratch_client)

  subscriber = subscriber_mod.RedisEventSubscriber()
  monkeypatch.setattr(subscriber_mod, "_redis_subscriber", subscriber)
  await subscriber.start()
  yield store
  await subscriber.stop()
  keys = [key async for key in client.scan_iter("sse:operation:*")]
  if keys:
    await client.delete(*keys)
  store._sync_redis.close()
  await client.aclose()


async def _operation(storage) -> str:
  operation_id = f"op_{uuid.uuid4().hex}"
  await storage.create_operation("cypher_query", _USER, "kg1", operation_id)
  return operation_id


async def _rest(stream) -> list[tuple[str, dict]]:
  """Everything the stream still sends, up to its own end."""

  async def drain():
    return [(e["event"], json.loads(e["data"])) async for e in stream]

  events = await asyncio.wait_for(drain(), timeout=8)
  return [e for e in events if e[0] != "keepalive"]


def _sequences(events) -> list[int]:
  return [data["sequence_number"] for _, data in events if "sequence_number" in data]


async def _wait_until_listening(operation_id):
  manager = streaming_mod.get_connection_manager()
  while not await manager.get_active_connections(operation_id):
    await asyncio.sleep(0.01)
  await asyncio.sleep(0.1)


@pytest.mark.parametrize(
  ("event_type", "status"),
  [
    (EventType.OPERATION_COMPLETED, OperationStatus.COMPLETED),
    (EventType.OPERATION_ERROR, OperationStatus.FAILED),
    (EventType.OPERATION_CANCELLED, OperationStatus.CANCELLED),
    (EventType.OPERATION_AWAITING_INPUT, OperationStatus.AWAITING_INPUT),
  ],
)
async def test_an_operation_that_settles_during_setup_ends_its_stream(
  storage, event_type, status
):
  operation_id = await _operation(storage)
  stream = create_sse_stream_starlette(operation_id, _USER)
  assert (await anext(stream))["event"] == "connected"

  await storage.store_event(operation_id, event_type, {"result": {"rows": 1}})
  events = await _rest(stream)

  assert [name for name, _ in events] == [str(event_type), "stream_end"]
  assert events[-1][1]["status"] == status


async def test_the_status_may_lag_the_event_that_sets_it(storage, monkeypatch):
  """The event is stored and published first; a stream opened between the two
  finds the event and a status that still says running."""
  operation_id = await _operation(storage)

  async def not_yet(*args):
    return None

  monkeypatch.setattr(storage, "_update_operation_metadata", not_yet)
  await storage.store_event(operation_id, EventType.OPERATION_COMPLETED, {})

  events = await _rest(create_sse_stream_starlette(operation_id, _USER))

  assert [name for name, _ in events] == [
    "connected",
    "operation_completed",
    "stream_end",
  ]
  assert events[-1][1]["status"] == "completed"


async def test_a_resumed_stream_replays_from_its_sequence_once(storage):
  operation_id = await _operation(storage)
  for percent in (10, 20, 30):
    await storage.store_event(
      operation_id, EventType.OPERATION_PROGRESS, {"progress_percent": percent}
    )
  stream = create_sse_stream_starlette(operation_id, _USER, from_sequence=2)
  await anext(stream)

  await storage.store_event(operation_id, EventType.OPERATION_COMPLETED, {})
  events = await _rest(stream)

  assert _sequences(events) == [2, 3, 4]
  assert events[-1] == ("stream_end", events[-1][1])
  assert events[-1][1]["status"] == "completed"


async def test_an_event_both_heard_and_stored_is_sent_once(storage, monkeypatch):
  operation_id = await _operation(storage)
  subscriber = subscriber_mod.get_redis_subscriber()
  subscribe = subscriber.subscribe_to_operation

  async def subscribe_then_hear(op):
    await subscribe(op)
    await storage.store_event(op, EventType.OPERATION_PROGRESS, {"n": 1})
    queues = streaming_mod.get_connection_manager().connection_queues
    while not any(queue.qsize() for queue in queues.values()):
      await asyncio.sleep(0.01)

  monkeypatch.setattr(subscriber, "subscribe_to_operation", subscribe_then_hear)
  stream = create_sse_stream_starlette(operation_id, _USER)
  rest = asyncio.create_task(_rest(stream))
  await _wait_until_listening(operation_id)
  await asyncio.sleep(1.2)
  await storage.store_event(operation_id, EventType.OPERATION_COMPLETED, {})

  assert _sequences(await rest) == [1, 2]


async def test_a_running_operation_replays_nothing_at_zero(storage):
  operation_id = await _operation(storage)
  await storage.store_event(operation_id, EventType.OPERATION_STARTED, {})
  await storage.store_event(operation_id, EventType.OPERATION_PROGRESS, {})

  rest = asyncio.create_task(_rest(create_sse_stream_starlette(operation_id, _USER)))
  await _wait_until_listening(operation_id)
  await storage.store_event(operation_id, EventType.OPERATION_PROGRESS, {})
  await storage.store_event(operation_id, EventType.OPERATION_COMPLETED, {})
  events = await rest

  assert _sequences(events) == [3, 4]
  assert events[-1][1]["status"] == "completed"


async def test_an_operation_that_settles_unheard_ends_its_stream(storage):
  """A second stream on the operation closes and takes the channel with it."""
  operation_id = await _operation(storage)
  rest = asyncio.create_task(_rest(create_sse_stream_starlette(operation_id, _USER)))
  await _wait_until_listening(operation_id)
  await subscriber_mod.get_redis_subscriber().unsubscribe_from_operation(operation_id)

  await storage.store_event(operation_id, EventType.OPERATION_COMPLETED, {})
  events = await rest

  assert [name for name, _ in events][-2:] == ["operation_completed", "stream_end"]
  assert events[-1][1]["status"] == "completed"


async def test_a_pause_already_resumed_does_not_end_the_stream(storage):
  operation_id = await _operation(storage)
  await storage.store_event(operation_id, EventType.OPERATION_AWAITING_INPUT, {})
  stream = create_sse_stream_starlette(operation_id, _USER)
  await anext(stream)

  await storage.store_event(operation_id, EventType.OPERATION_RESUMED, {})
  rest = asyncio.create_task(_rest(stream))
  await _wait_until_listening(operation_id)
  await storage.store_event(operation_id, EventType.OPERATION_COMPLETED, {})
  events = await rest

  assert _sequences(events) == [1, 2, 3]
  assert events[-1][1]["status"] == "completed"


async def test_a_failed_look_at_storage_leaves_the_stream_open(storage, monkeypatch):
  operation_id = await _operation(storage)
  rest = asyncio.create_task(_rest(create_sse_stream_starlette(operation_id, _USER)))
  await _wait_until_listening(operation_id)

  async def unreachable(operation_id):
    raise ConnectionError("storage unreachable")

  with monkeypatch.context() as patched:
    patched.setattr(storage, "get_operation_metadata", unreachable)
    await asyncio.sleep(0.5)
  await storage.store_event(operation_id, EventType.OPERATION_COMPLETED, {})
  events = await rest

  assert [name for name, _ in events][-2:] == ["operation_completed", "stream_end"]


async def _store(storage, writer, operation_id, event_type, data):
  """Through either writer: the API's, or the one background jobs use."""
  if writer == "sync":
    return await asyncio.to_thread(
      storage.store_event_sync, operation_id, event_type, data
    )
  return await storage.store_event(operation_id, event_type, data)


async def _expire(storage, operation_id, *names):
  """What the keys' own TTL does, without the wait."""
  await storage._redis_client.delete(
    *(f"sse:operation:{name}:{operation_id}" for name in names)
  )


@pytest.mark.parametrize(
  ("writer", "expired"),
  [
    ("sync", ["seq"]),
    ("async", ["seq"]),
    ("sync", ["seq", "events"]),
    ("async", ["seq", "events"]),
    # A run that outlives its record: only a background job can still write.
    ("sync", ["seq", "meta"]),
    ("sync", ["seq", "events", "meta"]),
  ],
)
@pytest.mark.parametrize("from_sequence", [0, 1])
async def test_an_open_stream_outlives_its_counter(
  storage, writer, expired, from_sequence
):
  operation_id = await _operation(storage)
  started = asyncio.Event()
  events = []

  async def read():
    async for frame in create_sse_stream_starlette(operation_id, _USER, from_sequence):
      if frame["event"] != "keepalive":
        events.append((frame["event"], json.loads(frame["data"])))
      if frame["event"] == "operation_started":
        started.set()

  reader = asyncio.create_task(read())
  await _wait_until_listening(operation_id)
  await _store(storage, writer, operation_id, EventType.OPERATION_STARTED, {})
  await asyncio.wait_for(started.wait(), timeout=8)

  await _expire(storage, operation_id, *expired)
  await _store(
    storage, writer, operation_id, EventType.OPERATION_ERROR, {"error": "timed out"}
  )
  await asyncio.wait_for(reader, timeout=8)

  assert [name for name, _ in events] == [
    "connected",
    "operation_started",
    "operation_error",
    "stream_end",
  ]
  assert events[-1][1]["status"] == "failed"


@pytest.mark.parametrize("writer", ["sync", "async"])
async def test_a_reconnect_after_the_counter_expired(storage, writer):
  """Numbers carry on, so `last seen + 1` still finds what came after it."""
  operation_id = await _operation(storage)
  for event_type in (EventType.OPERATION_STARTED, EventType.OPERATION_PROGRESS):
    await _store(storage, writer, operation_id, event_type, {})
  await _expire(storage, operation_id, "seq")
  await _store(storage, writer, operation_id, EventType.OPERATION_COMPLETED, {})

  resumed = await _rest(create_sse_stream_starlette(operation_id, _USER, 3))
  replayed = await _rest(create_sse_stream_starlette(operation_id, _USER))

  assert [name for name, _ in resumed] == [
    "connected",
    "operation_completed",
    "stream_end",
  ]
  assert _sequences(replayed) == [1, 2, 3]
  assert [name for name, _ in replayed][-2:] == ["operation_completed", "stream_end"]


@pytest.mark.parametrize("renewed_by", ["sync", "async", "result"])
async def test_the_counter_lives_as_long_as_the_operation(storage, renewed_by):
  operation_id = await _operation(storage)
  counter = f"sse:operation:seq:{operation_id}"
  await storage._redis_client.expire(counter, 5)

  if renewed_by == "result":
    await asyncio.to_thread(
      storage.update_operation_result_sync, operation_id, {"graph_id": "kg1"}
    )
  else:
    await _store(storage, renewed_by, operation_id, EventType.OPERATION_PROGRESS, {})

  record = f"sse:operation:meta:{operation_id}"
  assert await storage._redis_client.ttl(counter) >= (
    await storage._redis_client.ttl(record)
  )
