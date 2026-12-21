"""Tests for database backup and restore routes."""

import io
import json
import zipfile
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from robosystems.graph_api.core.ladybug import get_ladybug_service
from robosystems.graph_api.routers.databases import backup as backup_module
from robosystems.graph_api.routers.databases import restore as restore_module


class FakeConnection:
  def __init__(self, recorder, fail=False):
    self._recorder = recorder
    self._fail = fail

  def execute(self, sql):
    if self._fail:
      raise RuntimeError("checkpoint boom")
    self._recorder.append(sql)


class FakeDBManager:
  def __init__(self, databases, checkpoint_fails=False):
    self._databases = databases
    self.connection_pool = None
    self.executed: list[str] = []
    self.opened_read_only: list[bool] = []
    self._checkpoint_fails = checkpoint_fails

  def list_databases(self):
    return list(self._databases)

  @contextmanager
  def get_connection(self, graph_id, read_only=True):
    self.opened_read_only.append(read_only)
    yield FakeConnection(self.executed, fail=self._checkpoint_fails)


class FakeClusterService:
  def __init__(self, read_only=False, databases=None, checkpoint_fails=False):
    self.read_only = read_only
    self.db_manager = FakeDBManager(databases or [], checkpoint_fails)


@pytest.fixture
def backup_client(monkeypatch):
  """Create TestClient with backup router and patched task manager."""
  app = FastAPI()
  app.include_router(backup_module.router)

  task_manager = SimpleNamespace(
    create_task=AsyncMock(return_value="task-123"),
    fail_task=AsyncMock(),
    update_task=AsyncMock(),
    complete_task=AsyncMock(),
  )
  monkeypatch.setattr(backup_module, "backup_task_manager", task_manager)

  # Mock the background task function so it doesn't actually execute
  perform_backup_mock = AsyncMock()
  monkeypatch.setattr(backup_module, "perform_backup", perform_backup_mock)

  def _factory(cluster_service):
    app.dependency_overrides[get_ladybug_service] = lambda: cluster_service
    client = TestClient(app)
    client.task_manager = task_manager  # attach for assertions
    client.perform_backup_mock = perform_backup_mock  # attach for assertions
    return client

  return _factory


@pytest.fixture
def restore_client(monkeypatch):
  """Create TestClient with restore router and patched task manager."""
  app = FastAPI()
  app.include_router(restore_module.router)

  task_manager = SimpleNamespace(
    create_task=AsyncMock(return_value="task-456"),
    fail_task=AsyncMock(),
    update_task=AsyncMock(),
    complete_task=AsyncMock(),
  )
  monkeypatch.setattr(restore_module, "restore_task_manager", task_manager)

  # Mock the background task function so it doesn't actually execute
  perform_restore_mock = AsyncMock()
  monkeypatch.setattr(restore_module, "perform_restore", perform_restore_mock)

  def _factory(cluster_service):
    app.dependency_overrides[get_ladybug_service] = lambda: cluster_service
    client = TestClient(app)
    client.task_manager = task_manager
    client.perform_restore_mock = perform_restore_mock
    return client

  return _factory


def test_create_backup_rejects_on_read_only(backup_client):
  cluster = FakeClusterService(read_only=True, databases=["graph1"])
  client = backup_client(cluster)

  response = client.post(
    "/databases/graph1/backup",
    json={
      "backup_format": "full_dump",
      "include_metadata": True,
      "compression": True,
    },
  )

  assert response.status_code == 403
  assert "not allowed" in response.json()["detail"]
  client.task_manager.create_task.assert_not_awaited()


def test_create_backup_initiates_task(backup_client):
  cluster = FakeClusterService(read_only=False, databases=["graph1"])
  client = backup_client(cluster)

  response = client.post(
    "/databases/graph1/backup",
    json={
      "backup_format": "full_dump",
      "include_metadata": True,
      "compression": True,
    },
  )

  assert response.status_code == 200
  data = response.json()
  assert data["task_id"] == "task-123"
  assert data["database"] == "graph1"
  assert data["status"] == "initiated"

  client.task_manager.create_task.assert_awaited_once()
  _, kwargs = client.task_manager.create_task.await_args
  assert kwargs["task_type"] == "backup"
  assert kwargs["metadata"]["database"] == "graph1"

  # Backup is now processed in background task, not immediately failed
  # Note: Background task execution is not tested here (would need async test)


def test_restore_rejects_existing_database_without_force(restore_client):
  cluster = FakeClusterService(read_only=False, databases=["graph1"])
  client = restore_client(cluster)

  response = client.post(
    "/databases/graph1/restore",
    data={
      "s3_bucket": "test-bucket",
      "s3_key": "backups/graph1.zip",
      "create_system_backup": "true",
      "force_overwrite": "false",
    },
  )

  assert response.status_code == 409
  assert "already exists" in response.json()["detail"]
  client.task_manager.create_task.assert_not_awaited()


def test_restore_initiates_task_with_metadata(restore_client):
  cluster = FakeClusterService(read_only=False, databases=["graph1"])
  client = restore_client(cluster)

  response = client.post(
    "/databases/graph1/restore",
    data={
      "s3_bucket": "test-bucket",
      "s3_key": "backups/graph1.zip",
      "create_system_backup": "true",
      "force_overwrite": "true",
    },
  )

  assert response.status_code == 200
  payload = response.json()
  assert payload["task_id"] == "task-456"
  assert payload["database"] == "graph1"
  assert payload["status"] == "initiated"
  assert payload["system_backup_created"] is True

  client.task_manager.create_task.assert_awaited_once()
  _, kwargs = client.task_manager.create_task.await_args
  assert kwargs["task_type"] == "restore"
  assert kwargs["metadata"]["database"] == "graph1"
  assert kwargs["metadata"]["s3_bucket"] == "test-bucket"
  assert kwargs["metadata"]["s3_key"] == "backups/graph1.zip"
  assert kwargs["metadata"]["create_system_backup"] is True
  assert kwargs["metadata"]["force_overwrite"] is True

  client.task_manager.fail_task.assert_not_awaited()


def test_restore_passes_system_backup_choice_to_background_task(restore_client):
  """The caller's create_system_backup choice must reach `perform_restore`.

  It rides RestoreJob into `_import_full_dump`, which is the only thing that
  snapshots the database before overwriting it. Dropping the flag here would
  silently force a snapshot the caller opted out of.
  """
  cluster = FakeClusterService(read_only=False, databases=["graph1"])
  client = restore_client(cluster)

  response = client.post(
    "/databases/graph1/restore",
    data={
      "s3_bucket": "test-bucket",
      "s3_key": "backups/graph1.zip",
      "create_system_backup": "false",
      "force_overwrite": "true",
    },
  )

  assert response.status_code == 200
  assert response.json()["system_backup_created"] is False

  _, kwargs = client.perform_restore_mock.call_args
  assert kwargs["create_system_backup"] is False


@pytest.mark.asyncio
async def test_download_backup_returns_zip_for_file_db(monkeypatch, tmp_path):
  cluster = FakeClusterService(read_only=False, databases=["graph1"])
  db_file = tmp_path / "graph1.lbdb"
  db_file.write_bytes(b"lbug-data")

  monkeypatch.setattr(
    "robosystems.middleware.graph.utils.MultiTenantUtils.get_database_path_for_graph",
    lambda graph_id: str(db_file),
  )

  response = await restore_module.download_backup(
    graph_id="graph1", ladybug_service=cluster
  )

  assert response.headers["X-Database"] == "graph1"
  assert response.headers["X-Backup-Format"] == "full_dump"
  assert int(response.headers["X-Backup-Size"]) > 0

  backup_bytes = response.body
  assert isinstance(backup_bytes, bytes)

  with zipfile.ZipFile(io.BytesIO(backup_bytes), "r") as zf:
    # The .lbdb plus the manifest. The graph's memories are added by the
    # worker, which can read the platform database; this instance cannot.
    namelist = zf.namelist()
    assert sorted(namelist) == ["backup-manifest.json", "graph1.lbdb"]
    extracted = zf.read("graph1.lbdb")
    assert extracted == b"lbug-data"

    manifest = json.loads(zf.read("backup-manifest.json"))
    assert manifest["graph_id"] == "graph1"
    assert manifest["database_form"] == "file"
    assert "memory" not in manifest

  assert "X-Backup-Memory" not in response.headers

  # The WAL must be folded into the main file before it is copied — without
  # this the backup captures the database as of its last pool eviction, which
  # for a graph written to since then is stale and for a young one is empty.
  assert cluster.db_manager.executed == ["CHECKPOINT"]
  assert cluster.db_manager.opened_read_only == [False]


@pytest.mark.asyncio
async def test_download_backup_aborts_when_checkpoint_fails(monkeypatch, tmp_path):
  """A failed checkpoint must fail the backup, not fall through to a stale copy.

  Falling through is the whole defect class: a backup that reports success over
  incomplete data is worse than one that never ran.
  """
  cluster = FakeClusterService(
    read_only=False, databases=["graph1"], checkpoint_fails=True
  )
  db_file = tmp_path / "graph1.lbdb"
  db_file.write_bytes(b"lbug-data")

  monkeypatch.setattr(
    "robosystems.middleware.graph.utils.MultiTenantUtils.get_database_path_for_graph",
    lambda graph_id: str(db_file),
  )

  with pytest.raises(HTTPException) as exc:
    await restore_module.download_backup(graph_id="graph1", ladybug_service=cluster)

  assert exc.value.status_code == 500
  assert "checkpoint" in exc.value.detail.lower()


@pytest.mark.asyncio
async def test_download_backup_checkpoints_only_known_databases():
  """The membership check must precede the checkpoint.

  LadybugDB creates a database when the path is absent, so checkpointing an
  unknown graph would mint an empty one and satisfy the existence guard.
  """
  cluster = FakeClusterService(read_only=False, databases=["graph1"])

  with pytest.raises(HTTPException) as exc:
    await restore_module.download_backup(graph_id="ghost", ladybug_service=cluster)

  assert exc.value.status_code == 404
  assert cluster.db_manager.executed == []


@pytest.mark.asyncio
async def test_download_backup_missing_path_returns_404(monkeypatch):
  cluster = FakeClusterService(read_only=False, databases=["graph1"])
  monkeypatch.setattr(
    "robosystems.middleware.graph.utils.MultiTenantUtils.get_database_path_for_graph",
    lambda graph_id: "/nonexistent/path/graph1.lbdb",
  )

  with pytest.raises(HTTPException) as exc:
    await restore_module.download_backup(graph_id="graph1", ladybug_service=cluster)

  assert exc.value.status_code == 404
  assert "not found" in exc.value.detail.lower()


@pytest.mark.asyncio
async def test_download_backup_rejects_read_only():
  cluster = FakeClusterService(read_only=True, databases=["graph1"])

  with pytest.raises(HTTPException) as exc:
    await restore_module.download_backup(graph_id="graph1", ladybug_service=cluster)

  assert exc.value.status_code == 403


@pytest.mark.asyncio
async def test_download_backup_missing_database_returns_404():
  cluster = FakeClusterService(read_only=False, databases=[])

  with pytest.raises(HTTPException) as exc:
    await restore_module.download_backup(graph_id="graph1", ladybug_service=cluster)

  assert exc.value.status_code == 404


@pytest.mark.asyncio
async def test_download_backup_directory_database(monkeypatch, tmp_path):
  cluster = FakeClusterService(read_only=False, databases=["graph1"])

  db_dir = tmp_path / "graph1"
  db_dir.mkdir()
  (db_dir / "nodes").write_bytes(b"node-data")
  nested_dir = db_dir / "logs"
  nested_dir.mkdir()
  (nested_dir / "metrics.log").write_text("metrics")

  monkeypatch.setattr(
    "robosystems.middleware.graph.utils.MultiTenantUtils.get_database_path_for_graph",
    lambda graph_id: str(db_dir),
  )

  response = await restore_module.download_backup(
    graph_id="graph1", ladybug_service=cluster
  )

  backup_bytes = response.body
  with zipfile.ZipFile(io.BytesIO(backup_bytes), "r") as zf:
    names = sorted(zf.namelist())
    assert names == [
      "backup-manifest.json",
      "graph1/logs/metrics.log",
      "graph1/nodes",
    ]
    assert zf.read("graph1/nodes") == b"node-data"
    assert zf.read("graph1/logs/metrics.log") == b"metrics"
    assert json.loads(zf.read("backup-manifest.json"))["database_form"] == "directory"


R2_REQUEST = {
  "backup_type": "r2_download",
  "s3_destination": {"bucket": "downloads", "key": "sec.lbdb.zst"},
}
R2_CREDENTIALS = {
  "endpoint_url": "https://r2.example",
  "access_key_id": "r2-access-key-id",
  "secret_access_key": "r2-secret-access-key",
}


def test_r2_backup_without_credentials_is_refused(backup_client):
  client = backup_client(FakeClusterService(read_only=False, databases=["sec"]))

  response = client.post("/databases/sec/backup", json=R2_REQUEST)

  assert response.status_code == 400
  assert "r2_credentials" in response.json()["detail"]
  client.task_manager.create_task.assert_not_awaited()


def test_r2_backup_hands_the_request_credentials_to_the_task_only(backup_client):
  client = backup_client(FakeClusterService(read_only=False, databases=["sec"]))

  response = client.post(
    "/databases/sec/backup", json={**R2_REQUEST, "r2_credentials": R2_CREDENTIALS}
  )

  assert response.status_code == 200
  assert "r2-secret-access-key" not in response.text

  # Task metadata is stored and streamed to monitors: no credential in it.
  _, task_kwargs = client.task_manager.create_task.await_args
  assert "r2" not in str(task_kwargs["metadata"]).replace("r2_download", "")

  _, backup_kwargs = client.perform_backup_mock.call_args
  assert backup_kwargs["r2_credentials"] == {
    "endpoint_url": "https://r2.example",
    "aws_access_key_id": "r2-access-key-id",
    "aws_secret_access_key": "r2-secret-access-key",
    "region_name": "auto",
  }


class FakeHeld:
  """A held lock that records whether its hold was ended."""

  def __init__(self, owned=True):
    self.lock = object()
    self.owned = owned
    self.ended = False

  async def done(self):
    self.ended = True


@pytest.fixture
def staging_client(monkeypatch, tmp_path):
  """The restore router with the lock, the pool and the task stubbed."""
  app = FastAPI()
  app.include_router(restore_module.router)

  task_manager = SimpleNamespace(
    create_task=AsyncMock(return_value="task-789"),
    fail_task=AsyncMock(),
    update_task=AsyncMock(),
    complete_task=AsyncMock(),
  )
  monkeypatch.setattr(restore_module, "restore_task_manager", task_manager)
  perform = AsyncMock()
  monkeypatch.setattr(restore_module, "perform_staging_restore", perform)

  held = FakeHeld()
  taken: list[tuple[str, str | None]] = []

  async def take(graph_id, token, conflict_detail):
    taken.append((graph_id, token))
    held.owned = token is None
    return held

  monkeypatch.setattr(restore_module, "take_materialization_lock", take)
  monkeypatch.setattr(
    "robosystems.graph_api.core.duckdb.get_duckdb_pool",
    lambda: SimpleNamespace(base_path=tmp_path),
  )

  def _factory(cluster_service):
    app.dependency_overrides[get_ladybug_service] = lambda: cluster_service
    client = TestClient(app)
    client.task_manager = task_manager
    client.perform = perform
    client.held = held
    client.taken = taken
    return client

  return _factory


STAGING_BODY = {
  "s3_source": {"bucket": "b", "key": "shared-repositories/databases/sec.duckdb"},
  "required_tables": ["Fact"],
}


def test_staging_restore_starts_a_task_under_its_own_lock(staging_client):
  client = staging_client(FakeClusterService(read_only=False))

  response = client.post("/databases/sec/staging-restore", json=STAGING_BODY)

  assert response.status_code == 200
  payload = response.json()
  assert payload["task_id"] == "task-789" and payload["database"] == "sec"
  assert payload["system_backup_created"] is False
  assert client.taken == [("sec", None)]
  _, kwargs = client.perform.call_args
  assert kwargs["s3_source"] == STAGING_BODY["s3_source"]
  assert kwargs["required_tables"] == ["Fact"]
  assert kwargs["held"] is client.held and client.held.owned
  assert not client.held.ended  # the task ends the hold, not the request


def test_staging_restore_keeps_a_lock_the_caller_holds(staging_client):
  client = staging_client(FakeClusterService(read_only=False))

  response = client.post(
    "/databases/sec/staging-restore",
    json=STAGING_BODY,
    headers={"X-Materialization-Lock-Token": "tok-1"},
  )

  assert response.status_code == 200
  assert client.taken == [("sec", "tok-1")]
  _, kwargs = client.perform.call_args
  assert kwargs["held"].owned is False


def test_staging_restore_is_refused_on_a_read_only_node(staging_client):
  client = staging_client(FakeClusterService(read_only=True))

  response = client.post("/databases/sec/staging-restore", json=STAGING_BODY)

  assert response.status_code == 403
  assert client.taken == []


def test_staging_restore_refuses_a_key_that_is_not_a_duckdb_file(staging_client):
  client = staging_client(FakeClusterService(read_only=False))

  response = client.post(
    "/databases/sec/staging-restore",
    json={"s3_source": {"bucket": "b", "key": "databases/sec.lbdb"}},
  )

  assert response.status_code == 400
  assert client.taken == []


def test_staging_restore_refuses_a_graph_id_outside_the_staging_folder(
  staging_client,
):
  client = staging_client(FakeClusterService(read_only=False))

  response = client.post("/databases/..%2Fsec/staging-restore", json=STAGING_BODY)

  assert response.status_code in (400, 404)
  assert client.taken == []


def test_staging_restore_gives_the_lock_back_when_no_task_starts(staging_client):
  client = staging_client(FakeClusterService(read_only=False))
  client.task_manager.create_task.side_effect = RuntimeError("valkey down")

  with pytest.raises(RuntimeError):
    client.post("/databases/sec/staging-restore", json=STAGING_BODY)

  assert client.held.ended
  client.perform.assert_not_called()


@pytest.mark.asyncio
async def test_the_staging_task_ends_its_hold_on_the_lock(monkeypatch):
  task_manager = SimpleNamespace(complete_task=AsyncMock(), fail_task=AsyncMock())
  monkeypatch.setattr(restore_module, "restore_task_manager", task_manager)
  service = SimpleNamespace(execute_restore=AsyncMock(return_value={"status": "ok"}))
  monkeypatch.setattr(
    "robosystems.graph_api.core.staging_restore.StagingRestoreService",
    lambda **_: service,
  )

  held = FakeHeld()
  await restore_module.perform_staging_restore(
    task_id="t",
    graph_id="sec",
    s3_source=STAGING_BODY["s3_source"],
    required_tables=[],
    held=held,
    duckdb_pool=None,
  )

  assert held.ended
  _, kwargs = service.execute_restore.call_args
  assert kwargs["lock"] is held.lock
  task_manager.complete_task.assert_awaited_once()


@pytest.mark.asyncio
async def test_a_failed_staging_task_is_recorded_and_frees_the_lock(monkeypatch):
  task_manager = SimpleNamespace(complete_task=AsyncMock(), fail_task=AsyncMock())
  monkeypatch.setattr(restore_module, "restore_task_manager", task_manager)
  service = SimpleNamespace(
    execute_restore=AsyncMock(side_effect=ValueError("holds no tables"))
  )
  monkeypatch.setattr(
    "robosystems.graph_api.core.staging_restore.StagingRestoreService",
    lambda **_: service,
  )
  held = FakeHeld()

  await restore_module.perform_staging_restore(
    task_id="t",
    graph_id="sec",
    s3_source=STAGING_BODY["s3_source"],
    required_tables=[],
    held=held,
    duckdb_pool=None,
  )

  task_manager.fail_task.assert_awaited_once_with("t", "holds no tables")
  task_manager.complete_task.assert_not_awaited()
  assert held.ended


@pytest.mark.parametrize("status_code", [409, 503])
def test_staging_restore_passes_on_a_refused_lock(
  staging_client, monkeypatch, status_code
):
  client = staging_client(FakeClusterService(read_only=False))

  async def refuse(graph_id, token, conflict_detail):
    raise HTTPException(status_code=status_code, detail=conflict_detail)

  monkeypatch.setattr(restore_module, "take_materialization_lock", refuse)

  response = client.post(
    "/databases/sec/staging-restore",
    json=STAGING_BODY,
    headers={"X-Materialization-Lock-Token": "not-the-holders"},
  )

  assert response.status_code == status_code
  client.task_manager.create_task.assert_not_awaited()
  client.perform.assert_not_called()
