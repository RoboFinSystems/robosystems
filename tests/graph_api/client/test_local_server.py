"""A Graph API of a run's own: what it is told, and what it must not be."""

import sys

import pytest

from robosystems.graph_api.client import local_server
from robosystems.graph_api.client.local_server import LocalGraphServer

pytestmark = pytest.mark.unit


@pytest.fixture
def server(tmp_path):
  return LocalGraphServer(
    tmp_path / "graphs", tmp_path / "staging", ladybug_memory_mb=2048
  )


def test_the_child_works_on_its_own_folders_and_is_no_instance(server, monkeypatch):
  # Set, these would have it write to the registry row and the busy leases of
  # an instance, or open its graph read-only.
  monkeypatch.setenv("INSTANCE_ID", "i-0123456789abcdef0")
  monkeypatch.setenv("LBUG_ROLE", "replica")
  child = server._environment()

  assert child["LBUG_DATABASE_PATH"] == str(server.graphs)
  assert child["DUCKDB_STAGING_PATH"] == str(server.staging)
  assert child["LBUG_MEMORY_BOOST_MB"] == "2048"
  assert "INSTANCE_ID" not in child and "LBUG_ROLE" not in child


def test_the_boost_a_process_is_given_stands_in_for_its_tiers(monkeypatch):
  from robosystems.config import env
  from robosystems.config.graph_tier import GraphTierConfig

  tier = GraphTierConfig.get_ladybug_memory_boost_mb("ladybug-shared", "production")
  monkeypatch.setattr(env, "LBUG_MEMORY_BOOST_MB", 2048)
  assert GraphTierConfig.get_ladybug_memory_boost_mb("ladybug-shared") == 2048
  assert tier != 2048


@pytest.mark.asyncio
async def test_a_server_that_dies_at_start_says_why(server, monkeypatch):
  real = local_server.subprocess.Popen

  def dies(command, **kwargs):
    return real([sys.executable, "-c", "print('no such tier'); exit(3)"], **kwargs)

  monkeypatch.setattr(local_server.subprocess, "Popen", dies)
  with pytest.raises(RuntimeError, match="no such tier"):
    await server.start()
  assert server._process is None


def test_stopping_waits_for_the_process_to_end(server):
  process = local_server.subprocess.Popen(
    [sys.executable, "-c", "import time; time.sleep(60)"]
  )
  server._process = process
  assert server.stop() is True
  assert process.poll() is not None
  assert server.stop() is True  # and once stopped, again is nothing


def test_a_server_that_was_killed_or_had_died_did_not_stop_cleanly(server, monkeypatch):
  monkeypatch.setattr(local_server, "STOP_TIMEOUT_SECONDS", 0.5)
  deaf = "import signal, time; signal.signal(15, signal.SIG_IGN); print(1, flush=True); time.sleep(60)"
  server._process = local_server.subprocess.Popen(
    [sys.executable, "-c", deaf], stdout=local_server.subprocess.PIPE
  )
  server._process.stdout.readline()  # it is ignoring the signal by now
  assert server.stop() is False

  server._process = local_server.subprocess.Popen([sys.executable, "-c", "exit(9)"])
  server._process.wait()
  assert server.stop() is False
