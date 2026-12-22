"""A Graph API of one's own, for a process that builds a graph off the instance.

A graph file is made by the Graph API's engine and routes. A run that builds
one in its own task starts the same server beside itself, on the loopback
address and on folders it names, and stops it when the file is done. Nothing
routes to it: it is in no registry, and only the client handed out here knows
where it listens.
"""

import asyncio
import os
import signal
import socket
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING

from robosystems.config import env
from robosystems.config.storage.graph import graph_db_filename, graph_db_wal_filename
from robosystems.logger import logger

if TYPE_CHECKING:
  from .client import GraphClient

SHARED_TIER = "ladybug-shared"
START_TIMEOUT_SECONDS = 180
STOP_TIMEOUT_SECONDS = 300


def _free_port() -> int:
  with socket.socket() as probe:
    probe.bind(("127.0.0.1", 0))
    return int(probe.getsockname()[1])


class LocalGraphServer:
  """The Graph API as a child process, writing under ``graphs`` and reading
  staging files under ``staging``.

  ``ladybug_memory_mb`` is the buffer pool a materialization gets once it is
  boosted, in place of the shared tier's figure: that one is sized to an
  instance, and the child shares this task with the process that started it.
  """

  def __init__(
    self,
    graphs: Path,
    staging: Path,
    ladybug_memory_mb: int | None = None,
    log_path: Path | None = None,
  ):
    self.graphs = Path(graphs).resolve()
    self.staging = Path(staging).resolve()
    self.ladybug_memory_mb = ladybug_memory_mb
    self.log_path = log_path or self.graphs.parent / "graph-api.log"
    self.port = _free_port()
    self._process: subprocess.Popen[bytes] | None = None

  def database_path(self, graph_id: str) -> Path:
    return self.graphs / graph_db_filename(graph_id)

  def wal_path(self, graph_id: str) -> Path:
    return self.graphs / graph_db_wal_filename(graph_id)

  def _environment(self) -> dict[str, str]:
    child = dict(os.environ)
    child.update(
      {
        "LBUG_DATABASE_PATH": str(self.graphs),
        "DUCKDB_STAGING_PATH": str(self.staging),
        "CLUSTER_TIER": SHARED_TIER,
        # The Graph API is held to these two secrets wherever it runs.
        "SECRETS_SCOPE": "graph-api,valkey",
      }
    )
    if self.ladybug_memory_mb:
      child["LBUG_MEMORY_BOOST_MB"] = str(self.ladybug_memory_mb)
    # An instance id is how the server finds its registry row and takes busy
    # leases. This one is no instance and must write to neither.
    child.pop("INSTANCE_ID", None)
    child.pop("LBUG_ROLE", None)
    return child

  async def start(self) -> GraphClient:
    """Start the server and return a client on it once it answers."""
    from .client import GraphClient

    self.graphs.mkdir(parents=True, exist_ok=True)
    self.log_path.parent.mkdir(parents=True, exist_ok=True)
    command = [sys.executable, "-m", "robosystems.graph_api"]
    command += ["--node-type", "shared_builder", "--repository-type", "shared"]
    command += ["--host", "127.0.0.1", "--port", str(self.port)]
    command += ["--base-path", str(self.graphs)]
    with self.log_path.open("wb") as log:
      self._process = subprocess.Popen(
        command, env=self._environment(), stdout=log, stderr=subprocess.STDOUT
      )
    client = GraphClient(
      base_url=f"http://127.0.0.1:{self.port}", api_key=env.GRAPH_API_KEY
    )
    try:
      await self._answering(client)
    except BaseException:
      await client.close()
      self.stop()
      raise
    logger.info(f"Local Graph API answering on 127.0.0.1:{self.port}")
    return client

  async def _answering(self, client: GraphClient) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + START_TIMEOUT_SECONDS
    while True:
      if self._process is None or self._process.poll() is not None:
        raise RuntimeError(f"The local Graph API did not start:\n{self.log_tail()}")
      try:
        await client.health_check()
        return
      except Exception as e:
        if loop.time() > deadline:
          raise TimeoutError(
            f"The local Graph API did not answer in {START_TIMEOUT_SECONDS}s "
            f"({e}):\n{self.log_tail()}"
          ) from e
      await asyncio.sleep(1)

  def stop(self) -> bool:
    """Stop the server and wait for it: its files are not whole before that.

    False where it did not end by being asked to: it had died already, or had
    to be killed. What it was writing then is not known to be whole.
    """
    process, self._process = self._process, None
    if process is None:
      return True
    if process.poll() is not None:
      logger.error(f"The local Graph API had ended by itself ({process.returncode})")
      return False
    process.send_signal(signal.SIGTERM)
    try:
      process.wait(timeout=STOP_TIMEOUT_SECONDS)
      return True
    except subprocess.TimeoutExpired:
      logger.error("The local Graph API did not stop when asked; killing it")
      process.kill()
      process.wait()
      return False

  def log_tail(self, lines: int = 40) -> str:
    """The end of the server's own log, for a failure's message."""
    try:
      return "\n".join(self.log_path.read_text(errors="replace").splitlines()[-lines:])
    except OSError as e:
      return f"(no log: {e})"
