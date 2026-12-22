"""What a graph instance's startup scripts hand to its container.

The writer template deploys user-graph writers and nothing else, while the
container runner and the registration script are shared with the replicas. A
writer's launch template and its startup scripts go live at different times: the
scripts at a deploy, the template only when the writers are replaced. So a
writer can boot on an older template with newer scripts, and what the runner
starts must not depend on which of the two wrote its environment.

The runner is driven as a real bash process against stub binaries, as
`test_userdata_refresh.py` drives the refresh script.
"""

import os
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
RUNNER = REPO_ROOT / "bin" / "userdata" / "common" / "run-graph-container.sh"
WRITER_SCRIPT = REPO_ROOT / "bin" / "userdata" / "ladybug-writer.sh"
WRITER_TEMPLATE = REPO_ROOT / "cloudformation" / "graph-ladybug.yaml"

# Records the arguments of `docker run`, one per line; every other call succeeds.
DOCKER_STUB = """#!/bin/bash
if [ "$1" = "run" ]; then
  shift
  printf '%s\\n' "$@" > "$STUB_RUN_ARGS"
fi
exit 0
"""

OK_STUB = "#!/bin/bash\nexit 0\n"

WRITER_ENV = {
  "DATABASE_TYPE": "ladybug",
  "NODE_TYPE": "writer",
  "CONTAINER_PORT": "8001",
  "ECR_IMAGE": "123.dkr.ecr.us-east-1.amazonaws.com/robosystems:prod",
  "ENVIRONMENT": "prod",
  "INSTANCE_ID": "i-writer",
  "PRIVATE_IP": "10.0.0.1",
  "AVAILABILITY_ZONE": "us-east-1c",
  "INSTANCE_TYPE": "m7g.medium",
  "AWS_REGION": "us-east-1",
  "CLUSTER_TIER": "ladybug-standard",
  "DOCKER_PROFILE": "ladybug-writer",
  "REPOSITORY_TYPE": "user",
}

REPLICA_ENV = {
  **WRITER_ENV,
  "NODE_TYPE": "shared_replica",
  "INSTANCE_ID": "i-replica",
  "CLUSTER_TIER": "ladybug-shared",
  "DOCKER_PROFILE": "ladybug-shared-writer",
  "REPOSITORY_TYPE": "shared",
  "SHARED_REPOSITORIES": "sec",
}


@pytest.fixture
def run_container(tmp_path):
  """Run the real runner against stubs; return the arguments of its `docker run`."""
  bin_dir = tmp_path / "bin"
  bin_dir.mkdir()
  for name, body in [
    ("docker", DOCKER_STUB),
    ("curl", OK_STUB),
    ("sleep", OK_STUB),
    ("chown", OK_STUB),
  ]:
    path = bin_dir / name
    path.write_text(body)
    path.chmod(0o755)

  def run(environment: dict[str, str]) -> list[str]:
    recorded = tmp_path / "run-args"
    recorded.unlink(missing_ok=True)
    env = {
      "PATH": f"{bin_dir}:{os.environ['PATH']}",
      "STUB_RUN_ARGS": str(recorded),
      "DATA_MOUNT_SOURCE": str(tmp_path / "data"),
      "LOGS_MOUNT_SOURCE": str(tmp_path / "logs"),
      **environment,
    }
    proc = subprocess.run(
      ["bash", str(RUNNER)], capture_output=True, text=True, env=env, timeout=60
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    return recorded.read_text().splitlines()

  return run


def _container_env(arguments: list[str]) -> dict[str, str]:
  """The `-e NAME=value` pairs of a `docker run`."""
  pairs = [
    arguments[i + 1] for i, argument in enumerate(arguments[:-1]) if argument == "-e"
  ]
  return dict(pair.split("=", 1) for pair in pairs)


def _container_name(arguments: list[str]) -> str:
  return arguments[arguments.index("--name") + 1]


class TestWriterContainer:
  def test_a_writer_is_started_as_a_writer(self, run_container):
    arguments = run_container(WRITER_ENV)

    assert _container_name(arguments) == "graph-api"
    started = _container_env(arguments)
    assert started["LBUG_NODE_TYPE"] == "writer"
    assert started["LBUG_ROLE"] == "writer"
    assert started["REPOSITORY_TYPE"] == "user"
    assert started["SHARED_REPOSITORIES"] == ""
    assert started["DOCKER_PROFILE"] == "ladybug-writer"

  def test_an_absent_and_an_empty_shared_list_start_the_same_container(
    self, run_container
  ):
    """A template that never exported SHARED_REPOSITORIES and a startup script
    that writes it empty must not differ in what they start."""
    absent = run_container(WRITER_ENV)
    empty = run_container({**WRITER_ENV, "SHARED_REPOSITORIES": ""})

    assert absent == empty

  def test_the_container_name_query_needs_only_the_node_type(self):
    for node_type, name in [
      ("writer", "graph-api"),
      ("shared_replica", "graph-api-shared"),
    ]:
      proc = subprocess.run(
        ["bash", str(RUNNER), "--print-container-name"],
        capture_output=True,
        text=True,
        env={"PATH": os.environ["PATH"], "NODE_TYPE": node_type},
        timeout=30,
      )
      assert (proc.returncode, proc.stdout.strip()) == (0, name)


class TestReplicaContainer:
  def test_a_replica_keeps_its_own_name_and_role(self, run_container):
    arguments = run_container(REPLICA_ENV)

    assert _container_name(arguments) == "graph-api-shared"
    started = _container_env(arguments)
    assert started["LBUG_NODE_TYPE"] == "shared_replica"
    assert started["LBUG_ROLE"] == "replica"
    assert started["REPOSITORY_TYPE"] == "shared"
    assert started["SHARED_REPOSITORIES"] == "sec"


class TestWriterScript:
  def test_it_refuses_to_start_anything_but_a_writer(self, tmp_path):
    script = tmp_path / "ladybug-writer.sh"
    script.write_text(
      WRITER_SCRIPT.read_text().replace(
        "/var/log/ladybug-writer-setup.log", str(tmp_path / "setup.log")
      )
    )
    proc = subprocess.run(
      ["bash", str(script)],
      capture_output=True,
      text=True,
      env={
        "PATH": os.environ["PATH"],
        "ENVIRONMENT": "prod",
        "LBUG_NODE_TYPE": "shared_replica",
        "REPOSITORY_TYPE": "shared",
      },
      timeout=30,
    )

    assert proc.returncode == 1
    assert "starts writers only" in (tmp_path / "setup.log").read_text()


class TestWriterTemplate:
  def test_it_deploys_user_graph_writers_only(self):
    template = WRITER_TEMPLATE.read_text()

    assert "ladybug-shared" not in template
    assert "shared_master" not in template
    assert "SharedRepositories" not in template
    assert 'export LBUG_NODE_TYPE="writer"' in template
    assert 'export REPOSITORY_TYPE="user"' in template
