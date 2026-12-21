"""The volume a graph build runs on: the stack's half and the job's half.

The task definition names a volume it does not configure, and the job
configures it when it launches. Neither half works if they disagree.
"""

from pathlib import Path
from typing import Any

import pytest
import yaml

from robosystems.adapters.sec.pipeline.jobs import build_disk_tags

TEMPLATE = Path(__file__).resolve().parents[2] / "cloudformation" / "dagster.yaml"


class _Loader(yaml.SafeLoader):
  """Reads a template's tags (!Ref, !Sub, !If) as plain values."""


def _tagged(loader: yaml.Loader, suffix: str, node: yaml.Node) -> Any:
  if isinstance(node, yaml.ScalarNode):
    return (suffix, node.value)
  if isinstance(node, yaml.SequenceNode):
    return (suffix, loader.construct_sequence(node, deep=True))
  assert isinstance(node, yaml.MappingNode)
  return (suffix, loader.construct_mapping(node, deep=True))


_Loader.add_multi_constructor("!", _tagged)


@pytest.fixture(scope="module")
def resources() -> dict[str, Any]:
  # A SafeLoader that also reads the template's own tags.
  loaded = yaml.load(TEMPLATE.read_text(), Loader=_Loader)  # noqa: S506
  return loaded["Resources"]


def _container(resources, definition):
  (container,) = resources[definition]["Properties"]["ContainerDefinitions"]
  return container


def _environment(container):
  named = [v for v in container["Environment"] if isinstance(v, dict)]
  other = [v for v in container["Environment"] if not isinstance(v, dict)]
  return {v["Name"]: v["Value"] for v in named}, other


def _statements(resources, role):
  for policy in resources[role]["Properties"]["Policies"]:
    for statement in policy["PolicyDocument"]["Statement"]:
      if isinstance(statement, dict):
        yield statement


def test_the_job_configures_the_volume_the_definition_mounts(resources):
  definition = resources["BuildJobTaskDefinition"]["Properties"]
  (volume,) = definition["Volumes"]
  assert volume["ConfiguredAtLaunch"] is True
  container = _container(resources, "BuildJobTaskDefinition")
  (mount,) = container["MountPoints"]
  assert mount["SourceVolume"] == volume["Name"] and mount["ReadOnly"] is False
  # Without a user in the definition the volume is writable by root alone.
  assert container["User"] == "appuser"

  tags = build_disk_tags("task-definition", "role", 300)
  (configured,) = tags["ecs/run_task_kwargs"]["volumeConfigurations"]
  assert configured["name"] == volume["Name"]
  assert configured["managedEBSVolume"]["sizeInGiB"] == 300


def test_both_databases_are_kept_on_the_volume(resources):
  container = _container(resources, "BuildJobTaskDefinition")
  values, _ = _environment(container)
  root = Path(container["MountPoints"][0]["ContainerPath"])
  for name in ("DUCKDB_STAGING_PATH", "LBUG_DATABASE_PATH"):
    assert Path(values[name]).parent == root


def test_the_build_task_is_the_default_one_but_for_the_volume(resources):
  build = _container(resources, "BuildJobTaskDefinition")
  default = _container(resources, "RunJobTaskDefinition")
  values, conditional = _environment(build)
  for name in ("DUCKDB_STAGING_PATH", "LBUG_DATABASE_PATH"):
    values.pop(name)
  assert (values, conditional) == _environment(default)
  # The launcher finds the container by its name.
  for key in ("Name", "Image", "Secrets"):
    assert build[key] == default[key]


@pytest.mark.parametrize("service", ["DaemonTaskDefinition", "WebserverTaskDefinition"])
def test_whatever_launches_a_run_knows_the_definition_and_the_role(resources, service):
  values, _ = _environment(_container(resources, service))
  assert values["DAGSTER_ECS_BUILD_TASK_DEFINITION"] == (
    "Ref",
    "BuildJobTaskDefinition",
  )
  assert values["DAGSTER_ECS_BUILD_VOLUME_ROLE"] == ("GetAtt", "DagsterVolumeRole.Arn")


def test_the_launcher_may_hand_the_volume_role_to_ecs_and_nothing_else(resources):
  passed = [
    s
    for s in _statements(resources, "DagsterTaskRole")
    if isinstance(s["Resource"], list)
    and ("GetAtt", "DagsterVolumeRole.Arn") in s["Resource"]
  ]
  assert [s["Action"] for s in passed] == [["iam:PassRole"]]
  assert passed[0]["Condition"]["StringEquals"] == {
    "iam:PassedToService": "ecs.amazonaws.com"
  }
  trust = resources["DagsterVolumeRole"]["Properties"]["AssumeRolePolicyDocument"]
  assert trust["Statement"][0]["Principal"] == {"Service": "ecs.amazonaws.com"}


@pytest.mark.parametrize("given", [("", ""), ("task-definition", ""), ("", "role")])
def test_without_both_a_build_uses_the_tasks_own_disk(given):
  tags = build_disk_tags(*given, 300)
  assert tags["ecs/ephemeral_storage"] == "200"
  assert set(tags["ecs/run_task_kwargs"]) == {"capacityProviderStrategy"}


def test_ecs_accepts_what_the_job_asks_for():
  """Checked against the request's own shape, which a launch would be."""
  import boto3
  from botocore.validate import validate_parameters

  model = boto3.client("ecs", region_name="us-east-1").meta.service_model
  request = {
    "cluster": "c",
    **build_disk_tags("task-definition", "role", 300)["ecs/run_task_kwargs"],
  }
  validate_parameters(request, model.shape_for("RunTaskRequest"))


def test_the_volumes_size_is_set_without_a_deploy(monkeypatch):
  from robosystems.config.defaults import SSM_TUNING_PATHS
  from robosystems.config.env import get_tuning_int

  path = "graph_build/VOLUME_GB"
  monkeypatch.setenv("TUNING_GRAPH_BUILD_VOLUME_GB", "600")
  size = get_tuning_int("GRAPH_BUILD_VOLUME_GB", path, SSM_TUNING_PATHS[path])
  tags = build_disk_tags("task-definition", "role", size)
  (configured,) = tags["ecs/run_task_kwargs"]["volumeConfigurations"]
  assert configured["managedEBSVolume"]["sizeInGiB"] == 600
