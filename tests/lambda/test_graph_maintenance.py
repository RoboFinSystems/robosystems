"""Tests for the scheduled graph maintenance Lambda.

`update-ami` only pins: it must not write when the AMI is unchanged (the write
is what emails), and a scheduled run must respect its switch while a run started
by hand does not. `docker-cleanup` must target this environment's writers
through the stack's own document, which is what the role and the failure rule
are scoped to.
"""

from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

pytestmark = pytest.mark.unit

LATEST = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64"
PINNED = "/robosystems/test/graph/ami-id"
SWITCH = "/robosystems/test/features/GRAPH_AMI_AUTO_UPDATE"


@pytest.fixture
def maint(gmaint, monkeypatch):
  for name in ("ssm", "ec2", "sns"):
    monkeypatch.setattr(gmaint, name, MagicMock())
  gmaint.ec2.describe_images.return_value = {"Images": [{"Name": "al2023-ami-new"}]}
  return gmaint


def _parameters(mod, values: dict[str, str]) -> None:
  def get_parameter(Name: str):
    if Name not in values:
      raise ClientError({"Error": {"Code": "ParameterNotFound"}}, "GetParameter")
    return {"Parameter": {"Value": values[Name]}}

  mod.ssm.get_parameter.side_effect = get_parameter


class TestUpdateAmi:
  def test_pins_a_new_ami_and_says_a_deploy_is_due(self, maint):
    _parameters(maint, {LATEST: "ami-new", PINNED: "ami-old", SWITCH: "true"})
    result = maint.lambda_handler({"action": "update-ami", "trigger": "schedule"}, None)
    assert result["changed"] is True
    put = maint.ssm.put_parameter.call_args.kwargs
    assert (put["Name"], put["Value"], put["Overwrite"]) == (PINNED, "ami-new", True)
    message = maint.sns.publish.call_args.kwargs["Message"]
    assert "ami-old" in message and "next deploy" in message

  def test_an_unchanged_ami_writes_and_emails_nothing(self, maint):
    _parameters(maint, {LATEST: "ami-same", PINNED: "ami-same", SWITCH: "true"})
    result = maint.lambda_handler({"action": "update-ami", "trigger": "schedule"}, None)
    assert result["changed"] is False
    maint.ssm.put_parameter.assert_not_called()
    maint.sns.publish.assert_not_called()

  @pytest.mark.parametrize("switch", [{SWITCH: "false"}, {}])
  def test_a_scheduled_run_respects_the_switch(self, maint, switch):
    _parameters(maint, {LATEST: "ami-new", PINNED: "ami-old", **switch})
    result = maint.lambda_handler({"action": "update-ami", "trigger": "schedule"}, None)
    assert result == {"action": "update-ami", "changed": False, "enabled": False}
    maint.ssm.put_parameter.assert_not_called()

  def test_a_run_started_by_hand_ignores_the_switch(self, maint):
    _parameters(maint, {LATEST: "ami-new", PINNED: "ami-old", SWITCH: "false"})
    assert maint.lambda_handler({"action": "update-ami"}, None)["changed"] is True

  def test_a_first_pin_has_no_previous_ami(self, maint):
    _parameters(maint, {LATEST: "ami-new"})
    result = maint.lambda_handler({"action": "update-ami"}, None)
    assert result["previous_ami_id"] is None
    assert "not set" in maint.sns.publish.call_args.kwargs["Message"]

  def test_a_missing_public_ami_raises(self, maint):
    _parameters(maint, {PINNED: "ami-old"})
    with pytest.raises(RuntimeError, match="No AMI"):
      maint.lambda_handler({"action": "update-ami"}, None)


class TestDockerCleanup:
  def test_dispatches_the_stack_document_to_this_environments_writers(self, maint):
    maint.ssm.send_command.return_value = {"Command": {"CommandId": "c-1"}}
    result = maint.lambda_handler({"action": "docker-cleanup"}, None)
    assert result["command_id"] == "c-1"
    sent = maint.ssm.send_command.call_args.kwargs
    assert sent["DocumentName"] == "robosystems-graph-test-docker-cleanup"
    assert sent["Targets"] == [
      {"Key": "tag:Environment", "Values": ["test"]},
      {"Key": "tag:LadybugRole", "Values": ["writer"]},
    ]


def test_an_unknown_action_raises(maint):
  with pytest.raises(ValueError, match="Unknown action"):
    maint.lambda_handler({"action": "reboot"}, None)
