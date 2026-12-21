"""CloudFormation template validation tests.

Catches issues like template size limits before deployment.
"""

import re
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
CFN_DIR = REPO_ROOT / "cloudformation"
WORKFLOW_DIR = REPO_ROOT / ".github" / "workflows"
SCRIPT_DIR = REPO_ROOT / "bin"

# AWS CloudFormation template size limits (bytes)
# https://docs.aws.amazon.com/AWSCloudFormation/latest/UserGuide/cloudformation-limits.html
#
# Two different ceilings apply depending on how a template reaches CloudFormation:
# passed inline in the API request (--template-body), or fetched from S3
# (--template-url). Which one a template gets is not a property of the template —
# it is a property of how the deploy workflow invokes it, so that is what this
# test reads rather than a hand-maintained list that would drift.
CFN_TEMPLATE_BODY_LIMIT = 51_200
CFN_TEMPLATE_S3_LIMIT = 1_048_576

# --template-body file://cloudformation/<name>.yaml
_INLINE_RE = re.compile(r"--template-body\s+file://cloudformation/([\w.-]+)\.yaml")
# The S3 path cannot be read off the --template-url flag: the URL is a step
# output built at deploy time, so the flag carries no template name. The upload
# is the identifying signal — `aws s3 cp cloudformation/<name>.yaml` — and it
# only counts as an S3 deploy if that same workflow also passes --template-url.
_UPLOAD_RE = re.compile(r"s3\s+cp\s+cloudformation/([\w.-]+)\.yaml")
_URL_FLAG = "--template-url"
# A script that sends a template with its full-line comments dropped
# (bin/setup/bootstrap.sh for bootstrap-oidc.yaml): the inline limit applies to
# what is sent, not to the file.
_STRIPPED_RE = re.compile(
  r"grep -v '\^\[\[:space:\]\]\*#' cloudformation/([\w.-]+)\.yaml"
)


def _templates_sent_without_comments() -> set[str]:
  stems: set[str] = set()
  for script in SCRIPT_DIR.rglob("*.sh"):
    stems.update(_STRIPPED_RE.findall(script.read_text()))
  return stems


def _sent_size(template: Path) -> int:
  if template.stem not in _templates_sent_without_comments():
    return template.stat().st_size
  kept = [
    line
    for line in template.read_text().splitlines(keepends=True)
    if not line.lstrip().startswith("#")
  ]
  return len("".join(kept).encode())


def _templates_by_deploy_mechanism() -> tuple[set[str], set[str]]:
  """Return (inline, s3) template stems as the deploy workflows actually invoke them."""
  inline: set[str] = set()
  s3: set[str] = set()
  for workflow in WORKFLOW_DIR.glob("*.yml"):
    text = workflow.read_text()
    inline.update(_INLINE_RE.findall(text))
    if _URL_FLAG in text:
      s3.update(_UPLOAD_RE.findall(text))
  return inline, s3


@pytest.mark.unit
class TestCloudFormationTemplateSizes:
  """Ensure each CloudFormation template fits the limit its deploy path imposes."""

  @pytest.fixture
  def templates(self):
    return sorted(CFN_DIR.glob("*.yaml"))

  def test_templates_exist(self, templates):
    """Sanity check that we found templates to validate."""
    assert len(templates) > 0, f"No .yaml templates found in {CFN_DIR}"

  def test_comment_stripping_deploy_is_discoverable(self):
    """bootstrap.sh strips bootstrap-oidc.yaml's comments before sending it; if
    this stops matching, that template is measured raw again and fails loudly."""
    assert "bootstrap-oidc" in _templates_sent_without_comments()

  def test_deploy_mechanisms_are_discoverable(self):
    """The regexes must actually match the workflows, or every check below passes vacuously."""
    inline, s3 = _templates_by_deploy_mechanism()
    assert inline, (
      "No --template-body invocations found in .github/workflows. Either the "
      "deploy workflows changed shape or the parsing here is stale — this test "
      "cannot enforce anything until it can see how templates are deployed."
    )
    assert not (inline & s3), (
      f"Templates deployed both inline and from S3: {sorted(inline & s3)}. One "
      f"deploy path per template, or the applicable size limit is ambiguous."
    )

  @pytest.mark.parametrize(
    "template",
    sorted(CFN_DIR.glob("*.yaml")),
    ids=lambda p: p.name,
  )
  def test_template_under_size_limit(self, template):
    """Each template must fit the limit for the mechanism its workflow uses.

    Templates no workflow deploys (or that are deployed by hand) are held to the
    inline limit — it is the stricter of the two, and reaching for S3 should be a
    deliberate change to a deploy workflow rather than something a template
    drifts into.
    """
    inline, s3 = _templates_by_deploy_mechanism()
    stem = template.stem

    if stem in s3:
      limit, mechanism, remedy = (
        CFN_TEMPLATE_S3_LIMIT,
        "--template-url (S3)",
        "Split the stack — this template is past what S3 accepts too.",
      )
    else:
      limit, mechanism, remedy = (
        CFN_TEMPLATE_BODY_LIMIT,
        "--template-body (inline)",
        "Trim verbose outputs, or upload it to S3 and switch its workflow to "
        "--template-url (see the api.yaml upload step in deploy-api.yml).",
      )

    size = _sent_size(template)
    assert size <= limit, (
      f"{template.name} is {size:,} bytes, exceeding the {limit:,} byte "
      f"{mechanism} limit by {size - limit:,} bytes. {remedy}"
    )


# ---------------------------------------------------------------------------
# Alarm-to-emitter dimension agreement
# ---------------------------------------------------------------------------
#
# CloudWatch matches an alarm to a metric on the EXACT dimension set. An alarm
# whose dimensions differ from what the emitter publishes resolves to no stream
# at all and, under TreatMissingData: notBreaching, reads OK forever. That is not
# hypothetical here: `robosystems-graph-{env}-database-capacity` was dimensionless
# against a [NodeType=writer] emitter and sat OK from 2025-12-23 to 2026-09-14,
# through a fleet that filled up and refused a signup. The same shape had already
# been found on AllocationFailures.
#
# cfn-lint cannot see this — the template is valid YAML either way — so it is
# guarded here instead, by reading the dimension names out of the emitter source
# and checking every graph alarm against them.

import ast  # noqa: E402

EMITTER_SOURCES = (
  REPO_ROOT / "robosystems" / "operations" / "graph" / "infrastructure.py",
  REPO_ROOT / "robosystems" / "middleware" / "graph" / "allocation_manager.py",
)
ALARM_TEMPLATES = ("graph-infra", "graph-ladybug")


def _literal_dimension_names(dims_node: ast.AST) -> frozenset[str] | None:
  """Dimension `Name` values from a `Dimensions` list literal, or None if dynamic."""
  if not isinstance(dims_node, ast.List):
    return None
  names: set[str] = set()
  for element in dims_node.elts:
    if not isinstance(element, ast.Dict):
      return None
    for key, value in zip(element.keys, element.values, strict=False):
      if (
        isinstance(key, ast.Constant)
        and key.value == "Name"
        and isinstance(value, ast.Constant)
      ):
        names.add(value.value)
  return frozenset(names)


def _published_dimension_sets() -> dict[str, set[frozenset[str]]]:
  """Map metric name -> the dimension-name sets the emitters publish it under."""
  published: dict[str, set[frozenset[str]]] = {}
  for source in EMITTER_SOURCES:
    tree = ast.parse(source.read_text())
    for node in ast.walk(tree):
      if not isinstance(node, ast.Dict):
        continue
      entries = {
        key.value: value
        for key, value in zip(node.keys, node.values, strict=False)
        if isinstance(key, ast.Constant) and isinstance(key.value, str)
      }
      name_node = entries.get("MetricName")
      if not isinstance(name_node, ast.Constant) or not isinstance(
        name_node.value, str
      ):
        continue
      dims_node = entries.get("Dimensions")
      dims = frozenset() if dims_node is None else _literal_dimension_names(dims_node)
      if dims is None:  # built dynamically; nothing static to assert against
        continue
      published.setdefault(name_node.value, set()).add(dims)
  return published


def _template_alarms(stem: str) -> list[tuple[str, str, frozenset[str]]]:
  """(&resource, metric name, dimension names) for each alarm in a template.

  Read with a regex rather than a YAML loader: these templates are full of
  CloudFormation short tags (!Sub, !Ref, !GetAtt) that safe_load rejects, and a
  tag-tolerant loader is more machinery than this needs.
  """
  text = (CFN_DIR / f"{stem}.yaml").read_text()
  alarms: list[tuple[str, str, frozenset[str]]] = []
  for block_match in re.finditer(
    r"^  (\w+):\n    Type: AWS::CloudWatch::Alarm\n(.*?)(?=^  \w+:\n    Type:|\Z)",
    text,
    re.MULTILINE | re.DOTALL,
  ):
    resource, body = block_match.group(1), block_match.group(2)
    metric_match = re.search(r"^      MetricName:\s*(\S+)\s*$", body, re.MULTILINE)
    if not metric_match:  # metric-math / Metrics Insights alarm
      continue
    dims_match = re.search(
      r"^      Dimensions:\n((?:^        .*\n)+)", body, re.MULTILINE
    )
    names = (
      frozenset(re.findall(r"- Name:\s*(\S+)", dims_match.group(1)))
      if dims_match
      else frozenset()
    )
    alarms.append((resource, metric_match.group(1), names))
  return alarms


@pytest.mark.unit
class TestAlarmDimensionsMatchEmitters:
  """Every graph alarm must watch a dimension set its emitter actually publishes."""

  def test_emitters_and_alarms_are_both_discoverable(self):
    """Guard the guard: a parser that silently finds nothing would pass everything."""
    assert "TenantSlotsFree" in _published_dimension_sets()
    found = [a for stem in ALARM_TEMPLATES for a in _template_alarms(stem)]
    assert len(found) >= 5, f"alarm parser found only {len(found)} alarms"

  def test_every_alarm_dimension_set_is_published(self):
    published = _published_dimension_sets()
    mismatches = []
    for stem in ALARM_TEMPLATES:
      for resource, metric, dims in _template_alarms(stem):
        if metric not in published:
          continue  # AWS-owned metric (EC2, ASG, ELB); not ours to match
        if dims not in published[metric]:
          mismatches.append(
            f"{stem}.yaml {resource}: alarm watches {metric} on "
            f"{sorted(dims) or '[] (no dimensions)'}, but the emitter publishes it "
            f"only on {[sorted(d) or '[]' for d in published[metric]]}"
          )
    assert not mismatches, "alarm/emitter dimension mismatch:\n" + "\n".join(mismatches)

  def test_tenant_slots_free_alarm_targets_standard(self):
    """The capacity floor alarm must be per-tier, not fleet-wide."""
    alarms = {r: (m, d) for r, m, d in _template_alarms("graph-infra")}
    metric, dims = alarms["TenantSlotsFreeStandardAlarm"]
    assert metric == "TenantSlotsFree"
    assert dims == frozenset({"ClusterTier"})

  def test_database_capacity_alarm_is_dimensioned(self):
    """Regression: this alarm was dimensionless against a [NodeType] emitter."""
    alarms = {r: (m, d) for r, m, d in _template_alarms("graph-infra")}
    metric, dims = alarms["DatabaseCapacityAlarm"]
    assert metric == "DatabaseUtilizationPercent"
    assert dims == frozenset({"NodeType"})


_ENV_NAME_RE = re.compile(r"-\s+Name:\s+(PUBLIC_DATA_BUCKET|PUBLIC_DATA_CDN_URL)\b")
_PARAM_KEY_RE = re.compile(r"ParameterKey=(PublicDataBucketArn|PublicDataCDNURL)\b")


@pytest.mark.unit
class TestPublicDataBucketComesWithItsCdn:
  """The public bucket is private behind the CDN, so a process that knows only
  the bucket hands out links nobody can open."""

  def test_templates_with_the_bucket_are_discoverable(self):
    stems = {
      t.stem for t in CFN_DIR.glob("*.yaml") if "PUBLIC_DATA_BUCKET" in t.read_text()
    }
    assert {"api", "worker", "dagster"} <= stems

  @pytest.mark.parametrize(
    "template", sorted(CFN_DIR.glob("*.yaml")), ids=lambda p: p.stem
  )
  def test_every_container_given_the_bucket_is_given_the_cdn(self, template):
    names = _ENV_NAME_RE.findall(template.read_text())
    buckets, cdns = (
      names.count("PUBLIC_DATA_BUCKET"),
      names.count("PUBLIC_DATA_CDN_URL"),
    )
    assert cdns == buckets, (
      f"{template.name} gives PUBLIC_DATA_BUCKET to {buckets} container(s) "
      f"and PUBLIC_DATA_CDN_URL to {cdns}"
    )

  @pytest.mark.parametrize(
    "workflow", sorted(WORKFLOW_DIR.glob("deploy-*.yml")), ids=lambda p: p.stem
  )
  def test_every_deploy_passing_the_bucket_passes_the_cdn(self, workflow):
    keys = _PARAM_KEY_RE.findall(workflow.read_text())
    buckets, cdns = keys.count("PublicDataBucketArn"), keys.count("PublicDataCDNURL")
    assert cdns == buckets, (
      f"{workflow.name} passes PublicDataBucketArn to {buckets} stack(s) "
      f"and PublicDataCDNURL to {cdns}"
    )


def _container_templates_granted_the_user_bucket() -> list[Path]:
  return sorted(
    t
    for t in CFN_DIR.glob("*.yaml")
    if "ContainerDefinitions" in (text := t.read_text()) and "UserDataBucketArn" in text
  )


@pytest.mark.unit
class TestUserDataBucketIsNamedWhereItIsGranted:
  """Code reads the bucket's name from the container and falls back to the dev
  bucket. A task role granted the bucket without the name writes nowhere: an
  operator's create-report runs in the worker, and could not store its bundle."""

  def test_templates_granted_the_bucket_are_discoverable(self):
    stems = {t.stem for t in _container_templates_granted_the_user_bucket()}
    assert {"api", "worker", "dagster"} <= stems

  @pytest.mark.parametrize(
    "template", _container_templates_granted_the_user_bucket(), ids=lambda p: p.stem
  )
  def test_every_template_granted_the_bucket_names_it(self, template):
    assert re.search(r"-\s+Name:\s+USER_DATA_BUCKET\b", template.read_text()), (
      f"{template.name} grants a task role the user-data bucket but gives no "
      f"container USER_DATA_BUCKET"
    )


# template -> the workflow that deploys it. Everything that calls the Graph
# API, plus the writers that admit the port from the group they carry.
_GRAPH_API_CLIENT_STACKS = {
  "api": "deploy-api.yml",
  "worker": "deploy-dagster.yml",
  "dagster": "deploy-dagster.yml",
  "bastion": "deploy-bastion.yml",
  "graph-volumes": "deploy-graph-volumes.yml",
  "graph-ladybug": "deploy-graph-ladybug.yml",
}


@pytest.mark.unit
class TestDeploymentBucketIsForDeploys:
  """Background jobs have no use for the bucket the deploys read from."""

  @pytest.mark.parametrize("stem", ["worker", "dagster"])
  def test_job_templates_do_not_name_the_bucket(self, stem):
    assert "DeploymentBucket" not in (CFN_DIR / f"{stem}.yaml").read_text()


class TestGraphApiClientSecurityGroup:
  """A caller that stops carrying the client group loses the Graph API once
  the writers admit the port from that group alone."""

  @pytest.mark.parametrize("stem", sorted(_GRAPH_API_CLIENT_STACKS))
  def test_template_uses_the_group(self, stem):
    text = (CFN_DIR / f"{stem}.yaml").read_text()
    assert "\n  GraphApiClientSecurityGroupId:\n" in text
    assert "!Ref GraphApiClientSecurityGroupId" in text

  @pytest.mark.parametrize("stem", sorted(_GRAPH_API_CLIENT_STACKS))
  def test_workflow_passes_the_group(self, stem):
    workflow = (WORKFLOW_DIR / _GRAPH_API_CLIENT_STACKS[stem]).read_text()
    assert "ParameterKey=GraphApiClientSecurityGroupId" in workflow

  def test_writers_admit_the_port_from_the_group(self):
    text = (CFN_DIR / "graph-ladybug.yaml").read_text()
    assert "SourceSecurityGroupId: !Ref GraphApiClientSecurityGroupId" in text

  def test_writers_admit_the_vpc_only_without_the_group(self):
    text = (CFN_DIR / "graph-ladybug.yaml").read_text()
    group = text.split("\n  WriterSecurityGroup:\n", 1)[1].split("\n  # ====", 1)[0]
    ingress = group.split("      SecurityGroupIngress:\n", 1)[1].split(
      "      Tags:", 1
    )[0]
    rules = re.findall(r"^        - (.*)$", ingress, flags=re.MULTILINE)
    assert rules == ["!If"], "the writer group takes one conditional 8001 rule"
    client, fallback = ingress.split("          - IpProtocol: tcp\n")[1:]
    assert "SourceSecurityGroupId: !Ref GraphApiClientSecurityGroupId" in client
    assert "CidrIp: !Ref VpcCidr" in fallback


def _backend_deploy_trust_patterns() -> list[str]:
  """The workflow-file globs the backend deploy role's trust admits."""
  text = (CFN_DIR / "bootstrap-oidc.yaml").read_text()
  backend = text[text.index("  GitHubActionsRole:") : text.index("      Policies:")]
  return re.findall(r"/\.github/workflows/([\w.*-]+)@\*", backend)


class TestDeployRoleTrustNamesItsWorkflows:
  """The deploy role's trust lists the workflows that may assume it. One that
  configures AWS credentials and is missing from the list fails at its first
  deploy; one that is listed and should not be is the thing the list is for."""

  def test_patterns_are_discoverable(self):
    assert "deploy-*.yml" in _backend_deploy_trust_patterns()

  def test_every_workflow_that_assumes_the_role_is_admitted(self):
    import fnmatch

    patterns = _backend_deploy_trust_patterns()
    assuming = [
      w.name
      for w in sorted(WORKFLOW_DIR.glob("*.yml"))
      if "configure-aws-credentials" in w.read_text()
    ]
    assert assuming
    unlisted = [
      name for name in assuming if not any(fnmatch.fnmatch(name, p) for p in patterns)
    ]
    assert unlisted == []

  def test_no_other_workflow_is_admitted(self):
    import fnmatch

    patterns = _backend_deploy_trust_patterns()
    admitted_without_need = [
      w.name
      for w in sorted(WORKFLOW_DIR.glob("*.yml"))
      if any(fnmatch.fnmatch(w.name, p) for p in patterns)
      and "configure-aws-credentials" not in w.read_text()
    ]
    assert admitted_without_need == []


def _statements(node) -> list[dict]:
  """Every IAM policy statement in a parsed template."""
  if isinstance(node, list):
    return [s for item in node for s in _statements(item)]
  if not isinstance(node, dict):
    return []
  own = [node] if "Effect" in node and "Action" in node else []
  return own + [s for value in node.values() for s in _statements(value)]


class _TemplateLoader(yaml.SafeLoader):
  """YAML with CloudFormation's short tags read as their plain values."""


def _plain(loader: yaml.SafeLoader, _suffix: str, node: yaml.Node):
  if isinstance(node, yaml.MappingNode):
    return loader.construct_mapping(node, deep=True)
  if isinstance(node, yaml.SequenceNode):
    return loader.construct_sequence(node, deep=True)
  return node.value


_TemplateLoader.add_multi_constructor("!", _plain)


def _template_statements(stem: str) -> list[dict]:
  text = (CFN_DIR / f"{stem}.yaml").read_text()
  # A SafeLoader subclass over our own templates.
  return _statements(yaml.load(text, Loader=_TemplateLoader))  # noqa: S506


def _actions(statement: dict) -> set[str]:
  actions = statement["Action"]
  return {actions} if isinstance(actions, str) else set(actions)


@pytest.mark.unit
class TestGraphFleetPermissions:
  """Shell commands and volume changes stay within the graph fleet."""

  @pytest.mark.parametrize("stem", ["graph-volumes", "graph-infra"])
  def test_shell_commands_are_scoped(self, stem):
    sends = [s for s in _template_statements(stem) if "ssm:SendCommand" in _actions(s)]
    assert sends
    for statement in sends:
      resource = str(statement["Resource"])
      assert "document/" in resource or (
        "instance/*" in resource
        and "ssm:resourceTag/Environment" in statement["Condition"]["StringEquals"]
      )

  def test_writers_only_tag_volumes(self):
    changes = {
      action
      for s in _template_statements("graph-ladybug")
      for action in _actions(s)
      if action.startswith("ec2:") and not action.startswith("ec2:Describe")
    }
    assert changes == {"ec2:CreateTags"}
