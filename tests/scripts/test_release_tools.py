"""The shared release tools under bin/tools: the settings catalog diff, the
version wait, and the box upgrade's refusals. They are plain bash so a GitHub
workflow and a self-hosted server run the same code."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

TOOLS = Path(__file__).resolve().parents[2] / "bin" / "tools"


def run(
  script: str, *args: str, cwd: Path | None = None
) -> subprocess.CompletedProcess[str]:
  return subprocess.run(
    ["bash", str(TOOLS / script), *args],
    cwd=cwd,
    capture_output=True,
    text=True,
    timeout=60,
  )


class TestSettingsDrift:
  def test_lists_set_and_optional_keys_the_env_lacks(self, tmp_path: Path):
    (tmp_path / ".env.example").write_text(
      "## Mail\nSMTP_HOST=mailpit\nSMTP_PORT=1025\n# SMTP_USERNAME=\n# SMTP_PASSWORD=\nAWS_REGION=us-east-1\n"
    )
    (tmp_path / ".env").write_text("AWS_REGION=us-east-1\n# SMTP_USERNAME=robot\n")

    result = run("settings-drift.sh", ".env", ".env.example", cwd=tmp_path)

    assert result.returncode == 0
    assert "Set in .env.example, missing from .env:" in result.stdout
    assert "   SMTP_HOST\n   SMTP_PORT\n" in result.stdout
    assert "Optional in .env.example, not mentioned in .env:" in result.stdout
    assert "   SMTP_PASSWORD\n" in result.stdout
    assert "SMTP_USERNAME" not in result.stdout.split("Optional")[1]
    assert "AWS_REGION" not in result.stdout

  def test_a_commented_key_counts_as_read(self, tmp_path: Path):
    (tmp_path / ".env.example").write_text("SMTP_HOST=mailpit\n")
    (tmp_path / ".env").write_text("# SMTP_HOST=\n")

    result = run("settings-drift.sh", ".env", ".env.example", cwd=tmp_path)

    assert result.returncode == 0
    assert result.stdout.startswith("✅")

  def test_strict_refuses_when_a_set_key_is_missing(self, tmp_path: Path):
    (tmp_path / ".env.example").write_text("SMTP_HOST=mailpit\n# SMTP_USERNAME=\n")
    (tmp_path / ".env").write_text("")

    result = run("settings-drift.sh", ".env", ".env.example", "--strict", cwd=tmp_path)

    assert result.returncode == 2
    assert "SMTP_HOST" in result.stdout

  def test_strict_passes_when_only_optional_keys_are_missing(self, tmp_path: Path):
    (tmp_path / ".env.example").write_text("# SMTP_USERNAME=\n")
    (tmp_path / ".env").write_text("")

    result = run("settings-drift.sh", ".env", ".env.example", "--strict", cwd=tmp_path)

    assert result.returncode == 0

  def test_export_prefix_and_crlf_are_read(self, tmp_path: Path):
    (tmp_path / ".env.example").write_text(
      "SMTP_HOST=mailpit\r\nexport SMTP_PORT=1025\r\n"
    )
    (tmp_path / ".env").write_text("export SMTP_HOST=relay\r\n# SMTP_PORT=\r\n")

    result = run("settings-drift.sh", ".env", ".env.example", cwd=tmp_path)

    assert result.returncode == 0
    assert result.stdout.startswith("✅")

  def test_lists_keys_the_catalog_no_longer_names(self, tmp_path: Path):
    (tmp_path / ".env.example").write_text("SMTP_HOST=mailpit\n")
    (tmp_path / ".env").write_text("SMTP_HOST=relay\nLOCALSTACK_MEMORY_LIMIT=1g\n")

    result = run("settings-drift.sh", ".env", ".env.example", cwd=tmp_path)

    assert result.returncode == 0
    assert "not in the catalog" in result.stdout
    assert "   LOCALSTACK_MEMORY_LIMIT\n" in result.stdout

  def test_the_repo_env_example_is_a_valid_catalog(self):
    repo = TOOLS.parents[1]
    result = run("settings-drift.sh", ".env.example", ".env.example", cwd=repo)
    assert result.returncode == 0
    assert result.stdout.startswith("✅")


class _Status(BaseHTTPRequestHandler):
  version = "1.22.0"

  def do_GET(self):
    body = json.dumps(
      {"status": "healthy", "details": {"version": self.version}}
    ).encode()
    self.send_response(200)
    self.send_header("Content-Type", "application/json")
    self.send_header("Content-Length", str(len(body)))
    self.end_headers()
    self.wfile.write(body)

  def log_message(self, *args, **kwargs):
    pass


@pytest.fixture
def status_server():
  server = HTTPServer(("127.0.0.1", 0), _Status)
  thread = threading.Thread(target=server.serve_forever, daemon=True)
  thread.start()
  try:
    yield f"http://127.0.0.1:{server.server_port}/v1/status"
  finally:
    server.shutdown()


class TestWaitForVersion:
  def test_returns_when_the_version_matches(self, status_server: str):
    result = run("wait-for-version.sh", status_server, "v1.22.0", "20")
    assert result.returncode == 0
    assert "reports 1.22.0" in result.stdout

  def test_times_out_naming_the_version_still_served(self, status_server: str):
    result = run("wait-for-version.sh", status_server, "1.23.0", "4")
    assert result.returncode == 1
    assert "last seen: 1.22.0" in result.stderr

  def test_usage(self):
    result = run("wait-for-version.sh")
    assert result.returncode == 2


class TestUpgradeToRefusals:
  def test_rejects_a_malformed_tag(self, tmp_path: Path):
    (tmp_path / ".env").write_text(
      "ROBOSYSTEMS_IMAGE=robofinsystems/robosystems:v1.21.12\n"
    )
    result = run("upgrade-to.sh", "1.22", cwd=tmp_path)
    assert result.returncode == 2
    assert "usage" in result.stderr

  def test_refuses_a_checkout_that_builds_from_source(self, tmp_path: Path):
    (tmp_path / ".env").write_text("ROBOSYSTEMS_IMAGE=robosystems-local\n")
    result = run("upgrade-to.sh", "v1.22.0", cwd=tmp_path)
    assert result.returncode == 1
    assert "built from source here" in result.stderr

  def test_refuses_without_an_env_file(self, tmp_path: Path):
    result = run("upgrade-to.sh", "v1.22.0", cwd=tmp_path)
    assert result.returncode == 1
    assert "no .env here" in result.stderr

  def test_refuses_uncommitted_changes_to_tracked_files(self, tmp_path: Path):
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@example.com"]
    subprocess.run([*git, "init", "-q"], cwd=tmp_path, check=True)
    (tmp_path / "compose.yaml").write_text("services: {}\n")
    subprocess.run([*git, "add", "compose.yaml"], cwd=tmp_path, check=True)
    subprocess.run([*git, "commit", "-q", "-m", "init"], cwd=tmp_path, check=True)
    (tmp_path / "compose.yaml").write_text("services: {changed: {}}\n")
    (tmp_path / ".env").write_text(
      "ROBOSYSTEMS_IMAGE=robofinsystems/robosystems:v1.21.12\n"
    )

    result = run("upgrade-to.sh", "v1.22.0", cwd=tmp_path)

    assert result.returncode == 1
    assert "uncommitted changes to tracked files" in result.stderr

  def test_an_untracked_file_does_not_block_the_preflight(self, tmp_path: Path):
    """Operators keep notes and backups beside the checkout; only tracked
    changes would be lost by moving the checkout, so only they refuse."""
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@example.com"]
    subprocess.run([*git, "init", "-q"], cwd=tmp_path, check=True)
    (tmp_path / "compose.yaml").write_text("services: {}\n")
    subprocess.run([*git, "add", "compose.yaml"], cwd=tmp_path, check=True)
    subprocess.run([*git, "commit", "-q", "-m", "init"], cwd=tmp_path, check=True)
    (tmp_path / "notes.txt").write_text("x")
    (tmp_path / ".env").write_text(
      "ROBOSYSTEMS_IMAGE=robofinsystems/robosystems:v1.21.12\n"
    )

    result = run("upgrade-to.sh", "v1.22.0", cwd=tmp_path)

    # The preflight passes the tree check and fails at the next step, the
    # fetch, because this repository has no remote.
    assert "uncommitted changes" not in result.stderr
    assert result.returncode != 0

  def test_latest_resolves_to_the_newest_release_tag_and_never_pins_latest(
    self, tmp_path: Path
  ):
    """The tags sort as versions, not strings, so v1.10.0 beats v1.9.0; the
    registry check then runs against that tag, and the stub daemon cannot
    reach this registry, so the run stops there."""
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@example.com"]
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True)
    clone = tmp_path / "clone"
    subprocess.run([*git, "clone", "-q", str(origin), str(clone)], check=True)
    (clone / "compose.yaml").write_text("services: {}\n")
    (clone / ".env.example").write_text(
      "ROBOSYSTEMS_IMAGE=registry.example.internal/robosystems:latest\n"
    )
    subprocess.run([*git, "add", "."], cwd=clone, check=True)
    subprocess.run([*git, "commit", "-q", "-m", "init"], cwd=clone, check=True)
    for tag in ("v1.9.0", "v1.10.0", "v1.2.3"):
      subprocess.run([*git, "tag", tag], cwd=clone, check=True)
    subprocess.run(
      [*git, "push", "-q", "origin", "HEAD", "--tags"], cwd=clone, check=True
    )
    (clone / ".env").write_text(
      "ROBOSYSTEMS_IMAGE=registry.example.internal/robosystems:v1.9.0\n"
    )

    env = _stub_docker(tmp_path, "no route to the registry", 1)

    result = run_env("upgrade-to.sh", "latest", "--dry-run", cwd=clone, env=env)

    assert "latest → v1.10.0" in result.stdout
    assert "Preflight for v1.10.0" in result.stdout
    assert (
      "ROBOSYSTEMS_IMAGE=registry.example.internal/robosystems:v1.9.0"
      in (clone / ".env").read_text()
    )
    assert result.returncode != 0  # stopped at the registry check, before any change


def _stub_docker(tmp_path: Path, stderr: str, exit_code: int) -> dict[str, str]:
  """A `docker` on PATH that answers `manifest inspect` the way we say."""
  bin_dir = tmp_path / "stub-bin"
  bin_dir.mkdir(exist_ok=True)
  stub = bin_dir / "docker"
  stub.write_text(f"#!/bin/bash\nprintf '%s\\n' {stderr!r} >&2\nexit {exit_code}\n")
  stub.chmod(0o755)
  return {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}"}


def run_env(
  script: str, *args: str, cwd: Path, env: dict[str, str]
) -> subprocess.CompletedProcess[str]:
  return subprocess.run(
    ["bash", str(TOOLS / script), *args],
    cwd=cwd,
    capture_output=True,
    text=True,
    timeout=60,
    env=env,
  )


class TestCheckReleaseImage:
  REF = "registry.example.internal/robosystems:v1.22.0"

  def test_the_daemon_says_published(self, tmp_path: Path):
    env = _stub_docker(tmp_path, "", 0)
    result = run_env("check-release-image.sh", self.REF, cwd=tmp_path, env=env)
    assert result.returncode == 0
    assert "is published" in result.stdout

  def test_the_registry_says_no_such_manifest(self, tmp_path: Path):
    env = _stub_docker(
      tmp_path, "no such manifest: registry.example.internal/robosystems:v1.22.0", 1
    )
    result = run_env("check-release-image.sh", self.REF, cwd=tmp_path, env=env)
    assert result.returncode == 1
    assert "is not published" in result.stderr

  def test_a_missing_credential_helper_is_not_read_as_unpublished(self, tmp_path: Path):
    """Go's "executable file not found in $PATH" for the credential helper
    used to match the old "not found" grep. It must fall through to the
    registry API instead; this registry has none, so the fallthrough is what
    the message shows."""
    env = _stub_docker(
      tmp_path,
      'error getting credentials - err: exec: "docker-credential-desktop": executable file not found in $PATH',
      1,
    )
    result = run_env("check-release-image.sh", self.REF, cwd=tmp_path, env=env)
    assert result.returncode == 1
    assert "is not published" not in result.stderr
    assert "cannot reach a registry" in result.stderr

  def test_usage(self):
    result = run("check-release-image.sh", "no-tag-here")
    assert result.returncode == 2


class TestUpgradeToDryRun:
  def test_the_dry_run_reports_the_plan_and_changes_nothing(self, tmp_path: Path):
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@example.com"]
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True)
    clone = tmp_path / "clone"
    subprocess.run([*git, "clone", "-q", str(origin), str(clone)], check=True)
    (clone / "compose.yaml").write_text("services: {}\n")
    (clone / ".env.example").write_text(
      "ROBOSYSTEMS_IMAGE=registry.example.internal/robosystems:latest\nSMTP_HOST=mailpit\n"
    )
    subprocess.run([*git, "add", "."], cwd=clone, check=True)
    subprocess.run([*git, "commit", "-q", "-m", "init"], cwd=clone, check=True)
    subprocess.run([*git, "tag", "v1.22.0"], cwd=clone, check=True)
    subprocess.run(
      [*git, "push", "-q", "origin", "HEAD", "--tags"], cwd=clone, check=True
    )
    (clone / ".env").write_text(
      "ROBOSYSTEMS_IMAGE=registry.example.internal/robosystems:v1.21.12\n"
    )
    env = _stub_docker(tmp_path, "", 0)

    result = run_env("upgrade-to.sh", "v1.22.0", "--dry-run", cwd=clone, env=env)

    assert result.returncode == 0, result.stderr
    assert "is published" in result.stdout
    assert "   SMTP_HOST\n" in result.stdout
    assert "Dry run. Would: git switch --detach v1.22.0" in result.stdout
    assert (
      "Rollback afterwards: bash .local/release-tools/upgrade-to.sh v1.21.12"
      in result.stdout
    )
    assert ":v1.21.12" in (clone / ".env").read_text()
    assert not (clone / ".local").exists()

  def test_runs_from_its_own_kept_copy(self, tmp_path: Path, status_server: str):
    """The rollback hint runs the copy in .local/release-tools; it must not trip
    over copying itself onto itself."""
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@example.com"]
    origin = tmp_path / "origin.git"
    subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True)
    clone = tmp_path / "clone"
    subprocess.run([*git, "clone", "-q", str(origin), str(clone)], check=True)
    (clone / "compose.yaml").write_text("services: {}\n")
    (clone / ".env.example").write_text(
      "ROBOSYSTEMS_IMAGE=registry.example.internal/robosystems:latest\n"
    )
    subprocess.run([*git, "add", "."], cwd=clone, check=True)
    subprocess.run([*git, "commit", "-q", "-m", "init"], cwd=clone, check=True)
    subprocess.run([*git, "tag", "v1.22.0"], cwd=clone, check=True)
    subprocess.run(
      [*git, "push", "-q", "origin", "HEAD", "--tags"], cwd=clone, check=True
    )
    (clone / ".env").write_text(
      "ROBOSYSTEMS_IMAGE=registry.example.internal/robosystems:v1.21.12\n"
    )
    kept = clone / ".local" / "release-tools"
    kept.mkdir(parents=True)
    for name in (
      "upgrade-to.sh",
      "check-release-image.sh",
      "settings-drift.sh",
      "wait-for-version.sh",
      "upgrade.sh",
    ):
      shutil.copy2(TOOLS / name, kept / name)
    # The pull and recreate need a Docker daemon; this is about the script itself.
    (kept / "upgrade.sh").write_text("#!/bin/bash\nexit 0\n")
    env = {**_stub_docker(tmp_path, "", 0), "STATUS_URL": status_server}

    result = subprocess.run(
      ["bash", ".local/release-tools/upgrade-to.sh", "v1.22.0"],
      cwd=clone,
      capture_output=True,
      text=True,
      timeout=60,
      env=env,
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert "✅ On v1.22.0" in result.stdout
    assert ":v1.22.0" in (clone / ".env").read_text()

  def test_rejects_an_unknown_flag(self, tmp_path: Path):
    (tmp_path / ".env").write_text(
      "ROBOSYSTEMS_IMAGE=robofinsystems/robosystems:v1.21.12\n"
    )
    result = run("upgrade-to.sh", "v1.22.0", "--dryrun", cwd=tmp_path)
    assert result.returncode == 2
    assert "usage" in result.stderr


def _releases(
  tmp_path: Path,
  formats: dict[str, str | None],
  current: str,
  memory: dict[str, str] | None = None,
) -> tuple[Path, dict[str, str]]:
  """A deployment checkout at ``current`` whose origin has a release tag per
  entry, each declaring that graph-storage-format in its pyproject.toml (None:
  a release before the key existed), and a docker that says every image is
  published. ``memory`` gives a tag's memory-store; a tag it leaves out
  declares none."""
  git = ["git", "-c", "user.name=t", "-c", "user.email=t@example.com"]
  origin = tmp_path / "origin.git"
  subprocess.run(["git", "init", "-q", "--bare", str(origin)], check=True)
  clone = tmp_path / "clone"
  subprocess.run([*git, "clone", "-q", str(origin), str(clone)], check=True)
  (clone / "compose.yaml").write_text("services: {}\n")
  (clone / ".env.example").write_text(
    "ROBOSYSTEMS_IMAGE=registry.example.internal/robosystems:latest\n"
  )
  for tag, storage_format in formats.items():
    pyproject = '[project]\nname = "x"\ndependencies = [\n    "ladybug==0.0.0",  # graph-storage-format = 1\n]\n'
    if storage_format is not None:
      pyproject += f"\n[tool.robosystems]\n# graph-storage-format = 1\ngraph-storage-format = {storage_format}\n"
    if memory and tag in memory:
      pyproject += f'# memory-store = "x"\nmemory-store = "{memory[tag]}"\n'
    (clone / "pyproject.toml").write_text(pyproject)
    subprocess.run([*git, "add", "-A"], cwd=clone, check=True)
    subprocess.run(
      [*git, "commit", "-q", "--allow-empty", "-m", tag], cwd=clone, check=True
    )
    subprocess.run([*git, "tag", tag], cwd=clone, check=True)
  subprocess.run(
    [*git, "push", "-q", "origin", "HEAD:main", "--tags"], cwd=clone, check=True
  )
  subprocess.run([*git, "switch", "-q", "--detach", current], cwd=clone, check=True)
  (clone / ".env").write_text(
    f"ROBOSYSTEMS_IMAGE=registry.example.internal/robosystems:{current}\n"
  )
  return clone, _stub_docker(tmp_path, "", 0)


def _engine_state(clone: Path, phase: str, frm: tuple, to: tuple) -> None:
  (clone / ".local").mkdir(exist_ok=True)
  (clone / ".local" / "engine-migration.json").write_text(
    json.dumps(
      {
        "phase": phase,
        "from": {"tag": frm[0], "format": frm[1]},
        "to": {"tag": to[0], "format": to[1]},
        "databases": 2,
      }
    )
  )


class TestUpgradeToStorageFormat:
  """upgrade-to reads STORAGE_FORMAT at the checkout and at the target tag. A
  release whose graph engine writes a new format cannot open the graphs on
  disk, so a plain move across one is refused."""

  FORMATS = {"v1.30.0": "49", "v1.30.1": "49", "v1.31.0": "53"}

  def test_a_plain_upgrade_across_a_format_change_is_refused(self, tmp_path: Path):
    clone, env = _releases(tmp_path, self.FORMATS, current="v1.30.0")

    result = run_env("upgrade-to.sh", "v1.31.0", cwd=clone, env=env)

    assert result.returncode == 1
    assert "storage format: 49 → 53" in result.stdout
    assert "just upgrade-to v1.31.0 --migrate-engine" in result.stderr
    assert "just serve migrate v1.31.0" in result.stderr
    assert ":v1.30.0" in (clone / ".env").read_text()
    assert not (clone / ".local").exists()

  def test_the_dry_run_refuses_too(self, tmp_path: Path):
    clone, env = _releases(tmp_path, self.FORMATS, current="v1.30.0")
    result = run_env("upgrade-to.sh", "v1.31.0", "--dry-run", cwd=clone, env=env)
    assert result.returncode == 1
    assert "--migrate-engine" in result.stderr

  def test_migrate_engine_plans_export_switch_import(self, tmp_path: Path):
    clone, env = _releases(tmp_path, self.FORMATS, current="v1.30.0")

    result = run_env(
      "upgrade-to.sh", "v1.31.0", "--dry-run", "--migrate-engine", cwd=clone, env=env
    )

    assert result.returncode == 0, result.stderr
    assert (
      "Would: pause writes and export every graph on v1.30.0 "
      "(migrate-engine.sh export); git switch --detach v1.31.0"
    ) in result.stdout
    assert (
      "import every graph on v1.31.0 (migrate-engine.sh import); run upgrade.sh"
      in result.stdout
    )
    # Back across the format needs the flag too; these fixture tags predate the
    # command, so the hint names the kept copy.
    assert "upgrade-to.sh v1.30.0 --migrate-engine" in result.stdout

  def test_the_flags_come_in_either_order(self, tmp_path: Path):
    clone, env = _releases(tmp_path, self.FORMATS, current="v1.30.0")
    result = run_env(
      "upgrade-to.sh", "v1.31.0", "--migrate-engine", "--dry-run", cwd=clone, env=env
    )
    assert result.returncode == 0, result.stderr
    assert "Dry run." in result.stdout

  def test_the_same_format_moves_plainly(self, tmp_path: Path):
    clone, env = _releases(tmp_path, self.FORMATS, current="v1.30.0")

    plain = run_env("upgrade-to.sh", "v1.30.1", "--dry-run", cwd=clone, env=env)
    flagged = run_env(
      "upgrade-to.sh", "v1.30.1", "--dry-run", "--migrate-engine", cwd=clone, env=env
    )

    assert plain.returncode == 0, plain.stderr
    assert "Dry run. Would: git switch --detach v1.30.1" in plain.stdout
    assert "storage format" not in plain.stdout
    assert flagged.returncode == 0, flagged.stderr
    assert (
      "keeps the graph engine's storage format (49): no engine migration needed"
      in flagged.stdout
    )
    assert "Dry run. Would: git switch --detach v1.30.1" in flagged.stdout

  def test_a_release_before_the_check_counts_as_unchanged(self, tmp_path: Path):
    """The check runs in the installed release's copy of the script, so a
    stack on a release without STORAGE_FORMAT gets no protection: the guard
    has to ship one release ahead of an engine change."""
    clone, env = _releases(
      tmp_path, {"v1.29.0": None, "v1.31.0": "53"}, current="v1.29.0"
    )
    result = run_env("upgrade-to.sh", "v1.31.0", "--dry-run", cwd=clone, env=env)
    assert result.returncode == 0, result.stderr
    assert "storage format" not in result.stdout

  def test_going_back_after_an_import_restores_the_originals(self, tmp_path: Path):
    clone, env = _releases(tmp_path, self.FORMATS, current="v1.31.0")
    _engine_state(clone, "imported", ("v1.30.0", "49"), ("v1.31.0", "53"))

    plain = run_env("upgrade-to.sh", "v1.30.0", "--dry-run", cwd=clone, env=env)
    flagged = run_env(
      "upgrade-to.sh", "v1.30.0", "--dry-run", "--migrate-engine", cwd=clone, env=env
    )

    assert plain.returncode == 1
    assert "original databases put back" in plain.stderr
    assert flagged.returncode == 0, flagged.stderr
    assert (
      "Would: put the original databases back (migrate-engine.sh restore)"
      in flagged.stdout
    )

  def test_going_back_before_an_import_discards_the_export(self, tmp_path: Path):
    """A failed import leaves the stack on the new image with the originals
    restored; the way back drops the export rather than restoring anything."""
    clone, env = _releases(tmp_path, self.FORMATS, current="v1.31.0")
    _engine_state(clone, "exported", ("v1.30.0", "49"), ("v1.31.0", "53"))

    result = run_env(
      "upgrade-to.sh", "v1.30.0", "--dry-run", "--migrate-engine", cwd=clone, env=env
    )

    assert result.returncode == 0, result.stderr
    assert (
      "Would: drop the export that was not imported (migrate-engine.sh discard)"
      in result.stdout
    )

  def test_an_export_switched_but_not_imported_must_be_finished(self, tmp_path: Path):
    clone, env = _releases(tmp_path, self.FORMATS, current="v1.31.0")
    _engine_state(clone, "exported", ("v1.30.0", "49"), ("v1.31.0", "53"))

    plain = run_env("upgrade-to.sh", "v1.31.0", "--dry-run", cwd=clone, env=env)
    flagged = run_env(
      "upgrade-to.sh", "v1.31.0", "--dry-run", "--migrate-engine", cwd=clone, env=env
    )

    assert plain.returncode == 1
    assert "Finish the import: just upgrade-to v1.31.0 --migrate-engine" in plain.stderr
    assert flagged.returncode == 0, flagged.stderr
    assert (
      "Would: import the graphs exported from v1.30.0 (migrate-engine.sh import)"
      in flagged.stdout
    )

  def test_an_uncleaned_migration_blocks_the_next_format_change(self, tmp_path: Path):
    clone, env = _releases(
      tmp_path, {**self.FORMATS, "v1.32.0": "57"}, current="v1.31.0"
    )
    _engine_state(clone, "imported", ("v1.30.0", "49"), ("v1.31.0", "53"))

    result = run_env(
      "upgrade-to.sh", "v1.32.0", "--dry-run", "--migrate-engine", cwd=clone, env=env
    )

    assert result.returncode == 1
    assert "just engine-migration cleanup" in result.stderr


class TestMigrateEngineRefusals:
  def test_usage(self, tmp_path: Path):
    result = run("migrate-engine.sh", cwd=tmp_path)
    assert result.returncode == 2
    assert "migrate-engine.sh status" in result.stderr

  def test_refuses_outside_a_deployment_checkout(self, tmp_path: Path):
    result = run("migrate-engine.sh", "import", cwd=tmp_path)
    assert result.returncode == 1
    assert "run from the checkout of the deployment" in result.stderr

  @pytest.mark.parametrize("verb", ["import", "restore", "cleanup"])
  def test_a_step_without_a_migration_in_progress_is_refused(
    self, tmp_path: Path, verb: str
  ):
    (tmp_path / "compose.yaml").write_text("services: {}\n")
    (tmp_path / ".env").write_text("")
    result = run("migrate-engine.sh", verb, cwd=tmp_path)
    assert result.returncode == 1
    assert "no engine migration in progress" in result.stderr

  def test_a_step_out_of_order_is_refused(self, tmp_path: Path):
    (tmp_path / "compose.yaml").write_text("services: {}\n")
    (tmp_path / ".env").write_text("")
    _engine_state(tmp_path, "exported", ("v1.30.0", "49"), ("v1.31.0", "53"))
    result = run("migrate-engine.sh", "restore", cwd=tmp_path)
    assert result.returncode == 1
    assert "at phase 'exported', not 'imported'" in result.stderr


class TestUpgradeToMemoryStore:
  """upgrade-to reads memory-store at the checkout and at the target tag. A
  release that reads semantic memory only from Postgres leaves LanceDB behind,
  so the move into it copies the memories first, and is refused from a release
  that cannot."""

  FORMATS = {"v1.27.4": "49", "v1.27.5": "49", "v1.28.0": "49", "v1.28.1": "49"}
  MEMORY = {"v1.27.5": "lance-sync", "v1.28.0": "postgres", "v1.28.1": "postgres"}

  def test_the_move_into_postgres_copies_memory_first(self, tmp_path: Path):
    clone, env = _releases(tmp_path, self.FORMATS, "v1.27.5", self.MEMORY)

    result = run_env("upgrade-to.sh", "v1.28.0", "--dry-run", cwd=clone, env=env)

    assert result.returncode == 0, result.stdout + result.stderr
    assert (
      "v1.28.0 keeps semantic memory in the platform database only" in result.stdout
    )
    assert (
      "Would: pause memory and copy it to the platform database on v1.27.5 "
      "(memory-migration.sh cutover); git switch --detach v1.28.0"
    ) in result.stdout

  def _left_checkout_tool(self, clone: Path, body: str) -> None:
    """The copy is run by the tool of the release being left."""
    tool = clone / "bin" / "tools" / "memory-migration.sh"
    tool.parent.mkdir(parents=True)
    tool.write_text(f"#!/bin/bash\n{body}\n")
    tool.chmod(0o755)

  def _assert_nothing_moved(self, clone: Path) -> None:
    assert ":v1.27.5" in (clone / ".env").read_text()
    head = subprocess.run(
      ["git", "describe", "--tags", "--exact-match"],
      cwd=clone,
      capture_output=True,
      text=True,
    )
    assert head.stdout.strip() == "v1.27.5"

  def test_a_failed_copy_stops_before_anything_moves(self, tmp_path: Path):
    clone, env = _releases(tmp_path, self.FORMATS, "v1.27.5", self.MEMORY)
    self._left_checkout_tool(clone, 'echo "copy $1 failed" >&2; exit 1')

    result = run_env("upgrade-to.sh", "v1.28.0", cwd=clone, env=env)

    assert result.returncode != 0
    assert "copy cutover failed" in result.stderr
    self._assert_nothing_moved(clone)

  def test_a_checkout_without_the_copy_tool_stops_too(self, tmp_path: Path):
    clone, env = _releases(tmp_path, self.FORMATS, "v1.27.5", self.MEMORY)

    result = run_env("upgrade-to.sh", "v1.28.0", cwd=clone, env=env)

    assert result.returncode == 1
    assert "no bin/tools/memory-migration.sh" in result.stderr
    self._assert_nothing_moved(clone)

  def test_a_release_older_than_the_sync_is_refused(self, tmp_path: Path):
    clone, env = _releases(tmp_path, self.FORMATS, "v1.27.4", self.MEMORY)

    result = run_env("upgrade-to.sh", "v1.28.0", "--dry-run", cwd=clone, env=env)

    assert result.returncode == 1
    assert "the memories in LanceDB would be left behind" in result.stderr
    assert ":v1.27.4" in (clone / ".env").read_text()

  def test_moves_that_keep_the_store_are_plain(self, tmp_path: Path):
    clone, env = _releases(tmp_path, self.FORMATS, "v1.27.4", self.MEMORY)
    to_patch = run_env("upgrade-to.sh", "v1.27.5", "--dry-run", cwd=clone, env=env)
    clone2, env2 = _releases(tmp_path / "b", self.FORMATS, "v1.28.0", self.MEMORY)
    within = run_env("upgrade-to.sh", "v1.28.1", "--dry-run", cwd=clone2, env=env2)

    for result in (to_patch, within):
      assert result.returncode == 0, result.stdout + result.stderr
      assert "memory" not in result.stdout

  def test_going_back_says_what_lancedb_holds(self, tmp_path: Path):
    clone, env = _releases(tmp_path, self.FORMATS, "v1.28.0", self.MEMORY)

    result = run_env("upgrade-to.sh", "v1.27.5", "--dry-run", cwd=clone, env=env)

    assert result.returncode == 0, result.stdout + result.stderr
    assert "reads semantic memory from LanceDB as it was" in result.stdout
    assert "memory-migration.sh" not in result.stdout


def test_memory_store_is_postgres():
  """upgrade-to reads memory-store from each ref's pyproject.toml. This release
  reads semantic memory from the platform database only; without the key a
  stack would move here from a release older than the copy unrefused."""
  import tomllib

  pyproject = tomllib.loads((TOOLS.parents[1] / "pyproject.toml").read_text())
  assert pyproject["tool"]["robosystems"]["memory-store"] == "postgres"


def test_graph_storage_format_is_the_pinned_engines():
  """upgrade-to reads graph-storage-format from the target tag's pyproject.toml
  to know whether a release moves the graph engine's on-disk format. An engine
  bump that changes the format cannot merge without changing the key."""
  import tomllib

  import ladybug

  pyproject = tomllib.loads((TOOLS.parents[1] / "pyproject.toml").read_text())
  declared = pyproject["tool"]["robosystems"]["graph-storage-format"]
  engine = ladybug.Database.get_storage_version()
  assert declared == engine, (
    f"pyproject.toml's graph-storage-format is {declared}, the pinned ladybug "
    f"writes {engine}. A new storage version needs the single-node migration: "
    "see docs/technical/Self-Hosting-on-a-Server.md"
  )


def test_serve_loads_and_prints_its_usage():
  """serve.sh runs on an operator's Mac, whose bash is 3.2. Loading it must
  run nothing: a heredoc inside ``$(...)`` once ended at a case pattern's
  parenthesis there, and the script meant for the instance ran on the laptop.
  """
  result = run("serve.sh")

  assert result.returncode == 2
  assert result.stderr.splitlines()[0].lstrip().startswith("just serve launch")
  assert all(
    line.lstrip().startswith("just serve") for line in result.stderr.splitlines()
  )
  assert result.stdout == ""


def test_no_heredoc_inside_a_command_substitution():
  """The bash 3.2 failure above, caught where CI's newer bash cannot see it."""
  import re

  opening = re.compile(r"\$\(\s*$")
  offenders = []
  for script in sorted(TOOLS.glob("*.sh")):
    lines = script.read_text().splitlines()
    for number, line in enumerate(lines[:-1], 1):
      if opening.search(line) and "<<" in lines[number]:
        offenders.append(f"{script.name}:{number}")
  assert not offenders, offenders


class TestBootAdminKey:
  EXAMPLE = "ADMIN_API_KEY=dev-admin-key-for-testing-only\n"

  def _files(self, tmp_path: Path, env: str, local: str | None = None):
    (tmp_path / ".env").write_text(env)
    (tmp_path / ".env.local.example").write_text("")
    if local is not None:
      (tmp_path / ".env.local").write_text(local)
    return str(tmp_path / ".env"), str(tmp_path / ".env.local")

  @staticmethod
  def _key(path: str) -> str:
    lines = Path(path).read_text().splitlines()
    return next(
      line.split("=", 1)[1] for line in lines if line.startswith("ADMIN_API_KEY=")
    )

  def test_a_selfhost_stack_gets_its_own_key_in_both_files(self, tmp_path: Path):
    env, local = self._files(
      tmp_path, "ENVIRONMENT=selfhost\nKEEP=1\n" + self.EXAMPLE, self.EXAMPLE
    )
    result = run("boot.sh", env, local, cwd=tmp_path)

    assert result.returncode == 0, result.stderr
    key = self._key(env)
    assert len(key) == 64 and key != "dev-admin-key-for-testing-only"
    assert self._key(local) == key
    assert "KEEP=1" in Path(env).read_text()
    assert key not in result.stdout

  def test_a_commented_environment_line_and_a_bare_local_file(self, tmp_path: Path):
    env, local = self._files(
      tmp_path, "ENVIRONMENT=selfhost # the office box\n" + self.EXAMPLE, "OTHER=1\n"
    )
    assert run("boot.sh", env, local, cwd=tmp_path).returncode == 0
    assert len(self._key(env)) == 64
    assert self._key(local) == self._key(env)

  def test_development_keeps_the_example_key(self, tmp_path: Path):
    env, local = self._files(tmp_path, "ENVIRONMENT=dev\n" + self.EXAMPLE)
    assert run("boot.sh", env, local, cwd=tmp_path).returncode == 0
    assert self._key(env) == "dev-admin-key-for-testing-only"

  def test_a_key_the_operator_set_is_left_alone(self, tmp_path: Path):
    env, local = self._files(
      tmp_path, "ENVIRONMENT=selfhost\nADMIN_API_KEY=" + "a" * 64 + "\n"
    )
    assert run("boot.sh", env, local, cwd=tmp_path).returncode == 0
    assert self._key(env) == "a" * 64
