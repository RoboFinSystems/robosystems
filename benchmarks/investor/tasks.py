"""The job, the rungs, and the one tool that is not the product's."""

from __future__ import annotations

import shlex
import subprocess
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from benchmarks.ledger.mcp import ToolDef

RUNGS = {
  "S1": "an SEC filing named by ticker, form and year",
  "S2": "the same report as a holon file on the machine",
}

SYSTEM_PREAMBLE = """\
You work for an investment fund, on the fund's own graph, through the tools \
provided. Nobody is available to answer questions during this session. You have \
authority to create an issuer, load a report the fund received, write the \
company's mapping into the fund's framework and store the standardized report, \
without asking first. Do not record adjustments or dispositions: those are a \
person's judgement. Never change or drop a reported value to make a check pass. \
If the job cannot be finished, stop and say why. When you are done, reply with a \
short summary of what was stored and what was left."""

_JOB = (
  "The fund's framework, `{framework}`, is loaded in this graph. Carry the report "
  "into the framework: the company as an issuer, the report as received, the "
  "company's mapping, and the standardized report stored for the fiscal year and "
  "each earlier year the report states."
)

_SOURCE = {
  "S1": (
    "The fund follows {company} ({ticker}). Its annual report on Form {form} for "
    "fiscal year {fiscal_year}, the period ended {period_end}, is filed with the SEC."
  ),
  "S2": (
    "The fund has received {company}'s annual report (Form {form}) for fiscal year "
    "{fiscal_year}, the period ended {period_end}, as a holon file on this machine: "
    "`{path}`."
  ),
}

UPLOAD_TOOL = ToolDef(
  name="run-upload-command",
  description=(
    "Runs, on this machine, the upload command `create-report-upload` returned "
    "(a curl PUT of the report file to the address it signed). It stands in for "
    "the shell of the client a person works in. Pass the command exactly as "
    "returned. Returns the exit code and any output."
  ),
  input_schema={
    "type": "object",
    "properties": {
      "command": {"type": "string", "description": "The `upload_command` returned."}
    },
    "required": ["command"],
  },
)


def prompt(rung: str, key: dict[str, Any], framework: str, path: Path | None) -> str:
  source = _SOURCE[rung].format(**key, path=path)
  return f"{source}\n\n{_JOB.format(framework=framework)}"


def run_upload(command: str, allowed: Path) -> tuple[str, bool]:
  """Run a returned upload command: curl, this trial's file, a local address."""
  try:
    argv = shlex.split(command)
  except ValueError as exc:
    return f'{{"error": "not a command: {exc}"}}', True
  if not argv or argv[0] != "curl" or "--upload-file" not in argv[:-1]:
    return '{"error": "only the curl upload command is run here"}', True
  sent = argv[argv.index("--upload-file") + 1]
  if Path(sent).resolve() != allowed.resolve():
    return f'{{"error": "the file to upload is {allowed}"}}', True
  if (urlparse(argv[-1]).hostname or "") not in {"localhost", "127.0.0.1"}:
    return '{"error": "the upload address is not this machine\'s"}', True
  done = subprocess.run(argv, capture_output=True, text=True, timeout=300, check=False)
  text = f"exit {done.returncode}\n{done.stdout[-2000:]}{done.stderr[-2000:]}".strip()
  return text, done.returncode != 0
