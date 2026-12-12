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
  "S4": "the same report as a PDF on the machine",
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
  "S4": (
    "The fund has received {company}'s annual report (Form {form}) for fiscal year "
    "{fiscal_year}, the period ended {period_end}, as a PDF on this machine: "
    "`{path}`. What the fund needs from it is the three primary financial "
    "statements (income, balance sheet, cash flow), every line and every year "
    "they print, each value with the page it was read from."
  ),
}

UPLOAD_TOOL = ToolDef(
  name="run-upload-command",
  description=(
    "Runs, on this machine, the upload command that `create-report-upload` or "
    "`create-document-upload` returned (a curl PUT of the file to the address it "
    "signed). It stands in for "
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


_SKILL = (
  "The fund's rules for this work are in the graph's documents, under `{title}`: "
  "read it before writing the mapping."
)

REFLECT_PREAMBLE = """\
You work for an investment fund, on the fund's own graph, through the tools \
provided. A person at the fund has reviewed work you did. Nobody is available to \
answer questions during this session. You may write memories and edit the fund's \
documents; change nothing else: not the mapping, not a report, not the framework."""

_REFLECT = (
  "A person at the fund has reviewed the mapping you wrote for {company} into "
  "`{framework}`, and it now stands in place of yours. The reviewed mapping is "
  "`{reviewed}`; `preview-report-mapping` reads it, and with the received report "
  "`{report}` it shows each line's value. {draft}\n\n"
  "Compare the two line by line, then record what the review teaches and "
  "nothing else:\n"
  "- what is true of this company: one memory for each point, with `remember`, "
  "naming the company and the framework, tagged `{tag}`;\n"
  "- what would hold for any company: an edit to the document `{title}` "
  "(`{document}`). Keep what is there and change or add only what the review "
  "shows; `update-document` replaces the content, so send it whole.\n\n"
  "Where your version and the reviewed one agree, record nothing. Reply with a "
  "short list of what you recorded."
)


def prompt(
  rung: str,
  key: dict[str, Any],
  framework: str,
  path: Path | None,
  skill_title: str | None = None,
) -> str:
  source = _SOURCE[rung].format(**key, path=path)
  text = f"{source}\n\n{_JOB.format(framework=framework)}"
  return f"{text}\n\n{_SKILL.format(title=skill_title)}" if skill_title else text


def reflect_prompt(
  key: dict[str, Any],
  framework: str,
  draft: str | None,
  reviewed: str,
  report: str | None,
  tag: str,
  title: str,
  document: str,
) -> str:
  mine = (
    f"Your own version can no longer be read from the graph; its rules were:\n\n{draft}"
    if draft
    else "You did not get as far as storing a mapping."
  )
  return _REFLECT.format(
    company=key["company"],
    framework=framework,
    draft=mine,
    reviewed=reviewed,
    report=report or "(none was loaded)",
    tag=tag,
    title=title,
    document=document,
  )


def run_upload(command: str, allowed: Path) -> tuple[str, bool]:
  """Run a returned upload command: curl, this trial's file, a local address."""
  try:
    argv = shlex.split(command)
  except ValueError as exc:
    return f'{{"error": "not a command: {exc}"}}', True
  # The two upload tools word the command differently: `--upload-file <path>`
  # for a report file, `--data-binary @<path>` for a document.
  sent = None
  for flag, strip in (("--upload-file", ""), ("--data-binary", "@")):
    if flag in argv[:-1]:
      value = argv[argv.index(flag) + 1]
      if value.startswith(strip):
        sent = value[len(strip) :]
  if not argv or argv[0] != "curl" or sent is None:
    return '{"error": "only the curl upload command is run here"}', True
  if Path(sent).resolve() != allowed.resolve():
    return f'{{"error": "the file to upload is {allowed}"}}', True
  if (urlparse(argv[-1]).hostname or "") not in {"localhost", "127.0.0.1"}:
    return '{"error": "the upload address is not this machine\'s"}', True
  done = subprocess.run(argv, capture_output=True, text=True, timeout=300, check=False)
  text = f"exit {done.returncode}\n{done.stdout[-2000:]}{done.stderr[-2000:]}".strip()
  return text, done.returncode != 0
