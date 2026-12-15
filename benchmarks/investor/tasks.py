"""The job, the rungs, and the one tool that is not the product's."""

from __future__ import annotations

import json
import re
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
  "read it before writing the mapping. It says what outranks what. In short: "
  "this report decides what the company states; a person's reviewed decision "
  "about this company stands while the report still states the lines it was made "
  "on; the document outranks a note of your own; and every memory describes an "
  "earlier report, so it is checked against this one before it is used."
)

REFLECT_PREAMBLE = """\
You work for an investment fund, on the fund's own graph, through the tools \
provided. A person at the fund has reviewed work you did. Nobody is available to \
answer questions during this session. You may write, correct and remove memories \
and edit the fund's documents; change nothing else: not the mapping, not a report, \
not the framework."""

_REFLECT = (
  "A person at the fund has reviewed the mapping you wrote for {company} into "
  "`{framework}`, and it now stands in place of yours. The reviewed mapping is "
  "`{reviewed}`; `preview-report-mapping` reads it, and with the received report "
  "`{report}` it shows each line's value. {draft}\n\n"
  "Compare the two line by line, then bring what the fund holds into line with "
  "the review and nothing else:\n"
  "- the memories already held: `recall` what is held about this company and "
  "settle each one. Where the review bears one out, add this fiscal year as the "
  "latest that confirmed it, with `update-memory`. Where the review contradicts "
  "one, correct it with `update-memory`, or remove it with `forget` if nothing "
  "in it is still true. Remove one that only repeats the document. Leave one "
  "that simply did not come up this year: not needed is not wrong;\n"
  "- what the review decided about this company: one memory for each point, "
  "with `remember` and `memory_type` `review`, naming the company, the framework "
  "and the fiscal year, tagged `{tag}`;\n"
  "- what would hold for any company: an edit to the document `{title}` "
  "(`{document}`). The document outranks your own notes and changes slowly: edit "
  "it only where the review shows a rule in it is wrong or missing for any "
  "company, never for something seen at this company alone. Keep what is there "
  "and make the smallest edit; `update-document` replaces the content, so send "
  "it whole.\n\n"
  "Where your version and the reviewed one agree, record nothing new. Reply with "
  "a short list of what you recorded, corrected and removed."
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


class UploadRefused(ValueError):
  """The command is not one of the two upload commands the product returns."""


_QUIET = re.compile(r"-[fsS]+")
_HEADER = re.compile(
  r"(Content-Type|Content-Length|Content-MD5|x-amz-[A-Za-z0-9-]+): [^\r\n]*"
)
_LOCAL = frozenset({"localhost", "127.0.0.1"})


def upload_argv(command: str, allowed: Path) -> list[str]:
  """The command to run, rebuilt from the parts that are allowed and nothing
  else: `curl`, quiet flags, `-X PUT`, content headers, this trial's file as
  the body once, and one plain http address on this machine. The command
  comes from a model that has read a document a stranger wrote, so anything
  unrecognised refuses the whole command."""
  try:
    argv = shlex.split(command)
  except ValueError as exc:
    raise UploadRefused(f"not a command: {exc}") from exc
  if not argv or argv[0] != "curl":
    raise UploadRefused("only the curl upload command is run here")
  quiet: list[str] = []
  headers: list[str] = []
  body: list[str] = []
  urls: list[str] = []
  rest = iter(argv[1:])
  for arg in rest:
    if _QUIET.fullmatch(arg) or arg in ("--fail", "--silent", "--show-error"):
      quiet.append(arg)
    elif arg in ("-X", "--request"):
      if next(rest, None) != "PUT":
        raise UploadRefused("only a PUT is run here")
    elif arg in ("-H", "--header"):
      value = next(rest, "")
      if not _HEADER.fullmatch(value):
        raise UploadRefused("only content headers are sent")
      headers += ["-H", value]
    elif arg in ("--upload-file", "--data-binary"):
      value = next(rest, "")
      if arg == "--data-binary":
        if not value.startswith("@"):
          raise UploadRefused("the body is the trial's file")
        value = value[1:]
      if Path(value).resolve() != allowed.resolve():
        raise UploadRefused(f"the file to upload is {allowed}")
      body.append(arg)
    elif arg.startswith("-"):
      raise UploadRefused(f"{arg} is not part of an upload command")
    else:
      urls.append(arg)
  if len(body) != 1:
    raise UploadRefused("an upload command sends the trial's file once")
  if len(urls) != 1:
    raise UploadRefused("an upload command has one address")
  url = urls[0]
  parts = urlparse(url)
  if (
    parts.scheme != "http"
    or parts.hostname not in _LOCAL
    or parts.username is not None
    or "\\" in url
    or any(c.isspace() for c in url)
  ):
    raise UploadRefused("the upload address is not this machine's")
  file = str(allowed) if body[0] == "--upload-file" else f"@{allowed}"
  return ["curl", *quiet, "-X", "PUT", *headers, body[0], file, url]


def run_upload(command: str, allowed: Path) -> tuple[str, bool]:
  """Run a returned upload command, if it is one (see `upload_argv`)."""
  try:
    argv = upload_argv(command, allowed)
  except UploadRefused as exc:
    return json.dumps({"error": str(exc)}), True
  done = subprocess.run(argv, capture_output=True, text=True, timeout=300, check=False)
  text = f"exit {done.returncode}\n{done.stdout[-2000:]}{done.stderr[-2000:]}".strip()
  return text, done.returncode != 0
