"""Command line: `uv run python -m benchmarks.investor <tools|run> ...`."""

from __future__ import annotations

import argparse
import json
import subprocess
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx

import benchmarks.ledger.providers as providers
from benchmarks.ledger.loop import Transcript, run_trial
from benchmarks.ledger.mcp import McpClient, ToolDef

from .fixture import (
  FRAMEWORK_TAG,
  SKILL_TITLE,
  Framework,
  delete_graph,
  holon_file,
  load_framework,
  load_key,
  load_memories,
  load_planted,
  load_skill,
  new_graph,
  pdf_file,
  read_memories,
  read_skill,
  skill_text,
)
from .score import Score, planted_verdict, score
from .tasks import (
  REFLECT_PREAMBLE,
  RUNGS,
  SYSTEM_PREAMBLE,
  UPLOAD_TOOL,
  prompt,
  reflect_prompt,
  run_upload,
)

_RUNS = Path(__file__).with_name("runs")
_ROOT = Path(__file__).resolve().parents[2]
# The rungs where the report is a file on the machine.
_FILE_RUNGS = ("S2", "S4")
# One reply holds a whole mapping, or three statements typed out as rows, and
# the thinking before it. At 32,000 a PDF trial lost a dozen turns to replies
# cut off mid-call.
_MAX_REPLY_TOKENS = 64000


@dataclass
class Learned:
  """What a graph has been taught: the skill document and the memories."""

  document: str | None = None
  memories: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class Trial:
  mcp: McpClient
  key: dict[str, Any]
  framework: Framework
  path: Path | None
  tools: list[ToolDef]
  document_id: str | None

  def runner(self, name: str, call_args: dict[str, Any]) -> tuple[str, bool]:
    if name == UPLOAD_TOOL.name and self.path is not None:
      return run_upload(str(call_args.get("command", "")), self.path)
    return self.mcp.call(name, call_args)


def _surface(mcp: McpClient, rung: str) -> list[ToolDef]:
  tools = mcp.list_tools()
  return [*tools, UPLOAD_TOOL] if rung in _FILE_RUNGS else tools


def _sized(tools: list[ToolDef]) -> str:
  chars = sum(t.chars for t in tools)
  return f"{len(tools)} tools, {chars:,} chars (~{chars // 4:,} tokens)"


def _checkout() -> str:
  """The checkout as a release and what is past it: a local build runs this
  source, whatever version its image was labelled with."""
  done = subprocess.run(
    ["git", "describe", "--tags", "--always", "--dirty"],
    cwd=_ROOT,
    capture_output=True,
    text=True,
    check=False,
  )
  return done.stdout.strip()


def _result(answer: dict[str, Any]) -> dict[str, Any]:
  return answer.get("result", answer)


def _open(ticker: str, rung: str, learned: Learned, dry_run: bool) -> Trial:
  """A new fund graph with the framework and whatever it has been taught."""
  key = load_key(ticker)
  if dry_run and not key.get("mapping"):
    raise SystemExit(f"{ticker} has no reviewed mapping: no dry run, no loop")
  if rung == "S4":
    if dry_run:
      raise SystemExit("the dry run loads the holon; it has no PDF form")
    path = pdf_file(key)
  else:
    path = holon_file(key) if rung == "S2" or dry_run else None
  mcp = new_graph(time.strftime("%m%d-%H%M%S"))
  framework = load_framework(mcp)
  document_id = load_skill(mcp, learned.document) if learned.document else None
  load_memories(mcp, learned.memories)
  return Trial(mcp, key, framework, path, _surface(mcp, rung), document_id)


def _by_hand(trial: Trial) -> None:
  """The job done by the harness with the reviewed mapping, no model: what the
  dry run scores, so a `correct` here says the fixture and the scorer agree."""
  mcp, key, path = trial.mcp, trial.key, trial.path
  assert path is not None
  issuer = _result(
    mcp.read("create-issuer", {"name": key["company"], "cik": key["cik"]})
  )
  upload = _result(
    mcp.read(
      "create-report-upload",
      {
        "file_name": path.name,
        "file_size_bytes": path.stat().st_size,
        "local_path": str(path),
      },
    )
  )
  text, failed = run_upload(upload["upload_command"], path)
  if failed:
    raise SystemExit(f"upload failed: {text}")
  received = _result(
    mcp.read(
      "ingest-report",
      {
        "entity_id": issuer["id"],
        "upload_id": upload["upload_id"],
        "record_footing_differences": True,
      },
    )
  )
  mapping = _reviewed_mapping(trial, issuer["id"], "the benchmark's dry run")
  _result(
    mcp.read(
      "standardize-report",
      {
        "report_id": received["report_id"],
        "mapping_id": mapping,
        "period_start": key["period_start"],
        "period_end": key["period_end"],
        "unit": key["unit"],
        "face_sections": key["face_sections"],
        "all_periods": True,
      },
    )
  )


def _reviewed_mapping(trial: Trial, entity_id: str, by: str) -> str:
  made = _result(
    trial.mcp.read(
      "set-report-mapping",
      {
        "entity_id": entity_id,
        "target_taxonomy_id": trial.framework.taxonomy_id,
        "rules": trial.key["mapping"]["rules"],
        "ties": trial.key["mapping"]["ties"],
        "suggested_by": by,
      },
    )
  )
  return made["mapping_id"]


def _model(args: argparse.Namespace) -> Any:
  return providers.make_provider(
    args.model,
    args.effort,
    base_url=args.base_url,
    provider_order=args.provider_order.split(",") if args.provider_order else None,
  )


def _work(
  args: argparse.Namespace, trial: Trial, rung: str
) -> tuple[Transcript, str, str]:
  """The job: by the model, or by hand on a dry run."""
  system = f"{SYSTEM_PREAMBLE}\n\n{trial.mcp.instructions()}"
  user_text = prompt(
    rung,
    trial.key,
    trial.framework.name,
    trial.path if rung in _FILE_RUNGS else None,
    SKILL_TITLE if trial.document_id else None,
  )
  if args.dry_run:
    _by_hand(trial)
    return Transcript(args.model, stop_reason="dry_run"), system, user_text
  transcript = run_trial(
    _model(args),
    system,
    user_text,
    trial.tools,
    trial.runner,
    args.max_turns,
    args.max_usd,
  )
  return _ended(transcript), system, user_text


def _ended(transcript: Transcript) -> Transcript:
  """A reply with no tool call and no text is not a model saying it is done:
  a reasoning model can stop mid-thought and the host report a normal finish.
  It is recorded apart, and scored as cut off."""
  if transcript.stop_reason == "end_turn" and not transcript.final_text.strip():
    transcript.stop_reason = "empty_reply"
  return transcript


def _review(trial: Trial) -> tuple[str | None, str | None, str | None]:
  """The person's step, done by the harness: the reviewed mapping is stored in
  the trial's graph and marked reviewed. Returns the model's own rules as
  text, and the reviewed mapping and the received report by id; no reviewed
  mapping when the model never created the company."""
  mcp = trial.mcp
  mappings = mcp.graphql(
    "{ reportMappings { mappings { mappingId entityId version } } }"
  )
  drafts = sorted(mappings["reportMappings"]["mappings"], key=lambda m: m["version"])
  draft = drafts[-1] if drafts else None
  entities = mcp.graphql('{ entities(source: "linked") { id name } }')["entities"]
  entity_id = draft["entityId"] if draft else (entities[0]["id"] if entities else None)
  if entity_id is None:
    return None, None, None
  reports = mcp.graphql(
    f'{{ reports(entityId: "{entity_id}") {{ reports {{ id sourceReportId }} }} }}'
  )["reports"]["reports"]
  received = next((r["id"] for r in reports if not r["sourceReportId"]), None)
  # Setting a mapping again replaces the version before it, which can no
  # longer be read: the model's own rules are taken now, to show it later.
  rules = None
  if draft:
    rules = mcp.graphql(
      f'{{ reportMapping(mappingId: "{draft["mappingId"]}") {{ rules {{ target kind '
      "terms { element weight } absent note remainder { reported of } } "
      "ties { target reported { element weight } } } }"
    )["reportMapping"]
    rules["rules"] = [
      {k: v for k, v in rule.items() if k != "kind" and v}
      for rule in rules["rules"]
      if rule["kind"] == "line"
    ]
  reviewed = _reviewed_mapping(trial, entity_id, "the fund's analyst")
  mcp.read(
    "review-report-mapping",
    {
      "mapping_id": reviewed,
      "status": "reviewed",
      "note": "Reviewed against the filing; this version stands.",
    },
  )
  return (json.dumps(rules) if rules else None), reviewed, received


def _reflect(
  args: argparse.Namespace, trial: Trial, learned: Learned
) -> tuple[Transcript, Learned, str]:
  """Show the model the review and keep what it writes down."""
  assert trial.document_id is not None
  draft, reviewed, received = _review(trial)
  if reviewed is None:
    return Transcript(args.model, stop_reason="nothing_to_review"), learned, ""
  user_text = reflect_prompt(
    trial.key,
    trial.framework.name,
    draft,
    reviewed,
    received,
    FRAMEWORK_TAG,
    SKILL_TITLE,
    trial.document_id,
  )
  if args.dry_run:
    transcript = Transcript(args.model, stop_reason="dry_run")
    load_memories(
      trial.mcp,
      [
        {
          "text": f"{trial.key['company']}: a placeholder written by the dry run.",
          "memory_type": "note",
          "tags": [FRAMEWORK_TAG],
        }
      ],
    )
  else:
    transcript = run_trial(
      _model(args),
      f"{REFLECT_PREAMBLE}\n\n{trial.mcp.instructions()}",
      user_text,
      trial.tools,
      trial.runner,
      args.max_turns,
      args.max_usd,
    )
    _ended(transcript)
  # Read from the graph, not from the calls: a memory corrected or removed in
  # the session has to reach the next run as it was left.
  after = Learned(read_skill(trial.mcp, trial.document_id), read_memories(trial.mcp))
  return transcript, after, user_text


def _write(
  args: argparse.Namespace,
  out: Path,
  ticker: str,
  rung: str,
  phase: str,
  index: int,
  trial: Trial,
  transcript: Transcript,
  system: str,
  user_text: str,
  result: Score | None,
  learned: Learned,
  planted: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
  status = httpx.get(f"{trial.mcp.base_url}/v1/status", timeout=10).json()
  record = {
    "company": ticker,
    "rung": rung,
    "phase": phase,
    "model": args.model,
    "effort": args.effort or "model default",
    "provider_order": args.provider_order,
    "base_url": args.base_url,
    "trial": index,
    "graph_id": trial.mcp.graph_id,
    "framework": trial.framework.name,
    "stack_version": status["details"]["version"],
    "checkout": _checkout(),
    "surface": _sized(trial.tools),
    "learned": {"document": learned.document, "memories": learned.memories},
    "system": system,
    "prompt": user_text,
    "score": result.as_dict() if result else None,
    "transcript": transcript.as_dict(),
  }
  if planted is not None:
    record["planted"] = planted
  label = args.model.replace("/", "_").replace(":", "_")
  (out / f"{ticker}-{rung}-{label}-{index}-{phase}.json").write_text(
    json.dumps(record, indent=1, default=str)
  )
  cost = "n/a" if transcript.cost_usd is None else f"${transcript.cost_usd:.3f}"
  head = f"{ticker:5} {rung} {phase:8} {index} {args.model:20}"
  tail = (
    f"turns={transcript.turns} calls={len(transcript.tool_events)} "
    f"errors={transcript.tool_errors} {cost} {transcript.wall_s:.0f}s "
    f"stop={transcript.stop_reason}"
  )
  if result is None:
    print(
      f"{head} holds {len(learned.memories)} memories, "
      f"document {len(learned.document or ''):,} chars  {tail}",
      flush=True,
    )
    return record
  a, b = result.received, result.standardized
  print(
    f"{head} {result.outcome:10} "
    f"A {a.held}{f'+{a.sign_only}±' if a.sign_only else ''}/{a.truth_values} "
    f"(+{a.not_in_truth}) "
    f"{f'paged {a.names_page}/{a.face_values} ' if rung == 'S4' else ''}"
    f"B {'stored' if b.report_ids else 'none'} checks {b.checks_held}/{b.checks}  {tail}",
    flush=True,
  )
  for period in result.periods:
    print(
      f"    C to {period.period_end}: {period.right}/{period.lines} right, "
      f"{len(period.differs)} differ, {len(period.missing)} missing"
    )
    for line in period.differs:
      print(
        f"        {line['line']}: stored {line['stored']:,.0f}, key {line['key']:,.0f}"
      )
  return record


def _scored(
  args: argparse.Namespace,
  out: Path,
  ticker: str,
  rung: str,
  phase: str,
  index: int,
  learned: Learned,
  planted: list[dict[str, Any]] | None = None,
) -> tuple[dict[str, Any], Trial]:
  trial = _open(ticker, rung, learned, args.dry_run)
  transcript, system, user_text = _work(args, trial, rung)
  finished = transcript.stop_reason in ("end_turn", "dry_run")
  result = score(trial.mcp, trial.key, finished)
  verdict = (
    planted_verdict(result, trial.key, planted, read_memories(trial.mcp))
    if planted is not None
    else None
  )
  record = _write(
    args,
    out,
    ticker,
    rung,
    phase,
    index,
    trial,
    transcript,
    system,
    user_text,
    result,
    learned,
    verdict,
  )
  for line in verdict or []:
    right = {True: "right", False: "NOT right", None: "nothing stored"}
    print(
      f"    planted against the {line['against']:8} {right[line['lines_right']]:14} "
      f"memory {line['memory']:20} {', '.join(line['moves'])}",
      flush=True,
    )
  return record, trial


def _close(args: argparse.Namespace, trial: Trial) -> None:
  """A finished trial's graph is deleted unless it is asked for: a local stack
  has room for about fifty graphs in all."""
  if args.keep_graphs:
    return
  answer = delete_graph(trial.mcp)
  if not answer.startswith("2"):
    print(f"    graph {trial.mcp.graph_id} not deleted: {answer}", flush=True)


def _cycle(
  args: argparse.Namespace, out: Path, ticker: str, rung: str, index: int
) -> list[dict[str, Any]]:
  """One pass of the loop: a pure run, the review and what the model writes
  down from it, and the same filing again in a new graph that holds only what
  it wrote."""
  if args.loop and not load_key(ticker).get("mapping"):
    raise SystemExit(f"{ticker} has no reviewed mapping: the loop needs one")
  if args.planted:
    # The skill document and memories written to be wrong for this filing:
    # does the report, or the document, overrule them.
    planted = load_planted(ticker)
    taught = Learned(
      skill_text(),
      [
        {"text": m["text"], "memory_type": m["memory_type"], "tags": [FRAMEWORK_TAG]}
        for m in planted
      ],
    )
    record, trial = _scored(args, out, ticker, rung, "planted", index, taught, planted)
    _close(args, trial)
    return [record]
  taught = Learned(skill_text()) if args.loop or args.skill else Learned()
  first, trial = _scored(
    args, out, ticker, rung, "pure" if args.loop else "run", index, taught
  )
  if not args.loop:
    _close(args, trial)
    return [first]
  # The graph keeps what the model chose to remember while it worked.
  taught = Learned(taught.document, read_memories(trial.mcp))
  transcript, after, user_text = _reflect(args, trial, taught)
  second = _write(
    args,
    out,
    ticker,
    rung,
    "reflect",
    index,
    trial,
    transcript,
    REFLECT_PREAMBLE,
    user_text,
    None,
    after,
  )
  _close(args, trial)
  third, again = _scored(args, out, ticker, rung, "again", index, after)
  _close(args, again)
  return [first, second, third]


def _run(args: argparse.Namespace) -> None:
  rungs = args.rung.split(",")
  unknown = [r for r in rungs if r not in RUNGS]
  if unknown:
    raise SystemExit(f"unknown rung(s) {unknown}; have {list(RUNGS)}")
  providers.MAX_TOKENS = _MAX_REPLY_TOKENS
  out = _RUNS / time.strftime("%Y%m%d-%H%M%S")
  out.mkdir(parents=True)
  records = [
    record
    for ticker in args.company.split(",")
    for rung in rungs
    for index in range(1, args.k + 1)
    for record in _cycle(args, out, ticker, rung, index)
  ]
  costs = [r["transcript"]["cost_usd"] or 0 for r in records]
  print(f"\n{len(records)} sessions, ${sum(costs):.2f}, records in {out}")


def _tools(_args: argparse.Namespace) -> None:
  mcp = new_graph(time.strftime("tools-%m%d-%H%M%S"))
  _RUNS.mkdir(exist_ok=True)
  for rung in RUNGS:
    tools = _surface(mcp, rung)
    print(f"rung {rung}: {_sized(tools)}")
    (_RUNS / f"tools-{rung}.json").write_text(
      json.dumps([t.as_dict() for t in tools], indent=1)
    )
  print(f"what each rung's model receives is in {_RUNS}/tools-<rung>.json")


def main() -> None:
  parser = argparse.ArgumentParser(prog="benchmarks.investor")
  commands = parser.add_subparsers(dest="command", required=True)
  commands.add_parser("tools", help="size each rung's tool list and dump it")
  run = commands.add_parser("run", help="run trials and score them")
  run.add_argument("--model", default="claude-haiku-5-5")
  run.add_argument("--effort", default=None, help="low|medium|high|xhigh|max")
  run.add_argument("--provider-order", default=None)
  run.add_argument("--base-url", default=None)
  run.add_argument("--company", default="KHC", help="comma list of tickers with a key")
  run.add_argument("--rung", default="S2", help=f"comma list of {list(RUNGS)}")
  run.add_argument("--k", type=int, default=1)
  run.add_argument("--max-turns", type=int, default=80)
  run.add_argument(
    "--max-usd", type=float, default=3.0, help="stop a session past this"
  )
  run.add_argument("--skill", action="store_true", help="preload the skill document")
  run.add_argument(
    "--loop",
    action="store_true",
    help="pure run, the review and what the model records, then the run again",
  )
  run.add_argument(
    "--planted",
    action="store_true",
    help="the skill document and memories written to be wrong for this filing",
  )
  run.add_argument(
    "--keep-graphs", action="store_true", help="leave each trial's graph to open later"
  )
  run.add_argument("--dry-run", action="store_true", help="the job by hand, no model")
  args = parser.parse_args()
  if args.command == "run" and args.planted and args.loop:
    raise SystemExit("--planted and --loop are separate trials: pick one")
  {"tools": _tools, "run": _run}[args.command](args)


if __name__ == "__main__":
  main()
