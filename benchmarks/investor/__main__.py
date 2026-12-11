"""Command line: `uv run python -m benchmarks.investor <tools|run> ...`."""

from __future__ import annotations

import argparse
import json
import subprocess
import time
from pathlib import Path
from typing import Any

import httpx

from benchmarks.ledger.loop import Transcript, run_trial
from benchmarks.ledger.mcp import McpClient, ToolDef
from benchmarks.ledger.providers import make_provider

from .fixture import Framework, holon_file, load_framework, load_key, new_graph
from .score import score
from .tasks import RUNGS, SYSTEM_PREAMBLE, UPLOAD_TOOL, prompt, run_upload

_RUNS = Path(__file__).with_name("runs")
_ROOT = Path(__file__).resolve().parents[2]


def _surface(mcp: McpClient, rung: str) -> list[ToolDef]:
  tools = mcp.list_tools()
  return [*tools, UPLOAD_TOOL] if rung == "S2" else tools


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


def _by_hand(
  mcp: McpClient, key: dict[str, Any], framework: Framework, path: Path
) -> None:
  """The job done by the harness with the reviewed mapping, no model: what the
  dry run scores, so a `correct` here says the fixture and the scorer agree."""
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
  mapping = _result(
    mcp.read(
      "set-report-mapping",
      {
        "entity_id": issuer["id"],
        "target_taxonomy_id": framework.taxonomy_id,
        "rules": key["mapping"]["rules"],
        "ties": key["mapping"]["ties"],
        "suggested_by": "the benchmark's dry run",
      },
    )
  )
  _result(
    mcp.read(
      "standardize-report",
      {
        "report_id": received["report_id"],
        "mapping_id": mapping["mapping_id"],
        "period_start": key["period_start"],
        "period_end": key["period_end"],
        "unit": key["unit"],
        "face_sections": key["face_sections"],
        "all_periods": True,
      },
    )
  )


def _trial(
  args: argparse.Namespace, ticker: str, rung: str, index: int, out: Path
) -> dict:
  key = load_key(ticker)
  path = holon_file(key) if rung == "S2" or args.dry_run else None
  mcp = new_graph(time.strftime("%m%d-%H%M%S"))
  framework = load_framework(mcp)
  tools = _surface(mcp, rung)
  system = f"{SYSTEM_PREAMBLE}\n\n{mcp.instructions()}"
  user_text = prompt(rung, key, framework.name, path if rung == "S2" else None)

  def runner(name: str, call_args: dict[str, Any]) -> tuple[str, bool]:
    if name == UPLOAD_TOOL.name and path is not None:
      return run_upload(str(call_args.get("command", "")), path)
    return mcp.call(name, call_args)

  if args.dry_run:
    assert path is not None
    _by_hand(mcp, key, framework, path)
    transcript = Transcript(args.model, stop_reason="dry_run")
  else:
    transcript = run_trial(
      make_provider(
        args.model,
        args.effort,
        base_url=args.base_url,
        provider_order=args.provider_order.split(",") if args.provider_order else None,
      ),
      system,
      user_text,
      tools,
      runner,
      args.max_turns,
      args.max_usd,
    )
  finished = transcript.stop_reason in ("end_turn", "dry_run")
  result = score(mcp, key, finished)
  status = httpx.get(f"{mcp.base_url}/v1/status", timeout=10).json()
  record = {
    "company": ticker,
    "rung": rung,
    "model": args.model,
    "effort": args.effort or "model default",
    "provider_order": args.provider_order,
    "base_url": args.base_url,
    "trial": index,
    "graph_id": mcp.graph_id,
    "framework": framework.name,
    "stack_version": status["details"]["version"],
    "checkout": _checkout(),
    "surface": _sized(tools),
    "system": system,
    "prompt": user_text,
    "score": result.as_dict(),
    "transcript": transcript.as_dict(),
  }
  label = args.model.replace("/", "_").replace(":", "_")
  (out / f"{ticker}-{rung}-{label}-{index}.json").write_text(
    json.dumps(record, indent=1, default=str)
  )
  cost = "n/a" if transcript.cost_usd is None else f"${transcript.cost_usd:.3f}"
  a, b = result.received, result.standardized
  print(
    f"{ticker:6} {rung} {args.model:28} {result.outcome:10} "
    f"A {a.held}/{a.truth_values} (+{a.not_in_truth}) "
    f"B {'stored' if b.report_ids else 'none'} checks {b.checks_held}/{b.checks} "
    f"left {b.left}  turns={transcript.turns} calls={len(transcript.tool_events)} "
    f"errors={transcript.tool_errors} {cost} {transcript.wall_s:.0f}s "
    f"stop={transcript.stop_reason}",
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


def _run(args: argparse.Namespace) -> None:
  rungs = args.rung.split(",")
  unknown = [r for r in rungs if r not in RUNGS]
  if unknown:
    raise SystemExit(f"unknown rung(s) {unknown}; have {list(RUNGS)}")
  out = _RUNS / time.strftime("%Y%m%d-%H%M%S")
  out.mkdir(parents=True)
  records = [
    _trial(args, ticker, rung, index, out)
    for ticker in args.company.split(",")
    for rung in rungs
    for index in range(1, args.k + 1)
  ]
  costs = [r["transcript"]["cost_usd"] or 0 for r in records]
  print(f"\n{len(records)} trials, ${sum(costs):.2f}, records in {out}")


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
  run.add_argument("--max-usd", type=float, default=3.0, help="stop a trial past this")
  run.add_argument("--dry-run", action="store_true", help="the job by hand, no model")
  args = parser.parse_args()
  {"tools": _tools, "run": _run}[args.command](args)


if __name__ == "__main__":
  main()
