"""The keyed companies through the standardization operator, scored as a rung.

A new fund graph, the stand-in framework, the company's holon received, then
one operator run queued through the API. The run is scored by the same code
that scores a model holding the tools (``score.py``).

  uv run python -m benchmarks.investor.operator [TICKER ...] --runs 3
  uv run python -m benchmarks.investor.operator KHC --model claude-haiku-5-5

Local stack only. Each run calls the model the stack's operators are
configured for, so it spends that key's credit.
"""

from __future__ import annotations

import argparse
import json
import time
from dataclasses import asdict
from pathlib import Path
from typing import Any

from benchmarks.investor.fixture import (
  delete_graph,
  holon_file,
  load_framework,
  load_key,
  load_skill,
  new_graph,
  skill_text,
)
from benchmarks.investor.score import score
from benchmarks.investor.tasks import run_upload
from benchmarks.ledger.mcp import McpClient

HERE = Path(__file__).parent
KEYED = ("KHC", "MDLZ", "HSY", "GIS")
_DONE = ("completed", "failed", "cancelled")


def _result(answer: dict[str, Any]) -> dict[str, Any]:
  return answer.get("result", answer)


def receive(mcp: McpClient, key: dict[str, Any]) -> tuple[str, str]:
  """The company and its report in the graph: (entity id, report id)."""
  path = holon_file(key)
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
  return issuer["id"], received["report_id"]


def run_operator(
  mcp: McpClient, context: dict[str, Any], timeout: int
) -> dict[str, Any]:
  """Queue one run and wait for it. Returns the operation's final status."""
  queued = mcp.api(
    "POST",
    f"/v1/graphs/{mcp.graph_id}/operator/standardize",
    json={
      "message": "Standardize the received report into the framework.",
      "mode": "extended",
      "context": context,
    },
    timeout=60,
  )
  if queued.status_code not in (200, 202):
    raise SystemExit(f"operator refused: {queued.status_code} {queued.text[:600]}")
  body = queued.json()
  operation = body.get("operation_id") or body.get("operationId")
  if not operation:
    return body
  deadline = time.monotonic() + timeout
  state: dict[str, Any] = {}
  while time.monotonic() < deadline:
    time.sleep(3)
    status = mcp.api("GET", f"/v1/operations/{operation}/status")
    state = status.json() if status.content else {}
    if state.get("status") in _DONE:
      return state
  raise SystemExit(f"operation {operation} did not finish in {timeout}s: {state}")


def main() -> None:
  ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
  ap.add_argument("tickers", nargs="*", default=list(KEYED))
  ap.add_argument("--runs", type=int, default=3)
  ap.add_argument("--model", default=None, help="a registered model or profile")
  ap.add_argument("--skill", action="store_true", help="give the rules document")
  ap.add_argument(
    "--given-period",
    action="store_true",
    help="pass the key's period and face sections instead of the report's own",
  )
  ap.add_argument("--timeout", type=int, default=1200)
  ap.add_argument("--keep-graphs", action="store_true")
  args = ap.parse_args()
  out = HERE / "runs" / "operator" / time.strftime("%Y%m%d-%H%M%S")
  out.mkdir(parents=True, exist_ok=True)
  for ticker in [t.upper() for t in args.tickers]:
    key = load_key(ticker)
    mcp = new_graph(time.strftime("%m%d-%H%M%S"))
    framework = load_framework(mcp)
    _, report_id = receive(mcp, key)
    context: dict[str, Any] = {
      "report_id": report_id,
      "target_taxonomy_id": framework.taxonomy_id,
      "runs": args.runs,
    }
    if args.model:
      context["model"] = args.model
    if args.skill:
      context["rules_document_id"] = load_skill(mcp, skill_text())
    if args.given_period:
      context |= {
        "period_start": key["period_start"],
        "period_end": key["period_end"],
        "face_sections": key["face_sections"],
      }
    started = time.monotonic()
    state = run_operator(mcp, context, args.timeout)
    seconds = round(time.monotonic() - started)
    result = state.get("result") or {}
    finished = state.get("status") == "completed"
    scored = score(mcp, key, finished)
    record = {
      "ticker": ticker,
      "graph_id": mcp.graph_id,
      "context": context,
      "seconds": seconds,
      "operation": state,
      "score": asdict(scored),
    }
    (out / f"{ticker}.json").write_text(json.dumps(record, indent=1, default=str))
    meta = result.get("metadata") or {}
    std = scored.standardized
    print(
      f"{ticker:5} {scored.outcome:10} checks {std.checks_held}/{std.checks} "
      f"unsettled {len(meta.get('unsettled') or [])} calls {meta.get('model_calls')} "
      f"{seconds}s tokens {result.get('tokens_used')}",
      flush=True,
    )
    print(f"      {str(result.get('content'))[:300]}", flush=True)
    for period in scored.periods:
      print(
        f"      to {period.period_end}: {period.right}/{period.lines} right, "
        f"{len(period.differs)} differ, {len(period.missing)} missing",
        flush=True,
      )
    if not args.keep_graphs:
      delete_graph(mcp)
  print(f"\nrecords in {out}")


if __name__ == "__main__":
  main()
