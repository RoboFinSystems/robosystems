"""The keyed companies through the standardization operator, scored as a rung.

A new fund graph, the stand-in framework, the company's holon received, then
one operator run queued through the API. The run is scored by the same code
that scores a model holding the tools (``score.py``).

  uv run python -m benchmarks.investor.operator [TICKER ...] --runs 3
  uv run python -m benchmarks.investor.operator KHC --model claude-haiku-5-5
  uv run python -m benchmarks.investor.operator --readings DIR --read-only

With ``--readings`` the report is not the filing's holon: it is built from the
statements as a reader outside the stack read them from the filing's PDF, one
``<ticker>.json`` a company holding a ``reading``. ``--read-only`` stops there
and scores what was received.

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
  pdf_file,
  skill_text,
  style_groups,
)
from benchmarks.investor.score import beside, score
from benchmarks.investor.tasks import run_upload
from benchmarks.ledger.mcp import McpClient
from robosystems.operations.roboinvestor.reading import (
  Built,
  Reading,
  build_report,
  report_id,
)

HERE = Path(__file__).parent
KEYED = ("KHC", "MDLZ", "HSY", "GIS")
_DONE = ("completed", "failed", "cancelled")


def _result(answer: dict[str, Any]) -> dict[str, Any]:
  return answer.get("result", answer)


def read_holon(key: dict[str, Any], readings: Path, out: Path) -> tuple[Path, Built]:
  """A reader's reading of the filing's PDF built into a report the way the
  report reader builds one: every value looked for on its page, every printed
  total footed. Returns the holon as a file and what the build found."""
  from xbrlkit.locate import locate

  pdf = pdf_file(key)
  held = json.loads((readings / f"{key['ticker'].lower()}.json").read_text())
  reading = Reading.model_validate(held["reading"])
  built = build_report(
    reading,
    lambda tables: [
      locate(pdf, page, [(label, list(values)) for label, values in rows])
      for page, rows in tables
    ],
    pdf.name,
    report_id(reading),
  )
  path = out / f"{key['ticker'].lower()}.holon.jsonld"
  path.write_text(built.holon)
  return path, built


def receive(
  mcp: McpClient, key: dict[str, Any], path: Path | None = None
) -> tuple[str, str]:
  """The company and its report in the graph: (entity id, report id). The
  report is the filing's holon unless another is given."""
  path = path or holon_file(key)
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
  ap.add_argument(
    "--agreement",
    choices=("all", "majority"),
    default=None,
    help="how many runs must agree to settle a line (the operator's default: all)",
  )
  ap.add_argument(
    "--from-notes",
    action="store_true",
    help="offer a framework line the face leaves empty the report's figures from its notes",
  )
  ap.add_argument(
    "--style",
    default=None,
    help="map into this rs-gaap filer style, scored against the key read from "
    "the SEC graph (keys/style/<style>), in place of the stand-in framework",
  )
  ap.add_argument(
    "--keys",
    type=Path,
    default=None,
    help="with --style: a folder of style keys `graph_key --out` wrote, for "
    "filers beyond the four shipped",
  )
  ap.add_argument("--skill", action="store_true", help="give the rules document")
  ap.add_argument(
    "--given-period",
    action="store_true",
    help="pass the key's period and face sections instead of the report's own",
  )
  ap.add_argument(
    "--readings",
    type=Path,
    help="a folder of <ticker>.json readings of the PDF to receive in place of the holon",
  )
  ap.add_argument(
    "--doubted",
    action="store_true",
    help="receive a reading even when a value is not on its page or a total does not foot",
  )
  ap.add_argument(
    "--read-only",
    action="store_true",
    help="receive and score the report; do not run the operator",
  )
  ap.add_argument("--timeout", type=int, default=1200)
  ap.add_argument("--keep-graphs", action="store_true")
  args = ap.parse_args()
  out = HERE / "runs" / "operator" / time.strftime("%Y%m%d-%H%M%S")
  out.mkdir(parents=True, exist_ok=True)
  for ticker in [t.upper() for t in args.tickers]:
    key = load_key(ticker, args.style, args.keys)
    holon: Path | None = None
    read: dict[str, Any] | None = None
    if args.readings:
      holon, built = read_holon(key, args.readings, out)
      read = {
        "facts": built.facts,
        "boxed": built.boxed,
        "calculations_checked": built.calculations_checked,
        "rounded": built.rounded,
        "problems": built.problems,
        "not_boxed": built.not_boxed,
      }
      print(
        f"{ticker:5} read: {built.facts} values, {built.boxed} found on the page, "
        f"{len(built.not_boxed)} not, {len(built.problems)} totals or checks off",
        flush=True,
      )
      for problem in (built.problems + built.not_boxed)[:8]:
        print(f"      {problem[:200]}", flush=True)
      if not built.ok and not args.doubted:
        (out / f"{ticker}.json").write_text(
          json.dumps({"ticker": ticker, "read": read, "received": False}, indent=1)
        )
        print("      not received: the report reader loads no reading with a doubt")
        continue
    mcp = new_graph(time.strftime("%m%d-%H%M%S"))
    framework = load_framework(mcp, args.style)
    _, received_id = receive(mcp, key, holon)
    if args.read_only:
      scored = score(mcp, key, False)
      got = scored.received
      record = {
        "ticker": ticker,
        "graph_id": mcp.graph_id,
        "read": read,
        "score": asdict(scored),
      }
      (out / f"{ticker}.json").write_text(json.dumps(record, indent=1, default=str))
      print(
        f"{ticker:5} received: {got.held}+{got.sign_only}± of {got.truth_values} face "
        f"values, {got.not_in_truth} the filing does not state, "
        f"{got.names_page} of {got.face_values} name a page",
        flush=True,
      )
      if not args.keep_graphs:
        delete_graph(mcp)
      continue
    context: dict[str, Any] = {
      "report_id": received_id,
      "target_taxonomy_id": framework.taxonomy_id,
      "runs": args.runs,
    }
    if args.model:
      context["model"] = args.model
    if args.agreement:
      context["agreement"] = args.agreement
    if args.from_notes:
      context["from_notes"] = True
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
      "read": read,
      "context": context,
      "seconds": seconds,
      "operation": state,
      "score": asdict(scored),
    }
    (out / f"{ticker}.json").write_text(json.dumps(record, indent=1, default=str))
    meta = result.get("metadata") or {}
    std = scored.standardized
    outcome = scored.outcome
    if args.style and outcome == "wrong" and std.checks_held == std.checks:
      # The key is what code alone makes of the filing, so a line an agreed
      # answer moved differs from it by design: a proposal, not an error.
      outcome = "stored"
    print(
      f"{ticker:5} {outcome:10} checks {std.checks_held}/{std.checks} "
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
    if args.style and scored.periods:
      apart = beside(key, scored.stored, style_groups(args.style))
      record["beside"] = apart
      (out / f"{ticker}.json").write_text(json.dumps(record, indent=1, default=str))
      print(
        f"      of the lines not as keyed: {len(apart['another_line'])} hold the "
        f"keyed amount on another line under the same total, "
        f"{len(apart['zero'])} are a keyed zero not stated, "
        f"{len(apart['not_there'])} are neither",
        flush=True,
      )
    for fix in meta.get("fixes") or []:
      print(f"      {fix['move']}: {fix['line']} -> {fix['row']}", flush=True)
    if not args.keep_graphs:
      delete_graph(mcp)
  print(f"\nrecords in {out}")


if __name__ == "__main__":
  main()
