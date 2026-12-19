"""Can a decision model place each reported face line in a framework?

Runs the standardization core (``robosystems/operations/standardization``) on
the keyed companies and scores where each face line was placed against the
keys in ``keys/``: a face element in a key rule's terms belongs to that rule's
target, and every other face element belongs to no line.

Two routes into the stand-in framework, scored the same way:

- ``--target framework``: the lines are mapped straight into ``framework.json``;
- ``--target style``: the lines are mapped into rs-gaap's Default reporting
  style (by name where the name is a row's own, by the model otherwise) and
  carried into the framework through ``default_rollup.json``.

  uv run python -m benchmarks.investor.decision_model [TICKER ...] --target style
  uv run python -m benchmarks.investor.decision_model --replay runs/decision_model/<run>

Reads the endpoint, the model and the key from the environment
(``DECISION_MODEL_*``). Every request and answer is written under
``runs/decision_model/``, so a result can be scored again without asking.
Placement only: weights, signs and standardized values are not scored here.
"""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from datetime import date, datetime
from pathlib import Path
from typing import Any

import httpx
from xbrlkit.deserialize.holon import from_holon_json

from robosystems.config import env
from robosystems.operations.standardization import (
  Answer,
  ReportLine,
  Target,
  TargetLine,
  build_questions,
  build_state,
  face_lines,
  read_answers,
  resolve,
)
from robosystems.operations.standardization.decision_model import ask
from robosystems.operations.standardization.styles import Style, load_style

HERE = Path(__file__).parent
STATEMENTS = ("income", "balance", "cashflow")

FILINGS = {
  "KHC": "khc-0001637459-25-000011",
  "MDLZ": "mdlz-0001103982-25-000030",
  "HSY": "hsy-0000047111-25-000014",
  "GIS": "gis-0001628280-26-046466",
}


def framework_target() -> Target:
  spec = json.loads((HERE / "framework.json").read_text())
  totals: dict[str, list[str]] = defaultdict(list)
  lines = []
  for e in spec["elements"]:
    if e["statement"] not in STATEMENTS:
      continue
    if e["kind"] == "line":
      lines.append(TargetLine(e["id"], e["label"], e["statement"], e["definition"]))
    elif e["kind"] == "total":
      totals[e["statement"]].append(e["label"])
  return Target(
    name=spec["name"],
    version=str(spec["version"]),
    lines=tuple(lines),
    totals={k: tuple(v) for k, v in totals.items()},
  )


def company_lines(ticker: str, key: dict[str, Any]) -> list[ReportLine]:
  path = HERE / "runs" / "fixtures" / f"{FILINGS[ticker]}.holon.jsonld"
  model = from_holon_json(path.read_text())
  return face_lines(
    model,
    date.fromisoformat(key["period_end"]),
    date.fromisoformat(key["period_start"]),
  )


def expected(key: dict[str, Any]) -> dict[str, str]:
  return {
    t["element"]: r["target"].split(":", 1)[1]
    for r in key["mapping"]["rules"]
    for t in r.get("terms", [])
  }


class Rollup:
  """The framework as a roll-up of a style: style row -> framework line."""

  def __init__(self, style: Style) -> None:
    spec = json.loads((HERE / "default_rollup.json").read_text())
    self.listed: dict[tuple[str, str], str] = {}
    for statement in STATEMENTS:
      for line, rows in spec[statement].items():
        for row in rows:
          self.listed[(statement, f"rs-gaap:{row}")] = line
    self.total_of = {
      (statement, term): total
      for statement, totals in style.totals.items()
      for total, terms in totals.items()
      for term, _ in terms
    }

  def line_for(self, statement: str, row: str | None) -> str | None:
    seen: set[str] = set()
    while row and row not in seen:
      if (statement, row) in self.listed:
        return self.listed[(statement, row)]
      seen.add(row)
      row = self.total_of.get((statement, row))
    return None


def through_style(
  lines: list[ReportLine],
  answers: dict[str, Answer],
  style: Style,
  rollup: Rollup,
  additive: bool,
) -> tuple[dict[str, tuple[str | None, str]], dict[str, dict[str, Any]]]:
  """Place each line on a style row, carry it into the framework, and let the
  report's own tree settle double counting there."""
  in_style = resolve(lines, answers, additive=True)
  rows: dict[str, dict[str, Any]] = {}
  carried: dict[str, Answer] = {}
  for line in lines:
    named = style.row_for(line.name, line.statement)
    decided = in_style[line.name]
    if named and named[1]:
      row, how = named[0], "name"
    elif decided.how == "unsettled":
      row, how = None, "unsettled"
    elif decided.how == "none":
      row, how = None, "model"
    else:
      # A line the rules took out of the style (a part counted in its total)
      # is still on the row the model picked; the framework's tree is next.
      row, how = answers[line.name].choice, "model"
    rows[line.name] = {
      "row": row,
      "row_how": how,
      "name_row": named[0] if named else None,
      "name_exact": bool(named and named[1]),
      "model_row": answers[line.name].choice,
    }
    target = rollup.line_for(line.statement, row)
    carried[line.name] = Answer(
      choice=target or "", probability=1.0, fits=1.0 if target else 0.0
    )
  placed = resolve(lines, carried, additive=additive)
  out: dict[str, tuple[str | None, str]] = {}
  for line in lines:
    if rows[line.name]["row_how"] == "unsettled":
      out[line.name] = (None, "unsettled")
    else:
      out[line.name] = (placed[line.name].target_line, placed[line.name].how)
  return out, rows


def run(args: argparse.Namespace, out: Path) -> list[dict[str, Any]]:
  framework = framework_target()
  style = load_style() if args.target == "style" else None
  rollup = Rollup(style) if style else None
  target = style.target if style else framework
  replay = Path(args.replay) if args.replay else None
  headers = (
    {"Authorization": f"Bearer {env.DECISION_MODEL_API_KEY}"}
    if env.DECISION_MODEL_API_KEY and not replay
    else {}
  )
  results: list[dict[str, Any]] = []
  with httpx.Client(headers=headers, timeout=900) as client:
    for ticker in args.tickers:
      key = json.loads((HERE / "keys" / f"{ticker}.json").read_text())
      truth = expected(key)
      lines = company_lines(ticker, key)
      for statement in STATEMENTS:
        rows = [ln for ln in lines if ln.statement == statement]
        if not rows:
          continue
        stem = f"{ticker}-{statement}"
        if replay:
          stored = json.loads((replay / f"{stem}-response.json").read_text())
          raw, tokens, requests, answered_by = (
            stored["answers"],
            stored["input_tokens"],
            stored["requests"],
            stored["model"],
          )
        else:
          state = build_state(key["company"], rows, target)
          questions = build_questions(rows, target, defined=not args.labels_only)
          (out / f"{stem}-request.json").write_text(
            json.dumps({"state": state, "questions": questions}, indent=1)
          )
          asked = ask(client, env.DECISION_MODEL_ENDPOINT, args.model, state, questions)
          raw, tokens, requests, answered_by = (
            asked.answers,
            asked.input_tokens,
            asked.requests,
            asked.model,
          )
        (out / f"{stem}-response.json").write_text(
          json.dumps(
            {
              "model": answered_by,
              "input_tokens": tokens,
              "requests": requests,
              "answers": raw,
            },
            indent=1,
          )
        )
        answers = read_answers(rows, target, raw)
        additive = statement in framework.additive
        extra: dict[str, dict[str, Any]] = {}
        if style and rollup:
          placed, extra = through_style(rows, answers, style, rollup, additive)
        else:
          decided = resolve(rows, answers, additive=additive)
          placed = {n: (d.target_line, d.how) for n, d in decided.items()}
        for ln in rows:
          pick, how = placed[ln.name]
          want = truth.get(ln.name)
          results.append(
            {
              "ticker": ticker,
              "statement": statement,
              "element": ln.name,
              "label": ln.label,
              "subtotal": ln.is_subtotal,
              "truth": want,
              "pick": pick,
              "decided": how,
              "right": how != "unsettled" and pick == want,
              "choice": answers[ln.name].choice,
              "p_choice": round(answers[ln.name].probability, 3),
              "fits": round(answers[ln.name].fits, 3),
              "model": answered_by,
              "input_tokens": tokens,
              "requests": requests,
              **extra.get(ln.name, {}),
            }
          )
        print(
          f"  {ticker} {statement}: {len(rows)} lines, {requests} request(s), "
          f"{tokens} input tokens"
        )
  return results


def report(results: list[dict[str, Any]], through: bool) -> str:
  by: dict[str, list[dict[str, Any]]] = defaultdict(list)
  for r in results:
    by[r["ticker"]].append(r)
  out = [
    "| Company | Face lines | Settled | Right of settled | Unsettled | "
    "Key maps the line: right | Input tokens |",
    "|---|---|---|---|---|---|---|",
  ]
  for name, rs in [*by.items(), ("All", results)]:
    settled = [r for r in rs if r["decided"] != "unsettled"]
    right = [r for r in settled if r["right"]]
    mapped = [r for r in rs if r["truth"]]
    tokens = sum(
      {(r["ticker"], r["statement"]): r["input_tokens"] for r in rs}.values()
    )
    out.append(
      f"| {name} | {len(rs)} | {len(settled)} | {len(right)} of {len(settled)} | "
      f"{len(rs) - len(settled)} | {sum(r['right'] for r in mapped)} of "
      f"{len(mapped)} | {tokens:,} |"
    )
  if through:
    exact = [r for r in results if r["name_exact"]]
    rolled = [r for r in results if r["name_row"] and not r["name_exact"]]
    agree = [r for r in exact if r["name_row"] == r["model_row"]]
    out += [
      "",
      f"By name: {len(exact)} of {len(results)} lines are a style row's own name "
      f"(the model picked the same row on {len(agree)}); {len(rolled)} more reach "
      f"a row through the elements they are a kind of; "
      f"{len(results) - len(exact) - len(rolled)} have no row by name.",
    ]
  out += ["", "Wrong or unsettled:"]
  for r in results:
    if not r["right"]:
      via = f", row {r['row']} by {r['row_how']}" if through else ""
      out.append(
        f"- {r['ticker']} [{r['statement']}{', subtotal' if r['subtotal'] else ''}] "
        f"{r['label']!r}: key {r['truth']}, got {r['pick']} ({r['decided']}){via}; "
        f"choice {r['choice']} (p {r['p_choice']}), fits {r['fits']}"
      )
  return "\n".join(out)


def main() -> None:
  ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
  ap.add_argument("tickers", nargs="*", default=list(FILINGS))
  ap.add_argument("--target", choices=("framework", "style"), default="framework")
  ap.add_argument("--model", default=env.DECISION_MODEL_ID)
  ap.add_argument(
    "--labels-only",
    action="store_true",
    help="offer the options by label; the definitions are sent once, in the state",
  )
  ap.add_argument("--replay", help="score a stored run again without asking")
  args = ap.parse_args()
  args.tickers = [t.upper() for t in args.tickers]
  if args.replay:
    args.replay = str(
      (HERE / args.replay) if not Path(args.replay).exists() else args.replay
    )
  stamp = f"{datetime.now():%Y%m%d-%H%M%S}-{args.target}"
  stamp += "-labels" if args.labels_only else ""
  stamp += "-replay" if args.replay else ""
  out = HERE / "runs" / "decision_model" / stamp
  out.mkdir(parents=True, exist_ok=True)
  results = run(args, out)
  (out / "results.json").write_text(json.dumps(results, indent=1))
  text = report(results, through=args.target == "style")
  (out / "report.md").write_text(text)
  print(text)
  print(f"\nWritten to {out}")


if __name__ == "__main__":
  main()
