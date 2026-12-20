"""Ask a decision model about the lines a filer style leaves on an "other" row.

For each report in the staged filer corpus, each statement and each total with
lines left on its other row, one request: which of the rows under that total
holds each line, if any does. Every answer is written, firm or not, one JSON
line per report, so the thresholds can be changed without asking again:

    {"rep": 12, "style": "CorporateFiler", "model": "...", "question_version": "1",
     "lines": [{"statement": "cashflow", "total": "rs-gaap:...", "line": "...",
                "choice": "rs-gaap:...", "probability": 0.93, "fits": 0.88}]}

A run can be stopped and started again: reports already in the file are
skipped. The answers are candidates. ``score_filer_styles --answers`` shows
what the firm ones change, and ``place`` applies them only where they are
handed to it.

Needs ``DECISION_MODEL_API_KEY``. Usage:

    uv run python -m robosystems.taxonomy.scripts.ask_leftover_lines \\
        data/filer-corpus.duckdb data/leftover-answers.jsonl
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import re
from collections.abc import Iterable, Iterator
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import httpx

from robosystems.config import env
from robosystems.operations.standardization.decision_model import ask
from robosystems.operations.standardization.leftover import leftovers
from robosystems.operations.standardization.place import place
from robosystems.operations.standardization.questions import (
  QUESTION_VERSION,
  build_questions,
  build_state,
  read_answers,
)
from robosystems.operations.standardization.shape import shape_of
from robosystems.operations.standardization.styles import Style, read_style
from robosystems.operations.standardization.types import Answer, ReportLine
from robosystems.taxonomy.scripts.generate_filer_styles import Corpus

STATEMENTS = ("income", "balance", "cashflow")
SHAPES = {
  "CorporateFiler": "corporate",
  "BankFiler": "bank",
  "InsurerFiler": "insurer",
  "ReitFiler": "reit",
}


def spoken(lines: Iterable[ReportLine]) -> list[ReportLine]:
  """The lines with a label a reader could answer about. The staged corpus
  carries no labels of a filer's own, so a line's label there is its element
  name; the name in words is the nearest thing to what the filer wrote."""
  return [
    dataclasses.replace(
      line,
      label=re.sub(r"(?<=[a-z0-9])(?=[A-Z])", " ", line.name.rsplit(":", 1)[-1]),
    )
    if line.label == line.name.rsplit(":", 1)[-1]
    else line
    for line in lines
  ]


def read(path: Path, style: str | None = None) -> Iterator[dict[str, Any]]:
  """The records a run wrote, for one style or all of them."""
  if not path.exists():
    return
  with path.open() as handle:
    for row in handle:
      record = json.loads(row)
      if style is None or record["style"] == style:
        yield record


def answers_of(record: dict[str, Any]) -> dict[str, dict[str, Answer]]:
  """statement -> line -> the answer, from one record."""
  out: dict[str, dict[str, Answer]] = {}
  for item in record["lines"]:
    out.setdefault(item["statement"], {})[item["line"]] = Answer(
      choice=item["choice"], probability=item["probability"], fits=item["fits"]
    )
  return out


def ask_report(
  client: httpx.Client, rep: int, lines: list[ReportLine], style: Style
) -> dict[str, Any]:
  asked_lines: list[dict[str, Any]] = []
  tokens = requests = 0
  model = env.DECISION_MODEL_ID
  for statement in STATEMENTS:
    stated = spoken(line for line in lines if line.statement == statement)
    if not stated or not style.rows.get(statement):
      continue
    for left in leftovers(stated, place(stated, style), style):
      asked = ask(
        client,
        env.DECISION_MODEL_ENDPOINT,
        env.DECISION_MODEL_ID,
        build_state(f"filer {rep}", stated, left.target),
        build_questions(stated, left.target, left.indices, defined=False),
      )
      tokens += asked.input_tokens
      requests += asked.requests
      model = asked.model or model
      # Read by place in the statement: only the lines asked about came back.
      answered = read_answers(
        [stated[i] for i in left.indices],
        left.target,
        {
          f"{kind}_{n}": asked.answers[f"{kind}_{i}"]
          for n, i in enumerate(left.indices)
          for kind in ("line", "fits")
        },
      )
      asked_lines.extend(
        {
          "statement": statement,
          "total": left.total,
          "line": name,
          "choice": answer.choice,
          "probability": round(answer.probability, 4),
          "fits": round(answer.fits, 4),
        }
        for name, answer in answered.items()
      )
  return {
    "rep": rep,
    "style": style.name,
    "model": model,
    "question_version": QUESTION_VERSION,
    "input_tokens": tokens,
    "requests": requests,
    "lines": asked_lines,
  }


def main() -> None:
  parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n", 1)[0])
  parser.add_argument("corpus", type=Path, help="the file stage_filer_corpus wrote")
  parser.add_argument("out", type=Path, help="the answers, one JSON line a report")
  parser.add_argument("--style", default="CorporateFiler", choices=sorted(SHAPES))
  parser.add_argument("--every", type=int, default=1, help="ask every nth report")
  parser.add_argument("--workers", type=int, default=6)
  args = parser.parse_args()
  if not env.DECISION_MODEL_API_KEY:
    raise SystemExit("DECISION_MODEL_API_KEY is not set")
  style = read_style(args.style)
  done = {record["rep"] for record in read(args.out, args.style)}
  reports = [
    (rep, lines)
    for rep, lines in Corpus(args.corpus).reports()
    if shape_of(lines) == SHAPES[args.style]
  ][:: args.every]
  todo = [(rep, lines) for rep, lines in reports if rep not in done]
  print(f"{len(reports)} reports, {len(done)} already asked, {len(todo)} to ask")
  written = failed = tokens = 0
  headers = {"Authorization": f"Bearer {env.DECISION_MODEL_API_KEY}"}
  with (
    httpx.Client(headers=headers, timeout=300) as client,
    ThreadPoolExecutor(args.workers) as pool,
    args.out.open("a") as out,
  ):
    asked = {
      pool.submit(ask_report, client, rep, lines, style): rep for rep, lines in todo
    }
    for future in as_completed(asked):
      try:
        record = future.result()
      except Exception as error:  # one report failing does not stop the run
        failed += 1
        print(f"report {asked[future]} failed: {type(error).__name__}: {error}"[:300])
        continue
      out.write(json.dumps(record) + "\n")
      out.flush()
      written += 1
      tokens += record["input_tokens"]
      if written % 200 == 0:
        print(f"{written}/{len(todo)} reports, {tokens:,} input tokens")
  print(f"{written} reports written, {failed} failed, {tokens:,} input tokens")


if __name__ == "__main__":
  main()
