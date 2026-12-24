#!/usr/bin/env python3
"""A PDF from the internet, carried into a fund's own framework.

The work an analyst outside a company does with its annual report, end to end
and through public operations only:

1. **Fetch** the PDF from its public address.
2. **Keep it** in the fund's graph as a document, so a value can be shown on
   its page later.
3. **Read** its primary statements as printed: every line in the document's
   own wording, every value boxed on its page. No judgement about what a line
   means is made here.
4. **Load** that as the company's report (`ingest-report`); the platform
   checks that every total foots before anything is written.
5. **Map** the company's lines into the fund's framework (`set-report-mapping`)
   and **standardize** (`standardize-report`): the framework's totals and
   ratios are computed, and every total is tied back to the one the company
   printed.
6. **Adjust** (`adjust-report`): a proposed adjustment on one framework line,
   and the ratios a second time over the adjusted view. What was reported is
   never changed.
7. **Trace**: one graph query walks a ratio back to the printed numbers and
   the page each sits on.

Two ways to do the reading and the mapping, same pipeline after them:

- **The default** replays a committed reading of one document (Nestlé's 2024
  consolidated financial statements) and a committed mapping. Free, about a
  minute, the same result every run, and it ends in hard checks.
- **`--ai <url>`** has a model read any born-digital PDF, draft the mapping
  against the framework's own definitions, and propose adjustments. It costs
  model tokens, takes minutes, and what it produces is a draft for a person
  to review: every check can pass on a wrong mapping.

The framework is a stand-in (`benchmarks/investor/framework.json`): a small
template of the kind a firm brings as its own.

Prerequisites:
    just start        # local stack
    just demo-user    # credentials in .local/config.json

Usage:
    just demo-standardization                    # the committed reading
    just demo-standardization --ai <pdf-url>     # a model reads the PDF (ANTHROPIC_API_KEY)
    just demo-standardization --new-graph        # start from an empty fund graph
    just demo-standardization --handoff          # record no adjustment; write prompts for the analyst
    just demo-standardization --skip-graph       # no materialization, no trace
    just demo-standardization --explain          # say what each step does and why
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import textwrap
import time
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

import httpx
from robosystems_client.clients.graph_client import MaterializationOptions

from benchmarks.investor.fixture import SKILL_TITLE, framework_block, skill_text

from . import reader
from .client import Api, ApiError
from .reading import (
  Built,
  Reading,
  build_report,
  latest,
  locate_in,
  render_pages,
  report_id,
)

HERE = Path(__file__).parent
WORK = HERE.parents[1] / ".local" / "standardization_demo"
SHIPPED = HERE / "readings" / "nestle_2024.json"
MAX_PDF_BYTES = 30 * 1024 * 1024
TRACED = "NetDebtToEBITDA"
ILLUSTRATION = "An illustration recorded by the example, not an analyst's view."

TRAIL_CYPHER = """
MATCH (ratio:Fact)-[:FACT_HAS_ELEMENT]->(e:Element)
WHERE e.qname = $qname AND abs(ratio.numeric_value - $value) < 0.000000001
MATCH (ratio)-[:FACT_DERIVED_FROM_FACT*1..8]->(read:Fact)
      -[at:FACT_READ_FROM_DOCUMENT]->(doc:SourceDocument)
MATCH (read)-[:FACT_HAS_ELEMENT]->(line:Element)
RETURN DISTINCT line.name AS line, read.numeric_value AS value,
       at.page AS page, at.x0 AS x0, at.y0 AS y0, at.x1 AS x1, at.y1 AS y1,
       doc.uri AS document
ORDER BY page, y0
"""


class Narrator:
  """Says what is happening as it happens, at a pace a room can follow.

  A run prints its results only. With `explain` it also says what each step
  does and why, and shows the details behind each result."""

  def __init__(self, pace: float, explain: bool = False) -> None:
    self.pace = pace
    self.explain = explain

  def step(self, number: int, title: str) -> None:
    print(f"\n[{number}/8] {title}")
    print("-" * 78)
    time.sleep(self.pace)

  def say(self, text: str) -> None:
    """A sentence about what is being done, and why. Printed with `explain`."""
    if not self.explain:
      return
    for line in textwrap.wrap(text, 72):
      print(f"  {line}")
    time.sleep(self.pace)

  def show(self, text: str = "") -> None:
    """A line of what came back."""
    print(f"      {text}")
    time.sleep(self.pace / 5)

  def detail(self, text: str = "") -> None:
    """A line behind a result. Printed with `explain`."""
    if self.explain:
      self.show(text)


def _money(value: float | None, scale: float) -> str:
  return f"{'n/a':>12}" if value is None else f"{value / scale:>12,.0f}"


def _metric(value: float | None, kind: str | None, scale: float) -> str:
  """A measure in its own form: a share as a percentage, a multiple with an
  x, an amount in the units the page prints."""
  if value is None:
    return f"{'n/a':>12}"
  if kind == "percent":
    return f"{value * 100:>11.1f}%"
  if kind == "multiple":
    return f"{value:>11.2f}x"
  return _money(value, scale)


# ---------------------------------------------------------------------------
# The document
# ---------------------------------------------------------------------------


def fetch(url: str) -> tuple[Path, str]:
  """The PDF at a public address, kept under `.local/`. Returns its path and
  SHA-256. The address is the caller's; the platform never fetches it."""
  name = Path(unquote(urlparse(url).path)).name or "document.pdf"
  if not name.lower().endswith(".pdf"):
    name += ".pdf"
  folder = WORK / hashlib.sha256(url.encode()).hexdigest()[:12]
  folder.mkdir(parents=True, exist_ok=True)
  path = folder / name
  if not path.is_file():
    data = bytearray()
    with httpx.stream(
      "GET",
      url,
      follow_redirects=True,
      timeout=120,
      headers={"User-Agent": "Mozilla/5.0 (compatible; standardization-demo)"},
    ) as response:
      response.raise_for_status()
      for chunk in response.iter_bytes():
        data += chunk
        if len(data) > MAX_PDF_BYTES:
          raise SystemExit(f"{url} is larger than {MAX_PDF_BYTES // 2**20} MB")
    # Written beside the file and renamed, so a run cut short leaves no
    # half-written copy for the next one to take as whole.
    partial = path.with_suffix(".part")
    partial.write_bytes(data)
    partial.replace(path)
  # The kept copy is checked on every run, not only when it was fetched.
  if not path.read_bytes().startswith(b"%PDF"):
    raise SystemExit(f"{path} is not a PDF: delete it to fetch {url} again")
  return path, hashlib.sha256(path.read_bytes()).hexdigest()


# ---------------------------------------------------------------------------
# The steps
# ---------------------------------------------------------------------------


def load_report(
  api: Api, graph: str, reading: Reading, built: Built, n: Narrator
) -> dict[str, Any]:
  entity = api.issuer(graph, reading.company)
  if entity is None:
    body: dict[str, Any] = {"name": reading.company}
    if reading.lei:
      body["lei"] = reading.lei
    entity = api.run(api.investor.create_issuer, graph, body)["id"]
    n.detail(f"issuer created: {reading.company} ({entity})")
  else:
    n.detail(f"issuer already there: {reading.company} ({entity})")
  return api.run(
    api.investor.ingest_report,
    graph,
    {
      "entity_id": entity,
      "holon": built.holon,
      "require_source": True,
      # A total the document itself rounds away from its lines is recorded on
      # the report as a difference; the report still loads, unchanged.
      "record_footing_differences": True,
    },
  )


def load_framework(
  api: Api, graph: str, block: dict[str, Any], n: Narrator
) -> tuple[str, str]:
  taxonomy = api.framework(graph, block["name"])
  lines = sum(1 for e in block["elements"] if (e.get("metadata") or {}).get("kind"))
  if taxonomy is None:
    taxonomy = api.run(api.ledger.create_taxonomy_block, graph, block)["id"]
    n.show(f"loaded: {block['name']}, {lines} lines, totals and ratios")
  else:
    n.show(f"already loaded: {block['name']}, {lines} lines, totals and ratios")
  return taxonomy, block["standard"]


def set_mapping(
  api: Api, graph: str, entity: str, taxonomy: str, mapping: dict[str, Any]
) -> dict[str, Any]:
  return api.run(
    api.investor.set_report_mapping,
    graph,
    {
      "entity_id": entity,
      "target_taxonomy_id": taxonomy,
      "rules": mapping["rules"],
      "ties": mapping.get("ties", []),
      "suggested_by": "ai",
    },
  )


def standardize(
  api: Api, graph: str, report: str, mapping_id: str, *, dry_run: bool
) -> dict[str, Any]:
  return api.run(
    api.investor.standardize_report,
    graph,
    {
      "report_id": report,
      "mapping_id": mapping_id,
      "all_periods": True,
      "dry_run": dry_run,
    },
  )


def failing(result: dict[str, Any]) -> list[str]:
  """What stops a standardization being stored, as lines a person or a model
  can act on."""
  out = [f"{c['check']}: {c['detail']}" for c in result["checks"] if not c["ok"]]
  out += [f"problem: {p}" for p in result.get("problems", [])]
  return out


def adjust(
  api: Api, graph: str, report: str, proposals: list[dict[str, Any]], n: Narrator
) -> dict[str, Any]:
  """Record each proposal that is not standing yet. Each is marked as an
  assistant's and left unaccepted: acceptance is a person's."""
  standing = api.run(api.investor.adjust_report, graph, {"report_id": report})
  live = {
    (a["element"], a["category"]): a
    for a in standing["adjustments"]
    if not a.get("superseded_by") and not a.get("withdrawn_at")
  }
  for proposal in proposals:
    held = live.get((proposal["element"], proposal.get("category")))
    if held and (held["amount"], held["reason"]) == (
      float(proposal["amount"]),
      proposal["reason"],
    ):
      continue
    try:
      standing = api.run(
        api.investor.adjust_report,
        graph,
        {
          "report_id": report,
          **proposal,
          "suggested_by": "ai",
          **({"supersedes": held["id"]} if held else {}),
        },
      )
    except ApiError as exc:
      n.show(f"not recorded ({proposal['element']}): {str(exc)[:200]}")
  return standing


def trace(
  api: Api, graph: str, qname: str, value: float, n: Narrator
) -> list[dict[str, Any]]:
  """Materialize the graph, then walk the ratio (found by its element and its
  value) down to the facts that were read from a page."""
  result = api.graphs.materialize(
    graph, MaterializationOptions(force=True, rebuild=True)
  )
  if not result.success:
    n.show(f"FAIL  materialization: {result.error or result.message}")
    return []
  n.detail(f"materialized: {result.total_rows:,} rows in the graph")
  rows = api.query.query(graph, TRAIL_CYPHER, {"qname": qname, "value": value})
  return rows.data or []


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main() -> int:
  parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
  parser.add_argument(
    "--ai", metavar="URL", help="a model reads this PDF and drafts the mapping"
  )
  parser.add_argument("--model", default="claude-opus-5-5", help="the model for --ai")
  parser.add_argument(
    "--pages", help="with --ai: the statement pages, e.g. 6,8-10 (found if omitted)"
  )
  parser.add_argument(
    "--new-graph", action="store_true", help="a new, empty fund graph"
  )
  parser.add_argument(
    "--reading",
    metavar="FILE",
    help="with --ai: a reading.json an earlier run saved, in place of reading again",
  )
  parser.add_argument(
    "--handoff",
    action="store_true",
    help=(
      "stop before adjustments: record none, and write prompts for an analyst "
      "to review the standardization and adjust it in a chat over MCP"
    ),
  )
  parser.add_argument(
    "--skip-graph", action="store_true", help="no materialization and no trace"
  )
  parser.add_argument(
    "--pace",
    type=float,
    default=0.6,
    help="seconds to hold on each step (0 for none)",
  )
  parser.add_argument(
    "--explain",
    action="store_true",
    help="say what each step does and why, and show the details behind it",
  )
  args = parser.parse_args()
  n = Narrator(max(args.pace, 0), args.explain)

  shipped: dict[str, Any] | None = None
  usage: reader.Usage | None = None
  if args.ai:
    url = args.ai
    usage = reader.Usage(args.model)
  else:
    committed: dict[str, Any] = json.loads(SHIPPED.read_text(encoding="utf-8"))
    shipped, url = committed, committed["document"]["url"]
  checks: list[tuple[str, bool]] = []

  print("=" * 78)
  print("  From a PDF on the internet to a fund's own framework")
  print("=" * 78)
  n.say(
    "An analyst outside a company gets its annual report as a PDF. This run "
    "does what they would do with it: read the statements, put them in the "
    "fund's own framework, adjust them, and keep every number tied to the "
    "page it was printed on."
  )

  # 1 ----------------------------------------------------------------------
  n.step(1, "The fund's graph")
  api = Api()
  graph, created = api.fund_graph(new=args.new_graph)
  n.say(
    "The fund had no graph, so one is created now: the investor extension "
    "alone, with no ledger and no portfolio in it."
    if created
    else "The fund already has a graph from an earlier run; it is used again."
  )
  n.show(f"graph {graph}")

  # 2 ----------------------------------------------------------------------
  n.step(2, "Fetch the document")
  n.say(
    "The PDF is fetched from the company's own website. The platform never "
    "fetches an address it is given; the caller brings the file."
  )
  n.show(url)
  pdf, digest = fetch(url)
  n.detail(f"{pdf.stat().st_size:,} bytes, sha256 {digest[:16]}…")
  if shipped and digest != shipped["document"]["sha256"]:
    n.show("NOTE: this file is not the one the committed reading was made from.")
    n.show("A value that moved will fail to be found on its page.")

  # 3 ----------------------------------------------------------------------
  n.step(3, "Keep the PDF in the graph")
  n.say(
    "The file is stored in the fund's graph as a document, unchanged. That "
    "copy is what lets a number be shown on its page later, in the app."
  )
  document = api.stored_document(graph, pdf.name)
  if document:
    n.show(f"already stored: {pdf.name}")
  else:
    title = shipped["document"]["title"] if shipped else pdf.stem
    document = api.store_document(graph, pdf, pdf.name, title)
    n.show(f"stored: {pdf.name}")

  # 4 ----------------------------------------------------------------------
  n.step(4, "Read the statements as printed")
  n.say(
    "Each line of the three primary statements is taken in the document's "
    "own wording, under a name in the document's own namespace. Nothing is "
    "interpreted yet: deciding what a line means is the mapping, later."
  )
  if shipped is not None:
    n.say(
      "This reading was made once by a person with an assistant and is "
      "committed with the example, so the run is the same every time."
    )
    reading = Reading.model_validate(shipped["reading"])
    built = build_report(reading, locate_in(pdf), url, report_id(reading))
  else:
    assert usage is not None
    if args.reading:
      n.show("using the reading an earlier run saved")
      reading = Reading.model_validate_json(Path(args.reading).read_text("utf-8"))
      built = build_report(reading, locate_in(pdf), url, report_id(reading))
    else:
      n.show(f"{args.model} is reading the pages: this takes a few minutes")
      pages = _page_list(args.pages) if args.pages else None
      reading, built = reader.read_document(pdf, url, usage, pages=pages, say=n.show)
  n.say(
    "A program then looks for every value on its page, in the PDF's own text, "
    "and draws a box around it. The reader never supplies coordinates."
  )
  for statement in reading.statements:
    for page in statement.pages:
      values = sum(1 for line in page.lines for v in line.values if v is not None)
      n.show(f"page {page.page:>3}  {statement.name:<40} {values:>4} values")
  n.show(
    f"{built.facts} values read, {built.boxed} boxed on their page, "
    f"{built.calculations_checked} totals checked"
  )
  if built.rounded:
    n.show(
      f"{built.rounded} totals off by the document's own rounding, kept as printed"
    )
  for problem in built.problems + built.not_boxed:
    n.show(f"PROBLEM {problem[:150]}")
  checks.append(("no printed total is off by more than rounding", not built.problems))
  checks.append(("every value is boxed on its page", built.boxed == built.facts))
  out = pdf.parent
  (out / "as-reported.holon.jsonld").write_text(built.holon, encoding="utf-8")
  (out / "reading.json").write_text(reading.model_dump_json(indent=1), encoding="utf-8")
  images = render_pages(pdf, built, out / "pages")
  if images:
    n.detail(f"pages with the boxes drawn: {images[0].parent}")
  if built.problems:
    return _finish(checks, usage, args.explain)

  # 5 ----------------------------------------------------------------------
  n.step(5, "Load it as the company's report")
  n.say(
    "The company becomes an issuer in the fund's graph and the reading is "
    "loaded as its report. The platform checks it again before writing "
    "anything: a report with a total that does not foot is refused whole."
  )
  try:
    received = load_report(api, graph, reading, built, n)
  except ApiError as exc:
    n.show(f"REFUSED {exc}")
    checks.append(("the report loads", False))
    return _finish(checks, usage, args.explain)
  report, entity = received["report_id"], received["entity_id"]
  n.show(
    f"{reading.company}: {received['fact_count']} facts, "
    f"{received['section_count']} statements"
  )
  differences = received.get("totals_failed") or received.get("footing_differences")
  if differences:
    n.detail(f"{len(differences)} totals recorded as differing from their lines")
  if received.get("replaced_report_ids"):
    n.show("it replaces the report loaded by the last run")
  checks.append(("the report loads", True))

  # 6 ----------------------------------------------------------------------
  n.step(6, "The fund's framework, a mapping, and the standardized report")
  n.say(
    "Two companies' reports do not line up, so the fund compares them in a "
    "framework of its own. The framework is data the fund loads, not code: "
    "this one is a small stand-in for a firm's own template."
  )
  block = framework_block()
  taxonomy, prefix = load_framework(api, graph, block, n)
  names = {e["qname"]: e["name"] for e in block["elements"]}
  kinds = {e["qname"]: e.get("item_type") for e in block["elements"]}
  labels = {
    f"{reading.prefix}:{line.element}": line.label
    for statement in reading.statements
    for page in statement.pages
    for line in page.lines
  }
  n.say(
    "The mapping says which of the company's lines make each framework line, "
    "and with what sign. It is the one place a judgement is made, so it is "
    "stored as a draft until a person reviews it."
  )
  n.say(
    "The fund's own rules for this work are a document in its graph: how a "
    "line is placed, what is never moved, what each framework line means. "
    "Whoever does the mapping reads the graph's copy, a model here or an "
    "analyst's chat later, so correcting the document corrects the next run."
  )
  _, rules, stored_rules = api.rules_document(graph, SKILL_TITLE, skill_text())
  n.detail(
    f'{"stored" if stored_rules else "read from the graph"}: "{SKILL_TITLE}" '
    f"({len(rules.split()):,} words)"
  )
  history: list[str] = []
  memories: list[str] = []
  if shipped:
    mapping = shipped["mapping"]
    mapped = set_mapping(api, graph, entity, taxonomy, mapping)
    preview = standardize(api, graph, report, mapped["mapping_id"], dry_run=True)
  else:
    assert usage is not None
    memories = api.recall(graph, f"{reading.company} {block['name']} mapping")
    n.detail(
      f"{len(memories)} memories recalled about {reading.company}"
      if memories
      else f"nothing remembered about {reading.company} yet"
    )
    n.say("The model drafts the mapping from the rules and what was recalled.")
    mapped, preview, history = reader.map_report(
      reading,
      usage,
      rules=rules,
      memories=memories,
      set_mapping=lambda m: set_mapping(api, graph, entity, taxonomy, m),
      dry_run=lambda mid: standardize(api, graph, report, mid, dry_run=True),
      failing=failing,
      say=n.show,
    )
    mapping = api.run(
      api.investor.preview_report_mapping, graph, {"mapping_id": mapped["mapping_id"]}
    )
  n.show(
    f"mapping version {mapped['version']}, {mapped['status']}: {mapped['rule_count']} rules"
  )
  several = [r for r in mapping["rules"] if len(r.get("terms") or []) > 1][:3]
  for rule in several:
    n.detail(f"{names.get(rule['target'], rule['target'])} =")
    for term in rule["terms"]:
      sign = "+" if term["weight"] > 0 else "-"
      n.detail(f"    {sign} {labels.get(term['element'], term['element'])}")
  n.say(
    "Before anything is stored the platform runs the mapping dry: no reported "
    "line may be counted twice, the framework must foot, and every total it "
    "computes must equal the total the company printed."
  )
  held, total = preview["checks_held"], len(preview["checks"])
  n.show(f"{held} of {total} checks hold")
  for line in failing(preview):
    n.show(f"NOT HELD {line[:150]}")
  checks.append(("every standardization check holds", held == total))
  if failing(preview):
    return _finish(checks, usage, args.explain)
  stored = standardize(api, graph, report, mapped["mapping_id"], dry_run=False)
  standardized = stored["report_id"]
  n.say(
    "It holds, so the standardized report is stored: a second report on the "
    "company, in the framework's names, with the framework's totals and "
    "ratios computed for every year the document states."
  )
  scale, currency = reading.scale, reading.currency
  n.show(
    f"standardized, year to {stored['period_end']}"
    + (f", {currency} millions" if scale == 1e6 else "")
  )
  for line in stored["lines"]:
    if line["kind"] == "total":
      n.detail(
        f"{(line['name'] or line['element'])[:52]:<54}{_money(line['value'], scale)}"
      )
  for metric in stored["metrics"]:
    n.show(
      f"{(metric['name'] or metric['element'])[:52]:<54}"
      f"{_metric(metric['value'], kinds.get(metric['element']), scale)}"
    )
  for skipped in stored.get("metrics_skipped", []):
    n.show(f"not available: {skipped.get('element_qname')} ({skipped['reason']})")
  for earlier in stored.get("periods", []):
    n.show(
      f"year to {earlier['period_end']} as well: "
      f"{earlier['checks_held']} of {len(earlier['checks'])} checks hold"
    )

  # 7 ----------------------------------------------------------------------
  if shipped is not None:
    proposals = [dict(p) for p in shipped["adjustments"]]
  else:
    assert usage is not None
    proposals = []
  if args.handoff:
    n.step(7, "Adjustments are left for the analyst")
    n.say(
      "The first pass ends here. The reading and the mapping are drafts, and "
      "an adjustment is a judgement, so the run records none: the analyst "
      "reads the standardization, corrects it where needed, and adjusts it "
      "in a chat."
    )
    if usage is not None:
      n.say(
        "The model lists what it would look at, from the face of the "
        "statements. Nothing is recorded."
      )
      proposals = reader.propose_adjustments(reading, stored, usage)
    n.show("none recorded" + (": places to look first" if proposals else ""))
    for proposal in proposals:
      n.show(
        f"{names.get(proposal['element'], proposal['element'])}: "
        f"{proposal['amount'] / scale:+,.0f}  [{proposal['category']}]"
      )
      for line in textwrap.wrap(proposal["reason"], 66):
        n.detail(f"    {line}")
    adjusted = adjust(api, graph, standardized, [], n)
  else:
    n.step(7, "An adjustment, and the ratios a second time")
    n.say(
      "Reported figures are rarely what an analyst compares on. An adjustment "
      "adds an amount to one framework line, with a reason. What the company "
      "reported is never changed: reported and adjusted are kept side by side."
    )
    if shipped is not None:
      n.say(
        "This one is proposed by the example. It is stored as an assistant's "
        "proposal and stays unaccepted until a person says so."
      )
      for proposal in proposals:
        proposal["reason"] = f"{proposal['reason']} {ILLUSTRATION}"
    else:
      assert usage is not None
      n.say("The model proposes them, from what the face of the statements prints.")
      proposals = reader.propose_adjustments(reading, stored, usage)
    adjusted = adjust(api, graph, standardized, proposals, n)
  live = [
    a
    for a in adjusted["adjustments"]
    if not a.get("superseded_by") and not a.get("withdrawn_at")
  ]
  if live and args.handoff:
    n.show("already on this report:")
  for entry in live:
    state = "accepted" if entry.get("accepted_by") else "proposed, not accepted"
    n.show(
      f"{names.get(entry['element'], entry['element'])}: "
      f"{entry['amount'] / scale:+,.0f}  [{entry.get('category')}]  {state}"
    )
    for line in textwrap.wrap(entry.get("reason") or "", 66):
      n.detail(f"    {line}")
  if live:
    n.show(f"{'':<40}{'reported':>12}{'adjusted':>12}")
  for metric in adjusted["metrics"] if live else []:
    if (
      metric["reported"] is None or abs(metric["adjusted"] - metric["reported"]) < 1e-9
    ):
      continue
    kind = kinds.get(metric["element"])
    n.show(
      f"{(metric['name'] or metric['element'])[:38]:<40}"
      f"{_metric(metric['reported'], kind, scale)}"
      f"{_metric(metric['adjusted'], kind, scale)}"
    )
  if shipped is not None and not args.handoff:
    checks.append(("the adjustment is recorded", bool(live)))
    checks.append(
      ("it is a proposal, not accepted", all(not a.get("accepted_by") for a in live))
    )

  # 8 ----------------------------------------------------------------------
  qname = f"{prefix}:{TRACED}"
  n.step(8, f"Trace {names.get(qname, TRACED)} back to the page")
  ratio = next((m["value"] for m in stored["metrics"] if m["element"] == qname), None)
  if args.skip_graph:
    n.show("skipped (--skip-graph)")
  else:
    n.say(
      "The reports are materialized into the fund's graph, where every value "
      "points at what it was made from. One query walks the ratio down "
      "through the framework's lines to the numbers the company printed."
    )
    rows = trace(api, graph, qname, ratio or 0.0, n)
    if ratio is None:
      n.show(f"{qname} was not computed for this report")
    else:
      n.show(f"{ratio:.2f}x rests on {len(rows)} printed numbers:")
      for row in rows:
        n.show(
          f"page {row['page']:>3}  {str(row['line'])[:46]:<48}"
          f"{_money(row['value'], scale)}"
        )
      checks.append(("the ratio traces to printed numbers", bool(rows)))
      checks.append(
        (
          "every traced number has a box on its page",
          all(r["x0"] is not None for r in rows),
        )
      )

  if shipped:
    reported = {m["element"]: m["value"] for m in stored["metrics"]}
    after = {m["element"]: m["adjusted"] for m in adjusted["metrics"]}
    for key, want in shipped.get("expect", {}).get("reported", {}).items():
      got = reported.get(key)
      checks.append((f"{key} is {want}", got is not None and abs(got - want) < 5e-5))
    wanted = {} if args.handoff else shipped.get("expect", {}).get("adjusted", {})
    for key, want in wanted.items():
      got = after.get(key)
      checks.append(
        (f"{key} adjusted is {want}", got is not None and abs(got - want) < 5e-5)
      )

  if usage is not None:
    print("\n" + "=" * 78)
    print("  What the run leaves for the next one")
    print("=" * 78)
    n.say(
      "The model looks back over its own drafts and writes down what it "
      "learned about this company. Each note goes into the graph's memory, "
      "marked as an unreviewed first pass, where the next run and an "
      "analyst's chat will find it."
    )
    learned = reader.reflect(
      reading, block["name"], mapping, history, built, usage, memories
    )
    for text in learned:
      # A memory recalled into the prompt carries the mark already; a model
      # that copies it must not get it twice.
      text = text.split("(Unreviewed first pass")[0].strip()
      api.remember(
        graph,
        f"{text} (Unreviewed first pass, {latest(reading).year} report.)",
        ["standardization", "unreviewed", reading.prefix],
      )
      for n_line, line in enumerate(textwrap.wrap(text, 68)):
        n.detail(f"{'- ' if n_line == 0 else '  '}{line}")
    n.show(
      f"{len(learned)} notes on {reading.company} saved to memory, unreviewed"
      if learned
      else "nothing new: what it would say is already remembered"
    )

  if args.handoff:
    prompts = _handoff_prompts(reading, proposals, names)
  else:
    prompts = _prompts(reading, graph, shipped is not None)
  (out / "prompts.md").write_text(prompts, encoding="utf-8")
  print("\n" + "=" * 78)
  print(
    "  Next: the analyst, in the app and a chat"
    if args.handoff
    else "  Next: the app, then a chat"
  )
  print("=" * 78)
  n.say(
    "In roboinvestor-app, the Reports page opens the company's report: click a "
    "value to see it boxed on its page. The Comparison page shows the "
    "framework, the mapping and the trail."
  )
  if args.explain:
    n.say("Prompts to paste into a chat connected to the graph over MCP:")
    print()
    print(textwrap.indent(prompts, "    "))
  print(f"  Prompts: {out / 'prompts.md'}")
  print(f"  Graph:   {graph}")
  if args.explain:
    print(f"  Reports: received {report}, standardized {standardized}")
  return _finish(checks, usage, args.explain)


def _page_list(text: str) -> list[int]:
  pages: list[int] = []
  for part in text.split(","):
    first, _, last = part.partition("-")
    pages += list(range(int(first), int(last or first) + 1))
  return pages


def _prompts(reading: Reading, graph: str, shipped: bool) -> str:
  """Prompts for a chat connected to the graph over MCP: questions, an
  analyst accepting the proposal, and an analyst's own adjustment."""
  company = reading.company
  year = latest(reading).year
  own = (
    "Record an adjustment of my own on the same report: remove other "
    f"operating expenses of {reading.currency} 383 million from other operating "
    'items, category "other operating", because I treat them as outside '
    "ongoing operations. Then show net debt / EBITDA reported and adjusted."
    if shipped
    else "Record an adjustment of my own on the same report: <the line, the "
    "amount and why>. Then show net debt / EBITDA reported and adjusted."
  )
  return "\n".join(
    [
      f"1. On graph {graph}: what is {company}'s net debt / EBITDA for {year}, "
      "and which printed numbers does it rest on? Give the page of each.",
      "",
      f"2. Show me the adjustments proposed on {company}'s standardized {year} "
      "report, with reported and adjusted ratios side by side.",
      "",
      "3. I have read the proposed adjustment and I accept it. Record my acceptance.",
      "",
      f"4. {own}",
      "",
    ]
  )


def _handoff_prompts(
  reading: Reading,
  candidates: list[dict[str, Any]],
  names: dict[str, str],
) -> str:
  """Prompts for the analyst who takes over after the first pass: read the
  standardization, correct it, mark it reviewed, then adjust. They name no
  graph id: an analyst would not know it, and a chat can list its graphs."""
  company = reading.company
  year = latest(reading).year
  unit = _unit_words(reading)
  out = [
    f"1. Use the RoboSystems graph. Show me {company}'s mapping into the "
    f"framework, rule by rule with the {year} values, and the checks its "
    "standardized report held. Point out any rule that rests on a judgement.",
    "",
    "2. Change the mapping: <the framework line, and which reported lines "
    "should make it>. Run it dry and show me the checks before storing "
    "anything.",
    "",
    "3. I have read the mapping and it is right. Mark it reviewed.",
    "",
    f"4. Record what my review changed. For each point that is true of {company}, "
    "a memory naming the company and the framework. For anything that would "
    f'hold for every company, an edit to the document "{SKILL_TITLE}". Where '
    "I changed nothing, record nothing.",
    "",
  ]
  number = 5
  for candidate in candidates:
    label = names.get(candidate["element"], candidate["element"])
    amount = candidate["amount"] / reading.scale
    verb = "add" if amount >= 0 else "subtract"
    out += [
      f"{number}. Record an adjustment on {company}'s standardized {year} report:",
      "",
      f"- Line: {label} ({candidate['element']})",
      f"- Amount: {verb} {reading.currency} {abs(amount):,.0f}{unit}",
      f"- Category: {candidate['category']}",
      f"- Reason: {candidate['reason']}",
      "",
      "Then show net debt / EBITDA reported and adjusted.",
      "",
    ]
    number += 1
  out += [
    f"{number}. Record an adjustment on the same report: <the framework line, "
    "the amount, and why, with the page it is printed on>. Then show net debt "
    "/ EBITDA reported and adjusted.",
    "",
    f"{number + 1}. What is {company}'s net debt / EBITDA for {year}, reported "
    "and adjusted, and which printed numbers does the reported one rest on? "
    "Give the page of each.",
    "",
  ]
  return "\n".join(out)


def _unit_words(reading: Reading) -> str:
  """The page's unit in words, to follow an amount: ` million`."""
  words = {1.0: "", 1e3: " thousand", 1e6: " million", 1e9: " billion"}
  return words.get(reading.scale, f" x {reading.scale:g}")


def _finish(checks: list[tuple[str, bool]], usage: Any, explain: bool) -> int:
  """The run's own checks: a count and whatever failed, or each by name."""
  print("\n" + "=" * 78)
  for name, ok in checks:
    if explain or not ok:
      print(f"  {'PASS' if ok else 'FAIL'}  {name}")
  print(f"  {sum(ok for _, ok in checks)} of {len(checks)} run checks passed")
  if usage is not None:
    print(f"\n  {usage.summary()}")
    print("  The reading and the mapping are a model's drafts, to be reviewed.")
  print("=" * 78)
  return 0 if all(ok for _, ok in checks) else 1


if __name__ == "__main__":
  sys.exit(main())
