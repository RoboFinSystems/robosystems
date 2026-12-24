"""`--ai`: a model does the three jobs a person did for the committed reading.

Three functions, each one model job with a typed result and a check the model
does not get to mark itself on:

- ``read_document``: the statements as printed. Checked by code: every value
  must be found on its page, and every printed total must foot.
- ``map_report``: the company's lines into the framework. Checked by the
  platform's dry run: no line counted twice, the framework foots, and every
  total ties back to the one the company printed.
- ``propose_adjustments``: adjustments an analyst may want. Checked by no one:
  they are stored as an assistant's proposals and stay unaccepted.

This sits outside the platform and calls the Anthropic API directly. The model
holds no tools and never calls the platform; it returns data, and code decides
what is sent on. A check that passes says the parts add up, not that a line
was put in the right place: what this produces is a draft for a person.
"""

from __future__ import annotations

import base64
import io
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal

import anthropic
from pydantic import BaseModel, Field

from benchmarks.investor.fixture import framework_block

from .reading import Built, Reading, build_report, locate_in, report_id

MAX_READ_REPAIRS = 2
MAX_MAP_REPAIRS = 3
MIN_TIES = 5
# Dollars per million tokens, input and output, for the summary line only.
_PRICES = {
  "claude-opus-5-5": (4.0, 20.0),
  "claude-sonnet-5-5": (2.0, 10.0),
  "claude-haiku-5-5": (0.1, 0.5),
  "claude-fable-5-2": (8.0, 40.0),
}
# Models whose refusals the API can hand to another model in the same call.
_FALLBACK_MODELS = ("claude-opus-5", "claude-sonnet-5-5", "claude-fable-5")


class Usage:
  """Tokens spent across the run's model calls."""

  def __init__(self, model: str) -> None:
    self.model = model
    self.calls = 0
    self.input = 0
    self.output = 0

  def add(self, usage: Any) -> None:
    self.calls += 1
    self.input += (
      (usage.input_tokens or 0)
      + (getattr(usage, "cache_read_input_tokens", 0) or 0)
      + (getattr(usage, "cache_creation_input_tokens", 0) or 0)
    )
    self.output += usage.output_tokens or 0

  def summary(self) -> str:
    used = (
      f"{self.model}: {self.calls} calls, {self.input:,} tokens in, {self.output:,} out"
    )
    if self.model not in _PRICES:
      return used
    price_in, price_out = _PRICES[self.model]
    cost = (self.input * price_in + self.output * price_out) / 1e6
    return f"Model cost for this run: about ${cost:.2f}\n  {used}"


class StatementPages(BaseModel):
  """Where the primary statements are."""

  pages: list[int] = Field(
    description=(
      "The pages that print the consolidated income statement, balance sheet "
      "and cash flow statement themselves, in order. Not the notes, not a "
      "summary or highlights table, not the statement of comprehensive "
      "income or of changes in equity, not the parent company's own "
      "statements."
    )
  )


class Term(BaseModel):
  element: str = Field(description="A reported line's qname, with its prefix.")
  weight: float = Field(description="1 adds it, -1 subtracts it.")


class Rule(BaseModel):
  target: str = Field(description="A framework line's qname. Never a total.")
  terms: list[Term] = Field(
    description="The reported lines that make it; empty when `absent` is set."
  )
  absent: Literal["none", "elsewhere"] | None = Field(
    default=None,
    description=(
      "`none`: the company has no such line, so it is zero. `elsewhere`: the "
      "company has it but not on the face of these statements, so it is not "
      "available."
    ),
  )
  note: str | None = Field(
    default=None, description="Any judgement made, with the amount it concerns."
  )


class Tie(BaseModel):
  target: str = Field(description="A framework total's qname.")
  reported: list[Term] = Field(description="The printed total it must equal.")


class Mapping(BaseModel):
  """One company's lines into the framework."""

  rules: list[Rule] = Field(description="One rule for every framework line.")
  ties: list[Tie] = Field(
    description="Each framework total tied to the total the company printed."
  )


class Proposal(BaseModel):
  element: str = Field(description="The framework line it is on. Never a total.")
  amount: float = Field(
    description=(
      "What to add to the line, signed, in whole currency units (a page in "
      "millions printing 580 is 580000000)."
    )
  )
  category: str = Field(description="One or two words: `impairment`, `restructuring`.")
  reason: str = Field(
    description=(
      "Why, in two sentences at most, naming the printed line, its amount and its page."
    )
  )


class Proposals(BaseModel):
  proposals: list[Proposal] = Field(
    description="At most three. Empty when the face of the statements shows none."
  )


def _ask(
  usage: Usage,
  system: str,
  messages: list[dict[str, Any]],
  shape: type[BaseModel],
) -> Any:
  """One model call with a typed answer. Appends the model's turn to
  `messages` so a correction can follow it."""
  client = anthropic.Anthropic()
  extra: dict[str, Any] = {}
  if usage.model.startswith(_FALLBACK_MODELS):
    extra = {"betas": ["server-side-fallback-2026-07-01"], "fallbacks": "default"}
  with client.beta.messages.stream(
    model=usage.model,
    max_tokens=64000,
    system=system,
    messages=messages,  # pyright: ignore[reportArgumentType]
    output_format=shape,
    **extra,
  ) as stream:
    message = stream.get_final_message()
  usage.add(message.usage)
  if message.stop_reason == "refusal":
    raise SystemExit("the model declined the request")
  if message.stop_reason == "max_tokens":
    raise SystemExit("the model's answer was cut off; the document is too large")
  if message.parsed_output is None:
    raise SystemExit("the model returned nothing that fits the shape asked for")
  messages.append({"role": "assistant", "content": message.content})
  return message.parsed_output


# ---------------------------------------------------------------------------
# 1. Read
# ---------------------------------------------------------------------------

_READ_SYSTEM = """\
You read a company's primary financial statements out of a PDF, exactly as \
printed. You make no judgement about what a line means: every line keeps the \
document's own wording, and nothing is renamed, merged, netted or reclassified.

What to capture, for the consolidated income statement, balance sheet and cash \
flow statement:
- Every printed line that has a number, top to bottom, subtotals and totals \
included, with its value in every column.
- Values as printed, in the unit the page states. A figure in parentheses is \
negative. Do not multiply by the scale; state the scale once.
- A column of note references is not a column of values.
- For each line, the printed total it adds into (`parent`). The lines under a \
total, each at its weight, must sum to the total in every column: check the \
arithmetic before you answer.
- Where a statement opens with a line from another statement (profit at the \
top of the cash flow statement), list it under `borrowed` and do not repeat \
its values.
- Balances printed on the cash flow statement (cash at the beginning and end \
of the year) are `instant` lines with the date of each column in `ends`.
- Per-share lines are `per_share`. Leave out share counts.
- A breakdown printed beside a total (profit attributable to shareholders and \
to non-controlling interests) goes in `sums`, and those lines have no parent.

Every value you give is then searched for on its page by a program. A value \
that is not on the page as you typed it, or a total that does not foot, comes \
back to you to correct."""


def find_pages(pdf: Path, usage: Usage) -> list[int]:
  """The pages that print the three primary statements, from each page's
  opening text."""
  import pypdfium2

  document = pypdfium2.PdfDocument(str(pdf))
  openings = []
  for number in range(len(document)):
    text = document[number].get_textpage().get_text_range()
    openings.append(f"--- page {number + 1} ---\n{' '.join(text.split())[:500]}")
  found = _ask(
    usage,
    "You find the primary financial statements in a company's report.",
    [
      {
        "role": "user",
        "content": (
          "Below is the opening text of every page of a PDF. Name the pages "
          "that print the consolidated income statement, the consolidated "
          "balance sheet and the consolidated cash flow statement.\n\n"
          + "\n".join(openings)
        ),
      }
    ],
    StatementPages,
  )
  pages = sorted({p for p in found.pages if 1 <= p <= len(document)})
  if not pages:
    raise SystemExit("the model found no statement pages; pass --pages")
  return pages


def _pages_pdf(pdf: Path, pages: list[int]) -> str:
  """The chosen pages as a PDF of their own, base64 encoded."""
  from pypdf import PdfReader, PdfWriter

  source = PdfReader(str(pdf))
  writer = PdfWriter()
  for page in pages:
    writer.add_page(source.pages[page - 1])
  buffer = io.BytesIO()
  writer.write(buffer)
  return base64.standard_b64encode(buffer.getvalue()).decode()


def read_document(
  pdf: Path,
  source: str,
  usage: Usage,
  *,
  pages: list[int] | None = None,
  say: Callable[[str], None] = print,
) -> tuple[Reading, Built]:
  """The statements as printed, corrected until every value is found on its
  page and every total foots, or the attempts run out."""
  pages = pages or find_pages(pdf, usage)
  say(f"statement pages: {pages}")
  order = ", ".join(f"its page {n + 1} is page {p}" for n, p in enumerate(pages))
  messages: list[dict[str, Any]] = [
    {
      "role": "user",
      "content": [
        {
          "type": "document",
          "source": {
            "type": "base64",
            "media_type": "application/pdf",
            "data": _pages_pdf(pdf, pages),
          },
        },
        {
          "type": "text",
          "text": (
            f"These are pages {pages} of a longer report: in the attached file "
            f"{order} of the report. Give each line the report's own page "
            "number. Read the three primary statements."
          ),
        },
      ],
    }
  ]
  reading: Reading | None = None
  built: Built | None = None
  for attempt in range(MAX_READ_REPAIRS + 1):
    reading = _ask(usage, _READ_SYSTEM, messages, Reading)
    assert reading is not None
    try:
      built = build_report(reading, locate_in(pdf), source, report_id(reading))
      problems = built.problems + built.not_boxed
    except Exception as exc:  # a reading the report builder cannot take
      built, problems = None, [f"the reading could not be built: {exc}"]
    if not problems and built is not None:
      return reading, built
    say(f"reading {attempt + 1}: {len(problems)} to correct")
    if attempt == MAX_READ_REPAIRS:
      break
    messages.append(
      {
        "role": "user",
        "content": (
          "A program checked the reading against the pages. Correct these and "
          "give the whole reading again:\n" + "\n".join(f"- {p}" for p in problems[:60])
        ),
      }
    )
  if reading is None or built is None:
    raise SystemExit("the model's reading could not be built into a report")
  return reading, built


# ---------------------------------------------------------------------------
# 2. Map
# ---------------------------------------------------------------------------

_MAP_SYSTEM = """\
You map one company's reported lines into a fund's framework. The fund's own \
document on how it does this follows, with what each framework line means. \
Where it speaks of tools, memories or loading a report, that is done for you: \
your whole job is the mapping, returned as data.

How the mapping is checked, before anything is stored:
- A framework total is computed from the framework's own lines and is never \
the target of a rule. A tie names the printed total it must equal.
- A reported line feeds at most one framework line. If a reported subtotal is \
mapped, nothing printed beneath it may be mapped as well.
- Give a rule for every framework line: its terms, or `absent`. Give no rule \
for a framework total.
- Tie every framework total the company also prints (operating income, income \
before taxes, net income, net income to the parent, current assets, total \
assets, current liabilities, total liabilities, total equity). The ties are \
what prove the mapping, so leave one out only where the framework defines its \
total differently on purpose, and say so in a note.
- Weights put each framework line in the framework's sign: an expense the \
page prints as a negative number enters an expense line at -1.

"""


def _framework_totals() -> str:
  """The framework's totals by qname, each with what it is computed from: the
  only names a tie may use."""
  block = framework_block()
  kinds = {e["qname"]: (e.get("metadata") or {}).get("kind") for e in block["elements"]}
  names = {e["qname"]: e["name"] for e in block["elements"]}
  terms: dict[str, list[str]] = {}
  for arc in block["associations"]:
    if arc["association_type"] == "calculation":
      sign = "+" if arc["weight"] > 0 else "-"
      terms.setdefault(arc["from_ref"], []).append(f"{sign} {arc['to_ref']}")
  return "\n".join(
    f"- `{qname}` ({names[qname]}) = {' '.join(parts)}"
    for qname, parts in terms.items()
    if kinds.get(qname) == "total"
  )


def _figure(value: float) -> str:
  """A figure in full, for a model to read: every digit, no exponent. A
  shortened one is a different number once it is copied into an amount."""
  return str(int(value)) if float(value).is_integer() else repr(float(value))


def _report_lines(reading: Reading) -> str:
  rows = []
  for statement in reading.statements:
    rows.append(f"\n## {statement.name}")
    for page in statement.pages:
      for line in page.lines:
        if line.kind != "monetary":
          continue
        parent = f"  (adds into {line.parent})" if line.parent else ""
        rows.append(
          f"{reading.prefix}:{line.element} | {line.label} | "
          f"{', '.join('' if v is None else _figure(v) for v in line.values)}{parent}"
        )
  return "\n".join(rows)


def map_report(
  reading: Reading,
  usage: Usage,
  *,
  rules: str,
  memories: list[str],
  set_mapping: Callable[[dict[str, Any]], dict[str, Any]],
  dry_run: Callable[[str], dict[str, Any]],
  failing: Callable[[dict[str, Any]], list[str]],
  say: Callable[[str], None] = print,
) -> tuple[dict[str, Any], dict[str, Any], list[str]]:
  """Draft the mapping, store it as a draft version, dry-run it, and correct
  it from what the platform's checks say. Returns the stored mapping and the
  last dry run."""
  from .client import ApiError

  columns = ", ".join(str(p.end) for p in reading.periods)
  messages: list[dict[str, Any]] = [
    {
      "role": "user",
      "content": (
        f"{reading.company}, in {reading.currency}. Columns: {columns}. Each "
        "line below is: qname | printed wording | values per column.\n"
        + _report_lines(reading)
        + (
          "\n\nWhat the fund's memory holds about this company or this work. "
          "A memory from a person's review outranks a general rule; one marked "
          "as an unreviewed first pass is a note, not a ruling:\n"
          + "\n".join(f"- {m}" for m in memories)
          if memories
          else ""
        )
        + "\n\nMap these lines into the framework."
      ),
    }
  ]
  system = (
    _MAP_SYSTEM
    + rules
    + "\n\n## The framework's totals\n\nA tie's target is one of these, by "
    "this exact name:\n\n" + _framework_totals()
  )
  mapped: dict[str, Any] = {}
  preview: dict[str, Any] = {}
  asked_ties = False
  previous_ties: set[str] = set()
  history: list[str] = []
  for attempt in range(MAX_MAP_REPAIRS + 1):
    mapping = _ask(usage, system, messages, Mapping)
    try:
      body = mapping.model_dump(exclude_none=True)
      body["rules"] = [r for r in body["rules"] if r["terms"] or r.get("absent")]
      mapped = set_mapping(body)
      preview = dry_run(mapped["mapping_id"])
      problems = failing(preview)
      left = [
        f"left unaccounted for: {v['element']} ({v.get('name')}) {_figure(v['value'])}"
        for v in preview.get("left", [])
        if not v.get("is_total")
      ]
    except ApiError as exc:
      problems, left = [f"refused: {str(exc)[:1500]}"], []
    untied = [
      f"{v['element']} ({v.get('name')}) {_figure(v['value'])}"
      for v in (preview.get("left", []) if not problems else [])
      if v.get("is_total")
    ]
    say(
      f"mapping draft {attempt + 1}: {len(problems)} checks not held, "
      f"{len(mapping.ties)} totals tied, "
      f"{len(left)} face values left out"
    )
    history.append(
      f"Draft {attempt + 1}: "
      + ("; ".join(problems[:8]) if problems else "every check held")
    )
    tied = {tie.target for tie in mapping.ties}
    for target in sorted(previous_ties - tied):
      say(f"  a tie in the last draft is gone from this one: {target}")
    previous_ties = tied
    # Ask for more ties once, and only of a draft that proves little: fewer
    # than half of the framework's statement totals tied.
    thin = bool(untied) and len(tied) < MIN_TIES and not asked_ties
    if attempt == MAX_MAP_REPAIRS or (not problems and not thin):
      break
    if problems:
      ask = (
        "The dry run did not hold. Correct the mapping and give all of it "
        "again. A tie that fails means a line beneath it is mapped wrongly: "
        "correct the lines, and do not remove the tie to make the check "
        "pass.\n"
        + "\n".join(f"- {p}" for p in problems[:40])
        + ("\n" + "\n".join(f"- {v}" for v in left[:40]) if left else "")
      )
    else:
      asked_ties = True
      ask = (
        "The dry run holds, but these totals the company prints are tied to "
        "nothing, so nothing proves the lines beneath them. Tie each to the "
        "framework total it must equal, leave out one the framework has no "
        "total for, and give the whole mapping again.\n"
        + "\n".join(f"- {v}" for v in untied[:40])
      )
    messages.append({"role": "user", "content": ask})
  if not mapped or not preview:
    raise SystemExit("no mapping the platform would take")
  return mapped, preview, history


# ---------------------------------------------------------------------------
# 3. Propose adjustments
# ---------------------------------------------------------------------------

_ADJUST_SYSTEM = """\
You propose adjustments an analyst outside the company may want to make to its \
standardized figures: charges or gains that are non-cash, one-off or not part \
of ongoing operations. Each is an amount added to one framework line; what the \
company reported is never changed.

Use only what the face of the three statements prints, the cash flow \
statement's non-cash lines included. Propose nothing you would have to take \
from a note you have not seen. A framework line marked income positive takes \
the removal of a charge as a positive amount and the removal of a gain as a \
negative one. Amounts are for the latest period, in whole currency units. Your \
proposals are stored as proposals and take effect only as a person reads them: \
say plainly in each reason what line and page it rests on."""


def propose_adjustments(
  reading: Reading, standardized: dict[str, Any], usage: Usage
) -> list[dict[str, Any]]:
  lines = "\n".join(
    f"{line['element']} | {line.get('name')} | {_figure(line['value'])}"
    for line in standardized["lines"]
    if line["kind"] == "line" and line["value"] is not None
  )
  pages = "\n".join(
    f"{statement.name}: page {page.page}"
    for statement in reading.statements
    for page in statement.pages
  )
  answer = _ask(
    usage,
    _ADJUST_SYSTEM,
    [
      {
        "role": "user",
        "content": (
          f"{reading.company}, in {reading.currency}; the pages print in units "
          f"of {reading.scale:g}.\n\nAs reported (qname | wording | values):\n"
          f"{_report_lines(reading)}\n\nPages:\n{pages}\n\nThe framework's lines "
          f"as standardized (qname | label | value in whole units):\n{lines}"
        ),
      }
    ],
    Proposals,
  )
  return [p.model_dump() for p in answer.proposals[:3]]


# ---------------------------------------------------------------------------
# 4. Reflect
# ---------------------------------------------------------------------------

_REFLECT_SYSTEM = """\
You have just carried one company's report into a fund's framework, unattended. \
Nobody has reviewed the work. Write down what the next run on this company \
should know, as memories the fund's graph will keep.

Record only what is true of this company and was not obvious from the fund's \
written rules: how it prints something, a line whose place took a judgement, a \
tie that failed and why, a total the document itself rounds. Each memory is one \
or two sentences, names the company and the framework, gives the amount and the \
year it concerns, and stands on its own. Say nothing that only repeats a rule. \
Do not record a rule for every company: that belongs in the fund's document, \
and is a person's to change. If the run taught nothing, return no memories."""


class Reflection(BaseModel):
  memories: list[str] = Field(
    description="At most five. Empty when the run taught nothing about the company."
  )


def reflect(
  reading: Reading,
  framework: str,
  mapping: dict[str, Any],
  history: list[str],
  built: Built,
  usage: Usage,
  known: list[str],
) -> list[str]:
  """What the run learned about this company, for the graph's memory. The
  caller stores each one marked as an unreviewed first pass."""
  notes = "\n".join(
    f"- {rule['target']}: {rule['note']}"
    for rule in mapping["rules"]
    if rule.get("note")
  )
  answer = _ask(
    usage,
    _REFLECT_SYSTEM,
    [
      {
        "role": "user",
        "content": (
          f"Company: {reading.company}. Framework: {framework}. Currency: "
          f"{reading.currency}, pages print in units of {reading.scale:g}.\n\n"
          f"The reading: {built.facts} values, {built.rounded} printed totals "
          "that differ from their lines by rounding.\n\n"
          "The mapping drafts and what the platform's dry run said of each:\n"
          + "\n".join(f"- {h}" for h in history)
          + f"\n\nThe notes on the mapping as stored:\n{notes or '(none)'}"
          + (
            "\n\nAlready in the fund's memory. Do not repeat any of these; "
            "write a memory only for something they do not say:\n"
            + "\n".join(f"- {k}" for k in known)
            if known
            else ""
          )
        ),
      }
    ],
    Reflection,
  )
  return [m.strip() for m in answer.memories[:5] if m.strip()]
