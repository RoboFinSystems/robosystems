"""The question asked of the model, and its answer read back.

One statement is one request, answered by one call of one tool: for every
line, the framework line it is counted in, the framework total it states, or
neither. The model writes no number and holds no other tool.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from typing import Any

from robosystems.operations.standardization import ReportLine, option_name
from robosystems.operations.standardization.agreement import Pick

ANSWER_TOOL = "answer"

SYSTEM = """You place the lines of a company's financial statement into an \
investor's framework, one statement at a time. A person reviews your answer; \
checks in code decide whether it is stored.

For every line in `statement_lines`, answer exactly one of:

- `line`: the line's amount is counted in exactly one of `framework_lines`. \
Pick it by its key.
- `total`: the line states a total the framework computes itself. Pick it by \
its key in `framework_totals`. Each is described by what the framework adds up \
to make it. Name a printed total by what it is, not by its wording:
  - It is the framework's total where it is the company's figure for the same \
thing, even if the company counts a line in it that the framework lists \
elsewhere, or leaves one out. Operating income that takes in income from \
affiliates is still operating income. Code deals with the line that moved.
  - It is not the framework's total where it has another reach: it takes in, \
or leaves out, a whole part of the statement. "Total operating expenses" that \
include the cost of sales are the framework's total of all costs and expenses \
if it has one, and never its total of operating expenses, which leaves the \
cost of sales out. A total of "other non-current liabilities" is not the \
total of non-current liabilities, which includes debt. Where the framework has \
no total of that reach, answer `none`.
- `none`: neither. A per-share amount, a share count, a total or subtotal the \
framework has no equal for, a line that only reconciles the statement, or a \
line no framework line carries.

How to decide:

- Read each framework line's definition; it says what the line holds and what \
it leaves to another line.
- A line and the subtotal it adds into are never both placed on framework \
lines. Where the framework has a line for the parts, place the parts and \
answer the subtotal as `total` or `none`. Where the framework has one line \
for the whole and none for the parts, place the subtotal on it and give the \
parts the same line.
- `adds_into` says where a line sits in the company's own arithmetic. Use it \
to tell a part from a total; do not work out signs, code does that.
- The framework's definitions decide. Where a definition says a kind of line \
belongs to a framework line, a line of that kind goes there, whatever heading \
the company prints it under and however another framework line's name might \
seem to fit. A catch-all line ("every other ...") takes only what no other \
definition claims.
- Where the definitions do not settle it, answer what you judge most likely: \
the same question is asked more than once and only agreement settles a line.

Answer by calling `answer` once, with every line's `n` exactly once. Write no \
prose."""


# Added to the system prompt when the lines shown are not a statement's own.
NOTES_SYSTEM = """

The lines in this request are NOT on the face of the statement. The report \
states them elsewhere, in a note or a schedule, and they are shown because \
each of `framework_lines` is still empty after the statement itself was read.

Place a line on a framework line only where BOTH hold: the framework line's \
definition says it may be read from a note, a schedule or a supplemental \
disclosure where the face does not state it; and the line is that figure, for \
the whole company and the whole period. Answer `none` for every other line. A \
definition that says nothing of notes does not allow one."""


# Added when the lines shown are the ones code left under one total of a
# reporting style.
LEFTOVER_SYSTEM = """

The lines in this request all add into one total of the company's statement, and code could not tell which line of the framework each belongs on. `framework_lines` are the lines under that total. Place a line where one of them is what the line states. Answer `none` where none is: the line then stays on the framework's line for what is left under the total, and the total is right either way. Never answer `total`."""


def _amount(value: float) -> str:
  return f"{value / 1e6:,.1f} million"


def line_options(target_lines: Mapping[str, tuple[str, str]]) -> dict[str, str]:
  """option key -> framework line, for the lines of one statement."""
  return {option_name(qname): qname for qname in target_lines}


def build_user(
  company: str,
  statement_name: str,
  rows: Sequence[ReportLine],
  target_lines: Mapping[str, tuple[str, str]],
  target_totals: Mapping[str, str],
  rules: str | None = None,
  memories: Sequence[str] = (),
) -> str:
  """What the model is shown for one statement. ``target_lines`` is qname ->
  (label, definition) and ``target_totals`` qname -> its label with what it
  adds up (``describe_total``), both for this statement only."""
  labels = {row.name: row.label for row in rows}
  state: dict[str, Any] = {
    "company": company,
    "statement": statement_name,
    "statement_lines": [
      {
        "n": n,
        "line": row.label,
        "section": row.section,
        "amount": _amount(row.value),
        "subtotal": row.is_subtotal,
        "adds_into": (
          f"{'minus' if row.calc_weight < 0 else 'plus'} {labels[row.calc_parent]}"
          if row.calc_parent in labels
          else None
        ),
      }
      for n, row in enumerate(rows)
    ],
    "framework_lines": {
      option_name(qname): f"{label}. {definition}".strip()
      for qname, (label, definition) in target_lines.items()
    },
    "framework_totals": {
      option_name(qname): label for qname, label in target_totals.items()
    },
  }
  parts = [json.dumps(state, indent=1)]
  if rules:
    parts.append("The fund's written rules for this work:\n\n" + rules)
  if memories:
    parts.append(
      "What the fund's memory holds about this company. A note marked as an "
      "unreviewed first pass is a note, not a ruling:\n"
      + "\n".join(f"- {memory}" for memory in memories)
    )
  return "\n\n".join(parts)


# How many of a total's terms are named before the rest are counted.
MOST_TERMS = 12


def describe_total(
  label: str, terms: Sequence[tuple[str, float]], names: Mapping[str, str]
) -> str:
  """A framework total as the model reads it: its label, then the lines and
  totals the framework adds up to make it. A label alone lets a printed total
  of another scope pass for it."""
  if not terms:
    return label
  said = [
    ("less " if weight < 0 else "") + names.get(term, term.rsplit(":", 1)[-1])
    for term, weight in terms[:MOST_TERMS]
  ]
  more = len(terms) - len(said)
  rest = f"; and {more} more" if more > 0 else ""
  return f"{label}. The sum of: {'; '.join(said)}{rest}."


def answer_tool(
  count: int, lines: Sequence[str], totals: Sequence[str]
) -> dict[str, Any]:
  """The one tool the model holds, in the shape the operator layer takes."""
  return {
    "name": ANSWER_TOOL,
    "description": (
      "Give the placement of every statement line: one entry for each `n`."
    ),
    "inputSchema": {
      "type": "object",
      "properties": {
        "lines": {
          "type": "array",
          "minItems": count,
          "maxItems": count,
          "items": {
            "type": "object",
            "properties": {
              "n": {"type": "integer", "minimum": 0, "maximum": max(count - 1, 0)},
              "kind": {"type": "string", "enum": ["line", "total", "none"]},
              "pick": {
                "type": "string",
                "enum": [*lines, *totals, ""],
                "description": (
                  "For `line`, a key of framework_lines; for `total`, a key of "
                  "framework_totals; empty for `none`."
                ),
              },
            },
            "required": ["n", "kind", "pick"],
          },
        }
      },
      "required": ["lines"],
    },
  }


def read_picks(
  answer: Mapping[str, Any],
  rows: Sequence[ReportLine],
  by_line: Mapping[str, str],
  by_total: Mapping[str, str],
) -> dict[str, Pick]:
  """One run's answer as line name -> pick. An entry that names no line, or a
  pick the framework does not have, is dropped: the line then counts as not
  answered, which reads as disagreement, never as a placement."""
  out: dict[str, Pick] = {}
  entries = answer.get("lines")
  if not isinstance(entries, list):
    return out
  for entry in entries:
    if not isinstance(entry, dict):
      continue
    n, kind, pick = entry.get("n"), entry.get("kind"), entry.get("pick") or ""
    if not isinstance(n, int) or isinstance(n, bool) or not 0 <= n < len(rows):
      continue
    name = rows[n].name
    if name in out:
      continue
    if kind == "none":
      out[name] = Pick("none")
    elif kind == "line" and pick in by_line:
      out[name] = Pick("line", by_line[pick])
    elif kind == "total" and pick in by_total:
      out[name] = Pick("total", by_total[pick])
  return out
