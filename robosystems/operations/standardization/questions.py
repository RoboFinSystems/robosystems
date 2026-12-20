"""The questions asked of a decision model: all of the wording lives here.

One statement is one request. Every line with a value is asked twice: a choice
over the target's lines for that statement, and a companion yes-or-no asking
whether any of them holds the line at all. The request body is the typed
question format decision models take (a ``state`` and named ``questions``).

Changing a word here changes what the stored answers mean, so it moves
``QUESTION_VERSION``.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from robosystems.operations.standardization.types import Answer, ReportLine, Target

QUESTION_VERSION = "1"


def option_name(line_id: str) -> str:
  """A target line's id as an option name (``TotalAssets`` -> ``total_assets``)."""
  return re.sub(r"(?<!^)(?=[A-Z])", "_", line_id.rsplit(":", 1)[-1]).lower()


def _where(section: str | None) -> str:
  return f' (under "{section}")' if section else ""


def choice_question(line: ReportLine, options: Mapping[str, str]) -> dict[str, Any]:
  return {
    "type": "choice",
    "instructions": (
      f'Which framework line is the reported line "{line.label}"'
      f"{_where(line.section)} counted in?"
    ),
    "criteria": dict(options),
  }


def fits_question(line: ReportLine, has_totals: bool) -> dict[str, Any]:
  computed = (
    "matches one of `framework_totals`, which the framework computes itself, or it "
    if has_totals
    else ""
  )
  return {
    "type": "noul",
    "instructions": (
      f'Is the reported line "{line.label}"{_where(line.section)} counted in one '
      "of the lines in `framework_lines`?"
    ),
    "criteria": {
      "true": "The reported line's amount is part of exactly one framework line.",
      "false": (
        f"The reported line {computed}is a per-share amount, or no framework "
        "line carries it."
      ),
    },
  }


def _amount(value: float) -> str:
  return f"{value / 1e6:,.0f} million"


def _one_statement(lines: Sequence[ReportLine]) -> str:
  statements = {line.statement for line in lines}
  if len(statements) != 1:
    raise ValueError(f"one statement a request, got {sorted(statements) or 'none'}")
  return statements.pop()


def _options(target: Target, statement: str, defined: bool = True) -> dict[str, str]:
  """option name -> what the line holds, for one statement of the target."""
  out: dict[str, str] = {}
  for line in target.lines_of(statement):
    full = defined and line.definition
    out[option_name(line.id)] = (
      f"{line.label}. {line.definition}" if full else line.label
    )
  if not out:
    raise ValueError(f"{target.name} has no lines on the {statement} statement")
  return out


def build_state(
  company: str, lines: Sequence[ReportLine], target: Target
) -> dict[str, Any]:
  """What the model is shown for one statement: its lines and the target's."""
  statement = _one_statement(lines)
  state: dict[str, Any] = {
    "company": company,
    "statement": lines[0].statement_name or statement,
    "statement_lines": [
      {"line": ln.label, "section": ln.section, "amount": _amount(ln.value)}
      for ln in lines
    ],
    "framework_lines": _options(target, statement),
  }
  if target.totals.get(statement):
    state["framework_totals"] = list(target.totals[statement])
  return state


def build_questions(
  lines: Sequence[ReportLine],
  target: Target,
  indices: Iterable[int] | None = None,
  defined: bool = True,
) -> dict[str, dict[str, Any]]:
  """The two questions for each line, named by the line's place in ``lines``.

  ``indices`` asks about part of the statement, for a request too large to send
  whole; the state stays the whole statement either way. Every choice repeats
  its options, so ``defined=False`` offers them by label alone and leaves the
  definitions to the state, where they are sent once: the form for a target
  with many lines.
  """
  statement = _one_statement(lines)
  options = _options(target, statement, defined)
  has_totals = bool(target.totals.get(statement))
  out: dict[str, dict[str, Any]] = {}
  for i in range(len(lines)) if indices is None else indices:
    out[f"line_{i}"] = choice_question(lines[i], options)
    out[f"fits_{i}"] = fits_question(lines[i], has_totals)
  return out


def read_answers(
  lines: Sequence[ReportLine], target: Target, answers: Mapping[str, Any]
) -> dict[str, Answer]:
  """The model's answers per line name. Raises ``KeyError`` for a line that was
  not answered, and ``ValueError`` for a choice the target does not have."""
  statement = _one_statement(lines)
  by_option = {option_name(line.id): line.id for line in target.lines_of(statement)}
  out: dict[str, Answer] = {}
  for i, line in enumerate(lines):
    choice = answers[f"line_{i}"]
    picked = choice["choice"]
    if picked not in by_option:
      raise ValueError(f"'{picked}' is not a line of {target.name}'s {statement}")
    out[line.name] = Answer(
      choice=by_option[picked],
      probability=float(choice["probabilities"][picked]),
      fits=float(answers[f"fits_{i}"]["noul"]),
    )
  return out
