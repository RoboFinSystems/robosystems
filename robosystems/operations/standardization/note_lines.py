"""Figures a report states outside the face of its statements.

The face is where a statement's lines are read. A few target lines may be
filled from a note where the face does not state them (cash paid for interest,
which a company may disclose only beside its debt). For each such line still
empty, this finds the report's figures outside every statement whose own
wording holds the line's: candidates for a person or a model to accept, never
a placement.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from datetime import date
from typing import Any

from robosystems.operations.standardization.report_lines import (
  _faces,
  _is_monetary,
  _label,
  _values,
)
from robosystems.operations.standardization.types import ReportLine

NOTES = "Notes"
# The most figures offered for one target line: past this the wording is too
# common to point at anything.
MOST_A_LINE = 6
_WORD = re.compile(r"[a-z]+")
_SMALL = frozenset({"and", "the", "for", "from", "net", "total", "other"})


def _words(text: str) -> frozenset[str]:
  """The words that carry a label's meaning, a plural read as its singular."""
  return frozenset(
    word[:-1] if word.endswith("s") and len(word) > 4 else word
    for word in _WORD.findall(text.lower())
    if len(word) > 2 and word not in _SMALL
  )


def _wordings(concept: Any) -> list[frozenset[str]]:
  """Every way the report words a concept: each of its labels, and its own
  name. A filer's short label may drop the word a line is known by ("Cash
  interest payments" for interest paid), which the standard name keeps."""
  name = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", concept.name or "")
  said = [label.value for label in concept.labels or []]
  return [_words(text) for text in (*said, concept.pref_label or "", name) if text]


def note_lines(
  model: Any,
  statement: str,
  period_end: date,
  period_start: date | None,
  wanted: Mapping[str, str],
) -> list[ReportLine]:
  """The report's figures for the period that are on the face of no statement
  and whose wording holds every word of one of ``wanted`` (target line ->
  its label), each as a line of ``statement`` outside every total.

  A flow is read for the span from ``period_start``; a balance sheet line at
  ``period_end``. A concept the face already states is never offered: its
  figure is on the statement, and offering it again would count it twice.
  """
  on_face = {
    qname
    for network in _faces(model).values()
    for arc in network.arcs
    for qname in (arc.from_qname, arc.to_qname)
  }
  instant = statement == "balance"
  found: dict[str, str] = {}
  for target, label in wanted.items():
    need = _words(label)
    if not need:
      continue
    fits = [
      (len(said), qname)
      for qname, concept in model.concepts.items()
      if qname not in on_face
      and not concept.is_abstract
      and _is_monetary(model, qname)
      and (getattr(concept, "period_type", None) == "instant") == instant
      and any(need <= words for words in _wordings(concept))
      and (said := _label(concept, None))
    ]
    # The plainest wording first: the closest to the line's own.
    for _, qname in sorted(fits)[:MOST_A_LINE]:
      found.setdefault(qname, target)
  if not found:
    return []
  stated, _, _, _, known = _values(
    model, set(found), period_end, None if instant else period_start
  )
  lines = []
  for qname in found:
    # A figure of nothing fills no line.
    if not stated.get(qname):
      continue
    stating = known.get(qname, {})
    lines.append(
      ReportLine(
        name=qname,
        label=_label(model.concepts[qname], None),
        statement=statement,
        value=stated[qname],
        statement_name=NOTES,
        section=NOTES,
        facts=(stating[stated[qname]],) if stated[qname] in stating else (),
      )
    )
  return lines
