"""The table of rows a plain concept is read from."""

import pytest

from robosystems.adapters.sec.taxonomy import canonical_element_map, concept_tags
from robosystems.adapters.sec.taxonomy.standardized_rows import STANDARDIZED_ROWS
from robosystems.operations.standardization.styles import read_style

pytestmark = pytest.mark.unit

STYLES = [
  read_style(name)
  for name in ("CorporateFiler", "BankFiler", "InsurerFiler", "ReitFiler")
]


def test_every_entry_is_a_concept_with_tags():
  assert set(STANDARDIZED_ROWS) <= set(concept_tags())


def test_every_tag_keeps_its_concept():
  tags = concept_tags()
  assert {q: c for c, qnames in tags.items() for q in qnames} == canonical_element_map()


def test_every_row_is_on_its_statement_in_some_style():
  missing = [
    (concept, row)
    for concept, source in STANDARDIZED_ROWS.items()
    for row in source.rows
    if not any(row in style.rows[s] for style in STYLES for s in source.statements)
  ]
  assert missing == []


def test_no_row_answers_two_concepts():
  rows = [row for source in STANDARDIZED_ROWS.values() for row in source.rows]
  assert len(rows) == len(set(rows))


def test_rows_added_are_never_a_total_and_its_part():
  def under(style, statement, row):
    found, waiting = set(), [row]
    while waiting:
      for part, _ in style.totals[statement].get(waiting.pop(), ()):
        if part not in found:
          found.add(part)
          waiting.append(part)
    return found

  nested = [
    (concept, choice)
    for concept, source in STANDARDIZED_ROWS.items()
    for choice in source.choices
    if len(choice) > 1
    for style in STYLES
    for statement in source.statements
    if any(under(style, statement, row) & set(choice) for row in choice)
  ]
  assert nested == []
