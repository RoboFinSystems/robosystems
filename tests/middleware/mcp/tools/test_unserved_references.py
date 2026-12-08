"""Dropping the list items of a description that name a tool not served."""

import pytest

from robosystems.middleware.mcp.tools.unserved_references import (
  drop_unserved_references,
)

UNSERVED = frozenset({"close-period", "update-entity", "resolve-reconciling-item"})


@pytest.mark.unit
class TestDropUnservedReferences:
  def test_text_naming_nothing_unserved_is_unchanged(self):
    text = "Read.\n\n**WHEN TO USE:**\n- list-entities first"
    assert drop_unserved_references(text, UNSERVED) is text

  def test_a_bullet_and_its_wrapped_lines_go(self):
    text = (
      "**WHEN TO USE:**\n"
      "- Before calling close-period, to check it\n"
      "  will succeed\n"
      "- To read the calendar"
    )
    assert drop_unserved_references(text, UNSERVED) == (
      "**WHEN TO USE:**\n- To read the calendar"
    )

  def test_a_nested_remedy_goes_and_its_parent_stays(self):
    text = (
      "**RETURNS:**\n"
      "- `blockers`:\n"
      "  - `reconciling_items`: events that changed\n"
      "    - resolve each with resolve-reconciling-item\n"
      "  - `sync_stale`: the sync is old"
    )
    assert drop_unserved_references(text, UNSERVED) == (
      "**RETURNS:**\n"
      "- `blockers`:\n"
      "  - `reconciling_items`: events that changed\n"
      "  - `sync_stale`: the sync is old"
    )

  def test_steps_are_renumbered(self):
    text = (
      "**WORKFLOW:**\n"
      "1. Read the calendar\n"
      "2. Run close-period\n"
      "2b. Then close-period again\n"
      "3. Tell the user"
    )
    assert drop_unserved_references(text, UNSERVED) == (
      "**WORKFLOW:**\n1. Read the calendar\n2. Tell the user"
    )

  def test_a_section_left_empty_is_dropped(self):
    text = (
      "Read.\n\n**RELATED TOOLS:**\n- update-entity — change one\n\n"
      "**NOTES:** read-only"
    )
    assert drop_unserved_references(text, UNSERVED) == "Read.\n\n**NOTES:** read-only"

  def test_prose_outside_a_list_is_kept(self):
    text = "Use update-entity to change it."
    assert drop_unserved_references(text, UNSERVED) == text

  def test_a_longer_name_is_not_a_mention(self):
    text = "**RELATED TOOLS:**\n- update-entity-note — a different tool"
    assert drop_unserved_references(text, UNSERVED) is text
