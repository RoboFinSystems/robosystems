"""The name of each report's entity, resolved for a list: what the reports
share is read once."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import pytest

from robosystems.operations.roboledger.reads import reports as report_reads

pytestmark = pytest.mark.unit

_SCOPE = "robosystems.operations.roboledger.entity_scope"


def _report(report_id: str) -> MagicMock:
  report = MagicMock()
  report.id = report_id
  report.entity_id = "ent_parent"
  report.source_graph_id = None
  report.is_received = False
  report.period_start = None
  report.period_end = None
  report.comparative = False
  report.periods = None
  return report


def _parent() -> MagicMock:
  parent = MagicMock()
  parent.id = "ent_parent"
  parent.name = "Harbor Group"
  parent.entity_role = "operating"
  return parent


def test_a_groups_members_are_read_once_for_a_list_of_the_parents_reports():
  """A ledger's own reports are all the group parent's: the members that
  decide "parent company only" are one read, not one per report."""
  session = MagicMock()
  parent = _parent()
  session.get.return_value = parent
  reports = [_report(f"rpt_{n}") for n in range(12)]
  member = MagicMock()

  with (
    patch(f"{_SCOPE}.report_entity_ids", return_value={}),
    patch(f"{_SCOPE}.find_parent_entity", return_value=parent) as find_parent,
    patch.object(
      report_reads, "group_members", return_value=[MagicMock(), member]
    ) as members,
  ):
    names = report_reads._EntityNames(session, reports)
    resolved = [names.of(report) for report in reports]

  assert resolved == [report_reads.parent_only_name("Harbor Group")] * 12
  members.assert_called_once_with(session, "ent_parent", consolidated=False)
  find_parent.assert_called_once_with(session)


def test_a_parent_with_no_member_is_named_plainly():
  session = MagicMock()
  parent = _parent()
  session.get.return_value = parent

  with (
    patch(f"{_SCOPE}.report_entity_ids", return_value={}),
    patch(f"{_SCOPE}.find_parent_entity", return_value=parent),
    patch.object(report_reads, "group_members", return_value=[MagicMock()]),
  ):
    names = report_reads._EntityNames(session, [_report("rpt_1")])
    assert names.of(_report("rpt_1")) == "Harbor Group"
