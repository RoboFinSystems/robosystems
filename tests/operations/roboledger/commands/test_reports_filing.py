"""Tests for the filing lifecycle commands — file_report + transition_filing_status."""

from __future__ import annotations

from datetime import UTC, date, datetime
from unittest.mock import MagicMock, patch

import pytest

from robosystems.operations.roboledger.commands.reports import (
  InvalidFilingTransitionError,
  NotAuthorizedError,
  ReportNotFiledError,
  ReportNotFoundError,
  delete_report,
  file_report,
  transition_filing_status,
)


def _make_report_def(
  *,
  filing_status: str = "draft",
  filed_at: datetime | None = None,
  filed_by: str | None = None,
) -> MagicMock:
  """A MagicMock that mimics a Report ORM row well enough for these tests."""
  r = MagicMock()
  r.id = "rpt_01"
  r.created_by = "user_01"
  r.name = "Q1 2026 Statements"
  r.taxonomy_id = "tax_usgaap_reporting"
  r.generation_status = "complete"
  r.period_type = "quarterly"
  r.period_start = date(2026, 1, 1)
  r.period_end = date(2026, 3, 31)
  r.comparative = True
  r.periods = None
  r.mapping_id = "map_01"
  r.ai_generated = False
  r.created_at = datetime(2026, 4, 1, tzinfo=UTC)
  r.last_generated = datetime(2026, 4, 1, tzinfo=UTC)
  r.filing_status = filing_status
  r.filed_at = filed_at
  r.filed_by = filed_by
  r.supersedes_id = None
  r.superseded_by_id = None
  r.origin = "authored"
  r.is_received = False
  r.source_graph_id = None
  r.source_report_id = None
  r.shared_at = None
  return r


def _patch_response_helpers(open_columns: list | None = None):
  """Patch the helpers report_to_response calls so we don't need real DB data.

  ``file_report`` / ``transition_filing_status`` import these helpers at
  call time (lazy import to break a module-level cycle), so the patch
  has to land on the source module — patching the importer's namespace
  is too late. The column freeze is patched where ``file_report`` binds it:
  the books are closed through every column unless ``open_columns`` says
  otherwise.
  """
  return _Patches(
    patch.multiple(
      "robosystems.operations.roboledger.reads.reports",
      report_structures=MagicMock(return_value=[]),
      resolve_entity_name=MagicMock(return_value=None),
      report_to_response=MagicMock(side_effect=lambda r, _s, _e: r),
    ),
    patch.multiple(
      "robosystems.operations.roboledger.commands.reports",
      refresh_report_columns=MagicMock(),
      open_columns=MagicMock(return_value=open_columns or []),
    ),
  )


class _Patches:
  def __init__(self, *patches) -> None:
    self._patches = patches

  def __enter__(self):
    for p in self._patches:
      p.__enter__()
    return self

  def __exit__(self, *exc):
    for p in reversed(self._patches):
      p.__exit__(*exc)
    return False


# ── file_report ────────────────────────────────────────────────────────────


def test_file_report_transitions_draft_to_filed() -> None:
  session = MagicMock()
  session.get.return_value = _make_report_def(filing_status="draft")

  with _patch_response_helpers():
    result = file_report(session, "rpt_01", filed_by="user_01", graph_id="kg1")

  assert result.filing_status == "filed"
  assert result.filed_by == "user_01"
  assert result.filed_at is not None
  # Two flushes: the locked read flushes first (these sessions are
  # autoflush=False, so a refresh would otherwise drop an in-flight write),
  # then the filing stamp itself.
  assert session.flush.call_count == 2


def test_filing_a_published_report_stamps_its_bundle_again() -> None:
  """The bundle was stamped while the report was a draft; the filed record's
  downloads carry a filing date only if it is rebuilt once the date exists."""
  report = _make_report_def(filing_status="draft")
  report.generation_status = "published"
  session = MagicMock()
  session.get.return_value = report
  seen: dict[str, object] = {}

  def _stamp(_session, graph_id, report_def):
    seen.update(
      graph_id=graph_id,
      filing_status=report_def.filing_status,
      filed_at=report_def.filed_at,
    )

  with (
    _patch_response_helpers(),
    patch(
      "robosystems.operations.roboledger.commands.reports._stamp_report_bundle",
      side_effect=_stamp,
    ),
  ):
    file_report(session, "rpt_01", filed_by="user_01", graph_id="kg1")

  assert seen["graph_id"] == "kg1"
  assert seen["filing_status"] == "filed"
  assert seen["filed_at"] is not None


def test_filing_leaves_a_report_with_no_bundle_alone() -> None:
  session = MagicMock()
  session.get.return_value = _make_report_def(filing_status="draft")

  with (
    _patch_response_helpers(),
    patch(
      "robosystems.operations.roboledger.commands.reports._stamp_report_bundle"
    ) as stamp,
  ):
    file_report(session, "rpt_01", filed_by="user_01", graph_id="kg1")

  stamp.assert_not_called()


def test_filing_fails_when_the_bundle_cannot_be_stored() -> None:
  from robosystems.operations.roboledger.commands.reports import BundleUploadError

  report = _make_report_def(filing_status="draft")
  report.generation_status = "published"
  session = MagicMock()
  session.get.return_value = report

  with (
    _patch_response_helpers(),
    patch(
      "robosystems.operations.roboledger.commands.reports._stamp_report_bundle",
      side_effect=BundleUploadError("no storage"),
    ),
    pytest.raises(BundleUploadError),
  ):
    file_report(session, "rpt_01", filed_by="user_01", graph_id="kg1")


def test_file_report_refuses_a_column_the_books_have_not_closed() -> None:
  """A filed report states closed periods only: a column past the books'
  closed-through date refuses the filing, naming the column."""
  from robosystems.operations.roboledger.reports.facts import (
    PeriodSpec,
  )

  session = MagicMock()
  session.get.return_value = _make_report_def(filing_status="draft")
  still_open = PeriodSpec(start=date(2026, 1, 1), end=date(2026, 3, 31), label="Q1")

  with (
    _patch_response_helpers(open_columns=[still_open]),
    pytest.raises(InvalidFilingTransitionError, match=r"Q1 .*not closed through"),
  ):
    file_report(session, "rpt_01", filed_by="user_01", graph_id="kg1")


def test_file_report_transitions_under_review_to_filed() -> None:
  session = MagicMock()
  session.get.return_value = _make_report_def(filing_status="under_review")

  with _patch_response_helpers():
    result = file_report(session, "rpt_01", filed_by="user_01", graph_id="kg1")

  assert result.filing_status == "filed"


def test_file_report_rejects_already_filed() -> None:
  session = MagicMock()
  session.get.return_value = _make_report_def(
    filing_status="filed",
    filed_at=datetime(2026, 4, 10, tzinfo=UTC),
    filed_by="user_old",
  )

  with pytest.raises(InvalidFilingTransitionError) as exc:
    file_report(session, "rpt_01", filed_by="user_01", graph_id="kg1")

  assert "filed" in str(exc.value)


def test_file_report_rejects_archived() -> None:
  session = MagicMock()
  session.get.return_value = _make_report_def(filing_status="archived")

  with pytest.raises(InvalidFilingTransitionError):
    file_report(session, "rpt_01", filed_by="user_01", graph_id="kg1")


def test_file_report_blocks_when_generation_status_pending() -> None:
  """Filing must reject reports whose generation hasn't completed.

  An in-progress / pending / failed generation_status would lock an
  empty or partial snapshot in the audit trail. The server gates on
  generation_status reaching ``complete`` or ``published`` regardless
  of what the UI thinks.
  """
  session = MagicMock()
  report = _make_report_def(filing_status="draft")
  report.generation_status = "generating"
  session.get.return_value = report

  with pytest.raises(InvalidFilingTransitionError) as exc:
    file_report(session, "rpt_01", filed_by="user_01", graph_id="kg1")

  assert "generating" in str(exc.value)


def test_file_report_blocks_when_generation_status_failed() -> None:
  session = MagicMock()
  report = _make_report_def(filing_status="draft")
  report.generation_status = "failed"
  session.get.return_value = report

  with pytest.raises(InvalidFilingTransitionError) as exc:
    file_report(session, "rpt_01", filed_by="user_01", graph_id="kg1")

  assert "failed" in str(exc.value)


def test_file_report_raises_when_report_missing() -> None:
  session = MagicMock()
  session.get.return_value = None

  with pytest.raises(ReportNotFoundError):
    file_report(session, "rpt_missing", filed_by="user_01", graph_id="kg1")


# ── transition_filing_status ──────────────────────────────────────────────


def test_transition_draft_to_under_review() -> None:
  session = MagicMock()
  session.get.return_value = _make_report_def(filing_status="draft")

  with _patch_response_helpers():
    result = transition_filing_status(
      session, "rpt_01", "under_review", acting_user_id="user_01"
    )

  assert result.filing_status == "under_review"


def test_transition_under_review_back_to_draft() -> None:
  session = MagicMock()
  session.get.return_value = _make_report_def(filing_status="under_review")

  with _patch_response_helpers():
    result = transition_filing_status(
      session, "rpt_01", "draft", acting_user_id="user_01"
    )

  assert result.filing_status == "draft"


def test_transition_filed_to_archived() -> None:
  session = MagicMock()
  session.get.return_value = _make_report_def(
    filing_status="filed",
    filed_at=datetime(2026, 4, 10, tzinfo=UTC),
    filed_by="user_01",
  )

  with _patch_response_helpers():
    result = transition_filing_status(
      session, "rpt_01", "archived", acting_user_id="user_01"
    )

  assert result.filing_status == "archived"


def test_transition_rejects_filing_via_generic_path() -> None:
  """``filed`` must be reached via :func:`file_report` so audit fields land."""
  session = MagicMock()
  session.get.return_value = _make_report_def(filing_status="under_review")

  with pytest.raises(InvalidFilingTransitionError):
    transition_filing_status(session, "rpt_01", "filed", acting_user_id="user_01")


def test_transition_rejects_archive_from_draft() -> None:
  """Archive is only legal from filed — direct draft → archived is illegal."""
  session = MagicMock()
  session.get.return_value = _make_report_def(filing_status="draft")

  with pytest.raises(InvalidFilingTransitionError):
    transition_filing_status(session, "rpt_01", "archived", acting_user_id="user_01")


def test_transition_raises_when_report_missing() -> None:
  session = MagicMock()
  session.get.return_value = None

  with pytest.raises(ReportNotFoundError):
    transition_filing_status(
      session, "rpt_missing", "under_review", acting_user_id="user_01"
    )


# ─── delete_report — filing-status immutability guard ───────────────────────


def test_file_report_requires_the_author() -> None:
  report = _make_report_def(filing_status="draft")
  session = MagicMock()
  session.get.return_value = report
  with pytest.raises(NotAuthorizedError):
    file_report(session, "rpt_01", filed_by="user_other", graph_id="kg1")
  assert report.filing_status == "draft"


def test_file_report_refuses_a_shared_in_copy() -> None:
  """A recipient filing a copy shared in from another graph would lock a
  snapshot it did not author — and its own delete then refuses it as filed."""
  report = _make_report_def(filing_status="draft")
  report.source_graph_id = "kg_sender"
  report.origin = "shared"
  report.is_received = True
  session = MagicMock()
  session.get.return_value = report
  with pytest.raises(NotAuthorizedError):
    file_report(session, "rpt_01", filed_by="user_01", graph_id="kg1")


def test_transition_requires_the_author() -> None:
  report = _make_report_def(filing_status="draft")
  session = MagicMock()
  session.get.return_value = report
  with pytest.raises(NotAuthorizedError):
    transition_filing_status(
      session, "rpt_01", "under_review", acting_user_id="user_other"
    )
  assert report.filing_status == "draft"


def test_delete_report_blocks_filed_status() -> None:
  """Filed reports cannot be deleted — the audit trail is immutable.

  Reaching ``archived`` via ``transition_filing_status`` is the only
  retirement path once a report is filed.
  """
  session = MagicMock()
  report = _make_report_def(filing_status="filed", filed_by="user_01")
  report.created_by = "user_01"
  session.get.return_value = report

  with pytest.raises(ReportNotFiledError) as exc:
    delete_report(session, "rpt_01", acting_user_id="user_01")

  assert "filed" in str(exc.value)


def test_delete_report_blocks_archived_status() -> None:
  session = MagicMock()
  report = _make_report_def(filing_status="archived", filed_by="user_01")
  report.created_by = "user_01"
  session.get.return_value = report

  with pytest.raises(ReportNotFiledError):
    delete_report(session, "rpt_01", acting_user_id="user_01")


def test_delete_report_authorization_check_runs_before_status_check() -> None:
  """Owner check should fire before the filing-status check so a hostile
  caller can't probe filing status by attempting deletion."""
  session = MagicMock()
  report = _make_report_def(filing_status="filed", filed_by="user_01")
  report.created_by = "user_01"
  session.get.return_value = report

  with pytest.raises(NotAuthorizedError):
    delete_report(session, "rpt_01", acting_user_id="user_other")
