"""Which transactions a sync reads, and the watermark it leaves."""

from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from robosystems.adapters.netsuite.pipeline.changes import (
  ChangePlan,
  deletions_since,
  format_watermark,
  next_watermark,
  plan_window,
  read_plan,
  window_start,
  write_plan,
)

TODAY = date(2026, 12, 5)
WATERMARK = datetime(2026, 11, 29, 6, 30)


def _window(**overrides):
  args = {
    "full_rebuild": False,
    "since_date": "",
    "lookback_days": 60,
    "watermark": None,
    "today": TODAY,
  }
  return plan_window(**{**args, **overrides})


@pytest.mark.unit
class TestPlanWindow:
  def test_first_sync_reads_the_lookback_by_date(self):
    window = _window()
    assert window.kind == "trandate"
    assert window.since_date == date(2026, 10, 6)

  def test_a_watermark_reads_what_changed(self):
    window = _window(watermark=WATERMARK)
    assert window.kind == "modified"
    assert window.modified_since == WATERMARK

  def test_a_stored_zone_is_dropped_not_converted(self):
    window = _window(watermark=WATERMARK.replace(tzinfo=UTC))
    assert window.modified_since == WATERMARK

  def test_since_date_beats_the_watermark(self):
    window = _window(since_date="2026-01-18", watermark=WATERMARK)
    assert (window.kind, window.since_date) == ("trandate", date(2026, 1, 18))

  def test_full_rebuild_beats_everything(self):
    window = _window(full_rebuild=True, since_date="2026-01-18", watermark=WATERMARK)
    assert window.kind == "all"
    assert window_start(window) is None


@pytest.mark.unit
class TestWatermark:
  def test_next_watermark_is_the_newest_change_less_the_skew(self):
    assert next_watermark("2026-12-04 23:15:00") == "2026-12-04 22:05:00"

  def test_no_change_leaves_the_watermark(self):
    assert next_watermark(None) is None
    assert next_watermark("") is None

  def test_deletions_reach_a_day_further_back(self):
    assert deletions_since(WATERMARK) == datetime(2026, 11, 28, 6, 30)

  def test_format(self):
    assert format_watermark(WATERMARK) == "2026-11-29 06:30:00"
    assert format_watermark(None) is None


@pytest.mark.unit
class TestPlanFile:
  def test_round_trip(self, tmp_path):
    plan = ChangePlan(
      mode="modified",
      window_start="2026-11-29 06:30:00",
      watermark="2026-11-29 06:30:00",
      next_watermark="2026-12-04 22:05:00",
      deletions_checked=True,
      deletions=[{"id": "107", "type": "JOURNALENTRY", "deleted_at": "x"}],
      voids=[{"id": "103", "type": "CustInvc", "last_modified": "y"}],
    )
    write_plan(tmp_path / "extract", plan)
    assert read_plan(tmp_path / "extract") == plan

  def test_no_plan(self, tmp_path):
    assert read_plan(tmp_path) is None
