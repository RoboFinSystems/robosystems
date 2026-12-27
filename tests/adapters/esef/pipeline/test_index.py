"""The ESEF index snapshot: what is mirrored, what is left out, and how a walk
merges into what is already held."""

from types import SimpleNamespace

import pytest

from robosystems.adapters.esef.pipeline.index import (
  EXCLUDED_COUNTRY,
  NO_PACKAGE,
  NOT_LEI,
  empty_snapshot,
  exclusion_reason,
  get_index_snapshot_key,
  mark_duplicates,
  merge_walk,
  quarter_of,
  walk_cursor,
)

LEI_A = "529900ABCDEFGHIJKL12"
LEI_B = "213800MNOPQRSTUVWX34"


def record(fxo_id, lei=LEI_A, country="FR", added="2026-04-07 12:01:28", **kw):
  """An index entry shaped like xbrlkit's FilingRecord."""
  values = {
    "fxo_id": fxo_id,
    "country": country,
    "period_end": "2025-12-31",
    "package_url": f"/{lei}/pkg.zip",
    "report_url": "",
    "json_url": "",
    "error_count": 0,
    "warning_count": 0,
    "inconsistency_count": 0,
    "published": "",
    "date_added": added,
    "processed": added,
    "sha256": fxo_id.lower(),
    "entity_identifier": lei,
    "entity": SimpleNamespace(identifier=lei, name="Acme SE"),
  }
  values.update(kw)
  return SimpleNamespace(**values)


@pytest.mark.unit
class TestEligibility:
  def test_an_lei_filer_with_a_package_is_mirrored(self):
    assert exclusion_reason(LEI_A, "FR", "/a/pkg.zip") is None

  def test_an_lei_in_lower_case_is_still_an_lei(self):
    assert exclusion_reason(LEI_A.lower(), "FR", "/a/pkg.zip") is None

  def test_a_national_identifier_is_not_an_lei(self):
    assert exclusion_reason("EDRPOU-34770471", "PL", "/a/pkg.zip") == NOT_LEI

  def test_a_bare_report_is_left_out(self):
    assert exclusion_reason(LEI_A, "DK", "") == NO_PACKAGE

  def test_ukraine_is_left_out_whatever_else_holds(self):
    assert exclusion_reason(LEI_A, "ua", "/a/pkg.zip") == EXCLUDED_COUNTRY


@pytest.mark.unit
class TestQuarterAndCursor:
  def test_quarter_is_the_one_the_index_added_it_in(self):
    assert quarter_of("2026-04-07 12:01:28.224396") == "2026-Q2"
    assert quarter_of("2026-12-17 19:12:08") == "2026-Q4"
    assert quarter_of("") is None

  def test_the_cursor_stops_a_day_early(self):
    assert walk_cursor("2026-12-17 19:12:08.871703") == "2026-12-16"
    assert walk_cursor(None) is None
    # Everything on the newest day, and on the cursor's own day, sorts after
    # the cursor as text, so it is read again rather than missed.
    cursor = walk_cursor("2026-12-17 19:12:08")
    assert cursor is not None and cursor < "2026-12-16 00:00:01"


@pytest.mark.unit
class TestMergeWalk:
  def test_a_first_walk_fills_the_snapshot_and_sets_the_cursor(self):
    snapshot = empty_snapshot()
    counts = merge_walk(
      snapshot,
      [
        record("a-2025-ESEF-FR-0", added="2026-04-07 12:01:28"),
        record(
          "b-2025-ESEF-NL-0", lei=LEI_B, country="NL", added="2026-05-01 09:00:00"
        ),
        record(
          "EDRPOU-1-2024-UAIFRS-UA-0", lei="EDRPOU-1", country="UA", package_url=""
        ),
      ],
      advances_cursor=True,
      walked_at="2026-12-26T00:00:00+00:00",
    )
    assert counts["added"] == 2 and counts["left_out"] == 1 and counts["held"] == 2
    assert snapshot["newest_date_added"] == "2026-05-01 09:00:00"
    assert snapshot["excluded"] == {"EDRPOU-1-2024-UAIFRS-UA-0": EXCLUDED_COUNTRY}
    row = snapshot["filings"]["a-2025-ESEF-FR-0"]
    assert (
      row["lei"] == LEI_A and row["quarter"] == "2026-Q2" and row["name"] == "Acme SE"
    )

  def test_reading_an_entry_twice_changes_nothing(self):
    snapshot = empty_snapshot()
    walk = [
      record("a-2025-ESEF-FR-0"),
      record("EDRPOU-1-2024-UAIFRS-UA-0", lei="EDRPOU-1", country="UA", package_url=""),
    ]
    merge_walk(snapshot, walk, advances_cursor=True, walked_at="t1")
    counts = merge_walk(snapshot, walk, advances_cursor=True, walked_at="t2")
    assert counts["added"] == 0 and counts["updated"] == 1
    assert counts["held"] == 1 and counts["not_mirrored"] == 1

  def test_a_partial_walk_leaves_the_cursor_where_it_was(self):
    snapshot = empty_snapshot()
    merge_walk(
      snapshot, [record("a-2025-ESEF-FR-0")], advances_cursor=True, walked_at="t1"
    )
    merge_walk(
      snapshot,
      [record("c-2025-ESEF-FR-0", added="2026-11-01 00:00:00")],
      advances_cursor=False,
      walked_at="t2",
    )
    assert snapshot["newest_date_added"] == "2026-04-07 12:01:28"
    assert snapshot["walked_at"] == "t1"
    assert "c-2025-ESEF-FR-0" in snapshot["filings"]

  def test_an_entry_that_gains_a_package_becomes_mirrored(self):
    snapshot = empty_snapshot()
    merge_walk(
      snapshot,
      [record("a-2025-ESEF-DK-0", country="DK", package_url="")],
      advances_cursor=True,
      walked_at="t1",
    )
    assert snapshot["excluded"] == {"a-2025-ESEF-DK-0": NO_PACKAGE}
    merge_walk(
      snapshot,
      [record("a-2025-ESEF-DK-0", country="DK")],
      advances_cursor=True,
      walked_at="t2",
    )
    assert snapshot["excluded"] == {} and "a-2025-ESEF-DK-0" in snapshot["filings"]


@pytest.mark.unit
class TestDuplicates:
  def test_one_package_filed_with_two_authorities_is_kept_once(self):
    filings = {
      "x-2025-ESEF-GB-0": {
        "fxo_id": "x-2025-ESEF-GB-0",
        "sha256": "abc",
        "date_added": "2026-04-07 12:01:28",
      },
      "x-2025-ESEF-FR-0": {
        "fxo_id": "x-2025-ESEF-FR-0",
        "sha256": "abc",
        "date_added": "2026-04-07 12:09:24",
      },
      "y-2025-ESEF-NL-0": {
        "fxo_id": "y-2025-ESEF-NL-0",
        "sha256": "def",
        "date_added": "2026-04-08 08:00:00",
      },
    }
    assert mark_duplicates(filings) == 1
    assert filings["x-2025-ESEF-GB-0"]["duplicate_of"] is None
    assert filings["x-2025-ESEF-FR-0"]["duplicate_of"] == "x-2025-ESEF-GB-0"
    assert filings["y-2025-ESEF-NL-0"]["duplicate_of"] is None

  def test_entries_with_no_checksum_are_never_duplicates_of_each_other(self):
    filings = {
      "a": {"fxo_id": "a", "sha256": "", "date_added": "1"},
      "b": {"fxo_id": "b", "sha256": "", "date_added": "2"},
    }
    assert mark_duplicates(filings) == 0


@pytest.mark.unit
def test_the_snapshot_lives_under_the_esef_raw_prefix():
  assert get_index_snapshot_key() == "esef/index/filings.json"
