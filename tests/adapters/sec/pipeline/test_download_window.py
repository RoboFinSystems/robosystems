"""The download's discovery: an intraday pass reads the last days of the quarter,
not the quarter, and a search that fails is tried again later."""

import json
import re
from datetime import date
from unittest.mock import MagicMock, patch
from urllib.parse import parse_qs, urlparse

import pytest
import requests
import responses
from dagster import (
  ResourceDefinition,
  RetryRequested,
  build_asset_context,
  materialize,
)

from robosystems.adapters.sec.pipeline import download as module
from robosystems.adapters.sec.pipeline.configs import SECDownloadConfig
from robosystems.adapters.sec.pipeline.download import sec_raw_filings

pytestmark = pytest.mark.unit

EFTS = re.compile(r"https://efts\.sec\.gov/LATEST/search-index.*")


def _discover(partition: str, today: date, since_days: int | None) -> tuple[dict, list]:
  """Run discovery only (a dry run with no submissions); returns the run's
  metadata and the EFTS queries it made."""
  hit = {
    "_id": "0000000007-25-000011:tdwi-20250331.htm",
    "_source": {"ciks": ["0000000007"], "form": "10-K", "file_date": "2025-11-04"},
  }
  body = json.dumps({"hits": {"total": {"value": 1}, "hits": [hit]}})
  with (
    responses.RequestsMock(assert_all_requests_are_fired=False) as http,
    patch.object(module, "_eastern_today", return_value=today),
  ):
    http.add(responses.GET, EFTS, body=body, content_type="application/json")
    result = sec_raw_filings(
      build_asset_context(partition_key=partition),
      config=SECDownloadConfig(
        form_types=["10-K"],
        since_days=since_days,
        dry_run=True,
        skip_submissions=True,
      ),
      s3=MagicMock(),
      db=MagicMock(),
    )
    queries = [parse_qs(urlparse(call.request.url).query) for call in http.calls]
  return dict(result.metadata), queries


def test_a_look_back_asks_efts_for_its_days_only():
  metadata, queries = _discover("2025-Q4", date(2025, 11, 5), since_days=2)
  assert metadata["filings_found"] == 1
  assert {(q["startdt"][0], q["enddt"][0]) for q in queries} == {
    ("2025-11-03", "2025-11-05")
  }


def test_a_look_back_stops_at_the_first_day_of_the_quarter():
  _metadata, queries = _discover("2025-Q4", date(2025, 10, 1), since_days=2)
  assert {(q["startdt"][0], q["enddt"][0]) for q in queries} == {
    ("2025-10-01", "2025-10-01")
  }


def test_a_quarter_outside_the_look_back_asks_nothing():
  metadata, queries = _discover("2025-Q3", date(2025, 11, 5), since_days=2)
  assert metadata["filings_found"] == 0
  assert queries == []


def test_without_a_look_back_the_whole_quarter_is_read():
  _metadata, queries = _discover("2025-Q4", date(2025, 11, 5), since_days=None)
  assert {(q["startdt"][0], q["enddt"][0]) for q in queries} == {
    ("2025-10-01", "2025-12-31")
  }


@pytest.mark.parametrize(
  "error", [RuntimeError("EFTS server error 500"), requests.ConnectionError("reset")]
)
def test_a_failed_search_asks_for_a_retry_later(error):
  with (
    patch("xbrlkit.edgar.EftsClient.query_by_quarter", side_effect=error),
    pytest.raises(RetryRequested) as raised,
  ):
    _discover("2025-Q4", date(2025, 11, 5), since_days=None)
  assert raised.value.max_retries == 3
  assert raised.value.seconds_to_wait == 600
  assert raised.value.__cause__ is error


def _materialize(partition: str, search: MagicMock):
  config = SECDownloadConfig(form_types=["10-K"], dry_run=True, skip_submissions=True)
  with (
    patch("xbrlkit.edgar.EftsClient.query_by_quarter", search),
    patch.object(module, "_DISCOVERY_RETRY_WAIT", 0),
  ):
    return materialize(
      [sec_raw_filings],
      partition_key=partition,
      resources={
        "s3": ResourceDefinition.mock_resource(),
        "db": ResourceDefinition.mock_resource(),
      },
      run_config={"ops": {"sec_raw_filings": {"config": config.model_dump()}}},
      raise_on_error=False,
    )


def test_a_run_recovers_when_the_search_does():
  search = MagicMock(side_effect=[RuntimeError("500"), RuntimeError("500"), []])
  assert _materialize("2025-Q4", search).success
  assert search.call_count == 3


def test_a_search_that_stays_down_fails_the_run():
  search = MagicMock(side_effect=RuntimeError("500"))
  assert not _materialize("2025-Q4", search).success
  assert search.call_count == 4
