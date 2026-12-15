"""SuiteQL literals and keyset paging."""

from __future__ import annotations

from datetime import date, datetime

import pytest

from robosystems.adapters.netsuite import queries
from robosystems.adapters.netsuite.client import NetSuiteClient
from robosystems.adapters.netsuite.client.suiteql import (
  KeysetStalledError,
  chunks,
  date_literal,
  id_literal,
  in_list,
  iter_keyset,
  quote_literal,
  timestamp_literal,
)
from tests.adapters.netsuite.fake_netsuite import FakeNetSuite
from tests.adapters.netsuite.fake_suiteql import synthetic_books


@pytest.mark.unit
class TestLiterals:
  def test_quote_literal_doubles_quotes(self):
    assert quote_literal("O'Brien") == "'O''Brien'"

  @pytest.mark.parametrize("value", ["42", " 42 ", 42, "-1"])
  def test_id_literal_accepts_integers(self, value):
    assert id_literal(value) == str(value).strip()

  @pytest.mark.parametrize("value", ["1 OR 1=1", "abc", "1.5", "", "1;"])
  def test_id_literal_refuses_anything_else(self, value):
    with pytest.raises(ValueError, match="internal id"):
      id_literal(value)

  def test_in_list(self):
    assert in_list(["1", 2, "30"]) == "(1, 2, 30)"

  def test_in_list_refuses_empty_and_bad_ids(self):
    with pytest.raises(ValueError, match="at least one"):
      in_list([])
    with pytest.raises(ValueError, match="internal id"):
      in_list(["1", "2) OR (1=1"])

  def test_date_and_timestamp_literals(self):
    assert date_literal(date(2026, 1, 2)) == "TO_DATE('2026-01-02', 'YYYY-MM-DD')"
    assert timestamp_literal(datetime(2026, 1, 2, 3, 4, 5)) == (
      "TO_TIMESTAMP('2026-01-02 03:04:05', 'YYYY-MM-DD HH24:MI:SS')"
    )

  def test_chunks(self):
    assert [list(c) for c in chunks([1, 2, 3, 4, 5], 2)] == [[1, 2], [3, 4], [5]]
    assert list(chunks([], 3)) == []
    with pytest.raises(ValueError):
      list(chunks([1], 0))


@pytest.mark.unit
class TestKeyset:
  def test_walks_every_page_from_offset_zero(
    self, fake: FakeNetSuite, tba_client: NetSuiteClient
  ):
    fake.suiteql_db = synthetic_books()
    rows = list(iter_keyset(tba_client, queries.accounts, page_size=2))

    assert [r["id"] for r in rows] == ["1", "2", "3", "4", "5", "6"]
    calls = fake.calls("/services/rest/query/v1/suiteql")
    assert len(calls) == 3
    assert {c.url.params["offset"] for c in calls} == {"0"}
    assert {c.url.params["limit"] for c in calls} == {"2"}
    sent = fake.suiteql_db.queries
    assert "a.id > -1 " in sent[0]
    assert "a.id > 2 " in sent[1]
    assert "a.id > 4 " in sent[2]

  def test_stops_on_a_short_last_page(
    self, fake: FakeNetSuite, tba_client: NetSuiteClient
  ):
    fake.suiteql_db = synthetic_books()
    rows = list(iter_keyset(tba_client, queries.customers, page_size=1000))
    assert [r["id"] for r in rows] == ["10", "11"]
    assert len(fake.calls("/services/rest/query/v1/suiteql")) == 1

  def test_refuses_a_page_that_does_not_advance(
    self, fake: FakeNetSuite, tba_client: NetSuiteClient
  ):
    fake.suiteql_results["SELECT x"] = [{"id": "1"}, {"id": "2"}, {"id": "3"}]
    with pytest.raises(KeysetStalledError, match="did not advance"):
      list(iter_keyset(tba_client, lambda after: "SELECT x", page_size=2))

  def test_refuses_rows_without_the_key(
    self, fake: FakeNetSuite, tba_client: NetSuiteClient
  ):
    fake.suiteql_results["SELECT y"] = [{"name": "a"}, {"name": "b"}]
    with pytest.raises(KeysetStalledError, match="no 'id'"):
      list(iter_keyset(tba_client, lambda after: "SELECT y", page_size=1))
