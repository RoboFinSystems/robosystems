"""NetSuiteClient against the fake account: signing on the wire, SuiteQL
paging, record reads and writes, retries by idempotency, and error mapping."""

from __future__ import annotations

import httpx
import pytest

from robosystems.adapters.netsuite.client import (
  NetSuiteAuthError,
  NetSuiteClient,
  NetSuiteRequestError,
  NetSuiteUnavailableError,
)
from tests.adapters.netsuite.fake_netsuite import (
  FakeNetSuite,
  _error,
  invalid_login,
)

SUITEQL = "/services/rest/query/v1/suiteql"
RECORDS = "/services/rest/record/v1/"
ACCOUNTS_SQL = "SELECT id, acctnumber FROM account ORDER BY id"


def _accounts(n: int) -> list[dict[str, str]]:
  return [{"id": str(i), "acctnumber": f"{1000 + i}"} for i in range(1, n + 1)]


@pytest.mark.unit
class TestTargetAndHeaders:
  def test_urls_use_the_hostname_form(self, tba_client: NetSuiteClient):
    assert tba_client.account_id == "1234567_SB1"
    assert tba_client.is_sandbox is True
    assert tba_client.rest_base_url == (
      "https://1234567-sb1.suitetalk.api.netsuite.com/services/rest"
    )
    assert tba_client.ui_url("/app/accounting/transactions/journal.nl?id=7") == (
      "https://1234567-sb1.app.netsuite.com/app/accounting/transactions/journal.nl?id=7"
    )

  def test_every_request_is_json_both_ways(
    self, tba_client: NetSuiteClient, fake: FakeNetSuite
  ):
    fake.records[("account", "5")] = {"id": "5", "acctName": "Cash"}
    tba_client.get_record("account", "5")
    request = fake.requests[-1]
    assert request.headers["Accept"] == "application/json"
    assert request.headers["Content-Type"] == "application/json"

  def test_tba_signature_verifies_with_awkward_query_values(
    self, tba_client: NetSuiteClient, fake: FakeNetSuite
  ):
    sql = "SELECT id FROM customer WHERE companyname = 'O''Brien (test)!'"
    fake.suiteql_results[sql] = [{"id": "9"}]
    assert tba_client.suiteql(sql) == [{"id": "9"}]

  def test_m2m_sends_a_bearer_token(
    self, m2m_client: NetSuiteClient, fake: FakeNetSuite
  ):
    fake.suiteql_results[ACCOUNTS_SQL] = _accounts(1)
    m2m_client.suiteql(ACCOUNTS_SQL)
    assert fake.requests[-1].headers["Authorization"] == "Bearer access-1"


@pytest.mark.unit
class TestSuiteQL:
  def test_pages_until_has_more_is_false(
    self, tba_client: NetSuiteClient, fake: FakeNetSuite
  ):
    fake.suiteql_results[ACCOUNTS_SQL] = _accounts(5)
    rows = tba_client.suiteql(ACCOUNTS_SQL, page_size=2)
    assert [r["id"] for r in rows] == ["1", "2", "3", "4", "5"]
    offsets = [r.url.params["offset"] for r in fake.calls(SUITEQL)]
    assert offsets == ["0", "2", "4"]
    assert all(r.headers["Prefer"] == "transient" for r in fake.calls(SUITEQL))

  def test_links_are_stripped_from_each_row(
    self, tba_client: NetSuiteClient, fake: FakeNetSuite
  ):
    fake.suiteql_results[ACCOUNTS_SQL] = _accounts(1)
    page = tba_client.suiteql_page(ACCOUNTS_SQL)
    assert page["items"] == [{"id": "1", "acctnumber": "1001"}]
    assert page["hasMore"] is False

  def test_page_size_is_capped_at_1000(self, tba_client: NetSuiteClient):
    with pytest.raises(ValueError):
      tba_client.suiteql_page(ACCOUNTS_SQL, limit=1001)

  def test_a_bad_query_is_a_request_error(self, tba_client: NetSuiteClient):
    with pytest.raises(NetSuiteRequestError) as err:
      tba_client.suiteql("SELECT nonsense")
    assert err.value.status == 400
    assert err.value.code == "INVALID_SEARCH"


@pytest.mark.unit
class TestRecords:
  def test_get_by_internal_and_external_id(
    self, tba_client: NetSuiteClient, fake: FakeNetSuite
  ):
    fake.records[("journalentry", "7")] = {"id": "7", "externalId": "RL-je_1"}
    assert tba_client.get_record("journalentry", "7")["id"] == "7"
    assert tba_client.get_record("journalentry", "eid:RL-je_1")["id"] == "7"
    assert fake.requests[-1].url.raw_path.endswith(b"/journalentry/eid:RL-je_1")

  def test_missing_record_is_a_request_error(self, tba_client: NetSuiteClient):
    with pytest.raises(NetSuiteRequestError) as err:
      tba_client.get_record("journalentry", "404")
    assert err.value.code == "NONEXISTENT_ID"

  def test_upsert_is_keyed_by_external_id(
    self, tba_client: NetSuiteClient, fake: FakeNetSuite
  ):
    first = tba_client.upsert_record("journalentry", "RL-je_1", {"memo": "a"})
    again = tba_client.upsert_record("journalentry", "RL-je_1", {"memo": "b"})
    assert first == again
    assert fake.records[("journalentry", first)]["memo"] == "b"
    assert len(fake.records) == 1

  def test_create_returns_the_new_id(
    self, tba_client: NetSuiteClient, fake: FakeNetSuite
  ):
    new_id = tba_client.create_record("customer", {"companyName": "Fictional Co"})
    assert fake.records[("customer", new_id)]["companyName"] == "Fictional Co"


@pytest.mark.unit
class TestRetries:
  def test_429_waits_for_retry_after_then_succeeds(
    self, tba_client: NetSuiteClient, fake: FakeNetSuite, sleeps: list[float]
  ):
    fake.suiteql_results[ACCOUNTS_SQL] = _accounts(1)
    throttled = _error(429, "SSS_REQUEST_LIMIT_EXCEEDED", "Request limit exceeded")
    throttled.headers["Retry-After"] = "5"
    fake.fail_next(SUITEQL, throttled)
    assert len(tba_client.suiteql(ACCOUNTS_SQL)) == 1
    assert sleeps == [5.0]

  def test_each_retry_is_signed_again(
    self, tba_client: NetSuiteClient, fake: FakeNetSuite
  ):
    # The fake refuses a reused nonce, so a re-sent header would fail here.
    fake.suiteql_results[ACCOUNTS_SQL] = _accounts(1)
    fake.fail_next(SUITEQL, httpx.Response(503), times=2)
    assert len(tba_client.suiteql(ACCOUNTS_SQL)) == 1
    headers = [r.headers["Authorization"] for r in fake.calls(SUITEQL)]
    assert len(set(headers)) == 3

  def test_backoff_without_retry_after_doubles(
    self, tba_client: NetSuiteClient, fake: FakeNetSuite, sleeps: list[float]
  ):
    fake.suiteql_results[ACCOUNTS_SQL] = _accounts(1)
    fake.fail_next(SUITEQL, httpx.Response(502), times=3)
    tba_client.suiteql(ACCOUNTS_SQL)
    assert sleeps == [1.0, 2.0, 4.0]

  def test_retries_run_out(self, tba_client: NetSuiteClient, fake: FakeNetSuite):
    fake.suiteql_results[ACCOUNTS_SQL] = _accounts(1)
    fake.fail_next(SUITEQL, httpx.Response(500), times=4)
    with pytest.raises(NetSuiteUnavailableError) as err:
      tba_client.suiteql(ACCOUNTS_SQL)
    assert err.value.status == 500
    assert len(fake.calls(SUITEQL)) == 4

  def test_a_read_timeout_on_a_read_is_retried(
    self, tba_client: NetSuiteClient, fake: FakeNetSuite
  ):
    fake.suiteql_results[ACCOUNTS_SQL] = _accounts(1)
    fake.fail_next(SUITEQL, raise_exc=httpx.ReadTimeout("slow"))
    assert len(tba_client.suiteql(ACCOUNTS_SQL)) == 1

  def test_upsert_is_retried_because_it_is_idempotent(
    self, tba_client: NetSuiteClient, fake: FakeNetSuite
  ):
    fake.fail_next(RECORDS + "journalentry", httpx.Response(503))
    assert tba_client.upsert_record("journalentry", "RL-je_1", {"memo": "a"})
    assert len(fake.records) == 1

  def test_create_is_not_retried_after_a_server_error(
    self, tba_client: NetSuiteClient, fake: FakeNetSuite, sleeps: list[float]
  ):
    fake.fail_next(RECORDS + "customer", httpx.Response(503))
    with pytest.raises(NetSuiteUnavailableError) as err:
      tba_client.create_record("customer", {"companyName": "Fictional Co"})
    assert "not idempotent" in str(err.value)
    assert len(fake.calls(RECORDS)) == 1
    assert sleeps == []

  def test_create_is_not_retried_after_a_dropped_response(
    self, tba_client: NetSuiteClient, fake: FakeNetSuite
  ):
    fake.fail_next(RECORDS + "customer", raise_exc=httpx.ReadTimeout("slow"))
    with pytest.raises(NetSuiteUnavailableError) as err:
      tba_client.create_record("customer", {"companyName": "Fictional Co"})
    assert "may have been applied" in str(err.value)
    assert fake.records == {}

  def test_create_is_retried_when_it_never_connected(
    self, tba_client: NetSuiteClient, fake: FakeNetSuite
  ):
    fake.fail_next(RECORDS + "customer", raise_exc=httpx.ConnectError("refused"))
    assert tba_client.create_record("customer", {"companyName": "Fictional Co"})
    assert len(fake.records) == 1


@pytest.mark.unit
class TestAuthFailures:
  def test_tba_401_is_not_recoverable_and_names_the_code(
    self, tba_client: NetSuiteClient, fake: FakeNetSuite
  ):
    fake.fail_next(SUITEQL, invalid_login(), times=2)
    with pytest.raises(NetSuiteAuthError) as err:
      tba_client.suiteql(ACCOUNTS_SQL)
    assert err.value.recoverable is False
    assert err.value.code == "INVALID_LOGIN_ATTEMPT"

  def test_a_wrong_token_secret_is_refused_by_the_account(self, fake: FakeNetSuite):
    from robosystems.adapters.netsuite.client import TbaCredentials

    creds = TbaCredentials(
      "1234567_SB1",
      consumer_key="ck-fake",
      consumer_secret="cs-fake",
      token_id="tk-fake",
      token_secret="ts-wrong",
    )
    client = NetSuiteClient(creds, http=fake.client(), sleep=lambda _s: None)
    with pytest.raises(NetSuiteAuthError):
      client.get_record("account", "1")

  def test_tba_realm_must_match_the_account(self, fake: FakeNetSuite):
    from robosystems.adapters.netsuite.client import TbaCredentials

    creds = TbaCredentials(
      "1234567",
      consumer_key="ck-fake",
      consumer_secret="cs-fake",
      token_id="tk-fake",
      token_secret="ts-fake",
    )
    client = NetSuiteClient(creds, http=fake.client(), sleep=lambda _s: None)
    with pytest.raises(NetSuiteRequestError):
      # Production host for a sandbox-only fake: no such account there.
      client.get_record("account", "1")

  def test_an_expired_m2m_token_is_replaced_once(
    self, m2m_client: NetSuiteClient, fake: FakeNetSuite
  ):
    fake.suiteql_results[ACCOUNTS_SQL] = _accounts(1)
    m2m_client.suiteql(ACCOUNTS_SQL)
    fake.revoke_tokens()
    assert len(m2m_client.suiteql(ACCOUNTS_SQL)) == 1
    assert fake.issued_tokens == ["access-2"]

  def test_m2m_refused_twice_gives_up(
    self, m2m_client: NetSuiteClient, fake: FakeNetSuite
  ):
    fake.fail_next(SUITEQL, invalid_login(), times=2)
    with pytest.raises(NetSuiteAuthError) as err:
      m2m_client.suiteql(ACCOUNTS_SQL)
    assert err.value.recoverable is False
    assert len(fake.issued_tokens) == 2


@pytest.mark.unit
class TestNoNetwork:
  def test_a_client_without_a_fake_cannot_reach_netsuite(self, tba_credentials):
    client = NetSuiteClient(tba_credentials, sleep=lambda _s: None, max_attempts=1)
    with pytest.raises(AssertionError, match="must not reach the network"):
      client.get_record("account", "1")
