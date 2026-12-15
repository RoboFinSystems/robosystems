"""The NetSuite extract, run against the fake account's synthetic books."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path
from unittest.mock import MagicMock, Mock, patch

import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from dagster import MaterializeResult, build_asset_context

from robosystems.adapters.netsuite import queries
from robosystems.adapters.netsuite.client import NetSuiteClient
from robosystems.adapters.netsuite.pipeline import extract as extract_module
from robosystems.adapters.netsuite.pipeline.changes import PLAN_FILE, read_plan
from robosystems.adapters.netsuite.pipeline.configs import NetSuiteSyncConfig
from robosystems.adapters.netsuite.pipeline.extract import (
  MultiCurrencyNotSupportedError,
  MultipleAccountingBooksError,
  SubsidiaryRequiredError,
  ns_extract,
  run_extract,
)
from robosystems.adapters.netsuite.pipeline.utils import RAW_TABLES
from tests.adapters.netsuite.conftest import ACCOUNT_ID, TBA
from tests.adapters.netsuite.fake_suiteql import (
  TABLES,
  synthetic_books,
  two_subsidiaries,
)

TODAY = date(2026, 12, 5)
SUITEQL = "/services/rest/query/v1/suiteql"


def _config(**overrides) -> NetSuiteSyncConfig:
  values = {
    "graph_id": "kg_test123",
    "connection_id": "conn_ns",
    "user_id": "user_xyz",
    "account_id": ACCOUNT_ID,
  }
  return NetSuiteSyncConfig(**{**values, **overrides})


def _read(extract_dir: Path, name: str) -> pa.Table:
  with open(extract_dir / f"{name}.parquet", "rb") as f:
    return pq.read_table(f)


def _ids(extract_dir: Path, name: str, column: str = "id") -> list[str]:
  return _read(extract_dir, name).column(column).to_pylist()


@pytest.fixture
def extract_dir(tmp_path: Path) -> Path:
  return tmp_path / "extract"


def _run(client, extract_dir, *, watermark=None, **config):
  return run_extract(
    client,
    _config(**config),
    watermark=watermark,
    extract_dir=extract_dir,
    today=TODAY,
  )


@pytest.mark.unit
class TestWindows:
  def test_first_sync_reads_the_lookback(self, books, tba_client, extract_dir):
    result = _run(tba_client, extract_dir)

    # The sales order never posts; the zero-voided invoice still does.
    assert _ids(extract_dir, "raw_transactions") == ["103", "104", "106"]
    lines = _read(extract_dir, "raw_transaction_lines")
    assert lines.column("transaction_id").to_pylist() == [
      "103",
      "103",
      "104",
      "104",
      "106",
      "106",
    ]
    plan = result.plan
    assert (plan.mode, plan.window_start) == ("trandate", "2026-10-06")
    assert plan.watermark is None
    assert plan.next_watermark == "2026-12-04 22:05:00"
    assert (plan.deletions_checked, plan.reason) == (False, "no_watermark")
    assert plan.voids == [
      {
        "id": "103",
        "type": "CustInvc",
        "last_modified": "2026-12-01 12:00:00",
        "reversed": False,
      }
    ]
    assert read_plan(extract_dir) == plan

  def test_a_void_by_reversing_journal_is_marked_reversed(
    self, fake, tba_client, extract_dir
  ):
    columns, rows = TABLES["transaction"]
    row = dict.fromkeys(columns)
    row.update(
      id=107,
      tranid="PYMT-2",
      type="CustPymt",
      trandate="2026-11-22",
      lastmodifieddate="2026-12-02 09:00:00",
      entity=10,
      currency=1,
      posting="T",
      voided="T",
      reversal=108,
    )
    fake.suiteql_db = synthetic_books(
      {"transaction": (columns, [*rows, tuple(row[c] for c in columns)])}
    )
    plan = _run(tba_client, extract_dir).plan
    assert [(v["id"], v["reversed"]) for v in plan.voids] == [
      ("103", False),
      ("107", True),
    ]

  def test_a_watermark_reads_changes_in_any_period(
    self, books, tba_client, extract_dir
  ):
    result = _run(tba_client, extract_dir, watermark=datetime(2026, 11, 29))

    # JE-1 is dated February but was edited after the watermark.
    assert _ids(extract_dir, "raw_transactions") == ["102", "103", "106"]
    plan = result.plan
    assert plan.mode == "modified"
    assert plan.watermark == "2026-11-29 00:00:00"
    assert plan.deletions_checked is True
    assert plan.reason is None
    # From a day before the watermark; the October deletion is older, and
    # the deleted customer 104 shares its id with a live transaction.
    assert plan.deletions == [
      {"id": "107", "type": "JOURNALENTRY", "deleted_at": "2026-12-02 08:00:00"},
      {"id": "12", "type": "CUSTOMER", "deleted_at": "2026-12-03 14:00:00"},
    ]

  def test_since_date(self, books, tba_client, extract_dir):
    _run(tba_client, extract_dir, since_date="2026-01-18")
    assert _ids(extract_dir, "raw_transactions") == ["101", "102", "103", "104", "106"]

  def test_full_rebuild_reads_everything_and_still_checks_deletions(
    self, books, tba_client, extract_dir
  ):
    result = _run(
      tba_client, extract_dir, full_rebuild=True, watermark=datetime(2026, 11, 29)
    )
    assert _ids(extract_dir, "raw_transactions") == [
      "100",
      "101",
      "102",
      "103",
      "104",
      "106",
    ]
    assert _read(extract_dir, "raw_transaction_lines").num_rows == 12
    assert result.plan.mode == "all"
    assert result.plan.deletions_checked is True

  def test_the_watermark_is_taken_before_any_transaction_is_read(
    self, books, tba_client, extract_dir
  ):
    _run(tba_client, extract_dir)
    sent = books.queries
    latest = sent.index(queries.latest_modified())
    first_header = next(i for i, q in enumerate(sent) if "FROM transaction t " in q)
    assert latest < first_header

  def test_no_transactions_leaves_the_watermark(self, fake, tba_client, extract_dir):
    columns, _ = TABLES["transaction"]
    fake.suiteql_db = synthetic_books({"transaction": (columns, [])})
    result = _run(tba_client, extract_dir, watermark=datetime(2026, 11, 29))
    assert result.plan.next_watermark is None
    assert result.counts["raw_transactions"] == 0


@pytest.mark.unit
class TestDeletions:
  def test_an_unreadable_deletions_table_is_recorded_not_raised(
    self, books, tba_client, extract_dir
  ):
    books.drop("deletedrecord")
    result = _run(tba_client, extract_dir, watermark=datetime(2026, 11, 29))
    assert result.plan.deletions_checked is False
    assert result.plan.reason == "deleted_records_unavailable: INVALID_SEARCH"
    assert result.counts["raw_transactions"] == 3


@pytest.mark.unit
class TestRawTables:
  def test_every_table_is_written_with_its_columns_as_text(
    self, books, tba_client, extract_dir
  ):
    _run(tba_client, extract_dir, since_date="2027-01-01")
    for name, columns in RAW_TABLES.items():
      table = _read(extract_dir, name)
      assert tuple(table.column_names) == columns, name
      assert all(field.type == pa.string() for field in table.schema), name
    assert _read(extract_dir, "raw_transactions").num_rows == 0

  def test_values_arrive_as_netsuite_renders_them(self, books, tba_client, extract_dir):
    _run(tba_client, extract_dir, full_rebuild=True)
    headers = {r["id"]: r for r in _read(extract_dir, "raw_transactions").to_pylist()}
    assert headers["100"]["trandate"] == "2026-01-15"
    assert headers["100"]["duedate"] == "2026-02-14"
    assert headers["100"]["lastmodifieddate"] == "2026-01-15 09:00:00"
    # A NULL column is absent from NetSuite's row and null in the parquet.
    assert headers["101"]["memo"] is None
    assert headers["101"]["currency"] == "2"

    lines = _read(extract_dir, "raw_transaction_lines").to_pylist()
    reclass = next(r for r in lines if r["transaction_id"] == "102" and r["line_id"])
    assert reclass == {
      "transaction_id": "102",
      "line_id": "1",
      "accountingbook": "1",
      "account": "6",
      "debit": "50",
      "credit": None,
      "amount": "50",
      "subsidiary": "1",
      "department": "1",
      "class_id": None,
      "location": None,
      "entity": None,
      "memo": "Reclass to office expense",
    }
    memos = {r["memo"] for r in lines}
    assert "O'Brien's reclass" in memos

  def test_reference_tables(self, books, tba_client, extract_dir):
    result = _run(tba_client, extract_dir)
    assert result.counts["raw_accounts"] == 6
    assert result.counts["raw_customers"] == 2
    assert result.counts["raw_vendors"] == 1
    assert result.counts["raw_employees"] == 1
    assert result.counts["raw_accounting_periods"] == 5
    assert result.counts["raw_locations"] == 2
    types = _read(extract_dir, "raw_account_types").to_pylist()
    # ``SELECT *`` brings more columns than are kept.
    assert types[0] == {
      "id": "AcctPay",
      "longname": "Accounts Payable",
      "balancesheet": "T",
      "left": "F",
    }
    assert _ids(extract_dir, "raw_subsidiaries") == ["1", "3"]

  def test_a_failed_extract_leaves_no_plan(self, fake, tba_client, extract_dir):
    extract_dir.mkdir(parents=True)
    (extract_dir / PLAN_FILE).write_text("{}")
    fake.suiteql_db = synthetic_books({"subsidiary": _subsidiaries({1: 2})})
    with pytest.raises(MultiCurrencyNotSupportedError):
      _run(tba_client, extract_dir)
    assert not (extract_dir / PLAN_FILE).exists()


def _subsidiaries(currency_of: dict[int, int]):
  columns, rows = TABLES["subsidiary"]
  at = columns.index("currency")
  return (
    columns,
    [
      tuple(currency_of.get(row[0], v) if i == at else v for i, v in enumerate(row))
      for row in rows
    ],
  )


@pytest.mark.unit
class TestCurrencyAndScope:
  def test_a_non_usd_subsidiary_is_refused(self, fake, tba_client, extract_dir):
    fake.suiteql_db = synthetic_books({"subsidiary": _subsidiaries({1: 2})})
    with pytest.raises(MultiCurrencyNotSupportedError) as caught:
      _run(tba_client, extract_dir)
    assert "Example Holdings (EUR)" in str(caught.value)

  def test_a_chosen_non_usd_subsidiary_is_refused(self, fake, tba_client, extract_dir):
    fake.suiteql_db = synthetic_books(two_subsidiaries({2: 2}))
    with pytest.raises(MultiCurrencyNotSupportedError, match=r"Services \(EUR\)"):
      _run(tba_client, extract_dir, subsidiary_id="2")

  def test_two_subsidiaries_and_no_choice_are_refused(
    self, fake, tba_client, extract_dir
  ):
    fake.suiteql_db = synthetic_books(two_subsidiaries())
    with pytest.raises(SubsidiaryRequiredError) as caught:
      _run(tba_client, extract_dir)
    assert "2 subsidiaries (1, 2)" in str(caught.value)
    assert "set subsidiary_id" in str(caught.value)
    assert not (extract_dir / PLAN_FILE).exists()

  def test_one_usd_subsidiary_loads_alone(self, fake, tba_client, extract_dir):
    fake.suiteql_db = synthetic_books(two_subsidiaries({2: 2}))
    result = _run(tba_client, extract_dir, full_rebuild=True, subsidiary_id="1")
    assert result.subsidiaries_in_scope == ["1"]
    lines = _read(extract_dir, "raw_transaction_lines")
    assert set(lines.column("subsidiary").to_pylist()) == {"1"}
    assert "106" not in lines.column("transaction_id").to_pylist()

  def test_an_elimination_subsidiary_is_not_checked(
    self, fake, tba_client, extract_dir
  ):
    fake.suiteql_db = synthetic_books({"subsidiary": _subsidiaries({3: 2})})
    result = _run(tba_client, extract_dir)
    assert result.subsidiaries_in_scope == ["1"]

  def test_an_unknown_subsidiary(self, books, tba_client, extract_dir):
    with pytest.raises(ValueError, match="subsidiary 9 not found"):
      _run(tba_client, extract_dir, subsidiary_id="9")

  def test_an_account_without_subsidiaries_checks_its_base_currency(
    self, books, tba_client, extract_dir
  ):
    books.drop("subsidiary")
    result = _run(tba_client, extract_dir)
    assert result.subsidiaries_in_scope == []
    assert result.counts["raw_subsidiaries"] == 0
    assert result.counts["raw_transactions"] == 3

  def test_a_non_usd_base_currency_is_refused(self, fake, tba_client, extract_dir):
    fake.suiteql_db = synthetic_books(
      {"currency": (("id", "symbol", "isbasecurrency"), [(1, "CAD", "T")])}
    )
    fake.suiteql_db.drop("subsidiary")
    with pytest.raises(MultiCurrencyNotSupportedError, match="base currency is CAD"):
      _run(tba_client, extract_dir)

  def test_subsidiary_currency_symbols_are_written(
    self, books, tba_client, extract_dir
  ):
    _run(tba_client, extract_dir)
    symbols = _ids(extract_dir, "raw_subsidiaries", "currency_symbol")
    assert symbols == ["USD", "USD"]

  def test_a_missing_currency_table_loads_with_a_warning(
    self, books, tba_client, extract_dir, caplog
  ):
    books.drop("currency")
    result = _run(tba_client, extract_dir)
    assert result.subsidiaries_in_scope == ["1"]
    assert result.counts["raw_transactions"] == 3
    assert "currency table not readable" in caplog.text

  def test_no_subsidiary_or_currency_table_loads_with_a_warning(
    self, books, tba_client, extract_dir, caplog
  ):
    books.drop("subsidiary")
    books.drop("currency")
    result = _run(tba_client, extract_dir)
    assert result.subsidiaries_in_scope == []
    assert result.counts["raw_transactions"] == 3
    assert "currency table not readable" in caplog.text


def _second_book():
  columns, rows = TABLES["transactionaccountingline"]
  book = columns.index("accountingbook")
  copies = [
    tuple(2 if i == book else v for i, v in enumerate(row))
    for row in rows
    if row[0] == 104
  ]
  return (columns, rows + copies)


@pytest.mark.unit
class TestAccountingBooks:
  def test_lines_from_two_books_are_refused(self, fake, tba_client, extract_dir):
    fake.suiteql_db = synthetic_books({"transactionaccountingline": _second_book()})
    with pytest.raises(MultipleAccountingBooksError, match=r"\['1', '2'\]"):
      _run(tba_client, extract_dir)

  def test_a_chosen_book_is_read_alone(self, fake, tba_client, extract_dir):
    fake.suiteql_db = synthetic_books({"transactionaccountingline": _second_book()})
    _run(tba_client, extract_dir, accounting_book_id="1")
    books = _read(extract_dir, "raw_transaction_lines").column("accountingbook")
    assert set(books.to_pylist()) == {"1"}


@pytest.mark.unit
class TestPaging:
  def test_lines_are_read_in_chunks_of_headers(
    self, books, tba_client, extract_dir, monkeypatch
  ):
    monkeypatch.setattr(extract_module, "LINE_CHUNK_SIZE", 2)
    _run(tba_client, extract_dir, full_rebuild=True)
    line_queries = [q for q in books.queries if "FROM transactionaccountingline" in q]
    assert len(line_queries) == 3
    assert "IN (100, 101)" in line_queries[0]
    assert _read(extract_dir, "raw_transaction_lines").num_rows == 12

  def test_a_throttled_page_is_retried(
    self, fake, books, tba_client, extract_dir, sleeps
  ):
    fake.fail_next(SUITEQL, httpx.Response(429, headers={"Retry-After": "3"}), times=1)
    result = _run(tba_client, extract_dir)
    assert sleeps == [3.0]
    assert result.counts["raw_transactions"] == 3


# The asset: database lookups patched at their source, the client pointed at
# the fake account.

_PATCH_SESSION = "robosystems.database.SessionFactory"
_PATCH_CREDS = (
  "robosystems.models.core.connection.connection_credentials.ConnectionCredentials"
)
_PATCH_CONNECTION = "robosystems.models.core.connection.connection.Connection"
_PATCH_END_FAILED = "robosystems.adapters.netsuite.pipeline.extract.end_failed_sync"
_PATCH_WORK_DIR = "robosystems.adapters.netsuite.pipeline.extract.get_pipeline_work_dir"
_PATCH_CLIENT = "robosystems.adapters.netsuite.pipeline.extract.NetSuiteClient"

_PATCH_ENV_BUNDLE = "robosystems.adapters.netsuite.credentials.env_bundle"

# The deployment's TBA secrets, and what an ``env`` connection stores.
_DEPLOYMENT_TBA = {
  "auth_type": "tba",
  "consumer_key": TBA.consumer_key,
  "consumer_secret": TBA.consumer_secret,
  "token_id": TBA.token_id,
  "token_secret": TBA.token_secret,
}
_TBA_BUNDLE = {"credential_source": "env", "sync_config": {}}


def _session():
  session = MagicMock()
  session.__enter__ = Mock(return_value=session)
  session.__exit__ = Mock(return_value=False)
  return session


@contextmanager
def _asset_env(fake, tmp_path, *, bundle=_TBA_BUNDLE, connection=None):
  """Yields the patched ``end_failed_sync``."""
  creds = Mock()
  creds.get_credentials.return_value = bundle

  def client_for(credentials):
    return NetSuiteClient(credentials, http=fake.client(), sleep=lambda _: None)

  with (
    patch(_PATCH_SESSION, return_value=_session()),
    patch(_PATCH_CREDS) as Creds,
    patch(_PATCH_CONNECTION) as Connection,
    patch(_PATCH_WORK_DIR, return_value=tmp_path),
    patch(_PATCH_CLIENT, side_effect=client_for),
    patch(_PATCH_END_FAILED) as end_failed,
    patch(_PATCH_ENV_BUNDLE, return_value=_DEPLOYMENT_TBA),
  ):
    Creds.get_by_connection_id.return_value = creds if bundle else None
    Connection.get_by_id.return_value = connection
    yield end_failed


@pytest.mark.unit
class TestAsset:
  def test_signed_requests_reach_the_fake_and_metadata_is_reported(
    self, fake, books, tmp_path
  ):
    connection = Mock(last_cdc_watermark=datetime(2026, 11, 29), realm_id=ACCOUNT_ID)
    with _asset_env(fake, tmp_path, connection=connection) as end_failed:
      result = ns_extract(build_asset_context(), _config(account_id=""))

    assert isinstance(result, MaterializeResult)
    meta = result.metadata
    assert meta["account_id"] == ACCOUNT_ID
    assert meta["mode"] == "modified"
    assert meta["raw_transactions"] == 3
    assert meta["deletions"] == 2
    assert meta["voids"] == 1
    assert meta["subsidiaries"] == "1"
    assert meta["extract_path"] == str(tmp_path / "extract")
    assert (tmp_path / "extract" / PLAN_FILE).exists()
    end_failed.assert_not_called()
    # The fake verified the TBA signature on every one of these.
    assert fake.calls(SUITEQL)

  def test_no_credentials_ends_the_sync(self, fake, books, tmp_path):
    with (
      _asset_env(fake, tmp_path, bundle=None) as end_failed,
      pytest.raises(ValueError, match="No credentials found"),
    ):
      ns_extract(build_asset_context(), _config())
    end_failed.assert_called_once()
    assert isinstance(end_failed.call_args.args[2], ValueError)

  def test_no_account_id_ends_the_sync(self, fake, books, tmp_path):
    connection = Mock(last_cdc_watermark=None, realm_id=None)
    with (
      _asset_env(fake, tmp_path, connection=connection) as end_failed,
      pytest.raises(ValueError, match="account_id is required"),
    ):
      ns_extract(build_asset_context(), _config(account_id=""))
    end_failed.assert_called_once()
