"""The dbt project, built over a real extract of the synthetic books."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from robosystems.adapters.netsuite.pipeline.transform import (
  DbtBuildError,
  run_dbt,
)
from robosystems.adapters.netsuite.pipeline.utils import DBT_PROJECT_DIR
from tests.adapters.netsuite.fake_suiteql import synthetic_books, two_subsidiaries


def _rows(duckdb_path: Path, table: str, order: str = "1") -> list[dict]:
  con = duckdb.connect(str(duckdb_path), read_only=True)
  try:
    cursor = con.execute(f"SELECT * FROM {table} ORDER BY {order}")
    names = [d[0] for d in cursor.description or ()]
    return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]
  finally:
    con.close()


@pytest.fixture(scope="module")
def built(tmp_path_factory) -> Path:
  """One full-rebuild extract and build, shared: dbt takes seconds."""
  from datetime import date

  from robosystems.adapters.netsuite.client import (
    NetSuiteClient,
    TbaCredentials,
  )
  from robosystems.adapters.netsuite.pipeline.extract import run_extract
  from tests.adapters.netsuite.conftest import ACCOUNT_ID, TBA
  from tests.adapters.netsuite.fake_netsuite import FakeNetSuite
  from tests.adapters.netsuite.fake_suiteql import synthetic_books
  from tests.adapters.netsuite.pipeline.conftest import sync_config

  root = tmp_path_factory.mktemp("ns_build")
  fake = FakeNetSuite(ACCOUNT_ID, tba=TBA, suiteql_db=synthetic_books())
  credentials = TbaCredentials(
    ACCOUNT_ID,
    consumer_key=TBA.consumer_key,
    consumer_secret=TBA.consumer_secret,
    token_id=TBA.token_id,
    token_secret=TBA.token_secret,
  )
  with NetSuiteClient(credentials, http=fake.client()) as client:
    run_extract(
      client,
      sync_config(full_rebuild=True),
      watermark=None,
      extract_dir=root / "extract",
      today=date(2026, 12, 5),
    )
  run_dbt(root / "extract", root / "netsuite.duckdb", root / "dbt_target")
  return root / "netsuite.duckdb"


@pytest.mark.unit
class TestLedgerTables:
  def test_elements(self, built):
    elements = {r["external_id"]: r for r in _rows(built, "elements")}
    assert len(elements) == 6
    cash = elements["1"]
    assert cash["code"] == "1000"
    assert cash["name"] == "Operating Cash"
    assert cash["classification"] == "asset"
    assert cash["balance_type"] == "debit"
    assert cash["external_source"] == "netsuite"
    revenue = elements["5"]
    assert (revenue["classification"], revenue["balance_type"]) == ("revenue", "credit")
    assert '"account_type":"Income"' in revenue["metadata"]

  def test_transactions_leave_out_zero_voids(self, built):
    txns = {r["external_id"]: r for r in _rows(built, "transactions")}
    assert sorted(txns) == ["100", "101", "102", "104", "106"]
    invoice = txns["100"]
    assert invoice["event_type"] == "invoice_issued"
    assert invoice["event_action"] == "transferAllRights"
    assert invoice["agent_external_id"] == "10"
    assert invoice["agent_type"] == "customer"
    assert invoice["amount"] == 50000
    assert invoice["sync_token"] == "20260115090000"
    # The euro bill's amount is its base-currency debits.
    assert txns["101"]["amount"] == 20000
    assert txns["101"]["agent_type"] == "vendor"
    assert txns["102"]["event_type"] == "journal_entry_recorded"

  def test_entries_leave_out_zero_voids(self, built):
    entries = [r["external_id"] for r in _rows(built, "entries")]
    assert entries == ["100", "101", "102", "104", "106"]

  def test_every_entry_balances(self, built):
    rows = _rows(
      built,
      "(SELECT entry_external_id, sum(debit_amount) AS d, sum(credit_amount) AS c "
      "FROM line_items GROUP BY 1)",
    )
    assert len(rows) == 5
    assert all(r["d"] == r["c"] for r in rows)

  def test_line_dimensions(self, built):
    lines = _rows(built, "line_items", "entry_external_id, line_order")
    tagged = next(r for r in lines if r["description"] == "Consulting, January")
    assert tagged["dimension_refs"] == (
      '[{"type":"class","value":"1"},{"type":"department","value":"1"},'
      '{"type":"location","value":"1"}]'
    )
    dims = {
      (r["dimension_type"], r["value"]): r["name"] for r in _rows(built, "dimensions")
    }
    assert dims[("location", "2")] == "Main Office : Annex"

  def test_agents_and_company(self, built):
    agents = {r["id"]: r for r in _rows(built, "agents")}
    assert {a["agent_type"] for a in agents.values()} == {
      "customer",
      "vendor",
      "employee",
    }
    assert agents["11"]["name"] == "Pat Example"
    assert agents["20"]["is_1099_recipient"] is True
    company = _rows(built, "company_info")
    assert [c["company_name"] for c in company] == ["Example Holdings"]


@pytest.mark.unit
class TestBuildOptions:
  def test_a_chosen_subsidiary_names_the_company(self, fake, extract, build):
    fake.suiteql_db = synthetic_books(two_subsidiaries())
    extract(subsidiary_id="2")
    built = build(subsidiary_id="2")
    assert [c["company_name"] for c in _rows(built, "company_info")] == [
      "Example Services"
    ]

  def test_a_party_that_is_customer_and_vendor_is_one_agent(self, fake, extract, build):
    from tests.adapters.netsuite.fake_suiteql import TABLES, synthetic_books

    columns, rows = TABLES["vendor"]
    twin = (
      10,
      "V-210",
      "Example Customer Co",
      None,
      None,
      "F",
      None,
      None,
      "F",
      "F",
      None,
    )
    fake.suiteql_db = synthetic_books({"vendor": (columns, [*rows, twin])})
    extract(full_rebuild=True)
    built = build()
    agents = [r for r in _rows(built, "agents") if r["id"] == "10"]
    assert [a["agent_type"] for a in agents] == ["customer"]
    txns = {r["external_id"]: r for r in _rows(built, "transactions")}
    assert sorted(txns) == ["100", "101", "102", "104", "106"]

  def test_a_credit_memo_loads_as_a_sales_journal(self, built):
    types = _rows(built, "ns_transaction_types")
    memo = next(t for t in types if t["type"] == "CustCred")
    assert (memo["event_type"], memo["event_category"]) == (
      "journal_entry_recorded",
      "sales",
    )

  def test_a_subsidiary_id_must_be_an_id(self, tmp_path):
    with pytest.raises(ValueError, match="internal id"):
      run_dbt(tmp_path, tmp_path / "x.duckdb", tmp_path, subsidiary_id="1' OR '1")

  def test_a_failed_build_raises(self, tmp_path):
    with pytest.raises(DbtBuildError):
      run_dbt(tmp_path / "missing", tmp_path / "x.duckdb", tmp_path / "t")

  def test_project_files(self):
    for name in ("dbt_project.yml", "profiles.yml", "seeds/ns_transaction_types.csv"):
      assert (DBT_PROJECT_DIR / name).exists()
