"""The SuiteQL text the extract sends."""

from __future__ import annotations

from datetime import date, datetime

import pytest

from robosystems.adapters.netsuite import queries
from robosystems.adapters.netsuite.queries import Window


@pytest.mark.unit
class TestTransactionQueries:
  def test_trandate_window(self):
    sql = queries.transactions(Window("trandate", since_date=date(2026, 10, 6)), "-1")
    assert sql == (
      "SELECT t.id, t.tranid, t.type, TO_CHAR(t.trandate, 'YYYY-MM-DD') AS "
      "trandate, t.postingperiod, t.entity, t.memo, t.currency, t.exchangerate, "
      "t.foreigntotal, t.posting, t.voided, t.reversal, t.status, t.externalid, "
      "TO_CHAR(t.duedate, 'YYYY-MM-DD') AS duedate, "
      "TO_CHAR(t.lastmodifieddate, 'YYYY-MM-DD HH24:MI:SS') AS lastmodifieddate "
      "FROM transaction t WHERE (t.posting = 'T' OR t.voided = 'T') AND "
      "t.trandate >= TO_DATE('2026-10-06', 'YYYY-MM-DD') AND t.id > -1 "
      "ORDER BY t.id"
    )

  def test_modified_window(self):
    window = Window("modified", modified_since=datetime(2026, 11, 29, 6, 30))
    sql = queries.transactions(window, "250")
    assert (
      "t.lastmodifieddate >= TO_TIMESTAMP('2026-11-29 06:30:00', "
      "'YYYY-MM-DD HH24:MI:SS') AND t.id > 250 ORDER BY t.id"
    ) in sql

  def test_all_window_has_no_date_predicate(self):
    sql = queries.transactions(Window("all"), "-1")
    assert "WHERE (t.posting = 'T' OR t.voided = 'T') AND t.id > -1" in sql

  def test_window_without_its_bound_is_refused(self):
    with pytest.raises(ValueError, match="missing its bound"):
      queries.transactions(Window("modified"), "-1")

  def test_keyset_key_must_be_an_id(self):
    with pytest.raises(ValueError, match="internal id"):
      queries.transactions(Window("all"), "0 OR 1=1")
    with pytest.raises(ValueError, match="internal id"):
      queries.accounts("x")

  def test_lines_filters(self):
    sql = queries.transaction_lines(
      ["7", "9"], accounting_book_id="1", subsidiary_id="3"
    )
    assert (
      "WHERE tal.transaction IN (7, 9) AND tal.posting = 'T' AND "
      "tal.accountingbook = 1 AND tl.subsidiary = 3 "
      "ORDER BY tal.transaction, tal.transactionline, tal.accountingbook"
    ) in sql
    assert "tl.id = tal.transactionline" in sql

  def test_lines_without_filters(self):
    sql = queries.transaction_lines(["7"])
    assert "accountingbook =" not in sql
    assert "tl.subsidiary =" not in sql

  def test_latest_modified_and_deletions(self):
    assert queries.latest_modified() == (
      "SELECT TO_CHAR(MAX(t.lastmodifieddate), 'YYYY-MM-DD HH24:MI:SS') AS latest "
      "FROM transaction t"
    )
    assert "d.deleteddate >= TO_TIMESTAMP('2026-11-28 00:00:00'" in (
      queries.deleted_records(datetime(2026, 11, 28))
    )


@pytest.mark.unit
class TestReferenceQueries:
  def test_subsidiaries_do_not_join_the_currency_table(self):
    assert "currency c" not in queries.subsidiaries()

  def test_currencies_by_id(self):
    assert queries.currencies(["1", "2"]) == (
      "SELECT c.id, c.symbol FROM currency c WHERE c.id IN (1, 2)"
    )
